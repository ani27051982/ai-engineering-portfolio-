# Author: Animesh Kumar Dubey

"""Community reports: a title, a summary and cited findings for each community.

The report's input (members, their descriptions, internal relations and claims) is
hashed; when a re-index produces a community with the same input, the stored report is
reused and no model is called. ``LLMReporter`` validates the model's JSON against
``ReportOutput`` and checks that every cited chunk id was in its input; a reply that
fails either check is retried once, then the extractive stand-in is used for that
community (logged, never silently).
"""

from __future__ import annotations

import logging
import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Protocol

from pydantic import ValidationError

from .extraction import parse_json_model
from .llm.base import ChatModel, LLMReplyError, forget
from .models import Claim, Community, CommunityReport, Entity, Finding, Relation, ReportOutput
from .prompts import Prompt, load_prompt, quote_data
from .text import first_sentence, sha256_text

logger = logging.getLogger(__name__)

CLAIM_PRIORITY = {
    "RISK": 0,
    "ROOT_CAUSE": 1,
    "ACTION_ITEM": 2,
    "DECISION": 3,
    "GOAL": 4,
    "STATUS": 5,
    "TERM": 6,
    "METRIC": 7,
    "CONSEQUENCE": 8,
    "CONTEXT": 9,
}
CLAIM_LABEL = {
    "RISK": "risk",
    "ROOT_CAUSE": "root cause",
    "ACTION_ITEM": "follow-up action",
    "DECISION": "decision",
    "GOAL": "goal",
    "STATUS": "status",
    "TERM": "contract term",
    "METRIC": "service level target",
    "CONSEQUENCE": "consequence",
    "CONTEXT": "context",
}


@dataclass
class ReportInput:
    community: Community
    entities: list[Entity]
    relations: list[Relation]
    claims: list[Claim]

    def render_sections(self) -> tuple[str, str, str]:
        names = {e.entity_id: e.name for e in self.entities}
        ents = "\n".join(f"- {e.name} ({e.type}): {e.description}" for e in self.entities)
        rels = "\n".join(
            f"- {names[r.source_id]} {r.type} {names[r.target_id]}: {r.description} [{', '.join(r.chunk_ids)}]"
            for r in self.relations
        )
        claims = "\n".join(f"- {names[c.entity_id]} {c.type}: {c.description} [{c.chunk_id}]" for c in self.claims)
        return ents, rels or "(none)", claims or "(none)"

    def input_hash(self, generator: str) -> str:
        return sha256_text(generator + "\n" + "\n".join(self.render_sections()))[:32]

    def chunk_ids(self) -> set[str]:
        ids = {c.chunk_id for c in self.claims}
        for rel in self.relations:
            ids.update(rel.chunk_ids)
        return ids


def report_inputs(
    communities: list[Community], entities: list[Entity], relations: list[Relation], claims: list[Claim]
) -> list[ReportInput]:
    by_id = {e.entity_id: e for e in entities}
    claims_by_entity: dict[str, list[Claim]] = defaultdict(list)
    for claim in claims:
        claims_by_entity[claim.entity_id].append(claim)
    inputs = []
    for community in communities:
        members = set(community.entity_ids)
        internal = [r for r in relations if r.source_id in members and r.target_id in members]
        degree: dict[str, int] = defaultdict(int)
        for rel in internal:
            degree[rel.source_id] += 1
            degree[rel.target_id] += 1
        ordered = sorted(community.entity_ids, key=lambda e: (-degree[e], by_id[e].name))
        member_claims = [c for e in ordered for c in claims_by_entity[e]]
        member_claims.sort(
            key=lambda c: (CLAIM_PRIORITY.get(c.type, 99), ordered.index(c.entity_id), c.chunk_id, c.claim_id)
        )
        internal.sort(key=lambda r: (-r.weight, r.relation_id))
        inputs.append(ReportInput(community, [by_id[e] for e in ordered], internal, member_claims))
    return inputs


def strip_label(sentence: str) -> str:
    """'Risk: the contract auto-renews.' -> 'The contract auto-renews.'"""
    match = re.match(r"^[A-Z][a-z]+(?: [a-z]+)?:\s+(.*)$", sentence)
    if not match:
        return sentence
    rest = match.group(1)
    return rest[:1].upper() + rest[1:]


def relation_sentence(rel: Relation, source: str, target: str) -> str:
    """The first sentence of the relation's evidence; a model may leave the description out."""
    return first_sentence(rel.description, f"{source} {rel.type.lower().replace('_', ' ')} {target}.")


class Reporter(Protocol):
    name: str

    def report(self, item: ReportInput) -> CommunityReport: ...


class ExtractiveReporter:
    """Offline stand-in: builds the report from the community's own claims and relations
    without paraphrasing. It is not a language model and writes no new text."""

    name = "extractive-stand-in"

    def __init__(self, max_findings: int = 12) -> None:
        self.max_findings = max_findings

    def report(self, item: ReportInput) -> CommunityReport:
        names = {e.entity_id: e for e in item.entities}
        top = [e.name for e in item.entities[:3]]
        title = ", ".join(top[:-1]) + (f" and {top[-1]}" if len(top) > 1 else top[0])
        summary = " ".join(first_sentence(e.description) for e in item.entities[:3] if e.description.strip())
        findings: list[Finding] = []
        for claim in item.claims:
            ent = names[claim.entity_id]
            label = CLAIM_LABEL.get(claim.type, claim.type.lower())
            findings.append(
                Finding(f"{ent.name} ({ent.type.lower()}) {label}", strip_label(claim.description), [claim.chunk_id])
            )
        for rel in item.relations:
            src, dst = names[rel.source_id], names[rel.target_id]
            findings.append(
                Finding(
                    f"{src.name} {rel.type.lower().replace('_', ' ')} {dst.name}",
                    relation_sentence(rel, src.name, dst.name),
                    rel.chunk_ids[:3],
                )
            )
        findings = findings[: self.max_findings]
        rating = round(min(10.0, 1.0 + 0.5 * (len(item.claims) + len(item.relations))), 1)
        return CommunityReport(
            item.community.community_id,
            item.community.level,
            title,
            summary or title,
            rating,
            findings,
            self.name,
            item.input_hash(self.name),
        )


class LLMReporter:
    def __init__(self, model: ChatModel, max_findings: int = 12, prompt: Prompt | None = None) -> None:
        self.model = model
        self.prompt = prompt or load_prompt("community_report")
        self.max_findings = max_findings
        self.name = f"llm:{model.name}:{self.prompt.version}"
        self.fallback = ExtractiveReporter(max_findings)

    def report(self, item: ReportInput) -> CommunityReport:
        ents, rels, claims = item.render_sections()
        prompt = self.prompt.render(
            entities=quote_data(ents),
            relations=quote_data(rels),
            claims=quote_data(claims),
            max_findings=self.max_findings,
        )
        allowed = item.chunk_ids()
        error = ""
        for attempt in (1, 2):
            try:
                response = self.model.complete(
                    prompt, prompt_version=self.prompt.version, json_mode=True, max_tokens=3000
                )
                out = parse_json_model(response.text, ReportOutput)
                unknown = {cid for f in out.findings for cid in f.chunk_ids} - allowed
                if unknown:
                    raise ValueError(f"findings cite chunks that were not in the input: {sorted(unknown)[:3]}")
                if any(not f.chunk_ids for f in out.findings):
                    raise ValueError("every finding must cite at least one chunk")
                findings = [Finding(f.summary, f.explanation, list(f.chunk_ids)) for f in out.findings]
                return CommunityReport(
                    item.community.community_id,
                    item.community.level,
                    out.title,
                    out.summary,
                    out.rating,
                    findings[: self.max_findings],
                    self.name,
                    item.input_hash(self.name),
                )
            except (ValueError, ValidationError, LLMReplyError) as exc:
                forget(self.model, prompt, self.prompt.version)
                error = str(exc)[:300]
                logger.warning("report for %s invalid (attempt %d): %s", item.community.community_id, attempt, error)
                prompt = f"{prompt}\n\nYour previous reply was rejected: {error}\nReply again with valid JSON."
        logger.error("report for %s fell back to the extractive stand-in", item.community.community_id)
        report = self.fallback.report(item)
        report.input_hash = item.input_hash(self.name)
        return report
