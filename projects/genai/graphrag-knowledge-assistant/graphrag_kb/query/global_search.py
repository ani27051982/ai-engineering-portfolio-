# Author: Animesh Kumar Dubey

"""Global search: map-reduce over community reports.

Map: every report of the chosen hierarchy level is scored against the question. The
stand-in scores each finding by the idf weighted share of the question's terms it
contains (framing words such as "main" or "across" removed), as an integer 0-100; with
a model, the ``global_map`` prompt returns scored points as validated JSON. Reduce:
points are ranked by score (then by the report's rating), duplicates are merged, and the
best ones that fit the token budget become the answer's material, each citing the chunks
its finding cites.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pydantic import ValidationError

from ..extraction import parse_json_model
from ..llm.base import ChatModel, LLMReplyError, forget
from ..models import CommunityReport, MapOutput
from ..prompts import load_prompt, quote_data
from ..text import FRAMING_WORDS, content_terms, count_tokens, normalise_for_match, support

logger = logging.getLogger(__name__)

MIN_POINT_SCORE = 50


@dataclass
class MapPoint:
    community_id: str
    rating: float
    description: str
    score: int
    chunk_ids: list[str]
    rank: int = 0  # position of the finding in its report (the report's own ordering)


def global_terms(question: str) -> list[str]:
    return content_terms(question, drop=FRAMING_WORDS)


def choose_level(reports: list[CommunityReport], wanted: int) -> int | None:
    levels = sorted({r.level for r in reports})
    if not levels:
        return None
    return wanted if wanted in levels else levels[0]


def render_report(report: CommunityReport) -> str:
    lines = [f"Title: {report.title}", f"Summary: {report.summary}", "Findings:"]
    lines += [f"- {f.summary}: {f.explanation} [{', '.join(f.chunk_ids)}]" for f in report.findings]
    return "\n".join(lines)


def map_standin(question: str, reports: list[CommunityReport], df: dict[str, int], n_docs: int) -> list[MapPoint]:
    terms = global_terms(question)
    points: list[MapPoint] = []
    for report in reports:
        for rank, finding in enumerate(report.findings):
            text = f"{finding.summary}: {finding.explanation}"
            score = round(100 * support(terms, text, df, n_docs))
            if score >= MIN_POINT_SCORE:
                points.append(MapPoint(report.community_id, report.rating, text, score, list(finding.chunk_ids), rank))
    return points


def map_llm(question: str, reports: list[CommunityReport], model: ChatModel) -> list[MapPoint]:
    prompt_t = load_prompt("global_map")
    points: list[MapPoint] = []
    for report in reports:
        allowed = {cid for f in report.findings for cid in f.chunk_ids}
        prompt = prompt_t.render(question=question, report=quote_data(render_report(report)))
        try:
            response = model.complete(prompt, prompt_version=prompt_t.version, json_mode=True, max_tokens=1500)
            out = parse_json_model(response.text, MapOutput)
        except (ValueError, ValidationError, LLMReplyError) as exc:
            forget(model, prompt, prompt_t.version)
            logger.warning("map output for %s rejected: %s", report.community_id, str(exc)[:200])
            continue
        for rank, point in enumerate(out.points):
            cited = [cid for cid in point.chunk_ids if cid in allowed]
            if point.score >= MIN_POINT_SCORE and cited:
                points.append(MapPoint(report.community_id, report.rating, point.description, point.score, cited, rank))
    return points


def reduce_points(points: list[MapPoint], max_points: int, budget: int) -> list[MapPoint]:
    ranked = sorted(points, key=lambda p: (-p.score, p.rank, -p.rating, p.community_id, p.description))
    chosen: list[MapPoint] = []
    seen: set[str] = set()
    used = 0
    for point in ranked:
        key = normalise_for_match(point.description)
        if key in seen:
            continue
        tokens = count_tokens(point.description)
        if used + tokens > budget or len(chosen) >= max_points:
            break
        seen.add(key)
        chosen.append(point)
        used += tokens
    return chosen


def map_prompt_tokens(question: str, reports: list[CommunityReport]) -> int:
    prompt_t = load_prompt("global_map")
    return sum(count_tokens(prompt_t.render(question=question, report=quote_data(render_report(r)))) for r in reports)
