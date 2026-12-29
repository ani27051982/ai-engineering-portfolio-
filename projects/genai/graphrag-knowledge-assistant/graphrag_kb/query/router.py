# Author: Animesh Kumar Dubey

"""Pick a search mode for a question.

Heuristic first: thematic cues ("across", "overall", "recurring", "summarise", "all")
mean global search; a question that names an entity in the graph means local search;
anything else goes to naive vector search. With ROUTER_USE_LLM=true and a model
configured, the ``route`` prompt decides instead, and an invalid reply falls back to the
heuristic.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from pydantic import ValidationError

from ..extraction import parse_json_model
from ..llm.base import ChatModel, LLMError, forget
from ..models import RouteOutput
from ..prompts import load_prompt
from .local import NameIndex

logger = logging.getLogger(__name__)

GLOBAL_CUES = re.compile(
    r"\b(across|overall|recurring|recur|common|themes?|trends?|patterns?|summari[sz]e|in general|all)\b", re.I
)


@dataclass(frozen=True)
class Route:
    mode: str
    routed_by: str
    reason: str


def heuristic_route(question: str, names: NameIndex) -> Route:
    cue = GLOBAL_CUES.search(question)
    if cue:
        return Route("global", "heuristic", f"thematic cue '{cue.group(0).lower()}'")
    matches = names.find(question)
    if matches:
        return Route("local", "heuristic", "names " + ", ".join(m.phrase for m in matches[:3]))
    return Route("naive", "heuristic", "no thematic cue and no known entity")


def route(question: str, names: NameIndex, model: ChatModel | None = None, use_llm: bool = False) -> Route:
    if use_llm and model is not None:
        prompt_t = load_prompt("route")
        prompt = prompt_t.render(question=question)
        try:
            response = model.complete(prompt, prompt_version=prompt_t.version, json_mode=True, max_tokens=200)
            out = parse_json_model(response.text, RouteOutput)
            return Route(out.mode, "llm", out.reason[:200])
        except (LLMError, ValueError, ValidationError) as exc:
            forget(model, prompt, prompt_t.version)
            logger.warning("LLM routing failed, using the heuristic: %s", str(exc)[:200])
    return heuristic_route(question, names)
