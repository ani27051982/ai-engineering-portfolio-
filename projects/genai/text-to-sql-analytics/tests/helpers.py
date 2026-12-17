# Author: Animesh Kumar Dubey

"""Scripted generators and fake chat models for agent tests."""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlagent.generation.models import Generation, SqlDraft
from sqlagent.llm.base import LLMResponse


@dataclass
class ScriptedGenerator:
    """Returns the given SQL drafts in order: the first for generate, the rest for repairs."""

    drafts: list[str | SqlDraft]
    name: str = "scripted"
    is_stand_in: bool = False
    problems: list[str] = field(default_factory=list)
    calls: int = 0

    def _next(self) -> Generation | None:
        if self.calls >= len(self.drafts):
            return None
        item = self.drafts[self.calls]
        self.calls += 1
        draft = item if isinstance(item, SqlDraft) else SqlDraft(sql=item)
        return Generation(draft, self.name, "scripted.v1", ["net_revenue"])

    def generate(self, question, context):
        return self._next()

    def repair(self, question, context, sql, problem):
        self.problems.append(problem)
        return self._next()


@dataclass
class FakeChat:
    """A ChatModel that returns canned replies in order and records the prompts."""

    replies: list[str]
    name: str = "fake-model"
    prompts: list[str] = field(default_factory=list)

    def complete(self, prompt, *, prompt_version, max_tokens=1024, json_mode=False):
        self.prompts.append(prompt)
        text = self.replies.pop(0) if self.replies else "{}"
        return LLMResponse(text=text, model=self.name, prompt_tokens=100, completion_tokens=20)
