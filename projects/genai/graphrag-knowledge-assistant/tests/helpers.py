# Author: Animesh Kumar Dubey

"""Small test doubles shared by several test files."""

from __future__ import annotations

from graphrag_kb.llm.base import LLMResponse
from graphrag_kb.models import ChunkExtraction, ExtractionOutput


class ScriptedModel:
    """A ChatModel that returns the given replies in order (the last one repeats)."""

    name = "scripted"

    def __init__(self, *replies: str, prompt_tokens: int = 100, completion_tokens: int = 20) -> None:
        self.replies = list(replies)
        self.prompts: list[str] = []
        self.prompt_tokens = prompt_tokens
        self.completion_tokens = completion_tokens

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse:
        self.prompts.append(prompt)
        text = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        return LLMResponse(text, self.name, self.prompt_tokens, self.completion_tokens)


def extraction(chunk_id: str, doc_id: str, **output) -> ChunkExtraction:
    return ChunkExtraction(chunk_id, doc_id, "test", "test.v1", ExtractionOutput.model_validate(output))
