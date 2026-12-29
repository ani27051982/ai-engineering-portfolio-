# Author: Animesh Kumar Dubey

"""The LLM generator: the schema context and the question go to the configured chat model
(OpenAI or Anthropic over httpx, see llm/), which must answer with strict JSON
({"sql", "tables_used", "assumptions", "cannot_answer"}) validated by pydantic. A reply
that is not valid JSON gets one retry with the parse error appended; a second failure is a
GenerationError. The SQL guard checks whatever comes back, so the model is never trusted
to obey the rules in its prompt."""

from __future__ import annotations

from pydantic import ValidationError

from ..guard import ALLOWED_FUNCTIONS
from ..llm.base import ChatModel, LLMError
from ..prompts import Prompt, load_prompt
from ..retrieval import SchemaContext
from .models import Generation, SqlDraft, parse_draft

_FUNCTIONS = ", ".join(ALLOWED_FUNCTIONS)


class GenerationError(RuntimeError):
    pass


class LLMGenerator:
    is_stand_in = False

    def __init__(self, model: ChatModel, prompt: Prompt | None = None, repair_prompt: Prompt | None = None) -> None:
        self.model = model
        self.name = f"llm:{model.name}"
        self.prompt = prompt or load_prompt("generate_sql")
        self.repair_prompt = repair_prompt or load_prompt("repair_sql")

    def _ask(self, prompt: Prompt, text: str) -> tuple[SqlDraft, dict[str, int]]:
        usage = {"prompt_tokens": 0, "completion_tokens": 0, "calls": 0}
        last_error = ""
        for attempt in range(2):
            body = (
                text
                if attempt == 0
                else (
                    f"{text}\n\nYour previous reply could not be used ({last_error}). Reply with the JSON object only."
                )
            )
            try:
                response = self.model.complete(body, prompt_version=prompt.version, json_mode=True, max_tokens=900)
            except LLMError as exc:
                raise GenerationError(str(exc)) from exc
            usage["calls"] += 1
            usage["prompt_tokens"] += response.prompt_tokens
            usage["completion_tokens"] += response.completion_tokens
            try:
                return parse_draft(response.text), usage
            except (ValueError, ValidationError) as exc:
                last_error = str(exc).splitlines()[0][:200]
        raise GenerationError(f"the model did not return a valid SQL draft: {last_error}")

    def generate(self, question: str, context: SchemaContext) -> Generation:
        text = self.prompt.render(context=context.prompt, question=question, functions=_FUNCTIONS)
        draft, usage = self._ask(self.prompt, text)
        return Generation(draft, self.name, self.prompt.version, context.metrics + context.definitions, usage=usage)

    def repair(self, question: str, context: SchemaContext, sql: str, problem: str) -> Generation | None:
        text = self.repair_prompt.render(
            context=context.prompt, question=question, sql=sql, problem=problem, functions=_FUNCTIONS
        )
        try:
            draft, usage = self._ask(self.repair_prompt, text)
        except GenerationError:
            return None
        return Generation(
            draft, self.name, self.repair_prompt.version, context.metrics + context.definitions, usage=usage
        )
