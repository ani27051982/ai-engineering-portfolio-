// OpenAI embeddings client that requests 384-dimension vectors to match the
// pgvector column.
//
// Author: Animesh Kumar Dubey

import type { Embedder } from "../helpcenter/text.js";
import { EMBED_DIMS } from "../helpcenter/text.js";
import type { FetchLike } from "./types.js";
import { LlmHttpError, postJson } from "./http.js";

/**
 * OpenAI embeddings with `dimensions` set to the column width (384), so the pgvector index is the
 * same whichever embedder filled it. Switching embedders needs a re-index (`npm run seed`).
 */
export class OpenAiEmbedder implements Embedder {
  readonly name: string;
  readonly isStandIn = false;
  readonly dims = EMBED_DIMS;
  constructor(
    private readonly apiKey: string,
    private readonly model: string,
    private readonly baseUrl: string,
    private readonly opts: { timeoutMs: number; maxRetries: number; fetchImpl?: FetchLike },
  ) {
    this.name = `openai:${model}`;
  }

  async embed(texts: string[]): Promise<number[][]> {
    const res = (await postJson(
      `${this.baseUrl}/embeddings`,
      { authorization: `Bearer ${this.apiKey}` },
      { model: this.model, input: texts, dimensions: this.dims },
      this.opts,
    )) as { data?: { index: number; embedding: number[] }[] };
    const data = res.data ?? [];
    if (data.length !== texts.length) throw new LlmHttpError(`expected ${texts.length} embeddings, got ${data.length}`);
    return [...data].sort((a, b) => a.index - b.index).map((d) => d.embedding);
  }
}
