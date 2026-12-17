// In-process help centre search combining BM25 and cosine similarity with
// reciprocal rank fusion.
//
// Author: Animesh Kumar Dubey

import type { Chunk, Embedder } from "./text.js";
import { Bm25, chunkArticles, cosine, rrf } from "./text.js";
import { allArticles } from "./articles.js";

export interface SearchHit {
  chunkId: string;
  articleId: string;
  title: string;
  kind: Chunk["kind"];
  text: string;
  /** RRF score. */
  score: number;
  keywordRank?: number;
  vectorRank?: number;
}

export interface HelpCenter {
  readonly backend: "memory" | "postgres";
  search(query: string, k?: number): Promise<SearchHit[]>;
  size(): Promise<number>;
}

/** How many candidates each ranking contributes before fusion. */
export const CANDIDATES = 20;

export function fuse(chunks: Map<string, Chunk>, keyword: string[], vector: string[], k: number): SearchHit[] {
  const scores = rrf([keyword, vector]);
  return [...scores.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, k)
    .flatMap(([id, score]) => {
      const c = chunks.get(id);
      if (!c) return [];
      const kr = keyword.indexOf(id);
      const vr = vector.indexOf(id);
      return [
        {
          chunkId: c.id,
          articleId: c.articleId,
          title: c.title,
          kind: c.kind,
          text: c.text,
          score: Number(score.toFixed(5)),
          ...(kr >= 0 ? { keywordRank: kr + 1 } : {}),
          ...(vr >= 0 ? { vectorRank: vr + 1 } : {}),
        },
      ];
    });
}

/** Hybrid search in process: BM25 plus brute-force cosine over the embeddings, fused with RRF. */
export class MemoryHelpCenter implements HelpCenter {
  readonly backend = "memory" as const;
  private constructor(
    private readonly chunks: Map<string, Chunk>,
    private readonly bm25: Bm25,
    private readonly vectors: Map<string, number[]>,
    private readonly embedder: Embedder,
  ) {}

  static async build(embedder: Embedder, chunks: Chunk[] = chunkArticles(allArticles())): Promise<MemoryHelpCenter> {
    const vectors = await embedder.embed(chunks.map((c) => `${c.title}. ${c.text}`));
    return new MemoryHelpCenter(
      new Map(chunks.map((c) => [c.id, c])),
      new Bm25(chunks.map((c) => ({ id: c.id, text: `${c.title} ${c.text}` }))),
      new Map(chunks.map((c, i) => [c.id, vectors[i]!])),
      embedder,
    );
  }

  async search(query: string, k = 4): Promise<SearchHit[]> {
    const keyword = this.bm25.search(query, CANDIDATES).map((r) => r.id);
    const [q] = await this.embedder.embed([query]);
    const vector = [...this.vectors.entries()]
      .map(([id, v]) => ({ id, s: cosine(q!, v) }))
      .filter((r) => r.s > 0)
      .sort((a, b) => b.s - a.s || a.id.localeCompare(b.id))
      .slice(0, CANDIDATES)
      .map((r) => r.id);
    return fuse(this.chunks, keyword, vector, k);
  }

  async size(): Promise<number> {
    return this.chunks.size;
  }
}
