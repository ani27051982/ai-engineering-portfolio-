// Author: Animesh Kumar Dubey

/** Tokenising, chunking and the deterministic hashing embedder shared by both search backends. */
import { createHash } from "node:crypto";
import type { Article } from "./articles.js";

// prettier-ignore
const STOP = new Set(["a","an","the","and","or","but","if","of","to","in","on","for","with","is","it","my","your","you","i","me","we","our","be","are","was","this","that","at","as","by","from","do","does","not","can","will","how","what","when","where","why","have","has","had","so","no","up","out","get","got","am","its"]);

export function tokenize(text: string): string[] {
  return text
    .toLowerCase()
    .normalize("NFKD")
    .replace(/[̀-ͯ]/g, "")
    .split(/[^a-z0-9]+/)
    .filter((t) => t.length > 1 && !STOP.has(t))
    .map(stem);
}

/** A very small suffix stripper, enough to match "charging", "charges" and "charge". */
export function stem(token: string): string {
  if (token.length > 5 && token.endsWith("ing")) return token.slice(0, -3);
  if (token.length > 4 && token.endsWith("ies")) return `${token.slice(0, -3)}y`;
  if (token.length > 4 && token.endsWith("es") && !token.endsWith("ses")) return token.slice(0, -2);
  if (token.length > 3 && token.endsWith("s") && !token.endsWith("ss")) return token.slice(0, -1);
  if (token.length > 4 && token.endsWith("ed")) return token.slice(0, -2);
  return token;
}

export interface Chunk {
  id: string;
  articleId: string;
  title: string;
  kind: Article["kind"];
  sku?: string;
  text: string;
}

/** One chunk per paragraph, each prefixed with the article title so a paragraph stands on its own. */
export function chunkArticles(articles: Article[]): Chunk[] {
  return articles.flatMap((a) =>
    a.body
      .split(/\n\s*\n/)
      .map((p) => p.trim())
      .filter(Boolean)
      .map((paragraph, i) => ({
        id: `${a.id}#${i + 1}`,
        articleId: a.id,
        title: a.title,
        kind: a.kind,
        ...(a.sku ? { sku: a.sku } : {}),
        text: paragraph,
      })),
  );
}

export interface Embedder {
  readonly name: string;
  readonly dims: number;
  readonly isStandIn: boolean;
  embed(texts: string[]): Promise<number[][]>;
}

export const EMBED_DIMS = 384;

/**
 * Feature hashing of unigrams and bigrams into 384 signed buckets, L2 normalised. It is a
 * deterministic stand-in for an embedding model (named "hashing" everywhere), not a semantic model:
 * it matches shared words and word pairs, which is enough to exercise the vector path and pgvector.
 */
export class HashingEmbedder implements Embedder {
  readonly name = "hashing";
  readonly isStandIn = true;
  constructor(readonly dims = EMBED_DIMS) {}

  async embed(texts: string[]): Promise<number[][]> {
    return texts.map((t) => this.embedOne(t));
  }

  embedOne(text: string): number[] {
    const v = new Array<number>(this.dims).fill(0);
    const tokens = tokenize(text);
    const features = [...tokens, ...tokens.slice(1).map((t, i) => `${tokens[i]}_${t}`)];
    for (const f of features) {
      const h = createHash("md5").update(f).digest();
      const bucket = h.readUInt32LE(0) % this.dims;
      v[bucket] = (v[bucket] ?? 0) + (h[4]! & 1 ? 1 : -1) * (f.includes("_") ? 0.5 : 1);
    }
    const norm = Math.hypot(...v) || 1;
    return v.map((x) => x / norm);
  }
}

export function cosine(a: number[], b: number[]): number {
  let dot = 0;
  for (let i = 0; i < a.length; i++) dot += (a[i] ?? 0) * (b[i] ?? 0);
  return dot;
}

/** Reciprocal Rank Fusion: score = sum over rankings of 1 / (k + rank). */
export function rrf(rankings: string[][], k = 60): Map<string, number> {
  const scores = new Map<string, number>();
  for (const ranking of rankings) {
    ranking.forEach((id, i) => scores.set(id, (scores.get(id) ?? 0) + 1 / (k + i + 1)));
  }
  return scores;
}

/** Okapi BM25 over the chunks, in process (Postgres uses ts_rank_cd instead). */
export class Bm25 {
  private readonly docs: { id: string; tf: Map<string, number>; len: number }[];
  private readonly df = new Map<string, number>();
  private readonly avgLen: number;

  constructor(
    items: { id: string; text: string }[],
    private readonly k1 = 1.2,
    private readonly b = 0.75,
  ) {
    this.docs = items.map(({ id, text }) => {
      const tf = new Map<string, number>();
      const tokens = tokenize(text);
      for (const t of tokens) tf.set(t, (tf.get(t) ?? 0) + 1);
      for (const t of tf.keys()) this.df.set(t, (this.df.get(t) ?? 0) + 1);
      return { id, tf, len: tokens.length };
    });
    this.avgLen = this.docs.reduce((s, d) => s + d.len, 0) / Math.max(this.docs.length, 1);
  }

  search(query: string, k: number): { id: string; score: number }[] {
    const terms = [...new Set(tokenize(query))];
    const n = this.docs.length;
    return this.docs
      .map((d) => {
        let score = 0;
        for (const t of terms) {
          const f = d.tf.get(t);
          if (!f) continue;
          const df = this.df.get(t) ?? 0;
          const idf = Math.log(1 + (n - df + 0.5) / (df + 0.5));
          score += (idf * f * (this.k1 + 1)) / (f + this.k1 * (1 - this.b + (this.b * d.len) / this.avgLen));
        }
        return { id: d.id, score };
      })
      .filter((r) => r.score > 0)
      .sort((a, b) => b.score - a.score || a.id.localeCompare(b.id))
      .slice(0, k);
  }
}
