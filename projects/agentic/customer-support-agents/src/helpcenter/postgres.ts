// Postgres help centre: indexes chunks with embeddings and runs hybrid full-
// text and pgvector search.
//
// Author: Animesh Kumar Dubey

import type pg from "pg";
import { vectorLiteral } from "../db/pool.js";
import { allArticles } from "./articles.js";
import { CANDIDATES, fuse, type HelpCenter, type SearchHit } from "./search.js";
import { chunkArticles, type Chunk, type Embedder } from "./text.js";

/** Writes the help-centre chunks and their embeddings (the `seed` command); replaces earlier rows. */
export async function indexHelpCenter(
  pool: pg.Pool,
  embedder: Embedder,
  chunks: Chunk[] = chunkArticles(allArticles()),
): Promise<number> {
  const vectors = await embedder.embed(chunks.map((c) => `${c.title}. ${c.text}`));
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("TRUNCATE help_chunks");
    for (const [i, c] of chunks.entries()) {
      await client.query(
        `INSERT INTO help_chunks (id, article_id, title, kind, sku, text, embedder, embedding) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::vector)`,
        [c.id, c.articleId, c.title, c.kind, c.sku ?? null, c.text, embedder.name, vectorLiteral(vectors[i]!)],
      );
    }
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
  return chunks.length;
}

/**
 * Hybrid search in Postgres: ts_rank_cd over the GIN-indexed tsvector and cosine distance over the
 * HNSW-indexed pgvector column, 20 candidates each, fused with RRF (k = 60) in the application.
 */
export class PostgresHelpCenter implements HelpCenter {
  readonly backend = "postgres" as const;
  constructor(
    private readonly pool: pg.Pool,
    private readonly embedder: Embedder,
  ) {}

  async search(query: string, k = 4): Promise<SearchHit[]> {
    const [q] = await this.embedder.embed([query]);
    const [keyword, vector] = await Promise.all([
      this.pool.query<Record<string, unknown>>(
        `SELECT id, article_id, title, kind, sku, text FROM help_chunks, websearch_to_tsquery('english', $1) query
         WHERE tsv @@ query ORDER BY ts_rank_cd(tsv, query) DESC, id LIMIT $2`,
        [orQuery(query), CANDIDATES],
      ),
      this.pool.query<Record<string, unknown>>(
        `SELECT id, article_id, title, kind, sku, text FROM help_chunks WHERE embedder = $3
         ORDER BY embedding <=> $1::vector, id LIMIT $2`,
        [vectorLiteral(q!), CANDIDATES, this.embedder.name],
      ),
    ]);
    const chunks = new Map<string, Chunk>();
    for (const r of [...keyword.rows, ...vector.rows]) {
      chunks.set(String(r.id), {
        id: String(r.id),
        articleId: String(r.article_id),
        title: String(r.title),
        kind: r.kind as Chunk["kind"],
        ...(r.sku ? { sku: String(r.sku) } : {}),
        text: String(r.text),
      });
    }
    return fuse(
      chunks,
      keyword.rows.map((r) => String(r.id)),
      vector.rows.map((r) => String(r.id)),
      k,
    );
  }

  async size(): Promise<number> {
    const { rows } = await this.pool.query<{ n: string }>("SELECT count(*) AS n FROM help_chunks");
    return Number(rows[0]?.n ?? 0);
  }
}

/** Customer questions are phrased loosely, so the keyword side matches any of the words (OR), not all. */
export function orQuery(text: string): string {
  const words = text
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s]/gu, " ")
    .split(/\s+/)
    .filter((w) => w.length > 1);
  return words.join(" or ");
}
