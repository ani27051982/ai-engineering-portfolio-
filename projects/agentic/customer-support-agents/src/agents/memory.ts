// Author: Animesh Kumar Dubey

/** Long-term customer memory: short notes about preferences and past issues, recalled by similarity. */
import type pg from "pg";
import type { Embedder } from "../helpcenter/text.js";
import { cosine } from "../helpcenter/text.js";
import { storable } from "../util/text.js";

export interface MemoryNote {
  customerId: string;
  kind: "preference" | "prior_issue";
  text: string;
  createdAt: string;
}

export interface CustomerMemory {
  /** A note the customer already has (a repeated step) is not stored again. */
  remember(note: MemoryNote): Promise<void>;
  recall(customerId: string, query: string, k?: number): Promise<MemoryNote[]>;
}

export class InMemoryCustomerMemory implements CustomerMemory {
  private readonly notes: (MemoryNote & { vector: number[] })[] = [];
  constructor(private readonly embedder: Embedder) {}

  async remember(note: MemoryNote): Promise<void> {
    if (this.notes.some((n) => n.customerId === note.customerId && n.kind === note.kind && n.text === note.text))
      return;
    const [vector] = await this.embedder.embed([note.text]);
    this.notes.push({ ...note, vector: vector! });
  }

  async recall(customerId: string, query: string, k = 3): Promise<MemoryNote[]> {
    const [q] = await this.embedder.embed([query]);
    return this.notes
      .filter((n) => n.customerId === customerId)
      .map((n) => ({ n, s: cosine(q!, n.vector) }))
      .sort((a, b) => b.s - a.s || b.n.createdAt.localeCompare(a.n.createdAt))
      .slice(0, k)
      .map(({ n }) => ({ customerId: n.customerId, kind: n.kind, text: n.text, createdAt: n.createdAt }));
  }
}

/** Long-term memory in Postgres (customer_memory, pgvector): notes survive restarts and replicas. */
export class PostgresCustomerMemory implements CustomerMemory {
  constructor(
    private readonly pool: pg.Pool,
    private readonly embedder: Embedder,
  ) {}

  async remember(note: MemoryNote): Promise<void> {
    const [vector] = await this.embedder.embed([note.text]);
    await this.pool.query(
      `INSERT INTO customer_memory (customer_id, kind, text, embedding, created_at)
       SELECT $1::text, $2::text, $3::text, $4::vector, $5::timestamptz
       WHERE NOT EXISTS (SELECT 1 FROM customer_memory WHERE customer_id = $1 AND kind = $2 AND text = $3)`,
      [note.customerId, note.kind, storable(note.text), `[${vector!.join(",")}]`, note.createdAt],
    );
  }

  async recall(customerId: string, query: string, k = 3): Promise<MemoryNote[]> {
    const [q] = await this.embedder.embed([query]);
    const { rows } = await this.pool.query<{
      customer_id: string;
      kind: MemoryNote["kind"];
      text: string;
      created_at: Date;
    }>(
      `SELECT customer_id, kind, text, created_at FROM customer_memory WHERE customer_id = $1
       ORDER BY embedding <=> $2::vector, created_at DESC LIMIT $3`,
      [customerId, `[${q!.join(",")}]`, k],
    );
    return rows.map((r) => ({
      customerId: r.customer_id,
      kind: r.kind,
      text: r.text,
      createdAt: r.created_at.toISOString(),
    }));
  }
}
