// Id generators: random ids with a readable prefix and sequential ids for tests
// and evaluation.
//
// Author: Animesh Kumar Dubey

import { randomBytes } from "node:crypto";

/** Random ids with a readable prefix: conv_3f9c1a2b7d4e5f60. */
export interface IdGenerator {
  next(prefix: string): string;
}

export const randomIds: IdGenerator = { next: (prefix) => `${prefix}_${randomBytes(8).toString("hex")}` };

/** Sequential ids for the evaluation and tests, so two runs produce the same transcript. */
export class SequentialIds implements IdGenerator {
  private n = 0;
  constructor(private readonly namespace = "") {}
  next(prefix: string): string {
    this.n += 1;
    return `${prefix}_${this.namespace}${String(this.n).padStart(6, "0")}`;
  }
}
