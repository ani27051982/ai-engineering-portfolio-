// Tests for help centre content, text processing, BM25, embeddings and hybrid
// search in memory.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { allArticles } from "../../src/helpcenter/articles.js";
import { Bm25, chunkArticles, cosine, HashingEmbedder, rrf, stem, tokenize } from "../../src/helpcenter/text.js";
import { fuse, MemoryHelpCenter } from "../../src/helpcenter/search.js";
import { orQuery } from "../../src/helpcenter/postgres.js";

const embedder = new HashingEmbedder();

describe("help centre content", () => {
  it("has about forty articles of three kinds, with unique ids", () => {
    const articles = allArticles();
    expect(articles.length).toBeGreaterThanOrEqual(38);
    expect(new Set(articles.map((a) => a.id)).size).toBe(articles.length);
    expect(new Set(articles.map((a) => a.kind))).toEqual(new Set(["policy", "manual", "community"]));
  });
  it("chunks one paragraph per chunk with stable ids", () => {
    const chunks = chunkArticles(allArticles());
    expect(chunks.length).toBeGreaterThanOrEqual(allArticles().length);
    expect(chunks[0]!.id).toMatch(/^[a-z0-9-]+#1$/);
  });
});

describe("text processing", () => {
  it("tokenises, drops stop words and stems", () => {
    expect(tokenize("The laptop is not charging!")).toEqual(["laptop", "charg"]);
    expect(stem("batteries")).toBe("battery");
    expect(stem("pairing")).toBe("pair");
  });
  it("embeds deterministically into a unit vector of 384 dimensions", async () => {
    const [a, b] = await embedder.embed(["Earbuds will not pair", "Earbuds will not pair"]);
    expect(a).toHaveLength(384);
    expect(a).toEqual(b);
    expect(cosine(a!, a!)).toBeCloseTo(1, 6);
    const [c] = await embedder.embed(["thermostat wiring"]);
    expect(cosine(a!, c!)).toBeLessThan(0.3);
  });
  it("fuses rankings with reciprocal rank fusion", () => {
    const scores = rrf(
      [
        ["a", "b", "c"],
        ["b", "a"],
      ],
      60,
    );
    expect(scores.get("a")).toBeCloseTo(1 / 61 + 1 / 62, 10);
    expect([...scores.entries()].sort((x, y) => y[1] - x[1])[0]![0]).toMatch(/a|b/);
    expect(scores.get("c")).toBeCloseTo(1 / 63, 10);
  });
  it("ranks the matching document first with BM25", () => {
    const bm = new Bm25([
      { id: "1", text: "thermostat C wire power adapter" },
      { id: "2", text: "earbuds pairing case light" },
    ]);
    expect(bm.search("c wire for my thermostat", 5)[0]?.id).toBe("1");
    expect(bm.search("unrelated words entirely", 5)).toEqual([]);
  });
  it("reports both ranks for a fused hit", () => {
    const chunk = { id: "x#1", articleId: "x", title: "X", kind: "policy" as const, text: "t" };
    const hits = fuse(new Map([[chunk.id, chunk]]), ["x#1"], ["x#1"], 3);
    expect(hits[0]).toMatchObject({ chunkId: "x#1", keywordRank: 1, vectorRank: 1 });
  });
  it("builds an OR query for Postgres full-text search", () => {
    expect(orQuery("Laptop won't charge!")).toBe("laptop or won or charge");
  });
});

describe("hybrid search in memory", () => {
  it.each([
    ["My Strata 14 laptop will not charge", "man-ke-lap-100"],
    ["Lumen TV says no signal on HDMI", "man-ke-tv"],
    ["Does the Hearth thermostat need a C wire?", "man-ke-sh-100"],
    ["I was charged twice", "hc-duplicate-charges"],
    ["how long do refunds take to show up", "hc-refund-timing"],
  ])("finds the right article for %s", async (query, prefix) => {
    const help = await MemoryHelpCenter.build(embedder);
    const hits = await help.search(query, 4);
    expect(hits.some((h) => h.articleId.startsWith(prefix))).toBe(true);
    expect(hits[0]!.score).toBeGreaterThan(0);
  });
});
