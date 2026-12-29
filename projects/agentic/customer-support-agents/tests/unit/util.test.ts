// Tests for hashing, PII masking, the JSON logger, id generators, seeded
// randomness and the clock.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { canonicalJson, safeEqual, sha256 } from "../../src/util/hash.js";
import { maskDeep, maskPii } from "../../src/util/pii.js";
import { cut, storable, storableJson } from "../../src/util/text.js";
import { createLogger } from "../../src/util/logger.js";
import { SequentialIds } from "../../src/util/ids.js";
import { Prng } from "../../src/util/prng.js";
import { businessClock, daysBetween, ManualClock } from "../../src/util/clock.js";

describe("hashing", () => {
  it("serialises objects with sorted keys", () => {
    expect(canonicalJson({ b: 1, a: { d: [2, { y: 1, x: 2 }], c: null } })).toBe(
      '{"a":{"c":null,"d":[2,{"x":2,"y":1}]},"b":1}',
    );
    expect(sha256(canonicalJson({ a: 1, b: 2 }))).toBe(sha256(canonicalJson({ b: 2, a: 1 })));
  });
  it("compares secrets", () => {
    expect(safeEqual("abc", "abc")).toBe(true);
    expect(safeEqual("abc", "abcd")).toBe(false);
  });
});

describe("PII masking", () => {
  it("masks emails, card numbers, phone numbers and labelled postcodes", () => {
    const out = maskPii(
      "mail maya.chen@example.com, card 4111 1111 1111 1111, call +1 415 555 0134, postcode 94107 please",
    );
    expect(out).toContain("m***@example.com");
    expect(out).toContain("**** 1111");
    expect(out).toContain("***34");
    expect(out).toContain("postcode [masked]");
    expect(out).not.toMatch(/maya\.chen|4111 1111|555 0134|94107/);
  });
  it("leaves order numbers and amounts alone", () => {
    expect(maskPii("order KE-1001 refund 149.00 USD")).toBe("order KE-1001 refund 149.00 USD");
  });
  it("leaves dates alone, also before a time, and still masks phone numbers", () => {
    expect(maskPii("ETA 2026-12-05")).toBe("ETA 2026-12-05");
    expect(maskPii("due 2026-12-05 14:00")).toBe("due 2026-12-05 14:00");
    expect(maskPii("call 2026-555-0134")).toBe("call ***34");
  });
  it("cuts text without leaving half a character, and drops what Postgres cannot store", () => {
    expect(cut("ab😀cd", 3)).toBe("ab");
    expect(cut("ab😀cd", 4)).toBe("ab😀");
    expect(storable("a\u0000b\ud83d")).toBe("ab\ufffd");
    expect(storableJson({ a: ["x\u0000", "\udc00"], n: 1 })).toBe('{"a":["x","\ufffd"],"n":1}');
  });
  it("masks nested values and sensitive keys", () => {
    expect(maskDeep({ args: { email: "a@b.co", postcode: "94107", order_id: "KE-1001" }, list: ["x@y.io"] })).toEqual({
      args: { email: "[masked]", postcode: "[masked]", order_id: "KE-1001" },
      list: ["x***@y.io"],
    });
  });
  it("logs JSON lines with PII masked", () => {
    const lines: string[] = [];
    const log = createLogger("info", (l) => lines.push(l));
    log.debug("hidden");
    log.info("verify ben.carter@example.com", { email: "ben.carter@example.com", turn: 2 });
    expect(lines).toHaveLength(1);
    const entry = JSON.parse(lines[0]!) as Record<string, unknown>;
    expect(entry.msg).toBe("verify b***@example.com");
    expect(entry.email).toBe("[masked]");
    expect(entry.turn).toBe(2);
  });
});

describe("ids, random numbers and clocks", () => {
  it("makes sequential ids", () => {
    const ids = new SequentialIds("t_");
    expect([ids.next("conv"), ids.next("msg")]).toEqual(["conv_t_000001", "msg_t_000002"]);
  });
  it("repeats a seeded sequence", () => {
    const a = new Prng(7);
    const b = new Prng(7);
    expect([a.next(), a.next(), a.int(1, 6)]).toEqual([b.next(), b.next(), b.int(1, 6)]);
  });
  it("runs the business clock from BUSINESS_DATE", () => {
    let real = 1_000;
    const clock = businessClock("2026-12-01T12:00:00.000Z", () => real);
    real += 5_000;
    expect(clock.now().toISOString()).toBe("2026-12-01T12:00:05.000Z");
    const manual = new ManualClock("2026-12-01T00:00:00Z");
    manual.advance(86_400_000 * 3);
    expect(daysBetween("2026-12-01T00:00:00Z", manual.now())).toBe(3);
  });
});
