// Random sequences of returns, refunds, adjustments, credits and approvals on the in-memory stores: never
// more paid than the policy allows, never less than what is owed (see tests/money-sequence.ts).
//
// Author: Animesh Kumar Dubey

import { expect, it } from "vitest";
import { MemoryCommerceStore } from "../../src/commerce/memory.js";
import { MemorySupportStore } from "../../src/store/memory.js";
import { MemoryBus } from "../../src/events/bus.js";
import { sequenceRig } from "../sequence-rig.js";
import { memoryWorld } from "../helpers.js";
import { runMoneySequence } from "../money-sequence.js";

it("pays what is owed, once, in 40 random sequences", async () => {
  const seen = { refunds: 0, returned: 0, adjusted: 0, approvals: 0, interrupted: 0 };
  for (let seed = 1; seed <= 40; seed++) {
    const rig = await sequenceRig(seed, async (dataset) => {
      const commerce = new MemoryCommerceStore(dataset);
      const deps = { commerce, store: new MemorySupportStore() };
      return { deps: [deps, deps], world: memoryWorld(commerce), bus: new MemoryBus("t.") };
    });
    const s = await runMoneySequence(seed, rig);
    for (const k of Object.keys(seen) as (keyof typeof seen)[]) seen[k] += s[k];
  }
  // The sequences did meet what they are for.
  for (const n of Object.values(seen)) expect(n).toBeGreaterThan(40);
}, 60_000);
