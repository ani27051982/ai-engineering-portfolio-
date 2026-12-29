// Two services on shared stores with a plan-following model, for the random money sequences.
//
// Author: Animesh Kumar Dubey

import { InMemoryCustomerMemory } from "../src/agents/memory.js";
import type { CommerceStore, Dataset } from "../src/commerce/types.js";
import type { EventBus } from "../src/events/bus.js";
import { HashingEmbedder } from "../src/helpcenter/text.js";
import { MemoryPlatform } from "../src/platform/memory.js";
import { SupportService } from "../src/service.js";
import type { SupportStore } from "../src/store/types.js";
import { ManualClock } from "../src/util/clock.js";
import { randomIds } from "../src/util/ids.js";
import { silentLogger } from "../src/util/logger.js";
import { Prng } from "../src/util/prng.js";
import { BUSINESS_DATE, sharedHelp, testSettings, type OutsideWorld } from "./helpers.js";
import {
  faulty,
  FAULTY_COMMERCE,
  FAULTY_STORE,
  PlanModel,
  sequenceDataset,
  type SequenceRig,
} from "./money-sequence.js";

interface Stores {
  commerce: CommerceStore;
  store: SupportStore;
}

/** `make` loads the dataset and returns the stores as each of the two services sees them. */
export async function sequenceRig(
  seed: number,
  make: (dataset: Dataset) => Promise<{ deps: [Stores, Stores]; world: OutsideWorld; bus: EventBus }>,
): Promise<SequenceRig> {
  const dataset = sequenceDataset(new Prng(seed));
  const { deps, world, bus } = await make(dataset);
  const settings = testSettings({ MAX_VERIFICATION_FAILURES_PER_DAY: "100000", MESSAGES_PER_MINUTE: "1000" });
  const clock = new ManualClock(BUSINESS_DATE);
  const platform = new MemoryPlatform();
  const embedder = new HashingEmbedder();
  const faults = { rate: 0.04, rng: new Prng(seed + 1_000_000) };
  const help = await sharedHelp();
  const service = (d: Stores) =>
    new SupportService({
      settings,
      commerce: faulty(d.commerce, faults, FAULTY_COMMERCE),
      store: faulty(d.store, faults, FAULTY_STORE),
      help,
      memory: new InMemoryCustomerMemory(embedder),
      platform,
      bus,
      model: new PlanModel(),
      embedder,
      clock,
      ids: randomIds,
      log: silentLogger,
    });
  return {
    dataset,
    services: [service(deps[0]), service(deps[1])],
    commerce: deps[0].commerce,
    store: deps[0].store,
    world,
    clock,
    faults,
  };
}
