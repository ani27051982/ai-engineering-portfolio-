// Author: Animesh Kumar Dubey

/** Shared test wiring: an in-memory service with a fixed clock and sequential ids. */
import { loadSettings, type Settings } from "../src/config.js";
import { MemoryCommerceStore } from "../src/commerce/memory.js";
import { generateDataset } from "../src/commerce/dataset.js";
import { MemoryHelpCenter } from "../src/helpcenter/search.js";
import { HashingEmbedder } from "../src/helpcenter/text.js";
import { InMemoryCustomerMemory } from "../src/agents/memory.js";
import { MemorySupportStore } from "../src/store/memory.js";
import { MemoryPlatform } from "../src/platform/memory.js";
import { MemoryBus } from "../src/events/bus.js";
import { ManualClock } from "../src/util/clock.js";
import { SequentialIds } from "../src/util/ids.js";
import { silentLogger } from "../src/util/logger.js";
import { StandInModel } from "../src/llm/standin.js";
import type { ChatModel, ModelRequest, ModelResponse } from "../src/llm/types.js";
import { SupportService } from "../src/service.js";

export const BUSINESS_DATE = "2026-12-01T12:00:00.000Z";
const embedder = new HashingEmbedder();
let helpCache: Promise<MemoryHelpCenter> | undefined;
export const sharedHelp = () => (helpCache ??= MemoryHelpCenter.build(embedder));

export function testSettings(env: Record<string, string> = {}): Settings {
  return loadSettings({ LOG_LEVEL: "silent", BUSINESS_DATE, ...env });
}

export interface TestRig {
  service: SupportService;
  store: MemorySupportStore;
  commerce: MemoryCommerceStore;
  bus: MemoryBus;
  platform: MemoryPlatform;
  clock: ManualClock;
  settings: Settings;
}

export async function makeRig(opts: { model?: ChatModel; env?: Record<string, string> } = {}): Promise<TestRig> {
  const settings = testSettings(opts.env);
  const store = new MemorySupportStore();
  const commerce = new MemoryCommerceStore(generateDataset({ businessDate: settings.businessDate }));
  const bus = new MemoryBus(settings.kafka.topicPrefix);
  const clock = new ManualClock(settings.businessDate);
  const platform = new MemoryPlatform(() => clock.now().getTime());
  const service = new SupportService({
    settings,
    store,
    commerce,
    help: await sharedHelp(),
    memory: new InMemoryCustomerMemory(embedder),
    platform,
    bus,
    model: opts.model ?? new StandInModel(),
    embedder,
    clock,
    ids: new SequentialIds(),
    log: silentLogger,
  });
  return { service, store, commerce, bus, platform, clock, settings };
}

type Reply = Partial<ModelResponse> | ((req: ModelRequest) => Partial<ModelResponse>);

/**
 * A scripted model: answers the supervisor with `route`, every specialist call with the next queued
 * reply, and the handoff agent with a fixed summary. Records every request.
 */
export class ScriptedModel implements ChatModel {
  readonly provider = "scripted";
  readonly model = "scripted test model";
  readonly isStandIn = true;
  readonly requests: ModelRequest[] = [];
  constructor(
    private readonly queue: Reply[],
    private readonly route: Record<string, unknown> = {
      intent: "orders_shipping",
      route: "orders",
      language: "en",
      sentiment: "neutral",
      injection_suspected: false,
      confidence: 0.9,
    },
  ) {}

  async complete(req: ModelRequest): Promise<ModelResponse> {
    this.requests.push(req);
    const usage = { inputTokens: 10, outputTokens: 10 };
    if (req.agent === "supervisor") return { text: JSON.stringify(this.route), toolCalls: [], usage };
    if (req.agent === "handoff") {
      return {
        text: JSON.stringify({
          summary: "Customer needs a person.",
          customer: "unverified",
          verified: false,
          intent: "unclear",
          orders: [],
          evidence: [],
          attempted: [],
          recommended_next_step: "Reply to the customer.",
          priority: "normal",
        }),
        toolCalls: [],
        usage,
      };
    }
    const next = this.queue.shift() ?? { text: JSON.stringify({ reply: "Done.", status: "resolved", citations: [] }) };
    const r = typeof next === "function" ? next(req) : next;
    return { toolCalls: [], usage, ...r };
  }
}

export const toolCall = (name: string, args: unknown, id = `c_${name}`): Partial<ModelResponse> => ({
  toolCalls: [{ id, name, arguments: args }],
});
export const finalText = (
  reply: string,
  status: "resolved" | "needs_customer" | "handoff" = "resolved",
): Partial<ModelResponse> => ({
  text: JSON.stringify({ reply, status, citations: [] }),
});

export function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...headers } });
}
