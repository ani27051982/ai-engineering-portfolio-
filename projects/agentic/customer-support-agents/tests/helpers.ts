// Author: Animesh Kumar Dubey

/** Shared test wiring: an in-memory service with a fixed clock and sequential ids. */
import { loadSettings, type Settings } from "../src/config.js";
import { MemoryCommerceStore } from "../src/commerce/memory.js";
import { generateDataset } from "../src/commerce/dataset.js";
import type { Dataset, OrderItem, Product, ReturnRecord } from "../src/commerce/types.js";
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

export interface RigOptions {
  model?: ChatModel;
  env?: Record<string, string>;
  dataset?: Dataset;
  bus?: MemoryBus;
}

export async function makeRig(opts: RigOptions = {}): Promise<TestRig> {
  const settings = testSettings(opts.env);
  const store = new MemorySupportStore();
  const commerce = new MemoryCommerceStore(opts.dataset ?? generateDataset({ businessDate: settings.businessDate }));
  const bus = opts.bus ?? new MemoryBus(settings.kafka.topicPrefix);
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

/** A bus that counts as Kafka, so events go through the outbox. `down` makes it refuse to publish. */
export class FakeKafkaBus extends MemoryBus {
  override readonly kind = "kafka" as unknown as "memory";
  down = false;
  override async publish(...args: Parameters<MemoryBus["publish"]>): Promise<void> {
    if (this.down) throw new Error("no broker");
    return super.publish(...args);
  }
}

/** What happens outside this service: the warehouse handles a return, a price changes. */
export interface OutsideWorld {
  setReturn(id: string, status: ReturnRecord["status"]): Promise<void>;
  setPrice(sku: string, cents: number): Promise<void>;
}

export function memoryWorld(store: MemoryCommerceStore): OutsideWorld {
  const s = store as unknown as { returns: ReturnRecord[]; products: Map<string, Product> };
  return {
    setReturn: async (id, status) => void (s.returns.find((r) => r.id === id)!.status = status),
    setPrice: async (sku, cents) => void (s.products.get(sku)!.priceCents = cents),
  };
}

/**
 * The seeded store with four more orders of Ben Carter (cus_0022, moved to the plus tier) that the
 * scenarios do not have: KE-9001 with three items, two of them received back; KE-9002 with two of one
 * item; KE-9003 with an open-box item and headphones, both cheaper today; KE-9004 with three of one item,
 * one of them received back, and a monitor.
 */
export function moneyDataset(): Dataset {
  const d = generateDataset({ businessDate: BUSINESS_DATE });
  const ben = d.customers.find((c) => c.id === "cus_0022")!;
  ben.tier = "plus";
  const at = (days: number) => new Date(Date.parse(BUSINESS_DATE) - days * 86_400_000).toISOString();
  const add = (id: string, items: OrderItem[], returned: string[] = []) => {
    const totalCents = items.reduce((s, i) => s + i.qty * i.unitPriceCents, 0);
    d.orders.push({
      id,
      customerId: ben.id,
      status: "delivered",
      placedAt: at(8),
      deliveredAt: at(5),
      items,
      totalCents,
    });
    d.payments.push({
      id: `pay_${id}`,
      orderId: id,
      method: "card",
      cardLast4: "4242",
      amountCents: totalCents,
      duplicateChargeCents: 0,
      refundedCents: 0,
      capturedAt: at(8),
    });
    returned.forEach((sku, i) =>
      d.returns.push({
        id: `ret_${id.slice(3)}_${i + 1}`,
        orderId: id,
        customerId: ben.id,
        sku,
        qty: 1,
        reason: "changed_mind",
        status: "received",
        createdAt: at(3 - i),
      } satisfies ReturnRecord),
    );
  };
  const item = (sku: string, unitPriceCents: number, qty = 1): OrderItem => ({ sku, name: sku, qty, unitPriceCents });
  add(
    "KE-9001",
    [item("KE-AUD-100", 14_900), item("KE-AUD-300", 5_999), item("KE-AUD-200", 8_900)],
    ["KE-AUD-100", "KE-AUD-300"],
  );
  add("KE-9002", [item("KE-AUD-200", 8_900, 2)]);
  add("KE-9003", [item("KE-OB-100", 12_900), item("KE-AUD-100", 16_900)]);
  add("KE-9004", [item("KE-AUD-200", 8_900, 3), item("KE-MON-100", 32_900)], ["KE-AUD-200"]);
  return d;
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
