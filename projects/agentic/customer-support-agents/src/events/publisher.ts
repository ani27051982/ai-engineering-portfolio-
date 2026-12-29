// Author: Animesh Kumar Dubey

/**
 * Events about what the agents did. With Kafka configured they go through the outbox table: written
 * with the action's result, sent afterwards, and kept until the broker has them. Delivery is at least
 * once; the event id is derived from the action or the turn, so a consumer can drop a repeat. Without
 * Kafka the in-memory bus gets them directly.
 */
import type { ActionRecord, Conversation, OutboxEvent, SupportStore } from "../store/types.js";
import type { ConversationState } from "../agents/state.js";
import type { Logger } from "../util/logger.js";
import { maskPii } from "../util/pii.js";
import type { EventBus } from "./bus.js";
import { EVENT_SCHEMAS } from "./schemas.js";

/** How long a turn waits for the broker before it leaves the events to the next attempt. */
const FLUSH_WAIT_MS = 1_000;

export function actionExecuted(a: ActionRecord, at: string, approvedBy?: string): OutboxEvent {
  return {
    id: `evt_${a.id}`,
    topic: "action.executed",
    key: a.conversationId,
    payload: EVENT_SCHEMAS["action.executed"].parse({
      event_type: "support.action.executed",
      schema_version: 1,
      event_id: `evt_${a.id}`,
      conversation_id: a.conversationId,
      action_id: a.id,
      tool: a.tool,
      agent: a.agent,
      ...(typeof a.args.amount_cents === "number" ? { amount_cents: a.args.amount_cents } : {}),
      idempotency_key: a.idempotencyKey,
      ...(approvedBy ? { approved_by: maskPii(approvedBy) } : {}),
      executed_at: at,
    }),
  };
}

/** `cause` names what closed the conversation (a turn or an approval), so a repeat has the same id. */
export function conversationResolved(
  conv: Pick<Conversation, "id">,
  state: ConversationState,
  cause: string,
  at: string,
): OutboxEvent {
  const id = `evt_${conv.id}_${cause}`;
  return {
    id,
    topic: "conversation.resolved",
    key: conv.id,
    payload: EVENT_SCHEMAS["conversation.resolved"].parse({
      event_type: "support.conversation.resolved",
      schema_version: 1,
      event_id: id,
      conversation_id: conv.id,
      status: state.status,
      ...(state.intent ? { intent: state.intent } : {}),
      turns: state.turn,
      actions_executed: state.actionsExecuted,
      resolved_at: at,
    }),
  };
}

export class EventPublisher {
  private running?: Promise<void>;
  private again = false;

  constructor(
    private readonly store: SupportStore,
    private readonly bus: EventBus,
    private readonly log: Logger,
    /** Kafka is configured. A process that is not connected to it (the CLI's chat) leaves the events to one that is. */
    readonly durable: boolean,
  ) {}

  /** The event to store together with an action's result, or nothing when there is no outbox to fill. */
  stored(e: OutboxEvent): OutboxEvent | undefined {
    return this.durable ? e : undefined;
  }

  /** Call after the action's result is stored. */
  async actionDone(e: OutboxEvent): Promise<void> {
    if (this.durable) await this.flush();
    else await this.direct(e);
  }

  async publish(e: OutboxEvent): Promise<void> {
    if (!this.durable) return this.direct(e);
    await this.store.enqueueEvent(e);
    await this.flush();
  }

  private async direct(e: OutboxEvent): Promise<void> {
    await this.bus
      .publish(e.topic, e.key, e.payload, e.key)
      .catch((err: Error) => this.log.warn(`could not publish ${e.topic}`, { error: err.message, key: e.key }));
  }

  /** Starts sending what waits, and gives it a moment; a slow or absent broker does not hold the turn up. */
  private async flush(): Promise<void> {
    if (this.bus.kind !== "kafka") return;
    let timer: NodeJS.Timeout | undefined;
    const enough = new Promise<void>((resolve) => (timer = setTimeout(resolve, FLUSH_WAIT_MS)));
    await Promise.race([this.drain(), enough]);
    clearTimeout(timer);
  }

  /** Sends every waiting event. Never throws: what could not be sent stays for the next call. */
  drain(): Promise<void> {
    if (this.bus.kind !== "kafka") return Promise.resolve();
    this.again = true;
    this.running ??= this.loop().finally(() => (this.running = undefined));
    return this.running;
  }

  private async loop(): Promise<void> {
    try {
      let sent = 0;
      while (this.again || sent > 0) {
        this.again = false;
        sent = await this.store.drainEvents((e) => this.bus.publish(e.topic, e.key, e.payload, e.key));
      }
    } catch (err) {
      this.log.warn("events are waiting in the outbox", { error: (err as Error).message });
    }
  }
}
