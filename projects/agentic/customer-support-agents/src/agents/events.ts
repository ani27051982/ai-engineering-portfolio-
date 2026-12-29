// Author: Animesh Kumar Dubey

/** Events a turn emits: streamed to the customer (SSE), to the console (Redis pub/sub) and partly kept in the trace. */
export type AgentEvent =
  | { type: "turn.started"; turn: number; resumed: boolean }
  | { type: "agent"; agent: string; label: string }
  | { type: "route"; intent: string; route: string; language: string; sentiment: string; injection_suspected: boolean }
  | { type: "tool.call"; agent: string; tool: string; args?: unknown }
  | { type: "tool.result"; agent: string; tool: string; outcome: string; flagged?: boolean }
  | { type: "policy"; agent: string; tool: string; outcome: string; rules: string[]; reasons: string[] }
  | { type: "approval.requested"; approval_id: string; tool: string; amount_cents: number }
  | { type: "handoff"; reason?: string; priority?: string }
  | { type: "typing"; agent: string }
  | { type: "token"; text: string }
  | { type: "reply"; agent: string; text: string; status: string }
  | { type: "done"; status: string; turn: number }
  | { type: "error"; message: string };

/**
 * An event as the customer's own stream shows it. How the supervisor judged the message, which policy
 * rules fired, a fraud flag or the reason for a handoff are for the console only.
 */
export function publicEvent(e: AgentEvent): AgentEvent | undefined {
  switch (e.type) {
    case "route":
    case "policy":
      return undefined;
    case "tool.call":
      return { type: e.type, agent: e.agent, tool: e.tool };
    case "tool.result":
      return { type: e.type, agent: e.agent, tool: e.tool, outcome: e.outcome };
    case "handoff":
      return { type: e.type };
    default:
      return e;
  }
}

export interface EventSink {
  emit(event: AgentEvent): void | Promise<void>;
}

export const nullSink: EventSink = { emit: () => undefined };

export class CollectingSink implements EventSink {
  readonly events: AgentEvent[] = [];
  emit(event: AgentEvent): void {
    this.events.push(event);
  }
}

export const AGENT_LABELS: Record<string, string> = {
  supervisor: "Supervisor",
  orders: "Orders and shipping agent",
  returns: "Returns and refunds agent",
  technical: "Technical support agent",
  billing: "Billing agent",
  handoff: "Handoff agent",
  policy: "Policy checker",
};
