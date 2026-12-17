// OpenTelemetry helpers that start spans with explicit parents and carry W3C
// traceparent headers.
//
// Author: Animesh Kumar Dubey

import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  TraceFlags,
  isSpanContextValid,
  trace,
  type Attributes,
  type Context,
  type Span,
  type Tracer,
} from "@opentelemetry/api";
import {
  BasicTracerProvider,
  ConsoleSpanExporter,
  SimpleSpanProcessor,
  type SpanExporter,
} from "@opentelemetry/sdk-trace-base";

/**
 * Tracing without a global context manager: every span gets its parent context passed in
 * explicitly, and the parent of a message consumer is rebuilt from the W3C traceparent stored
 * in the message headers. That keeps propagation visible in the code and test runs isolated.
 */
export interface Telemetry {
  tracer: Tracer;
  provider: BasicTracerProvider;
}

export function createTelemetry(options: { exporter?: SpanExporter; console?: boolean } = {}): Telemetry {
  const exporters: SpanExporter[] = [];
  if (options.exporter) exporters.push(options.exporter);
  if (options.console) exporters.push(new ConsoleSpanExporter());
  const provider = new BasicTracerProvider({
    spanProcessors: exporters.map((exporter) => new SimpleSpanProcessor(exporter)),
  });
  return { provider, tracer: provider.getTracer("order-saga-ai", "1.0.0") };
}

const TRACEPARENT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;

/** W3C trace context header for the span in ctx, or undefined if there is none. */
export function injectTraceparent(ctx: Context): string | undefined {
  const span = trace.getSpan(ctx);
  if (!span) return undefined;
  const sc = span.spanContext();
  if (!isSpanContextValid(sc)) return undefined;
  const flags = (sc.traceFlags & 0xff).toString(16).padStart(2, "0");
  return `00-${sc.traceId}-${sc.spanId}-${flags}`;
}

/** Parent context from a traceparent header; malformed or missing headers start a new trace. */
export function extractTraceparent(header: string | undefined): Context {
  const match = header ? TRACEPARENT.exec(header.trim().toLowerCase()) : null;
  if (!match) return ROOT_CONTEXT;
  const [, traceId, spanId, flags] = match as unknown as [string, string, string, string];
  const spanContext = { traceId, spanId, traceFlags: parseInt(flags, 16) as TraceFlags, isRemote: true };
  if (!isSpanContextValid(spanContext)) return ROOT_CONTEXT;
  return trace.setSpanContext(ROOT_CONTEXT, spanContext);
}

/** Starts a span under parent and returns it with the context that has it active. */
export function startSpan(
  tracer: Tracer,
  name: string,
  parent: Context,
  kind: SpanKind = SpanKind.INTERNAL,
  attributes: Attributes = {},
): { span: Span; ctx: Context } {
  const span = tracer.startSpan(name, { kind, attributes }, parent);
  return { span, ctx: trace.setSpan(parent, span) };
}

/** Runs fn inside a child span, recording errors and ending the span either way. */
export async function inSpan<T>(
  tracer: Tracer,
  name: string,
  parent: Context,
  kind: SpanKind,
  attributes: Attributes,
  fn: (ctx: Context, span: Span) => Promise<T> | T,
): Promise<T> {
  const { span, ctx } = startSpan(tracer, name, parent, kind, attributes);
  try {
    return await fn(ctx, span);
  } catch (err) {
    span.recordException(err as Error);
    span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
    throw err;
  } finally {
    span.end();
  }
}

export { SpanKind };
