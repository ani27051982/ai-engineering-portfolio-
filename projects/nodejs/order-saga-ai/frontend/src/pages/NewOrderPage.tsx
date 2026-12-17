// Form for placing an order from a scenario, with editable lines and an
// Idempotency-Key.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';
import { Link } from 'react-router';
import { api, keys } from '../api/orders';
import type { CreateOrderInput } from '../api/types';
import {
  Badge,
  Button,
  Card,
  ErrorState,
  Field,
  inputClass,
  LoadingState,
  PageHeader,
} from '../components/ui';
import { formatCents } from '../lib/money';
import { DEFAULT_SCENARIO, PAYMENT_TOKENS, SCENARIOS } from '../lib/scenarios';

const newKey = () => `ui-${crypto.randomUUID()}`;

type Result = Awaited<ReturnType<typeof api.createOrder>>;

export function NewOrderPage() {
  const queryClient = useQueryClient();
  const catalog = useQuery({ queryKey: keys.catalog, queryFn: api.catalog });
  const [scenarioId, setScenarioId] = useState(DEFAULT_SCENARIO.id);
  const [input, setInput] = useState<CreateOrderInput>(() =>
    structuredClone(DEFAULT_SCENARIO.input),
  );
  const [idempotencyKey, setIdempotencyKey] = useState(newKey);
  const [result, setResult] = useState<Result | null>(null);

  const submit = useMutation({
    mutationFn: () => api.createOrder(input, idempotencyKey),
    onSuccess: async (r) => {
      setResult(r);
      await queryClient.invalidateQueries({ queryKey: ['orders'] });
      await queryClient.invalidateQueries({ queryKey: keys.catalog });
    },
  });

  const pick = (id: string) => {
    const s = SCENARIOS.find((x) => x.id === id);
    if (!s) return;
    setScenarioId(id);
    setInput(structuredClone(s.input));
    setIdempotencyKey(newKey());
    setResult(null);
  };

  const products = catalog.data ?? [];
  const priceOf = (sku: string) => products.find((p) => p.sku === sku)?.priceCents ?? 0;
  const total = input.lines.reduce((sum, l) => sum + l.quantity * priceOf(l.sku), 0);
  const scenario = SCENARIOS.find((s) => s.id === scenarioId);

  const onSubmit = (e: SyntheticEvent) => {
    e.preventDefault();
    submit.mutate();
  };

  const setLine = (i: number, patch: Partial<CreateOrderInput['lines'][number]>) => {
    setInput((prev) => ({
      ...prev,
      lines: prev.lines.map((l, j) => (j === i ? { ...l, ...patch } : l)),
    }));
  };
  const setAddress = (field: keyof CreateOrderInput['shippingAddress'], value: string) => {
    setInput((prev) => ({ ...prev, shippingAddress: { ...prev.shippingAddress, [field]: value } }));
  };

  return (
    <>
      <PageHeader
        title="Place a synthetic order"
        description="Sends POST /orders with an Idempotency-Key. Pick a scenario to see a failure path, the issue agent and its guardrails. All data is synthetic."
      />
      <div className="grid gap-6 lg:grid-cols-3">
        <form onSubmit={onSubmit} className="space-y-6 lg:col-span-2" aria-label="New order">
          <Card title="Scenario">
            <div className="flex flex-wrap gap-2" role="radiogroup" aria-label="Scenario">
              {SCENARIOS.map((s) => (
                <button
                  key={s.id}
                  type="button"
                  role="radio"
                  aria-checked={s.id === scenarioId}
                  onClick={() => {
                    pick(s.id);
                  }}
                  className={`rounded-lg px-3 py-1.5 text-sm font-medium ring-1 ${s.id === scenarioId ? 'bg-blue-600 text-white ring-blue-600' : 'bg-white text-slate-700 ring-slate-300 hover:bg-slate-50'}`}
                >
                  {s.label}
                </button>
              ))}
            </div>
            {scenario && <p className="mt-3 text-sm text-slate-600">Expected: {scenario.expect}</p>}
          </Card>

          <Card title="Lines">
            {catalog.isPending ? (
              <LoadingState label="Loading the catalog" />
            ) : catalog.isError ? (
              <ErrorState error={catalog.error} onRetry={() => void catalog.refetch()} />
            ) : (
              <div className="space-y-3">
                {input.lines.map((line, i) => (
                  <div key={i} className="flex flex-wrap items-end gap-3">
                    <div className="min-w-64 flex-1">
                      <Field label={`Product ${i + 1}`}>
                        <select
                          className={inputClass}
                          value={line.sku}
                          onChange={(e) => {
                            setLine(i, { sku: e.target.value });
                          }}
                        >
                          {products.map((p) => (
                            <option key={p.sku} value={p.sku}>
                              {p.sku}: {p.name}, {formatCents(p.priceCents)} ({p.available} free)
                            </option>
                          ))}
                        </select>
                      </Field>
                    </div>
                    <div className="w-24">
                      <Field label="Quantity">
                        <input
                          className={inputClass}
                          type="number"
                          min={1}
                          max={20}
                          value={line.quantity}
                          onChange={(e) => {
                            setLine(i, { quantity: Number(e.target.value) });
                          }}
                        />
                      </Field>
                    </div>
                    <Button
                      variant="secondary"
                      disabled={input.lines.length === 1}
                      onClick={() => {
                        setInput((prev) => ({
                          ...prev,
                          lines: prev.lines.filter((_, j) => j !== i),
                        }));
                      }}
                    >
                      Remove
                    </Button>
                  </div>
                ))}
                <div className="flex items-center justify-between">
                  <Button
                    variant="secondary"
                    disabled={input.lines.length >= 20 || products.length === 0}
                    onClick={() => {
                      const first = products[0];
                      if (first) {
                        setInput((prev) => ({
                          ...prev,
                          lines: [...prev.lines, { sku: first.sku, quantity: 1 }],
                        }));
                      }
                    }}
                  >
                    Add line
                  </Button>
                  <p className="text-sm text-slate-600">
                    Total at catalog prices:{' '}
                    <span className="font-semibold tabular-nums">{formatCents(total)}</span>
                  </p>
                </div>
              </div>
            )}
          </Card>

          <Card title="Customer, payment and shipping">
            <div className="grid gap-4 sm:grid-cols-2">
              <Field label="Customer id">
                <input
                  className={inputClass}
                  value={input.customerId}
                  maxLength={64}
                  required
                  onChange={(e) => {
                    setInput({ ...input, customerId: e.target.value });
                  }}
                />
              </Field>
              <Field label="Payment token" hint="The simulated card processor decides by token.">
                <select
                  className={inputClass}
                  value={input.paymentToken}
                  onChange={(e) => {
                    setInput({ ...input, paymentToken: e.target.value });
                  }}
                >
                  {PAYMENT_TOKENS.map((t) => (
                    <option key={t.value} value={t.value}>
                      {t.label}
                    </option>
                  ))}
                </select>
              </Field>
              <Field label="Recipient">
                <input
                  className={inputClass}
                  value={input.shippingAddress.name}
                  onChange={(e) => {
                    setAddress('name', e.target.value);
                  }}
                />
              </Field>
              <Field label="Street">
                <input
                  className={inputClass}
                  value={input.shippingAddress.street}
                  onChange={(e) => {
                    setAddress('street', e.target.value);
                  }}
                />
              </Field>
              <Field label="City">
                <input
                  className={inputClass}
                  value={input.shippingAddress.city}
                  onChange={(e) => {
                    setAddress('city', e.target.value);
                  }}
                />
              </Field>
              <Field label="Postal code" hint="00000 makes the carrier fail on every attempt.">
                <input
                  className={inputClass}
                  value={input.shippingAddress.postalCode}
                  onChange={(e) => {
                    setAddress('postalCode', e.target.value);
                  }}
                />
              </Field>
              <Field label="Country (ISO code)">
                <input
                  className={inputClass}
                  value={input.shippingAddress.country}
                  maxLength={2}
                  onChange={(e) => {
                    setAddress('country', e.target.value.toUpperCase());
                  }}
                />
              </Field>
              <Field
                label="Customer note (optional)"
                hint="A note is classified by the issue agent."
              >
                <input
                  className={inputClass}
                  value={input.note ?? ''}
                  maxLength={500}
                  onChange={(e) => {
                    const note = e.target.value;
                    setInput((prev) => {
                      const next = { ...prev };
                      if (note) next.note = note;
                      else delete next.note;
                      return next;
                    });
                  }}
                />
              </Field>
            </div>
          </Card>

          <div className="flex flex-wrap items-center gap-3">
            <Button type="submit" disabled={submit.isPending || catalog.isPending}>
              {submit.isPending ? 'Placing...' : 'Place order'}
            </Button>
            <span className="text-xs text-slate-500">
              Idempotency-Key <code className="font-mono">{idempotencyKey}</code>
            </span>
            <Button
              variant="secondary"
              onClick={() => {
                setIdempotencyKey(newKey());
                setResult(null);
              }}
            >
              New key
            </Button>
          </div>
        </form>

        <div className="space-y-4">
          <Card title="Result">
            {submit.isError ? (
              <ErrorState error={submit.error} />
            ) : result === null ? (
              <p className="text-sm text-slate-500">
                Submit to create the order. Submitting again with the same key replays it; a
                different body under the same key is a 409.
              </p>
            ) : (
              <OrderResult result={result} />
            )}
          </Card>
        </div>
      </div>
    </>
  );
}

function OrderResult({ result }: { result: Result }) {
  const { status, body, replayed } = result;
  if (status === 201 || status === 200) {
    return (
      <div className="space-y-2 text-sm">
        <p className="flex items-center gap-2">
          <Badge tone="green">HTTP {status}</Badge>
          {replayed ? (
            <Badge tone="amber">idempotent replay</Badge>
          ) : (
            <Badge tone="blue">created</Badge>
          )}
        </p>
        <p>
          Order{' '}
          <Link
            className="font-mono font-semibold text-blue-700 hover:underline"
            to={`/orders/${body.orderId}`}
          >
            {body.orderId}
          </Link>{' '}
          is <span className="font-medium">{body.status}</span>.
        </p>
        {body.traceId && (
          <p className="font-mono text-xs break-all text-slate-500">trace {body.traceId}</p>
        )}
        <Link className="inline-block text-blue-700 hover:underline" to={`/orders/${body.orderId}`}>
          Follow the saga
        </Link>
      </div>
    );
  }
  return (
    <div className="space-y-2 text-sm" role="alert">
      <Badge tone={status === 409 ? 'amber' : 'red'}>HTTP {status}</Badge>
      <p className="text-slate-800">{body.error ?? 'The order was not accepted'}</p>
      {body.issues && (
        <ul className="list-disc pl-5 text-slate-700">
          {body.issues.map((i) => (
            <li key={`${i.path}-${i.message}`}>
              <code className="font-mono">{i.path}</code>: {i.message}
            </li>
          ))}
        </ul>
      )}
      {'orderId' in body && body.orderId && (
        <p>
          The key belongs to{' '}
          <Link className="font-mono text-blue-700 hover:underline" to={`/orders/${body.orderId}`}>
            {body.orderId}
          </Link>
          .
        </p>
      )}
    </div>
  );
}
