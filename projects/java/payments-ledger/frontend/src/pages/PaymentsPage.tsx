// Payments: a filterable list with state badges, and a form that creates a payment (authorize,
// or authorize and capture) with an Idempotency-Key.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router';

import { createPayment, listMerchants, listPayments } from '../api/client';
import { PAYMENT_STATES, type Currency, type NewPayment } from '../api/types';
import { Money, StateBadge } from '../components/Badges';
import { MutationResult } from '../components/MutationResult';
import {
  buttonClass,
  Card,
  ErrorPanel,
  Field,
  inputClass,
  Spinner,
  tdClass,
  thClass,
} from '../components/ui';
import { dateTime, label, parseMajor } from '../lib/format';
import { useMay } from '../lib/session';
import { useIdempotentAction } from '../lib/useIdempotentAction';

const CURRENCIES: Currency[] = ['USD', 'EUR', 'GBP', 'INR'];

function NewPaymentForm() {
  const merchants = useQuery({ queryKey: ['merchants'], queryFn: listMerchants });
  const navigate = useNavigate();
  const [merchant, setMerchant] = useState('');
  const [amount, setAmount] = useState('');
  const [currency, setCurrency] = useState<Currency>('USD');
  const [customer, setCustomer] = useState('');
  const [capture, setCapture] = useState(false);
  const create = useIdempotentAction((body: NewPayment, key: string) => createPayment(body, key), {
    prefix: 'ui-pay',
  });
  const minor = parseMajor(amount);
  const merchantId = merchant || merchants.data?.[0]?.id || '';

  function submit(e: SubmitEvent) {
    e.preventDefault();
    if (!minor || !merchantId) return;
    create.mutate(
      {
        merchant_id: merchantId,
        amount: minor,
        currency,
        customer_ref: customer || 'ui-customer',
        description: 'created in the web UI',
        capture,
      },
      { onSuccess: (r) => void navigate(`/payments/${r.body.id}`) },
    );
  }

  return (
    <Card title="New payment">
      {merchants.isError && <ErrorPanel error={merchants.error} />}
      <form onSubmit={submit} className="grid gap-3 sm:grid-cols-5 sm:items-end">
        <Field label="Merchant">
          <select
            className={inputClass}
            value={merchantId}
            onChange={(e) => setMerchant(e.target.value)}
          >
            {merchants.data?.map((m) => (
              <option key={m.id} value={m.id}>
                {m.name}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Amount" hint={amount && !minor ? 'e.g. 12.50' : undefined}>
          <input
            className={inputClass}
            inputMode="decimal"
            placeholder="25.00"
            value={amount}
            onChange={(e) => setAmount(e.target.value)}
          />
        </Field>
        <Field label="Currency">
          <select
            className={inputClass}
            value={currency}
            onChange={(e) => setCurrency(e.target.value as Currency)}
          >
            {CURRENCIES.map((c) => (
              <option key={c}>{c}</option>
            ))}
          </select>
        </Field>
        <Field label="Customer ref">
          <input
            className={inputClass}
            placeholder="cust-001"
            value={customer}
            onChange={(e) => setCustomer(e.target.value)}
          />
        </Field>
        <div className="flex items-center gap-3">
          <label className="flex items-center gap-1 text-sm text-slate-700">
            <input
              type="checkbox"
              checked={capture}
              onChange={(e) => setCapture(e.target.checked)}
            />
            capture
          </label>
          <button className={buttonClass} disabled={!minor || !merchantId || create.isPending}>
            {create.isPending ? 'Sending…' : 'Create'}
          </button>
        </div>
      </form>
      <MutationResult data={create.data} error={create.error} what="Create payment" />
    </Card>
  );
}

export function PaymentsPage() {
  const mayCreate = useMay('payments-operator');
  const [params, setParams] = useSearchParams();
  const state = params.get('state') ?? '';
  const merchantId = params.get('merchant_id') ?? '';
  const merchants = useQuery({ queryKey: ['merchants'], queryFn: listMerchants });
  const payments = useQuery({
    queryKey: ['payments', state, merchantId],
    queryFn: () => listPayments({ state, merchantId, limit: 200 }),
  });

  function setFilter(name: string, value: string) {
    const next = new URLSearchParams(params);
    if (value) next.set(name, value);
    else next.delete(name);
    setParams(next);
  }

  return (
    <div className="space-y-6">
      {mayCreate && <NewPaymentForm />}
      <Card
        title="Payments"
        actions={
          <div className="flex gap-2">
            <select
              aria-label="Filter by state"
              className={inputClass}
              value={state}
              onChange={(e) => setFilter('state', e.target.value)}
            >
              <option value="">all states</option>
              {PAYMENT_STATES.map((s) => (
                <option key={s} value={s}>
                  {label(s)}
                </option>
              ))}
            </select>
            <select
              aria-label="Filter by merchant"
              className={inputClass}
              value={merchantId}
              onChange={(e) => setFilter('merchant_id', e.target.value)}
            >
              <option value="">all merchants</option>
              {merchants.data?.map((m) => (
                <option key={m.id} value={m.id}>
                  {m.name}
                </option>
              ))}
            </select>
          </div>
        }
      >
        {payments.isPending && <Spinner label="Loading payments" />}
        {payments.isError && <ErrorPanel error={payments.error} />}
        {payments.data?.length === 0 && (
          <p className="text-sm text-slate-600">
            No payments yet. {mayCreate ? 'Create one above or run' : 'Run'}{' '}
            <code className="font-mono">make demo</code>.
          </p>
        )}
        {payments.data && payments.data.length > 0 && (
          <div className="overflow-x-auto">
            <table className="min-w-full divide-y divide-slate-200 text-sm">
              <thead>
                <tr>
                  <th className={thClass}>Payment</th>
                  <th className={thClass}>Merchant</th>
                  <th className={`${thClass} text-right`}>Amount</th>
                  <th className={thClass}>State</th>
                  <th className={`${thClass} text-right`}>Refunded</th>
                  <th className={thClass}>Created</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {payments.data.map((p) => (
                  <tr key={p.id}>
                    <td className={tdClass}>
                      <Link
                        className="font-mono text-xs text-brand-700 underline"
                        to={`/payments/${p.id}`}
                      >
                        {p.id}
                      </Link>
                    </td>
                    <td className={tdClass}>{p.merchant_id}</td>
                    <td className={`${tdClass} text-right`}>
                      <Money minor={p.amount} currency={p.currency} />
                    </td>
                    <td className={tdClass}>
                      <StateBadge state={p.state} />
                    </td>
                    <td className={`${tdClass} text-right`}>
                      {p.refunded_amount > 0 ? (
                        <Money minor={p.refunded_amount} currency={p.currency} />
                      ) : (
                        <span className="text-slate-400">-</span>
                      )}
                    </td>
                    <td className={`${tdClass} text-xs text-slate-500`}>
                      {dateTime(p.created_at)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-2 text-xs text-slate-500">
              {payments.data.length} shown, newest first.
            </p>
          </div>
        )}
      </Card>
    </div>
  );
}
