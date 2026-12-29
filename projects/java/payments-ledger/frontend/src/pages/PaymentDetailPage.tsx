// One payment: amounts, the actions its state allows (capture, void, refund), the state
// timeline, and the double-entry postings of every ledger transaction it caused.
//
// Author: Animesh Kumar Dubey

import { useQueries, useQuery } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link, useParams } from 'react-router';

import {
  capturePayment,
  getPayment,
  getTransaction,
  refundPayment,
  voidPayment,
} from '../api/client';
import type { LedgerTransaction, Payment } from '../api/types';
import { Money, StateBadge } from '../components/Badges';
import { MutationResult } from '../components/MutationResult';
import {
  Badge,
  buttonClass,
  Card,
  ErrorPanel,
  inputClass,
  secondaryButtonClass,
  Spinner,
  tdClass,
  thClass,
} from '../components/ui';
import { dateTime, label, money, parseMajor } from '../lib/format';
import { useMay } from '../lib/session';
import { useIdempotentAction } from '../lib/useIdempotentAction';

function Amounts({ p }: { p: Payment }) {
  const rows: [string, number][] = [
    ['Authorized', p.authorized_amount],
    ['Captured', p.captured_amount],
    ['Fee', p.fee_amount],
    ['Refunded', p.refunded_amount],
    ['Refundable', p.refundable_amount],
    ['Settled', p.settled_amount],
  ];
  return (
    <dl className="grid grid-cols-2 gap-3 sm:grid-cols-6">
      {rows.map(([name, value]) => (
        <div key={name} className="rounded-lg bg-slate-50 p-3">
          <dt className="text-xs text-slate-500">{name}</dt>
          <dd className="mt-1 text-sm font-semibold">
            <Money minor={value} currency={p.currency} />
          </dd>
        </div>
      ))}
    </dl>
  );
}

function Actions({ p }: { p: Payment }) {
  const capture = useIdempotentAction(
    (amount: number | null, key: string) => capturePayment(p.id, amount, key),
    { prefix: 'ui-capture' },
  );
  const voidIt = useIdempotentAction((_: null, key: string) => voidPayment(p.id, key), {
    prefix: 'ui-void',
  });
  const refund = useIdempotentAction(
    ({ amount, reason }: { amount: number; reason: string }, key: string) =>
      refundPayment(p.id, amount, reason, key),
    { prefix: 'ui-refund' },
  );
  const [captureAmount, setCaptureAmount] = useState('');
  const [refundAmount, setRefundAmount] = useState('');
  const allowed = new Set(p.allowed_transitions);
  const canRefund = allowed.has('REFUNDED') || allowed.has('PARTIALLY_REFUNDED');
  const refundMinor = parseMajor(refundAmount);
  const operator = useMay('payments-operator');
  const finance = useMay('finance');

  function doRefund(e: SubmitEvent) {
    e.preventDefault();
    if (!refundMinor) return;
    // Partial refunds repeat, so a second click must not find the amount still there.
    refund.mutate(
      { amount: refundMinor, reason: 'requested in the web UI' },
      { onSuccess: () => setRefundAmount('') },
    );
  }

  if (!allowed.has('CAPTURED') && !allowed.has('VOIDED') && !canRefund) {
    return (
      <p className="text-sm text-slate-600">
        No actions: {label(p.state)} allows{' '}
        {p.allowed_transitions.length
          ? p.allowed_transitions.map(label).join(', ')
          : 'no further transitions'}
        .
      </p>
    );
  }
  if (!(operator && allowed.has('CAPTURED')) && !(finance && canRefund)) {
    return (
      <p className="text-sm text-slate-600">
        {canRefund
          ? 'Refunding needs the role finance.'
          : 'Capturing and voiding need the role payments-operator.'}
      </p>
    );
  }
  return (
    <div className="space-y-3">
      {operator && allowed.has('CAPTURED') && (
        <div className="flex flex-wrap items-center gap-2">
          <input
            aria-label="Capture amount"
            className={`${inputClass} max-w-40`}
            placeholder={`full: ${money(p.authorized_amount, p.currency)}`}
            value={captureAmount}
            onChange={(e) => setCaptureAmount(e.target.value)}
          />
          <button
            className={buttonClass}
            disabled={capture.isPending || (captureAmount !== '' && !parseMajor(captureAmount))}
            onClick={() => capture.mutate(parseMajor(captureAmount))}
          >
            Capture
          </button>
          {allowed.has('VOIDED') && (
            <button
              className={secondaryButtonClass}
              disabled={voidIt.isPending}
              onClick={() => voidIt.mutate(null)}
            >
              Void
            </button>
          )}
        </div>
      )}
      {finance && canRefund && (
        <form onSubmit={doRefund} className="flex flex-wrap items-center gap-2">
          <input
            aria-label="Refund amount"
            className={`${inputClass} max-w-40`}
            placeholder={money(p.refundable_amount, p.currency)}
            value={refundAmount}
            onChange={(e) => setRefundAmount(e.target.value)}
          />
          <button className={buttonClass} disabled={!refundMinor || refund.isPending}>
            Refund
          </button>
          <span className="text-xs text-slate-500">Fees are not returned on refunds.</span>
        </form>
      )}
      <MutationResult data={capture.data} error={capture.error} what="Capture" />
      <MutationResult data={voidIt.data} error={voidIt.error} what="Void" />
      <MutationResult data={refund.data} error={refund.error} what="Refund" />
    </div>
  );
}

function Timeline({ p }: { p: Payment }) {
  return (
    <ol className="relative space-y-4 border-l border-slate-200 pl-5">
      {(p.history ?? []).map((e) => (
        <li key={e.seq}>
          <span className="absolute -left-1.5 mt-1 h-3 w-3 rounded-full border-2 border-white bg-brand-600" />
          <div className="flex flex-wrap items-center gap-2 text-sm">
            {e.from_state && (
              <>
                <StateBadge state={e.from_state} />
                <span className="text-slate-400">→</span>
              </>
            )}
            <StateBadge state={e.to_state} />
            {e.amount > 0 && <Money minor={e.amount} currency={p.currency} />}
            <span className="text-xs text-slate-500">{dateTime(e.created_at)}</span>
          </div>
          {e.by && <p className="mt-1 text-xs text-slate-500">by {e.by}</p>}
          {e.reason && <p className="mt-1 text-xs text-slate-500">reason: {e.reason}</p>}
        </li>
      ))}
    </ol>
  );
}

function TransactionTable({ tx }: { tx: LedgerTransaction }) {
  const debits = tx.postings
    .filter((x) => x.direction === 'DEBIT')
    .reduce((s, x) => s + x.amount, 0);
  const credits = tx.postings
    .filter((x) => x.direction === 'CREDIT')
    .reduce((s, x) => s + x.amount, 0);
  const currency = tx.postings[0]?.currency ?? 'USD';
  return (
    <div className="rounded-lg border border-slate-200">
      <div className="flex flex-wrap items-center gap-2 border-b border-slate-100 bg-slate-50 px-3 py-2">
        <Badge tone="blue">{tx.type}</Badge>
        <code className="font-mono text-xs">{tx.id}</code>
        <Badge tone={debits === credits ? 'green' : 'red'}>
          {debits === credits ? 'debits = credits' : 'unbalanced'}
        </Badge>
      </div>
      <table className="min-w-full text-sm">
        <thead>
          <tr>
            <th className={thClass}>Account</th>
            <th className={`${thClass} text-right`}>Debit</th>
            <th className={`${thClass} text-right`}>Credit</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-100">
          {tx.postings.map((x) => (
            <tr key={x.id}>
              <td className={`${tdClass} font-mono text-xs`}>{x.account_code}</td>
              <td className={`${tdClass} text-right`}>
                {x.direction === 'DEBIT' && <Money minor={x.amount} currency={x.currency} />}
              </td>
              <td className={`${tdClass} text-right`}>
                {x.direction === 'CREDIT' && <Money minor={x.amount} currency={x.currency} />}
              </td>
            </tr>
          ))}
          <tr className="font-semibold">
            <td className={tdClass}>Total</td>
            <td className={`${tdClass} text-right`}>
              <Money minor={debits} currency={currency} />
            </td>
            <td className={`${tdClass} text-right`}>
              <Money minor={credits} currency={currency} />
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  );
}

function Postings({ ids }: { ids: string[] }) {
  const txs = useQueries({
    queries: ids.map((id) => ({
      queryKey: ['transaction', id],
      queryFn: () => getTransaction(id),
    })),
  });
  if (ids.length === 0) return <p className="text-sm text-slate-600">No ledger entries yet.</p>;
  return (
    <div className="space-y-3">
      {txs.map((q, i) => {
        if (q.isError) return <ErrorPanel key={ids[i]} error={q.error} />;
        if (!q.data) return <Spinner key={ids[i]} label="Loading postings" />;
        return <TransactionTable key={q.data.id} tx={q.data} />;
      })}
    </div>
  );
}

export function PaymentDetailPage() {
  const { id = '' } = useParams();
  const payment = useQuery({ queryKey: ['payment', id], queryFn: () => getPayment(id) });
  if (payment.isPending) return <Spinner label="Loading payment" />;
  if (payment.isError) return <ErrorPanel error={payment.error} />;
  const p = payment.data;
  return (
    <div className="space-y-6">
      <p className="text-sm">
        <Link className="text-brand-700 underline" to="/payments">
          ← Payments
        </Link>
      </p>
      <Card
        title={
          <span className="flex flex-wrap items-center gap-3">
            <code className="font-mono">{p.id}</code>
            <StateBadge state={p.state} />
          </span>
        }
      >
        <p className="mb-4 text-sm text-slate-600">
          {p.merchant_id} · <Money minor={p.amount} currency={p.currency} /> ·{' '}
          {p.customer_ref ?? 'no customer ref'} · processor ref{' '}
          <code className="font-mono text-xs">{p.processor_ref ?? '-'}</code>
          {p.failure_reason && <span className="text-red-700"> · {p.failure_reason}</span>}
        </p>
        <Amounts p={p} />
        <div className="mt-5">
          <Actions p={p} />
        </div>
      </Card>
      <div className="grid gap-6 lg:grid-cols-[1fr_2fr]">
        <Card title="State timeline">
          <Timeline p={p} />
        </Card>
        <Card title="Ledger postings">
          <Postings ids={p.ledger_transaction_ids ?? []} />
        </Card>
      </div>
    </div>
  );
}
