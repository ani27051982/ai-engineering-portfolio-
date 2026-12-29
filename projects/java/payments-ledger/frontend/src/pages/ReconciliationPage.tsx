// Reconciliation: paste or load a processor settlement CSV, run it (idempotent by file hash),
// and read the report: outcome counts, settled totals and every row; earlier runs are listed.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState, type ChangeEvent, type SubmitEvent } from 'react';
import { Link, useNavigate, useParams } from 'react-router';

import { getReconciliation, listReconciliations, reconcile } from '../api/client';
import { OUTCOMES, type Outcome, type ReconciliationReport } from '../api/types';
import { Money, OutcomeBadge } from '../components/Badges';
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
import { dateTime, label } from '../lib/format';
import { useMay } from '../lib/session';
import { useIdempotentAction } from '../lib/useIdempotentAction';

const HEADER = 'processor_ref,payment_id,amount,currency,status,settled_at';

function UploadCard() {
  const navigate = useNavigate();
  const [csv, setCsv] = useState('');
  const [fileName, setFileName] = useState('pasted.csv');
  const [loaded, setLoaded] = useState<{ bytes: ArrayBuffer; text: string } | null>(null);
  // An unedited file goes out as its own bytes: decoding drops a byte order mark, and the service
  // recognizes a file it has seen by its hash.
  const run = useIdempotentAction(
    ({ text, name }: { text: string; name: string }, key: string) =>
      reconcile(loaded?.text === text ? loaded.bytes : text, name, key),
    { prefix: 'ui-rec', invalidate: [['reconciliations']] },
  );

  async function loadFile(e: ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    const bytes = await file.arrayBuffer();
    const text = new TextDecoder().decode(bytes);
    setFileName(file.name);
    setLoaded({ bytes, text });
    setCsv(text);
  }

  function submit(e: SubmitEvent) {
    e.preventDefault();
    run.mutate(
      { text: csv, name: fileName },
      { onSuccess: (r) => void navigate(`/reconciliation/${r.body.id}`) },
    );
  }

  return (
    <Card title="Run a reconciliation">
      <form onSubmit={submit} className="space-y-3">
        <Field label="Settlement file (CSV)" hint={`Header: ${HEADER}`}>
          <textarea
            className={`${inputClass} h-32 font-mono text-xs`}
            placeholder={HEADER}
            value={csv}
            onChange={(e) => setCsv(e.target.value)}
          />
        </Field>
        <div className="flex flex-wrap items-center gap-3">
          <input
            aria-label="Load CSV file"
            type="file"
            accept=".csv,text/csv"
            className="text-sm"
            onChange={(e) => void loadFile(e)}
          />
          <button className={buttonClass} disabled={!csv.trim() || run.isPending}>
            {run.isPending ? 'Reconciling…' : 'Reconcile'}
          </button>
          <span className="text-xs text-slate-500">
            The same file twice returns the stored report and settles nothing again.
          </span>
        </div>
      </form>
      <MutationResult data={run.data} error={run.error} what="Reconciliation" />
    </Card>
  );
}

function Report({ report }: { report: ReconciliationReport }) {
  const [only, setOnly] = useState<Outcome | ''>('');
  const rows = only ? report.rows.filter((r) => r.outcome === only) : report.rows;
  return (
    <Card
      title={
        <span>
          Report <code className="font-mono text-sm">{report.id}</code>
        </span>
      }
    >
      <p className="mb-3 text-xs text-slate-500">
        {report.file_name}, {report.rows_in_file} rows, {dateTime(report.created_at)}, sha256{' '}
        <code className="font-mono">{report.file_sha256.slice(0, 16)}…</code>
      </p>
      <div className="mb-4 flex flex-wrap gap-2" aria-label="Summary">
        {OUTCOMES.map((o) => (
          <button
            key={o}
            onClick={() => setOnly(only === o ? '' : o)}
            className={`rounded-lg border px-3 py-2 text-left ${
              only === o ? 'border-brand-600 bg-brand-50' : 'border-slate-200 bg-white'
            }`}
          >
            <span className="block text-lg font-semibold">{report.summary[o]}</span>
            <span className="text-xs text-slate-600">{label(o)}</span>
          </button>
        ))}
      </div>
      <p className="mb-3 text-sm text-slate-700">
        Settled:{' '}
        {Object.entries(report.settled_by_currency).length === 0
          ? 'nothing'
          : Object.entries(report.settled_by_currency).map(([c, minor], i) => (
              <span key={c}>
                {i > 0 && ', '}
                <Money minor={minor} currency={c} />
              </span>
            ))}
      </p>
      <div className="overflow-x-auto">
        <table className="min-w-full text-sm">
          <thead>
            <tr>
              <th className={thClass}>Line</th>
              <th className={thClass}>Outcome</th>
              <th className={thClass}>Payment</th>
              <th className={`${thClass} text-right`}>File</th>
              <th className={`${thClass} text-right`}>Ledger</th>
              <th className={thClass}>Detail</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {rows.map((r, i) => (
              <tr key={`${String(r.line)}-${r.payment_id ?? ''}-${String(i)}`}>
                <td className={`${tdClass} text-xs`}>{r.line ?? '-'}</td>
                <td className={tdClass}>
                  <OutcomeBadge outcome={r.outcome} />
                </td>
                <td className={`${tdClass} font-mono text-xs`}>
                  {r.payment_id ? (
                    <Link className="text-brand-700 underline" to={`/payments/${r.payment_id}`}>
                      {r.payment_id}
                    </Link>
                  ) : (
                    (r.processor_ref ?? '-')
                  )}
                </td>
                <td className={`${tdClass} text-right`}>
                  {r.file_amount !== null && r.file_currency ? (
                    <Money minor={r.file_amount} currency={r.file_currency} />
                  ) : (
                    '-'
                  )}
                </td>
                <td className={`${tdClass} text-right`}>
                  {r.ledger_amount !== null && r.ledger_currency ? (
                    <Money minor={r.ledger_amount} currency={r.ledger_currency} />
                  ) : (
                    '-'
                  )}
                </td>
                <td className={`${tdClass} text-xs text-slate-600`}>{r.detail ?? ''}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Card>
  );
}

function RunsCard() {
  const runs = useQuery({ queryKey: ['reconciliations'], queryFn: listReconciliations });
  return (
    <Card title="Earlier runs">
      {runs.isPending && <Spinner label="Loading runs" />}
      {runs.isError && <ErrorPanel error={runs.error} />}
      {runs.data?.length === 0 && <p className="text-sm text-slate-600">No runs yet.</p>}
      <ul className="divide-y divide-slate-100 text-sm">
        {runs.data?.map((r) => (
          <li key={r.id} className="flex flex-wrap items-center gap-3 py-2">
            <Link
              className="font-mono text-xs text-brand-700 underline"
              to={`/reconciliation/${r.id}`}
            >
              {r.id}
            </Link>
            <span>{r.file_name}</span>
            <span className="text-xs text-slate-500">
              {r.rows_in_file} rows · {dateTime(r.created_at)}
              {r.by && ` · by ${r.by}`}
            </span>
          </li>
        ))}
      </ul>
    </Card>
  );
}

export function ReconciliationPage() {
  const { id } = useParams();
  const mayUpload = useMay('finance');
  const report = useQuery({
    queryKey: ['reconciliation', id],
    queryFn: () => getReconciliation(id ?? ''),
    enabled: Boolean(id),
  });
  return (
    <div className="space-y-6">
      {mayUpload ? (
        <UploadCard />
      ) : (
        <p className="text-sm text-slate-600">
          Uploading a settlement file needs the role finance. You can read every report.
        </p>
      )}
      {id && report.isPending && <Spinner label="Loading report" />}
      {report.isError && <ErrorPanel error={report.error} />}
      {report.data && <Report report={report.data} />}
      <RunsCard />
    </div>
  );
}
