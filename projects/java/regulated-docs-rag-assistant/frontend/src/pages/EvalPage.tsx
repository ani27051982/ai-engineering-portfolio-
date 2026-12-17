/**
 * Eval report screen: run the golden set on the default or the degraded configuration, then the
 * retrieval and answer metrics and every question's outcome.
 *
 * @author Animesh Kumar Dubey
 */
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';

import { lastEval, runEval } from '../api/client';
import type { EvalReport, Mode } from '../api/types';
import { Badge, Button, Card, ErrorLine, Loading } from '../components/ui';
import { fixed, ms, refusalLabel } from '../lib/format';

const RETRIEVAL_COLUMNS = [
  'recall@1',
  'recall@3',
  'recall@5',
  'recall@10',
  'precision@5',
  'mrr',
  'ndcg@10',
];

const ANSWER_ROWS: [string, string][] = [
  ['citation_precision', 'Citation precision'],
  ['citation_recall', 'Citation recall'],
  ['citation_coverage', 'Citation coverage'],
  ['hallucination_rate_pre', 'Unsupported sentences before the check'],
  ['hallucination_rate_residual', 'Unsupported sentences shown to the user'],
  ['refusal_recall', 'Refusal recall'],
  ['refusal_precision', 'Refusal precision'],
  ['refusal_reason_accuracy', 'Refusal reason accuracy'],
  ['false_refusal_rate', 'False refusal rate'],
  ['key_fact_recall', 'Key fact recall'],
];

function Report({ report }: { report: EvalReport }) {
  const [onlyMisses, setOnlyMisses] = useState(false);
  const rows = onlyMisses ? report.per_question.filter((q) => !q.correct) : report.per_question;
  const modes: Mode[] = ['hybrid', 'bm25', 'dense'];
  return (
    <div className="space-y-4">
      <p className="text-xs text-slate-500">
        {report.implementation} implementation, config <strong>{report.config.name}</strong>{' '}
        (answers from {report.config.ask_mode}, generator {report.config.generator}, citation check{' '}
        {report.config.citation_check ? 'on' : 'off'}), corpus {report.corpus_version},{' '}
        {report.counts.items} questions, latency p50 {ms(report.latency_ms.p50)} p95{' '}
        {ms(report.latency_ms.p95)}
      </p>
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Retrieval">
          <table className="w-full text-xs">
            <thead className="text-slate-500">
              <tr>
                <th className="text-left">mode</th>
                {RETRIEVAL_COLUMNS.map((c) => (
                  <th key={c} className="text-right">
                    {c}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {modes.map((m) => (
                <tr key={m} className={m === report.config.ask_mode ? 'font-semibold' : ''}>
                  <td>{m}</td>
                  {RETRIEVAL_COLUMNS.map((c) => (
                    <td key={c} className="text-right tabular-nums">
                      {fixed(report.retrieval[m][c])}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
        <Card title="Answers">
          <table className="w-full text-xs">
            <tbody>
              {ANSWER_ROWS.map(([key, label]) => (
                <tr key={key}>
                  <td>{label}</td>
                  <td className="text-right tabular-nums" data-testid={`metric-${key}`}>
                    {fixed(report.answer[key])}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      </div>
      <Card title="Per question">
        <label className="mb-2 flex items-center gap-2 text-xs">
          <input
            type="checkbox"
            checked={onlyMisses}
            onChange={(e) => {
              setOnlyMisses(e.target.checked);
            }}
          />
          Show only questions that did not meet expectations
        </label>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-200 text-slate-500">
              <tr>
                <th className="py-1 pr-2">id</th>
                <th className="pr-2">question</th>
                <th className="pr-2">expected</th>
                <th className="pr-2">outcome</th>
                <th className="pr-2">key facts</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((q) => (
                <tr key={q.id} className="border-b border-slate-100 align-top">
                  <td className="py-1 pr-2">{q.id}</td>
                  <td className="pr-2">{q.question}</td>
                  <td className="pr-2">
                    {q.answerable ? 'answer' : refusalLabel(q.expected_refusal)}
                  </td>
                  <td className="pr-2">
                    <Badge tone={q.correct ? 'good' : 'bad'}>
                      {q.refused ? refusalLabel(q.refusal_reason) : 'answered'}
                    </Badge>
                    {q.unsupported_final > 0 ? (
                      <Badge tone="bad">{q.unsupported_final} unsupported</Badge>
                    ) : null}
                  </td>
                  <td className="pr-2">{q.key_facts_found ?? '-'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Card>
    </div>
  );
}

export function EvalPage() {
  const client = useQueryClient();
  const last = useQuery({ queryKey: ['eval', 'last'], queryFn: lastEval });
  const run = useMutation({
    mutationFn: runEval,
    onSuccess: (report) => {
      client.setQueryData(['eval', 'last'], report);
    },
  });
  const report = last.data;
  return (
    <div className="space-y-4">
      <Card>
        <div className="flex flex-wrap items-center gap-3 text-sm">
          <span>Run the 79-question golden set:</span>
          <Button
            disabled={run.isPending}
            onClick={() => {
              run.mutate('default');
            }}
          >
            Default config
          </Button>
          <Button
            variant="secondary"
            disabled={run.isPending}
            onClick={() => {
              run.mutate('degraded');
            }}
          >
            Degraded config
          </Button>
          <span className="text-xs text-slate-500">
            Degraded: BM25 only, a generator that cites the wrong section, no citation check.
          </span>
        </div>
      </Card>
      {run.isPending ? <Loading label="Running the evaluation..." /> : null}
      {run.isError ? <ErrorLine error={run.error} /> : null}
      {last.isPending ? <Loading label="Loading the last report..." /> : null}
      {last.isError ? <ErrorLine error={last.error} /> : null}
      {report ? <Report report={report} /> : null}
      {report === null && !run.isPending ? (
        <p className="text-sm text-slate-500">No evaluation has run since the service started.</p>
      ) : null}
    </div>
  );
}
