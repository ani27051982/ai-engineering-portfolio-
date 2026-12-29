// React card for one approval: the action the agent wants, why it needs a
// person, and decision buttons.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';

import { api } from '../api/client';
import type { Approval } from '../api/types';
import { agentLabel, dateTime, money, statusTone } from '../lib/format';
import { Badge, Button } from './ui';

const display = (v: unknown): string => (typeof v === 'string' ? v : JSON.stringify(v));

/** One approval: what the agent wants to do, why it needs a person, and the decision buttons. */
export function ApprovalCard({
  approval,
  showConversation = true,
}: {
  approval: Approval;
  showConversation?: boolean;
}) {
  const queryClient = useQueryClient();
  const [note, setNote] = useState('');
  const decide = useMutation({
    mutationFn: (decision: 'approve' | 'reject') =>
      api.decideApproval(approval.id, decision, note.trim() || undefined),
    onSettled: async () => {
      await queryClient.invalidateQueries({ queryKey: ['approvals'] });
      await queryClient.invalidateQueries({ queryKey: ['conversation', approval.conversationId] });
      await queryClient.invalidateQueries({ queryKey: ['stats'] });
    },
  });
  const pending = approval.status === 'pending';
  const failure = approval.failure ?? decide.data?.approval.failure;
  return (
    <article
      className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm"
      aria-label={`Approval ${approval.id}`}
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <p className="text-base font-semibold text-slate-900">
            {approval.tool === 'issue_refund' ? 'Refund' : approval.tool} of{' '}
            {money(approval.amountCents)}
          </p>
          <p className="mt-0.5 text-xs text-slate-500">
            Requested by {agentLabel(approval.requestedBy)} on {dateTime(approval.createdAt)}
            {showConversation && (
              <>
                {' '}
                in{' '}
                <Link
                  className="text-brand-700 hover:underline"
                  to={`/conversations/${approval.conversationId}`}
                >
                  {approval.conversationId}
                </Link>
              </>
            )}
          </p>
        </div>
        <Badge tone={statusTone(approval.status)}>{approval.status}</Badge>
      </div>
      <ul className="mt-3 list-disc pl-5 text-sm text-slate-700">
        {approval.reasons.map((r) => (
          <li key={r}>{r}</li>
        ))}
      </ul>
      <dl className="mt-2 flex flex-wrap gap-x-6 gap-y-1 text-xs text-slate-500">
        {Object.entries(approval.args).map(([k, v]) => (
          <div key={k}>
            <dt className="inline">{k}: </dt>
            <dd className="inline font-mono text-slate-700">{display(v)}</dd>
          </div>
        ))}
      </dl>
      {pending ? (
        <div className="mt-4 flex flex-wrap items-end gap-2">
          <label className="flex-1 text-xs text-slate-600">
            Note to the customer (optional)
            <input
              value={note}
              onChange={(e) => setNote(e.target.value)}
              maxLength={500}
              className="mt-1 block w-full rounded-lg border border-slate-300 px-3 py-2 text-sm"
              placeholder="For example: please send a photo of the damage first"
            />
          </label>
          <Button disabled={decide.isPending} onClick={() => decide.mutate('approve')}>
            Approve
          </Button>
          <Button
            variant="danger"
            disabled={decide.isPending}
            onClick={() => decide.mutate('reject')}
          >
            Reject
          </Button>
        </div>
      ) : (
        <p className="mt-3 text-xs text-slate-500">
          {approval.status === 'approved' ? 'Approved' : 'Rejected'} by{' '}
          {approval.reviewer ?? 'a reviewer'} {dateTime(approval.decidedAt)}
          {approval.note && <> with the note: {approval.note}</>}
        </p>
      )}
      {failure && (
        <p role="alert" className="mt-2 text-sm text-amber-800">
          Approved, but not carried out: {failure}
        </p>
      )}
      {decide.isError && (
        <p role="alert" className="mt-2 text-sm text-rose-700">
          {decide.error.message}
        </p>
      )}
      {decide.isSuccess && !failure && (
        <p role="status" className="mt-2 text-sm text-emerald-700">
          Decision recorded; the customer has been told.
        </p>
      )}
    </article>
  );
}
