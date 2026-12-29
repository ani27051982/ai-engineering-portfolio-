// React panel showing a pending risky action and letting an approver approve or
// reject it with a reason.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';

import { decideApproval } from '../api/agents';
import { ApiError, describeError } from '../api/client';
import type { Approval, ApprovalIn } from '../api/types';
import { useApiKey } from '../lib/apiKey';
import { formatDate } from '../lib/format';
import { RiskBadge } from './badges';
import { Button, Field, inputClass } from './ui';

const APPROVER_KEY = 'incident-command.approver';

/**
 * The pending action, why it waits, and approve or reject with a reason. Give it the approval's id
 * as `key`: a reason typed for one action must not stay in the form for the next.
 */
export function ApprovalPanel({
  approval,
  onDecided,
}: {
  approval: Approval;
  onDecided: () => void;
}) {
  const apiKey = useApiKey();
  const [approver, setApprover] = useState(() => sessionStorage.getItem(APPROVER_KEY) ?? '');
  const [reason, setReason] = useState('');
  const decide = useMutation({
    mutationFn: (body: ApprovalIn) => decideApproval(approval.incident_id, body),
    onSuccess: () => {
      setReason('');
      onDecided();
    },
  });
  const valid = approver.trim().length > 0 && reason.trim().length >= 3;

  function submit(decision: ApprovalIn['decision']) {
    sessionStorage.setItem(APPROVER_KEY, approver.trim());
    decide.mutate({
      approval_id: approval.id,
      decision,
      approver: approver.trim(),
      reason: reason.trim(),
    });
  }

  const a = approval.action;
  return (
    <section
      aria-label="Pending approval"
      className="rounded-lg border-2 border-amber-300 bg-amber-50/60 p-4"
    >
      <div className="flex flex-wrap items-center gap-2">
        <h2 className="text-sm font-semibold text-slate-900">Approval needed</h2>
        <RiskBadge risk={approval.risk} />
        <span className="text-xs text-slate-500">
          requested {formatDate(approval.requested_at)}
        </span>
      </div>
      <p className="mt-2 text-sm text-slate-800">
        <span className="font-mono font-semibold">{a.action}</span> on{' '}
        <span className="font-mono font-semibold">{a.target}</span>
        {Object.keys(a.params).length > 0 && (
          <span className="font-mono text-xs text-slate-600"> {JSON.stringify(a.params)}</span>
        )}
      </p>
      <p className="mt-1 text-sm text-slate-700">{a.rationale}</p>
      {a.runbook_id && <p className="mt-1 text-xs text-slate-500">Runbook: {a.runbook_id}</p>}
      <ul className="mt-2 list-disc pl-5 text-xs text-slate-600">
        {approval.reasons.map((r) => (
          <li key={r}>{r}</li>
        ))}
      </ul>
      <div className="mt-4 grid gap-3 sm:grid-cols-[12rem_1fr]">
        <Field label="Approver" htmlFor="approver">
          <input
            id="approver"
            className={inputClass}
            value={approver}
            onChange={(e) => setApprover(e.target.value)}
            maxLength={80}
          />
        </Field>
        <Field label="Reason (recorded in the audit log)" htmlFor="reason">
          <input
            id="reason"
            className={inputClass}
            value={reason}
            onChange={(e) => setReason(e.target.value)}
            maxLength={500}
          />
        </Field>
        <div className="flex flex-wrap items-center gap-2 sm:col-span-2">
          <Button disabled={!valid || decide.isPending} onClick={() => submit('approve')}>
            Approve and execute
          </Button>
          <Button
            variant="danger"
            disabled={!valid || decide.isPending}
            onClick={() => submit('reject')}
          >
            Reject and escalate
          </Button>
          {!apiKey && (
            <span className="text-xs text-amber-800">
              Needs an approver key:{' '}
              <Link to="/settings" className="font-medium underline">
                Settings
              </Link>
            </span>
          )}
        </div>
      </div>
      {decide.isError && (
        <p role="alert" className="mt-3 text-sm text-red-700">
          {decide.error instanceof ApiError && decide.error.status === 401
            ? 'The API refused the approver key. Set a key from APPROVER_API_KEYS in Settings.'
            : describeError(decide.error)}
        </p>
      )}
    </section>
  );
}
