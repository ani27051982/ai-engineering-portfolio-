// Human review queue page where a reviewer resolves escalated decisions with an
// allowed action.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';
import { Link, useSearchParams } from 'react-router';
import { api, keys } from '../api/orders';
import type { Review } from '../api/types';
import {
  Badge,
  Button,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  LoadingState,
  PageHeader,
} from '../components/ui';
import { formatDateTime, humanize } from '../lib/format';
import { GUARDRAIL_REASONS } from '../lib/saga';
import { useMe } from '../lib/session';

const REVIEWER_KEY = 'order-ops.reviewer';

export function ReviewsPage() {
  const [params, setParams] = useSearchParams();
  const raw = params.get('status');
  const status = raw === 'resolved' || raw === 'all' ? raw : 'open';
  const reviews = useQuery({
    queryKey: keys.reviews(status),
    queryFn: () => api.reviews(status),
    refetchInterval: 5_000,
  });

  return (
    <>
      <PageHeader
        title="Human review queue"
        description="Decisions the guardrails (or the agent itself) escalated. A reviewer may pick only an action the category allows; the resolution goes to the saga through the outbox like any other reply."
      />
      <div role="tablist" aria-label="Filter by review status" className="mb-4 flex gap-2">
        {(['open', 'resolved', 'all'] as const).map((s) => (
          <button
            key={s}
            role="tab"
            aria-selected={status === s}
            onClick={() => {
              setParams(s === 'open' ? {} : { status: s });
            }}
            className={`rounded-full px-3 py-1 text-sm font-medium ${status === s ? 'bg-blue-600 text-white' : 'bg-white text-slate-600 ring-1 ring-slate-300 hover:bg-slate-50'}`}
          >
            {humanize(s)}
          </button>
        ))}
      </div>
      {reviews.isPending ? (
        <LoadingState />
      ) : reviews.isError ? (
        <ErrorState error={reviews.error} onRetry={() => void reviews.refetch()} />
      ) : reviews.data.length === 0 ? (
        <EmptyState title={status === 'open' ? 'Nothing waits for a reviewer' : 'No reviews'}>
          The suspected fraud scenario on the Place order page produces one.
        </EmptyState>
      ) : (
        <div className="space-y-4">
          {reviews.data.map((r) => (
            <ReviewItem key={r.id} review={r} />
          ))}
        </div>
      )}
    </>
  );
}

function ReviewItem({ review }: { review: Review }) {
  return (
    <article
      aria-label={`Review ${review.id}`}
      className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm"
    >
      <div className="flex flex-wrap items-center gap-2">
        <h2 className="font-mono text-sm font-semibold">{review.id}</h2>
        <Badge tone={review.status === 'open' ? 'amber' : 'green'}>{review.status}</Badge>
        <Badge>{humanize(review.trigger)}</Badge>
        <span className="ml-auto text-xs text-slate-500">
          order{' '}
          <Link
            className="font-mono text-blue-700 hover:underline"
            to={`/orders/${review.orderId}`}
          >
            {review.orderId}
          </Link>{' '}
          , opened {formatDateTime(review.createdAt)}
        </span>
      </div>
      <dl className="mt-3 grid gap-3 text-sm sm:grid-cols-3">
        <div>
          <dt className="text-xs text-slate-500 uppercase">Category</dt>
          <dd className="font-medium">{humanize(review.category)}</dd>
        </div>
        <div>
          <dt className="text-xs text-slate-500 uppercase">Model proposed</dt>
          <dd className="font-medium">{humanize(review.proposedAction)}</dd>
        </div>
        <div>
          <dt className="text-xs text-slate-500 uppercase">Why it is here</dt>
          <dd className="flex flex-wrap gap-1">
            {review.reasons.map((r) => (
              <Badge key={r} tone="red" title={GUARDRAIL_REASONS[r] ?? r}>
                {r}
              </Badge>
            ))}
          </dd>
        </div>
      </dl>
      {review.status === 'open' && review.placedByYou ? (
        <p className="mt-3 rounded-lg bg-slate-50 px-3 py-2 text-sm text-slate-700">
          You placed this order, so another reviewer decides about it.
        </p>
      ) : review.status === 'open' ? (
        <ResolveForm review={review} />
      ) : (
        <p className="mt-3 rounded-lg bg-emerald-50 px-3 py-2 text-sm text-emerald-800">
          Resolved as <span className="font-medium">{humanize(review.resolutionAction)}</span> by{' '}
          {review.reviewer}
          {review.resolvedAt !== null && ` on ${formatDateTime(review.resolvedAt)}`}
          {review.note && `: "${review.note}"`}
        </p>
      )}
    </article>
  );
}

function ResolveForm({ review }: { review: Review }) {
  const queryClient = useQueryClient();
  const me = useMe();
  const [action, setAction] = useState(review.allowedActions[0] ?? '');
  const [reviewer, setReviewer] = useState(() => sessionStorage.getItem(REVIEWER_KEY) ?? '');
  const [note, setNote] = useState('');
  const [substituteSku, setSubstituteSku] = useState('');

  const resolve = useMutation({
    mutationFn: () =>
      api.resolveReview(review.id, {
        action,
        ...(me.signIn ? {} : { reviewer: reviewer.trim() }),
        ...(note.trim() ? { note: note.trim() } : {}),
        ...(action === 'substitute_item' && substituteSku.trim()
          ? { substituteSku: substituteSku.trim() }
          : {}),
      }),
    onSuccess: async () => {
      if (!me.signIn) sessionStorage.setItem(REVIEWER_KEY, reviewer.trim());
      await queryClient.invalidateQueries({ queryKey: ['reviews'] });
      await queryClient.invalidateQueries({ queryKey: keys.order(review.orderId) });
      await queryClient.invalidateQueries({ queryKey: keys.health });
    },
  });

  const onSubmit = (e: SyntheticEvent) => {
    e.preventDefault();
    resolve.mutate();
  };

  return (
    <form
      onSubmit={onSubmit}
      aria-label={`Resolve ${review.id}`}
      className="mt-4 grid gap-3 border-t border-slate-100 pt-4 sm:grid-cols-4"
    >
      <Field label="Action" hint="Only the actions this category allows.">
        <select
          className={inputClass}
          value={action}
          onChange={(e) => {
            setAction(e.target.value);
          }}
        >
          {review.allowedActions.map((a) => (
            <option key={a} value={a}>
              {humanize(a)}
            </option>
          ))}
        </select>
      </Field>
      {me.signIn ? (
        <div className="text-sm">
          <p className="font-medium text-slate-700">Reviewer</p>
          <p className="mt-2 text-slate-900">{me.fullName}</p>
        </div>
      ) : (
        <Field label="Reviewer">
          <input
            className={inputClass}
            value={reviewer}
            required
            maxLength={64}
            placeholder="ops-sam"
            onChange={(e) => {
              setReviewer(e.target.value);
            }}
          />
        </Field>
      )}
      {action === 'substitute_item' ? (
        <Field label="Substitute SKU" hint="Must be one of the offered substitutes.">
          <input
            className={inputClass}
            value={substituteSku}
            onChange={(e) => {
              setSubstituteSku(e.target.value);
            }}
          />
        </Field>
      ) : (
        <Field label="Note (optional)">
          <input
            className={inputClass}
            value={note}
            maxLength={500}
            onChange={(e) => {
              setNote(e.target.value);
            }}
          />
        </Field>
      )}
      <div className="flex items-end">
        <Button
          type="submit"
          disabled={resolve.isPending || !(me.signIn || reviewer.trim()) || !action}
          className="w-full"
        >
          {resolve.isPending ? 'Resolving...' : 'Resolve'}
        </Button>
      </div>
      {resolve.isError && (
        <div className="sm:col-span-4">
          <ErrorState error={resolve.error} />
        </div>
      )}
    </form>
  );
}
