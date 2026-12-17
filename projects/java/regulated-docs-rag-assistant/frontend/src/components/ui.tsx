/**
 * Small shared UI pieces: card, button, badge, error and loading lines.
 *
 * @author Animesh Kumar Dubey
 */
import type { ButtonHTMLAttributes, ReactNode } from 'react';

import { ApiError } from '../api/client';

export function Card({ title, children }: { title?: string; children: ReactNode }) {
  return (
    <section className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
      {title ? <h2 className="mb-3 text-sm font-semibold text-slate-700">{title}</h2> : null}
      {children}
    </section>
  );
}

export function Button({
  variant = 'primary',
  className = '',
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: 'primary' | 'secondary' }) {
  const look =
    variant === 'primary'
      ? 'bg-brand-600 text-white hover:bg-brand-700 disabled:bg-slate-400'
      : 'border border-slate-300 bg-white text-slate-700 hover:bg-slate-50 disabled:text-slate-400';
  return (
    <button
      type="button"
      className={`rounded-md px-3 py-1.5 text-sm font-medium ${look} ${className}`}
      {...props}
    />
  );
}

export function Badge({
  tone = 'neutral',
  children,
}: {
  tone?: 'neutral' | 'good' | 'bad' | 'warn';
  children: ReactNode;
}) {
  const colours = {
    neutral: 'bg-slate-100 text-slate-700',
    good: 'bg-emerald-100 text-emerald-800',
    bad: 'bg-red-100 text-red-800',
    warn: 'bg-amber-100 text-amber-800',
  }[tone];
  return (
    <span className={`inline-block rounded px-1.5 py-0.5 text-xs font-medium ${colours}`}>
      {children}
    </span>
  );
}

export function ErrorLine({ error }: { error: unknown }) {
  const text =
    error instanceof ApiError
      ? error.code === 'rate_limited'
        ? 'Too many questions in a minute. Wait a moment and ask again.'
        : error.message
      : 'Something went wrong.';
  return (
    <p role="alert" className="rounded-md bg-red-50 px-3 py-2 text-sm text-red-800">
      {text}
    </p>
  );
}

export function Loading({ label }: { label: string }) {
  return (
    <p role="status" className="text-sm text-slate-500">
      {label}
    </p>
  );
}
