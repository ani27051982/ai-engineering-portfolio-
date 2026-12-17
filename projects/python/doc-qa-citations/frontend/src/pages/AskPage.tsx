// Ask page with a question form, retrieval mode and k options, and the cited
// answer.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { type SyntheticEvent, useState } from 'react';

import { ask } from '../api/client';
import type { Mode } from '../api/types';
import { AnswerView } from '../components/AnswerView';
import { ModeSelect } from '../components/ModeSelect';
import { Card, ErrorPanel, Field, Spinner, buttonClass, inputClass } from '../components/ui';

const EXAMPLES = [
  'How many days of annual leave do full-time employees get?',
  'What is the per diem for domestic travel?',
  'How long is the warranty on accessories?',
];

export function AskPage() {
  const [question, setQuestion] = useState('');
  const [mode, setMode] = useState<Mode | ''>('');
  const [k, setK] = useState('');
  const mutation = useMutation({ mutationFn: ask });

  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    const q = question.trim();
    if (!q) return;
    mutation.mutate({ question: q, mode: mode || undefined, k: k ? Number(k) : undefined });
  };

  return (
    <div className="grid gap-6 lg:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      <Card title="Ask the documents">
        <form onSubmit={submit} className="space-y-4">
          <Field label="Question">
            <textarea
              className={`${inputClass} min-h-28`}
              value={question}
              onChange={(e) => setQuestion(e.target.value)}
              maxLength={2000}
              placeholder="Ask something the uploaded documents answer"
            />
          </Field>
          <div className="grid gap-4 sm:grid-cols-[2fr_1fr]">
            <Field label="Retrieval mode">
              <ModeSelect id="ask-mode" value={mode} onChange={setMode} allowDefault />
            </Field>
            <Field label="Passages (k)" hint="1 to 20; empty uses the server default">
              <input
                className={inputClass}
                type="number"
                min={1}
                max={20}
                value={k}
                onChange={(e) => setK(e.target.value)}
              />
            </Field>
          </div>
          <button
            className={buttonClass}
            type="submit"
            disabled={!question.trim() || mutation.isPending}
          >
            {mutation.isPending ? 'Asking...' : 'Ask'}
          </button>
        </form>
        <div className="mt-5 border-t border-slate-100 pt-4">
          <p className="mb-2 text-xs font-medium uppercase tracking-wide text-slate-500">
            Questions about the sample documents
          </p>
          <ul className="space-y-1">
            {EXAMPLES.map((q) => (
              <li key={q}>
                <button
                  type="button"
                  className="text-left text-sm text-brand-700 hover:underline"
                  onClick={() => setQuestion(q)}
                >
                  {q}
                </button>
              </li>
            ))}
          </ul>
        </div>
      </Card>
      <Card title="Answer">
        {mutation.isIdle && (
          <p className="text-sm text-slate-500">
            Answers cite their sources as numbered markers; select a number to see the passage, its
            document and page.
          </p>
        )}
        {mutation.isPending && <Spinner label="Retrieving passages and answering" />}
        {mutation.isError && <ErrorPanel error={mutation.error} />}
        {mutation.isSuccess && (
          <div className="space-y-3">
            <p className="text-sm text-slate-500">
              <span className="font-medium text-slate-700">Q:</span> {mutation.data.answer.question}
            </p>
            <AnswerView answer={mutation.data.answer} />
            <p className="text-xs text-slate-400">
              {mutation.data.requestId && <>request {mutation.data.requestId}</>}
              {mutation.data.cache && <> · cache {mutation.data.cache}</>}
            </p>
          </div>
        )}
      </Card>
    </div>
  );
}
