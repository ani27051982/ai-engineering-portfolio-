// React page that suggests knowledge base articles and a cited answer for a new
// ticket's text.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import type { SuggestRequest } from '../api/types';
import { AnswerView } from '../components/AnswerView';
import { HitList } from '../components/HitList';
import {
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';

export function SuggestPage() {
  const [title, setTitle] = useState('');
  const [body, setBody] = useState('');
  const m = useMutation({ mutationFn: (req: SuggestRequest) => api.suggest(req) });

  function submit(e: SyntheticEvent) {
    e.preventDefault();
    if (!title.trim() && !body.trim()) return;
    m.mutate({ title: title.trim(), body: body.trim(), k: 3 });
  }

  return (
    <>
      <PageHeader
        title="Suggest articles for a new ticket"
        description="Type a ticket that is not in the index yet: the knowledge base articles closest to it come back with an answer that cites them. Nothing is stored."
      />
      <Card>
        <form onSubmit={submit} className="space-y-4" aria-label="New ticket">
          <Field label="Title" htmlFor="title">
            <input
              id="title"
              className={inputClass}
              value={title}
              onChange={(e) => setTitle(e.target.value)}
              placeholder="Card charged two times"
              maxLength={300}
            />
          </Field>
          <Field label="Description" htmlFor="body">
            <textarea
              id="body"
              rows={5}
              className={inputClass}
              value={body}
              onChange={(e) => setBody(e.target.value)}
              placeholder="We see two identical payments for the annual renewal."
              maxLength={20000}
            />
          </Field>
          <Button type="submit" disabled={(!title.trim() && !body.trim()) || m.isPending}>
            Suggest articles
          </Button>
        </form>
      </Card>
      <div className="mt-6 space-y-6">
        {m.isPending && <Spinner label="Looking for articles" />}
        {m.isError && <ErrorState message={describeError(m.error)} />}
        {m.data &&
          (m.data.articles.length === 0 ? (
            <EmptyState title="No article is close enough.">
              The knowledge base has nothing above the relevance threshold for this ticket.
            </EmptyState>
          ) : (
            <>
              <Card title="Suggested answer">
                <AnswerView answer={m.data.answer} />
              </Card>
              <Card title="Articles">
                <HitList hits={m.data.articles} numbered />
              </Card>
            </>
          ))}
      </div>
    </>
  );
}
