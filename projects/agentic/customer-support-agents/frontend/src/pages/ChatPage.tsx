// Customer chat page that sends messages and streams the agents' replies and
// tool activity live.
//
// Author: Animesh Kumar Dubey

import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';

import { ApiError, api } from '../api/client';
import { watchConversation } from '../api/live';
import { streamMessage } from '../api/sse';
import type { AgentEvent, Message } from '../api/types';
import { Badge, Button, ErrorState, PageHeader } from '../components/ui';
import { agentLabel, toolActivity } from '../lib/format';

const CONVERSATION_KEY = 'support.chat.conversation';

interface LiveTurn {
  customerText: string;
  agent: string;
  activity: string | null;
  text: string;
}

function newClientId(): string {
  return typeof crypto !== 'undefined' && 'randomUUID' in crypto
    ? crypto.randomUUID()
    : `m-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function Bubble({ message }: { message: Pick<Message, 'role' | 'agent' | 'text'> }) {
  const mine = message.role === 'customer';
  return (
    <div className={`flex ${mine ? 'justify-end' : 'justify-start'}`}>
      <div className={`max-w-[85%] ${mine ? 'items-end' : 'items-start'} flex flex-col gap-1`}>
        {!mine && (
          <span className="text-xs font-medium text-slate-500">
            {message.role === 'human' ? 'Support team' : agentLabel(message.agent)}
          </span>
        )}
        <p
          className={`whitespace-pre-wrap rounded-2xl px-4 py-2 text-sm leading-relaxed ${
            mine
              ? 'rounded-br-sm bg-brand-600 text-white'
              : 'rounded-bl-sm bg-slate-100 text-slate-900'
          }`}
        >
          {message.text}
        </p>
      </div>
    </div>
  );
}

/** The customer chat widget: one conversation, replies streamed as the agents work. */
export function ChatPage() {
  const queryClient = useQueryClient();
  const [conversationId, setConversationId] = useState<string | null>(() =>
    sessionStorage.getItem(CONVERSATION_KEY),
  );
  const [draft, setDraft] = useState('');
  const [live, setLive] = useState<LiveTurn | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const endRef = useRef<HTMLDivElement>(null);
  // The id of a message whose turn did not finish. Sent again with the same text, it keeps the id, so
  // the server continues that turn instead of running a second one.
  const unfinished = useRef<{ text: string; id: string } | null>(null);

  const view = useQuery({
    queryKey: ['conversation', conversationId, 'public'],
    queryFn: () => api.conversation(conversationId ?? '', false),
    enabled: conversationId !== null,
  });
  const status = view.data?.conversation.status;

  // A conversation can change without the customer typing (a person approves a refund): listen.
  useEffect(() => {
    if (!conversationId) return;
    if (status !== 'awaiting_approval' && status !== 'handed_off') return;
    return watchConversation(conversationId, () => {
      void queryClient.invalidateQueries({ queryKey: ['conversation', conversationId] });
    });
  }, [conversationId, status, queryClient]);

  useEffect(() => {
    endRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [view.data?.messages.length, live?.text]);

  // A stale id (the API restarted with the in-memory store) is dropped: the next message starts afresh.
  const stale = view.error instanceof ApiError && view.error.status === 404;

  async function send() {
    const text = draft.trim();
    if (!text || live) return;
    setError(null);
    setNotice(null);
    setDraft('');
    setLive({ customerText: text, agent: 'supervisor', activity: null, text: '' });
    const clientMessageId =
      unfinished.current?.text === text ? unfinished.current.id : newClientId();
    unfinished.current = { text, id: clientMessageId };
    try {
      let id = stale ? null : conversationId;
      if (!id) {
        id = (await api.createConversation()).id;
        sessionStorage.setItem(CONVERSATION_KEY, id);
        setConversationId(id);
      }
      await streamMessage(
        id,
        text,
        (event: AgentEvent) => {
          setLive((turn) => {
            if (!turn) return turn;
            switch (event.type) {
              case 'agent':
              case 'typing':
                return { ...turn, agent: event.agent, activity: null };
              case 'tool.call':
                return { ...turn, activity: toolActivity(event.tool) };
              case 'token':
                return { ...turn, activity: null, text: turn.text + event.text };
              case 'reply':
                return { ...turn, agent: event.agent, activity: null, text: event.text };
              default:
                return turn;
            }
          });
          if (event.type === 'approval.requested')
            setNotice('This needs a team lead to approve it. You will see the answer here.');
          if (event.type === 'handoff') setNotice('A member of the support team will take over.');
          if (event.type === 'error') setError(new Error(event.message));
          if (event.type === 'done') unfinished.current = null;
        },
        { clientMessageId },
      );
      await queryClient.invalidateQueries({ queryKey: ['conversation', id] });
    } catch (err) {
      setError(err);
      setDraft(text);
    } finally {
      setLive(null);
    }
  }

  function restart() {
    sessionStorage.removeItem(CONVERSATION_KEY);
    unfinished.current = null;
    setConversationId(null);
    setLive(null);
    setError(null);
    setNotice(null);
  }

  const messages = stale ? [] : (view.data?.messages ?? []);
  const closed = status === 'resolved';

  return (
    <div className="mx-auto max-w-3xl">
      <PageHeader
        title="Customer chat"
        subtitle="Ask about an order, a return, a device problem or a charge. The agents verify your identity before they share order details."
        actions={
          conversationId && (
            <Button variant="secondary" onClick={restart}>
              New conversation
            </Button>
          )
        }
      />
      <section
        aria-label="Chat"
        className="flex h-[32rem] flex-col rounded-2xl border border-slate-200 bg-white shadow-sm"
      >
        <header className="flex items-center justify-between border-b border-slate-100 px-4 py-3 text-sm">
          <span className="font-medium text-slate-800">Kestrel Electronics support</span>
          {status && (
            <Badge tone={status === 'resolved' ? 'positive' : 'info'}>
              {status.replace(/_/g, ' ')}
            </Badge>
          )}
        </header>
        <div className="flex-1 space-y-4 overflow-y-auto px-4 py-4" aria-live="polite">
          {messages.length === 0 && !live && (
            <p className="py-10 text-center text-sm text-slate-500">
              Try: "Where is my order KE-1002?" or "My Strata 14 laptop will not charge".
            </p>
          )}
          {messages.map((m) => (
            <Bubble key={m.id} message={m} />
          ))}
          {live && (
            <>
              <Bubble message={{ role: 'customer', text: live.customerText }} />
              <div className="flex flex-col items-start gap-1" data-testid="live-turn">
                <span className="text-xs font-medium text-slate-500">{agentLabel(live.agent)}</span>
                {live.text ? (
                  <p className="max-w-[85%] whitespace-pre-wrap rounded-2xl rounded-bl-sm bg-slate-100 px-4 py-2 text-sm text-slate-900">
                    {live.text}
                  </p>
                ) : (
                  <p className="flex items-center gap-2 rounded-2xl rounded-bl-sm bg-slate-100 px-4 py-2 text-sm text-slate-600">
                    <span aria-hidden className="flex gap-1">
                      <span className="typing-dot size-1.5 rounded-full bg-slate-500" />
                      <span className="typing-dot size-1.5 rounded-full bg-slate-500 [animation-delay:0.2s]" />
                      <span className="typing-dot size-1.5 rounded-full bg-slate-500 [animation-delay:0.4s]" />
                    </span>
                    {live.activity ?? 'Typing'}
                  </p>
                )}
              </div>
            </>
          )}
          <div ref={endRef} />
        </div>
        {notice && (
          <p className="border-t border-amber-100 bg-amber-50 px-4 py-2 text-sm text-amber-900">
            {notice}
          </p>
        )}
        <form
          onSubmit={(e) => {
            e.preventDefault();
            void send();
          }}
          className="flex gap-2 border-t border-slate-100 p-3"
        >
          <label htmlFor="chat-input" className="sr-only">
            Your message
          </label>
          <input
            id="chat-input"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            maxLength={2000}
            autoComplete="off"
            disabled={live !== null}
            placeholder={closed ? 'Anything else? Send a new message.' : 'Type your message'}
            className="flex-1 rounded-lg border border-slate-300 px-3 py-2 text-sm disabled:bg-slate-50"
          />
          <Button type="submit" disabled={live !== null || draft.trim() === ''}>
            Send
          </Button>
        </form>
      </section>
      {error !== null && (
        <div className="mt-4">
          <ErrorState error={error} />
        </div>
      )}
      <p className="mt-3 text-xs text-slate-500">
        Synthetic test customers: maya.chen@example.com with postcode 94107 (order KE-1002, in
        transit), or ethan.davis@example.com with 33101 (order KE-1014, a received return).
      </p>
    </div>
  );
}
