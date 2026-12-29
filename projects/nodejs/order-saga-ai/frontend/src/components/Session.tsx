// The gate in front of every page: it asks the API who is signed in, offers to
// sign in when nobody is, and holds pages back that need a role.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { useLocation } from 'react-router';
import { ApiError } from '../api/http';
import { api, keys } from '../api/orders';
import type { Me, Role } from '../api/types';
import { may, MeContext, signInAddress, useMe, type SignedOut } from '../lib/session';
import { Button, EmptyState, ErrorState, LoadingState } from './ui';

const WHY: Record<SignedOut, string> = {
  nobody: 'Sign in to see and work on orders.',
  'signed-out': 'You are signed out.',
  'signed-out-here':
    'You are signed out here, but the sign-in page could not be told. On a shared computer, close the browser too.',
  ended: 'Your sign-in has ended. Sign in again to go on where you were.',
};

const whoIsSignedIn = async (): Promise<Me | SignedOut> => {
  try {
    return await api.me();
  } catch (error) {
    if (error instanceof ApiError && error.status === 401) return 'nobody';
    throw error;
  }
};

export function SessionGate({ children }: { children: ReactNode }) {
  const me = useQuery({ queryKey: keys.me, queryFn: whoIsSignedIn, retry: false });
  if (me.data === undefined) {
    return (
      <Alone>
        {me.isError ? (
          <ErrorState error={me.error} onRetry={() => void me.refetch()} />
        ) : (
          <LoadingState label="Checking who is signed in" />
        )}
      </Alone>
    );
  }
  if (typeof me.data === 'string') return <StartPage why={me.data} />;
  if (me.data.roles.length === 0) {
    return (
      <Alone>
        <EmptyState title={`Welcome, ${me.data.fullName}`}>
          Your account has no role here yet. Ask whoever manages the accounts for one.
        </EmptyState>
        <div className="mt-4 text-center">
          <SignOutButton />
        </div>
      </Alone>
    );
  }
  return <MeContext value={me.data}>{children}</MeContext>;
}

function StartPage({ why }: { why: SignedOut }) {
  const { pathname, search } = useLocation();
  return (
    <Alone>
      <section className="rounded-xl border border-slate-200 bg-white p-8 text-center shadow-sm">
        <h1 className="text-xl font-semibold text-slate-900">Order Operations</h1>
        <p className="mt-2 text-sm text-slate-600">{WHY[why]}</p>
        {/* A plain link: the gateway answers here, not the page's own router. */}
        <a
          href={signInAddress(why === 'signed-out' ? '/' : pathname + search)}
          className="mt-6 inline-flex rounded-lg bg-blue-600 px-4 py-2 text-sm font-medium text-white shadow-sm hover:bg-blue-700"
        >
          Sign in
        </a>
      </section>
    </Alone>
  );
}

function Alone({ children }: { children: ReactNode }) {
  return <main className="mx-auto max-w-md px-6 pt-[20vh]">{children}</main>;
}

export function SignOutButton() {
  const queryClient = useQueryClient();
  const signOut = useMutation({
    mutationFn: api.signOut,
    onSuccess: ({ status, data }) => {
      // 401: the session had ended by itself.
      if (status !== 200 && status !== 401) return;
      // Nothing that was read for one person stays for the next one.
      queryClient.removeQueries({ predicate: (query) => query.queryKey[0] !== keys.me[0] });
      const everywhere = (data as { signedOutEverywhere?: boolean } | null)?.signedOutEverywhere;
      queryClient.setQueryData(keys.me, everywhere === false ? 'signed-out-here' : 'signed-out');
    },
  });
  const refused = signOut.data && signOut.data.status !== 200;
  return (
    <span className="inline-flex items-center gap-2">
      {(signOut.isError || refused) && (
        <span role="alert" className="text-xs text-red-700">
          Signing out did not work. Try again.
        </span>
      )}
      <Button
        variant="secondary"
        disabled={signOut.isPending}
        onClick={() => {
          signOut.mutate();
        }}
      >
        Sign out
      </Button>
    </span>
  );
}

const WHO: Record<Role, string> = {
  viewer: 'viewers',
  'order-desk': 'the order desk',
  reviewer: 'reviewers',
  operator: 'operators',
};

/** Says so in place of a page that would only show errors. */
export function Needs({ role, children }: { role: Role; children: ReactNode }) {
  if (may(useMe(), role)) return children;
  return (
    <EmptyState title={`This page is for ${WHO[role]}`}>
      Your account does not have that role.
    </EmptyState>
  );
}
