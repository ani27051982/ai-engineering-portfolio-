// The gate in front of every page: it asks the API who is signed in and offers to sign in when
// nobody is.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { useLocation } from 'react-router';

import { ApiError, getMe, signOut } from '../api/client';
import type { Me } from '../api/types';
import { ME, MeContext, signInAddress, type SignedOut } from '../lib/session';
import { buttonClass, Card, ErrorPanel, secondaryButtonClass, Spinner } from './ui';

const WHY: Record<SignedOut, string> = {
  nobody: 'Sign in to see payments and the ledger.',
  'signed-out': 'You are signed out.',
  'signed-out-here':
    'You are signed out here, but the sign-in page could not be told. On a shared computer, close the browser too.',
  ended: 'Your sign-in has ended. Sign in again to go on where you were.',
};

const whoIsSignedIn = async (): Promise<Me | SignedOut> => {
  try {
    return await getMe();
  } catch (error) {
    if (error instanceof ApiError && error.status === 401) return 'nobody';
    throw error;
  }
};

export function SessionGate({ children }: { children: ReactNode }) {
  const me = useQuery({ queryKey: ME, queryFn: whoIsSignedIn, retry: false });
  if (me.data === undefined) {
    return (
      <Alone>
        {me.isError ? (
          <div className="space-y-3 text-center">
            <ErrorPanel error={me.error} />
            <button className={secondaryButtonClass} onClick={() => void me.refetch()}>
              Try again
            </button>
          </div>
        ) : (
          <Spinner label="Checking who is signed in" />
        )}
      </Alone>
    );
  }
  if (typeof me.data === 'string') return <StartPage why={me.data} />;
  if (me.data.roles.length === 0) {
    return (
      <Alone>
        <Card title={`Welcome, ${me.data.full_name}`}>
          <p className="mb-4 text-sm text-slate-600">
            Your account has no role here yet. Ask whoever manages the accounts for one.
          </p>
          <SignOutButton />
        </Card>
      </Alone>
    );
  }
  return <MeContext value={me.data}>{children}</MeContext>;
}

function StartPage({ why }: { why: SignedOut }) {
  const { pathname, search } = useLocation();
  return (
    <Alone>
      <Card title="Payments Ledger">
        <p className="mb-4 text-sm text-slate-600">{WHY[why]}</p>
        {/* A plain link: the gateway answers here, not the page's own router. */}
        <a
          href={signInAddress(why === 'signed-out' ? '/' : pathname + search)}
          className={`${buttonClass} inline-block`}
        >
          Sign in
        </a>
      </Card>
    </Alone>
  );
}

function Alone({ children }: { children: ReactNode }) {
  return <main className="mx-auto max-w-md px-4 pt-[20vh]">{children}</main>;
}

export function SignOutButton() {
  const queryClient = useQueryClient();
  const leave = useMutation({
    mutationFn: signOut,
    onSuccess: (everywhere) => {
      // Nothing that was read for one person stays for the next one.
      queryClient.removeQueries({ predicate: (query) => query.queryKey[0] !== ME[0] });
      queryClient.setQueryData(ME, everywhere ? 'signed-out' : 'signed-out-here');
    },
  });
  return (
    <span className="inline-flex items-center gap-2">
      {leave.isError && (
        <span role="alert" className="text-xs text-red-700">
          Signing out did not work. Try again.
        </span>
      )}
      <button
        className={secondaryButtonClass}
        disabled={leave.isPending}
        onClick={() => leave.mutate()}
      >
        Sign out
      </button>
    </span>
  );
}
