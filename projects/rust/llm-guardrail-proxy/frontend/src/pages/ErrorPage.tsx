// Shown in place of a page that failed to render, with a way to try again.
//
// Author: Animesh Kumar Dubey

import { useRouteError } from 'react-router';

import { ErrorState } from '../components/ui';

export function ErrorPage() {
  const error = useRouteError();
  return (
    <>
      <h1 className="mb-4 text-xl font-semibold text-slate-900">This page could not be shown</h1>
      <ErrorState
        message={error instanceof Error ? error.message : 'Unknown error'}
        onRetry={() => {
          window.location.reload();
        }}
      />
    </>
  );
}
