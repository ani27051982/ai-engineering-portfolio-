// React page shown for an unknown route, with a link back to the overview.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { EmptyState } from '../components/ui';

export function NotFoundPage() {
  return (
    <EmptyState title="Page not found">
      <Link to="/" className="text-brand-700 underline">
        Back to the overview
      </Link>
    </EmptyState>
  );
}
