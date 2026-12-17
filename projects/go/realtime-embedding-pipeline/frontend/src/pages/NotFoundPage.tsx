// React page shown for unknown routes, with a link back to the dashboard.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { EmptyState } from '../components/ui';

export function NotFoundPage() {
  return (
    <EmptyState title="This page does not exist.">
      <Link to="/" className="text-brand-700 hover:underline">
        Go to the dashboard
      </Link>
    </EmptyState>
  );
}
