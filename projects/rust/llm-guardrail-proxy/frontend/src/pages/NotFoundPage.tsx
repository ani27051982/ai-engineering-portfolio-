// Fallback page for unknown routes with a link back to the dashboard.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { EmptyState } from '../components/ui';

export function NotFoundPage() {
  return (
    <EmptyState title="Page not found">
      <Link to="/" className="font-medium text-brand-700 hover:underline">
        Back to the dashboard
      </Link>
    </EmptyState>
  );
}
