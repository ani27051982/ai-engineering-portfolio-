// React page shown for unknown routes, with a link back to the incidents
// overview.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { EmptyState } from '../components/ui';

export function NotFoundPage() {
  return (
    <EmptyState title="Page not found">
      <Link to="/" className="font-medium text-brand-700 hover:underline">
        Back to the overview
      </Link>
    </EmptyState>
  );
}
