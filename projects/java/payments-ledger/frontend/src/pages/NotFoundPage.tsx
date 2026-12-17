// Fallback page for unknown paths.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { Card } from '../components/ui';

export function NotFoundPage() {
  return (
    <Card title="Page not found">
      <p className="text-sm text-slate-600">
        Nothing here. Go to the{' '}
        <Link className="text-brand-700 underline" to="/payments">
          payments
        </Link>
        .
      </p>
    </Card>
  );
}
