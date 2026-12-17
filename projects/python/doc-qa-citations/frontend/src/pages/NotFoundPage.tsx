// Page shown for unknown routes, saying that the page was not found.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import { Card } from '../components/ui';

export function NotFoundPage() {
  return (
    <Card title="Page not found">
      <p className="text-sm text-slate-600">
        There is nothing here. Go back to{' '}
        <Link to="/" className="text-brand-700 hover:underline">
          Ask
        </Link>
        .
      </p>
    </Card>
  );
}
