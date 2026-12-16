import { Link } from 'react-router';
import { EmptyState } from '../components/ui';

export function NotFoundPage() {
  return (
    <EmptyState title="Page not found">
      <Link className="text-blue-700 hover:underline" to="/">
        Back to the overview
      </Link>
    </EmptyState>
  );
}
