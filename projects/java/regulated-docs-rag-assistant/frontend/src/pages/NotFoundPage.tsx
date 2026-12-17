/**
 * Shown for any path the app does not know.
 *
 * @author Animesh Kumar Dubey
 */
import { Link } from 'react-router';

export function NotFoundPage() {
  return (
    <p className="text-sm">
      No such page.{' '}
      <Link to="/" className="text-brand-700 underline">
        Back to Ask
      </Link>
    </p>
  );
}
