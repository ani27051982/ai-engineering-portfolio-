import { useQuery, type QueryKey } from '@tanstack/react-query';
import { useCredentials } from './credentials';

/** A query against /admin that runs only while an admin key is stored in this tab. */
export function useAdminQuery<T>(
  queryKey: QueryKey,
  fn: (adminKey: string) => Promise<T>,
  options: { refetchInterval?: number | false } = {},
) {
  const { adminKey } = useCredentials();
  const result = useQuery({
    queryKey,
    queryFn: () => fn(adminKey ?? ''),
    enabled: adminKey !== null,
    refetchInterval: options.refetchInterval,
  });
  return { ...result, hasKey: adminKey !== null };
}
