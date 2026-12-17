// Helpers for byte sizes, dates, microseconds, stand-in detection, tombstone
// ratio and collection names.
//
// Author: Animesh Kumar Dubey

export function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(1)} MiB`;
}

export function formatDate(iso: string | undefined | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

export function formatMicros(us: number): string {
  return us < 1000 ? `${us} µs` : `${(us / 1000).toFixed(2)} ms`;
}

/** True when a component name reported by the API is an offline stand-in, not a model. */
export function isStandIn(name: string | null | undefined): boolean {
  return !!name && /stand-?in|hashing|extractive/i.test(name);
}

/** Share of the graph's nodes that are deleted but not yet removed. */
export function tombstoneRatio(c: { vectors: number; tombstones: number }): number {
  const total = c.vectors + c.tombstones;
  return total === 0 ? 0 : c.tombstones / total;
}

/** Collection names the API accepts. */
export const NAME_PATTERN = /^[a-z0-9][a-z0-9_-]{0,62}$/;
