// Formats amounts held in US cents as dollar strings.
//
// Author: Animesh Kumar Dubey

const usd = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' });

/** The synthetic shop prices everything in US cents. */
export function formatCents(cents: number | null | undefined): string {
  if (cents === null || cents === undefined) return '-';
  return usd.format(cents / 100);
}
