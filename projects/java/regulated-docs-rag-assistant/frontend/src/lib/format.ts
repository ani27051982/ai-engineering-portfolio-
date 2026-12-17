/**
 * Formatting helpers: refusal reason labels, citation marker parsing and number formats.
 *
 * @author Animesh Kumar Dubey
 */
import type { Citation, Hit, RefusalReason } from '../api/types';

export const REFUSAL_LABELS: Record<RefusalReason, string> = {
  PII_DETECTED: 'Personal data in the question',
  REQUIRES_PROFESSIONAL_ADVICE: 'Needs professional advice',
  OUT_OF_SCOPE: 'Outside the policy library',
  NO_EVIDENCE: 'No supporting evidence',
  UNSUPPORTED_ANSWER: 'Answer could not be supported',
};

export function refusalLabel(reason: RefusalReason | null): string {
  return reason ? REFUSAL_LABELS[reason] : 'Refused';
}

const MARKER = /^\[([a-z0-9][a-z0-9-]*)\s*§\s*(\d+(?:\.\d+)*)\]$/;

/** "[kyc-cdd-policy §3.2]" -> { docId, section }, or null for anything else. */
export function parseMarker(marker: string): { docId: string; section: string } | null {
  const m = MARKER.exec(marker.trim());
  if (!m?.[1] || !m[2]) return null;
  return { docId: m[1], section: m[2] };
}

/** The chunk a marker points at: a citation first, then a retrieved chunk of the same section. */
export function chunkForMarker(marker: string, citations: Citation[], hits: Hit[]): string | null {
  const parsed = parseMarker(marker);
  if (!parsed) return null;
  const same = (c: { doc_id: string; section: string }) =>
    c.doc_id === parsed.docId && c.section === parsed.section;
  return citations.find(same)?.chunk_id ?? hits.find(same)?.chunk_id ?? null;
}

export function fixed(value: number | null | undefined, digits = 4): string {
  return value === null || value === undefined ? '-' : value.toFixed(digits);
}

export function percent(value: number | null | undefined): string {
  return value === null || value === undefined ? '-' : `${(value * 100).toFixed(1)}%`;
}

export function ms(value: number): string {
  return value < 10 ? `${value.toFixed(1)} ms` : `${Math.round(value)} ms`;
}
