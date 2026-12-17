// Maps UTF-8 byte offsets to string indices and splits text into plain and
// finding segments.
//
// Author: Animesh Kumar Dubey

import type { Finding } from '../api/types';

/**
 * The proxy reports findings as UTF-8 byte offsets (Rust string indices); JavaScript
 * strings index UTF-16 code units. Converts a byte offset into a string index.
 */
export function byteToIndex(text: string, byteOffset: number): number {
  let bytes = 0;
  let i = 0;
  while (i < text.length && bytes < byteOffset) {
    const cp = text.codePointAt(i) ?? 0;
    bytes += cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
    i += cp > 0xffff ? 2 : 1;
  }
  return i;
}

export interface Segment {
  text: string;
  finding?: Finding;
}

/** Splits a text into plain runs and finding runs (overlaps: the earlier finding wins). */
export function segment(text: string, findings: Finding[]): Segment[] {
  const spans = findings
    .map((f) => ({ f, start: byteToIndex(text, f.start), end: byteToIndex(text, f.end) }))
    .filter((s) => s.end > s.start)
    .sort((a, b) => a.start - b.start || b.end - a.end);
  const out: Segment[] = [];
  let pos = 0;
  for (const s of spans) {
    if (s.start < pos) continue;
    if (s.start > pos) out.push({ text: text.slice(pos, s.start) });
    out.push({ text: text.slice(s.start, s.end), finding: s.f });
    pos = s.end;
  }
  if (pos < text.length) out.push({ text: text.slice(pos) });
  return out;
}
