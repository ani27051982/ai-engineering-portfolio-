// Builds metadata filter expressions from editor rows or raw JSON, and parses
// query vectors.
//
// Author: Animesh Kumar Dubey

import type { Filter, Json } from '../api/types';

export type FilterOp = 'eq' | 'ne' | 'in' | 'gte' | 'lte' | 'exists';

export interface FilterRow {
  key: string;
  op: FilterOp;
  value: string;
}

export const FILTER_OPS: { op: FilterOp; label: string }[] = [
  { op: 'eq', label: '=' },
  { op: 'ne', label: '!=' },
  { op: 'in', label: 'in (comma separated)' },
  { op: 'gte', label: '>=' },
  { op: 'lte', label: '<=' },
  { op: 'exists', label: 'exists' },
];

/** A typed value: numbers, booleans and null stay JSON, anything else is a string. */
export function parseValue(raw: string): Json {
  const s = raw.trim();
  if (s === '') return '';
  if (/^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(s)) return Number(s);
  if (s === 'true' || s === 'false') return s === 'true';
  if (s === 'null') return null;
  return s;
}

function number(row: FilterRow): number {
  const n = Number(row.value.trim());
  if (!row.value.trim() || !Number.isFinite(n)) throw new Error(`"${row.key}" needs a number`);
  return n;
}

function clause(row: FilterRow): Filter {
  const key = row.key.trim();
  switch (row.op) {
    case 'eq':
      return { eq: { key, value: parseValue(row.value) } };
    case 'ne':
      return { not: { eq: { key, value: parseValue(row.value) } } };
    case 'in':
      return {
        in: {
          key,
          values: row.value
            .split(',')
            .map((v) => v.trim())
            .filter(Boolean)
            .map(parseValue),
        },
      };
    case 'gte':
      return { range: { key, gte: number(row) } };
    case 'lte':
      return { range: { key, lte: number(row) } };
    case 'exists':
      return { exists: { key } };
  }
}

/** Builds the API filter from builder rows (AND of every row with a key); undefined if none. */
export function buildFilter(rows: FilterRow[]): Filter | undefined {
  const used = rows.filter((r) => r.key.trim());
  if (used.length === 0) return undefined;
  const clauses = used.map(clause);
  return clauses.length === 1 ? clauses[0] : { and: clauses };
}

/** Parses a raw JSON filter; the server validates the shape and depth. */
export function parseFilterJson(text: string): Filter | undefined {
  if (!text.trim()) return undefined;
  const v = JSON.parse(text) as unknown;
  if (typeof v !== 'object' || v === null || Array.isArray(v))
    throw new Error('a filter is a JSON object');
  return v as Filter;
}

/** Parses "0.1, 0.2, ..." or a JSON array into a vector. */
export function parseVector(text: string): number[] {
  const s = text.trim().replace(/^\[|\]$/g, '');
  if (!s) throw new Error('the vector is empty');
  const out = s
    .split(/[\s,]+/)
    .filter(Boolean)
    .map(Number);
  if (out.some((n) => !Number.isFinite(n))) throw new Error('the vector must contain numbers only');
  return out;
}

/** What the filter editor holds. */
export interface FilterState {
  rows: FilterRow[];
  raw: string;
  useRaw: boolean;
}

export const EMPTY_FILTER: FilterState = {
  rows: [{ key: '', op: 'eq', value: '' }],
  raw: '',
  useRaw: false,
};

/** The filter to send, from whichever editor mode is active. Throws on invalid input. */
export function resolveFilter(state: FilterState): Filter | undefined {
  return state.useRaw ? parseFilterJson(state.raw) : buildFilter(state.rows);
}
