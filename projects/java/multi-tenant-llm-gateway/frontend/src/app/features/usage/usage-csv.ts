// Converts usage records to RFC 4180 CSV, neutralising spreadsheet formulas.
//
// Author: Animesh Kumar Dubey

import { UsageRecord } from '../../core/api.models';

const COLUMNS: (keyof UsageRecord)[] = [
  'requestId',
  'occurredAt',
  'model',
  'provider',
  'providerModel',
  'cacheHit',
  'promptTokens',
  'completionTokens',
  'totalTokens',
  'costUsd',
];

function cell(value: unknown): string {
  const text = value == null ? '' : String(value);
  // Quote fields with separators or quotes, and neutralise spreadsheet formulas.
  const safe = /^[=+\-@]/.test(text) ? "'" + text : text;
  return /[",\n]/.test(safe) ? '"' + safe.replace(/"/g, '""') + '"' : safe;
}

/** RFC 4180 CSV of usage records, header first. */
export function toCsv(records: UsageRecord[]): string {
  const lines = [COLUMNS.join(',')];
  for (const r of records) {
    lines.push(COLUMNS.map((c) => cell(r[c])).join(','));
  }
  return lines.join('\n') + '\n';
}
