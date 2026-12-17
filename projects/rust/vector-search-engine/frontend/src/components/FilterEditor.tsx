// React metadata filter editor with a row builder of AND clauses or a raw JSON
// expression.
//
// Author: Animesh Kumar Dubey

import { FILTER_OPS, type FilterOp, type FilterRow, type FilterState } from '../lib/filter';
import { Button, inputClass } from './ui';

/** Metadata filter: a row builder (AND of clauses) or the raw JSON expression. */
export function FilterEditor({
  value,
  onChange,
}: {
  value: FilterState;
  onChange: (f: FilterState) => void;
}) {
  const setRow = (i: number, patch: Partial<FilterRow>) =>
    onChange({ ...value, rows: value.rows.map((r, j) => (j === i ? { ...r, ...patch } : r)) });
  return (
    <fieldset className="space-y-2">
      <legend className="flex w-full items-center justify-between text-xs font-medium text-slate-700">
        Metadata filter
        <label className="flex items-center gap-1 font-normal text-slate-600">
          <input
            type="checkbox"
            checked={value.useRaw}
            onChange={(e) => onChange({ ...value, useRaw: e.target.checked })}
          />
          JSON
        </label>
      </legend>
      {value.useRaw ? (
        <textarea
          aria-label="Filter JSON"
          rows={4}
          className={`${inputClass} font-mono text-xs`}
          placeholder='{"and": [{"eq": {"key": "topic", "value": "volume-snapshots"}}]}'
          value={value.raw}
          onChange={(e) => onChange({ ...value, raw: e.target.value })}
        />
      ) : (
        <>
          {value.rows.map((row, i) => (
            <div key={i} className="grid grid-cols-[1fr_auto_1fr_auto] gap-1">
              <input
                aria-label={`Filter ${i + 1} key`}
                placeholder="key"
                className={`${inputClass} py-1.5 text-xs`}
                value={row.key}
                onChange={(e) => setRow(i, { key: e.target.value })}
              />
              <select
                aria-label={`Filter ${i + 1} operator`}
                className="rounded-md px-1 text-xs ring-1 ring-slate-300"
                value={row.op}
                onChange={(e) => setRow(i, { op: e.target.value as FilterOp })}
              >
                {FILTER_OPS.map((o) => (
                  <option key={o.op} value={o.op}>
                    {o.label}
                  </option>
                ))}
              </select>
              <input
                aria-label={`Filter ${i + 1} value`}
                placeholder={row.op === 'exists' ? '' : 'value'}
                disabled={row.op === 'exists'}
                className={`${inputClass} py-1.5 text-xs`}
                value={row.value}
                onChange={(e) => setRow(i, { value: e.target.value })}
              />
              <Button
                variant="ghost"
                className="px-2 py-1 text-xs"
                aria-label={`Remove filter ${i + 1}`}
                onClick={() => onChange({ ...value, rows: value.rows.filter((_, j) => j !== i) })}
              >
                x
              </Button>
            </div>
          ))}
          <Button
            variant="ghost"
            className="px-2 py-1 text-xs"
            onClick={() =>
              onChange({ ...value, rows: [...value.rows, { key: '', op: 'eq', value: '' }] })
            }
          >
            + add condition
          </Button>
        </>
      )}
    </fieldset>
  );
}
