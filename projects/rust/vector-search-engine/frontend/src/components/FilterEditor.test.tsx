// Tests for the metadata filter editor: editing, adding and removing condition
// rows, and switching to the raw JSON expression.
//
// Author: Animesh Kumar Dubey

import { fireEvent, render, screen } from '@testing-library/react';
import { useState } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { EMPTY_FILTER, type FilterState } from '../lib/filter';
import { FilterEditor } from './FilterEditor';

function Harness({ onState }: { onState: (s: FilterState) => void }) {
  const [state, setState] = useState<FilterState>(EMPTY_FILTER);
  return (
    <FilterEditor
      value={state}
      onChange={(s) => {
        onState(s);
        setState(s);
      }}
    />
  );
}

describe('FilterEditor', () => {
  it('builds condition rows and removes them', () => {
    const onState = vi.fn<(s: FilterState) => void>();
    render(<Harness onState={onState} />);
    const before = screen.queryAllByLabelText(/key$/).length;

    fireEvent.click(screen.getByRole('button', { name: '+ add condition' }));
    const n = before + 1;
    fireEvent.change(screen.getByLabelText(`Filter ${n} key`), { target: { value: 'topic' } });
    fireEvent.change(screen.getByLabelText(`Filter ${n} operator`), { target: { value: 'in' } });
    fireEvent.change(screen.getByLabelText(`Filter ${n} value`), { target: { value: 'a, b' } });
    expect(onState).toHaveBeenLastCalledWith(
      expect.objectContaining({
        rows: expect.arrayContaining([{ key: 'topic', op: 'in', value: 'a, b' }]) as unknown,
      }),
    );

    // "exists" takes no value
    fireEvent.change(screen.getByLabelText(`Filter ${n} operator`), {
      target: { value: 'exists' },
    });
    expect(screen.getByLabelText(`Filter ${n} value`)).toBeDisabled();

    fireEvent.click(screen.getByRole('button', { name: `Remove filter ${n}` }));
    expect(screen.queryByLabelText(`Filter ${n} key`)).not.toBeInTheDocument();
    expect(onState.mock.lastCall?.[0].rows).toHaveLength(before);
  });

  it('switches to the raw JSON expression', () => {
    const onState = vi.fn<(s: FilterState) => void>();
    render(<Harness onState={onState} />);
    fireEvent.click(screen.getByRole('checkbox', { name: 'JSON' }));
    const text = screen.getByLabelText('Filter JSON');
    expect(screen.queryByRole('button', { name: '+ add condition' })).not.toBeInTheDocument();
    fireEvent.change(text, { target: { value: '{"exists": {"key": "topic"}}' } });
    expect(onState.mock.lastCall?.[0]).toMatchObject({
      useRaw: true,
      raw: '{"exists": {"key": "topic"}}',
    });
  });
});
