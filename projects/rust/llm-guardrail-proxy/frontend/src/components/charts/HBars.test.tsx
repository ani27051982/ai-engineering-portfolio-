// Tests for the horizontal bar chart: bar widths relative to the longest bar, the
// total at each bar's end and the tooltip on hover and focus.
//
// Author: Animesh Kumar Dubey

import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { HBars, type HBarRow } from './HBars';

const rows: HBarRow[] = [
  {
    key: 'acme',
    label: 'acme',
    total: '30',
    segments: [
      { key: 'allowed', label: 'Allowed', value: 20, color: 'red', display: '20' },
      { key: 'blocked', label: 'Blocked', value: 10, color: 'blue', display: '10' },
      { key: 'error', label: 'Error', value: 0, color: 'green', display: '0' },
    ],
  },
  {
    key: 'globex',
    label: 'globex',
    total: '15',
    segments: [{ key: 'allowed', label: 'Allowed', value: 15, color: 'red', display: '15' }],
  },
];

describe('HBars', () => {
  it('draws each bar relative to the longest one, skipping empty segments', () => {
    render(<HBars rows={rows} ariaLabel="Requests by tenant" />);
    const list = screen.getByRole('list', { name: 'Requests by tenant' });
    const acme = screen.getByLabelText('acme: 30');
    const globex = screen.getByLabelText('globex: 15');
    expect(list).toContainElement(acme);
    const acmeBar = acme.querySelector<HTMLElement>('.flex.h-full');
    const globexBar = globex.querySelector<HTMLElement>('.flex.h-full');
    expect(acmeBar?.style.width).toBe('100%');
    expect(globexBar?.style.width).toBe('50%');
    expect(acmeBar?.children).toHaveLength(2);
  });

  it('shows a tooltip with every segment on hover and focus, for stacked bars only', () => {
    render(<HBars rows={rows} ariaLabel="Requests by tenant" />);
    const acme = screen.getByLabelText('acme: 30');
    fireEvent.pointerEnter(acme);
    const tip = screen.getByRole('tooltip');
    expect(tip).toHaveTextContent('acme');
    expect(tip).toHaveTextContent('20Allowed');
    expect(tip).toHaveTextContent('10Blocked');
    fireEvent.pointerLeave(acme);
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument();

    fireEvent.focus(acme);
    expect(screen.getByRole('tooltip')).toBeInTheDocument();
    fireEvent.blur(acme);
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument();

    // a bar with one segment needs no breakdown
    fireEvent.pointerEnter(screen.getByLabelText('globex: 15'));
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument();
  });

  it('draws empty bars when every value is zero', () => {
    render(<HBars ariaLabel="Empty" rows={[{ key: 'z', label: 'z', total: '0', segments: [] }]} />);
    const bar = screen.getByLabelText('z: 0').querySelector<HTMLElement>('.flex.h-full');
    expect(bar?.style.width).toBe('0%');
  });
});
