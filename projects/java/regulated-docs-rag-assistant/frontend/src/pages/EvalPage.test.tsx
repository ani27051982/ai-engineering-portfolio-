/**
 * Eval report screen: empty state, a run, the metrics tables and the per-question filter.
 *
 * @author Animesh Kumar Dubey
 */
import { screen, waitFor, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('EvalPage', () => {
  it('runs the evaluation and shows metrics and outcomes', async () => {
    const { user } = renderApp('/eval');
    expect(await screen.findByText(/No evaluation has run/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Degraded config' }));
    expect(await screen.findByTestId('metric-hallucination_rate_residual')).toHaveTextContent(
      '0.1528',
    );
    expect(screen.getByTestId('metric-false_refusal_rate')).toHaveTextContent('0.0968');
    expect(screen.getByText('degraded')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Default config' }));
    await waitFor(() => {
      expect(screen.getByTestId('metric-hallucination_rate_residual')).toHaveTextContent('0.0000');
    });

    const perQuestion = screen.getByText('Per question').closest('section');
    if (!perQuestion) throw new Error('no per-question card');
    expect(within(perQuestion).getAllByRole('row')).toHaveLength(7);
    await user.click(within(perQuestion).getByRole('checkbox'));
    expect(within(perQuestion).getAllByRole('row')).toHaveLength(4); // q02, q04, u05 missed
  });
});
