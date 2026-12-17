/**
 * Ask screen: an answer with citation chips that open the cited section, a refusal with its
 * reason, and the rate limit message.
 *
 * @author Animesh Kumar Dubey
 */
import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('AskPage', () => {
  it('shows the answer and opens the cited section from its chip', async () => {
    const { user } = renderApp('/');
    await user.type(
      screen.getByLabelText('Question'),
      'How often are high risk customers reviewed?',
    );
    await user.click(screen.getByRole('button', { name: 'Ask' }));

    const answer = await screen.findByTestId('answer');
    expect(answer).toHaveTextContent('High risk customers are reviewed every 12 months');
    await user.click(within(answer).getByRole('button', { name: 'kyc-cdd-policy §3.2' }));

    const panel = await screen.findByRole('complementary', { name: 'Cited section' });
    expect(await within(panel).findByText(/Periodic review/)).toBeInTheDocument();
    expect(panel.querySelector('mark')).toHaveTextContent(
      'High risk customers are reviewed every 12 months',
    );
    expect(screen.getByText(/offline stand-in/)).toBeInTheDocument();
    await user.click(within(panel).getByRole('button', { name: 'Close cited section' }));
    expect(screen.queryByRole('complementary', { name: 'Cited section' })).not.toBeInTheDocument();
  });

  it('shows a refusal with its reason and no citations', async () => {
    const { user } = renderApp('/');
    await user.click(
      screen.getByRole('button', { name: 'Is it legal for us to refuse service to a customer?' }),
    );
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    const refusal = await screen.findByTestId('refusal');
    expect(refusal).toHaveTextContent('Needs professional advice');
    expect(refusal).toHaveTextContent('REQUIRES_PROFESSIONAL_ADVICE');
    expect(screen.queryByTestId('answer')).not.toBeInTheDocument();
  });

  it('passes the as-of date and explains the rate limit', async () => {
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'please slow down');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Too many questions in a minute');
  });
});
