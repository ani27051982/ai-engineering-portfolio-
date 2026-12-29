/**
 * Ask screen: an answer with citation chips that open the cited section, a refusal with its
 * reason, and the rate limit message.
 *
 * @author Animesh Kumar Dubey
 */
import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { answer } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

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

  it('passes the as-of date to the service and shows it with the answer', async () => {
    const { user } = renderApp('/');
    await user.click(
      screen.getByRole('button', { name: 'How often are high risk customers reviewed?' }),
    );
    await user.type(screen.getByLabelText('As of (optional)'), '2024-06-30');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByText('as of 2024-06-30')).toBeInTheDocument();
  });

  it('explains the rate limit', async () => {
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'please slow down');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Too many questions in a minute');
  });

  it('opens a retrieved section without a quote and shows when it cannot be loaded', async () => {
    const { user } = renderApp('/');
    await user.click(
      screen.getByRole('button', { name: 'How often are high risk customers reviewed?' }),
    );
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    await screen.findByTestId('answer');

    // The section the answer cites: full text, nothing highlighted without a quote.
    await user.click(
      screen.getByRole('button', { name: /^1\. kyc-cdd-policy §3\.2 Periodic review/ }),
    );
    const panel = await screen.findByRole('complementary', { name: 'Cited section' });
    expect(
      await within(panel).findByText(/A review refreshes the identity documents/),
    ).toBeInTheDocument();
    expect(panel.querySelector('mark')).toBeNull();

    // A section the fixture API does not know: the panel keeps its id and shows the error.
    await user.click(screen.getByRole('button', { name: /^2\. kyc-cdd-policy §4\.1/ }));
    expect(await within(panel).findByRole('alert')).toHaveTextContent('no chunk');
    expect(within(panel).getByText('kyc-cdd-policy:3.1:4.1:1')).toBeInTheDocument();
  });

  it('marks unsupported sentences when the check is off, plain markers and a cached answer', async () => {
    const [sentence] = answer.sentences;
    if (!sentence) throw new Error('no sentence in the fixture');
    server.use(
      http.post('/api/v1/ask', () =>
        HttpResponse.json({
          ...answer,
          cached: true,
          generator_stand_in: false,
          citations: [],
          retrieval: [],
          citation_check: false,
          sentences: [{ ...sentence, markers: ['[unknown §9]'], supported: false }],
        }),
      ),
    );
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'x');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    const text = await screen.findByTestId('answer');
    expect(within(text).getByText('[unknown §9]')).toBeInTheDocument();
    expect(within(text).queryByRole('button')).not.toBeInTheDocument();
    expect(within(text).getByText('unsupported')).toBeInTheDocument();
    expect(screen.getByText(/citation check is switched off/)).toBeInTheDocument();
    expect(screen.getByText('cached')).toBeInTheDocument();
    expect(screen.queryByText(/offline stand-in/)).not.toBeInTheDocument();
    expect(screen.queryByText('Retrieved sections')).not.toBeInTheDocument();
  });

  it('never shows a sentence that failed the check, and says how many were removed', async () => {
    const [sentence] = answer.sentences;
    if (!sentence) throw new Error('no sentence in the fixture');
    const invented = {
      ...sentence,
      text: 'Every client receives a free toaster.',
      supported: false,
    };
    let removed = 1;
    server.use(
      http.post('/api/v1/ask', () =>
        HttpResponse.json({
          ...answer,
          sentences: [sentence, invented],
          removed_sentences: removed,
          ranking_note: 'the embedding service failed, so the sections are ranked by keywords only',
        }),
      ),
    );
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'x');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByTestId('answer')).toHaveTextContent('every 12 months');
    expect(screen.queryByText(/toaster/)).not.toBeInTheDocument();
    expect(screen.getByText('1 sentence removed by the citation check.')).toBeInTheDocument();
    expect(screen.getByText(/ranked by keywords only/)).toBeInTheDocument();
    removed = 2;
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(
      await screen.findByText('2 sentences removed by the citation check.'),
    ).toBeInTheDocument();
  });
});
