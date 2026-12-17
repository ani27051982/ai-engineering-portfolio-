// Tests for the trigger page: scenario fill and submit, Kafka queued mode and
// validation errors.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('TriggerPage', () => {
  it('fills the alert from a scenario, posts it and opens the incident', async () => {
    let body: unknown;
    server.use(
      http.post('/api/alerts', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json(
          {
            alert_id: 'alt-75dfb97df2c4',
            incident_id: 'inc-d10505fc2e86',
            run_id: 'run-811b98545e23',
            outcome: 'opened',
          },
          { status: 202 },
        );
      }),
    );
    const { user } = renderApp('/trigger');
    await user.selectOptions(
      await screen.findByLabelText('Scenario'),
      's11-upstream-payment-provider',
    );
    expect(screen.getByLabelText('Service')).toHaveValue('checkout');
    expect(screen.getByLabelText('Signal')).toHaveValue('error_rate');
    await user.clear(screen.getByLabelText('Value'));
    await user.type(screen.getByLabelText('Value'), '0.21');
    await user.click(screen.getByRole('button', { name: 'Fire alert' }));
    expect(
      await screen.findByRole('heading', { name: 'checkout 5xx ratio above 5% for 3 minutes' }),
    ).toBeInTheDocument();
    expect(body).toEqual({
      scenario: 's11-upstream-payment-provider',
      service: 'checkout',
      signal: 'error_rate',
      summary: 'checkout 5xx ratio above 5%',
      value: 0.21,
    });
  });

  it('says where a queued alert went in Kafka mode', async () => {
    server.use(
      http.post('/api/alerts', () =>
        HttpResponse.json(
          { alert_id: 'alt-1', outcome: 'queued', topic: 'ops.alert.fired' },
          { status: 202 },
        ),
      ),
    );
    const { user } = renderApp('/trigger');
    await user.selectOptions(
      await screen.findByLabelText('Scenario'),
      's05-memory-leak-recommendations',
    );
    await user.click(screen.getByRole('button', { name: 'Fire alert' }));
    expect(await screen.findByRole('status')).toHaveTextContent(
      'Queued on ops.alert.fired as alt-1',
    );
  });

  it('keeps the button off for an invalid service name and shows API validation errors', async () => {
    server.use(
      http.post('/api/alerts', () =>
        HttpResponse.json(
          {
            detail: [{ loc: ['body', 'summary'], msg: 'String should have at least 1 character' }],
          },
          { status: 422 },
        ),
      ),
    );
    const { user } = renderApp('/trigger');
    await user.selectOptions(await screen.findByLabelText('Scenario'), 's01-bad-deploy-checkout');
    await user.clear(screen.getByLabelText('Service'));
    await user.type(screen.getByLabelText('Service'), 'Checkout!');
    expect(screen.getByRole('button', { name: 'Fire alert' })).toBeDisabled();
    await user.clear(screen.getByLabelText('Service'));
    await user.type(screen.getByLabelText('Service'), 'checkout');
    await user.click(screen.getByRole('button', { name: 'Fire alert' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'summary: String should have at least 1 character',
    );
  });
});
