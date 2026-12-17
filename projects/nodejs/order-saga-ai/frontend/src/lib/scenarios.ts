// Synthetic order scenarios and payment tokens offered on the place-order form.
//
// Author: Animesh Kumar Dubey

import type { CreateOrderInput } from '../api/types';

/**
 * Synthetic order inputs, the same as the backend's examples/*.json plus the other scenarios the
 * deterministic simulators support (payment tokens, postal code 00000 for a carrier outage, an
 * address the validator rejects, a customer note). Inputs only: nothing here is shown as data.
 */
const ADDRESS = {
  name: 'Robin Vale',
  street: '12 Alder Way',
  city: 'Portland',
  postalCode: '97201',
  country: 'US',
};

export interface Scenario {
  id: string;
  label: string;
  expect: string;
  input: CreateOrderInput;
}

export const DEFAULT_SCENARIO: Scenario = {
  id: 'happy-path',
  label: 'Happy path',
  expect: 'Reserved, authorized and shipped: COMPLETED.',
  input: {
    customerId: 'cust-042',
    lines: [
      { sku: 'TENT-2P', quantity: 1 },
      { sku: 'BOTTLE-1L', quantity: 2 },
    ],
    paymentToken: 'tok_ok',
    shippingAddress: ADDRESS,
  },
};

export const SCENARIOS: Scenario[] = [
  DEFAULT_SCENARIO,
  {
    id: 'partial-stock',
    label: 'Partial stock',
    expect: 'Stock shortage; the agent proposes ship_partial and the guardrails accept it.',
    input: {
      customerId: 'cust-043',
      lines: [{ sku: 'STOVE-MINI', quantity: 3 }],
      paymentToken: 'tok_ok',
      shippingAddress: ADDRESS,
    },
  },
  {
    id: 'suspected-fraud',
    label: 'Suspected fraud',
    expect: 'Payment declined; the agent escalates and the order waits in the review queue.',
    input: {
      customerId: 'cust-044',
      lines: [{ sku: 'TENT-2P', quantity: 1 }],
      paymentToken: 'tok_suspected_fraud',
      shippingAddress: ADDRESS,
    },
  },
  {
    id: 'carrier-outage',
    label: 'Carrier outage',
    expect: 'Shipping fails on every attempt, is dead-lettered, and the saga compensates.',
    input: {
      customerId: 'cust-045',
      lines: [{ sku: 'BOTTLE-1L', quantity: 1 }],
      paymentToken: 'tok_ok',
      shippingAddress: { ...ADDRESS, postalCode: '00000' },
    },
  },
  {
    id: 'processor-down',
    label: 'Processor down',
    expect: 'Payment declined twice; the agent retries once, then cancels and refunds.',
    input: {
      customerId: 'cust-046',
      lines: [{ sku: 'BAG-20F', quantity: 1 }],
      paymentToken: 'tok_processor_down',
      shippingAddress: ADDRESS,
    },
  },
  {
    id: 'bad-address',
    label: 'Invalid address',
    expect: 'Address rejected; the agent asks the customer and the order goes on hold.',
    input: {
      customerId: 'cust-047',
      lines: [{ sku: 'JACKET-M', quantity: 1 }],
      paymentToken: 'tok_ok',
      shippingAddress: { ...ADDRESS, postalCode: '9720' },
    },
  },
];

export const PAYMENT_TOKENS: { value: string; label: string }[] = [
  { value: 'tok_ok', label: 'tok_ok (authorizes)' },
  { value: 'tok_insufficient_funds', label: 'tok_insufficient_funds (declines)' },
  { value: 'tok_suspected_fraud', label: 'tok_suspected_fraud (declines)' },
  { value: 'tok_processor_flaky', label: 'tok_processor_flaky (declines once, then authorizes)' },
  { value: 'tok_processor_down', label: 'tok_processor_down (always declines)' },
];
