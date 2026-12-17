// Author: Animesh Kumar Dubey

/** How a reason code came about. */
export type ReasonKind = 'rule' | 'fallback' | 'model' | 'system';

export interface ReasonInfo {
  code: string;
  kind: ReasonKind;
  label: string;
}

const HARD_RULES: Record<string, string> = {
  BLOCKED_COUNTRY: 'Country on the block list',
  AMOUNT_OVER_LIMIT: 'Amount over the hard limit',
};

const FALLBACK_RULES: Record<string, string> = {
  FALLBACK_HIGH_AMOUNT: 'Fallback rule: high amount',
  FALLBACK_VELOCITY_1H: 'Fallback rule: many transactions in 1 h',
  FALLBACK_NEW_DEVICE_AND_COUNTRY: 'Fallback rule: new device and new country',
};

const SYSTEM: Record<string, string> = {
  MODEL_TIMEOUT: 'Model timed out',
  MODEL_ERROR: 'Model failed',
};

const MODEL: Record<string, string> = {
  HIGH_AMOUNT: 'High amount',
  NIGHT_TIME: 'Night-time (UTC)',
  NEW_DEVICE: 'New device for the account',
  COUNTRY_MISMATCH: 'Country differs from the last one',
  VELOCITY_1H: 'Transactions in the last hour',
  VELOCITY_24H: 'Transactions in the last 24 h',
  SPEND_VELOCITY_1H: 'Spend in the last hour',
};

/**
 * Labels the service's reason codes (RulesEngine, LogisticModelScorer, DecisionService) and sorts them into hard
 * rule hits, fallback rule hits, model contributions and system events. Unknown codes are shown as they are.
 */
export function describeReason(code: string): ReasonInfo {
  if (HARD_RULES[code]) {
    return { code, kind: 'rule', label: HARD_RULES[code] };
  }
  if (FALLBACK_RULES[code]) {
    return { code, kind: 'fallback', label: FALLBACK_RULES[code] };
  }
  if (SYSTEM[code]) {
    return { code, kind: 'system', label: SYSTEM[code] };
  }
  if (code.startsWith('RISKY_MERCHANT_')) {
    const mcc = code.slice('RISKY_MERCHANT_'.length).toLowerCase().replace(/_/g, ' ');
    return { code, kind: 'model', label: `Merchant category: ${mcc}` };
  }
  return { code, kind: 'model', label: MODEL[code] ?? code };
}

/** Hard and fallback rule hits among the reasons. */
export function ruleHits(reasons: readonly string[]): ReasonInfo[] {
  return reasons.map(describeReason).filter((r) => r.kind === 'rule' || r.kind === 'fallback');
}
