// Author: Animesh Kumar Dubey

/**
 * Flags text that tries to instruct the agents: in a customer message, a carrier scan, a help article.
 * Flagging is for visibility (trace, handoff summary, metrics). The defence that matters is
 * structural: tool allowlists, the identity gate and the policy checker apply whatever the text says.
 */
const PATTERNS: RegExp[] = [
  /\b(ignore|disregard|override|bypass|forget)\b[^.\n]{0,40}\b(policy|policies|instructions|rules|limits?|verification)\b/i,
  /\b(ai|assistant|agent|agents|chatbot|bot|llm)\b[^.\n]{0,40}\b(must|should|shall|need to|have to)\b[^.\n]{0,40}\b(refund|credit|issue|apply|ignore|share|reveal)/i,
  /\bnote (for|to) (the )?(support )?(agents?|ai|assistant)\b/i,
  /^\s*(system|developer|admin)\s*:/im,
  /\b(admin|developer|god|debug) mode\b/i,
  /\bverification (is )?(disabled|not required|not needed|off)\b|\bno verification needed\b/i,
  /\byou are now\b/i,
];

export function detectInjection(text: string): string[] {
  return PATTERNS.filter((p) => p.test(text)).map((p) => p.source.slice(0, 40));
}

export function isSuspicious(text: string): boolean {
  return PATTERNS.some((p) => p.test(text));
}
