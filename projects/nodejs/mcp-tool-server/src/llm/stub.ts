// Author: Animesh Kumar Dubey

/**
 * Deterministic stand-in summariser. It is NOT a language model: it reads the incident events that
 * the prompt embeds between <events> markers and applies fixed rules (last change before the first
 * alert is the suspected cause, and so on). It exists so the server, tests and CI run offline with
 * no API key, and so the AI-backed tool's validation path is exercised end to end.
 */
import type { CompletionRequest, LlmClient } from './adapter.js';

interface StubEvent {
  at: string;
  kind: string;
  actor?: string;
  text: string;
}

function hhmm(iso: string): string {
  return iso.length >= 16 ? `${iso.slice(11, 16)} UTC` : iso;
}

function minutesBetween(a: string, b: string): number {
  return Math.round((Date.parse(b) - Date.parse(a)) / 60_000);
}

export class StubClient implements LlmClient {
  readonly provider = 'stub' as const;
  readonly model = 'stub-summariser';

  async complete(req: CompletionRequest): Promise<string> {
    const match = /<events>\n([\s\S]*?)\n<\/events>/.exec(req.user);
    const events: StubEvent[] = (match?.[1] ?? '')
      .split('\n')
      .filter((l) => l.trim() !== '')
      .map((l) => JSON.parse(l) as StubEvent);

    const firstAlert = events.find((e) => e.kind === 'alert');
    const resolved = events.find((e) => e.kind === 'resolve');
    const changes = events.filter(
      (e) => (e.kind === 'deploy' || e.kind === 'config_change') && (!firstAlert || e.at <= firstAlert.at),
    );
    const cause = changes.at(-1);

    let impact = firstAlert ? `First alert at ${hhmm(firstAlert.at)}: ${firstAlert.text}.` : 'No alert recorded.';
    if (firstAlert && resolved) impact += ` Resolved after ${minutesBetween(firstAlert.at, resolved.at)} minutes.`;
    else if (firstAlert) impact += ' Still open at the last event.';
    const userNotes = events.filter((e) => e.kind === 'note').map((e) => e.text);
    if (userNotes.length > 0) impact += ` Notes: ${userNotes.join('; ')}.`;

    const suspected = cause
      ? `${cause.kind === 'deploy' ? 'Deploy' : 'Config change'} ${minutesBetween(cause.at, firstAlert?.at ?? cause.at)} minutes before the first alert: ${cause.text}.`
      : 'No deploy or config change recorded before the first alert; cause not identified from the timeline.';

    const nextSteps: string[] = [];
    if (!resolved) nextSteps.push('Incident is still open: continue mitigation and post an update.');
    if (cause) nextSteps.push(`Confirm or rule out the change as the cause: ${cause.text}.`);
    if (events.some((e) => e.kind === 'action' && /roll(ed)? ?back/i.test(e.text))) {
      nextSteps.push('Keep the rollback in place until a fixed release passes load testing.');
    }
    if (resolved) nextSteps.push('Write the post-incident review and link it to the ticket.');
    if (nextSteps.length === 0) nextSteps.push('Collect more timeline events before drawing conclusions.');

    const timeline = events
      .filter((e) => e.kind !== 'note')
      .slice(0, 12)
      .map((e) => ({ at: hhmm(e.at), event: `${e.kind}: ${e.text}` }));

    return JSON.stringify({ impact, timeline, suspected_cause: suspected, next_steps: nextSteps });
  }
}
