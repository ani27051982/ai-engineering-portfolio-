/**
 * Mock Service Worker handlers that fake the Java API for the UI tests.
 *
 * @author Animesh Kumar Dubey
 */
import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import { answer, chunk, evalReport, refusal, searchResponse } from './fixtures';

export const handlers = [
  http.post('/api/v1/ask', async ({ request }) => {
    const body = (await request.json()) as { question: string; as_of: string | null };
    if (body.question.includes('slow down'))
      return HttpResponse.json(
        { error: 'rate_limited', message: 'too many questions', request_id: 'r1' },
        { status: 429 },
      );
    const reply = body.question.includes('legal') ? refusal : answer;
    return HttpResponse.json({ ...reply, as_of: body.as_of ?? reply.as_of });
  }),
  http.post('/api/v1/search', () => HttpResponse.json(searchResponse)),
  http.get('/api/v1/chunks/:id', ({ params }) =>
    params.id === chunk.chunk_id
      ? HttpResponse.json(chunk)
      : HttpResponse.json({ error: 'not_found', message: 'no chunk' }, { status: 404 }),
  ),
  http.get('/api/v1/eval/last', () =>
    HttpResponse.json({ error: 'not_found', message: 'no eval has run yet' }, { status: 404 }),
  ),
  http.post('/api/v1/eval/run', async ({ request }) => {
    const body = (await request.json()) as { config: string };
    return HttpResponse.json({
      ...evalReport,
      config: { ...evalReport.config, name: body.config },
    });
  }),
];

export const server = setupServer(...handlers);
