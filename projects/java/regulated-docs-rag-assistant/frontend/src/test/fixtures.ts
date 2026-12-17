/**
 * API responses captured from the running Java service (offline profile, extractive stand-in
 * generator) and typed for the tests. The eval report keeps six of the 79 questions.
 *
 * @author Animesh Kumar Dubey
 */
import type { AskResponse, ChunkView, EvalReport, SearchResponse } from '../api/types';
import answerJson from './fixtures/answer.json';
import chunkJson from './fixtures/chunk.json';
import evalJson from './fixtures/eval.json';
import refusalJson from './fixtures/refusal.json';
import searchJson from './fixtures/search.json';

export const answer = answerJson as AskResponse;
export const refusal = refusalJson as AskResponse;
export const searchResponse = searchJson as SearchResponse;
export const chunk: ChunkView = chunkJson;
export const evalReport = evalJson as unknown as EvalReport;
