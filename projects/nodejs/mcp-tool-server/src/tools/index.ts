import { createIncidentTicket, getServiceStatus, queryMetrics, searchRunbooks } from './ops.js';
import { summarizeIncident } from './summarize.js';
import type { Tool } from './types.js';

export const ALL_TOOLS: readonly Tool[] = [
  searchRunbooks,
  getServiceStatus,
  queryMetrics,
  createIncidentTicket,
  summarizeIncident,
];
