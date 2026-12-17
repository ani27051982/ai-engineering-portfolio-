// Lists the tools the MCP server offers in default mode and in Kafka mode.
//
// Author: Animesh Kumar Dubey

import { createIncidentTicket, createIncidentTicketQueued, getServiceStatus, getTicketRequest, queryMetrics, searchRunbooks } from './ops.js';
import { summarizeIncident } from './summarize.js';
import type { Tool } from './types.js';

/** Default mode: no Kafka, tickets are created synchronously. */
export const ALL_TOOLS: readonly Tool[] = [
  searchRunbooks,
  getServiceStatus,
  queryMetrics,
  createIncidentTicket,
  summarizeIncident,
];

/** Kafka mode: ticket creation goes through the queue, and its status can be read back. */
export const KAFKA_TOOLS: readonly Tool[] = [
  searchRunbooks,
  getServiceStatus,
  queryMetrics,
  createIncidentTicketQueued,
  getTicketRequest,
  summarizeIncident,
];
