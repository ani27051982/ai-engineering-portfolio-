// Admin API calls for health, clients, tools, audit and rate limits, plus their
// query keys.
//
// Author: Animesh Kumar Dubey

import { getJson, query } from './http';
import type {
  AuditResponse,
  ClientsResponse,
  Health,
  RateLimitsResponse,
  ToolsResponse,
  VerifyResponse,
} from './types';

function bearer(key: string): RequestInit {
  return { headers: { authorization: `Bearer ${key}` } };
}

/** /health is public; every /admin route needs the admin key (never a client key). */
export const api = {
  health: () => getJson<Health>('/health'),
  clients: (adminKey: string) => getJson<ClientsResponse>('/admin/clients', bearer(adminKey)),
  tools: (adminKey: string) => getJson<ToolsResponse>('/admin/tools', bearer(adminKey)),
  audit: (adminKey: string, limit: number) =>
    getJson<AuditResponse>(`/admin/audit${query({ limit })}`, bearer(adminKey)),
  verifyAudit: (adminKey: string) =>
    getJson<VerifyResponse>('/admin/audit/verify', bearer(adminKey)),
  rateLimits: (adminKey: string) =>
    getJson<RateLimitsResponse>('/admin/rate-limits', bearer(adminKey)),
};

/** Query keys. Admin queries share the "admin" prefix so a new admin key can drop them all. */
export const keys = {
  health: ['health'] as const,
  admin: ['admin'] as const,
  clients: ['admin', 'clients'] as const,
  tools: ['admin', 'tools'] as const,
  audit: (limit: number) => ['admin', 'audit', limit] as const,
  verify: ['admin', 'audit-verify'] as const,
  rateLimits: ['admin', 'rate-limits'] as const,
};
