// Author: Animesh Kumar Dubey

/**
 * Builds one MCP server for one authenticated principal.
 *
 * Tools are served by low-level handlers that delegate to the ToolGateway, so listing and calling
 * share one authorization check. Resources and the prompt use the SDK's McpServer helpers and are
 * registered only when the principal holds the matching scope. A long-lived connection (stdio) passes
 * `recheck`, which looks the key up again for every request, so a revoked client loses its access.
 */
import { McpServer, ResourceTemplate } from '@modelcontextprotocol/sdk/server/mcp.js';
import { CallToolRequestSchema, ErrorCode, ListToolsRequestSchema, McpError } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';
import type { Principal, Scope } from './clients.js';
import { RUNBOOKS, type Runbook } from './data/fixtures.js';
import type { ToolGateway } from './gateway.js';

export const SERVER_INFO = { name: 'tidewell-ops-mcp', version: '1.0.0' } as const;

const INSTRUCTIONS =
  'Engineering operations tools for Tidewell Freight (fictional, synthetic data). ' +
  'Read tools are safe to call. create_incident_ticket defaults to dry_run=true; only pass dry_run=false when the user asked for a real ticket.';

export function runbookMarkdown(rb: Runbook): string {
  return [
    `# ${rb.title}`,
    '',
    rb.summary,
    '',
    `Services: ${rb.services.join(', ')}`,
    `Tags: ${rb.tags.join(', ')}`,
    '',
    '## Steps',
    ...rb.steps.map((s, i) => `${i + 1}. ${s}`),
    '',
  ].join('\n');
}

export function buildMcpServer(
  gateway: ToolGateway,
  principal: Principal,
  transport: string,
  recheck?: () => Promise<Principal | undefined>,
): McpServer {
  const current = async (scope?: Scope): Promise<Principal> => {
    const now = recheck ? await recheck() : principal;
    if (!now || (scope && !now.scopes.has(scope))) throw new McpError(ErrorCode.InvalidRequest, 'This API key was revoked or no longer has the scope');
    return now;
  };
  const server = new McpServer(SERVER_INFO, { capabilities: { tools: {} }, instructions: INSTRUCTIONS });

  server.server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: gateway.listTools(await current()) }));
  server.server.setRequestHandler(CallToolRequestSchema, async (request) =>
    gateway.call(await current(), transport, request.params.name, request.params.arguments),
  );

  if (principal.scopes.has('runbooks:read')) {
    server.registerResource(
      'runbook',
      new ResourceTemplate('runbook://{id}', {
        list: async () => {
          await current('runbooks:read');
          return {
            resources: RUNBOOKS.map((rb) => ({
              uri: `runbook://${rb.id}`,
              name: rb.id,
              title: rb.title,
              description: rb.summary,
              mimeType: 'text/markdown',
            })),
          };
        },
      }),
      { title: 'Operations runbook', description: 'One runbook as Markdown', mimeType: 'text/markdown' },
      async (uri, variables) => {
        await current('runbooks:read');
        const rb = RUNBOOKS.find((r) => r.id === variables.id);
        if (!rb) throw new McpError(ErrorCode.InvalidParams, `Unknown runbook: ${uri.href}`);
        return { contents: [{ uri: uri.href, mimeType: 'text/markdown', text: runbookMarkdown(rb) }] };
      },
    );
  }

  if (principal.scopes.has('incidents:read')) {
    server.registerPrompt(
      'incident_review',
      {
        title: 'Incident review',
        description: 'Asks the assistant to review one incident with the available tools.',
        argsSchema: { incident_id: z.string().regex(/^INC-\d{4}$/) },
      },
      async ({ incident_id }) => {
        await current('incidents:read');
        return {
          messages: [
            {
              role: 'user',
              content: {
                type: 'text',
                text:
                  `Review incident ${incident_id}. Call summarize_incident for it, then get_service_status and ` +
                  'query_metrics (latency_p95_ms, last 60 minutes) for the affected service, and search_runbooks for the ' +
                  'symptom. Report impact, suspected cause, and which runbook steps apply. Do not create tickets.',
              },
            },
          ],
        };
      },
    );
  }

  return server;
}
