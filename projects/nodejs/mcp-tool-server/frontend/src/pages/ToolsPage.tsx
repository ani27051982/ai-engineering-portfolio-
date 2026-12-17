// Tool catalog page showing each tool's scope, hints, redacted fields, clients
// and JSON Schema.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';
import { api, keys } from '../api/admin';
import type { AdminTool } from '../api/types';
import { AdminError, AdminKeyMissing, ScopeBadge } from '../components/admin';
import {
  Badge,
  Card,
  EmptyState,
  JsonBlock,
  LoadingState,
  PageHeader,
  Table,
  Td,
  Th,
} from '../components/ui';
import { describeFields } from '../lib/schema';
import { useAdminQuery } from '../lib/useAdmin';

function Hints({ tool }: { tool: AdminTool }) {
  const a = tool.annotations;
  return (
    <div className="flex flex-wrap gap-1">
      {a.readOnlyHint === true && <Badge tone="green">read only</Badge>}
      {a.readOnlyHint === false && <Badge tone="amber">writes</Badge>}
      {a.destructiveHint === true && <Badge tone="red">destructive</Badge>}
      {a.idempotentHint === true && <Badge>idempotent</Badge>}
      {a.openWorldHint === true && <Badge tone="violet">calls a model</Badge>}
    </div>
  );
}

function ToolCard({ tool }: { tool: AdminTool }) {
  const fields = describeFields(tool.input_schema);
  return (
    <Card
      title={
        <span className="flex flex-wrap items-center gap-2">
          <span className="font-mono">{tool.name}</span>
          <span className="font-normal text-slate-500">{tool.title}</span>
        </span>
      }
      actions={
        <Link
          className="text-sm text-blue-700 hover:underline"
          to={`/playground?tool=${encodeURIComponent(tool.name)}`}
        >
          Try it
        </Link>
      }
    >
      <p className="text-sm text-slate-700">{tool.description}</p>
      <div className="mt-3 flex flex-wrap items-center gap-2 text-sm">
        <ScopeBadge scope={tool.scope} />
        <Hints tool={tool} />
        {tool.sensitive_fields.length > 0 && (
          <Badge tone="red" title="Stored as [REDACTED] in the audit log">
            redacted in audit: {tool.sensitive_fields.join(', ')}
          </Badge>
        )}
      </div>
      <p className="mt-3 text-sm text-slate-600">
        Clients allowed:{' '}
        {tool.clients.length ? (
          <span className="font-mono text-xs">{tool.clients.join(', ')}</span>
        ) : (
          'none'
        )}
      </p>
      <div className="mt-4">
        <Table label={`${tool.name} arguments`}>
          <thead>
            <tr>
              <Th>Argument</Th>
              <Th>Type</Th>
              <Th>Constraints</Th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {fields.map((f) => (
              <tr key={f.name}>
                <Td>
                  <span className="font-mono text-xs">{f.name}</span>
                  {f.required && <span className="ml-1 text-xs text-red-600">required</span>}
                  {f.description && <p className="text-xs text-slate-500">{f.description}</p>}
                </Td>
                <Td className="font-mono text-xs">{f.type}</Td>
                <Td className="text-xs break-all">{f.constraints.join('; ') || '-'}</Td>
              </tr>
            ))}
          </tbody>
        </Table>
      </div>
      <details className="mt-4">
        <summary className="cursor-pointer text-sm font-medium text-slate-700">
          Input JSON Schema
        </summary>
        <div className="mt-2">
          <JsonBlock label={`${tool.name} input schema`} value={tool.input_schema} />
        </div>
      </details>
      {tool.output_schema && (
        <details className="mt-2">
          <summary className="cursor-pointer text-sm font-medium text-slate-700">
            Output JSON Schema
          </summary>
          <div className="mt-2">
            <JsonBlock label={`${tool.name} output schema`} value={tool.output_schema} />
          </div>
        </details>
      )}
    </Card>
  );
}

export function ToolsPage() {
  const tools = useAdminQuery(keys.tools, api.tools);
  return (
    <>
      <PageHeader
        title="Tool catalog"
        description="Every tool the server registers, with the JSON Schema that tools/list shows clients. The schemas are generated from the same zod objects that validate each call."
      />
      {!tools.hasKey && <AdminKeyMissing />}
      {tools.isLoading && <LoadingState label="Loading the tool catalog" />}
      {tools.isError && (
        <AdminError
          error={tools.error}
          onRetry={() => {
            void tools.refetch();
          }}
        />
      )}
      {tools.data &&
        (tools.data.tools.length === 0 ? (
          <EmptyState title="No tools are registered" />
        ) : (
          <div className="space-y-6">
            {tools.data.tools.map((t) => (
              <ToolCard key={t.name} tool={t} />
            ))}
          </div>
        ))}
    </>
  );
}
