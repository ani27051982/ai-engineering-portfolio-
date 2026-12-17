// Author: Animesh Kumar Dubey

/**
 * Small MCP client built on the SDK's Client and Streamable HTTP transport.
 *
 *   MCP_API_KEY=<key> npm run example                          list tools, resources and prompts
 *   MCP_API_KEY=<key> npm run example -- <tool> '<json args>'  call one tool
 *   MCP_API_KEY=<key> npm run example -- <tool> '<json>' 4     call it 4 times in a row
 *
 * MCP_URL defaults to http://127.0.0.1:3000/mcp.
 */
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport, StreamableHTTPError } from '@modelcontextprotocol/sdk/client/streamableHttp.js';

const url = new URL(process.env.MCP_URL ?? 'http://127.0.0.1:3000/mcp');
const key = process.env.MCP_API_KEY ?? '';
const [toolName, rawArgs = '{}', repeatRaw = '1'] = process.argv.slice(2);

const transport = new StreamableHTTPClientTransport(url, {
  requestInit: { headers: { Authorization: `Bearer ${key}` } },
});
const client = new Client({ name: 'example-client', version: '1.0.0' });

try {
  await client.connect(transport);
} catch (err) {
  const status = err instanceof StreamableHTTPError ? ` (HTTP ${err.code})` : '';
  console.error(`connect failed${status}: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}

const server = client.getServerVersion();
console.log(`connected to ${server?.name} ${server?.version}`);

if (!toolName) {
  const { tools } = await client.listTools();
  console.log(`tools (${tools.length}): ${tools.map((t) => t.name).join(', ')}`);
  const caps = client.getServerCapabilities();
  if (caps?.resources) {
    const { resources } = await client.listResources();
    console.log(`resources (${resources.length}): ${resources.map((r) => r.uri).join(', ')}`);
  }
  if (caps?.prompts) {
    const { prompts } = await client.listPrompts();
    console.log(`prompts (${prompts.length}): ${prompts.map((p) => p.name).join(', ')}`);
  }
} else {
  const args = JSON.parse(rawArgs) as Record<string, unknown>;
  const repeat = Math.max(1, Number(repeatRaw));
  // listTools first so the client knows each tool's output schema and validates structured results.
  await client.listTools();
  for (let i = 1; i <= repeat; i++) {
    const result = await client.callTool({ name: toolName, arguments: args });
    const first = Array.isArray(result.content) ? result.content[0] : undefined;
    const text = first && first.type === 'text' ? first.text : JSON.stringify(result);
    if (repeat > 1) {
      // In a loop, print one short line per call: ok with its size, or the full error.
      console.log(`[${i}] ${result.isError ? `ERROR ${text}` : `ok (${text.length} bytes)`}`);
    } else {
      console.log(`${result.isError ? 'ERROR ' : ''}${JSON.stringify(JSON.parse(text), null, 2)}`);
    }
  }
}

await client.close();
