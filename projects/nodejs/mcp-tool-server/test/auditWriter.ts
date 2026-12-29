// Author: Animesh Kumar Dubey

/** A process that appends to a shared audit file, for test/audit.test.ts: auditWriter.ts <path> <client> <count>. */
import { AuditLog } from '../src/audit.js';

const [path, client, count] = process.argv.slice(2);
const log = new AuditLog(path!);
for (let i = 0; i < Number(count); i++) {
  log.append({ client_id: client!, transport: 'test', tool: 'get_service_status', args: { i }, outcome: 'ok', latency_ms: 0.1 });
}
