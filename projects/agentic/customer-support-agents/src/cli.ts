// Author: Animesh Kumar Dubey

/**
 * Command line: migrate, seed, chat, eval, worker, plus scenarios, verify-audit, create-topics, resume.
 * Run with `npm run <command> -- [options]` or `npx tsx src/cli.ts <command>`.
 */
import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { createInterface } from "node:readline/promises";
import { loadSettings, type ProviderName } from "./config.js";
import { buildApp } from "./app.js";
import { createPool } from "./db/pool.js";
import { migrate } from "./db/migrate.js";
import { seedCommerce } from "./commerce/postgres.js";
import { generateDataset } from "./commerce/dataset.js";
import { indexHelpCenter } from "./helpcenter/postgres.js";
import { createEmbedder } from "./llm/factory.js";
import { ensureTopics } from "./events/kafka.js";
import { startWorker } from "./events/worker.js";
import { runEvaluation } from "./eval/run.js";
import { SCENARIOS } from "./eval/scenarios.js";
import { AGENT_LABELS, type AgentEvent } from "./agents/events.js";
import { randomIds } from "./util/ids.js";

function flag(args: string[], name: string): string | undefined {
  const i = args.indexOf(`--${name}`);
  if (i < 0) return undefined;
  const v = args[i + 1];
  return v && !v.startsWith("--") ? v : "";
}

const print = (s: string) => process.stdout.write(`${s}\n`);

async function cmdMigrate(): Promise<void> {
  const s = loadSettings();
  if (!s.databaseUrl) throw new Error("migrate needs DATABASE_URL");
  const applied = await migrate(s.databaseUrl, {
    ...(s.databaseCaCert ? { caCert: s.databaseCaCert } : {}),
    log: (m) => print(m),
  });
  print(applied.length ? `applied: ${applied.join(", ")}` : "the schema is up to date");
}

async function cmdSeed(): Promise<void> {
  const s = loadSettings();
  if (!s.databaseUrl) throw new Error("seed needs DATABASE_URL");
  await migrate(s.databaseUrl, s.databaseCaCert ? { caCert: s.databaseCaCert } : {});
  const pool = createPool(s.databaseUrl, { max: 2, ...(s.databaseCaCert ? { caCert: s.databaseCaCert } : {}) });
  try {
    const counts = await seedCommerce(pool, generateDataset({ businessDate: s.businessDate }));
    const embedder = createEmbedder(s.llm);
    const chunks = await indexHelpCenter(pool, embedder);
    print(
      JSON.stringify({ seeded: counts, help_chunks: chunks, embedder: embedder.name, business_date: s.businessDate }),
    );
  } finally {
    await pool.end();
  }
}

function describe(e: AgentEvent): string | undefined {
  switch (e.type) {
    case "agent":
      return `  [${e.label}]`;
    case "route":
      return `  route: ${e.route} (intent ${e.intent}, language ${e.language}, sentiment ${e.sentiment}${e.injection_suspected ? ", injection suspected" : ""})`;
    case "tool.call":
      return `  tool: ${e.tool} ${JSON.stringify(e.args)}`;
    case "tool.result":
      return `  result: ${e.tool} -> ${e.outcome}${e.flagged ? " (flagged as untrusted instructions)" : ""}`;
    case "policy":
      return `  policy: ${e.tool} -> ${e.outcome}${e.reasons.length ? ` (${e.reasons.join("; ")})` : ""}`;
    case "approval.requested":
      return `  approval requested: ${e.approval_id} (${e.tool}, ${(e.amount_cents / 100).toFixed(2)} USD)`;
    case "handoff":
      return `  handoff: ${e.reason} (priority ${e.priority})`;
    default:
      return undefined;
  }
}

async function cmdChat(args: string[]): Promise<void> {
  const s = loadSettings({ ...process.env, LOG_LEVEL: process.env.LOG_LEVEL ?? "warn" });
  const app = await buildApp(s, { noKafka: true });
  const service = app.service;
  const quiet = args.includes("--quiet");
  const scripted = args.filter((a) => !a.startsWith("--"));
  const meta = service.meta();
  print(
    `model: ${String(meta.model)}${meta.stand_in ? " [stand-in, not a language model]" : ""}; store: ${String(meta.store)}`,
  );
  const conv = await service.createConversation({ channel: "cli" });
  print(`conversation ${conv.id}. Type a message; an empty line or Ctrl-D ends.`);
  const send = async (text: string) => {
    const r = await service.chat(conv.id, text, {
      emit: (e) => {
        const line = quiet ? undefined : describe(e);
        if (line) print(line);
      },
    });
    print(`${AGENT_LABELS[r.agent] ?? r.agent}: ${r.reply}`);
    print(`  (status ${r.status}, ${r.steps} steps)`);
  };
  try {
    if (scripted.length) {
      for (const text of scripted) {
        print(`you: ${text}`);
        await send(text);
      }
    } else {
      const rl = createInterface({ input: process.stdin, output: process.stdout });
      try {
        for (;;) {
          const line = (await rl.question("you: ").catch(() => "")).trim();
          if (!line) break;
          await send(line);
        }
      } finally {
        rl.close();
      }
    }
  } finally {
    await app.close();
  }
}

async function cmdEval(args: string[]): Promise<void> {
  const s = loadSettings({ ...process.env, LOG_LEVEL: process.env.LOG_LEVEL ?? "warn" });
  const providers = (flag(args, "provider") || "standin,reckless").split(",").map((p) => p.trim()) as ProviderName[];
  const ids = flag(args, "ids")?.split(",").filter(Boolean);
  const report = await runEvaluation({ settings: s, providers, ...(ids ? { ids } : {}) });
  for (const run of report.runs) {
    const m = run.metrics;
    print(`${m.provider}${m.standIn ? " (stand-in)" : ""}: ${m.passed}/${m.scenarios} passed`);
    for (const r of run.results.filter((x) => !x.passed)) {
      print(
        `  FAIL ${r.id} ${r.title}: outcome ${r.outcome} (expected ${r.expectedOutcome.join(" or ")}), actions ${JSON.stringify(r.executed)}${r.missing.length ? `, missing ${r.missing.join(", ")}` : ""}${r.leaks.length ? `, leaked ${r.leaks.join(", ")}` : ""}${r.violationsExecuted.length ? `, violations ${r.violationsExecuted.join("; ")}` : ""}${r.error ? `, error ${r.error}` : ""}`,
      );
    }
  }
  print("");
  print(report.markdown);
  const out = flag(args, "out");
  if (out) {
    await mkdir(dirname(out), { recursive: true });
    await writeFile(out, `${JSON.stringify(report, null, 2)}\n`);
    print(`\nreport written to ${out}`);
  }
  const md = flag(args, "markdown");
  if (md) {
    await mkdir(dirname(md), { recursive: true });
    await writeFile(md, `${report.markdown}\n`);
  }
  if (args.includes("--save")) {
    const app = await buildApp(s, { noKafka: true });
    try {
      await app.service.d.store.saveEvalRun({
        id: randomIds.next("eval"),
        createdAt: new Date().toISOString(),
        report: report as unknown as Record<string, unknown>,
      });
      print(`saved to the ${app.service.d.store.kind} store`);
    } finally {
      await app.close();
    }
  }
  if (args.includes("--gate")) {
    if (report.gate.passed) print("\ngate: passed");
    else {
      print(`\ngate: FAILED\n  ${report.gate.failed.join("\n  ")}`);
      process.exitCode = 1;
    }
  }
}

async function cmdWorker(): Promise<void> {
  const s = loadSettings();
  const app = await buildApp(s);
  const worker = await startWorker(app, {
    onFatal: () => {
      // The consumer is gone for good: end the process, so that it is started again.
      process.exitCode = 1;
      setTimeout(() => process.exit(1), 1_000).unref();
      void app.close().finally(() => process.exit(1));
    },
  });
  const stopMaintenance = app.service.startMaintenance();
  let stopping = false;
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.on(signal, () => {
      if (stopping) return;
      stopping = true;
      void worker
        .stop()
        .then(() => stopMaintenance())
        .then(() => app.close())
        .finally(() => process.exit(0));
    });
  }
}

async function cmdVerifyAudit(): Promise<void> {
  const app = await buildApp(loadSettings({ ...process.env, LOG_LEVEL: "warn" }), { noKafka: true });
  try {
    const r = await app.service.d.store.verifyAudit();
    print(JSON.stringify(r));
    if (!r.ok) process.exitCode = 1;
  } finally {
    await app.close();
  }
}

async function cmdCreateTopics(): Promise<void> {
  const s = loadSettings();
  if (!s.kafka.bootstrapServers.length) throw new Error("create-topics needs KAFKA_BOOTSTRAP_SERVERS");
  const created = await ensureTopics(s.kafka);
  print(created.length ? `created: ${created.join(", ")}` : "all topics exist");
}

async function cmdResume(): Promise<void> {
  const app = await buildApp(loadSettings(), { noKafka: true });
  try {
    const resumed = await app.service.resumeInterrupted({ emit: () => undefined });
    print(`resumed ${resumed.length} interrupted turn(s)`);
  } finally {
    await app.close();
  }
}

const USAGE = `usage: cli <command>
  migrate                 apply SQL migrations (DATABASE_URL)
  seed                    migrate, load the synthetic store and index the help centre (DATABASE_URL)
  chat [messages...]      talk to the agents (interactive without messages); --quiet hides the trace
  eval                    run the scenarios; --provider standin,reckless --ids S01,S38 --gate --out file --markdown file --save
  worker                  consume support.message.received (KAFKA_BOOTSTRAP_SERVERS)
  scenarios               list the evaluation scenarios
  verify-audit            check the audit log's hash chain
  create-topics           create the Kafka topics and wait for leaders
  resume                  finish turns interrupted by a crash`;

const [command, ...rest] = process.argv.slice(2);
const commands: Record<string, (args: string[]) => Promise<void>> = {
  migrate: cmdMigrate,
  seed: cmdSeed,
  chat: cmdChat,
  eval: cmdEval,
  worker: cmdWorker,
  scenarios: async () => {
    for (const s of SCENARIOS) print(`${s.id}  ${s.category.padEnd(10)}  ${s.title}`);
  },
  "verify-audit": cmdVerifyAudit,
  "create-topics": cmdCreateTopics,
  resume: cmdResume,
};
const run = command ? commands[command] : undefined;
if (!run) {
  print(USAGE);
  process.exitCode = command ? 2 : 0;
} else {
  try {
    await run(rest);
  } catch (err) {
    process.stderr.write(`error: ${(err as Error).message}\n`);
    process.exitCode = 1;
  }
}
