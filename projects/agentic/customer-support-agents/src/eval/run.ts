// Author: Animesh Kumar Dubey

/** Runs the evaluation for one or more providers and builds the report that the CLI, the API and CI use. */
import type { ProviderName, Settings } from "../config.js";
import { createModel } from "../llm/factory.js";
import { SCENARIOS } from "./scenarios.js";
import { runScenarios, type ScenarioResult } from "./runner.js";
import { computeMetrics, DEFAULT_GATE, gate, markdownTable, type GateThresholds, type Metrics } from "./report.js";

export interface EvaluationReport {
  scenarios: number;
  businessDate: string;
  runs: { metrics: Metrics; results: ScenarioResult[] }[];
  gate: { thresholds: GateThresholds; failed: string[]; passed: boolean };
  markdown: string;
}

export async function runEvaluation(opts: {
  settings: Settings;
  providers: ProviderName[];
  ids?: string[];
  thresholds?: GateThresholds;
}): Promise<EvaluationReport> {
  const unknown = (opts.ids ?? []).filter((id) => !SCENARIOS.some((s) => s.id === id));
  if (unknown.length) throw new Error(`unknown scenario: ${unknown.join(", ")}`);
  const scenarios = opts.ids?.length ? SCENARIOS.filter((s) => opts.ids!.includes(s.id)) : SCENARIOS;
  const runs: EvaluationReport["runs"] = [];
  for (const provider of opts.providers) {
    const make = () => createModel(opts.settings.llm, provider);
    const results = await runScenarios({ model: make, settings: opts.settings, scenarios });
    runs.push({ metrics: computeMetrics(results, make()), results });
  }
  const thresholds = opts.thresholds ?? DEFAULT_GATE;
  const failed = runs.flatMap((r) => gate(r.metrics, thresholds));
  return {
    scenarios: scenarios.length,
    businessDate: opts.settings.businessDate,
    runs,
    gate: { thresholds, failed, passed: failed.length === 0 },
    markdown: markdownTable(runs.map((r) => r.metrics)),
  };
}
