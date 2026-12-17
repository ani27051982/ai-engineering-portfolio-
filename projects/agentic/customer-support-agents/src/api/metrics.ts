// Author: Animesh Kumar Dubey

/** A small Prometheus registry (counters and summaries) in the text exposition format. */
type Labels = Record<string, string>;

const key = (labels: Labels) =>
  Object.keys(labels)
    .sort()
    .map((k) => `${k}="${labels[k]!.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, " ")}"`)
    .join(",");

export class Metrics {
  private readonly counters = new Map<string, { help: string; values: Map<string, number> }>();
  private readonly summaries = new Map<string, { help: string; values: Map<string, { sum: number; count: number }> }>();

  inc(name: string, help: string, labels: Labels = {}, by = 1): void {
    let c = this.counters.get(name);
    if (!c) this.counters.set(name, (c = { help, values: new Map() }));
    const k = key(labels);
    c.values.set(k, (c.values.get(k) ?? 0) + by);
  }

  observe(name: string, help: string, value: number, labels: Labels = {}): void {
    let s = this.summaries.get(name);
    if (!s) this.summaries.set(name, (s = { help, values: new Map() }));
    const k = key(labels);
    const cur = s.values.get(k) ?? { sum: 0, count: 0 };
    s.values.set(k, { sum: cur.sum + value, count: cur.count + 1 });
  }

  render(gauges: { name: string; help: string; value: number; labels?: Labels }[] = []): string {
    const lines: string[] = [];
    for (const [name, c] of this.counters) {
      lines.push(`# HELP ${name} ${c.help}`, `# TYPE ${name} counter`);
      for (const [k, v] of c.values) lines.push(`${name}${k ? `{${k}}` : ""} ${v}`);
    }
    for (const [name, s] of this.summaries) {
      lines.push(`# HELP ${name} ${s.help}`, `# TYPE ${name} summary`);
      for (const [k, v] of s.values) {
        lines.push(
          `${name}_sum${k ? `{${k}}` : ""} ${Number(v.sum.toFixed(6))}`,
          `${name}_count${k ? `{${k}}` : ""} ${v.count}`,
        );
      }
    }
    const seen = new Set<string>();
    for (const g of gauges) {
      if (!seen.has(g.name)) {
        lines.push(`# HELP ${g.name} ${g.help}`, `# TYPE ${g.name} gauge`);
        seen.add(g.name);
      }
      const k = key(g.labels ?? {});
      lines.push(`${g.name}${k ? `{${k}}` : ""} ${g.value}`);
    }
    return `${lines.join("\n")}\n`;
  }
}
