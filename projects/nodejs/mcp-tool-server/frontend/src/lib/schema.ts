// Author: Animesh Kumar Dubey

/**
 * Builds a starting arguments object from a tool's JSON Schema, so the playground opens with a
 * call that passes validation. Values are synthetic: the fictional services and incidents that the
 * server's own data set contains.
 */
import type { JsonSchema } from '../api/types';

/** Synthetic values for fields whose schema alone does not say what is valid. */
const EXAMPLES: Record<string, unknown> = {
  query: 'latency rollback',
  incident_id: 'INC-2042',
  title: 'Invoice queue backlog',
  reporter_email: 'oncall@example.com',
};

function typeOf(schema: JsonSchema): string | undefined {
  return Array.isArray(schema.type) ? schema.type.find((t) => t !== 'null') : schema.type;
}

export function exampleValue(name: string, schema: JsonSchema): unknown {
  if (schema.default !== undefined) return schema.default;
  if (name in EXAMPLES) return EXAMPLES[name];
  if (schema.enum && schema.enum.length > 0) return schema.enum[0];
  switch (typeOf(schema)) {
    case 'string':
      if (schema.format === 'email') return 'someone@example.com';
      return 'x'.repeat(Math.max(schema.minLength ?? 1, 1));
    case 'integer':
    case 'number':
      return schema.minimum ?? 0;
    case 'boolean':
      return false;
    case 'array':
      return [];
    case 'object':
      return exampleArgs(schema);
    default:
      return null;
  }
}

/** Required properties, plus optional ones that declare a default (shown so they can be changed). */
export function exampleArgs(schema: JsonSchema): Record<string, unknown> {
  const required = new Set(schema.required ?? []);
  const out: Record<string, unknown> = {};
  for (const [name, prop] of Object.entries(schema.properties ?? {})) {
    if (required.has(name) || prop.default !== undefined) out[name] = exampleValue(name, prop);
  }
  return out;
}

export interface FieldRow {
  name: string;
  type: string;
  required: boolean;
  constraints: string[];
  description?: string;
}

/** One row per property, with its constraints in words, for the catalog's schema table. */
export function describeFields(schema: JsonSchema): FieldRow[] {
  const required = new Set(schema.required ?? []);
  return Object.entries(schema.properties ?? {}).map(([name, prop]) => {
    const constraints: string[] = [];
    if (prop.enum) constraints.push(`one of ${prop.enum.map((v) => JSON.stringify(v)).join(', ')}`);
    if (prop.minLength !== undefined) constraints.push(`min length ${String(prop.minLength)}`);
    if (prop.maxLength !== undefined) constraints.push(`max length ${String(prop.maxLength)}`);
    if (prop.minimum !== undefined) constraints.push(`min ${String(prop.minimum)}`);
    if (prop.maximum !== undefined) constraints.push(`max ${String(prop.maximum)}`);
    if (prop.pattern) constraints.push(`pattern ${prop.pattern}`);
    if (prop.format) constraints.push(`format ${prop.format}`);
    if (prop.default !== undefined) constraints.push(`default ${JSON.stringify(prop.default)}`);
    return {
      name,
      type: (Array.isArray(prop.type) ? prop.type.join(' | ') : prop.type) ?? 'any',
      required: required.has(name),
      constraints,
      description: prop.description,
    };
  });
}
