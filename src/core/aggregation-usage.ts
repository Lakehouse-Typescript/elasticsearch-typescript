import type { SearchIndexState, SearchRequest } from "./types.js";

export type AggregationUsage = Map<string, Map<string, number>>;

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function mappingAtPath(mappings: Record<string, unknown>, path: string): Record<string, unknown> | undefined {
  let current = mappings;
  for (const segment of path.split(".")) {
    const properties = asRecord(current.properties) ?? {};
    const fields = asRecord(current.fields) ?? {};
    const child = Object.hasOwn(properties, segment) ? properties[segment] : fields[segment];
    const record = asRecord(child);
    if (!record) return undefined;
    current = record;
  }
  return current;
}

function valueSourceType(mapping: Record<string, unknown> | undefined): string {
  const type = typeof mapping?.type === "string" ? mapping.type : "";
  if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(type)) return "numeric";
  if (type === "date" || type === "date_nanos") return "date";
  if (type === "boolean") return "boolean";
  if (type === "ip") return "ip";
  if (type === "geo_point") return "geo_point";
  if (type === "geo_shape") return "geo_shape";
  if (type === "histogram") return "histogram";
  if (["integer_range", "long_range", "float_range", "double_range", "date_range", "ip_range"].includes(type)) return "range";
  if (["keyword", "constant_keyword", "wildcard", "text", "match_only_text", "version", "murmur3"].includes(type)) return "bytes";
  return "other";
}

function recordDefinitionUsage(
  definitions: Record<string, unknown>,
  mappings: Record<string, unknown>,
  usage: AggregationUsage,
): void {
  for (const rawDefinition of Object.values(definitions)) {
    const definition = asRecord(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    if (type) {
      const options = asRecord(rawOptions) ?? {};
      const field = typeof options.field === "string" ? options.field : "";
      const source = valueSourceType(field ? mappingAtPath(mappings, field) : undefined);
      let bySource = usage.get(type);
      if (!bySource) {
        bySource = new Map();
        usage.set(type, bySource);
      }
      bySource.set(source, (bySource.get(source) ?? 0) + 1);
    }
    const children = asRecord(definition.aggs ?? definition.aggregations);
    if (children) recordDefinitionUsage(children, mappings, usage);
  }
}

export function recordAggregationUsage(
  usage: AggregationUsage,
  indices: SearchIndexState[],
  request: SearchRequest,
): void {
  const definitions = asRecord(request.aggs ?? request.aggregations);
  if (!definitions) return;
  for (const index of indices) recordDefinitionUsage(definitions, index.metadata.mappings, usage);
}

export function aggregationUsageResponse(usage: AggregationUsage): Record<string, Record<string, number>> {
  return Object.fromEntries([...usage.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([name, sources]) => [name, Object.fromEntries([...sources.entries()].sort(([left], [right]) => left.localeCompare(right)))]));
}
