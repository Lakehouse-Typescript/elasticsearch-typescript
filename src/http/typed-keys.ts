/**
 * Writes the names of aggregations and suggesters as `type#name`, which `typed_keys=true` asks for. Typed clients, such as
 * the official Java and .NET clients, always ask for it, because the type tells them how to read each result.
 */

type JsonObject = Record<string, unknown>;

/** Result types that differ from the name of the aggregation. The others are written with their own name. */
const resultTypes: Record<string, string> = {
  percentiles: "tdigest_percentiles",
  percentile_ranks: "tdigest_percentile_ranks",
  diversified_sampler: "sampler",
  avg_bucket: "simple_value",
  sum_bucket: "simple_value",
  bucket_script: "simple_value",
  cumulative_cardinality: "simple_long_value",
  cumulative_sum: "simple_value",
  moving_fn: "simple_value",
  normalize: "simple_value",
  serial_diff: "simple_value",
  max_bucket: "bucket_metric_value",
  min_bucket: "bucket_metric_value",
};

function asObject(value: unknown): JsonObject | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : undefined;
}

function aggregationType(definition: JsonObject): string | undefined {
  return Object.keys(definition).find((key) => key !== "aggs" && key !== "aggregations" && key !== "meta");
}

/** Terms results have a type for each kind of key. Dates and booleans have integer keys. */
function termsType(result: JsonObject, names: { string: string; long: string; double: string; empty: string }): string {
  const keys = (Array.isArray(result.buckets) ? result.buckets : []).map((bucket) => asObject(bucket)?.key);
  if (keys.length === 0) return names.empty;
  if (!keys.every((key) => typeof key === "number")) return names.string;
  return keys.every(Number.isInteger) ? names.long : names.double;
}

function resultType(type: string, options: JsonObject | undefined, result: JsonObject): string {
  if (type === "terms") return termsType(result, { string: "sterms", long: "lterms", double: "dterms", empty: "umterms" });
  if (type === "rare_terms") return termsType(result, { string: "srareterms", long: "lrareterms", double: "lrareterms", empty: "umrareterms" });
  if (type === "significant_terms" || type === "significant_text") {
    return termsType(result, { string: "sigsterms", long: "siglterms", double: "siglterms", empty: "umsigterms" });
  }
  if ((type === "percentiles" || type === "percentile_ranks") && options?.hdr !== undefined) return `hdr_${type}`;
  return resultTypes[type] ?? type;
}

function typedBucket(bucket: unknown, children: JsonObject): unknown {
  const object = asObject(bucket);
  return object ? typedAggregations(object, children) : bucket;
}

/** Renames the results that `definitions` describe, at every depth, and keeps everything else. */
export function typedAggregations(results: JsonObject, definitions: JsonObject): JsonObject {
  return Object.fromEntries(Object.entries(results).map(([name, value]) => {
    const definition = Object.hasOwn(definitions, name) ? asObject(definitions[name]) : undefined;
    const result = asObject(value);
    const type = definition && aggregationType(definition);
    if (!definition || !result || !type) return [name, value];
    const children = asObject(definition.aggs ?? definition.aggregations);
    const key = `${resultType(type, asObject(definition[type]), result)}#${name}`;
    if (!children) return [key, result];
    const buckets = Array.isArray(result.buckets) ? result.buckets.map((bucket) => typedBucket(bucket, children))
      : asObject(result.buckets)
        ? Object.fromEntries(Object.entries(result.buckets as JsonObject).map(([bucketKey, bucket]) => [bucketKey, typedBucket(bucket, children)]))
        : undefined;
    return [key, buckets ? { ...result, buckets } : typedAggregations(result, children)];
  }));
}

export function typedSuggestions(results: JsonObject, definitions: JsonObject): JsonObject {
  return Object.fromEntries(Object.entries(results).map(([name, value]) => {
    const definition = Object.hasOwn(definitions, name) ? asObject(definitions[name]) : undefined;
    const type = ["term", "phrase", "completion"].find((candidate) => definition?.[candidate] !== undefined);
    return [type ? `${type}#${name}` : name, value];
  }));
}
