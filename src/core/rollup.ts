import { createHash } from "node:crypto";
import { badRequest } from "./errors.js";
import { matchesQuery } from "./query.js";
import { nextSlmExecution } from "./slm.js";
import { transformGroupValues } from "./transforms.js";
import type { RollupJobConfig } from "./types.js";

const METRIC_NAMES = ["min", "max", "sum", "avg", "value_count"] as const;
type MetricName = typeof METRIC_NAMES[number];
type ObjectValue = Record<string, unknown>;

interface RollupMetricAccumulator {
  min: number | null;
  max: number | null;
  sum: number;
  value_count: number;
}

export interface RollupSourceDocument {
  id: string;
  source: ObjectValue;
}

export function normalizeRollupJobConfig(id: string, value: unknown, now = Date.now()): RollupJobConfig {
  if (!id.trim() || id.includes(",") || id.includes("/")) throw badRequest("rollup job ID must be a non-empty identifier");
  const input = asObject(value);
  if (!input) throw badRequest("rollup job configuration must be an object");
  if (typeof input.index_pattern !== "string" || input.index_pattern.trim() === "") {
    throw badRequest("rollup job configuration requires [index_pattern]");
  }
  if (typeof input.rollup_index !== "string" || input.rollup_index.trim() === "" || /[*?]/.test(input.rollup_index)) {
    throw badRequest("rollup job configuration requires an exact [rollup_index]");
  }
  if (typeof input.cron !== "string" || input.cron.trim() === "") throw badRequest("rollup job configuration requires [cron]");
  nextSlmExecution(input.cron, now);
  const pageSize = Number(input.page_size);
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 65_536) {
    throw badRequest("rollup job [page_size] must be an integer between 1 and 65536");
  }
  const groups = asObject(input.groups);
  const dateHistogram = asObject(groups?.date_histogram);
  if (!dateHistogram || typeof dateHistogram.field !== "string" || dateHistogram.field.trim() === "") {
    throw badRequest("rollup job [groups.date_histogram.field] is required");
  }
  const hasFixedInterval = typeof dateHistogram.fixed_interval === "string" && dateHistogram.fixed_interval.trim() !== "";
  const hasCalendarInterval = typeof dateHistogram.calendar_interval === "string" && dateHistogram.calendar_interval.trim() !== "";
  if (hasFixedInterval === hasCalendarInterval) {
    throw badRequest("rollup job date histogram requires exactly one of [fixed_interval] or [calendar_interval]");
  }
  if (dateHistogram.time_zone !== undefined && typeof dateHistogram.time_zone !== "string") {
    throw badRequest("rollup job [groups.date_histogram.time_zone] must be a string");
  }
  const terms = groups?.terms === undefined ? undefined : asObject(groups.terms);
  if (groups?.terms !== undefined && (!terms || !Array.isArray(terms.fields)
    || terms.fields.length === 0 || !terms.fields.every((field) => typeof field === "string" && field.trim() !== ""))) {
    throw badRequest("rollup job [groups.terms.fields] must be a non-empty array of field names");
  }
  const rawMetrics = input.metrics ?? [];
  if (!Array.isArray(rawMetrics)) throw badRequest("rollup job [metrics] must be an array");
  const metrics = rawMetrics.map((rawMetric, index) => {
    const metric = asObject(rawMetric);
    if (!metric || typeof metric.field !== "string" || metric.field.trim() === "") {
      throw badRequest("rollup job [metrics." + index + ".field] is required");
    }
    if (!Array.isArray(metric.metrics) || metric.metrics.length === 0
      || !metric.metrics.every((name) => typeof name === "string" && METRIC_NAMES.includes(name as MetricName))) {
      throw badRequest("rollup job [metrics." + index + ".metrics] must contain one or more of [" + METRIC_NAMES.join(", ") + "]");
    }
    return { ...metric, metrics: [...new Set(metric.metrics)] };
  });
  return {
    ...input,
    index_pattern: input.index_pattern.trim(),
    rollup_index: input.rollup_index.trim(),
    cron: input.cron.trim(),
    page_size: pageSize,
    groups: {
      date_histogram: { ...dateHistogram, field: dateHistogram.field.trim() },
      ...(terms ? { terms: { ...terms, fields: [...new Set(terms.fields as string[])] } } : {}),
    },
    metrics,
    timeout: typeof input.timeout === "string" ? input.timeout : "20s",
  } as RollupJobConfig;
}

export function rollupFieldCapabilities(config: RollupJobConfig): Record<string, Array<Record<string, unknown>>> {
  const fields: Record<string, Array<Record<string, unknown>>> = {};
  const groups = config.groups;
  for (const field of (groups.terms?.fields ?? [])) fields[field] = [...(fields[field] ?? []), { agg: "terms" }];
  for (const metric of config.metrics ?? []) {
    for (const agg of metric.metrics) fields[metric.field] = [...(fields[metric.field] ?? []), { agg }];
  }
  const histogram = groups.date_histogram;
  fields[histogram.field] = [...(fields[histogram.field] ?? []), {
    agg: "date_histogram",
    time_zone: histogram.time_zone ?? "UTC",
    ...(histogram.fixed_interval === undefined ? {} : { fixed_interval: histogram.fixed_interval }),
    ...(histogram.calendar_interval === undefined ? {} : { calendar_interval: histogram.calendar_interval }),
    ...(histogram.format === undefined ? {} : { format: histogram.format }),
    ...(histogram.delay === undefined ? {} : { delay: histogram.delay }),
  }];
  return fields;
}

export function buildRollupDocuments(jobId: string, config: RollupJobConfig, documents: RollupSourceDocument[]): RollupSourceDocument[] {
  const groups = config.groups;
  const dateGroup = groups.date_histogram;
  const termsFields = groups.terms?.fields ?? [];
  const metricDefinitions = config.metrics ?? [];
  const buckets = new Map<string, { values: ObjectValue; docCount: number; metrics: Record<string, RollupMetricAccumulator> }>();
  for (const document of documents) {
    const dateValues = transformGroupValues(fieldValue(document.source, dateGroup.field), { date_histogram: dateGroup });
    if (dateValues.length === 0) continue;
    const terms = termsFields.map((field) => [field, transformGroupValues(fieldValue(document.source, field), { terms: { field } })] as const);
    if (terms.some(([, values]) => values.length === 0)) continue;
    let combinations: ObjectValue[] = dateValues.map((value) => ({ [dateGroup.field]: value }));
    for (const [field, values] of terms) {
      combinations = combinations.flatMap((combination) => values.map((value) => ({ ...combination, [field]: value })));
    }
    const seen = new Set<string>();
    for (const combination of combinations) {
      const key = JSON.stringify(combination);
      if (seen.has(key)) continue;
      seen.add(key);
      const bucket = buckets.get(key) ?? { values: combination, docCount: 0, metrics: {} };
      bucket.docCount += 1;
      for (const metric of metricDefinitions) {
        const accumulator = bucket.metrics[metric.field] ?? { min: null, max: null, sum: 0, value_count: 0 };
        const numeric = flatten(fieldValue(document.source, metric.field)).map(Number).filter(Number.isFinite);
        accumulator.value_count += numeric.length;
        for (const value of numeric) {
          accumulator.min = accumulator.min === null ? value : Math.min(accumulator.min, value);
          accumulator.max = accumulator.max === null ? value : Math.max(accumulator.max, value);
          accumulator.sum += value;
        }
        bucket.metrics[metric.field] = accumulator;
      }
      buckets.set(key, bucket);
    }
  }

  return [...buckets.entries()].map(([key, bucket]) => {
    const source: ObjectValue = {};
    for (const [field, value] of Object.entries(bucket.values)) setField(source, field, value);
    source._rollup = {
      job_id: jobId,
      index_pattern: config.index_pattern,
      rollup_index: config.rollup_index,
      doc_count: bucket.docCount,
      metrics: Object.fromEntries(Object.entries(bucket.metrics).map(([field, metric]) => [field, {
        ...metric,
        avg: metric.value_count === 0 ? null : metric.sum / metric.value_count,
      }])),
      groups: clone(bucket.values),
    };
    const id = createHash("sha256").update(jobId + "\0" + key).digest("hex");
    return { id, source };
  });
}

export function rollupAggregations(definitions: Record<string, unknown>, sourceDocuments: ObjectValue[]): Record<string, unknown> {
  const documents = sourceDocuments.map((source, index) => ({
    id: String(asObject(source._rollup)?.job_id ?? "rollup") + ":" + index,
    source,
    version: 1,
    seqNo: index,
    primaryTerm: 1,
    indexedAt: "",
  }));
  const results: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    const options = asObject(rawOptions) ?? {};
    const field = typeof options.field === "string" ? options.field : "";
    const children = asObject(definition.aggs ?? definition.aggregations);
    const sourceFor = (values: typeof documents): ObjectValue[] => values.map((document) => document.source);
    const withChildren = (base: Record<string, unknown>, selected: typeof documents): Record<string, unknown> => ({
      ...base,
      ...(children ? rollupAggregations(children, sourceFor(selected)) : {}),
    });

    if (["min", "max", "sum", "avg", "value_count", "stats"].includes(type ?? "")) {
      const metrics = documents.map((document) => {
        const stored = asObject(asObject(document.source._rollup)?.metrics)?.[field];
        return asObject(stored) ?? rawMetricSummary(fieldValue(document.source, field));
      }).filter((metric): metric is ObjectValue => metric !== undefined);
      const totals = metrics.reduce((sum, metric) => sum + Number(metric.value_count ?? 0), 0);
      const totalSum = metrics.reduce((sum, metric) => sum + Number(metric.sum ?? 0), 0);
      const numeric = (key: "min" | "max"): number[] => metrics.map((metric) => metric[key]).filter((value): value is number => typeof value === "number" && Number.isFinite(value));
      const mins = numeric("min");
      const maxes = numeric("max");
      const min = mins.length ? Math.min(...mins) : null;
      const max = maxes.length ? Math.max(...maxes) : null;
      if (type === "min") results[name] = { value: min };
      else if (type === "max") results[name] = { value: max };
      else if (type === "sum") results[name] = { value: totalSum };
      else if (type === "avg") results[name] = { value: totals === 0 ? null : totalSum / totals };
      else if (type === "value_count") results[name] = { value: totals };
      else results[name] = { count: totals, min, max, avg: totals === 0 ? null : totalSum / totals, sum: totalSum };
      continue;
    }

    if (type === "terms") {
      ensureGroupField(sourceDocuments, field, "terms");
      const buckets = new Map<string, { key: unknown; documents: typeof documents }>();
      for (const document of documents) {
        for (const value of flatten(fieldValue(document.source, field))) {
          if (value === undefined || value === null) continue;
          const key = JSON.stringify(value);
          const bucket = buckets.get(key) ?? { key: value, documents: [] };
          if (!bucket.documents.includes(document)) bucket.documents.push(document);
          buckets.set(key, bucket);
        }
      }
      const minimum = Number(options.min_doc_count ?? 1);
      const [orderField, orderValue] = Object.entries(asObject(options.order) ?? { _count: "desc" })[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      const ordered = [...buckets.values()].map((bucket) => ({
        ...bucket,
        count: bucket.documents.reduce((sum, document) => sum + rollupDocCount(document.source), 0),
      })).filter((bucket) => bucket.count >= minimum)
        .sort((left, right) => orderField === "_key"
          ? compareValues(left.key, right.key) * direction
          : (left.count - right.count) * direction || compareValues(left.key, right.key));
      const size = Math.max(0, Math.floor(Number(options.size ?? 10)));
      const selected = ordered.slice(0, size);
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: ordered.slice(size).reduce((sum, bucket) => sum + bucket.count, 0),
        buckets: selected.map((bucket) => withChildren({ key: bucket.key, doc_count: bucket.count }, bucket.documents)),
      };
      continue;
    }

    if (type === "date_histogram") {
      ensureGroupField(sourceDocuments, field, "date_histogram");
      const intervalDefinition = {
        date_histogram: {
          field,
          fixed_interval: options.fixed_interval,
          calendar_interval: options.calendar_interval,
          time_zone: options.time_zone,
          offset: options.offset,
        },
      };
      const buckets = new Map<string, { key: number; documents: typeof documents }>();
      for (const document of documents) {
        for (const value of flatten(fieldValue(document.source, field))) {
          const [key] = transformGroupValues(value, intervalDefinition);
          if (typeof key !== "number" || !Number.isFinite(key)) continue;
          const encoded = String(key);
          const bucket = buckets.get(encoded) ?? { key, documents: [] };
          if (!bucket.documents.includes(document)) bucket.documents.push(document);
          buckets.set(encoded, bucket);
        }
      }
      results[name] = {
        buckets: [...buckets.values()].sort((left, right) => left.key - right.key)
          .map((bucket) => withChildren({
            key: bucket.key,
            key_as_string: new Date(bucket.key).toISOString(),
            doc_count: bucket.documents.reduce((sum, document) => sum + rollupDocCount(document.source), 0),
          }, bucket.documents)),
      };
      continue;
    }

    if (type === "filter") {
      const selected = documents.filter((document) => matchesQuery(document.source, document.id, rawOptions, documents));
      results[name] = withChildren({ doc_count: selected.reduce((sum, document) => sum + rollupDocCount(document.source), 0) }, selected);
      continue;
    }

    if (type === "filters") {
      const filters = asObject(options.filters) ?? {};
      const buckets = Object.fromEntries(Object.entries(filters).map(([key, filter]) => {
        const selected = documents.filter((document) => matchesQuery(document.source, document.id, filter, documents));
        return [key, withChildren({ doc_count: selected.reduce((sum, document) => sum + rollupDocCount(document.source), 0) }, selected)];
      }));
      results[name] = { buckets };
      continue;
    }

    if (type === "range") {
      const ranges = Array.isArray(options.ranges) ? options.ranges.map(asObject).filter((range): range is ObjectValue => range !== undefined) : [];
      const buckets = ranges.map((range) => {
        const selected = documents.filter((document) => flatten(fieldValue(document.source, field)).some((value) => value !== undefined && value !== null
          && (range.from === undefined || compareValues(value, range.from) >= 0)
          && (range.to === undefined || compareValues(value, range.to) < 0)));
        return withChildren({
          key: range.key ?? String(range.from ?? "*") + "-" + String(range.to ?? "*"),
          doc_count: selected.reduce((sum, document) => sum + rollupDocCount(document.source), 0),
        }, selected);
      });
      results[name] = options.keyed === true ? { buckets: Object.fromEntries(buckets.map((bucket) => [String(bucket.key), bucket])) } : { buckets };
      continue;
    }

    throw badRequest("aggregation [" + (type ?? "unknown") + "] is not supported by the rollup search API");
  }
  return results;
}

function ensureGroupField(documents: ObjectValue[], field: string, aggregation: string): void {
  if (documents.length === 0 || documents.some((document) =>
    fieldValue(asObject(asObject(document._rollup)?.groups) ?? document, field) !== undefined)) return;
  throw badRequest("[" + aggregation + "] aggregation field [" + field + "] is not available in the rollup data");
}

function rawMetricSummary(value: unknown): ObjectValue | undefined {
  const numeric = flatten(value).map(Number).filter(Number.isFinite);
  if (numeric.length === 0) return undefined;
  const sum = numeric.reduce((total, entry) => total + entry, 0);
  return {
    min: Math.min(...numeric),
    max: Math.max(...numeric),
    sum,
    value_count: numeric.length,
    avg: sum / numeric.length,
  };
}

function rollupDocCount(source: ObjectValue): number {
  const count = Number(asObject(source._rollup)?.doc_count ?? 1);
  return Number.isFinite(count) && count > 0 ? count : 0;
}

function fieldValue(source: ObjectValue, field: string): unknown {
  let value: unknown = source;
  for (const part of field.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as ObjectValue)[part];
  }
  return value;
}

function setField(target: ObjectValue, field: string, value: unknown): void {
  const parts = field.split(".");
  let current = target;
  for (const part of parts.slice(0, -1)) {
    const next = asObject(current[part]) ?? {};
    current[part] = next;
    current = next;
  }
  current[parts.at(-1)!] = value;
}

function flatten(value: unknown): unknown[] {
  if (Array.isArray(value)) return value.flatMap(flatten);
  return value === undefined ? [] : [value];
}

function compareValues(left: unknown, right: unknown): number {
  if (typeof left === "number" && typeof right === "number") return left - right;
  return String(left).localeCompare(String(right));
}

function asObject(value: unknown): ObjectValue | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as ObjectValue : undefined;
}

function clone<T>(value: T): T {
  return structuredClone(value);
}
