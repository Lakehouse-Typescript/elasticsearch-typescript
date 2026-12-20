import { badRequest, conflict } from "./errors.js";
import type { MlAnomalyDataStats, MlAnomalyJobRecord, MlAnomalyModelState } from "./types.js";

export interface MlAnomalyDataResponse extends Record<string, unknown> {
  job_id: string;
  processed_record_count: number;
  processed_field_count: number;
  input_bytes: number;
  input_field_count: number;
  invalid_date_count: number;
  missing_field_count: number;
  out_of_order_timestamp_count: number;
  empty_bucket_count: number;
  sparse_bucket_count: number;
  bucket_count: number;
  input_record_count: number;
  log_time: number;
  earliest_record_timestamp?: number;
  latest_record_timestamp?: number;
  last_data_time?: number;
  latest_empty_bucket_timestamp?: number;
  latest_sparse_bucket_timestamp?: number;
}

export interface MlAnomalyInputDelta {
  dataStats: MlAnomalyDataStats;
  modelStateUpdates: Record<string, MlAnomalyModelState>;
  replacedRecords: Array<{ timestamp: number; detectorIndex: number; labels: Record<string, string> }>;
  records: Array<Record<string, unknown>>;
  buckets: Array<Record<string, unknown>>;
  categories: Array<Record<string, unknown>>;
}

interface MlDateHistogramDefinition {
  path: string[];
  name: string;
  definitions: Record<string, unknown>;
  compositeSources?: Array<{ name: string; type: string; options: Record<string, unknown> }>;
}

interface BucketSeries {
  bucketTimestamp: number;
  detectorIndex: number;
  detector: Record<string, unknown>;
  labels: Record<string, string>;
  values: unknown[];
  influencerValues: Map<string, Set<string>>;
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function readField(source: Record<string, unknown>, path: string): unknown {
  let value: unknown = source;
  for (const segment of path.split(".")) {
    const current = objectRecord(value);
    if (!current || !Object.hasOwn(current, segment)) return undefined;
    value = current[segment];
  }
  return value;
}

function durationMilliseconds(value: unknown): number {
  if (typeof value !== "string") throw badRequest("anomaly job [analysis_config.bucket_span] must be a duration");
  const match = /^(\d+)(ms|s|m|h|d)$/.exec(value);
  if (!match) throw badRequest("anomaly job [analysis_config.bucket_span] must be a positive duration");
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  const duration = Number(match[1]) * unit;
  if (!Number.isSafeInteger(duration) || duration <= 0) throw badRequest("anomaly job [analysis_config.bucket_span] must be a positive duration");
  return duration;
}

function timestampMilliseconds(value: unknown, timeFormat: string): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) {
    return timeFormat === "epoch_ms" ? value : value * 1_000;
  }
  if (typeof value !== "string" || value.length === 0) return undefined;
  const numeric = Number(value);
  if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(value)) {
    return timeFormat === "epoch_ms" ? numeric : numeric * 1_000;
  }
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function normalizedLabel(value: unknown): string {
  if (value === null || value === undefined) return "_missing_";
  return typeof value === "string" ? value : JSON.stringify(value);
}

function normalizedCategoryTemplate(value: string): string {
  return value.normalize("NFKC").trim().toLowerCase()
    .replace(/\b(?:[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{16,})\b/gi, "*")
    .replace(/\b(?:\d{1,3}\.){3}\d{1,3}\b/g, "*")
    .replace(/\b\d+(?:\.\d+)?\b/g, "*")
    .replace(/\s+/g, " ")
    .replace(/(?:\*\s*){2,}/g, "* ");
}

function categoryTerms(template: string): string {
  return [...new Set(template.replace(/\*/g, " ").match(/[a-z][a-z_-]{1,}/g) ?? [])].join(" ");
}

function categoryRegex(template: string): string {
  return template.split("*").map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join(".*");
}

function detectorEntityLabels(detector: Record<string, unknown>, record: Record<string, unknown>): Record<string, string> {
  const labels: Record<string, string> = {};
  for (const field of ["partition_field_name", "by_field_name", "over_field_name"]) {
    const name = detector[field];
    if (typeof name === "string" && name.length > 0) labels[name] = normalizedLabel(readField(record, name));
  }
  return labels;
}

type MlDetectorDirection = "both" | "high" | "low";

function mlDetectorFunction(value: unknown): { name: string; direction: MlDetectorDirection } {
  const functionName = String(value ?? "").toLowerCase();
  const directional = /^(high|low)_(.+)$/.exec(functionName);
  return directional
    ? { name: directional[2]!, direction: directional[1] as "high" | "low" }
    : { name: functionName, direction: "both" };
}

function detectorAggregate(detector: Record<string, unknown>, values: unknown[]): number | undefined {
  const { name: operation } = mlDetectorFunction(detector.function);
  if (operation === "count") {
    return values.reduce<number>((count, value) => {
      const numeric = typeof value === "number" ? value : Number(value);
      return count + (Number.isFinite(numeric) ? numeric : 1);
    }, 0);
  }
  if (operation === "non_zero_count") {
    return values.reduce<number>((count, value) => {
      const numeric = typeof value === "number" ? value : Number(value);
      if (!Number.isFinite(numeric)) return count + 1;
      return numeric === 0 ? count : count + numeric;
    }, 0);
  }
  const numeric = values.map((value) => typeof value === "number" ? value : Number(value)).filter(Number.isFinite);
  if (operation === "distinct_count" || operation === "count_distinct") return new Set(values.map(normalizedLabel)).size;
  if (numeric.length === 0) return undefined;
  if (operation === "sum" || operation === "non_null_sum") return numeric.reduce((sum, value) => sum + value, 0);
  if (operation === "mean" || operation === "avg" || operation === "average") {
    return numeric.reduce((sum, value) => sum + value, 0) / numeric.length;
  }
  if (operation === "median") {
    const sorted = [...numeric].sort((left, right) => left - right);
    const middle = Math.floor(sorted.length / 2);
    return sorted.length % 2 === 0
      ? (sorted[middle - 1]! + sorted[middle]!) / 2
      : sorted[middle]!;
  }
  if (operation === "varp") {
    const mean = numeric.reduce((sum, value) => sum + value, 0) / numeric.length;
    return numeric.reduce((sum, value) => sum + (value - mean) ** 2, 0) / numeric.length;
  }
  if (operation === "min") return numeric.reduce((minimum, value) => Math.min(minimum, value), numeric[0]!);
  if (operation === "max") return numeric.reduce((maximum, value) => Math.max(maximum, value), numeric[0]!);
  throw badRequest("anomaly detector function [" + operation + "] is not supported by the TypeScript ML runtime");
}

function nextModel(model: MlAnomalyModelState, value: number): MlAnomalyModelState {
  const count = model.count + 1;
  const delta = value - model.mean;
  const mean = model.mean + delta / count;
  return { count, mean, m2: model.m2 + delta * (value - mean) };
}

function anomalyScore(
  value: number,
  model: MlAnomalyModelState,
  direction: MlDetectorDirection = "both",
): { score: number; zScore: number; typical: number; deviation: number } {
  if (model.count < 3) return { score: 0, zScore: 0, typical: model.mean, deviation: 0 };
  const variance = model.m2 / Math.max(1, model.count - 1);
  const deviation = Math.sqrt(Math.max(0, variance));
  const difference = value - model.mean;
  const zScore = deviation === 0 ? (difference === 0 ? 0 : Math.sign(difference) * 6) : difference / deviation;
  const magnitude = Math.abs(direction === "high" ? Math.max(0, zScore) : direction === "low" ? Math.min(0, zScore) : zScore);
  const score = magnitude < 2 ? 0 : Math.min(100, Math.round((magnitude - 1) * 25));
  return { score, zScore, typical: model.mean, deviation };
}

function mlMinimumTrainingBuckets(detector: Record<string, unknown>): number {
  const { name } = mlDetectorFunction(detector.function);
  return ["count", "sum", "mean", "avg", "average", "min", "max", "median"].includes(name) ? 8 : 4;
}

function mlTrainingWindowStart(model: MlAnomalyModelState, bucketSpanMilliseconds: number): number | undefined {
  if (model.firstBucketTimestamp !== undefined) return model.firstBucketTimestamp;
  if (model.lastBucketTimestamp === undefined || model.count <= 0) return undefined;
  return model.lastBucketTimestamp - (model.count - 1) * bucketSpanMilliseconds;
}

function mlTrainingDataIsReady(
  detector: Record<string, unknown>,
  model: MlAnomalyModelState,
  timestamp: number,
  bucketSpanMilliseconds: number,
): boolean {
  const firstBucketTimestamp = mlTrainingWindowStart(model, bucketSpanMilliseconds);
  return model.count >= mlMinimumTrainingBuckets(detector)
    && firstBucketTimestamp !== undefined
    && timestamp - firstBucketTimestamp >= 2 * 60 * 60_000;
}

function fillMlEmptyBuckets(
  buckets: Map<string, BucketSeries>,
  bucketEventCounts: Map<number, number>,
  detectors: Array<Record<string, unknown>>,
  modelState: Record<string, MlAnomalyModelState>,
  bucketSpanMilliseconds: number,
  stats: MlAnomalyDataStats,
  previousLatestRecordTimestamp?: number,
): void {
  if (bucketEventCounts.size === 0) return;
  const observedBucketTimestamps = new Set(bucketEventCounts.keys());
  let earliestBucketTimestamp = Number.POSITIVE_INFINITY;
  let latestBucketTimestamp = Number.NEGATIVE_INFINITY;
  for (const timestamp of observedBucketTimestamps) {
    earliestBucketTimestamp = Math.min(earliestBucketTimestamp, timestamp);
    latestBucketTimestamp = Math.max(latestBucketTimestamp, timestamp);
  }

  const firstMissingBucketTimestamp = previousLatestRecordTimestamp === undefined
    ? earliestBucketTimestamp + bucketSpanMilliseconds
    : Math.floor(previousLatestRecordTimestamp / bucketSpanMilliseconds) * bucketSpanMilliseconds + bucketSpanMilliseconds;
  for (let timestamp = firstMissingBucketTimestamp; timestamp < latestBucketTimestamp; timestamp += bucketSpanMilliseconds) {
    if (observedBucketTimestamps.has(timestamp)) continue;
    bucketEventCounts.set(timestamp, 0);
    stats.empty_bucket_count += 1;
    stats.latest_empty_bucket_timestamp = Math.max(stats.latest_empty_bucket_timestamp ?? Number.NEGATIVE_INFINITY, timestamp);
  }

  const seriesByModelKey = new Map<string, {
    detectorIndex: number;
    detector: Record<string, unknown>;
    labels: Record<string, string>;
    firstObservedBucket?: number;
  }>();
  for (const series of buckets.values()) {
    const modelKey = JSON.stringify([series.detectorIndex, series.labels]);
    const existing = seriesByModelKey.get(modelKey);
    if (existing) existing.firstObservedBucket = Math.min(existing.firstObservedBucket!, series.bucketTimestamp);
    else seriesByModelKey.set(modelKey, {
      detectorIndex: series.detectorIndex,
      detector: series.detector,
      labels: series.labels,
      firstObservedBucket: series.bucketTimestamp,
    });
  }
  for (const [modelKey, model] of Object.entries(modelState)) {
    let parsed: unknown;
    try { parsed = JSON.parse(modelKey) as unknown; }
    catch { continue; }
    if (!Array.isArray(parsed) || !Number.isSafeInteger(parsed[0]) || !objectRecord(parsed[1])) continue;
    const detectorIndex = parsed[0] as number;
    const detector = detectors[detectorIndex];
    if (!detector) continue;
    const key = JSON.stringify([detectorIndex, parsed[1]]);
    if (!seriesByModelKey.has(key)) {
      seriesByModelKey.set(key, { detectorIndex, detector, labels: parsed[1] as Record<string, string> });
    }
  }

  for (const [modelKey, series] of seriesByModelKey) {
    const { name: operation } = mlDetectorFunction(series.detector.function);
    if (operation !== "count" && operation !== "sum") continue;
    const model = modelState[modelKey];
    const lastBucketTimestamp = model?.lastBucketTimestamp ?? series.firstObservedBucket;
    if (lastBucketTimestamp === undefined) continue;
    for (let timestamp = lastBucketTimestamp + bucketSpanMilliseconds; timestamp <= latestBucketTimestamp; timestamp += bucketSpanMilliseconds) {
      const seriesKey = JSON.stringify([timestamp, series.detectorIndex, series.labels]);
      if (buckets.has(seriesKey)) continue;
      buckets.set(seriesKey, {
        bucketTimestamp: timestamp,
        detectorIndex: series.detectorIndex,
        detector: series.detector,
        labels: series.labels,
        values: [0],
        influencerValues: new Map(),
      });
      bucketEventCounts.set(timestamp, bucketEventCounts.get(timestamp) ?? 0);
    }
  }
}

function defaultStats(): MlAnomalyDataStats {
  return {
    input_record_count: 0,
    processed_record_count: 0,
    processed_field_count: 0,
    input_bytes: 0,
    input_field_count: 0,
    invalid_date_count: 0,
    missing_field_count: 0,
    out_of_order_timestamp_count: 0,
    empty_bucket_count: 0,
    sparse_bucket_count: 0,
    bucket_count: 0,
  };
}

function nestedAggregationDefinitions(definition: Record<string, unknown>): Record<string, unknown> {
  return objectRecord(definition.aggregations) ?? objectRecord(definition.aggs) ?? {};
}

function aggregationType(definition: Record<string, unknown>): { type: string; options: Record<string, unknown> } | undefined {
  const [type, rawOptions] = Object.entries(definition)
    .find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
  if (!type) return undefined;
  return { type, options: objectRecord(rawOptions) ?? {} };
}

function findMlDateHistogram(
  definitions: Record<string, unknown>,
  path: string[] = [],
): MlDateHistogramDefinition | undefined {
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = objectRecord(rawDefinition);
    if (!definition) continue;
    if (objectRecord(definition.date_histogram)) {
      return { path: [...path, name], name, definitions: nestedAggregationDefinitions(definition) };
    }
    const aggregation = aggregationType(definition);
    if (aggregation?.type === "composite") {
      const rawSources = Array.isArray(aggregation.options.sources) ? aggregation.options.sources : [];
      const sources = rawSources.flatMap((rawSource) => {
        const source = objectRecord(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = objectRecord(rawSourceDefinition);
        const sourceAggregation = aggregationType(sourceDefinition ?? {});
        return sourceName && sourceAggregation
          ? [{ name: sourceName, type: sourceAggregation.type, options: sourceAggregation.options }]
          : [];
      });
      const dateSources = sources.filter((source) => source.type === "date_histogram");
      if (dateSources.length !== 1) {
        throw badRequest("datafeed [composite] aggregations require exactly one [date_histogram] source");
      }
      return {
        path: [...path, name],
        name,
        definitions: nestedAggregationDefinitions(definition),
        compositeSources: sources,
      };
    }
    const nested = nestedAggregationDefinitions(definition);
    if (Object.keys(nested).length > 0) {
      const found = findMlDateHistogram(nested, [...path, name]);
      if (found) return found;
    }
  }
  return undefined;
}

function findMlCompositePath(definitions: Record<string, unknown>, path: string[] = []): string[] | undefined {
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = objectRecord(rawDefinition);
    if (!definition) continue;
    if (aggregationType(definition)?.type === "composite") return [...path, name];
    const nested = nestedAggregationDefinitions(definition);
    if (Object.keys(nested).length > 0) {
      const found = findMlCompositePath(nested, [...path, name]);
      if (found) return found;
    }
  }
  return undefined;
}

function replaceCompositeAfter(
  definitions: Record<string, unknown>,
  path: string[],
  after: Record<string, unknown>,
): Record<string, unknown> {
  const [name, ...remaining] = path;
  if (!name) return definitions;
  const definition = objectRecord(definitions[name]);
  if (!definition) return definitions;
  const aggregation = aggregationType(definition);
  if (!aggregation) return definitions;
  if (remaining.length === 0) {
    return {
      ...definitions,
      [name]: { ...definition, [aggregation.type]: { ...aggregation.options, after } },
    };
  }
  const childKey = objectRecord(definition.aggregations) ? "aggregations" : "aggs";
  return {
    ...definitions,
    [name]: {
      ...definition,
      [childKey]: replaceCompositeAfter(objectRecord(definition[childKey]) ?? {}, remaining, after),
    },
  };
}

export function nextMlDatafeedAggregationPage(
  rawDefinitions: unknown,
  rawResults: unknown,
): Record<string, unknown> | undefined {
  const definitions = objectRecord(rawDefinitions);
  const results = objectRecord(rawResults);
  if (!definitions || !results) return undefined;
  const path = findMlCompositePath(definitions);
  if (!path) return undefined;
  let result: Record<string, unknown> | undefined = results;
  for (const name of path) result = objectRecord(result?.[name]);
  const after = objectRecord(result?.after_key);
  return after ? replaceCompositeAfter(definitions, path, after) : undefined;
}

export function sortMlAnomalyRecords(
  records: Array<Record<string, unknown>>,
  timeField: string,
  timeFormat: string,
): Array<Record<string, unknown>> {
  return records.slice().sort((left, right) => {
    const leftTime = timestampMilliseconds(readField(left, timeField), timeFormat) ?? Number.POSITIVE_INFINITY;
    const rightTime = timestampMilliseconds(readField(right, timeField), timeFormat) ?? Number.POSITIVE_INFINITY;
    return leftTime - rightTime;
  });
}

export function deriveMlAnomalyInfluencers(
  records: Array<Record<string, unknown>>,
): Array<Record<string, unknown>> {
  const influencers = new Map<string, Record<string, unknown>>();
  for (const record of records) {
    const rawFields = objectRecord(record.ml_influencer_values) ?? {};
    for (const [fieldName, rawValues] of Object.entries(rawFields)) {
      if (!Array.isArray(rawValues)) continue;
      const timestamp = Number(record.timestamp);
      if (!Number.isFinite(timestamp)) continue;
      for (const rawFieldValue of rawValues) {
        if (rawFieldValue === null || rawFieldValue === undefined) continue;
        const fieldValue = typeof rawFieldValue === "string" ? rawFieldValue : normalizedLabel(rawFieldValue);
        const key = JSON.stringify([record.job_id, timestamp, fieldName, fieldValue]);
        const score = Number(record.record_score ?? record.anomaly_score ?? 0);
        const current = influencers.get(key);
        if (current) {
          current.influencer_score = Math.max(Number(current.influencer_score ?? 0), score);
          current.initial_influencer_score = Math.max(Number(current.initial_influencer_score ?? 0), score);
          current.probability = Math.min(Number(current.probability ?? 1), Number(record.probability ?? 1));
          current.is_interim = current.is_interim === true || record.is_interim === true;
          continue;
        }
        influencers.set(key, {
          bucket_span: record.bucket_span ?? 0,
          influencer_score: score,
          influencer_field_name: fieldName,
          influencer_field_value: fieldValue,
          initial_influencer_score: score,
          is_interim: record.is_interim === true,
          job_id: record.job_id,
          probability: Number(record.probability ?? 1),
          result_type: "influencer",
          timestamp,
          timestamp_string: record.timestamp_string ?? new Date(timestamp).toISOString(),
          [fieldName]: fieldValue,
        });
      }
    }
  }
  return [...influencers.values()];
}

export function estimateMlAnomalyModelMemory(rawRequest: unknown): string {
  const request = objectRecord(rawRequest);
  const analysisConfig = objectRecord(request?.analysis_config);
  const rawDetectors = analysisConfig?.detectors;
  if (!Array.isArray(rawDetectors) || rawDetectors.length === 0) {
    throw badRequest("model memory estimate requires [analysis_config.detectors]");
  }
  const overallCardinality = objectRecord(request?.overall_cardinality) ?? {};
  const maximumBucketCardinality = objectRecord(request?.max_bucket_cardinality) ?? {};
  const cardinalityValue = (cardinalities: Record<string, unknown>, field: string): number => {
    const value = cardinalities[field];
    if (value === undefined) return 1;
    const cardinality = Number(value);
    if (!Number.isSafeInteger(cardinality) || cardinality < 0) {
      throw badRequest(`model memory estimate cardinality for [${field}] must be a non-negative integer`);
    }
    return cardinality;
  };
  const megabyte = 1_048_576;
  const bytesPerSeries = 25 * 1_024;
  let estimatedBytes = rawDetectors.length * megabyte;
  for (const rawDetector of rawDetectors) {
    const detector = objectRecord(rawDetector);
    if (!detector) throw badRequest("model memory estimate contains an invalid detector");
    const dimensions = ["by_field_name", "over_field_name", "partition_field_name"]
      .map((field) => detector[field])
      .filter((field): field is string => typeof field === "string" && field.length > 0);
    let series = 1;
    for (const field of dimensions) series = Math.min(Number.MAX_SAFE_INTEGER, series * cardinalityValue(overallCardinality, field));
    estimatedBytes += series * bytesPerSeries;
  }
  const influencers = Array.isArray(analysisConfig?.influencers)
    ? analysisConfig.influencers.filter((field): field is string => typeof field === "string")
    : [];
  for (const field of new Set(influencers)) {
    estimatedBytes += cardinalityValue(maximumBucketCardinality, field) * bytesPerSeries;
  }
  const estimateMegabytes = Math.max(1, Math.round(estimatedBytes / megabyte));
  return `${estimateMegabytes}mb`;
}

function bucketEntries(result: Record<string, unknown>): Array<Record<string, unknown>> {
  const rawBuckets = result.buckets;
  const buckets = Array.isArray(rawBuckets) ? rawBuckets
    : objectRecord(rawBuckets) ? Object.values(objectRecord(rawBuckets)!) : [];
  return buckets.map(objectRecord).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined);
}

function mlTimeValue(timestamp: number, timeFormat: string): string | number {
  if (timeFormat === "epoch_ms") return timestamp;
  if (timeFormat === "epoch") return timestamp / 1_000;
  return new Date(timestamp).toISOString();
}

function aggregationTime(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const numeric = Number(value);
  if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(value)) return numeric;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function extractMlAggregationRecords(
  definitions: Record<string, unknown>,
  results: Record<string, unknown>,
  initial: Record<string, unknown>,
  timeField: string,
  timeFormat: string,
  summaryCountField?: string,
): Array<Record<string, unknown>> {
  let records = [initial];
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = objectRecord(rawDefinition);
    const result = objectRecord(results[name]);
    if (!definition || !result) continue;
    const aggregation = aggregationType(definition);
    const nested = nestedAggregationDefinitions(definition);
    const buckets = bucketEntries(result);
    if (aggregation && buckets.length > 0) {
      const { type, options } = aggregation;
      const bucketField = typeof options.field === "string" ? options.field : name;
      const expanded: Array<Record<string, unknown>> = [];
      for (const record of records) {
        for (const bucket of buckets) {
          const next = { ...record };
          const key = bucket.key_as_string ?? bucket.key;
          if (type === "composite" && objectRecord(key)) {
            Object.assign(next, key);
          } else if (!["filter", "filters"].includes(type) && key !== undefined) {
            next[bucketField] = key;
          }
          if (summaryCountField && Number.isFinite(Number(bucket.doc_count))) {
            next[summaryCountField] = Number(bucket.doc_count);
          }
          const children = Object.keys(nested).length > 0
            ? extractMlAggregationRecords(nested, bucket, next, timeField, timeFormat, summaryCountField)
            : [next];
          expanded.push(...children);
        }
      }
      records = expanded;
      continue;
    }
    if (typeof result.value === "number" && Number.isFinite(result.value)) {
      for (const record of records) {
        record[name] = result.value;
        if (name === timeField && aggregation?.type === "max" && aggregation.options.field === timeField) {
          const timestamp = aggregationTime(result.value);
          if (timestamp !== undefined) record[timeField] = mlTimeValue(timestamp, timeFormat);
        }
      }
    }
  }
  return records;
}

export function mlDatafeedAggregationRecords(
  rawDefinitions: unknown,
  rawResults: unknown,
  timeField: string,
  timeFormat: string,
  summaryCountField?: string,
): Array<Record<string, unknown>> {
  const definitions = objectRecord(rawDefinitions);
  const results = objectRecord(rawResults);
  if (!definitions || !results) throw badRequest("datafeed aggregations must be an object");
  const histogram = findMlDateHistogram(definitions);
  if (!histogram) throw badRequest("datafeed aggregations require a [date_histogram] aggregation");
  let result: Record<string, unknown> | undefined = results;
  for (const name of histogram.path) result = objectRecord(result?.[name]);
  const histogramBuckets = result ? bucketEntries(result) : [];
  const records: Array<Record<string, unknown>> = [];
  for (const bucket of histogramBuckets) {
    const compositeKey = objectRecord(bucket.key);
    const dateSource = histogram.compositeSources?.find((source) => source.type === "date_histogram");
    const timeValue = compositeKey && dateSource ? compositeKey[dateSource.name] : bucket.key;
    if (timeValue === undefined) continue;
    const timestamp = aggregationTime(timeValue);
    if (timestamp === undefined) continue;
    const record: Record<string, unknown> = {
      [timeField]: mlTimeValue(timestamp, timeFormat),
      doc_count: Number(bucket.doc_count ?? 0),
    };
    if (compositeKey && histogram.compositeSources) {
      for (const source of histogram.compositeSources) {
        const key = compositeKey[source.name];
        if (key === undefined || source.type === "date_histogram") continue;
        const field = typeof source.options.field === "string" ? source.options.field : source.name;
        record[field] = key;
      }
    }
    if (summaryCountField) record[summaryCountField] = Number(bucket.doc_count ?? 0);
    records.push(...extractMlAggregationRecords(
      histogram.definitions,
      bucket,
      record,
      timeField,
      timeFormat,
      summaryCountField,
    ));
  }
  return records;
}

export function processMlAnomalyInput(
  current: MlAnomalyJobRecord,
  input: unknown,
  now = Date.now(),
): { response: MlAnomalyDataResponse; delta: MlAnomalyInputDelta } {
  if (current.state !== "opened") throw conflict("job_not_open_exception", "anomaly detection job [" + current.id + "] must be open to process data");
  if (!Array.isArray(input)) throw badRequest("anomaly detection input must be an array of JSON objects");
  const config = objectRecord(current.config) ?? {};
  const analysisConfig = objectRecord(config.analysis_config) ?? {};
  const dataDescription = objectRecord(config.data_description) ?? {};
  const rawDetectors = Array.isArray(analysisConfig.detectors) ? analysisConfig.detectors : [];
  const detectors = rawDetectors.map(objectRecord);
  if (detectors.some((detector) => !detector)) throw badRequest("anomaly detection job contains an invalid detector");
  const detectorConfigs = detectors as Array<Record<string, unknown>>;
  const influencerFields = Array.isArray(analysisConfig.influencers)
    ? [...new Set(analysisConfig.influencers.filter((field): field is string => typeof field === "string" && field.length > 0))]
    : [];
  const summaryCountField = typeof analysisConfig.summary_count_field_name === "string"
    ? analysisConfig.summary_count_field_name
    : undefined;
  const timeField = typeof dataDescription.time_field === "string" ? dataDescription.time_field : "time";
  const timeFormat = typeof dataDescription.time_format === "string" ? dataDescription.time_format : "epoch";
  const bucketSpanMilliseconds = durationMilliseconds(analysisConfig.bucket_span ?? "5m");
  const bucketSpanSeconds = bucketSpanMilliseconds / 1_000;
  const stats = { ...defaultStats(), ...(current.dataStats ?? {}) };
  const previousModelState = current.modelState ?? {};
  const resultState = {
    records: [...(current.results?.records ?? [])],
    buckets: [...(current.results?.buckets ?? [])],
  };
  const categoryRecords = (current.categories ?? []).map((category) => ({ ...category }));
  const updatedCategories = new Map<number, Record<string, unknown>>();
  const categorizationField = typeof analysisConfig.categorization_field_name === "string"
    ? analysisConfig.categorization_field_name : undefined;
  const partitionDetector = analysisConfig.per_partition_categorization === true
    ? detectorConfigs.find((detector) => typeof detector.partition_field_name === "string")
    : undefined;
  const partitionField = typeof partitionDetector?.partition_field_name === "string"
    ? partitionDetector.partition_field_name : undefined;
  const rawExampleLimit = Number(analysisConfig.categorization_examples_limit ?? 4);
  const exampleLimit = Number.isSafeInteger(rawExampleLimit) && rawExampleLimit > 0
    ? Math.min(rawExampleLimit, 100) : 4;
  const buckets = new Map<string, BucketSeries>();
  const bucketEventCounts = new Map<number, number>();
  const previousLatestRecordTimestamp = stats.latest_record_timestamp;
  let latestSeen = previousLatestRecordTimestamp ?? Number.NEGATIVE_INFINITY;
  let processedBatchRecords = 0;
  const inputBytes = Buffer.byteLength(JSON.stringify(input), "utf8");
  stats.input_bytes += inputBytes;

  for (const rawRecord of input) {
    const record = objectRecord(rawRecord);
    if (!record) throw badRequest("each anomaly detection input record must be a JSON object");
    stats.input_record_count += 1;
    stats.input_field_count += Object.keys(record).length;
    const timestamp = timestampMilliseconds(readField(record, timeField), timeFormat);
    if (timestamp === undefined) {
      stats.invalid_date_count += 1;
      continue;
    }
    if (timestamp < latestSeen) {
      stats.out_of_order_timestamp_count += 1;
      continue;
    }
    if (categorizationField) {
      const rawMessage = readField(record, categorizationField);
      if (typeof rawMessage === "string" && rawMessage.trim().length > 0) {
        const message = rawMessage.slice(0, 10_000);
        const template = normalizedCategoryTemplate(message);
        const partitionValue = partitionField ? normalizedLabel(readField(record, partitionField)) : undefined;
        const categoryIndex = categoryRecords.findIndex((category) =>
          category.mlcategory === template
          && (partitionValue === undefined ? category.partition_field_value === undefined : category.partition_field_value === partitionValue));
        if (categoryIndex >= 0) {
          const previous = categoryRecords[categoryIndex]!;
          const examples = Array.isArray(previous.examples) ? previous.examples.filter((value): value is string => typeof value === "string") : [];
          if (!examples.includes(message) && examples.length < exampleLimit) examples.push(message);
          const count = Number(previous.count ?? previous.num_matches ?? 0) + 1;
          const updated: Record<string, unknown> = {
            ...previous,
            count,
            num_matches: count,
            max_matching_length: Math.max(Number(previous.max_matching_length ?? 0), Math.ceil(message.length * 1.1)),
            examples,
          };
          categoryRecords[categoryIndex] = updated;
          updatedCategories.set(Number(updated.category_id), updated);
        } else if (categoryRecords.length < 10_000) {
          const categoryId = categoryRecords.reduce((maximum, category) => Math.max(maximum, Number(category.category_id) || 0), -1) + 1;
          const category: Record<string, unknown> = {
            category_id: categoryId,
            examples: [message],
            job_id: current.id,
            max_matching_length: Math.ceil(message.length * 1.1),
            regex: categoryRegex(template),
            terms: categoryTerms(template),
            num_matches: 1,
            preferred_to_categories: [],
            p: "1",
            result_type: "category",
            mlcategory: template,
            count: 1,
            ...(partitionField === undefined || partitionValue === undefined ? {} : {
              partition_field_name: partitionField,
              partition_field_value: partitionValue,
            }),
          };
          categoryRecords.push(category);
          updatedCategories.set(categoryId, category);
        }
      }
    }
    latestSeen = timestamp;
    stats.earliest_record_timestamp = stats.earliest_record_timestamp === undefined
      ? timestamp : Math.min(stats.earliest_record_timestamp, timestamp);
    stats.latest_record_timestamp = stats.latest_record_timestamp === undefined
      ? timestamp : Math.max(stats.latest_record_timestamp, timestamp);
    processedBatchRecords += 1;
    const bucketTimestamp = Math.floor(timestamp / bucketSpanMilliseconds) * bucketSpanMilliseconds;
    const rawSummaryCount = summaryCountField ? readField(record, summaryCountField) : undefined;
    const numericSummaryCount = rawSummaryCount === undefined ? 1 : Number(rawSummaryCount);
    const summaryCount = Number.isFinite(numericSummaryCount) && numericSummaryCount >= 0
      ? numericSummaryCount
      : 1;
    bucketEventCounts.set(bucketTimestamp, (bucketEventCounts.get(bucketTimestamp) ?? 0) + summaryCount);

    for (let detectorIndex = 0; detectorIndex < detectorConfigs.length; detectorIndex += 1) {
      const detector = detectorConfigs[detectorIndex]!;
      const { name: operation } = mlDetectorFunction(detector.function);
      const fieldName = typeof detector.field_name === "string" ? detector.field_name : undefined;
      let value: unknown;
      if (operation === "count" || operation === "non_zero_count") value = summaryCount;
      else if (fieldName) value = readField(record, fieldName);
      if (value === undefined || value === null) {
        if (operation !== "count" && operation !== "non_zero_count") stats.missing_field_count += 1;
        continue;
      }
      const values = Array.isArray(value) ? value : [value];
      const labels = detectorEntityLabels(detector, record);
      const seriesKey = JSON.stringify([bucketTimestamp, detectorIndex, labels]);
      let series = buckets.get(seriesKey);
      if (!series) {
        series = { bucketTimestamp, detectorIndex, detector, labels, values: [], influencerValues: new Map() };
        buckets.set(seriesKey, series);
      }
      series.values.push(...values);
      for (const influencerField of influencerFields) {
        const rawInfluencerValue = readField(record, influencerField);
        if (rawInfluencerValue === undefined || rawInfluencerValue === null) continue;
        const influencerValueSet = series.influencerValues.get(influencerField) ?? new Set<string>();
        for (const influencerValue of Array.isArray(rawInfluencerValue) ? rawInfluencerValue : [rawInfluencerValue]) {
          if (influencerValue !== undefined && influencerValue !== null && influencerValueSet.size < 10_000) {
            influencerValueSet.add(normalizedLabel(influencerValue));
          }
        }
        series.influencerValues.set(influencerField, influencerValueSet);
      }
      stats.processed_field_count += values.length;
    }
  }

  fillMlEmptyBuckets(
    buckets,
    bucketEventCounts,
    detectorConfigs,
    previousModelState,
    bucketSpanMilliseconds,
    stats,
    previousLatestRecordTimestamp,
  );

  const bucketScores = new Map<number, number>();
  const bucketRecords = new Map<number, Array<Record<string, unknown>>>();
  const replacedSeriesByBucket = new Map<number, BucketSeries[]>();
  const modelStateUpdates: Record<string, MlAnomalyModelState> = {};
  const replacedRecords: MlAnomalyInputDelta["replacedRecords"] = [];
  const newRecords: Array<Record<string, unknown>> = [];
  const updatedBuckets: Array<Record<string, unknown>> = [];
  const orderedSeries = [...buckets.values()].sort((left, right) =>
    left.bucketTimestamp - right.bucketTimestamp || left.detectorIndex - right.detectorIndex);
  for (const series of orderedSeries) {
    const modelKey = JSON.stringify([series.detectorIndex, series.labels]);
    const previousModel = modelStateUpdates[modelKey] ?? previousModelState[modelKey] ?? { count: 0, mean: 0, m2: 0 };
    const sameBucket = previousModel.lastBucketTimestamp === series.bucketTimestamp;
    const baseline = sameBucket ? previousModel.beforeLastBucket ?? previousModel : previousModel;
    const bucketValues = sameBucket
      ? [...(previousModel.lastBucketValues ?? []), ...series.values]
      : series.values;
    const actual = detectorAggregate(series.detector, bucketValues);
    if (actual === undefined || !Number.isFinite(actual)) {
      stats.missing_field_count += 1;
      continue;
    }
    const replacedSeries = replacedSeriesByBucket.get(series.bucketTimestamp) ?? [];
    replacedSeries.push(series);
    replacedSeriesByBucket.set(series.bucketTimestamp, replacedSeries);
    replacedRecords.push({
      timestamp: series.bucketTimestamp,
      detectorIndex: series.detectorIndex,
      labels: series.labels,
    });
    const previousRecord = resultState.records.find((record) =>
      Number(record.timestamp) === series.bucketTimestamp
      && Number(record.detector_index) === series.detectorIndex
      && Object.entries(series.labels).every(([field, value]) => record[field] === value));
    const previousInfluencerValues = objectRecord(previousRecord?.ml_influencer_values) ?? {};
    for (const [field, rawValues] of Object.entries(previousInfluencerValues)) {
      if (!Array.isArray(rawValues)) continue;
      const values = series.influencerValues.get(field) ?? new Set<string>();
      for (const value of rawValues) {
        if (typeof value === "string" && values.size < 10_000) values.add(value);
      }
      series.influencerValues.set(field, values);
    }
    resultState.records = resultState.records.filter((record) =>
      Number(record.timestamp) !== series.bucketTimestamp
      || Number(record.detector_index) !== series.detectorIndex
      || Object.entries(series.labels).some(([field, value]) => record[field] !== value));
    const { name: operation, direction } = mlDetectorFunction(series.detector.function);
    if (operation === "non_zero_count" && actual === 0) continue;
    const scored = mlTrainingDataIsReady(series.detector, baseline, series.bucketTimestamp, bucketSpanMilliseconds)
      ? anomalyScore(actual, baseline, direction)
      : { score: 0, zScore: 0, typical: baseline.mean, deviation: 0 };
    const firstBucketTimestamp = mlTrainingWindowStart(baseline, bucketSpanMilliseconds) ?? series.bucketTimestamp;
    modelStateUpdates[modelKey] = {
      ...nextModel(baseline, actual),
      firstBucketTimestamp,
      lastBucketTimestamp: series.bucketTimestamp,
      lastBucketValues: bucketValues,
      beforeLastBucket: {
        count: baseline.count,
        mean: baseline.mean,
        m2: baseline.m2,
        firstBucketTimestamp,
      },
    };
    const score = scored.score;
    bucketScores.set(series.bucketTimestamp, Math.max(bucketScores.get(series.bucketTimestamp) ?? 0, score));
    if (score <= 0) continue;
    const detector = series.detector;
    const fieldName = typeof detector.field_name === "string" ? detector.field_name : "_count";
    const record: Record<string, unknown> = {
      actual: [actual],
      anomaly_score: score,
      anomaly_type: actual >= scored.typical ? "spike" : "dip",
      bucket_span: bucketSpanSeconds,
      detector_index: series.detectorIndex,
      field_name: fieldName,
      function: detector.function,
      is_interim: false,
      job_id: current.id,
      probability: Math.exp(-0.5 * scored.zScore * scored.zScore),
      record_score: score,
      result_type: "record",
      timestamp: series.bucketTimestamp,
      timestamp_string: new Date(series.bucketTimestamp).toISOString(),
      typical_value: scored.typical,
      upper_confidence_bound: scored.typical + 1.96 * scored.deviation,
      lower_confidence_bound: scored.typical - 1.96 * scored.deviation,
      anomaly_score_explanation: {
        single_bucket_impact: score,
        multi_bucket_impact: 0,
        anomaly_characteristics_impact: score,
        anomaly_length: 1,
        high_variance_penalty: false,
        incomplete_bucket_penalty: false,
      },
      ...(series.influencerValues.size === 0 ? {} : {
        ml_influencer_values: Object.fromEntries([...series.influencerValues].map(([field, values]) => [field, [...values]])),
      }),
      ...series.labels,
    };
    resultState.records.push(record);
    newRecords.push(record);
    const records = bucketRecords.get(series.bucketTimestamp) ?? [];
    records.push(record);
    bucketRecords.set(series.bucketTimestamp, records);
  }

  stats.processed_record_count += processedBatchRecords;
  for (const [bucketTimestamp, eventCount] of [...bucketEventCounts.entries()].sort(([left], [right]) => left - right)) {
    const replacedSeries = replacedSeriesByBucket.get(bucketTimestamp) ?? [];
    const bucket: Record<string, unknown> = {
      anomaly_score: bucketScores.get(bucketTimestamp) ?? 0,
      bucket_span: bucketSpanSeconds,
      event_count: eventCount,
      initial_anomaly_score: bucketScores.get(bucketTimestamp) ?? 0,
      is_interim: false,
      job_id: current.id,
      processing_time_ms: 0,
      probability: Math.exp(-0.5 * ((bucketScores.get(bucketTimestamp) ?? 0) / 25) ** 2),
      raw_anomaly_score: bucketScores.get(bucketTimestamp) ?? 0,
      result_type: "bucket",
      timestamp: bucketTimestamp,
      timestamp_string: new Date(bucketTimestamp).toISOString(),
      bucket_influencers: deriveMlAnomalyInfluencers(bucketRecords.get(bucketTimestamp) ?? []),
      records: bucketRecords.get(bucketTimestamp) ?? [],
    };
    const previousIndex = resultState.buckets.findIndex((item) => Number(item.timestamp) === bucketTimestamp);
    if (previousIndex >= 0) {
      const previous = resultState.buckets[previousIndex]!;
      bucket.event_count = Number(previous.event_count ?? 0) + eventCount;
      const priorRecords = Array.isArray(previous.records) ? previous.records as Array<Record<string, unknown>> : [];
      const retainedRecords = priorRecords.filter((record) =>
        !replacedSeries.some((series) => Number(record.detector_index) === series.detectorIndex
          && Object.entries(series.labels).every(([field, value]) => record[field] === value)));
      const mergedRecords = [...retainedRecords, ...(bucketRecords.get(bucketTimestamp) ?? [])];
      bucket.records = mergedRecords;
      bucket.bucket_influencers = deriveMlAnomalyInfluencers(mergedRecords);
      bucket.anomaly_score = mergedRecords.reduce((maximum, record) =>
        Math.max(maximum, Number(record.record_score ?? record.anomaly_score ?? 0)), 0);
      bucket.initial_anomaly_score = bucket.anomaly_score;
      bucket.raw_anomaly_score = bucket.anomaly_score;
      resultState.buckets[previousIndex] = bucket;
    } else {
      resultState.buckets.push(bucket);
    }
    updatedBuckets.push(bucket);
  }
  resultState.records = resultState.records.slice(-100_000);
  resultState.buckets = resultState.buckets.slice(-50_000);
  stats.bucket_count = new Set(resultState.buckets.map((bucket) => Number(bucket.timestamp))).size;
  stats.last_data_time = now;
  const response: MlAnomalyDataResponse = {
    job_id: current.id,
    processed_record_count: stats.processed_record_count,
    processed_field_count: stats.processed_field_count,
    input_bytes: inputBytes,
    input_field_count: input.reduce((sum, raw) => sum + (objectRecord(raw) ? Object.keys(objectRecord(raw)!).length : 0), 0),
    invalid_date_count: stats.invalid_date_count,
    missing_field_count: stats.missing_field_count,
    out_of_order_timestamp_count: stats.out_of_order_timestamp_count,
    empty_bucket_count: stats.empty_bucket_count,
    sparse_bucket_count: stats.sparse_bucket_count,
    bucket_count: bucketEventCounts.size,
    input_record_count: input.length,
    log_time: now,
    ...(stats.earliest_record_timestamp === undefined ? {} : { earliest_record_timestamp: stats.earliest_record_timestamp }),
    ...(stats.latest_record_timestamp === undefined ? {} : { latest_record_timestamp: stats.latest_record_timestamp }),
    last_data_time: now,
    ...(stats.latest_empty_bucket_timestamp === undefined ? {} : { latest_empty_bucket_timestamp: stats.latest_empty_bucket_timestamp }),
    ...(stats.latest_sparse_bucket_timestamp === undefined ? {} : { latest_sparse_bucket_timestamp: stats.latest_sparse_bucket_timestamp }),
  };
  return {
    response,
    delta: {
      dataStats: stats,
      modelStateUpdates,
      replacedRecords,
      records: newRecords,
      buckets: updatedBuckets,
      categories: [...updatedCategories.values()],
    },
  };
}
