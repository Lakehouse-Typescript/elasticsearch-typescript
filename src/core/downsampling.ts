import { createHash } from "node:crypto";
import { badRequest } from "./errors.js";
import { ilmDurationMilliseconds } from "./ilm.js";
import { setSafePathValue } from "./safe-path.js";
import type { DocumentSource } from "./types.js";

export type DownsampleSamplingMethod = "aggregate" | "last_value";

export interface DownsampleConfiguration {
  fixed_interval: string;
  interval_milliseconds: number;
  sampling_method: DownsampleSamplingMethod;
}

export interface DownsampleSourceDocument {
  id: string;
  source: DocumentSource;
}

export interface DownsampledDocument extends DownsampleSourceDocument {}

interface MetricField {
  field: string;
  type: string;
  mappingType: string;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

export function normalizeDownsampleConfiguration(value: unknown): DownsampleConfiguration {
  const config = asObject(value);
  if (!config) throw badRequest("downsample request body must be an object");
  const unsupported = Object.keys(config).find((field) => field !== "fixed_interval" && field !== "sampling_method");
  if (unsupported) throw badRequest(`downsample request does not support [${unsupported}]`);
  if (typeof config.fixed_interval !== "string" || config.fixed_interval.trim() === "") {
    throw badRequest("downsample request requires [fixed_interval]");
  }
  const fixedInterval = config.fixed_interval.trim();
  if (!/^\d+(?:\.\d+)?(?:ms|s|m|h|d|w)$/.test(fixedInterval)) {
    throw badRequest("downsample [fixed_interval] must use a fixed time unit");
  }
  const interval = ilmDurationMilliseconds(fixedInterval);
  if (interval === undefined || interval <= 0 || !Number.isSafeInteger(interval)) {
    throw badRequest("downsample [fixed_interval] must be a positive whole-millisecond interval");
  }
  const method = config.sampling_method ?? "aggregate";
  if (method !== "aggregate" && method !== "last_value") {
    throw badRequest("downsample [sampling_method] must be [aggregate] or [last_value]");
  }
  return {
    fixed_interval: fixedInterval,
    interval_milliseconds: interval,
    sampling_method: method,
  };
}

function fieldValue(source: DocumentSource, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (current === null || typeof current !== "object" || Array.isArray(current)) return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return current;
}

function setField(source: DocumentSource, path: string, value: unknown): void {
  setSafePathValue(source, path, structuredClone(value));
}

function deleteField(source: DocumentSource, path: string): void {
  const segments = path.split(".");
  let current: Record<string, unknown> = source;
  for (const segment of segments.slice(0, -1)) {
    const next = current[segment];
    if (next === null || typeof next !== "object" || Array.isArray(next)) return;
    current = next as Record<string, unknown>;
  }
  delete current[segments.at(-1)!];
}

function mergeLatest(target: Record<string, unknown>, source: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(source)) {
    const existing = target[key];
    if (existing !== null && typeof existing === "object" && !Array.isArray(existing)
      && value !== null && typeof value === "object" && !Array.isArray(value)) {
      mergeLatest(existing as Record<string, unknown>, value as Record<string, unknown>);
    } else {
      target[key] = structuredClone(value);
    }
  }
}

function aggregateGauge(values: unknown[]): Record<string, number> | undefined {
  let min = Number.POSITIVE_INFINITY;
  let max = Number.NEGATIVE_INFINITY;
  let sum = 0;
  let count = 0;
  for (const value of values) {
    const aggregate = asObject(value);
    if (aggregate && ["min", "max", "sum", "value_count"].some((key) => key in aggregate)) {
      const itemMin = Number(aggregate.min);
      const itemMax = Number(aggregate.max);
      const itemSum = Number(aggregate.sum);
      const itemCount = Number(aggregate.value_count);
      if (Number.isFinite(itemMin)) min = Math.min(min, itemMin);
      if (Number.isFinite(itemMax)) max = Math.max(max, itemMax);
      if (Number.isFinite(itemSum) && Number.isFinite(itemCount) && itemCount > 0) {
        sum += itemSum;
        count += itemCount;
      }
      continue;
    }
    const numeric = (Array.isArray(value) ? value : [value])
      .filter((item): item is number => typeof item === "number" && Number.isFinite(item));
    for (const item of numeric) {
      min = Math.min(min, item);
      max = Math.max(max, item);
      sum += item;
      count += 1;
    }
  }
  if (count === 0) return undefined;
  return { min, max, sum, value_count: count };
}

function mergeHistogramValues(values: unknown[], mappingType: string): Record<string, unknown> {
  if (mappingType === "histogram") {
    const buckets = new Map<number, number>();
    for (const value of values) {
      const histogram = asObject(value);
      const centers = Array.isArray(histogram?.values) ? histogram.values : undefined;
      const counts = Array.isArray(histogram?.counts) ? histogram.counts : undefined;
      if (!centers || !counts || centers.length !== counts.length) {
        throw badRequest("aggregate downsampling requires histogram fields with matching [values] and [counts] arrays");
      }
      for (let position = 0; position < centers.length; position += 1) {
        const center = Number(centers[position]);
        const count = Number(counts[position]);
        if (!Number.isFinite(center) || !Number.isFinite(count) || count < 0) {
          throw badRequest("aggregate downsampling found an invalid histogram bucket");
        }
        buckets.set(center, (buckets.get(center) ?? 0) + count);
      }
    }
    const entries = [...buckets].sort(([left], [right]) => left - right);
    return { values: entries.map(([center]) => center), counts: entries.map(([, count]) => count) };
  }

  if (mappingType === "tdigest") {
    const centroids: Array<{ center: number; count: number }> = [];
    let sum = 0;
    let min = Number.POSITIVE_INFINITY;
    let max = Number.NEGATIVE_INFINITY;
    for (const value of values) {
      const digest = asObject(value);
      const centers = Array.isArray(digest?.centroids) ? digest.centroids : undefined;
      const counts = Array.isArray(digest?.counts) ? digest.counts : undefined;
      if (!centers || !counts || centers.length !== counts.length) {
        throw badRequest("aggregate downsampling requires tdigest fields with matching [centroids] and [counts] arrays");
      }
      let valueSum = 0;
      let valueMin = Number.POSITIVE_INFINITY;
      let valueMax = Number.NEGATIVE_INFINITY;
      for (let position = 0; position < centers.length; position += 1) {
        const center = Number(centers[position]);
        const count = Number(counts[position]);
        if (!Number.isFinite(center) || !Number.isFinite(count) || count < 0) {
          throw badRequest("aggregate downsampling found an invalid tdigest centroid");
        }
        centroids.push({ center, count });
        valueSum += center * count;
        valueMin = Math.min(valueMin, center);
        valueMax = Math.max(valueMax, center);
      }
      sum += typeof digest?.sum === "number" && Number.isFinite(digest.sum) ? digest.sum : valueSum;
      min = Math.min(min, typeof digest?.min === "number" && Number.isFinite(digest.min) ? digest.min : valueMin);
      max = Math.max(max, typeof digest?.max === "number" && Number.isFinite(digest.max) ? digest.max : valueMax);
    }
    centroids.sort((left, right) => left.center - right.center);
    return {
      centroids: centroids.map(({ center }) => center),
      counts: centroids.map(({ count }) => count),
      ...(Number.isFinite(sum) ? { sum } : {}),
      ...(Number.isFinite(min) ? { min } : {}),
      ...(Number.isFinite(max) ? { max } : {}),
    };
  }

  if (mappingType === "exponential_histogram") {
    const histograms = values.map(asObject);
    if (histograms.some((histogram) => !histogram || !Number.isInteger(histogram.scale))) {
      throw badRequest("aggregate downsampling requires valid exponential_histogram fields");
    }
    const scales = histograms.map((histogram) => Number(histogram!.scale));
    const scale = Math.min(...scales);
    const thresholds = histograms.map((histogram) => Number(asObject(histogram!.zero)?.threshold ?? 0));
    if (thresholds.some((threshold) => threshold !== thresholds[0])) {
      throw badRequest("aggregate downsampling requires exponential_histogram zero thresholds to match");
    }
    const mergeBuckets = (name: "positive" | "negative"): { indices: number[]; counts: number[] } | undefined => {
      const buckets = new Map<number, number>();
      for (const [position, histogram] of histograms.entries()) {
        const source = asObject(histogram![name]);
        const indices = Array.isArray(source?.indices) ? source.indices : [];
        const counts = Array.isArray(source?.counts) ? source.counts : [];
        if (indices.length !== counts.length) throw badRequest(`aggregate downsampling found invalid exponential_histogram [${name}] buckets`);
        const divisor = 2 ** (scales[position]! - scale);
        for (let bucket = 0; bucket < indices.length; bucket += 1) {
          const index = Number(indices[bucket]);
          const count = Number(counts[bucket]);
          if (!Number.isFinite(index) || !Number.isFinite(count) || count < 0) {
            throw badRequest(`aggregate downsampling found invalid exponential_histogram [${name}] buckets`);
          }
          const rebinned = Math.floor(index / divisor);
          buckets.set(rebinned, (buckets.get(rebinned) ?? 0) + count);
        }
      }
      if (buckets.size === 0) return undefined;
      const entries = [...buckets].sort(([left], [right]) => left - right);
      return { indices: entries.map(([index]) => index), counts: entries.map(([, count]) => count) };
    };
    const zeroCount = histograms.reduce((total, histogram) => total + Number(asObject(histogram!.zero)?.count ?? 0), 0);
    const sums = histograms.flatMap((histogram) => typeof histogram!.sum === "number" && Number.isFinite(histogram!.sum) ? [histogram!.sum] : []);
    const minima = histograms.flatMap((histogram) => typeof histogram!.min === "number" && Number.isFinite(histogram!.min) ? [histogram!.min] : []);
    const maxima = histograms.flatMap((histogram) => typeof histogram!.max === "number" && Number.isFinite(histogram!.max) ? [histogram!.max] : []);
    const positive = mergeBuckets("positive");
    const negative = mergeBuckets("negative");
    return {
      scale,
      ...(sums.length > 0 ? { sum: sums.reduce((total, value) => total + value, 0) } : {}),
      ...(minima.length > 0 ? { min: Math.min(...minima) } : {}),
      ...(maxima.length > 0 ? { max: Math.max(...maxima) } : {}),
      zero: { threshold: thresholds[0] ?? 0, count: zeroCount },
      ...(positive ? { positive } : {}),
      ...(negative ? { negative } : {}),
    };
  }

  throw badRequest(`aggregate downsampling does not support histogram mapping type [${mappingType}]`);
}

function histogramCount(value: unknown, mappingType: string): number | undefined {
  const histogram = asObject(value);
  if (!histogram) return undefined;
  if (mappingType === "exponential_histogram") {
    const positive = asObject(histogram.positive);
    const negative = asObject(histogram.negative);
    const counts = [
      ...(Array.isArray(positive?.counts) ? positive.counts : []),
      ...(Array.isArray(negative?.counts) ? negative.counts : []),
      asObject(histogram.zero)?.count ?? 0,
    ];
    return counts.reduce<number>((sum, count) => sum + (Number.isFinite(Number(count)) ? Number(count) : 0), 0);
  }
  const counts = histogram.counts;
  return Array.isArray(counts)
    ? counts.reduce<number>((sum, count) => sum + (Number.isFinite(Number(count)) ? Number(count) : 0), 0)
    : undefined;
}

function mappingsAndMetrics(
  mappings: Record<string, unknown>,
  samplingMethod: DownsampleSamplingMethod,
): { mappings: Record<string, unknown>; dimensions: string[]; metrics: MetricField[] } {
  const result = structuredClone(mappings);
  const dimensions: string[] = [];
  const metrics: MetricField[] = [];
  const visit = (rawProperties: unknown, prefix = ""): void => {
    const properties = asObject(rawProperties);
    if (!properties) return;
    for (const [field, rawMapping] of Object.entries(properties)) {
      const mapping = asObject(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (mapping.time_series_dimension === true) dimensions.push(path);
      const metricType = typeof mapping.time_series_metric === "string" ? mapping.time_series_metric : undefined;
      if (metricType) {
        metrics.push({ field: path, type: metricType, mappingType: String(mapping.type ?? "") });
        if (samplingMethod === "aggregate" && metricType === "gauge") {
          const targetMapping = fieldMapping(result, path);
          targetMapping.type = "aggregate_metric_double";
          targetMapping.metrics = ["min", "max", "sum", "value_count"];
          targetMapping.time_series_metric = "gauge";
        }
      }
      visit(mapping.properties, path);
    }
  };
  visit(result.properties);
  if (metrics.length === 0) throw badRequest("downsample source index must have at least one time-series metric field");
  return { mappings: result, dimensions, metrics };
}

function fieldMapping(mappings: Record<string, unknown>, path: string): Record<string, unknown> {
  let current: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties);
    const next = properties?.[segment];
    if (!next || typeof next !== "object" || Array.isArray(next)) {
      throw badRequest(`downsample mapping is missing field [${path}]`);
    }
    current = next as Record<string, unknown>;
  }
  return current;
}

interface TimedDocument extends DownsampleSourceDocument {
  timestamp: number;
  bucket: number;
}

function parseTimestamp(value: unknown): number | undefined {
  const timestamp = typeof value === "number" ? value : typeof value === "string" ? Date.parse(value) : Number.NaN;
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function timestampForOutput(value: unknown, bucket: number): unknown {
  return typeof value === "string" ? new Date(bucket).toISOString() : bucket;
}

export function downsampleTimeSeriesDocuments(
  documents: DownsampleSourceDocument[],
  mappings: Record<string, unknown>,
  timestampField: string,
  intervalMilliseconds: number,
  samplingMethod: DownsampleSamplingMethod,
  temporalityField?: string,
): { mappings: Record<string, unknown>; documents: DownsampledDocument[] } {
  const schema = mappingsAndMetrics(mappings, samplingMethod);
  const groups = new Map<string, TimedDocument[]>();
  for (const document of documents) {
    const timestamp = parseTimestamp(fieldValue(document.source, timestampField));
    if (timestamp === undefined) throw badRequest(`downsample source document [${document.id}] is missing a valid [${timestampField}] field`);
    const bucket = Math.floor(timestamp / intervalMilliseconds) * intervalMilliseconds;
    const dimensionValues = schema.dimensions.map((field) => fieldValue(document.source, field));
    const key = JSON.stringify([bucket, dimensionValues]);
    const group = groups.get(key) ?? [];
    group.push({ ...document, timestamp, bucket });
    groups.set(key, group);
  }

  const results: DownsampledDocument[] = [];
  for (const [key, records] of groups) {
    records.sort((left, right) => left.timestamp - right.timestamp || left.id.localeCompare(right.id));
    const first = records[0]!;
    const output: DocumentSource = {};
    for (const record of records) mergeLatest(output, record.source);
    setField(output, timestampField, timestampForOutput(fieldValue(first.source, timestampField), first.bucket));

    const rawDocumentCount = records.reduce((sum, record) => {
      const count = Number(record.source._doc_count ?? 1);
      return sum + (Number.isFinite(count) && count >= 0 ? count : 1);
    }, 0);
    output._doc_count = rawDocumentCount;

    const auxiliary = new Map<number, DocumentSource>();
    for (const metric of schema.metrics) {
      const observed = records.flatMap((record) => {
        const value = fieldValue(record.source, metric.field);
        return value === undefined || value === null ? [] : [{ record, value }];
      });
      if (observed.length === 0) {
        deleteField(output, metric.field);
        continue;
      }
      if (samplingMethod === "last_value") {
        setField(output, metric.field, observed.at(-1)!.value);
      } else if (metric.type === "gauge") {
        const aggregate = aggregateGauge(observed.map((entry) => entry.value));
        if (aggregate) setField(output, metric.field, aggregate);
        else deleteField(output, metric.field);
      } else if (metric.type === "counter" && fieldValue(observed[0]!.record.source, temporalityField ?? "") === "delta") {
        const numeric = observed.map((entry) => entry.value).filter((value): value is number => typeof value === "number" && Number.isFinite(value));
        if (numeric.length === 0) deleteField(output, metric.field);
        else setField(output, metric.field, numeric.reduce((sum, value) => sum + value, 0));
      } else if (metric.type === "counter") {
        const numeric = observed.map((entry) => ({
          ...entry,
          value: typeof entry.value === "number" ? entry.value : Number.NaN,
        })).filter((entry) => Number.isFinite(entry.value));
        if (numeric.length === 0) {
          deleteField(output, metric.field);
          continue;
        }
        setField(output, metric.field, numeric[0]!.value);
        for (let position = 1; position < numeric.length; position += 1) {
          const previous = numeric[position - 1]!;
          const current = numeric[position]!;
          if (current.value >= previous.value) continue;
          for (const event of [previous, current]) {
            const auxiliarySource = auxiliary.get(event.record.timestamp) ?? {};
            for (const dimension of schema.dimensions) {
              const dimensionValue = fieldValue(event.record.source, dimension);
              if (dimensionValue !== undefined) setField(auxiliarySource, dimension, dimensionValue);
            }
            setField(auxiliarySource, timestampField, timestampForOutput(fieldValue(event.record.source, timestampField), event.record.timestamp));
            setField(auxiliarySource, metric.field, event.value);
            auxiliarySource._doc_count = 0;
            auxiliary.set(event.record.timestamp, auxiliarySource);
          }
        }
      } else if (metric.type === "histogram") {
        const temporality = fieldValue(observed[0]!.record.source, temporalityField ?? "");
        if (temporality === "cumulative") {
          const cumulative = observed.map((entry) => ({
            ...entry,
            count: histogramCount(entry.value, metric.mappingType),
          })).filter((entry): entry is typeof entry & { count: number } => entry.count !== undefined);
          if (cumulative.length === 0) deleteField(output, metric.field);
          else {
            setField(output, metric.field, cumulative[0]!.value);
            for (let position = 1; position < cumulative.length; position += 1) {
              const previous = cumulative[position - 1]!;
              const current = cumulative[position]!;
              if (current.count >= previous.count) continue;
              for (const event of [previous, current]) {
                const auxiliarySource = auxiliary.get(event.record.timestamp) ?? {};
                for (const dimension of schema.dimensions) {
                  const dimensionValue = fieldValue(event.record.source, dimension);
                  if (dimensionValue !== undefined) setField(auxiliarySource, dimension, dimensionValue);
                }
                setField(auxiliarySource, timestampField, timestampForOutput(fieldValue(event.record.source, timestampField), event.record.timestamp));
                setField(auxiliarySource, metric.field, event.value);
                auxiliarySource._doc_count = 0;
                auxiliary.set(event.record.timestamp, auxiliarySource);
              }
            }
          }
        } else {
          setField(output, metric.field, mergeHistogramValues(observed.map((entry) => entry.value), metric.mappingType));
        }
      } else {
        setField(output, metric.field, observed.at(-1)!.value);
      }
    }

    const id = createHash("sha256").update(key).digest("hex");
    results.push({ id, source: output });
    for (const [timestamp, source] of auxiliary) {
      const auxiliaryId = createHash("sha256").update(`${key}\0${timestamp}\0${JSON.stringify(source)}`).digest("hex");
      results.push({ id: auxiliaryId, source });
    }
  }
  return { mappings: schema.mappings, documents: results };
}
