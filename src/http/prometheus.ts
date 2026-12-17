import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { performance } from "node:perf_hooks";
import { ApiError, badRequest } from "../core/errors.js";
import { ElasticsearchEngine } from "../core/engine.js";
import { evaluatePromQL, parsePromQL, parsePromQLDuration, PromQLExecutionError, PromQLSyntaxError, PromQLTimeoutError, type PromQLMatrixSeries, type PromQLPoint, type PromQLQueryRange, type PromQLValue, type PromQLVectorSample } from "../core/promql.js";
import {
  decodePrometheusLabelName,
  decodePrometheusRemoteWrite,
  encodePrometheusLabelName,
  parsePrometheusSelector,
  parsePrometheusTime,
  prometheusSelectorMatches,
  sanitizePrometheusDataStreamPart,
  type PrometheusMetricMetadata,
  type PrometheusHistogramValue,
  type PrometheusSelector,
  type PrometheusWriteRequest,
} from "../core/prometheus.js";
import type { IndexTemplateDefinition } from "../core/types.js";

const PROMETHEUS_TEMPLATE_NAME = ".prometheus-metrics";
const PROMETHEUS_DATASET_SUFFIX = ".prometheus";
const DEFAULT_PROMETHEUS_INDEX = "metrics-*";

interface PrometheusPrincipal {
  authenticationType: string;
}

interface PrometheusPoint {
  labels: Record<string, string>;
  timestamp: number;
  value: number;
  histogram?: PrometheusHistogramValue;
  resetHint?: number;
  metadata: PrometheusMetricMetadata;
}

interface PrometheusSource extends Record<string, unknown> {
  "@timestamp"?: unknown;
  labels?: Record<string, unknown>;
  metrics?: Record<string, unknown>;
  prometheus_metadata?: PrometheusMetricMetadata;
  prometheus_histogram_reset_hint?: unknown;
}

function sendJson(response: ServerResponse, statusCode: number, value: unknown): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(JSON.stringify(value));
}

function sendEmpty(response: ServerResponse, statusCode: number): void {
  response.statusCode = statusCode;
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end();
}

function sendPrometheusError(response: ServerResponse, statusCode: number, errorType: string, message: string): void {
  sendJson(response, statusCode, { status: "error", errorType, error: message });
}

function prometheusNumber(value: number): string {
  if (Number.isNaN(value)) return "NaN";
  if (value === Number.POSITIVE_INFINITY) return "+Inf";
  if (value === Number.NEGATIVE_INFINITY) return "-Inf";
  return String(value);
}

function oneParameter(parameters: URLSearchParams, name: string): string | undefined {
  const values = parameters.getAll(name);
  if (values.length > 1) throw badRequest(`Prometheus parameter [${name}] must be provided once`);
  return values[0];
}

function requiredParameter(parameters: URLSearchParams, name: string): string {
  const value = oneParameter(parameters, name);
  if (value === undefined || value.length === 0) throw badRequest(`Prometheus parameter [${name}] is required`);
  return value;
}

function requestTimeoutMilliseconds(value: string): number {
  let milliseconds: number;
  if (/^(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)) {
    milliseconds = Number(value) * 1_000;
  } else {
    try {
      milliseconds = parsePromQLDuration(value);
    } catch {
      throw badRequest(`invalid Prometheus [timeout] duration [${value}]`);
    }
  }
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) {
    throw badRequest(`Prometheus [timeout] must be positive`);
  }
  return milliseconds;
}

function clusterSettingDurationMilliseconds(value: unknown, settingName: string): number {
  if (value === -1 || value === "-1") return Number.POSITIVE_INFINITY;
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value === "string") {
    if (/^\d+(?:\.\d+)?$/.test(value)) {
      const milliseconds = Number(value);
      if (milliseconds > 0 && Number.isFinite(milliseconds)) return milliseconds;
    }
    try {
      const milliseconds = parsePromQLDuration(value);
      if (milliseconds > 0) return milliseconds;
    } catch {
      // Cluster setting validation rejects invalid values before they are stored.
    }
  }
  throw new Error(`invalid [${settingName}] setting [${String(value)}]`);
}

function prometheusQueryDeadline(engine: ElasticsearchEngine, parameters: URLSearchParams): () => void {
  const configuredTimeout = clusterSettingDurationMilliseconds(
    engine.getEffectiveClusterSetting("xpack.prometheus.query.timeout") ?? "2m",
    "xpack.prometheus.query.timeout",
  );
  const requestedValue = oneParameter(parameters, "timeout");
  const timeout = requestedValue === undefined
    ? configuredTimeout
    : Math.min(requestTimeoutMilliseconds(requestedValue), configuredTimeout);
  const deadline = Number.isFinite(timeout) ? performance.now() + timeout : Number.POSITIVE_INFINITY;
  return () => {
    if (performance.now() >= deadline) throw new PromQLTimeoutError();
  };
}

function stepMilliseconds(value: string): number {
  if (/^[+]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)) {
    const milliseconds = Number(value) * 1000;
    if (milliseconds > 0 && Number.isFinite(milliseconds)) return milliseconds;
  } else {
    try {
      const milliseconds = parsePromQLDuration(value);
      if (milliseconds > 0) return milliseconds;
    } catch {
      throw badRequest(`invalid Prometheus [step] duration [${value}]`);
    }
  }
  throw badRequest(`invalid Prometheus [step] duration [${value}]`);
}

function scalarResult(value: number, timestamp: number): [number, string] {
  return [timestamp / 1000, prometheusNumber(value)];
}

function vectorResult(samples: PromQLVectorSample[], limit: number): { resultType: "vector"; result: Array<{ metric: Record<string, string>; value: [number, string] }>; warnings?: string[] } {
  const sorted = samples.slice().sort((left, right) => seriesIdentity(left.labels).localeCompare(seriesIdentity(right.labels)));
  const limited = limit > 0 && sorted.length > limit ? sorted.slice(0, limit) : sorted;
  return {
    resultType: "vector",
    result: limited.map((sample) => ({ metric: sample.labels, value: scalarResult(sample.value, sample.timestamp) })),
    ...(limited.length < sorted.length ? { warnings: ["The response was truncated because it reached the requested limit."] } : {}),
  };
}

function matrixResult(series: PromQLMatrixSeries[], limit: number): { resultType: "matrix"; result: Array<{ metric: Record<string, string>; values: Array<[number, string]> }>; warnings?: string[] } {
  const sorted = series.slice().sort((left, right) => seriesIdentity(left.labels).localeCompare(seriesIdentity(right.labels)));
  const limited = limit > 0 && sorted.length > limit ? sorted.slice(0, limit) : sorted;
  return {
    resultType: "matrix",
    result: limited.map((item) => ({ metric: item.labels, values: item.samples.map((sample) => scalarResult(sample.value, sample.timestamp)) })),
    ...(limited.length < sorted.length ? { warnings: ["The response was truncated because it reached the requested limit."] } : {}),
  };
}

function queryInstantResult(value: PromQLValue, timestamp: number, limit: number): Record<string, unknown> {
  if (value.type === "scalar") return { resultType: "scalar", result: scalarResult(value.value, timestamp) };
  if (value.type === "string") return { resultType: "string", result: [timestamp / 1000, value.value] };
  if (value.type === "vector") return vectorResult(value.samples, limit);
  throw new PromQLExecutionError("instant queries cannot return a range vector result");
}

function sendPrometheusSuccess(response: ServerResponse, data: Record<string, unknown>, checkDeadline?: () => void): void {
  const { warnings, ...result } = data;
  const value = { status: "success", data: result, ...(warnings ? { warnings } : {}) };
  checkDeadline?.();
  const body = JSON.stringify(value);
  checkDeadline?.();
  response.statusCode = 200;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(body);
}

function queryRangeResult(
  points: PromQLPoint[],
  expression: unknown,
  start: number,
  end: number,
  step: number,
  limit: number,
  lookbackMs: number,
  checkDeadline?: () => void,
): Record<string, unknown> {
  const values = new Map<string, { labels: Record<string, string>; samples: PromQLPoint[] }>();
  const scalarSamples: PromQLPoint[] = [];
  let scalar = false;
  for (let timestamp = start, count = 0; timestamp <= end + step * 1e-9; timestamp = start + (++count) * step) {
    checkDeadline?.();
    const value = evaluatePromQL(expression, points, timestamp, lookbackMs, { start, end, stepMs: step }, checkDeadline);
    if (value.type === "scalar") {
      scalar = true;
      scalarSamples.push({ labels: {}, timestamp, value: value.value });
      continue;
    }
    if (value.type !== "vector") throw new PromQLExecutionError("range queries require a scalar or instant vector expression");
    for (const sample of value.samples) {
      checkDeadline?.();
      const key = seriesIdentity(sample.labels);
      const current = values.get(key) ?? { labels: sample.labels, samples: [] };
      current.samples.push({ ...sample, timestamp });
      values.set(key, current);
    }
    if (count >= 11_000) break;
  }
  checkDeadline?.();
  if (scalar) return matrixResult([{ labels: {}, samples: scalarSamples }], limit);
  const result = [...values.values()].sort((left, right) => seriesIdentity(left.labels).localeCompare(seriesIdentity(right.labels)));
  return matrixResult(result, limit);
}

function isPrometheusNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.statusCode === 404;
}

function prometheusTemplate(): IndexTemplateDefinition {
  return {
    index_patterns: ["metrics-*.prometheus-*", "exemplars-*.prometheus-*"],
    priority: 500,
    data_stream: {},
    template: {
      settings: { "index.mode": "time_series", "index.mapping.total_fields.limit": 10_000 },
      mappings: {
        dynamic: true,
        dynamic_templates: [
          {
            prometheus_histograms: {
              path_match: "metrics.*",
              match_mapping_type: "object",
              mapping: { type: "exponential_histogram", time_series_metric: "histogram" },
            },
          },
          {
            prometheus_counters: {
              path_match: ["metrics.*_sum", "metrics.*_count", "metrics.*_total", "metrics.*_bucket"],
              mapping: { type: "double", time_series_metric: "counter" },
            },
          },
          {
            prometheus_labels: {
              path_match: "labels.*",
              mapping: { type: "keyword", time_series_dimension: true },
            },
          },
          {
            prometheus_metrics: {
              path_match: "metrics.*",
              mapping: { type: "double", time_series_metric: "gauge" },
            },
          },
          {
            prometheus_exemplar_labels: {
              path_match: "exemplar_labels.*",
              mapping: { type: "keyword" },
            },
          },
        ],
        properties: {
          "@timestamp": { type: "date" },
          data_stream: {
            properties: {
              type: { type: "constant_keyword", value: "metrics" },
              dataset: { type: "constant_keyword" },
              namespace: { type: "constant_keyword" },
            },
          },
          labels: { type: "object", dynamic: true },
          metrics: { type: "object", dynamic: true },
          metric_name: { type: "keyword" },
          value: { type: "double" },
          prometheus_histogram_reset_hint: { type: "integer" },
          exemplar_labels: { type: "object", dynamic: true },
          prometheus_metadata: {
            properties: {
              type: { type: "keyword" },
              help: { type: "keyword", index: false },
              unit: { type: "keyword" },
            },
          },
        },
      },
    },
    _meta: { managed_by: "elasticsearch-typescript", version: 1 },
  };
}

async function ensurePrometheusTemplate(engine: ElasticsearchEngine): Promise<void> {
  const template = prometheusTemplate();
  try {
    const existing = engine.getIndexTemplates(PROMETHEUS_TEMPLATE_NAME)[0]?.index_template;
    if (!existing || JSON.stringify(existing) !== JSON.stringify(template)) {
      await engine.putIndexTemplate(PROMETHEUS_TEMPLATE_NAME, template);
    }
  } catch (error) {
    if (!isPrometheusNotFound(error)) throw error;
    await engine.putIndexTemplate(PROMETHEUS_TEMPLATE_NAME, template);
  }
}

function metricStreamName(dataset: string, namespace: string, exemplar = false): string {
  return `${exemplar ? "exemplars" : "metrics"}-${dataset}${PROMETHEUS_DATASET_SUFFIX}-${namespace}`;
}

async function ensurePrometheusStream(engine: ElasticsearchEngine, name: string): Promise<void> {
  if (engine.getDataStreams(name, { allowNoMatch: true }).length > 0) return;
  try {
    await engine.createDataStream(name);
  } catch (error) {
    if (engine.getDataStreams(name, { allowNoMatch: true }).length === 0) throw error;
  }
}

async function ensurePrometheusHistogramMappings(
  engine: ElasticsearchEngine,
  request: PrometheusWriteRequest,
  target: { dataset: string; namespace: string },
): Promise<void> {
  const fieldsByStream = new Map<string, Record<string, unknown>>();
  for (const series of request.timeseries) {
    const metricName = series.labels.__name__;
    if (!metricName || series.histograms.length === 0) continue;
    const dataset = sanitizePrometheusDataStreamPart(series.labels.data_stream_dataset ?? target.dataset, "generic");
    const namespace = sanitizePrometheusDataStreamPart(series.labels.data_stream_namespace ?? target.namespace, "default");
    const fields = fieldsByStream.get(metricStreamName(dataset, namespace)) ?? {};
    fields[metricName] = { type: "exponential_histogram", time_series_metric: "histogram" };
    fieldsByStream.set(metricStreamName(dataset, namespace), fields);
  }
  for (const [stream, properties] of fieldsByStream) {
    const pendingProperties: Record<string, unknown> = {};
    const indices = engine.listIndices(stream);
    for (const [metricName, definition] of Object.entries(properties)) {
      const mappedTypes = indices.map((index) => {
        const mappings = index.mappings as Record<string, unknown>;
        const rootProperties = mappings.properties && typeof mappings.properties === "object" ? mappings.properties as Record<string, unknown> : {};
        const metrics = rootProperties.metrics && typeof rootProperties.metrics === "object" ? rootProperties.metrics as Record<string, unknown> : {};
        const metricProperties = metrics.properties && typeof metrics.properties === "object" ? metrics.properties as Record<string, unknown> : {};
        const metric = metricProperties[metricName] && typeof metricProperties[metricName] === "object" ? metricProperties[metricName] as Record<string, unknown> : {};
        return typeof metric.type === "string" ? metric.type : undefined;
      });
      const conflict = mappedTypes.find((type) => type !== undefined && type !== "exponential_histogram");
      if (conflict) throw new ApiError(400, "mapper_parsing_exception", `cannot index a native histogram in [metrics.${metricName}] because the field is mapped as [${conflict}]`);
      if (mappedTypes.some((type) => type === undefined)) pendingProperties[metricName] = definition;
    }
    if (Object.keys(pendingProperties).length > 0) {
      await engine.putMapping(stream, { properties: { metrics: { properties: pendingProperties } } });
    }
  }
}

function normalizedMetricLabels(labels: Record<string, string>, omitRoutingLabels: boolean): Record<string, string> {
  return Object.fromEntries(Object.entries(labels)
    .filter(([name]) => !omitRoutingLabels || name !== "data_stream_dataset" && name !== "data_stream_namespace")
    .map(([name, value]) => [encodePrometheusLabelName(name), value] as [string, string])
    .sort(([left], [right]) => left.localeCompare(right)));
}

function sampleValue(value: number): number | string {
  if (Number.isNaN(value)) return "NaN";
  if (value === Number.POSITIVE_INFINITY) return "+Inf";
  if (value === Number.NEGATIVE_INFINITY) return "-Inf";
  return value;
}

function sampleDocumentId(stream: string, metricName: string, labels: Record<string, string>, timestamp: number): string {
  return createHash("sha256").update(JSON.stringify([stream, metricName, labels, timestamp])).digest("hex");
}

function sourceDocument(
  dataset: string,
  namespace: string,
  metricName: string,
  labels: Record<string, string>,
  timestamp: number,
  value: number | PrometheusHistogramValue,
  metadata: PrometheusMetricMetadata,
  resetHint?: number,
): Record<string, unknown> {
  return {
    "@timestamp": new Date(timestamp).toISOString(),
    data_stream: { type: "metrics", dataset: `${dataset}${PROMETHEUS_DATASET_SUFFIX}`, namespace },
    metrics: { [metricName]: value },
    labels,
    prometheus_metadata: metadata,
    ...(resetHint === undefined ? {} : { prometheus_histogram_reset_hint: resetHint }),
  };
}

function exemplarDocument(
  dataset: string,
  namespace: string,
  metricName: string,
  seriesLabels: Record<string, string>,
  exemplarLabels: Record<string, string>,
  timestamp: number,
  value: number,
): Record<string, unknown> {
  return {
    "@timestamp": new Date(timestamp).toISOString(),
    data_stream: { type: "metrics", dataset: `${dataset}${PROMETHEUS_DATASET_SUFFIX}`, namespace },
    labels: seriesLabels,
    metric_name: metricName,
    value,
    exemplar_labels: exemplarLabels,
  };
}

function requestTarget(parts: string[], method: string): { dataset: string; namespace: string } | undefined {
  if (method !== "POST") return undefined;
  if (parts[1] === "api" && parts[2] === "v1" && parts[3] === "write" && parts.length === 4) {
    return { dataset: "generic", namespace: "default" };
  }
  if (parts[1] !== "metrics" || parts.at(-3) !== "api" || parts.at(-2) !== "v1" || parts.at(-1) !== "write") return undefined;
  if (parts.length === 6) return { dataset: sanitizePrometheusDataStreamPart(parts[2], "generic"), namespace: "default" };
  if (parts.length === 7) {
    return {
      dataset: sanitizePrometheusDataStreamPart(parts[2], "generic"),
      namespace: sanitizePrometheusDataStreamPart(parts[3], "default"),
    };
  }
  return undefined;
}

function writableMetricStreamNames(request: PrometheusWriteRequest, target: { dataset: string; namespace: string }): string[] {
  const names = new Set<string>();
  for (const series of request.timeseries) {
    if (!series.labels.__name__ || !series.samples.some((sample) => Number.isFinite(sample.value)) && series.histograms.length === 0) continue;
    const dataset = sanitizePrometheusDataStreamPart(series.labels.data_stream_dataset ?? target.dataset, "generic");
    const namespace = sanitizePrometheusDataStreamPart(series.labels.data_stream_namespace ?? target.namespace, "default");
    names.add(metricStreamName(dataset, namespace));
  }
  return [...names];
}

function writableExemplarStreamNames(request: PrometheusWriteRequest, target: { dataset: string; namespace: string }): string[] {
  const names = new Set<string>();
  for (const series of request.timeseries) {
    if (!series.labels.__name__ || !series.exemplars.some((exemplar) => Number.isFinite(exemplar.value))) continue;
    const dataset = sanitizePrometheusDataStreamPart(series.labels.data_stream_dataset ?? target.dataset, "generic");
    const namespace = sanitizePrometheusDataStreamPart(series.labels.data_stream_namespace ?? target.namespace, "default");
    names.add(metricStreamName(dataset, namespace, true));
  }
  return [...names];
}

async function writePrometheusSamples(
  engine: ElasticsearchEngine,
  request: PrometheusWriteRequest,
  target: { dataset: string; namespace: string },
  allowedExemplarStreams: ReadonlySet<string>,
): Promise<{ samples: number; indexedSamples: number }> {
  const metricStreams = writableMetricStreamNames(request, target);
  const exemplarStreams = writableExemplarStreamNames(request, target).filter((name) => allowedExemplarStreams.has(name));
  if (metricStreams.length === 0 && exemplarStreams.length === 0) return { samples: 0, indexedSamples: 0 };
  await ensurePrometheusTemplate(engine);
  for (const streamName of metricStreams) await ensurePrometheusStream(engine, streamName);
  await ensurePrometheusHistogramMappings(engine, request, target);

  let samples = 0;
  let indexedSamples = 0;
  for (const series of request.timeseries) {
    const metricName = series.labels.__name__;
    if (!metricName) continue;
    const dataset = sanitizePrometheusDataStreamPart(series.labels.data_stream_dataset ?? target.dataset, "generic");
    const namespace = sanitizePrometheusDataStreamPart(series.labels.data_stream_namespace ?? target.namespace, "default");
    const labels = normalizedMetricLabels(series.labels, true);
    const streamName = metricStreamName(dataset, namespace);
    const metadata = metadataForMetric(request, metricName);
    for (const sample of series.samples) {
      if (!Number.isFinite(sample.value)) continue;
      samples += 1;
      const id = sampleDocumentId(streamName, metricName, labels, sample.timestamp);
      try {
        await engine.indexDocument(streamName, id, sourceDocument(dataset, namespace, metricName, labels, sample.timestamp, sample.value, metadata));
        indexedSamples += 1;
      } catch (error) {
        if (!(error instanceof ApiError) || error.statusCode !== 409) throw error;
      }
    }
    for (const sample of series.histograms) {
      samples += 1;
      const id = sampleDocumentId(streamName, metricName, labels, sample.timestamp);
      try {
        await engine.indexDocument(streamName, id, sourceDocument(dataset, namespace, metricName, labels, sample.timestamp, sample.value, metadata, sample.resetHint));
        indexedSamples += 1;
      } catch (error) {
        if (!(error instanceof ApiError) || error.statusCode !== 409) throw error;
      }
    }
    if (series.exemplars.length > 0) {
      const exemplarStream = metricStreamName(dataset, namespace, true);
      if (!allowedExemplarStreams.has(exemplarStream)) continue;
      try {
        await ensurePrometheusStream(engine, exemplarStream);
      } catch {
        continue;
      }
      for (const exemplar of series.exemplars) {
        if (!Number.isFinite(exemplar.value)) continue;
        const timestamp = exemplar.timestamp ?? Date.now();
        const exemplarLabels = normalizedMetricLabels(exemplar.labels, false);
        const id = sampleDocumentId(exemplarStream, metricName, labels, timestamp);
        try {
          await engine.indexDocument(exemplarStream, id, exemplarDocument(dataset, namespace, metricName, labels, exemplarLabels, timestamp, exemplar.value));
        } catch {
          continue;
        }
      }
    }
  }
  return { samples, indexedSamples };
}

function normalizedIndexSelector(index: string | undefined): string {
  return index || DEFAULT_PROMETHEUS_INDEX;
}

function sourceTimestamp(value: unknown): number | undefined {
  const timestamp = typeof value === "number" ? value : typeof value === "string" ? Date.parse(value) : Number.NaN;
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function sourceMetricLabels(source: PrometheusSource, metricName: string): Record<string, string> {
  const labels = Object.create(null) as Record<string, string>;
  labels.__name__ = metricName;
  for (const [name, value] of Object.entries(source.labels ?? {})) {
    if (value === null || value === undefined) continue;
    labels[decodePrometheusLabelName(name)] = typeof value === "string" ? value : String(value);
  }
  return labels;
}

function metadataForMetric(request: PrometheusWriteRequest, metricName: string): PrometheusMetricMetadata {
  const exact = request.metadata.get(metricName);
  if (exact) return exact;
  const family = [...request.metadata.entries()]
    .filter(([familyName]) => metricName === familyName || metricName.startsWith(`${familyName}_`))
    .sort(([left], [right]) => right.length - left.length)[0];
  return family?.[1] ?? { type: "unknown", help: "", unit: "" };
}

export function readPrometheusPoints(
  engine: ElasticsearchEngine,
  indexSelector: string,
  filter?: unknown,
  checkDeadline?: () => void,
): PrometheusPoint[] {
  checkDeadline?.();
  let indices;
  try {
    indices = engine.listIndices(indexSelector);
  } catch (error) {
    if (isPrometheusNotFound(error) && (indexSelector.includes("*") || indexSelector.includes("?"))) return [];
    throw error;
  }
  checkDeadline?.();
  const timeSeriesIndices = indices.filter((metadata) => metadata.settings["index.mode"] === "time_series").map((metadata) => metadata.name);
  if (timeSeriesIndices.length === 0) return [];

  const points: PrometheusPoint[] = [];
  let page = engine.search(timeSeriesIndices.join(","), {
    size: 10_000,
    scroll: "1m",
    _source: true,
    query: filter ?? { match_all: {} },
  });
  checkDeadline?.();
  const scrollId = page._scroll_id;
  try {
    while (true) {
      for (const hit of page.hits.hits) {
        checkDeadline?.();
        const source = hit._source as PrometheusSource | undefined;
        if (!source) continue;
        const timestamp = sourceTimestamp(source["@timestamp"]);
        if (timestamp === undefined) continue;
        for (const [metricName, rawValue] of Object.entries(source.metrics ?? {})) {
          checkDeadline?.();
          if (rawValue && typeof rawValue === "object" && !Array.isArray(rawValue)) {
            const histogram = rawValue as PrometheusHistogramValue;
            if (typeof histogram.scale !== "number" || !histogram.zero || !histogram.positive || !histogram.negative
              || !Array.isArray(histogram.positive.indices) || !Array.isArray(histogram.positive.counts)
              || !Array.isArray(histogram.negative.indices) || !Array.isArray(histogram.negative.counts)) continue;
            const metadata = source.prometheus_metadata;
            points.push({
              labels: sourceMetricLabels(source, metricName),
              timestamp,
              value: Number.NaN,
              histogram,
              ...(typeof source.prometheus_histogram_reset_hint === "number" ? { resetHint: source.prometheus_histogram_reset_hint } : {}),
              metadata: metadata && typeof metadata.type === "string"
                ? metadata
                : { type: "unknown", help: "", unit: "" },
            });
            continue;
          }
          if (typeof rawValue !== "number" && typeof rawValue !== "string") continue;
          const value = typeof rawValue === "number"
            ? rawValue
            : rawValue === "+Inf" ? Number.POSITIVE_INFINITY
              : rawValue === "-Inf" ? Number.NEGATIVE_INFINITY
                : rawValue === "NaN" ? Number.NaN
                  : Number(rawValue);
          if (Number.isNaN(value) && rawValue !== "NaN") continue;
          const metadata = source.prometheus_metadata;
          points.push({
            labels: sourceMetricLabels(source, metricName),
            timestamp,
            value,
            metadata: metadata && typeof metadata.type === "string"
              ? metadata
              : { type: "unknown", help: "", unit: "" },
          });
        }
      }
      if (!scrollId || page.hits.hits.length === 0) break;
      checkDeadline?.();
      page = engine.scroll(scrollId, "1m");
      checkDeadline?.();
    }
  } finally {
    if (scrollId) engine.clearScroll(scrollId);
  }
  checkDeadline?.();
  return points;
}

function parseReadParameters(
  request: IncomingMessage,
  method: string,
  url: URL,
  authenticated: boolean,
  maxRequestBytes: number,
): Promise<URLSearchParams> {
  return (async () => {
    const parameters = new URLSearchParams(url.searchParams.toString());
    if (method !== "POST") return parameters;
    const chunks: Buffer[] = [];
    let byteLength = 0;
    for await (const chunk of request) {
      const value = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      byteLength += value.length;
      if (byteLength > maxRequestBytes) throw new ApiError(413, "content_too_large_exception", `request body exceeds ${maxRequestBytes} bytes`);
      chunks.push(value);
    }
    if (byteLength === 0) return parameters;
    const contentType = request.headers["content-type"]?.split(";")[0]?.trim().toLowerCase();
    if (contentType !== "application/x-www-form-urlencoded") throw badRequest("Prometheus POST parameters require [application/x-www-form-urlencoded]");
    const isTls = "encrypted" in request.socket && request.socket.encrypted === true;
    if (!authenticated || !isTls) throw new ApiError(406, "not_acceptable_exception", "form-encoded Prometheus parameters require an authenticated TLS connection");
    const form = new URLSearchParams(Buffer.concat(chunks).toString("utf8"));
    for (const key of form.keys()) {
      if (parameters.has(key)) throw badRequest(`Prometheus parameter [${key}] cannot be sent in both the query string and form body`);
    }
    for (const [key, value] of form) parameters.append(key, value);
    return parameters;
  })();
}

function limitParameter(parameters: URLSearchParams, name = "limit"): number {
  const raw = parameters.get(name);
  if (raw === null) return 0;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`Prometheus [${name}] must be a non-negative integer`);
  return value;
}

function timeWindow(engine: ElasticsearchEngine, parameters: URLSearchParams): { start: number; end: number } {
  const end = parsePrometheusTime(parameters.get("end") ?? undefined, Date.now());
  const start = parsePrometheusTime(parameters.get("start") ?? undefined, end - 24 * 60 * 60 * 1000);
  if (start > end) throw badRequest("Prometheus [start] must not be after [end]");
  const maxRange = clusterSettingDurationMilliseconds(
    engine.getEffectiveClusterSetting("esql.query.metrics_info_max_time_range") ?? "1d",
    "esql.query.metrics_info_max_time_range",
  );
  return Number.isFinite(maxRange) && end - start > maxRange
    ? { start: end - maxRange, end }
    : { start, end };
}

function selectorsFromParameters(parameters: URLSearchParams, required: boolean): PrometheusSelector[] {
  const expressions = parameters.getAll("match[]");
  if (required && expressions.length === 0) throw badRequest("Prometheus parameter [match[]] is required");
  return expressions.map(parsePrometheusSelector);
}

function filterPoints(
  points: PrometheusPoint[],
  selectors: PrometheusSelector[],
  window: { start: number; end: number },
): PrometheusPoint[] {
  return points.filter((point) => point.timestamp >= window.start && point.timestamp <= window.end
    && (selectors.length === 0 || selectors.some((selector) => prometheusSelectorMatches(point.labels, selector))));
}

function limitResponse<T>(values: T[], limit: number): { data: T[]; warnings?: string[] } {
  if (limit > 0 && values.length > limit) {
    return { data: values.slice(0, limit), warnings: ["The response was truncated because it reached the requested limit."] };
  }
  return { data: values };
}

function seriesIdentity(labels: Record<string, string>): string {
  return JSON.stringify(Object.fromEntries(Object.entries(labels).sort(([left], [right]) => left.localeCompare(right))));
}

async function dispatchPrometheusReadRequest(
  engine: ElasticsearchEngine,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  index: string | undefined,
  operationParts: string[],
  principal: PrometheusPrincipal | undefined,
  maxRequestBytes: number,
): Promise<boolean> {
  const [operation, name, tail] = operationParts;
  if (operation === "status" && name === "buildinfo" && operationParts.length === 2 && method === "GET") {
    sendJson(response, 200, {
      status: "success",
      data: {
        application: "Elasticsearch",
        version: "9.6.0",
        revision: "typescript-source",
        buildDate: new Date(0).toISOString(),
      },
    });
    return true;
  }

  if ((operation === "query" || operation === "query_range") && operationParts.length === 1 && (method === "GET" || method === "POST")) {
    const parameters = await parseReadParameters(request, method, url, principal !== undefined, maxRequestBytes);
    for (const unsupportedParameter of ["lookback_delta", "stats"]) {
      if (parameters.has(unsupportedParameter)) throw badRequest(`Prometheus parameter [${unsupportedParameter}] is not supported`);
    }
    const maxOrOperands = Number(engine.getEffectiveClusterSetting("esql.query.max_branch_count_per_merge") ?? 8);
    const expression = parsePromQL(requiredParameter(parameters, "query"), undefined, maxOrOperands);
    const limit = limitParameter(parameters);
    const checkDeadline = prometheusQueryDeadline(engine, parameters);
    checkDeadline();
    const lookbackMs = 5 * 60_000;
    const points = readPrometheusPoints(engine, normalizedIndexSelector(index), undefined, checkDeadline);
    if (operation === "query") {
      const timestamp = parsePrometheusTime(oneParameter(parameters, "time"), Date.now());
      const value = evaluatePromQL(expression, points, timestamp, lookbackMs, undefined, checkDeadline);
      const result = queryInstantResult(value, timestamp, limit);
      checkDeadline();
      sendPrometheusSuccess(response, result, checkDeadline);
    } else {
      const start = parsePrometheusTime(requiredParameter(parameters, "start"), Date.now());
      const end = parsePrometheusTime(requiredParameter(parameters, "end"), Date.now());
      const step = stepMilliseconds(requiredParameter(parameters, "step"));
      if (start > end) throw badRequest("Prometheus [start] must not be after [end]");
      if ((end - start) / step > 11_000) throw badRequest("Prometheus range query exceeds the maximum of 11000 steps");
      const result = queryRangeResult(points, expression, start, end, step, limit, lookbackMs, checkDeadline);
      checkDeadline();
      sendPrometheusSuccess(response, result, checkDeadline);
    }
    return true;
  }

  if ((operation === "labels" && operationParts.length === 1 || operation === "series" && operationParts.length === 1)
    && (method === "GET" || method === "POST")) {
    const parameters = await parseReadParameters(request, method, url, principal !== undefined, maxRequestBytes);
    const limit = limitParameter(parameters);
    const selectors = selectorsFromParameters(parameters, operation === "series");
    const window = timeWindow(engine, parameters);
    const points = filterPoints(readPrometheusPoints(engine, normalizedIndexSelector(index)), selectors, window);
    if (operation === "labels") {
      const labels = [...new Set(points.flatMap((point) => Object.keys(point.labels)))].sort();
      const result = limitResponse(labels, limit);
      sendJson(response, 200, { status: "success", ...result });
    } else {
      const series = new Map<string, Record<string, string>>();
      for (const point of points) series.set(seriesIdentity(point.labels), point.labels);
      const values = [...series.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([, labels]) => labels);
      const result = limitResponse(values, limit);
      sendJson(response, 200, { status: "success", ...result });
    }
    return true;
  }

  if (operation === "label" && name && tail === "values" && operationParts.length === 3 && method === "GET") {
    const parameters = new URLSearchParams(url.searchParams.toString());
    const limit = limitParameter(parameters);
    const selectors = selectorsFromParameters(parameters, false);
    const window = timeWindow(engine, parameters);
    const labelName = decodePrometheusLabelName(name);
    const values = [...new Set(filterPoints(readPrometheusPoints(engine, normalizedIndexSelector(index)), selectors, window)
      .map((point) => point.labels[labelName])
      .filter((value): value is string => value !== undefined))].sort();
    const result = limitResponse(values, limit);
    sendJson(response, 200, { status: "success", ...result });
    return true;
  }

  if (operation === "metadata" && operationParts.length === 1 && method === "GET") {
    const parameters = new URLSearchParams(url.searchParams.toString());
    const metric = parameters.get("metric");
    const limit = limitParameter(parameters);
    const limitPerMetric = limitParameter(parameters, "limit_per_metric");
    const window = { start: Date.now() - 24 * 60 * 60 * 1000, end: Date.now() };
    const metrics = new Map<string, PrometheusMetricMetadata[]>();
    for (const point of filterPoints(readPrometheusPoints(engine, normalizedIndexSelector(index)), [], window)) {
      const metricName = point.labels.__name__;
      if (!metricName || metric !== null && metricName !== metric) continue;
      const entries = metrics.get(metricName) ?? [];
      const metadata = { ...point.metadata, help: "" };
      if (!entries.some((entry) => JSON.stringify(entry) === JSON.stringify(metadata))) entries.push(metadata);
      metrics.set(metricName, entries);
    }
    const sortedMetrics = [...metrics.entries()].sort(([left], [right]) => left.localeCompare(right));
    const truncated = (limit > 0 && sortedMetrics.length > limit)
      || (limitPerMetric > 0 && sortedMetrics.some(([, entries]) => entries.length > limitPerMetric));
    const responseData = Object.fromEntries((limit > 0 ? sortedMetrics.slice(0, limit) : sortedMetrics)
      .map(([metricName, entries]) => [metricName, limitPerMetric > 0 ? entries.slice(0, limitPerMetric) : entries]));
    sendJson(response, 200, {
      status: "success",
      data: responseData,
      ...(truncated ? { warnings: ["The response was truncated because it reached the requested limit."] } : {}),
    });
    return true;
  }

  return false;
}

export async function dispatchPrometheusRequest(
  engine: ElasticsearchEngine,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  principal: PrometheusPrincipal | undefined,
  securityEnabled: boolean,
  maxRequestBytes: number,
  authorizeIndex: (index: string, privilege: string) => void,
): Promise<boolean> {
  if (parts[0] !== "_prometheus") return false;
  const target = requestTarget(parts, method);
  if (target) {
    const rawBody: Buffer[] = [];
    let bodyLength = 0;
    for await (const chunk of request) {
      const value = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      bodyLength += value.length;
      if (bodyLength > maxRequestBytes) throw new ApiError(413, "content_too_large_exception", `request body exceeds ${maxRequestBytes} bytes`);
      rawBody.push(value);
    }
    const decoded = decodePrometheusRemoteWrite(
      Buffer.concat(rawBody),
      request.headers["content-type"],
      request.headers["content-encoding"],
      maxRequestBytes,
    );
    const metricStreams = writableMetricStreamNames(decoded, target);
    const exemplarStreams = writableExemplarStreamNames(decoded, target);
    const allowedExemplarStreams = new Set<string>();
    if (securityEnabled && principal && principal.authenticationType !== "internal") {
      for (const stream of metricStreams) {
        authorizeIndex(stream, "create_doc");
        authorizeIndex(stream, "auto_configure");
      }
      for (const stream of exemplarStreams) {
        try {
          authorizeIndex(stream, "create_doc");
          authorizeIndex(stream, "auto_configure");
          allowedExemplarStreams.add(stream);
        } catch (error) {
          if (!(error instanceof ApiError) || error.statusCode !== 403) throw error;
        }
      }
    } else {
      for (const stream of exemplarStreams) allowedExemplarStreams.add(stream);
    }
    const result = await writePrometheusSamples(engine, decoded, target, allowedExemplarStreams);
    sendEmpty(response, result.samples > 0 && result.indexedSamples === 0 ? 204 : 200);
    return true;
  }

  const apiOffset = parts[1] === "api" ? 1 : 2;
  if (parts[apiOffset] !== "api" || parts[apiOffset + 1] !== "v1") return false;
  const index = apiOffset === 1 ? undefined : parts[1];
  const operationParts = parts.slice(apiOffset + 2);
  try {
    if (operationParts.length > 0 && operationParts[0] !== "status") {
      const selector = normalizedIndexSelector(index);
      if (securityEnabled && principal && principal.authenticationType !== "internal") authorizeIndex(selector, "read");
    }
    return await dispatchPrometheusReadRequest(engine, request, response, method, url, index, operationParts, principal, maxRequestBytes);
  } catch (error) {
    const statusCode = error instanceof PromQLTimeoutError ? 503 : error instanceof ApiError ? error.statusCode : error instanceof PromQLExecutionError ? 422 : error instanceof PromQLSyntaxError ? 400 : 500;
    const errorType = error instanceof PromQLTimeoutError ? "timeout" : error instanceof PromQLExecutionError ? "execution" : error instanceof PromQLSyntaxError || error instanceof ApiError && statusCode < 500 ? "bad_data" : "internal";
    const message = error instanceof Error ? error.message : String(error);
    sendPrometheusError(response, statusCode, errorType, message);
    return true;
  }
}
