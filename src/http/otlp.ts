import { createHash } from "node:crypto";
import { gunzipSync } from "node:zlib";
import type { IncomingMessage, ServerResponse } from "node:http";
import { ApiError, badRequest } from "../core/errors.js";
import { ElasticsearchEngine } from "../core/engine.js";
import { decodeOtlpMetricsRequest, type OtlpAttributeValue, type OtlpExemplar, type OtlpMetricPoint } from "../core/otlp-metrics.js";
import {
  decodeOtlpLogsRequest,
  decodeOtlpTracesRequest,
  type OtlpLogRecord,
  type OtlpLogValue,
  type OtlpSpan,
  type OtlpSpanEvent,
} from "../core/otlp-logs-traces.js";
import type { IndexTemplateDefinition } from "../core/types.js";

const OTLP_TEMPLATE_NAME = ".otel-metrics";
const OTLP_LOGS_TEMPLATE_NAME = ".otel-logs";
const OTLP_TRACES_TEMPLATE_NAME = ".otel-traces";
const MAX_DATA_STREAM_PART_LENGTH = 96;

interface OtlpPrincipal {
  authenticationType: string;
}

interface OtlpTarget {
  dataset: string;
  namespace: string;
  metricStream: string;
  exemplarStream: string;
}

interface OtlpWriteSummary {
  rejectedDataPoints: number;
  warnings: string[];
}

interface OtlpRecordTarget {
  dataset: string;
  namespace: string;
  stream: string;
}

interface OtlpSignalWriteSummary {
  rejectedRecords: number;
  warnings: string[];
}

function sendProtobuf(response: ServerResponse, statusCode: number, body: Buffer): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/x-protobuf");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(body);
}

function encodeVarint(value: number | bigint): Buffer {
  let remaining = BigInt(value);
  if (remaining < 0n) remaining = BigInt.asUintN(64, remaining);
  const bytes: number[] = [];
  while (remaining > 0x7fn) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeLengthDelimited(fieldNumber: number, value: Buffer): Buffer {
  return Buffer.concat([encodeVarint((fieldNumber << 3) | 2), encodeVarint(value.length), value]);
}

function encodePartialSuccess(rejectedDataPoints: number, message: string): Buffer {
  const fields: Buffer[] = [];
  if (rejectedDataPoints > 0) fields.push(encodeVarint(8), encodeVarint(rejectedDataPoints));
  if (message) fields.push(encodeLengthDelimited(2, Buffer.from(message, "utf8")));
  return encodeLengthDelimited(1, Buffer.concat(fields));
}

function encodeOtlpError(message: string): Buffer {
  return encodeLengthDelimited(2, Buffer.from(message, "utf8"));
}

function normalizePart(value: unknown, fallback: string): string {
  if (value === null || value === undefined) return fallback;
  const text = typeof value === "string" ? value : typeof value === "object" ? JSON.stringify(value) : String(value);
  const normalized = text.toLowerCase()
    .replace(/[^a-z0-9._-]/g, "_")
    .replace(/^[._-]+/, "")
    .replace(/[._-]+$/, "")
    .slice(0, MAX_DATA_STREAM_PART_LENGTH);
  return normalized || fallback;
}

function targetForPoint(point: OtlpMetricPoint): OtlpTarget {
  const selectAttribute = (key: string): OtlpAttributeValue | undefined =>
    point.attributes[key] ?? point.scope.attributes[key] ?? point.resourceAttributes[key];
  const receiver = /(?:^|\/)receiver\/([^/]+)/.exec(point.scope.name)?.[1];
  const dataset = normalizePart(selectAttribute("data_stream.dataset") ?? receiver, "generic");
  const namespace = normalizePart(selectAttribute("data_stream.namespace"), "default");
  const metricStream = "metrics-" + dataset + ".otel-" + namespace;
  return {
    dataset,
    namespace,
    metricStream,
    exemplarStream: "exemplars-" + dataset + ".otel-" + namespace,
  };
}

function pathParts(path: string): string[] {
  return path.split(".").filter((part) => part.length > 0);
}

function nestedValue(path: string, value: unknown): Record<string, unknown> {
  const parts = pathParts(path);
  if (parts.length === 0) return {};
  const root: Record<string, unknown> = {};
  let current = root;
  for (const part of parts.slice(0, -1)) {
    const nested: Record<string, unknown> = {};
    current[part] = nested;
    current = nested;
  }
  current[parts.at(-1)!] = value;
  return root;
}

function mergeRecords(target: Record<string, unknown>, source: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(source)) {
    const existing = target[key];
    if (existing && typeof existing === "object" && !Array.isArray(existing) && value && typeof value === "object" && !Array.isArray(value)) {
      mergeRecords(existing as Record<string, unknown>, value as Record<string, unknown>);
    } else {
      target[key] = value;
    }
  }
}

function normalizedAttributes(attributes: Record<string, OtlpAttributeValue>): Record<string, unknown> {
  const orderedValue = (value: OtlpAttributeValue): OtlpAttributeValue => {
    if (Array.isArray(value)) return value.map(orderedValue);
    if (value && typeof value === "object") {
      return Object.fromEntries(Object.entries(value)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, nested]) => [key, orderedValue(nested)]));
    }
    return value;
  };
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(attributes)) {
    const normalized = orderedValue(value);
    result[key] = normalized !== null && typeof normalized === "object" ? JSON.stringify(normalized) : normalized;
  }
  return result;
}

function isoTimestamp(timestampNanos: bigint): string | undefined {
  if (timestampNanos <= 0n) return undefined;
  const seconds = timestampNanos / 1_000_000_000n;
  const nanoseconds = timestampNanos % 1_000_000_000n;
  const milliseconds = Number(seconds * 1_000n);
  if (!Number.isSafeInteger(milliseconds) || Math.abs(milliseconds) > 8.64e15) return undefined;
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) return undefined;
  const prefix = date.toISOString().slice(0, 19);
  return prefix + "." + nanoseconds.toString().padStart(9, "0") + "Z";
}

function metricPayload(point: OtlpMetricPoint, histogramFieldType: "histogram" | "exponential_histogram"): unknown {
  if (point.kind === "number") return point.value;
  const values = point.values ?? {};
  if (point.kind === "histogram") {
    const bounds = Array.isArray(values.explicit_bounds) ? values.explicit_bounds.map(Number) : [];
    const bucketCounts = Array.isArray(values.bucket_counts) ? values.bucket_counts.map(Number) : [];
    if (bucketCounts.length === 0) {
      const count = typeof values.count === "number" ? values.count : 0;
      const sum = typeof values.sum === "number" ? values.sum : 0;
      const emptyDistribution = count > 0 ? { values: [sum / count], counts: [count] } : { values: [], counts: [] };
      return histogramFieldType === "histogram" ? emptyDistribution : { ...emptyDistribution, sum };
    }
    const min = typeof values.min === "number" ? values.min : undefined;
    const max = typeof values.max === "number" ? values.max : undefined;
    const bucketValues = bucketCounts.map((_, index) => {
      const lower = index === 0 ? min : bounds[index - 1];
      const upper = index === bounds.length ? max : bounds[index];
      if (lower !== undefined && upper !== undefined) return lower + (upper - lower) / 2;
      return upper ?? lower ?? 0;
    });
    const distribution = {
      values: bucketValues,
      counts: bucketCounts,
    };
    return histogramFieldType === "histogram"
      ? distribution
      : { ...distribution, ...(values.sum === undefined ? {} : { sum: values.sum }), ...(min === undefined ? {} : { min }), ...(max === undefined ? {} : { max }) };
  }
  if (point.kind === "exponential_histogram") {
    const bucketRange = (value: unknown): { indices: number[]; counts: number[] } => {
      const source = value && typeof value === "object" ? value as Record<string, unknown> : {};
      const offset = typeof source.offset === "number" ? source.offset : 0;
      const counts = Array.isArray(source.bucket_counts) ? source.bucket_counts.map(Number) : [];
      return { indices: counts.map((_, index) => offset + index), counts };
    };
    const positive = bucketRange(values.positive);
    const negative = bucketRange(values.negative);
    return {
      scale: values.scale ?? 0,
      zero: { threshold: values.zero_threshold ?? 0, count: values.zero_count ?? 0 },
      positive,
      negative,
      ...(values.sum === undefined ? {} : { sum: values.sum }),
      ...(values.min === undefined ? {} : { min: values.min }),
      ...(values.max === undefined ? {} : { max: values.max }),
    };
  }
  return values;
}

function dimensionIdentity(point: OtlpMetricPoint): string {
  const normalizeOrder = (value: unknown): unknown => {
    if (Array.isArray(value)) return value.map(normalizeOrder);
    if (value && typeof value === "object") {
      return Object.fromEntries(Object.entries(value as Record<string, unknown>)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, nested]) => [key, normalizeOrder(nested)]));
    }
    return value;
  };
  const normalized = normalizeOrder({
    attributes: normalizedAttributes(point.attributes),
    resource: normalizedAttributes(point.resourceAttributes),
    scope: normalizedAttributes(point.scope.attributes),
    temporality: point.temporality,
  });
  return JSON.stringify(normalized);
}

function documentId(kind: string, stream: string, point: OtlpMetricPoint, timestampNanos: bigint): string {
  return createHash("sha256")
    .update(JSON.stringify([kind, stream, point.name, dimensionIdentity(point), timestampNanos.toString()]))
    .digest("hex");
}

function metricDocument(target: OtlpTarget, point: OtlpMetricPoint, timestamp: string, histogramFieldType: "histogram" | "exponential_histogram"): Record<string, unknown> {
  const metrics: Record<string, unknown> = {};
  mergeRecords(metrics, nestedValue(point.name, metricPayload(point, histogramFieldType)));
  return {
    "@timestamp": timestamp,
    data_stream: { type: "metrics", dataset: target.dataset + ".otel", namespace: target.namespace },
    attributes: normalizedAttributes(point.attributes),
    resource: { attributes: normalizedAttributes(point.resourceAttributes) },
    scope: {
      name: point.scope.name,
      version: point.scope.version,
      attributes: normalizedAttributes(point.scope.attributes),
    },
    metrics,
    ...(point.temporality ? { temporality: point.temporality } : {}),
    ...(point.description ? { metric_description: point.description } : {}),
    ...(point.unit ? { unit: point.unit } : {}),
  };
}

function exemplarDocument(
  target: OtlpTarget,
  point: OtlpMetricPoint,
  exemplar: OtlpExemplar,
  timestamp: string,
): Record<string, unknown> {
  return {
    "@timestamp": timestamp,
    data_stream: { type: "metrics", dataset: target.dataset + ".otel", namespace: target.namespace },
    attributes: normalizedAttributes(point.attributes),
    resource: { attributes: normalizedAttributes(point.resourceAttributes) },
    scope: {
      name: point.scope.name,
      version: point.scope.version,
      attributes: normalizedAttributes(point.scope.attributes),
    },
    ...(point.temporality ? { temporality: point.temporality } : {}),
    metric_name: point.name,
    value: exemplar.value,
    ...(exemplar.traceId ? { trace_id: exemplar.traceId, "trace.id": exemplar.traceId } : {}),
    ...(exemplar.spanId ? { span_id: exemplar.spanId, "span.id": exemplar.spanId } : {}),
    filtered_attributes: normalizedAttributes(exemplar.filteredAttributes),
  };
}

function metricFieldMapping(point: OtlpMetricPoint, histogramFieldType: "histogram" | "exponential_histogram"): Record<string, unknown> {
  if (point.kind === "number") {
    return { type: "double", time_series_metric: point.metricType };
  }
  if (point.kind === "histogram" || point.kind === "exponential_histogram") {
    return { type: histogramFieldType, time_series_metric: "histogram" };
  }
  return { type: "object", dynamic: true };
}

function metricProperties(points: OtlpMetricPoint[], histogramFieldType: "histogram" | "exponential_histogram"): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  const seen = new Map<string, OtlpMetricPoint>();
  for (const point of points) {
    const prior = seen.get(point.name);
    if (!prior || (prior.kind === "number" && point.kind === "number" && prior.metricType !== point.metricType)) {
      seen.set(point.name, point);
    }
  }
  for (const point of seen.values()) mergeRecords(properties, nestedValue(point.name, metricFieldMapping(point, histogramFieldType)));
  return properties;
}

function otlpTemplate(): IndexTemplateDefinition {
  return {
    index_patterns: ["metrics-*.otel-*", "exemplars-*.otel-*"],
    priority: 500,
    data_stream: {},
    template: {
      settings: { "index.mode": "time_series", "index.mapping.total_fields.limit": 10_000 },
      mappings: {
        dynamic: true,
        dynamic_templates: [
          {
            otlp_string_dimensions: {
              path_match: ["attributes.*", "resource.attributes.*", "scope.attributes.*"],
              match_mapping_type: "string",
              mapping: { type: "keyword", time_series_dimension: true },
            },
          },
          {
            otlp_long_dimensions: {
              path_match: ["attributes.*", "resource.attributes.*", "scope.attributes.*"],
              match_mapping_type: "long",
              mapping: { type: "long", time_series_dimension: true },
            },
          },
          {
            otlp_double_dimensions: {
              path_match: ["attributes.*", "resource.attributes.*", "scope.attributes.*"],
              match_mapping_type: "double",
              mapping: { type: "double", time_series_dimension: true },
            },
          },
          {
            otlp_boolean_dimensions: {
              path_match: ["attributes.*", "resource.attributes.*", "scope.attributes.*"],
              match_mapping_type: "boolean",
              mapping: { type: "boolean", time_series_dimension: true },
            },
          },
          {
            otlp_long_metric_values: {
              path_match: "metrics.*",
              match_mapping_type: "long",
              mapping: { type: "double", time_series_metric: "gauge" },
            },
          },
          {
            otlp_double_metric_values: {
              path_match: "metrics.*",
              match_mapping_type: "double",
              mapping: { type: "double", time_series_metric: "gauge" },
            },
          },
          {
            otlp_exemplar_filtered_attributes: {
              path_match: "filtered_attributes.*",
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
          attributes: { type: "object", dynamic: true },
          resource: { properties: { attributes: { type: "object", dynamic: true } } },
          scope: {
            properties: {
              name: { type: "keyword" },
              version: { type: "keyword" },
              attributes: { type: "object", dynamic: true },
            },
          },
          metrics: { type: "object", dynamic: true },
          temporality: { type: "keyword", time_series_dimension: true },
          metric_description: { type: "keyword", index: false },
          unit: { type: "keyword" },
          metric_name: { type: "keyword", time_series_dimension: true },
          value: { type: "double" },
          trace_id: { type: "keyword" },
          span_id: { type: "keyword" },
          "trace.id": { type: "keyword" },
          "span.id": { type: "keyword" },
          filtered_attributes: { type: "object", dynamic: true },
        },
      },
    },
    _meta: { managed_by: "elasticsearch-typescript", version: 1 },
  };
}

function isNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.statusCode === 404;
}

async function ensureOtlpTemplate(engine: ElasticsearchEngine): Promise<void> {
  try {
    engine.getIndexTemplates(OTLP_TEMPLATE_NAME);
  } catch (error) {
    if (!isNotFound(error)) throw error;
    await engine.putIndexTemplate(OTLP_TEMPLATE_NAME, otlpTemplate());
  }
}

async function ensureOtlpStream(engine: ElasticsearchEngine, name: string): Promise<void> {
  if (engine.getDataStreams(name, { allowNoMatch: true }).length > 0) return;
  try {
    await engine.createDataStream(name);
  } catch (error) {
    if (engine.getDataStreams(name, { allowNoMatch: true }).length === 0) throw error;
  }
}

function otlpSignalTemplate(type: "logs" | "traces"): IndexTemplateDefinition {
  const identifiers = type === "logs"
    ? ["trace_id", "span_id", "trace.id", "span.id"]
    : ["trace_id", "span_id", "parent_span_id", "trace.id", "span.id", "parent.id"];
  const properties: Record<string, unknown> = {
    "@timestamp": { type: "date_nanos" },
    data_stream: {
      properties: {
        type: { type: "constant_keyword", value: type },
        dataset: { type: "constant_keyword" },
        namespace: { type: "constant_keyword" },
      },
    },
    resource: {
      properties: {
        attributes: { type: "object", dynamic: true },
        dropped_attributes_count: { type: "integer" },
        schema_url: { type: "keyword", index: false },
      },
    },
    scope: {
      properties: {
        name: { type: "keyword" },
        version: { type: "keyword" },
        attributes: { type: "object", dynamic: true },
        dropped_attributes_count: { type: "integer" },
        schema_url: { type: "keyword", index: false },
      },
    },
    attributes: { type: "object", dynamic: true },
    dropped_attributes_count: { type: "integer" },
  };
  for (const identifier of identifiers) properties[identifier] = { type: "keyword" };
  if (type === "logs") {
    Object.assign(properties, {
      observed_timestamp: { type: "date_nanos" },
      time_unix_nano: { type: "keyword" },
      observed_time_unix_nano: { type: "keyword" },
      severity_number: { type: "integer" },
      severity_text: { type: "keyword" },
      "log.level": { type: "keyword" },
      message: { type: "match_only_text" },
      event_name: { type: "keyword" },
      flags: { type: "long" },
    });
  } else {
    Object.assign(properties, {
      trace_state: { type: "keyword", index: false },
      name: { type: "keyword" },
      type: { type: "keyword" },
      kind: { type: "integer" },
      span_kind: { type: "keyword" },
      start_time: { type: "date_nanos" },
      end_time: { type: "date_nanos" },
      start_time_unix_nano: { type: "keyword" },
      end_time_unix_nano: { type: "keyword" },
      duration_nanos: { type: "keyword" },
      flags: { type: "long" },
      dropped_events_count: { type: "integer" },
      dropped_links_count: { type: "integer" },
      status: { properties: { code: { type: "integer" }, message: { type: "keyword", index: false } } },
      links: {
        type: "object",
        dynamic: true,
        properties: {
          trace_id: { type: "keyword" },
          span_id: { type: "keyword" },
          trace_state: { type: "keyword", index: false },
          attributes: { type: "object", dynamic: true },
          dropped_attributes_count: { type: "integer" },
          flags: { type: "long" },
        },
      },
    });
  }
  return {
    index_patterns: [type + "-*.otel-*"],
    priority: 500,
    data_stream: {},
    template: { mappings: { dynamic: true, properties } },
    _meta: { managed_by: "elasticsearch-typescript", version: 1 },
  };
}

async function ensureOtlpSignalTemplate(engine: ElasticsearchEngine, type: "logs" | "traces"): Promise<void> {
  const name = type === "logs" ? OTLP_LOGS_TEMPLATE_NAME : OTLP_TRACES_TEMPLATE_NAME;
  try {
    engine.getIndexTemplates(name);
  } catch (error) {
    if (!isNotFound(error)) throw error;
    await engine.putIndexTemplate(name, otlpSignalTemplate(type));
  }
}

function targetForOtlpRecord(
  type: "logs" | "traces",
  attributes: Record<string, OtlpLogValue>,
  scopeAttributes: Record<string, OtlpLogValue>,
  resourceAttributes: Record<string, OtlpLogValue>,
  scopeName: string,
): OtlpRecordTarget {
  const selectAttribute = (key: string): OtlpLogValue | undefined =>
    attributes[key] ?? scopeAttributes[key] ?? resourceAttributes[key];
  const receiver = /(?:^|\/)receiver\/([^/]+)/.exec(scopeName)?.[1];
  const dataset = normalizePart(selectAttribute("data_stream.dataset") ?? receiver, "generic");
  const namespace = normalizePart(selectAttribute("data_stream.namespace"), "default");
  return { dataset, namespace, stream: type + "-" + dataset + ".otel-" + namespace };
}

function emptySignalSummary(): OtlpSignalWriteSummary {
  return { rejectedRecords: 0, warnings: [] };
}

function addSignalWarning(summary: OtlpSignalWriteSummary, message: string): void {
  if (!summary.warnings.includes(message)) summary.warnings.push(message);
}

function validOtlpId(value: string | undefined, length: number): value is string {
  return value !== undefined && value.length === length && /^[0-9a-f]+$/i.test(value) && !/^0+$/.test(value);
}

function nonZeroBufferId(value: string | undefined, length: number): string | undefined {
  return validOtlpId(value, length) ? value : undefined;
}

function otlpBody(value: OtlpLogValue | undefined): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (typeof value === "string") return { text: value };
  return { structured: value };
}

function telemetryResource(resource: OtlpLogRecord["resource"] | OtlpSpan["resource"]): Record<string, unknown> {
  return {
    attributes: resource.attributes,
    dropped_attributes_count: resource.droppedAttributesCount,
    ...(resource.schemaUrl ? { schema_url: resource.schemaUrl } : {}),
  };
}

function telemetryScope(scope: OtlpLogRecord["scope"] | OtlpSpan["scope"]): Record<string, unknown> {
  return {
    name: scope.name,
    version: scope.version,
    attributes: scope.attributes,
    dropped_attributes_count: scope.droppedAttributesCount,
    ...(scope.schemaUrl ? { schema_url: scope.schemaUrl } : {}),
  };
}

function logDocument(
  target: OtlpRecordTarget,
  record: OtlpLogRecord,
  timestamp: string,
  body = otlpBody(record.body),
  eventName = record.eventName,
  traceId = nonZeroBufferId(record.traceId, 32),
  spanId = nonZeroBufferId(record.spanId, 16),
  flags = record.flags,
): Record<string, unknown> {
  const severityText = record.severityText;
  const bodyText = body && typeof body.text === "string" ? body.text : undefined;
  return {
    "@timestamp": timestamp,
    data_stream: { type: "logs", dataset: target.dataset + ".otel", namespace: target.namespace },
    resource: telemetryResource(record.resource),
    scope: telemetryScope(record.scope),
    attributes: record.attributes,
    dropped_attributes_count: record.droppedAttributesCount,
    ...(body === undefined ? {} : { body }),
    ...(eventName ? { event_name: eventName } : {}),
    ...(traceId ? { trace_id: traceId, trace: { id: traceId } } : {}),
    ...(spanId ? { span_id: spanId, span: { id: spanId } } : {}),
    severity_number: record.severityNumber,
    severity_text: severityText,
    ...(severityText ? { log: { level: severityText } } : {}),
    ...(bodyText === undefined ? {} : { message: bodyText }),
    flags,
    time_unix_nano: record.timeUnixNano.toString(),
    observed_time_unix_nano: record.observedTimeUnixNano.toString(),
    ...(record.observedTimeUnixNano > 0n ? { observed_timestamp: isoTimestamp(record.observedTimeUnixNano) } : {}),
  };
}

function spanEventLogRecord(span: OtlpSpan, event: OtlpSpanEvent): OtlpLogRecord {
  return {
    timeUnixNano: event.timeUnixNano,
    observedTimeUnixNano: 0n,
    severityNumber: 0,
    severityText: "",
    body: event.name,
    attributes: event.attributes,
    droppedAttributesCount: event.droppedAttributesCount,
    flags: span.flags,
    ...(span.traceId ? { traceId: span.traceId } : {}),
    ...(span.spanId ? { spanId: span.spanId } : {}),
    eventName: event.name,
    resource: span.resource,
    scope: span.scope,
  };
}

function spanDocument(target: OtlpRecordTarget, span: OtlpSpan, timestamp: string): Record<string, unknown> {
  const endTimestamp = isoTimestamp(span.endTimeUnixNano)!;
  const traceId = span.traceId!;
  const spanId = span.spanId!;
  const kindNames = ["unspecified", "internal", "server", "client", "producer", "consumer"];
  return {
    "@timestamp": timestamp,
    data_stream: { type: "traces", dataset: target.dataset + ".otel", namespace: target.namespace },
    resource: telemetryResource(span.resource),
    scope: telemetryScope(span.scope),
    attributes: span.attributes,
    dropped_attributes_count: span.droppedAttributesCount,
    trace_id: traceId,
    trace: { id: traceId },
    span_id: spanId,
    span: { id: spanId },
    ...(span.parentSpanId ? { parent_span_id: span.parentSpanId, parent: { id: span.parentSpanId } } : {}),
    trace_state: span.traceState,
    name: span.name,
    type: span.type,
    kind: span.kind,
    span_kind: kindNames[span.kind] ?? "unspecified",
    start_time: timestamp,
    end_time: endTimestamp,
    start_time_unix_nano: span.startTimeUnixNano.toString(),
    end_time_unix_nano: span.endTimeUnixNano.toString(),
    duration_nanos: (span.endTimeUnixNano - span.startTimeUnixNano).toString(),
    flags: span.flags,
    dropped_events_count: span.droppedEventsCount,
    dropped_links_count: span.droppedLinksCount,
    ...(span.status === undefined ? {} : { status: span.status }),
    links: span.links.map((link) => ({
      trace_id: link.traceId,
      span_id: link.spanId,
      trace_state: link.traceState,
      attributes: link.attributes,
      dropped_attributes_count: link.droppedAttributesCount,
      flags: link.flags,
    })),
  };
}

function recordTimestamp(record: OtlpLogRecord): string {
  return isoTimestamp(record.timeUnixNano)
    ?? isoTimestamp(record.observedTimeUnixNano)
    ?? new Date().toISOString();
}

async function writeOtlpLogs(
  engine: ElasticsearchEngine,
  records: OtlpLogRecord[],
  authorizeIndex: (index: string, privilege: string) => void,
  securityEnabled: boolean,
  principal: OtlpPrincipal | undefined,
): Promise<OtlpSignalWriteSummary> {
  const summary = emptySignalSummary();
  const accepted = records.filter((record) => {
    if (!Number.isInteger(record.severityNumber) || record.severityNumber < 0 || record.severityNumber > 24) {
      summary.rejectedRecords += 1;
      return false;
    }
    return true;
  });
  const routed = accepted.map((record) => ({
    record,
    timestamp: recordTimestamp(record),
    target: targetForOtlpRecord("logs", record.attributes, record.scope.attributes, record.resource.attributes, record.scope.name),
  }));
  if (routed.length === 0) return summary;
  const streams = [...new Set(routed.map((entry) => entry.target.stream))];
  if (securityEnabled && principal && principal.authenticationType !== "internal") {
    for (const stream of streams) {
      authorizeIndex(stream, "create_doc");
      authorizeIndex(stream, "auto_configure");
    }
  }
  await ensureOtlpSignalTemplate(engine, "logs");
  for (const stream of streams) await ensureOtlpStream(engine, stream);
  for (const { record, timestamp, target } of routed) {
    const document = logDocument(target, record, timestamp);
    await engine.indexDocument(target.stream, undefined, document);
  }
  return summary;
}

async function writeOtlpTraces(
  engine: ElasticsearchEngine,
  spans: OtlpSpan[],
  authorizeIndex: (index: string, privilege: string) => void,
  securityEnabled: boolean,
  principal: OtlpPrincipal | undefined,
): Promise<OtlpSignalWriteSummary> {
  const summary = emptySignalSummary();
  const routed = spans.flatMap((span) => {
    const traceId = validOtlpId(span.traceId, 32);
    const spanId = validOtlpId(span.spanId, 16);
    const parentSpanValid = span.parentSpanId === undefined || validOtlpId(span.parentSpanId, 16);
    const startTimestamp = isoTimestamp(span.startTimeUnixNano);
    const endTimestamp = isoTimestamp(span.endTimeUnixNano);
    if (!traceId || !spanId || !parentSpanValid || !startTimestamp || !endTimestamp || span.endTimeUnixNano < span.startTimeUnixNano) {
      summary.rejectedRecords += 1;
      return [];
    }
    const target = targetForOtlpRecord("traces", span.attributes, span.scope.attributes, span.resource.attributes, span.scope.name);
    const events: Array<{ event: OtlpSpanEvent; timestamp: string; target: OtlpRecordTarget }> = [];
    for (const event of span.events) {
      const timestamp = isoTimestamp(event.timeUnixNano);
      if (!timestamp) {
        addSignalWarning(summary, "One or more span events were dropped because they did not have a valid timestamp.");
        continue;
      }
      events.push({
        event,
        timestamp,
        target: targetForOtlpRecord("logs", event.attributes, span.scope.attributes, span.resource.attributes, span.scope.name),
      });
    }
    const links = span.links.filter((link) => {
      const valid = validOtlpId(link.traceId, 32) && validOtlpId(link.spanId, 16);
      if (!valid) addSignalWarning(summary, "One or more span links were dropped because they did not have valid trace and span IDs.");
      return valid;
    });
    return [{
      span: { ...span, links, droppedLinksCount: span.droppedLinksCount + span.links.length - links.length },
      timestamp: startTimestamp,
      target,
      events,
    }];
  });
  if (routed.length === 0) return summary;
  const traceStreams = [...new Set(routed.map((entry) => entry.target.stream))];
  const eventStreams = [...new Set(routed.flatMap((entry) => entry.events.map((event) => event.target.stream)))];
  if (securityEnabled && principal && principal.authenticationType !== "internal") {
    for (const stream of [...traceStreams, ...eventStreams]) {
      authorizeIndex(stream, "create_doc");
      authorizeIndex(stream, "auto_configure");
    }
  }
  await ensureOtlpSignalTemplate(engine, "traces");
  for (const stream of traceStreams) await ensureOtlpStream(engine, stream);
  if (eventStreams.length > 0) {
    await ensureOtlpSignalTemplate(engine, "logs");
    for (const stream of eventStreams) await ensureOtlpStream(engine, stream);
  }
  for (const { span, timestamp, target, events } of routed) {
    await engine.indexDocument(target.stream, undefined, spanDocument(target, span, timestamp));
    for (const { event, timestamp: eventTimestamp, target: eventTarget } of events) {
      const record = spanEventLogRecord(span, event);
      await engine.indexDocument(eventTarget.stream, undefined, logDocument(eventTarget, record, eventTimestamp));
    }
  }
  return summary;
}

async function readRequestBody(request: IncomingMessage, maxRequestBytes: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let bodyLength = 0;
  for await (const chunk of request) {
    const value = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    bodyLength += value.length;
    if (bodyLength > maxRequestBytes) {
      throw new ApiError(413, "content_too_large_exception", "request body exceeds " + maxRequestBytes + " bytes");
    }
    chunks.push(value);
  }
  return Buffer.concat(chunks);
}

function decompressRequest(body: Buffer, encodingHeader: string | string[] | undefined, maxRequestBytes: number): Buffer {
  const encoding = (Array.isArray(encodingHeader) ? encodingHeader.join(",") : encodingHeader ?? "identity").trim().toLowerCase();
  if (encoding === "" || encoding === "identity" || encoding === "none") return body;
  if (encoding !== "gzip") throw new ApiError(415, "unsupported_media_type_exception", "OTLP content encoding must be [gzip] or [none]");
  try {
    return gunzipSync(body, { maxOutputLength: maxRequestBytes });
  } catch (error) {
    if (error && typeof error === "object" && "code" in error && (error as { code?: unknown }).code === "ERR_BUFFER_TOO_LARGE") {
      throw new ApiError(413, "content_too_large_exception", "decompressed request body exceeds " + maxRequestBytes + " bytes");
    }
    throw badRequest("invalid or oversized gzip-compressed OTLP request body");
  }
}

function appendWarning(summary: OtlpWriteSummary, message: string): void {
  if (!summary.warnings.includes(message)) summary.warnings.push(message);
}

function settingEnabled(engine: ElasticsearchEngine, name: string, defaultValue = true): boolean {
  const setting = engine.getEffectiveClusterSetting(name);
  if (setting === undefined) return defaultValue;
  return setting !== false && setting !== "false";
}

async function writeOtlpMetrics(
  engine: ElasticsearchEngine,
  points: OtlpMetricPoint[],
  authorizeIndex: (index: string, privilege: string) => void,
  securityEnabled: boolean,
  principal: OtlpPrincipal | undefined,
): Promise<OtlpWriteSummary> {
  const summary: OtlpWriteSummary = { rejectedDataPoints: 0, warnings: [] };
  const routed = points.flatMap((point) => {
    const timestamp = isoTimestamp(point.timestampNanos);
    if (!timestamp) {
      summary.rejectedDataPoints += 1;
      return [];
    }
    return [{ point, timestamp, target: targetForPoint(point) }];
  });
  if (routed.length === 0) return summary;
  const exemplarsEnabled = settingEnabled(engine, "xpack.metrics.exemplars.enabled");
  const configuredHistogramType = engine.getEffectiveClusterSetting("xpack.otel_data.histogram_field_type");
  const histogramFieldType = configuredHistogramType === "histogram" ? "histogram" : "exponential_histogram";
  const metricStreams = [...new Set(routed.map((entry) => entry.target.metricStream))];
  const exemplarTargets = exemplarsEnabled
    ? routed.filter((entry) => entry.point.exemplars.length > 0)
    : [];
  const exemplarStreams = [...new Set(exemplarTargets.map((entry) => entry.target.exemplarStream))];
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
        appendWarning(summary, "Metric exemplars were rejected because the authenticated principal lacks create_doc and auto_configure privileges on the corresponding exemplars data streams.");
      }
    }
  } else {
    for (const stream of exemplarStreams) allowedExemplarStreams.add(stream);
  }

  await ensureOtlpTemplate(engine);
  for (const stream of metricStreams) await ensureOtlpStream(engine, stream);
  for (const stream of exemplarStreams) {
    if (!allowedExemplarStreams.has(stream)) continue;
    try {
      await ensureOtlpStream(engine, stream);
    } catch {
      allowedExemplarStreams.delete(stream);
      appendWarning(summary, "Metric exemplars were rejected because their exemplars data stream could not be created.");
    }
  }

  const pointsByStream = new Map<string, OtlpMetricPoint[]>();
  for (const entry of routed) {
    const entries = pointsByStream.get(entry.target.metricStream) ?? [];
    entries.push(entry.point);
    pointsByStream.set(entry.target.metricStream, entries);
  }
  for (const [stream, streamPoints] of pointsByStream) {
    const properties = metricProperties(streamPoints, histogramFieldType);
    if (Object.keys(properties).length > 0) {
      await engine.putMapping(stream, { properties: { metrics: { properties } } });
    }
  }
  let duplicatePoints = 0;
  let droppedExemplars = 0;
  const seenExemplars = new Set<string>();
  for (const entry of routed) {
    const { point, target, timestamp } = entry;
    const metricId = documentId("metric", target.metricStream, point, point.timestampNanos);
    try {
      await engine.indexDocument(target.metricStream, metricId, metricDocument(target, point, timestamp, histogramFieldType));
    } catch (error) {
      if (error instanceof ApiError && error.statusCode === 409) duplicatePoints += 1;
      else throw error;
    }

    if (!exemplarsEnabled) continue;
    for (const exemplar of point.exemplars) {
      if (exemplar.value === undefined || !Number.isFinite(exemplar.value)
        || exemplar.traceId !== undefined && exemplar.traceId.length !== 32
        || exemplar.spanId !== undefined && exemplar.spanId.length !== 16) {
        droppedExemplars += 1;
        continue;
      }
      const exemplarTimestamp = isoTimestamp(exemplar.timestampNanos);
      if (!exemplarTimestamp) {
        droppedExemplars += 1;
        continue;
      }
      const exemplarId = documentId("exemplar", target.exemplarStream, point, exemplar.timestampNanos);
      const duplicateKey = target.exemplarStream + ":" + exemplarId;
      if (seenExemplars.has(duplicateKey)) {
        droppedExemplars += 1;
        continue;
      }
      seenExemplars.add(duplicateKey);
      if (!allowedExemplarStreams.has(target.exemplarStream)) {
        droppedExemplars += 1;
        continue;
      }
      try {
        await engine.indexDocument(target.exemplarStream, exemplarId, exemplarDocument(target, point, exemplar, exemplarTimestamp));
      } catch (error) {
        if (error instanceof ApiError && error.statusCode === 409) droppedExemplars += 1;
        else {
          droppedExemplars += 1;
          allowedExemplarStreams.delete(target.exemplarStream);
        }
      }
    }
  }
  if (duplicatePoints > 0) appendWarning(summary, duplicatePoints + " metric data point(s) were skipped as duplicate samples.");
  if (droppedExemplars > 0) {
    appendWarning(summary, droppedExemplars + " metric exemplar(s) were dropped because they were missing a value, duplicated, or could not be indexed.");
  }
  return summary;
}

function sendHandlerError(response: ServerResponse, error: unknown, signal: string): void {
  if (error instanceof ApiError) {
    sendProtobuf(response, error.statusCode, encodeOtlpError(error.message));
    return;
  }
  sendProtobuf(response, 500, encodeOtlpError("internal OTLP " + signal + " ingestion error"));
}

export async function dispatchOtlpRequest(
  engine: ElasticsearchEngine,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  parts: string[],
  principal: OtlpPrincipal | undefined,
  securityEnabled: boolean,
  maxRequestBytes: number,
  authorizeIndex: (index: string, privilege: string) => void,
): Promise<boolean> {
  if (parts[0] !== "_otlp") return false;
  const signal = parts.length === 3 && parts[1] === "v1" ? parts[2]! : "";
  if (!new Set(["metrics", "logs", "traces"]).has(signal)) {
    sendProtobuf(response, 404, encodeOtlpError("no OTLP handler found for this signal"));
    return true;
  }
  if (method !== "POST") {
    response.setHeader("allow", "POST");
    sendProtobuf(response, 405, encodeOtlpError("OTLP " + signal + " ingestion requires POST"));
    return true;
  }
  try {
    const contentType = request.headers["content-type"];
    const normalizedContentType = (Array.isArray(contentType) ? contentType[0] : contentType ?? "").split(";")[0]!.trim().toLowerCase();
    if (normalizedContentType !== "application/x-protobuf") {
      throw new ApiError(415, "unsupported_media_type_exception", "OTLP " + signal + " requests require [application/x-protobuf]");
    }
    const rawBody = await readRequestBody(request, maxRequestBytes);
    const body = decompressRequest(rawBody, request.headers["content-encoding"], maxRequestBytes);
    if (signal === "metrics") {
      const decoded = decodeOtlpMetricsRequest(body);
      const summary = await writeOtlpMetrics(engine, decoded.points, authorizeIndex, securityEnabled, principal);
      summary.rejectedDataPoints += decoded.rejectedDataPoints;
      const messages = [...summary.warnings];
      if (summary.rejectedDataPoints > 0) {
        messages.push(summary.rejectedDataPoints + " metric data point(s) were rejected because they were invalid or had no recorded value.");
      }
      const message = messages.join(" ");
      sendProtobuf(response, 200, message ? encodePartialSuccess(summary.rejectedDataPoints, message) : Buffer.alloc(0));
      return true;
    }

    const summary = signal === "logs"
      ? await writeOtlpLogs(engine, decodeOtlpLogsRequest(body).records, authorizeIndex, securityEnabled, principal)
      : await writeOtlpTraces(engine, decodeOtlpTracesRequest(body).spans, authorizeIndex, securityEnabled, principal);
    const messages = [...summary.warnings];
    if (summary.rejectedRecords > 0) {
      messages.push(signal === "logs"
        ? summary.rejectedRecords + " log record(s) were rejected because their severity number was invalid."
        : summary.rejectedRecords + " span(s) were rejected because their IDs or timestamps were invalid.");
    }
    const message = messages.join(" ");
    sendProtobuf(response, 200, message ? encodePartialSuccess(summary.rejectedRecords, message) : Buffer.alloc(0));
    return true;
  } catch (error) {
    sendHandlerError(response, error, signal);
    return true;
  }
}
