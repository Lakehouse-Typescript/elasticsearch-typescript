import { badRequest } from "./errors.js";

export type OtlpAttributeValue = null | string | number | boolean | OtlpAttributeValue[] | { [key: string]: OtlpAttributeValue };

export interface OtlpExemplar {
  timestampNanos: bigint;
  value?: number;
  traceId?: string;
  spanId?: string;
  filteredAttributes: Record<string, OtlpAttributeValue>;
}

export interface OtlpMetricPoint {
  name: string;
  description: string;
  unit: string;
  kind: "number" | "histogram" | "exponential_histogram" | "summary";
  metricType: "counter" | "gauge" | "histogram";
  timestampNanos: bigint;
  temporality?: "delta" | "cumulative";
  value?: number;
  values?: Record<string, unknown>;
  attributes: Record<string, OtlpAttributeValue>;
  resourceAttributes: Record<string, OtlpAttributeValue>;
  scope: { name: string; version: string; attributes: Record<string, OtlpAttributeValue> };
  exemplars: OtlpExemplar[];
}

export interface DecodedOtlpMetricsRequest {
  points: OtlpMetricPoint[];
  rejectedDataPoints: number;
}

type ProtoValue = bigint | number | Buffer;

interface ProtoField {
  number: number;
  wire: number;
  value: ProtoValue;
}

function malformed(message: string): never {
  throw badRequest("invalid OTLP metrics protobuf request: " + message);
}

function readVarint(buffer: Buffer, offset: number): { value: bigint; offset: number } {
  let value = 0n;
  let shift = 0n;
  for (let count = 0; count < 10; count += 1) {
    if (offset >= buffer.length) malformed("truncated varint");
    const byte = buffer[offset++]!;
    if (count === 9 && byte > 1) malformed("varint exceeds 64 bits");
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return { value, offset };
    shift += 7n;
  }
  return malformed("varint exceeds 64 bits");
}

function readFields(buffer: Buffer): ProtoField[] {
  const fields: ProtoField[] = [];
  let offset = 0;
  while (offset < buffer.length) {
    const tag = readVarint(buffer, offset);
    offset = tag.offset;
    const number = Number(tag.value >> 3n);
    const wire = Number(tag.value & 7n);
    if (number <= 0 || number > 536_870_911) malformed("invalid protobuf field number");
    if (wire === 0) {
      const value = readVarint(buffer, offset);
      fields.push({ number, wire, value: value.value });
      offset = value.offset;
    } else if (wire === 1) {
      if (offset + 8 > buffer.length) malformed("truncated fixed64 field");
      fields.push({ number, wire, value: buffer.subarray(offset, offset + 8) });
      offset += 8;
    } else if (wire === 2) {
      const length = readVarint(buffer, offset);
      if (length.value > BigInt(Number.MAX_SAFE_INTEGER)) malformed("field length exceeds the supported range");
      const end = length.offset + Number(length.value);
      if (end > buffer.length) malformed("truncated length-delimited field");
      fields.push({ number, wire, value: buffer.subarray(length.offset, end) });
      offset = end;
    } else if (wire === 5) {
      if (offset + 4 > buffer.length) malformed("truncated fixed32 field");
      fields.push({ number, wire, value: buffer.subarray(offset, offset + 4) });
      offset += 4;
    } else {
      malformed("unsupported protobuf wire type [" + wire + "]");
    }
  }
  return fields;
}

function matching(fields: ProtoField[], number: number): ProtoField[] {
  return fields.filter((field) => field.number === number);
}

function first(fields: ProtoField[], number: number): ProtoField | undefined {
  return fields.find((field) => field.number === number);
}

function bytes(field: ProtoField | undefined): Buffer | undefined {
  return field?.wire === 2 ? field.value as Buffer : undefined;
}

function string(field: ProtoField | undefined, fallback = ""): string {
  const value = bytes(field);
  return value === undefined ? fallback : value.toString("utf8");
}

function fixedDouble(field: ProtoField | undefined): number | undefined {
  if (!field || field.wire !== 1) return undefined;
  return (field.value as Buffer).readDoubleLE(0);
}

function fixedUnsigned(field: ProtoField | undefined): bigint | undefined {
  if (!field || field.wire !== 1) return undefined;
  return (field.value as Buffer).readBigUInt64LE(0);
}

function fixedSigned(field: ProtoField | undefined): bigint | undefined {
  if (!field || field.wire !== 1) return undefined;
  return (field.value as Buffer).readBigInt64LE(0);
}

function signedVarint(value: bigint): bigint {
  return value >= (1n << 63n) ? value - (1n << 64n) : value;
}

function numeric(value: bigint | number | undefined): number | undefined {
  if (value === undefined) return undefined;
  const result = typeof value === "bigint" ? Number(value) : value;
  return Number.isFinite(result) ? result : undefined;
}

function zigZagVarint(field: ProtoField | undefined): number | undefined {
  if (!field || field.wire !== 0) return undefined;
  const value = field.value as bigint;
  return Number((value >> 1n) ^ (-(value & 1n)));
}

function uint64(field: ProtoField | undefined): number | undefined {
  return numeric(fixedUnsigned(field));
}

function packedVarints(field: ProtoField): bigint[] {
  if (field.wire === 0) return [field.value as bigint];
  if (field.wire !== 2) return [];
  const result: bigint[] = [];
  const buffer = field.value as Buffer;
  let offset = 0;
  while (offset < buffer.length) {
    const value = readVarint(buffer, offset);
    result.push(value.value);
    offset = value.offset;
  }
  return result;
}

function packedFixed64(field: ProtoField): number[] {
  if (field.wire === 1) {
    const value = field.value as Buffer;
    return [Number(value.readBigUInt64LE(0))];
  }
  if (field.wire !== 2) return [];
  const buffer = field.value as Buffer;
  if (buffer.length % 8 !== 0) malformed("packed fixed64 field has an invalid length");
  const values: number[] = [];
  for (let offset = 0; offset < buffer.length; offset += 8) values.push(Number(buffer.readBigUInt64LE(offset)));
  return values;
}

function unpackedDoubles(field: ProtoField): number[] {
  if (field.wire === 1) return [(field.value as Buffer).readDoubleLE(0)];
  if (field.wire !== 2) return [];
  const buffer = field.value as Buffer;
  if (buffer.length % 8 !== 0) malformed("packed double field has an invalid length");
  const values: number[] = [];
  for (let offset = 0; offset < buffer.length; offset += 8) values.push(buffer.readDoubleLE(offset));
  return values;
}

function anyValue(buffer: Buffer, depth = 0): OtlpAttributeValue {
  if (depth > 16) malformed("attribute nesting exceeds the supported depth");
  const fields = readFields(buffer);
  const value = fields.find((field) => [1, 2, 3, 4, 5, 6, 7].includes(field.number));
  if (!value) return null;
  if (value.number === 1 && value.wire === 2) return (value.value as Buffer).toString("utf8");
  if (value.number === 2 && value.wire === 0) return (value.value as bigint) !== 0n;
  if (value.number === 3 && value.wire === 0) return numeric(signedVarint(value.value as bigint)) ?? 0;
  if (value.number === 4 && value.wire === 1) return (value.value as Buffer).readDoubleLE(0);
  if (value.number === 5 && value.wire === 2) {
    return matching(readFields(value.value as Buffer), 1).map((entry) => {
      const nested = bytes(entry);
      return nested === undefined ? null : anyValue(nested, depth + 1);
    });
  }
  if (value.number === 6 && value.wire === 2) return decodeAttributes(value.value as Buffer, depth + 1);
  if (value.number === 7 && value.wire === 2) return (value.value as Buffer).toString("base64");
  return null;
}

function decodeKeyValue(buffer: Buffer, depth = 0): [string, OtlpAttributeValue] {
  const fields = readFields(buffer);
  const key = string(first(fields, 1));
  const value = bytes(first(fields, 2));
  return [key, value === undefined ? null : anyValue(value, depth + 1)];
}

function decodeAttributes(buffer: Buffer, depth = 0): Record<string, OtlpAttributeValue> {
  if (depth > 16) malformed("attribute nesting exceeds the supported depth");
  const result: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(readFields(buffer), 1)) {
    const value = bytes(field);
    if (value === undefined) continue;
    const [key, attribute] = decodeKeyValue(value, depth);
    if (key) result[key] = attribute;
  }
  return result;
}

interface OtlpScope {
  name: string;
  version: string;
  attributes: Record<string, OtlpAttributeValue>;
}

function decodeResource(buffer: Buffer): Record<string, OtlpAttributeValue> {
  return decodeAttributes(buffer);
}

function decodeScope(buffer: Buffer): OtlpScope {
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 3)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  return { name: string(first(fields, 1)), version: string(first(fields, 2)), attributes };
}

function decodeExemplar(buffer: Buffer): OtlpExemplar {
  const fields = readFields(buffer);
  const timestampNanos = fixedUnsigned(first(fields, 2)) ?? 0n;
  const asDouble = fixedDouble(first(fields, 3));
  const asInt = fixedSigned(first(fields, 6));
  const traceId = bytes(first(fields, 5));
  const spanId = bytes(first(fields, 4));
  const filteredAttributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 7)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) filteredAttributes[key] = value;
  }
  return {
    timestampNanos,
    ...(asDouble !== undefined ? { value: asDouble } : asInt !== undefined ? { value: Number(asInt) } : {}),
    ...(traceId && traceId.length > 0 ? { traceId: traceId.toString("hex") } : {}),
    ...(spanId && spanId.length > 0 ? { spanId: spanId.toString("hex") } : {}),
    filteredAttributes,
  };
}

function decodeNumberPoint(buffer: Buffer): {
  timestampNanos: bigint;
  attributes: Record<string, OtlpAttributeValue>;
  value?: number;
  flags: number;
  exemplars: OtlpExemplar[];
} {
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 7)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  const double = fixedDouble(first(fields, 4));
  const integer = fixedSigned(first(fields, 6));
  return {
    timestampNanos: fixedUnsigned(first(fields, 3)) ?? 0n,
    attributes,
    ...(double !== undefined ? { value: double } : integer !== undefined ? { value: Number(integer) } : {}),
    flags: Number((first(fields, 8)?.value as bigint | undefined) ?? 0n),
    exemplars: matching(fields, 5).flatMap((field) => {
      const encoded = bytes(field);
      return encoded === undefined ? [] : [decodeExemplar(encoded)];
    }),
  };
}

function decodeHistogramPoint(buffer: Buffer): {
  timestampNanos: bigint;
  attributes: Record<string, OtlpAttributeValue>;
  values: Record<string, unknown>;
  flags: number;
  exemplars: OtlpExemplar[];
} {
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 9)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  const bucketCounts = matching(fields, 6).flatMap((field) => packedFixed64(field));
  const explicitBounds = matching(fields, 7).flatMap(unpackedDoubles);
  const values: Record<string, unknown> = {
    count: uint64(first(fields, 4)) ?? 0,
    bucket_counts: bucketCounts,
    explicit_bounds: explicitBounds,
  };
  const sum = fixedDouble(first(fields, 5));
  const min = fixedDouble(first(fields, 11));
  const max = fixedDouble(first(fields, 12));
  if (sum !== undefined) values.sum = sum;
  if (min !== undefined) values.min = min;
  if (max !== undefined) values.max = max;
  return {
    timestampNanos: fixedUnsigned(first(fields, 3)) ?? 0n,
    attributes,
    values,
    flags: Number((first(fields, 10)?.value as bigint | undefined) ?? 0n),
    exemplars: matching(fields, 8).flatMap((field) => {
      const encoded = bytes(field);
      return encoded === undefined ? [] : [decodeExemplar(encoded)];
    }),
  };
}

function decodeBuckets(buffer: Buffer): { offset: number; bucketCounts: number[] } {
  const fields = readFields(buffer);
  const encodedOffset = (first(fields, 1)?.value as bigint | undefined) ?? 0n;
  const offset = Number((encodedOffset >> 1n) ^ (-(encodedOffset & 1n)));
  const bucketCounts = matching(fields, 2).flatMap(packedVarints).map((value) => Number(value));
  return { offset, bucketCounts };
}

function decodeExponentialHistogramPoint(buffer: Buffer): {
  timestampNanos: bigint;
  attributes: Record<string, OtlpAttributeValue>;
  values: Record<string, unknown>;
  flags: number;
  exemplars: OtlpExemplar[];
} {
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 1)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  const positive = bytes(first(fields, 8));
  const negative = bytes(first(fields, 9));
  const values: Record<string, unknown> = {
    count: uint64(first(fields, 4)) ?? 0,
    scale: zigZagVarint(first(fields, 6)) ?? 0,
    zero_count: uint64(first(fields, 7)) ?? 0,
    positive: positive === undefined ? { offset: 0, bucket_counts: [] } : decodeBuckets(positive),
    negative: negative === undefined ? { offset: 0, bucket_counts: [] } : decodeBuckets(negative),
  };
  const sum = fixedDouble(first(fields, 5));
  const min = fixedDouble(first(fields, 12));
  const max = fixedDouble(first(fields, 13));
  const zeroThreshold = fixedDouble(first(fields, 14));
  if (sum !== undefined) values.sum = sum;
  if (min !== undefined) values.min = min;
  if (max !== undefined) values.max = max;
  if (zeroThreshold !== undefined) values.zero_threshold = zeroThreshold;
  return {
    timestampNanos: fixedUnsigned(first(fields, 3)) ?? 0n,
    attributes,
    values,
    flags: Number((first(fields, 10)?.value as bigint | undefined) ?? 0n),
    exemplars: matching(fields, 11).flatMap((field) => {
      const encoded = bytes(field);
      return encoded === undefined ? [] : [decodeExemplar(encoded)];
    }),
  };
}

function decodeSummaryPoint(buffer: Buffer): {
  timestampNanos: bigint;
  attributes: Record<string, OtlpAttributeValue>;
  values: Record<string, unknown>;
  flags: number;
} {
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpAttributeValue> = Object.create(null) as Record<string, OtlpAttributeValue>;
  for (const field of matching(fields, 7)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  const quantiles = matching(fields, 6).flatMap((field) => {
    const encoded = bytes(field);
    if (encoded === undefined) return [];
    const quantileFields = readFields(encoded);
    const quantile = fixedDouble(first(quantileFields, 1));
    const value = fixedDouble(first(quantileFields, 2));
    return quantile === undefined || value === undefined ? [] : [{ quantile, value }];
  });
  return {
    timestampNanos: fixedUnsigned(first(fields, 3)) ?? 0n,
    attributes,
    values: { count: uint64(first(fields, 4)) ?? 0, sum: fixedDouble(first(fields, 5)) ?? 0, quantile_values: quantiles },
    flags: Number((first(fields, 8)?.value as bigint | undefined) ?? 0n),
  };
}

function finiteOptional(values: Record<string, unknown>, field: string): boolean {
  return values[field] === undefined || typeof values[field] === "number" && Number.isFinite(values[field]);
}

function validHistogramPoint(values: Record<string, unknown>): boolean {
  const bounds = Array.isArray(values.explicit_bounds) ? values.explicit_bounds : [];
  const counts = Array.isArray(values.bucket_counts) ? values.bucket_counts : [];
  if (counts.length === 0 ? bounds.length !== 0 : bounds.length + 1 !== counts.length) return false;
  if (bounds.some((bound) => typeof bound !== "number" || !Number.isFinite(bound))) return false;
  for (let index = 1; index < bounds.length; index += 1) {
    if ((bounds[index] as number) <= (bounds[index - 1] as number)) return false;
  }
  if (!finiteOptional(values, "sum") || !finiteOptional(values, "min") || !finiteOptional(values, "max")) return false;
  const min = values.min;
  const max = values.max;
  if (typeof min === "number" && typeof max === "number" && min > max) return false;
  if (bounds.length > 0 && counts.length > 0) {
    if (Number(counts[0]) > 0 && typeof min === "number" && min > Number(bounds[0])) return false;
    if (Number(counts.at(-1)) > 0 && typeof max === "number" && max < Number(bounds.at(-1))) return false;
  }
  const count = values.count;
  const sum = values.sum;
  if (count === 0 && typeof sum === "number" && sum !== 0) return false;
  const total = counts.reduce<number>((result, entry) => result + Number(entry), 0);
  return !Number.isSafeInteger(total) || !Number.isSafeInteger(count) || total === count;
}

function validExponentialHistogramPoint(values: Record<string, unknown>): boolean {
  const scale = values.scale;
  const zeroThreshold = values.zero_threshold;
  if (typeof scale !== "number" || scale < -11 || scale > 38) return false;
  if (typeof zeroThreshold === "number" && (!Number.isFinite(zeroThreshold) || zeroThreshold < 0)) return false;
  if (!finiteOptional(values, "sum") || !finiteOptional(values, "min") || !finiteOptional(values, "max")) return false;
  const rangeCounts = [values.positive, values.negative].flatMap((range) => {
    if (!range || typeof range !== "object") return [];
    const counts = (range as Record<string, unknown>).bucket_counts;
    return Array.isArray(counts) ? counts.map(Number) : [];
  });
  const total = rangeCounts.reduce((sum, value) => sum + value, Number(values.zero_count ?? 0));
  const count = Number(values.count ?? 0);
  const min = values.min;
  const max = values.max;
  const sum = values.sum;
  if (typeof min === "number" && typeof max === "number" && min > max) return false;
  if (count === 0 && typeof sum === "number" && sum !== 0) return false;
  return !Number.isSafeInteger(total) || !Number.isSafeInteger(count) || total === count;
}

function validSummaryPoint(values: Record<string, unknown>): boolean {
  const quantiles = Array.isArray(values.quantile_values) ? values.quantile_values : [];
  let prior = -1;
  for (const raw of quantiles) {
    if (!raw || typeof raw !== "object") return false;
    const entry = raw as Record<string, unknown>;
    if (typeof entry.quantile !== "number" || !Number.isFinite(entry.quantile) || entry.quantile < 0 || entry.quantile > 1 || entry.quantile <= prior) return false;
    if (typeof entry.value !== "number" || !Number.isFinite(entry.value) || entry.value < 0) return false;
    prior = entry.quantile;
  }
  const count = values.count;
  return typeof values.sum === "number" && Number.isFinite(values.sum)
    && !(count === 0 && values.sum !== 0);
}

function decodeMetric(buffer: Buffer, resourceAttributes: Record<string, OtlpAttributeValue>, scope: OtlpScope): { points: OtlpMetricPoint[]; rejected: number } {
  const fields = readFields(buffer);
  const name = string(first(fields, 1));
  const description = string(first(fields, 2));
  const unit = string(first(fields, 3));
  if (!name) malformed("metric name is required");
  const gauge = bytes(first(fields, 5));
  const sum = bytes(first(fields, 7));
  const histogram = bytes(first(fields, 9));
  const exponential = bytes(first(fields, 10));
  const summary = bytes(first(fields, 11));
  let kind: OtlpMetricPoint["kind"];
  let metricType: OtlpMetricPoint["metricType"];
  let pointBuffers: Buffer[] = [];
  let aggregationTemporality: number | undefined;
  let monotonic = false;
  if (gauge !== undefined) {
    kind = "number";
    metricType = "gauge";
    pointBuffers = matching(readFields(gauge), 1).flatMap((field) => bytes(field) ? [bytes(field)!] : []);
  } else if (sum !== undefined) {
    kind = "number";
    const sumFields = readFields(sum);
    aggregationTemporality = Number((first(sumFields, 2)?.value as bigint | undefined) ?? 0n);
    monotonic = ((first(sumFields, 3)?.value as bigint | undefined) ?? 0n) !== 0n;
    metricType = monotonic ? "counter" : "gauge";
    pointBuffers = matching(sumFields, 1).flatMap((field) => bytes(field) ? [bytes(field)!] : []);
  } else if (histogram !== undefined) {
    kind = "histogram";
    metricType = "histogram";
    const histogramFields = readFields(histogram);
    aggregationTemporality = Number((first(histogramFields, 2)?.value as bigint | undefined) ?? 0n);
    pointBuffers = matching(histogramFields, 1).flatMap((field) => bytes(field) ? [bytes(field)!] : []);
  } else if (exponential !== undefined) {
    kind = "exponential_histogram";
    metricType = "histogram";
    const exponentialFields = readFields(exponential);
    aggregationTemporality = Number((first(exponentialFields, 2)?.value as bigint | undefined) ?? 0n);
    pointBuffers = matching(exponentialFields, 1).flatMap((field) => bytes(field) ? [bytes(field)!] : []);
  } else if (summary !== undefined) {
    kind = "summary";
    metricType = "histogram";
    const summaryFields = readFields(summary);
    pointBuffers = matching(summaryFields, 1).flatMap((field) => bytes(field) ? [bytes(field)!] : []);
  } else {
    return { points: [], rejected: 0 };
  }

  const temporality = aggregationTemporality === 1 ? "delta" : aggregationTemporality === 2 ? "cumulative" : undefined;
  const points: OtlpMetricPoint[] = [];
  let rejected = 0;
  for (const pointBuffer of pointBuffers) {
    if (kind === "number") {
      const point = decodeNumberPoint(pointBuffer);
      if (point.timestampNanos === 0n || point.value === undefined || !Number.isFinite(point.value) || (point.flags & 1) === 1) {
        rejected += 1;
        continue;
      }
      points.push({ name, description, unit, kind, metricType, timestampNanos: point.timestampNanos, ...(temporality ? { temporality } : {}), value: point.value, attributes: point.attributes, resourceAttributes, scope, exemplars: point.exemplars });
    } else if (kind === "histogram") {
      const point = decodeHistogramPoint(pointBuffer);
      if (point.timestampNanos === 0n || (point.flags & 1) === 1 || !validHistogramPoint(point.values)) {
        rejected += 1;
        continue;
      }
      points.push({ name, description, unit, kind, metricType, timestampNanos: point.timestampNanos, ...(temporality ? { temporality } : {}), values: point.values, attributes: point.attributes, resourceAttributes, scope, exemplars: point.exemplars });
    } else if (kind === "exponential_histogram") {
      const point = decodeExponentialHistogramPoint(pointBuffer);
      if (point.timestampNanos === 0n || (point.flags & 1) === 1 || !validExponentialHistogramPoint(point.values)) {
        rejected += 1;
        continue;
      }
      points.push({ name, description, unit, kind, metricType, timestampNanos: point.timestampNanos, ...(temporality ? { temporality } : {}), values: point.values, attributes: point.attributes, resourceAttributes, scope, exemplars: point.exemplars });
    } else {
      const point = decodeSummaryPoint(pointBuffer);
      if (point.timestampNanos === 0n || (point.flags & 1) === 1 || !validSummaryPoint(point.values)) {
        rejected += 1;
        continue;
      }
      points.push({ name, description, unit, kind, metricType, timestampNanos: point.timestampNanos, values: point.values, attributes: point.attributes, resourceAttributes, scope, exemplars: [] });
    }
  }
  return { points, rejected };
}

export function decodeOtlpMetricsRequest(buffer: Buffer): DecodedOtlpMetricsRequest {
  const points: OtlpMetricPoint[] = [];
  let rejectedDataPoints = 0;
  const requestFields = readFields(buffer);
  for (const resourceMetricField of matching(requestFields, 1)) {
    const resourceMetrics = bytes(resourceMetricField);
    if (resourceMetrics === undefined) continue;
    const resourceFields = readFields(resourceMetrics);
    const resourceBuffer = bytes(first(resourceFields, 1));
    const resourceAttributes = resourceBuffer === undefined ? Object.create(null) as Record<string, OtlpAttributeValue> : decodeResource(resourceBuffer);
    for (const scopeMetricField of matching(resourceFields, 2)) {
      const scopeMetricsBuffer = bytes(scopeMetricField);
      if (scopeMetricsBuffer === undefined) continue;
      const scopeMetricsFields = readFields(scopeMetricsBuffer);
      const scopeBuffer = bytes(first(scopeMetricsFields, 1));
      const scope = scopeBuffer === undefined ? { name: "", version: "", attributes: Object.create(null) as Record<string, OtlpAttributeValue> } : decodeScope(scopeBuffer);
      for (const metricField of matching(scopeMetricsFields, 2)) {
        const metricBuffer = bytes(metricField);
        if (metricBuffer === undefined) continue;
        const decoded = decodeMetric(metricBuffer, resourceAttributes, scope);
        points.push(...decoded.points);
        rejectedDataPoints += decoded.rejected;
      }
    }
  }
  return { points, rejectedDataPoints };
}
