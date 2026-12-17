import { compileSafeRegex } from "./safe-regex.js";
import { ApiError, badRequest } from "./errors.js";

export interface PrometheusSample {
  value: number;
  timestamp: number;
}

export interface PrometheusHistogramValue {
  scale: number;
  zero: { threshold: number; count: number };
  positive: { indices: number[]; counts: number[] };
  negative: { indices: number[]; counts: number[] };
  sum: number;
}

export interface PrometheusHistogramSample {
  value: PrometheusHistogramValue;
  timestamp: number;
  resetHint: number;
}

export interface PrometheusExemplar {
  labels: Record<string, string>;
  value: number;
  timestamp?: number;
}

export interface PrometheusTimeSeries {
  labels: Record<string, string>;
  samples: PrometheusSample[];
  histograms: PrometheusHistogramSample[];
  exemplars: PrometheusExemplar[];
}

export interface PrometheusMetricMetadata {
  type: string;
  help: string;
  unit: string;
}

export interface PrometheusWriteRequest {
  timeseries: PrometheusTimeSeries[];
  metadata: Map<string, PrometheusMetricMetadata>;
}

export interface PrometheusLabelMatcher {
  name: string;
  operator: "=" | "!=" | "=~" | "!~";
  value: string;
}

export interface PrometheusSelector {
  metric?: string;
  matchers: PrometheusLabelMatcher[];
}

const MAX_TIMESTAMP = 8.64e15;
const METRIC_NAME = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/;
const LABEL_NAME = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const METADATA_TYPES = ["unknown", "counter", "gauge", "histogram", "gaugehistogram", "summary", "info", "stateset"];

function malformedRemoteWrite(message: string): never {
  throw badRequest(`invalid Prometheus remote write request: ${message}`);
}

function readVarint(buffer: Buffer, initialOffset: number): { value: bigint; offset: number } {
  let value = 0n;
  let shift = 0n;
  let offset = initialOffset;
  for (let count = 0; count < 10; count += 1) {
    if (offset >= buffer.length) malformedRemoteWrite("truncated varint");
    const byte = buffer[offset++]!;
    if (count === 9 && byte > 1) malformedRemoteWrite("varint exceeds 64 bits");
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return { value, offset };
    shift += 7n;
  }
  return malformedRemoteWrite("varint exceeds 64 bits");
}

function readLengthDelimited(buffer: Buffer, initialOffset: number): { value: Buffer; offset: number } {
  const length = readVarint(buffer, initialOffset);
  if (length.value > BigInt(Number.MAX_SAFE_INTEGER)) malformedRemoteWrite("field length exceeds the supported range");
  const end = length.offset + Number(length.value);
  if (end > buffer.length) malformedRemoteWrite("truncated length-delimited field");
  return { value: buffer.subarray(length.offset, end), offset: end };
}

interface ProtoField {
  number: number;
  wire: number;
  value: bigint | Buffer | number;
  offset: number;
}

function nextProtoField(buffer: Buffer, offset: number): ProtoField {
  const tag = readVarint(buffer, offset);
  const number = Number(tag.value >> 3n);
  const wire = Number(tag.value & 7n);
  if (number === 0) malformedRemoteWrite("protobuf field number must be positive");
  if (wire === 0) {
    const value = readVarint(buffer, tag.offset);
    return { number, wire, value: value.value, offset: value.offset };
  }
  if (wire === 1) {
    if (tag.offset + 8 > buffer.length) malformedRemoteWrite("truncated fixed64 field");
    return { number, wire, value: buffer.readDoubleLE(tag.offset), offset: tag.offset + 8 };
  }
  if (wire === 2) {
    const value = readLengthDelimited(buffer, tag.offset);
    return { number, wire, value: value.value, offset: value.offset };
  }
  if (wire === 5) {
    if (tag.offset + 4 > buffer.length) malformedRemoteWrite("truncated fixed32 field");
    return { number, wire, value: buffer.readUInt32LE(tag.offset), offset: tag.offset + 4 };
  }
  return malformedRemoteWrite(`unsupported protobuf wire type [${wire}]`);
}

function decodeLabel(buffer: Buffer): [string, string] {
  let offset = 0;
  let name: string | undefined;
  let value = "";
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.wire !== 2) continue;
    const text = (field.value as Buffer).toString("utf8");
    if (field.number === 1) name = text;
    else if (field.number === 2) value = text;
  }
  if (!name) malformedRemoteWrite("a label is missing its name");
  return [name, value];
}

function decodeLabels(fields: Buffer[]): Record<string, string> {
  const labels = Object.create(null) as Record<string, string>;
  for (const field of fields) {
    const [name, value] = decodeLabel(field);
    labels[name] = value;
  }
  return labels;
}

function decodeSample(buffer: Buffer): PrometheusSample {
  let offset = 0;
  let value = 0;
  let timestamp = 0;
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 1) value = field.value as number;
    else if (field.number === 2 && field.wire === 0) {
      const signed = (field.value as bigint) >= (1n << 63n) ? (field.value as bigint) - (1n << 64n) : field.value as bigint;
      timestamp = Number(signed);
    }
  }
  if (!Number.isSafeInteger(timestamp) || Math.abs(timestamp) > MAX_TIMESTAMP) malformedRemoteWrite("sample timestamp is outside the supported range");
  return { value, timestamp };
}

function decodeExemplar(buffer: Buffer): PrometheusExemplar {
  let offset = 0;
  const labels: Buffer[] = [];
  let value = 0;
  let timestamp: number | undefined;
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 2) labels.push(field.value as Buffer);
    else if (field.number === 2 && field.wire === 1) value = field.value as number;
    else if (field.number === 3 && field.wire === 0) {
      const signed = (field.value as bigint) >= (1n << 63n) ? (field.value as bigint) - (1n << 64n) : field.value as bigint;
      timestamp = Number(signed);
    }
  }
  if (timestamp !== undefined && (!Number.isSafeInteger(timestamp) || Math.abs(timestamp) > MAX_TIMESTAMP)) malformedRemoteWrite("exemplar timestamp is outside the supported range");
  return { labels: decodeLabels(labels), value, ...(timestamp === undefined ? {} : { timestamp }) };
}

function zigZag(value: bigint): bigint {
  return (value >> 1n) ^ (-(value & 1n));
}

function signedInt64(value: bigint): number {
  return Number(value >= (1n << 63n) ? value - (1n << 64n) : value);
}

function packedVarints(field: ProtoField): bigint[] {
  if (field.wire === 0) return [field.value as bigint];
  if (field.wire !== 2) return [];
  const buffer = field.value as Buffer;
  const values: bigint[] = [];
  let offset = 0;
  while (offset < buffer.length) {
    const decoded = readVarint(buffer, offset);
    values.push(decoded.value);
    offset = decoded.offset;
  }
  return values;
}

function packedDoubles(field: ProtoField): number[] {
  if (field.wire === 1) return [field.value as number];
  if (field.wire !== 2) return [];
  const buffer = field.value as Buffer;
  if (buffer.length % 8 !== 0) malformedRemoteWrite("packed histogram bucket counts have an invalid length");
  const values: number[] = [];
  for (let offset = 0; offset < buffer.length; offset += 8) values.push(buffer.readDoubleLE(offset));
  return values;
}

interface HistogramSpan {
  offset: number;
  length: number;
}

function decodeHistogramSpan(buffer: Buffer): HistogramSpan {
  let offset = 0;
  let start = 0;
  let length = 0;
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 0) start = Number(zigZag(field.value as bigint));
    else if (field.number === 2 && field.wire === 0) length = Number(field.value as bigint);
  }
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(length) || length < 1 || length > 1_000_000) {
    malformedRemoteWrite("histogram bucket span is outside the supported range");
  }
  return { offset: start, length };
}

function decodeHistogramBuckets(
  spans: HistogramSpan[],
  deltas: number[],
  absoluteCounts: number[],
): { indices: number[]; counts: number[] } {
  const countEncoding = deltas.length > 0 ? deltas : absoluteCounts;
  const bucketCount = spans.reduce((total, span) => total + span.length, 0);
  if (bucketCount !== countEncoding.length || bucketCount > 1_000_000) {
    malformedRemoteWrite("histogram bucket spans do not match their bucket counts");
  }
  const indices: number[] = [];
  const counts: number[] = [];
  let index = 0;
  let previousCount = 0;
  let cursor = 0;
  for (const span of spans) {
    index += span.offset;
    if (!Number.isSafeInteger(index) || Math.abs(index) > 1_000_000_000) malformedRemoteWrite("histogram bucket index is outside the supported range");
    for (let bucket = 0; bucket < span.length; bucket += 1) {
      const raw = countEncoding[cursor++]!;
      const count = deltas.length > 0 ? previousCount + raw : raw;
      if (!Number.isFinite(count) || count < 0) malformedRemoteWrite("histogram bucket count must be finite and non-negative");
      indices.push(index + bucket);
      counts.push(count);
      previousCount = count;
    }
    index += span.length;
  }
  return { indices, counts };
}

function decodeHistogram(buffer: Buffer): PrometheusHistogramSample {
  let offset = 0;
  let countInt: bigint | undefined;
  let countFloat: number | undefined;
  let sum = 0;
  let schema = 0;
  let zeroThreshold = 0;
  let zeroCountInt: bigint | undefined;
  let zeroCountFloat: number | undefined;
  const negativeSpans: HistogramSpan[] = [];
  const negativeDeltas: number[] = [];
  const negativeCounts: number[] = [];
  const positiveSpans: HistogramSpan[] = [];
  const positiveDeltas: number[] = [];
  const positiveCounts: number[] = [];
  let timestamp = 0;
  let resetHint = 0;
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 0) countInt = field.value as bigint;
    else if (field.number === 2 && field.wire === 1) countFloat = field.value as number;
    else if (field.number === 3 && field.wire === 1) sum = field.value as number;
    else if (field.number === 4 && field.wire === 0) schema = Number(zigZag(field.value as bigint));
    else if (field.number === 5 && field.wire === 1) zeroThreshold = field.value as number;
    else if (field.number === 6 && field.wire === 0) zeroCountInt = field.value as bigint;
    else if (field.number === 7 && field.wire === 1) zeroCountFloat = field.value as number;
    else if (field.number === 8 && field.wire === 2) negativeSpans.push(decodeHistogramSpan(field.value as Buffer));
    else if (field.number === 9 || field.number === 10) {
      if (field.number === 9) negativeDeltas.push(...packedVarints(field).map((value) => Number(zigZag(value))));
      else negativeCounts.push(...packedDoubles(field));
    } else if (field.number === 11 && field.wire === 2) positiveSpans.push(decodeHistogramSpan(field.value as Buffer));
    else if (field.number === 12 || field.number === 13) {
      if (field.number === 12) positiveDeltas.push(...packedVarints(field).map((value) => Number(zigZag(value))));
      else positiveCounts.push(...packedDoubles(field));
    } else if (field.number === 14 && field.wire === 0) resetHint = Number(field.value as bigint);
    else if (field.number === 15 && field.wire === 0) timestamp = signedInt64(field.value as bigint);
  }
  const selectedCount = countFloat ?? (countInt === undefined ? 0 : Number(countInt));
  const selectedZeroCount = zeroCountFloat ?? (zeroCountInt === undefined ? 0 : Number(zeroCountInt));
  if (!Number.isSafeInteger(timestamp) || Math.abs(timestamp) > MAX_TIMESTAMP) malformedRemoteWrite("histogram timestamp is outside the supported range");
  if (!Number.isFinite(selectedCount) || selectedCount < 0
    || !Number.isFinite(selectedZeroCount) || selectedZeroCount < 0
    || !Number.isFinite(sum) || !Number.isFinite(zeroThreshold) || zeroThreshold < 0
    || !Number.isInteger(schema) || schema < -4 || schema > 8
    || !Number.isInteger(resetHint) || resetHint < 0 || resetHint > 3) {
    malformedRemoteWrite("histogram fields are outside the supported range");
  }
  const negative = decodeHistogramBuckets(negativeSpans, negativeDeltas, negativeCounts);
  const positive = decodeHistogramBuckets(positiveSpans, positiveDeltas, positiveCounts);
  const bucketTotal = selectedZeroCount + [...negative.counts, ...positive.counts].reduce((total, count) => total + count, 0);
  if (Math.abs(bucketTotal - selectedCount) > Math.max(1e-9, selectedCount * 1e-12)) {
    malformedRemoteWrite("histogram count does not match its bucket counts");
  }
  return {
    value: {
      scale: schema,
      zero: { threshold: zeroThreshold, count: selectedZeroCount },
      positive,
      negative,
      sum,
    },
    timestamp,
    resetHint,
  };
}

function decodeTimeSeries(buffer: Buffer): PrometheusTimeSeries {
  let offset = 0;
  const rawLabels: Buffer[] = [];
  const samples: PrometheusSample[] = [];
  const histograms: PrometheusHistogramSample[] = [];
  const exemplars: PrometheusExemplar[] = [];
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 2) rawLabels.push(field.value as Buffer);
    else if (field.number === 2 && field.wire === 2) samples.push(decodeSample(field.value as Buffer));
    else if (field.number === 3 && field.wire === 2) exemplars.push(decodeExemplar(field.value as Buffer));
    else if (field.number === 4 && field.wire === 2) histograms.push(decodeHistogram(field.value as Buffer));
  }
  const labels = decodeLabels(rawLabels);
  if (labels.__name__ && !METRIC_NAME.test(labels.__name__)) malformedRemoteWrite(`invalid metric name [${labels.__name__}]`);
  return { labels, samples, histograms, exemplars };
}

function decodeMetricMetadata(buffer: Buffer): [string, PrometheusMetricMetadata] | undefined {
  let offset = 0;
  let type = 0;
  let familyName = "";
  let help = "";
  let unit = "";
  while (offset < buffer.length) {
    const field = nextProtoField(buffer, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 0) type = Number(field.value as bigint);
    else if (field.number === 2 && field.wire === 2) familyName = (field.value as Buffer).toString("utf8");
    else if (field.number === 4 && field.wire === 2) help = (field.value as Buffer).toString("utf8");
    else if (field.number === 5 && field.wire === 2) unit = (field.value as Buffer).toString("utf8");
  }
  if (!familyName) return undefined;
  return [familyName, { type: METADATA_TYPES[type] ?? "unknown", help, unit }];
}

export function decodeSnappyBlock(input: Buffer, maxOutputLength: number): Buffer {
  const header = readVarint(input, 0);
  if (header.value > BigInt(maxOutputLength)) throw new ApiError(413, "content_too_large_exception", `decompressed request exceeds ${maxOutputLength} bytes`);
  const expectedLength = Number(header.value);
  const output = Buffer.alloc(expectedLength);
  let inputOffset = header.offset;
  let outputOffset = 0;

  while (inputOffset < input.length && outputOffset < expectedLength) {
    const tag = input[inputOffset++]!;
    const kind = tag & 3;
    let length: number;
    let copyOffset = 0;
    if (kind === 0) {
      const encodedLength = tag >>> 2;
      if (encodedLength < 60) length = encodedLength + 1;
      else {
        const byteCount = encodedLength - 59;
        if (byteCount < 1 || byteCount > 4 || inputOffset + byteCount > input.length) malformedRemoteWrite("invalid Snappy literal length");
        let minusOne = 0;
        for (let index = 0; index < byteCount; index += 1) minusOne += input[inputOffset + index]! * (2 ** (index * 8));
        inputOffset += byteCount;
        length = minusOne + 1;
      }
      if (inputOffset + length > input.length || outputOffset + length > expectedLength) malformedRemoteWrite("Snappy literal exceeds the block length");
      input.copy(output, outputOffset, inputOffset, inputOffset + length);
      inputOffset += length;
      outputOffset += length;
      continue;
    }

    if (kind === 1) {
      if (inputOffset >= input.length) malformedRemoteWrite("truncated Snappy copy-1 tag");
      length = 4 + ((tag >>> 2) & 7);
      copyOffset = ((tag & 0xe0) << 3) | input[inputOffset++]!;
    } else if (kind === 2) {
      if (inputOffset + 2 > input.length) malformedRemoteWrite("truncated Snappy copy-2 tag");
      length = 1 + (tag >>> 2);
      copyOffset = input.readUInt16LE(inputOffset);
      inputOffset += 2;
    } else {
      if (inputOffset + 4 > input.length) malformedRemoteWrite("truncated Snappy copy-4 tag");
      length = 1 + (tag >>> 2);
      copyOffset = input.readUInt32LE(inputOffset);
      inputOffset += 4;
    }
    if (copyOffset === 0 || copyOffset > outputOffset || outputOffset + length > expectedLength) malformedRemoteWrite("Snappy copy points outside the block");
    for (let index = 0; index < length; index += 1) output[outputOffset + index] = output[outputOffset + index - copyOffset]!;
    outputOffset += length;
  }

  if (outputOffset !== expectedLength || inputOffset !== input.length) malformedRemoteWrite("Snappy block length does not match its header");
  return output;
}

export function decodePrometheusRemoteWrite(
  body: Buffer,
  contentType: string | undefined,
  contentEncoding: string | undefined,
  maxOutputLength: number,
): PrometheusWriteRequest {
  const [mediaType, ...rawParameters] = (contentType ?? "").split(";");
  if (mediaType?.trim().toLowerCase() !== "application/x-protobuf") {
    throw new ApiError(415, "unsupported_media_type_exception", "Prometheus remote write requires [application/x-protobuf]");
  }
  const protoParameters = rawParameters.map((parameter) => parameter.trim()).filter((parameter) => /^proto\s*=/i.test(parameter));
  for (const protoParameter of protoParameters) {
    const declaredProto = protoParameter.slice(protoParameter.indexOf("=") + 1).trim().replace(/^"|"$/g, "");
    if (declaredProto !== "prometheus.WriteRequest") {
      throw new ApiError(415, "unsupported_media_type_exception", `unsupported Prometheus protobuf message [${declaredProto}]`);
    }
  }

  const encoding = contentEncoding?.trim().toLowerCase();
  let message = body;
  if (encoding === "snappy") message = decodeSnappyBlock(body, maxOutputLength);
  else if (encoding !== undefined && encoding !== "" && encoding !== "identity") {
    throw new ApiError(415, "unsupported_media_type_exception", `unsupported content encoding [${encoding}]`);
  } else if (body.length > maxOutputLength) {
    throw new ApiError(413, "content_too_large_exception", `request body exceeds ${maxOutputLength} bytes`);
  }

  const timeseries: PrometheusTimeSeries[] = [];
  const metadata = new Map<string, PrometheusMetricMetadata>();
  let offset = 0;
  while (offset < message.length) {
    const field = nextProtoField(message, offset);
    offset = field.offset;
    if (field.number === 1 && field.wire === 2) timeseries.push(decodeTimeSeries(field.value as Buffer));
    else if (field.number === 3 && field.wire === 2) {
      const decoded = decodeMetricMetadata(field.value as Buffer);
      if (decoded) metadata.set(decoded[0], decoded[1]);
    }
  }
  return { timeseries, metadata };
}

export function sanitizePrometheusDataStreamPart(value: string | undefined, fallback: string): string {
  const normalized = (value ?? fallback).toLowerCase()
    .replace(/[^a-z0-9_-]/g, "_")
    .slice(0, 96);
  return normalized || fallback;
}

export function parsePrometheusTime(value: string | undefined, fallback: number): number {
  if (value === undefined || value.length === 0) return fallback;
  if (/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)) {
    const seconds = Number(value);
    const timestamp = seconds * 1000;
    if (Number.isFinite(timestamp) && Math.abs(timestamp) <= MAX_TIMESTAMP) return Math.round(timestamp);
  } else {
    const timestamp = Date.parse(value);
    if (Number.isFinite(timestamp) && Math.abs(timestamp) <= MAX_TIMESTAMP) return timestamp;
  }
  throw badRequest(`invalid Prometheus timestamp [${value}]`);
}

export function parsePrometheusSelector(expression: string): PrometheusSelector {
  let offset = 0;
  const skipWhitespace = (): void => {
    while (/\s/.test(expression[offset] ?? "")) offset += 1;
  };
  const readIdentifier = (pattern: RegExp): string => {
    const match = pattern.exec(expression.slice(offset));
    if (!match || match.index !== 0) throw badRequest(`invalid Prometheus series selector [${expression}]`);
    offset += match[0].length;
    return match[0];
  };
  const readQuotedString = (): string => {
    const start = offset;
    if (expression[offset] !== '"') throw badRequest(`expected a quoted value in Prometheus selector [${expression}]`);
    offset += 1;
    let escaped = false;
    while (offset < expression.length) {
      const character = expression[offset++]!;
      if (escaped) escaped = false;
      else if (character === "\\") escaped = true;
      else if (character === '"') {
        try {
          return JSON.parse(expression.slice(start, offset)) as string;
        } catch {
          throw badRequest(`invalid quoted value in Prometheus selector [${expression}]`);
        }
      }
    }
    throw badRequest(`unterminated quoted value in Prometheus selector [${expression}]`);
  };

  skipWhitespace();
  let metric: string | undefined;
  if (expression[offset] !== "{") metric = readIdentifier(METRIC_NAME);
  skipWhitespace();
  const matchers: PrometheusLabelMatcher[] = [];
  if (expression[offset] === "{") {
    offset += 1;
    skipWhitespace();
    while (offset < expression.length && expression[offset] !== "}") {
      const name = readIdentifier(LABEL_NAME);
      skipWhitespace();
      const operator = (["!=", "=~", "!~", "="] as const).find((candidate) => expression.startsWith(candidate, offset));
      if (!operator) throw badRequest(`expected a matcher operator in Prometheus selector [${expression}]`);
      offset += operator.length;
      skipWhitespace();
      const value = readQuotedString();
      matchers.push({ name, operator, value });
      skipWhitespace();
      if (expression[offset] === ",") {
        offset += 1;
        skipWhitespace();
      } else if (expression[offset] !== "}") {
        throw badRequest(`expected [,] or [}] in Prometheus selector [${expression}]`);
      }
    }
    if (expression[offset] !== "}") throw badRequest(`unterminated Prometheus selector [${expression}]`);
    offset += 1;
  }
  skipWhitespace();
  if (offset !== expression.length || (!metric && matchers.length === 0)) {
    throw badRequest(`invalid Prometheus series selector [${expression}]`);
  }
  for (const matcher of matchers) {
    if (matcher.operator === "=~" || matcher.operator === "!~") {
      try {
        compileSafeRegex(`^(?:${matcher.value})$`);
      } catch {
        throw badRequest(`invalid regular expression [${matcher.value}] in Prometheus selector`);
      }
    }
  }
  return { ...(metric === undefined ? {} : { metric }), matchers };
}

export function prometheusSelectorMatches(labels: Record<string, string>, selector: PrometheusSelector): boolean {
  if (selector.metric !== undefined && labels.__name__ !== selector.metric) return false;
  return selector.matchers.every(({ name, operator, value }) => {
    const actual = labels[name] ?? "";
    if (operator === "=") return actual === value;
    if (operator === "!=") return actual !== value;
    const matches = compileSafeRegex(`^(?:${value})$`).test(actual);
    return operator === "=~" ? matches : !matches;
  });
}

export function encodePrometheusLabelName(name: string): string {
  if (/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(name) && !name.startsWith("U__")) return name;
  const characters = [...name];
  const escapedPrefix = name.startsWith("U__");
  const encoded = characters.map((character, index) => {
    if (escapedPrefix && index === 0) return "_55_";
    if (character === "_") return "__";
    if (/^[a-zA-Z0-9:]$/.test(character)) return character;
    return `_${character.codePointAt(0)!.toString(16)}_`;
  }).join("");
  return `U__${encoded}`;
}

export function decodePrometheusLabelName(name: string): string {
  if (!name.startsWith("U__")) return name;
  const encoded = name.slice(3);
  let result = "";
  for (let offset = 0; offset < encoded.length;) {
    const character = encoded[offset]!;
    if (character !== "_") {
      result += character;
      offset += 1;
      continue;
    }
    if (encoded[offset + 1] === "_") {
      result += "_";
      offset += 2;
      continue;
    }
    const codepoint = /^_([0-9A-Fa-f]{1,6})_/.exec(encoded.slice(offset));
    if (!codepoint) return name;
    const parsed = Number.parseInt(codepoint[1]!, 16);
    if (parsed > 0x10ffff || parsed >= 0xd800 && parsed <= 0xdfff) return name;
    result += String.fromCodePoint(parsed);
    offset += codepoint[0].length;
  }
  return result;
}
