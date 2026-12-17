import { badRequest } from "./errors.js";

export type OtlpLogValue = null | string | number | boolean | OtlpLogValue[] | { [key: string]: OtlpLogValue };

export interface OtlpLogAttributes {
  attributes: Record<string, OtlpLogValue>;
  droppedAttributesCount: number;
}

export interface OtlpLogScope extends OtlpLogAttributes {
  name: string;
  version: string;
  schemaUrl: string;
}

export interface OtlpLogRecord {
  timeUnixNano: bigint;
  observedTimeUnixNano: bigint;
  severityNumber: number;
  severityText: string;
  body?: OtlpLogValue;
  attributes: Record<string, OtlpLogValue>;
  droppedAttributesCount: number;
  flags: number;
  traceId?: string;
  spanId?: string;
  eventName: string;
  resource: OtlpLogAttributes & { schemaUrl: string };
  scope: OtlpLogScope;
}

export interface OtlpSpanEvent {
  timeUnixNano: bigint;
  name: string;
  attributes: Record<string, OtlpLogValue>;
  droppedAttributesCount: number;
}

export interface OtlpSpanLink {
  traceId?: string;
  spanId?: string;
  traceState: string;
  attributes: Record<string, OtlpLogValue>;
  droppedAttributesCount: number;
  flags: number;
}

export interface OtlpSpan {
  traceId?: string;
  spanId?: string;
  traceState: string;
  parentSpanId?: string;
  name: string;
  kind: number;
  startTimeUnixNano: bigint;
  endTimeUnixNano: bigint;
  attributes: Record<string, OtlpLogValue>;
  droppedAttributesCount: number;
  events: OtlpSpanEvent[];
  droppedEventsCount: number;
  links: OtlpSpanLink[];
  droppedLinksCount: number;
  status?: { code: number; message: string };
  type: string;
  flags: number;
  resource: OtlpLogAttributes & { schemaUrl: string };
  scope: OtlpLogScope;
}

export interface DecodedOtlpLogsRequest {
  records: OtlpLogRecord[];
}

export interface DecodedOtlpTracesRequest {
  spans: OtlpSpan[];
}

type ProtoValue = bigint | Buffer;

interface ProtoField {
  number: number;
  wire: number;
  value: ProtoValue;
}

function malformed(message: string): never {
  throw badRequest("invalid OTLP logs/traces protobuf request: " + message);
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

function string(field: ProtoField | undefined): string {
  return bytes(field)?.toString("utf8") ?? "";
}

function unsigned(field: ProtoField | undefined): number {
  if (!field || field.wire !== 0) return 0;
  return Number(field.value as bigint);
}

function fixed32(field: ProtoField | undefined): number {
  return field?.wire === 5 ? (field.value as Buffer).readUInt32LE(0) : 0;
}

function fixed64(field: ProtoField | undefined): bigint {
  return field?.wire === 1 ? (field.value as Buffer).readBigUInt64LE(0) : 0n;
}

function signedVarint(value: bigint): bigint {
  return value >= (1n << 63n) ? value - (1n << 64n) : value;
}

function anyValue(buffer: Buffer, depth = 0): OtlpLogValue {
  if (depth > 16) malformed("attribute nesting exceeds the supported depth");
  const fields = readFields(buffer);
  const value = fields.find((field) => [1, 2, 3, 4, 5, 6, 7].includes(field.number));
  if (!value) return null;
  if (value.number === 1 && value.wire === 2) return (value.value as Buffer).toString("utf8");
  if (value.number === 2 && value.wire === 0) return (value.value as bigint) !== 0n;
  if (value.number === 3 && value.wire === 0) return Number(signedVarint(value.value as bigint));
  if (value.number === 4 && value.wire === 1) return (value.value as Buffer).readDoubleLE(0);
  if (value.number === 5 && value.wire === 2) {
    return matching(readFields(value.value as Buffer), 1).map((entry) => {
      const encoded = bytes(entry);
      return encoded === undefined ? null : anyValue(encoded, depth + 1);
    });
  }
  if (value.number === 6 && value.wire === 2) return decodeAttributes(value.value as Buffer, depth + 1);
  if (value.number === 7 && value.wire === 2) return (value.value as Buffer).toString("base64");
  return null;
}

function decodeKeyValue(buffer: Buffer, depth = 0): [string, OtlpLogValue] {
  const fields = readFields(buffer);
  const key = string(first(fields, 1));
  const encoded = bytes(first(fields, 2));
  return [key, encoded === undefined ? null : anyValue(encoded, depth + 1)];
}

function decodeAttributes(buffer: Buffer, depth = 0): Record<string, OtlpLogValue> {
  if (depth > 16) malformed("attribute nesting exceeds the supported depth");
  const result: Record<string, OtlpLogValue> = Object.create(null) as Record<string, OtlpLogValue>;
  for (const field of matching(readFields(buffer), 1)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded, depth);
    if (key) result[key] = value;
  }
  return result;
}

function decodeResource(buffer: Buffer | undefined, schemaUrl: string): OtlpLogAttributes & { schemaUrl: string } {
  if (!buffer) return { attributes: Object.create(null) as Record<string, OtlpLogValue>, droppedAttributesCount: 0, schemaUrl };
  const fields = readFields(buffer);
  const attributes = bytes(first(fields, 1));
  return {
    attributes: attributes ? decodeAttributes(attributes) : Object.create(null) as Record<string, OtlpLogValue>,
    droppedAttributesCount: unsigned(first(fields, 2)),
    schemaUrl,
  };
}

function decodeScope(buffer: Buffer | undefined, schemaUrl: string): OtlpLogScope {
  if (!buffer) return { name: "", version: "", attributes: Object.create(null) as Record<string, OtlpLogValue>, droppedAttributesCount: 0, schemaUrl };
  const fields = readFields(buffer);
  const attributes: Record<string, OtlpLogValue> = Object.create(null) as Record<string, OtlpLogValue>;
  for (const field of matching(fields, 3)) {
    const encoded = bytes(field);
    if (encoded === undefined) continue;
    const [key, value] = decodeKeyValue(encoded);
    if (key) attributes[key] = value;
  }
  return {
    name: string(first(fields, 1)),
    version: string(first(fields, 2)),
    attributes,
    droppedAttributesCount: unsigned(first(fields, 4)),
    schemaUrl,
  };
}

function optionalHex(field: ProtoField | undefined): string | undefined {
  const value = bytes(field);
  return value && value.length > 0 ? value.toString("hex") : undefined;
}

function decodeLogRecord(
  buffer: Buffer,
  resource: OtlpLogAttributes & { schemaUrl: string },
  scope: OtlpLogScope,
): OtlpLogRecord {
  const fields = readFields(buffer);
  const bodyBuffer = bytes(first(fields, 5));
  return {
    timeUnixNano: fixed64(first(fields, 1)),
    observedTimeUnixNano: fixed64(first(fields, 11)),
    severityNumber: unsigned(first(fields, 2)),
    severityText: string(first(fields, 3)),
    ...(bodyBuffer === undefined ? {} : { body: anyValue(bodyBuffer) }),
    attributes: decodeAttributes(Buffer.concat(matching(fields, 6).map((field) => encodeKeyValueField(field)))),
    droppedAttributesCount: unsigned(first(fields, 7)),
    flags: fixed32(first(fields, 8)),
    ...(optionalHex(first(fields, 9)) ? { traceId: optionalHex(first(fields, 9))! } : {}),
    ...(optionalHex(first(fields, 10)) ? { spanId: optionalHex(first(fields, 10))! } : {}),
    eventName: string(first(fields, 12)),
    resource,
    scope,
  };
}

function encodeKeyValueField(field: ProtoField): Buffer {
  const value = bytes(field);
  if (!value) return Buffer.alloc(0);
  const tag = encodeVarint((1 << 3) | 2);
  return Buffer.concat([tag, encodeVarint(value.length), value]);
}

function decodeEvent(buffer: Buffer): OtlpSpanEvent {
  const fields = readFields(buffer);
  return {
    timeUnixNano: fixed64(first(fields, 1)),
    name: string(first(fields, 2)),
    attributes: decodeAttributes(Buffer.concat(matching(fields, 3).map(encodeKeyValueField))),
    droppedAttributesCount: unsigned(first(fields, 4)),
  };
}

function decodeLink(buffer: Buffer): OtlpSpanLink {
  const fields = readFields(buffer);
  return {
    ...(optionalHex(first(fields, 1)) ? { traceId: optionalHex(first(fields, 1))! } : {}),
    ...(optionalHex(first(fields, 2)) ? { spanId: optionalHex(first(fields, 2))! } : {}),
    traceState: string(first(fields, 3)),
    attributes: decodeAttributes(Buffer.concat(matching(fields, 4).map(encodeKeyValueField))),
    droppedAttributesCount: unsigned(first(fields, 5)),
    flags: fixed32(first(fields, 6)),
  };
}

function decodeSpan(
  buffer: Buffer,
  resource: OtlpLogAttributes & { schemaUrl: string },
  scope: OtlpLogScope,
): OtlpSpan {
  const fields = readFields(buffer);
  const statusBuffer = bytes(first(fields, 15));
  const statusFields = statusBuffer === undefined ? [] : readFields(statusBuffer);
  const parentSpanId = optionalHex(first(fields, 4));
  return {
    ...(optionalHex(first(fields, 1)) ? { traceId: optionalHex(first(fields, 1))! } : {}),
    ...(optionalHex(first(fields, 2)) ? { spanId: optionalHex(first(fields, 2))! } : {}),
    traceState: string(first(fields, 3)),
    ...(parentSpanId ? { parentSpanId } : {}),
    name: string(first(fields, 5)),
    kind: unsigned(first(fields, 6)),
    startTimeUnixNano: fixed64(first(fields, 7)),
    endTimeUnixNano: fixed64(first(fields, 8)),
    attributes: decodeAttributes(Buffer.concat(matching(fields, 9).map(encodeKeyValueField))),
    droppedAttributesCount: unsigned(first(fields, 10)),
    events: matching(fields, 11).flatMap((field) => {
      const encoded = bytes(field);
      return encoded === undefined ? [] : [decodeEvent(encoded)];
    }),
    droppedEventsCount: unsigned(first(fields, 12)),
    links: matching(fields, 13).flatMap((field) => {
      const encoded = bytes(field);
      return encoded === undefined ? [] : [decodeLink(encoded)];
    }),
    droppedLinksCount: unsigned(first(fields, 14)),
    ...(statusBuffer === undefined ? {} : { status: { code: unsigned(first(statusFields, 3)), message: string(first(statusFields, 2)) } }),
    type: string(first(fields, 17)),
    flags: fixed32(first(fields, 16)),
    resource,
    scope,
  };
}

export function decodeOtlpLogsRequest(buffer: Buffer): DecodedOtlpLogsRequest {
  const records: OtlpLogRecord[] = [];
  for (const resourceField of matching(readFields(buffer), 1)) {
    const resourceBuffer = bytes(resourceField);
    if (resourceBuffer === undefined) continue;
    const resourceFields = readFields(resourceBuffer);
    const resource = decodeResource(bytes(first(resourceFields, 1)), string(first(resourceFields, 3)));
    for (const scopeField of matching(resourceFields, 2)) {
      const scopeBuffer = bytes(scopeField);
      if (scopeBuffer === undefined) continue;
      const scopeFields = readFields(scopeBuffer);
      const scope = decodeScope(bytes(first(scopeFields, 1)), string(first(scopeFields, 3)));
      for (const recordField of matching(scopeFields, 2)) {
        const record = bytes(recordField);
        if (record !== undefined) records.push(decodeLogRecord(record, resource, scope));
      }
    }
  }
  return { records };
}

export function decodeOtlpTracesRequest(buffer: Buffer): DecodedOtlpTracesRequest {
  const spans: OtlpSpan[] = [];
  for (const resourceField of matching(readFields(buffer), 1)) {
    const resourceBuffer = bytes(resourceField);
    if (resourceBuffer === undefined) continue;
    const resourceFields = readFields(resourceBuffer);
    const resource = decodeResource(bytes(first(resourceFields, 1)), string(first(resourceFields, 3)));
    for (const scopeField of matching(resourceFields, 2)) {
      const scopeBuffer = bytes(scopeField);
      if (scopeBuffer === undefined) continue;
      const scopeFields = readFields(scopeBuffer);
      const scope = decodeScope(bytes(first(scopeFields, 1)), string(first(scopeFields, 3)));
      for (const spanField of matching(scopeFields, 2)) {
        const span = bytes(spanField);
        if (span !== undefined) spans.push(decodeSpan(span, resource, scope));
      }
    }
  }
  return { spans };
}

function encodeVarint(value: number): Buffer {
  let remaining = BigInt(value);
  const output: number[] = [];
  while (remaining > 0x7fn) {
    output.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  output.push(Number(remaining));
  return Buffer.from(output);
}
