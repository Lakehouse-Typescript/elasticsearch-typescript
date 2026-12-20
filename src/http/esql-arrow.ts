import {
  Binary,
  Bool,
  Field,
  Float32,
  Float64,
  Int32,
  Int64,
  List,
  Null,
  RecordBatch,
  Schema,
  Struct,
  Table,
  TimestampMillisecond,
  TimestampNanosecond,
  Uint64,
  Utf8,
  makeData,
  tableToIPC,
  vectorFromArray,
  type DataType,
  type Vector,
} from "apache-arrow";
import { isIP } from "node:net";
import { badRequest } from "../core/errors.js";
import type { EsqlResult } from "../core/esql.js";

interface ArrowColumnType {
  type: DataType;
  convert: (value: unknown) => unknown;
  extension?: string;
}

const makeVectorFromValues = vectorFromArray as unknown as (values: readonly unknown[], type: DataType) => Vector;

function unsupportedType(type: string): never {
  throw badRequest(`ES|QL type [${type}] is not supported by the Arrow format`);
}

function toBigInt(value: unknown, type: string): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^-?\d+$/.test(value)) return BigInt(value);
  return unsupportedType(type);
}

function toDate(value: unknown, type: string): Date {
  const date = value instanceof Date ? new Date(value.getTime())
    : typeof value === "number" ? new Date(value)
      : typeof value === "string" ? new Date(value) : undefined;
  if (!date || Number.isNaN(date.getTime())) return unsupportedType(type);
  return date;
}

function toEpochNanoseconds(value: unknown, type: string): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value) * 1_000_000n;
  if (typeof value !== "string") return unsupportedType(type);
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:?\d{2})$/.exec(value);
  if (!match) {
    const milliseconds = Date.parse(value);
    if (!Number.isFinite(milliseconds)) return unsupportedType(type);
    return BigInt(milliseconds) * 1_000_000n;
  }
  const wholeSecond = Date.parse(`${match[1]}${match[3]}`);
  if (!Number.isFinite(wholeSecond)) return unsupportedType(type);
  const fraction = BigInt((match[2] ?? "").padEnd(9, "0"));
  return BigInt(wholeSecond) * 1_000_000n + fraction;
}

function ipv4Bytes(address: string): Uint8Array {
  return Uint8Array.from(address.split(".").map((part) => Number(part)));
}

function ipBytes(value: unknown, type: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (Array.isArray(value) && value.every((part) => Number.isInteger(part) && part >= 0 && part <= 255)) {
    return Uint8Array.from(value as number[]);
  }
  if (typeof value !== "string") return unsupportedType(type);
  const address = value.split("%")[0]!;
  if (isIP(address) === 4) return ipv4Bytes(address);
  if (isIP(address) !== 6) return unsupportedType(type);
  let normalized = address.toLowerCase();
  if (normalized.includes(".")) {
    const lastColon = normalized.lastIndexOf(":");
    const ipv4 = ipv4Bytes(normalized.slice(lastColon + 1));
    const high = ((ipv4[0]! << 8) | ipv4[1]!).toString(16);
    const low = ((ipv4[2]! << 8) | ipv4[3]!).toString(16);
    normalized = `${normalized.slice(0, lastColon + 1)}${high}:${low}`;
  }
  const halves = normalized.split("::");
  const left = halves[0] ? halves[0].split(":") : [];
  const right = halves.length > 1 && halves[1] ? halves[1].split(":") : [];
  const missing = 8 - left.length - right.length;
  const groups = halves.length > 1 ? [...left, ...Array(Math.max(0, missing)).fill("0"), ...right] : left;
  if (groups.length !== 8) return unsupportedType(type);
  const bytes = new Uint8Array(16);
  groups.forEach((group, position) => {
    const segment = Number.parseInt(group, 16);
    bytes[position * 2] = segment >>> 8;
    bytes[position * 2 + 1] = segment & 0xff;
  });
  if (bytes.slice(0, 10).every((byte) => byte === 0) && bytes[10] === 0xff && bytes[11] === 0xff) return bytes.slice(12);
  return bytes;
}

function binaryValue(value: unknown, type: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (Array.isArray(value) && value.every((part) => Number.isInteger(part) && part >= 0 && part <= 255)) {
    return Uint8Array.from(value as number[]);
  }
  if (type === "ip") return ipBytes(value, type);
  if (type === "_tsid" && typeof value === "string" && /^[\da-f]+$/i.test(value)) {
    return Uint8Array.from(value.match(/.{1,2}/g)!.map((byte) => Number.parseInt(byte, 16)));
  }
  return unsupportedType(type);
}

function rangeBounds(value: unknown, type: string): { from: unknown; to: unknown } {
  if (typeof value === "object" && value !== null) {
    const candidate = value as Record<string, unknown>;
    if (Object.hasOwn(candidate, "from") && Object.hasOwn(candidate, "to")) {
      return { from: candidate.from, to: candidate.to };
    }
  }
  if (typeof value === "string") {
    const separator = value.indexOf("..");
    if (separator >= 0) return { from: value.slice(0, separator), to: value.slice(separator + 2) };
  }
  return unsupportedType(type);
}

function arrowType(type: string): ArrowColumnType {
  switch (type) {
    case "boolean": return { type: new Bool(), convert: (value) => Boolean(value) };
    case "integer":
    case "counter_integer": return { type: new Int32(), convert: (value) => Number(value) };
    case "long":
    case "counter_long":
    case "geohash":
    case "geotile":
    case "geohex": return { type: new Int64(), convert: (value) => toBigInt(value, type) };
    case "unsigned_long": return { type: new Uint64(), convert: (value) => toBigInt(value, type) };
    case "double":
    case "counter_double": return { type: new Float64(), convert: (value) => Number(value) };
    case "date":
    case "datetime": return { type: new TimestampMillisecond(), convert: (value) => toDate(value, type) };
    case "date_nanos": return { type: new TimestampNanosecond(), convert: (value) => toEpochNanoseconds(value, type) };
    case "keyword":
    case "text":
    case "version": return { type: new Utf8(), convert: (value) => String(value) };
    case "_source":
    case "flattened": return {
      type: new Utf8(),
      convert: (value) => typeof value === "string" ? value : JSON.stringify(value),
      extension: "arrow.json",
    };
    case "ip":
    case "_tsid":
      return { type: new Binary(), convert: (value) => binaryValue(value, type) };
    case "dense_vector":
      return { type: new Float32(), convert: (value) => Number(value) };
    case "date_range": {
      const type = new TimestampMillisecond();
      return {
        type: new Struct([new Field("from", type, true), new Field("to", type, true)]),
        convert: (value) => {
          const bounds = rangeBounds(value, "date_range");
          return {
            from: bounds.from === null || bounds.from === "" ? null : toDate(bounds.from, "date_range"),
            to: bounds.to === null || bounds.to === "" ? null : toDate(bounds.to, "date_range"),
          };
        },
      };
    }
    case "double_range":
      return {
        type: new Struct([new Field("from", new Float64(), true), new Field("to", new Float64(), true)]),
        convert: (value) => {
          const bounds = rangeBounds(value, "double_range");
          return {
            from: bounds.from === null || bounds.from === "" ? null : Number(bounds.from),
            to: bounds.to === null || bounds.to === "" ? null : Number(bounds.to),
          };
        },
      };
    case "null":
    case "unsupported": return { type: new Null(), convert: () => null };
    default: return unsupportedType(type);
  }
}

function convertValue(value: unknown, type: string, convert: (value: unknown) => unknown): unknown {
  if (value === null || value === undefined) return null;
  if (type === "_source" || type === "flattened") return convert(value);
  return convert(value);
}

export function encodeEsqlArrow(result: Pick<EsqlResult, "columns" | "values">): Buffer {
  const fields: Field[] = [];
  const vectors: Vector[] = [];
  result.columns.forEach((column, position) => {
    const type = column.type.toLowerCase();
    const mapping = arrowType(type);
    const values = result.values.map((row) => row[position] ?? null);
    const multiValued = type === "dense_vector" || values.some(Array.isArray);
    const metadata = new Map<string, string>([["elastic:type", type]]);
    if (mapping.extension) {
      metadata.set("ARROW:extension:name", mapping.extension);
      metadata.set("ARROW:extension:metadata", "");
    }
    const fieldType = multiValued
      ? new List(new Field("$data$", mapping.type, false, new Map(metadata)))
      : mapping.type;
    fields.push(new Field(column.name, fieldType, true, metadata));
    const encodedValues = values.map((value) => {
      if (value === null || value === undefined) return null;
      if (multiValued) {
        const entries = Array.isArray(value) ? value : [value];
        return entries.map((entry) => convertValue(entry, type, mapping.convert));
      }
      return convertValue(value, type, mapping.convert);
    });
    vectors.push(makeVectorFromValues(encodedValues, fieldType));
  });

  const schema = new Schema(fields);
  const data = makeData({
    type: new Struct(fields),
    length: result.values.length,
    children: vectors.map((vector) => vector.data[0]!),
  });
  const batch = new RecordBatch(schema, data);
  return Buffer.from(tableToIPC(new Table([batch]), "stream"));
}
