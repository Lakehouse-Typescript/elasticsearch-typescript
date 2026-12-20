import type { EqlEventHit, EqlSearchOptions, EqlSearchResult, EqlSequenceHit } from "./eql.js";
import { decodeTransportVInt, type ElasticsearchTransportPacket } from "./transport-wire.js";

export const EQL_SEARCH_ACTION = "indices:data/read/eql";

const MINIMUM_REMOTE_EQL_TRANSPORT_VERSION = 9_610_006;
const INDICES_OPTIONS_RESOLUTION_MODE_TRANSPORT_VERSION = 9_192_000;
const WILDCARD_FORCE_STRING_MATCH_TRANSPORT_VERSION = 9_119_000;
const DEFAULT_REGEXP_FLAGS_VALUE = 0x1_00ff;
const MAX_COLLECTION_SIZE = 1_000_000;

function encodeVInt(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new RangeError("EQL transport integer must be a non-negative signed 32-bit integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining % 0x80) | 0x80);
    remaining = Math.floor(remaining / 0x80);
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("EQL transport long must be a non-negative signed 64-bit integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeZLong(value: bigint): Buffer {
  return encodeVLong(value >= 0n ? value * 2n : -value * 2n - 1n);
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeVInt(bytes.length), bytes]);
}

function encodeOptionalString(value: string | undefined): Buffer {
  return value === undefined
    ? Buffer.from([0])
    : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

function encodeOptionalBoolean(value: boolean | undefined): Buffer {
  return Buffer.from([value === undefined ? 2 : value ? 1 : 0]);
}

function encodeOptionalFloat(value: number | undefined): Buffer {
  return value === undefined
    ? Buffer.from([0])
    : Buffer.concat([Buffer.from([1]), encodeFloat(value)]);
}

function encodeEnumSet(ordinals: number[]): Buffer {
  return Buffer.concat([encodeVInt(ordinals.length), ...ordinals.map(encodeVInt)]);
}

function encodeInt(value: number): Buffer {
  if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new RangeError("EQL transport integer must fit in a signed 32-bit value");
  }
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32BE(value);
  return bytes;
}

function encodeLong(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(value);
  return bytes;
}

function encodeGenericValue(value: unknown): Buffer {
  if (value === null || value === undefined) return Buffer.from([0xff]);
  if (typeof value === "string") return Buffer.concat([Buffer.from([0]), encodeString(value)]);
  if (typeof value === "boolean") return Buffer.from([5, value ? 1 : 0]);
  if (typeof value === "bigint") return Buffer.concat([Buffer.from([2]), encodeLong(value)]);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("EQL transport values must be finite numbers");
    if (Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff) {
      return Buffer.concat([Buffer.from([1]), encodeInt(value)]);
    }
    if (Number.isSafeInteger(value)) return Buffer.concat([Buffer.from([2]), encodeLong(BigInt(value))]);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleBE(value);
    return Buffer.concat([Buffer.from([4]), bytes]);
  }
  if (Buffer.isBuffer(value)) {
    return Buffer.concat([Buffer.from([6]), encodeVInt(value.length), value]);
  }
  if (value instanceof Date) {
    return Buffer.concat([Buffer.from([12]), encodeLong(BigInt(value.getTime()))]);
  }
  if (Array.isArray(value)) {
    return Buffer.concat([Buffer.from([7]), encodeVInt(value.length), ...value.map(encodeGenericValue)]);
  }
  if (typeof value === "object") {
    const entries = Object.entries(value);
    return Buffer.concat([
      Buffer.from([10]),
      encodeVInt(entries.length),
      ...entries.flatMap(([key, entry]) => [encodeGenericValue(key), encodeGenericValue(entry)]),
    ]);
  }
  throw new TypeError(`EQL transport cannot encode value type [${typeof value}]`);
}

function encodeGenericMap(value: Record<string, unknown>): Buffer {
  return encodeGenericValue(value);
}

function fetchFields(value: unknown): Array<{ field: string; format?: string; includeUnmapped?: boolean }> {
  if (value === undefined) return [];
  const fields = Array.isArray(value) ? value : [value];
  return fields.map((raw) => {
    if (typeof raw === "string") return { field: raw };
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      throw new TypeError("EQL [fields] must contain field names or field objects");
    }
    const field = (raw as Record<string, unknown>).field;
    const format = (raw as Record<string, unknown>).format;
    const includeUnmapped = (raw as Record<string, unknown>).include_unmapped;
    if (typeof field !== "string" || (format !== undefined && typeof format !== "string")
      || (includeUnmapped !== undefined && typeof includeUnmapped !== "boolean")) {
      throw new TypeError("EQL [fields] contains an invalid field object");
    }
    return {
      field,
      ...(format === undefined ? {} : { format }),
      ...(includeUnmapped === undefined ? {} : { includeUnmapped }),
    };
  });
}

function indexOptions(options: EqlSearchOptions, transportVersion: number): Buffer {
  const configured = options.index_options ?? {};
  const flags = [
    ...(configured.ignoreUnavailable !== false ? [0] : []),
    ...(configured.allowNoIndices !== false ? [2] : []),
    7,
  ];
  const wildcards = [
    ...(configured.expandOpen !== false ? [0] : []),
    ...(configured.expandClosed ? [1] : []),
    ...(configured.expandHidden ? [2] : []),
  ];
  return Buffer.concat([
    encodeEnumSet(flags),
    encodeEnumSet(wildcards),
    ...(transportVersion >= INDICES_OPTIONS_RESOLUTION_MODE_TRANSPORT_VERSION ? [Buffer.from([0])] : []),
  ]);
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) && !Buffer.isBuffer(value)
    ? value as Record<string, unknown>
    : undefined;
}

function encodeFloat(value: number): Buffer {
  if (!Number.isFinite(value)) throw new TypeError("EQL filter boost must be a finite number");
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeFloatBE(value);
  return bytes;
}

function encodeQueryValue(value: unknown): Buffer {
  if (typeof value === "string") {
    const bytes = Buffer.from(value, "utf8");
    return Buffer.concat([Buffer.from([21]), encodeVInt(bytes.length), bytes]);
  }
  return encodeGenericValue(value);
}

function queryMetadata(body: Record<string, unknown>): { boost: number; name?: string } {
  const boost = body.boost === undefined ? 1 : body.boost;
  const name = body._name;
  if (typeof boost !== "number" || !Number.isFinite(boost) || (name !== undefined && typeof name !== "string")) {
    throw new TypeError("EQL filter query has invalid [boost] or [_name]");
  }
  return { boost, ...(name === undefined ? {} : { name }) };
}

function assertOnlyQueryOptions(body: Record<string, unknown>, allowed: string[], type: string): void {
  const unsupported = Object.keys(body).find((key) => !allowed.includes(key));
  if (unsupported !== undefined) throw new TypeError(`EQL filter query [${type}] does not support [${unsupported}]`);
}

function queryFieldDefinition(
  body: Record<string, unknown>,
  type: string,
  valueKeys: string[],
  allowedOptions: string[],
): { field: string; value: unknown; options: Record<string, unknown>; boost: number; name?: string } {
  const fields = Object.entries(body).filter(([key]) => key !== "boost" && key !== "_name");
  if (fields.length !== 1) throw new TypeError(`EQL ${type} filters require one field`);
  const [field, rawValue] = fields[0]!;
  if (field.length === 0) throw new TypeError(`EQL ${type} filters require a non-empty field`);
  const options = objectRecord(rawValue) ?? {};
  if (Object.keys(options).length > 0) assertOnlyQueryOptions(options, allowedOptions, type);
  const selectedKeys = valueKeys.filter((key) => Object.hasOwn(options, key));
  if (options && Object.keys(options).length > 0 && selectedKeys.length !== 1) {
    throw new TypeError(`EQL ${type} filters require one [${valueKeys.join(" or ")}] value`);
  }
  const value = selectedKeys.length === 1 ? options[selectedKeys[0]!] : rawValue;
  if (value === undefined || value === null || Array.isArray(value)) {
    throw new TypeError(`EQL ${type} filters require one value`);
  }
  const metadata = queryMetadata({ ...body, ...options });
  return { field, value, options, ...metadata };
}

function queryTextValue(value: unknown, type: string): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  if (typeof value === "boolean") return String(value);
  throw new TypeError(`EQL ${type} filter values must be strings or scalar values`);
}

function encodeRegexpFlags(options: Record<string, unknown>): number {
  const rawFlags = options.flags;
  const rawValue = options.flags_value;
  if (rawFlags !== undefined && rawValue !== undefined) {
    throw new TypeError("EQL regexp filters cannot include both [flags] and [flags_value]");
  }
  if (rawValue !== undefined) {
    if (typeof rawValue !== "number" || !Number.isSafeInteger(rawValue) || rawValue < 0 || rawValue > 0x7fff_ffff) {
      throw new TypeError("EQL regexp filter [flags_value] must be a non-negative 32-bit integer");
    }
    return rawValue;
  }
  if (rawFlags === undefined) return DEFAULT_REGEXP_FLAGS_VALUE;
  if (rawFlags === null || rawFlags === "") return 0xff;
  if (typeof rawFlags !== "string") throw new TypeError("EQL regexp filter [flags] must be a string");
  const flagValues: Record<string, number> = {
    INTERSECTION: 0x0001,
    EMPTY: 0x0004,
    ANYSTRING: 0x0008,
    INTERVAL: 0x0020,
    COMPLEMENT: 0x1_0000,
  };
  let flags = 0;
  for (const rawFlag of rawFlags.split("|")) {
    if (rawFlag.length === 0) continue;
    const flag = rawFlag.toUpperCase();
    if (flag === "ALL") return DEFAULT_REGEXP_FLAGS_VALUE;
    if (flag === "NONE") continue;
    const flagValue = flagValues[flag];
    if (flagValue === undefined) throw new TypeError(`EQL regexp filter has unknown flag [${rawFlag}]`);
    flags |= flagValue;
  }
  return flags;
}

function regexpFlagsForQuery(flagsValue: number): string {
  if (flagsValue === DEFAULT_REGEXP_FLAGS_VALUE) return "ALL";
  const flags: string[] = [];
  const knownFlags: Array<[string, number]> = [
    ["INTERSECTION", 0x0001],
    ["EMPTY", 0x0004],
    ["ANYSTRING", 0x0008],
    ["INTERVAL", 0x0020],
    ["COMPLEMENT", 0x1_0000],
  ];
  for (const [name, flag] of knownFlags) if ((flagsValue & flag) !== 0) flags.push(name);
  return flags.length === 0 ? "NONE" : flags.join("|");
}

function fuzzyOptions(value: unknown): { value: string; low?: number; high?: number } {
  if (typeof value === "number") {
    if (!Number.isInteger(value) || value < 0 || value > 2) {
      throw new TypeError("EQL fuzzy filter [fuzziness] must be 0, 1, 2, or AUTO");
    }
    return { value: String(value) };
  }
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError("EQL fuzzy filter [fuzziness] must be 0, 1, 2, or AUTO");
  }
  const normalized = value.toUpperCase();
  if (normalized === "AUTO") return { value: normalized };
  const customAuto = /^AUTO:(\d+),(\d+)$/.exec(normalized);
  if (customAuto) {
    const low = Number(customAuto[1]);
    const high = Number(customAuto[2]);
    if (low > high || high > 0x7fff_ffff) throw new TypeError("EQL fuzzy filter [fuzziness] has invalid AUTO bounds");
    return low === 3 && high === 6 ? { value: "AUTO" } : { value: "AUTO", low, high };
  }
  const parsed = Number(normalized);
  if (!Number.isFinite(parsed) || !Number.isInteger(parsed) || parsed < 0 || parsed > 2) {
    throw new TypeError("EQL fuzzy filter [fuzziness] must be 0, 1, 2, or AUTO");
  }
  return { value: String(parsed) };
}

function matchOptionalFuzziness(options: Record<string, unknown>): Buffer {
  if (!Object.hasOwn(options, "fuzziness")) return Buffer.from([0]);
  const fuzziness = fuzzyOptions(options.fuzziness);
  return Buffer.concat([
    Buffer.from([1]), encodeString(fuzziness.value), Buffer.from([fuzziness.low === undefined ? 0 : 1]),
    ...(fuzziness.low === undefined ? [] : [encodeVInt(fuzziness.low), encodeVInt(fuzziness.high!)]),
  ]);
}

function encodeFuzziness(value: unknown): Buffer {
  const fuzziness = fuzzyOptions(value);
  return Buffer.concat([
    encodeString(fuzziness.value), Buffer.from([fuzziness.low === undefined ? 0 : 1]),
    ...(fuzziness.low === undefined ? [] : [encodeVInt(fuzziness.low), encodeVInt(fuzziness.high!)]),
  ]);
}

function matchOperator(options: Record<string, unknown>, type: string, key = "operator"): Buffer {
  const operator = options[key] ?? "or";
  if (typeof operator !== "string") throw new TypeError(`EQL ${type} filter [${key}] must be [or] or [and]`);
  const normalized = operator.toLowerCase();
  if (normalized === "or") return Buffer.from([0]);
  if (normalized === "and") return Buffer.from([1]);
  throw new TypeError(`EQL ${type} filter [${key}] must be [or] or [and]`);
}

function matchOptionalText(options: Record<string, unknown>, key: string, type: string): Buffer {
  const value = options[key];
  if (value === undefined || value === null) return Buffer.from([0]);
  return encodeOptionalString(queryTextValue(value, type));
}

function matchOptionalAnalyzer(options: Record<string, unknown>, type: string): Buffer {
  const analyzer = options.analyzer;
  if (analyzer === undefined || analyzer === null) return Buffer.from([0]);
  if (typeof analyzer !== "string") throw new TypeError(`EQL ${type} filter [analyzer] must be a string`);
  return encodeOptionalString(analyzer);
}

function matchZeroTermsQuery(options: Record<string, unknown>, type: string): Buffer {
  const zeroTermsQuery = options.zero_terms_query ?? "none";
  if (typeof zeroTermsQuery !== "string") throw new TypeError(`EQL ${type} filter [zero_terms_query] must be [none] or [all]`);
  const normalized = zeroTermsQuery.toLowerCase();
  if (normalized === "none") return Buffer.from([0]);
  if (normalized === "all") return Buffer.from([1]);
  throw new TypeError(`EQL ${type} filter [zero_terms_query] must be [none] or [all]`);
}

function matchIntegerOption(
  options: Record<string, unknown>,
  key: string,
  fallback: number,
  minimum: number,
  type: string,
): number {
  const value = Object.hasOwn(options, key) ? options[key] : fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < minimum || value > 0x7fff_ffff) {
    throw new TypeError(`EQL ${type} filter [${key}] must be an integer greater than or equal to [${minimum}]`);
  }
  return value;
}

function matchBooleanOption(options: Record<string, unknown>, key: string, fallback: boolean, type: string): boolean {
  const value = Object.hasOwn(options, key) ? options[key] : fallback;
  if (typeof value !== "boolean") throw new TypeError(`EQL ${type} filter [${key}] must be a boolean`);
  return value;
}

function optionalBooleanOption(options: Record<string, unknown>, key: string, type: string): boolean | undefined {
  const value = options[key];
  if (value === undefined) return undefined;
  if (typeof value !== "boolean") throw new TypeError(`EQL ${type} filter [${key}] must be a boolean`);
  return value;
}

function queryTypeOrdinal(value: unknown, type: string, fallback: string): number {
  const queryType = value === undefined ? fallback : value;
  if (typeof queryType !== "string") throw new TypeError(`EQL ${type} filter [type] must be a string`);
  const ordinals: Record<string, number> = {
    best_fields: 0,
    boolean: 0,
    most_fields: 1,
    cross_fields: 2,
    phrase: 3,
    phrase_prefix: 4,
    bool_prefix: 5,
  };
  const ordinal = ordinals[queryType.toLowerCase()];
  if (ordinal === undefined) throw new TypeError(`EQL ${type} filter has unsupported [type] [${queryType}]`);
  return ordinal;
}

function arrayFieldBoostEntries(options: Record<string, unknown>, type: string, minimumBoost: number): Array<{ field: string; boost: number }> {
  if (options.fields === undefined) return [];
  if (!Array.isArray(options.fields)) throw new TypeError(`EQL ${type} filter [fields] must be an array of strings`);
  return queryFieldBoostEntries(options.fields, type, minimumBoost);
}

const simpleQueryStringFlagValues: Record<string, number> = {
  AND: 1 << 0,
  NOT: 1 << 1,
  OR: 1 << 2,
  PREFIX: 1 << 3,
  PHRASE: 1 << 4,
  PRECEDENCE: 1 << 5,
  ESCAPE: 1 << 6,
  WHITESPACE: 1 << 7,
  FUZZY: 1 << 8,
  NEAR: 1 << 9,
  SLOP: 1 << 9,
};

function simpleQueryStringFlags(value: unknown): number {
  if (value === undefined || value === null || value === "") return -1;
  if (typeof value === "number") {
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
      throw new TypeError("EQL simple_query_string filter [flags] must be a 32-bit integer or flag string");
    }
    return value < 0 ? -1 : value;
  }
  if (typeof value !== "string") throw new TypeError("EQL simple_query_string filter [flags] must be a string");
  let flags = 0;
  for (const rawFlag of value.split("|")) {
    if (rawFlag.length === 0) continue;
    const flag = rawFlag.toUpperCase();
    if (flag === "ALL") return -1;
    if (flag === "NONE") return 0;
    const flagValue = simpleQueryStringFlagValues[flag];
    if (flagValue === undefined) throw new TypeError(`EQL simple_query_string filter has unknown flag [${rawFlag}]`);
    flags |= flagValue;
  }
  return flags;
}

function simpleQueryStringFlagsText(flags: number): string | number | undefined {
  if (flags < 0) return undefined;
  if (flags === 0) return "NONE";
  const names = ["AND", "NOT", "OR", "PREFIX", "PHRASE", "PRECEDENCE", "ESCAPE", "WHITESPACE", "FUZZY", "NEAR"];
  const knownMask = Object.values(simpleQueryStringFlagValues).reduce((combined, flag) => combined | flag, 0);
  if ((flags & ~knownMask) !== 0) return flags;
  return names.filter((name) => (flags & simpleQueryStringFlagValues[name]!) !== 0).join("|");
}

function queryFieldBoostEntries(
  value: unknown,
  type: string,
  minimumBoost: number,
): Array<{ field: string; boost: number }> {
  if (value === undefined) return [];
  const fields = typeof value === "string" ? [value] : value;
  if (!Array.isArray(fields) || fields.some((field) => typeof field !== "string")) {
    throw new TypeError(`EQL ${type} filter [fields] must be a string or an array of strings`);
  }
  const parsedFields = new Map<string, number>();
  for (const fieldValue of fields as string[]) {
    const boostSeparator = fieldValue.indexOf("^");
    const field = boostSeparator < 0 ? fieldValue : fieldValue.slice(0, boostSeparator);
    const boost = boostSeparator < 0 ? 1 : Number(fieldValue.slice(boostSeparator + 1));
    if (field.length === 0 || !Number.isFinite(boost) || boost < minimumBoost) {
      throw new TypeError(`EQL ${type} filter [fields] contains an invalid field or boost`);
    }
    parsedFields.set(field, boost);
  }
  return [...parsedFields]
    .map(([field, boost]) => ({ field, boost }))
    .sort((left, right) => left.field < right.field ? -1 : left.field > right.field ? 1 : 0);
}

function encodeQueryFieldBoostEntries(entries: Array<{ field: string; boost: number }>): Buffer {
  return Buffer.concat([
    encodeVInt(entries.length),
    ...entries.flatMap(({ field, boost }) => [encodeString(field), encodeFloat(boost)]),
  ]);
}

function decodeQueryFieldBoostEntries(reader: EqlStreamReader, count = reader.readCollectionSize()): string[] {
  const fields: string[] = [];
  for (let index = 0; index < count; index += 1) {
    const field = reader.readString();
    const boost = reader.readFloat();
    if (boost === 1) {
      fields.push(field);
      continue;
    }
    let boostText = String(boost);
    for (let precision = 1; precision <= 9; precision += 1) {
      const candidate = Number(boost.toPrecision(precision));
      if (Math.fround(candidate) === boost) {
        boostText = String(candidate);
        break;
      }
    }
    fields.push(`${field}^${boostText}`);
  }
  return fields;
}

function readOptionalFuzziness(reader: EqlStreamReader): string | undefined {
  if (!reader.readBoolean()) return undefined;
  const value = reader.readString();
  if (!reader.readBoolean()) return value;
  return `AUTO:${reader.readVInt()},${reader.readVInt()}`;
}

function readFuzziness(reader: EqlStreamReader): string {
  const value = reader.readString();
  if (!reader.readBoolean()) return value;
  return `AUTO:${reader.readVInt()},${reader.readVInt()}`;
}

function readMatchOperator(reader: EqlStreamReader): "or" | "and" {
  const operator = reader.readVInt();
  if (operator === 0) return "or";
  if (operator === 1) return "and";
  throw new Error(`unsupported EQL match operator [${operator}]`);
}

function readZeroTermsQuery(reader: EqlStreamReader): "none" | "all" {
  const option = reader.readVInt();
  if (option === 0) return "none";
  if (option === 1) return "all";
  throw new Error(`unsupported EQL match zero-terms option [${option}]`);
}

function encodeNamedQueryBuilder(value: unknown, transportVersion: number): Buffer {
  const definition = objectRecord(value);
  if (!definition) throw new TypeError("EQL filter clauses must be query objects");
  const entries = Object.entries(definition);
  if (entries.length !== 1) throw new TypeError("EQL filter query objects must contain one query type");
  const [type, rawBody] = entries[0]!;
  const body = objectRecord(rawBody);
  if (!body) throw new TypeError(`EQL filter query [${type}] must have an object body`);

  let metadataBody = body;
  if (type === "term") {
    const fields = Object.entries(body).filter(([key]) => key !== "boost" && key !== "_name");
    const fieldEntry = fields.length === 1 ? fields[0] : undefined;
    if (!fieldEntry) throw new TypeError("EQL term filters require one field");
    const [field, rawTerm] = fieldEntry;
    const termOptions = objectRecord(rawTerm);
    if (termOptions) {
      assertOnlyQueryOptions(termOptions, ["value", "term", "boost", "_name", "case_insensitive"], "term");
      if (Object.hasOwn(termOptions, "value") && Object.hasOwn(termOptions, "term")) {
        throw new TypeError("EQL term filters cannot include both [value] and [term]");
      }
    }
    const termValue = termOptions
      ? (Object.hasOwn(termOptions, "value") ? termOptions.value : Object.hasOwn(termOptions, "term") ? termOptions.term : undefined)
      : rawTerm;
    if (termValue === undefined || Array.isArray(termValue)) throw new TypeError("EQL term filters require one scalar value");
    const mergedMetadata = termOptions ? { ...body, ...termOptions } : body;
    metadataBody = mergedMetadata;
    const { boost, name } = queryMetadata(metadataBody);
    const caseInsensitive = metadataBody.case_insensitive ?? false;
    if (typeof caseInsensitive !== "boolean") throw new TypeError("EQL term filter [case_insensitive] must be a boolean");
    return Buffer.concat([
      encodeString("term"), encodeFloat(boost), encodeOptionalString(name), encodeString(field),
      encodeQueryValue(termValue), Buffer.from([caseInsensitive ? 1 : 0]),
    ]);
  }

  const { boost, name } = queryMetadata(metadataBody);
  const metadata = Buffer.concat([encodeFloat(boost), encodeOptionalString(name)]);
  if (type === "match_all" || type === "match_none") {
    assertOnlyQueryOptions(body, ["boost", "_name", ...(type === "match_none" ? ["reason"] : [])], type);
    if (type === "match_none") return Buffer.concat([encodeString(type), metadata, encodeOptionalString(typeof body.reason === "string" ? body.reason : undefined)]);
    return Buffer.concat([encodeString(type), metadata]);
  }
  if (type === "exists") {
    assertOnlyQueryOptions(body, ["field", "boost", "_name"], type);
    if (typeof body.field !== "string") throw new TypeError("EQL exists filters require [field]");
    return Buffer.concat([encodeString(type), metadata, encodeString(body.field)]);
  }
  if (type === "prefix" || type === "wildcard") {
    const valueKeys = type === "wildcard" ? ["value", "wildcard"] : ["value"];
    const fieldQuery = queryFieldDefinition(body, type, valueKeys, [
      ...valueKeys, "rewrite", "case_insensitive", "boost", "_name",
    ]);
    const rewrite = fieldQuery.options.rewrite;
    const caseInsensitive = Object.hasOwn(fieldQuery.options, "case_insensitive")
      ? fieldQuery.options.case_insensitive
      : false;
    if ((rewrite !== undefined && rewrite !== null && typeof rewrite !== "string") || typeof caseInsensitive !== "boolean") {
      throw new TypeError(`EQL ${type} filter has invalid [rewrite] or [case_insensitive]`);
    }
    return Buffer.concat([
      encodeString(type), encodeFloat(fieldQuery.boost), encodeOptionalString(fieldQuery.name),
      encodeString(fieldQuery.field), encodeString(queryTextValue(fieldQuery.value, type)),
      encodeOptionalString(typeof rewrite === "string" ? rewrite : undefined),
      Buffer.from([caseInsensitive ? 1 : 0]),
      ...(type === "wildcard" && transportVersion >= WILDCARD_FORCE_STRING_MATCH_TRANSPORT_VERSION ? [Buffer.from([0])] : []),
    ]);
  }
  if (type === "regexp") {
    const fieldQuery = queryFieldDefinition(body, type, ["value"], [
      "value", "flags", "flags_value", "max_determinized_states", "rewrite", "case_insensitive", "boost", "_name",
    ]);
    const flags = encodeRegexpFlags(fieldQuery.options);
    const maximumStates = Object.hasOwn(fieldQuery.options, "max_determinized_states")
      ? fieldQuery.options.max_determinized_states
      : 10_000;
    const rewrite = fieldQuery.options.rewrite;
    const caseInsensitive = Object.hasOwn(fieldQuery.options, "case_insensitive")
      ? fieldQuery.options.case_insensitive
      : false;
    if (!Number.isSafeInteger(maximumStates) || Number(maximumStates) < 1 || Number(maximumStates) > 0x7fff_ffff
      || (rewrite !== undefined && rewrite !== null && typeof rewrite !== "string") || typeof caseInsensitive !== "boolean") {
      throw new TypeError("EQL regexp filter has invalid [max_determinized_states], [rewrite], or [case_insensitive]");
    }
    return Buffer.concat([
      encodeString(type), encodeFloat(fieldQuery.boost), encodeOptionalString(fieldQuery.name),
      encodeString(fieldQuery.field), encodeString(queryTextValue(fieldQuery.value, type)),
      encodeVInt(flags), encodeVInt(Number(maximumStates)),
      encodeOptionalString(typeof rewrite === "string" ? rewrite : undefined),
      Buffer.from([caseInsensitive ? 1 : 0]),
    ]);
  }
  if (type === "fuzzy") {
    const fieldQuery = queryFieldDefinition(body, type, ["value", "term"], [
      "value", "term", "fuzziness", "prefix_length", "max_expansions", "transpositions", "rewrite", "boost", "_name",
    ]);
    const fuzziness = fuzzyOptions(Object.hasOwn(fieldQuery.options, "fuzziness") ? fieldQuery.options.fuzziness : "AUTO");
    const prefixLength = Object.hasOwn(fieldQuery.options, "prefix_length") ? fieldQuery.options.prefix_length : 0;
    const maxExpansions = Object.hasOwn(fieldQuery.options, "max_expansions") ? fieldQuery.options.max_expansions : 50;
    const transpositions = Object.hasOwn(fieldQuery.options, "transpositions") ? fieldQuery.options.transpositions : true;
    const rewrite = fieldQuery.options.rewrite;
    if (!Number.isSafeInteger(prefixLength) || Number(prefixLength) < 0 || Number(prefixLength) > 0x7fff_ffff
      || !Number.isSafeInteger(maxExpansions) || Number(maxExpansions) < 1 || Number(maxExpansions) > 0x7fff_ffff
      || typeof transpositions !== "boolean" || (rewrite !== undefined && rewrite !== null && typeof rewrite !== "string")) {
      throw new TypeError("EQL fuzzy filter has invalid [prefix_length], [max_expansions], [transpositions], or [rewrite]");
    }
    return Buffer.concat([
      encodeString(type), encodeFloat(fieldQuery.boost), encodeOptionalString(fieldQuery.name),
      encodeString(fieldQuery.field), encodeQueryValue(queryTextValue(fieldQuery.value, type)),
      encodeString(fuzziness.value), Buffer.from([fuzziness.low === undefined ? 0 : 1]),
      ...(fuzziness.low === undefined ? [] : [encodeVInt(fuzziness.low), encodeVInt(fuzziness.high!)]),
      encodeVInt(Number(prefixLength)), encodeVInt(Number(maxExpansions)),
      Buffer.from([transpositions ? 1 : 0]), encodeOptionalString(typeof rewrite === "string" ? rewrite : undefined),
    ]);
  }
  if (type === "ids") {
    assertOnlyQueryOptions(body, ["values", "boost", "_name"], type);
    const values = body.values ?? [];
    if (!Array.isArray(values) || values.some((entry) => typeof entry !== "string")) {
      throw new TypeError("EQL ids filters require [values] to be an array of strings");
    }
    return Buffer.concat([
      encodeString(type), metadata, encodeVInt(values.length), ...values.map((entry) => encodeString(entry as string)),
    ]);
  }
  if (type === "query_string") {
    assertOnlyQueryOptions(body, [
      "query", "default_field", "fields", "default_operator", "analyzer", "quote_analyzer", "quote_field_suffix",
      "allow_leading_wildcard", "analyze_wildcard", "enable_position_increments", "fuzziness", "fuzzy_prefix_length",
      "fuzzy_max_expansions", "fuzzy_rewrite", "phrase_slop", "type", "tie_breaker", "rewrite", "minimum_should_match",
      "lenient", "time_zone", "escape", "max_determinized_states", "auto_generate_synonyms_phrase_query",
      "fuzzy_transpositions", "boost", "_name",
    ], type);
    if (typeof body.query !== "string") throw new TypeError("EQL query_string filter requires a string [query]");
    const defaultField = body.default_field;
    if (defaultField !== undefined && typeof defaultField !== "string") {
      throw new TypeError("EQL query_string filter [default_field] must be a string");
    }
    const fields = arrayFieldBoostEntries(body, type, 0);
    const defaultOperator = matchOperator(body, type, "default_operator");
    const queryType = queryTypeOrdinal(body.type, type, "best_fields");
    const allowLeadingWildcard = optionalBooleanOption(body, "allow_leading_wildcard", type);
    const analyzeWildcard = optionalBooleanOption(body, "analyze_wildcard", type);
    const enablePositionIncrements = matchBooleanOption(body, "enable_position_increments", true, type);
    const fuzziness = body.fuzziness === undefined ? "AUTO" : body.fuzziness;
    const fuzzyPrefixLength = matchIntegerOption(body, "fuzzy_prefix_length", 0, 0, type);
    const fuzzyMaxExpansions = matchIntegerOption(body, "fuzzy_max_expansions", 50, 1, type);
    const phraseSlop = matchIntegerOption(body, "phrase_slop", 0, 0, type);
    const tieBreaker = Object.hasOwn(body, "tie_breaker") ? body.tie_breaker : undefined;
    if (tieBreaker !== undefined && (typeof tieBreaker !== "number" || !Number.isFinite(tieBreaker))) {
      throw new TypeError("EQL query_string filter [tie_breaker] must be a finite number");
    }
    const lenient = optionalBooleanOption(body, "lenient", type);
    const timeZone = body.time_zone;
    if (timeZone !== undefined && timeZone !== null && typeof timeZone !== "string") {
      throw new TypeError("EQL query_string filter [time_zone] must be a string");
    }
    const escape = matchBooleanOption(body, "escape", false, type);
    const maxDeterminizedStates = matchIntegerOption(body, "max_determinized_states", 10_000, 1, type);
    const autoGenerateSynonyms = matchBooleanOption(body, "auto_generate_synonyms_phrase_query", true, type);
    const fuzzyTranspositions = matchBooleanOption(body, "fuzzy_transpositions", true, type);
    return Buffer.concat([
      encodeString(type), metadata, encodeString(body.query), encodeOptionalString(defaultField),
      encodeQueryFieldBoostEntries(fields), defaultOperator, matchOptionalAnalyzer(body, type),
      matchOptionalText(body, "quote_analyzer", type), matchOptionalText(body, "quote_field_suffix", type),
      encodeOptionalBoolean(allowLeadingWildcard), encodeOptionalBoolean(analyzeWildcard),
      Buffer.from([enablePositionIncrements ? 1 : 0]), encodeFuzziness(fuzziness), encodeVInt(fuzzyPrefixLength),
      encodeVInt(fuzzyMaxExpansions), matchOptionalText(body, "fuzzy_rewrite", type), encodeVInt(phraseSlop),
      encodeVInt(queryType), encodeOptionalFloat(tieBreaker), matchOptionalText(body, "rewrite", type),
      matchOptionalText(body, "minimum_should_match", type), encodeOptionalBoolean(lenient),
      Buffer.concat([Buffer.from([timeZone === undefined || timeZone === null ? 0 : 1]),
        ...(typeof timeZone === "string" ? [encodeString(timeZone)] : [])]),
      Buffer.from([escape ? 1 : 0]), encodeVInt(maxDeterminizedStates),
      Buffer.from([autoGenerateSynonyms ? 1 : 0, fuzzyTranspositions ? 1 : 0]),
    ]);
  }
  if (type === "simple_query_string") {
    assertOnlyQueryOptions(body, [
      "query", "fields", "flags", "analyzer", "default_operator", "lenient", "analyze_wildcard", "minimum_should_match",
      "quote_field_suffix", "auto_generate_synonyms_phrase_query", "fuzzy_prefix_length", "fuzzy_max_expansions",
      "fuzzy_transpositions", "type", "boost", "_name",
    ], type);
    if (typeof body.query !== "string") throw new TypeError("EQL simple_query_string filter requires a string [query]");
    const fields = arrayFieldBoostEntries(body, type, 0);
    const flags = simpleQueryStringFlags(body.flags);
    const analyzer = matchOptionalAnalyzer(body, type);
    const defaultOperator = matchOperator(body, type, "default_operator");
    const lenient = optionalBooleanOption(body, "lenient", type);
    const analyzeWildcard = matchBooleanOption(body, "analyze_wildcard", false, type);
    const autoGenerateSynonyms = matchBooleanOption(body, "auto_generate_synonyms_phrase_query", true, type);
    const fuzzyPrefixLength = matchIntegerOption(body, "fuzzy_prefix_length", 0, 0, type);
    const fuzzyMaxExpansions = matchIntegerOption(body, "fuzzy_max_expansions", 50, 1, type);
    const fuzzyTranspositions = matchBooleanOption(body, "fuzzy_transpositions", true, type);
    const queryType = queryTypeOrdinal(body.type, type, "most_fields");
    return Buffer.concat([
      encodeString(type), metadata, encodeString(body.query), encodeInt(fields.length),
      ...fields.flatMap(({ field, boost }) => [encodeString(field), encodeFloat(boost)]),
      encodeInt(flags), analyzer, defaultOperator, Buffer.from([lenient ? 1 : 0, lenient === undefined ? 0 : 1,
        analyzeWildcard ? 1 : 0]), matchOptionalText(body, "minimum_should_match", type),
      matchOptionalText(body, "quote_field_suffix", type), Buffer.from([autoGenerateSynonyms ? 1 : 0]),
      encodeVInt(fuzzyPrefixLength), encodeVInt(fuzzyMaxExpansions), Buffer.from([fuzzyTranspositions ? 1 : 0]),
      encodeVInt(queryType),
    ]);
  }
  if (type === "combined_fields") {
    assertOnlyQueryOptions(body, [
      "query", "fields", "operator", "minimum_should_match", "zero_terms_query",
      "auto_generate_synonyms_phrase_query", "boost", "_name",
    ], type);
    if (typeof body.query !== "string") throw new TypeError("EQL combined_fields filter requires a string [query]");
    const fields = queryFieldBoostEntries(body.fields, type, 1);
    if (fields.length === 0) throw new TypeError("EQL combined_fields filter requires a non-empty [fields] array");
    const autoGenerateSynonyms = matchBooleanOption(body, "auto_generate_synonyms_phrase_query", true, type);
    return Buffer.concat([
      encodeString(type), metadata, encodeGenericValue(body.query), encodeQueryFieldBoostEntries(fields),
      matchOperator(body, type), matchOptionalText(body, "minimum_should_match", type),
      matchZeroTermsQuery(body, type), Buffer.from([autoGenerateSynonyms ? 1 : 0]),
    ]);
  }
  if (type === "multi_match") {
    assertOnlyQueryOptions(body, [
      "query", "fields", "type", "operator", "analyzer", "slop", "fuzziness", "prefix_length", "max_expansions",
      "minimum_should_match", "fuzzy_rewrite", "tie_breaker", "lenient", "zero_terms_query",
      "auto_generate_synonyms_phrase_query", "fuzzy_transpositions", "boost", "_name",
    ], type);
    if (body.query === undefined || body.query === null) throw new TypeError("EQL multi_match filter requires a [query]");
    const queryType = body.type === undefined ? "best_fields" : body.type;
    if (typeof queryType !== "string") throw new TypeError("EQL multi_match filter [type] must be a string");
    const typeOrdinals: Record<string, number> = {
      best_fields: 0,
      boolean: 0,
      most_fields: 1,
      cross_fields: 2,
      phrase: 3,
      phrase_prefix: 4,
      bool_prefix: 5,
    };
    const normalizedType = queryType.toLowerCase();
    const queryTypeOrdinal = typeOrdinals[normalizedType];
    if (queryTypeOrdinal === undefined) throw new TypeError(`EQL multi_match filter has unsupported [type] [${queryType}]`);
    const fields = queryFieldBoostEntries(body.fields, type, 0);
    const operator = matchOperator(body, type);
    const analyzer = matchOptionalAnalyzer(body, type);
    const slop = matchIntegerOption(body, "slop", 0, 0, type);
    if (normalizedType === "bool_prefix" && slop !== 0) {
      throw new TypeError("EQL multi_match filter [slop] is not allowed for [bool_prefix]");
    }
    if (body.fuzziness !== undefined && body.fuzziness !== null
      && ["cross_fields", "phrase", "phrase_prefix"].includes(normalizedType)) {
      throw new TypeError(`EQL multi_match filter [fuzziness] is not allowed for [${normalizedType}]`);
    }
    const prefixLength = matchIntegerOption(body, "prefix_length", 0, 0, type);
    const maxExpansions = matchIntegerOption(body, "max_expansions", 50, 1, type);
    const fuzzyTranspositions = matchBooleanOption(body, "fuzzy_transpositions", true, type);
    const autoGenerateSynonyms = matchBooleanOption(body, "auto_generate_synonyms_phrase_query", true, type);
    const zeroTermsQuery = matchZeroTermsQuery(body, type);
    const lenient = Object.hasOwn(body, "lenient") ? body.lenient : undefined;
    if (lenient !== undefined && typeof lenient !== "boolean") {
      throw new TypeError("EQL multi_match filter [lenient] must be a boolean");
    }
    const tieBreaker = Object.hasOwn(body, "tie_breaker") ? body.tie_breaker : undefined;
    if (tieBreaker !== undefined && (typeof tieBreaker !== "number" || !Number.isFinite(tieBreaker))) {
      throw new TypeError("EQL multi_match filter [tie_breaker] must be a finite number");
    }
    return Buffer.concat([
      encodeString(type), metadata, encodeGenericValue(body.query), encodeQueryFieldBoostEntries(fields),
      encodeVInt(queryTypeOrdinal), operator, analyzer, encodeVInt(slop), matchOptionalFuzziness(body),
      encodeVInt(prefixLength), encodeVInt(maxExpansions), matchOptionalText(body, "minimum_should_match", type),
      matchOptionalText(body, "fuzzy_rewrite", type), encodeOptionalFloat(tieBreaker), encodeOptionalBoolean(lenient),
      zeroTermsQuery, Buffer.from([autoGenerateSynonyms ? 1 : 0, fuzzyTranspositions ? 1 : 0]),
    ]);
  }
  if (type === "match" || type === "match_phrase" || type === "match_bool_prefix" || type === "match_phrase_prefix") {
    const allowedOptions = type === "match"
      ? ["query", "analyzer", "operator", "fuzziness", "prefix_length", "max_expansions", "fuzzy_transpositions", "lenient", "zero_terms_query", "minimum_should_match", "fuzzy_rewrite", "auto_generate_synonyms_phrase_query", "boost", "_name"]
      : type === "match_phrase"
        ? ["query", "analyzer", "slop", "zero_terms_query", "boost", "_name"]
        : type === "match_bool_prefix"
          ? ["query", "analyzer", "operator", "minimum_should_match", "fuzziness", "prefix_length", "max_expansions", "fuzzy_transpositions", "fuzzy_rewrite", "boost", "_name"]
          : ["query", "analyzer", "slop", "max_expansions", "zero_terms_query", "boost", "_name"];
    const fieldQuery = queryFieldDefinition(body, type, ["query"], allowedOptions);
    const queryValue = encodeGenericValue(queryTextValue(fieldQuery.value, type));
    const queryPrefix = Buffer.concat([
      encodeString(type), encodeFloat(fieldQuery.boost), encodeOptionalString(fieldQuery.name),
      encodeString(fieldQuery.field), queryValue,
    ]);
    if (type === "match") {
      const prefixLength = matchIntegerOption(fieldQuery.options, "prefix_length", 0, 0, type);
      const maxExpansions = matchIntegerOption(fieldQuery.options, "max_expansions", 50, 1, type);
      const fuzzyTranspositions = matchBooleanOption(fieldQuery.options, "fuzzy_transpositions", true, type);
      const lenient = matchBooleanOption(fieldQuery.options, "lenient", false, type);
      const autoGenerateSynonyms = matchBooleanOption(fieldQuery.options, "auto_generate_synonyms_phrase_query", true, type);
      return Buffer.concat([
        queryPrefix, matchOperator(fieldQuery.options, type), encodeVInt(prefixLength), encodeVInt(maxExpansions),
        Buffer.from([fuzzyTranspositions ? 1 : 0, lenient ? 1 : 0]), matchZeroTermsQuery(fieldQuery.options, type),
        matchOptionalAnalyzer(fieldQuery.options, type), matchOptionalText(fieldQuery.options, "minimum_should_match", type),
        matchOptionalText(fieldQuery.options, "fuzzy_rewrite", type), matchOptionalFuzziness(fieldQuery.options),
        Buffer.from([autoGenerateSynonyms ? 1 : 0]),
      ]);
    }
    if (type === "match_phrase") {
      const slop = matchIntegerOption(fieldQuery.options, "slop", 0, 0, type);
      return Buffer.concat([
        queryPrefix, encodeVInt(slop), matchZeroTermsQuery(fieldQuery.options, type),
        matchOptionalAnalyzer(fieldQuery.options, type),
      ]);
    }
    if (type === "match_bool_prefix") {
      const prefixLength = matchIntegerOption(fieldQuery.options, "prefix_length", 0, 0, type);
      const maxExpansions = matchIntegerOption(fieldQuery.options, "max_expansions", 50, 1, type);
      const fuzzyTranspositions = matchBooleanOption(fieldQuery.options, "fuzzy_transpositions", true, type);
      return Buffer.concat([
        queryPrefix, matchOptionalAnalyzer(fieldQuery.options, type), matchOperator(fieldQuery.options, type),
        matchOptionalText(fieldQuery.options, "minimum_should_match", type), matchOptionalFuzziness(fieldQuery.options),
        encodeVInt(prefixLength), encodeVInt(maxExpansions), Buffer.from([fuzzyTranspositions ? 1 : 0]),
        matchOptionalText(fieldQuery.options, "fuzzy_rewrite", type),
      ]);
    }
    const slop = matchIntegerOption(fieldQuery.options, "slop", 0, 0, type);
    const maxExpansions = matchIntegerOption(fieldQuery.options, "max_expansions", 50, 0, type);
    return Buffer.concat([
      queryPrefix, encodeVInt(slop), encodeVInt(maxExpansions), matchOptionalAnalyzer(fieldQuery.options, type),
      matchZeroTermsQuery(fieldQuery.options, type),
    ]);
  }
  if (type === "terms") {
    const fields = Object.entries(body).filter(([key]) => key !== "boost" && key !== "_name");
    if (fields.length !== 1 || !Array.isArray(fields[0]?.[1])) {
      throw new TypeError("EQL terms filters currently require one field with an array of values");
    }
    const [field, values] = fields[0]! as [string, unknown[]];
    const valueList = Buffer.concat([
      Buffer.from([7]),
      encodeVInt(values.length),
      ...values.map(encodeQueryValue),
    ]);
    const binaryValues = Buffer.concat([encodeVInt(valueList.length), valueList]);
    return Buffer.concat([
      encodeString(type), metadata, encodeString(field), Buffer.from([0, 1]), binaryValues,
    ]);
  }
  if (type === "range") {
    const fields = Object.entries(body).filter(([key]) => key !== "boost" && key !== "_name");
    if (fields.length !== 1) throw new TypeError("EQL range filters require one field");
    const [field, rawBounds] = fields[0]!;
    const bounds = objectRecord(rawBounds);
    if (!bounds) throw new TypeError("EQL range filter bounds must be an object");
    assertOnlyQueryOptions(bounds, ["gt", "gte", "from", "lt", "lte", "to", "include_lower", "include_upper", "time_zone", "format", "relation", "boost", "_name"], type);
    metadataBody = { ...body, ...bounds };
    const rangeMetadata = queryMetadata(metadataBody);
    const rangeMetadataBytes = Buffer.concat([encodeFloat(rangeMetadata.boost), encodeOptionalString(rangeMetadata.name)]);
    const lowerKeys = ["gt", "gte", "from"].filter((key) => Object.hasOwn(bounds, key));
    const upperKeys = ["lt", "lte", "to"].filter((key) => Object.hasOwn(bounds, key));
    if (lowerKeys.length > 1 || upperKeys.length > 1) throw new TypeError("EQL range filters cannot repeat a lower or upper bound");
    const lowerKey = lowerKeys[0];
    const upperKey = upperKeys[0];
    const from = lowerKey === undefined ? null : bounds[lowerKey];
    const to = upperKey === undefined ? null : bounds[upperKey];
    const includeLower = lowerKey === undefined ? true
      : lowerKey === "gt" ? false
        : lowerKey === "from" ? bounds.include_lower !== false : true;
    const includeUpper = upperKey === undefined ? true
      : upperKey === "lt" ? false
        : upperKey === "to" ? bounds.include_upper !== false : true;
    if ((bounds.include_lower !== undefined && typeof bounds.include_lower !== "boolean")
      || (bounds.include_upper !== undefined && typeof bounds.include_upper !== "boolean")) {
      throw new TypeError("EQL range filter include options must be booleans");
    }
    const timeZone = bounds.time_zone;
    const format = bounds.format;
    const relation = bounds.relation;
    if ((timeZone !== undefined && typeof timeZone !== "string") || (format !== undefined && typeof format !== "string")
      || (relation !== undefined && typeof relation !== "string")) {
      throw new TypeError("EQL range filter [time_zone], [format], and [relation] must be strings");
    }
    return Buffer.concat([
      encodeString(type), rangeMetadataBytes, encodeString(field), encodeQueryValue(from), encodeQueryValue(to),
      Buffer.from([includeLower ? 1 : 0, includeUpper ? 1 : 0]),
      encodeOptionalString(timeZone), encodeOptionalString(format), encodeOptionalString(relation),
    ]);
  }
  if (type === "bool") {
    assertOnlyQueryOptions(body, ["must", "must_not", "should", "filter", "adjust_pure_negative", "minimum_should_match", "boost", "_name"], type);
    const list = (key: string): unknown[] => {
      const entry = body[key];
      if (entry === undefined) return [];
      return Array.isArray(entry) ? entry : [entry];
    };
    const encodeQueryList = (key: string): Buffer => {
      const values = list(key);
      return Buffer.concat([encodeVInt(values.length), ...values.map((value) => encodeNamedQueryBuilder(value, transportVersion))]);
    };
    const adjustPureNegative = body.adjust_pure_negative ?? true;
    const minimumShouldMatch = body.minimum_should_match;
    if (typeof adjustPureNegative !== "boolean"
      || (minimumShouldMatch !== undefined && typeof minimumShouldMatch !== "string" && typeof minimumShouldMatch !== "number")) {
      throw new TypeError("EQL bool filter has invalid adjustment or minimum-should-match options");
    }
    return Buffer.concat([
      encodeString(type), metadata,
      encodeQueryList("must"), encodeQueryList("must_not"), encodeQueryList("should"), encodeQueryList("filter"),
      Buffer.from([adjustPureNegative ? 1 : 0]), encodeOptionalString(minimumShouldMatch === undefined ? undefined : String(minimumShouldMatch)),
    ]);
  }
  throw new TypeError(`cross-cluster EQL filter query [${type}] is not supported by native transport`);
}

export function encodeElasticsearchQueryBuilder(value: unknown, transportVersion: number): Buffer {
  return encodeNamedQueryBuilder(value, transportVersion);
}

function encodeQueryFilter(filter: unknown, transportVersion: number): Buffer {
  if (filter === undefined) return Buffer.from([0]);
  const query = Array.isArray(filter) ? { bool: { filter } } : filter;
  return Buffer.concat([Buffer.from([1]), encodeNamedQueryBuilder(query, transportVersion)]);
}

function normalizeQueryValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) return value.toString("utf8");
  return value;
}

function readNamedQueryBuilder(reader: EqlStreamReader, transportVersion: number): Record<string, unknown> {
  const type = reader.readString();
  const boost = reader.readFloat();
  const name = reader.readOptionalString();
  const metadata = { ...(boost === 1 ? {} : { boost }), ...(name === undefined ? {} : { _name: name }) };
  if (type === "match_all") return { match_all: metadata };
  if (type === "match_none") {
    const reason = reader.readOptionalString();
    return { match_none: { ...metadata, ...(reason === undefined ? {} : { reason }) } };
  }
  if (type === "exists") return { exists: { ...metadata, field: reader.readString() } };
  if (type === "term") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const caseInsensitive = reader.readBoolean();
    return { term: { [field]: { value, ...(caseInsensitive ? { case_insensitive: true } : {}), ...metadata } } };
  }
  if (type === "prefix" || type === "wildcard") {
    const field = reader.readString();
    const value = reader.readString();
    const rewrite = reader.readOptionalString();
    const caseInsensitive = reader.readBoolean();
    const forceStringMatch = type === "wildcard" && transportVersion >= WILDCARD_FORCE_STRING_MATCH_TRANSPORT_VERSION
      ? reader.readBoolean()
      : false;
    if (forceStringMatch) throw new Error("EQL transport wildcard filters with [force_string_match] are not supported");
    return { [type]: { [field]: {
      value,
      ...(rewrite === undefined ? {} : { rewrite }),
      ...(caseInsensitive ? { case_insensitive: true } : {}),
      ...metadata,
    } } };
  }
  if (type === "regexp") {
    const field = reader.readString();
    const value = reader.readString();
    const flags = regexpFlagsForQuery(reader.readVInt());
    const maximumStates = reader.readVInt();
    const rewrite = reader.readOptionalString();
    const caseInsensitive = reader.readBoolean();
    return { regexp: { [field]: {
      value,
      ...(flags === "ALL" ? {} : { flags }),
      ...(maximumStates === 10_000 ? {} : { max_determinized_states: maximumStates }),
      ...(rewrite === undefined ? {} : { rewrite }),
      ...(caseInsensitive ? { case_insensitive: true } : {}),
      ...metadata,
    } } };
  }
  if (type === "fuzzy") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const fuzzinessValue = reader.readString();
    const customFuzziness = reader.readBoolean();
    const fuzziness = customFuzziness
      ? `AUTO:${reader.readVInt()},${reader.readVInt()}`
      : fuzzinessValue;
    const prefixLength = reader.readVInt();
    const maxExpansions = reader.readVInt();
    const transpositions = reader.readBoolean();
    const rewrite = reader.readOptionalString();
    return { fuzzy: { [field]: {
      value,
      ...(fuzziness === "AUTO" ? {} : { fuzziness }),
      ...(prefixLength === 0 ? {} : { prefix_length: prefixLength }),
      ...(maxExpansions === 50 ? {} : { max_expansions: maxExpansions }),
      ...(transpositions ? {} : { transpositions: false }),
      ...(rewrite === undefined ? {} : { rewrite }),
      ...metadata,
    } } };
  }
  if (type === "ids") {
    const values = reader.readCollection(() => reader.readString());
    return { ids: { values, ...metadata } };
  }
  if (type === "query_string") {
    const query = reader.readString();
    const defaultField = reader.readOptionalString();
    const fields = decodeQueryFieldBoostEntries(reader);
    const operator = readMatchOperator(reader);
    const analyzer = reader.readOptionalString();
    const quoteAnalyzer = reader.readOptionalString();
    const quoteFieldSuffix = reader.readOptionalString();
    const allowLeadingWildcard = readOptionalBoolean(reader);
    const analyzeWildcard = readOptionalBoolean(reader);
    const enablePositionIncrements = reader.readBoolean();
    const fuzziness = readFuzziness(reader);
    const fuzzyPrefixLength = reader.readVInt();
    const fuzzyMaxExpansions = reader.readVInt();
    const fuzzyRewrite = reader.readOptionalString();
    const phraseSlop = reader.readVInt();
    const typeOrdinal = reader.readVInt();
    const queryTypes = ["best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"];
    const queryType = queryTypes[typeOrdinal];
    if (queryType === undefined) throw new Error(`unsupported EQL query_string type [${typeOrdinal}]`);
    const tieBreaker = reader.readBoolean() ? reader.readFloat() : undefined;
    const rewrite = reader.readOptionalString();
    const minimumShouldMatch = reader.readOptionalString();
    const lenient = readOptionalBoolean(reader);
    const timeZone = reader.readBoolean() ? reader.readString() : undefined;
    const escape = reader.readBoolean();
    const maxDeterminizedStates = reader.readVInt();
    const autoGenerateSynonyms = reader.readBoolean();
    const fuzzyTranspositions = reader.readBoolean();
    return { query_string: {
      query,
      ...(defaultField === undefined ? {} : { default_field: defaultField }),
      ...(fields.length === 0 ? {} : { fields }),
      ...(operator === "or" ? {} : { default_operator: operator }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(quoteAnalyzer === undefined ? {} : { quote_analyzer: quoteAnalyzer }),
      ...(quoteFieldSuffix === undefined ? {} : { quote_field_suffix: quoteFieldSuffix }),
      ...(allowLeadingWildcard === undefined ? {} : { allow_leading_wildcard: allowLeadingWildcard }),
      ...(analyzeWildcard === undefined ? {} : { analyze_wildcard: analyzeWildcard }),
      ...(enablePositionIncrements ? {} : { enable_position_increments: false }),
      ...(fuzziness === "AUTO" ? {} : { fuzziness }),
      ...(fuzzyPrefixLength === 0 ? {} : { fuzzy_prefix_length: fuzzyPrefixLength }),
      ...(fuzzyMaxExpansions === 50 ? {} : { fuzzy_max_expansions: fuzzyMaxExpansions }),
      ...(fuzzyRewrite === undefined ? {} : { fuzzy_rewrite: fuzzyRewrite }),
      ...(phraseSlop === 0 ? {} : { phrase_slop: phraseSlop }),
      ...(queryType === "best_fields" ? {} : { type: queryType }),
      ...(tieBreaker === undefined ? {} : { tie_breaker: tieBreaker }),
      ...(rewrite === undefined ? {} : { rewrite }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(lenient === undefined ? {} : { lenient }),
      ...(timeZone === undefined ? {} : { time_zone: timeZone }),
      ...(escape ? { escape: true } : {}),
      ...(maxDeterminizedStates === 10_000 ? {} : { max_determinized_states: maxDeterminizedStates }),
      ...(autoGenerateSynonyms ? {} : { auto_generate_synonyms_phrase_query: false }),
      ...(fuzzyTranspositions ? {} : { fuzzy_transpositions: false }),
      ...metadata,
    } };
  }
  if (type === "simple_query_string") {
    const query = reader.readString();
    const fieldsCount = reader.readInt();
    if (!Number.isInteger(fieldsCount) || fieldsCount < 0 || fieldsCount > MAX_COLLECTION_SIZE) {
      throw new RangeError("invalid EQL simple_query_string field count");
    }
    const fields = decodeQueryFieldBoostEntries(reader, fieldsCount);
    const flags = reader.readInt();
    const analyzer = reader.readOptionalString();
    const operator = readMatchOperator(reader);
    const lenient = reader.readBoolean();
    const lenientSet = reader.readBoolean();
    const analyzeWildcard = reader.readBoolean();
    const minimumShouldMatch = reader.readOptionalString();
    const quoteFieldSuffix = reader.readOptionalString();
    const autoGenerateSynonyms = reader.readBoolean();
    const fuzzyPrefixLength = reader.readVInt();
    const fuzzyMaxExpansions = reader.readVInt();
    const fuzzyTranspositions = reader.readBoolean();
    const typeOrdinal = reader.readVInt();
    const queryTypes = ["best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"];
    const queryType = queryTypes[typeOrdinal];
    if (queryType === undefined) throw new Error(`unsupported EQL simple_query_string type [${typeOrdinal}]`);
    const decodedFlags = simpleQueryStringFlagsText(flags);
    return { simple_query_string: {
      query,
      ...(fields.length === 0 ? {} : { fields }),
      ...(decodedFlags === undefined ? {} : { flags: decodedFlags }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(operator === "or" ? {} : { default_operator: operator }),
      ...(lenientSet ? { lenient } : {}),
      ...(analyzeWildcard ? { analyze_wildcard: true } : {}),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(quoteFieldSuffix === undefined ? {} : { quote_field_suffix: quoteFieldSuffix }),
      ...(autoGenerateSynonyms ? {} : { auto_generate_synonyms_phrase_query: false }),
      ...(fuzzyPrefixLength === 0 ? {} : { fuzzy_prefix_length: fuzzyPrefixLength }),
      ...(fuzzyMaxExpansions === 50 ? {} : { fuzzy_max_expansions: fuzzyMaxExpansions }),
      ...(fuzzyTranspositions ? {} : { fuzzy_transpositions: false }),
      ...(queryType === "most_fields" ? {} : { type: queryType }),
      ...metadata,
    } };
  }
  if (type === "combined_fields") {
    const query = normalizeQueryValue(reader.readGenericValue());
    const fields = decodeQueryFieldBoostEntries(reader);
    const operator = readMatchOperator(reader);
    const minimumShouldMatch = reader.readOptionalString();
    const zeroTermsQuery = readZeroTermsQuery(reader);
    const autoGenerateSynonyms = reader.readBoolean();
    return { combined_fields: {
      query,
      fields,
      ...(operator === "or" ? {} : { operator }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(zeroTermsQuery === "none" ? {} : { zero_terms_query: zeroTermsQuery }),
      ...(autoGenerateSynonyms ? {} : { auto_generate_synonyms_phrase_query: false }),
      ...metadata,
    } };
  }
  if (type === "multi_match") {
    const query = normalizeQueryValue(reader.readGenericValue());
    const fields = decodeQueryFieldBoostEntries(reader);
    const queryTypeOrdinal = reader.readVInt();
    const queryTypes = ["best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"];
    const queryType = queryTypes[queryTypeOrdinal];
    if (queryType === undefined) throw new Error(`unsupported EQL multi_match type [${queryTypeOrdinal}]`);
    const operator = readMatchOperator(reader);
    const analyzer = reader.readOptionalString();
    const slop = reader.readVInt();
    const fuzziness = readOptionalFuzziness(reader);
    const prefixLength = reader.readVInt();
    const maxExpansions = reader.readVInt();
    const minimumShouldMatch = reader.readOptionalString();
    const fuzzyRewrite = reader.readOptionalString();
    const tieBreaker = reader.readBoolean() ? reader.readFloat() : undefined;
    const lenient = readOptionalBoolean(reader);
    const zeroTermsQuery = readZeroTermsQuery(reader);
    const autoGenerateSynonyms = reader.readBoolean();
    const fuzzyTranspositions = reader.readBoolean();
    return { multi_match: {
      query,
      ...(fields.length === 0 ? {} : { fields }),
      ...(queryType === "best_fields" ? {} : { type: queryType }),
      ...(operator === "or" ? {} : { operator }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(slop === 0 ? {} : { slop }),
      ...(fuzziness === undefined ? {} : { fuzziness }),
      ...(prefixLength === 0 ? {} : { prefix_length: prefixLength }),
      ...(maxExpansions === 50 ? {} : { max_expansions: maxExpansions }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(fuzzyRewrite === undefined ? {} : { fuzzy_rewrite: fuzzyRewrite }),
      ...(tieBreaker === undefined ? {} : { tie_breaker: tieBreaker }),
      ...(lenient === undefined ? {} : { lenient }),
      ...(zeroTermsQuery === "none" ? {} : { zero_terms_query: zeroTermsQuery }),
      ...(autoGenerateSynonyms ? {} : { auto_generate_synonyms_phrase_query: false }),
      ...(fuzzyTranspositions ? {} : { fuzzy_transpositions: false }),
      ...metadata,
    } };
  }
  if (type === "match") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const operator = readMatchOperator(reader);
    const prefixLength = reader.readVInt();
    const maxExpansions = reader.readVInt();
    const fuzzyTranspositions = reader.readBoolean();
    const lenient = reader.readBoolean();
    const zeroTermsQuery = readZeroTermsQuery(reader);
    const analyzer = reader.readOptionalString();
    const minimumShouldMatch = reader.readOptionalString();
    const fuzzyRewrite = reader.readOptionalString();
    const fuzziness = readOptionalFuzziness(reader);
    const autoGenerateSynonyms = reader.readBoolean();
    return { match: { [field]: {
      query: value,
      ...(operator === "or" ? {} : { operator }),
      ...(prefixLength === 0 ? {} : { prefix_length: prefixLength }),
      ...(maxExpansions === 50 ? {} : { max_expansions: maxExpansions }),
      ...(fuzzyTranspositions ? {} : { fuzzy_transpositions: false }),
      ...(lenient ? { lenient: true } : {}),
      ...(zeroTermsQuery === "none" ? {} : { zero_terms_query: zeroTermsQuery }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(fuzzyRewrite === undefined ? {} : { fuzzy_rewrite: fuzzyRewrite }),
      ...(fuzziness === undefined ? {} : { fuzziness }),
      ...(autoGenerateSynonyms ? {} : { auto_generate_synonyms_phrase_query: false }),
      ...metadata,
    } } };
  }
  if (type === "match_phrase") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const slop = reader.readVInt();
    const zeroTermsQuery = readZeroTermsQuery(reader);
    const analyzer = reader.readOptionalString();
    return { match_phrase: { [field]: {
      query: value,
      ...(slop === 0 ? {} : { slop }),
      ...(zeroTermsQuery === "none" ? {} : { zero_terms_query: zeroTermsQuery }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...metadata,
    } } };
  }
  if (type === "match_bool_prefix") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const analyzer = reader.readOptionalString();
    const operator = readMatchOperator(reader);
    const minimumShouldMatch = reader.readOptionalString();
    const fuzziness = readOptionalFuzziness(reader);
    const prefixLength = reader.readVInt();
    const maxExpansions = reader.readVInt();
    const fuzzyTranspositions = reader.readBoolean();
    const fuzzyRewrite = reader.readOptionalString();
    return { match_bool_prefix: { [field]: {
      query: value,
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(operator === "or" ? {} : { operator }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...(fuzziness === undefined ? {} : { fuzziness }),
      ...(prefixLength === 0 ? {} : { prefix_length: prefixLength }),
      ...(maxExpansions === 50 ? {} : { max_expansions: maxExpansions }),
      ...(fuzzyTranspositions ? {} : { fuzzy_transpositions: false }),
      ...(fuzzyRewrite === undefined ? {} : { fuzzy_rewrite: fuzzyRewrite }),
      ...metadata,
    } } };
  }
  if (type === "match_phrase_prefix") {
    const field = reader.readString();
    const value = normalizeQueryValue(reader.readGenericValue());
    const slop = reader.readVInt();
    const maxExpansions = reader.readVInt();
    const analyzer = reader.readOptionalString();
    const zeroTermsQuery = readZeroTermsQuery(reader);
    return { match_phrase_prefix: { [field]: {
      query: value,
      ...(slop === 0 ? {} : { slop }),
      ...(maxExpansions === 50 ? {} : { max_expansions: maxExpansions }),
      ...(analyzer === undefined ? {} : { analyzer }),
      ...(zeroTermsQuery === "none" ? {} : { zero_terms_query: zeroTermsQuery }),
      ...metadata,
    } } };
  }
  if (type === "terms") {
    const field = reader.readString();
    if (reader.readBoolean()) throw new Error("EQL transport terms-lookup filters are not supported");
    if (!reader.readBoolean()) throw new Error("EQL transport terms filter omitted its values");
    const valueBytes = reader.readBytes(reader.readVInt());
    const valueReader = new EqlStreamReader(valueBytes);
    if (valueReader.readByte() !== 7) throw new Error("EQL transport terms filter has an invalid value list");
    const values = valueReader.readCollection(() => normalizeQueryValue(valueReader.readGenericValue()));
    if (valueReader.remaining !== 0) throw new Error("EQL transport terms filter contains trailing bytes");
    return { terms: { [field]: values, ...metadata } };
  }
  if (type === "range") {
    const field = reader.readString();
    const from = normalizeQueryValue(reader.readGenericValue());
    const to = normalizeQueryValue(reader.readGenericValue());
    const includeLower = reader.readBoolean();
    const includeUpper = reader.readBoolean();
    const timeZone = reader.readOptionalString();
    const format = reader.readOptionalString();
    const relation = reader.readOptionalString();
    return { range: { [field]: {
      ...(from === null ? {} : { [includeLower ? "gte" : "gt"]: from }),
      ...(to === null ? {} : { [includeUpper ? "lte" : "lt"]: to }),
      ...(timeZone === undefined ? {} : { time_zone: timeZone }),
      ...(format === undefined ? {} : { format }),
      ...(relation === undefined ? {} : { relation }),
      ...metadata,
    } } };
  }
  if (type === "bool") {
    const readQueryList = (): Record<string, unknown>[] => reader.readCollection(() => readNamedQueryBuilder(reader, transportVersion));
    const must = readQueryList();
    const mustNot = readQueryList();
    const should = readQueryList();
    const filter = readQueryList();
    const adjustPureNegative = reader.readBoolean();
    const minimumShouldMatch = reader.readOptionalString();
    return { bool: {
      ...(must.length === 0 ? {} : { must }),
      ...(mustNot.length === 0 ? {} : { must_not: mustNot }),
      ...(should.length === 0 ? {} : { should }),
      ...(filter.length === 0 ? {} : { filter }),
      ...(adjustPureNegative === true ? {} : { adjust_pure_negative: false }),
      ...(minimumShouldMatch === undefined ? {} : { minimum_should_match: minimumShouldMatch }),
      ...metadata,
    } };
  }
  throw new Error(`unsupported EQL transport filter query builder [${type}]`);
}

export function decodeElasticsearchQueryBuilder(
  buffer: Buffer,
  offset: number,
  transportVersion: number,
): { query: Record<string, unknown>; bytesRead: number } {
  const reader = new EqlStreamReader(buffer, offset);
  const query = readNamedQueryBuilder(reader, transportVersion);
  return { query, bytesRead: buffer.length - offset - reader.remaining };
}

export function encodeEqlSearchRequestPayload(
  indices: string[],
  options: EqlSearchOptions,
  transportVersion: number,
): Buffer {
  if (transportVersion < MINIMUM_REMOTE_EQL_TRANSPORT_VERSION) {
    throw new Error(`cross-cluster EQL requires transport version [${MINIMUM_REMOTE_EQL_TRANSPORT_VERSION}] or newer`);
  }
  if (options.case_sensitive === true) throw new Error("cross-cluster EQL transport does not support [case_sensitive] yet");
  const fields = fetchFields(options.fields);
  const runtimeMappings = options.runtime_mappings ?? {};
  const size = options.size ?? 10;
  const fetchSize = options.fetch_size ?? 1_000;
  if (!Number.isSafeInteger(size) || size < 0 || size > 0x7fff_ffff
    || !Number.isSafeInteger(fetchSize) || fetchSize < 2 || fetchSize > 0x7fff_ffff) {
    throw new RangeError("EQL transport sizes must fit non-negative signed 32-bit integers");
  }

  const stringArray = Buffer.concat([encodeVInt(indices.length), ...indices.map(encodeString)]);
  const fieldArray = Buffer.concat([
    Buffer.from([fields.length > 0 ? 1 : 0]),
    ...(fields.length === 0 ? [] : [encodeVInt(fields.length), ...fields.flatMap((field) => [
      encodeString(field.field),
      encodeOptionalString(field.format),
      encodeOptionalBoolean(field.includeUnmapped),
    ])]),
  ]);

  return Buffer.concat([
    stringArray,
    indexOptions(options, transportVersion),
    encodeQueryFilter(options.filter, transportVersion),
    encodeString(options.timestamp_field ?? "@timestamp"),
    encodeOptionalString(options.tiebreaker_field),
    encodeString(options.event_category_field ?? "event.category"),
    encodeVInt(size),
    encodeVInt(fetchSize),
    encodeString(options.query),
    Buffer.from([options.ccs_minimize_roundtrips === false ? 0 : 1]),
    Buffer.from([0]), // no wait-for-completion timeout
    Buffer.from([0]), // default keep-alive on 9.6
    Buffer.from([0]), // do not retain the completed response
    encodeString(options.result_position ?? "tail"),
    fieldArray,
    encodeGenericMap(runtimeMappings),
    encodeInt(options.max_samples_per_key ?? 1),
    encodeOptionalBoolean(options.allow_partial_search_results),
    encodeOptionalBoolean(options.allow_partial_sequence_results),
  ]);
}

class EqlStreamReader {
  readonly #buffer: Buffer;
  #offset: number;

  constructor(buffer: Buffer, offset = 0) {
    this.#buffer = buffer;
    this.#offset = offset;
  }

  get remaining(): number {
    return this.#buffer.length - this.#offset;
  }

  readByte(): number {
    if (this.#offset >= this.#buffer.length) throw new RangeError("incomplete EQL transport payload");
    return this.#buffer.readInt8(this.#offset++);
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value !== 0 && value !== 1) throw new Error(`invalid EQL transport boolean [${value}]`);
    return value === 1;
  }

  readVInt(): number {
    const decoded = decodeTransportVInt(this.#buffer, this.#offset);
    this.#offset += decoded.bytesRead;
    if (!Number.isSafeInteger(decoded.value) || decoded.value < 0) throw new RangeError("invalid EQL transport integer");
    return decoded.value;
  }

  readCollectionSize(): number {
    const size = this.readVInt();
    if (size > MAX_COLLECTION_SIZE) throw new RangeError(`EQL transport collection exceeds [${MAX_COLLECTION_SIZE}]`);
    return size;
  }

  readVLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 9; index += 1) {
      const byte = this.#buffer[this.#offset++];
      if (byte === undefined) {
        throw new RangeError(`incomplete EQL transport long at byte [${this.#offset - 1}] with [${this.remaining}] bytes remaining`);
      }
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("EQL transport long exceeds signed 64-bit range");
        return value;
      }
      shift += 7n;
    }
    throw new RangeError("EQL transport long exceeds nine bytes");
  }

  readZLong(): bigint {
    const encoded = this.readVLong();
    return (encoded >> 1n) ^ -(encoded & 1n);
  }

  readInt(): number {
    if (this.remaining < 4) throw new RangeError("incomplete EQL transport integer");
    const value = this.#buffer.readInt32BE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readLong(): bigint {
    if (this.remaining < 8) {
      throw new RangeError(`incomplete EQL transport long at byte [${this.#offset}] with [${this.remaining}] bytes remaining`);
    }
    const value = this.#buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readFloat(): number {
    if (this.remaining < 4) throw new RangeError("incomplete EQL transport float");
    const value = this.#buffer.readFloatBE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readDouble(): number {
    if (this.remaining < 8) throw new RangeError("incomplete EQL transport double");
    const value = this.#buffer.readDoubleBE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readBytes(length: number): Buffer {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
      throw new RangeError("incomplete EQL transport byte sequence");
    }
    const value = Buffer.from(this.#buffer.subarray(this.#offset, this.#offset + length));
    this.#offset += length;
    return value;
  }

  readString(): string {
    const length = this.readVInt();
    return this.readBytes(length).toString("utf8");
  }

  readOptionalString(): string | undefined {
    return this.readBoolean() ? this.readString() : undefined;
  }

  readCollection<T>(read: () => T): T[] {
    const size = this.readCollectionSize();
    return Array.from({ length: size }, read);
  }

  readGenericValue(): unknown {
    const type = this.readByte();
    switch (type) {
      case -1: return null;
      case 0: return this.readString();
      case 1: return this.readInt();
      case 2: {
        const value = this.readLong();
        return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
      }
      case 3: return this.readFloat();
      case 4: return this.readDouble();
      case 5: return this.readBoolean();
      case 6: return this.readBytes(this.readVInt());
      case 7:
      case 8:
      case 24:
      case 25: return this.readCollection(() => this.readGenericValue());
      case 9:
      case 10: {
        const size = this.readCollectionSize();
        const result: Record<string, unknown> = {};
        for (let index = 0; index < size; index += 1) {
          const key = this.readGenericValue();
          if (typeof key !== "string") throw new Error("EQL transport map key must be a string");
          result[key] = this.readGenericValue();
        }
        return result;
      }
      case 11: return this.readByte();
      case 12: return Number(this.readLong());
      case 14:
      case 21: return this.readBytes(this.readVInt());
      case 15: return this.readString();
      case 16: {
        if (this.remaining < 2) throw new RangeError("incomplete EQL transport short");
        const value = this.#buffer.readInt16BE(this.#offset);
        this.#offset += 2;
        return value;
      }
      case 17: return this.readCollection(() => this.readInt());
      case 18: return this.readCollection(() => this.readLong().toString());
      case 19: return this.readCollection(() => this.readFloat());
      case 20: return this.readCollection(() => this.readDouble());
      case 23: {
        const zone = this.readString();
        const seconds = this.readZLong();
        if (this.remaining < 4) throw new RangeError("incomplete EQL transport timestamp");
        const nanos = this.readInt();
        return { zone, seconds: seconds.toString(), nanos };
      }
      case 26: return this.readString();
      default: throw new Error(`unsupported EQL generic transport value type [${type}]`);
    }
  }
}

function encodeEvent(event: EqlEventHit | { missing: true }): Buffer {
  const missing = Boolean(event && "missing" in event && event.missing === true);
  const fields = missing ? undefined : (event as { fields?: Record<string, unknown[]> }).fields;
  const source = missing ? Buffer.from("{}") : Buffer.from(JSON.stringify((event as { _source: Record<string, unknown> })._source));
  const encodedFields = fields === undefined
    ? Buffer.from([0])
    : Buffer.concat([
      Buffer.from([1]),
      encodeVInt(Object.keys(fields).length),
      ...Object.entries(fields).flatMap(([name, values]) => [
        encodeString(name),
        encodeString(name),
        encodeVInt(values.length),
        ...values.map(encodeGenericValue),
        encodeVInt(0),
        encodeVInt(0),
      ]),
    ]);
  return Buffer.concat([
    encodeString(missing ? "" : (event as { _index: string })._index),
    encodeString(missing ? "" : (event as { _id: string })._id),
    encodeVInt(source.length),
    source,
    encodedFields,
    Buffer.from([missing ? 1 : 0]),
  ]);
}

function encodeEvents(events: Array<EqlEventHit | { missing: true }>): Buffer {
  return Buffer.concat([encodeVInt(events.length), ...events.map(encodeEvent)]);
}

export function encodeEqlSearchResponsePayload(result: EqlSearchResult, transportVersion: number): Buffer {
  const { events, sequences, total } = result.hits;
  const encodedTotal = Buffer.concat([
    Buffer.from([1]),
    encodeVLong(BigInt(total.value)),
    encodeVInt(total.relation === "eq" ? 0 : 1),
  ]);
  const encodedEvents = Buffer.concat([
    Buffer.from([events === undefined ? 0 : 1]),
    ...(events === undefined ? [] : [encodeEvents(events)]),
  ]);
  const encodedSequences = Buffer.concat([
    Buffer.from([sequences === undefined ? 0 : 1]),
    ...(sequences === undefined ? [] : [
      encodeVInt(sequences.length),
      ...sequences.map((sequence) => Buffer.concat([
        encodeGenericValue(sequence.join_keys ?? []),
        encodeEvents(sequence.events),
      ])),
    ]),
  ]);
  return Buffer.concat([
    encodeVLong(BigInt(result.took)),
    Buffer.from([result.timed_out ? 1 : 0]),
    encodedTotal,
    encodedEvents,
    encodedSequences,
    Buffer.from([0]), // no async execution ID
    Buffer.from([result.is_partial ? 1 : 0, result.is_running ? 1 : 0]),
    encodeVInt(0), // shard failures
    ...(transportVersion >= MINIMUM_REMOTE_EQL_TRANSPORT_VERSION ? [encodeVInt(0)] : []), // empty directory metrics
  ]);
}

function readEvent(reader: EqlStreamReader): EqlEventHit | { missing: true } {
  const index = reader.readString();
  const id = reader.readString();
  const sourceBytes = reader.readBytes(reader.readVInt());
  const fieldsPresent = reader.readBoolean();
  const fields: Record<string, unknown[]> = {};
  if (fieldsPresent) {
    const fieldCount = reader.readCollectionSize();
    for (let fieldIndex = 0; fieldIndex < fieldCount; fieldIndex += 1) {
      const mapKey = reader.readString();
      const name = reader.readString();
      if (name !== mapKey) throw new Error("EQL transport document field map key does not match its name");
      fields[name] = reader.readCollection(() => reader.readGenericValue());
      reader.readCollection(() => reader.readGenericValue());
      const lookupFieldCount = reader.readVInt();
      if (lookupFieldCount !== 0) throw new Error("EQL transport lookup fields are not supported");
    }
  }
  const missing = reader.readBoolean();
  if (missing) return { missing: true };
  let source: Record<string, unknown> = {};
  if (sourceBytes.length > 0) {
    const parsed: unknown = JSON.parse(sourceBytes.toString("utf8"));
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) source = parsed as Record<string, unknown>;
  }
  return {
    _index: index,
    _id: id,
    _source: source,
    ...(Object.keys(fields).length === 0 ? {} : { fields }),
  };
}

function readEvents(reader: EqlStreamReader): EqlEventHit[] {
  return reader.readCollection(() => {
    const event = readEvent(reader);
    if ("missing" in event) throw new Error("EQL event results cannot contain missing events");
    return event;
  });
}

function readSequenceEvents(reader: EqlStreamReader): EqlSequenceHit["events"] {
  return reader.readCollection(() => readEvent(reader));
}

export function decodeEqlSearchResponse(
  packet: ElasticsearchTransportPacket,
  remoteAlias: string,
): EqlSearchResult {
  if (((packet.status ?? 0) & 0x02) !== 0) throw new Error("remote EQL transport action failed");
  const reader = new EqlStreamReader(packet.message, packet.variableHeaderLength);
  const took = Number(reader.readVLong());
  const timedOut = reader.readBoolean();
  const hasTotal = reader.readBoolean();
  const total = hasTotal
    ? { value: Number(reader.readVLong()), relation: reader.readVInt() === 0 ? "eq" as const : "gte" as const }
    : { value: 0, relation: "eq" as const };
  const events = reader.readBoolean() ? readEvents(reader) : undefined;
  const sequences = reader.readBoolean()
    ? reader.readCollection(() => {
      const joinKeys = reader.readGenericValue();
      if (!Array.isArray(joinKeys)) throw new Error("EQL transport sequence join keys must be an array");
      return {
        events: readSequenceEvents(reader).map((event) => {
          if ("missing" in event) return event;
          return { ...event, _index: `${remoteAlias}:${String(event._index)}` };
        }),
        ...(joinKeys.length === 0 ? {} : { join_keys: joinKeys }),
      };
    })
    : undefined;
  const asyncId = reader.readOptionalString();
  if (asyncId !== undefined) throw new Error("cross-cluster EQL transport does not support asynchronous results yet");
  const isPartial = reader.readBoolean();
  const isRunning = reader.readBoolean();
  const failureCount = reader.readVInt();
  if (failureCount > 0) throw new Error(`remote EQL search returned [${failureCount}] shard failures`);
  if (packet.transportVersion >= MINIMUM_REMOTE_EQL_TRANSPORT_VERSION) {
    const directoryMetricsCount = reader.readCollectionSize();
    if (directoryMetricsCount > 0) throw new Error("remote EQL search returned unsupported directory metrics");
  }
  if (reader.remaining !== 0) throw new Error("EQL transport response contains trailing bytes");
  const qualifiedEvents = events?.map((event) => {
    if ("missing" in event) return event;
    return { ...event, _index: `${remoteAlias}:${String(event._index)}` };
  });
  return {
    took,
    is_partial: isPartial,
    is_running: isRunning,
    timed_out: timedOut,
    hits: {
      total,
      ...(qualifiedEvents === undefined ? {} : { events: qualifiedEvents }),
      ...(sequences === undefined ? {} : { sequences }),
    },
  };
}

function skipIndicesOptions(reader: EqlStreamReader, transportVersion: number): ResolveIndexState {
  const flags = new Set(reader.readCollection(() => reader.readVInt()));
  const wildcardStates = new Set(reader.readCollection(() => reader.readVInt()));
  if (transportVersion >= INDICES_OPTIONS_RESOLUTION_MODE_TRANSPORT_VERSION) reader.readBoolean();
  return {
    ignoreUnavailable: flags.has(0),
    allowNoIndices: flags.has(2),
    expandOpen: wildcardStates.has(0),
    expandClosed: wildcardStates.has(1),
    expandHidden: wildcardStates.has(2),
  };
}

interface ResolveIndexState {
  ignoreUnavailable: boolean;
  allowNoIndices: boolean;
  expandOpen: boolean;
  expandClosed: boolean;
  expandHidden: boolean;
}

function readOptionalTimeValue(reader: EqlStreamReader): bigint | undefined {
  if (!reader.readBoolean()) return undefined;
  const duration = reader.readZLong();
  const unit = reader.readByte();
  const factors = [1n, 1_000n, 1_000_000n, 1_000_000_000n, 60_000_000_000n, 3_600_000_000_000n, 86_400_000_000_000n];
  const factor = factors[unit];
  if (factor === undefined) throw new Error(`invalid EQL time-unit ordinal [${unit}]`);
  return duration * factor;
}

function readOptionalBoolean(reader: EqlStreamReader): boolean | undefined {
  const value = reader.readByte();
  if (value === 2) return undefined;
  if (value === 0 || value === 1) return value === 1;
  throw new Error(`invalid EQL optional boolean [${value}]`);
}

export function decodeEqlSearchRequestPayload(payload: Buffer, transportVersion: number): {
  indices: string[];
  options: EqlSearchOptions;
} {
  if (transportVersion < MINIMUM_REMOTE_EQL_TRANSPORT_VERSION) {
    throw new Error(`cross-cluster EQL requires transport version [${MINIMUM_REMOTE_EQL_TRANSPORT_VERSION}] or newer`);
  }
  const reader = new EqlStreamReader(payload);
  const indices = reader.readCollection(() => reader.readString());
  const resolvedIndexOptions = skipIndicesOptions(reader, transportVersion);
  const filter = reader.readBoolean() ? readNamedQueryBuilder(reader, transportVersion) : undefined;
  const timestampField = reader.readString();
  const tiebreakerField = reader.readOptionalString();
  const eventCategoryField = reader.readString();
  const size = reader.readVInt();
  const fetchSize = reader.readVInt();
  const query = reader.readString();
  const ccsMinimizeRoundtrips = reader.readBoolean();
  const waitTimeout = readOptionalTimeValue(reader);
  readOptionalTimeValue(reader); // keep alive
  const keepOnCompletion = reader.readBoolean();
  if (waitTimeout !== undefined || keepOnCompletion) {
    throw new Error("cross-cluster EQL transport only supports synchronous requests");
  }
  const resultPosition = reader.readString();
  const fields = reader.readBoolean()
    ? reader.readCollection(() => {
      const field = reader.readString();
      const format = reader.readOptionalString();
      const includeUnmapped = readOptionalBoolean(reader);
      return {
        field,
        ...(format === undefined ? {} : { format }),
        ...(includeUnmapped === undefined ? {} : { include_unmapped: includeUnmapped }),
      };
    })
    : undefined;
  const runtimeMappingsValue = objectRecord(reader.readGenericValue());
  if (!runtimeMappingsValue) throw new Error("EQL transport runtime mappings must be a map");
  const runtimeMappings = runtimeMappingsValue;
  const maxSamplesPerKey = reader.readInt();
  const allowPartialSearchResults = readOptionalBoolean(reader);
  const allowPartialSequenceResults = readOptionalBoolean(reader);
  if (reader.remaining !== 0) throw new Error("EQL transport request contains trailing bytes");
  return {
    indices,
    options: {
      query,
      size,
      fetch_size: fetchSize,
      max_samples_per_key: maxSamplesPerKey,
      event_category_field: eventCategoryField,
      timestamp_field: timestampField,
      ...(tiebreakerField === undefined ? {} : { tiebreaker_field: tiebreakerField }),
      ...(filter === undefined ? {} : { filter }),
      result_position: resultPosition === "head" ? "head" : "tail",
      ...(fields === undefined ? {} : { fields }),
      ...(Object.keys(runtimeMappings).length === 0 ? {} : { runtime_mappings: runtimeMappings }),
      allow_no_indices: resolvedIndexOptions.allowNoIndices,
      index_options: resolvedIndexOptions,
      ...(allowPartialSearchResults === undefined ? {} : { allow_partial_search_results: allowPartialSearchResults }),
      ...(allowPartialSequenceResults === undefined ? {} : { allow_partial_sequence_results: allowPartialSequenceResults }),
      ccs_minimize_roundtrips: ccsMinimizeRoundtrips,
    },
  };
}
