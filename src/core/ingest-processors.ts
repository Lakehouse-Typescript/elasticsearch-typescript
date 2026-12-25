import { createHash } from "node:crypto";
import {
  jsonNumberTokensFor,
  parseJsonWithNumberTokens,
  type JsonNumberTokens,
} from "./json-number-tokens.js";

type DissectModifier = "none" | "skip" | "append" | "append_order" | "field_name" | "field_value";

const fingerprintDelimiter = Buffer.from([0]);
const fingerprintTrue = Buffer.from([1]);
const fingerprintFalse = Buffer.from([2]);
const uint64Mask = 0xffff_ffff_ffff_ffffn;
const murmurC1 = 0x87c37b91114253d5n;
const murmurC2 = 0x4cf5ad432745937fn;

export interface IngestFingerprintField {
  field: string;
  value: unknown;
}

export interface IngestJsonParseResult {
  value: unknown;
  numberTokens?: JsonNumberTokens;
}

function scanJsonString(input: string, start: number): { value: string; end: number } {
  if (input[start] !== '"') throw new SyntaxError("Expected a JSON string");
  let position = start + 1;
  while (position < input.length) {
    const character = input[position]!;
    if (character === '"') {
      const end = position + 1;
      return { value: JSON.parse(input.slice(start, end)) as string, end };
    }
    if (character === "\\") {
      position += 2;
      continue;
    }
    if (character.charCodeAt(0) < 0x20) throw new SyntaxError("Unescaped control character in JSON string");
    position += 1;
  }
  throw new SyntaxError("Unterminated JSON string");
}

function firstJsonValueEnd(input: string, allowDuplicateKeys: boolean): { start: number; end: number } {
  let position = 0;
  const skipWhitespace = (): void => {
    while (position < input.length && /[\t\n\r ]/u.test(input[position]!)) position += 1;
  };
  const expect = (character: string): void => {
    if (input[position] !== character) throw new SyntaxError(`Expected [${character}] in JSON input`);
    position += 1;
  };
  const parseString = (): string => {
    const parsed = scanJsonString(input, position);
    position = parsed.end;
    return parsed.value;
  };
  const parseValue = (): void => {
    skipWhitespace();
    const character = input[position];
    if (character === "{") {
      position += 1;
      skipWhitespace();
      if (input[position] === "}") {
        position += 1;
        return;
      }
      const keys = new Set<string>();
      while (position < input.length) {
        skipWhitespace();
        const key = parseString();
        if (!allowDuplicateKeys && keys.has(key)) throw new SyntaxError(`Duplicate field '${key}'`);
        keys.add(key);
        skipWhitespace();
        expect(":");
        parseValue();
        skipWhitespace();
        if (input[position] === "}") {
          position += 1;
          return;
        }
        expect(",");
      }
      throw new SyntaxError("Unterminated JSON object");
    }
    if (character === "[") {
      position += 1;
      skipWhitespace();
      if (input[position] === "]") {
        position += 1;
        return;
      }
      while (position < input.length) {
        parseValue();
        skipWhitespace();
        if (input[position] === "]") {
          position += 1;
          return;
        }
        expect(",");
      }
      throw new SyntaxError("Unterminated JSON array");
    }
    if (character === '"') {
      parseString();
      return;
    }
    for (const literal of ["true", "false", "null"]) {
      if (input.startsWith(literal, position)) {
        position += literal.length;
        return;
      }
    }
    const number = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/u.exec(input.slice(position));
    if (number) {
      position += number[0].length;
      return;
    }
    throw new SyntaxError(`Unexpected token in JSON input at position ${position}`);
  };

  skipWhitespace();
  const start = position;
  parseValue();
  return { start, end: position };
}

export function parseIngestJson(input: string, allowDuplicateKeys: boolean, strictJsonParsing: boolean): IngestJsonParseResult {
  const { start, end } = firstJsonValueEnd(input, allowDuplicateKeys);
  if (strictJsonParsing && input.slice(end).replace(/[\t\n\r ]/gu, "").length > 0) {
    throw new SyntaxError(`The input ${input} is not valid JSON and the strict_json_parsing parameter is true`);
  }
  const json = input.slice(start, end);
  const value = parseJsonWithNumberTokens(json);
  let numberTokens = jsonNumberTokensFor(value);
  if (typeof value === "number") numberTokens = { "": [json] };
  return { value, ...(numberTokens === undefined ? {} : { numberTokens }) };
}

function uint64(value: bigint): bigint {
  return value & uint64Mask;
}

function rotateLeft64(value: bigint, bits: bigint): bigint {
  return uint64((value << bits) | (value >> (64n - bits)));
}

function mixMurmurK1(value: bigint): bigint {
  return uint64(rotateLeft64(uint64(value * murmurC1), 31n) * murmurC2);
}

function mixMurmurK2(value: bigint): bigint {
  return uint64(rotateLeft64(uint64(value * murmurC2), 33n) * murmurC1);
}

function fmix64(value: bigint): bigint {
  let mixed = value ^ (value >> 33n);
  mixed = uint64(mixed * 0xff51afd7ed558ccdn);
  mixed ^= mixed >> 33n;
  mixed = uint64(mixed * 0xc4ceb9fe1a85ec53n);
  return uint64(mixed ^ (mixed >> 33n));
}

function readLittleEndianLong(bytes: Buffer, offset: number, count = 8): bigint {
  let value = 0n;
  for (let index = 0; index < count; index += 1) value |= BigInt(bytes[offset + index]!) << BigInt(index * 8);
  return value;
}

function murmurHash3Digest(bytes: Buffer): Buffer {
  let h1 = 0n;
  let h2 = 0n;
  let offset = 0;
  while (offset + 16 <= bytes.length) {
    const k1 = readLittleEndianLong(bytes, offset);
    const k2 = readLittleEndianLong(bytes, offset + 8);
    h1 ^= mixMurmurK1(k1);
    h1 = rotateLeft64(h1, 27n);
    h1 = uint64(h1 + h2);
    h1 = uint64(h1 * 5n + 0x52dce729n);
    h2 ^= mixMurmurK2(k2);
    h2 = rotateLeft64(h2, 31n);
    h2 = uint64(h2 + h1);
    h2 = uint64(h2 * 5n + 0x38495ab5n);
    offset += 16;
  }

  const remainder = bytes.length - offset;
  if (remainder > 8) h2 ^= mixMurmurK2(readLittleEndianLong(bytes, offset + 8, remainder - 8));
  if (remainder > 0) h1 ^= mixMurmurK1(readLittleEndianLong(bytes, offset, Math.min(remainder, 8)));
  h1 ^= BigInt(bytes.length);
  h2 ^= BigInt(bytes.length);
  h1 = uint64(h1 + h2);
  h2 = uint64(h2 + h1);
  h1 = fmix64(h1);
  h2 = fmix64(h2);
  h1 = uint64(h1 + h2);
  h2 = uint64(h2 + h1);

  const digest = Buffer.alloc(16);
  digest.writeBigUInt64BE(h1, 0);
  digest.writeBigUInt64BE(h2, 8);
  return digest;
}

function fingerprintNumberBytes(value: number, token?: string): Buffer {
  const floatingPoint = token !== undefined && /[.eE]/u.test(token);
  if (floatingPoint) {
    const bytes = Buffer.alloc(8);
    bytes.writeDoubleLE(value, 0);
    return bytes;
  }
  const integer = token !== undefined && /^-?\d+$/u.test(token)
    ? BigInt(token)
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (integer !== undefined) {
    const int32Minimum = -0x8000_0000n;
    const int32Maximum = 0x7fff_ffffn;
    if (integer >= int32Minimum && integer <= int32Maximum) {
      const bytes = Buffer.alloc(4);
      bytes.writeInt32LE(Number(integer), 0);
      return bytes;
    }
    const int64Minimum = -0x8000_0000_0000_0000n;
    const int64Maximum = 0x7fff_ffff_ffff_ffffn;
    if (integer >= int64Minimum && integer <= int64Maximum) {
      const bytes = Buffer.alloc(8);
      bytes.writeBigInt64LE(integer, 0);
      return bytes;
    }
    throw new TypeError("cannot convert object of type [java.math.BigInteger] to bytes");
  }
  const bytes = Buffer.alloc(8);
  bytes.writeDoubleLE(value, 0);
  return bytes;
}

function fingerprintValueBytes(value: unknown, token?: string): Buffer {
  if (typeof value === "string") return Buffer.from(value, "utf8");
  if (typeof value === "number") return fingerprintNumberBytes(value, token);
  if (typeof value === "boolean") return value ? fingerprintTrue : fingerprintFalse;
  if (value === null) return Buffer.alloc(0);
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (value instanceof Date) {
    const bytes = Buffer.alloc(8);
    bytes.writeBigInt64LE(BigInt(value.getTime()), 0);
    return bytes;
  }
  throw new TypeError(`cannot convert object of type [${value === undefined ? "null" : value.constructor?.name ?? typeof value}] to bytes`);
}

function compareFingerprintKeys(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function fingerprintFieldBytes(
  value: unknown,
  path: string,
  numberTokens: JsonNumberTokens | undefined,
  tokenPositions: Map<string, number>,
  output: Buffer[],
): void {
  if (Array.isArray(value)) {
    for (const item of value) fingerprintFieldBytes(item, path, numberTokens, tokenPositions, output);
    return;
  }
  if (value instanceof Map) {
    const entries = [...value.entries()].map(([key, child]) => [String(key), child] as const)
      .sort(([left], [right]) => compareFingerprintKeys(left, right));
    for (const [key, child] of entries) {
      output.push(fingerprintDelimiter, Buffer.from(key, "utf8"));
      fingerprintFieldBytes(child, path ? `${path}.${key}` : key, numberTokens, tokenPositions, output);
    }
    return;
  }
  if (value !== null && typeof value === "object" && !(value instanceof Date) && !(value instanceof Uint8Array)) {
    const entries = Object.entries(value as Record<string, unknown>).sort(([left], [right]) => compareFingerprintKeys(left, right));
    for (const [key, child] of entries) {
      output.push(fingerprintDelimiter, Buffer.from(key, "utf8"));
      fingerprintFieldBytes(child, path ? `${path}.${key}` : key, numberTokens, tokenPositions, output);
    }
    return;
  }

  let token: string | undefined;
  if (typeof value === "number") {
    const position = tokenPositions.get(path) ?? 0;
    tokenPositions.set(path, position + 1);
    const candidate = numberTokens?.[path]?.[position];
    if (candidate !== undefined && Object.is(Number(candidate), value)) token = candidate;
  }
  output.push(fingerprintDelimiter, fingerprintValueBytes(value, token));
}

export function fingerprintIngestFields(
  fields: IngestFingerprintField[],
  method: string,
  salt: string,
  numberTokens?: JsonNumberTokens,
): string {
  const input: Buffer[] = [];
  if (salt.trim().length > 0) input.push(Buffer.from(salt, "utf8"));
  for (const { field, value } of [...fields].sort((left, right) => compareFingerprintKeys(left.field, right.field))) {
    fingerprintFieldBytes(value, field, numberTokens, new Map(), input);
  }
  const bytes = Buffer.concat(input);
  const digest = method === "MurmurHash3" ? murmurHash3Digest(bytes) : createHash(method).update(bytes).digest();
  return digest.toString("base64");
}

interface DissectKey {
  name: string;
  modifier: DissectModifier;
  skipRightPadding: boolean;
  appendOrder?: number;
}

interface DissectPair {
  key: DissectKey;
  delimiter: string;
}

function dissectKey(raw: string): DissectKey {
  const skipRightPadding = raw.endsWith("->");
  const value = skipRightPadding ? raw.slice(0, -2) : raw;
  if (value === "" || value.startsWith("?")) {
    return { name: value.slice(1), modifier: "skip", skipRightPadding };
  }
  if (value.startsWith("+")) {
    const ordered = /^\+(.+)\/(\d+)$/u.exec(value);
    if (ordered) {
      return { name: ordered[1]!, modifier: "append_order", appendOrder: Number(ordered[2]), skipRightPadding };
    }
    if (value.length === 1) throw new Error("The key name could not be determined");
    return { name: value.slice(1), modifier: "append", skipRightPadding };
  }
  if (value.startsWith("*")) return { name: value.slice(1), modifier: "field_name", skipRightPadding };
  if (value.startsWith("&")) return { name: value.slice(1), modifier: "field_value", skipRightPadding };
  if (value.length === 0) return { name: "", modifier: "skip", skipRightPadding };
  return { name: value, modifier: "none", skipRightPadding };
}

function parseDissectPattern(pattern: string): { leading: string; pairs: DissectPair[] } {
  const firstKey = pattern.indexOf("%{");
  if (firstKey < 0) throw new Error("Unable to find any keys or delimiters");
  const leading = pattern.slice(0, firstKey);
  const pairs: DissectPair[] = [];
  let position = firstKey;
  while (position >= 0) {
    const keyStart = position + 2;
    const keyEnd = pattern.indexOf("}", keyStart);
    if (keyEnd < 0) throw new Error("The key name could not be determined");
    const nextKey = pattern.indexOf("%{", keyEnd + 1);
    pairs.push({
      key: dissectKey(pattern.slice(keyStart, keyEnd)),
      delimiter: pattern.slice(keyEnd + 1, nextKey < 0 ? pattern.length : nextKey),
    });
    position = nextKey;
  }
  if (pairs.length === 0 || pairs.every(({ key }) => key.modifier === "skip")) {
    throw new Error("Unable to find any keys or delimiters");
  }
  const references = new Map<string, { names: number; values: number }>();
  for (const { key } of pairs) {
    if (key.modifier === "field_name" || key.modifier === "field_value") {
      const current = references.get(key.name) ?? { names: 0, values: 0 };
      if (key.modifier === "field_name") current.names += 1;
      else current.values += 1;
      references.set(key.name, current);
    }
  }
  for (const [name, reference] of references) {
    if (reference.names !== 1 || reference.values !== 1) {
      throw new Error(`Found invalid key/reference associations for [${name}]`);
    }
  }
  return { leading, pairs };
}

export function dissectIngestFields(input: string, pattern: string, appendSeparator = ""): Record<string, string> | undefined {
  const { leading, pairs } = parseDissectPattern(pattern);
  if (!input.startsWith(leading) || input.length <= leading.length) return undefined;
  let position = leading.length;
  const values: string[] = [];
  for (const pair of pairs) {
    if (pair.delimiter.length === 0) {
      values.push(input.slice(position));
      position = input.length;
      continue;
    }
    const delimiterPosition = input.indexOf(pair.delimiter, position);
    if (delimiterPosition < 0) return undefined;
    values.push(input.slice(position, delimiterPosition));
    position = delimiterPosition + pair.delimiter.length;
    if (pair.key.skipRightPadding) {
      while (input.startsWith(pair.delimiter, position)) position += pair.delimiter.length;
    }
  }

  const appendNames = new Set(pairs.filter(({ key }) => key.modifier === "append" || key.modifier === "append_order").map(({ key }) => key.name));
  const fields: Record<string, string> = {};
  const appended = new Map<string, Array<{ value: string; order: number }>>();
  const references = new Map<string, { field?: string; value?: string }>();
  let implicitAppendOrder = -1000;
  for (let index = 0; index < pairs.length; index += 1) {
    const key = pairs[index]!.key;
    const value = values[index]!;
    if (key.modifier === "skip") continue;
    if (key.modifier === "field_name" || key.modifier === "field_value") {
      const reference = references.get(key.name) ?? {};
      if (key.modifier === "field_name") reference.field = value;
      else reference.value = value;
      references.set(key.name, reference);
      continue;
    }
    if (key.modifier === "append" || key.modifier === "append_order" || appendNames.has(key.name)) {
      const order = key.modifier === "append_order" ? key.appendOrder! : implicitAppendOrder++;
      const entries = appended.get(key.name) ?? [];
      entries.push({ value, order });
      appended.set(key.name, entries);
      continue;
    }
    fields[key.name] = value;
  }
  for (const reference of references.values()) {
    if (reference.field !== undefined && reference.value !== undefined) fields[reference.field] = reference.value;
  }
  for (const [name, entries] of appended) {
    fields[name] = entries.sort((left, right) => left.order - right.order).map(({ value }) => value).join(appendSeparator);
  }
  return Object.keys(fields).length > 0 ? fields : undefined;
}

export function parseIngestCsv(input: string, separator: string, quote: string, trim: boolean): string[] {
  const fields: string[] = [];
  let state: "start" | "unquoted" | "quoted" | "quoted_end" = "start";
  let value = "";
  const push = (): void => {
    fields.push(value);
    value = "";
    state = "start";
  };
  const whitespace = (character: string): boolean => character === " " || character === "\t";
  for (let position = 0; position < input.length; position += 1) {
    const character = input[position]!;
    if (state === "start") {
      if (character === quote) state = "quoted";
      else if (character === separator) push();
      else if (trim && whitespace(character)) continue;
      else if (character === "\n" || character === "\r") throw new Error(`Illegal character inside unquoted field at ${position}`);
      else {
        value = character;
        state = "unquoted";
      }
    } else if (state === "unquoted") {
      if (character === separator) {
        if (trim) value = value.replace(/[ \t]+$/u, "");
        push();
      } else if (character === quote || character === "\n" || character === "\r") {
        throw new Error(`Illegal character inside unquoted field at ${position}`);
      } else value += character;
    } else if (state === "quoted") {
      if (character === quote) {
        if (input[position + 1] === quote) {
          value += quote;
          position += 1;
        } else state = "quoted_end";
      } else value += character;
    } else if (character === separator) push();
    else if (!whitespace(character)) throw new Error(`character [${character}] after quoted field at ${position}`);
  }
  if (state === "quoted") throw new Error("Unmatched quote");
  if (state === "unquoted") {
    if (trim) value = value.replace(/[ \t]+$/u, "");
    fields.push(value);
  } else if (state === "quoted_end" || fields.length > 0) fields.push(value);
  return fields;
}

type ZonedDateParts = { year: number; month: number; day: number; hour: number; minute: number; second: number; millisecond: number };
export interface ParsedIngestDate {
  date: Date;
  nanosecond: number;
}

export function normalizeIngestLocale(value: string): string {
  const cached = ingestDateLocaleCache.get(value);
  if (cached !== undefined) return cached;
  const aliases: Record<string, string> = {
    english: "en", french: "fr", german: "de", italian: "it", spanish: "es", dutch: "nl",
    japanese: "ja", chinese: "zh", korean: "ko", portuguese: "pt", russian: "ru",
  };
  const candidate = aliases[value.trim().toLowerCase()] ?? value.trim().replace(/_/gu, "-");
  const locale = Intl.getCanonicalLocales(candidate)[0];
  if (!locale) throw new RangeError(`invalid locale [${value}]`);
  if (Intl.DateTimeFormat.supportedLocalesOf([locale]).length === 0) throw new RangeError(`invalid locale [${value}]`);
  new Intl.DateTimeFormat(locale);
  return cacheIngestDateValue(ingestDateLocaleCache, value, locale);
}

/** Fails with a RangeError when the time zone does not exist. */
function zonedDateFormatter(timezone: string): Intl.DateTimeFormat {
  return ingestDateZoneFormatterCache.get(timezone) ?? cacheIngestDateValue(ingestDateZoneFormatterCache, timezone, new Intl.DateTimeFormat("en-US", {
    timeZone: timezone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    hourCycle: "h23",
    minute: "2-digit",
    second: "2-digit",
    weekday: "short",
  }));
}

const utcWeekdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

function zonedDateParts(date: Date, timezone: string): ZonedDateParts & { weekday: string } {
  // Formatting is slow. It is still needed for earlier years, which it counts backwards.
  if (timezone === "UTC" && date.getUTCFullYear() >= 1) {
    return {
      year: date.getUTCFullYear(),
      month: date.getUTCMonth() + 1,
      day: date.getUTCDate(),
      hour: date.getUTCHours(),
      minute: date.getUTCMinutes(),
      second: date.getUTCSeconds(),
      millisecond: date.getUTCMilliseconds(),
      weekday: utcWeekdays[date.getUTCDay()]!,
    };
  }
  const parts = zonedDateFormatter(timezone).formatToParts(date);
  const value = (name: Intl.DateTimeFormatPartTypes): string => parts.find((part) => part.type === name)?.value ?? "0";
  return {
    year: Number(value("year")),
    month: Number(value("month")),
    day: Number(value("day")),
    hour: Number(value("hour")),
    minute: Number(value("minute")),
    second: Number(value("second")),
    millisecond: date.getUTCMilliseconds(),
    weekday: value("weekday"),
  };
}

function dateFromZonedParts(parts: ZonedDateParts, timezone: string): Date {
  const expectedDate = new Date(0);
  expectedDate.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  expectedDate.setUTCHours(parts.hour, parts.minute, parts.second, parts.millisecond);
  const expected = expectedDate.getTime();
  let timestamp = expected;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const actual = zonedDateParts(new Date(timestamp), timezone);
    const actualTimestamp = Date.UTC(actual.year, actual.month - 1, actual.day, actual.hour, actual.minute, actual.second, actual.millisecond);
    timestamp += expected - actualTimestamp;
  }
  return new Date(timestamp);
}

function ingestTimezoneOffsetMillis(value: string): number | undefined {
  if (/^Z$/iu.test(value)) return 0;
  const match = /^([+-])(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?$/u.exec(value);
  if (!match) return undefined;
  const hours = Number(match[2]);
  const minutes = Number(match[3] ?? 0);
  const seconds = Number(match[4] ?? 0);
  if (hours > 18 || hours === 18 && (minutes > 0 || seconds > 0) || minutes > 59 || seconds > 59) return undefined;
  return (hours * 3_600 + minutes * 60 + seconds) * 1_000 * (match[1] === "+" ? 1 : -1);
}

function parseIngestIso8601(value: string, timezone: string): ParsedIngestDate | undefined {
  const match = /^(-?\d{4})(?:-(\d{2})(?:-(\d{2}))?)?(?:T(?:([0-2]\d)(?::([0-5]\d)(?::([0-5]\d)(?:([.,])(\d{1,9}))?)?)?([A-Za-z][A-Za-z0-9_+./:-]*|[+-]\d{1,2}(?::?\d{2})?(?::?\d{2})?)?)?)?$/u.exec(value);
  if (!match) return undefined;
  const parts: ZonedDateParts = {
    year: Number(match[1]),
    month: Number(match[2] ?? 1),
    day: Number(match[3] ?? 1),
    hour: Number(match[4] ?? 0),
    minute: Number(match[5] ?? 0),
    second: Number(match[6] ?? 0),
    millisecond: 0,
  };
  const nanosecond = Number((match[8] ?? "").padEnd(9, "0") || 0);
  parts.millisecond = Math.floor(nanosecond / 1_000_000);
  if (parts.month < 1 || parts.month > 12 || parts.day < 1 || parts.day > 31 || parts.hour > 23
    || parts.minute > 59 || parts.second > 59) return undefined;
  const calendarDate = new Date(0);
  calendarDate.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  if (calendarDate.getUTCFullYear() !== parts.year || calendarDate.getUTCMonth() + 1 !== parts.month
    || calendarDate.getUTCDate() !== parts.day) return undefined;

  let zone = match[9];
  if (zone && /^(?:UTC|GMT)([+-].*)?$/iu.test(zone)) {
    const zoneMatch = /^(?:UTC|GMT)([+-].*)?$/iu.exec(zone);
    zone = zoneMatch?.[1] ?? "Z";
  }
  const offset = zone === undefined ? undefined : ingestTimezoneOffsetMillis(zone);
  if (zone !== undefined && offset === undefined) {
    const aliases: Record<string, string> = { PST: "America/Los_Angeles", PDT: "America/Los_Angeles", MST: "America/Denver", MDT: "America/Denver", CST: "America/Chicago", CDT: "America/Chicago", EST: "America/New_York", EDT: "America/New_York", CET: "Europe/Paris", CEST: "Europe/Paris", JST: "Asia/Tokyo" };
    const namedZone = aliases[zone.toUpperCase()] ?? zone;
    try {
      zonedDateFormatter(namedZone);
      return { date: dateFromZonedParts(parts, namedZone), nanosecond };
    } catch {
      return undefined;
    }
  }
  if (zone !== undefined) {
    const utcBase = new Date(0);
    utcBase.setUTCFullYear(parts.year, parts.month - 1, parts.day);
    utcBase.setUTCHours(parts.hour, parts.minute, parts.second, parts.millisecond);
    return Number.isFinite(utcBase.getTime()) ? { date: new Date(utcBase.getTime() - offset!), nanosecond } : undefined;
  }
  try {
    zonedDateFormatter(timezone);
    const date = dateFromZonedParts(parts, timezone);
    return Number.isFinite(date.getTime()) ? { date, nanosecond } : undefined;
  } catch {
    return undefined;
  }
}

function parseDateWithPattern(value: string, pattern: string, timezone: string, localeValue = "en"): ParsedIngestDate | undefined {
  return parseIngestDatePattern(value, pattern, timezone, localeValue);
}

export function parseIngestDateValue(
  value: unknown,
  formats: string[],
  timezone: string,
  locale = "en",
  allowEpochAliases = false,
): ParsedIngestDate | undefined {
  if (value === null || value === undefined || typeof value === "object") return undefined;
  const input = String(value);
  for (const format of formats) {
    if (format === "ISO8601") {
      const iso = parseIngestIso8601(input, timezone);
      if (iso) return iso;
    } else if (format === "UNIX" || allowEpochAliases && format === "epoch_second") {
      const seconds = Number(input);
      const date = new Date(Math.trunc(seconds * 1_000));
      if (Number.isFinite(seconds) && Number.isFinite(date.getTime())) {
        return { date, nanosecond: date.getUTCMilliseconds() * 1_000_000 };
      }
    } else if (format === "UNIX_MS" || allowEpochAliases && format === "epoch_millis") {
      if (!/^[+-]?\d+$/u.test(input)) continue;
      try {
        const bigMilliseconds = BigInt(input);
        const milliseconds = Number(bigMilliseconds);
        const date = new Date(milliseconds);
        if (Number.isFinite(milliseconds) && Number.isFinite(date.getTime())) return { date, nanosecond: date.getUTCMilliseconds() * 1_000_000 };
      } catch {
        continue;
      }
    } else if (format === "TAI64N") {
      const tai = input.startsWith("@") ? input.slice(1) : input;
      if (!/^[0-9a-fA-F]{24}$/u.test(tai)) continue;
      try {
        const base = BigInt(`0x${tai.slice(1, 16)}`);
        const remainder = BigInt(`0x${tai.slice(16, 24)}`);
        const timestamp = Number(base * 1_000n - 10_000n + remainder / 1_000_000n);
        const parsedTai = new Date(timestamp);
        if (Number.isFinite(parsedTai.getTime())) return { date: parsedTai, nanosecond: parsedTai.getUTCMilliseconds() * 1_000_000 };
      } catch {
        continue;
      }
    }
    const customFormat = format.startsWith("8") ? format.slice(1) : format;
    const custom = parseDateWithPattern(input, customFormat, timezone, locale);
    if (custom) return custom;
  }
  return undefined;
}

export function ingestDateParseFailureCause(value: string, formats: string[]): Error {
  const configuredFormat = formats.at(-1) ?? "";
  const format = configuredFormat.startsWith("8") ? configuredFormat.slice(1) : configuredFormat;
  if (!configuredFormat) return new Error(`failed to parse date field [${value}] with no configured format`);
  if (!(["ISO8601", "UNIX", "UNIX_MS", "TAI64N"].includes(configuredFormat))) {
    try {
      compileIngestDateInputPattern(format);
    } catch (error) {
      return error instanceof Error ? error : new Error(String(error));
    }
  }
  const displayFormat = configuredFormat === "ISO8601" ? "iso8601" : format;
  return new Error(`failed to parse date field [${value}] with format [${displayFormat}]`);
}

function parseIngestDate(value: unknown, formats: string[], timezone: string): Date | undefined {
  return parseIngestDateValue(value, formats, timezone, "en", true)?.date;
}

function roundedIngestDate(date: Date, rounding: string, timezone: string): Date {
  const parts = zonedDateParts(date, timezone);
  if (rounding === "y" || rounding === "1y") {
    parts.month = 1;
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "M" || rounding === "1M") {
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "w" || rounding === "1w") {
    const weekday = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"].indexOf(parts.weekday);
    const utcDate = new Date(Date.UTC(parts.year, parts.month - 1, parts.day - ((weekday + 6) % 7)));
    parts.year = utcDate.getUTCFullYear();
    parts.month = utcDate.getUTCMonth() + 1;
    parts.day = utcDate.getUTCDate();
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "d" || rounding === "1d") {
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (["h", "H", "1h"].includes(rounding)) {
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "m" || rounding === "1m") {
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "s" || rounding === "1s") {
    parts.millisecond = 0;
  } else throw new Error(`unsupported date_rounding [${rounding}]`);
  return dateFromZonedParts(parts, timezone);
}

type IngestDatePatternPart =
  | { kind: "literal"; value: string }
  | { kind: "field"; symbol: string; width: number }
  | { kind: "optional_start" }
  | { kind: "optional_end" };

const ingestDatePatternSymbols = new Set([
  "G", "u", "y", "D", "M", "L", "d", "g", "Q", "q", "Y", "w", "W", "E", "e", "c", "F", "a", "B", "h", "K", "k", "H", "m", "s",
  "S", "A", "n", "N", "V", "v", "z", "O", "X", "x", "Z", "p",
]);
const ingestDatePatternExactWidths: Record<string, number[]> = {
  V: [2], v: [1, 4], O: [1, 4], W: [1], F: [1], c: [1],
};
const ingestDatePatternMaximumWidths: Record<string, number> = {
  G: 5, u: 19, y: 19, D: 3, M: 5, L: 5, d: 2, g: 19, Q: 5, q: 5, Y: 19, w: 2,
  E: 5, e: 5, a: 5, B: 5, h: 2, K: 2, k: 2, H: 2, m: 2, s: 2, S: 9, A: 19,
  n: 19, N: 19, z: 4, X: 5, x: 5, Z: 5,
};
const ingestDateMinimumFourDayRegions = new Set([
  "AD", "AT", "AX", "BE", "BG", "CH", "CZ", "DE", "DK", "EE", "ES", "FI", "FO", "FR", "GB", "GF", "GG", "GI", "GP", "GR",
  "HU", "IE", "IM", "IS", "IT", "LI", "LT", "LU", "MC", "MQ", "NL", "NO", "PL", "PT", "RE", "RU", "SE", "SJ", "SK", "SM", "VA",
]);

function tokenizeIngestDatePattern(format: string): IngestDatePatternPart[] {
  const parts: IngestDatePatternPart[] = [];
  for (let position = 0; position < format.length;) {
    const character = format[position]!;
    if (character === "'") {
      if (format[position + 1] === "'") {
        parts.push({ kind: "literal", value: "'" });
        position += 2;
        continue;
      }
      let literal = "";
      position += 1;
      let closed = false;
      while (position < format.length) {
        if (format[position] === "'") {
          if (format[position + 1] === "'") {
            literal += "'";
            position += 2;
          } else {
            position += 1;
            closed = true;
            break;
          }
        } else {
          literal += format[position]!;
          position += 1;
        }
      }
      if (!closed) throw new Error(`Invalid format: [${format}]: Unterminated quote`);
      if (literal.length > 0) parts.push({ kind: "literal", value: literal });
      continue;
    }
    if (character === "[") {
      parts.push({ kind: "optional_start" });
      position += 1;
      continue;
    }
    if (character === "]") {
      parts.push({ kind: "optional_end" });
      position += 1;
      continue;
    }
    if (/[A-Za-z]/u.test(character)) {
      if (!ingestDatePatternSymbols.has(character)) throw new Error(`Invalid format: [${format}]: Unknown pattern letter: ${character}`);
      let end = position + 1;
      while (format[end] === character) end += 1;
      parts.push({ kind: "field", symbol: character, width: end - position });
      position = end;
      continue;
    }
    if (character === "#" || character === "{" || character === "}") {
      throw new Error(`Invalid format: [${format}]: Reserved pattern character: ${character}`);
    }
    let end = position + 1;
    while (end < format.length && !/[A-Za-z'\[\]#{}]/u.test(format[end]!)) end += 1;
    parts.push({ kind: "literal", value: format.slice(position, end) });
    position = end;
  }

  let optionalDepth = 0;
  let paddingWidth: number | undefined;
  for (let index = 0; index < parts.length; index += 1) {
    const part = parts[index]!;
    if (part.kind === "optional_start") optionalDepth += 1;
    else if (part.kind === "optional_end") {
      optionalDepth -= 1;
      if (optionalDepth < 0) throw new Error(`Invalid format: [${format}]: Unexpected optional section end`);
    } else if (part.kind === "field") {
      const { symbol, width } = part;
      if (symbol === "p") {
        if (paddingWidth !== undefined || width > 19) throw new Error(`Invalid format: [${format}]: Invalid pad width`);
        paddingWidth = width;
        continue;
      }
      const countValid = width >= 1 && (ingestDatePatternExactWidths[symbol]?.includes(width)
        ?? width <= (ingestDatePatternMaximumWidths[symbol] ?? 0));
      if (!countValid) throw new Error(`Invalid format: [${format}]: Too many pattern letters: ${symbol}`);
      if (paddingWidth !== undefined) paddingWidth = undefined;
    } else if (paddingWidth !== undefined) {
      paddingWidth = undefined;
    }
  }
  if (optionalDepth !== 0) throw new Error(`Invalid format: [${format}]: Unterminated optional section`);
  if (paddingWidth !== undefined) throw new Error(`Invalid format: [${format}]: Pad modifier has no following value`);
  return parts;
}

export function validateIngestDateOutputFormat(format: string): void {
  if (format.length === 0) throw new Error("Date output format must not be empty");
  tokenizeIngestDatePattern(format);
}

function epochDayInUtc(year: number, month: number, day: number): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(0, 0, 0, 0);
  return Math.floor(date.getTime() / 86_400_000);
}

function isoWeekday(epochDay: number): number {
  return (new Date(epochDay * 86_400_000).getUTCDay() + 6) % 7 + 1;
}

function startOfWeekYear(year: number, firstDay: number, minimalDays: number): number {
  const januaryFirst = epochDayInUtc(year, 1, 1);
  const daysBeforeFirstDay = (isoWeekday(januaryFirst) - firstDay + 7) % 7;
  const firstWeek = januaryFirst - daysBeforeFirstDay;
  return 7 - daysBeforeFirstDay >= minimalDays ? firstWeek : firstWeek + 7;
}

function weekBasedYearAndNumber(epochDay: number, calendarYear: number, firstDay: number, minimalDays: number): { year: number; week: number } {
  let year = calendarYear;
  if (epochDay < startOfWeekYear(year, firstDay, minimalDays)) year -= 1;
  else if (epochDay >= startOfWeekYear(year + 1, firstDay, minimalDays)) year += 1;
  return { year, week: Math.floor((epochDay - startOfWeekYear(year, firstDay, minimalDays)) / 7) + 1 };
}

function weekOfMonth(epochDay: number, year: number, month: number, firstDay: number, minimalDays: number): number {
  const monthStart = epochDayInUtc(year, month, 1);
  const daysBeforeFirstDay = (isoWeekday(monthStart) - firstDay + 7) % 7;
  const firstWeek = monthStart - daysBeforeFirstDay;
  const firstCount = 7 - daysBeforeFirstDay >= minimalDays ? firstWeek : firstWeek + 7;
  return epochDay < firstCount ? 0 : Math.floor((epochDay - firstCount) / 7) + 1;
}

type IngestDateInputField = { symbol: string; width: number; group: string; padding?: number };
type CompiledIngestDateInputPattern = { regex: RegExp; fields: IngestDateInputField[] };

const ingestDateLocaleCache = new Map<string, string>();
const ingestDateZoneFormatterCache = new Map<string, Intl.DateTimeFormat>();
const ingestDateLocaleWeekCache = new Map<string, { firstDay: number; minimalDays: number }>();
const ingestDateInputPatternCache = new Map<string, CompiledIngestDateInputPattern>();
const ingestDateLocalizedFieldCache = new Map<string, Map<string, number>>();
const ingestDateLocalizedDigitCache = new Map<string, Map<string, string>>();
const ingestDateFlexiblePeriodCache = new Map<string, Map<string, number[]>>();

function cacheIngestDateValue<T>(cache: Map<string, T>, key: string, value: T, limit = 128): T {
  if (!cache.has(key) && cache.size >= limit) {
    const oldestKey = cache.keys().next().value;
    if (oldestKey !== undefined) cache.delete(oldestKey);
  }
  cache.set(key, value);
  return value;
}

function escapeIngestDateRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

function ingestDateInputNumberPattern(symbol: string, width: number): string {
  const digit = "\\p{Nd}";
  const maximumDigits: Record<string, number> = {
    u: 19, y: 19, Y: 19, D: 3, M: 2, L: 2, d: 2, g: 19, Q: 1, q: 1, w: 2, W: 1, F: 1,
    e: 2, c: 2, h: 2, K: 2, k: 2, H: 2, m: 2, s: 2, S: 9, A: 8, n: 9, N: 14,
  };
  const year = symbol === "u" || symbol === "y" || symbol === "Y";
  if (symbol === "S") return `${digit}{${width}}`;
  if (year && width === 2) return `${digit}{2}`;
  if (width === 1) {
    const sign = symbol === "u" || symbol === "Y" || symbol === "g" ? "[+-]?" : "";
    return `${sign}${digit}{1,${maximumDigits[symbol] ?? 19}}`;
  }
  if (year && width >= 4) return `[+-]?${digit}{${width},19}`;
  return `${digit}{${width}}`;
}

function ingestDateInputFieldPattern(symbol: string, width: number): string {
  if (symbol === "M" || symbol === "L") return width <= 2 ? ingestDateInputNumberPattern(symbol, width) : "[\\p{L}\\p{M}.]+";
  if (symbol === "Q" || symbol === "q") return width <= 2 ? ingestDateInputNumberPattern(symbol, width) : "[\\p{L}\\p{M}\\p{N}.ºª \\u00a0-]+";
  if (symbol === "E" || (symbol === "e" || symbol === "c") && width >= 3) return "[\\p{L}\\p{M}.]+";
  if (symbol === "e" || symbol === "c") return ingestDateInputNumberPattern(symbol, width);
  if (symbol === "G" || symbol === "a") return "[\\p{L}\\p{M}. \\u00a0]+";
  if (symbol === "B") return "[\\p{L}\\p{M}. \\u00a0-]+";
  if (symbol === "V") return "[A-Za-z_+-][A-Za-z0-9_+./:-]*";
  if (symbol === "v" || symbol === "z") return "[\\p{L}\\p{M}\\p{N}_+./:-]+(?:[ \\u00a0][\\p{L}\\p{M}\\p{N}_+./:-]+)*";
  if (symbol === "O") return "(?:GMT|UTC)(?:[+-]\\d{1,2}(?::?\\d{2})?(?::?\\d{2})?)?";
  if (symbol === "X" || symbol === "x") {
    const zero = symbol === "X" ? "Z|" : "";
    if (width === 1) return `${zero}[+-]\\d{2}(?:\\d{2}(?:\\d{2})?)?`;
    if (width === 2) return `${zero}[+-]\\d{4}`;
    if (width === 3) return `${zero}[+-]\\d{2}:\\d{2}`;
    if (width === 4) return `${zero}[+-]\\d{4}(?:\\d{2})?`;
    return `${zero}[+-]\\d{2}:\\d{2}(?::\\d{2})?`;
  }
  if (symbol === "Z") {
    if (width <= 3) return "[+-]\\d{4}";
    if (width === 4) return "(?:GMT|UTC)(?:[+-]\\d{1,2}(?::?\\d{2})?(?::?\\d{2})?)?";
    return "Z|[+-]\\d{2}:\\d{2}(?::\\d{2})?";
  }
  return ingestDateInputNumberPattern(symbol, width);
}

function compileIngestDateInputPattern(pattern: string): CompiledIngestDateInputPattern {
  const cached = ingestDateInputPatternCache.get(pattern);
  if (cached) return cached;
  const parts = tokenizeIngestDatePattern(pattern);
  const fields: IngestDateInputField[] = [];
  let expression = "^";
  let padding: number | undefined;
  for (const part of parts) {
    if (part.kind === "optional_start") {
      expression += "(?:";
      continue;
    }
    if (part.kind === "optional_end") {
      expression += ")?";
      continue;
    }
    if (part.kind === "literal") {
      expression += escapeIngestDateRegex(padding === undefined ? part.value : part.value.padStart(padding, " "));
      padding = undefined;
      continue;
    }
    if (part.symbol === "p") {
      padding = part.width;
      continue;
    }
    const group = `f${fields.length}`;
    const valuePattern = ingestDateInputFieldPattern(part.symbol, part.width);
    expression += `(?<${group}>${padding === undefined ? "" : " *"}${valuePattern})`;
    fields.push({ symbol: part.symbol, width: part.width, group, ...(padding === undefined ? {} : { padding }) });
    padding = undefined;
  }
  expression += "$";
  const compiled = { regex: new RegExp(expression, "u"), fields };
  return cacheIngestDateValue(ingestDateInputPatternCache, pattern, compiled, 256);
}

function normalizeIngestDateLabel(value: string, locale: string): string {
  return value.trim().toLocaleLowerCase(locale).normalize("NFC").replace(/\.$/u, "");
}

function ingestDateTextPart(
  date: Date,
  locale: string,
  options: Intl.DateTimeFormatOptions,
  type: Intl.DateTimeFormatPartTypes,
): string {
  return new Intl.DateTimeFormat(locale, { calendar: "gregory", timeZone: "UTC", ...options })
    .formatToParts(date).find((part) => part.type === type)?.value ?? "";
}

function ingestDateForUtc(year: number, month: number, day: number, hour = 0): Date {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, 0, 0, 0);
  return date;
}

function ingestLocalizedDateDigits(locale: string): Map<string, string> {
  const cached = ingestDateLocalizedDigitCache.get(locale);
  if (cached) return cached;
  const formatter = new Intl.NumberFormat(locale, { useGrouping: false });
  const digits = new Map<string, string>();
  for (let digit = 0; digit <= 9; digit += 1) {
    const localDigit = formatter.format(digit).match(/\p{Nd}/u)?.[0];
    if (localDigit) digits.set(localDigit, String(digit));
  }
  return cacheIngestDateValue(ingestDateLocalizedDigitCache, locale, digits);
}

function ingestAsciiDateDigits(value: string, digits: Map<string, string>): string {
  return value.replace(/\p{Nd}/gu, (digit) => digits.get(digit) ?? digit);
}

function ingestDateLocaleWeekInfo(locale: string): { firstDay: number; minimalDays: number } {
  const cached = ingestDateLocaleWeekCache.get(locale);
  if (cached) return cached;
  const localized = new Intl.Locale(locale) as Intl.Locale & { weekInfo?: { firstDay: number; minimalDays: number } };
  const info = localized.weekInfo;
  return cacheIngestDateValue(ingestDateLocaleWeekCache, locale, {
    firstDay: info?.firstDay ?? 1,
    minimalDays: info?.minimalDays ?? (ingestDateMinimumFourDayRegions.has(localized.region ?? "") ? 4 : 1),
  });
}

function ingestDateLocalizedFieldValue(symbol: string, width: number, rawValue: string, locale: string): number | undefined {
  const raw = normalizeIngestDateLabel(rawValue, locale);
  const cacheKey = `${locale}|${symbol}|${width}`;
  let localizedValues = ingestDateLocalizedFieldCache.get(cacheKey);
  if (localizedValues) return localizedValues.get(raw);
  localizedValues = new Map<string, number>();
  const addLabel = (label: string, value: number): void => {
    const normalized = normalizeIngestDateLabel(label, locale);
    if (!localizedValues!.has(normalized)) localizedValues!.set(normalized, value);
  };
  if (symbol === "M" || symbol === "L") {
    const monthWidth = width === 3 ? "short" : width === 4 ? "long" : "narrow";
    for (const month of Array.from({ length: 12 }, (_, index) => index + 1)) {
      const date = ingestDateForUtc(2024, month, 1);
      const options: Intl.DateTimeFormatOptions = symbol === "L"
        ? { month: monthWidth }
        : { year: "numeric", month: monthWidth, day: "numeric" };
      addLabel(ingestDateTextPart(date, locale, options, "month"), month);
    }
  }
  if (symbol === "E" || symbol === "e" || symbol === "c") {
    const weekdayWidth = width === 3 ? "short" : width === 4 ? "long" : "narrow";
    for (const weekday of Array.from({ length: 7 }, (_, index) => index + 1)) {
      const date = ingestDateForUtc(2024, 1, weekday);
      addLabel(ingestDateTextPart(date, locale, { weekday: weekdayWidth }, "weekday"), weekday);
    }
  }
  if (symbol === "Q" || symbol === "q") {
    for (const quarter of [1, 2, 3, 4]) addLabel(quarterName(locale, quarter, width, symbol === "q"), quarter);
  }
  if (symbol === "G") {
    const eraWidth = width === 5 ? "narrow" : width === 4 ? "long" : "short";
    for (const [era, year] of [[1, 1], [0, 0]] as const) {
      const label = ingestDateTextPart(ingestDateForUtc(year, 1, 1), locale, { era: eraWidth, year: "numeric" }, "era");
      addLabel(label, era);
    }
  }
  if (symbol === "a") {
    for (const [amPm, hour] of [[0, 0], [1, 12]] as const) {
      const label = ingestDateTextPart(ingestDateForUtc(2024, 1, 1, hour), locale, {
        hour: "numeric", hourCycle: "h12",
      }, "dayPeriod");
      addLabel(label, amPm);
    }
  }
  cacheIngestDateValue(ingestDateLocalizedFieldCache, cacheKey, localizedValues);
  return localizedValues.get(raw);
}

function ingestDateFlexiblePeriodHours(rawValue: string, locale: string, width: number): number[] {
  const raw = normalizeIngestDateLabel(rawValue, locale);
  const periodWidth = width === 5 ? "narrow" : width === 4 ? "long" : "short";
  const cacheKey = `${locale}|${width}`;
  let periods = ingestDateFlexiblePeriodCache.get(cacheKey);
  if (!periods) {
    periods = new Map<string, number[]>();
    for (const hour of Array.from({ length: 24 }, (_, index) => index)) {
      const label = ingestDateTextPart(ingestDateForUtc(2024, 1, 1, hour), locale, {
        hour: "numeric", hourCycle: "h12", dayPeriod: periodWidth,
      }, "dayPeriod");
      const normalized = normalizeIngestDateLabel(label, locale);
      const hours = periods.get(normalized) ?? [];
      hours.push(hour);
      periods.set(normalized, hours);
    }
    cacheIngestDateValue(ingestDateFlexiblePeriodCache, cacheKey, periods);
  }
  return periods.get(raw) ?? [];
}

function ingestDateOffsetFromPattern(value: string): number | undefined {
  const normalized = value.trim();
  const prefix = /^(?:GMT|UTC)(.*)$/iu.exec(normalized);
  const offset = prefix ? prefix[1] || "Z" : normalized;
  return ingestTimezoneOffsetMillis(offset);
}

function ingestDateZoneAlias(value: string): string | undefined {
  const aliases: Record<string, string> = {
    PST: "America/Los_Angeles", PDT: "America/Los_Angeles", MST: "America/Denver", MDT: "America/Denver",
    CST: "America/Chicago", CDT: "America/Chicago", EST: "America/New_York", EDT: "America/New_York",
    CET: "Europe/Paris", CEST: "Europe/Paris", JST: "Asia/Tokyo", PT: "America/Los_Angeles",
    MT: "America/Denver", CT: "America/Chicago", ET: "America/New_York",
    "PACIFIC STANDARD TIME": "America/Los_Angeles", "PACIFIC DAYLIGHT TIME": "America/Los_Angeles",
    "CENTRAL EUROPEAN TIME": "Europe/Paris", "CENTRAL EUROPEAN SUMMER TIME": "Europe/Paris",
  };
  return aliases[value.trim().toUpperCase()];
}

function parseIngestDatePattern(value: string, pattern: string, timezone: string, localeValue: string): ParsedIngestDate | undefined {
  try {
    const compiled = compileIngestDateInputPattern(pattern);
    const match = compiled.regex.exec(value);
    if (!match?.groups) return undefined;
    const locale = normalizeIngestLocale(localeValue);
    const localizedDigits = ingestLocalizedDateDigits(locale);
    const values = new Map<string, number | string>();
    let flexiblePeriod: { raw: string; width: number } | undefined;
    const assign = (key: string, fieldValue: number | string): boolean => {
      const previous = values.get(key);
      if (previous !== undefined && previous !== fieldValue) return false;
      values.set(key, fieldValue);
      return true;
    };
    for (const field of compiled.fields) {
      let rawValue = match.groups[field.group];
      if (rawValue === undefined) continue;
      if (field.padding !== undefined) {
        if (rawValue.length > field.padding) return undefined;
        rawValue = rawValue.trimStart();
      }
      const { symbol, width } = field;
      if (["M", "L", "Q", "q", "E", "e", "c", "G", "a"].includes(symbol)
        && (symbol === "E" || symbol === "e" || symbol === "c" ? width >= 3 : ["M", "L", "Q", "q"].includes(symbol) ? width >= 3 : true)) {
        const localized = ingestDateLocalizedFieldValue(symbol, width, rawValue, locale);
        if (localized === undefined) return undefined;
        const key = symbol === "M" || symbol === "L" ? "month"
          : symbol === "Q" || symbol === "q" ? "quarter"
            : symbol === "E" ? "isoWeekday"
              : symbol === "e" || symbol === "c" ? "localizedWeekday"
                : symbol === "G" ? "era" : "amPm";
        if (!assign(key, localized)) return undefined;
        continue;
      }
      if (symbol === "B") {
        if (ingestDateFlexiblePeriodHours(rawValue, locale, width).length === 0) return undefined;
        if (flexiblePeriod && normalizeIngestDateLabel(flexiblePeriod.raw, locale) !== normalizeIngestDateLabel(rawValue, locale)) return undefined;
        flexiblePeriod = { raw: rawValue, width };
        continue;
      }
      if (symbol === "V" || symbol === "v" || symbol === "z") {
        if (!assign("zoneName", rawValue)) return undefined;
        continue;
      }
      if (symbol === "O" || symbol === "X" || symbol === "x" || symbol === "Z") {
        const offset = ingestDateOffsetFromPattern(rawValue);
        if (offset === undefined || !assign("offset", offset)) return undefined;
        continue;
      }
      const asciiValue = ingestAsciiDateDigits(rawValue, localizedDigits);
      const number = Number(asciiValue);
      if (!Number.isSafeInteger(number)) return undefined;
      if (symbol === "u") {
        if (!assign("year", width === 2 ? 2000 + number : number)) return undefined;
      } else if (symbol === "y") {
        if (!assign("yearOfEra", width === 2 ? 2000 + number : number)) return undefined;
      } else if (symbol === "Y") {
        if (!assign("weekYear", width === 2 ? 2000 + number : number)) return undefined;
      } else if (symbol === "M" || symbol === "L") {
        if (!assign("month", number)) return undefined;
      } else if (symbol === "d") {
        if (!assign("day", number)) return undefined;
      } else if (symbol === "D") {
        if (!assign("dayOfYear", number)) return undefined;
      } else if (symbol === "g") {
        if (!assign("modifiedJulianDay", number)) return undefined;
      } else if (symbol === "Q" || symbol === "q") {
        if (!assign("quarter", number)) return undefined;
      } else if (symbol === "w") {
        if (!assign("week", number)) return undefined;
      } else if (symbol === "W") {
        if (!assign("weekOfMonth", number)) return undefined;
      } else if (symbol === "F") {
        if (!assign("alignedWeekdayInMonth", number)) return undefined;
      } else if (symbol === "e" || symbol === "c") {
        if (!assign("localizedWeekday", number)) return undefined;
      } else if (symbol === "E") {
        if (!assign("isoWeekday", number)) return undefined;
      } else if (symbol === "H") {
        if (!assign("hour", number)) return undefined;
      } else if (symbol === "k") {
        if (!assign("clockHourDay", number)) return undefined;
      } else if (symbol === "h") {
        if (!assign("clockHourAmPm", number)) return undefined;
      } else if (symbol === "K") {
        if (!assign("hourAmPm", number)) return undefined;
      } else if (symbol === "m") {
        if (!assign("minute", number)) return undefined;
      } else if (symbol === "s") {
        if (!assign("second", number)) return undefined;
      } else if (symbol === "S") {
        if (!assign("fractionNanos", number * 10 ** (9 - width))) return undefined;
      } else if (symbol === "A") {
        if (!assign("milliOfDay", number)) return undefined;
      } else if (symbol === "n") {
        if (!assign("nanoOfSecond", number)) return undefined;
      } else if (symbol === "N") {
        if (!assign("nanoOfDay", number)) return undefined;
      }
    }

    const getNumber = (key: string): number | undefined => {
      const fieldValue = values.get(key);
      return typeof fieldValue === "number" ? fieldValue : undefined;
    };
    const era = getNumber("era");
    const yearOfEra = getNumber("yearOfEra");
    const parsedYear = getNumber("year");
    const calendarYear = parsedYear ?? (yearOfEra === undefined ? new Date().getUTCFullYear() : era === 0 ? 1 - yearOfEra : yearOfEra);
    if (yearOfEra !== undefined && yearOfEra < 1 || !Number.isSafeInteger(calendarYear)) return undefined;
    if (parsedYear !== undefined && yearOfEra !== undefined
      && parsedYear !== (era === 0 ? 1 - yearOfEra : yearOfEra)) return undefined;
    const monthValue = getNumber("month");
    const quarter = getNumber("quarter");
    if (quarter !== undefined && (quarter < 1 || quarter > 4)) return undefined;
    const weekYear = getNumber("weekYear");
    const parsedDay = getNumber("day");
    const dayIsApplied = parsedDay !== undefined && (monthValue !== undefined
      || parsedYear === undefined && yearOfEra === undefined && weekYear === undefined);
    const month = monthValue ?? 1;
    const day = dayIsApplied ? parsedDay! : 1;
    const calendarDate = ingestDateForUtc(calendarYear, month, day);
    if (month < 1 || month > 12 || day < 1 || calendarDate.getUTCFullYear() !== calendarYear
      || calendarDate.getUTCMonth() + 1 !== month || calendarDate.getUTCDate() !== day) return undefined;

    const weekInfo = ingestDateLocaleWeekInfo(locale);
    const candidateEpochDays: number[] = [];
    const modifiedJulianDay = getNumber("modifiedJulianDay");
    if (modifiedJulianDay !== undefined) candidateEpochDays.push(modifiedJulianDay - 40_587);
    const dayOfYear = getNumber("dayOfYear");
    if (dayOfYear !== undefined) {
      const yearStart = epochDayInUtc(calendarYear, 1, 1);
      const nextYearStart = epochDayInUtc(calendarYear + 1, 1, 1);
      if (dayOfYear < 1 || yearStart + dayOfYear - 1 >= nextYearStart) return undefined;
      candidateEpochDays.push(yearStart + dayOfYear - 1);
    }
    const week = getNumber("week");
    if (weekYear !== undefined || week !== undefined) {
      const resolvedWeekYear = weekYear ?? calendarYear;
      const resolvedWeek = week ?? 1;
      if (resolvedWeekYear < -271_820 || resolvedWeekYear > 275_759 || resolvedWeek < 1 || resolvedWeek > 53) return undefined;
      let epochDay = startOfWeekYear(resolvedWeekYear, weekInfo.firstDay, weekInfo.minimalDays) + (resolvedWeek - 1) * 7;
      const localizedWeekday = getNumber("localizedWeekday");
      const isoWeekdayValue = getNumber("isoWeekday");
      if (localizedWeekday !== undefined) {
        if (localizedWeekday < 1 || localizedWeekday > 7) return undefined;
        epochDay += localizedWeekday - 1;
      } else if (isoWeekdayValue !== undefined) {
        if (isoWeekdayValue < 1 || isoWeekdayValue > 7) return undefined;
        epochDay += (isoWeekdayValue - isoWeekday(epochDay) + 7) % 7;
      }
      const resolved = weekBasedYearAndNumber(epochDay, resolvedWeekYear, weekInfo.firstDay, weekInfo.minimalDays);
      if (resolved.year !== resolvedWeekYear || resolved.week !== resolvedWeek) return undefined;
      candidateEpochDays.push(epochDay);
    }
    const weekOfMonthValue = getNumber("weekOfMonth");
    if (weekOfMonthValue !== undefined) {
      if (weekOfMonthValue < 0 || weekOfMonthValue > 6) return undefined;
      const monthStart = epochDayInUtc(calendarYear, month, 1);
      const daysBeforeFirstDay = (isoWeekday(monthStart) - weekInfo.firstDay + 7) % 7;
      const firstWeekStart = monthStart - daysBeforeFirstDay;
      const firstCount = 7 - daysBeforeFirstDay >= weekInfo.minimalDays ? firstWeekStart : firstWeekStart + 7;
      let epochDay = weekOfMonthValue === 0 ? monthStart : firstCount + (weekOfMonthValue - 1) * 7;
      const localizedWeekday = getNumber("localizedWeekday");
      const isoWeekdayValue = getNumber("isoWeekday");
      if (localizedWeekday !== undefined) epochDay = (weekOfMonthValue === 0 ? firstWeekStart : firstCount + (weekOfMonthValue - 1) * 7) + localizedWeekday - 1;
      else if (isoWeekdayValue !== undefined) epochDay += (isoWeekdayValue - isoWeekday(epochDay) + 7) % 7;
      const resolvedDate = new Date(epochDay * 86_400_000);
      if (resolvedDate.getUTCMonth() + 1 !== month || resolvedDate.getUTCFullYear() !== calendarYear
        || weekOfMonth(epochDay, calendarYear, month, weekInfo.firstDay, weekInfo.minimalDays) !== weekOfMonthValue) return undefined;
      candidateEpochDays.push(epochDay);
    }
    const hasMonthDayFields = monthValue !== undefined || dayIsApplied;
    if (hasMonthDayFields || candidateEpochDays.length === 0) candidateEpochDays.push(epochDayInUtc(calendarYear, month, day));
    const epochDay = candidateEpochDays[0];
    if (epochDay === undefined || candidateEpochDays.some((candidate) => candidate !== epochDay)) return undefined;
    const resolvedDate = new Date(epochDay * 86_400_000);
    if (!Number.isFinite(resolvedDate.getTime())) return undefined;
    const dateParts: ZonedDateParts = {
      year: resolvedDate.getUTCFullYear(), month: resolvedDate.getUTCMonth() + 1, day: resolvedDate.getUTCDate(),
      hour: 0, minute: 0, second: 0, millisecond: 0,
    };
    const localizedWeekday = getNumber("localizedWeekday");
    const isoWeekdayValue = getNumber("isoWeekday");
    const weekdayIsResolved = weekYear !== undefined || week !== undefined || weekOfMonthValue !== undefined
      || dayOfYear !== undefined || modifiedJulianDay !== undefined || dayIsApplied;
    if (weekdayIsResolved && localizedWeekday !== undefined && (localizedWeekday < 1 || localizedWeekday > 7
      || (isoWeekday(epochDay) - weekInfo.firstDay + 7) % 7 + 1 !== localizedWeekday)) return undefined;
    if (weekdayIsResolved && isoWeekdayValue !== undefined && (isoWeekdayValue < 1 || isoWeekdayValue > 7 || isoWeekday(epochDay) !== isoWeekdayValue)) return undefined;
    const alignedWeekdayInMonth = getNumber("alignedWeekdayInMonth");
    const alignedWeekdayIsResolved = dayIsApplied || dayOfYear !== undefined || modifiedJulianDay !== undefined;
    if (alignedWeekdayIsResolved && alignedWeekdayInMonth !== undefined
      && ((dateParts.day - 1) % 7 + 1 !== alignedWeekdayInMonth)) return undefined;

    const amPm = getNumber("amPm");
    const hour24 = getNumber("hour");
    const clockHourDay = getNumber("clockHourDay");
    const clockHourAmPm = getNumber("clockHourAmPm");
    const hourAmPm = getNumber("hourAmPm");
    const minute = getNumber("minute") ?? 0;
    const second = getNumber("second") ?? 0;
    const hourCandidates: number[] = [];
    if (hour24 !== undefined) hourCandidates.push(hour24);
    if (clockHourDay !== undefined) hourCandidates.push(clockHourDay % 24);
    if (clockHourAmPm !== undefined) hourCandidates.push(clockHourAmPm % 12 + (amPm ?? 0) * 12);
    if (hourAmPm !== undefined) hourCandidates.push(hourAmPm + (amPm ?? 0) * 12);
    if (hourCandidates.some((candidate) => candidate !== hourCandidates[0])) return undefined;
    const hour = hourCandidates[0] ?? 0;
    if (hour24 !== undefined && amPm !== undefined && Math.floor(hour24 / 12) !== amPm) return undefined;
    if (clockHourDay !== undefined && (clockHourDay < 1 || clockHourDay > 24)) return undefined;
    if (clockHourAmPm !== undefined && (clockHourAmPm < 1 || clockHourAmPm > 12)) return undefined;
    if (hourAmPm !== undefined && (hourAmPm < 0 || hourAmPm > 11)) return undefined;
    if (hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59) return undefined;
    if (flexiblePeriod && !ingestDateFlexiblePeriodHours(flexiblePeriod.raw, locale, flexiblePeriod.width).includes(hour)) return undefined;
    const parsedNanoOfSecond = getNumber("nanoOfSecond");
    const parsedFractionNanos = getNumber("fractionNanos");
    if (parsedNanoOfSecond !== undefined && parsedFractionNanos !== undefined && parsedNanoOfSecond !== parsedFractionNanos) return undefined;
    let nanosecond = parsedNanoOfSecond ?? parsedFractionNanos ?? 0;
    const milliOfDay = getNumber("milliOfDay");
    const nanoOfDay = getNumber("nanoOfDay");
    if (milliOfDay !== undefined && nanoOfDay !== undefined && Math.floor(nanoOfDay / 1_000_000) !== milliOfDay) return undefined;
    if (nanosecond < 0 || nanosecond > 999_999_999) return undefined;
    if (nanoOfDay !== undefined) {
      if (nanoOfDay < 0 || nanoOfDay >= 86_400_000_000_000) return undefined;
      const derivedHour = Math.floor(nanoOfDay / 3_600_000_000_000);
      const derivedMinute = Math.floor(nanoOfDay / 60_000_000_000) % 60;
      const derivedSecond = Math.floor(nanoOfDay / 1_000_000_000) % 60;
      const derivedNanosecond = nanoOfDay % 1_000_000_000;
      if (hourCandidates.length > 0 && hour !== derivedHour
        || values.has("minute") && minute !== derivedMinute
        || values.has("second") && second !== derivedSecond
        || getNumber("nanoOfSecond") !== undefined && getNumber("nanoOfSecond") !== derivedNanosecond
        || getNumber("fractionNanos") !== undefined && getNumber("fractionNanos") !== derivedNanosecond) return undefined;
      dateParts.hour = derivedHour;
      dateParts.minute = derivedMinute;
      dateParts.second = derivedSecond;
      nanosecond = derivedNanosecond;
    } else if (milliOfDay !== undefined) {
      if (milliOfDay < 0 || milliOfDay >= 86_400_000) return undefined;
      const derivedHour = Math.floor(milliOfDay / 3_600_000);
      const derivedMinute = Math.floor(milliOfDay / 60_000) % 60;
      const derivedSecond = Math.floor(milliOfDay / 1_000) % 60;
      const derivedNanosecond = milliOfDay % 1_000 * 1_000_000;
      if (hourCandidates.length > 0 && hour !== derivedHour
        || values.has("minute") && minute !== derivedMinute
        || values.has("second") && second !== derivedSecond
        || (getNumber("nanoOfSecond") ?? getNumber("fractionNanos") ?? derivedNanosecond) !== derivedNanosecond) return undefined;
      dateParts.hour = derivedHour;
      dateParts.minute = derivedMinute;
      dateParts.second = derivedSecond;
      nanosecond = derivedNanosecond;
    } else {
      dateParts.hour = hour;
      dateParts.minute = minute;
      dateParts.second = second;
    }
    dateParts.millisecond = Math.floor(nanosecond / 1_000_000);

    let explicitOffset = getNumber("offset");
    let parsedZone = values.get("zoneName");
    if (typeof parsedZone === "string") {
      const zoneOffset = ingestDateOffsetFromPattern(parsedZone);
      if (zoneOffset !== undefined) {
        if (explicitOffset !== undefined && explicitOffset !== zoneOffset) return undefined;
        explicitOffset = zoneOffset;
        parsedZone = undefined;
      } else {
        parsedZone = ingestDateZoneAlias(parsedZone) ?? parsedZone;
      }
    }
    let timestamp: Date;
    if (explicitOffset !== undefined) {
      const utcBase = ingestDateForUtc(dateParts.year, dateParts.month, dateParts.day, dateParts.hour);
      utcBase.setUTCMinutes(dateParts.minute, dateParts.second, dateParts.millisecond);
      timestamp = new Date(utcBase.getTime() - explicitOffset);
    } else {
      const zone = typeof parsedZone === "string" ? parsedZone : timezone;
      zonedDateFormatter(zone);
      timestamp = dateFromZonedParts(dateParts, zone);
    }
    return Number.isFinite(timestamp.getTime()) ? { date: timestamp, nanosecond } : undefined;
  } catch {
    return undefined;
  }
}

function formatIngestDateNumber(value: number, width: number): string {
  const sign = value < 0 ? "-" : "";
  const digits = String(Math.abs(value));
  const padWidth = sign.length > 0 ? Math.max(1, width - 1) : width;
  const rendered = digits.padStart(padWidth, "0");
  return sign + rendered;
}

function formatIngestDateYear(value: number, width: number): string {
  const absolute = Math.abs(value);
  if (width === 2) return String(absolute % 100).padStart(2, "0");
  const digits = String(absolute).padStart(width, "0");
  return `${value < 0 ? "-" : width >= 4 && String(absolute).length > width ? "+" : ""}${digits}`;
}

function quarterName(locale: string, quarter: number, width: number, standalone: boolean): string {
  if (width === 3) return `Q${quarter}`;
  if (width === 5) return String(quarter);
  const language = locale.split("-")[0]!.toLowerCase();
  if (language === "en") {
    const suffix = quarter === 1 ? "st" : quarter === 2 ? "nd" : quarter === 3 ? "rd" : "th";
    return `${quarter}${suffix} quarter`;
  }
  if (language === "fr") return `${quarter}${quarter === 1 ? "er" : "e"} trimestre`;
  if (language === "de") return `${quarter}. Quartal`;
  if (language === "es") return `${quarter}. trimestre`;
  if (language === "it") return `${quarter}º trimestre`;
  if (language === "nl") return `${quarter}e kwartaal`;
  if (language === "pt") return `${quarter}º trimestre`;
  if (language === "ja") return `第${quarter}四半期`;
  if (language === "zh") return `第${quarter}季度`;
  if (language === "ko") return `${quarter}분기`;
  if (language === "ru") return `${quarter}-й квартал`;
  return standalone ? `Q${quarter}` : `${quarter} quarter`;
}

export function formatIngestIndexDate(
  date: Date,
  format: string,
  timezone: string,
  localeValue = "en-US",
  nanosecond = date.getUTCMilliseconds() * 1_000_000,
): string {
  const pattern = tokenizeIngestDatePattern(format);
  const locale = normalizeIngestLocale(localeValue);
  const parts = zonedDateParts(date, timezone);
  const currentEpochDay = epochDayInUtc(parts.year, parts.month, parts.day);
  const dayStart = epochDayInUtc(parts.year, 1, 1);
  const dayOfYear = currentEpochDay - dayStart + 1;
  const quarter = Math.ceil(parts.month / 3);
  const localeWeek = new Intl.Locale(locale) as Intl.Locale & { weekInfo?: { firstDay: number; minimalDays: number } };
  const weekInfo = localeWeek.weekInfo ?? { firstDay: 1 };
  const firstDay = weekInfo.firstDay;
  const minimalDays = (weekInfo as { minimalDays?: number }).minimalDays ?? (ingestDateMinimumFourDayRegions.has(localeWeek.region ?? "") ? 4 : 1);
  const weekday = isoWeekday(currentEpochDay);
  const localizedWeekday = (weekday - firstDay + 7) % 7 + 1;
  const weekYear = weekBasedYearAndNumber(currentEpochDay, parts.year, firstDay, minimalDays);
  const nanos = Math.max(0, Math.min(999_999_999, Math.trunc(nanosecond)));
  const milliOfDay = ((parts.hour * 60 + parts.minute) * 60 + parts.second) * 1_000 + Math.floor(nanos / 1_000_000);
  const nanoOfDay = ((parts.hour * 60 + parts.minute) * 60 + parts.second) * 1_000_000_000 + nanos;
  const monthName = (width: "short" | "long" | "narrow", standalone: boolean): string => {
    const options: Intl.DateTimeFormatOptions = standalone
      ? { timeZone: timezone, month: width }
      : { timeZone: timezone, year: "numeric", month: width, day: "numeric" };
    return new Intl.DateTimeFormat(locale, options).formatToParts(date).find((part) => part.type === "month")?.value ?? String(parts.month);
  };
  const weekdayName = (width: "short" | "long" | "narrow"): string => new Intl.DateTimeFormat(locale, { timeZone: timezone, weekday: width }).format(date);
  const timeZoneName = (timeZoneNameOption: Intl.DateTimeFormatOptions["timeZoneName"]): string => new Intl.DateTimeFormat(locale, { timeZone: timezone, timeZoneName: timeZoneNameOption })
    .formatToParts(date).find((part) => part.type === "timeZoneName")?.value ?? timezone;
  const zoneInitials = (value: string): string => value.split(/[\s\u00a0]+/u).filter((word) => word.length > 0)
    .map((word) => Array.from(word)[0]!.toLocaleUpperCase(locale)).join("");
  const shortZoneName = (generic: boolean): string => {
    const option: Intl.DateTimeFormatOptions["timeZoneName"] = generic ? "shortGeneric" : "short";
    const candidate = timeZoneName(option);
    if (!locale.startsWith("en") || !(/\s/u.test(candidate) || /^(?:GMT|UTC)[+-]/u.test(candidate))) return candidate;
    return zoneInitials(timeZoneName(generic ? "longGeneric" : "long"));
  };
  const longOffset = new Intl.DateTimeFormat("en-US", { timeZone: timezone, timeZoneName: "longOffset" }).formatToParts(date)
    .find((part) => part.type === "timeZoneName")?.value ?? "GMT";
  const offsetMatch = /^(?:GMT|UTC)(?:([+-])(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?)?$/u.exec(longOffset);
  const offset = offsetMatch?.[1]
    ? { sign: offsetMatch[1], hour: Number(offsetMatch[2]), minute: Number(offsetMatch[3] ?? 0), second: Number(offsetMatch[4] ?? 0) }
    : { sign: "+", hour: 0, minute: 0, second: 0 };
  const offsetHours = String(offset.hour).padStart(2, "0");
  const offsetMinutes = String(offset.minute).padStart(2, "0");
  const offsetSeconds = String(offset.second).padStart(2, "0");
  const offsetIsZero = offset.hour === 0 && offset.minute === 0 && offset.second === 0;
  const offsetWithSeconds = (colon: boolean, includeSeconds: boolean): string => `${offset.sign}${offsetHours}${colon ? ":" : ""}${offsetMinutes}${includeSeconds && offset.second > 0 ? `${colon ? ":" : ""}${offsetSeconds}` : ""}`;
  const formatOffset = (symbol: string, width: number): string => {
    if (symbol === "O") return timeZoneName(width === 1 ? "shortOffset" : "longOffset");
    if (symbol === "X" && offsetIsZero) return "Z";
    if (symbol === "x" && offsetIsZero) return width === 1 ? "+00" : width === 2 ? "+0000" : width === 3 ? "+00:00" : width === 4 ? "+0000" : "+00:00";
    if (symbol === "Z" && width === 4) return timeZoneName("longOffset");
    if (symbol === "Z" && width === 5 && offsetIsZero) return "Z";
    if (symbol === "X") return width === 1 ? `${offset.sign}${offsetHours}${offset.minute || offset.second ? offsetMinutes : ""}${offset.second ? offsetSeconds : ""}`
      : width === 2 ? offsetWithSeconds(false, false)
        : width === 3 ? offsetWithSeconds(true, false)
          : width === 4 ? offsetWithSeconds(false, true) : offsetWithSeconds(true, true);
    if (symbol === "x") return width === 1 ? `${offset.sign}${offsetHours}${offset.minute || offset.second ? offsetMinutes : ""}${offset.second ? offsetSeconds : ""}`
      : width === 2 ? offsetWithSeconds(false, false)
        : width === 3 ? offsetWithSeconds(true, false)
          : width === 4 ? offsetWithSeconds(false, true) : offsetWithSeconds(true, true);
    if (symbol === "Z" && width <= 3) return offsetWithSeconds(false, false);
    if (symbol === "Z") return offsetWithSeconds(true, true);
    return "";
  };
  const dayPeriod = (width: number, flexible: boolean): string => {
    const dayPeriodWidth = width >= 5 ? "narrow" : width === 4 ? "long" : "short";
    const options: Intl.DateTimeFormatOptions = {
      timeZone: timezone,
      hour: "numeric",
      hourCycle: "h12",
      ...(flexible ? { dayPeriod: dayPeriodWidth } : {}),
    };
    return new Intl.DateTimeFormat(locale, options).formatToParts(date).find((part) => part.type === "dayPeriod")?.value
      ?? (parts.hour >= 12 ? "PM" : "AM");
  };
  const fieldValue = (symbol: string, width: number): string => {
    if (symbol === "G") return new Intl.DateTimeFormat(locale, {
      timeZone: timezone,
      era: width === 5 ? "narrow" : width === 4 ? "long" : "short",
    }).formatToParts(date).find((part) => part.type === "era")?.value ?? "AD";
    if (symbol === "u" || symbol === "y" || symbol === "Y") {
      const year = symbol === "Y" ? weekYear.year : symbol === "y" && parts.year <= 0 ? 1 - parts.year : parts.year;
      return formatIngestDateYear(year, width);
    }
    if (symbol === "M" || symbol === "L") {
      if (width <= 2) return formatIngestDateNumber(parts.month, width);
      return monthName(width === 3 ? "short" : width === 4 ? "long" : "narrow", symbol === "L");
    }
    if (symbol === "d") return formatIngestDateNumber(parts.day, width);
    if (symbol === "D") return formatIngestDateNumber(dayOfYear, width);
    if (symbol === "g") return formatIngestDateNumber(currentEpochDay + 40_587, width);
    if (symbol === "Q" || symbol === "q") {
      if (width <= 2) return formatIngestDateNumber(quarter, width);
      return quarterName(locale, quarter, width, symbol === "q");
    }
    if (symbol === "w") return formatIngestDateNumber(weekYear.week, width);
    if (symbol === "W") return formatIngestDateNumber(weekOfMonth(currentEpochDay, parts.year, parts.month, firstDay, minimalDays), width);
    if (symbol === "E") return weekdayName(width <= 3 ? "short" : width === 4 ? "long" : "narrow");
    if (symbol === "e") return width <= 2 ? formatIngestDateNumber(localizedWeekday, width) : weekdayName(width === 3 ? "short" : width === 4 ? "long" : "narrow");
    if (symbol === "c") return formatIngestDateNumber(localizedWeekday, width);
    if (symbol === "F") return String(Math.floor((parts.day - 1) / 7) + 1);
    if (symbol === "a") return dayPeriod(width, false);
    if (symbol === "B") return dayPeriod(width, true);
    if (symbol === "H") return formatIngestDateNumber(parts.hour, width);
    if (symbol === "k") return formatIngestDateNumber(parts.hour || 24, width);
    if (symbol === "K") return formatIngestDateNumber(parts.hour % 12, width);
    if (symbol === "h") return formatIngestDateNumber(parts.hour % 12 || 12, width);
    if (symbol === "m") return formatIngestDateNumber(parts.minute, width);
    if (symbol === "s") return formatIngestDateNumber(parts.second, width);
    if (symbol === "S") return String(nanos).padStart(9, "0").slice(0, width);
    if (symbol === "A") return formatIngestDateNumber(milliOfDay, width);
    if (symbol === "n") return formatIngestDateNumber(nanos, width);
    if (symbol === "N") return formatIngestDateNumber(nanoOfDay, width);
    if (symbol === "V") return timezone;
    if (symbol === "v") return width === 1 ? shortZoneName(true) : timeZoneName("longGeneric");
    if (symbol === "z") return width === 4 ? timeZoneName("long") : shortZoneName(false);
    if (symbol === "O" || symbol === "X" || symbol === "x" || symbol === "Z") return formatOffset(symbol, width);
    throw new Error(`Unsupported date output pattern [${symbol.repeat(width)}]`);
  };

  let output = "";
  let paddingWidth: number | undefined;
  for (const part of pattern) {
    if (part.kind === "optional_start" || part.kind === "optional_end") continue;
    if (part.kind === "field" && part.symbol === "p") {
      paddingWidth = part.width;
      continue;
    }
    let value = part.kind === "literal" ? part.value : fieldValue(part.symbol, part.width);
    if (paddingWidth !== undefined) {
      if (value.length > paddingWidth) throw new Error(`Date output value [${value}] exceeds pad width [${paddingWidth}]`);
      value = value.padStart(paddingWidth, " ");
      paddingWidth = undefined;
    }
    output += value;
  }
  return output;
}

export function ingestDateIndexName(
  value: unknown,
  dateFormats: string[],
  dateRounding: string,
  indexNameFormat: string,
  timezone: string,
  indexNamePrefix = "",
): string {
  const parsed = parseIngestDate(value, dateFormats, timezone);
  if (!parsed || !Number.isFinite(parsed.getTime())) throw new Error(`unable to parse date [${String(value)}]`);
  const zone = timezone === "Etc/UTC" || timezone === "Etc/GMT" ? "UTC" : timezone;
  return `<${indexNamePrefix}{${formatIngestIndexDate(parsed, indexNameFormat, timezone)}||/${dateRounding}{${indexNameFormat}|${zone}}}>`;
}

export function resolveIngestDateMathIndexName(indexName: string): string {
  const match = /^<(?<prefix>.*?)\{(?<date>.*?)\|\|\/(?<rounding>[^{}]+)\{(?<format>[^{}]+)\|(?<timezone>[^{}]+)\}\}>$/u.exec(indexName);
  if (!match?.groups) return indexName;
  const { prefix, date, rounding, format, timezone } = match.groups;
  const parsed = parseDateWithPattern(date!, format!, timezone!);
  if (!parsed) throw new Error(`unable to parse date math index name [${indexName}]`);
  return `${prefix}${formatIngestIndexDate(roundedIngestDate(parsed.date, rounding!, timezone!), format!, timezone!)}`;
}
