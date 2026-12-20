import { isIP } from "node:net";
import type { JsonNumberTokens } from "./json-number-tokens.js";

const MASK_64 = (1n << 64n) - 1n;
const MURMUR_C1 = 0x87c37b91114253d5n;
const MURMUR_C2 = 0x4cf5ad432745937fn;
const MAX_ROUTING_FIELDS = 512;

interface Hash128 {
  h1: bigint;
  h2: bigint;
}

interface TimeSeriesDimension {
  path: string;
  value: unknown;
  numberToken?: string;
}

interface HashedDimension extends TimeSeriesDimension {
  order: number;
  pathHash: Hash128;
  valueHash: Hash128;
}

function add64(left: bigint, right: bigint): bigint {
  return (left + right) & MASK_64;
}

function multiply64(left: bigint, right: bigint): bigint {
  return (left * right) & MASK_64;
}

function rotateLeft64(value: bigint, bits: bigint): bigint {
  return ((value << bits) | (value >> (64n - bits))) & MASK_64;
}

function mixKey1(value: bigint): bigint {
  return multiply64(rotateLeft64(multiply64(value, MURMUR_C1), 31n), MURMUR_C2);
}

function mixKey2(value: bigint): bigint {
  return multiply64(rotateLeft64(multiply64(value, MURMUR_C2), 33n), MURMUR_C1);
}

function finalizeWord(value: bigint): bigint {
  let result = value;
  result ^= result >> 33n;
  result = multiply64(result, 0xff51afd7ed558ccdn);
  result ^= result >> 33n;
  result = multiply64(result, 0xc4ceb9fe1a85ec53n);
  result ^= result >> 33n;
  return result & MASK_64;
}

function murmur128(bytes: Uint8Array): Hash128 {
  let h1 = 0n;
  let h2 = 0n;
  const view = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const completeLength = view.length & ~15;
  for (let offset = 0; offset < completeLength; offset += 16) {
    const k1 = mixKey1(view.readBigUInt64LE(offset));
    h1 ^= k1;
    h1 = rotateLeft64(h1, 27n);
    h1 = add64(h1, h2);
    h1 = add64(multiply64(h1, 5n), 0x52dce729n);

    const k2 = mixKey2(view.readBigUInt64LE(offset + 8));
    h2 ^= k2;
    h2 = rotateLeft64(h2, 31n);
    h2 = add64(h2, h1);
    h2 = add64(multiply64(h2, 5n), 0x38495ab5n);
  }

  const tailLength = view.length - completeLength;
  if (tailLength > 8) {
    let key = 0n;
    for (let index = 8; index < tailLength; index += 1) {
      key |= BigInt(view[completeLength + index]!) << (BigInt(index - 8) * 8n);
    }
    h2 ^= mixKey2(key);
  }
  if (tailLength > 0) {
    let key = 0n;
    for (let index = 0; index < Math.min(8, tailLength); index += 1) {
      key |= BigInt(view[completeLength + index]!) << (BigInt(index) * 8n);
    }
    h1 ^= mixKey1(key);
  }

  h1 ^= BigInt(view.length);
  h2 ^= BigInt(view.length);
  h1 = add64(h1, h2);
  h2 = add64(h2, h1);
  h1 = finalizeWord(h1);
  h2 = finalizeWord(h2);
  h1 = add64(h1, h2);
  h2 = add64(h2, h1);
  return { h1, h2 };
}

function littleEndianWords(...words: bigint[]): Buffer {
  const bytes = Buffer.alloc(words.length * 8);
  words.forEach((word, index) => bytes.writeBigUInt64LE(BigInt.asUintN(64, word), index * 8));
  return bytes;
}

function writeVInt(value: number): Buffer {
  const bytes: number[] = [];
  let remaining = value;
  while ((remaining & ~0x7f) !== 0) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining >>>= 7;
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function murmur32(bytes: Uint8Array): number {
  const view = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let hash = 0;
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  const completeLength = view.length & ~3;
  for (let offset = 0; offset < completeLength; offset += 4) {
    let key = view.readUInt32LE(offset);
    key = Math.imul(key, c1);
    key = (key << 15) | (key >>> 17);
    key = Math.imul(key, c2);
    hash ^= key;
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
  }

  const tailLength = view.length - completeLength;
  let tail = 0;
  if (tailLength === 3) tail ^= view[completeLength + 2]! << 16;
  if (tailLength >= 2) tail ^= view[completeLength + 1]! << 8;
  if (tailLength >= 1) {
    tail ^= view[completeLength]!;
    tail = Math.imul(tail, c1);
    tail = (tail << 15) | (tail >>> 17);
    tail = Math.imul(tail, c2);
    hash ^= tail;
  }

  hash ^= view.length;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function dimensionValueHash(value: unknown, numberToken?: string): Hash128 | undefined {
  if (value === null || value === undefined) return undefined;
  if (typeof value === "string") return murmur128(Buffer.from(value, "utf8"));
  if (typeof value === "boolean") return { h1: 3n, h2: value ? 1n : 0n };
  if (typeof value === "bigint") return { h1: 1n, h2: value };
  if (typeof value === "number") {
    if (numberToken !== undefined) {
      if (/^-?(?:0|[1-9]\d*)$/.test(numberToken)) {
        const integer = BigInt(numberToken);
        if (integer >= -0x8000000000000000n && integer <= 0x7fffffffffffffffn) return { h1: 1n, h2: integer };
        return murmur128(Buffer.from(numberToken, "utf8"));
      }
      if (!Number.isFinite(Number(numberToken))) return murmur128(Buffer.from(numberToken, "utf8"));
      const bytes = Buffer.alloc(8);
      bytes.writeDoubleLE(Number(numberToken));
      return { h1: 2n, h2: bytes.readBigUInt64LE(0) };
    }
    if (!Number.isFinite(value)) return undefined;
    if (Number.isSafeInteger(value)) return { h1: 1n, h2: BigInt(value) };
    const bytes = Buffer.alloc(8);
    bytes.writeDoubleLE(value);
    return { h1: 2n, h2: bytes.readBigUInt64LE(0) };
  }
  return undefined;
}

function compareDimensions(left: HashedDimension, right: HashedDimension): number {
  if (left.path < right.path) return -1;
  if (left.path > right.path) return 1;
  return left.order - right.order;
}

function similarityByte(hash: Hash128): number {
  const valueHash = murmur128(littleEndianWords(hash.h1 ^ hash.h2));
  return Number(valueHash.h1 & 0xffn);
}

export function encodeTimeSeriesId(dimensions: readonly TimeSeriesDimension[]): string | undefined {
  const hashedDimensions: HashedDimension[] = [];
  dimensions.forEach(({ path, value, numberToken }, order) => {
    const valueHash = dimensionValueHash(value, numberToken);
    if (valueHash === undefined) return;
    hashedDimensions.push({
      path,
      value,
      order,
      pathHash: murmur128(Buffer.from(path, "utf8")),
      valueHash,
    });
  });
  if (hashedDimensions.length === 0) return undefined;
  hashedDimensions.sort(compareDimensions);

  const fullHashInput = Buffer.concat(hashedDimensions.map(({ pathHash, valueHash }) =>
    littleEndianWords(pathHash.h1, pathHash.h2, valueHash.h1, valueHash.h2)));
  const fullHash = murmur128(fullHashInput);
  const tsid = littleEndianWords(fullHash.h2, fullHash.h1);

  const otelMetric = hashedDimensions.find(({ path }) => path === "_metric_names_hash");
  const prometheusMetric = otelMetric === undefined
    ? hashedDimensions.find(({ path }) => path === "labels.__name__")
    : undefined;
  if (otelMetric ?? prometheusMetric) {
    tsid[0] = similarityByte((otelMetric ?? prometheusMetric)!.valueHash);
  } else {
    const nameHashes = Buffer.concat(hashedDimensions.map(({ pathHash }) => littleEndianWords(pathHash.h1 ^ pathHash.h2)));
    tsid[0] = Number(murmur128(nameHashes).h1 & 0xffn);
  }
  return tsid.toString("base64url");
}

function settingValue(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  let value: unknown = settings;
  for (const segment of name.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

function simpleMatch(pattern: string, value: string): boolean {
  let patternOffset = 0;
  let valueOffset = 0;
  let lastWildcard = -1;
  let wildcardMatch = 0;
  while (valueOffset < value.length) {
    if (pattern[patternOffset] === "?" || pattern[patternOffset] === value[valueOffset]) {
      patternOffset += 1;
      valueOffset += 1;
    } else if (pattern[patternOffset] === "*") {
      lastWildcard = patternOffset;
      wildcardMatch = valueOffset;
      patternOffset += 1;
    } else if (lastWildcard >= 0) {
      patternOffset = lastWildcard + 1;
      valueOffset = ++wildcardMatch;
    } else {
      return false;
    }
  }
  while (pattern[patternOffset] === "*") patternOffset += 1;
  return patternOffset === pattern.length;
}

interface RoutingPathField {
  name: string;
  values: Buffer[];
}

interface SourceDimensionValue {
  value: unknown;
  numberToken?: string;
}

function sourceRoutingFields(
  source: Record<string, unknown>,
  mappings: Record<string, unknown>,
  routingPaths: string[],
  numberTokens?: JsonNumberTokens,
): RoutingPathField[] {
  const fieldTypes = new Map<string, string>();
  const addField = (path: string, definition: Record<string, unknown>): void => {
    if (typeof definition.type === "string" && definition.type !== "object" && definition.type !== "nested") {
      fieldTypes.set(path, definition.type);
    }
    const multiFields = definition.fields;
    if (multiFields !== null && typeof multiFields === "object" && !Array.isArray(multiFields)) {
      for (const [name, raw] of Object.entries(multiFields as Record<string, unknown>)) {
        if (raw !== null && typeof raw === "object" && !Array.isArray(raw)) {
          const mapping = raw as Record<string, unknown>;
          fieldTypes.set(`${path}.${name}`, typeof mapping.type === "string" ? mapping.type : "keyword");
        }
      }
    }
  };
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, raw] of Object.entries(properties)) {
      if (raw === null || typeof raw !== "object" || Array.isArray(raw)) continue;
      const definition = raw as Record<string, unknown>;
      const path = prefix ? `${prefix}.${name}` : name;
      addField(path, definition);
      if (definition.properties !== null && typeof definition.properties === "object" && !Array.isArray(definition.properties)) {
        visit(definition.properties as Record<string, unknown>, path);
      }
    }
  };
  const properties = mappings.properties;
  if (properties === null || typeof properties !== "object" || Array.isArray(properties)) return [];
  visit(properties as Record<string, unknown>);

  const found: RoutingPathField[] = [];
  for (const [path, type] of fieldTypes) {
    if (!routingPaths.some((pattern) => simpleMatch(pattern, path))) continue;
    const rawValues: SourceDimensionValue[] = [];
    collectDimensionEntries(source, path.split("."), 0, rawValues, numberTokens?.[path]);
    const values = rawValues.flatMap(({ value, numberToken }) => {
      const serialized = serializeRoutingValue(type, value, numberToken);
      return serialized === undefined ? [] : [serialized];
    });
    if (values.length > 0) found.push({ name: path, values });
  }
  found.sort((left, right) => Buffer.compare(Buffer.from(left.name, "utf8"), Buffer.from(right.name, "utf8")));
  return found;
}

function signedIntegerValue(value: unknown, numberToken?: string): bigint | undefined {
  if (numberToken !== undefined && /^-?(?:0|[1-9]\d*)$/.test(numberToken)) {
    try {
      return BigInt(numberToken);
    } catch {
      return undefined;
    }
  }
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^-?\d+$/.test(value)) {
    try {
      return BigInt(value);
    } catch {
      return undefined;
    }
  }
  return undefined;
}

function unsignedIntegerValue(value: unknown, numberToken?: string): bigint | undefined {
  const parsed = signedIntegerValue(value, numberToken);
  if (parsed !== undefined && parsed >= 0n) return parsed;
  return undefined;
}

function formatIp(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const version = isIP(value);
  if (version === 0) return undefined;
  if (version === 4) return value;
  try {
    return new URL(`http://[${value}]/`).hostname.slice(1, -1);
  } catch {
    return undefined;
  }
}

function serializeRoutingValue(type: string, value: unknown, numberToken?: string): Buffer | undefined {
  if (["keyword", "constant_keyword", "wildcard", "text", "match_only_text", "version"].includes(type)) {
    if (value === null || value === undefined || typeof value === "object") return undefined;
    const bytes = Buffer.from(String(value), "utf8");
    return Buffer.concat([Buffer.from([0x73]), writeVInt(bytes.length), bytes]);
  }
  if (type === "ip") {
    const normalized = formatIp(value);
    if (normalized === undefined) return undefined;
    const bytes = Buffer.from(normalized, "utf8");
    return Buffer.concat([Buffer.from([0x73]), writeVInt(bytes.length), bytes]);
  }
  if (type === "boolean") {
    const boolean = value === true || value === "true" ? true : value === false || value === "false" ? false : undefined;
    return boolean === undefined ? undefined : Buffer.from([0x62, boolean ? 0x74 : 0x66]);
  }
  if (type === "unsigned_long") {
    const integer = unsignedIntegerValue(value, numberToken);
    if (integer === undefined || integer > MASK_64) return undefined;
    const fieldType = integer > 0x7fffffffffffffffn ? 0x75 : 0x6c;
    const bytes = Buffer.alloc(9);
    bytes[0] = fieldType;
    bytes.writeBigInt64BE(BigInt.asIntN(64, integer), 1);
    return bytes;
  }
  if (["byte", "short", "integer", "long"].includes(type)) {
    const integer = signedIntegerValue(value, numberToken);
    if (integer === undefined || integer < -0x8000000000000000n || integer > 0x7fffffffffffffffn) return undefined;
    const bytes = Buffer.alloc(9);
    bytes[0] = 0x6c;
    bytes.writeBigInt64BE(integer, 1);
    return bytes;
  }
  return undefined;
}

function encodeRoutingPathTimeSeriesId(fields: RoutingPathField[]): string | undefined {
  if (fields.length === 0) return undefined;
  const numberOfFields = Math.min(MAX_ROUTING_FIELDS, fields.length);
  const length = 16 + 16 + 4 * numberOfFields;
  const names = Buffer.concat(fields.map(({ name }) => Buffer.from(name, "utf8")));
  const values = Buffer.concat(fields.flatMap(({ values: fieldValues }) => fieldValues));
  const namesHash = murmur128(names);
  const output: Buffer[] = [
    writeVInt(length),
    littleEndianWords(namesHash.h1, namesHash.h2),
  ];
  for (const field of fields.slice(0, numberOfFields)) {
    const valueHash = Buffer.alloc(4);
    valueHash.writeInt32LE(murmur32(field.values[0]!));
    output.push(valueHash);
  }
  const valueHash = murmur128(values);
  output.push(littleEndianWords(valueHash.h1, valueHash.h2));
  return Buffer.concat(output).toString("base64url");
}

function collectDimensionEntries(
  value: unknown,
  path: string[],
  offset: number,
  output: SourceDimensionValue[],
  numberTokens?: string[],
  tokenPosition = { value: 0 },
): void {
  if (Array.isArray(value)) {
    for (const item of value) collectDimensionEntries(item, path, offset, output, numberTokens, tokenPosition);
    return;
  }
  if (offset === path.length) {
    if (value !== null && value !== undefined) {
      const numberToken = typeof value === "number" ? numberTokens?.[tokenPosition.value++] : undefined;
      output.push({ value, ...(numberToken === undefined ? {} : { numberToken }) });
    }
    return;
  }
  if (value === null || typeof value !== "object") return;
  const child = (value as Record<string, unknown>)[path[offset]!];
  if (child !== undefined) collectDimensionEntries(child, path, offset + 1, output, numberTokens, tokenPosition);
}

export function timeSeriesIdForDocument(
  source: Record<string, unknown>,
  mappings: Record<string, unknown>,
  settings: Record<string, unknown>,
  numberTokens?: JsonNumberTokens,
): string | undefined {
  if (settingValue(settings, "index.mode") !== "time_series") return undefined;
  const dimensions: TimeSeriesDimension[] = [];
  let hasMappedDimensions = false;
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, raw] of Object.entries(properties)) {
      if (raw === null || typeof raw !== "object" || Array.isArray(raw)) continue;
      const definition = raw as Record<string, unknown>;
      const path = prefix ? `${prefix}.${name}` : name;
      if (definition.time_series_dimension === true) {
        hasMappedDimensions = true;
        const values: SourceDimensionValue[] = [];
        collectDimensionEntries(source, path.split("."), 0, values, numberTokens?.[path]);
        for (const { value, numberToken } of values) dimensions.push({ path, value, ...(numberToken === undefined ? {} : { numberToken }) });
      }
      if (definition.properties !== null && typeof definition.properties === "object" && !Array.isArray(definition.properties)) {
        visit(definition.properties as Record<string, unknown>, path);
      }
    }
  };
  const properties = mappings.properties;
  if (properties !== null && typeof properties === "object" && !Array.isArray(properties)) {
    visit(properties as Record<string, unknown>);
  }
  if (hasMappedDimensions) return encodeTimeSeriesId(dimensions);
  const rawRoutingPaths = settingValue(settings, "index.routing_path");
  const routingPaths = Array.isArray(rawRoutingPaths)
    ? rawRoutingPaths.filter((path): path is string => typeof path === "string")
    : typeof rawRoutingPaths === "string" ? rawRoutingPaths.split(",").map((path) => path.trim()).filter(Boolean) : [];
  if (routingPaths.length === 0) return undefined;
  return encodeRoutingPathTimeSeriesId(sourceRoutingFields(source, mappings, routingPaths, numberTokens));
}
