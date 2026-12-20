import type { ElasticsearchTransportPacket } from "./transport-wire.js";
import { encodeTransportVInt } from "./transport-wire.js";

export const FIELD_CAPABILITIES_ACTION = "indices:data/read/field_caps";
const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const MAX_COLLECTION_SIZE = 100_000;
const INDEX_MODES = [
  "standard",
  "time_series",
  "logsdb",
  "lookup",
  "columnar",
  "logsdb_columnar",
  "vectordb_document",
  "vectordb_columnar",
] as const;
const METRIC_TYPES = ["gauge", "counter", "histogram", "position"] as const;

export interface FieldCapabilitiesRequest {
  indices: string[];
  fields: string[];
  types?: string[];
  filters?: string[];
  runtimeFields?: Record<string, unknown>;
  includeUnmapped?: boolean;
  mergeResults?: boolean;
  includeEmptyFields?: boolean;
  clusterAlias?: string;
  includeResolvedTo?: boolean;
}

export interface IndexFieldCapability {
  name: string;
  type: string;
  metadataField: boolean;
  searchable: boolean;
  aggregatable: boolean;
  dimension: boolean;
  metricType?: string;
  meta: Record<string, string>;
  inference: boolean;
  indexAnalyzer?: string;
  indexAnalyzerPositionIncrementGap?: number;
  indexLocalAnalyzer?: boolean;
  passthrough?: boolean;
}

export interface FieldCapabilitiesIndexResponse {
  indexName: string;
  indexMappingHash?: string;
  fields: IndexFieldCapability[];
  canMatch: boolean;
  indexMode: typeof INDEX_MODES[number];
  numberOfShards: number;
  indexSettingsVersion: bigint;
  mappingVersion: bigint;
}

export interface FieldCapabilitiesResponse {
  indexResponses: FieldCapabilitiesIndexResponse[];
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeStringArray(values: readonly string[]): Buffer {
  return Buffer.concat([encodeTransportVInt(values.length), ...values.map(encodeString)]);
}

function encodeBoolean(value: boolean): Buffer {
  return Buffer.from([value ? 1 : 0]);
}

function encodeOptionalString(value: string | undefined): Buffer {
  return value === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("transport VLong must fit in a signed 64-bit value");
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeGenericValue(value: unknown): Buffer {
  if (value === null) return Buffer.from([255]);
  if (typeof value === "string") return Buffer.concat([Buffer.from([0]), encodeString(value)]);
  if (typeof value === "boolean") return Buffer.concat([Buffer.from([5]), encodeBoolean(value)]);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("field capabilities runtime mappings must contain finite numbers");
    if (Number.isSafeInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647) {
      const bytes = Buffer.allocUnsafe(5);
      bytes[0] = 1;
      bytes.writeInt32BE(value, 1);
      return bytes;
    }
    if (Number.isSafeInteger(value)) {
      const bytes = Buffer.allocUnsafe(9);
      bytes[0] = 2;
      bytes.writeBigInt64BE(BigInt(value), 1);
      return bytes;
    }
    const bytes = Buffer.allocUnsafe(9);
    bytes[0] = 4;
    bytes.writeDoubleBE(value, 1);
    return bytes;
  }
  if (Array.isArray(value)) {
    return Buffer.concat([Buffer.from([7]), encodeTransportVInt(value.length), ...value.map(encodeGenericValue)]);
  }
  if (typeof value === "object" && !Buffer.isBuffer(value)) {
    const entries = Object.entries(value as Record<string, unknown>);
    return Buffer.concat([
      Buffer.from([9]),
      encodeTransportVInt(entries.length),
      ...entries.flatMap(([key, item]) => [encodeGenericValue(key), encodeGenericValue(item)]),
    ]);
  }
  throw new TypeError(`unsupported field capabilities runtime mapping value [${typeof value}]`);
}

function encodeGenericMap(value: Record<string, unknown>): Buffer {
  const entries = Object.entries(value);
  return Buffer.concat([
    Buffer.from([10]),
    encodeTransportVInt(entries.length),
    ...entries.flatMap(([key, item]) => [encodeGenericValue(key), encodeGenericValue(item)]),
  ]);
}

function encodeEnumSet(ordinals: readonly number[]): Buffer {
  const unique = [...new Set(ordinals)].sort((left, right) => left - right);
  return Buffer.concat([encodeTransportVInt(unique.length), ...unique.map(encodeTransportVInt)]);
}

function encodeStrictExpandOpenOptions(): Buffer {
  return Buffer.concat([
    // ALLOW_EMPTY_WILDCARD_EXPRESSIONS, ERROR_WHEN_CLOSED_INDICES, ALLOW_SELECTORS.
    encodeEnumSet([2, 4, 7]),
    encodeEnumSet([0]), // OPEN wildcard state.
    Buffer.from([0]), // default cross-project resolution mode.
  ]);
}

export function encodeFieldCapabilitiesRequestPayload(
  request: FieldCapabilitiesRequest,
  transportVersion: number,
): Buffer {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`native field capabilities transport requires Elasticsearch 9.6 transport version [${TRANSPORT_VERSION_9_6_0}]`);
  }
  if (request.fields.length === 0) throw new TypeError("field capabilities request requires at least one field pattern");
  const runtimeFields = request.runtimeFields ?? {};
  return Buffer.concat([
    encodeStringArray(request.fields),
    encodeStringArray(request.indices),
    encodeStrictExpandOpenOptions(),
    encodeBoolean(request.mergeResults ?? false),
    encodeBoolean(request.includeUnmapped ?? false),
    Buffer.from([0]), // no index filter.
    Buffer.from([0]), // no fixed now-in-millis value.
    encodeGenericMap(runtimeFields),
    encodeStringArray(request.filters ?? []),
    encodeStringArray(request.types ?? []),
    encodeBoolean(request.includeEmptyFields ?? true),
    encodeOptionalString(request.clusterAlias),
    encodeBoolean(request.includeResolvedTo ?? false),
  ]);
}

class FieldCapsReader {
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
    if (this.remaining < 1) throw new RangeError("incomplete field capabilities transport response");
    return this.#buffer[this.#offset++]!;
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value !== 0 && value !== 1) throw new Error(`invalid field capabilities transport boolean [${value}]`);
    return value === 1;
  }

  readOptionalBoolean(): boolean | undefined {
    const value = this.readByte();
    if (value === 2) return undefined;
    if (value !== 0 && value !== 1) throw new Error(`invalid field capabilities optional boolean [${value}]`);
    return value === 1;
  }

  readInt(): number {
    if (this.remaining < 4) throw new RangeError("incomplete field capabilities transport integer");
    const value = this.#buffer.readInt32BE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readShort(): number {
    if (this.remaining < 2) throw new RangeError("incomplete field capabilities transport short");
    const value = this.#buffer.readInt16BE(this.#offset);
    this.#offset += 2;
    return value;
  }

  readFloat(): number {
    if (this.remaining < 4) throw new RangeError("incomplete field capabilities transport float");
    const value = this.#buffer.readFloatBE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readDouble(): number {
    if (this.remaining < 8) throw new RangeError("incomplete field capabilities transport double");
    const value = this.#buffer.readDoubleBE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readLong(): bigint {
    if (this.remaining < 8) throw new RangeError("incomplete field capabilities transport long");
    const value = this.#buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readZLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 10; index += 1) {
      const byte = this.readByte();
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) return (value >> 1n) ^ -(value & 1n);
      shift += 7n;
    }
    throw new RangeError("field capabilities transport ZLong exceeds ten bytes");
  }

  readVInt(): number {
    let value = 0;
    let shift = 0;
    for (let index = 0; index < 5; index += 1) {
      const byte = this.readByte();
      if (index === 4 && (byte & 0xf8) !== 0) throw new RangeError("field capabilities transport VInt exceeds signed 32-bit range");
      value += (byte & 0x7f) * 2 ** shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw new RangeError("field capabilities transport VInt exceeds five bytes");
  }

  readVLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 9; index += 1) {
      const byte = this.readByte();
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("field capabilities transport VLong exceeds signed 64-bit range");
        return value;
      }
      shift += 7n;
    }
    throw new RangeError("field capabilities transport VLong exceeds nine bytes");
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete field capabilities transport string");
    const value = this.#buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readCount(label: string): number {
    const count = this.readVInt();
    if (count > MAX_COLLECTION_SIZE) throw new RangeError(`field capabilities ${label} exceeds [${MAX_COLLECTION_SIZE}]`);
    return count;
  }

  readStringArray(label: string): string[] {
    return Array.from({ length: this.readCount(label) }, () => this.readString());
  }

  readIntArray(label: string): number[] {
    return Array.from({ length: this.readCount(label) }, () => this.readInt());
  }

  readVLongArray(label: string): bigint[] {
    return Array.from({ length: this.readCount(label) }, () => this.readVLong());
  }

  readLongArray(label: string): bigint[] {
    return Array.from({ length: this.readCount(label) }, () => this.readLong());
  }

  readBytes(length: number): Buffer {
    if (length < 0 || length > this.remaining) throw new RangeError("incomplete field capabilities transport byte array");
    const bytes = this.#buffer.subarray(this.#offset, this.#offset + length);
    this.#offset += length;
    return bytes;
  }

  readOptionalString(): string | undefined {
    return this.readBoolean() ? this.readString() : undefined;
  }

  readOptionalStringArray(label: string): string[] | undefined {
    return this.readBoolean() ? this.readStringArray(label) : undefined;
  }

  expectEnd(): void {
    if (this.remaining !== 0) throw new Error(`field capabilities transport response contains [${this.remaining}] trailing bytes`);
  }
}

function readStringMap(reader: FieldCapsReader, label: string): Record<string, string> {
  const result: Record<string, string> = {};
  for (let index = 0, size = reader.readCount(label); index < size; index += 1) {
    result[reader.readString()] = reader.readString();
  }
  return result;
}

function readIndexFieldCapability(reader: FieldCapsReader): IndexFieldCapability {
  const name = reader.readString();
  const type = reader.readString();
  const metadataField = reader.readBoolean();
  const searchable = reader.readBoolean();
  const aggregatable = reader.readBoolean();
  const dimension = reader.readBoolean();
  let metricType: string | undefined;
  if (reader.readBoolean()) {
    const ordinal = reader.readVInt();
    metricType = METRIC_TYPES[ordinal];
    if (!metricType) throw new Error(`unsupported field capabilities metric type [${ordinal}]`);
  }
  const meta = readStringMap(reader, "field metadata");
  const inference = reader.readBoolean();
  const indexAnalyzer = reader.readOptionalString();
  const indexAnalyzerPositionIncrementGap = indexAnalyzer === undefined ? undefined : reader.readVInt();
  const indexLocalAnalyzer = indexAnalyzer === undefined ? reader.readBoolean() : undefined;
  const passthrough = reader.readOptionalBoolean();
  return {
    name,
    type,
    metadataField,
    searchable,
    aggregatable,
    dimension,
    ...(metricType === undefined ? {} : { metricType }),
    meta,
    inference,
    ...(indexAnalyzer === undefined ? {} : { indexAnalyzer }),
    ...(indexAnalyzerPositionIncrementGap === undefined ? {} : { indexAnalyzerPositionIncrementGap }),
    ...(indexLocalAnalyzer === undefined ? {} : { indexLocalAnalyzer }),
    ...(passthrough === undefined ? {} : { passthrough }),
  };
}

function skipFieldCapabilities(reader: FieldCapsReader): void {
  reader.readString();
  reader.readString();
  reader.readBoolean();
  reader.readBoolean();
  reader.readBoolean();
  reader.readBoolean();
  if (reader.readBoolean()) reader.readVInt();
  reader.readOptionalStringArray("merged field indices");
  reader.readOptionalStringArray("non-searchable indices");
  reader.readOptionalStringArray("non-aggregatable indices");
  reader.readOptionalStringArray("non-dimension indices");
  reader.readOptionalStringArray("metric-conflict indices");
  const metaCount = reader.readCount("merged field metadata");
  for (let index = 0; index < metaCount; index += 1) {
    reader.readString();
    const valueCount = reader.readCount("merged field metadata values");
    for (let valueIndex = 0; valueIndex < valueCount; valueIndex += 1) reader.readString();
  }
  reader.readOptionalBoolean();
  reader.readOptionalStringArray("non-inference indices");
  reader.readOptionalBoolean();
  reader.readOptionalStringArray("non-passthrough indices");
}

function readFieldCapabilitiesIndexResponse(reader: FieldCapsReader): FieldCapabilitiesIndexResponse {
  const indexName = reader.readString();
  const fields: IndexFieldCapability[] = [];
  for (let index = 0, size = reader.readCount("index field capabilities"); index < size; index += 1) {
    const fieldName = reader.readString();
    const field = readIndexFieldCapability(reader);
    if (field.name !== fieldName) throw new Error(`field capabilities entry [${fieldName}] disagrees with serialized field [${field.name}]`);
    fields.push(field);
  }
  const canMatch = reader.readBoolean();
  const indexMappingHash = reader.readOptionalString();
  const modeOrdinal = reader.readByte();
  const indexMode = INDEX_MODES[modeOrdinal];
  if (!indexMode) throw new Error(`unsupported field capabilities index mode [${modeOrdinal}]`);
  const numberOfShards = reader.readVInt();
  const indexSettingsVersion = reader.readVLong();
  const mappingVersion = reader.readVLong();
  return {
    indexName,
    ...(indexMappingHash === undefined ? {} : { indexMappingHash }),
    fields,
    canMatch,
    indexMode,
    numberOfShards,
    indexSettingsVersion,
    mappingVersion,
  };
}

function readIndexResponses(reader: FieldCapsReader): FieldCapabilitiesIndexResponse[] {
  const result: FieldCapabilitiesIndexResponse[] = [];
  for (let index = 0, size = reader.readCount("ungrouped index responses"); index < size; index += 1) {
    result.push(readFieldCapabilitiesIndexResponse(reader));
  }
  const groupCount = reader.readCount("compressed response groups");
  const groups: Array<{
    indices: string[];
    shards: number[];
    settingsVersions: bigint[];
    mappingVersions: bigint[];
    indexMode: typeof INDEX_MODES[number];
    mappingHash: string;
    fields: number[];
  }> = [];
  for (let groupIndex = 0; groupIndex < groupCount; groupIndex += 1) {
    const indices = reader.readStringArray("compressed group indices");
    const shards = reader.readIntArray("compressed group shard counts");
    const settingsVersions = reader.readVLongArray("compressed group settings versions");
    const mappingVersions = reader.readVLongArray("compressed group mapping versions");
    const modeOrdinal = reader.readByte();
    const indexMode = INDEX_MODES[modeOrdinal];
    if (!indexMode) throw new Error(`unsupported field capabilities index mode [${modeOrdinal}]`);
    const mappingHash = reader.readString();
    const fields = reader.readIntArray("compressed group field lookup");
    if (indices.length !== shards.length || indices.length !== settingsVersions.length || indices.length !== mappingVersions.length) {
      throw new Error("compressed field capabilities response has inconsistent per-index arrays");
    }
    groups.push({ indices, shards, settingsVersions, mappingVersions, indexMode, mappingHash, fields });
  }
  const sharedFields = Array.from({ length: reader.readCount("compressed shared fields") }, () => readIndexFieldCapability(reader));
  for (const group of groups) {
    const fields = group.fields.map((fieldIndex) => {
      const field = sharedFields[fieldIndex];
      if (!field) throw new Error(`compressed field capabilities lookup references missing field [${fieldIndex}]`);
      return field;
    });
    for (let index = 0; index < group.indices.length; index += 1) {
      result.push({
        indexName: group.indices[index]!,
        indexMappingHash: group.mappingHash,
        fields,
        canMatch: true,
        indexMode: group.indexMode,
        numberOfShards: group.shards[index]!,
        indexSettingsVersion: group.settingsVersions[index]!,
        mappingVersion: group.mappingVersions[index]!,
      });
    }
  }
  return result;
}

export function decodeFieldCapabilitiesResponse(
  packet: ElasticsearchTransportPacket,
  transportVersion = packet.transportVersion,
): FieldCapabilitiesResponse {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`native field capabilities transport requires Elasticsearch 9.6 transport version [${TRANSPORT_VERSION_9_6_0}]`);
  }
  if ((packet.status & 0x02) !== 0) throw new Error("remote field capabilities action returned a transport error");
  const reader = new FieldCapsReader(packet.message, packet.variableHeaderLength);
  const indices = reader.readStringArray("merged indices");
  const mergedFieldCount = reader.readCount("merged fields");
  for (let index = 0; index < mergedFieldCount; index += 1) {
    reader.readString();
    const types = reader.readCount("merged field types");
    for (let typeIndex = 0; typeIndex < types; typeIndex += 1) skipFieldCapabilities(reader);
  }
  const indexResponses = readIndexResponses(reader);
  const failureCount = reader.readCount("failures");
  if (failureCount > 0) throw new Error(`remote field capabilities action returned [${failureCount}] shard failures`);
  if (reader.readBoolean()) reader.readVInt(); // min transport version.
  if (reader.readBoolean()) skipResolvedIndexExpressions(reader);
  reader.expectEnd();
  if (indices.length > 0 && indexResponses.length === 0) {
    throw new Error("remote field capabilities response omitted per-index field capabilities");
  }
  return { indexResponses };
}

function skipResolvedIndexExpressions(reader: FieldCapsReader): void {
  const expressionCount = reader.readCount("resolved index expressions");
  for (let index = 0; index < expressionCount; index += 1) {
    reader.readString();
    const localIndexCount = reader.readCount("resolved local indices");
    for (let localIndex = 0; localIndex < localIndexCount; localIndex += 1) reader.readString();
    reader.readVInt(); // Local index resolution result.
    const remoteIndexCount = reader.readCount("resolved remote indices");
    for (let remoteIndex = 0; remoteIndex < remoteIndexCount; remoteIndex += 1) reader.readString();
  }
  if (reader.readBoolean()) reader.readString(); // authorization failure template.
}

function encodeOptionalEnum(ordinal: number | undefined): Buffer {
  return ordinal === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeTransportVInt(ordinal)]);
}

function encodeOptionalBoolean(value: boolean | undefined): Buffer {
  return Buffer.from([value === undefined ? 2 : value ? 1 : 0]);
}

function encodeIndexFieldCapability(field: IndexFieldCapability): Buffer {
  const metricOrdinal = field.metricType === undefined ? undefined : METRIC_TYPES.indexOf(field.metricType as typeof METRIC_TYPES[number]);
  if (metricOrdinal !== undefined && metricOrdinal < 0) throw new TypeError(`unsupported metric type [${field.metricType}]`);
  const metaEntries = Object.entries(field.meta);
  const gap = field.indexAnalyzerPositionIncrementGap ?? 100;
  if (field.indexAnalyzer !== undefined && (!Number.isSafeInteger(gap) || gap < 0)) {
    throw new RangeError("field capabilities analyzer position increment gap must be a non-negative integer");
  }
  return Buffer.concat([
    encodeString(field.name),
    encodeString(field.type),
    encodeBoolean(field.metadataField),
    encodeBoolean(field.searchable),
    encodeBoolean(field.aggregatable),
    encodeBoolean(field.dimension),
    encodeOptionalEnum(metricOrdinal),
    encodeTransportVInt(metaEntries.length),
    ...metaEntries.flatMap(([key, value]) => [encodeString(key), encodeString(value)]),
    encodeBoolean(field.inference),
    encodeOptionalString(field.indexAnalyzer),
    ...(field.indexAnalyzer === undefined ? [encodeBoolean(field.indexLocalAnalyzer ?? false)] : [encodeTransportVInt(gap)]),
    encodeOptionalBoolean(field.passthrough),
  ]);
}

function encodeIndexFieldCapabilities(index: FieldCapabilitiesIndexResponse): Buffer {
  const fields = index.fields;
  return Buffer.concat([
    encodeString(index.indexName),
    encodeTransportVInt(fields.length),
    ...fields.flatMap((field) => [encodeString(field.name), encodeIndexFieldCapability(field)]),
    encodeBoolean(index.canMatch),
    encodeOptionalString(index.indexMappingHash),
    Buffer.from([INDEX_MODES.indexOf(index.indexMode)]),
    encodeTransportVInt(index.numberOfShards),
    encodeVLong(index.indexSettingsVersion),
    encodeVLong(index.mappingVersion),
  ]);
}

export function encodeFieldCapabilitiesResponsePayload(indexResponses: FieldCapabilitiesIndexResponse[]): Buffer {
  return Buffer.concat([
    encodeStringArray([]), // mergeResults=false sends only per-index responses.
    encodeTransportVInt(0), // merged fields.
    encodeTransportVInt(indexResponses.length),
    ...indexResponses.map(encodeIndexFieldCapabilities),
    encodeTransportVInt(0), // compressed groups.
    encodeTransportVInt(0), // shared compressed fields.
    encodeTransportVInt(0), // failures.
    Buffer.from([0]), // no minimum transport version.
    Buffer.from([0]), // no resolved local expressions.
  ]);
}

export function decodeFieldCapabilitiesRequestPayload(payload: Buffer, transportVersion: number): FieldCapabilitiesRequest {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`native field capabilities transport requires Elasticsearch 9.6 transport version [${TRANSPORT_VERSION_9_6_0}]`);
  }
  const reader = new FieldCapsReader(payload);
  const fields = reader.readStringArray("requested fields");
  const indices = reader.readStringArray("requested indices");
  const optionCount = reader.readCount("indices options");
  for (let index = 0; index < optionCount; index += 1) reader.readVInt();
  const wildcardCount = reader.readCount("wildcard states");
  for (let index = 0; index < wildcardCount; index += 1) reader.readVInt();
  reader.readBoolean(); // cross-project mode.
  const mergeResults = reader.readBoolean();
  const includeUnmapped = reader.readBoolean();
  if (reader.readBoolean()) throw new Error("native field capabilities index filters are not supported");
  if (reader.readBoolean()) reader.readLong();
  const runtimeFieldValue = readGenericValue(reader);
  if (runtimeFieldValue === null || typeof runtimeFieldValue !== "object" || Array.isArray(runtimeFieldValue) || Buffer.isBuffer(runtimeFieldValue)) {
    throw new Error("field capabilities runtime mappings are not a generic map");
  }
  const runtimeFields = runtimeFieldValue as Record<string, unknown>;
  const filters = reader.readStringArray("filters");
  const types = reader.readStringArray("types");
  const includeEmptyFields = reader.readBoolean();
  const clusterAlias = reader.readOptionalString();
  const includeResolvedTo = reader.readBoolean();
  reader.expectEnd();
  return {
    fields,
    indices,
    filters,
    types,
    runtimeFields,
    mergeResults,
    includeUnmapped,
    includeEmptyFields,
    ...(clusterAlias === undefined ? {} : { clusterAlias }),
    includeResolvedTo,
  };
}

function readGenericValue(reader: FieldCapsReader): unknown {
  const type = reader.readByte();
  switch (type) {
    case 0: return reader.readString();
    case 1: return reader.readInt();
    case 2: return reader.readLong();
    case 3: return reader.readFloat();
    case 4: return reader.readDouble();
    case 5: return reader.readBoolean();
    case 6:
    case 14:
    case 21: {
      const length = reader.readCount("generic byte array");
      return reader.readBytes(length);
    }
    case 7:
    case 8: return Array.from({ length: reader.readCount("generic list") }, () => readGenericValue(reader));
    case 9:
    case 10: {
      const result: Record<string, unknown> = {};
      for (let index = 0, size = reader.readCount("generic map"); index < size; index += 1) {
        const key = readGenericValue(reader);
        if (typeof key !== "string") throw new Error("generic field capabilities map contains a non-string key");
        result[key] = readGenericValue(reader);
      }
      return result;
    }
    case 11: {
      const value = reader.readByte();
      return value > 127 ? value - 256 : value;
    }
    case 12: {
      const length = reader.readCount("generic big integer");
      return reader.readBytes(length);
    }
    case 15: {
      const length = reader.readInt();
      if (length < 0 || length > 64 * 1024 * 1024) throw new RangeError("generic text value exceeds the supported size");
      return reader.readBytes(length).toString("utf8");
    }
    case 16: return reader.readShort();
    case 17: return reader.readIntArray("generic int array");
    case 18: return reader.readLongArray("generic long array");
    case 19: return Array.from({ length: reader.readCount("generic float array") }, () => reader.readFloat());
    case 20: return Array.from({ length: reader.readCount("generic double array") }, () => reader.readDouble());
    case 22: {
      const left = reader.readDouble();
      const right = reader.readDouble();
      return [left, right];
    }
    case 23: return { zone: reader.readString(), epochSecond: reader.readZLong(), nanos: reader.readInt() };
    case 24:
    case 25: return Array.from({ length: reader.readCount("generic set") }, () => readGenericValue(reader));
    case 26: return reader.readString();
    case 27: return { offset: reader.readString(), nanosOfDay: reader.readLong() };
    case 28: return { seconds: reader.readLong(), nanos: reader.readLong() };
    case 29: return { years: reader.readInt(), months: reader.readInt(), days: reader.readInt() };
    case 255: return null;
    default: throw new Error(`unsupported field capabilities generic value type [${type}]`);
  }
}
