import { inflateRawSync } from "node:zlib";
import { encodeTransportVInt, type ElasticsearchTransportPacket } from "./transport-wire.js";
import type { RemoteIndexMetadata } from "./transport-cluster-state.js";

export const GET_INDEX_ACTION = "indices:admin/get";

const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const MAX_COLLECTION_SIZE = 100_000;
const MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024;
const DEFLATE_HEADER = Buffer.from([0x44, 0x46, 0x4c, 0]);

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeStringArray(values: string[]): Buffer {
  return Buffer.concat([encodeTransportVInt(values.length), ...values.map(encodeString)]);
}

function encodeEnumSet(values: number[]): Buffer {
  const ordinals = [...new Set(values)].sort((left, right) => left - right);
  return Buffer.concat([encodeTransportVInt(ordinals.length), ...ordinals.map(encodeTransportVInt)]);
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("transport VLong must be a non-negative signed 64-bit integer");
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

function encodeTimeValue(seconds: number): Buffer {
  return Buffer.concat([encodeVLong(BigInt(seconds) * 2n), Buffer.from([3])]);
}

export function encodeGetIndexRequestPayload(indices: string[], transportVersion: number): Buffer {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`Get Index transport requires Elasticsearch version [${TRANSPORT_VERSION_9_6_0}] or later`);
  }
  if (indices.length === 0 || indices.some((index) => index.length === 0)) {
    throw new TypeError("Get Index transport requires non-empty index expressions");
  }

  return Buffer.concat([
    encodeTimeValue(30),
    encodeVLong(0n), // Legacy master term.
    Buffer.from([0]), // Resolve through the master.
    encodeStringArray(indices),
    encodeEnumSet([2, 7]), // Allow empty wildcard matches and selectors.
    encodeEnumSet([0, 2]), // Expand open and hidden indices.
    Buffer.from([0]), // Do not resolve cross-project expressions.
    encodeTransportVInt(3),
    Buffer.from([0, 1, 2]), // Aliases, mappings, and settings.
    Buffer.from([0, 0]), // Human-readable settings and defaults are disabled.
  ]);
}

class GetIndexReader {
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
    this.#ensure(1);
    return this.#buffer[this.#offset++]!;
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value !== 0 && value !== 1) throw new Error(`Get Index response contains invalid boolean [${value}]`);
    return value === 1;
  }

  readVInt(): number {
    let value = 0;
    let shift = 0;
    for (let index = 0; index < 5; index += 1) {
      const byte = this.readByte();
      if (index === 4 && (byte & 0xf8) !== 0) throw new RangeError("Get Index response VInt exceeds signed 32-bit range");
      value += (byte & 0x7f) * 2 ** shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw new RangeError("Get Index response VInt exceeds five bytes");
  }

  readLong(): bigint {
    this.#ensure(8);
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
    throw new RangeError("Get Index response ZLong exceeds ten bytes");
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete Get Index response string");
    const value = this.#buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readBytes(length: number): Buffer {
    this.#ensure(length);
    const value = this.#buffer.subarray(this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readByteArray(): Buffer {
    const length = this.readVInt();
    if (length > MAX_DECOMPRESSED_BYTES) {
      throw new RangeError(`Get Index response byte array exceeds [${MAX_DECOMPRESSED_BYTES}] bytes`);
    }
    return this.readBytes(length);
  }

  readCount(label: string): number {
    const count = this.readVInt();
    if (count > MAX_COLLECTION_SIZE) throw new RangeError(`Get Index response ${label} exceeds [${MAX_COLLECTION_SIZE}]`);
    return count;
  }

  readStringArray(label: string): string[] {
    return Array.from({ length: this.readCount(label) }, () => this.readString());
  }

  readGenericValue(): unknown {
    const type = this.readByte();
    switch (type) {
      case 0: return this.readString();
      case 7: {
        const values: string[] = [];
        const size = this.readCount("setting string list");
        for (let index = 0; index < size; index += 1) {
          if (this.readByte() !== 0) throw new Error("Get Index settings contain a non-string list value");
          values.push(this.readString());
        }
        return values;
      }
      case 255: return null;
      default: throw new Error(`Get Index settings contain unsupported generic value type [${type}]`);
    }
  }

  expectEnd(): void {
    if (this.remaining !== 0) throw new Error(`Get Index response has [${this.remaining}] trailing bytes`);
  }

  #ensure(length: number): void {
    if (!Number.isInteger(length) || length < 0 || this.remaining < length) {
      throw new RangeError("incomplete Get Index transport response");
    }
  }
}

function parseCompressedJson(reader: GetIndexReader, label: string): Record<string, unknown> {
  reader.readString(); // Content hash.
  const compressed = reader.readByteArray();
  if (compressed.length < DEFLATE_HEADER.length || !compressed.subarray(0, DEFLATE_HEADER.length).equals(DEFLATE_HEADER)) {
    throw new Error(`${label} uses an unsupported Elasticsearch content compression header`);
  }
  const content = inflateRawSync(compressed.subarray(DEFLATE_HEADER.length), { maxOutputLength: MAX_DECOMPRESSED_BYTES });
  let value: unknown;
  try {
    value = JSON.parse(content.toString("utf8"));
  } catch (error) {
    throw new Error(`${label} is not JSON content`, { cause: error });
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`${label} must contain a JSON object`);
  }
  return value as Record<string, unknown>;
}

function readMappings(reader: GetIndexReader): Map<string, Record<string, unknown>> {
  const result = new Map<string, Record<string, unknown>>();
  const size = reader.readCount("mapping metadata");
  for (let index = 0; index < size; index += 1) {
    const name = reader.readString();
    if (!reader.readBoolean()) {
      result.set(name, { dynamic: true, properties: {} });
      continue;
    }
    const type = reader.readString();
    const source = parseCompressedJson(reader, `mapping for index [${name}]`);
    reader.readBoolean(); // Routing required.
    const mapping = Object.keys(source).length === 1 && Object.hasOwn(source, type)
      ? source[type]
      : source;
    if (mapping === null || typeof mapping !== "object" || Array.isArray(mapping)) {
      throw new Error(`mapping for index [${name}] must contain an object`);
    }
    result.set(name, mapping as Record<string, unknown>);
  }
  return result;
}

function readAliases(reader: GetIndexReader): Map<string, Record<string, unknown>> {
  const result = new Map<string, Record<string, unknown>>();
  const size = reader.readCount("alias index map");
  for (let index = 0; index < size; index += 1) {
    const indexName = reader.readString();
    const aliases: Record<string, unknown> = {};
    const aliasCount = reader.readCount("index aliases");
    for (let aliasIndex = 0; aliasIndex < aliasCount; aliasIndex += 1) {
      const name = reader.readString();
      const options: Record<string, unknown> = {};
      if (reader.readBoolean()) options.filter = parseCompressedJson(reader, `alias [${name}] filter`);
      if (reader.readBoolean()) options.index_routing = reader.readString();
      if (reader.readBoolean()) options.search_routing = reader.readString();
      const writeIndex = readOptionalBoolean(reader, `alias [${name}] write index`);
      const hidden = readOptionalBoolean(reader, `alias [${name}] hidden state`);
      if (writeIndex !== undefined) options.is_write_index = writeIndex;
      if (hidden !== undefined) options.is_hidden = hidden;
      aliases[name] = options;
    }
    result.set(indexName, aliases);
  }
  return result;
}

function readOptionalBoolean(reader: GetIndexReader, label: string): boolean | undefined {
  const value = reader.readByte();
  if (value === 2) return undefined;
  if (value !== 0 && value !== 1) throw new Error(`${label} has invalid optional boolean [${value}]`);
  return value === 1;
}

function readSettingsMap(reader: GetIndexReader): Map<string, Record<string, unknown>> {
  const result = new Map<string, Record<string, unknown>>();
  const size = reader.readCount("settings map");
  for (let index = 0; index < size; index += 1) {
    const indexName = reader.readString();
    const settings: Record<string, unknown> = {};
    const settingCount = reader.readCount("index setting");
    for (let settingIndex = 0; settingIndex < settingCount; settingIndex += 1) {
      settings[reader.readString()] = reader.readGenericValue();
    }
    result.set(indexName, settings);
  }
  return result;
}

function readDataStreams(reader: GetIndexReader): Map<string, string> {
  const result = new Map<string, string>();
  const size = reader.readCount("data stream index map");
  for (let index = 0; index < size; index += 1) {
    const indexName = reader.readString();
    if (reader.readBoolean()) result.set(indexName, reader.readString());
  }
  return result;
}

export function decodeGetIndexMetadataResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): RemoteIndexMetadata[] {
  if (packet.requestId !== expectedRequestId) {
    throw new Error(`unexpected Get Index response request ID [${packet.requestId}]`);
  }
  if ((packet.status & 0x01) === 0 || (packet.status & 0x02) !== 0 || (packet.status & 0x08) !== 0) {
    throw new Error(`unexpected Get Index response status [${packet.status}]`);
  }
  if (packet.transportVersion !== expectedTransportVersion || packet.variableHeaderLength < 2) {
    throw new Error("invalid Get Index response transport header");
  }

  const reader = new GetIndexReader(packet.message, packet.variableHeaderLength);
  const indices = reader.readStringArray("indices");
  const mappings = readMappings(reader);
  const aliases = readAliases(reader);
  const settings = readSettingsMap(reader);
  readSettingsMap(reader); // Defaults were not requested.
  const dataStreams = readDataStreams(reader);
  reader.expectEnd();

  return indices.map((name): RemoteIndexMetadata => {
    const indexSettings = settings.get(name) ?? {};
    const uuid = indexSettings["index.uuid"];
    const createdAtValue = indexSettings["index.creation_date"];
    const createdAtMillis = typeof createdAtValue === "string" || typeof createdAtValue === "number"
      ? Number(createdAtValue)
      : Number.NaN;
    if (typeof uuid !== "string" || uuid.length === 0 || !Number.isSafeInteger(createdAtMillis) || createdAtMillis < 0) {
      throw new Error(`Get Index response for [${name}] is missing UUID or creation date settings`);
    }
    const createdAt = new Date(createdAtMillis).toISOString();
    const metadata: RemoteIndexMetadata = {
      name,
      uuid,
      state: "open",
      createdAt,
      settings: indexSettings,
      mappings: mappings.get(name) ?? { dynamic: true, properties: {} },
      aliases: aliases.get(name) ?? {},
      primaryTerms: [],
      mappingVersion: 0,
      settingsVersion: 0,
      aliasesVersion: 0,
    };
    const dataStream = dataStreams.get(name);
    if (dataStream !== undefined) metadata.dataStream = dataStream;
    return metadata;
  });
}
