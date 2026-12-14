import { inflateRawSync } from "node:zlib";
import type { ElasticsearchTransportPacket } from "./transport-wire.js";
import { encodeTransportActionRequest, encodeTransportVInt } from "./transport-wire.js";

const TRANSPORT_RESPONSE_STATUS = 0x01;
const TRANSPORT_ERROR_STATUS = 0x02;
const TRANSPORT_COMPRESS_STATUS = 0x04;
const TRANSPORT_HANDSHAKE_STATUS = 0x08;
const MAX_DECOMPRESSED_MESSAGE_BYTES = 64 * 1024 * 1024;
export const REMOTE_CLUSTER_STATE_ACTION = "cluster:monitor/state";
const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const TRANSPORT_VERSION_9_0_0_MULTI_PROJECT = 9_018_000;
const TRANSPORT_VERSION_9_0_3_PROJECT_METADATA_SETTINGS = 9_066_000;
const TRANSPORT_VERSION_9_1_0_CLUSTER_STATE_PROJECTS_SETTINGS = 9_108_000;
const TRANSPORT_VERSION_9_2_0_PROJECT_RESERVED_STATE_MOVE_TO_REGISTRY = 9_147_000;
const TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE = 9_192_000;

export interface RemoteTransportNode {
  id: string;
  name: string;
  ephemeralId: string;
  hostName: string;
  hostAddress: string;
  address: string;
  addressHost: string;
  addressIpBytes: Buffer;
  port: number;
  versionId: number;
  minimumIndexVersion: number;
  minimumReadOnlyIndexVersion: number;
  maximumIndexVersion: number;
  externalId: string;
  roles: Array<{ name: string; abbreviation: string; canContainData: boolean }>;
  attributes: Record<string, string>;
}

export interface RemoteClusterState {
  clusterName: string;
  nodes: RemoteTransportNode[];
}

export interface RemoteIndexMetadata {
  name: string;
  uuid: string;
  state: "open" | "closed";
  createdAt: string;
  settings: Record<string, unknown>;
  mappings: Record<string, unknown>;
  aliases: Record<string, unknown>;
  primaryTerms: number[];
  mappingVersion: number;
  settingsVersion: number;
  aliasesVersion: number;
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

function encodeTimeValue(duration: number, timeUnitOrdinal: number): Buffer {
  const zigZagDuration = duration >= 0 ? BigInt(duration) * 2n : BigInt(-duration) * 2n - 1n;
  return Buffer.concat([encodeVLong(zigZagDuration), Buffer.from([timeUnitOrdinal])]);
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

export function encodeRemoteTransportNode(node: RemoteTransportNode): Buffer {
  if (node.addressIpBytes.length !== 4 && node.addressIpBytes.length !== 16) {
    throw new Error(`invalid transport address byte length [${node.addressIpBytes.length}]`);
  }
  if (!Number.isInteger(node.port) || node.port < 1 || node.port > 65_535) {
    throw new Error(`invalid remote transport port [${node.port}]`);
  }
  const attributes = Object.entries(node.attributes).sort(([left], [right]) => left.localeCompare(right));
  const roles = [...node.roles].sort((left, right) => left.name.localeCompare(right.name));
  const port = Buffer.allocUnsafe(4);
  port.writeInt32BE(node.port);
  return Buffer.concat([
    encodeString(node.name),
    encodeString(node.id),
    encodeString(node.ephemeralId),
    encodeString(node.hostName),
    encodeString(node.hostAddress),
    Buffer.from([node.addressIpBytes.length]),
    node.addressIpBytes,
    encodeString(node.addressHost),
    port,
    encodeTransportVInt(attributes.length),
    ...attributes.flatMap(([name, value]) => [encodeString(name), encodeString(value)]),
    encodeTransportVInt(roles.length),
    ...roles.flatMap((role) => [
      encodeString(role.name),
      encodeString(role.abbreviation),
      Buffer.from([role.canContainData ? 1 : 0]),
    ]),
    encodeTransportVInt(node.versionId),
    encodeTransportVInt(node.minimumIndexVersion),
    encodeTransportVInt(node.minimumReadOnlyIndexVersion),
    encodeTransportVInt(node.maximumIndexVersion),
    encodeString(node.externalId),
  ]);
}

export function encodeTransportProxyRequestPayload(node: RemoteTransportNode, requestPayload: Buffer): Buffer {
  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID for ProxyRequest
    encodeRemoteTransportNode(node),
    requestPayload,
  ]);
}

export function transportProxyAction(action: string): string {
  return `internal:transport/proxy/${action}`;
}

export function encodeRemoteClusterStateRequestPayload(options: {
  transportVersion: number;
  indices?: string[];
  includeMetadata?: boolean;
  includeNodes?: boolean;
}): Buffer {
  const indices = options.indices ?? [];
  const indicesOptions = Buffer.concat([
    // lenientExpandOpen: ignore unavailable concrete indices, permit empty
    // wildcards, allow selectors, and expand wildcards to open indices only.
    encodeTransportVInt(3),
    encodeTransportVInt(0),
    encodeTransportVInt(2),
    encodeTransportVInt(7),
    encodeTransportVInt(1),
    encodeTransportVInt(0),
    ...(options.transportVersion >= TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE ? [Buffer.from([0])] : []),
  ]);
  const requestBody = Buffer.concat([
    encodeTimeValue(30, 3), // 30 second master-node timeout
    encodeVLong(0n), // master term
    Buffer.from([
      0, // routing table
      options.includeNodes === false ? 0 : 1,
      options.includeMetadata === true ? 1 : 0,
      0, // blocks
      0, // customs
    ]),
    encodeTransportVInt(indices.length),
    ...indices.map(encodeString),
    indicesOptions,
    encodeTimeValue(1, 4), // one minute wait-for-node timeout
    Buffer.from([0]), // no metadata-version wait
  ]);
  return requestBody;
}

export function encodeRemoteClusterStateRequest(options: {
  requestId: bigint;
  transportVersion: number;
  indices?: string[];
  includeMetadata?: boolean;
  includeNodes?: boolean;
}): Buffer {
  return encodeTransportActionRequest({
    requestId: options.requestId,
    transportVersion: options.transportVersion,
    action: REMOTE_CLUSTER_STATE_ACTION,
    payload: encodeRemoteClusterStateRequestPayload({
      transportVersion: options.transportVersion,
      ...(options.indices === undefined ? {} : { indices: options.indices }),
      ...(options.includeMetadata === undefined ? {} : { includeMetadata: options.includeMetadata }),
      ...(options.includeNodes === undefined ? {} : { includeNodes: options.includeNodes }),
    }),
  });
}

class StreamReader {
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
    if (value !== 0 && value !== 1) throw new Error(`invalid transport boolean [${value}]`);
    return value === 1;
  }

  readInt(): number {
    this.#ensure(4);
    const value = this.#buffer.readInt32BE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readLong(): bigint {
    this.#ensure(8);
    const value = this.#buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readDouble(): number {
    this.#ensure(8);
    const value = this.#buffer.readDoubleBE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readVInt(): number {
    let value = 0;
    let shift = 0;
    for (let index = 0; index < 5; index += 1) {
      const byte = this.readByte();
      if (index === 4 && (byte & 0xf8) !== 0) throw new RangeError("transport VInt exceeds signed 32-bit range");
      value += (byte & 0x7f) * 2 ** shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw new RangeError("transport VInt exceeds five bytes");
  }

  readVLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 9; index += 1) {
      const byte = this.readByte();
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("transport VLong exceeds signed 64-bit range");
        return value;
      }
      shift += 7n;
    }
    throw new RangeError("transport VLong exceeds nine bytes");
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
    throw new RangeError("transport ZLong exceeds ten bytes");
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete transport string");
    const value = this.#buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readByteArray(): Buffer {
    const length = this.readVInt();
    if (length > MAX_DECOMPRESSED_MESSAGE_BYTES) {
      throw new RangeError(`transport byte array exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
    }
    return this.readBytes(length);
  }

  readVIntArray(): number[] {
    const size = this.readCount("VInt array");
    return Array.from({ length: size }, () => this.readVInt());
  }

  readVLongArray(): bigint[] {
    const size = this.readCount("VLong array");
    return Array.from({ length: size }, () => this.readVLong());
  }

  readStringArray(): string[] {
    const size = this.readCount("string array");
    return Array.from({ length: size }, () => this.readString());
  }

  readGenericValue(): unknown {
    const type = this.readByte();
    switch (type) {
      case 0: return this.readString();
      case 1: return this.readInt();
      case 2: return this.readLong();
      case 3: {
        this.#ensure(4);
        const value = this.#buffer.readFloatBE(this.#offset);
        this.#offset += 4;
        return value;
      }
      case 4: return this.readDouble();
      case 5: return this.readBoolean();
      case 6: return this.readByteArray();
      case 7: return Array.from({ length: this.readCount("generic list") }, () => this.readGenericValue());
      case 8: return Array.from({ length: this.readCount("generic array") }, () => this.readGenericValue());
      case 9:
      case 10: {
        const result: Record<string, unknown> = {};
        const size = this.readCount("generic map");
        for (let index = 0; index < size; index += 1) {
          const key = this.readGenericValue();
          if (typeof key !== "string") throw new Error("transport generic map contains a non-string key");
          result[key] = this.readGenericValue();
        }
        return result;
      }
      case 11: return this.readByte();
      case 12: return this.readLong();
      case 14: return this.readByteArray();
      case 15: {
        const length = this.readInt();
        if (length < 0 || length > MAX_DECOMPRESSED_MESSAGE_BYTES) {
          throw new RangeError(`transport text exceeds the supported size [${length}]`);
        }
        return this.readBytes(length).toString("utf8");
      }
      case 16: {
        this.#ensure(2);
        const value = this.#buffer.readInt16BE(this.#offset);
        this.#offset += 2;
        return value;
      }
      case 17: {
        const size = this.readCount("int array");
        return Array.from({ length: size }, () => this.readInt());
      }
      case 18: {
        const size = this.readCount("long array");
        return Array.from({ length: size }, () => this.readLong());
      }
      case 19:
      case 20: {
        const size = this.readCount("floating point array");
        return Array.from({ length: size }, () => type === 19 ? this.#readFloat() : this.readDouble());
      }
      case 21: return this.readByteArray();
      case 22: return [this.readDouble(), this.readDouble()];
      case 23: return { zone: this.readString(), epochSecond: this.readZLong(), nanos: this.readInt() };
      case 24:
      case 25: return Array.from({ length: this.readCount("generic set") }, () => this.readGenericValue());
      case 26: return this.readString();
      case 27: return { offset: this.readString(), nanosOfDay: this.readLong() };
      case 28: return { seconds: this.readLong(), nanos: this.readLong() };
      case 29: return { years: this.readInt(), months: this.readInt(), days: this.readInt() };
      case 255: return null;
      default: throw new Error(`unsupported Elasticsearch generic value type [${type}]`);
    }
  }

  readBytes(length: number): Buffer {
    this.#ensure(length);
    const value = this.#buffer.subarray(this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readCount(label: string): number {
    const count = this.readVInt();
    if (count > 100_000) throw new RangeError(`transport ${label} count exceeds the supported limit [${count}]`);
    return count;
  }

  expectEnd(label: string): void {
    if (this.remaining !== 0) throw new Error(`${label} contains [${this.remaining}] trailing bytes`);
  }

  #ensure(length: number): void {
    if (!Number.isInteger(length) || length < 0 || this.remaining < length) {
      throw new RangeError("incomplete Elasticsearch transport message");
    }
  }

  #readFloat(): number {
    this.#ensure(4);
    const value = this.#buffer.readFloatBE(this.#offset);
    this.#offset += 4;
    return value;
  }
}

function readStringMap(reader: StreamReader): Record<string, string> {
  const result: Record<string, string> = {};
  const size = reader.readCount("string map");
  for (let index = 0; index < size; index += 1) result[reader.readString()] = reader.readString();
  return result;
}

function readGenericMap(reader: StreamReader): Record<string, unknown> {
  const value = reader.readGenericValue();
  if (value === null) return {};
  if (typeof value !== "object" || Array.isArray(value) || Buffer.isBuffer(value)) {
    throw new Error("Elasticsearch generic map contains a non-map value");
  }
  return value as Record<string, unknown>;
}

function readSettings(reader: StreamReader): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  const size = reader.readCount("index setting");
  for (let index = 0; index < size; index += 1) {
    const key = reader.readString();
    const value = reader.readGenericValue();
    if (value !== null && typeof value !== "string" && !(Array.isArray(value) && value.every((item) => typeof item === "string"))) {
      throw new Error(`index setting [${key}] has an unsupported wire value`);
    }
    result[key] = value;
  }
  return result;
}

function readCompressedXContent(reader: StreamReader, label: string): { sha256: string; content: Buffer } {
  const sha256 = reader.readString();
  const compressed = reader.readByteArray();
  if (compressed.length < 4 || !compressed.subarray(0, 4).equals(Buffer.from([0x44, 0x46, 0x4c, 0]))) {
    throw new Error(`${label} uses an unsupported Elasticsearch content compression header`);
  }
  return {
    sha256,
    content: inflateRawSync(compressed.subarray(4), { maxOutputLength: MAX_DECOMPRESSED_MESSAGE_BYTES }),
  };
}

function parseCompressedJson(bytes: Buffer, label: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(bytes.toString("utf8"));
  } catch (error) {
    throw new Error(`${label} is not JSON content`, { cause: error });
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`${label} must contain a JSON object`);
  }
  return value as Record<string, unknown>;
}

interface RemoteMappingMetadata {
  sha256: string;
  type: string;
  source: Record<string, unknown>;
}

function readMappingMetadata(reader: StreamReader): RemoteMappingMetadata {
  const type = reader.readString();
  const compressed = readCompressedXContent(reader, "mapping metadata");
  const source = parseCompressedJson(compressed.content, "mapping metadata");
  reader.readBoolean(); // routing required
  return { sha256: compressed.sha256, type, source };
}

function readMappingMetadataMap(reader: StreamReader): Map<string, RemoteMappingMetadata> {
  const result = new Map<string, RemoteMappingMetadata>();
  const size = reader.readCount("mapping metadata");
  for (let index = 0; index < size; index += 1) {
    const mapping = readMappingMetadata(reader);
    result.set(mapping.sha256, mapping);
  }
  return result;
}

function readOptionalCompressedJson(reader: StreamReader, label: string): Record<string, unknown> | undefined {
  if (!reader.readBoolean()) return undefined;
  return parseCompressedJson(readCompressedXContent(reader, label).content, label);
}

function readAliasMetadata(reader: StreamReader): Record<string, unknown> {
  const name = reader.readString();
  const value: Record<string, unknown> = {};
  const filter = readOptionalCompressedJson(reader, `alias [${name}] filter`);
  if (filter) value.filter = filter;
  if (reader.readBoolean()) value.index_routing = reader.readString();
  if (reader.readBoolean()) value.search_routing = reader.readString();
  if (reader.readBoolean()) value.is_write_index = reader.readBoolean();
  if (reader.readBoolean()) value.is_hidden = reader.readBoolean();
  return { [name]: value };
}

function readIndexMetadata(reader: StreamReader, mappings: Map<string, RemoteMappingMetadata>): RemoteIndexMetadata {
  const name = reader.readString();
  reader.readLong(); // metadata version
  reader.readVInt(); // index creation transport version
  const mappingVersion = Number(reader.readVLong());
  const settingsVersion = Number(reader.readVLong());
  const aliasesVersion = Number(reader.readVLong());
  const routingShards = reader.readInt();
  if (routingShards < 1) throw new Error(`index [${name}] has invalid routing shard count [${routingShards}]`);
  const stateId = reader.readByte();
  if (stateId !== 0 && stateId !== 1) throw new Error(`index [${name}] has unknown state ID [${stateId}]`);
  const settings = readSettings(reader);
  const primaryTerms = reader.readVLongArray().map(Number);
  const mappingCount = reader.readCount("index mapping");
  if (mappingCount > 1) throw new Error(`index [${name}] has unsupported mapping count [${mappingCount}]`);
  let mapping: Record<string, unknown> = { dynamic: true, properties: {} };
  if (mappingCount === 1) {
    const mappingReference = reader.readString();
    const mappingMetadata = mappings.get(mappingReference);
    if (!mappingMetadata) throw new Error(`index [${name}] references missing mapping metadata [${mappingReference}]`);
    const source = mappingMetadata.source;
    const candidate = Object.keys(source).length === 1 && mappingMetadata.type in source
      ? source[mappingMetadata.type]
      : source;
    if (candidate === null || typeof candidate !== "object" || Array.isArray(candidate)) {
      throw new Error(`index [${name}] mapping metadata must contain an object`);
    }
    mapping = candidate as Record<string, unknown>;
  }

  const inferenceFieldCount = reader.readCount("inference field metadata");
  for (let index = 0; index < inferenceFieldCount; index += 1) {
    reader.readString(); // field name
    reader.readString(); // inference ID
    reader.readString(); // search inference ID
    reader.readStringArray(); // source fields
    readGenericMap(reader); // chunking settings
  }

  const aliasCount = reader.readCount("index alias");
  const aliases: Record<string, unknown> = {};
  for (let index = 0; index < aliasCount; index += 1) Object.assign(aliases, readAliasMetadata(reader));

  const uuid = settings["index.uuid"];
  if (typeof uuid !== "string" || uuid.length === 0) throw new Error(`index [${name}] has no UUID setting`);
  const creationDateValue = settings["index.creation_date"];
  const creationDate = typeof creationDateValue === "string" ? Number(creationDateValue) : Number.NaN;
  if (!Number.isSafeInteger(creationDate) || creationDate < 0) {
    throw new Error(`index [${name}] has an invalid creation date setting`);
  }
  return {
    name,
    uuid,
    state: stateId === 0 ? "open" : "closed",
    createdAt: new Date(creationDate).toISOString(),
    settings,
    mappings: mapping,
    aliases,
    primaryTerms: primaryTerms.map((value) => {
      const result = Number(value);
      if (!Number.isSafeInteger(result)) throw new RangeError(`index [${name}] primary term exceeds the safe integer range`);
      return result;
    }),
    mappingVersion,
    settingsVersion,
    aliasesVersion,
  };
}

function readDiscoveryNode(reader: StreamReader): RemoteTransportNode {
  const name = reader.readString();
  const id = reader.readString();
  const ephemeralId = reader.readString();
  const hostName = reader.readString();
  const hostAddress = reader.readString();

  const addressByteLength = reader.readByte();
  if (addressByteLength !== 4 && addressByteLength !== 16) {
    throw new Error(`invalid transport address byte length [${addressByteLength}]`);
  }
  const addressIpBytes = reader.readBytes(addressByteLength);
  const addressHost = reader.readString();
  const port = reader.readInt();
  if (port < 1 || port > 65_535) throw new Error(`invalid remote transport port [${port}]`);

  const attributes = readStringMap(reader);
  const roles: RemoteTransportNode["roles"] = [];
  const roleCount = reader.readCount("node role");
  for (let index = 0; index < roleCount; index += 1) {
    roles.push({ name: reader.readString(), abbreviation: reader.readString(), canContainData: reader.readBoolean() });
  }

  const versionId = reader.readVInt();
  const minimumIndexVersion = reader.readVInt();
  const minimumReadOnlyIndexVersion = reader.readVInt();
  const maximumIndexVersion = reader.readVInt();
  const externalId = reader.readString();

  const address = addressHost.includes(":") ? `[${addressHost}]:${port}` : `${addressHost}:${port}`;
  return {
    id,
    name,
    ephemeralId,
    hostName,
    hostAddress,
    address,
    addressHost,
    addressIpBytes,
    port,
    versionId,
    minimumIndexVersion,
    minimumReadOnlyIndexVersion,
    maximumIndexVersion,
    externalId,
    roles,
    attributes,
  };
}

export function decodeTransportHandshakeDetailsResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): { node: RemoteTransportNode; clusterName: string; releaseVersionId: number } {
  packet = decompressTransportPacket(packet);
  validateResponsePacket(packet, expectedRequestId, expectedTransportVersion, "transport handshake action");
  const reader = responseReader(packet, "transport handshake action response");
  const releaseVersionId = reader.readVInt();
  reader.readString(); // build hash
  const node = readDiscoveryNode(reader);
  const clusterName = reader.readString();
  reader.expectEnd("transport handshake action response");
  return { node, clusterName, releaseVersionId };
}

export function decodeRemoteClusterStateResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): RemoteClusterState {
  packet = decompressTransportPacket(packet);
  validateResponsePacket(packet, expectedRequestId, expectedTransportVersion, "cluster-state request");
  const reader = responseReader(packet, "cluster-state response");
  const clusterName = reader.readString();
  if (!reader.readBoolean()) throw new Error(`remote cluster [${clusterName}] returned no cluster state`);
  const stateClusterName = reader.readString();
  if (stateClusterName !== clusterName) throw new Error("cluster-state response contains inconsistent cluster names");
  reader.readLong(); // cluster-state version
  reader.readString(); // cluster-state UUID

  readMetadata(reader, packet.transportVersion);
  if (packet.transportVersion >= TRANSPORT_VERSION_9_0_0_MULTI_PROJECT) {
    skipEmptyMap(reader, "global routing table");
  } else {
    skipEmptyMap(reader, "routing table");
  }

  if (reader.readBoolean()) reader.readString(); // optional master-node ID
  reader.readVLong(); // node-left generation
  const nodeCount = reader.readCount("discovery node");
  const nodes: RemoteTransportNode[] = [];
  for (let index = 0; index < nodeCount; index += 1) nodes.push(readDiscoveryNode(reader));

  const compatibilityCount = reader.readCount("compatibility-version");
  for (let index = 0; index < compatibilityCount; index += 1) {
    reader.readString(); // node ID
    reader.readVInt(); // transport version
    const mappingCount = reader.readCount("system-index mapping version");
    for (let mappingIndex = 0; mappingIndex < mappingCount; mappingIndex += 1) {
      reader.readString();
      reader.readVInt();
      reader.readInt();
    }
  }

  const featureSetCount = reader.readCount("cluster feature set");
  for (let index = 0; index < featureSetCount; index += 1) skipStringCollection(reader, "cluster feature");
  const featureNodeCount = reader.readCount("cluster feature node");
  for (let index = 0; index < featureNodeCount; index += 1) {
    reader.readString();
    reader.readVInt();
  }

  skipEmptyClusterBlocks(reader, packet.transportVersion);
  const customCount = reader.readCount("cluster-state custom");
  if (customCount !== 0) throw new Error("cluster-state response included unrequested custom metadata");
  reader.readBoolean(); // wait-for-timed-out
  reader.expectEnd("cluster-state response");
  return { clusterName, nodes };
}

export function decodeRemoteIndexMetadataResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  expectedIndexName: string,
): RemoteIndexMetadata {
  packet = decompressTransportPacket(packet);
  validateResponsePacket(packet, expectedRequestId, expectedTransportVersion, "index metadata request");
  if (packet.transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`remote index metadata decoding requires Elasticsearch transport version [${TRANSPORT_VERSION_9_6_0}] or later`);
  }
  const reader = responseReader(packet, "index metadata response");
  const clusterName = reader.readString();
  if (!reader.readBoolean()) throw new Error(`remote cluster [${clusterName}] returned no cluster state`);
  if (reader.readString() !== clusterName) throw new Error("index metadata response contains inconsistent cluster names");
  reader.readLong(); // cluster-state version
  reader.readString(); // cluster-state UUID

  reader.readLong(); // metadata version
  reader.readString(); // cluster UUID
  reader.readBoolean(); // cluster UUID committed
  reader.readLong(); // coordination term
  skipStringCollection(reader, "last committed voting node");
  skipStringCollection(reader, "last accepted voting node");
  const exclusionCount = reader.readCount("voting configuration exclusion");
  for (let index = 0; index < exclusionCount; index += 1) {
    reader.readString();
    reader.readString();
  }
  skipEmptyMap(reader, "transient cluster setting");
  skipEmptyMap(reader, "persistent cluster setting");
  skipEmptyMap(reader, "consistent-setting hash");

  if (packet.transportVersion < TRANSPORT_VERSION_9_0_0_MULTI_PROJECT) {
    throw new Error("remote index metadata decoder does not support pre-9.0 cluster metadata");
  }
  skipEmptyCollection(reader, "cluster metadata custom");
  skipEmptyCollection(reader, "reserved state metadata");
  const projectCount = reader.readCount("project metadata");
  if (projectCount !== 1) throw new Error(`index metadata response contains [${projectCount}] projects; expected one`);
  const projectId = reader.readString(); // project-map key
  if (reader.readString() !== projectId) throw new Error("index metadata response contains inconsistent project IDs");
  const mappings = readMappingMetadataMap(reader);
  const indexCount = reader.readCount("index metadata");
  if (indexCount !== 1) {
    throw new Error(`index metadata response contains [${indexCount}] indices; expected one concrete index`);
  }
  const metadata = readIndexMetadata(reader, mappings);
  if (metadata.name !== expectedIndexName) {
    throw new Error(`remote cluster returned index metadata for [${metadata.name}], expected [${expectedIndexName}]`);
  }
  return metadata;
}

function validateResponsePacket(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  action: string,
): void {
  if (packet.requestId !== expectedRequestId) throw new Error(`unexpected ${action} response request ID [${packet.requestId}]`);
  if ((packet.status & TRANSPORT_RESPONSE_STATUS) === 0
    || (packet.status & TRANSPORT_ERROR_STATUS) !== 0
    || (packet.status & TRANSPORT_HANDSHAKE_STATUS) !== 0) {
    throw new Error(`unexpected ${action} response status [${packet.status}]`);
  }
  if (packet.transportVersion !== expectedTransportVersion) {
    throw new Error(`unexpected ${action} response version [${packet.transportVersion}]`);
  }
  if (packet.variableHeaderLength !== 2 || packet.message.length <= 2 || packet.message[0] !== 0 || packet.message[1] !== 0) {
    throw new Error(`invalid ${action} response headers`);
  }
}

export function decodeTransportActionResponsePacket(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): ElasticsearchTransportPacket {
  const decoded = decompressTransportPacket(packet);
  if (decoded.requestId !== expectedRequestId) {
    throw new Error(`unexpected transport response request ID [${decoded.requestId}]`);
  }
  if ((decoded.status & TRANSPORT_RESPONSE_STATUS) === 0 || (decoded.status & TRANSPORT_HANDSHAKE_STATUS) !== 0) {
    throw new Error(`unexpected transport response status [${decoded.status}]`);
  }
  if (decoded.transportVersion !== expectedTransportVersion) {
    throw new Error(`unexpected transport response version [${decoded.transportVersion}]`);
  }
  if (decoded.variableHeaderLength < 2 || decoded.variableHeaderLength > decoded.message.length) {
    throw new Error("invalid transport response variable header length");
  }
  return decoded;
}

function responseReader(packet: ElasticsearchTransportPacket, label: string): StreamReader {
  if (packet.variableHeaderLength < 2) throw new Error(`invalid ${label} variable header length`);
  return new StreamReader(packet.message, packet.variableHeaderLength);
}

function readMetadata(reader: StreamReader, transportVersion: number): void {
  reader.readLong(); // metadata version
  reader.readString(); // cluster UUID
  reader.readBoolean(); // cluster UUID committed
  reader.readLong(); // coordination term
  skipStringCollection(reader, "last committed voting node");
  skipStringCollection(reader, "last accepted voting node");
  const exclusionCount = reader.readCount("voting configuration exclusion");
  for (let index = 0; index < exclusionCount; index += 1) {
    reader.readString();
    reader.readString();
  }

  skipEmptyMap(reader, "transient cluster setting");
  skipEmptyMap(reader, "persistent cluster setting");
  skipEmptyMap(reader, "consistent-setting hash");

  if (transportVersion < TRANSPORT_VERSION_9_0_0_MULTI_PROJECT) {
    skipEmptyMap(reader, "mapping metadata");
    skipEmptyCollection(reader, "index metadata");
    skipEmptyCollection(reader, "index template");
    skipEmptyCollection(reader, "metadata custom");
    skipEmptyCollection(reader, "reserved state metadata");
    return;
  }

  skipEmptyCollection(reader, "cluster metadata custom");
  skipEmptyCollection(reader, "reserved state metadata");
  const projectCount = reader.readCount("project metadata");
  for (let index = 0; index < projectCount; index += 1) {
    const projectId = reader.readString(); // project-map key
    if (reader.readString() !== projectId) throw new Error("cluster metadata contains inconsistent project IDs");
    skipEmptyMap(reader, "project mapping metadata");
    skipEmptyCollection(reader, "project index metadata");
    skipEmptyCollection(reader, "project index template");
    skipEmptyCollection(reader, "project metadata custom");
    if (transportVersion < TRANSPORT_VERSION_9_2_0_PROJECT_RESERVED_STATE_MOVE_TO_REGISTRY) {
      skipEmptyCollection(reader, "project reserved state metadata");
    }
    if (transportVersion >= TRANSPORT_VERSION_9_0_3_PROJECT_METADATA_SETTINGS
      && transportVersion < TRANSPORT_VERSION_9_1_0_CLUSTER_STATE_PROJECTS_SETTINGS) {
      skipEmptyMap(reader, "project setting");
    }
  }
}

function skipEmptyClusterBlocks(reader: StreamReader, transportVersion: number): void {
  skipEmptyCollection(reader, "global cluster block");
  if (transportVersion >= TRANSPORT_VERSION_9_0_0_MULTI_PROJECT) {
    skipEmptyMap(reader, "project cluster block");
  } else {
    skipEmptyMap(reader, "index cluster block");
  }
}

function skipStringCollection(reader: StreamReader, label: string): void {
  const count = reader.readCount(label);
  for (let index = 0; index < count; index += 1) reader.readString();
}

function skipEmptyCollection(reader: StreamReader, label: string): void {
  const count = reader.readCount(label);
  if (count !== 0) throw new Error(`cluster-state response included unrequested ${label}`);
}

function skipEmptyMap(reader: StreamReader, label: string): void {
  const count = reader.readCount(label);
  if (count !== 0) throw new Error(`cluster-state response included unrequested ${label}`);
}

export function decompressTransportPacket(packet: ElasticsearchTransportPacket): ElasticsearchTransportPacket {
  if ((packet.status & TRANSPORT_COMPRESS_STATUS) === 0) return packet;
  const compressed = packet.message.subarray(packet.variableHeaderLength);
  let decompressed: Buffer;
  if (compressed.length >= 4 && compressed.subarray(0, 4).equals(Buffer.from([0x44, 0x46, 0x4c, 0]))) {
    decompressed = inflateRawSync(compressed.subarray(4), { maxOutputLength: MAX_DECOMPRESSED_MESSAGE_BYTES });
  } else if (compressed.length >= 4 && compressed.subarray(0, 4).equals(Buffer.from([0x4c, 0x5a, 0x34, 0]))) {
    decompressed = decompressLz4Blocks(compressed.subarray(4));
  } else {
    throw new Error("transport message is marked compressed but has an unknown compression header");
  }
  if (decompressed.length > MAX_DECOMPRESSED_MESSAGE_BYTES) {
    throw new RangeError(`decompressed transport message exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
  }
  return {
    ...packet,
    status: packet.status & ~TRANSPORT_COMPRESS_STATUS,
    message: Buffer.concat([packet.message.subarray(0, packet.variableHeaderLength), decompressed]),
  };
}

function decompressLz4Blocks(stream: Buffer): Buffer {
  const magic = Buffer.from("LZ4Block", "ascii");
  const blocks: Buffer[] = [];
  let totalLength = 0;
  let offset = 0;
  let terminated = false;

  while (offset < stream.length) {
    if (stream.length - offset < 17 || !stream.subarray(offset, offset + 8).equals(magic)) {
      throw new Error("invalid LZ4 transport block header");
    }
    const token = stream[offset + 8]!;
    const blockType = token & 0xf0;
    const compressionLevel = (token & 0x0f) + 10;
    const compressedLength = stream.readInt32LE(offset + 9);
    const decompressedLength = stream.readInt32LE(offset + 13);
    offset += 17; // includes the checksum field

    if (compressedLength < 0 || decompressedLength < 0 || compressedLength > 32 * 1024 * 1024
      || decompressedLength > 2 ** compressionLevel) {
      throw new RangeError("invalid LZ4 transport block length");
    }
    if (decompressedLength === 0 && compressedLength === 0) {
      terminated = true;
      break;
    }
    if (decompressedLength === 0 || compressedLength === 0 || stream.length - offset < compressedLength) {
      throw new Error("truncated LZ4 transport block");
    }
    const source = stream.subarray(offset, offset + compressedLength);
    offset += compressedLength;
    const block = blockType === 0x10
      ? source
      : blockType === 0x20
        ? decompressLz4Block(source, decompressedLength)
        : undefined;
    if (!block) throw new Error(`unsupported LZ4 transport block type [${blockType}]`);
    if (block.length !== decompressedLength) throw new Error("LZ4 transport block length did not match its header");
    totalLength += block.length;
    if (totalLength > MAX_DECOMPRESSED_MESSAGE_BYTES) {
      throw new RangeError(`decompressed transport message exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
    }
    blocks.push(block);
  }

  if (!terminated || offset !== stream.length) throw new Error("LZ4 transport stream is missing its terminator or has trailing data");
  return Buffer.concat(blocks, totalLength);
}

function decompressLz4Block(source: Buffer, expectedLength: number): Buffer {
  const output = Buffer.allocUnsafe(expectedLength);
  let inputOffset = 0;
  let outputOffset = 0;

  while (inputOffset < source.length) {
    const token = source[inputOffset++]!;
    let literalLength = token >>> 4;
    if (literalLength === 15) {
      let extension: number;
      do {
        if (inputOffset >= source.length) throw new Error("truncated LZ4 literal length");
        extension = source[inputOffset++]!;
        literalLength += extension;
      } while (extension === 255);
    }
    if (inputOffset + literalLength > source.length || outputOffset + literalLength > expectedLength) {
      throw new Error("invalid LZ4 literal run");
    }
    source.copy(output, outputOffset, inputOffset, inputOffset + literalLength);
    inputOffset += literalLength;
    outputOffset += literalLength;
    if (inputOffset === source.length) break;
    if (inputOffset + 2 > source.length) throw new Error("truncated LZ4 match offset");

    const matchOffset = source.readUInt16LE(inputOffset);
    inputOffset += 2;
    if (matchOffset === 0 || matchOffset > outputOffset) throw new Error("invalid LZ4 match offset");
    let matchLength = (token & 0x0f) + 4;
    if ((token & 0x0f) === 15) {
      let extension: number;
      do {
        if (inputOffset >= source.length) throw new Error("truncated LZ4 match length");
        extension = source[inputOffset++]!;
        matchLength += extension;
      } while (extension === 255);
    }
    if (outputOffset + matchLength > expectedLength) throw new Error("invalid LZ4 match run");
    for (let index = 0; index < matchLength; index += 1) {
      output[outputOffset + index] = output[outputOffset + index - matchOffset]!;
    }
    outputOffset += matchLength;
  }

  if (outputOffset !== expectedLength) throw new Error("LZ4 block did not produce its declared decompressed length");
  return output;
}
