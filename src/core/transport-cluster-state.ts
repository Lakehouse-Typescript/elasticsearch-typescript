import { inflateRawSync } from "node:zlib";
import type { ElasticsearchTransportPacket } from "./transport-wire.js";
import { encodeTransportActionRequest, encodeTransportVInt } from "./transport-wire.js";

const TRANSPORT_RESPONSE_STATUS = 0x01;
const TRANSPORT_ERROR_STATUS = 0x02;
const TRANSPORT_COMPRESS_STATUS = 0x04;
const TRANSPORT_HANDSHAKE_STATUS = 0x08;
const MAX_DECOMPRESSED_MESSAGE_BYTES = 64 * 1024 * 1024;
const CLUSTER_STATE_ACTION = "cluster:monitor/state";
const TRANSPORT_VERSION_9_0_0_MULTI_PROJECT = 9_018_000;
const TRANSPORT_VERSION_9_0_3_PROJECT_METADATA_SETTINGS = 9_066_000;
const TRANSPORT_VERSION_9_1_0_CLUSTER_STATE_PROJECTS_SETTINGS = 9_108_000;
const TRANSPORT_VERSION_9_2_0_PROJECT_RESERVED_STATE_MOVE_TO_REGISTRY = 9_147_000;
const TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE = 9_192_000;

export interface RemoteTransportNode {
  id: string;
  name: string;
  hostName: string;
  hostAddress: string;
  address: string;
  versionId: number;
  roles: Array<{ name: string; canContainData: boolean }>;
  attributes: Record<string, string>;
}

export interface RemoteClusterState {
  clusterName: string;
  nodes: RemoteTransportNode[];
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

export function encodeRemoteClusterStateRequest(options: {
  requestId: bigint;
  transportVersion: number;
}): Buffer {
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
      0, // local
      0, // routing table
      1, // nodes
      0, // metadata
      0, // blocks
      0, // customs
    ]),
    encodeTransportVInt(0), // no index expressions
    indicesOptions,
    encodeTimeValue(1, 4), // one minute wait-for-node timeout
    Buffer.from([0]), // no metadata-version wait
  ]);
  return encodeTransportActionRequest({
    requestId: options.requestId,
    transportVersion: options.transportVersion,
    action: CLUSTER_STATE_ACTION,
    payload: requestBody,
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

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete transport string");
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
}

function readStringMap(reader: StreamReader): Record<string, string> {
  const result: Record<string, string> = {};
  const size = reader.readCount("string map");
  for (let index = 0; index < size; index += 1) result[reader.readString()] = reader.readString();
  return result;
}

function readDiscoveryNode(reader: StreamReader): RemoteTransportNode {
  const name = reader.readString();
  const id = reader.readString();
  reader.readString(); // ephemeral ID
  const hostName = reader.readString();
  const hostAddress = reader.readString();

  const addressByteLength = reader.readByte();
  if (addressByteLength !== 4 && addressByteLength !== 16) {
    throw new Error(`invalid transport address byte length [${addressByteLength}]`);
  }
  reader.readBytes(addressByteLength);
  const addressHost = reader.readString();
  const port = reader.readInt();
  if (port < 1 || port > 65_535) throw new Error(`invalid remote transport port [${port}]`);

  const attributes = readStringMap(reader);
  const roles: RemoteTransportNode["roles"] = [];
  const roleCount = reader.readCount("node role");
  for (let index = 0; index < roleCount; index += 1) {
    roles.push({ name: reader.readString(), canContainData: (reader.readString(), reader.readBoolean()) });
  }

  const versionId = reader.readVInt();
  reader.readVInt(); // minimum index version
  reader.readVInt(); // minimum read-only index version
  reader.readVInt(); // maximum index version
  reader.readString(); // external ID

  const address = addressHost.includes(":") ? `[${addressHost}]:${port}` : `${addressHost}:${port}`;
  return { id, name, hostName, hostAddress, address, versionId, roles, attributes };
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
    reader.readString(); // project ID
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
