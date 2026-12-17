import type { RemoteTransportNode } from "./transport-cluster-state.js";
import {
  decodeTransportActionResponsePacket,
  encodeRemoteTransportNode,
} from "./transport-cluster-state.js";
import { encodeTransportVInt, type ElasticsearchTransportPacket } from "./transport-wire.js";

export const CCR_RESTORE_SESSION_ACTION = "internal:admin/ccr/restore/session/put";
export const CCR_RESTORE_FILE_CHUNK_ACTION = "internal:admin/ccr/restore/file_chunk/get";
export const CCR_CLEAR_RESTORE_SESSION_ACTION = "internal:admin/ccr/restore/session/clear";

const MAX_COLLECTION_SIZE = 100_000;
const MAX_CHUNK_BYTES = 64 * 1024 * 1024;
const TRANSPORT_RESPONSE_ERROR_STATUS = 0x02;

export interface CcrShardId {
  indexName: string;
  indexUuid: string;
  shardId: number;
}

export interface CcrRestoreFileMetadata {
  name: string;
  length: number;
  checksum: string;
  writtenBy: string;
  hash: Buffer;
  writerUuid: Buffer;
}

export interface CcrRestoreSessionMetadata {
  sessionUuid: string;
  node: RemoteTransportNode;
  files: CcrRestoreFileMetadata[];
  commitUserData: Record<string, string>;
  numDocs: number;
  mappingVersion: number;
}

export interface CcrRestoreFileChunk {
  offset: number;
  bytes: Buffer;
}

export interface CcrRestoreSessionRequest {
  sessionUuid: string;
  shard: CcrShardId;
}

export interface CcrRestoreFileChunkRequest extends CcrRestoreSessionRequest {
  fileName: string;
  size: number;
}

function assertText(value: string, label: string): void {
  if (value.length === 0) throw new TypeError(`CCR restore [${label}] must not be empty`);
}

function assertShardId(shard: CcrShardId): void {
  assertText(shard.indexName, "index name");
  assertText(shard.indexUuid, "index UUID");
  if (!Number.isSafeInteger(shard.shardId) || shard.shardId < 0) {
    throw new RangeError("CCR restore [shard ID] must be a non-negative safe integer");
  }
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeShardId(shard: CcrShardId): Buffer {
  return Buffer.concat([encodeString(shard.indexName), encodeString(shard.indexUuid), encodeTransportVInt(shard.shardId)]);
}

export function encodeCcrRestoreSessionRequest(sessionUuid: string, shard: CcrShardId): Buffer {
  assertText(sessionUuid, "session UUID");
  assertShardId(shard);
  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID
    Buffer.from([0]), // no internal shard ID
    Buffer.from([1]), // concrete index is present
    encodeString(shard.indexName),
    encodeString(sessionUuid),
    encodeShardId(shard),
  ]);
}

export function encodeCcrRestoreFileChunkRequest(
  sessionUuid: string,
  fileName: string,
  size: number,
  shard: CcrShardId,
): Buffer {
  assertText(sessionUuid, "session UUID");
  assertText(fileName, "file name");
  assertShardId(shard);
  if (!Number.isSafeInteger(size) || size < 1 || size > MAX_CHUNK_BYTES) {
    throw new RangeError(`CCR restore [chunk size] must be between [1] and [${MAX_CHUNK_BYTES}] bytes`);
  }
  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID
    encodeString(sessionUuid),
    encodeString(fileName),
    encodeTransportVInt(size),
    encodeShardId(shard),
  ]);
}

export function encodeCcrClearRestoreSessionRequest(sessionUuid: string, shard: CcrShardId): Buffer {
  assertText(sessionUuid, "session UUID");
  assertShardId(shard);
  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID
    encodeString(sessionUuid),
    encodeShardId(shard),
  ]);
}

function skipParentTask(reader: RestoreReader): void {
  if (reader.readString().length > 0) {
    reader.readString();
    reader.readLong();
  }
}

function readShardId(reader: RestoreReader): CcrShardId {
  const shard = {
    indexName: reader.readString(),
    indexUuid: reader.readString(),
    shardId: reader.readVInt(),
  };
  assertShardId(shard);
  return shard;
}

export function decodeCcrRestoreSessionRequest(payload: Buffer): CcrRestoreSessionRequest {
  const reader = new RestoreReader(payload, 0);
  skipParentTask(reader);
  if (reader.readBoolean()) throw new Error("CCR restore session request must not contain an internal shard ID");
  if (!reader.readBoolean()) throw new Error("CCR restore session request is missing its index");
  const requestedIndex = reader.readString();
  const sessionUuid = reader.readString();
  const shard = readShardId(reader);
  if (requestedIndex !== shard.indexName) throw new Error("CCR restore session request index names do not match");
  assertText(sessionUuid, "session UUID");
  reader.expectEnd("CCR restore session request");
  return { sessionUuid, shard };
}

export function decodeCcrRestoreFileChunkRequest(payload: Buffer): CcrRestoreFileChunkRequest {
  const reader = new RestoreReader(payload, 0);
  skipParentTask(reader);
  const sessionUuid = reader.readString();
  const fileName = reader.readString();
  const size = reader.readVInt();
  const shard = readShardId(reader);
  assertText(sessionUuid, "session UUID");
  assertText(fileName, "file name");
  if (size < 1 || size > MAX_CHUNK_BYTES) {
    throw new RangeError(`CCR restore [chunk size] must be between [1] and [${MAX_CHUNK_BYTES}] bytes`);
  }
  reader.expectEnd("CCR restore file chunk request");
  return { sessionUuid, fileName, size, shard };
}

export function decodeCcrClearRestoreSessionRequest(payload: Buffer): CcrRestoreSessionRequest {
  const reader = new RestoreReader(payload, 0);
  skipParentTask(reader);
  const sessionUuid = reader.readString();
  const shard = readShardId(reader);
  assertText(sessionUuid, "session UUID");
  reader.expectEnd("CCR restore session clear request");
  return { sessionUuid, shard };
}

class RestoreReader {
  readonly #buffer: Buffer;
  #offset: number;

  constructor(buffer: Buffer, offset: number) {
    this.#buffer = buffer;
    this.#offset = offset;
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
    return this.readBytes(this.readCount("string byte")).toString("utf8");
  }

  readBytesRef(): Buffer {
    return this.readBytes(this.readCount("byte reference byte"));
  }

  readBytesReference(): Buffer {
    return this.readBytes(this.readCount("bytes reference byte", MAX_CHUNK_BYTES));
  }

  readBytes(length: number): Buffer {
    this.#ensure(length);
    const bytes = this.#buffer.subarray(this.#offset, this.#offset + length);
    this.#offset += length;
    return bytes;
  }

  readCount(label: string, maximum = MAX_COLLECTION_SIZE): number {
    const count = this.readVInt();
    if (count > maximum) throw new RangeError(`transport ${label} count exceeds [${maximum}]`);
    return count;
  }

  expectEnd(label: string): void {
    if (this.#buffer.length !== this.#offset) {
      throw new Error(`${label} contains [${this.#buffer.length - this.#offset}] trailing bytes`);
    }
  }

  #ensure(length: number): void {
    if (!Number.isInteger(length) || length < 0 || this.#buffer.length - this.#offset < length) {
      throw new RangeError("incomplete Elasticsearch transport message");
    }
  }
}

function readStringMap(reader: RestoreReader, label: string): Record<string, string> {
  const result: Record<string, string> = {};
  const count = reader.readCount(label);
  for (let index = 0; index < count; index += 1) result[reader.readString()] = reader.readString();
  return result;
}

function readRemoteNode(reader: RestoreReader): RemoteTransportNode {
  const name = reader.readString();
  const id = reader.readString();
  const ephemeralId = reader.readString();
  const hostName = reader.readString();
  const hostAddress = reader.readString();
  const addressLength = reader.readByte();
  if (addressLength !== 4 && addressLength !== 16) throw new Error(`invalid transport address byte length [${addressLength}]`);
  const addressIpBytes = reader.readBytes(addressLength);
  const addressHost = reader.readString();
  const port = reader.readInt();
  if (port < 1 || port > 65_535) throw new Error(`invalid remote transport port [${port}]`);
  const attributes = readStringMap(reader, "node attribute");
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
  return {
    id,
    name,
    ephemeralId,
    hostName,
    hostAddress,
    address: addressHost.includes(":") ? `[${addressHost}]:${port}` : `${addressHost}:${port}`,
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

function safeNumber(value: bigint, label: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new RangeError(`CCR restore ${label} exceeds JavaScript's safe integer range`);
  return number;
}

function encodeVLong(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError("CCR restore VLong must be a non-negative safe integer");
  }
  let remaining = BigInt(value);
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeLong(value: number): Buffer {
  if (!Number.isSafeInteger(value)) throw new RangeError("CCR restore long must be a safe integer");
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(BigInt(value));
  return bytes;
}

function encodeBytesRef(value: Buffer): Buffer {
  return Buffer.concat([encodeTransportVInt(value.length), value]);
}

function encodeStringMap(values: Record<string, string>): Buffer {
  const entries = Object.entries(values).sort(([left], [right]) => left.localeCompare(right));
  return Buffer.concat([
    encodeTransportVInt(entries.length),
    ...entries.flatMap(([key, value]) => [encodeString(key), encodeString(value)]),
  ]);
}

export function encodeCcrRestoreSessionResponsePayload(session: CcrRestoreSessionMetadata): Buffer {
  if (!session.node) throw new TypeError("CCR restore response requires a source node");
  if (!Number.isSafeInteger(session.numDocs) || session.numDocs < 0) {
    throw new RangeError("CCR restore response document count must be a non-negative safe integer");
  }
  if (!Number.isSafeInteger(session.mappingVersion) || session.mappingVersion < 0) {
    throw new RangeError("CCR restore response mapping version must be a non-negative safe integer");
  }
  const files = [...session.files].sort((left, right) => left.name.localeCompare(right.name));
  const fileNames = new Set<string>();
  const encodedFiles = files.map((file) => {
    assertText(file.name, "file name");
    if (fileNames.has(file.name)) throw new Error(`CCR restore response contains duplicate file [${file.name}]`);
    fileNames.add(file.name);
    if (!Number.isSafeInteger(file.length) || file.length < 0) {
      throw new RangeError(`CCR restore file [${file.name}] length must be a non-negative safe integer`);
    }
    return Buffer.concat([
      encodeString(file.name),
      encodeVLong(file.length),
      encodeString(file.checksum),
      encodeString(file.writtenBy),
      encodeBytesRef(file.hash),
      encodeBytesRef(file.writerUuid),
    ]);
  });
  return Buffer.concat([
    encodeRemoteTransportNode(session.node),
    encodeTransportVInt(files.length),
    ...encodedFiles,
    encodeStringMap(session.commitUserData),
    encodeLong(session.numDocs),
    encodeVLong(session.mappingVersion),
  ]);
}

export function encodeCcrRestoreFileChunkResponsePayload(chunk: CcrRestoreFileChunk): Buffer {
  if (!Number.isSafeInteger(chunk.offset) || chunk.offset < 0) {
    throw new RangeError("CCR restore file chunk offset must be a non-negative safe integer");
  }
  if (!Buffer.isBuffer(chunk.bytes) || chunk.bytes.length > MAX_CHUNK_BYTES) {
    throw new RangeError(`CCR restore file chunk must not exceed [${MAX_CHUNK_BYTES}] bytes`);
  }
  return Buffer.concat([encodeVLong(chunk.offset), encodeBytesRef(chunk.bytes)]);
}

function readSessionFileMetadata(reader: RestoreReader): CcrRestoreFileMetadata {
  const name = reader.readString();
  const length = safeNumber(reader.readVLong(), `file [${name}] length`);
  const checksum = reader.readString();
  const writtenBy = reader.readString();
  const hash = reader.readBytesRef();
  const writerUuid = reader.readBytesRef();
  return { name, length, checksum, writtenBy, hash, writerUuid };
}

function actionResponseReader(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  action: string,
): RestoreReader {
  const response = decodeTransportActionResponsePacket(packet, expectedRequestId, expectedTransportVersion);
  if ((response.status & TRANSPORT_RESPONSE_ERROR_STATUS) !== 0) {
    throw new Error(`leader action [${action}] returned a transport error`);
  }
  return new RestoreReader(response.message, response.variableHeaderLength);
}

export function decodeCcrRestoreSessionResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  sessionUuid: string,
): CcrRestoreSessionMetadata {
  assertText(sessionUuid, "session UUID");
  const reader = actionResponseReader(packet, expectedRequestId, expectedTransportVersion, CCR_RESTORE_SESSION_ACTION);
  const node = readRemoteNode(reader);
  const fileCount = reader.readCount("restore file");
  const files = Array.from({ length: fileCount }, () => readSessionFileMetadata(reader));
  const commitUserData = readStringMap(reader, "commit user-data");
  const numDocs = safeNumber(reader.readLong(), "document count");
  const mappingVersion = safeNumber(reader.readVLong(), "mapping version");
  if (numDocs < 0 || mappingVersion < 0) throw new Error("leader returned negative CCR restore metadata");
  reader.expectEnd("CCR restore session response");
  return { sessionUuid, node, files, commitUserData, numDocs, mappingVersion };
}

export function decodeCcrRestoreFileChunkResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  requestedBytes: number,
): CcrRestoreFileChunk {
  const reader = actionResponseReader(packet, expectedRequestId, expectedTransportVersion, CCR_RESTORE_FILE_CHUNK_ACTION);
  const offset = safeNumber(reader.readVLong(), "file chunk offset");
  const bytes = reader.readBytesReference();
  if (bytes.length > requestedBytes) throw new Error("leader returned a CCR restore chunk larger than requested");
  reader.expectEnd("CCR restore file chunk response");
  return { offset, bytes };
}

export function decodeCcrClearRestoreSessionResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): void {
  const reader = actionResponseReader(packet, expectedRequestId, expectedTransportVersion, CCR_CLEAR_RESTORE_SESSION_ACTION);
  reader.expectEnd("CCR restore session clear response");
}
