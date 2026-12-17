import type { ElasticsearchTransportPacket } from "./transport-wire.js";
import { encodeTransportVInt } from "./transport-wire.js";
import {
  decodeTransportActionResponsePacket,
} from "./transport-cluster-state.js";

export const INDICES_STATS_ACTION = "indices:monitor/stats";

const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const TRANSPORT_RESPONSE_ERROR_STATUS = 0x02;
const MAX_COLLECTION_SIZE = 100_000;

export interface RemoteLeaderShardStats {
  shardId: number;
  historyUuid: string;
  maxSeqNo: number;
  localCheckpoint: number;
  globalCheckpoint: number;
  retentionLeases: RemoteRetentionLease[];
}

export interface RemoteRetentionLease {
  id: string;
  retainingSequenceNumber: number;
  timestamp: number;
  source: string;
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeVLong(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError("leader shard stats VLong must be a non-negative safe integer");
  return encodeBigVLong(BigInt(value));
}

function encodeZLong(value: number): Buffer {
  if (!Number.isSafeInteger(value)) throw new RangeError("leader shard stats ZLong must be a safe integer");
  const integer = BigInt(value);
  const encoded = (integer << 1n) ^ (integer >> 63n);
  if (encoded < 0n || encoded > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("leader shard stats ZLong exceeds the supported range");
  }
  return encodeBigVLong(encoded);
}

function encodeBigVLong(value: bigint): Buffer {
  let remaining = value;
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeLong(value: number): Buffer {
  if (!Number.isSafeInteger(value)) throw new RangeError("leader shard stats long must be a safe integer");
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(BigInt(value));
  return bytes;
}

function encodeOptionalString(value: string | undefined): Buffer {
  return value === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

export function decodeIndicesStatsIndexRequestPayload(payload: Buffer, transportVersion: number): string {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`leader shard stats require Elasticsearch transport version [${TRANSPORT_VERSION_9_6_0}] or later`);
  }
  const reader = new StatsReader(payload, 0);
  if (reader.readBoolean()) {
    reader.readString();
    reader.readLong();
  }
  const indexCount = reader.readVInt();
  if (indexCount !== 1) throw new Error("leader shard stats require exactly one index expression");
  const indexName = reader.readString();
  if (indexName.length === 0) throw new Error("leader shard stats require a non-empty index name");
  return indexName;
}

export interface LeaderShardStatsSnapshot {
  shardId: number;
  historyUuid: string;
  maxSeqNo: number;
  localCheckpoint: number;
  globalCheckpoint: number;
  primaryTerm: number;
  retentionLeaseVersion: number;
  retentionLeases: RemoteRetentionLease[];
}

export function encodeLeaderShardStatsResponsePayload(options: {
  indexName: string;
  indexUuid: string;
  nodeId: string;
  shards: LeaderShardStatsSnapshot[];
}): Buffer {
  if (options.indexName.length === 0 || options.indexUuid.length === 0 || options.nodeId.length === 0) {
    throw new TypeError("leader shard stats require index and node identities");
  }
  if (options.shards.length === 0) throw new RangeError("leader shard stats require at least one shard");
  const shardPayloads = options.shards.map((shard) => {
    if (!Number.isSafeInteger(shard.shardId) || shard.shardId < 0 || shard.historyUuid.length === 0) {
      throw new RangeError("leader shard stats contain an invalid shard identity");
    }
    const routing = Buffer.concat([
      encodeString(options.indexName),
      encodeString(options.indexUuid),
      encodeTransportVInt(shard.shardId),
      encodeOptionalString(options.nodeId),
      encodeOptionalString(undefined),
      Buffer.from([1, 3, 0]),
      encodeTransportVInt(0),
      Buffer.from([0]),
      encodeLong(0),
      Buffer.from([0]),
    ]);
    const commonStats = Buffer.alloc(21);
    const commitStats = Buffer.concat([
      Buffer.from([1]),
      encodeTransportVInt(1),
      encodeString("history_uuid"),
      encodeString(shard.historyUuid),
      encodeLong(1),
      Buffer.from([0]),
      Buffer.alloc(4),
      encodeTransportVInt(0),
    ]);
    const sequenceStats = Buffer.concat([
      Buffer.from([1]),
      encodeZLong(shard.maxSeqNo),
      encodeZLong(shard.localCheckpoint),
      encodeZLong(shard.globalCheckpoint),
    ]);
    const retentionLeases = Buffer.concat([
      Buffer.from([1]),
      encodeVLong(shard.primaryTerm),
      encodeVLong(shard.retentionLeaseVersion),
      encodeTransportVInt(shard.retentionLeases.length),
      ...shard.retentionLeases.flatMap((lease) => [
        encodeString(lease.id),
        encodeZLong(lease.retainingSequenceNumber),
        encodeVLong(lease.timestamp),
        encodeString(lease.source),
      ]),
    ]);
    return Buffer.concat([
      routing,
      commonStats,
      commitStats,
      encodeString(""),
      encodeOptionalString(undefined),
      Buffer.from([0]),
      sequenceStats,
      retentionLeases,
      Buffer.from([0]),
      encodeVLong(0),
    ]);
  });
  return Buffer.concat([
    encodeTransportVInt(options.shards.length),
    encodeTransportVInt(options.shards.length),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(shardPayloads.length),
    ...shardPayloads,
    encodeTransportVInt(0),
    encodeTransportVInt(0),
  ]);
}

function encodeIndexOptions(): Buffer {
  return Buffer.concat([
    encodeTransportVInt(3), // allow empty wildcard, forbid closed, allow selectors
    encodeTransportVInt(2),
    encodeTransportVInt(4),
    encodeTransportVInt(7),
    encodeTransportVInt(1), // expand wildcards to open indices
    encodeTransportVInt(0),
    Buffer.from([0]), // do not resolve a cross-project index expression
  ]);
}

export function encodeIndicesStatsRequestPayload(transportVersion: number, indexName: string): Buffer {
  if (transportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`leader shard stats require Elasticsearch transport version [${TRANSPORT_VERSION_9_6_0}] or later`);
  }
  if (indexName.length === 0) throw new TypeError("leader shard stats require a non-empty index name");

  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID
    encodeTransportVInt(1),
    encodeString(indexName),
    encodeIndexOptions(),
    Buffer.from([0]), // no request timeout
    Buffer.alloc(8), // no CommonStatsFlags enabled
    encodeTransportVInt(0), // no search groups
    encodeTransportVInt(0), // no fielddata fields
    encodeTransportVInt(0), // no completion fields
    Buffer.from([0, 0]), // no segment file sizes or unloaded segments
  ]);
}

class StatsReader {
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
    this.#ensure(length);
    const value = this.#buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readOptionalString(): string | undefined {
    return this.readBoolean() ? this.readString() : undefined;
  }

  readCount(label: string): number {
    const count = this.readVInt();
    if (count > MAX_COLLECTION_SIZE) throw new RangeError(`transport ${label} count exceeds [${MAX_COLLECTION_SIZE}]`);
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

interface ShardRoutingStats {
  indexName: string;
  indexUuid: string;
  shardId: number;
  primary: boolean;
  state: number;
}

function readRouting(reader: StatsReader): ShardRoutingStats {
  const indexName = reader.readString();
  const indexUuid = reader.readString();
  const shardId = reader.readVInt();
  reader.readOptionalString(); // current node ID
  reader.readOptionalString(); // relocating node ID
  const primary = reader.readBoolean();
  const state = reader.readByte();
  if (state < 1 || state > 4) throw new Error(`unknown shard routing state [${state}]`);

  if (state === 1 || state === 2) {
    const recoverySource = reader.readByte();
    if (recoverySource === 1) reader.readBoolean(); // forced stale-primary recovery
    else if (recoverySource !== 0 && recoverySource !== 2 && recoverySource !== 4) {
      throw new Error(`unsupported leader shard recovery source [${recoverySource}]`);
    }
  }
  if (state !== 3) reader.readVInt(); // recovery priority
  if (reader.readBoolean()) {
    throw new Error("leader shard stats include unassigned routing information that is unsupported");
  }
  reader.readVInt(); // relocation failure count
  if (reader.readBoolean()) {
    reader.readString(); // allocation ID
    reader.readOptionalString(); // relocation ID
  }
  if (state === 2 || state === 3 || state === 4) reader.readLong(); // expected shard size
  const role = reader.readByte();
  if (role < 0 || role > 2) throw new Error(`unknown shard role [${role}]`);
  return { indexName, indexUuid, shardId, primary, state };
}

function readStringMap(reader: StatsReader): Record<string, string> {
  const result: Record<string, string> = {};
  const count = reader.readCount("commit user-data");
  for (let index = 0; index < count; index += 1) result[reader.readString()] = reader.readString();
  return result;
}

function readCommonStats(reader: StatsReader): void {
  for (let index = 0; index < 21; index += 1) {
    if (reader.readBoolean()) throw new Error("leader returned common shard stats that were not requested");
  }
}

function readOptionalCommitStats(reader: StatsReader): Record<string, string> | undefined {
  if (!reader.readBoolean()) return undefined;
  const userData = readStringMap(reader);
  reader.readLong(); // generation
  reader.readOptionalString(); // commit ID
  reader.readInt(); // document count
  reader.readVInt(); // segment count
  return userData;
}

function readOptionalSeqNoStats(reader: StatsReader): [bigint, bigint, bigint] | undefined {
  if (!reader.readBoolean()) return undefined;
  return [reader.readZLong(), reader.readZLong(), reader.readZLong()];
}

function readOptionalRetentionLeaseStats(reader: StatsReader): RemoteRetentionLease[] {
  if (!reader.readBoolean()) return [];
  reader.readVLong(); // primary term
  reader.readVLong(); // version
  const leases = reader.readCount("retention lease");
  const result: RemoteRetentionLease[] = [];
  for (let index = 0; index < leases; index += 1) {
    result.push({
      id: reader.readString(),
      retainingSequenceNumber: toSafeNumber(reader.readZLong(), "retaining sequence number"),
      timestamp: toSafeNumber(reader.readVLong(), "retention lease timestamp"),
      source: reader.readString(),
    });
  }
  return result;
}

function readShardStats(reader: StatsReader): {
  routing: ShardRoutingStats;
  historyUuid?: string;
  seqNo?: [bigint, bigint, bigint];
  retentionLeases: RemoteRetentionLease[];
} {
  const routing = readRouting(reader);
  readCommonStats(reader);
  const userData = readOptionalCommitStats(reader);
  reader.readString(); // shard state path
  reader.readOptionalString(); // shard data path
  reader.readBoolean(); // custom shard data path
  const seqNo = readOptionalSeqNoStats(reader);
  const retentionLeases = readOptionalRetentionLeaseStats(reader);
  reader.readBoolean(); // search idle
  reader.readVLong(); // search idle time
  return {
    routing,
    ...(userData?.history_uuid ? { historyUuid: userData.history_uuid } : {}),
    ...(seqNo ? { seqNo } : {}),
    retentionLeases,
  };
}

function readIndexEnumMap(reader: StatsReader, label: string): void {
  const count = reader.readCount(label);
  for (let index = 0; index < count; index += 1) {
    reader.readString();
    reader.readByte();
  }
}

function toSafeNumber(value: bigint, label: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new RangeError(`leader ${label} exceeds JavaScript's safe integer range`);
  return number;
}

export function decodeLeaderShardStatsResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  indexName: string,
  indexUuid: string,
  expectedShardCount: number,
): RemoteLeaderShardStats[] {
  if (expectedTransportVersion < TRANSPORT_VERSION_9_6_0) {
    throw new Error(`leader shard stats require Elasticsearch transport version [${TRANSPORT_VERSION_9_6_0}] or later`);
  }
  if (!Number.isSafeInteger(expectedShardCount) || expectedShardCount < 1 || expectedShardCount > 1024) {
    throw new RangeError("leader shard stats require a primary shard count between [1] and [1024]");
  }
  const response = decodeTransportActionResponsePacket(packet, expectedRequestId, expectedTransportVersion);
  if ((response.status & TRANSPORT_RESPONSE_ERROR_STATUS) !== 0) {
    throw new Error(`leader action [${INDICES_STATS_ACTION}] returned a transport error`);
  }

  const reader = new StatsReader(response.message, response.variableHeaderLength);
  const totalShards = reader.readVInt();
  const successfulShards = reader.readVInt();
  const failedShards = reader.readVInt();
  const failureCount = reader.readCount("shard failure");
  if (failedShards !== 0 || failureCount !== 0) {
    throw new Error(`leader stats action failed on [${failedShards}] shard(s)`);
  }
  if (successfulShards === 0 || totalShards === 0) throw new Error("leader stats action returned no shard statistics");

  const statsCount = reader.readCount("shard stats");
  const primaryStats = new Map<number, RemoteLeaderShardStats>();
  for (let index = 0; index < statsCount; index += 1) {
    const stats = readShardStats(reader);
    const routing = stats.routing;
    if (routing.indexName !== indexName || routing.indexUuid !== indexUuid || !routing.primary) continue;
    if (routing.state !== 3 && routing.state !== 4) continue;
    if (!stats.historyUuid || !stats.seqNo) {
      throw new Error(`leader primary shard [${routing.shardId}] is missing history or sequence-number stats`);
    }
    const candidate: RemoteLeaderShardStats = {
      shardId: routing.shardId,
      historyUuid: stats.historyUuid,
      maxSeqNo: toSafeNumber(stats.seqNo[0], "maximum sequence number"),
      localCheckpoint: toSafeNumber(stats.seqNo[1], "local checkpoint"),
      globalCheckpoint: toSafeNumber(stats.seqNo[2], "global checkpoint"),
      retentionLeases: stats.retentionLeases,
    };
    const existing = primaryStats.get(candidate.shardId);
    if (existing && existing.historyUuid !== candidate.historyUuid) {
      throw new Error(`leader returned inconsistent histories for primary shard [${candidate.shardId}]`);
    }
    primaryStats.set(candidate.shardId, existing ?? candidate);
  }

  readIndexEnumMap(reader, "index health");
  readIndexEnumMap(reader, "index state");
  reader.expectEnd("leader stats response");

  if (primaryStats.size !== expectedShardCount) {
    throw new Error(`leader returned [${primaryStats.size}] active primary shards; expected [${expectedShardCount}]`);
  }
  return Array.from({ length: expectedShardCount }, (_, shardId) => {
    const stats = primaryStats.get(shardId);
    if (!stats) throw new Error(`leader primary shard [${shardId}] is unavailable`);
    return stats;
  });
}

