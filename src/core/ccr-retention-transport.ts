import type { ElasticsearchTransportPacket } from "./transport-wire.js";
import { decodeTransportActionResponsePacket } from "./transport-cluster-state.js";
import { encodeTransportVInt } from "./transport-wire.js";

export const CCR_RETENTION_LEASE_ADD_ACTION = "indices:admin/seq_no/add_retention_lease";
export const CCR_RETENTION_LEASE_RENEW_ACTION = "indices:admin/seq_no/renew_retention_lease";
export const CCR_RETENTION_LEASE_REMOVE_ACTION = "indices:admin/seq_no/remove_retention_lease";

const TRANSPORT_RESPONSE_ERROR_STATUS = 0x02;
const UTF8 = new TextDecoder("utf-8", { fatal: true });

export interface CcrRetentionLeaseShard {
  indexName: string;
  indexUuid: string;
  shardId: number;
}

function assertText(value: string, label: string): void {
  if (value.length === 0) throw new TypeError(`CCR retention lease [${label}] must not be empty`);
}

function assertShard(shard: CcrRetentionLeaseShard): void {
  assertText(shard.indexName, "index name");
  assertText(shard.indexUuid, "index UUID");
  if (!Number.isSafeInteger(shard.shardId) || shard.shardId < 0) {
    throw new RangeError("CCR retention lease [shard ID] must be a non-negative safe integer");
  }
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("CCR retention lease [VLong] is outside Elasticsearch's signed 64-bit range");
  let remaining = value;
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeZLong(value: number): Buffer {
  if (!Number.isSafeInteger(value)) throw new RangeError("CCR retention lease [ZLong] must be a safe integer");
  const integer = BigInt(value);
  const encoded = (integer << 1n) ^ (integer >> 63n);
  if (encoded < 0n || encoded > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("CCR retention lease [ZLong] exceeds Elasticsearch's signed 64-bit range");
  }
  return encodeVLong(encoded);
}

function encodeRequestPrefix(shard: CcrRetentionLeaseShard): Buffer {
  assertShard(shard);
  return Buffer.concat([
    Buffer.from([0]), // empty parent task ID
    Buffer.from([0]), // no internal shard ID on SingleShardRequest
    Buffer.from([1]), // index is present
    encodeString(shard.indexName),
    encodeString(shard.indexName),
    encodeString(shard.indexUuid),
    encodeTransportVInt(shard.shardId),
  ]);
}

export function ccrRetentionLeaseId(options: {
  localClusterName: string;
  followerIndex: string;
  followerIndexUuid: string;
  remoteClusterAlias: string;
  leaderIndex: string;
  leaderIndexUuid: string;
}): string {
  for (const [label, value] of Object.entries(options)) assertText(value, label);
  return `${options.localClusterName}/${options.followerIndex}/${options.followerIndexUuid}-following-${options.remoteClusterAlias}/${options.leaderIndex}/${options.leaderIndexUuid}`;
}

export function encodeCcrRetentionLeaseAddRequest(
  shard: CcrRetentionLeaseShard,
  id: string,
  retainingSequenceNumber: number,
): Buffer {
  assertText(id, "ID");
  if (!Number.isSafeInteger(retainingSequenceNumber) || retainingSequenceNumber < -1) {
    throw new RangeError("CCR retention lease [retaining sequence number] must be -1 or a non-negative safe integer");
  }
  return Buffer.concat([
    encodeRequestPrefix(shard),
    encodeString(id),
    encodeZLong(retainingSequenceNumber),
    encodeString("ccr"),
  ]);
}

export function encodeCcrRetentionLeaseRenewRequest(
  shard: CcrRetentionLeaseShard,
  id: string,
  retainingSequenceNumber: number,
): Buffer {
  return encodeCcrRetentionLeaseAddRequest(shard, id, retainingSequenceNumber);
}

export function encodeCcrRetentionLeaseRemoveRequest(shard: CcrRetentionLeaseShard, id: string): Buffer {
  assertText(id, "ID");
  return Buffer.concat([encodeRequestPrefix(shard), encodeString(id)]);
}

export function decodeCcrRetentionLeaseActionResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
  action: string,
): void {
  const response = decodeTransportActionResponsePacket(packet, expectedRequestId, expectedTransportVersion);
  if ((response.status & TRANSPORT_RESPONSE_ERROR_STATUS) !== 0) {
    throw new Error(`leader retention lease action [${action}] failed: ${decodeTransportErrorMessage(response)}`);
  }
  if (response.message.length !== response.variableHeaderLength) {
    throw new Error(`leader retention lease action [${action}] returned an unexpected response body`);
  }
}

function decodeTransportErrorMessage(packet: ElasticsearchTransportPacket): string {
  try {
    const message = UTF8.decode(packet.message.subarray(packet.variableHeaderLength));
    return message.length > 0 ? message.slice(0, 512) : "transport error";
  } catch {
    return "transport error";
  }
}
