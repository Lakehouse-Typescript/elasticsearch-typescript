import { isStoredRankVectorValuesMap } from "../rank-vector-storage.js";
import { isJsonNumberTokens } from "../json-number-tokens.js";
import type { StoredDocument } from "../types.js";

export interface LocalShardCopy {
  index: string;
  shardId: number;
}

export interface ShardRecoveryDescriptor {
  recoveryId: string;
  index: string;
  indexUuid: string;
  shardId: number;
  nextSequenceNumber: number;
  primaryTerm: number;
  eventLogPosition: number;
  eventLogHash: string;
  documentCount: number;
  totalBytes: number;
  sourceNodeId: string;
  targetNodeId: string;
  type: "PEER" | "LOCAL_SHARDS";
}

export interface ShardRecoveryPage {
  offset: number;
  nextOffset: number;
  done: boolean;
  byteLength: number;
  chunkBase64: string;
}

export interface IncomingShardRecoveryData {
  chunks: Buffer[];
  receivedBytes: number;
}

export interface ShardRecoverySession<T> {
  descriptor: ShardRecoveryDescriptor;
  value: T;
  expiresAt: number;
}

export function isRecoveryStoredDocument(value: unknown, shardId: number): value is StoredDocument {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const document = value as Partial<StoredDocument>;
  return typeof document.id === "string"
    && document.shardId === shardId
    && document.source !== null
    && typeof document.source === "object"
    && !Array.isArray(document.source)
    && Number.isSafeInteger(document.version)
    && (document.version ?? -1) >= 0
    && Number.isSafeInteger(document.seqNo)
    && (document.seqNo ?? -1) >= 0
    && Number.isSafeInteger(document.primaryTerm)
    && (document.primaryTerm ?? 0) > 0
    && typeof document.indexedAt === "string"
    && (document.sourceNumberTokens === undefined || isJsonNumberTokens(document.sourceNumberTokens))
    && (document.rankVectorValues === undefined || isStoredRankVectorValuesMap(document.rankVectorValues))
    && (document.routing === undefined || typeof document.routing === "string");
}
