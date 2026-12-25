import { createHash, randomUUID } from "node:crypto";
import { statfsSync } from "node:fs";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { arch as osArch, availableParallelism, loadavg, release, totalmem, type as osType } from "node:os";
import { dirname, join } from "node:path";
import { createServer as createNetServer, connect as netConnect, type Server as NetServer, type Socket } from "node:net";
import { createServer as createTlsServer, connect as tlsConnect, type Server as TlsServer, type TLSSocket } from "node:tls";
import { getHeapStatistics } from "node:v8";
import { StringDecoder } from "node:string_decoder";
import { ApiError } from "./errors.js";
import { AsyncMutex } from "./mutex.js";
import {
  clusterFaultDetectionFailureWindow,
  DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS,
  type ClusterFaultDetectionSettings,
} from "./cluster-fault-detection.js";
import {
  handleElasticsearchTransportConnection,
  type InboundTransportActionHandler,
  type InboundTransportIndexMetadata,
} from "./inbound-transport.js";
import { EventLogCheckpointDecoder, EMPTY_EVENT_LOG_HASH, type EventLogCheckpoint, type EventLogEntry } from "./storage.js";
import type { ShardAllocationAssignment, ShardPrimaryTermUpdate, StoreEvent } from "./types.js";

const REQUEST_TIMEOUT_MS = 1_500;
const MAX_MESSAGE_BYTES = 128 * 1024 * 1024;
const MAX_EVENT_LOG_BATCH_ENTRIES = 128;
const MAX_EVENT_LOG_BATCH_BYTES = 4 * 1024 * 1024;
const NODE_METRICS_CACHE_MS = 1_000;
const SOCKET_TIMEOUT_MS = 30_000;

export interface ClusterNodeInfo {
  id: string;
  name: string;
  host: string;
  ip: string;
  port: number;
  transportAddress: string;
  httpHost: string;
  httpPort: number;
  httpAddress: string;
  httpTls?: boolean;
  httpCa?: string;
  logPosition: number;
  logHash: string;
  lastLogPosition: number;
  lastLogHash: string;
  inferenceEncryptionKeyId?: string;
  roles: string[];
  attributes?: Record<string, string>;
  metrics?: ClusterNodeMetrics;
}

export interface VotingConfigExclusion {
  node_id: string;
  node_name: string;
}

export interface ReplicationLogAdapter {
  position(): number;
  hash(): string;
  committedPosition(): number;
  committedHash(): string;
  read(sequence: number): EventLogEntry | undefined;
  checkpointPosition(): number;
  readCheckpointChunk(position: number, offset: number, length: number): Promise<{ bytes: Buffer; total: number; hash: string } | undefined>;
  installCheckpoint(checkpoint: EventLogCheckpoint): Promise<void>;
  prepare(entry: EventLogEntry): Promise<void>;
  prepareBatch?(entries: EventLogEntry[]): Promise<void>;
  appendProposed(event: StoreEvent, expectedPosition: number, expectedHash: string): Promise<number>;
  commit(position: number): Promise<void>;
  abort(position: number): Promise<void>;
}

export interface DataReplicationRequirement {
  primaryAssigned: boolean;
  primaryNodeId?: string;
  nodeIds: string[];
}

export interface InferenceEncryptionKeyProvider {
  getState(): { key: Buffer; generationId?: string };
  hasPendingRotation(): boolean;
  stage(generationId: string, key: Buffer): Promise<void>;
  abort(generationId: string): Promise<void>;
  install(generationId: string | undefined, key: Buffer): Promise<void>;
}

export interface ClusterNodeMetrics {
  heapPercent: number;
  ramPercent: number;
  cpuPercent: number;
  loadAverage: [number, number, number];
  heapUsedBytes: number;
  heapCommittedBytes: number;
  heapMaxBytes: number;
  residentBytes: number;
  memoryTotalBytes: number;
  memoryFreeBytes: number;
  cpuTotalMillis: number;
  uptimeMillis: number;
  availableProcessors: number;
  runtimeVersion: string;
  v8Version: string;
  osType: string;
  osRelease: string;
  cpuArchitecture: string;
  dataPath: string;
  fsTotalBytes: number;
  fsFreeBytes: number;
  fsAvailableBytes: number;
}

export interface ClusterMembershipOptions {
  dataPath: string;
  clusterName: string;
  nodeName?: string;
  nodeRoles?: string[];
  transportHost?: string;
  transportAdvertiseHost?: string;
  transportPort?: number;
  transportTls?: ClusterTransportTlsMaterial;
  httpHost?: string;
  httpAdvertiseHost?: string;
  httpPort?: number;
  httpTls?: boolean;
  httpCa?: string;
  discoverySeedHosts?: string[];
  faultDetectionSettings?: ClusterFaultDetectionSettings;
  nodeAttributes?: Record<string, string>;
  nativeTransportMetadataProvider?: () => InboundTransportIndexMetadata[];
  nativeTransportActionHandler?: InboundTransportActionHandler;
}

export interface ClusterTransportTlsMaterial {
  key: string;
  cert: string;
  ca: string;
}

interface NodeIdentity {
  id: string;
  name: string;
  clusterUuid?: string;
}

interface ElectionState {
  term: number;
  votedFor?: string;
  leaderId?: string;
  /** The last accepted voting configuration. `voters` remains the legacy on-disk field. */
  voters: string[];
  lastCommittedVoters?: string[];
  votingConfigExclusions?: VotingConfigExclusion[];
}

interface HostAddress {
  host: string;
  port: number;
}

interface LongTimeoutHandle {
  clear(): void;
}

const IMMEDIATE_TRANSPORT_DISCONNECT_CODES = new Set([
  "ECONNREFUSED",
  "ECONNRESET",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "ENOTFOUND",
  "EPIPE",
]);

function isImmediateTransportDisconnect(error: unknown): boolean {
  if (error === null || typeof error !== "object" || !("code" in error)) return false;
  return typeof error.code === "string" && IMMEDIATE_TRANSPORT_DISCONNECT_CODES.has(error.code);
}

function scheduleLongTimeout(callback: () => void, delayMs: number): LongTimeoutHandle {
  const maximumTimerDelayMs = 2_147_483_647;
  const delayNs = BigInt(Math.max(0, Math.floor(delayMs))) * 1_000_000n;
  const deadline = process.hrtime.bigint() + delayNs;
  let timer: NodeJS.Timeout | undefined;
  let cleared = false;
  const scheduleNext = (): void => {
    if (cleared) return;
    const remainingNs = deadline - process.hrtime.bigint();
    if (remainingNs <= 0n) {
      cleared = true;
      callback();
      return;
    }
    const remainingMs = Number((remainingNs + 999_999n) / 1_000_000n);
    timer = setTimeout(scheduleNext, Math.min(remainingMs, maximumTimerDelayMs));
    timer.unref();
  };
  timer = setTimeout(scheduleNext, Math.min(Math.max(0, delayMs), maximumTimerDelayMs));
  timer.unref();
  return {
    clear: () => {
      cleared = true;
      if (timer) clearTimeout(timer);
    },
  };
}

interface MembershipRequest {
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  leader_id?: string;
  /** Last accepted voting configuration. */
  voters: string[];
  /** Last committed voting configuration. Older peers omit this and use `voters` for both. */
  committed_voters?: string[];
  voting_config_exclusions: VotingConfigExclusion[];
  sender: ClusterNodeInfo;
  known_nodes: ClusterNodeInfo[];
}

interface MembershipResponse {
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  leader_id?: string;
  voters: string[];
  committed_voters?: string[];
  voting_config_exclusions: VotingConfigExclusion[];
  sender: ClusterNodeInfo;
  nodes: ClusterNodeInfo[];
  inference_encryption_key?: string;
  inference_key_generation_id?: string;
  error?: string;
}

export interface VotingConfigExclusionSelectors {
  nodeNames?: string[];
  nodeIds?: string[];
}

interface VoteRequest {
  type: "request-vote";
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  candidate: ClusterNodeInfo;
  last_log_position: number;
  last_log_hash: string;
  committed_voters?: string[];
  voters: string[];
}

interface VoteResponse {
  type: "vote-response";
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  vote_granted: boolean;
}

interface ReplicationRequest {
  type: "replicate-event" | "propose-event" | "read-event" | "read-events" | "read-checkpoint" | "commit-events" | "abort-events"
    | "stage-inference-key" | "abort-inference-key" | "install-inference-key";
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  sender: ClusterNodeInfo;
  sequence: number;
  expected_hash?: string;
  commit_hash?: string;
  entry?: EventLogEntry;
  batch_size?: number;
  event?: StoreEvent;
  key_generation_id?: string;
  inference_key?: string;
  checkpoint_offset?: number;
}

interface ReplicationResponse {
  type: "replication-response";
  cluster_name: string;
  cluster_uuid?: string;
  position: number;
  log_hash: string;
  committed_position: number;
  committed_hash: string;
  ok: boolean;
  entry_hash?: string;
  proposed_sequence?: number;
  entry?: EventLogEntry;
  entries?: EventLogEntry[];
  key_generation_id?: string;
  inference_key?: string;
  checkpoint_position?: number;
  checkpoint_hash?: string;
  checkpoint_size?: number;
  checkpoint_offset?: number;
  checkpoint_data?: string;
  error?: string;
  error_type?: string;
  status_code?: number;
}

interface CandidateNode {
  node: ClusterNodeInfo;
  address: HostAddress;
  discoveredAt: number;
}

interface ActiveNode {
  node: ClusterNodeInfo;
  lastSeenAt: number;
  term: number;
  leaderId?: string;
}

function transportAddress(host: string, port: number): string {
  return host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
}

function parseHostAddress(value: string): HostAddress {
  let host: string | undefined;
  let rawPort: string | undefined;
  if (value.startsWith("[")) {
    const match = /^\[([^\]]+)\]:(\d+)$/.exec(value);
    host = match?.[1];
    rawPort = match?.[2];
  } else {
    const separator = value.lastIndexOf(":");
    if (separator > 0) {
      host = value.slice(0, separator);
      rawPort = value.slice(separator + 1);
    }
  }
  const port = Number(rawPort);
  if (!host || !Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new Error(`invalid transport address [${value}]; expected host:port`);
  }
  return { host, port };
}

function isNodeInfo(value: unknown): value is ClusterNodeInfo {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const node = value as Partial<ClusterNodeInfo>;
  return typeof node.id === "string"
    && typeof node.name === "string"
    && typeof node.host === "string"
    && typeof node.ip === "string"
    && typeof node.port === "number"
    && Number.isInteger(node.port)
    && typeof node.transportAddress === "string"
    && typeof node.httpHost === "string"
    && typeof node.httpPort === "number"
    && Number.isInteger(node.httpPort)
    && typeof node.httpAddress === "string"
    && (node.httpTls === undefined || typeof node.httpTls === "boolean")
    && (node.httpCa === undefined || (typeof node.httpCa === "string" && node.httpCa.length <= 1024 * 1024))
    && typeof node.logPosition === "number"
    && Number.isInteger(node.logPosition)
    && node.logPosition >= 0
    && typeof node.logHash === "string"
    && /^[a-f0-9]{64}$/.test(node.logHash)
    && typeof node.lastLogPosition === "number"
    && Number.isSafeInteger(node.lastLogPosition)
    && node.lastLogPosition >= node.logPosition
    && typeof node.lastLogHash === "string"
    && /^[a-f0-9]{64}$/.test(node.lastLogHash)
    && (node.inferenceEncryptionKeyId === undefined
      || typeof node.inferenceEncryptionKeyId === "string" && /^[a-f0-9]{64}$/.test(node.inferenceEncryptionKeyId))
    && (node.lastLogPosition !== node.logPosition || node.lastLogHash === node.logHash)
    && Array.isArray(node.roles)
    && node.roles.every((role) => typeof role === "string")
    && (node.attributes === undefined || (
      node.attributes !== null
      && typeof node.attributes === "object"
      && !Array.isArray(node.attributes)
      && Object.entries(node.attributes).every(([name, value]) => name.length > 0 && typeof value === "string")
    ))
    && (node.metrics === undefined || (
      node.metrics !== null
      && typeof node.metrics === "object"
      && Number.isFinite(node.metrics.heapPercent)
      && Number.isFinite(node.metrics.ramPercent)
      && Number.isFinite(node.metrics.cpuPercent)
      && Array.isArray(node.metrics.loadAverage)
      && node.metrics.loadAverage.length === 3
      && node.metrics.loadAverage.every((value) => Number.isFinite(value))
      && Number.isFinite(node.metrics.heapUsedBytes)
      && Number.isFinite(node.metrics.heapCommittedBytes)
      && Number.isFinite(node.metrics.heapMaxBytes)
      && Number.isFinite(node.metrics.residentBytes)
      && Number.isFinite(node.metrics.memoryTotalBytes)
      && Number.isFinite(node.metrics.memoryFreeBytes)
      && Number.isFinite(node.metrics.cpuTotalMillis)
      && Number.isFinite(node.metrics.uptimeMillis)
      && Number.isFinite(node.metrics.availableProcessors)
      && typeof node.metrics.runtimeVersion === "string"
      && typeof node.metrics.v8Version === "string"
      && typeof node.metrics.osType === "string"
      && typeof node.metrics.osRelease === "string"
      && typeof node.metrics.cpuArchitecture === "string"
      && typeof node.metrics.dataPath === "string"
      && Number.isFinite(node.metrics.fsTotalBytes)
      && Number.isFinite(node.metrics.fsFreeBytes)
      && Number.isFinite(node.metrics.fsAvailableBytes)
    ));
}

function isStoreEvent(value: unknown): value is StoreEvent {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const event = value as { type?: unknown; assignments?: unknown; primaryTerms?: unknown };
  const type = event.type;
  if (type === "put-autoscaling-policy") {
    const candidate = value as Record<string, unknown>;
    const policy = candidate.policy !== null && typeof candidate.policy === "object" && !Array.isArray(candidate.policy)
      ? candidate.policy as Record<string, unknown>
      : undefined;
    const deciders = policy?.deciders !== null && typeof policy?.deciders === "object" && !Array.isArray(policy.deciders)
      ? policy.deciders as Record<string, unknown>
      : undefined;
    return typeof candidate.name === "string"
      && Array.isArray(policy?.roles) && policy.roles.every((role) => typeof role === "string")
      && deciders !== undefined
      && Object.values(deciders).every((settings) => settings !== null && typeof settings === "object" && !Array.isArray(settings));
  }
  if (type === "delete-autoscaling-policy") {
    return typeof (value as Record<string, unknown>).name === "string";
  }
  if (type === "update-shard-allocations") {
    const validAssignments = Array.isArray(event.assignments) && event.assignments.every((assignment): assignment is ShardAllocationAssignment => {
      if (assignment === null || typeof assignment !== "object" || Array.isArray(assignment)) return false;
      const value = assignment as Partial<ShardAllocationAssignment>;
      return typeof value.index === "string"
        && Number.isSafeInteger(value.shard) && (value.shard ?? -1) >= 0
        && Number.isSafeInteger(value.copy) && (value.copy ?? -1) >= 0
        && typeof value.primary === "boolean"
        && value.primary === (value.copy === 0)
        && (value.state === "STARTED" || value.state === "UNASSIGNED")
        && (value.nodeId === undefined || typeof value.nodeId === "string")
        && (value.allocationId === undefined || typeof value.allocationId === "string")
        && (value.unassignedReason === undefined || ["INDEX_CREATED", "NODE_LEFT", "REPLICA_ADDED", "REROUTE_CANCELLED", "ALLOCATION_FAILED", "MANUAL_ALLOCATION"].includes(value.unassignedReason))
        && (value.unassignedAt === undefined || Number.isSafeInteger(value.unassignedAt) && value.unassignedAt >= 0)
        && (value.unassignedFromNodeId === undefined || typeof value.unassignedFromNodeId === "string")
        && (value.failedAttempts === undefined || Number.isSafeInteger(value.failedAttempts) && value.failedAttempts >= 0)
        && (value.failedNodeIds === undefined || Array.isArray(value.failedNodeIds) && value.failedNodeIds.every((nodeId) => typeof nodeId === "string"))
        && (value.failureDetails === undefined || typeof value.failureDetails === "string")
        && (value.lastAllocationStatus === undefined || ["no_attempt", "deciders_no"].includes(value.lastAllocationStatus))
        && (value.lastAllocatedNodeId === undefined || typeof value.lastAllocatedNodeId === "string");
    });
    const validPrimaryTerms = event.primaryTerms === undefined || Array.isArray(event.primaryTerms)
      && event.primaryTerms.every((update): update is ShardPrimaryTermUpdate => {
        if (update === null || typeof update !== "object" || Array.isArray(update)) return false;
        const value = update as Partial<ShardPrimaryTermUpdate>;
        return typeof value.index === "string"
          && Number.isSafeInteger(value.shard) && (value.shard ?? -1) >= 0
          && Number.isSafeInteger(value.primaryTerm) && (value.primaryTerm ?? 0) >= 1;
      });
    return validAssignments && validPrimaryTerms;
  }
  if (type === "put-security-user") {
    const eventValue = value as { invalidateApiKeysAt?: unknown };
    const user = (value as { user?: unknown }).user;
    if (user === null || typeof user !== "object" || Array.isArray(user)) return false;
    const record = user as Record<string, unknown>;
    return typeof record.username === "string"
      && typeof record.passwordHash === "string" && record.passwordHash.startsWith("scrypt$")
      && Array.isArray(record.roles) && record.roles.every((role) => typeof role === "string")
      && typeof record.enabled === "boolean"
      && record.metadata !== null && typeof record.metadata === "object" && !Array.isArray(record.metadata)
      && (eventValue.invalidateApiKeysAt === undefined || !record.enabled && Number.isSafeInteger(eventValue.invalidateApiKeysAt));
  }
  if (type === "delete-security-user") {
    const record = value as { username?: unknown; invalidateApiKeysAt?: unknown };
    return typeof record.username === "string" && Number.isSafeInteger(record.invalidateApiKeysAt);
  }
  if (type === "put-security-role") {
    const record = value as { name?: unknown; role?: unknown };
    const role = record.role;
    if (typeof record.name !== "string" || role === null || typeof role !== "object" || Array.isArray(role)) return false;
    const definition = role as Record<string, unknown>;
    return Array.isArray(definition.cluster) && definition.cluster.every((privilege) => typeof privilege === "string")
      && Array.isArray(definition.indices) && definition.indices.every((privilege) => {
        if (privilege === null || typeof privilege !== "object" || Array.isArray(privilege)) return false;
        const index = privilege as Record<string, unknown>;
        return Array.isArray(index.names) && index.names.every((name) => typeof name === "string")
          && Array.isArray(index.privileges) && index.privileges.every((name) => typeof name === "string");
      });
  }
  if (type === "delete-security-role") {
    const record = value as { name?: unknown };
    return typeof record.name === "string";
  }
  if (type === "put-security-api-key") {
    const apiKey = (value as { apiKey?: unknown }).apiKey;
    if (apiKey === null || typeof apiKey !== "object" || Array.isArray(apiKey)) return false;
    const record = apiKey as Record<string, unknown>;
    return typeof record.id === "string" && typeof record.name === "string"
      && typeof record.secretHash === "string" && /^[a-f0-9]{64}$/.test(record.secretHash)
      && typeof record.username === "string" && Array.isArray(record.limitedBy)
      && Number.isSafeInteger(record.createdAt)
      && (record.expiresAt === undefined || Number.isSafeInteger(record.expiresAt))
      && record.metadata !== null && typeof record.metadata === "object" && !Array.isArray(record.metadata);
  }
  if (type === "invalidate-security-api-keys") {
    const record = value as { ids?: unknown; invalidatedAt?: unknown };
    return Array.isArray(record.ids) && record.ids.every((id) => typeof id === "string")
      && Number.isSafeInteger(record.invalidatedAt);
  }
  if (type === "set-security-internal-token") {
    const token = (value as { token?: unknown }).token;
    return typeof token === "string" && /^[A-Za-z0-9_-]{40,}$/.test(token);
  }
  if (type === "put-ccr-auto-follow-pattern") {
    const pattern = (value as { pattern?: unknown }).pattern;
    if (pattern === null || typeof pattern !== "object" || Array.isArray(pattern)) return false;
    const record = pattern as Record<string, unknown>;
    return typeof record.name === "string"
      && typeof record.active === "boolean"
      && record.config !== null && typeof record.config === "object" && !Array.isArray(record.config)
      && Array.isArray(record.followed_leader_indices) && record.followed_leader_indices.every((index) => typeof index === "string")
      && Array.isArray(record.failed_leader_indices) && record.failed_leader_indices.every((failure) => {
        if (failure === null || typeof failure !== "object" || Array.isArray(failure)) return false;
        const item = failure as Record<string, unknown>;
        return typeof item.leader_index === "string"
          && (item.follower_index === undefined || typeof item.follower_index === "string")
          && typeof item.error === "string";
      });
  }
  if (type === "delete-ccr-auto-follow-pattern") {
    const record = value as { name?: unknown };
    return typeof record.name === "string";
  }
  if (type === "set-ccr-auto-follow-pattern-active") {
    const record = value as { name?: unknown; active?: unknown };
    return typeof record.name === "string" && typeof record.active === "boolean";
  }
  if (type === "create-ccr-follower-index" || type === "put-ccr-follower") {
    const record = value as { metadata?: unknown; follower?: unknown };
    const metadata = record.metadata;
    const follower = record.follower;
    if (follower === null || typeof follower !== "object" || Array.isArray(follower)) return false;
    const item = follower as Record<string, unknown>;
    const validShards = Array.isArray(item.shards) && item.shards.every((shard) => {
      if (shard === null || typeof shard !== "object" || Array.isArray(shard)) return false;
      const value = shard as Record<string, unknown>;
      return Number.isSafeInteger(value.shardId) && (value.shardId as number) >= 0
        && typeof value.initialized === "boolean"
        && Number.isSafeInteger(value.leaderGlobalCheckpoint)
        && Number.isSafeInteger(value.leaderMaxSeqNo)
        && Number.isSafeInteger(value.totalReadOperations) && (value.totalReadOperations as number) >= 0
        && Number.isSafeInteger(value.totalWrittenOperations) && (value.totalWrittenOperations as number) >= 0
        && (value.historyUuid === undefined || typeof value.historyUuid === "string")
        && (value.lastReadAt === undefined || Number.isSafeInteger(value.lastReadAt))
        && (value.lastError === undefined || typeof value.lastError === "string");
    });
    const validMetadata = type === "put-ccr-follower"
      || metadata !== null && typeof metadata === "object" && !Array.isArray(metadata)
        && typeof (metadata as Record<string, unknown>).name === "string"
        && item.followerIndex === (metadata as Record<string, unknown>).name;
    return validMetadata
      && typeof item.followerIndex === "string"
      && typeof item.remoteCluster === "string"
      && typeof item.leaderIndex === "string"
      && typeof item.leaderIndexUuid === "string"
      && ["active", "paused", "failed"].includes(String(item.status))
      && item.options !== null && typeof item.options === "object" && !Array.isArray(item.options)
      && item.settingsOverrides !== null && typeof item.settingsOverrides === "object" && !Array.isArray(item.settingsOverrides)
      && Number.isSafeInteger(item.mappingVersion) && (item.mappingVersion as number) >= 0
      && Number.isSafeInteger(item.settingsVersion) && (item.settingsVersion as number) >= 0
      && Number.isSafeInteger(item.aliasesVersion) && (item.aliasesVersion as number) >= 0
      && Number.isSafeInteger(item.createdAt)
      && validShards
      && (item.lastReadAt === undefined || Number.isSafeInteger(item.lastReadAt))
      && (item.lastError === undefined || typeof item.lastError === "string");
  }
  if (type === "delete-ccr-follower") {
    const record = value as { index?: unknown };
    return typeof record.index === "string";
  }
  if (type === "put-ccr-retention-lease") {
    const record = value as { index?: unknown; shardId?: unknown; lease?: unknown };
    const lease = record.lease;
    if (typeof record.index !== "string" || !Number.isSafeInteger(record.shardId) || (record.shardId as number) < 0
      || lease === null || typeof lease !== "object" || Array.isArray(lease)) return false;
    const item = lease as Record<string, unknown>;
    return typeof item.id === "string" && item.id.length > 0
      && Number.isSafeInteger(item.retainingSequenceNumber) && (item.retainingSequenceNumber as number) >= 0
      && Number.isSafeInteger(item.timestamp) && (item.timestamp as number) >= 0
      && typeof item.source === "string" && item.source.length > 0;
  }
  if (type === "delete-ccr-retention-lease") {
    const record = value as { index?: unknown; shardId?: unknown; id?: unknown };
    return typeof record.index === "string"
      && Number.isSafeInteger(record.shardId) && (record.shardId as number) >= 0
      && typeof record.id === "string" && record.id.length > 0;
  }
  if (type === "reset-inference-encryption") {
    const record = value as { keyRotationId?: unknown; keyGenerationId?: unknown };
    const legacyRotation = typeof record.keyRotationId === "string" && /^[A-Za-z0-9_-]{43}$/.test(record.keyRotationId);
    const keyGeneration = typeof record.keyGenerationId === "string" && /^[0-9a-f-]{36}$/i.test(record.keyGenerationId);
    return legacyRotation !== keyGeneration;
  }
  if (type === "set-inference-region-policy") {
    const policy = (value as { policy?: unknown }).policy;
    if (policy === null || typeof policy !== "object" || Array.isArray(policy)) return false;
    const record = policy as Record<string, unknown>;
    const allowedFields = new Set(["allowed_geos", "allowed_regions", "created_at", "created_by", "updated_at", "updated_by"]);
    if (Object.keys(record).some((field) => !allowedFields.has(field))) return false;
    const hasGeos = Object.hasOwn(record, "allowed_geos");
    const hasRegions = Object.hasOwn(record, "allowed_regions");
    const validGeos = Array.isArray(record.allowed_geos)
      && record.allowed_geos.every((geo) => typeof geo === "string" && geo.trim().length > 0);
    const validRegions = Array.isArray(record.allowed_regions)
      && record.allowed_regions.every((region) => {
        if (region === null || typeof region !== "object" || Array.isArray(region)) return false;
        const regionRecord = region as Record<string, unknown>;
        return Object.keys(regionRecord).every((field) => field === "csp" || field === "region")
          && typeof regionRecord.csp === "string" && regionRecord.csp.trim().length > 0
          && typeof regionRecord.region === "string" && regionRecord.region.trim().length > 0;
      });
    return hasGeos !== hasRegions
      && (!hasGeos || validGeos)
      && (!hasRegions || validRegions)
      && Number.isSafeInteger(record.created_at)
      && (record.created_at as number) >= 0
      && (record.created_by === undefined || typeof record.created_by === "string")
      && (record.updated_at === undefined || Number.isSafeInteger(record.updated_at) && (record.updated_at as number) >= 0)
      && (record.updated_by === undefined || typeof record.updated_by === "string");
  }
  return typeof type === "string" && new Set([
    "create-index", "import-dangling-index", "update-index-metadata", "update-aliases", "modify-data-streams", "delete-index", "put-index-template", "delete-index-template",
    "put-legacy-index-template", "delete-legacy-index-template",
    "put-component-template", "delete-component-template", "put-data-stream", "delete-data-stream", "update-shard-allocations",
    "rollover-alias", "put-ingest-pipeline", "delete-ingest-pipeline", "put-stored-script",
    "delete-stored-script", "update-cluster-settings", "put-document", "delete-document", "advance-shard-sequence",
    "put-security-user", "delete-security-user", "put-security-role", "delete-security-role",
    "put-security-api-key", "invalidate-security-api-keys", "set-security-internal-token",
    "put-inference-endpoint", "delete-inference-endpoint", "reset-inference-encryption",
    "put-esql-resource",
    "put-ml-trained-model", "delete-ml-trained-model", "put-ml-trained-model-alias", "delete-ml-trained-model-alias",
    "clear-ml-trained-model-cache", "put-ccr-auto-follow-pattern", "delete-ccr-auto-follow-pattern",
    "set-ccr-auto-follow-pattern-active", "create-ccr-follower-index", "put-ccr-follower", "delete-ccr-follower",
    "delete-inference-region-policy", "put-autoscaling-policy", "delete-autoscaling-policy",
  ]).has(type);
}

function isEventLogEntry(value: unknown): value is EventLogEntry {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const entry = value as Partial<EventLogEntry>;
  return Number.isSafeInteger(entry.sequence)
    && (entry.sequence ?? -1) >= 0
    && typeof entry.previousHash === "string"
    && /^[a-f0-9]{64}$/.test(entry.previousHash)
    && typeof entry.hash === "string"
    && /^[a-f0-9]{64}$/.test(entry.hash)
    && isStoreEvent(entry.event);
}

function isReplicationResponse(value: unknown): value is ReplicationResponse {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const response = value as Partial<ReplicationResponse>;
  return response.type === "replication-response"
    && typeof response.cluster_name === "string"
    && typeof response.position === "number"
    && Number.isInteger(response.position)
    && response.position >= 0
    && typeof response.ok === "boolean"
    && typeof response.log_hash === "string"
    && /^[a-f0-9]{64}$/.test(response.log_hash)
    && Number.isSafeInteger(response.committed_position)
    && (response.committed_position ?? -1) >= 0
    && (response.committed_position ?? 0) <= response.position
    && typeof response.committed_hash === "string"
    && /^[a-f0-9]{64}$/.test(response.committed_hash)
    && (response.committed_position !== response.position || response.committed_hash === response.log_hash)
    && (response.entry_hash === undefined || (typeof response.entry_hash === "string" && /^[a-f0-9]{64}$/.test(response.entry_hash)))
    && (response.proposed_sequence === undefined || (Number.isSafeInteger(response.proposed_sequence) && response.proposed_sequence >= 0))
    && (response.error_type === undefined || typeof response.error_type === "string")
    && (response.status_code === undefined || (Number.isSafeInteger(response.status_code) && response.status_code >= 400 && response.status_code <= 599))
    && (response.checkpoint_position === undefined || Number.isSafeInteger(response.checkpoint_position) && response.checkpoint_position > 0)
    && (response.checkpoint_hash === undefined || typeof response.checkpoint_hash === "string" && /^[a-f0-9]{64}$/.test(response.checkpoint_hash))
    && (response.checkpoint_size === undefined || Number.isSafeInteger(response.checkpoint_size) && response.checkpoint_size > 0)
    && (response.checkpoint_offset === undefined || Number.isSafeInteger(response.checkpoint_offset) && response.checkpoint_offset >= 0)
    && (response.checkpoint_data === undefined || typeof response.checkpoint_data === "string" && response.checkpoint_data.length <= 700_000)
    && (response.entry === undefined || isEventLogEntry(response.entry))
    && (response.entries === undefined || Array.isArray(response.entries) && response.entries.length <= MAX_EVENT_LOG_BATCH_ENTRIES
      && response.entries.every(isEventLogEntry));
}

function isVoteResponse(value: unknown): value is VoteResponse {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const response = value as Partial<VoteResponse>;
  return response.type === "vote-response"
    && typeof response.cluster_name === "string"
    && Number.isSafeInteger(response.term)
    && typeof response.vote_granted === "boolean";
}

function wildcardMatch(pattern: string, value: string): boolean {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".");
  return new RegExp(`^${escaped}$`).test(value);
}

function sameStringSet(left: ReadonlySet<string>, right: ReadonlySet<string>): boolean {
  return left.size === right.size && [...left].every((value) => right.has(value));
}

function votingConfigurationHasQuorum(votes: ReadonlySet<string>, voters: ReadonlySet<string>): boolean {
  if (voters.size === 0) return false;
  let count = 0;
  for (const voter of voters) if (votes.has(voter)) count += 1;
  return count >= Math.floor(voters.size / 2) + 1;
}

function isVotingConfigExclusion(value: unknown): value is VotingConfigExclusion {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const exclusion = value as Partial<VotingConfigExclusion>;
  return typeof exclusion.node_id === "string" && typeof exclusion.node_name === "string";
}

function hasDataRole(roles: string[]): boolean {
  return roles.some((role) => role === "data" || role.startsWith("data_"));
}

async function readIdentity(path: string): Promise<NodeIdentity> {
  const content = await readFile(path, "utf8");
  const parsed: unknown = JSON.parse(content);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error(`invalid node identity file [${path}]`);
  }
  const identity = parsed as Partial<NodeIdentity>;
  if (typeof identity.id !== "string" || typeof identity.name !== "string") {
    throw new Error(`invalid node identity file [${path}]`);
  }
  return {
    id: identity.id,
    name: identity.name,
    ...(typeof identity.clusterUuid === "string" ? { clusterUuid: identity.clusterUuid } : {}),
  };
}

async function writeIdentity(path: string, identity: NodeIdentity): Promise<void> {
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  const file = await open(temporaryPath, "wx");
  try {
    await file.writeFile(`${JSON.stringify(identity)}\n`, "utf8");
    await file.sync();
  } finally {
    await file.close();
  }
  try {
    await rename(temporaryPath, path);
  } catch (error) {
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
}

async function writeElectionState(path: string, state: ElectionState): Promise<void> {
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  const file = await open(temporaryPath, "wx");
  try {
    await file.writeFile(`${JSON.stringify(state)}\n`, "utf8");
    await file.sync();
  } finally {
    await file.close();
  }
  try {
    await rename(temporaryPath, path);
  } catch (error) {
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
}

async function readElectionState(path: string, nodeId: string, joiningCluster: boolean): Promise<ElectionState> {
  try {
    const content = await readFile(path, "utf8");
    const parsed: unknown = JSON.parse(content);
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error(`invalid cluster election state file [${path}]`);
    }
    const state = parsed as Partial<ElectionState>;
    if (!Number.isSafeInteger(state.term) || (state.term ?? -1) < 0
      || !Array.isArray(state.voters) || state.voters.some((voter) => typeof voter !== "string")
      || state.lastCommittedVoters !== undefined
        && (!Array.isArray(state.lastCommittedVoters) || state.lastCommittedVoters.some((voter) => typeof voter !== "string"))
      || state.votingConfigExclusions !== undefined
        && (!Array.isArray(state.votingConfigExclusions) || state.votingConfigExclusions.some((exclusion) => !isVotingConfigExclusion(exclusion)))) {
      throw new Error(`invalid cluster election state file [${path}]`);
    }
    return {
      term: state.term!,
      ...(typeof state.votedFor === "string" ? { votedFor: state.votedFor } : {}),
      ...(typeof state.leaderId === "string" ? { leaderId: state.leaderId } : {}),
      voters: [...new Set(state.voters)],
      lastCommittedVoters: [...new Set(state.lastCommittedVoters ?? state.voters)],
      votingConfigExclusions: (state.votingConfigExclusions ?? []).map((exclusion) => ({ ...exclusion })),
    };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return { term: 0, voters: joiningCluster ? [] : [nodeId] };
  }
}

function sendJsonLine(
  address: HostAddress,
  request: unknown,
  timeoutMs = REQUEST_TIMEOUT_MS,
  transportTls?: ClusterTransportTlsMaterial,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const socket = transportTls
      ? tlsConnect({
        host: address.host,
        port: address.port,
        key: transportTls.key,
        cert: transportTls.cert,
        ca: transportTls.ca,
        rejectUnauthorized: true,
      })
      : netConnect(address);
    let buffer = "";
    const decoder = new StringDecoder("utf8");
    let settled = false;
    let timer: LongTimeoutHandle | undefined;
    const finish = (error?: Error, response?: MembershipResponse): void => {
      if (settled) return;
      settled = true;
      if (timer) timer.clear();
      if (error) reject(error);
      else if (response) resolve(response);
      else reject(new Error("empty membership response"));
    };
    if (timeoutMs >= 0) {
      timer = scheduleLongTimeout(() => {
        socket.destroy();
        finish(new Error(`membership request to [${address.host}:${address.port}] timed out`));
      }, timeoutMs);
    }
    const sendRequest = (): void => {
      socket.write(`${JSON.stringify(request)}\n`);
    };
    if (transportTls) (socket as TLSSocket).once("secureConnect", sendRequest);
    else socket.once("connect", sendRequest);
    socket.on("data", (chunk) => {
      buffer += decoder.write(chunk);
      if (Buffer.byteLength(buffer, "utf8") > MAX_MESSAGE_BYTES) {
        socket.destroy();
        finish(new Error("membership response exceeded the size limit"));
        return;
      }
      const lineEnd = buffer.indexOf("\n");
      if (lineEnd < 0) return;
      try {
        const response: unknown = JSON.parse(buffer.slice(0, lineEnd));
        if (response === null || typeof response !== "object" || Array.isArray(response)) {
          throw new Error("membership response must be an object");
        }
        finish(undefined, response as MembershipResponse);
        socket.end();
      } catch (error) {
        socket.destroy();
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    });
    socket.on("error", (error) => finish(error));
    socket.on("close", () => {
      if (!settled) finish(new Error("connection closed before membership response"));
    });
  });
}

async function sendMembershipRequest(
  address: HostAddress,
  request: MembershipRequest,
  timeoutMs = REQUEST_TIMEOUT_MS,
  transportTls?: ClusterTransportTlsMaterial,
): Promise<MembershipResponse> {
  const response = await sendJsonLine(address, request, timeoutMs, transportTls);
  if (response === null || typeof response !== "object" || Array.isArray(response)) {
    throw new Error("membership response must be an object");
  }
  const value = response as Partial<MembershipResponse>;
  if (typeof value.cluster_name !== "string"
    || !Number.isSafeInteger(value.term)
    || (value.term ?? -1) < 0
    || !Array.isArray(value.voters)
    || value.voters.some((voter) => typeof voter !== "string")
    || value.committed_voters !== undefined
      && (!Array.isArray(value.committed_voters) || value.committed_voters.some((voter) => typeof voter !== "string"))
    || !Array.isArray(value.voting_config_exclusions)
    || value.voting_config_exclusions.some((exclusion) => !isVotingConfigExclusion(exclusion))
    || !isNodeInfo(value.sender)
    || value.inference_encryption_key !== undefined
      && (typeof value.inference_encryption_key !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(value.inference_encryption_key))
    || value.inference_key_generation_id !== undefined && typeof value.inference_key_generation_id !== "string"
    || !Array.isArray(value.nodes)) {
    throw new Error("membership response is incomplete");
  }
  return value as MembershipResponse;
}

export class ClusterMembership {
  readonly clusterName: string;
  readonly #identityPath: string;
  readonly #electionPath: string;
  readonly #transportHost: string;
  readonly #advertiseHost: string;
  readonly #requestedPort: number;
  readonly #transportTls: ClusterTransportTlsMaterial | undefined;
  readonly #httpBindHost: string;
  readonly #httpAdvertiseHost: string;
  readonly #requestedHttpPort: number;
  readonly #httpTls: boolean;
  readonly #httpCa: string | undefined;
  readonly #roles: string[];
  readonly #attributes: Record<string, string>;
  readonly #seedAddresses: HostAddress[];
  readonly #faultDetectionSettings: ClusterFaultDetectionSettings;
  readonly #stateMutex = new AsyncMutex();
  readonly #votingConfigurationMutex = new AsyncMutex();
  readonly #candidates = new Map<string, CandidateNode>();
  readonly #activeNodes = new Map<string, ActiveNode>();
  #identity: NodeIdentity;
  #term: number;
  #votedFor: string | undefined;
  #leaderId: string | undefined;
  readonly #voters: Set<string>;
  readonly #committedVoters: Set<string>;
  #votingConfigExclusions: VotingConfigExclusion[];
  #port = 0;
  #httpPort = 0;
  #server: NetServer | TlsServer | undefined;
  readonly #transportSockets = new Set<Socket>();
  readonly #inFlightTransportRequests = new Set<Promise<unknown>>();
  readonly #ephemeralId = randomUUID();
  #replicationLog: ReplicationLogAdapter | undefined;
  #inferenceEncryptionKeyProvider: InferenceEncryptionKeyProvider | undefined;
  #dataReplicationRequirementProvider: ((event: StoreEvent) => DataReplicationRequirement | undefined) | undefined;
  #nativeTransportMetadataProvider: (() => InboundTransportIndexMetadata[]) | undefined;
  #nativeTransportActionHandler: InboundTransportActionHandler | undefined;
  #heartbeatTimer: LongTimeoutHandle | undefined;
  #heartbeatRunning = false;
  #announceSoon = false;
  #electionRunning = false;
  #lastQuorumAt = Date.now();
  #closed = false;
  #lastLeaderContactAt: number;
  #nextElectionAt: number;
  #leaderCheckFailures = 0;
  readonly #followerCheckFailures = new Map<string, number>();
  #lastCpuUsage: NodeJS.CpuUsage;
  #lastCpuSampleAt: bigint;
  #cachedMetrics: ClusterNodeMetrics | undefined;
  #cachedMetricsAt = 0;

  private constructor(options: ClusterMembershipOptions, identityPath: string, electionPath: string, identity: NodeIdentity, election: ElectionState) {
    this.clusterName = options.clusterName;
    this.#identityPath = identityPath;
    this.#electionPath = electionPath;
    this.#identity = identity;
    this.#term = election.term;
    this.#votedFor = election.votedFor;
    this.#leaderId = undefined;
    this.#voters = new Set(election.voters);
    this.#committedVoters = new Set(election.lastCommittedVoters ?? election.voters);
    this.#votingConfigExclusions = (election.votingConfigExclusions ?? []).map((exclusion) => ({ ...exclusion }));
    this.#transportHost = options.transportHost ?? "127.0.0.1";
    this.#advertiseHost = options.transportAdvertiseHost
      ?? (this.#transportHost === "0.0.0.0" || this.#transportHost === "::" ? "127.0.0.1" : this.#transportHost);
    this.#requestedPort = options.transportPort ?? 0;
    this.#transportTls = options.transportTls;
    this.#httpBindHost = options.httpHost ?? "127.0.0.1";
    this.#httpAdvertiseHost = options.httpAdvertiseHost
      ?? (this.#httpBindHost === "0.0.0.0" || this.#httpBindHost === "::" ? "127.0.0.1" : this.#httpBindHost);
    this.#requestedHttpPort = options.httpPort ?? 9200;
    this.#httpTls = options.httpTls ?? false;
    this.#httpCa = options.httpCa;
    this.#faultDetectionSettings = options.faultDetectionSettings ?? { ...DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS };
    this.#attributes = { ...(options.nodeAttributes ?? {}) };
    this.#nativeTransportMetadataProvider = options.nativeTransportMetadataProvider;
    this.#nativeTransportActionHandler = options.nativeTransportActionHandler;
    this.#roles = [...new Set(options.nodeRoles ?? ["master", "data", "ingest"])];
    this.#seedAddresses = (options.discoverySeedHosts ?? []).map(parseHostAddress);
    this.#httpPort = this.#requestedHttpPort;
    this.#lastLeaderContactAt = Date.now();
    this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
    this.#lastCpuUsage = process.cpuUsage();
    this.#lastCpuSampleAt = process.hrtime.bigint();
  }

  static async open(options: ClusterMembershipOptions): Promise<ClusterMembership> {
    const identityPath = join(options.dataPath, "cluster", "node.json");
    const electionPath = join(options.dataPath, "cluster", "election.json");
    await mkdir(join(options.dataPath, "cluster"), { recursive: true });
    let identity: NodeIdentity;
    try {
      identity = await readIdentity(identityPath);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      const nodeId = randomUUID();
      const nodeName = options.nodeName ?? `node-${nodeId.slice(0, 8)}`;
      const initialIdentity: NodeIdentity = {
        id: nodeId,
        name: nodeName,
        ...(options.discoverySeedHosts?.length ? {} : { clusterUuid: randomUUID() }),
      };
      try {
        const file = await open(identityPath, "wx");
        try {
          await file.writeFile(`${JSON.stringify(initialIdentity)}\n`, "utf8");
          await file.sync();
        } finally {
          await file.close();
        }
        identity = initialIdentity;
      } catch (createError) {
        if ((createError as NodeJS.ErrnoException).code !== "EEXIST") throw createError;
        identity = await readIdentity(identityPath);
      }
    }
    if (options.nodeName && options.nodeName !== identity.name) {
      identity = { ...identity, name: options.nodeName };
      await writeIdentity(identityPath, identity);
    }
    const joiningCluster = Boolean(options.discoverySeedHosts?.length) || !identity.clusterUuid;
    const election = await readElectionState(electionPath, identity.id, joiningCluster);
    if (!election.voters.length && !joiningCluster) {
      election.voters = [identity.id];
      election.lastCommittedVoters = [identity.id];
    }
    const membership = new ClusterMembership(options, identityPath, electionPath, identity, election);
    await membership.#persistElectionState();
    return membership;
  }

  get clusterUuid(): string | undefined {
    return this.#identity.clusterUuid;
  }

  get term(): number {
    return this.#term;
  }

  get voterIds(): string[] {
    return [...this.#voters].sort();
  }

  get committedVoterIds(): string[] {
    return [...this.#committedVoters].sort();
  }

  get votingConfigExclusions(): VotingConfigExclusion[] {
    return this.#votingConfigExclusions.map((exclusion) => ({ ...exclusion }));
  }

  async #transitionVotingConfiguration(
    nextVoters: ReadonlySet<string>,
    nextExclusions: VotingConfigExclusion[],
    timeoutMs: number,
  ): Promise<void> {
    await this.#votingConfigurationMutex.runExclusive(async () => {
      const targetVoters = new Set(nextVoters);
      await this.#stateMutex.runExclusive(async () => {
        this.#requireLocalCoordinator();
        if (!sameStringSet(this.#voters, this.#committedVoters)
          && !sameStringSet(this.#voters, targetVoters)) {
          throw new ApiError(409, "illegal_state_exception", "a voting configuration transition is already in progress");
        }
        const previousVoters = new Set(this.#voters);
        const previousExclusions = this.#votingConfigExclusions;
        this.#voters.clear();
        for (const voter of targetVoters) this.#voters.add(voter);
        this.#votingConfigExclusions = nextExclusions.map((exclusion) => ({ ...exclusion }));
        try {
          await this.#persistElectionState();
        } catch (error) {
          this.#voters.clear();
          for (const voter of previousVoters) this.#voters.add(voter);
          this.#votingConfigExclusions = previousExclusions;
          throw error;
        }
      });

      await this.#confirmVotingConfiguration(timeoutMs);
      await this.#stateMutex.runExclusive(async () => {
        this.#requireLocalCoordinator();
        if (!sameStringSet(this.#voters, targetVoters)) {
          throw new ApiError(409, "illegal_state_exception", "the accepted voting configuration changed during publication");
        }
        const previousCommittedVoters = new Set(this.#committedVoters);
        this.#committedVoters.clear();
        for (const voter of targetVoters) this.#committedVoters.add(voter);
        try {
          await this.#persistElectionState();
        } catch (error) {
          this.#committedVoters.clear();
          for (const voter of previousCommittedVoters) this.#committedVoters.add(voter);
          throw error;
        }
      });
      await this.#announceCoordinator(timeoutMs);
    });
  }

  async addVotingConfigExclusions(selectors: VotingConfigExclusionSelectors, timeoutMs = 30_000): Promise<void> {
    const nodeNames = selectors.nodeNames ?? [];
    const nodeIds = selectors.nodeIds ?? [];
    if (nodeNames.length === 0 && nodeIds.length === 0) {
      throw new ApiError(400, "illegal_argument_exception", "one of [node_names] or [node_ids] must be specified");
    }
    if (nodeNames.length > 0 && nodeIds.length > 0) {
      throw new ApiError(400, "illegal_argument_exception", "only one of [node_names] or [node_ids] may be specified");
    }
    const patterns = (nodeNames.length > 0 ? nodeNames : nodeIds).map((value) => value.trim()).filter(Boolean);
    if (patterns.length === 0) {
      throw new ApiError(400, "illegal_argument_exception", "voting configuration exclusion selectors must not be empty");
    }
    let nextVoters = new Set<string>();
    let nextExclusions: VotingConfigExclusion[] = [];
    await this.#stateMutex.runExclusive(async () => {
      this.#requireLocalCoordinator();
      const nodesById = new Map<string, ClusterNodeInfo>();
      for (const node of [...[...this.#candidates.values()].map(({ node }) => node), ...this.nodes()]) {
        nodesById.set(node.id, node);
      }
      const resolved = patterns.flatMap((pattern) => {
        const matches = [...nodesById.values()].filter((node) => this.#matchesExclusionSelector(
          pattern,
          nodeNames.length > 0 ? node.name : node.id,
          node,
        ));
        if (matches.length > 0) return matches.map((node) => ({ node_id: node.id, node_name: node.name }));
        return [nodeNames.length > 0
          ? { node_id: "_na_", node_name: pattern }
          : { node_id: pattern, node_name: "_na_" }];
      });
      const exclusionsByKey = new Map<string, VotingConfigExclusion>();
      for (const exclusion of [...this.#votingConfigExclusions, ...resolved]) {
        const key = exclusion.node_id !== "_na_" ? `id:${exclusion.node_id}` : `name:${exclusion.node_name}`;
        exclusionsByKey.set(key, exclusion);
      }
      nextExclusions = [...exclusionsByKey.values()].sort((left, right) =>
        left.node_id.localeCompare(right.node_id) || left.node_name.localeCompare(right.node_name));
      if (nextExclusions.length > 10) {
        throw new ApiError(400, "illegal_argument_exception", "the cluster cannot have more than 10 voting configuration exclusions");
      }

      nextVoters = new Set(this.#voters);
      for (const voterId of nextVoters) {
        const node = nodesById.get(voterId);
        if (nextExclusions.some((exclusion) => this.#matchesExcludedNode(exclusion, node, voterId))) {
          nextVoters.delete(voterId);
        }
      }
      if (nextVoters.size === 0) {
        throw new ApiError(400, "illegal_argument_exception", "voting exclusions must leave at least one master-eligible voter");
      }
      if (!this.#canReachQuorum(nextVoters)
        || !this.#canReachQuorum(this.#committedVoters)) {
        throw new ApiError(503, "master_not_discovered_exception", "the voting configuration transition does not have both required majorities");
      }
    });
    await this.#transitionVotingConfiguration(nextVoters, nextExclusions, timeoutMs);
  }

  async clearVotingConfigExclusions(waitForRemoval = true, timeoutMs = 30_000): Promise<void> {
    this.#requireLocalCoordinator();
    const deadline = timeoutMs < 0 ? Number.POSITIVE_INFINITY : Date.now() + timeoutMs;
    while (waitForRemoval) {
      this.#requireLocalCoordinator();
      const exclusions = this.#votingConfigExclusions;
      const remainingNodes = this.nodes().filter((node) => exclusions.some((exclusion) =>
        this.#matchesExcludedNode(exclusion, node, node.id)));
      if (remainingNodes.length === 0) break;
      if (Date.now() >= deadline) {
        throw new ApiError(408, "timeout_exception", "timed out waiting for excluded nodes to leave the cluster");
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(100, Math.max(1, deadline - Date.now()))));
    }

    let nextVoters = new Set<string>();
    await this.#stateMutex.runExclusive(async () => {
      this.#requireLocalCoordinator();
      if (waitForRemoval && this.nodes().some((node) => this.#votingConfigExclusions.some((exclusion) =>
        this.#matchesExcludedNode(exclusion, node, node.id)))) {
        throw new ApiError(408, "timeout_exception", "timed out waiting for excluded nodes to leave the cluster");
      }
      nextVoters = new Set(this.#voters);
      if (this.#roles.includes("master")) nextVoters.add(this.#identity.id);
      if (!this.#canReachQuorum(nextVoters)) {
        throw new ApiError(503, "master_not_discovered_exception", "the restored voting configuration does not have a voting majority");
      }
    });
    await this.#transitionVotingConfiguration(nextVoters, [], timeoutMs);
  }

  /** The id of `localNode`, without collecting the rest of what describes the node. */
  get localNodeId(): string {
    return this.#identity.id;
  }

  get localNode(): ClusterNodeInfo {
    const host = this.#advertiseHost;
    const httpHost = this.#httpAdvertiseHost;
    const httpPort = this.#httpPort || this.#requestedHttpPort;
    return {
      id: this.#identity.id,
      name: this.#identity.name,
      host,
      ip: host,
      port: this.#port || this.#requestedPort,
      transportAddress: transportAddress(host, this.#port || this.#requestedPort),
      httpHost,
      httpPort,
      httpAddress: transportAddress(httpHost, httpPort),
      ...(this.#httpTls ? { httpTls: true } : {}),
      ...(this.#httpCa ? { httpCa: this.#httpCa } : {}),
      logPosition: this.#replicationLog?.committedPosition() ?? 0,
      logHash: this.#replicationLog?.committedHash() ?? EMPTY_EVENT_LOG_HASH,
      lastLogPosition: this.#replicationLog?.position() ?? 0,
      lastLogHash: this.#replicationLog?.hash() ?? EMPTY_EVENT_LOG_HASH,
      ...(this.#inferenceEncryptionKeyProvider ? {
        inferenceEncryptionKeyId: createHash("sha256").update(this.#inferenceEncryptionKeyProvider.getState().key).digest("hex"),
      } : {}),
      roles: [...this.#roles],
      attributes: { ...this.#attributes },
      metrics: this.#collectMetrics(),
    };
  }

  get masterNodeId(): string | undefined {
    if (this.#leaderId === this.#identity.id && !this.#hasQuorum()) return undefined;
    if (!this.#leaderId) return undefined;
    this.#pruneInactiveNodes();
    const roles = this.#leaderId === this.#identity.id
      ? this.#roles
      : this.#activeNodes.get(this.#leaderId)?.node.roles;
    return roles?.includes("master") ? this.#leaderId : undefined;
  }

  get hasQuorum(): boolean {
    return this.#hasQuorum();
  }

  assertWriteQuorum(event?: StoreEvent): void {
    if (!this.masterNodeId) {
      throw new ApiError(503, "master_not_discovered_exception", "no elected cluster coordinator is available");
    }
    if (this.#leaderId !== this.#identity.id) {
      const requirement = event ? this.#dataReplicationRequirementProvider?.(event) : undefined;
      if (!requirement?.primaryAssigned || requirement.primaryNodeId !== this.#identity.id) {
        throw new ApiError(503, "cluster_block_exception", "document writes must be admitted by their assigned primary shard");
      }
      return;
    }
    if (!this.#hasQuorum()) {
      throw new ApiError(503, "master_not_discovered_exception", "the elected cluster coordinator does not have a voting majority");
    }
  }

  get nodeCount(): number {
    this.#pruneInactiveNodes();
    return this.#activeNodes.size + 1;
  }

  get dataNodeCount(): number {
    const nodes = this.nodes();
    const local = this.localNode;
    return nodes.filter((node) => hasDataRole(node.roles)
      && node.logPosition === local.logPosition
      && node.logHash === local.logHash).length;
  }

  nodeById(nodeId: string): ClusterNodeInfo | undefined {
    return this.nodes().find((node) => node.id === nodeId);
  }

  setHttpPort(port: number): void {
    if (port === (this.#httpPort || this.#requestedHttpPort)) return;
    this.#httpPort = port;
    // The node may have joined before the system chose its port, and peers send it requests there.
    this.#announceSoon = true;
    if (!this.#heartbeatTimer) return;
    this.#heartbeatTimer.clear();
    this.#scheduleHeartbeat();
  }

  setReplicationLog(adapter: ReplicationLogAdapter): void {
    this.#replicationLog = adapter;
  }

  setInferenceEncryptionKeyProvider(provider: InferenceEncryptionKeyProvider | undefined): void {
    this.#inferenceEncryptionKeyProvider = provider;
  }

  async stageInferenceEncryptionKeyOnPeers(generationId: string, key: Buffer): Promise<void> {
    if (this.masterNodeId !== this.#identity.id || !this.#hasQuorum()) {
      throw new ApiError(503, "master_not_discovered_exception", "only the cluster coordinator can rotate the inference encryption key");
    }
    const peers = this.nodes().filter((node) => node.id !== this.#identity.id);
    if (peers.length > 0 && !this.#transportTls) {
      throw new ApiError(503, "illegal_state_exception", "transport TLS is required to rotate a cluster inference encryption key");
    }
    const results = await Promise.all(peers.map(async (node) => {
      try {
        const response = await this.#sendInferenceKeyControlRequest(node, "stage-inference-key", generationId, key);
        return response.ok;
      } catch {
        return false;
      }
    }));
    if (results.some((ok) => !ok)) {
      await this.abortInferenceEncryptionKeyOnPeers(generationId);
      throw new ApiError(503, "master_not_discovered_exception", "the new inference encryption key could not be staged on every active node");
    }
  }

  async abortInferenceEncryptionKeyOnPeers(generationId: string): Promise<void> {
    const peers = this.nodes().filter((node) => node.id !== this.#identity.id);
    await Promise.all(peers.map(async (node) => {
      try {
        await this.#sendInferenceKeyControlRequest(node, "abort-inference-key", generationId);
      } catch {
        // A node that misses the abort will replace its staged key when it synchronizes with the coordinator.
      }
    }));
  }

  async #sendInferenceKeyControlRequest(
    node: ClusterNodeInfo,
    type: "stage-inference-key" | "abort-inference-key" | "install-inference-key",
    generationId: string | undefined,
    key?: Buffer,
  ): Promise<ReplicationResponse> {
    const request: ReplicationRequest = {
      type,
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      term: this.#term,
      sender: this.localNode,
      sequence: 0,
      ...(generationId ? { key_generation_id: generationId } : {}),
      ...(key ? { inference_key: key.toString("base64url") } : {}),
    };
    const response = await sendJsonLine({ host: node.host, port: node.port }, request, SOCKET_TIMEOUT_MS, this.#transportTls);
    if (!isReplicationResponse(response) || !response.ok || response.cluster_name !== this.clusterName) {
      throw new Error(isReplicationResponse(response) ? response.error ?? "inference encryption key update was rejected" : "invalid inference key response");
    }
    return response;
  }

  setDataReplicationRequirementProvider(
    provider: ((event: StoreEvent) => DataReplicationRequirement | undefined) | undefined,
  ): void {
    this.#dataReplicationRequirementProvider = provider;
  }

  async proposeEvent(event: StoreEvent, expectedPosition: number, expectedHash: string): Promise<number | undefined> {
    if (this.#leaderId === this.#identity.id) return undefined;
    const requirement = this.#dataReplicationRequirementProvider?.(event);
    if (event.type !== "import-dangling-index"
      && (!requirement?.primaryAssigned || requirement.primaryNodeId !== this.#identity.id)) {
      throw new ApiError(503, "cluster_block_exception", "document writes must be admitted by their assigned primary shard");
    }
    const leader = this.masterNodeId;
    if (!leader) throw new ApiError(503, "master_not_discovered_exception", "no elected cluster coordinator is available");
    const node = this.nodeById(leader);
    if (!node) throw new ApiError(503, "master_not_discovered_exception", "the elected cluster coordinator is unavailable");
    const request: ReplicationRequest = {
      type: "propose-event",
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      term: this.#term,
      sender: this.localNode,
      sequence: expectedPosition,
      expected_hash: expectedHash,
      event: structuredClone(event),
    };
    let response: unknown;
    try {
      response = await sendJsonLine({ host: node.host, port: node.port }, request, SOCKET_TIMEOUT_MS, this.#transportTls);
    } catch (error) {
      throw new ApiError(503, "master_not_discovered_exception", `the primary could not propose its write to the coordinator: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (!isReplicationResponse(response)
      || !response.ok
      || response.cluster_name !== this.clusterName
      || response.proposed_sequence === undefined) {
      const details = isReplicationResponse(response) ? response : undefined;
      if (details?.status_code === 409 && details.committed_position > expectedPosition) {
        await this.#syncFromPeer({ host: node.host, port: node.port }, details.committed_position);
      }
      throw new ApiError(
        details?.status_code ?? 409,
        details?.error_type ?? "version_conflict_engine_exception",
        details?.error ?? "the coordinator rejected the primary write proposal",
      );
    }
    const replicationLog = this.#replicationLog;
    if (!replicationLog || response.committed_position <= response.proposed_sequence) {
      throw new ApiError(503, "master_not_discovered_exception", "the coordinator did not confirm the proposed write as committed");
    }
    if (response.committed_position > replicationLog.committedPosition()) {
      await this.#syncFromPeer({ host: node.host, port: node.port }, response.committed_position);
    }
    const committedEntry = replicationLog.read(response.proposed_sequence);
    if (replicationLog.committedPosition() <= response.proposed_sequence
      || !committedEntry
      || JSON.stringify(committedEntry.event) !== JSON.stringify(event)) {
      throw new ApiError(503, "master_not_discovered_exception", "the primary could not synchronize the coordinator's committed write");
    }
    return response.proposed_sequence;
  }

  async replicateEvent(entry: EventLogEntry): Promise<void> {
    if (entry.event.type === "put-inference-endpoint") {
      const currentKeyId = this.localNode.inferenceEncryptionKeyId;
      const peersNeedingKey = this.nodes().filter((node) => node.id !== this.#identity.id
        && currentKeyId !== undefined
        && node.inferenceEncryptionKeyId !== currentKeyId);
      if (peersNeedingKey.length > 0) {
        if (!this.#transportTls) {
          throw new ApiError(503, "illegal_state_exception", "transport TLS is required to synchronize inference encryption keys across nodes");
        }
        const state = this.#inferenceEncryptionKeyProvider?.getState();
        if (!state) throw new ApiError(503, "illegal_state_exception", "inference encryption key provider is unavailable");
        const synced = await Promise.all(peersNeedingKey.map(async (node) => {
          try {
            await this.#sendInferenceKeyControlRequest(node, "install-inference-key", state.generationId, state.key);
            return true;
          } catch {
            return false;
          }
        }));
        if (synced.some((ok) => !ok)) {
          throw new ApiError(503, "master_not_discovered_exception", "the inference encryption key could not be synchronized before the endpoint write");
        }
      }
    }
    const dataRequirement = this.#dataReplicationRequirementProvider?.(entry.event);
    const peers = this.#activeNodes.size === 0
      ? []
      : this.nodes().filter((node) => node.id !== this.#identity.id);
    const preparedVoters = new Set<string>();
    const preparedNodes = new Set<string>([this.#identity.id]);
    if ((this.#voters.has(this.#identity.id) || this.#committedVoters.has(this.#identity.id))
      && this.#roles.includes("master")) preparedVoters.add(this.#identity.id);
    await Promise.all(peers.map(async (node) => {
      const address = { host: node.host, port: node.port };
      const request: ReplicationRequest = {
        type: "replicate-event",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence: entry.sequence,
        entry,
      };
      try {
        const response = await sendJsonLine(address, request, SOCKET_TIMEOUT_MS, this.#transportTls);
        if (!isReplicationResponse(response)
          || !response.ok
          || response.position < entry.sequence + 1
          || response.entry_hash !== entry.hash) {
          return;
        }
        this.#followerCheckFailures.delete(node.id);
        const active = this.#activeNodes.get(node.id);
        if (active) this.#activeNodes.set(node.id, {
          ...active,
          node: { ...active.node, lastLogPosition: response.position, lastLogHash: response.log_hash },
          lastSeenAt: Date.now(),
        });
        preparedNodes.add(node.id);
        if ((this.#voters.has(node.id) || this.#committedVoters.has(node.id)) && node.roles.includes("master")) {
          preparedVoters.add(node.id);
        }
      } catch {
        // Fault detection removes unresponsive nodes after the configured retry count.
      }
    }));
    if (!votingConfigurationHasQuorum(preparedVoters, this.#voters)
      || !votingConfigurationHasQuorum(preparedVoters, this.#committedVoters)) {
      throw new ApiError(503, "master_not_discovered_exception", "the write could not be prepared on majorities of both voting configurations");
    }
    if (dataRequirement) {
      if (!dataRequirement.primaryAssigned) {
        throw new ApiError(503, "unavailable_shards_exception", "the write could not be routed because its primary shard is unassigned");
      }
      const missingCopies = dataRequirement.nodeIds.filter((nodeId) => !preparedNodes.has(nodeId));
      if (missingCopies.length > 0) {
        throw new ApiError(503, "unavailable_shards_exception", "the write could not be prepared on every allocated shard copy");
      }
    }
  }

  async commitReplicatedEvents(position: number): Promise<void> {
    const adapter = this.#replicationLog;
    if (!adapter) return;
    const peers = this.nodes().filter((node) => node.id !== this.#identity.id);
    if (peers.length === 0) {
      if (!Number.isSafeInteger(position) || position < 0 || position > adapter.position()) {
        throw new Error(`committed event log position [${position}] is unavailable`);
      }
      return;
    }
    const commitHash = position === 0 ? EMPTY_EVENT_LOG_HASH : adapter.read(position - 1)?.hash;
    if (!commitHash) throw new Error(`committed event log position [${position}] is unavailable`);
    await Promise.all(peers.map(async (node) => {
      const request: ReplicationRequest = {
        type: "commit-events",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence: position,
        commit_hash: commitHash,
      };
      try {
        const response = await sendJsonLine({ host: node.host, port: node.port }, request, SOCKET_TIMEOUT_MS, this.#transportTls);
        if (!isReplicationResponse(response) || !response.ok || response.committed_position < position) return;
        this.#followerCheckFailures.delete(node.id);
        const active = this.#activeNodes.get(node.id);
        if (active) this.#activeNodes.set(node.id, {
          ...active,
          node: {
            ...active.node,
            logPosition: response.committed_position,
            logHash: response.committed_hash,
            lastLogPosition: response.position,
            lastLogHash: response.log_hash,
          },
          lastSeenAt: Date.now(),
        });
      } catch {
        // A committed follower can recover its commit watermark from the coordinator.
      }
    }));
  }

  async abortReplicatedEvents(position: number): Promise<void> {
    const peers = this.nodes().filter((node) => node.id !== this.#identity.id);
    await Promise.all(peers.map(async (node) => {
      const request: ReplicationRequest = {
        type: "abort-events",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence: position,
      };
      try {
        await sendJsonLine({ host: node.host, port: node.port }, request, SOCKET_TIMEOUT_MS, this.#transportTls);
      } catch {
        // A future leader can discard a remaining uncommitted replica tail.
      }
    }));
  }

  nodes(filter = "*"): ClusterNodeInfo[] {
    this.#pruneInactiveNodes();
    const filters = filter.split(",").filter(Boolean);
    const candidates = [this.localNode, ...[...this.#activeNodes.values()].map(({ node }) => node)];
    return candidates
      .filter((node) => filters.some((pattern) => pattern === "_all"
        ? true
        : pattern === "_local"
          ? node.id === this.#identity.id
          : wildcardMatch(pattern, node.id) || wildcardMatch(pattern, node.name)))
      .sort((left, right) => left.id.localeCompare(right.id));
  }

  async start(): Promise<void> {
    const onConnection = (socket: Socket): void => {
      this.#transportSockets.add(socket);
      socket.once("close", () => this.#transportSockets.delete(socket));
      this.#handleConnection(socket);
    };
    const server = this.#transportTls
      ? createTlsServer({
        key: this.#transportTls.key,
        cert: this.#transportTls.cert,
        ca: this.#transportTls.ca,
        requestCert: true,
        rejectUnauthorized: true,
      }, onConnection)
      : createNetServer(onConnection);
    this.#server = server;
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.#requestedPort, this.#transportHost, () => {
        server.off("error", reject);
        const address = server.address();
        this.#port = typeof address === "object" && address ? address.port : this.#requestedPort;
        resolve();
      });
    });
    if (this.#seedAddresses.length === 0
      && this.#roles.includes("master")
      && this.#voters.size === 1
      && this.#voters.has(this.#identity.id)
      && this.#committedVoters.size === 1
      && this.#committedVoters.has(this.#identity.id)) {
      this.#term += 1;
      this.#votedFor = this.#identity.id;
      this.#leaderId = this.#identity.id;
      this.#lastLeaderContactAt = Date.now();
      this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
      try {
        const log = this.#replicationLog;
        if (log && log.position() > log.committedPosition()) await log.abort(log.committedPosition());
        await this.#persistElectionState();
      } catch (error) {
        await this.close();
        throw error;
      }
    }
    void this.#heartbeat();
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#heartbeatTimer) this.#heartbeatTimer.clear();
    const server = this.#server;
    this.#server = undefined;
    for (const socket of this.#transportSockets) socket.destroy();
    this.#transportSockets.clear();
    if (server?.listening) {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
      });
    }
    while (this.#inFlightTransportRequests.size > 0) {
      await Promise.allSettled([...this.#inFlightTransportRequests]);
    }
    while (this.#heartbeatRunning) {
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
    }
  }

  #trackTransportRequest<T>(request: Promise<T>): Promise<T> {
    let tracked: Promise<T>;
    tracked = request.finally(() => this.#inFlightTransportRequests.delete(tracked));
    this.#inFlightTransportRequests.add(tracked);
    return tracked;
  }

  async #persistIdentity(): Promise<void> {
    await writeIdentity(this.#identityPath, this.#identity);
  }

  #electionTimeout(): number {
    return 3_000 + Math.floor(Math.random() * 2_000);
  }

  #heartbeatIntervalMs(): number {
    return this.#leaderId === this.#identity.id
      ? this.#faultDetectionSettings.followerCheckIntervalMs
      : this.#faultDetectionSettings.leaderCheckIntervalMs;
  }

  #peerCheckTimeoutMs(nodeId: string | undefined): number {
    if (this.#leaderId === this.#identity.id && nodeId !== undefined) {
      return this.#faultDetectionSettings.followerCheckTimeoutMs;
    }
    if (nodeId !== undefined && nodeId === this.#leaderId) {
      return this.#faultDetectionSettings.leaderCheckTimeoutMs;
    }
    return Math.max(
      this.#faultDetectionSettings.leaderCheckTimeoutMs,
      this.#faultDetectionSettings.followerCheckTimeoutMs,
    );
  }

  #followerCheckFailureWindowMs(): number {
    return clusterFaultDetectionFailureWindow(
      this.#faultDetectionSettings.followerCheckIntervalMs,
      this.#faultDetectionSettings.followerCheckTimeoutMs,
      this.#faultDetectionSettings.followerCheckRetryCount,
    );
  }

  #scheduleHeartbeat(): void {
    if (this.#closed) return;
    const delay = this.#announceSoon ? 0 : this.#heartbeatIntervalMs();
    this.#announceSoon = false;
    this.#heartbeatTimer = scheduleLongTimeout(() => {
      this.#heartbeatTimer = undefined;
      void this.#heartbeat();
    }, delay);
  }

  #hasQuorum(): boolean {
    if (!this.#leaderId) return false;
    this.#pruneInactiveNodes();
    const nodes = [
      { id: this.#identity.id, roles: this.#roles },
      ...[...this.#activeNodes.values()].map(({ node }) => ({ id: node.id, roles: node.roles })),
    ];
    const coordinator = nodes.find((node) => node.id === this.#leaderId);
    if (!coordinator) return false;
    const activeVoters = new Set(nodes.filter((node) => {
      if (!this.#voters.has(node.id) && !this.#committedVoters.has(node.id)) return false;
      if (!node.roles.includes("master")) return false;
      if (node.id === this.#identity.id) return true;
      const active = this.#activeNodes.get(node.id);
      return active?.term === this.#term && active.leaderId === this.#leaderId;
    }).map((node) => node.id));
    return votingConfigurationHasQuorum(activeVoters, this.#committedVoters)
      && votingConfigurationHasQuorum(activeVoters, this.#voters);
  }

  #hasReachableQuorum(): boolean {
    return this.#canReachQuorum(this.#committedVoters) && this.#canReachQuorum(this.#voters);
  }

  #canReachQuorum(voters: ReadonlySet<string>): boolean {
    if (voters.size === 0) return false;
    const activeVoters = this.nodes().filter((node) => voters.has(node.id) && node.roles.includes("master")).length;
    return activeVoters >= Math.floor(voters.size / 2) + 1;
  }

  #requireLocalCoordinator(): void {
    if (!this.#leaderId || this.#leaderId !== this.#identity.id) {
      throw new ApiError(503, "master_not_discovered_exception", "the elected cluster coordinator is unavailable on this node");
    }
    if (!this.#hasQuorum()) {
      throw new ApiError(503, "master_not_discovered_exception", "the elected cluster coordinator does not have a voting majority");
    }
  }

  #matchesExclusionSelector(pattern: string, value: string, node: ClusterNodeInfo): boolean {
    if (pattern === "_all" || pattern === "*") return true;
    if (pattern === "_local") return node.id === this.#identity.id;
    if (pattern === "_master") return node.id === this.#leaderId;
    return wildcardMatch(pattern, value);
  }

  #matchesExcludedNode(exclusion: VotingConfigExclusion, node: ClusterNodeInfo | undefined, nodeId: string): boolean {
    return exclusion.node_id !== "_na_" && wildcardMatch(exclusion.node_id, nodeId)
      || exclusion.node_name !== "_na_" && node !== undefined && wildcardMatch(exclusion.node_name, node.name);
  }

  async #persistElectionState(): Promise<void> {
    await writeElectionState(this.#electionPath, {
      term: this.#term,
      ...(this.#votedFor ? { votedFor: this.#votedFor } : {}),
      ...(this.#leaderId ? { leaderId: this.#leaderId } : {}),
      voters: [...this.#voters].sort(),
      lastCommittedVoters: [...this.#committedVoters].sort(),
      votingConfigExclusions: this.#votingConfigExclusions.map((exclusion) => ({ ...exclusion })),
    });
  }

  #membershipResponse(
    error?: string,
    inferenceKey?: { key: Buffer; generationId?: string },
  ): MembershipResponse {
    return {
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      term: this.#term,
      ...(this.#leaderId ? { leader_id: this.#leaderId } : {}),
      voters: [...this.#voters].sort(),
      committed_voters: [...this.#committedVoters].sort(),
      voting_config_exclusions: this.votingConfigExclusions,
      sender: this.localNode,
      nodes: this.nodes(),
      ...(inferenceKey ? {
        inference_encryption_key: inferenceKey.key.toString("base64url"),
        ...(inferenceKey.generationId ? { inference_key_generation_id: inferenceKey.generationId } : {}),
      } : {}),
      ...(error ? { error } : {}),
    };
  }

  async #adoptMembershipState(
    term: number,
    leaderId: string | undefined,
    voters: string[],
    committedVoters: string[],
    exclusions: VotingConfigExclusion[],
    senderId: string,
  ): Promise<void> {
    let changed = false;
    if (term > this.#term) {
      this.#term = term;
      this.#votedFor = undefined;
      this.#leaderId = undefined;
      this.#leaderCheckFailures = 0;
      this.#followerCheckFailures.clear();
      this.#lastLeaderContactAt = Date.now();
      this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
      changed = true;
    }
    if (term === this.#term) {
      if (leaderId && leaderId === senderId && this.#leaderId !== leaderId) {
        this.#leaderId = leaderId;
        changed = true;
      }
      if (leaderId && leaderId === senderId) {
        this.#leaderCheckFailures = 0;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
      }
    }
    const authoritativeLeader = term === this.#term
      && leaderId !== undefined
      && leaderId === senderId
      && this.nodes().some((node) => node.id === senderId && node.roles.includes("master"));
    if (authoritativeLeader) {
      const nextVoters = new Set(voters);
      const nextCommittedVoters = new Set(committedVoters);
      if (!sameStringSet(nextVoters, this.#voters)) {
        this.#voters.clear();
        for (const voter of nextVoters) this.#voters.add(voter);
        changed = true;
      }
      if (!sameStringSet(nextCommittedVoters, this.#committedVoters)) {
        this.#committedVoters.clear();
        for (const voter of nextCommittedVoters) this.#committedVoters.add(voter);
        changed = true;
      }
      const nextExclusions = exclusions.map((exclusion) => ({ ...exclusion }));
      if (JSON.stringify(nextExclusions) !== JSON.stringify(this.#votingConfigExclusions)) {
        this.#votingConfigExclusions = nextExclusions;
        changed = true;
      }
    }
    if (changed) await this.#persistElectionState();
  }

  async #handleVoteRequest(request: VoteRequest): Promise<VoteResponse> {
    return this.#stateMutex.runExclusive(async () => {
      if (request.cluster_name !== this.clusterName
        || (request.cluster_uuid && this.clusterUuid && request.cluster_uuid !== this.clusterUuid)) {
        return {
          type: "vote-response",
          cluster_name: this.clusterName,
          ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
          term: this.#term,
          vote_granted: false,
        };
      }
      if (request.term > this.#term) {
        this.#term = request.term;
        this.#votedFor = undefined;
        this.#leaderId = undefined;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
        await this.#persistElectionState();
      }
      const candidateIsVoter = this.#voters.has(request.candidate.id) || this.#committedVoters.has(request.candidate.id);
      const candidateIsMasterEligible = request.candidate.roles.includes("master");
      const localLogPosition = this.#replicationLog?.position() ?? 0;
      const candidateLogMatches = request.last_log_position === localLogPosition
        && request.last_log_hash === (this.#replicationLog?.hash() ?? EMPTY_EVENT_LOG_HASH);
      const requestVoters = new Set(request.voters);
      const requestCommittedVoters = new Set(request.committed_voters ?? request.voters);
      const votingConfigurationMatches = sameStringSet(requestVoters, this.#voters)
        && sameStringSet(requestCommittedVoters, this.#committedVoters);
      const canVote = this.#roles.includes("master")
        && request.term === this.#term
        && candidateIsVoter
        && candidateIsMasterEligible
        && votingConfigurationMatches
        && candidateLogMatches
        && (!this.#leaderId || this.#leaderId === request.candidate.id)
        && (!this.#votedFor || this.#votedFor === request.candidate.id);
      if (canVote && this.#votedFor !== request.candidate.id) {
        this.#votedFor = request.candidate.id;
        this.#leaderId = undefined;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
        await this.#persistElectionState();
      }
      return {
        type: "vote-response",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        vote_granted: canVote,
      };
    });
  }

  async #startElection(): Promise<void> {
    if (this.#electionRunning) return;
    this.#electionRunning = true;
    try {
      const election = await this.#stateMutex.runExclusive(async () => {
        if (this.#closed
          || !this.#roles.includes("master")
          || (!this.#voters.has(this.#identity.id) && !this.#committedVoters.has(this.#identity.id))
          || !this.#hasReachableQuorum()) return undefined;
        this.#term += 1;
        this.#votedFor = this.#identity.id;
        this.#leaderId = undefined;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
        await this.#persistElectionState();
        return {
          term: this.#term,
          voters: new Set(this.#voters),
          committedVoters: new Set(this.#committedVoters),
        };
      });
      if (!election) return;

      const votes = new Set<string>([this.#identity.id]);
      const peers = this.nodes().filter((node) => node.id !== this.#identity.id
        && (election.voters.has(node.id) || election.committedVoters.has(node.id))
        && node.roles.includes("master"));
      await Promise.all(peers.map(async (node) => {
        const request: VoteRequest = {
          type: "request-vote",
          cluster_name: this.clusterName,
          ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
          term: election.term,
          candidate: this.localNode,
          last_log_position: this.#replicationLog?.position() ?? 0,
          last_log_hash: this.#replicationLog?.hash() ?? EMPTY_EVENT_LOG_HASH,
          committed_voters: [...election.committedVoters].sort(),
          voters: [...election.voters].sort(),
        };
        try {
          const response = await sendJsonLine({ host: node.host, port: node.port }, request, REQUEST_TIMEOUT_MS, this.#transportTls);
          if (!isVoteResponse(response) || response.cluster_name !== this.clusterName) return;
          await this.#stateMutex.runExclusive(async () => {
            if (response.term > this.#term) {
              this.#term = response.term;
              this.#votedFor = undefined;
              this.#leaderId = undefined;
              this.#lastLeaderContactAt = Date.now();
              this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
              await this.#persistElectionState();
              return;
            }
            if (response.term === election.term && response.vote_granted) votes.add(node.id);
          });
        } catch {
          // A voter that cannot be reached does not contribute a vote.
        }
      }));

      const hasElectionQuorum = await this.#stateMutex.runExclusive(async () => {
        const configurationsMatch = sameStringSet(election.voters, this.#voters)
          && sameStringSet(election.committedVoters, this.#committedVoters);
        return this.#term === election.term
          && configurationsMatch
          && votingConfigurationHasQuorum(votes, this.#voters)
          && votingConfigurationHasQuorum(votes, this.#committedVoters);
      });
      if (!hasElectionQuorum) return;

      const log = this.#replicationLog;
      const committedPosition = log?.position() ?? 0;
      if (log) await log.commit(committedPosition);

      const becameLeader = await this.#stateMutex.runExclusive(async () => {
        const configurationsMatch = sameStringSet(election.voters, this.#voters)
          && sameStringSet(election.committedVoters, this.#committedVoters);
        const hasQuorum = votingConfigurationHasQuorum(votes, this.#voters)
          && votingConfigurationHasQuorum(votes, this.#committedVoters);
        if (this.#term !== election.term || !configurationsMatch || !hasQuorum) return false;
        this.#leaderId = this.#identity.id;
        this.#lastQuorumAt = Date.now();
        this.#votedFor = this.#identity.id;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
        for (const voter of votes) {
          const active = this.#activeNodes.get(voter);
          if (active) this.#activeNodes.set(voter, { ...active, lastSeenAt: Date.now(), term: election.term, leaderId: this.#identity.id });
        }
        await this.#persistElectionState();
        return true;
      });
      if (becameLeader) {
        await this.#announceCoordinator();
        if (log && committedPosition > 0) await this.commitReplicatedEvents(committedPosition);
      }
    } finally {
      this.#electionRunning = false;
    }
  }

  async #announceCoordinator(timeoutMs = REQUEST_TIMEOUT_MS): Promise<Set<string>> {
    if (this.#leaderId !== this.#identity.id) return new Set();
    const request: MembershipRequest = {
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      term: this.#term,
      leader_id: this.#identity.id,
      voters: [...this.#voters].sort(),
      committed_voters: [...this.#committedVoters].sort(),
      voting_config_exclusions: this.votingConfigExclusions,
      sender: this.localNode,
      known_nodes: this.nodes(),
    };
    const peers = this.nodes().filter((node) => node.id !== this.#identity.id);
    const acknowledgements = await Promise.all(peers.map(async (node) => {
      try {
        const response = await sendMembershipRequest({ host: node.host, port: node.port }, request, timeoutMs, this.#transportTls);
        const sameVoters = response.voters.length === request.voters.length
          && request.voters.every((voter) => response.voters.includes(voter));
        const responseCommittedVoters = response.committed_voters ?? response.voters;
        const requestCommittedVoters = request.committed_voters ?? request.voters;
        const sameCommittedVoters = responseCommittedVoters.length === requestCommittedVoters.length
          && requestCommittedVoters.every((voter) => responseCommittedVoters.includes(voter));
        const sameExclusions = JSON.stringify(response.voting_config_exclusions) === JSON.stringify(request.voting_config_exclusions);
        if (response.error
          || response.sender.id !== node.id
          || response.term !== request.term
          || response.leader_id !== request.leader_id
          || !sameVoters
          || !sameCommittedVoters
          || !sameExclusions) return undefined;
        return response.sender.roles.includes("master")
          && (this.#voters.has(node.id) || this.#committedVoters.has(node.id)) ? node.id : undefined;
      } catch {
        // Peers that cannot be reached receive the coordinator on a later heartbeat.
        return undefined;
      }
    }));
    return new Set(acknowledgements.filter((nodeId): nodeId is string => nodeId !== undefined));
  }

  async #confirmVotingConfiguration(timeoutMs = REQUEST_TIMEOUT_MS): Promise<void> {
    const acknowledgements = await this.#announceCoordinator(timeoutMs);
    if (this.#voters.has(this.#identity.id) || this.#committedVoters.has(this.#identity.id)) acknowledgements.add(this.#identity.id);
    if (!votingConfigurationHasQuorum(acknowledgements, this.#committedVoters)
      || !votingConfigurationHasQuorum(acknowledgements, this.#voters)) {
      throw new ApiError(503, "master_not_discovered_exception", "the voting configuration was not acknowledged by majorities of both configurations");
    }
  }

  async #maybeStartElection(): Promise<void> {
    if (this.#closed || this.#electionRunning || Date.now() < this.#nextElectionAt) return;
    if (!this.#roles.includes("master")
      || (!this.#voters.has(this.#identity.id) && !this.#committedVoters.has(this.#identity.id))
      || !this.#hasReachableQuorum()) return;
    if (this.#leaderId === this.#identity.id && this.#hasQuorum()) return;
    await this.#startElection();
  }

  async #recordPeerCheck(
    nodeId: string,
    succeeded: boolean,
    leaderIdAtStart: string | undefined,
    termAtStart: number,
    immediateFailure: boolean,
  ): Promise<void> {
    if (nodeId === this.#identity.id) return;
    await this.#stateMutex.runExclusive(async () => {
      if (this.#closed || this.#term !== termAtStart) return;
      if (leaderIdAtStart === this.#identity.id && this.#leaderId === this.#identity.id) {
        if (succeeded) {
          this.#followerCheckFailures.delete(nodeId);
          return;
        }
        const failures = immediateFailure
          ? this.#faultDetectionSettings.followerCheckRetryCount
          : (this.#followerCheckFailures.get(nodeId) ?? 0) + 1;
        if (failures >= this.#faultDetectionSettings.followerCheckRetryCount) {
          this.#followerCheckFailures.delete(nodeId);
          this.#activeNodes.delete(nodeId);
        } else {
          this.#followerCheckFailures.set(nodeId, failures);
        }
        return;
      }
      if (leaderIdAtStart !== undefined
        && leaderIdAtStart !== this.#identity.id
        && nodeId === leaderIdAtStart
        && this.#leaderId === leaderIdAtStart) {
        if (succeeded) {
          this.#leaderCheckFailures = 0;
          return;
        }
        this.#leaderCheckFailures += 1;
        if (this.#leaderCheckFailures >= this.#faultDetectionSettings.leaderCheckRetryCount) {
          this.#leaderCheckFailures = 0;
          this.#leaderId = undefined;
          this.#lastLeaderContactAt = Date.now();
          this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
          await this.#persistElectionState();
        }
      }
    });
  }

  #collectMetrics(): ClusterNodeMetrics {
    const sampledAt = Date.now();
    if (this.#cachedMetrics && sampledAt - this.#cachedMetricsAt < NODE_METRICS_CACHE_MS) {
      return {
        ...this.#cachedMetrics,
        loadAverage: [
          this.#cachedMetrics.loadAverage[0],
          this.#cachedMetrics.loadAverage[1],
          this.#cachedMetrics.loadAverage[2],
        ],
      };
    }
    const now = process.hrtime.bigint();
    const elapsedMicroseconds = Math.max(1, Number(now - this.#lastCpuSampleAt) / 1_000);
    const cpuUsage = process.cpuUsage(this.#lastCpuUsage);
    this.#lastCpuUsage = process.cpuUsage();
    this.#lastCpuSampleAt = now;

    const systemMemory = totalmem();
    const constrainedMemory = process.constrainedMemory();
    const totalMemory = constrainedMemory > 0 ? Math.min(systemMemory, constrainedMemory) : systemMemory;
    const freeMemory = Math.min(totalMemory, process.availableMemory());
    const loads = loadavg();
    const heap = getHeapStatistics();
    const memory = process.memoryUsage();
    const dataPath = dirname(this.#identityPath);
    const fileSystem = statfsSync(dataPath);
    const metrics: ClusterNodeMetrics = {
      heapPercent: Math.round(memory.heapUsed / heap.heap_size_limit * 100),
      ramPercent: totalMemory === 0 ? 0 : Math.round((totalMemory - freeMemory) / totalMemory * 100),
      cpuPercent: Math.min(100, Math.round((cpuUsage.user + cpuUsage.system) / elapsedMicroseconds / availableParallelism() * 100)),
      loadAverage: [loads[0] ?? 0, loads[1] ?? 0, loads[2] ?? 0],
      heapUsedBytes: memory.heapUsed,
      heapCommittedBytes: memory.heapTotal,
      heapMaxBytes: heap.heap_size_limit,
      residentBytes: memory.rss,
      memoryTotalBytes: totalMemory,
      memoryFreeBytes: freeMemory,
      cpuTotalMillis: (this.#lastCpuUsage.user + this.#lastCpuUsage.system) / 1_000,
      uptimeMillis: Math.floor(process.uptime() * 1_000),
      availableProcessors: availableParallelism(),
      runtimeVersion: process.version,
      v8Version: process.versions.v8,
      osType: osType(),
      osRelease: release(),
      cpuArchitecture: osArch(),
      dataPath,
      fsTotalBytes: fileSystem.blocks * fileSystem.bsize,
      fsFreeBytes: fileSystem.bfree * fileSystem.bsize,
      fsAvailableBytes: fileSystem.bavail * fileSystem.bsize,
    };
    this.#cachedMetrics = metrics;
    this.#cachedMetricsAt = sampledAt;
    return {
      ...metrics,
      loadAverage: [metrics.loadAverage[0], metrics.loadAverage[1], metrics.loadAverage[2]],
    };
  }

  #pruneInactiveNodes(): void {
    const now = Date.now();
    for (const [id, active] of this.#activeNodes) {
      if (now - active.lastSeenAt > this.#followerCheckFailureWindowMs()) this.#activeNodes.delete(id);
    }
    for (const [id, candidate] of this.#candidates) {
      if (now - candidate.discoveredAt > 60_000 && !this.#activeNodes.has(id)) this.#candidates.delete(id);
    }
  }

  #rememberCandidate(node: ClusterNodeInfo): void {
    if (node.id === this.#identity.id || node.port < 1 || node.port > 65_535) return;
    const address = { host: node.host, port: node.port };
    this.#candidates.set(node.id, { node, address, discoveredAt: Date.now() });
  }

  async #adoptClusterUuid(value: string): Promise<void> {
    if (this.#identity.clusterUuid) return;
    this.#identity = { ...this.#identity, clusterUuid: value };
    await this.#persistIdentity();
  }

  async #handleMembershipRequest(request: MembershipRequest): Promise<MembershipResponse> {
    let nextVoters: Set<string> | undefined;
    let exclusions: VotingConfigExclusion[] = [];
    await this.#stateMutex.runExclusive(async () => {
      if (request.cluster_name !== this.clusterName) {
        exclusions = [];
        return;
      }
      if (request.cluster_uuid && this.clusterUuid && request.cluster_uuid !== this.clusterUuid) {
        exclusions = [];
        return;
      }
      if (!this.clusterUuid && request.cluster_uuid) await this.#adoptClusterUuid(request.cluster_uuid);
      if (isNodeInfo(request.sender) && request.sender.id !== this.#identity.id) {
        this.#rememberCandidate(request.sender);
        this.#followerCheckFailures.delete(request.sender.id);
        this.#activeNodes.set(request.sender.id, {
          node: request.sender,
          lastSeenAt: Date.now(),
          term: request.term,
          ...(request.leader_id ? { leaderId: request.leader_id } : {}),
        });
      }
      for (const node of request.known_nodes) {
        if (isNodeInfo(node)) this.#rememberCandidate(node);
      }
      await this.#adoptMembershipState(
        request.term,
        request.leader_id,
        request.voters,
        request.committed_voters ?? request.voters,
        request.voting_config_exclusions,
        request.sender.id,
      );
      if (this.#leaderId === this.#identity.id
        && this.#hasQuorum()
        && request.sender.roles.includes("master")
        && !this.#votingConfigExclusions.some((exclusion) => this.#matchesExcludedNode(exclusion, request.sender, request.sender.id))
        && !this.#voters.has(request.sender.id)) {
        const log = this.#replicationLog;
        const senderLogIsCurrent = request.sender.logPosition === (log?.committedPosition() ?? 0)
          && request.sender.logHash === (log?.committedHash() ?? EMPTY_EVENT_LOG_HASH)
          && request.sender.lastLogPosition === (log?.position() ?? 0)
          && request.sender.lastLogHash === (log?.hash() ?? EMPTY_EVENT_LOG_HASH);
        if (senderLogIsCurrent) {
          nextVoters = new Set(this.#voters);
          nextVoters.add(request.sender.id);
          exclusions = this.votingConfigExclusions;
        }
      }
    });
    if (request.cluster_name !== this.clusterName) return this.#membershipResponse(`cluster name mismatch [${request.cluster_name}]`);
    if (request.cluster_uuid && this.clusterUuid && request.cluster_uuid !== this.clusterUuid) {
      return this.#membershipResponse("cluster UUID mismatch");
    }
    if (nextVoters) {
      try {
        await this.#transitionVotingConfiguration(nextVoters, exclusions, REQUEST_TIMEOUT_MS);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        return this.#membershipResponse(message);
      }
    }
    const localKeyId = this.localNode.inferenceEncryptionKeyId;
    let inferenceKey: { key: Buffer; generationId?: string } | undefined;
    if (this.#transportTls
      && this.masterNodeId === this.#identity.id
      && this.#hasQuorum()
      && request.sender.id !== this.#identity.id
      && !this.#inferenceEncryptionKeyProvider?.hasPendingRotation()
      && localKeyId !== undefined
      && request.sender.inferenceEncryptionKeyId !== localKeyId) {
      inferenceKey = this.#inferenceEncryptionKeyProvider?.getState();
    }
    return this.#stateMutex.runExclusive(async () => this.#membershipResponse(undefined, inferenceKey));
  }

  async #handleReplicationRequest(request: ReplicationRequest): Promise<ReplicationResponse> {
    const adapter = this.#replicationLog;
    const logState = () => ({
      position: adapter?.position() ?? 0,
      log_hash: adapter?.hash() ?? EMPTY_EVENT_LOG_HASH,
      committed_position: adapter?.committedPosition() ?? 0,
      committed_hash: adapter?.committedHash() ?? EMPTY_EVENT_LOG_HASH,
    });
    const response = (ok: boolean, extra: Partial<ReplicationResponse> = {}): ReplicationResponse => ({
      type: "replication-response",
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      ...logState(),
      ok,
      ...extra,
    });
    if (request.cluster_name !== this.clusterName) {
      return response(false, { error: "cluster name mismatch" });
    }
    if (request.cluster_uuid && this.clusterUuid && request.cluster_uuid !== this.clusterUuid) {
      return response(false, { error: "cluster UUID mismatch" });
    }
    if (!this.clusterUuid && request.cluster_uuid) {
      await this.#stateMutex.runExclusive(() => this.#adoptClusterUuid(request.cluster_uuid!));
    }
    if (!adapter) {
      return response(false, { error: "replication log is unavailable" });
    }
    if (request.type === "read-event") {
      const entry = request.sequence < adapter.committedPosition() ? adapter.read(request.sequence) : undefined;
      if (!entry && request.sequence < adapter.checkpointPosition()) {
        const position = adapter.checkpointPosition();
        const chunk = await adapter.readCheckpointChunk(position, 0, 1);
        return chunk ? response(true, { checkpoint_position: position, checkpoint_hash: chunk.hash }) : response(false);
      }
      return response(entry !== undefined, entry ? { entry } : {});
    }
    if (request.type === "read-events") {
      if (request.sequence < adapter.checkpointPosition()) {
        const position = adapter.checkpointPosition();
        const chunk = await adapter.readCheckpointChunk(position, 0, 1);
        return chunk ? response(true, { checkpoint_position: position, checkpoint_hash: chunk.hash }) : response(false);
      }
      const batchSize = Math.max(1, Math.min(MAX_EVENT_LOG_BATCH_ENTRIES, request.batch_size ?? MAX_EVENT_LOG_BATCH_ENTRIES));
      const end = Math.min(adapter.committedPosition(), request.sequence + batchSize);
      const entries: EventLogEntry[] = [];
      let bytes = 0;
      for (let sequence = request.sequence; sequence < end; sequence += 1) {
        const entry = adapter.read(sequence);
        if (!entry) break;
        const entryBytes = Buffer.byteLength(JSON.stringify(entry), "utf8");
        if (entries.length > 0 && bytes + entryBytes > MAX_EVENT_LOG_BATCH_BYTES) break;
        entries.push(entry);
        bytes += entryBytes;
        if (bytes >= MAX_EVENT_LOG_BATCH_BYTES) break;
      }
      return response(entries.length > 0, entries.length > 0 ? { entries } : {});
    }
    if (request.type === "read-checkpoint") {
      const offset = request.checkpoint_offset;
      if (offset === undefined) return response(false);
      const chunk = await adapter.readCheckpointChunk(request.sequence, offset, 512 * 1024);
      return chunk ? response(true, {
        checkpoint_position: request.sequence,
        checkpoint_hash: chunk.hash,
        checkpoint_size: chunk.total,
        checkpoint_offset: offset,
        checkpoint_data: chunk.bytes.toString("base64"),
      }) : response(false);
    }
    if (request.type === "propose-event") {
      if (request.term !== this.#term || this.#leaderId !== this.#identity.id) {
        return response(false, { error: "event proposals must be sent to the current coordinator", error_type: "master_not_discovered_exception", status_code: 503 });
      }
      const sender = this.nodeById(request.sender.id);
      if (!sender || sender.transportAddress !== request.sender.transportAddress || !hasDataRole(sender.roles)) {
        return response(false, { error: "event proposal sender is not an active data node", error_type: "cluster_block_exception", status_code: 403 });
      }
      if (!request.event || !request.expected_hash || request.sequence !== adapter.committedPosition()
        || request.expected_hash !== adapter.committedHash()) {
        return response(false, { error: "event proposal is based on a stale committed log position", error_type: "version_conflict_engine_exception", status_code: 409 });
      }
      const requirement = this.#dataReplicationRequirementProvider?.(request.event);
      if (request.event.type !== "import-dangling-index"
        && (!requirement?.primaryAssigned || requirement.primaryNodeId !== sender.id)) {
        return response(false, { error: "event proposal sender does not own the primary shard", error_type: "cluster_block_exception", status_code: 403 });
      }
      try {
        const proposedSequence = await adapter.appendProposed(request.event, request.sequence, request.expected_hash);
        return response(true, { proposed_sequence: proposedSequence });
      } catch (error) {
        return response(false, {
          error: error instanceof Error ? error.message : String(error),
          ...(error instanceof ApiError ? { error_type: error.type, status_code: error.statusCode } : {}),
        });
      }
    }
    if (request.term !== this.#term || this.#leaderId !== request.sender.id) {
      return response(false, { error: "replication sender is not the current coordinator" });
    }
    try {
      if (request.type === "stage-inference-key") {
        const key = Buffer.from(request.inference_key ?? "", "base64url");
        if (!request.key_generation_id || key.length !== 32 || !this.#inferenceEncryptionKeyProvider) {
          throw new Error("inference encryption key stage request is incomplete");
        }
        await this.#inferenceEncryptionKeyProvider.stage(request.key_generation_id, key);
        return response(true);
      }
      if (request.type === "abort-inference-key") {
        if (!request.key_generation_id || !this.#inferenceEncryptionKeyProvider) {
          throw new Error("inference encryption key abort request is incomplete");
        }
        await this.#inferenceEncryptionKeyProvider.abort(request.key_generation_id);
        return response(true);
      }
      if (request.type === "install-inference-key") {
        const key = Buffer.from(request.inference_key ?? "", "base64url");
        if (key.length !== 32 || !this.#inferenceEncryptionKeyProvider) {
          throw new Error("inference encryption key synchronization request is incomplete");
        }
        await this.#inferenceEncryptionKeyProvider.install(request.key_generation_id, key);
        return response(true);
      }
      if (request.type === "replicate-event") {
        if (!request.entry || request.entry.sequence !== request.sequence) {
          throw new Error("replicated event entry is missing or out of sequence");
        }
        await adapter.prepare(request.entry);
        const entryHash = adapter.read(request.sequence)?.hash;
        if (entryHash !== request.entry.hash) throw new Error("replicated event does not match the prepared log entry");
        return response(true, { entry_hash: entryHash });
      }
      if (request.type === "commit-events") {
        const expectedHash = request.sequence === 0 ? EMPTY_EVENT_LOG_HASH : adapter.read(request.sequence - 1)?.hash;
        if (!request.commit_hash || request.commit_hash !== expectedHash) {
          throw new Error("commit position does not match the local event log");
        }
        await adapter.commit(request.sequence);
        return response(true);
      }
      await adapter.abort(request.sequence);
      return response(true);
    } catch (error) {
      return response(false, { error: error instanceof Error ? error.message : String(error) });
    }
  }

  async #syncFromPeer(address: HostAddress, targetPosition: number): Promise<void> {
    const adapter = this.#replicationLog;
    if (!adapter || targetPosition <= adapter.committedPosition()) return;
    try {
      await adapter.abort(adapter.committedPosition());
    } catch {
      return;
    }
    while (!this.#closed && adapter.position() < targetPosition) {
      const sequence = adapter.position();
      const request: ReplicationRequest = {
        type: "read-events",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence,
        batch_size: Math.min(MAX_EVENT_LOG_BATCH_ENTRIES, targetPosition - sequence),
      };
      try {
        const response = await sendJsonLine(address, request, SOCKET_TIMEOUT_MS, this.#transportTls);
        if (!isReplicationResponse(response)
          || !response.ok
          || response.cluster_name !== this.clusterName
          || (response.cluster_uuid && this.clusterUuid && response.cluster_uuid !== this.clusterUuid)
          || response.committed_position <= sequence) return;
        if (response.checkpoint_position !== undefined && response.checkpoint_hash !== undefined) {
          if (response.checkpoint_position <= sequence || response.checkpoint_position > response.committed_position) return;
          const leader = this.#leaderId ? this.nodeById(this.#leaderId) : undefined;
          if (!leader || leader.host !== address.host || leader.port !== address.port) return;
          const checkpoint = await this.#downloadCheckpoint(address, response.checkpoint_position, response.checkpoint_hash);
          if (!checkpoint) return;
          await adapter.installCheckpoint(checkpoint);
          continue;
        }
        const entries = response.entries;
        if (!entries?.length || entries.length > request.batch_size! || entries[0]!.sequence !== sequence
          || entries.some((entry, index) => entry.sequence !== sequence + index)
          || sequence + entries.length > targetPosition) return;
        if (adapter.prepareBatch) await adapter.prepareBatch(entries);
        else for (const entry of entries) await adapter.prepare(entry);
      } catch {
        return;
      }
    }
    if (adapter.committedPosition() >= targetPosition) return;
    if (adapter.position() < targetPosition) return;
    try {
      await adapter.commit(targetPosition);
    } catch {
      return;
    }
  }

  async #downloadCheckpoint(address: HostAddress, position: number, hash: string): Promise<EventLogCheckpoint | undefined> {
    const decoder = new EventLogCheckpointDecoder();
    let offset = 0;
    let total: number | undefined;
    while (!this.#closed && (total === undefined || offset < total)) {
      const request: ReplicationRequest = {
        type: "read-checkpoint",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence: position,
        checkpoint_offset: offset,
      };
      const response = await sendJsonLine(address, request, SOCKET_TIMEOUT_MS, this.#transportTls);
      if (!isReplicationResponse(response) || !response.ok || response.cluster_name !== this.clusterName
        || response.cluster_uuid && this.clusterUuid && response.cluster_uuid !== this.clusterUuid
        || response.committed_position < position || response.checkpoint_position !== position
        || response.checkpoint_hash !== hash || response.checkpoint_offset !== offset
        || response.checkpoint_size === undefined
        || total !== undefined && response.checkpoint_size !== total || response.checkpoint_data === undefined) return undefined;
      total = response.checkpoint_size;
      const bytes = Buffer.from(response.checkpoint_data, "base64");
      if (bytes.length !== Math.min(512 * 1024, total - offset)) return undefined;
      decoder.push(bytes);
      offset += bytes.length;
    }
    if (total === undefined || offset !== total) return undefined;
    const checkpoint = decoder.finish();
    return checkpoint.position === position && checkpoint.hash === hash ? checkpoint : undefined;
  }

  #handleConnection(socket: Socket): void {
    socket.setTimeout(SOCKET_TIMEOUT_MS, () => socket.destroy());
    let initialBytes = Buffer.alloc(0);
    const inspectProtocol = (chunk: Buffer): void => {
      initialBytes = initialBytes.length === 0 ? Buffer.from(chunk) : Buffer.concat([initialBytes, chunk]);
      if (initialBytes[0] === 0x45 && initialBytes.length < 2) return;
      socket.off("data", inspectProtocol);
      if (initialBytes[0] === 0x45) {
        if (initialBytes[1] !== 0x53) {
          socket.destroy();
          return;
        }
        handleElasticsearchTransportConnection(socket, initialBytes, {
          clusterName: this.clusterName,
          ...(this.clusterUuid ? { clusterUuid: this.clusterUuid } : {}),
          coordinationTerm: this.#term,
          ...(this.masterNodeId ? { masterNodeId: this.masterNodeId } : {}),
          localNode: this.localNode,
          ephemeralId: this.#ephemeralId,
          ...(this.#nativeTransportMetadataProvider ? { metadataProvider: this.#nativeTransportMetadataProvider } : {}),
          ...(this.#nativeTransportActionHandler ? { actionHandler: this.#nativeTransportActionHandler } : {}),
        });
        return;
      }
      this.#handleJsonLineConnection(socket, initialBytes);
    };
    socket.on("data", inspectProtocol);
  }

  #handleJsonLineConnection(socket: Socket, initialBytes: Buffer): void {
    socket.setTimeout(SOCKET_TIMEOUT_MS, () => socket.destroy());
    const decoder = new StringDecoder("utf8");
    let buffer = decoder.write(initialBytes);
    const handleChunk = (chunk: Buffer): void => {
      buffer += decoder.write(chunk);
      if (Buffer.byteLength(buffer, "utf8") > MAX_MESSAGE_BYTES) {
        socket.destroy();
        return;
      }
      const lineEnd = buffer.indexOf("\n");
      if (lineEnd < 0) return;
      socket.pause();
      try {
        const parsed: unknown = JSON.parse(buffer.slice(0, lineEnd));
        if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("membership request must be an object");
        const request = parsed as Record<string, unknown>;
        if (request.type === "request-vote"
          && typeof request.cluster_name === "string"
          && Number.isSafeInteger(request.term)
          && isNodeInfo(request.candidate)
          && Number.isSafeInteger(request.last_log_position)
          && typeof request.last_log_hash === "string"
          && /^[a-f0-9]{64}$/.test(request.last_log_hash)
          && (request.committed_voters === undefined
            || Array.isArray(request.committed_voters) && request.committed_voters.every((voter) => typeof voter === "string"))
          && Array.isArray(request.voters)
          && request.voters.every((voter) => typeof voter === "string")) {
          void this.#handleVoteRequest(request as unknown as VoteRequest)
            .then((response) => socket.end(`${JSON.stringify(response)}\n`))
            .catch(() => socket.destroy());
          return;
        }
        if ((request.type === "replicate-event"
          || request.type === "propose-event"
          || request.type === "read-event"
          || request.type === "read-events"
          || request.type === "read-checkpoint"
          || request.type === "commit-events"
          || request.type === "abort-events"
          || request.type === "stage-inference-key"
          || request.type === "abort-inference-key"
          || request.type === "install-inference-key")
          && typeof request.cluster_name === "string"
          && Number.isSafeInteger(request.term)
          && isNodeInfo(request.sender)
          && Number.isSafeInteger(request.sequence)
          && (request.sequence as number) >= 0
          && (request.type === "stage-inference-key"
            ? typeof request.key_generation_id === "string"
              && /^[0-9a-f-]{36}$/i.test(request.key_generation_id)
              && typeof request.inference_key === "string"
              && /^[A-Za-z0-9_-]{43}$/.test(request.inference_key)
            : request.type === "abort-inference-key"
              ? typeof request.key_generation_id === "string" && /^[0-9a-f-]{36}$/i.test(request.key_generation_id)
              : request.type === "install-inference-key"
                ? (request.key_generation_id === undefined || typeof request.key_generation_id === "string" && /^[0-9a-f-]{36}$/i.test(request.key_generation_id))
                  && typeof request.inference_key === "string" && /^[A-Za-z0-9_-]{43}$/.test(request.inference_key)
              : request.type === "read-checkpoint"
                ? Number.isSafeInteger(request.checkpoint_offset) && (request.checkpoint_offset as number) >= 0
              : request.type === "read-event"
            || (request.type === "read-events"
              && (request.batch_size === undefined || Number.isSafeInteger(request.batch_size)
                && (request.batch_size as number) >= 1 && (request.batch_size as number) <= MAX_EVENT_LOG_BATCH_ENTRIES))
            || request.type === "abort-events"
            || (request.type === "commit-events"
              ? typeof request.commit_hash === "string" && /^[a-f0-9]{64}$/.test(request.commit_hash)
              : request.type === "propose-event"
                ? typeof request.expected_hash === "string"
                  && /^[a-f0-9]{64}$/.test(request.expected_hash)
                  && isStoreEvent(request.event)
                : isEventLogEntry(request.entry) && request.entry.sequence === request.sequence))) {
          void this.#trackTransportRequest(this.#handleReplicationRequest(request as unknown as ReplicationRequest))
            .then((replicationResponse) => socket.end(`${JSON.stringify(replicationResponse)}\n`))
            .catch(() => socket.destroy());
          return;
        }
        const membership = request as Partial<MembershipRequest>;
        if (typeof membership.cluster_name !== "string"
          || !Number.isSafeInteger(membership.term)
          || !Array.isArray(membership.voters)
          || membership.voters.some((voter) => typeof voter !== "string")
          || membership.committed_voters !== undefined
            && (!Array.isArray(membership.committed_voters) || membership.committed_voters.some((voter) => typeof voter !== "string"))
          || !Array.isArray(membership.voting_config_exclusions)
          || membership.voting_config_exclusions.some((exclusion) => !isVotingConfigExclusion(exclusion))
          || (membership.leader_id !== undefined && typeof membership.leader_id !== "string")
          || !isNodeInfo(membership.sender)
          || !Array.isArray(membership.known_nodes)) {
          throw new Error("membership request is incomplete");
        }
        void this.#trackTransportRequest(this.#handleMembershipRequest(membership as MembershipRequest))
          .then((response) => socket.end(`${JSON.stringify(response)}\n`))
          .catch(() => socket.destroy());
      } catch {
        socket.destroy();
      }
    };
    socket.on("data", handleChunk);
    handleChunk(Buffer.alloc(0));
  }

  async #heartbeat(): Promise<void> {
    if (this.#closed || this.#heartbeatRunning) return;
    this.#heartbeatRunning = true;
    try {
      this.#pruneInactiveNodes();
      const targets = new Map<string, { address: HostAddress; nodeId?: string }>();
      const addTarget = (address: HostAddress, nodeId?: string): void => {
        const key = `${address.host}:${address.port}`;
        const existing = targets.get(key);
        const resolvedNodeId = nodeId ?? existing?.nodeId;
        targets.set(key, {
          address,
          ...(resolvedNodeId === undefined ? {} : { nodeId: resolvedNodeId }),
        });
      };
      for (const seed of this.#seedAddresses) addTarget(seed);
      for (const candidate of this.#candidates.values()) {
        addTarget(candidate.address, candidate.node.id);
      }
      for (const active of this.#activeNodes.values()) {
        addTarget({ host: active.node.host, port: active.node.port }, active.node.id);
      }
      const leaderIdAtStart = this.#leaderId;
      const termAtStart = this.#term;
      const request: MembershipRequest = {
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        ...(this.#leaderId ? { leader_id: this.#leaderId } : {}),
        voters: [...this.#voters].sort(),
        committed_voters: [...this.#committedVoters].sort(),
        voting_config_exclusions: this.votingConfigExclusions,
        sender: this.localNode,
        known_nodes: this.nodes(),
      };
      await Promise.all([...targets.values()].map(async ({ address, nodeId }) => {
        if (address.host === this.#advertiseHost && address.port === this.#port) return;
        let checkedNodeId = nodeId;
        let checkSucceeded = false;
        let immediateFailure = false;
        try {
          const response = await sendMembershipRequest(address, request, this.#peerCheckTimeoutMs(nodeId), this.#transportTls);
          checkedNodeId = nodeId ?? response.sender.id;
          const clusterMatches = response.cluster_name === this.clusterName
            && !(response.cluster_uuid && this.clusterUuid && response.cluster_uuid !== this.clusterUuid)
            && (nodeId === undefined || response.sender.id === nodeId);
          const leaderCheckMatches = leaderIdAtStart === undefined
            || leaderIdAtStart === this.#identity.id
            || checkedNodeId !== leaderIdAtStart
            || response.term === termAtStart && response.leader_id === leaderIdAtStart;
          checkSucceeded = !response.error && clusterMatches && leaderCheckMatches;
          if (response.inference_encryption_key !== undefined) {
            const key = Buffer.from(response.inference_encryption_key, "base64url");
            if (key.length !== 32 || !this.#inferenceEncryptionKeyProvider) {
              throw new Error("cluster coordinator returned an invalid inference encryption key");
            }
            await this.#inferenceEncryptionKeyProvider.install(response.inference_key_generation_id, key);
          }
          await this.#stateMutex.runExclusive(async () => {
            if (response.error || response.cluster_name !== this.clusterName) return;
            if (response.cluster_uuid && this.clusterUuid && response.cluster_uuid !== this.clusterUuid) return;
            if (!this.clusterUuid && response.cluster_uuid) await this.#adoptClusterUuid(response.cluster_uuid);
            if (response.sender.id !== this.#identity.id) {
              this.#rememberCandidate(response.sender);
              this.#activeNodes.set(response.sender.id, {
                node: response.sender,
                lastSeenAt: Date.now(),
                term: response.term,
                ...(response.leader_id ? { leaderId: response.leader_id } : {}),
              });
            }
            for (const node of response.nodes) {
              if (isNodeInfo(node)) this.#rememberCandidate(node);
            }
            await this.#adoptMembershipState(
              response.term,
              response.leader_id,
              response.voters,
              response.committed_voters ?? response.voters,
              response.voting_config_exclusions,
              response.sender.id,
            );
            if (response.term === this.#term
              && response.sender.id === this.#leaderId
              && response.sender.id === response.leader_id
              && response.sender.roles.includes("master")) {
              const authoritativeNodeIds = new Set(response.nodes.filter(isNodeInfo).map((node) => node.id));
              authoritativeNodeIds.add(response.sender.id);
              for (const activeNodeId of this.#activeNodes.keys()) {
                if (activeNodeId === this.#identity.id || authoritativeNodeIds.has(activeNodeId)) continue;
                this.#activeNodes.delete(activeNodeId);
                this.#followerCheckFailures.delete(activeNodeId);
              }
            }
          });
          if (response.sender.logPosition > (this.#replicationLog?.committedPosition() ?? 0)) {
            await this.#syncFromPeer(address, response.sender.logPosition);
          }
        } catch (error) {
          immediateFailure = isImmediateTransportDisconnect(error);
          // A failed heartbeat leaves the candidate available for a later retry.
        }
        if (checkedNodeId) {
          await this.#recordPeerCheck(checkedNodeId, checkSucceeded, leaderIdAtStart, termAtStart, immediateFailure);
        }
      }));
      if (this.#leaderId === this.#identity.id) {
        await this.#stateMutex.runExclusive(async () => {
          if (this.#hasQuorum()) {
            this.#lastQuorumAt = Date.now();
          } else if (Date.now() - this.#lastQuorumAt >= 5_000) {
            this.#leaderId = undefined;
            this.#lastLeaderContactAt = Date.now();
            this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
            await this.#persistElectionState();
          }
        });
      }
      if (this.#leaderId === this.#identity.id && !sameStringSet(this.#voters, this.#committedVoters)) {
        try {
          await this.#transitionVotingConfiguration(new Set(this.#voters), this.votingConfigExclusions, REQUEST_TIMEOUT_MS);
        } catch {
          // Keep the accepted configuration durable and retry publication on the next heartbeat.
        }
      }
      await this.#maybeStartElection();
    } finally {
      this.#heartbeatRunning = false;
      this.#scheduleHeartbeat();
    }
  }
}
