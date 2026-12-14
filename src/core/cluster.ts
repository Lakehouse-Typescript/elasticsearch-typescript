import { randomUUID } from "node:crypto";
import { statfsSync } from "node:fs";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { arch as osArch, availableParallelism, freemem, loadavg, release, totalmem, type as osType } from "node:os";
import { dirname, join } from "node:path";
import { createServer as createNetServer, connect as netConnect, type Server as NetServer, type Socket } from "node:net";
import { createServer as createTlsServer, connect as tlsConnect, type Server as TlsServer, type TLSSocket } from "node:tls";
import { getHeapStatistics } from "node:v8";
import { ApiError } from "./errors.js";
import { AsyncMutex } from "./mutex.js";
import { EMPTY_EVENT_LOG_HASH, type EventLogEntry } from "./storage.js";
import type { ShardAllocationAssignment, ShardPrimaryTermUpdate, StoreEvent } from "./types.js";

const HEARTBEAT_INTERVAL_MS = 1_000;
const PEER_TIMEOUT_MS = 5_000;
const REQUEST_TIMEOUT_MS = 1_500;
const MAX_MESSAGE_BYTES = 128 * 1024 * 1024;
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
  roles: string[];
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
  prepare(entry: EventLogEntry): Promise<void>;
  appendProposed(event: StoreEvent, expectedPosition: number, expectedHash: string): Promise<number>;
  commit(position: number): Promise<void>;
  abort(position: number): Promise<void>;
}

export interface DataReplicationRequirement {
  primaryAssigned: boolean;
  primaryNodeId?: string;
  nodeIds: string[];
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
  voters: string[];
  votingConfigExclusions?: VotingConfigExclusion[];
}

interface HostAddress {
  host: string;
  port: number;
}

interface MembershipRequest {
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  leader_id?: string;
  voters: string[];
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
  voting_config_exclusions: VotingConfigExclusion[];
  sender: ClusterNodeInfo;
  nodes: ClusterNodeInfo[];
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
  type: "replicate-event" | "propose-event" | "read-event" | "commit-events" | "abort-events";
  cluster_name: string;
  cluster_uuid?: string;
  term: number;
  sender: ClusterNodeInfo;
  sequence: number;
  expected_hash?: string;
  commit_hash?: string;
  entry?: EventLogEntry;
  event?: StoreEvent;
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
    && (node.lastLogPosition !== node.logPosition || node.lastLogHash === node.logHash)
    && Array.isArray(node.roles)
    && node.roles.every((role) => typeof role === "string")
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
        && (value.unassignedReason === undefined || ["INDEX_CREATED", "NODE_LEFT", "REPLICA_ADDED", "REROUTE_CANCELLED"].includes(value.unassignedReason));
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
  return typeof type === "string" && new Set([
    "create-index", "update-index-metadata", "update-aliases", "modify-data-streams", "delete-index", "put-index-template", "delete-index-template",
    "put-legacy-index-template", "delete-legacy-index-template",
    "put-component-template", "delete-component-template", "put-data-stream", "delete-data-stream", "update-shard-allocations",
    "rollover-alias", "put-ingest-pipeline", "delete-ingest-pipeline", "put-stored-script",
    "delete-stored-script", "update-cluster-settings", "put-document", "delete-document",
    "put-security-user", "delete-security-user", "put-security-role", "delete-security-role",
    "put-security-api-key", "invalidate-security-api-keys", "set-security-internal-token",
    "put-inference-endpoint", "delete-inference-endpoint",
    "put-ml-trained-model", "delete-ml-trained-model", "put-ml-trained-model-alias", "delete-ml-trained-model-alias",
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
    && (response.entry === undefined || isEventLogEntry(response.entry));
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
      || state.votingConfigExclusions !== undefined
        && (!Array.isArray(state.votingConfigExclusions) || state.votingConfigExclusions.some((exclusion) => !isVotingConfigExclusion(exclusion)))) {
      throw new Error(`invalid cluster election state file [${path}]`);
    }
    return {
      term: state.term!,
      ...(typeof state.votedFor === "string" ? { votedFor: state.votedFor } : {}),
      ...(typeof state.leaderId === "string" ? { leaderId: state.leaderId } : {}),
      voters: [...new Set(state.voters)],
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
    let settled = false;
    let timer: NodeJS.Timeout | undefined;
    const finish = (error?: Error, response?: MembershipResponse): void => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (error) reject(error);
      else if (response) resolve(response);
      else reject(new Error("empty membership response"));
    };
    if (timeoutMs >= 0) {
      timer = setTimeout(() => {
        socket.destroy();
        finish(new Error(`membership request to [${address.host}:${address.port}] timed out`));
      }, timeoutMs);
      timer.unref();
    }
    const sendRequest = (): void => {
      socket.write(`${JSON.stringify(request)}\n`);
    };
    if (transportTls) (socket as TLSSocket).once("secureConnect", sendRequest);
    else socket.once("connect", sendRequest);
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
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
    || !Array.isArray(value.voting_config_exclusions)
    || value.voting_config_exclusions.some((exclusion) => !isVotingConfigExclusion(exclusion))
    || !isNodeInfo(value.sender)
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
  readonly #seedAddresses: HostAddress[];
  readonly #stateMutex = new AsyncMutex();
  readonly #candidates = new Map<string, CandidateNode>();
  readonly #activeNodes = new Map<string, ActiveNode>();
  #identity: NodeIdentity;
  #term: number;
  #votedFor: string | undefined;
  #leaderId: string | undefined;
  readonly #voters: Set<string>;
  #votingConfigExclusions: VotingConfigExclusion[];
  #port = 0;
  #httpPort = 0;
  #server: NetServer | TlsServer | undefined;
  #replicationLog: ReplicationLogAdapter | undefined;
  #dataReplicationRequirementProvider: ((event: StoreEvent) => DataReplicationRequirement | undefined) | undefined;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #heartbeatRunning = false;
  #electionRunning = false;
  #closed = false;
  #lastLeaderContactAt: number;
  #nextElectionAt: number;
  #lastCpuUsage: NodeJS.CpuUsage;
  #lastCpuSampleAt: bigint;

  private constructor(options: ClusterMembershipOptions, identityPath: string, electionPath: string, identity: NodeIdentity, election: ElectionState) {
    this.clusterName = options.clusterName;
    this.#identityPath = identityPath;
    this.#electionPath = electionPath;
    this.#identity = identity;
    this.#term = election.term;
    this.#votedFor = election.votedFor;
    this.#leaderId = undefined;
    this.#voters = new Set(election.voters);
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
    if (!election.voters.length && !joiningCluster) election.voters = [identity.id];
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

  get votingConfigExclusions(): VotingConfigExclusion[] {
    return this.#votingConfigExclusions.map((exclusion) => ({ ...exclusion }));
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
    this.#requireLocalCoordinator();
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
      const nextExclusions = [...exclusionsByKey.values()].sort((left, right) =>
        left.node_id.localeCompare(right.node_id) || left.node_name.localeCompare(right.node_name));
      if (nextExclusions.length > 10) {
        throw new ApiError(400, "illegal_argument_exception", "the cluster cannot have more than 10 voting configuration exclusions");
      }

      const nextVoters = new Set(this.#voters);
      for (const voterId of nextVoters) {
        const node = nodesById.get(voterId);
        if (nextExclusions.some((exclusion) => this.#matchesExcludedNode(exclusion, node, voterId))) {
          nextVoters.delete(voterId);
        }
      }
      if (nextVoters.size === 0) {
        throw new ApiError(400, "illegal_argument_exception", "voting exclusions must leave at least one master-eligible voter");
      }
      if (!this.#canReachQuorum(nextVoters)) {
        throw new ApiError(503, "master_not_discovered_exception", "the remaining voters do not have a voting majority");
      }

      const previousVoters = new Set(this.#voters);
      const previousExclusions = this.#votingConfigExclusions;
      this.#voters.clear();
      for (const voter of nextVoters) this.#voters.add(voter);
      this.#votingConfigExclusions = nextExclusions;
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

    await this.#stateMutex.runExclusive(async () => {
      this.#requireLocalCoordinator();
      if (waitForRemoval && this.nodes().some((node) => this.#votingConfigExclusions.some((exclusion) =>
        this.#matchesExcludedNode(exclusion, node, node.id)))) {
        throw new ApiError(408, "timeout_exception", "timed out waiting for excluded nodes to leave the cluster");
      }
      const previousVoters = new Set(this.#voters);
      const previousExclusions = this.#votingConfigExclusions;
      const nextVoters = new Set(this.#voters);
      if (this.#roles.includes("master")) nextVoters.add(this.#identity.id);
      if (!this.#canReachQuorum(nextVoters)) {
        throw new ApiError(503, "master_not_discovered_exception", "the restored voting configuration does not have a voting majority");
      }
      this.#voters.clear();
      for (const voter of nextVoters) this.#voters.add(voter);
      this.#votingConfigExclusions = [];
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
      roles: [...this.#roles],
      metrics: this.#collectMetrics(),
    };
  }

  get masterNodeId(): string | undefined {
    return this.nodes().some((node) => node.id === this.#leaderId && node.roles.includes("master"))
      ? this.#leaderId
      : undefined;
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
    return this.nodes().length;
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
    this.#httpPort = port;
  }

  setReplicationLog(adapter: ReplicationLogAdapter): void {
    this.#replicationLog = adapter;
  }

  setDataReplicationRequirementProvider(
    provider: ((event: StoreEvent) => DataReplicationRequirement | undefined) | undefined,
  ): void {
    this.#dataReplicationRequirementProvider = provider;
  }

  async proposeEvent(event: StoreEvent, expectedPosition: number, expectedHash: string): Promise<number | undefined> {
    if (this.#leaderId === this.#identity.id) return undefined;
    const requirement = this.#dataReplicationRequirementProvider?.(event);
    if (!requirement?.primaryAssigned || requirement.primaryNodeId !== this.#identity.id) {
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
    return response.proposed_sequence;
  }

  async replicateEvent(entry: EventLogEntry): Promise<void> {
    const dataRequirement = this.#dataReplicationRequirementProvider?.(entry.event);
    const peers = this.nodes().filter((node) => node.id !== this.localNode.id);
    const preparedVoters = new Set<string>();
    const preparedNodes = new Set<string>([this.localNode.id]);
    if (this.#voters.has(this.localNode.id) && this.#roles.includes("master")) preparedVoters.add(this.localNode.id);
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
          this.#activeNodes.delete(node.id);
          return;
        }
        const active = this.#activeNodes.get(node.id);
        if (active) this.#activeNodes.set(node.id, {
          ...active,
          node: { ...active.node, lastLogPosition: response.position, lastLogHash: response.log_hash },
          lastSeenAt: Date.now(),
        });
        preparedNodes.add(node.id);
        if (this.#voters.has(node.id) && node.roles.includes("master")) preparedVoters.add(node.id);
      } catch {
        this.#activeNodes.delete(node.id);
      }
    }));
    const quorum = Math.floor(this.#voters.size / 2) + 1;
    if (preparedVoters.size < quorum) {
      throw new ApiError(503, "master_not_discovered_exception", "the write could not be prepared on a voting majority");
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
    const commitHash = position === 0 ? EMPTY_EVENT_LOG_HASH : adapter.read(position - 1)?.hash;
    if (!commitHash) throw new Error(`committed event log position [${position}] is unavailable`);
    const peers = this.nodes().filter((node) => node.id !== this.localNode.id);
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
    const peers = this.nodes().filter((node) => node.id !== this.localNode.id);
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
    const onConnection = (socket: Socket): void => this.#handleConnection(socket);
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
      && this.#voters.has(this.#identity.id)) {
      this.#term += 1;
      this.#votedFor = this.#identity.id;
      this.#leaderId = this.#identity.id;
      this.#lastLeaderContactAt = Date.now();
      this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
      try {
        await this.#persistElectionState();
      } catch (error) {
        await this.close();
        throw error;
      }
    }
    this.#heartbeatTimer = setInterval(() => void this.#heartbeat(), HEARTBEAT_INTERVAL_MS);
    this.#heartbeatTimer.unref();
    void this.#heartbeat();
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#heartbeatTimer) clearInterval(this.#heartbeatTimer);
    const server = this.#server;
    this.#server = undefined;
    if (server?.listening) {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
      });
    }
  }

  async #persistIdentity(): Promise<void> {
    await writeIdentity(this.#identityPath, this.#identity);
  }

  #electionTimeout(): number {
    return 3_000 + Math.floor(Math.random() * 2_000);
  }

  #hasQuorum(): boolean {
    if (this.#voters.size === 0 || !this.#leaderId) return false;
    const nodes = this.nodes();
    const coordinator = nodes.find((node) => node.id === this.#leaderId);
    if (!coordinator) return false;
    const activeVoters = nodes.filter((node) => {
      if (!this.#voters.has(node.id) || !node.roles.includes("master")) return false;
      if (node.logPosition !== coordinator.logPosition || node.logHash !== coordinator.logHash) return false;
      if (node.id === this.#identity.id) return true;
      const active = this.#activeNodes.get(node.id);
      return active?.term === this.#term && active.leaderId === this.#leaderId;
    }).length;
    return activeVoters >= Math.floor(this.#voters.size / 2) + 1;
  }

  #hasReachableQuorum(): boolean {
    return this.#canReachQuorum(this.#voters);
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
      votingConfigExclusions: this.#votingConfigExclusions.map((exclusion) => ({ ...exclusion })),
    });
  }

  #membershipResponse(error?: string): MembershipResponse {
    return {
      cluster_name: this.clusterName,
      ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
      term: this.#term,
      ...(this.#leaderId ? { leader_id: this.#leaderId } : {}),
      voters: [...this.#voters].sort(),
      voting_config_exclusions: this.votingConfigExclusions,
      sender: this.localNode,
      nodes: this.nodes(),
      ...(error ? { error } : {}),
    };
  }

  async #adoptMembershipState(
    term: number,
    leaderId: string | undefined,
    voters: string[],
    exclusions: VotingConfigExclusion[],
    senderId: string,
  ): Promise<void> {
    let changed = false;
    if (term > this.#term) {
      this.#term = term;
      this.#votedFor = undefined;
      this.#leaderId = undefined;
      this.#lastLeaderContactAt = Date.now();
      this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
      changed = true;
    }
    if (term === this.#term) {
      const known = this.nodes().some((node) => node.id === leaderId && node.roles.includes("master"));
      if (leaderId && (known || leaderId === senderId) && this.#leaderId !== leaderId) {
        this.#leaderId = leaderId;
        changed = true;
      }
      if (leaderId && (known || leaderId === senderId)) {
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
      if (nextVoters.size !== this.#voters.size || [...nextVoters].some((voter) => !this.#voters.has(voter))) {
        this.#voters.clear();
        for (const voter of nextVoters) this.#voters.add(voter);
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
      const candidateIsVoter = this.#voters.has(request.candidate.id);
      const candidateIsMasterEligible = request.candidate.roles.includes("master");
      const localLogPosition = this.#replicationLog?.position() ?? 0;
      const candidateLogMatches = request.last_log_position === localLogPosition
        && request.last_log_hash === (this.#replicationLog?.hash() ?? EMPTY_EVENT_LOG_HASH);
      const requestVoters = new Set(request.voters);
      const votingConfigurationMatches = requestVoters.size === this.#voters.size
        && [...requestVoters].every((voter) => this.#voters.has(voter));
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
          || !this.#voters.has(this.#identity.id)
          || !this.#hasReachableQuorum()) return undefined;
        this.#term += 1;
        this.#votedFor = this.#identity.id;
        this.#leaderId = undefined;
        this.#lastLeaderContactAt = Date.now();
        this.#nextElectionAt = this.#lastLeaderContactAt + this.#electionTimeout();
        await this.#persistElectionState();
        return { term: this.#term, voters: new Set(this.#voters) };
      });
      if (!election) return;

      const votes = new Set<string>([this.#identity.id]);
      const peers = this.nodes().filter((node) => node.id !== this.#identity.id
        && election.voters.has(node.id)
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
        const configurationMatches = election.voters.size === this.#voters.size
          && [...election.voters].every((voter) => this.#voters.has(voter));
        const votesInConfiguration = [...votes].filter((voter) => this.#voters.has(voter)).length;
        const quorum = Math.floor(this.#voters.size / 2) + 1;
        return this.#term === election.term && configurationMatches && votesInConfiguration >= quorum;
      });
      if (!hasElectionQuorum) return;

      const log = this.#replicationLog;
      const committedPosition = log?.position() ?? 0;
      if (log) await log.commit(committedPosition);

      const becameLeader = await this.#stateMutex.runExclusive(async () => {
        const configurationMatches = election.voters.size === this.#voters.size
          && [...election.voters].every((voter) => this.#voters.has(voter));
        const votesInConfiguration = [...votes].filter((voter) => this.#voters.has(voter)).length;
        const quorum = Math.floor(this.#voters.size / 2) + 1;
        if (this.#term !== election.term || !configurationMatches || votesInConfiguration < quorum) return false;
        this.#leaderId = this.#identity.id;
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
        const sameExclusions = JSON.stringify(response.voting_config_exclusions) === JSON.stringify(request.voting_config_exclusions);
        if (response.error
          || response.sender.id !== node.id
          || response.term !== request.term
          || response.leader_id !== request.leader_id
          || !sameVoters
          || !sameExclusions) return undefined;
        return response.sender.roles.includes("master") && this.#voters.has(node.id) ? node.id : undefined;
      } catch {
        // Peers that cannot be reached receive the coordinator on a later heartbeat.
        return undefined;
      }
    }));
    return new Set(acknowledgements.filter((nodeId): nodeId is string => nodeId !== undefined));
  }

  async #confirmVotingConfiguration(timeoutMs = REQUEST_TIMEOUT_MS): Promise<void> {
    const acknowledgements = await this.#announceCoordinator(timeoutMs);
    if (this.#voters.has(this.#identity.id)) acknowledgements.add(this.#identity.id);
    const quorum = Math.floor(this.#voters.size / 2) + 1;
    if (acknowledgements.size < quorum) {
      throw new ApiError(503, "master_not_discovered_exception", "the voting configuration was not acknowledged by a voting majority");
    }
  }

  async #maybeStartElection(): Promise<void> {
    if (this.#closed || this.#electionRunning || Date.now() < this.#nextElectionAt) return;
    if (!this.#roles.includes("master") || !this.#voters.has(this.#identity.id) || !this.#hasReachableQuorum()) return;
    if (this.#leaderId === this.#identity.id && this.#hasQuorum()) return;
    await this.#startElection();
  }

  #collectMetrics(): ClusterNodeMetrics {
    const now = process.hrtime.bigint();
    const elapsedMicroseconds = Math.max(1, Number(now - this.#lastCpuSampleAt) / 1_000);
    const cpuUsage = process.cpuUsage(this.#lastCpuUsage);
    this.#lastCpuUsage = process.cpuUsage();
    this.#lastCpuSampleAt = now;

    const totalMemory = totalmem();
    const freeMemory = freemem();
    const loads = loadavg();
    const heap = getHeapStatistics();
    const memory = process.memoryUsage();
    const dataPath = dirname(this.#identityPath);
    const fileSystem = statfsSync(dataPath);
    return {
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
  }

  #pruneInactiveNodes(): void {
    const now = Date.now();
    for (const [id, active] of this.#activeNodes) {
      if (now - active.lastSeenAt > PEER_TIMEOUT_MS) this.#activeNodes.delete(id);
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
    return this.#stateMutex.runExclusive(async () => {
      if (request.cluster_name !== this.clusterName) {
        return this.#membershipResponse(`cluster name mismatch [${request.cluster_name}]`);
      }
      if (request.cluster_uuid && this.clusterUuid && request.cluster_uuid !== this.clusterUuid) {
        return this.#membershipResponse("cluster UUID mismatch");
      }
      if (!this.clusterUuid && request.cluster_uuid) await this.#adoptClusterUuid(request.cluster_uuid);
      if (isNodeInfo(request.sender) && request.sender.id !== this.#identity.id) {
        this.#rememberCandidate(request.sender);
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
        request.voting_config_exclusions,
        request.sender.id,
      );
      if (this.#leaderId === this.#identity.id
        && this.#hasQuorum()
        && request.sender.roles.includes("master")
        && !this.#votingConfigExclusions.some((exclusion) => this.#matchesExcludedNode(exclusion, request.sender, request.sender.id))
        && !this.#voters.has(request.sender.id)) {
        this.#voters.add(request.sender.id);
        await this.#persistElectionState();
      }
      return this.#membershipResponse();
    });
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
      return response(entry !== undefined, entry ? { entry } : {});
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
      if (!requirement?.primaryAssigned || requirement.primaryNodeId !== sender.id) {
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
        type: "read-event",
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        sender: this.localNode,
        sequence,
      };
      try {
        const response = await sendJsonLine(address, request, SOCKET_TIMEOUT_MS, this.#transportTls);
        if (!isReplicationResponse(response)
          || !response.ok
          || response.cluster_name !== this.clusterName
          || (response.cluster_uuid && this.clusterUuid && response.cluster_uuid !== this.clusterUuid)
          || response.committed_position <= sequence
          || !response.entry
          || response.entry.sequence !== sequence) return;
        await adapter.prepare(response.entry);
      } catch {
        return;
      }
    }
    try {
      await adapter.commit(targetPosition);
    } catch {
      return;
    }
  }

  #handleConnection(socket: Socket): void {
    socket.setTimeout(SOCKET_TIMEOUT_MS, () => socket.destroy());
    let buffer = "";
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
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
          || request.type === "commit-events"
          || request.type === "abort-events")
          && typeof request.cluster_name === "string"
          && Number.isSafeInteger(request.term)
          && isNodeInfo(request.sender)
          && Number.isSafeInteger(request.sequence)
          && (request.sequence as number) >= 0
          && (request.type === "read-event"
            || request.type === "abort-events"
            || (request.type === "commit-events"
              ? typeof request.commit_hash === "string" && /^[a-f0-9]{64}$/.test(request.commit_hash)
              : request.type === "propose-event"
                ? typeof request.expected_hash === "string"
                  && /^[a-f0-9]{64}$/.test(request.expected_hash)
                  && isStoreEvent(request.event)
                : isEventLogEntry(request.entry) && request.entry.sequence === request.sequence))) {
          void this.#handleReplicationRequest(request as unknown as ReplicationRequest)
            .then((replicationResponse) => socket.end(`${JSON.stringify(replicationResponse)}\n`))
            .catch(() => socket.destroy());
          return;
        }
        const membership = request as Partial<MembershipRequest>;
        if (typeof membership.cluster_name !== "string"
          || !Number.isSafeInteger(membership.term)
          || !Array.isArray(membership.voters)
          || membership.voters.some((voter) => typeof voter !== "string")
          || !Array.isArray(membership.voting_config_exclusions)
          || membership.voting_config_exclusions.some((exclusion) => !isVotingConfigExclusion(exclusion))
          || (membership.leader_id !== undefined && typeof membership.leader_id !== "string")
          || !isNodeInfo(membership.sender)
          || !Array.isArray(membership.known_nodes)) {
          throw new Error("membership request is incomplete");
        }
        void this.#handleMembershipRequest(membership as MembershipRequest)
          .then((response) => socket.end(`${JSON.stringify(response)}\n`))
          .catch(() => socket.destroy());
      } catch {
        socket.destroy();
      }
    });
  }

  async #heartbeat(): Promise<void> {
    if (this.#closed || this.#heartbeatRunning) return;
    this.#heartbeatRunning = true;
    try {
      this.#pruneInactiveNodes();
      const targets = new Map<string, HostAddress>();
      for (const seed of this.#seedAddresses) targets.set(`${seed.host}:${seed.port}`, seed);
      for (const candidate of this.#candidates.values()) {
        targets.set(`${candidate.address.host}:${candidate.address.port}`, candidate.address);
      }
      for (const active of this.#activeNodes.values()) {
        targets.set(`${active.node.host}:${active.node.port}`, { host: active.node.host, port: active.node.port });
      }
      const request: MembershipRequest = {
        cluster_name: this.clusterName,
        ...(this.clusterUuid ? { cluster_uuid: this.clusterUuid } : {}),
        term: this.#term,
        ...(this.#leaderId ? { leader_id: this.#leaderId } : {}),
        voters: [...this.#voters].sort(),
        voting_config_exclusions: this.votingConfigExclusions,
        sender: this.localNode,
        known_nodes: this.nodes(),
      };
      await Promise.all([...targets.values()].map(async (address) => {
        if (address.host === this.#advertiseHost && address.port === this.#port) return;
        try {
          const response = await sendMembershipRequest(address, request, REQUEST_TIMEOUT_MS, this.#transportTls);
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
              response.voting_config_exclusions,
              response.sender.id,
            );
          });
          if (response.sender.logPosition > (this.#replicationLog?.committedPosition() ?? 0)) {
            await this.#syncFromPeer(address, response.sender.logPosition);
          }
        } catch {
          // A failed heartbeat leaves the candidate available for a later retry.
        }
      }));
      await this.#maybeStartElection();
    } finally {
      this.#heartbeatRunning = false;
    }
  }
}
