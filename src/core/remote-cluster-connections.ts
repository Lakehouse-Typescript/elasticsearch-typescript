import { randomBytes } from "node:crypto";
import { connect as connectTcp, isIP, type Socket } from "node:net";
import { connect as connectTls } from "node:tls";
import type { ClusterSettings } from "./types.js";
import { configuredRemoteClusters, type RemoteClusterConnectionConfig } from "./remote-clusters.js";
import {
  decodeLeaderShardStatsResponse,
  encodeIndicesStatsRequestPayload,
  INDICES_STATS_ACTION,
  type RemoteLeaderShardStats,
} from "./ccr-stats-transport.js";
import {
  CCR_CLEAR_RESTORE_SESSION_ACTION,
  CCR_RESTORE_FILE_CHUNK_ACTION,
  CCR_RESTORE_SESSION_ACTION,
  decodeCcrClearRestoreSessionResponse,
  decodeCcrRestoreFileChunkResponse,
  decodeCcrRestoreSessionResponse,
  encodeCcrClearRestoreSessionRequest,
  encodeCcrRestoreFileChunkRequest,
  encodeCcrRestoreSessionRequest,
  type CcrRestoreFileChunk,
  type CcrRestoreSessionMetadata,
  type CcrShardId,
} from "./ccr-restore-transport.js";
import {
  CCR_SHARD_CHANGES_ACTION,
  decodeCcrShardChangesResponse,
  encodeCcrShardChangesRequest,
  type CcrShardChangesRequest,
  type CcrShardChangesResponse,
} from "./ccr-transport.js";
import {
  CCR_RETENTION_LEASE_ADD_ACTION,
  CCR_RETENTION_LEASE_RENEW_ACTION,
  CCR_RETENTION_LEASE_REMOVE_ACTION,
  decodeCcrRetentionLeaseActionResponse,
  encodeCcrRetentionLeaseAddRequest,
  encodeCcrRetentionLeaseRemoveRequest,
  encodeCcrRetentionLeaseRenewRequest,
  type CcrRetentionLeaseShard,
} from "./ccr-retention-transport.js";
import {
  decodeV9HandshakeResponse,
  ElasticsearchTransportFrameDecoder,
  encodeTransportActionRequest,
  encodeTransportHandshakeActionRequest,
  encodeV9HandshakeRequest,
  type ElasticsearchTransportPacket,
} from "./transport-wire.js";
import {
  decodeTransportActionResponsePacket,
  decodeRemoteClusterStateResponse,
  decodeRemoteIndexMetadataResponse,
  decodeRemoteIndexMetadataListResponse,
  decodeTransportHandshakeDetailsResponse,
  encodeTransportProxyRequestPayload,
  encodeRemoteClusterStateRequest,
  encodeRemoteClusterStateRequestPayload,
  REMOTE_CLUSTER_STATE_ACTION,
  transportProxyAction,
  type RemoteIndexMetadata,
  type RemoteTransportNode,
} from "./transport-cluster-state.js";
import { encodeCompressedTransportActionRequest, type TransportCompressionScheme } from "./transport-compression.js";
import {
  decodeResolveIndexResponse,
  encodeResolveIndexRequestPayload,
  RESOLVE_INDEX_ACTION,
  type ResolveIndexRequestOptions,
} from "./resolve-index-transport.js";
import type { TlsMaterial } from "../http/tls.js";

const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const RELEASE_VERSION_9_6_0 = "9.6.0";
const CONNECT_TIMEOUT_MS = 5_000;
const DISCOVERY_TIMEOUT_MS = 30_000;
const RECONNECT_DELAY_MS = 5_000;
const RECONCILE_INTERVAL_MS = 1_000;
const DISCOVERY_REFRESH_INTERVAL_MS = 30_000;

interface TransportAddress {
  host: string;
  port: number;
}

interface RemoteSocketInfo {
  address: string;
  nodeId: string;
  transportVersion: number;
  versionId: number;
}

interface ConnectedRemoteSocket {
  socket: Socket;
  info: RemoteSocketInfo;
}

interface PendingRemoteSocketInfo {
  address: string;
  expectedNodeId?: string;
}

interface RemoteClusterRuntime {
  config: RemoteClusterConnectionConfig;
  signature: string;
  connectedSockets: Map<Socket, RemoteSocketInfo>;
  targetConnectPromises: Map<string, Promise<ConnectedRemoteSocket>>;
  pendingSockets: Map<Socket, PendingRemoteSocketInfo>;
  discoveredNodes: Map<string, RemoteTransportNode>;
  pendingRequests: Map<Socket, Map<bigint, PendingTransportRequest>>;
  connecting: number;
  nextAddress: number;
  requestCursor: number;
  retryAfter: number;
  lastDiscoveryAt: number;
  lastDiscoveryAttemptAt: number;
  discoveryInProgress: boolean;
}

interface PendingTransportRequest {
  transportVersion: number;
  resolve: (packet: ElasticsearchTransportPacket) => void;
  reject: (error: Error) => void;
  timeout: NodeJS.Timeout;
}

interface OpenedRemoteSocket {
  socket: Socket;
  node: RemoteTransportNode;
  discoveredNodes: RemoteTransportNode[];
  transportVersion: number;
}

function parseTransportAddress(address: string): TransportAddress {
  if (address.startsWith("[")) {
    const closeIndex = address.indexOf("]");
    return {
      host: address.slice(1, closeIndex),
      port: Number(address.slice(closeIndex + 2)),
    };
  }
  const separator = address.lastIndexOf(":");
  return { host: address.slice(0, separator), port: Number(address.slice(separator + 1)) };
}

function remoteIndexPatternMatches(pattern: string, value: string): boolean {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/gu, "\\$&").replace(/\*/gu, ".*").replace(/\?/gu, ".");
  return new RegExp(`^${escaped}$`, "u").test(value);
}

function remoteIndexExpressionMatches(expressions: string[], value: string): boolean {
  let selected = false;
  for (const expression of expressions) {
    const excluded = expression.startsWith("-");
    const pattern = excluded ? expression.slice(1) : expression;
    if (remoteIndexPatternMatches(pattern, value)) selected = !excluded;
  }
  return selected;
}

function remoteVersionInfo(versionId: number): Record<string, string> {
  const major = Math.floor(versionId / 1_000_000);
  const minor = Math.floor(versionId / 10_000) % 100;
  const patch = Math.floor(versionId / 100) % 100;
  const isVersion9 = major >= 9;
  return {
    number: `${major}.${minor}.${patch}`,
    build_flavor: "default",
    minimum_wire_compatibility_version: isVersion9 ? "8.19.0" : "7.17.0",
    minimum_index_compatibility_version: isVersion9 ? "8.0.0-beta1" : "7.0.0",
  };
}

function isTransportCompatibleNode(node: RemoteTransportNode): boolean {
  const major = Math.floor(node.versionId / 1_000_000);
  const minor = Math.floor(node.versionId / 10_000) % 100;
  return major === 9 || (major === 8 && minor >= 19);
}

function isEligibleNode(node: RemoteTransportNode, config: RemoteClusterConnectionConfig): boolean {
  if (!isTransportCompatibleNode(node)) return false;
  if (config.nodeAttribute && node.attributes[config.nodeAttribute]?.toLowerCase() !== "true") return false;
  const isMasterOnly = node.roles.some((role) => role.name === "master")
    && !node.roles.some((role) => role.canContainData || role.name === "ingest");
  return !isMasterOnly;
}

function openTransportSocket(
  address: string,
  tls: TlsMaterial,
  serverName: string | undefined,
  discoverNodes: boolean,
  compressionScheme: TransportCompressionScheme | undefined,
  onSocket: (socket: Socket) => void,
  onTransportFrame: (socket: Socket, frame: ElasticsearchTransportPacket) => void,
): Promise<OpenedRemoteSocket> {
  const target = parseTransportAddress(address);
  const tlsServerName = serverName ?? (isIP(target.host) === 0 ? target.host : undefined);
  const socket = tls.enabled
    ? connectTls({
        ...target,
        rejectUnauthorized: true,
        ...(tls.key ? { key: tls.key } : {}),
        ...(tls.cert ? { cert: tls.cert } : {}),
        ...(tls.ca ? { ca: tls.ca } : {}),
        ...(tlsServerName ? { servername: tlsServerName } : {}),
      })
    : connectTcp(target);
  onSocket(socket);
  socket.setNoDelay(true);
  socket.setKeepAlive(true, 30_000);

  return new Promise<OpenedRemoteSocket>((resolve, reject) => {
    const transportRequestId = BigInt(randomBytes(4).readUInt32BE(0));
    let actionRequestId: bigint | undefined;
    let stateRequestId: bigint | undefined;
    let negotiatedTransportVersion = TRANSPORT_VERSION_9_6_0;
    let handshakeNode: RemoteTransportNode | undefined;
    let handshakePhase: "transport" | "action" | "state" = "transport";
    const decoder = new ElasticsearchTransportFrameDecoder();
    let settled = false;
    const timeout = setTimeout(() => {
      finish(new Error(`${discoverNodes ? "remote node discovery" : "transport handshake"} timed out for [${address}]`));
    }, discoverNodes ? DISCOVERY_TIMEOUT_MS : CONNECT_TIMEOUT_MS);
    timeout.unref();

    const finish = (error?: Error, discoveredNodes: RemoteTransportNode[] = []): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      if (error) {
        socket.destroy();
        reject(error);
      } else if (!handshakeNode) {
        socket.destroy();
        reject(new Error(`transport handshake returned no node identity for [${address}]`));
      } else {
        resolve({ socket, node: handshakeNode, discoveredNodes, transportVersion: negotiatedTransportVersion });
      }
    };

    socket.on("error", (error) => finish(error));
    socket.once("close", () => finish(new Error(`transport connection closed during handshake for [${address}]`)));
    socket.on("data", (chunk) => {
      try {
        for (const frame of decoder.push(chunk)) {
          if ("type" in frame) continue;
          if (settled) {
            onTransportFrame(socket, frame);
            continue;
          }
          if (handshakePhase === "transport" && frame.requestId === transportRequestId) {
            const remoteHandshake = decodeV9HandshakeResponse(frame, transportRequestId);
            negotiatedTransportVersion = Math.min(TRANSPORT_VERSION_9_6_0, remoteHandshake.transportVersion);
            handshakePhase = "action";
            actionRequestId = BigInt(randomBytes(4).readUInt32BE(0));
            socket.write(encodeTransportHandshakeActionRequest({
              requestId: actionRequestId,
              transportVersion: negotiatedTransportVersion,
            }), (error) => {
              if (error) finish(error);
            });
            continue;
          }
          if (handshakePhase === "action" && frame.requestId === actionRequestId) {
            const handshake = decodeTransportHandshakeDetailsResponse(frame, actionRequestId!, negotiatedTransportVersion);
            handshakeNode = handshake.node;
            if (!discoverNodes) {
              finish();
              continue;
            }
            handshakePhase = "state";
            stateRequestId = BigInt(randomBytes(4).readUInt32BE(0));
            socket.write(encodeRemoteClusterStateRequest({
              requestId: stateRequestId,
              transportVersion: negotiatedTransportVersion,
              ...(compressionScheme ? { compressionScheme } : {}),
            }), (error) => {
              if (error) finish(error);
            });
            continue;
          }
          if (handshakePhase === "state" && frame.requestId === stateRequestId) {
            const state = decodeRemoteClusterStateResponse(frame, stateRequestId!, negotiatedTransportVersion);
            finish(undefined, state.nodes);
          }
        }
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    });

    const connectEvent = tls.enabled ? "secureConnect" : "connect";
    socket.once(connectEvent, () => {
      socket.write(encodeV9HandshakeRequest({
        requestId: transportRequestId,
        transportVersion: TRANSPORT_VERSION_9_6_0,
        releaseVersion: RELEASE_VERSION_9_6_0,
      }), (error) => {
        if (error) finish(error);
      });
    });
  });
}

export class RemoteClusterConnections {
  readonly #settings: () => ClusterSettings;
  readonly #tls: TlsMaterial;
  readonly #clusters = new Map<string, RemoteClusterRuntime>();
  #timer?: NodeJS.Timeout;
  #refreshPromise: Promise<void> | undefined;
  #closed = false;

  constructor(settings: () => ClusterSettings, tls: TlsMaterial) {
    this.#settings = settings;
    this.#tls = tls;
  }

  async start(): Promise<void> {
    await this.refresh();
    this.#timer = setInterval(() => {
      void this.refresh().catch(() => undefined);
    }, RECONCILE_INTERVAL_MS);
    this.#timer.unref();
  }

  async refresh(settings = this.#settings()): Promise<void> {
    if (this.#closed) return;
    if (this.#refreshPromise) {
      await this.#refreshPromise;
      if (!this.#closed) await this.refresh(settings);
      return;
    }
    this.#refreshPromise = this.#reconcile(settings).finally(() => {
      this.#refreshPromise = undefined;
    });
    await this.#refreshPromise;
  }

  connectionCounts(): ReadonlyMap<string, number> {
    return new Map([...this.#clusters].map(([alias, runtime]) => [
      alias,
      runtime.config.mode === "proxy"
        ? [...runtime.connectedSockets.keys()].filter((socket) => socket.readyState === "open" && !socket.destroyed).length
        : new Set([...runtime.connectedSockets]
          .filter(([socket]) => socket.readyState === "open" && !socket.destroyed)
          .map(([, node]) => node.nodeId)).size,
    ]));
  }

  remoteClusterAliases(): string[] {
    return [...this.#clusters.keys()].sort();
  }

  async resolveCluster(
    alias: string,
    indexPatterns?: string[],
    timeoutMs = 30_000,
    options: { allowNoIndices?: boolean; ignoreUnavailable?: boolean } = {},
  ): Promise<Record<string, unknown>> {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0) {
      throw new RangeError("remote cluster resolution timeout must be a non-negative integer");
    }
    const runtime = this.#clusters.get(alias);
    if (!runtime) {
      return { connected: false, skip_unavailable: false, error: `remote cluster [${alias}] is not configured` };
    }

    const deadline = Date.now() + timeoutMs;
    this.#fillConnections(runtime);
    while ((this.connectionCounts().get(alias) ?? 0) === 0 && Date.now() < deadline && !this.#closed) {
      await new Promise<void>((resolve) => setTimeout(resolve, Math.min(50, Math.max(1, deadline - Date.now()))));
      if (this.#clusters.get(alias) !== runtime) break;
      this.#fillConnections(runtime);
    }

    const connections = [...runtime.connectedSockets]
      .filter(([socket]) => socket.readyState === "open" && !socket.destroyed)
      .map(([, info]) => info);
    const response: Record<string, unknown> = {
      connected: connections.length > 0,
      skip_unavailable: runtime.config.skipUnavailable,
    };
    if (connections.length === 0) {
      response.error = `remote cluster [${alias}] is not connected`;
      return response;
    }

    const versionId = Math.min(...connections.map((connection) => connection.versionId));
    response.version = remoteVersionInfo(versionId);
    if (indexPatterns !== undefined) {
      try {
        const positivePatterns = indexPatterns.filter((pattern) => !pattern.startsWith("-"));
        const indices = positivePatterns.length > 0
          ? await this.readIndexMetadataMatches(alias, positivePatterns, Math.max(1, timeoutMs))
          : [];
        const names = indices.flatMap((metadata) => [metadata.name, ...Object.keys(metadata.aliases)]);
        response.matching_indices = names.some((name) => remoteIndexExpressionMatches(indexPatterns, name));
        const unavailableConcrete = positivePatterns.filter((pattern) => !pattern.includes("*") && !pattern.includes("?")
          && !names.some((name) => remoteIndexPatternMatches(pattern, name)));
        const unmatchedWildcards = positivePatterns.filter((pattern) => (pattern.includes("*") || pattern.includes("?"))
          && !names.some((name) => remoteIndexPatternMatches(pattern, name)));
        const missing = options.ignoreUnavailable !== true && unavailableConcrete.length > 0
          ? unavailableConcrete
          : options.allowNoIndices === false && unmatchedWildcards.length > 0
            ? unmatchedWildcards
            : options.allowNoIndices === false && response.matching_indices !== true ? indexPatterns : [];
        if (missing.length > 0) response.error = `no such index [${missing.join(",")}]`;
      } catch (error) {
        response.connected = false;
        response.error = error instanceof Error ? error.message : String(error);
      }
    }
    return response;
  }

  /** Sends serialized action fields; the encoder supplies the empty parent-task ID. */
  request(
    alias: string,
    action: string,
    payload: Buffer | ((transportVersion: number) => Buffer),
    timeoutMs = 30_000,
  ): Promise<ElasticsearchTransportPacket> {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
      return Promise.reject(new RangeError("remote transport request timeout must be a positive integer"));
    }
    const runtime = this.#clusters.get(alias);
    if (!runtime) return Promise.reject(new Error(`remote cluster [${alias}] is not configured`));
    const connections = [...runtime.connectedSockets].filter(([socket]) => socket.readyState === "open" && !socket.destroyed);
    if (connections.length === 0) return Promise.reject(new Error(`remote cluster [${alias}] has no open transport connections`));
    const [socket, connection] = connections[runtime.requestCursor % connections.length]!;
    runtime.requestCursor += 1;
    return this.#requestOnSocket(alias, runtime, socket, connection, action, payload, timeoutMs, this.#shouldCompress(runtime, action));
  }

  async openCcrRestoreSession(alias: string, shard: CcrShardId): Promise<CcrRestoreSessionMetadata & {
    readFileChunk(fileName: string, size?: number): Promise<CcrRestoreFileChunk>;
    close(): Promise<void>;
  }> {
    const sessionUuid = randomBytes(16).toString("base64url");
    const packet = await this.request(alias, CCR_RESTORE_SESSION_ACTION, encodeCcrRestoreSessionRequest(sessionUuid, shard));
    const session = decodeCcrRestoreSessionResponse(packet, packet.requestId, packet.transportVersion, sessionUuid);
    const knownFiles = new Map(session.files.map((file) => [file.name, file]));
    const nextOffsets = new Map<string, number>();
    let closed = false;
    return {
      ...session,
      readFileChunk: async (fileName, size = 1024 * 1024) => {
        if (closed) throw new Error("CCR restore session is closed");
        const file = knownFiles.get(fileName);
        if (!file) throw new Error(`CCR restore session does not contain file [${fileName}]`);
        const expectedOffset = nextOffsets.get(fileName) ?? 0;
        if (expectedOffset >= file.length) return { offset: expectedOffset, bytes: Buffer.alloc(0) };
        const response = await this.#requestToNode(
          alias,
          session.node,
          CCR_RESTORE_FILE_CHUNK_ACTION,
          encodeCcrRestoreFileChunkRequest(sessionUuid, fileName, size, shard),
          Math.max(30_000, Math.ceil(size / (1024 * 1024)) * 5_000),
        );
        const chunk = decodeCcrRestoreFileChunkResponse(response, response.requestId, response.transportVersion, size);
        if (chunk.offset !== expectedOffset) {
          throw new Error(`leader CCR restore file [${fileName}] returned offset [${chunk.offset}], expected [${expectedOffset}]`);
        }
        if (chunk.bytes.length === 0 && chunk.offset < file.length) {
          throw new Error(`leader CCR restore file [${fileName}] ended before byte [${file.length}]`);
        }
        nextOffsets.set(fileName, expectedOffset + chunk.bytes.length);
        return chunk;
      },
      close: async () => {
        if (closed) return;
        const response = await this.#requestToNode(
          alias,
          session.node,
          CCR_CLEAR_RESTORE_SESSION_ACTION,
          encodeCcrClearRestoreSessionRequest(sessionUuid, shard),
        );
        decodeCcrClearRestoreSessionResponse(response, response.requestId, response.transportVersion);
        closed = true;
      },
    };
  }

  async #requestToNode(
    alias: string,
    node: RemoteTransportNode,
    action: string,
    payload: Buffer | ((transportVersion: number) => Buffer),
    timeoutMs = 30_000,
  ): Promise<ElasticsearchTransportPacket> {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
      throw new RangeError("remote transport request timeout must be a positive integer");
    }
    const runtime = this.#clusters.get(alias);
    if (!runtime) throw new Error(`remote cluster [${alias}] is not configured`);
    if (runtime.config.mode === "sniff") {
      let directConnection: ConnectedRemoteSocket | undefined;
      try {
        directConnection = await this.#connectTargetNode(alias, runtime, node);
      } catch (error) {
        if (this.#closed || this.#clusters.get(alias) !== runtime) throw error;
      }
      if (directConnection) {
        return this.#requestOnSocket(
          alias,
          runtime,
          directConnection.socket,
          directConnection.info,
          action,
          payload,
          timeoutMs,
          this.#shouldCompress(runtime, action),
        );
      }
    }

    const connections = [...runtime.connectedSockets].filter(([socket]) => socket.readyState === "open" && !socket.destroyed);
    if (connections.length === 0) {
      throw new Error(`remote cluster [${alias}] has no open transport connections for node [${node.id}]`);
    }
    const [socket, info] = connections[runtime.requestCursor % connections.length]!;
    runtime.requestCursor += 1;
    return this.#requestOnSocket(
      alias,
      runtime,
      socket,
      info,
      transportProxyAction(action),
      (transportVersion) => encodeTransportProxyRequestPayload(
        node,
        typeof payload === "function" ? payload(transportVersion) : payload,
      ),
      timeoutMs,
      this.#shouldCompress(runtime, action),
    );
  }

  async #connectTargetNode(
    alias: string,
    runtime: RemoteClusterRuntime,
    node: RemoteTransportNode,
  ): Promise<ConnectedRemoteSocket> {
    const existing = [...runtime.connectedSockets].find(([socket, info]) =>
      socket.readyState === "open" && !socket.destroyed && info.nodeId === node.id);
    if (existing) return { socket: existing[0], info: existing[1] };
    if (runtime.config.mode === "proxy") {
      throw new Error(`CCR restore file access to node [${node.id}] requires a sniff-mode remote cluster connection`);
    }
    const pending = runtime.targetConnectPromises.get(node.id);
    if (pending) return pending;

    const connectionPromise = openTransportSocket(node.address, this.#tls, runtime.config.serverName, false, undefined, (socket) => {
      runtime.pendingSockets.set(socket, { address: node.address, expectedNodeId: node.id });
      socket.once("close", () => {
        runtime.pendingSockets.delete(socket);
        this.#rejectSocketRequests(runtime, socket, new Error(`remote transport connection to [${node.address}] closed`));
        const wasConnected = runtime.connectedSockets.delete(socket);
        if (wasConnected) runtime.retryAfter = Date.now();
        if (wasConnected && !this.#closed && this.#clusters.get(alias) === runtime) {
          void this.refresh().catch(() => undefined);
        }
      });
    }, (socket, frame) => {
      this.#handleTransportFrame(runtime, socket, frame);
    }).then((opened): ConnectedRemoteSocket => {
      if (opened.node.id !== node.id) {
        opened.socket.destroy();
        throw new Error(`remote node address [${node.address}] returned node [${opened.node.id}], expected [${node.id}]`);
      }
      if (this.#closed || this.#clusters.get(alias) !== runtime || opened.socket.destroyed) {
        opened.socket.destroy();
        throw new Error(`remote cluster [${alias}] changed while connecting to node [${node.id}]`);
      }
      runtime.pendingSockets.delete(opened.socket);
      runtime.discoveredNodes.set(opened.node.id, opened.node);
      const info: RemoteSocketInfo = {
        address: node.address,
        nodeId: opened.node.id,
        transportVersion: opened.transportVersion,
        versionId: opened.node.versionId,
      };
      const raced = [...runtime.connectedSockets].find(([socket, current]) =>
        socket.readyState === "open" && !socket.destroyed && current.nodeId === node.id);
      if (raced) {
        opened.socket.destroy();
        return { socket: raced[0], info: raced[1] };
      }
      runtime.connectedSockets.set(opened.socket, info);
      return { socket: opened.socket, info };
    }).finally(() => {
      runtime.targetConnectPromises.delete(node.id);
    });
    runtime.targetConnectPromises.set(node.id, connectionPromise);
    return connectionPromise;
  }

  #requestOnSocket(
    alias: string,
    runtime: RemoteClusterRuntime,
    socket: Socket,
    connection: RemoteSocketInfo,
    action: string,
    payload: Buffer | ((transportVersion: number) => Buffer),
    timeoutMs: number,
    compress: boolean,
  ): Promise<ElasticsearchTransportPacket> {
    const requestId = randomBytes(8).readBigUInt64BE(0) & 0x7fff_ffff_ffff_ffffn;
    const currentRequests = runtime.pendingRequests.get(socket);
    if (currentRequests?.has(requestId)) {
      return this.#requestOnSocket(alias, runtime, socket, connection, action, payload, timeoutMs, compress);
    }

    return new Promise<ElasticsearchTransportPacket>((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.#settleTransportRequest(runtime, socket, requestId, undefined,
          new Error(`remote transport action [${action}] timed out for cluster [${alias}]`));
      }, timeoutMs);
      timeout.unref();
      const requests = currentRequests ?? new Map<bigint, PendingTransportRequest>();
      requests.set(requestId, { transportVersion: connection.transportVersion, resolve, reject, timeout });
      runtime.pendingRequests.set(socket, requests);
      const request = {
        requestId,
        transportVersion: connection.transportVersion,
        action,
        payload: typeof payload === "function" ? payload(connection.transportVersion) : payload,
      };
      const frame = compress
        ? encodeCompressedTransportActionRequest({ ...request, compressionScheme: runtime.config.compressionScheme })
        : encodeTransportActionRequest(request);
      socket.write(frame, (error) => {
        if (error) this.#settleTransportRequest(runtime, socket, requestId, undefined, error);
      });
    });
  }

  async readCcrShardChanges(alias: string, request: CcrShardChangesRequest): Promise<CcrShardChangesResponse> {
    const pollTimeoutMs = request.pollTimeoutMs ?? 60_000;
    const transportTimeoutMs = Math.min(2_147_483_647, pollTimeoutMs + 5_000);
    const response = await this.request(
      alias,
      CCR_SHARD_CHANGES_ACTION,
      encodeCcrShardChangesRequest(request),
      transportTimeoutMs,
    );
    return decodeCcrShardChangesResponse(response);
  }

  async readIndexMetadata(alias: string, indexName: string): Promise<RemoteIndexMetadata> {
    if (indexName.length === 0) throw new TypeError("remote index metadata requires a non-empty index name");
    const response = await this.request(alias, REMOTE_CLUSTER_STATE_ACTION, (transportVersion) =>
      encodeRemoteClusterStateRequestPayload({
        transportVersion,
        indices: [indexName],
        includeMetadata: true,
        includeNodes: false,
      }));
    return decodeRemoteIndexMetadataResponse(response, response.requestId, response.transportVersion, indexName);
  }

  async readIndexMetadataMatches(alias: string, indexPatterns: string[], timeoutMs = 30_000): Promise<RemoteIndexMetadata[]> {
    if (indexPatterns.length === 0 || indexPatterns.some((pattern) => pattern.length === 0)) {
      throw new TypeError("remote index metadata matching requires non-empty index patterns");
    }
    const response = await this.request(alias, REMOTE_CLUSTER_STATE_ACTION, (transportVersion) =>
      encodeRemoteClusterStateRequestPayload({
        transportVersion,
        indices: indexPatterns,
        includeMetadata: true,
        includeNodes: false,
      }), timeoutMs);
    return decodeRemoteIndexMetadataListResponse(response, response.requestId, response.transportVersion);
  }

  async resolveIndex(
    alias: string,
    names: string[],
    options: ResolveIndexRequestOptions = {},
    timeoutMs = 30_000,
  ) {
    const cluster = await this.resolveCluster(alias, undefined, timeoutMs);
    if (cluster.connected !== true) {
      throw new Error(typeof cluster.error === "string" ? cluster.error : `remote cluster [${alias}] is not connected`);
    }
    const response = await this.request(alias, RESOLVE_INDEX_ACTION, (transportVersion) =>
      encodeResolveIndexRequestPayload(names, options, transportVersion), timeoutMs);
    return decodeResolveIndexResponse(response, response.transportVersion);
  }

  async readLeaderShardStats(
    alias: string,
    indexName: string,
    indexUuid: string,
    expectedShardCount: number,
  ): Promise<RemoteLeaderShardStats[]> {
    const response = await this.request(alias, INDICES_STATS_ACTION, (transportVersion) =>
      encodeIndicesStatsRequestPayload(transportVersion, indexName));
    return decodeLeaderShardStatsResponse(
      response,
      response.requestId,
      response.transportVersion,
      indexName,
      indexUuid,
      expectedShardCount,
    );
  }

  #shouldCompress(runtime: RemoteClusterRuntime, action: string): boolean {
    return runtime.config.transportCompression === true
      || (runtime.config.transportCompression === "indexing_data" && action === CCR_SHARD_CHANGES_ACTION);
  }

  async addCcrRetentionLease(
    alias: string,
    shard: CcrRetentionLeaseShard,
    id: string,
    retainingSequenceNumber: number,
  ): Promise<void> {
    const response = await this.request(
      alias,
      CCR_RETENTION_LEASE_ADD_ACTION,
      encodeCcrRetentionLeaseAddRequest(shard, id, retainingSequenceNumber),
    );
    decodeCcrRetentionLeaseActionResponse(response, response.requestId, response.transportVersion, CCR_RETENTION_LEASE_ADD_ACTION);
  }

  async renewCcrRetentionLease(
    alias: string,
    shard: CcrRetentionLeaseShard,
    id: string,
    retainingSequenceNumber: number,
  ): Promise<void> {
    const response = await this.request(
      alias,
      CCR_RETENTION_LEASE_RENEW_ACTION,
      encodeCcrRetentionLeaseRenewRequest(shard, id, retainingSequenceNumber),
    );
    decodeCcrRetentionLeaseActionResponse(response, response.requestId, response.transportVersion, CCR_RETENTION_LEASE_RENEW_ACTION);
  }

  async removeCcrRetentionLease(alias: string, shard: CcrRetentionLeaseShard, id: string): Promise<void> {
    const response = await this.request(alias, CCR_RETENTION_LEASE_REMOVE_ACTION, encodeCcrRetentionLeaseRemoveRequest(shard, id));
    decodeCcrRetentionLeaseActionResponse(response, response.requestId, response.transportVersion, CCR_RETENTION_LEASE_REMOVE_ACTION);
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#timer) clearInterval(this.#timer);
    for (const runtime of this.#clusters.values()) this.#closeRuntime(runtime);
    this.#clusters.clear();
  }

  async #reconcile(settings: ClusterSettings): Promise<void> {
    const configured = new Map(configuredRemoteClusters(settings).map((config) => [config.alias, config]));
    for (const [alias, runtime] of this.#clusters) {
      const config = configured.get(alias);
      if (config && JSON.stringify(config) === runtime.signature) continue;
      this.#closeRuntime(runtime);
      this.#clusters.delete(alias);
    }

    for (const [alias, config] of configured) {
      let runtime = this.#clusters.get(alias);
      if (!runtime) {
        runtime = {
          config,
          signature: JSON.stringify(config),
          connectedSockets: new Map(),
          targetConnectPromises: new Map(),
          pendingSockets: new Map(),
          discoveredNodes: new Map(),
          pendingRequests: new Map(),
          connecting: 0,
          nextAddress: 0,
          requestCursor: 0,
          retryAfter: 0,
          lastDiscoveryAt: 0,
          lastDiscoveryAttemptAt: 0,
          discoveryInProgress: false,
        };
        this.#clusters.set(alias, runtime);
      }
      this.#fillConnections(runtime);
    }
  }

  #fillConnections(runtime: RemoteClusterRuntime): void {
    if (runtime.config.mode === "proxy") {
      this.#fillProxyConnections(runtime);
      return;
    }
    this.#fillSniffConnections(runtime);
  }

  #fillProxyConnections(runtime: RemoteClusterRuntime): void {
    const connected = [...runtime.connectedSockets.keys()]
      .filter((socket) => socket.readyState === "open" && !socket.destroyed).length;
    const missing = runtime.config.connectionCount - connected - runtime.connecting;
    if (missing <= 0 || Date.now() < runtime.retryAfter) return;

    for (let index = 0; index < missing; index += 1) {
      const address = runtime.config.addresses[runtime.nextAddress % runtime.config.addresses.length];
      if (!address) break;
      runtime.nextAddress += 1;
      this.#connect(runtime, address, false);
    }
  }

  #fillSniffConnections(runtime: RemoteClusterRuntime): void {
    const connectedNodeIds = this.#connectedNodeIds(runtime);
    const pendingNodeIds = new Set([...runtime.pendingSockets.values()]
      .flatMap((pending) => pending.expectedNodeId ? [pending.expectedNodeId] : []));
    const missing = runtime.config.connectionCount - connectedNodeIds.size - runtime.connecting;
    const occupiedAddresses = new Set([
      ...[...runtime.connectedSockets.values()].map((node) => node.address),
      ...[...runtime.pendingSockets.values()].map((node) => node.address),
    ]);
    const occupiedNodeIds = new Set([...connectedNodeIds, ...pendingNodeIds]);
    const candidates = [...runtime.discoveredNodes.values()].filter((node) =>
      isEligibleNode(node, runtime.config)
      && !occupiedNodeIds.has(node.id)
      && !occupiedAddresses.has(node.address));

    if (missing > 0 && Date.now() >= runtime.retryAfter) {
      for (const candidate of candidates.slice(0, missing)) {
        this.#connect(runtime, candidate.address, false, candidate.id);
      }
    }

    const now = Date.now();
    const discoveryIsDue = runtime.lastDiscoveryAt === 0
      || now - runtime.lastDiscoveryAt >= DISCOVERY_REFRESH_INTERVAL_MS
      || (connectedNodeIds.size === 0 && candidates.length === 0 && runtime.connecting === 0);
    const discoveryRetryDelay = runtime.lastDiscoveryAttemptAt > runtime.lastDiscoveryAt
      ? RECONNECT_DELAY_MS
      : DISCOVERY_REFRESH_INTERVAL_MS;
    const discoveryRetryIsDue = now - runtime.lastDiscoveryAttemptAt >= discoveryRetryDelay;
    if (discoveryIsDue && discoveryRetryIsDue && !runtime.discoveryInProgress && now >= runtime.retryAfter) {
      const seed = runtime.config.addresses[runtime.nextAddress % runtime.config.addresses.length];
      if (seed) {
        runtime.nextAddress += 1;
        runtime.discoveryInProgress = true;
        runtime.lastDiscoveryAttemptAt = now;
        this.#connect(runtime, seed, true);
      }
    }
  }

  #connect(runtime: RemoteClusterRuntime, address: string, discoverNodes: boolean, expectedNodeId?: string): void {
    runtime.connecting += 1;
    const compressionScheme = runtime.config.transportCompression === true ? runtime.config.compressionScheme : undefined;
    void openTransportSocket(address, this.#tls, runtime.config.serverName, discoverNodes, compressionScheme, (socket) => {
      runtime.pendingSockets.set(socket, {
        address,
        ...(expectedNodeId ? { expectedNodeId } : {}),
      });
      socket.once("close", () => {
        runtime.pendingSockets.delete(socket);
        this.#rejectSocketRequests(runtime, socket, new Error(`remote transport connection to [${address}] closed`));
        const wasConnected = runtime.connectedSockets.delete(socket);
        if (wasConnected) runtime.retryAfter = Date.now();
        if (wasConnected && !this.#closed && this.#clusters.get(runtime.config.alias) === runtime) {
          void this.refresh().catch(() => undefined);
        }
      });
    }, (socket, frame) => {
      this.#handleTransportFrame(runtime, socket, frame);
    }).then((opened) => {
      const { socket, node, discoveredNodes, transportVersion } = opened;
      if (this.#closed || this.#clusters.get(runtime.config.alias) !== runtime || socket.destroyed) {
        socket.destroy();
        return;
      }
      runtime.pendingSockets.delete(socket);

      if (discoverNodes) {
        runtime.discoveredNodes.clear();
        for (const discoveredNode of discoveredNodes) runtime.discoveredNodes.set(discoveredNode.id, discoveredNode);
        runtime.lastDiscoveryAt = Date.now();
        const currentNodeIds = new Set(runtime.discoveredNodes.keys());
        for (const [connectedSocket, connectedNode] of runtime.connectedSockets) {
          if (!currentNodeIds.has(connectedNode.nodeId)) connectedSocket.destroy();
        }
      }

      if (runtime.config.mode === "sniff") {
        if (expectedNodeId && expectedNodeId !== node.id) runtime.discoveredNodes.delete(expectedNodeId);
        runtime.discoveredNodes.set(node.id, node);
        if (!isEligibleNode(node, runtime.config)) {
          socket.destroy();
          return;
        }
        const alreadyConnected = [...runtime.connectedSockets].some(([connectedSocket, connectedNode]) =>
          connectedSocket !== socket && !connectedSocket.destroyed && connectedNode.nodeId === node.id);
        if (alreadyConnected || this.#connectedNodeIds(runtime).size >= runtime.config.connectionCount) {
          socket.destroy();
          return;
        }
      }

      runtime.connectedSockets.set(socket, { address, nodeId: node.id, transportVersion, versionId: node.versionId });
    }).catch(() => {
      runtime.retryAfter = Date.now() + RECONNECT_DELAY_MS;
    }).finally(() => {
      runtime.connecting = Math.max(0, runtime.connecting - 1);
      if (discoverNodes) runtime.discoveryInProgress = false;
      if (!this.#closed && this.#clusters.get(runtime.config.alias) === runtime) {
        void this.refresh().catch(() => undefined);
      }
    });
  }

  #connectedNodeIds(runtime: RemoteClusterRuntime): Set<string> {
    return new Set([...runtime.connectedSockets]
      .filter(([socket]) => socket.readyState === "open" && !socket.destroyed)
      .map(([, node]) => node.nodeId));
  }

  #handleTransportFrame(
    runtime: RemoteClusterRuntime,
    socket: Socket,
    frame: ElasticsearchTransportPacket,
  ): void {
    const requests = runtime.pendingRequests.get(socket);
    if (!requests?.has(frame.requestId)) return;
    try {
      const packet = decodeTransportActionResponsePacket(
        frame,
        frame.requestId,
        requests.get(frame.requestId)!.transportVersion,
      );
      this.#settleTransportRequest(runtime, socket, frame.requestId, packet);
    } catch (error) {
      this.#settleTransportRequest(runtime, socket, frame.requestId, undefined,
        error instanceof Error ? error : new Error(String(error)));
    }
  }

  #settleTransportRequest(
    runtime: RemoteClusterRuntime,
    socket: Socket,
    requestId: bigint,
    packet?: ElasticsearchTransportPacket,
    error?: Error,
  ): void {
    const requests = runtime.pendingRequests.get(socket);
    const pending = requests?.get(requestId);
    if (!requests || !pending) return;
    requests.delete(requestId);
    if (requests.size === 0) runtime.pendingRequests.delete(socket);
    clearTimeout(pending.timeout);
    if (error) pending.reject(error);
    else if (packet) pending.resolve(packet);
    else pending.reject(new Error("remote transport request completed without a response"));
  }

  #rejectSocketRequests(runtime: RemoteClusterRuntime, socket: Socket, error: Error): void {
    const requests = runtime.pendingRequests.get(socket);
    if (!requests) return;
    for (const requestId of requests.keys()) {
      this.#settleTransportRequest(runtime, socket, requestId, undefined, error);
    }
  }

  #closeRuntime(runtime: RemoteClusterRuntime): void {
    for (const socket of runtime.pendingRequests.keys()) {
      this.#rejectSocketRequests(runtime, socket, new Error(`remote cluster [${runtime.config.alias}] connection pool closed`));
    }
    for (const socket of runtime.pendingSockets.keys()) socket.destroy();
    for (const socket of runtime.connectedSockets.keys()) socket.destroy();
    runtime.targetConnectPromises.clear();
    runtime.pendingSockets.clear();
    runtime.connectedSockets.clear();
    runtime.discoveredNodes.clear();
  }
}
