import { ApiError, badRequest, conflict } from "./errors.js";
import { normalizeCcrFollowRequest } from "./ccr.js";
import type { ElasticsearchEngine } from "./engine.js";
import type { CcrFollowerRecord, CcrFollowerShardRecord, IndexDefinition } from "./types.js";
import type { RemoteClusterConnections } from "./remote-cluster-connections.js";
import { configuredRemoteClusters } from "./remote-clusters.js";
import type { RemoteIndexMetadata } from "./transport-cluster-state.js";
import type { RemoteLeaderShardStats } from "./ccr-stats-transport.js";
import { ccrRetentionLeaseId } from "./ccr-retention-transport.js";

const CCR_RETENTION_LEASE_RENEW_INTERVAL_MS = 30_000;
const CCR_RETAIN_ALL_SEQUENCE_NUMBER = -1;

function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const name = prefix ? `${prefix}.${key}` : key;
    if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) {
      Object.assign(flattened, flattenSettings(entry as Record<string, unknown>, name));
    } else {
      flattened[name] = entry;
    }
  }
  return flattened;
}

function getSetting(settings: Record<string, unknown>, key: string): unknown {
  if (settings[key] !== undefined) return settings[key];
  let value: unknown = settings;
  for (const part of key.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[part];
  }
  return value;
}

function remoteSettings(metadata: RemoteIndexMetadata): Record<string, unknown> {
  const settings = flattenSettings(metadata.settings);
  for (const key of Object.keys(settings)) {
    if (/^index\.(?:uuid|creation_date|provided_name|version\.created|history\.uuid)$/.test(key)) delete settings[key];
  }
  return settings;
}

function durationMilliseconds(value: unknown, fallback: number): number {
  if (typeof value !== "string") return fallback;
  const match = /^(\d+)(nanos|micros|ms|s|m|h|d)$/.exec(value);
  if (!match) return fallback;
  const quantity = Number(match[1]);
  const unit = match[2];
  const multiplier = unit === "d" ? 86_400_000
    : unit === "h" ? 3_600_000
      : unit === "m" ? 60_000
        : unit === "s" ? 1_000
          : unit === "micros" ? 0.001 : unit === "nanos" ? 0.000001 : 1;
  const result = quantity * multiplier;
  return Number.isFinite(result) ? Math.max(1, Math.ceil(result)) : fallback;
}

function byteSize(value: unknown, fallback: number): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0) return value;
  if (typeof value !== "string") return fallback;
  const match = /^(\d+)(b|kb|mb|gb|tb|pb)?$/i.exec(value);
  if (!match) return fallback;
  const multipliers: Record<string, number> = {
    b: 1,
    kb: 1024,
    mb: 1024 ** 2,
    gb: 1024 ** 3,
    tb: 1024 ** 4,
    pb: 1024 ** 5,
  };
  const amount = Number(match[1]);
  const multiplier = multipliers[(match[2] ?? "b").toLowerCase()]!;
  const result = amount * multiplier;
  return Number.isSafeInteger(result) && result > 0 ? result : fallback;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function clearLastError<T extends { lastError?: string }>(record: T): Omit<T, "lastError"> {
  const { lastError: _lastError, ...rest } = record;
  return rest;
}

function followerShardRecord(shard: RemoteLeaderShardStats): CcrFollowerShardRecord {
  return {
    shardId: shard.shardId,
    historyUuid: shard.historyUuid,
    initialized: false,
    leaderGlobalCheckpoint: shard.globalCheckpoint,
    leaderMaxSeqNo: shard.maxSeqNo,
    totalReadOperations: 0,
    totalWrittenOperations: 0,
  };
}

function dataStreamNameForLeader(indexName: string, settings: Record<string, unknown>): string | undefined {
  const hidden = settings["index.hidden"] === true || settings["index.hidden"] === "true";
  if (!hidden) return undefined;
  return /^\.ds-(.+)-\d{4}\.\d{2}\.\d{2}-\d{6,}$/.exec(indexName)?.[1];
}

function indexDefinition(metadata: RemoteIndexMetadata, settingsOverrides: Record<string, unknown>): IndexDefinition {
  return {
    settings: {
      ...remoteSettings(metadata),
      ...flattenSettings(settingsOverrides),
      "index.number_of_shards": metadata.primaryTerms.length,
    },
    mappings: metadata.mappings,
    aliases: metadata.aliases,
  };
}

export class CcrFollowerService {
  readonly #engine: ElasticsearchEngine;
  readonly #remoteClusters: RemoteClusterConnections;
  readonly #isMaster: () => boolean;
  readonly #workers = new Map<string, Promise<void>>();
  readonly #retentionLeaseRenewals = new Map<string, Promise<void>>();
  readonly #lastStatsPersisted = new Map<string, number>();
  #timer: NodeJS.Timeout | undefined;
  #closed = false;

  constructor(engine: ElasticsearchEngine, remoteClusters: RemoteClusterConnections, isMaster: () => boolean) {
    this.#engine = engine;
    this.#remoteClusters = remoteClusters;
    this.#isMaster = isMaster;
  }

  start(): void {
    if (this.#closed || this.#timer) return;
    this.#timer = setInterval(() => this.#reconcile(), 500);
    this.#timer.unref();
    this.#reconcile();
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#timer) clearInterval(this.#timer);
    this.#timer = undefined;
    await Promise.allSettled(this.#workers.values());
  }

  async createFollower(indexName: string, body: unknown): Promise<CcrFollowerRecord> {
    const request = normalizeCcrFollowRequest(body);
    if (!configuredRemoteClusters(this.#engine.getClusterSettings()).some((cluster) => cluster.alias === request.remoteCluster)) {
      throw badRequest(`remote cluster [${request.remoteCluster}] must be configured before creating a follower index`);
    }

    const metadata = await this.#remoteClusters.readIndexMetadata(request.remoteCluster, request.leaderIndex);
    if (metadata.state !== "open") throw conflict("index_closed_exception", `leader index [${request.leaderIndex}] is closed`);
    const leaderDataStreamName = dataStreamNameForLeader(request.leaderIndex, metadata.settings);
    const dataStreamName = leaderDataStreamName
      ? request.dataStreamName ?? leaderDataStreamName
      : undefined;
    const shardStats = await this.#remoteClusters.readLeaderShardStats(
      request.remoteCluster,
      request.leaderIndex,
      metadata.uuid,
      metadata.primaryTerms.length,
    );
    const numberOfShards = metadata.primaryTerms.length;
    if (numberOfShards < 1 || shardStats.length !== numberOfShards) {
      throw new Error(`leader index [${request.leaderIndex}] returned an invalid primary shard count`);
    }
    const flattenedOverrides = flattenSettings(request.settings);
    const requestedShardCount = getSetting(flattenedOverrides, "index.number_of_shards") ?? flattenedOverrides.number_of_shards;
    if (requestedShardCount !== undefined && Number(requestedShardCount) !== numberOfShards) {
      throw badRequest(`follower settings must preserve leader shard count [${numberOfShards}]`);
    }

    const now = Date.now();
    const follower: CcrFollowerRecord = {
      followerIndex: indexName,
      ...(dataStreamName ? { dataStreamName } : {}),
      remoteCluster: request.remoteCluster,
      leaderIndex: request.leaderIndex,
      leaderIndexUuid: metadata.uuid,
      status: "active",
      options: request.options,
      settingsOverrides: flattenedOverrides,
      mappingVersion: metadata.mappingVersion,
      settingsVersion: metadata.settingsVersion,
      aliasesVersion: metadata.aliasesVersion,
      shards: [...shardStats].sort((left, right) => left.shardId - right.shardId).map(followerShardRecord),
      createdAt: now,
    };
    await this.#engine.createCcrFollowerIndex(indexName, indexDefinition(metadata, request.settings), follower);
    this.#reconcile();
    return this.#engine.getCcrFollowerRecord(indexName);
  }

  async pauseFollower(indexName: string): Promise<void> {
    const follower = this.#engine.getCcrFollowerRecord(indexName);
    if (follower.status !== "paused") {
      await this.#engine.putCcrFollowerRecord({ ...follower, status: "paused" });
    }
    const worker = this.#workers.get(indexName);
    if (worker) await worker;
  }

  async resumeFollower(indexName: string, body: unknown): Promise<void> {
    const follower = this.#engine.getCcrFollowerRecord(indexName);
    const update = body === undefined ? {} : body;
    if (update === null || typeof update !== "object" || Array.isArray(update)) {
      throw badRequest("cross-cluster replication resume request must be an object");
    }
    const allowed = new Set(Object.keys(follower.options));
    const unknown = Object.keys(update as Record<string, unknown>).find((key) => !allowed.has(key));
    if (unknown) throw badRequest(`unknown cross-cluster replication resume field [${unknown}]`);
    const normalized = normalizeCcrFollowRequest({
      remote_cluster: follower.remoteCluster,
      leader_index: follower.leaderIndex,
      ...follower.options,
      ...(update as Record<string, unknown>),
    });
    await this.#engine.putCcrFollowerRecord({
      ...clearLastError(follower),
      status: "active",
      options: normalized.options,
      shards: follower.shards.map(clearLastError),
    });
    this.#reconcile();
  }

  async unfollow(indexName: string): Promise<void> {
    await this.pauseFollower(indexName);
    const follower = this.#engine.getCcrFollowerRecord(indexName);
    const followerIndex = this.#engine.getIndex(indexName);
    await this.#engine.unfollowCcrIndex(indexName);
    const leaseId = this.#retentionLeaseId(follower, followerIndex.uuid ?? followerIndex.name);
    const leaderShards = await this.#remoteClusters.readLeaderShardStats(
      follower.remoteCluster,
      follower.leaderIndex,
      follower.leaderIndexUuid,
      follower.shards.length,
    );
    for (const stat of leaderShards) {
      if (!stat.retentionLeases.some((lease) => lease.id === leaseId)) continue;
      const leaderShard = {
        indexName: follower.leaderIndex,
        indexUuid: follower.leaderIndexUuid,
        shardId: stat.shardId,
      };
      try {
        await this.#remoteClusters.removeCcrRetentionLease(follower.remoteCluster, leaderShard, leaseId);
      } catch (error) {
        const latest = await this.#remoteClusters.readLeaderShardStats(
          follower.remoteCluster,
          follower.leaderIndex,
          follower.leaderIndexUuid,
          follower.shards.length,
        );
        if (latest[stat.shardId]?.retentionLeases.some((lease) => lease.id === leaseId)) throw error;
      }
    }
  }

  getFollowerInfo(patterns: string): Record<string, unknown> {
    const requested = new Set<string>();
    for (const pattern of patterns.split(",").map((part) => part.trim()).filter(Boolean)) {
      try {
        for (const index of this.#engine.listIndices(pattern)) requested.add(index.name);
      } catch (error) {
        if (!/[?*]/.test(pattern)) throw error;
      }
    }
    const followerIndices = this.#engine.getCcrFollowerRecords()
      .filter((follower) => requested.has(follower.followerIndex))
      .map((follower) => ({
        follower_index: follower.followerIndex,
        remote_cluster: follower.remoteCluster,
        leader_index: follower.leaderIndex,
        status: follower.status,
        parameters: follower.options,
        time_since_last_read_millis: follower.lastReadAt === undefined ? null : Math.max(0, Date.now() - follower.lastReadAt),
        ...(follower.status === "failed" && follower.lastError
          ? { fatal_exception: { type: "exception", reason: follower.lastError } }
          : {}),
      }));
    return { follower_indices: followerIndices };
  }

  getStats(patterns?: string): Record<string, unknown> {
    const selected = patterns === undefined
      ? this.#engine.getCcrFollowerRecords()
      : (this.getFollowerInfo(patterns).follower_indices as Array<{ follower_index: string }>)
        .flatMap(({ follower_index }) => this.#engine.getCcrFollowerRecords().filter((record) => record.followerIndex === follower_index));
    const indices: Record<string, unknown> = {};
    for (const follower of selected) {
      const shards = Object.fromEntries(follower.shards.map((shard) => [shard.shardId, {
        leader_global_checkpoint: shard.leaderGlobalCheckpoint,
        leader_max_seq_no: shard.leaderMaxSeqNo,
        follower_global_checkpoint: (this.#engine.getGlobalCheckpoints(follower.followerIndex)[shard.shardId] ?? -1),
        operations_read: shard.totalReadOperations,
        operations_written: shard.totalWrittenOperations,
        ...(shard.lastError ? { last_error: shard.lastError } : {}),
      }]));
      indices[follower.followerIndex] = {
        leader_index: follower.leaderIndex,
        remote_cluster: follower.remoteCluster,
        status: follower.status,
        shards,
      };
    }
    return {
      follow_stats: { indices },
      auto_follow_stats: {
        number_of_failed_follow_indices: this.#engine.getCcrAutoFollowPatterns().reduce((count, pattern) => count + pattern.failed_leader_indices.length, 0),
        number_of_successful_follow_indices: this.#engine.getCcrAutoFollowPatterns().reduce((count, pattern) => count + pattern.followed_leader_indices.length, 0),
      },
    };
  }

  #reconcile(): void {
    if (this.#closed || !this.#isMaster()) return;
    for (const follower of this.#engine.getCcrFollowerRecords()) {
      if (follower.status !== "active" || this.#workers.has(follower.followerIndex)) continue;
      const worker = this.#runFollower(follower.followerIndex);
      this.#workers.set(follower.followerIndex, worker);
      void worker.finally(() => {
        if (this.#workers.get(follower.followerIndex) === worker) this.#workers.delete(follower.followerIndex);
      });
    }
  }

  async #runFollower(indexName: string): Promise<void> {
    let retryDelay = 500;
    const retentionLeaseTimer = setInterval(() => {
      if (this.#retentionLeaseRenewals.has(indexName)) return;
      let renewal: Promise<void>;
      renewal = this.#renewFollowerRetentionLeases(indexName).catch((error) => {
        if (!this.#closed) console.warn(`[ccr] retention lease renewal failed for follower [${indexName}]: ${errorMessage(error)}`);
      }).finally(() => {
        if (this.#retentionLeaseRenewals.get(indexName) === renewal) this.#retentionLeaseRenewals.delete(indexName);
      });
      this.#retentionLeaseRenewals.set(indexName, renewal);
    }, CCR_RETENTION_LEASE_RENEW_INTERVAL_MS);
    retentionLeaseTimer.unref();
    try {
      while (!this.#closed && this.#isMaster()) {
        let follower: CcrFollowerRecord;
        try {
          follower = this.#engine.getCcrFollowerRecord(indexName);
        } catch {
          return;
        }
        if (follower.status !== "active") return;
        try {
          await this.#syncFollower(follower);
          retryDelay = 500;
        } catch (error) {
          const message = errorMessage(error);
          const fatal = error instanceof ApiError && error.statusCode >= 400 && error.statusCode < 500;
          try {
            const current = this.#engine.getCcrFollowerRecord(indexName);
            if (current.status === "active") {
              await this.#engine.putCcrFollowerRecord({
                ...current,
                status: fatal ? "failed" : "active",
                lastError: message,
                shards: current.shards.map((shard) => ({ ...shard, ...(fatal ? { lastError: message } : {}) })),
              });
            }
          } catch {
            return;
          }
          if (fatal) return;
          const maxRetryDelay = durationMilliseconds(follower.options.max_retry_delay, 500);
          await new Promise((resolve) => setTimeout(resolve, Math.min(maxRetryDelay, retryDelay)));
          retryDelay = Math.min(maxRetryDelay, retryDelay * 2);
        }
      }
    } finally {
      clearInterval(retentionLeaseTimer);
      await this.#retentionLeaseRenewals.get(indexName);
    }
  }

  async #syncFollower(initial: CcrFollowerRecord): Promise<void> {
    let follower = this.#engine.getCcrFollowerRecord(initial.followerIndex);
    const leader = await this.#remoteClusters.readIndexMetadata(follower.remoteCluster, follower.leaderIndex);
    if (leader.uuid !== follower.leaderIndexUuid) {
      throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader index [${follower.leaderIndex}] was recreated with a different UUID`);
    }
    if (leader.state !== "open") throw conflict("index_closed_exception", `leader index [${follower.leaderIndex}] is closed`);
    const shardStats = await this.#remoteClusters.readLeaderShardStats(
      follower.remoteCluster,
      follower.leaderIndex,
      follower.leaderIndexUuid,
      follower.shards.length,
    );
    if (follower.mappingVersion !== leader.mappingVersion
      || follower.settingsVersion !== leader.settingsVersion
      || follower.aliasesVersion !== leader.aliasesVersion) {
      await this.#engine.applyCcrLeaderMetadata(
        follower.followerIndex,
        remoteSettings(leader),
        leader.mappings,
        leader.aliases,
        follower.settingsOverrides,
      );
      follower = {
        ...follower,
        mappingVersion: leader.mappingVersion,
        settingsVersion: leader.settingsVersion,
        aliasesVersion: leader.aliasesVersion,
      };
      await this.#engine.putCcrFollowerRecord(follower);
    }

    for (const initialStat of shardStats) {
      if (this.#closed || !this.#isMaster()) return;
      let stat = initialStat;
      follower = this.#engine.getCcrFollowerRecord(initial.followerIndex);
      let shard = follower.shards[stat.shardId];
      if (!shard) throw new Error(`leader index [${follower.leaderIndex}] returned unknown shard [${stat.shardId}]`);
      if (shard.historyUuid && shard.historyUuid !== stat.historyUuid) {
        throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader shard [${follower.leaderIndex}][${stat.shardId}] history UUID changed`);
      }
      const checkpointsBeforeRestore = this.#engine.getGlobalCheckpoints(follower.followerIndex);
      const leaseId = this.#retentionLeaseId(
        follower,
        this.#engine.getIndex(follower.followerIndex).uuid ?? follower.followerIndex,
      );
      await this.#ensureRetentionLease(
        follower,
        stat,
        leaseId,
        shard.initialized ? (checkpointsBeforeRestore[stat.shardId] ?? -1) + 1 : CCR_RETAIN_ALL_SEQUENCE_NUMBER,
      );
      if (!shard.initialized) {
        const latestStats = await this.#remoteClusters.readLeaderShardStats(
          follower.remoteCluster,
          follower.leaderIndex,
          follower.leaderIndexUuid,
          follower.shards.length,
        );
        const latestStat = latestStats.find((candidate) => candidate.shardId === stat.shardId);
        if (!latestStat) throw new Error(`leader index [${follower.leaderIndex}] returned no statistics for shard [${stat.shardId}]`);
        if (latestStat.historyUuid !== stat.historyUuid) {
          throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader shard [${follower.leaderIndex}][${stat.shardId}] history UUID changed`);
        }
        stat = latestStat;
        const existingCommit = await this.#engine.getCcrRestoredShardCommit(follower.followerIndex, stat.shardId);
        if (!existingCommit || existingCommit.leaderShard.indexUuid !== follower.leaderIndexUuid) {
          const leaderShard = {
            indexName: follower.leaderIndex,
            indexUuid: follower.leaderIndexUuid,
            shardId: stat.shardId,
          };
          const session = await this.#remoteClusters.openCcrRestoreSession(follower.remoteCluster, leaderShard);
          try {
            await this.#engine.restoreCcrShardCommit(
              follower.followerIndex,
              stat.shardId,
              leaderShard,
              session,
              session.readFileChunk,
            );
          } finally {
            await session.close().catch(() => undefined);
          }
        }
        shard = {
          ...clearLastError(shard!),
          historyUuid: stat.historyUuid,
          initialized: true,
          leaderGlobalCheckpoint: stat.globalCheckpoint,
          leaderMaxSeqNo: stat.maxSeqNo,
          lastReadAt: Date.now(),
        };
        const shards = [...follower.shards];
        shards[stat.shardId] = shard!;
        follower = { ...clearLastError(follower), shards, lastReadAt: Date.now() };
        await this.#engine.putCcrFollowerRecord(follower);
      }

      const checkpoints = this.#engine.getGlobalCheckpoints(follower.followerIndex);
      const fromSeqNo = (checkpoints[stat.shardId] ?? -1) + 1;
      const maxOperationCount = Number(follower.options.max_read_request_operation_count ?? 5_120);
      const configuredTimeout = durationMilliseconds(follower.options.read_poll_timeout, 1_000);
      const response = await this.#remoteClusters.readCcrShardChanges(follower.remoteCluster, {
        indexName: follower.leaderIndex,
        indexUuid: follower.leaderIndexUuid,
        shardId: stat.shardId,
        historyUuid: stat.historyUuid,
        fromSeqNo,
        maxOperationCount,
        pollTimeoutMs: Math.min(configuredTimeout, 2_147_480_000),
        maxBatchSizeBytes: byteSize(follower.options.max_read_request_size, 32 * 1024 * 1024),
      });
      if (!this.#isMaster() || this.#closed) return;
      if (response.mappingVersion !== follower.mappingVersion
        || response.settingsVersion !== follower.settingsVersion
        || response.aliasesVersion !== follower.aliasesVersion) {
        const refreshed = await this.#remoteClusters.readIndexMetadata(follower.remoteCluster, follower.leaderIndex);
        if (refreshed.uuid !== follower.leaderIndexUuid) {
          throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader index [${follower.leaderIndex}] was recreated with a different UUID`);
        }
        await this.#engine.applyCcrLeaderMetadata(
          follower.followerIndex,
          remoteSettings(refreshed),
          refreshed.mappings,
          refreshed.aliases,
          follower.settingsOverrides,
        );
        follower = {
          ...follower,
          mappingVersion: refreshed.mappingVersion,
          settingsVersion: refreshed.settingsVersion,
          aliasesVersion: refreshed.aliasesVersion,
        };
      }
      const maxWriteOperationCount = Number(follower.options.max_write_request_operation_count ?? 5_120);
      const maxWriteRequestBytes = byteSize(follower.options.max_write_request_size, Number.MAX_SAFE_INTEGER);
      let applied = 0;
      let batch: typeof response.operations = [];
      let batchBytes = 0;
      const flushBatch = async (): Promise<void> => {
        if (batch.length === 0) return;
        const result = await this.#engine.applyCcrShardChanges(follower.followerIndex, stat.shardId, {
          ...response,
          operations: batch,
        });
        applied += result.applied;
        batch = [];
        batchBytes = 0;
      };
      for (const operation of response.operations) {
        const operationBytes = Buffer.byteLength(JSON.stringify(operation), "utf8");
        if (batch.length > 0 && (batch.length >= maxWriteOperationCount || batchBytes + operationBytes > maxWriteRequestBytes)) {
          await flushBatch();
        }
        batch.push(operation);
        batchBytes += operationBytes;
      }
      await flushBatch();
      const now = Date.now();
      const current = this.#engine.getCcrFollowerRecord(follower.followerIndex);
      const currentShard = current.shards[stat.shardId]!;
      const shards = [...current.shards];
      shards[stat.shardId] = {
        ...clearLastError(currentShard),
        leaderGlobalCheckpoint: response.globalCheckpoint,
        leaderMaxSeqNo: response.maxSeqNo,
        totalReadOperations: currentShard.totalReadOperations + response.operations.length,
        totalWrittenOperations: currentShard.totalWrittenOperations + applied,
        lastReadAt: now,
      };
      const updated = {
        ...clearLastError(current),
        mappingVersion: follower.mappingVersion,
        settingsVersion: follower.settingsVersion,
        aliasesVersion: follower.aliasesVersion,
        shards,
        lastReadAt: now,
      };
      if (response.operations.length > 0 || now - (this.#lastStatsPersisted.get(follower.followerIndex) ?? 0) >= 5_000) {
        await this.#engine.putCcrFollowerRecord(updated);
        this.#lastStatsPersisted.set(follower.followerIndex, now);
      }
    }
  }

  #retentionLeaseId(follower: CcrFollowerRecord, followerIndexUuid: string): string {
    return ccrRetentionLeaseId({
      localClusterName: this.#engine.clusterName,
      followerIndex: follower.followerIndex,
      followerIndexUuid,
      remoteClusterAlias: follower.remoteCluster,
      leaderIndex: follower.leaderIndex,
      leaderIndexUuid: follower.leaderIndexUuid,
    });
  }

  async #renewFollowerRetentionLeases(indexName: string): Promise<void> {
    let follower: CcrFollowerRecord;
    try {
      follower = this.#engine.getCcrFollowerRecord(indexName);
    } catch {
      return;
    }
    if (follower.status !== "active") return;
    const leaderShards = await this.#remoteClusters.readLeaderShardStats(
      follower.remoteCluster,
      follower.leaderIndex,
      follower.leaderIndexUuid,
      follower.shards.length,
    );
    const checkpoints = this.#engine.getGlobalCheckpoints(follower.followerIndex);
    const leaseId = this.#retentionLeaseId(
      follower,
      this.#engine.getIndex(follower.followerIndex).uuid ?? follower.followerIndex,
    );
    for (const stat of leaderShards) {
      if (!this.#isMaster() || this.#closed) return;
      const shard = follower.shards[stat.shardId];
      if (!shard) continue;
      const retainingSequenceNumber = shard.initialized
        ? (checkpoints[stat.shardId] ?? -1) + 1
        : CCR_RETAIN_ALL_SEQUENCE_NUMBER;
      await this.#ensureRetentionLease(follower, stat, leaseId, retainingSequenceNumber);
    }
  }

  async #ensureRetentionLease(
    follower: CcrFollowerRecord,
    stat: RemoteLeaderShardStats,
    leaseId: string,
    retainingSequenceNumber: number,
  ): Promise<void> {
    const shard = { indexName: follower.leaderIndex, indexUuid: follower.leaderIndexUuid, shardId: stat.shardId };
    if (stat.retentionLeases.some((lease) => lease.id === leaseId)) {
      try {
        await this.#remoteClusters.renewCcrRetentionLease(follower.remoteCluster, shard, leaseId, retainingSequenceNumber);
        return;
      } catch (error) {
        const latest = await this.#remoteClusters.readLeaderShardStats(
          follower.remoteCluster,
          follower.leaderIndex,
          follower.leaderIndexUuid,
          follower.shards.length,
        );
        if (latest[stat.shardId]?.retentionLeases.some((lease) => lease.id === leaseId)) throw error;
      }
    }
    try {
      await this.#remoteClusters.addCcrRetentionLease(follower.remoteCluster, shard, leaseId, retainingSequenceNumber);
    } catch (error) {
      const latest = await this.#remoteClusters.readLeaderShardStats(
        follower.remoteCluster,
        follower.leaderIndex,
        follower.leaderIndexUuid,
        follower.shards.length,
      );
      if (!latest[stat.shardId]?.retentionLeases.some((lease) => lease.id === leaseId)) throw error;
      await this.#remoteClusters.renewCcrRetentionLease(follower.remoteCluster, shard, leaseId, retainingSequenceNumber);
    }
  }
}
