import { createHash, randomUUID } from "node:crypto";
import { access, mkdir, open, readFile, readdir, realpath, rename, rm, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import { ApiError, badRequest, conflict, notFound } from "./errors.js";
import { AsyncMutex } from "./mutex.js";
import { SNAPSHOT_FEATURE_STATE_NAMES } from "./feature-states.js";
import type { ElasticsearchEngine, RestoreSnapshotOptions } from "./engine.js";
import type { SnapshotContents, SnapshotFeatureStateName, SnapshotRepositoryDefinition } from "./types.js";

export interface SnapshotInfo {
  snapshot: string;
  uuid: string;
  version: string;
  indices: string[];
  data_streams: string[];
  feature_states: SnapshotFeatureStateName[];
  state: "SUCCESS";
  include_global_state: boolean;
  metadata?: Record<string, unknown>;
  start_time: string;
  start_time_in_millis: number;
  end_time: string;
  end_time_in_millis: number;
  duration_in_millis: number;
  shards: { total: number; successful: number; failed: number };
}

export interface RepositoryMeteringInfo {
  repository_name: string;
  repository_type: string;
  repository_location: { base_path: string };
  repository_ephemeral_id: string;
  repository_started_at: number;
  repository_stopped_at?: number;
  archived: boolean;
  cluster_version?: number;
  request_counts: Record<string, number>;
}

interface ActiveRepositoryMetering {
  fingerprint: string;
  info: RepositoryMeteringInfo;
}

interface SnapshotFile {
  schema_version: 1;
  info: SnapshotInfo;
  contents: SnapshotContents;
  checksum: string;
}

interface SnapshotCreateOptions {
  indices?: string[];
  ignoreUnavailable?: boolean;
  includeGlobalState?: boolean;
  featureStates?: string[];
  metadata?: Record<string, unknown>;
}

function fileChecksum(value: Omit<SnapshotFile, "checksum">): string {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

function within(root: string, candidate: string): boolean {
  const path = relative(root, candidate);
  return path === "" || (path !== ".." && !path.startsWith(`..${sep}`) && !isAbsolute(path));
}

function matches(pattern: string, value: string): boolean {
  if (pattern === "_all" || pattern === "*") return true;
  const source = [...pattern].map((character) => character === "*"
    ? ".*"
    : character === "?"
      ? "."
      : ".+^${}()|[]\\".includes(character) ? `\\${character}` : character).join("");
  return new RegExp(`^${source}$`).test(value);
}

function snapshotPatterns(value: string): string[] {
  const names = value.split(",").map((name) => name.trim()).filter(Boolean);
  return names.length > 0 ? names : ["_all"];
}

function validSnapshotName(name: string): boolean {
  return /^[a-z0-9][a-z0-9._-]*$/.test(name);
}

function isMissing(error: unknown): boolean {
  return (error as NodeJS.ErrnoException).code === "ENOENT";
}

export class SnapshotRepositoryService {
  readonly #engine: ElasticsearchEngine;
  readonly #pathRepo: string[];
  readonly #writeMutex = new AsyncMutex();
  readonly #activeRepositoryMetering = new Map<string, ActiveRepositoryMetering>();
  readonly #archivedRepositoryMetering = new Map<string, RepositoryMeteringInfo>();
  #nextRepositoryEventPosition: number;

  constructor(engine: ElasticsearchEngine, pathRepo: string[]) {
    this.#engine = engine;
    this.#pathRepo = pathRepo.map((path) => resolve(path));
    this.#nextRepositoryEventPosition = engine.eventLogPosition;
    const startedAt = Date.now();
    for (const [name, repository] of Object.entries(engine.getSnapshotRepositories())) {
      this.#startRepositoryMetering(name, repository, startedAt);
    }
  }

  getRepositoryMetering(nodeId: string): Record<string, RepositoryMeteringInfo> {
    this.#syncRepositoryMetering();
    const entries = [
      ...[...this.#activeRepositoryMetering.values()].map(({ info }) => info),
      ...this.#archivedRepositoryMetering.values(),
    ].sort((left, right) => left.repository_name.localeCompare(right.repository_name)
      || left.repository_started_at - right.repository_started_at);
    return Object.fromEntries(entries.map((info) => [`${nodeId}:${info.repository_ephemeral_id}`, structuredClone(info)]));
  }

  clearArchivedRepositoryMetering(nodeId: string, maxArchiveVersion: number): Record<string, RepositoryMeteringInfo> {
    this.#syncRepositoryMetering();
    for (const [ephemeralId, info] of this.#archivedRepositoryMetering) {
      if ((info.cluster_version ?? Number.POSITIVE_INFINITY) <= maxArchiveVersion) {
        this.#archivedRepositoryMetering.delete(ephemeralId);
      }
    }
    return this.getRepositoryMetering(nodeId);
  }

  #startRepositoryMetering(name: string, repository: SnapshotRepositoryDefinition, startedAt: number): void {
    const fingerprint = JSON.stringify([repository.type, repository.uuid, repository.settings]);
    this.#activeRepositoryMetering.set(name, {
      fingerprint,
      info: {
        repository_name: name,
        repository_type: repository.type,
        repository_location: { base_path: String(repository.settings.location ?? "") },
        repository_ephemeral_id: randomUUID(),
        repository_started_at: startedAt,
        archived: false,
        request_counts: {},
      },
    });
  }

  #archiveRepositoryMetering(name: string, archiveVersion: number, stoppedAt: number): void {
    const active = this.#activeRepositoryMetering.get(name);
    if (!active) return;
    this.#activeRepositoryMetering.delete(name);
    const archived: RepositoryMeteringInfo = {
      ...active.info,
      repository_stopped_at: stoppedAt,
      archived: true,
      cluster_version: archiveVersion,
    };
    this.#archivedRepositoryMetering.set(archived.repository_ephemeral_id, archived);
  }

  #syncRepositoryMetering(): void {
    const eventPosition = this.#engine.eventLogPosition;
    for (let sequence = this.#nextRepositoryEventPosition; sequence < eventPosition; sequence += 1) {
      const event = this.#engine.readEventLog(sequence)?.event;
      if (event?.type === "put-snapshot-repository") {
        const now = Date.now();
        this.#archiveRepositoryMetering(event.name, sequence + 1, now);
        this.#startRepositoryMetering(event.name, event.repository, now);
      } else if (event?.type === "delete-snapshot-repository") {
        this.#archiveRepositoryMetering(event.name, sequence + 1, Date.now());
      }
    }
    this.#nextRepositoryEventPosition = eventPosition;

    const currentRepositories = this.#engine.getSnapshotRepositories();
    for (const name of this.#activeRepositoryMetering.keys()) {
      if (!Object.hasOwn(currentRepositories, name)) this.#archiveRepositoryMetering(name, eventPosition, Date.now());
    }
    for (const [name, repository] of Object.entries(currentRepositories)) {
      const active = this.#activeRepositoryMetering.get(name);
      const fingerprint = JSON.stringify([repository.type, repository.uuid, repository.settings]);
      if (!active) this.#startRepositoryMetering(name, repository, Date.now());
      else if (active.fingerprint !== fingerprint) {
        this.#archiveRepositoryMetering(name, eventPosition, Date.now());
        this.#startRepositoryMetering(name, repository, Date.now());
      }
    }
  }

  async register(name: string, value: unknown): Promise<{ acknowledged: true }> {
    if (!name || !/^[A-Za-z0-9_-]+$/.test(name)) throw badRequest(`invalid snapshot repository name [${name}]`);
    const body = value !== null && typeof value === "object" && !Array.isArray(value)
      ? value as Record<string, unknown>
      : undefined;
    if (!body || body.type !== "fs") {
      throw new ApiError(400, "repository_exception", "snapshot repositories currently require type [fs]");
    }
    const settings = body.settings !== null && typeof body.settings === "object" && !Array.isArray(body.settings)
      ? body.settings as Record<string, unknown>
      : undefined;
    if (!settings || typeof settings.location !== "string" || settings.location.trim() === "") {
      throw new ApiError(400, "repository_exception", "filesystem snapshot repositories require a non-empty [location]");
    }
    const repository = { type: "fs", settings } satisfies Omit<SnapshotRepositoryDefinition, "uuid">;
    await this.#resolveLocation(repository);
    await this.#engine.putSnapshotRepository(name, repository);
    return { acknowledged: true };
  }

  getRepositories(patterns?: string): Record<string, SnapshotRepositoryDefinition> {
    return this.#engine.getSnapshotRepositories(patterns);
  }

  async deleteRepositories(patterns: string): Promise<{ acknowledged: true }> {
    await this.#engine.deleteSnapshotRepositories(patterns);
    return { acknowledged: true };
  }

  async verify(name: string, node: { id: string; name: string; transportAddress: string }): Promise<Record<string, unknown>> {
    const repository = this.#engine.getSnapshotRepository(name);
    await this.#resolveLocation(repository);
    return {
      nodes: {
        [node.id]: { name: node.name, transport_address: node.transportAddress },
      },
    };
  }

  async create(name: string, snapshotName: string, options: SnapshotCreateOptions = {}): Promise<{ snapshot: SnapshotInfo }> {
    if (!validSnapshotName(snapshotName)) {
      throw new ApiError(400, "invalid_snapshot_name_exception", `invalid snapshot name [${snapshotName}]`);
    }
    return this.#writeMutex.runExclusive(async () => {
      const repository = this.#engine.getSnapshotRepository(name);
      if (repository.settings.readonly === true) throw new ApiError(403, "repository_exception", `repository [${name}] is read-only`);
      const location = await this.#resolveLocation(repository);
      const path = this.#snapshotPath(location, snapshotName);
      try {
        await access(path);
        throw conflict("snapshot_in_progress_exception", `snapshot [${snapshotName}] already exists`);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        if (!isMissing(error)) throw error;
      }

      const contents = this.#captureContents(options);
      const featureStates = Object.keys(contents.featureStates ?? {}) as SnapshotFeatureStateName[];
      const started = Date.now();
      const totalShards = contents.indices.reduce((total, index) => {
        const settings = index.metadata.settings;
        const indexSettings = settings.index !== null && typeof settings.index === "object" && !Array.isArray(settings.index)
          ? settings.index as Record<string, unknown>
          : settings;
        const shardCount = Number(indexSettings.number_of_shards ?? 1);
        return total + (Number.isSafeInteger(shardCount) && shardCount > 0 ? shardCount : 1);
      }, 0);
      const info: SnapshotInfo = {
        snapshot: snapshotName,
        uuid: randomUUID(),
        version: "9.6.0",
        indices: contents.indices.map(({ metadata }) => metadata.name),
        data_streams: contents.dataStreams.map(({ name: dataStreamName }) => dataStreamName),
        feature_states: featureStates,
        state: "SUCCESS",
        include_global_state: contents.globalState !== undefined,
        ...(options.metadata ? { metadata: structuredClone(options.metadata) } : {}),
        start_time: new Date(started).toISOString(),
        start_time_in_millis: started,
        end_time: new Date().toISOString(),
        end_time_in_millis: Date.now(),
        duration_in_millis: Math.max(0, Date.now() - started),
        shards: { total: totalShards, successful: totalShards, failed: 0 },
      };
      const file = this.#seal(info, contents);
      await this.#writeAtomic(path, file);
      return { snapshot: info };
    });
  }

  async getSnapshots(repositoryName: string, patterns = "_all"): Promise<{ snapshots: SnapshotInfo[] }> {
    const repository = this.#engine.getSnapshotRepository(repositoryName);
    const location = await this.#resolveLocation(repository);
    const files = await this.#matchingSnapshotFiles(location, patterns);
    const snapshots = await Promise.all(files.map((file) => this.#readSnapshot(file)));
    return { snapshots: snapshots.map((snapshot) => snapshot.info) };
  }

  async getStatus(repositoryName: string, patterns = "_all"): Promise<Record<string, unknown>> {
    const repository = this.#engine.getSnapshotRepository(repositoryName);
    const location = await this.#resolveLocation(repository);
    const files = await this.#matchingSnapshotFiles(location, patterns);
    const snapshots = await Promise.all(files.map((file) => this.#readSnapshot(file)));
    return {
      snapshots: snapshots.map(({ info }) => ({
        ...info,
        repository: repositoryName,
        indices: Object.fromEntries(info.indices.map((index) => [index, {
          shards: Object.fromEntries(Array.from({ length: this.#shardCount(index) }, (_, shard) => [shard, {
            stage: "DONE",
            stats: { files: 1, size_in_bytes: 0, processed_files: 1, processed_size_in_bytes: 0 },
          }])) ,
        }])),
      })),
    };
  }

  async deleteSnapshots(repositoryName: string, patterns: string): Promise<{ acknowledged: true }> {
    return this.#writeMutex.runExclusive(async () => {
      const repository = this.#engine.getSnapshotRepository(repositoryName);
      if (repository.settings.readonly === true) throw new ApiError(403, "repository_exception", `repository [${repositoryName}] is read-only`);
      const location = await this.#resolveLocation(repository);
      const files = await this.#matchingSnapshotFiles(location, patterns);
      if (files.length === 0 && snapshotPatterns(patterns).every((pattern) => !pattern.includes("*") && pattern !== "_all")) {
        throw notFound("snapshot_missing_exception", `snapshot [${patterns}] is missing from repository [${repositoryName}]`);
      }
      await Promise.all(files.map((file) => rm(file)));
      return { acknowledged: true };
    });
  }

  async clone(repositoryName: string, sourceName: string, targetName: string): Promise<{ accepted: true }> {
    if (!validSnapshotName(targetName)) throw new ApiError(400, "invalid_snapshot_name_exception", `invalid snapshot name [${targetName}]`);
    return this.#writeMutex.runExclusive(async () => {
      const repository = this.#engine.getSnapshotRepository(repositoryName);
      if (repository.settings.readonly === true) throw new ApiError(403, "repository_exception", `repository [${repositoryName}] is read-only`);
      const location = await this.#resolveLocation(repository);
      const source = await this.#readSnapshot(this.#snapshotPath(location, sourceName));
      const targetPath = this.#snapshotPath(location, targetName);
      try {
        await access(targetPath);
        throw conflict("snapshot_in_progress_exception", `snapshot [${targetName}] already exists`);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        if (!isMissing(error)) throw error;
      }
      const now = Date.now();
      const info = { ...source.info, snapshot: targetName, uuid: randomUUID(), start_time: new Date(now).toISOString(),
        start_time_in_millis: now, end_time: new Date(now).toISOString(), end_time_in_millis: now, duration_in_millis: 0 };
      await this.#writeAtomic(targetPath, this.#seal(info, source.contents));
      return { accepted: true };
    });
  }

  async restore(repositoryName: string, snapshotName: string, options: RestoreSnapshotOptions = {}): Promise<Record<string, unknown>> {
    const repository = this.#engine.getSnapshotRepository(repositoryName);
    const location = await this.#resolveLocation(repository);
    const snapshot = await this.#readSnapshot(this.#snapshotPath(location, snapshotName));
    if (options.includeGlobalState && !snapshot.contents.globalState) {
      throw new ApiError(400, "snapshot_restore_exception", `snapshot [${snapshotName}] has no global state to restore`);
    }
    const restored = await this.#engine.restoreSnapshotContents(snapshot.contents, options);
    const totalShards = restored.indices.reduce((total, index) => total + this.#shardCount(index), 0);
    return {
      accepted: false,
      snapshot: {
        snapshot: snapshotName,
        indices: restored.indices,
        feature_states: restored.featureStates,
        shards: { total: totalShards, successful: totalShards, failed: 0 },
      },
    };
  }

  async analyze(repositoryName: string): Promise<Record<string, unknown>> {
    const repository = this.#engine.getSnapshotRepository(repositoryName);
    const location = await this.#resolveLocation(repository);
    const names = await readdir(location);
    const files = await Promise.all(names.map(async (name) => stat(resolve(location, name))));
    return {
      repository: repositoryName,
      total_blobs: files.length,
      total_bytes: files.reduce((total, file) => total + file.size, 0),
      blob_details: [],
      result: "success",
    };
  }

  async cleanup(repositoryName: string): Promise<Record<string, unknown>> {
    return this.#writeMutex.runExclusive(async () => {
      const repository = this.#engine.getSnapshotRepository(repositoryName);
      if (repository.settings.readonly === true) throw new ApiError(403, "repository_exception", `repository [${repositoryName}] is read-only`);
      const location = await this.#resolveLocation(repository);
      const names = await readdir(location);
      let deletedFiles = 0;
      let deletedBytes = 0;
      for (const name of names.filter((candidate) => candidate.endsWith(".tmp"))) {
        const path = resolve(location, name);
        const info = await stat(path);
        await rm(path);
        deletedFiles += 1;
        deletedBytes += info.size;
      }
      return { results: { deleted_blobs: deletedFiles, deleted_bytes: deletedBytes } };
    });
  }

  async verifyIntegrity(repositoryName: string): Promise<Record<string, unknown>> {
    const repository = this.#engine.getSnapshotRepository(repositoryName);
    const location = await this.#resolveLocation(repository);
    const files = await this.#matchingSnapshotFiles(location, "_all");
    for (const file of files) await this.#readSnapshot(file);
    return { repository: repositoryName, status: "valid", snapshot_count: files.length };
  }

  async repositoryStatus(repositoryName?: string): Promise<Record<string, unknown>> {
    const repositories = this.#engine.getSnapshotRepositories(repositoryName);
    const snapshots: Record<string, unknown>[] = [];
    for (const name of Object.keys(repositories)) {
      const status = await this.getStatus(name);
      snapshots.push(...(status.snapshots as Record<string, unknown>[]));
    }
    return { snapshots };
  }

  async #resolveLocation(repository: Pick<SnapshotRepositoryDefinition, "settings">): Promise<string> {
    const location = repository.settings.location;
    if (typeof location !== "string" || location.length === 0) throw new ApiError(400, "repository_exception", "snapshot repository has no [location]");
    if (this.#pathRepo.length === 0) throw new ApiError(500, "repository_exception", "no snapshot repository paths are configured");
    const roots = await Promise.all(this.#pathRepo.map(async (root) => {
      await mkdir(root, { recursive: true });
      return realpath(root);
    }));
    const candidatePaths = isAbsolute(location)
      ? [resolve(location)]
      : roots.map((root) => resolve(root, location));
    let selected: { candidate: string; root: string } | undefined;
    for (let position = 0; position < candidatePaths.length; position += 1) {
      const candidate = candidatePaths[position]!;
      const root = isAbsolute(location) ? roots.find((path) => within(path, candidate)) : roots[position];
      if (root && within(root, candidate)) {
        selected = { candidate, root };
        break;
      }
    }
    if (!selected) {
      throw new ApiError(400, "repository_exception", `snapshot repository location [${location}] is outside the configured [path.repo] roots`);
    }
    await mkdir(selected.candidate, { recursive: true });
    const realLocation = await realpath(selected.candidate);
    if (!within(selected.root, realLocation)) {
      throw new ApiError(400, "repository_exception", `snapshot repository location [${location}] resolves outside the configured [path.repo] roots`);
    }
    return realLocation;
  }

  #captureContents(options: SnapshotCreateOptions): SnapshotContents {
    let names: string[] | undefined;
    if (options.indices?.length) {
      const selected = new Map<string, string>();
      const patterns = options.indices;
      const includes = patterns.filter((pattern) => !pattern.startsWith("-"));
      const excludes = patterns.filter((pattern) => pattern.startsWith("-")).map((pattern) => pattern.slice(1));
      for (const pattern of includes.length > 0 ? includes : ["*"]) {
        try {
          for (const metadata of this.#engine.listIndices(pattern)) {
            if (metadata.state === "closed") {
              if (!options.ignoreUnavailable) throw new ApiError(400, "snapshot_exception", `index [${metadata.name}] is closed`);
              continue;
            }
            selected.set(metadata.name, metadata.name);
          }
        } catch (error) {
          if (!options.ignoreUnavailable) throw error;
        }
      }
      for (const pattern of excludes) {
        try {
          for (const metadata of this.#engine.listIndices(pattern)) selected.delete(metadata.name);
        } catch {
          // Exclusions are resolved against the available index set.
        }
      }
      if (selected.size === 0) {
        throw notFound("index_not_found_exception", `no indices matched [${patterns.join(",")}]`);
      }
      names = [...selected.keys()];
    }
    const includeGlobalState = options.includeGlobalState ?? true;
    const contents = this.#engine.captureSnapshotContents(names?.join(","), includeGlobalState, options.featureStates);
    if (contents.indices.length === 0) throw badRequest("snapshot does not contain any indices");
    return contents;
  }

  async #matchingSnapshotFiles(location: string, patternValue: string): Promise<string[]> {
    let names: string[];
    try {
      names = await readdir(location);
    } catch (error) {
      if (isMissing(error)) throw notFound("repository_missing_exception", `snapshot repository directory [${location}] is missing`);
      throw error;
    }
    const patterns = snapshotPatterns(patternValue);
    const includes = patterns.filter((pattern) => !pattern.startsWith("-"));
    const excludes = patterns.filter((pattern) => pattern.startsWith("-")).map((pattern) => pattern.slice(1));
    const snapshots = names.filter((name) => name.endsWith(".json")).map((name) => name.slice(0, -5));
    const selected = snapshots.filter((name) => (includes.length === 0 || includes.some((pattern) => matches(pattern, name)))
      && !excludes.some((pattern) => matches(pattern, name)));
    if (selected.length === 0 && includes.length > 0 && includes.every((pattern) => !pattern.includes("*") && pattern !== "_all")) {
      throw notFound("snapshot_missing_exception", `snapshot [${includes.join(",")}] is missing`);
    }
    return selected.sort().map((name) => this.#snapshotPath(location, name));
  }

  async #readSnapshot(path: string): Promise<SnapshotFile> {
    let value: unknown;
    try {
      value = JSON.parse(await readFile(path, "utf8")) as unknown;
    } catch (error) {
      if (isMissing(error)) throw notFound("snapshot_missing_exception", `snapshot file [${path}] is missing`);
      throw new ApiError(500, "repository_exception", `could not read snapshot file [${path}]`);
    }
    if (value === null || typeof value !== "object" || Array.isArray(value)) throw new ApiError(500, "repository_exception", `snapshot file [${path}] is invalid`);
    const file = value as Partial<SnapshotFile>;
    if (file.schema_version !== 1 || !file.info || !file.contents || typeof file.checksum !== "string") {
      throw new ApiError(500, "repository_exception", `snapshot file [${path}] has an unsupported format`);
    }
    const checksum = fileChecksum({ schema_version: 1, info: file.info, contents: file.contents });
    if (checksum !== file.checksum) throw new ApiError(500, "repository_exception", `snapshot file [${path}] failed checksum verification`);
    const snapshot = file as SnapshotFile;
    if (!Array.isArray(snapshot.info.feature_states)) {
      const legacyState = snapshot.contents.globalState as unknown as Record<string, unknown> | undefined;
      return {
        ...snapshot,
        info: {
          ...snapshot.info,
          feature_states: SNAPSHOT_FEATURE_STATE_NAMES.filter((name) =>
            Object.hasOwn(snapshot.contents.featureStates ?? {}, name)
              || (name === "transform" && (Object.hasOwn(legacyState ?? {}, "dataTransforms")
                || Object.hasOwn(legacyState ?? {}, "transformUpgradeMode")))
              || (name === "watcher" && (Object.hasOwn(legacyState ?? {}, "watches")
                || Object.hasOwn(legacyState ?? {}, "watcherServiceState")
                || Object.hasOwn(legacyState ?? {}, "watcherSettings")))),
        },
      };
    }
    return snapshot;
  }

  #seal(info: SnapshotInfo, contents: SnapshotContents): SnapshotFile {
    const value = { schema_version: 1 as const, info, contents };
    return { ...value, checksum: fileChecksum(value) };
  }

  async #writeAtomic(path: string, value: SnapshotFile): Promise<void> {
    const temporary = `${path}.${randomUUID()}.tmp`;
    const file = await open(temporary, "wx");
    try {
      await file.writeFile(`${JSON.stringify(value)}\n`, "utf8");
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await rename(temporary, path);
      const directory = await open(resolve(path, ".."), "r");
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (error) {
      await rm(temporary, { force: true });
      throw error;
    }
  }

  #snapshotPath(location: string, name: string): string {
    if (!validSnapshotName(name)) throw new ApiError(400, "invalid_snapshot_name_exception", `invalid snapshot name [${name}]`);
    return resolve(location, `${name}.json`);
  }

  #shardCount(indexName: string): number {
    try {
      const metadata = this.#engine.getIndex(indexName);
      const settings = metadata.settings.index !== null && typeof metadata.settings.index === "object" && !Array.isArray(metadata.settings.index)
        ? metadata.settings.index as Record<string, unknown>
        : metadata.settings;
      const count = Number(settings.number_of_shards ?? 1);
      return Number.isSafeInteger(count) && count > 0 ? count : 1;
    } catch {
      return 1;
    }
  }
}
