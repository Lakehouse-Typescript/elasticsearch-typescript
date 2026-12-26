import { AsyncLocalStorage } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, open, readFile, readdir, rename, rm, stat, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { primaryShardCount } from "./routing.js";
import type { DeletedDocumentVersion, IndexMetadata, LuceneSegmentState, StoredDocument, StoreEvent } from "./types.js";
import { appendDurableLine, appendDurableLines, readCompleteLogLines } from "./durable-log.js";
import { AsyncMutex } from "./mutex.js";
import {
  cloneStoredDocument,
  cloneStoreEvent,
  isStoredRankVectorValuesMap,
  restoreStoredDocumentSource,
  restoreParsedStoreEvent,
  serializeStoreEvent,
  storedDocumentForPersistence,
} from "./rank-vector-storage.js";
import { ShardWriteBatchFlushError, type ShardWriteFailure, type ShardWriteTarget } from '../error-definitions.js';


export interface ShardSnapshot {
  schemaVersion: 1;
  indexUuid: string;
  indexName: string;
  shardId: number;
  nextSequenceNumber: number;
  primaryTerm: number;
  documents: StoredDocument[];
  deletedDocumentVersions?: DeletedDocumentVersion[];
  diskBbqVectors?: string;
  vectorSegments?: Array<Array<[string, number]>>;
  luceneSegments?: LuceneSegmentState[];
  nextLuceneSegmentGeneration?: number;
  activeLuceneSegmentGeneration?: number;
}

export interface RecoveredShardData {
  shardId: number;
  snapshot?: ShardSnapshot;
  events: StoreEvent[];
}

export interface ShardDocumentView {
  documents: ReadonlyMap<string, StoredDocument>;
  nextSequenceNumber: number;
}

interface ShardLogState {
  snapshotPath: string;
  translogPath: string;
  translogBytes: number;
  historyPath: string;
  loaded: boolean;
  historyLoaded: boolean;
  snapshotSequenceNumber: number;
  lastSequenceNumber: number;
  historyFloor: number;
  historyEvents: StoreEvent[];
  historyRetentionStart?: number;
  snapshot?: ShardSnapshot;
  snapshotPending: boolean;
  pendingEvents: StoreEvent[];
  documents: Map<string, StoredDocument>;
}

interface PendingShardWrites {
  state: ShardLogState;
  target: ShardWriteTarget;
  lines: string[];
  translogBytes: number;
  translogWritten: number;
  historyWritten: number;
}

interface ShardWriteBatch {
  keys: Set<string>;
  active: boolean;
}

export { ShardWriteBatchFlushError } from '../error-definitions.js';

const shardWriteTarget = Symbol('shardWriteTarget');

export function markShardWriteTarget<T extends object>(result: T, metadata: IndexMetadata, shardId: number): T {
  Object.defineProperty(result, shardWriteTarget, {
    value: { index: metadata.name, indexUuid: metadata.uuid ?? metadata.name, shardId } satisfies ShardWriteTarget,
  });
  return result;
}

export function getShardWriteTarget(result: object): ShardWriteTarget | undefined {
  return (result as { [shardWriteTarget]?: ShardWriteTarget })[shardWriteTarget];
}

function indexStorageKey(metadata: IndexMetadata): string {
  return Buffer.from(metadata.uuid ?? metadata.name).toString("hex");
}

function eventSequenceNumber(event: StoreEvent): number {
  if (event.type === "put-document") return event.document.seqNo;
  if (event.type === "delete-document" || event.type === "advance-shard-sequence") return event.seqNo;
  throw new Error(`event [${event.type}] cannot be stored in a shard translog`);
}

function assertShardEvent(event: StoreEvent, metadata: IndexMetadata, shardId: number): void {
  if (event.type !== "put-document" && event.type !== "delete-document" && event.type !== "advance-shard-sequence") {
    throw new Error(`event [${event.type}] cannot be stored in a shard translog`);
  }
  if (event.index !== metadata.name) {
    throw new Error(`shard translog for index [${metadata.name}] received an event for [${event.index}]`);
  }
  if (event.type === "put-document" && event.document.shardId !== shardId) {
    throw new Error(`document [${event.document.id}] belongs to shard [${event.document.shardId}], not shard [${shardId}]`);
  }
  if (event.type === "delete-document" && event.shardId !== shardId) {
    throw new Error(`delete for document [${event.id}] belongs to shard [${event.shardId}], not shard [${shardId}]`);
  }
  if (event.type === "advance-shard-sequence"
    && (event.shardId !== shardId || !Number.isSafeInteger(event.primaryTerm) || event.primaryTerm < 1)) {
    throw new Error(`shard sequence event has invalid shard or primary term`);
  }
  if (event.type === "delete-document" && event.primaryTerm !== undefined
    && (!Number.isSafeInteger(event.primaryTerm) || event.primaryTerm < 1)) {
    throw new Error(`delete event has an invalid primary term`);
  }
  if (event.type === "delete-document" && event.deletedVersion !== undefined
    && (!isDeletedDocumentVersion(event.deletedVersion) || event.deletedVersion.id !== event.id
      || event.deletedVersion.seqNo !== event.seqNo
      || (event.primaryTerm !== undefined && event.deletedVersion.primaryTerm !== event.primaryTerm))) {
    throw new Error(`delete event has invalid version metadata`);
  }
  if (!Number.isSafeInteger(eventSequenceNumber(event)) || eventSequenceNumber(event) < 0) {
    throw new Error(`shard translog event has an invalid sequence number`);
  }
}

function applyDocumentEvent(documents: Map<string, StoredDocument>, event: StoreEvent): void {
  if (event.type === "put-document") documents.set(event.document.id, restoreStoredDocumentSource(event.document));
  else if (event.type === "delete-document") documents.delete(event.id);
}

function restoreShardSnapshotSource(snapshot: ShardSnapshot): ShardSnapshot {
  // The snapshot just came from JSON.parse. Only vector fields need reconstruction.
  const restore = (document: StoredDocument) =>
    document.rankVectorValues === undefined ? document : restoreStoredDocumentSource(document);
  return {
    ...snapshot,
    documents: snapshot.documents.map(restore),
    ...(snapshot.luceneSegments === undefined ? {} : {
      luceneSegments: snapshot.luceneSegments.map((segment) => ({
        ...segment,
        documents: segment.documents.map(restore),
      })),
    }),
  };
}

function storedShardSnapshot(snapshot: ShardSnapshot): ShardSnapshot {
  // This view is only checksummed and serialized. Leave the in-memory source intact.
  const store = (document: StoredDocument) =>
    document.rankVectorValues === undefined ? document : storedDocumentForPersistence(document);
  return {
    ...snapshot,
    documents: snapshot.documents.map(store),
    ...(snapshot.luceneSegments === undefined ? {} : {
      luceneSegments: snapshot.luceneSegments.map((segment) => ({
        ...segment,
        documents: segment.documents.map(store),
      })),
    }),
  };
}

function snapshotChecksum(snapshot: ShardSnapshot): string {
  return createHash("sha256").update(JSON.stringify(snapshot)).digest("hex");
}

function isVectorSegmentMetadata(value: unknown): value is Array<Array<[string, number]>> {
  return Array.isArray(value) && value.every((segment) => Array.isArray(segment)
    && segment.every((entry) => Array.isArray(entry) && entry.length === 2
      && typeof entry[0] === "string"
      && Number.isSafeInteger(entry[1]) && entry[1]! >= -1));
}

function isLuceneSegmentMetadata(value: unknown, shardId: number, nextSequenceNumber: number): value is LuceneSegmentState[] {
  if (!Array.isArray(value)) return false;
  const generations = new Set<number>();
  for (const candidate of value) {
    if (candidate === null || typeof candidate !== "object" || Array.isArray(candidate)) return false;
    const segment = candidate as Partial<LuceneSegmentState>;
    if (!Number.isSafeInteger(segment.generation) || (segment.generation ?? -1) < 0
      || generations.has(segment.generation!)
      || typeof segment.committed !== "boolean"
      || typeof segment.search !== "boolean"
      || !Array.isArray(segment.documents)
      || !segment.documents.every((document) => isStoredDocument(document, shardId) && document.seqNo < nextSequenceNumber)) {
      return false;
    }
    generations.add(segment.generation!);
  }
  return true;
}

function isStoredDocument(value: unknown, shardId: number): value is StoredDocument {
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
    && (document.rankVectorValues === undefined || isStoredRankVectorValuesMap(document.rankVectorValues))
    && (document.routing === undefined || typeof document.routing === "string");
}

export function isDeletedDocumentVersion(value: unknown): value is DeletedDocumentVersion {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const deleted = value as Partial<DeletedDocumentVersion>;
  return typeof deleted.id === "string" && deleted.id.length > 0
    && Number.isSafeInteger(deleted.version) && (deleted.version ?? -1) >= 0
    && Number.isSafeInteger(deleted.seqNo) && (deleted.seqNo ?? -1) >= 0
    && Number.isSafeInteger(deleted.primaryTerm) && (deleted.primaryTerm ?? 0) >= 1
    && Number.isSafeInteger(deleted.deletedAt) && (deleted.deletedAt ?? -1) >= 0;
}

function validDeletedDocumentVersions(value: unknown, nextSequenceNumber: number, documents: StoredDocument[]): boolean {
  if (!Array.isArray(value) || !value.every(isDeletedDocumentVersion)) return false;
  const ids = new Set(documents.map(document => document.id));
  for (const deleted of value) {
    if (deleted.seqNo >= nextSequenceNumber || ids.has(deleted.id)) return false;
    ids.add(deleted.id);
  }
  return true;
}

function parseSnapshot(value: unknown, metadata: IndexMetadata, shardId: number): ShardSnapshot {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Invalid shard snapshot for index [${metadata.name}] shard [${shardId}]`);
  }
  const wrapper = value as { snapshot?: unknown; checksum?: unknown };
  if (wrapper.snapshot === null || typeof wrapper.snapshot !== "object" || Array.isArray(wrapper.snapshot)) {
    throw new Error(`Invalid shard snapshot for index [${metadata.name}] shard [${shardId}]`);
  }
  const snapshot = wrapper.snapshot as Partial<ShardSnapshot>;
  if (snapshot.schemaVersion !== 1
    || snapshot.indexUuid !== (metadata.uuid ?? metadata.name)
    || snapshot.indexName !== metadata.name
    || snapshot.shardId !== shardId
    || !Number.isSafeInteger(snapshot.nextSequenceNumber)
    || (snapshot.nextSequenceNumber ?? -1) < 0
    || !Number.isSafeInteger(snapshot.primaryTerm)
    || (snapshot.primaryTerm ?? 0) < 1
    || !Array.isArray(snapshot.documents)
    || !snapshot.documents.every((document) => isStoredDocument(document, shardId))
    || (snapshot.deletedDocumentVersions !== undefined
      && !validDeletedDocumentVersions(snapshot.deletedDocumentVersions, snapshot.nextSequenceNumber as number, snapshot.documents))
    || (snapshot.diskBbqVectors !== undefined && typeof snapshot.diskBbqVectors !== "string")
    || (snapshot.vectorSegments !== undefined && !isVectorSegmentMetadata(snapshot.vectorSegments))
    || (snapshot.luceneSegments !== undefined
      && !isLuceneSegmentMetadata(snapshot.luceneSegments, shardId, snapshot.nextSequenceNumber as number))
    || (snapshot.nextLuceneSegmentGeneration !== undefined
      && (!Number.isSafeInteger(snapshot.nextLuceneSegmentGeneration) || snapshot.nextLuceneSegmentGeneration < 0))
    || (snapshot.activeLuceneSegmentGeneration !== undefined
      && (!Number.isSafeInteger(snapshot.activeLuceneSegmentGeneration)
        || !snapshot.luceneSegments?.some((segment) => segment.generation === snapshot.activeLuceneSegmentGeneration)))
    || (snapshot.luceneSegments !== undefined && snapshot.nextLuceneSegmentGeneration !== undefined
      && snapshot.luceneSegments.some((segment) => segment.generation >= snapshot.nextLuceneSegmentGeneration!))
    || typeof wrapper.checksum !== "string"
    || wrapper.checksum !== snapshotChecksum(snapshot as ShardSnapshot)) {
    throw new Error(`Invalid shard snapshot contents for index [${metadata.name}] shard [${shardId}]`);
  }
  return restoreShardSnapshotSource(snapshot as ShardSnapshot);
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function replaceFileAtomically(path: string, contents: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  const file = await open(temporaryPath, "wx", 0o600);
  try {
    await file.writeFile(contents, "utf8");
    await file.sync();
  } catch (error) {
    await file.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
  await file.close();
  try {
    await rename(temporaryPath, path);
    await syncDirectory(dirname(path));
  } catch (error) {
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
}

export class ShardDataStore {
  readonly root: string;
  readonly #shards = new Map<string, ShardLogState>();
  readonly #appendMutex = new AsyncMutex();
  readonly #writeBatch = new AsyncLocalStorage<ShardWriteBatch>();
  readonly #pendingWrites = new Map<string, PendingShardWrites>();

  constructor(root: string) {
    this.root = root;
  }

  async loadIndex(metadata: IndexMetadata): Promise<RecoveredShardData[]> {
    const recovered: RecoveredShardData[] = [];
    for (let shardId = 0; shardId < primaryShardCount(metadata); shardId += 1) {
      const state = await this.#loadShard(metadata, shardId);
      recovered.push({
        shardId,
        ...(state.snapshotPending && state.snapshot ? { snapshot: state.snapshot } : {}),
        events: [...state.pendingEvents],
      });
      state.snapshotPending = false;
      delete state.snapshot;
      state.pendingEvents = [];
    }
    return recovered;
  }

  async readDocuments(metadata: IndexMetadata, shardId: number): Promise<ShardDocumentView> {
    const state = await this.#loadShard(metadata, shardId);
    return {
      documents: state.documents,
      nextSequenceNumber: state.lastSequenceNumber + 1,
    };
  }

  async appendIfNew(metadata: IndexMetadata, shardId: number, event: StoreEvent): Promise<boolean> {
    return this.#appendMutex.runExclusive(async () => {
      assertShardEvent(event, metadata, shardId);
      const state = await this.#loadShard(metadata, shardId);
      const sequenceNumber = eventSequenceNumber(event);
      const key = `${indexStorageKey(metadata)}:${shardId}`;
      const batch = this.#writeBatch.getStore();
      if (sequenceNumber <= state.lastSequenceNumber) {
        if (batch?.active) batch.keys.add(key);
        else await this.#flushPendingShardUnlocked(key);
        return false;
      }
      if (sequenceNumber !== state.lastSequenceNumber + 1) {
        throw new Error(`shard [${metadata.name}][${shardId}] expected sequence number [${state.lastSequenceNumber + 1}] but received [${sequenceNumber}]`);
      }
      let pending = this.#pendingWrites.get(key);
      if (!pending) {
        pending = {
          state, target: { index: metadata.name, indexUuid: metadata.uuid ?? metadata.name, shardId },
          lines: [], translogBytes: 0, translogWritten: 0, historyWritten: 0,
        };
        this.#pendingWrites.set(key, pending);
      }
      const line = serializeStoreEvent(event);
      pending.lines.push(line);
      pending.translogBytes += Buffer.byteLength(line, "utf8") + 1;
      state.historyEvents.push(cloneStoreEvent(event));
      state.lastSequenceNumber = sequenceNumber;
      applyDocumentEvent(state.documents, event);
      if (batch?.active) batch.keys.add(key);
      else await this.#flushPendingShardUnlocked(key);
      return true;
    });
  }

  async withWriteBatch<T>(operation: () => Promise<T>, canFlush = (): boolean => true): Promise<T> {
    if (this.#writeBatch.getStore()?.active) return operation();
    const batch: ShardWriteBatch = { keys: new Set(), active: true };
    let result!: T;
    let operationError: unknown;
    let operationFailed = false;
    try {
      result = await this.#writeBatch.run(batch, operation);
    } catch (error) {
      operationError = error;
      operationFailed = true;
    } finally {
      batch.active = false;
    }
    if (!canFlush()) {
      if (operationFailed) throw operationError;
      throw new Error("shard writes cannot be flushed before the event log");
    }
    try {
      await this.#appendMutex.runExclusive(async () => {
        const failures = await this.#flushPendingUnlocked(batch.keys);
        if (failures.length > 0) throw new ShardWriteBatchFlushError(failures[0]!.cause, failures);
      });
    } catch (flushError) {
      const batchError = flushError instanceof ShardWriteBatchFlushError
        ? flushError : new ShardWriteBatchFlushError(flushError);
      if (operationFailed) {
        throw new AggregateError([operationError, batchError], "bulk write operation and shard log flush both failed");
      }
      throw batchError;
    }
    if (operationFailed) throw operationError;
    return result;
  }

  async #flushPendingUnlocked(keys: Set<string>): Promise<ShardWriteFailure[]> {
    const pending = [...keys].flatMap((key) => {
      const writes = this.#pendingWrites.get(key);
      return writes ? [{ key, target: writes.target }] : [];
    });
    const results = await Promise.allSettled(
      pending.map(({ key }) => this.#flushPendingShardUnlocked(key)),
    );
    return results.flatMap((result, index) => result.status === "rejected"
      ? [{ ...pending[index]!.target, cause: result.reason }] : []);
  }

  async #flushPendingShardUnlocked(key: string): Promise<void> {
    const pending = this.#pendingWrites.get(key);
    if (!pending) return;
    const lines = pending.lines;
    await mkdir(dirname(pending.state.translogPath), { recursive: true });
    const writes: Promise<void>[] = [];
    if (pending.translogWritten < lines.length) {
      const start = pending.translogWritten;
      const nextCount = lines.length;
      const translogLines = lines.slice(start);
      const appendedBytes = translogLines.reduce((total, line) => total + Buffer.byteLength(line, "utf8") + 1, 0);
      writes.push(appendDurableLines(pending.state.translogPath, translogLines).then(() => {
        pending.translogWritten = nextCount;
        pending.state.translogBytes += appendedBytes;
        pending.translogBytes -= appendedBytes;
      }));
    }
    if (pending.historyWritten < lines.length) {
      const nextCount = lines.length;
      writes.push(appendDurableLines(pending.state.historyPath, lines.slice(pending.historyWritten)).then(() => {
        pending.historyWritten = nextCount;
      }));
    }
    const results = await Promise.allSettled(writes);
    const failed = results.find((result): result is PromiseRejectedResult => result.status === "rejected");
    if (failed) throw failed.reason;
    this.#pendingWrites.delete(key);
  }

  async setCcrHistoryRetention(metadata: IndexMetadata, shardId: number, retainFromSequenceNumber: number | undefined): Promise<void> {
    await this.#appendMutex.runExclusive(async () => {
      await this.#flushPendingShardUnlocked(`${indexStorageKey(metadata)}:${shardId}`);
    });
    const state = await this.#loadShard(metadata, shardId);
    if (retainFromSequenceNumber !== undefined
      && (!Number.isSafeInteger(retainFromSequenceNumber) || retainFromSequenceNumber < 0)) {
      throw new RangeError("CCR history retention sequence number must be a non-negative safe integer");
    }
    if (retainFromSequenceNumber === undefined) delete state.historyRetentionStart;
    else state.historyRetentionStart = retainFromSequenceNumber;
    await this.#pruneHistory(
      state,
      metadata,
      shardId,
      retainFromSequenceNumber ?? state.lastSequenceNumber + 1,
    );
  }

  readCcrHistory(metadata: IndexMetadata, shardId: number): { floor: number; events: StoreEvent[] } {
    const state = this.#shards.get(`${indexStorageKey(metadata)}:${shardId}`);
    if (!state?.loaded || !state.historyLoaded) {
      throw new Error(`shard history for [${metadata.name}][${shardId}] has not been loaded`);
    }
    return { floor: state.historyFloor, events: state.historyEvents.map(cloneStoreEvent) };
  }

  async flushShard(
    metadata: IndexMetadata,
    shardId: number,
    nextSequenceNumber: number,
    primaryTerm: number,
    documents: StoredDocument[],
    force = true,
    rebuild = false,
    diskBbqVectors?: string,
    vectorSegments?: Array<Array<[string, number]>>,
    luceneSegments?: LuceneSegmentState[],
    nextLuceneSegmentGeneration?: number,
    activeLuceneSegmentGeneration?: number,
    deletedDocumentVersions?: Iterable<DeletedDocumentVersion>,
  ): Promise<boolean> {
    await this.#appendMutex.runExclusive(async () => {
      await this.#flushPendingShardUnlocked(`${indexStorageKey(metadata)}:${shardId}`);
    });
    const state = await this.#loadShard(metadata, shardId);
    if (!force && state.lastSequenceNumber < state.snapshotSequenceNumber) return false;
    if (!Number.isSafeInteger(nextSequenceNumber) || (!rebuild && nextSequenceNumber !== state.lastSequenceNumber + 1)) {
      throw new Error(`shard [${metadata.name}][${shardId}] cannot flush at sequence number [${nextSequenceNumber}]`);
    }
    if (!Number.isSafeInteger(primaryTerm) || primaryTerm < 1) {
      throw new Error(`shard [${metadata.name}][${shardId}] has an invalid primary term`);
    }
    const deleted = deletedDocumentVersions === undefined ? [] : [...deletedDocumentVersions]
      .map(version => structuredClone(version)).sort((left, right) => left.id.localeCompare(right.id));
    const snapshot: ShardSnapshot = {
      schemaVersion: 1,
      indexUuid: metadata.uuid ?? metadata.name,
      indexName: metadata.name,
      shardId,
      nextSequenceNumber,
      primaryTerm,
      documents: [...documents]
        .map(cloneStoredDocument)
        .sort((left, right) => left.id.localeCompare(right.id)),
      ...(deleted.length === 0 ? {} : { deletedDocumentVersions: deleted }),
      ...(diskBbqVectors === undefined ? {} : { diskBbqVectors }),
      ...(vectorSegments === undefined ? {} : { vectorSegments }),
      ...(luceneSegments === undefined ? {} : { luceneSegments }),
      ...(nextLuceneSegmentGeneration === undefined ? {} : { nextLuceneSegmentGeneration }),
      ...(activeLuceneSegmentGeneration === undefined ? {} : { activeLuceneSegmentGeneration }),
    };
    if (!snapshot.documents.every((document) => isStoredDocument(document, shardId))) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains an invalid document snapshot`);
    }
    if (!validDeletedDocumentVersions(deleted, nextSequenceNumber, snapshot.documents)) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains invalid deleted document versions`);
    }
    if (snapshot.luceneSegments !== undefined
      && !isLuceneSegmentMetadata(snapshot.luceneSegments, shardId, nextSequenceNumber)) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains invalid Lucene segment metadata`);
    }
    if (snapshot.nextLuceneSegmentGeneration !== undefined
      && (!Number.isSafeInteger(snapshot.nextLuceneSegmentGeneration) || snapshot.nextLuceneSegmentGeneration < 0
        || snapshot.luceneSegments?.some((segment) => segment.generation >= snapshot.nextLuceneSegmentGeneration!))) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains an invalid Lucene segment generation`);
    }
    if (snapshot.activeLuceneSegmentGeneration !== undefined
      && (!Number.isSafeInteger(snapshot.activeLuceneSegmentGeneration)
        || !snapshot.luceneSegments?.some((segment) => segment.generation === snapshot.activeLuceneSegmentGeneration))) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains an invalid active Lucene segment`);
    }
    const persistedSnapshot = storedShardSnapshot(snapshot);
    await replaceFileAtomically(
      state.snapshotPath,
      JSON.stringify({ snapshot: persistedSnapshot, checksum: snapshotChecksum(persistedSnapshot) }) + "\n",
    );
    state.snapshotSequenceNumber = nextSequenceNumber;
    state.lastSequenceNumber = nextSequenceNumber - 1;
    state.snapshot = snapshot;
    state.snapshotPending = false;
    state.pendingEvents = [];
    state.documents = new Map(snapshot.documents.map((document) => [document.id, cloneStoredDocument(document)]));
    const translog = await open(state.translogPath, "w", 0o600);
    state.translogBytes = 0;
    try {
      await translog.sync();
    } finally {
      await translog.close();
    }
    await syncDirectory(dirname(state.translogPath));
    await this.#pruneHistory(
      state,
      metadata,
      shardId,
      state.historyRetentionStart ?? state.lastSequenceNumber + 1,
    );
    return true;
  }

  async translogBytes(metadata: IndexMetadata, shardId: number): Promise<number> {
    const state = await this.#loadShard(metadata, shardId);
    const pendingBytes = this.#pendingWrites.get(`${indexStorageKey(metadata)}:${shardId}`)?.translogBytes ?? 0;
    return state.translogBytes + pendingBytes;
  }

  async storedIndexUuids(): Promise<string[]> {
    let entries;
    try {
      entries = await readdir(this.root, { withFileTypes: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    }
    const uuids: string[] = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || !/^(?:[0-9a-f]{2})+$/.test(entry.name)) continue;
      const uuid = Buffer.from(entry.name, "hex").toString("utf8");
      if (Buffer.from(uuid, "utf8").toString("hex") !== entry.name) continue;
      const shardDirectories = await readdir(join(this.root, entry.name), { withFileTypes: true });
      let containsShardData = false;
      for (const shardDirectory of shardDirectories) {
        if (!shardDirectory.isDirectory() || !/^\d+$/.test(shardDirectory.name)) continue;
        const files = await readdir(join(this.root, entry.name, shardDirectory.name), { withFileTypes: true });
        if (files.some((file) => file.isFile() && ["snapshot.json", "translog.jsonl", "history.jsonl"].includes(file.name))) {
          containsShardData = true;
          break;
        }
      }
      if (containsShardData) uuids.push(uuid);
    }
    return uuids.sort();
  }

  async validateIndexData(metadata: IndexMetadata): Promise<void> {
    const validationStore = new ShardDataStore(this.root);
    await validationStore.loadIndex(metadata);
  }

  async deleteIndex(metadata: IndexMetadata): Promise<void> {
    const storageKey = indexStorageKey(metadata);
    await this.#appendMutex.runExclusive(async () => {
      for (const key of this.#pendingWrites.keys()) {
        if (key.startsWith(`${storageKey}:`)) await this.#flushPendingShardUnlocked(key);
      }
    });
    await rm(join(this.root, storageKey), { recursive: true, force: true });
    for (const [key, state] of this.#shards) {
      if (key.startsWith(`${storageKey}:`)) this.#shards.delete(key);
    }
  }

  forgetIndex(metadata: IndexMetadata): void {
    const storageKey = indexStorageKey(metadata);
    for (const [key, state] of this.#shards) {
      if (key.startsWith(`${storageKey}:`)) this.#shards.delete(key);
    }
  }

  async deleteShard(metadata: IndexMetadata, shardId: number): Promise<void> {
    const storageKey = indexStorageKey(metadata);
    await this.#appendMutex.runExclusive(async () => {
      await this.#flushPendingShardUnlocked(`${storageKey}:${shardId}`);
    });
    await rm(join(this.root, storageKey, String(shardId)), { recursive: true, force: true });
    this.#shards.delete(`${storageKey}:${shardId}`);
  }

  async #loadShard(metadata: IndexMetadata, shardId: number): Promise<ShardLogState> {
    const storageKey = indexStorageKey(metadata);
    const key = `${storageKey}:${shardId}`;
    const existing = this.#shards.get(key);
    if (existing?.loaded) return existing;
    const state: ShardLogState = existing ?? {
      snapshotPath: join(this.root, storageKey, String(shardId), "snapshot.json"),
      translogPath: join(this.root, storageKey, String(shardId), "translog.jsonl"),
      translogBytes: 0,
      historyPath: join(this.root, storageKey, String(shardId), "history.jsonl"),
      loaded: false,
      historyLoaded: false,
      snapshotSequenceNumber: 0,
      lastSequenceNumber: -1,
      historyFloor: 0,
      historyEvents: [],
      snapshotPending: false,
      pendingEvents: [],
      documents: new Map(),
    };
    this.#shards.set(key, state);
    try {
      const snapshotContents = await readFile(state.snapshotPath, "utf8");
      await chmod(state.snapshotPath, 0o600);
      state.snapshot = parseSnapshot(JSON.parse(snapshotContents) as unknown, metadata, shardId);
      state.documents = new Map(state.snapshot.documents.map((document) => [document.id, cloneStoredDocument(document)]));
      state.snapshotSequenceNumber = state.snapshot.nextSequenceNumber;
      state.lastSequenceNumber = state.snapshot.nextSequenceNumber - 1;
      state.snapshotPending = true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    await readCompleteLogLines(state.translogPath, (line, lineNumber) => {
      if (!line) return;
      let event: StoreEvent;
      try {
        event = JSON.parse(line) as StoreEvent;
      } catch (error) {
        throw new Error(`Invalid shard translog entry [${state.translogPath}:${lineNumber}]`, { cause: error });
      }
      assertShardEvent(event, metadata, shardId);
      const sequenceNumber = eventSequenceNumber(event);
      if (sequenceNumber < state.snapshotSequenceNumber) return;
      if (sequenceNumber !== state.lastSequenceNumber + 1) {
        throw new Error(`Invalid shard translog sequence [${sequenceNumber}] in [${state.translogPath}]`);
      }
      state.lastSequenceNumber = sequenceNumber;
      applyDocumentEvent(state.documents, event);
      state.pendingEvents.push(restoreParsedStoreEvent(event));
    });
    try {
      state.translogBytes = (await stat(state.translogPath)).size;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      state.translogBytes = 0;
    }
    await this.#loadHistory(state, metadata, shardId);
    state.loaded = true;
    return state;
  }

  async #loadHistory(state: ShardLogState, metadata: IndexMetadata, shardId: number): Promise<void> {
    if (state.historyLoaded) return;
    let firstLine = true;
    let foundFile = false;
    let expectedSequenceNumber = 0;
    foundFile = await readCompleteLogLines(state.historyPath, (line, lineNumber) => {
      if (!line) return;
      let value: unknown;
      try {
        value = JSON.parse(line) as unknown;
      } catch (error) {
        throw new Error(`Invalid CCR history entry [${state.historyPath}:${lineNumber}]`, { cause: error });
      }
      if (firstLine) {
        firstLine = false;
        if (value === null || typeof value !== "object" || Array.isArray(value)) {
          throw new Error(`Invalid CCR history header [${state.historyPath}:${lineNumber}]`);
        }
        const header = value as Record<string, unknown>;
        if (header.schemaVersion !== 1
          || header.indexUuid !== (metadata.uuid ?? metadata.name)
          || header.indexName !== metadata.name
          || header.shardId !== shardId
          || !Number.isSafeInteger(header.fromSequenceNumber)
          || (header.fromSequenceNumber as number) < 0) {
          throw new Error(`Invalid CCR history identity [${state.historyPath}:${lineNumber}]`);
        }
        state.historyFloor = header.fromSequenceNumber as number;
        expectedSequenceNumber = state.historyFloor;
        return;
      }
      const event = value as StoreEvent;
      assertShardEvent(event, metadata, shardId);
      const sequenceNumber = eventSequenceNumber(event);
      if (sequenceNumber !== expectedSequenceNumber) {
        throw new Error(`Invalid CCR history sequence [${sequenceNumber}] in [${state.historyPath}]`);
      }
      expectedSequenceNumber += 1;
      state.historyEvents.push(restoreParsedStoreEvent(event));
    });
    if (foundFile) {
      if (firstLine || expectedSequenceNumber > state.lastSequenceNumber + 1) {
        throw new Error(`CCR history for [${metadata.name}][${shardId}] does not reach the latest shard sequence number`);
      }
      if (expectedSequenceNumber < state.lastSequenceNumber + 1) {
        for (const event of state.pendingEvents) {
          const sequenceNumber = eventSequenceNumber(event);
          if (sequenceNumber < expectedSequenceNumber) continue;
          if (sequenceNumber !== expectedSequenceNumber) {
            throw new Error(`CCR history for [${metadata.name}][${shardId}] has a gap before sequence [${sequenceNumber}]`);
          }
          state.historyEvents.push(cloneStoreEvent(event));
          await appendDurableLine(state.historyPath, serializeStoreEvent(event));
          expectedSequenceNumber += 1;
        }
      }
      if (expectedSequenceNumber !== state.lastSequenceNumber + 1) {
        throw new Error(`CCR history for [${metadata.name}][${shardId}] does not reach the latest shard sequence number`);
      }
    } else {
      state.historyFloor = state.snapshotSequenceNumber;
      state.historyEvents = state.pendingEvents.map(cloneStoreEvent);
      await this.#writeHistory(state, metadata, shardId);
    }
    state.historyLoaded = true;
  }

  async #pruneHistory(
    state: ShardLogState,
    metadata: IndexMetadata,
    shardId: number,
    requestedFloor: number,
  ): Promise<void> {
    if (!Number.isSafeInteger(requestedFloor) || requestedFloor < 0) {
      throw new RangeError("CCR history floor must be a non-negative safe integer");
    }
    const nextFloor = Math.max(state.historyFloor, requestedFloor);
    if (nextFloor === state.historyFloor && state.historyEvents.every((event) => eventSequenceNumber(event) >= nextFloor)) return;
    state.historyFloor = nextFloor;
    state.historyEvents = state.historyEvents.filter((event) => eventSequenceNumber(event) >= nextFloor);
    await this.#writeHistory(state, metadata, shardId);
  }

  async #writeHistory(state: ShardLogState, metadata: IndexMetadata, shardId: number): Promise<void> {
    const lines = [JSON.stringify({
      schemaVersion: 1,
      indexUuid: metadata.uuid ?? metadata.name,
      indexName: metadata.name,
      shardId,
      fromSequenceNumber: state.historyFloor,
    })];
    lines.push(...state.historyEvents.map(serializeStoreEvent));
    await replaceFileAtomically(state.historyPath, `${lines.join("\n")}\n`);
    state.historyLoaded = true;
  }
}
