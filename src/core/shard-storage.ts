import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, open, readFile, readdir, rename, rm, stat, truncate, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { primaryShardCount } from "./routing.js";
import type { IndexMetadata, StoredDocument, StoreEvent } from "./types.js";

export interface ShardSnapshot {
  schemaVersion: 1;
  indexUuid: string;
  indexName: string;
  shardId: number;
  nextSequenceNumber: number;
  primaryTerm: number;
  documents: StoredDocument[];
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
  loaded: boolean;
  snapshotSequenceNumber: number;
  lastSequenceNumber: number;
  snapshot?: ShardSnapshot;
  snapshotPending: boolean;
  pendingEvents: StoreEvent[];
  documents: Map<string, StoredDocument>;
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
  if (!Number.isSafeInteger(eventSequenceNumber(event)) || eventSequenceNumber(event) < 0) {
    throw new Error(`shard translog event has an invalid sequence number`);
  }
}

function applyDocumentEvent(documents: Map<string, StoredDocument>, event: StoreEvent): void {
  if (event.type === "put-document") documents.set(event.document.id, structuredClone(event.document));
  else if (event.type === "delete-document") documents.delete(event.id);
}

function snapshotChecksum(snapshot: ShardSnapshot): string {
  return createHash("sha256").update(JSON.stringify(snapshot)).digest("hex");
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
    && (document.version ?? 0) > 0
    && Number.isSafeInteger(document.seqNo)
    && (document.seqNo ?? -1) >= 0
    && Number.isSafeInteger(document.primaryTerm)
    && (document.primaryTerm ?? 0) > 0
    && typeof document.indexedAt === "string"
    && (document.routing === undefined || typeof document.routing === "string");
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
    || typeof wrapper.checksum !== "string"
    || wrapper.checksum !== snapshotChecksum(snapshot as ShardSnapshot)) {
    throw new Error(`Invalid shard snapshot contents for index [${metadata.name}] shard [${shardId}]`);
  }
  return snapshot as ShardSnapshot;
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
    assertShardEvent(event, metadata, shardId);
    const state = await this.#loadShard(metadata, shardId);
    const sequenceNumber = eventSequenceNumber(event);
    if (sequenceNumber <= state.lastSequenceNumber) return false;
    if (sequenceNumber !== state.lastSequenceNumber + 1) {
      throw new Error(`shard [${metadata.name}][${shardId}] expected sequence number [${state.lastSequenceNumber + 1}] but received [${sequenceNumber}]`);
    }
    await mkdir(dirname(state.translogPath), { recursive: true });
    const file = await open(state.translogPath, "a", 0o600);
    try {
      await file.writeFile(`${JSON.stringify(event)}\n`, "utf8");
      await file.sync();
    } finally {
      await file.close();
    }
    state.lastSequenceNumber = sequenceNumber;
    applyDocumentEvent(state.documents, event);
    return true;
  }

  async flushShard(
    metadata: IndexMetadata,
    shardId: number,
    nextSequenceNumber: number,
    primaryTerm: number,
    documents: StoredDocument[],
    force = true,
    rebuild = false,
  ): Promise<boolean> {
    const state = await this.#loadShard(metadata, shardId);
    if (!force && state.lastSequenceNumber < state.snapshotSequenceNumber) return false;
    if (!Number.isSafeInteger(nextSequenceNumber) || (!rebuild && nextSequenceNumber !== state.lastSequenceNumber + 1)) {
      throw new Error(`shard [${metadata.name}][${shardId}] cannot flush at sequence number [${nextSequenceNumber}]`);
    }
    if (!Number.isSafeInteger(primaryTerm) || primaryTerm < 1) {
      throw new Error(`shard [${metadata.name}][${shardId}] has an invalid primary term`);
    }
    const snapshot: ShardSnapshot = {
      schemaVersion: 1,
      indexUuid: metadata.uuid ?? metadata.name,
      indexName: metadata.name,
      shardId,
      nextSequenceNumber,
      primaryTerm,
      documents: [...documents]
        .map((document) => structuredClone(document))
        .sort((left, right) => left.id.localeCompare(right.id)),
    };
    if (!snapshot.documents.every((document) => isStoredDocument(document, shardId))) {
      throw new Error(`shard [${metadata.name}][${shardId}] contains an invalid document snapshot`);
    }
    await replaceFileAtomically(state.snapshotPath, JSON.stringify({ snapshot, checksum: snapshotChecksum(snapshot) }) + "\n");
    state.snapshotSequenceNumber = nextSequenceNumber;
    state.lastSequenceNumber = nextSequenceNumber - 1;
    state.snapshot = snapshot;
    state.snapshotPending = false;
    state.pendingEvents = [];
    state.documents = new Map(snapshot.documents.map((document) => [document.id, structuredClone(document)]));
    const translog = await open(state.translogPath, "w", 0o600);
    try {
      await translog.sync();
    } finally {
      await translog.close();
    }
    await syncDirectory(dirname(state.translogPath));
    return true;
  }

  async translogBytes(metadata: IndexMetadata, shardId: number): Promise<number> {
    const state = await this.#loadShard(metadata, shardId);
    try {
      return (await stat(state.translogPath)).size;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return 0;
      throw error;
    }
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
        if (files.some((file) => file.isFile() && ["snapshot.json", "translog.jsonl"].includes(file.name))) {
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
      loaded: false,
      snapshotSequenceNumber: 0,
      lastSequenceNumber: -1,
      snapshotPending: false,
      pendingEvents: [],
      documents: new Map(),
    };
    this.#shards.set(key, state);
    try {
      const snapshotContents = await readFile(state.snapshotPath, "utf8");
      await chmod(state.snapshotPath, 0o600);
      state.snapshot = parseSnapshot(JSON.parse(snapshotContents) as unknown, metadata, shardId);
      state.documents = new Map(state.snapshot.documents.map((document) => [document.id, structuredClone(document)]));
      state.snapshotSequenceNumber = state.snapshot.nextSequenceNumber;
      state.lastSequenceNumber = state.snapshot.nextSequenceNumber - 1;
      state.snapshotPending = true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    let contents: string;
    try {
      contents = await readFile(state.translogPath, "utf8");
      await chmod(state.translogPath, 0o600);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      state.loaded = true;
      return state;
    }
    const hasPartialTail = contents.length > 0 && !contents.endsWith("\n");
    const lines = contents.split("\n");
    const completeLines = hasPartialTail ? lines.slice(0, -1) : lines;
    for (let lineNumber = 0; lineNumber < completeLines.length; lineNumber += 1) {
      const line = completeLines[lineNumber];
      if (!line) continue;
      let event: StoreEvent;
      try {
        event = JSON.parse(line) as StoreEvent;
      } catch (error) {
        throw new Error(`Invalid shard translog entry [${state.translogPath}:${lineNumber + 1}]`, { cause: error });
      }
      assertShardEvent(event, metadata, shardId);
      const sequenceNumber = eventSequenceNumber(event);
      if (sequenceNumber < state.snapshotSequenceNumber) continue;
      if (sequenceNumber !== state.lastSequenceNumber + 1) {
        throw new Error(`Invalid shard translog sequence [${sequenceNumber}] in [${state.translogPath}]`);
      }
      state.lastSequenceNumber = sequenceNumber;
      applyDocumentEvent(state.documents, event);
      state.pendingEvents.push(event);
    }
    if (hasPartialTail) {
      const lastNewline = contents.lastIndexOf("\n");
      const completeBytes = Buffer.byteLength(contents.slice(0, lastNewline + 1), "utf8");
      await truncate(state.translogPath, completeBytes);
    }
    state.loaded = true;
    return state;
  }
}
