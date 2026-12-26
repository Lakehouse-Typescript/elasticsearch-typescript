import { AsyncLocalStorage } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import { closeSync, createReadStream, openSync, readSync } from "node:fs";
import { chmod, open, mkdir, readFile, rename, stat, unlink } from "node:fs/promises";
import { dirname } from "node:path";
import { createInterface } from "node:readline";
import type { CcrRetentionLeaseRecord, StoredDocument, StoreEvent } from "./types.js";
import { appendDurableLine, appendDurableLines, readCompleteLogLines, Utf8LogLineDecoder } from "./durable-log.js";
import { AsyncMutex } from "./mutex.js";
import {
  cloneStoreEvent,
  restoreStoredDocumentSource,
  restoreParsedStoreEvent,
  restoreStoreEvent,
  serializeStoreEvent,
  storedDocumentForPersistence,
  storeEventForPersistence,
} from "./rank-vector-storage.js";

export interface EventLogEntry {
  sequence: number;
  previousHash: string;
  hash: string;
  event: StoreEvent;
}

interface EventLocation {
  offset: number;
  length: number;
  pending?: StoreEvent;
}

interface EventLogAppendBatchEntry {
  readonly event: StoreEvent;
  readonly serialized: string;
  readonly hash: string;
}

interface EventLogAppendBatch {
  readonly basePosition: number;
  readonly baseHash: string;
  readonly entries: EventLogAppendBatchEntry[];
  readonly mutex: AsyncMutex;
  hash: string;
  flushAttempted: boolean;
  flushError?: unknown;
  flushed: boolean;
  active: boolean;
}

/** @internal */
export class EventLogAppendBatchFlushError extends Error {
  constructor(cause: unknown, readonly operationError?: unknown) {
    const causeMessage = cause instanceof Error ? cause.message : String(cause);
    super(`event log append batch flush failed: ${causeMessage}`, { cause });
    this.name = "EventLogAppendBatchFlushError";
  }
}

export interface EventLogCheckpoint {
  position: number;
  hash: string;
  events: StoreEvent[];
  state: unknown;
}

interface CheckpointHeader extends EventLogCheckpoint {
  format: "event-log-checkpoint-v1";
  checksum: string;
}

interface CheckpointShard {
  index: string;
  uuid?: string;
  shardId: number;
  nextSeqNo: number;
  primaryTerm: number;
  documents: StoredDocument[];
  retentionLeases: CcrRetentionLeaseRecord[];
  retentionLeasesVersion: number;
}

interface CheckpointState {
  shards: CheckpointShard[];
}

function checkpointChecksum(checkpoint: EventLogCheckpoint): string {
  return createHash("sha256").update(JSON.stringify(checkpoint)).digest("hex");
}

function isCheckpointHeader(value: unknown): value is CheckpointHeader {
  return value !== null && typeof value === "object"
    && (value as { format?: unknown }).format === "event-log-checkpoint-v1";
}

function restoreCheckpointState(state: unknown): unknown {
  if (state === null || typeof state !== "object" || Array.isArray(state)
    || !Array.isArray((state as CheckpointState).shards)) return state;
  const checkpointState = state as CheckpointState;
  return {
    ...checkpointState,
    shards: checkpointState.shards.map((shard) => ({
      ...shard,
      documents: shard.documents.map((document) => restoreStoredDocumentSource(document)),
    })),
  };
}

function parseCheckpoint(header: CheckpointHeader): EventLogCheckpoint {
  const { position, hash, events, state } = header;
  const checkpoint = { position, hash, events, state };
  if (!Number.isSafeInteger(position) || position < 0 || typeof hash !== "string"
    || !/^[a-f0-9]{64}$/.test(hash) || !Array.isArray(events)
    || header.checksum !== checkpointChecksum(checkpoint)) {
    throw new Error("Invalid event log checkpoint");
  }
  return checkpoint;
}

export class EventLogCheckpointDecoder {
  readonly #decoder = new Utf8LogLineDecoder((line) => this.line(line));
  readonly #checksum = createHash("sha256");
  #checkpoint: EventLogCheckpoint | undefined;
  #complete = false;

  push(bytes: Buffer): void {
    this.#decoder.push(bytes);
  }

  line(line: string): void {
    if (this.#complete) throw new Error("Unexpected data after event log checkpoint");
    const record: unknown = JSON.parse(line);
    if (!record || typeof record !== "object" || Array.isArray(record)) throw new Error("Invalid event log checkpoint record");
    const object = record as Record<string, unknown>;
    if (!this.#checkpoint) {
      if (isCheckpointHeader(record)) {
        this.#checkpoint = parseCheckpoint(record);
        this.#complete = true;
        return;
      }
      if (object.format !== "event-log-checkpoint-v2" || !Number.isSafeInteger(object.position)
        || (object.position as number) < 0 || typeof object.hash !== "string" || !/^[a-f0-9]{64}$/.test(object.hash)
        || !Array.isArray(object.events) || !object.state || typeof object.state !== "object"
        || !Array.isArray((object.state as CheckpointState).shards)
        || !(object.state as CheckpointState).shards.every((shard) => Array.isArray(shard.documents) && shard.documents.length === 0)) {
        throw new Error("Invalid event log checkpoint header");
      }
      this.#checkpoint = {
        position: object.position as number, hash: object.hash, events: object.events as StoreEvent[], state: object.state,
      };
    } else if (typeof object.checksum === "string") {
      if (this.#checksum.digest("hex") !== object.checksum) throw new Error("Invalid event log checkpoint checksum");
      this.#complete = true;
      return;
    } else {
      const shard = (this.#checkpoint.state as CheckpointState).shards[Number(object.shard)];
      if (!Number.isSafeInteger(object.shard) || !shard || !object.document || typeof object.document !== "object") {
        throw new Error("Invalid event log checkpoint document");
      }
      shard.documents.push(object.document as StoredDocument);
    }
    this.#checksum.update(`${line}\n`);
  }

  get complete(): boolean {
    return this.#complete;
  }

  finish(): EventLogCheckpoint {
    if (this.#decoder.finish() || !this.#complete || !this.#checkpoint) throw new Error("Incomplete event log checkpoint");
    const state = this.#checkpoint.state as CheckpointState;
    return {
      ...this.#checkpoint,
      events: this.#checkpoint.events.map(restoreStoreEvent),
      state: restoreCheckpointState(state),
    };
  }
}

export function decodeEventLogCheckpoint(bytes: Buffer): EventLogCheckpoint {
  const decoder = new EventLogCheckpointDecoder();
  decoder.push(bytes);
  return decoder.finish();
}

function isShardEvent(event: StoreEvent): boolean {
  return event.type === "put-document" || event.type === "delete-document"
    || event.type === "advance-shard-sequence" || event.type === "put-ccr-retention-lease"
    || event.type === "delete-ccr-retention-lease";
}

export const EMPTY_EVENT_LOG_HASH = createHash("sha256").update("elasticsearch-typescript-event-log-v1").digest("hex");

function hashEvent(sequence: number, previousHash: string, event: StoreEvent, serialized?: string): string {
  return createHash("sha256")
    .update(`${sequence}\n${previousHash}\n`)
    .update(serialized ?? serializeStoreEvent(event))
    .digest("hex");
}

export class EventLog {
  readonly path: string;
  readonly #mutationMutex = new AsyncMutex();
  readonly #appendBatchMutex = new AsyncMutex();
  readonly #appendBatchContext = new AsyncLocalStorage<EventLogAppendBatch>();
  #events: EventLocation[] = [];
  #hashes: string[] = [];
  #committedPosition = 0;
  #basePosition = 0;
  #baseHash = EMPTY_EVENT_LOG_HASH;
  #checkpointEvents: StoreEvent[] = [];
  #checkpointBytes = 0;
  #admissionCheck: ((event: StoreEvent) => void) | undefined;
  #proposer: ((event: StoreEvent, expectedPosition: number, expectedHash: string) => Promise<number | undefined>) | undefined;
  #publisher: ((entry: EventLogEntry) => Promise<void>) | undefined;
  #commitPublisher: ((position: number) => Promise<void>) | undefined;
  #abortPublisher: ((position: number) => Promise<void>) | undefined;
  #localBatchAllowed: (() => boolean) | undefined;
  #activeAppend: { sequence: number; event: StoreEvent } | undefined;
  #pendingAppendBatch: EventLogAppendBatch | undefined;
  #truncatingFrom: number | undefined;
  #replacingCheckpoint = false;

  constructor(path: string) {
    this.path = path;
  }

  async load(
    replay?: (event: StoreEvent) => Promise<void>,
    restoreCheckpoint?: (checkpoint: EventLogCheckpoint) => Promise<void>,
  ): Promise<StoreEvent[]> {
    await mkdir(dirname(this.path), { recursive: true });
    let logExists = true;
    try {
      await stat(this.path);
      await chmod(this.path, 0o600);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      logExists = false;
    }
    const events: StoreEvent[] = [];
    const locations: EventLocation[] = [];
    const hashes: string[] = [];
    let lineNumber = 0;
    let completeBytes = 0;
    let checkpoint: EventLogCheckpoint | undefined;
    let checkpointDecoder: EventLogCheckpointDecoder | undefined;
    const processLine = (line: string, offset: number): void => {
      lineNumber += 1;
      if (!line) return;
      try {
        const parsed: unknown = JSON.parse(line);
        if (lineNumber === 1 && parsed !== null && typeof parsed === "object"
          && (parsed as { format?: unknown }).format === "event-log-checkpoint-v2") {
          checkpointDecoder = new EventLogCheckpointDecoder();
        }
        if (checkpointDecoder && !checkpointDecoder.complete) {
          checkpointDecoder.line(line);
          if (checkpointDecoder.complete) {
            checkpoint = checkpointDecoder.finish();
            this.#basePosition = checkpoint.position;
            this.#baseHash = checkpoint.hash;
            this.#checkpointEvents = checkpoint.events;
            this.#checkpointBytes = offset + Buffer.byteLength(line, "utf8") + 1;
          }
          return;
        }
        if (lineNumber === 1 && isCheckpointHeader(parsed)) {
          checkpoint = parseCheckpoint(parsed);
          this.#basePosition = checkpoint.position;
          this.#baseHash = checkpoint.hash;
          this.#checkpointEvents = checkpoint.events;
          this.#checkpointBytes = Buffer.byteLength(line, "utf8") + 1;
          return;
        }
        const storedEvent = parsed as StoreEvent;
        const sequence = this.#basePosition + locations.length;
        const previousHash = hashes.at(-1) ?? this.#baseHash;
        hashes.push(hashEvent(sequence, previousHash, storedEvent));
        if (!replay) events.push(restoreParsedStoreEvent(storedEvent));
        locations.push({ offset, length: Buffer.byteLength(line, "utf8") });
      } catch (error) {
        throw new Error(`Invalid event log entry at line ${lineNumber}`, { cause: error });
      }
    };
    if (logExists) await readCompleteLogLines(this.path, (line) => {
      processLine(line, completeBytes);
      completeBytes += Buffer.byteLength(line, "utf8") + 1;
    });
    if (checkpointDecoder && !checkpointDecoder.complete) throw new Error("Incomplete event log checkpoint");
    this.#events = locations;
    this.#hashes = hashes;
    const commitPath = this.#commitPath;
    try {
      const commitState = JSON.parse(await readFile(commitPath, "utf8")) as { position?: unknown; hash?: unknown };
      await chmod(commitPath, 0o600);
      if (Number.isSafeInteger(commitState.position) && (commitState.position as number) < this.#basePosition && checkpoint) {
        this.#committedPosition = this.#basePosition;
        await this.#persistCommitState(this.#basePosition);
      } else {
        if (!Number.isSafeInteger(commitState.position)
          || (commitState.position as number) < this.#basePosition
          || (commitState.position as number) > this.position
          || typeof commitState.hash !== "string"
          || commitState.hash !== this.hashAt(commitState.position as number)) {
          throw new Error(`Invalid event log commit state [${commitPath}]`);
        }
        this.#committedPosition = commitState.position as number;
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      // Event logs created before commit watermarks contain committed entries only.
      this.#committedPosition = this.position;
      await this.#persistCommitState(this.#committedPosition);
    }
    if (checkpoint) {
      if (!restoreCheckpoint && replay) throw new Error("Event log checkpoint requires a restore handler");
      await restoreCheckpoint?.(checkpoint);
    }
    if (replay && this.#committedPosition > this.#basePosition) {
      const stream = createReadStream(this.path, { start: this.#checkpointBytes });
      const lines = createInterface({ input: stream, crlfDelay: Infinity });
      let position = this.#basePosition;
      try {
        for await (const line of lines) {
          if (!line) continue;
          await replay(restoreParsedStoreEvent(JSON.parse(line) as StoreEvent));
          if (++position === this.#committedPosition) break;
        }
      } finally {
        lines.close();
        stream.destroy();
      }
    }
    return events.slice(0, this.#committedPosition - this.#basePosition);
  }

  get position(): number {
    return this.#basePosition + this.#events.length;
  }

  get hash(): string {
    return this.#hashes.at(-1) ?? this.#baseHash;
  }

  get committedPosition(): number {
    return this.#committedPosition;
  }

  get committedHash(): string {
    return this.hashAt(this.#committedPosition)!;
  }

  get supportsLocalAppendBatch(): boolean {
    return this.#localBatchAllowed?.() ?? (!this.#proposer && !this.#publisher && !this.#commitPublisher && !this.#abortPublisher);
  }

  get checkpointPosition(): number {
    return this.#basePosition;
  }

  async readCheckpointChunk(position: number, offset: number, length: number): Promise<{ bytes: Buffer; total: number; hash: string } | undefined> {
    if (this.#replacingCheckpoint || position !== this.#basePosition || !this.#checkpointBytes
      || !Number.isSafeInteger(offset) || offset < 0 || offset >= this.#checkpointBytes
      || !Number.isSafeInteger(length) || length < 1 || length > 1024 * 1024) return undefined;
    const file = await open(this.path, "r");
    try {
      const bytes = Buffer.alloc(Math.min(length, this.#checkpointBytes - offset));
      const result = await file.read(bytes, 0, bytes.length, offset);
      if (result.bytesRead !== bytes.length) throw new Error("Truncated event log checkpoint");
      return { bytes, total: this.#checkpointBytes, hash: this.#baseHash };
    } finally {
      await file.close();
    }
  }

  hashAt(position: number): string | undefined {
    if (!Number.isSafeInteger(position) || position < this.#basePosition || position > this.position) return undefined;
    return position === this.#basePosition ? this.#baseHash : this.#hashes[position - this.#basePosition - 1];
  }

  setPublisher(publisher: ((entry: EventLogEntry) => Promise<void>) | undefined): void {
    this.#publisher = publisher;
  }

  setProposer(proposer: ((event: StoreEvent, expectedPosition: number, expectedHash: string) => Promise<number | undefined>) | undefined): void {
    this.#proposer = proposer;
  }

  setCommitPublisher(publisher: ((position: number) => Promise<void>) | undefined): void {
    this.#commitPublisher = publisher;
  }

  setAbortPublisher(publisher: ((position: number) => Promise<void>) | undefined): void {
    this.#abortPublisher = publisher;
  }

  setLocalBatchAllowed(allowed: (() => boolean) | undefined): void {
    this.#localBatchAllowed = allowed;
  }

  setAdmissionCheck(check: ((event: StoreEvent) => void) | undefined): void {
    this.#admissionCheck = check;
  }

  async compact(state: unknown): Promise<boolean> {
    return this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      return this.#mutationMutex.runExclusive(async () => {
      if (this.#activeAppend || this.position !== this.#committedPosition) {
        throw new Error("cannot compact an event log with an active or uncommitted append");
      }
      if (this.position === this.#basePosition) return false;
      const events = [...this.#checkpointEvents];
      for (let sequence = this.#basePosition; sequence < this.position; sequence += 1) {
        const event = this.#readEvent(sequence);
        if (!event) throw new Error(`event [${sequence}] is missing`);
        if (!isShardEvent(event)) events.push(event);
      }
      await this.#replaceWithCheckpoint({ position: this.position, hash: this.hash, events, state });
      return true;
      });
    });
  }

  async installCheckpoint(checkpoint: EventLogCheckpoint): Promise<void> {
    await this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      await this.#mutationMutex.runExclusive(async () => {
      if (this.#activeAppend || checkpoint.position < this.#committedPosition
        || checkpoint.position === this.#committedPosition && checkpoint.hash !== this.committedHash) {
        throw new Error("checkpoint conflicts with the committed event log");
      }
      if (!Number.isSafeInteger(checkpoint.position) || checkpoint.position < 0
        || !/^[a-f0-9]{64}$/.test(checkpoint.hash) || !Array.isArray(checkpoint.events)) {
        throw new Error("Invalid event log checkpoint");
      }
      await this.#replaceWithCheckpoint(checkpoint);
      });
    });
  }

  async #replaceWithCheckpoint(checkpoint: EventLogCheckpoint): Promise<void> {
    await mkdir(dirname(this.path), { recursive: true });
    const temporaryPath = `${this.path}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, "wx", 0o600);
    let checkpointBytes = 0;
    try {
      const state = checkpoint.state as CheckpointState;
      if (!state || !Array.isArray(state.shards) || !state.shards.every((shard) => Array.isArray(shard.documents))) {
        throw new Error("Invalid event log checkpoint state");
      }
      const checksum = createHash("sha256");
      let batch = "";
      const writeLine = async (line: string, includeInChecksum = true): Promise<void> => {
        if (includeInChecksum) checksum.update(line);
        checkpointBytes += Buffer.byteLength(line, "utf8");
        batch += line;
        if (batch.length >= 1024 * 1024) {
          await file.writeFile(batch, "utf8");
          batch = "";
        }
      };
      const shards = state.shards.map(({ documents: _documents, ...shard }) => ({ ...shard, documents: [] }));
      await writeLine(`${JSON.stringify({
        format: "event-log-checkpoint-v2", position: checkpoint.position, hash: checkpoint.hash,
        events: checkpoint.events.map(storeEventForPersistence), state: { shards },
      })}\n`);
      for (const [index, shard] of state.shards.entries()) {
        for (const document of shard.documents) {
          await writeLine(`${JSON.stringify({ shard: index, document: storedDocumentForPersistence(document) })}\n`);
        }
      }
      await writeLine(`${JSON.stringify({ checksum: checksum.digest("hex") })}\n`, false);
      if (batch) await file.writeFile(batch, "utf8");
      await file.sync();
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    } finally {
      await file.close();
    }
    this.#replacingCheckpoint = true;
    try {
      try {
        await rename(temporaryPath, this.path);
        const directory = await open(dirname(this.path), "r");
        try {
          await directory.sync();
        } finally {
          await directory.close();
        }
      } catch (error) {
        await unlink(temporaryPath).catch(() => undefined);
        throw error;
      }
      this.#basePosition = checkpoint.position;
      this.#baseHash = checkpoint.hash;
    this.#checkpointEvents = checkpoint.events.map(cloneStoreEvent);
      this.#checkpointBytes = checkpointBytes;
      this.#events = [];
      this.#hashes = [];
      this.#committedPosition = checkpoint.position;
      await this.#persistCommitState(checkpoint.position);
    } finally {
      this.#replacingCheckpoint = false;
    }
  }

  async withAppendBatch<T>(operation: (flush: () => Promise<void>) => Promise<T>): Promise<T> {
    const activeBatch = this.#appendBatchContext.getStore();
    if (activeBatch?.active) return operation(() => this.#flushAppendBatch(activeBatch));

    if (!this.supportsLocalAppendBatch) {
      return operation(async () => undefined);
    }

    return this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      await this.#discardLocalUncommittedTail();
      const batch: EventLogAppendBatch = {
        basePosition: this.position,
        baseHash: this.hash,
        entries: [],
        mutex: new AsyncMutex(),
        hash: this.hash,
        flushAttempted: false,
        flushed: false,
        active: true,
      };
      this.#pendingAppendBatch = batch;
      let result!: T;
      let operationError: unknown;
      let operationFailed = false;
      try {
        result = await this.#appendBatchContext.run(batch, () =>
          operation(() => this.#flushAppendBatch(batch)));
      } catch (error) {
        operationError = error;
        operationFailed = true;
      } finally {
        batch.active = false;
      }

      if (!batch.flushAttempted) {
        try {
          await this.#flushAppendBatch(batch);
        } catch (error) {
          batch.flushError = error;
        }
      }
      const flushError = batch.flushed ? undefined : batch.flushError;
      if (flushError !== undefined) throw new EventLogAppendBatchFlushError(flushError, operationFailed ? operationError : undefined);
      if (operationFailed) throw operationError;
      return result;
    });
  }

  async append(event: StoreEvent): Promise<number> {
    const batch = this.#appendBatchContext.getStore();
    if (batch?.active) {
      return batch.mutex.runExclusive(async () => {
        if (!this.supportsLocalAppendBatch) throw new Error("local event batching is no longer available");
        this.#admissionCheck?.(event);
        if (batch.flushed || batch.flushError !== undefined) {
          throw new Error("event log append batch has already been flushed");
        }
        const clonedEvent = cloneStoreEvent(event);
        const sequence = batch.basePosition + batch.entries.length;
        const serialized = serializeStoreEvent(clonedEvent);
        const hash = hashEvent(sequence, batch.hash, clonedEvent, serialized);
        batch.entries.push({ event: clonedEvent, serialized, hash });
        batch.hash = hash;
        return sequence;
      });
    }

    if (!this.supportsLocalAppendBatch) return this.#appendUnbatched(event);

    return this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      await this.#discardLocalUncommittedTail();
      return this.#appendUnbatched(event);
    });
  }

  async #discardLocalUncommittedTail(): Promise<void> {
    if (this.#proposer || this.#publisher || this.#commitPublisher || this.#abortPublisher
      || this.#committedPosition === this.position) return;
    await this.#mutationMutex.runExclusive(() => this.#truncateUncommittedFrom(this.#committedPosition));
  }

  async #flushAppendBatch(batch: EventLogAppendBatch): Promise<void> {
    if (batch.flushed) return;
    if (batch.flushError !== undefined) throw batch.flushError;
    batch.flushAttempted = true;
    try {
      if (batch.entries.length === 0) {
        batch.flushed = true;
        if (this.#pendingAppendBatch === batch) this.#pendingAppendBatch = undefined;
        return;
      }
      const entries = [...batch.entries];
      const lines = entries.map(({ serialized }) => serialized);
      if (!this.supportsLocalAppendBatch) throw new Error("local event batching is no longer available");
      await this.#mutationMutex.runExclusive(async () => {
        if (this.position !== batch.basePosition || this.hash !== batch.baseHash ||
          this.#committedPosition !== this.position) {
          throw new Error("event log position changed while appending a batch");
        }
        const offsets = await appendDurableLines(this.path, lines);
        for (const [index, entry] of entries.entries()) {
          this.#events.push({
            offset: offsets[index]!,
            length: Buffer.byteLength(entry.serialized, "utf8"),
            pending: entry.event,
          });
          this.#hashes.push(entry.hash);
        }
      });
      let previousHash = batch.baseHash;
      for (const [index, entry] of entries.entries()) {
        if (!this.supportsLocalAppendBatch) throw new Error("local event batching is no longer available");
        if (this.#localBatchAllowed) this.#admissionCheck?.(entry.event);
        await this.#publisher?.({
          sequence: batch.basePosition + index, previousHash, hash: entry.hash, event: cloneStoreEvent(entry.event),
        });
        previousHash = entry.hash;
      }
      if (!this.supportsLocalAppendBatch) throw new Error("local event batching is no longer available");
      await this.#commitThrough(this.position, false);
      try {
        await this.#commitPublisher?.(this.position);
      } catch {
        // The local commit watermark is durable and peers can catch up from it.
      }
      batch.flushed = true;
      batch.flushError = undefined;
      if (this.#pendingAppendBatch === batch) this.#pendingAppendBatch = undefined;
    } catch (error) {
      if (this.position > batch.basePosition && this.#committedPosition <= batch.basePosition) {
        try {
          await this.#truncateUncommittedFrom(batch.basePosition);
          try { await this.#abortPublisher?.(batch.basePosition); } catch { /* Peers can discard an uncommitted tail. */ }
        } catch (rollbackError) {
          batch.flushError = new AggregateError([error, rollbackError], "event log append batch rollback failed");
          throw batch.flushError;
        }
      }
      batch.flushError = error;
      throw error;
    }
  }

  async #flushPendingAppendBatch(): Promise<void> {
    const batch = this.#pendingAppendBatch;
    if (!batch || batch.flushed) return;
    batch.flushAttempted = false;
    batch.flushError = undefined;
    await this.#flushAppendBatch(batch);
  }

  async flushPendingAppends(): Promise<void> {
    if (!this.supportsLocalAppendBatch) return;
    await this.#appendBatchMutex.runExclusive(() => this.#flushPendingAppendBatch());
  }

  async #appendUnbatched(event: StoreEvent): Promise<number> {
    this.#admissionCheck?.(event);
    if (this.#activeAppend) throw new Error("event log already has an active local append");
    const clonedEvent = cloneStoreEvent(event);
    const proposalPosition = this.#proposer ? this.#committedPosition : this.position;
    const proposalHash = this.#proposer ? this.committedHash : this.hash;
    this.#activeAppend = { sequence: proposalPosition, event: clonedEvent };
    try {
      try {
        const proposedSequence = await this.#proposer?.(cloneStoreEvent(clonedEvent), proposalPosition, proposalHash);
        if (proposedSequence !== undefined) {
          const committed = this.read(proposedSequence);
          if (proposedSequence !== proposalPosition
            || proposedSequence >= this.#committedPosition
            || !committed
            || JSON.stringify(committed.event) !== JSON.stringify(clonedEvent)) {
            throw new Error(`coordinator did not commit the proposed event at sequence [${proposedSequence}]`);
          }
          return proposedSequence;
        }
      } catch (error) {
        if (proposalPosition < this.#committedPosition
          && this.#events[proposalPosition - this.#basePosition] !== undefined
          && JSON.stringify(this.#readEvent(proposalPosition)) === JSON.stringify(clonedEvent)) return proposalPosition;
        throw error;
      }
      if (this.#committedPosition !== this.position) {
        throw new Error("event log has an uncommitted tail that must be recovered before appending");
      }
      const sequence = this.position;
      const previousHash = this.hash;
      const serialized = serializeStoreEvent(clonedEvent);
      const hash = hashEvent(sequence, previousHash, clonedEvent, serialized);
      await this.#mutationMutex.runExclusive(async () => {
        if (sequence !== this.position || previousHash !== this.hash || this.#committedPosition !== this.position) {
          throw new Error("event log position changed while appending");
        }
        this.#events.push(await this.#write(clonedEvent, serialized));
        this.#hashes.push(hash);
      });
      try {
        await this.#publisher?.({ sequence, previousHash, hash, event: cloneStoreEvent(clonedEvent) });
        await this.#commitThrough(sequence + 1, false);
      } catch (error) {
        const current = this.#readEvent(sequence);
        const sameEventRemains = current !== undefined && JSON.stringify(current) === JSON.stringify(clonedEvent);
        if (sequence < this.#committedPosition && sameEventRemains) return sequence;
        if (sequence >= this.#committedPosition && sameEventRemains) await this.#truncateUncommittedFrom(sequence);
        try {
          await this.#abortPublisher?.(sequence);
        } catch {
          // A later leader can discard any remaining uncommitted replica tail.
        }
        throw error;
      }
      try {
        await this.#commitPublisher?.(sequence + 1);
      } catch {
        // The local commit watermark is durable; lagging peers catch up from it.
      }
      return sequence;
    } finally {
      this.#activeAppend = undefined;
    }
  }

  acceptsNextEntry(entry: EventLogEntry): boolean {
    return entry.sequence === this.position
      && entry.previousHash === this.hash
      && entry.hash === hashEvent(entry.sequence, entry.previousHash, entry.event);
  }

  get activeAppend(): { sequence: number; event: StoreEvent } | undefined {
    return this.#activeAppend ? structuredClone(this.#activeAppend) : undefined;
  }

  async appendReplicated(entry: EventLogEntry): Promise<boolean> {
    return this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      return this.#mutationMutex.runExclusive(async () => {
      if (!Number.isSafeInteger(entry.sequence) || entry.sequence < 0) {
        throw new Error(`replicated event sequence [${entry.sequence}] is invalid`);
      }
      if (entry.sequence < this.#basePosition) throw new Error("replicated event precedes the event log checkpoint");
      if (entry.sequence < this.position) {
        if (this.#hashes[entry.sequence - this.#basePosition] !== entry.hash) {
          if (entry.sequence < this.#committedPosition) {
            throw new Error(`replicated event [${entry.sequence}] conflicts with the committed event log`);
          }
          await this.#truncateUncommittedFrom(entry.sequence);
        } else {
          const previousHash = this.hashAt(entry.sequence)!;
          const expectedHash = hashEvent(entry.sequence, previousHash, entry.event);
          if (entry.previousHash !== previousHash || entry.hash !== expectedHash) {
            throw new Error(`replicated event [${entry.sequence}] has invalid contents`);
          }
          return false;
        }
      }
      if (entry.sequence !== this.position) {
        throw new Error(`replicated event sequence [${entry.sequence}] does not follow local position [${this.position}]`);
      }
      if (entry.previousHash !== this.hash) {
        throw new Error(`replicated event [${entry.sequence}] does not continue the local event log hash`);
      }
      const expectedHash = hashEvent(entry.sequence, entry.previousHash, entry.event);
      if (entry.hash !== expectedHash) throw new Error(`replicated event [${entry.sequence}] has an invalid hash`);
      const event = cloneStoreEvent(entry.event);
      this.#events.push(await this.#write(event));
      this.#hashes.push(entry.hash);
      return true;
      });
    });
  }

  async appendReplicatedBatch(entries: EventLogEntry[]): Promise<void> {
    if (entries.length === 0) return;
    await this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      await this.#mutationMutex.runExclusive(async () => {
      const events: StoreEvent[] = [];
      const hashes: string[] = [];
      let sequence = this.position;
      let previousHash = this.hash;
      for (const entry of entries) {
        if (!Number.isSafeInteger(entry.sequence) || entry.sequence < 0) {
          throw new Error(`replicated event sequence [${entry.sequence}] is invalid`);
        }
        if (entry.sequence !== sequence) {
          throw new Error(`replicated event sequence [${entry.sequence}] does not follow local position [${sequence}]`);
        }
        if (entry.previousHash !== previousHash) {
          throw new Error(`replicated event [${entry.sequence}] does not continue the local event log hash`);
        }
        const expectedHash = hashEvent(entry.sequence, entry.previousHash, entry.event);
        if (entry.hash !== expectedHash) throw new Error(`replicated event [${entry.sequence}] has an invalid hash`);
        const event = cloneStoreEvent(entry.event);
        events.push(event);
        hashes.push(entry.hash);
        sequence += 1;
        previousHash = entry.hash;
      }
      const lines = events.map(serializeStoreEvent);
      const offsets = await appendDurableLines(this.path, lines);
      for (const [index, event] of events.entries()) {
        const line = lines[index]!;
        this.#events.push({ offset: offsets[index]!, length: Buffer.byteLength(line, "utf8"), pending: event });
        this.#hashes.push(hashes[index]!);
      }
      });
    });
  }

  async commitThrough(position: number): Promise<StoreEvent[]> {
    return this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      return this.#commitThrough(position, true);
    });
  }

  async #commitThrough(position: number, collectEvents: boolean): Promise<StoreEvent[]> {
    return this.#mutationMutex.runExclusive(async () => {
      if (!Number.isSafeInteger(position) || position < this.#committedPosition || position > this.position) {
        throw new Error(`commit position [${position}] is outside the event log range`);
      }
      if (position === this.#committedPosition) return [];
      const events: StoreEvent[] = [];
      const firstSequence = this.#committedPosition;
      for (let sequence = firstSequence; sequence < position; sequence += 1) {
        const location = this.#events[sequence - this.#basePosition];
        if (!location) throw new Error(`event [${sequence}] is missing`);
        if (collectEvents) {
          const event = this.#readEvent(sequence);
          if (!event) throw new Error(`event [${sequence}] is missing`);
          events.push(cloneStoreEvent(event));
        }
      }
      await this.#persistCommitState(position);
      this.#committedPosition = position;
      for (let sequence = firstSequence; sequence < position; sequence += 1) {
        const location = this.#events[sequence - this.#basePosition];
        if (location) delete location.pending;
      }
      return events;
    });
  }

  async truncateUncommittedFrom(position: number): Promise<void> {
    await this.#appendBatchMutex.runExclusive(async () => {
      await this.#flushPendingAppendBatch();
      await this.#mutationMutex.runExclusive(() => this.#truncateUncommittedFrom(position));
    });
  }

  async #truncateUncommittedFrom(position: number): Promise<void> {
    if (!Number.isSafeInteger(position) || position < this.#committedPosition) {
      throw new Error(`cannot truncate committed event log entries from position [${position}]`);
    }
    if (position >= this.position) return;
    const offset = this.#events[position - this.#basePosition]!.offset;
    this.#truncatingFrom = position;
    try {
      const file = await open(this.path, "r+");
      try {
        await file.truncate(offset);
        await file.sync();
      } finally {
        await file.close();
      }
      this.#events.length = position - this.#basePosition;
      this.#hashes.length = position - this.#basePosition;
    } finally {
      this.#truncatingFrom = undefined;
    }
  }

  read(sequence: number): EventLogEntry | undefined {
    const event = this.#readEvent(sequence);
    if (event === undefined) return undefined;
    return {
      sequence,
      previousHash: this.hashAt(sequence)!,
      hash: this.hashAt(sequence + 1)!,
      event: cloneStoreEvent(event),
    };
  }

  #readEvent(sequence: number): StoreEvent | undefined {
    if (this.#replacingCheckpoint || this.#truncatingFrom !== undefined && sequence >= this.#truncatingFrom) return undefined;
    const location = this.#events[sequence - this.#basePosition];
    if (!location) return undefined;
    if (location.pending !== undefined) return location.pending;
    const file = openSync(this.path, "r");
    try {
      const bytes = Buffer.allocUnsafe(location.length);
      let read = 0;
      while (read < bytes.length) {
        const count = readSync(file, bytes, read, bytes.length - read, location.offset + read);
        if (count === 0) throw new Error(`event [${sequence}] is truncated`);
        read += count;
      }
      const event = JSON.parse(bytes.toString("utf8")) as StoreEvent;
      const previousHash = this.hashAt(sequence)!;
      if (hashEvent(sequence, previousHash, event) !== this.hashAt(sequence + 1)) {
        throw new Error(`event [${sequence}] does not match its stored hash`);
      }
      return restoreParsedStoreEvent(event);
    } finally {
      closeSync(file);
    }
  }

  async #write(event: StoreEvent, serialized?: string): Promise<EventLocation> {
    await mkdir(dirname(this.path), { recursive: true });
    const line = serialized ?? serializeStoreEvent(event);
    const offset = await appendDurableLine(this.path, line);
    return { offset, length: Buffer.byteLength(line, "utf8"), pending: event };
  }

  get #commitPath(): string {
    return `${this.path}.commit.json`;
  }

  async #persistCommitState(position: number): Promise<void> {
    await mkdir(dirname(this.path), { recursive: true });
    const temporaryPath = `${this.#commitPath}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, "wx", 0o600);
    try {
      try {
        const hash = this.hashAt(position);
        await file.writeFile(`${JSON.stringify({ position, hash })}\n`, "utf8");
        await file.sync();
      } finally {
        await file.close();
      }
      await rename(temporaryPath, this.#commitPath);
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
  }
}
