import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { chmod, open, mkdir, readFile, rename, stat, truncate, unlink } from "node:fs/promises";
import { dirname } from "node:path";
import { StringDecoder } from "node:string_decoder";
import type { StoreEvent } from "./types.js";

export interface EventLogEntry {
  sequence: number;
  previousHash: string;
  hash: string;
  event: StoreEvent;
}

export const EMPTY_EVENT_LOG_HASH = createHash("sha256").update("elasticsearch-typescript-event-log-v1").digest("hex");

function hashEvent(sequence: number, previousHash: string, event: StoreEvent): string {
  return createHash("sha256")
    .update(`${sequence}\n${previousHash}\n${JSON.stringify(event)}`)
    .digest("hex");
}

export class EventLog {
  readonly path: string;
  #events: StoreEvent[] = [];
  #hashes: string[] = [];
  #committedPosition = 0;
  #admissionCheck: ((event: StoreEvent) => void) | undefined;
  #proposer: ((event: StoreEvent, expectedPosition: number, expectedHash: string) => Promise<number | undefined>) | undefined;
  #publisher: ((entry: EventLogEntry) => Promise<void>) | undefined;
  #commitPublisher: ((position: number) => Promise<void>) | undefined;
  #abortPublisher: ((position: number) => Promise<void>) | undefined;
  #activeAppend: { sequence: number; event: StoreEvent } | undefined;

  constructor(path: string) {
    this.path = path;
  }

  async load(): Promise<StoreEvent[]> {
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
    const hashes: string[] = [];
    let buffer = "";
    let lineNumber = 0;
    let completeBytes = 0;
    const processLine = (line: string): void => {
      lineNumber += 1;
      if (!line) return;
      try {
        const event = JSON.parse(line) as StoreEvent;
        const sequence = events.length;
        const previousHash = hashes.at(-1) ?? EMPTY_EVENT_LOG_HASH;
        hashes.push(hashEvent(sequence, previousHash, event));
        events.push(event);
      } catch (error) {
        throw new Error(`Invalid event log entry at line ${lineNumber}`, { cause: error });
      }
    };
    if (logExists) {
      const decoder = new StringDecoder("utf8");
      for await (const chunk of createReadStream(this.path)) {
        buffer += decoder.write(chunk);
        let lineEnd = buffer.indexOf("\n");
        while (lineEnd >= 0) {
          const line = buffer.slice(0, lineEnd);
          buffer = buffer.slice(lineEnd + 1);
          completeBytes += Buffer.byteLength(`${line}\n`, "utf8");
          processLine(line);
          lineEnd = buffer.indexOf("\n");
        }
      }
      buffer += decoder.end();
    }
    this.#events = events;
    this.#hashes = hashes;
    if (buffer.length > 0 && logExists) {
      await truncate(this.path, completeBytes);
    }
    const commitPath = this.#commitPath;
    try {
      const commitState = JSON.parse(await readFile(commitPath, "utf8")) as { position?: unknown; hash?: unknown };
      await chmod(commitPath, 0o600);
      if (!Number.isSafeInteger(commitState.position)
        || (commitState.position as number) < 0
        || (commitState.position as number) > events.length
        || typeof commitState.hash !== "string"
        || commitState.hash !== (hashes[(commitState.position as number) - 1] ?? EMPTY_EVENT_LOG_HASH)) {
        throw new Error(`Invalid event log commit state [${commitPath}]`);
      }
      this.#committedPosition = commitState.position as number;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      // Event logs created before commit watermarks contain committed entries only.
      this.#committedPosition = events.length;
      await this.#persistCommitState(this.#committedPosition);
    }
    return events.slice(0, this.#committedPosition);
  }

  get position(): number {
    return this.#events.length;
  }

  get hash(): string {
    return this.#hashes.at(-1) ?? EMPTY_EVENT_LOG_HASH;
  }

  get committedPosition(): number {
    return this.#committedPosition;
  }

  get committedHash(): string {
    return this.#hashes[this.#committedPosition - 1] ?? EMPTY_EVENT_LOG_HASH;
  }

  hashAt(position: number): string | undefined {
    if (!Number.isSafeInteger(position) || position < 0 || position > this.#events.length) return undefined;
    return this.#hashes[position - 1] ?? EMPTY_EVENT_LOG_HASH;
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

  setAdmissionCheck(check: ((event: StoreEvent) => void) | undefined): void {
    this.#admissionCheck = check;
  }

  async append(event: StoreEvent): Promise<number> {
    this.#admissionCheck?.(event);
    if (this.#activeAppend) throw new Error("event log already has an active local append");
    if (this.#committedPosition !== this.#events.length) {
      throw new Error("event log has an uncommitted tail that must be recovered before appending");
    }
    const sequence = this.#events.length;
    const clonedEvent = structuredClone(event);
    const previousHash = this.hash;
    const hash = hashEvent(sequence, previousHash, clonedEvent);
    this.#activeAppend = { sequence, event: clonedEvent };
    try {
      try {
        const proposedSequence = await this.#proposer?.(structuredClone(clonedEvent), sequence, previousHash);
        if (proposedSequence !== undefined) {
          const committed = this.read(proposedSequence);
          if (proposedSequence !== sequence
            || proposedSequence >= this.#committedPosition
            || !committed
            || JSON.stringify(committed.event) !== JSON.stringify(clonedEvent)) {
            throw new Error(`coordinator did not commit the proposed event at sequence [${proposedSequence}]`);
          }
          return proposedSequence;
        }
      } catch (error) {
        if (sequence < this.#committedPosition
          && this.#events[sequence] !== undefined
          && JSON.stringify(this.#events[sequence]) === JSON.stringify(clonedEvent)) return sequence;
        throw error;
      }
      await this.#write(clonedEvent);
      this.#events.push(clonedEvent);
      this.#hashes.push(hash);
      try {
        await this.#publisher?.({ sequence, previousHash, hash, event: structuredClone(clonedEvent) });
        await this.commitThrough(sequence + 1);
      } catch (error) {
        const current = this.#events[sequence];
        const sameEventRemains = current !== undefined && JSON.stringify(current) === JSON.stringify(clonedEvent);
        if (sequence < this.#committedPosition && sameEventRemains) return sequence;
        if (sequence >= this.#committedPosition && sameEventRemains) await this.truncateUncommittedFrom(sequence);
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
    return entry.sequence === this.#events.length
      && entry.previousHash === this.hash
      && entry.hash === hashEvent(entry.sequence, entry.previousHash, entry.event);
  }

  get activeAppend(): { sequence: number; event: StoreEvent } | undefined {
    return this.#activeAppend ? structuredClone(this.#activeAppend) : undefined;
  }

  async appendReplicated(entry: EventLogEntry): Promise<boolean> {
    if (!Number.isSafeInteger(entry.sequence) || entry.sequence < 0) {
      throw new Error(`replicated event sequence [${entry.sequence}] is invalid`);
    }
    if (entry.sequence < this.#events.length) {
      if (this.#hashes[entry.sequence] !== entry.hash) {
        if (entry.sequence < this.#committedPosition) {
          throw new Error(`replicated event [${entry.sequence}] conflicts with the committed event log`);
        }
        await this.truncateUncommittedFrom(entry.sequence);
      } else {
        const previousHash = this.#hashes[entry.sequence - 1] ?? EMPTY_EVENT_LOG_HASH;
        const expectedHash = hashEvent(entry.sequence, previousHash, entry.event);
        if (entry.previousHash !== previousHash || entry.hash !== expectedHash) {
          throw new Error(`replicated event [${entry.sequence}] has invalid contents`);
        }
        return false;
      }
    }
    if (entry.sequence !== this.#events.length) {
      throw new Error(`replicated event sequence [${entry.sequence}] does not follow local position [${this.#events.length}]`);
    }
    if (entry.previousHash !== this.hash) {
      throw new Error(`replicated event [${entry.sequence}] does not continue the local event log hash`);
    }
    const expectedHash = hashEvent(entry.sequence, entry.previousHash, entry.event);
    if (entry.hash !== expectedHash) throw new Error(`replicated event [${entry.sequence}] has an invalid hash`);
    const event = structuredClone(entry.event);
    await this.#write(event);
    this.#events.push(event);
    this.#hashes.push(entry.hash);
    return true;
  }

  async commitThrough(position: number): Promise<StoreEvent[]> {
    if (!Number.isSafeInteger(position) || position < this.#committedPosition || position > this.#events.length) {
      throw new Error(`commit position [${position}] is outside the event log range`);
    }
    if (position === this.#committedPosition) return [];
    const events = this.#events.slice(this.#committedPosition, position).map((event) => structuredClone(event));
    await this.#persistCommitState(position);
    this.#committedPosition = position;
    return events;
  }

  async truncateUncommittedFrom(position: number): Promise<void> {
    if (!Number.isSafeInteger(position) || position < this.#committedPosition) {
      throw new Error(`cannot truncate committed event log entries from position [${position}]`);
    }
    if (position >= this.#events.length) return;
    const retained = `${this.#events.slice(0, position).map((event) => JSON.stringify(event)).join("\n")}${position > 0 ? "\n" : ""}`;
    const temporaryPath = `${this.path}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, "wx", 0o600);
    try {
      await file.writeFile(retained, "utf8");
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await rename(temporaryPath, this.path);
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
    this.#events.length = position;
    this.#hashes.length = position;
  }

  read(sequence: number): EventLogEntry | undefined {
    const event = this.#events[sequence];
    if (event === undefined) return undefined;
    return {
      sequence,
      previousHash: this.#hashes[sequence - 1] ?? EMPTY_EVENT_LOG_HASH,
      hash: this.#hashes[sequence]!,
      event: structuredClone(event),
    };
  }

  async #write(event: StoreEvent): Promise<void> {
    await mkdir(dirname(this.path), { recursive: true });
    const file = await open(this.path, "a", 0o600);
    try {
      await file.writeFile(`${JSON.stringify(event)}\n`, "utf8");
      await file.sync();
    } finally {
      await file.close();
    }
  }

  get #commitPath(): string {
    return `${this.path}.commit.json`;
  }

  async #persistCommitState(position: number): Promise<void> {
    await mkdir(dirname(this.path), { recursive: true });
    const temporaryPath = `${this.#commitPath}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, "wx", 0o600);
    try {
      const hash = this.#hashes[position - 1] ?? EMPTY_EVENT_LOG_HASH;
      await file.writeFile(`${JSON.stringify({ position, hash })}\n`, "utf8");
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await rename(temporaryPath, this.#commitPath);
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
  }
}
