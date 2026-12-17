import { open, stat } from "node:fs/promises";
import { AsyncMutex } from "./mutex.js";
import type {
  CcrRestoreFileChunk,
  CcrRestoreFileMetadata,
  CcrRestoreSessionMetadata,
  CcrShardId,
} from "./ccr-restore-transport.js";
import type { RemoteTransportNode } from "./transport-cluster-state.js";

const DEFAULT_ACTIVITY_TIMEOUT_MS = 60_000;
const MAX_CHUNK_BYTES = 64 * 1024 * 1024;

export interface CcrRestoreSourceFile extends CcrRestoreFileMetadata {
  path?: string;
  content?: Buffer;
}

export interface CcrRestoreSourceCommit {
  indexUuid: string;
  shardId: number;
  files: CcrRestoreSourceFile[];
  commitUserData: Record<string, string>;
  numDocs: number;
  mappingVersion: number;
}

interface SourceFile extends CcrRestoreSourceFile {
  mutex: AsyncMutex;
  offset: number;
}

interface SourceSession {
  sessionUuid: string;
  indexName: string;
  indexUuid: string;
  shardId: number;
  node: RemoteTransportNode;
  files: Map<string, SourceFile>;
  commitUserData: Record<string, string>;
  numDocs: number;
  mappingVersion: number;
  expiryTimer?: ReturnType<typeof setTimeout>;
}

function assertText(value: string, label: string): void {
  if (value.length === 0) throw new TypeError(`CCR restore [${label}] must not be empty`);
}

function assertShardId(shard: CcrShardId): void {
  assertText(shard.indexName, "index name");
  assertText(shard.indexUuid, "index UUID");
  if (!Number.isSafeInteger(shard.shardId) || shard.shardId < 0) {
    throw new RangeError("CCR restore [shard ID] must be a non-negative safe integer");
  }
}

function assertSafeFileName(name: string): void {
  if (!name || name === "." || name === ".." || name.includes("/") || name.includes("\\") || name.includes("\0")) {
    throw new Error(`CCR restore contains an unsafe file name [${name}]`);
  }
}

function cloneFileMetadata(file: CcrRestoreSourceFile): CcrRestoreFileMetadata {
  return {
    name: file.name,
    length: file.length,
    checksum: file.checksum,
    writtenBy: file.writtenBy,
    hash: Buffer.from(file.hash),
    writerUuid: Buffer.from(file.writerUuid),
  };
}

export class CcrRestoreSourceService {
  readonly #activityTimeoutMs: number;
  readonly #sessions = new Map<string, SourceSession>();
  #closed = false;

  constructor(activityTimeoutMs = DEFAULT_ACTIVITY_TIMEOUT_MS) {
    if (!Number.isSafeInteger(activityTimeoutMs) || activityTimeoutMs <= 0) {
      throw new RangeError("CCR restore activity timeout must be a positive integer");
    }
    this.#activityTimeoutMs = activityTimeoutMs;
  }

  async openSession(
    sessionUuid: string,
    shard: CcrShardId,
    commit: CcrRestoreSourceCommit,
    node: RemoteTransportNode,
    mappingVersion = commit.mappingVersion,
  ): Promise<CcrRestoreSessionMetadata> {
    this.#assertOpen();
    assertText(sessionUuid, "session UUID");
    assertShardId(shard);
    if (commit.indexUuid !== shard.indexUuid || commit.shardId !== shard.shardId) {
      throw new Error("CCR restore session shard does not match its committed files");
    }
    if (!Number.isSafeInteger(mappingVersion) || mappingVersion < 0) {
      throw new RangeError("CCR restore mapping version must be a non-negative safe integer");
    }

    const existing = this.#sessions.get(sessionUuid);
    if (existing) {
      if (existing.indexName !== shard.indexName || existing.indexUuid !== shard.indexUuid || existing.shardId !== shard.shardId) {
        throw new Error(`CCR restore session [${sessionUuid}] is already open for another shard`);
      }
      this.#touch(existing);
      return this.#metadata(existing);
    }

    const files = new Map<string, SourceFile>();
    for (const file of commit.files) {
      assertSafeFileName(file.name);
      if (files.has(file.name)) throw new Error(`CCR restore commit contains duplicate file [${file.name}]`);
      if (!Number.isSafeInteger(file.length) || file.length < 0) {
        throw new Error(`CCR restore file [${file.name}] has an invalid length`);
      }
      if (file.content !== undefined) {
        if (!Buffer.isBuffer(file.content) || file.content.length !== file.length) {
          throw new Error(`CCR restore file [${file.name}] does not match its committed length`);
        }
      } else if (file.path) {
        const fileStats = await stat(file.path);
        if (!fileStats.isFile() || fileStats.size !== file.length) {
          throw new Error(`CCR restore file [${file.name}] does not match its committed length`);
        }
      } else {
        throw new Error(`CCR restore file [${file.name}] has no readable content`);
      }
      files.set(file.name, {
        ...file,
        ...(file.content ? { content: Buffer.from(file.content) } : {}),
        mutex: new AsyncMutex(),
        offset: 0,
      });
    }
    if (files.size === 0) throw new Error("CCR restore commit does not contain files");

    const session: SourceSession = {
      sessionUuid,
      indexName: shard.indexName,
      indexUuid: shard.indexUuid,
      shardId: shard.shardId,
      node: { ...node, addressIpBytes: Buffer.from(node.addressIpBytes), roles: structuredClone(node.roles), attributes: { ...node.attributes } },
      files,
      commitUserData: { ...commit.commitUserData },
      numDocs: commit.numDocs,
      mappingVersion,
    };
    this.#sessions.set(sessionUuid, session);
    this.#touch(session);
    return this.#metadata(session);
  }

  async readFileChunk(
    sessionUuid: string,
    fileName: string,
    size: number,
    shard: CcrShardId,
  ): Promise<CcrRestoreFileChunk> {
    const session = this.#getSession(sessionUuid, shard);
    if (!Number.isSafeInteger(size) || size < 1 || size > MAX_CHUNK_BYTES) {
      throw new RangeError(`CCR restore [chunk size] must be between [1] and [${MAX_CHUNK_BYTES}] bytes`);
    }
    const file = session.files.get(fileName);
    if (!file) throw new Error(`CCR restore session does not contain file [${fileName}]`);

    return file.mutex.runExclusive(async () => {
      if (this.#sessions.get(sessionUuid) !== session) throw new Error(`CCR restore session [${sessionUuid}] is closed`);
      this.#touch(session);
      const offset = file.offset;
      if (offset >= file.length) return { offset, bytes: Buffer.alloc(0) };
      const bytesToRead = Math.min(size, file.length - offset);
      let chunk: Buffer;
      if (file.content) {
        chunk = Buffer.from(file.content.subarray(offset, offset + bytesToRead));
      } else {
        if (!file.path) throw new Error(`CCR restore file [${fileName}] has no readable path`);
        const bytes = Buffer.allocUnsafe(bytesToRead);
        const handle = await open(file.path, "r");
        let bytesRead = 0;
        try {
          while (bytesRead < bytes.length) {
            const result = await handle.read(bytes, bytesRead, bytes.length - bytesRead, offset + bytesRead);
            if (result.bytesRead === 0) break;
            bytesRead += result.bytesRead;
          }
        } finally {
          await handle.close();
        }
        chunk = Buffer.from(bytes.subarray(0, bytesRead));
      }
      file.offset += chunk.length;
      return { offset, bytes: chunk };
    });
  }

  closeSession(sessionUuid: string, shard: CcrShardId): void {
    const session = this.#getSession(sessionUuid, shard);
    clearTimeout(session.expiryTimer);
    this.#sessions.delete(sessionUuid);
  }

  close(): void {
    this.#closed = true;
    for (const session of this.#sessions.values()) clearTimeout(session.expiryTimer);
    this.#sessions.clear();
  }

  #getSession(sessionUuid: string, shard: CcrShardId): SourceSession {
    this.#assertOpen();
    assertText(sessionUuid, "session UUID");
    assertShardId(shard);
    const session = this.#sessions.get(sessionUuid);
    if (!session) throw new Error(`CCR restore session [${sessionUuid}] not found`);
    if (session.indexName !== shard.indexName || session.indexUuid !== shard.indexUuid || session.shardId !== shard.shardId) {
      throw new Error(`CCR restore session [${sessionUuid}] does not match the requested shard`);
    }
    return session;
  }

  #metadata(session: SourceSession): CcrRestoreSessionMetadata {
    return {
      sessionUuid: session.sessionUuid,
      node: {
        ...session.node,
        addressIpBytes: Buffer.from(session.node.addressIpBytes),
        roles: structuredClone(session.node.roles),
        attributes: { ...session.node.attributes },
      },
      files: [...session.files.values()].map(cloneFileMetadata),
      commitUserData: { ...session.commitUserData },
      numDocs: session.numDocs,
      mappingVersion: session.mappingVersion,
    };
  }

  #touch(session: SourceSession): void {
    clearTimeout(session.expiryTimer);
    session.expiryTimer = setTimeout(() => {
      if (this.#sessions.get(session.sessionUuid) === session) this.#sessions.delete(session.sessionUuid);
    }, this.#activityTimeoutMs);
    session.expiryTimer.unref();
  }

  #assertOpen(): void {
    if (this.#closed) throw new Error("CCR restore source service is closed");
  }
}
