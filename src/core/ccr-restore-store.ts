import { randomUUID } from "node:crypto";
import { open, mkdir, readFile, readdir, rename, rm } from "node:fs/promises";
import { join } from "node:path";
import { AsyncMutex } from "./mutex.js";
import type {
  CcrRestoreFileChunk,
  CcrRestoreFileMetadata,
  CcrRestoreSessionMetadata,
  CcrShardId,
} from "./ccr-restore-transport.js";

const LUCENE_FOOTER_LENGTH = 16;
const LUCENE_FOOTER_MAGIC = (~0x3fd76c17) >>> 0;
const CCR_RESTORE_CHUNK_BYTES = 1024 * 1024;

export type CcrRestoreChunkReader = (
  fileName: string,
  size?: number,
) => Promise<CcrRestoreFileChunk>;

export type CcrRestorePublishGuard = (commit: CcrRestoredShardCommit, publish: () => Promise<void>) => Promise<void>;

export interface CcrRestoredFileMetadata extends CcrRestoreFileMetadata {
  path: string;
}

export interface CcrRestoredShardCommit {
  generationId: string;
  generationPath: string;
  indexUuid: string;
  shardId: number;
  leaderShard: CcrShardId;
  sessionUuid: string;
  files: CcrRestoredFileMetadata[];
  commitUserData: Record<string, string>;
  numDocs: number;
  mappingVersion: number;
  createdAt: string;
}

interface StoredFileMetadata {
  name: string;
  length: number;
  checksum: string;
  writtenBy: string;
  hashBase64: string;
  writerUuidBase64: string;
}

interface CcrRestoreManifest {
  schemaVersion: 1;
  generationId: string;
  indexUuid: string;
  shardId: number;
  leaderShard: CcrShardId;
  sessionUuid: string;
  files: StoredFileMetadata[];
  commitUserData: Record<string, string>;
  numDocs: number;
  mappingVersion: number;
  createdAt: string;
}

interface CcrRestorePointer {
  schemaVersion: 1;
  indexUuid: string;
  shardId: number;
  generationId: string;
}

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let value = 0; value < table.length; value += 1) {
    let remainder = value;
    for (let bit = 0; bit < 8; bit += 1) {
      remainder = (remainder & 1) === 1 ? (remainder >>> 1) ^ 0xedb88320 : remainder >>> 1;
    }
    table[value] = remainder >>> 0;
  }
  return table;
})();

function updateCrc32(checksum: number, bytes: Buffer): number {
  let value = checksum;
  for (const byte of bytes) value = CRC32_TABLE[(value ^ byte) & 0xff]! ^ (value >>> 8);
  return value >>> 0;
}

function parseBase36Checksum(checksum: string, fileName: string): bigint {
  if (!/^[0-9a-z]+$/.test(checksum)) {
    throw new Error(`CCR restore file [${fileName}] has an invalid Lucene checksum [${checksum}]`);
  }
  let value = 0n;
  for (const character of checksum) {
    const code = character.charCodeAt(0);
    const digit = code >= 97 ? code - 87 : code - 48;
    value = value * 36n + BigInt(digit);
  }
  if (value > 0xffff_ffffn) {
    throw new Error(`CCR restore file [${fileName}] checksum is outside the CRC32 range`);
  }
  return value;
}

function assertSafeFileName(name: string): void {
  if (!name || name === "." || name === ".." || name === "manifest.json"
    || name.includes("/") || name.includes("\\") || name.includes("\0")) {
    throw new Error(`CCR restore contains an unsafe file name [${name}]`);
  }
}

function assertShard(shard: CcrShardId): void {
  if (!shard.indexName || !shard.indexUuid
    || !Number.isSafeInteger(shard.shardId) || shard.shardId < 0) {
    throw new Error("CCR restore contains invalid leader shard metadata");
  }
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function writeFully(file: Awaited<ReturnType<typeof open>>, bytes: Buffer, position: number): Promise<void> {
  let written = 0;
  while (written < bytes.length) {
    const result = await file.write(bytes, written, bytes.length - written, position + written);
    if (result.bytesWritten <= 0) throw new Error("CCR restore could not write file data");
    written += result.bytesWritten;
  }
}

function appendTail(previous: Buffer, bytes: Buffer, maximumLength: number): Buffer {
  const combined = Buffer.concat([previous, bytes]);
  return Buffer.from(combined.subarray(Math.max(0, combined.length - maximumLength)));
}

function materializeCommit(manifest: CcrRestoreManifest, generationPath: string): CcrRestoredShardCommit {
  return {
    generationId: manifest.generationId,
    generationPath,
    indexUuid: manifest.indexUuid,
    shardId: manifest.shardId,
    leaderShard: structuredClone(manifest.leaderShard),
    sessionUuid: manifest.sessionUuid,
    files: manifest.files.map((file) => ({
      name: file.name,
      length: file.length,
      checksum: file.checksum,
      writtenBy: file.writtenBy,
      hash: Buffer.from(file.hashBase64, "base64"),
      writerUuid: Buffer.from(file.writerUuidBase64, "base64"),
      path: join(generationPath, file.name),
    })),
    commitUserData: { ...manifest.commitUserData },
    numDocs: manifest.numDocs,
    mappingVersion: manifest.mappingVersion,
    createdAt: manifest.createdAt,
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseManifest(value: unknown, pointer: CcrRestorePointer): CcrRestoreManifest {
  if (!isRecord(value)
    || value.schemaVersion !== 1
    || value.generationId !== pointer.generationId
    || value.indexUuid !== pointer.indexUuid
    || value.shardId !== pointer.shardId
    || typeof value.sessionUuid !== "string"
    || !isRecord(value.leaderShard)
    || !Array.isArray(value.files)
    || !isRecord(value.commitUserData)
    || !Number.isSafeInteger(value.numDocs)
    || !Number.isSafeInteger(value.mappingVersion)
    || typeof value.createdAt !== "string") {
    throw new Error("CCR restore manifest is invalid");
  }
  const leaderShard = value.leaderShard;
  if (typeof leaderShard.indexName !== "string" || typeof leaderShard.indexUuid !== "string"
    || !Number.isSafeInteger(leaderShard.shardId)) {
    throw new Error("CCR restore manifest has invalid leader shard metadata");
  }
  const files: StoredFileMetadata[] = value.files.map((rawFile) => {
    if (!isRecord(rawFile)
      || typeof rawFile.name !== "string"
      || !Number.isSafeInteger(rawFile.length)
      || typeof rawFile.checksum !== "string"
      || typeof rawFile.writtenBy !== "string"
      || typeof rawFile.hashBase64 !== "string"
      || typeof rawFile.writerUuidBase64 !== "string") {
      throw new Error("CCR restore manifest contains invalid file metadata");
    }
    assertSafeFileName(rawFile.name);
    return rawFile as unknown as StoredFileMetadata;
  });
  const commitUserData: Record<string, string> = {};
  for (const [key, rawValue] of Object.entries(value.commitUserData)) {
    if (typeof rawValue !== "string") throw new Error("CCR restore manifest contains invalid commit user data");
    commitUserData[key] = rawValue;
  }
  return {
    schemaVersion: 1,
    generationId: pointer.generationId,
    indexUuid: pointer.indexUuid,
    shardId: pointer.shardId,
    leaderShard: leaderShard as unknown as CcrShardId,
    sessionUuid: value.sessionUuid,
    files,
    commitUserData,
    numDocs: value.numDocs as number,
    mappingVersion: value.mappingVersion as number,
    createdAt: value.createdAt,
  };
}

export class CcrRestoreFileStore {
  readonly root: string;
  readonly #shardMutexes = new Map<string, AsyncMutex>();

  constructor(root: string) {
    this.root = root;
  }

  async restore(
    indexUuid: string,
    shardId: number,
    leaderShard: CcrShardId,
    session: CcrRestoreSessionMetadata,
    readFileChunk: CcrRestoreChunkReader,
    publishGuard: CcrRestorePublishGuard = async (_commit, publish) => publish(),
  ): Promise<CcrRestoredShardCommit> {
    if (!indexUuid || !Number.isSafeInteger(shardId) || shardId < 0) {
      throw new Error("CCR restore contains invalid follower shard metadata");
    }
    assertShard(leaderShard);
    if (leaderShard.shardId !== shardId) throw new Error("CCR restore leader and follower shard IDs must match");
    if (!session.sessionUuid || !Number.isSafeInteger(session.numDocs) || session.numDocs < 0
      || !Number.isSafeInteger(session.mappingVersion) || session.mappingVersion < 0) {
      throw new Error("CCR restore contains invalid session metadata");
    }
    if (session.files.length === 0) throw new Error("CCR restore session does not contain committed files");

    const mutex = this.#mutexFor(indexUuid, shardId);
    return mutex.runExclusive(async () => {
      const indexPath = join(this.root, Buffer.from(indexUuid).toString("hex"));
      const shardPath = join(indexPath, String(shardId), "ccr-restore");
      const generationsPath = join(shardPath, "generations");
      const generationId = randomUUID();
      const stagingPath = join(generationsPath, `.restore-${generationId}.tmp`);
      const generationPath = join(generationsPath, generationId);
      const createdAt = new Date().toISOString();
      let pointerPublished = false;

      await mkdir(generationsPath, { recursive: true });
      await mkdir(stagingPath);
      try {
        const names = new Set<string>();
        const files: StoredFileMetadata[] = [];
        for (const metadata of session.files) {
          assertSafeFileName(metadata.name);
          if (names.has(metadata.name)) throw new Error(`CCR restore contains duplicate file [${metadata.name}]`);
          names.add(metadata.name);
          files.push(await this.#writeFile(stagingPath, metadata, readFileChunk));
        }

        const manifest: CcrRestoreManifest = {
          schemaVersion: 1,
          generationId,
          indexUuid,
          shardId,
          leaderShard: structuredClone(leaderShard),
          sessionUuid: session.sessionUuid,
          files,
          commitUserData: { ...session.commitUserData },
          numDocs: session.numDocs,
          mappingVersion: session.mappingVersion,
          createdAt,
        };
        const manifestFile = await open(join(stagingPath, "manifest.json"), "wx");
        try {
          await manifestFile.writeFile(`${JSON.stringify(manifest)}\n`, "utf8");
          await manifestFile.sync();
        } finally {
          await manifestFile.close();
        }
        await syncDirectory(stagingPath);

        const pointer: CcrRestorePointer = { schemaVersion: 1, indexUuid, shardId, generationId };
        const candidateCommit = materializeCommit(manifest, stagingPath);
        await publishGuard(candidateCommit, async () => {
          await rename(stagingPath, generationPath);
          await syncDirectory(generationsPath);
          await this.#replacePointer(shardPath, pointer, () => {
            pointerPublished = true;
          });
        });

        await this.#removeStaleStagingDirectories(generationsPath).catch(() => undefined);
        return materializeCommit(manifest, generationPath);
      } catch (error) {
        await rm(stagingPath, { recursive: true, force: true }).catch(() => undefined);
        if (!pointerPublished) await rm(generationPath, { recursive: true, force: true }).catch(() => undefined);
        throw error;
      }
    });
  }

  async getCurrent(indexUuid: string, shardId: number): Promise<CcrRestoredShardCommit | undefined> {
    const mutex = this.#mutexFor(indexUuid, shardId);
    return mutex.runExclusive(async () => {
      const shardPath = this.#shardPath(indexUuid, shardId);
      let pointerContents: string;
      try {
        pointerContents = await readFile(join(shardPath, "current.json"), "utf8");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
        throw error;
      }
      const rawPointer: unknown = JSON.parse(pointerContents);
      if (!isRecord(rawPointer)
        || rawPointer.schemaVersion !== 1
        || rawPointer.indexUuid !== indexUuid
        || rawPointer.shardId !== shardId
        || typeof rawPointer.generationId !== "string"
        || !/^[0-9a-f-]{36}$/.test(rawPointer.generationId)) {
        throw new Error("CCR restore current pointer is invalid");
      }
      const pointer = rawPointer as unknown as CcrRestorePointer;
      const generationPath = join(shardPath, "generations", pointer.generationId);
      const manifestContents = await readFile(join(generationPath, "manifest.json"), "utf8");
      return materializeCommit(parseManifest(JSON.parse(manifestContents) as unknown, pointer), generationPath);
    });
  }

  #shardPath(indexUuid: string, shardId: number): string {
    return join(this.root, Buffer.from(indexUuid).toString("hex"), String(shardId), "ccr-restore");
  }

  #mutexFor(indexUuid: string, shardId: number): AsyncMutex {
    const key = `${indexUuid}\0${shardId}`;
    let mutex = this.#shardMutexes.get(key);
    if (!mutex) {
      mutex = new AsyncMutex();
      this.#shardMutexes.set(key, mutex);
    }
    return mutex;
  }

  async #writeFile(
    stagingPath: string,
    metadata: CcrRestoreFileMetadata,
    readFileChunk: CcrRestoreChunkReader,
  ): Promise<StoredFileMetadata> {
    if (!Number.isSafeInteger(metadata.length) || metadata.length < LUCENE_FOOTER_LENGTH) {
      throw new Error(`CCR restore file [${metadata.name}] has an invalid length [${metadata.length}]`);
    }
    const expectedChecksum = parseBase36Checksum(metadata.checksum, metadata.name);
    const outputPath = join(stagingPath, metadata.name);
    const output = await open(outputPath, "wx");
    let offset = 0;
    let checksumState = 0xffff_ffff;
    let checksumTail = Buffer.alloc(0);
    let footerTail: Buffer = Buffer.alloc(0);
    try {
      while (offset < metadata.length) {
        const chunk = await readFileChunk(metadata.name, CCR_RESTORE_CHUNK_BYTES);
        if (!Buffer.isBuffer(chunk.bytes) || chunk.offset !== offset || chunk.bytes.length === 0
          || chunk.bytes.length > CCR_RESTORE_CHUNK_BYTES || chunk.bytes.length > metadata.length - offset) {
          throw new Error(`CCR restore file [${metadata.name}] returned an invalid chunk at offset [${offset}]`);
        }
        if (metadata.hash.length === metadata.length
          && !metadata.hash.subarray(offset, offset + chunk.bytes.length).equals(chunk.bytes)) {
          throw new Error(`CCR restore file [${metadata.name}] does not match its full-file hash`);
        }

        await writeFully(output, chunk.bytes, offset);
        const checksumBytes = Buffer.concat([checksumTail, chunk.bytes]);
        const checksumLength = Math.max(0, checksumBytes.length - 8);
        if (checksumLength > 0) checksumState = updateCrc32(checksumState, checksumBytes.subarray(0, checksumLength));
        checksumTail = Buffer.from(checksumBytes.subarray(checksumLength));
        footerTail = appendTail(footerTail, chunk.bytes, LUCENE_FOOTER_LENGTH);
        offset += chunk.bytes.length;
      }
      if (offset !== metadata.length || checksumTail.length !== 8 || footerTail.length !== LUCENE_FOOTER_LENGTH) {
        throw new Error(`CCR restore file [${metadata.name}] ended before its Lucene footer`);
      }
      if (footerTail.readUInt32BE(0) !== LUCENE_FOOTER_MAGIC || footerTail.readUInt32BE(4) !== 0) {
        throw new Error(`CCR restore file [${metadata.name}] has an invalid Lucene footer`);
      }
      const actualChecksum = (checksumState ^ 0xffff_ffff) >>> 0;
      const footerChecksum = checksumTail.readBigUInt64BE(0);
      if (footerChecksum !== BigInt(actualChecksum) || BigInt(actualChecksum) !== expectedChecksum) {
        throw new Error(`CCR restore file [${metadata.name}] failed its Lucene CRC32 checksum`);
      }
      await output.sync();
    } finally {
      await output.close();
    }

    return {
      name: metadata.name,
      length: metadata.length,
      checksum: metadata.checksum,
      writtenBy: metadata.writtenBy,
      hashBase64: metadata.hash.toString("base64"),
      writerUuidBase64: metadata.writerUuid.toString("base64"),
    };
  }

  async #replacePointer(shardPath: string, pointer: CcrRestorePointer, onReplace: () => void): Promise<void> {
    const pointerPath = join(shardPath, "current.json");
    const temporaryPath = `${pointerPath}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, "wx");
    try {
      await file.writeFile(`${JSON.stringify(pointer)}\n`, "utf8");
      await file.sync();
    } catch (error) {
      await file.close().catch(() => undefined);
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
    await file.close();
    try {
      await rename(temporaryPath, pointerPath);
      onReplace();
      await syncDirectory(shardPath);
    } catch (error) {
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
  }

  async #removeStaleStagingDirectories(generationsPath: string): Promise<void> {
    for (const entry of await readdir(generationsPath, { withFileTypes: true })) {
      if (entry.isDirectory() && entry.name.startsWith(".restore-") && entry.name.endsWith(".tmp")) {
        await rm(join(generationsPath, entry.name), { recursive: true, force: true });
      }
    }
    await syncDirectory(generationsPath);
  }
}
