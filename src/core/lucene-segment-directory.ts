import { open as openFileHandle } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import type { CcrRestoredFileMetadata, CcrRestoredShardCommit } from "./ccr-restore-store.js";
import { LuceneFileInput, verifyLuceneFooter, verifyLuceneFooterTrailer } from "./lucene-binary.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";

const MAX_METADATA_FILE_BYTES = 64 * 1024 * 1024;
const MAX_COMPOUND_ENTRIES = 1_000_000;
const LUCENE_FOOTER_LENGTH = 16;

export interface LuceneFileSource {
  readonly name: string;
  readonly length: number;
  read(offset: number, length: number): Promise<Buffer>;
  readAll(maximumLength?: number): Promise<Buffer>;
}

class DiskLuceneFileSource implements LuceneFileSource {
  readonly name: string;
  readonly length: number;
  readonly #handle: FileHandle;
  #closed = false;

  private constructor(name: string, length: number, handle: FileHandle) {
    this.name = name;
    this.length = length;
    this.#handle = handle;
  }

  static async open(file: CcrRestoredFileMetadata): Promise<DiskLuceneFileSource> {
    const handle = await openFileHandle(file.path, "r");
    try {
      const metadata = await handle.stat();
      if (!metadata.isFile() || metadata.size !== file.length) {
        throw new Error(`Restored Lucene file [${file.name}] has an unexpected size`);
      }
      return new DiskLuceneFileSource(file.name, metadata.size, handle);
    } catch (error) {
      await handle.close().catch(() => undefined);
      throw error;
    }
  }

  async read(offset: number, length: number): Promise<Buffer> {
    if (this.#closed) throw new Error(`Lucene file [${this.name}] is closed`);
    if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
      || offset < 0 || length < 0 || offset + length > this.length) {
      throw new RangeError(`Lucene file [${this.name}] read is outside its bounds`);
    }
    const result = Buffer.allocUnsafe(length);
    let read = 0;
    while (read < length) {
      const chunk = await this.#handle.read(result, read, length - read, offset + read);
      if (chunk.bytesRead <= 0) throw new Error(`Lucene file [${this.name}] ended before offset [${offset + length}]`);
      read += chunk.bytesRead;
    }
    return result;
  }

  async readAll(maximumLength = MAX_METADATA_FILE_BYTES): Promise<Buffer> {
    if (this.length > maximumLength) {
      throw new RangeError(`Lucene file [${this.name}] exceeds the in-memory limit [${maximumLength}]`);
    }
    return this.read(0, this.length);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#handle.close();
  }
}

class LuceneFileSlice implements LuceneFileSource {
  readonly name: string;
  readonly length: number;
  readonly #parent: LuceneFileSource;
  readonly #start: number;

  constructor(name: string, parent: LuceneFileSource, start: number, length: number) {
    this.name = name;
    this.length = length;
    this.#parent = parent;
    this.#start = start;
  }

  read(offset: number, length: number): Promise<Buffer> {
    if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
      || offset < 0 || length < 0 || offset + length > this.length) {
      throw new RangeError(`Lucene file [${this.name}] read is outside its bounds`);
    }
    return this.#parent.read(this.#start + offset, length);
  }

  async readAll(maximumLength = MAX_METADATA_FILE_BYTES): Promise<Buffer> {
    if (this.length > maximumLength) {
      throw new RangeError(`Lucene file [${this.name}] exceeds the in-memory limit [${maximumLength}]`);
    }
    return this.read(0, this.length);
  }
}

interface CompoundFileEntry {
  name: string;
  offset: number;
  length: number;
}

function safeNumber(value: bigint, label: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result < 0) throw new Error(`Lucene compound [${label}] exceeds the safe integer range`);
  return result;
}

function readCompoundEntries(fileName: string, bytes: Buffer, segment: LuceneSegmentInfo): CompoundFileEntry[] {
  verifyLuceneFooter(fileName, bytes);
  const input = new LuceneFileInput(fileName, bytes, 0, bytes.length - LUCENE_FOOTER_LENGTH);
  const header = input.readIndexHeader();
  if (header.codec !== "Lucene90CompoundEntries" || header.version !== 0 || header.suffix !== ""
    || !header.id.equals(segment.id)) {
    throw new Error(`Lucene compound entries [${fileName}] have an invalid header`);
  }
  const count = input.readVInt();
  if (count > MAX_COMPOUND_ENTRIES) throw new Error(`Lucene compound file [${fileName}] has too many entries [${count}]`);
  const entries: CompoundFileEntry[] = [];
  const names = new Set<string>();
  for (let index = 0; index < count; index += 1) {
    const name = input.readString();
    const offset = safeNumber(input.readInt64(), "entry offset");
    const length = safeNumber(input.readInt64(), "entry length");
    if (!name.startsWith(`${segment.name}.`) && !name.startsWith(`${segment.name}_`)) {
      throw new Error(`Lucene compound file [${fileName}] references foreign file [${name}]`);
    }
    if (names.has(name) || length < LUCENE_FOOTER_LENGTH) {
      throw new Error(`Lucene compound file [${fileName}] contains invalid entry [${name}]`);
    }
    names.add(name);
    entries.push({ name, offset, length });
  }
  if (input.remaining !== 0) throw new Error(`Lucene compound entries [${fileName}] contain trailing data`);
  return entries;
}

export class LuceneSegmentDirectory {
  readonly #segment: LuceneSegmentInfo;
  readonly #restoredFiles: Map<string, CcrRestoredFileMetadata>;
  readonly #compoundFiles = new Map<string, LuceneFileSource>();
  readonly #opened = new Map<string, DiskLuceneFileSource>();
  readonly #compoundData: DiskLuceneFileSource | undefined;
  #closed = false;

  private constructor(
    segment: LuceneSegmentInfo,
    restoredFiles: Map<string, CcrRestoredFileMetadata>,
    compoundData?: DiskLuceneFileSource,
  ) {
    this.#segment = segment;
    this.#restoredFiles = restoredFiles;
    this.#compoundData = compoundData;
  }

  static async open(commit: CcrRestoredShardCommit, segment: LuceneSegmentInfo): Promise<LuceneSegmentDirectory> {
    const restoredFiles = new Map(commit.files.map((file) => [file.name, file]));
    if (!segment.compound) return new LuceneSegmentDirectory(segment, restoredFiles);

    const dataName = `${segment.name}.cfs`;
    const entriesName = `${segment.name}.cfe`;
    const dataMetadata = restoredFiles.get(dataName);
    const entriesMetadata = restoredFiles.get(entriesName);
    if (!segment.files.has(dataName) || !segment.files.has(entriesName) || !dataMetadata || !entriesMetadata) {
      throw new Error(`Lucene compound segment [${segment.name}] is missing its [.cfs] or [.cfe] file`);
    }

    const compoundData = await DiskLuceneFileSource.open(dataMetadata);
    let entriesSource: DiskLuceneFileSource | undefined;
    try {
      const headerBytes = await compoundData.read(0, Math.min(512, compoundData.length));
      const header = new LuceneFileInput(dataName, headerBytes).readIndexHeader();
      if (header.codec !== "Lucene90CompoundData" || header.version !== 0 || header.suffix !== ""
        || !header.id.equals(segment.id)) {
        throw new Error(`Lucene compound data [${dataName}] has an invalid header`);
      }
      if (compoundData.length < headerBytes.length + LUCENE_FOOTER_LENGTH) {
        throw new Error(`Lucene compound data [${dataName}] is truncated`);
      }
      verifyLuceneFooterTrailer(dataName, await compoundData.read(compoundData.length - LUCENE_FOOTER_LENGTH, LUCENE_FOOTER_LENGTH));

      entriesSource = await DiskLuceneFileSource.open(entriesMetadata);
      const entries = readCompoundEntries(entriesName, await entriesSource.readAll(), segment);
      const footerStart = compoundData.length - LUCENE_FOOTER_LENGTH;
      const names = new Set<string>();
      const ranges: Array<{ start: number; end: number; name: string }> = [];
      for (const entry of entries) {
        if (entry.offset < header.position || entry.length > footerStart - entry.offset) {
          throw new Error(`Lucene compound entry [${entry.name}] is outside [${dataName}]`);
        }
        names.add(entry.name);
        ranges.push({ start: entry.offset, end: entry.offset + entry.length, name: entry.name });
      }
      ranges.sort((left, right) => left.start - right.start);
      for (let index = 1; index < ranges.length; index += 1) {
        if (ranges[index]!.start < ranges[index - 1]!.end) {
          throw new Error(`Lucene compound entries [${ranges[index - 1]!.name}] and [${ranges[index]!.name}] overlap`);
        }
      }
      const directory = new LuceneSegmentDirectory(segment, restoredFiles, compoundData);
      for (const entry of entries) directory.#compoundFiles.set(entry.name, new LuceneFileSlice(entry.name, compoundData, entry.offset, entry.length));
      return directory;
    } catch (error) {
      await compoundData.close().catch(() => undefined);
      throw error;
    } finally {
      await entriesSource?.close().catch(() => undefined);
    }
  }

  async openFile(name: string): Promise<LuceneFileSource> {
    if (this.#closed) throw new Error(`Lucene segment directory [${this.#segment.name}] is closed`);
    if (this.#compoundFiles.has(name)) return this.#compoundFiles.get(name)!;
    if (!this.#segment.files.has(name)) throw new Error(`Lucene segment [${this.#segment.name}] does not reference file [${name}]`);
    const restored = this.#restoredFiles.get(name);
    if (!restored) throw new Error(`Lucene segment [${this.#segment.name}] is missing restored file [${name}]`);
    let source = this.#opened.get(name);
    if (!source) {
      source = await DiskLuceneFileSource.open(restored);
      this.#opened.set(name, source);
    }
    return source;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const opened = [...this.#opened.values()];
    if (this.#compoundData) opened.push(this.#compoundData);
    const results = await Promise.allSettled(opened.map((file) => file.close()));
    const failure = results.find((result): result is PromiseRejectedResult => result.status === "rejected");
    if (failure) throw failure.reason;
  }
}
