import { LuceneFileInput, verifyLuceneFooter } from "./lucene-binary.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";

const FOOTER_LENGTH = 16;
const MAX_LIVE_DOCS_FILE_BYTES = 512 * 1024 * 1024;

function parseGeneration(fileName: string, segmentName: string): string {
  const prefix = `${segmentName}_`;
  if (!fileName.startsWith(prefix) || !fileName.endsWith(".liv")) {
    throw new Error(`Lucene live-docs file [${fileName}] has an invalid segment name`);
  }
  const generation = fileName.slice(prefix.length, -".liv".length);
  if (!/^[0-9a-z]+$/.test(generation)) throw new Error(`Lucene live-docs file [${fileName}] has an invalid generation`);
  let value = 0n;
  for (const character of generation) {
    value = value * 36n + BigInt(Number.parseInt(character, 36));
    if (value > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error(`Lucene live-docs file [${fileName}] generation is too large`);
  }
  if (value.toString(36) !== generation) throw new Error(`Lucene live-docs file [${fileName}] has a non-canonical generation`);
  return generation;
}

export class LuceneLiveDocs {
  readonly maxDoc: number;
  readonly liveCount: number;
  readonly #words: Buffer | undefined;

  private constructor(maxDoc: number, liveCount: number, words?: Buffer) {
    this.maxDoc = maxDoc;
    this.liveCount = liveCount;
    this.#words = words;
  }

  static allLive(maxDoc: number): LuceneLiveDocs {
    return new LuceneLiveDocs(maxDoc, maxDoc);
  }

  static fromWords(maxDoc: number, words: Buffer): LuceneLiveDocs {
    const expectedLength = Math.ceil(maxDoc / 64) * 8;
    if (words.length !== expectedLength) throw new Error("Lucene live-docs bitset has an invalid length");
    if (maxDoc % 64 !== 0 && words.length > 0) {
      const lastWord = words.readBigUInt64BE(words.length - 8);
      const validBits = (1n << BigInt(maxDoc % 64)) - 1n;
      if ((lastWord & ~validBits) !== 0n) throw new Error("Lucene live-docs bitset sets ghost documents past maxDoc");
    }
    let liveCount = 0;
    for (let docId = 0; docId < maxDoc; docId += 1) {
      const word = words.readBigUInt64BE(Math.floor(docId / 64) * 8);
      if ((word & (1n << BigInt(docId & 63))) !== 0n) liveCount += 1;
    }
    return new LuceneLiveDocs(maxDoc, liveCount, words);
  }

  isLive(docId: number): boolean {
    if (!Number.isSafeInteger(docId) || docId < 0 || docId >= this.maxDoc) {
      throw new RangeError(`Lucene document [${docId}] is outside the live-docs bitset`);
    }
    if (!this.#words) return true;
    const word = this.#words.readBigUInt64BE(Math.floor(docId / 64) * 8);
    return (word & (1n << BigInt(docId & 63))) !== 0n;
  }
}

export async function readLuceneLiveDocs(
  directory: { openFile(name: string): Promise<LuceneFileSource> },
  segment: LuceneSegmentInfo,
): Promise<LuceneLiveDocs> {
  const liveFiles = [...segment.files].filter((name) => name.startsWith(`${segment.name}_`) && name.endsWith(".liv"));
  if (liveFiles.length === 0) return LuceneLiveDocs.allLive(segment.maxDoc);
  if (liveFiles.length !== 1) throw new Error(`Lucene segment [${segment.name}] contains multiple live-docs files`);

  const fileName = liveFiles[0]!;
  const generation = parseGeneration(fileName, segment.name);
  const file = await directory.openFile(fileName);
  if (file.length > MAX_LIVE_DOCS_FILE_BYTES || file.length < FOOTER_LENGTH) {
    throw new Error(`Lucene live-docs file [${fileName}] has an unsupported size [${file.length}]`);
  }
  const bytes = await file.readAll(MAX_LIVE_DOCS_FILE_BYTES);
  verifyLuceneFooter(fileName, bytes);

  const input = new LuceneFileInput(fileName, bytes, 0, bytes.length - FOOTER_LENGTH);
  const header = input.readIndexHeader();
  if (header.codec !== "Lucene90LiveDocs" || header.version !== 0 || header.suffix !== generation
    || !header.id.equals(segment.id)) {
    throw new Error(`Lucene live-docs file [${fileName}] has an unsupported header [${header.codec}]`);
  }
  const wordsLength = Math.ceil(segment.maxDoc / 64) * 8;
  if (input.remaining !== wordsLength) throw new Error(`Lucene live-docs file [${fileName}] has an invalid bitset length`);
  const words = Buffer.from(input.readBytes(wordsLength));
  const liveDocs = LuceneLiveDocs.fromWords(segment.maxDoc, words);
  if (liveDocs.liveCount >= segment.maxDoc) throw new Error(`Lucene live-docs file [${fileName}] does not contain a deletion`);
  return liveDocs;
}
