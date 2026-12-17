import { LuceneFileInput, verifyLuceneFooter, verifyLuceneFooterTrailer } from "./lucene-binary.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";

const FOOTER_LENGTH = 16;
const MAX_MONOTONIC_VALUES = 2_147_483_648;
const DIRECT_WRITER_BITS_PER_VALUE = new Set([1, 2, 4, 8, 12, 16, 20, 24, 28, 32, 40, 48, 56, 64]);

interface DirectMonotonicBlock {
  minimum: bigint;
  average: number;
  offset: number;
  bitsPerValue: number;
}

class DirectMonotonicValues {
  readonly #data: Buffer;
  readonly #valueCount: number;
  readonly #blockShift: number;
  readonly #blocks: DirectMonotonicBlock[];

  constructor(data: Buffer, valueCount: number, blockShift: number, blocks: DirectMonotonicBlock[]) {
    this.#data = data;
    this.#valueCount = valueCount;
    this.#blockShift = blockShift;
    this.#blocks = blocks;
  }

  get valueCount(): number {
    return this.#valueCount;
  }

  get(index: number): number {
    if (!Number.isSafeInteger(index) || index < 0 || index >= this.#valueCount) {
      throw new RangeError(`Lucene monotonic index [${index}] is out of range`);
    }
    const blockIndex = Math.floor(index / 2 ** this.#blockShift);
    const offsetInBlock = index % 2 ** this.#blockShift;
    const block = this.#blocks[blockIndex];
    if (!block) throw new Error(`Lucene monotonic index [${index}] has no metadata block`);
    const expected = BigInt(Math.trunc(Math.fround(block.average * offsetInBlock)));
    const delta = readPackedValue(this.#data, block.offset, block.bitsPerValue, offsetInBlock);
    const value = block.minimum + expected + delta;
    const result = Number(value);
    if (!Number.isSafeInteger(result) || result < 0) {
      throw new Error(`Lucene monotonic value [${value}] exceeds the safe integer range`);
    }
    return result;
  }
}

function readPackedValue(data: Buffer, baseOffset: number, bitsPerValue: number, index: number): bigint {
  if (bitsPerValue === 0) return 0n;
  const firstBit = index * bitsPerValue;
  let bitPosition = firstBit;
  let result = 0n;
  let resultShift = 0n;
  let bitsRemaining = bitsPerValue;
  while (bitsRemaining > 0) {
    const bytePosition = baseOffset + Math.floor(bitPosition / 8);
    if (bytePosition < 0 || bytePosition >= data.length) {
      throw new Error("Lucene direct-monotonic value exceeds its data range");
    }
    const shift = bitPosition % 8;
    const bits = Math.min(8 - shift, bitsRemaining);
    const mask = (1 << bits) - 1;
    const part = (data[bytePosition]! >>> shift) & mask;
    result |= BigInt(part) << resultShift;
    bitsRemaining -= bits;
    resultShift += BigInt(bits);
    bitPosition += bits;
  }
  return result;
}

function readDirectMonotonicMetadata(
  input: LuceneFileInput,
  fileName: string,
  valueCount: number,
  blockShift: number,
): DirectMonotonicBlock[] {
  if (!Number.isSafeInteger(valueCount) || valueCount < 1 || valueCount > MAX_MONOTONIC_VALUES
    || !Number.isSafeInteger(blockShift) || blockShift < 2 || blockShift > 22) {
    throw new Error(`Lucene stored-fields index [${fileName}] has invalid monotonic dimensions`);
  }
  const blockSize = 2 ** blockShift;
  const blockCount = Math.ceil(valueCount / blockSize);
  const blocks: DirectMonotonicBlock[] = [];
  let previousOffset = -1;
  for (let index = 0; index < blockCount; index += 1) {
    const minimum = input.readInt64();
    const averageBytes = input.readBytes(4);
    const average = averageBytes.readFloatLE(0);
    const rawOffset = input.readInt64();
    const bitsPerValue = input.readByte();
    const offset = Number(rawOffset);
    if (!Number.isFinite(average) || !Number.isSafeInteger(offset) || offset < 0 || offset < previousOffset
      || (bitsPerValue !== 0 && !DIRECT_WRITER_BITS_PER_VALUE.has(bitsPerValue))) {
      throw new Error(`Lucene stored-fields index [${fileName}] has invalid monotonic block metadata`);
    }
    previousOffset = offset;
    blocks.push({ minimum, average, offset, bitsPerValue });
  }
  return blocks;
}

function assertLuceneHeader(
  fileName: string,
  header: ReturnType<LuceneFileInput["readIndexHeader"]>,
  codec: string,
  minimumVersion: number,
  maximumVersion: number,
  segment: LuceneSegmentInfo,
): void {
  if ((codec !== "" && header.codec !== codec) || header.version < minimumVersion || header.version > maximumVersion
    || header.suffix !== "" || !header.id.equals(segment.id)) {
    throw new Error(`Lucene stored-fields file [${fileName}] has an unsupported header [${header.codec}]`);
  }
}

function requiredFile(segment: LuceneSegmentInfo, extension: string): string {
  const name = `${segment.name}.${extension}`;
  if (!segment.files.has(name)) throw new Error(`Lucene segment [${segment.name}] is missing its [.${extension}] stored-fields file`);
  return name;
}

function safeOffset(value: bigint, label: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result < 0) throw new Error(`Lucene stored-fields ${label} exceeds the safe integer range`);
  return result;
}

export interface LuceneStoredFieldsChunk {
  docBase: number;
  docCount: number;
  startPointer: number;
  endPointer: number;
}

export class LuceneStoredFieldsChunkIndex {
  readonly codec: string;
  readonly chunkSize: number;
  readonly maxDoc: number;
  readonly chunkCount: number;
  readonly #docBases: DirectMonotonicValues;
  readonly #startPointers: DirectMonotonicValues;

  constructor(
    codec: string,
    chunkSize: number,
    maxDoc: number,
    docBases: DirectMonotonicValues,
    startPointers: DirectMonotonicValues,
  ) {
    this.codec = codec;
    this.chunkSize = chunkSize;
    this.maxDoc = maxDoc;
    this.chunkCount = docBases.valueCount - 1;
    this.#docBases = docBases;
    this.#startPointers = startPointers;
  }

  chunkAt(index: number): LuceneStoredFieldsChunk {
    if (!Number.isSafeInteger(index) || index < 0 || index >= this.chunkCount) {
      throw new RangeError(`Lucene stored-fields chunk [${index}] is out of range`);
    }
    const docBase = this.#docBases.get(index);
    const nextDocBase = this.#docBases.get(index + 1);
    const startPointer = this.#startPointers.get(index);
    const endPointer = this.#startPointers.get(index + 1);
    if (nextDocBase <= docBase || endPointer <= startPointer) {
      throw new Error(`Lucene stored-fields chunk [${index}] has invalid boundaries`);
    }
    return { docBase, docCount: nextDocBase - docBase, startPointer, endPointer };
  }

  findChunk(docId: number): number {
    if (!Number.isSafeInteger(docId) || docId < 0 || docId >= this.maxDoc) {
      throw new RangeError(`Lucene stored-fields document [${docId}] is out of range`);
    }
    let low = 0;
    let high = this.chunkCount;
    while (low < high) {
      const middle = low + Math.floor((high - low) / 2);
      if (this.#docBases.get(middle + 1) <= docId) low = middle + 1;
      else high = middle;
    }
    return low;
  }
}

export async function readLuceneStoredFieldsChunkIndex(
  directory: { openFile(name: string): Promise<LuceneFileSource> },
  segment: LuceneSegmentInfo,
): Promise<LuceneStoredFieldsChunkIndex> {
  const dataName = requiredFile(segment, "fdt");
  const indexName = requiredFile(segment, "fdx");
  const metaName = requiredFile(segment, "fdm");
  const [dataFile, indexFile, metaFile] = await Promise.all([
    directory.openFile(dataName),
    directory.openFile(indexName),
    directory.openFile(metaName),
  ]);
  if (dataFile.length < FOOTER_LENGTH || indexFile.length < FOOTER_LENGTH || metaFile.length < FOOTER_LENGTH) {
    throw new Error(`Lucene segment [${segment.name}] has a truncated stored-fields file`);
  }

  const dataHeaderBytes = await dataFile.read(0, Math.min(512, dataFile.length - FOOTER_LENGTH));
  const dataHeaderInput = new LuceneFileInput(dataName, dataHeaderBytes);
  const dataHeader = dataHeaderInput.readIndexHeader();
  assertLuceneHeader(dataName, dataHeader, "", 1, 1, segment);
  if (!new Set(["Lucene90StoredFieldsFastData", "Lucene90StoredFieldsHighData", "ZstdStoredFields814"]).has(dataHeader.codec)) {
    throw new Error(`Lucene stored-fields data file [${dataName}] uses unsupported codec [${dataHeader.codec}]`);
  }
  verifyLuceneFooterTrailer(dataName, await dataFile.read(dataFile.length - FOOTER_LENGTH, FOOTER_LENGTH));

  const [indexBytes, metaBytes] = await Promise.all([indexFile.readAll(), metaFile.readAll()]);
  verifyLuceneFooter(indexName, indexBytes);
  verifyLuceneFooter(metaName, metaBytes);

  const indexInput = new LuceneFileInput(indexName, indexBytes, 0, indexBytes.length - FOOTER_LENGTH);
  const indexHeader = indexInput.readIndexHeader();
  assertLuceneHeader(indexName, indexHeader, "Lucene90FieldsIndexIdx", 0, 0, segment);

  const metaInput = new LuceneFileInput(metaName, metaBytes, 0, metaBytes.length - FOOTER_LENGTH);
  const metaHeader = metaInput.readIndexHeader();
  assertLuceneHeader(metaName, metaHeader, "Lucene90FieldsIndexMeta", 0, dataHeader.version, segment);
  const chunkSize = metaInput.readVInt();
  const maxDoc = metaInput.readInt32();
  const blockShift = metaInput.readInt32();
  const valueCount = metaInput.readInt32();
  const docsStartPointer = safeOffset(metaInput.readInt64(), "doc IDs start pointer");
  if (maxDoc !== segment.maxDoc || maxDoc < 0 || chunkSize < 1 || valueCount < 1
    || valueCount > maxDoc + 1 || valueCount > MAX_MONOTONIC_VALUES) {
    throw new Error(`Lucene stored-fields metadata [${metaName}] does not match segment [${segment.name}]`);
  }

  const indexFooterStart = indexBytes.length - FOOTER_LENGTH;
  const indexDataStart = indexHeader.position;
  const docBaseBlocks = readDirectMonotonicMetadata(metaInput, metaName, valueCount, blockShift);
  const docsEndPointer = safeOffset(metaInput.readInt64(), "doc IDs end pointer");
  const startPointersStart = docsEndPointer;
  const docsRegionStart = docsStartPointer - indexDataStart;
  const docsRegionEnd = docsEndPointer - indexDataStart;
  if (docsStartPointer !== indexDataStart || docsRegionStart < 0 || docsRegionEnd < docsRegionStart
    || docsEndPointer > indexFooterStart) {
    throw new Error(`Lucene stored-fields index [${indexName}] has invalid document-ID bounds`);
  }

  const startPointerBlocks = readDirectMonotonicMetadata(metaInput, metaName, valueCount, blockShift);
  const startPointersEnd = safeOffset(metaInput.readInt64(), "file pointers end pointer");
  const maxPointer = safeOffset(metaInput.readInt64(), "stored-fields data end pointer");
  const pointerRegionStart = startPointersStart - indexDataStart;
  const pointerRegionEnd = startPointersEnd - indexDataStart;
  if (pointerRegionStart < docsRegionEnd || pointerRegionEnd < pointerRegionStart || startPointersEnd > indexFooterStart) {
    throw new Error(`Lucene stored-fields index [${indexName}] has invalid file-pointer bounds`);
  }

  const chunkCount = safeOffset(metaInput.readVLong(), "chunk count");
  const dirtyChunkCount = safeOffset(metaInput.readVLong(), "dirty chunk count");
  const dirtyDocCount = safeOffset(metaInput.readVLong(), "dirty document count");
  if (metaInput.remaining !== 0) throw new Error(`Lucene stored-fields metadata [${metaName}] contains trailing data`);
  if (chunkCount !== valueCount - 1 || dirtyChunkCount > chunkCount || dirtyDocCount > maxDoc
    || ((dirtyChunkCount === 0) !== (dirtyDocCount === 0)) || dirtyDocCount < dirtyChunkCount) {
    throw new Error(`Lucene stored-fields metadata [${metaName}] has invalid dirty-chunk counts`);
  }

  const docBases = new DirectMonotonicValues(
    indexBytes.subarray(docsStartPointer, docsEndPointer),
    valueCount,
    blockShift,
    docBaseBlocks,
  );
  const startPointers = new DirectMonotonicValues(
    indexBytes.subarray(startPointersStart, startPointersEnd),
    valueCount,
    blockShift,
    startPointerBlocks,
  );
  const index = new LuceneStoredFieldsChunkIndex(dataHeader.codec, chunkSize, maxDoc, docBases, startPointers);
  if (docBases.get(0) !== 0 || docBases.get(valueCount - 1) !== maxDoc
    || startPointers.get(0) !== dataHeader.position || startPointers.get(valueCount - 1) !== maxPointer
    || maxPointer !== dataFile.length - FOOTER_LENGTH || index.chunkCount !== valueCount - 1) {
    throw new Error(`Lucene stored-fields index [${indexName}] does not cover segment [${segment.name}]`);
  }
  for (let chunk = 0; chunk < index.chunkCount; chunk += 1) index.chunkAt(chunk);
  return index;
}
