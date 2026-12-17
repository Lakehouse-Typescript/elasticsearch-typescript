import { LuceneFileInput, verifyLuceneFooter, verifyLuceneFooterTrailer } from "./lucene-binary.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneFieldInfo, LuceneSegmentFieldInfos } from "./lucene-field-info.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";
import { decompressLz4Block } from "./lucene-stored-fields.js";

const FOOTER_LENGTH = 16;
const MAX_METADATA_BYTES = 64 * 1024 * 1024;
const MAX_NUMERIC_VALUES = 2_147_483_647;
const MAX_VALUE_BYTES = 512 * 1024 * 1024;
const DIRECT_WRITER_BITS_PER_VALUE = new Set([1, 2, 4, 8, 12, 16, 20, 24, 28, 32, 40, 48, 56, 64]);
const TARGET_FIELDS = new Set(["_seq_no", "_primary_term", "_version", "_tombstone"]);
const CODEC_TYPE_TO_FIELD_INFO_TYPE = [1, 2, 3, 4, 5];

interface NumericEntry {
  docsWithFieldOffset: bigint;
  docsWithFieldLength: bigint;
  jumpTableEntryCount: number;
  denseRankPower: number;
  numValues: number;
  table?: bigint[];
  blockShift: number;
  bitsPerValue: number;
  minValue: bigint;
  gcd: bigint;
  valuesOffset: bigint;
  valuesLength: bigint;
  valueJumpTableOffset: bigint;
}

interface FieldDocValuesGroup {
  format: string;
  suffix: string;
  fields: LuceneFieldInfo[];
}

function safeNumber(value: bigint, label: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result < 0) throw new Error(`Lucene doc-values ${label} exceeds the safe integer range`);
  return result;
}

function safeCount(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_NUMERIC_VALUES) {
    throw new Error(`Lucene doc-values ${label} has invalid count [${value}]`);
  }
  return value;
}

function skipDirectMonotonicMetadata(input: LuceneFileInput, valueCount: number, blockShift: number, label: string): void {
  if (!Number.isSafeInteger(valueCount) || valueCount < 1 || valueCount > MAX_NUMERIC_VALUES
    || !Number.isSafeInteger(blockShift) || blockShift < 1 || blockShift > 30) {
    throw new Error(`Lucene doc-values [${label}] has invalid monotonic dimensions`);
  }
  const blocks = Math.ceil(valueCount / 2 ** blockShift);
  input.skip(blocks * 21);
}

interface DirectMonotonicBlock {
  minimum: bigint;
  average: number;
  offset: bigint;
  bitsPerValue: number;
}

function readDirectMonotonicMetadata(
  input: LuceneFileInput,
  valueCount: number,
  blockShift: number,
  label: string,
): DirectMonotonicBlock[] {
  if (!Number.isSafeInteger(valueCount) || valueCount < 1 || valueCount > MAX_NUMERIC_VALUES
    || !Number.isSafeInteger(blockShift) || blockShift < 1 || blockShift > 30) {
    throw new Error(`Lucene doc-values [${label}] has invalid monotonic dimensions`);
  }
  const blockCount = Math.ceil(valueCount / 2 ** blockShift);
  return Array.from({ length: blockCount }, () => {
    const minimum = input.readInt64();
    const average = input.readBytes(4).readFloatLE(0);
    const offset = input.readInt64();
    const bitsPerValue = input.readByte();
    if (!Number.isFinite(average) || average < 0 || offset < 0n
      || (bitsPerValue !== 0 && !DIRECT_WRITER_BITS_PER_VALUE.has(bitsPerValue))) {
      throw new Error(`Lucene doc-values [${label}] has invalid monotonic block metadata`);
    }
    return { minimum, average, offset, bitsPerValue };
  });
}

function directPackedLength(valueCount: number, bitsPerValue: number): number {
  if (bitsPerValue === 0) return 0;
  const packedLength = Math.ceil(valueCount * bitsPerValue / 8);
  const storageBits = bitsPerValue > 32 ? 64 : bitsPerValue > 16 ? 32 : bitsPerValue > 8 ? 16 : bitsPerValue;
  return packedLength + (storageBits === bitsPerValue ? 0 : Math.ceil((storageBits - bitsPerValue) / 8));
}

function decodeDirectMonotonic(
  data: Buffer,
  blocks: DirectMonotonicBlock[],
  valueCount: number,
  blockShift: number,
  label: string,
): number[] {
  const blockSize = 2 ** blockShift;
  const values: number[] = [];
  for (let blockIndex = 0; blockIndex < blocks.length; blockIndex += 1) {
    const block = blocks[blockIndex]!;
    const count = Math.min(blockSize, valueCount - values.length);
    const start = safeNumber(block.offset, `${label} block offset`);
    const packedLength = directPackedLength(count, block.bitsPerValue);
    if (start > data.length || packedLength > data.length - start) {
      throw new Error(`Lucene doc-values [${label}] monotonic block exceeds its data`);
    }
    for (let index = 0; index < count; index += 1) {
      const base = BigInt(Math.trunc(Math.fround(block.average * index)));
      const delta = readPackedUnsigned(data, start, block.bitsPerValue, index, label);
      const value = block.minimum + base + delta;
      if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error(`Lucene doc-values [${label}] monotonic value exceeds the safe integer range`);
      }
      values.push(Number(value));
    }
  }
  if (values.length !== valueCount) throw new Error(`Lucene doc-values [${label}] monotonic value count does not match its metadata`);
  return values;
}

function skipTermsDictionary(input: LuceneFileInput, label: string): void {
  const termCount = safeNumber(input.readVLong(), `${label} term count`);
  if (termCount > MAX_NUMERIC_VALUES) throw new Error(`Lucene doc-values [${label}] has too many terms`);
  const blockShift = input.readInt32();
  const addressCount = Math.ceil(termCount / 64);
  if (addressCount > 0) skipDirectMonotonicMetadata(input, addressCount, blockShift, `${label} term addresses`);
  input.readInt32();
  input.readInt32();
  input.readInt64();
  input.readInt64();
  input.readInt64();
  input.readInt64();
  const indexShift = input.readInt32();
  if (!Number.isSafeInteger(indexShift) || indexShift < 1 || indexShift > 30) {
    throw new Error(`Lucene doc-values [${label}] has an invalid terms-index shift`);
  }
  const indexCount = 1 + Math.ceil(termCount / 2 ** indexShift);
  skipDirectMonotonicMetadata(input, indexCount, blockShift, `${label} terms index addresses`);
  input.readInt64();
  input.readInt64();
  input.readInt64();
  input.readInt64();
}

interface TermsDictionaryMetadata {
  termCount: number;
  blockShift: number;
  addressBlocks: DirectMonotonicBlock[];
  maxTermLength: number;
  maxBlockLength: number;
  dataOffset: bigint;
  dataLength: bigint;
  addressesOffset: bigint;
  addressesLength: bigint;
}

function readTermsDictionaryMetadata(input: LuceneFileInput, label: string): TermsDictionaryMetadata {
  const termCount = safeNumber(input.readVLong(), `${label} term count`);
  if (termCount > MAX_NUMERIC_VALUES) throw new Error(`Lucene doc-values [${label}] has too many terms`);
  const blockShift = input.readInt32();
  const addressCount = Math.ceil(termCount / 64);
  const addressBlocks = addressCount === 0
    ? []
    : readDirectMonotonicMetadata(input, addressCount, blockShift, `${label} term addresses`);
  const maxTermLength = input.readInt32();
  const maxBlockLength = input.readInt32();
  const dataOffset = input.readInt64();
  const dataLength = input.readInt64();
  const addressesOffset = input.readInt64();
  const addressesLength = input.readInt64();
  const indexShift = input.readInt32();
  if (maxTermLength < 0 || maxTermLength > MAX_VALUE_BYTES || maxBlockLength < 0 || maxBlockLength > MAX_VALUE_BYTES
    || dataOffset < 0n || dataLength < 0n || addressesOffset < 0n || addressesLength < 0n
    || !Number.isSafeInteger(indexShift) || indexShift < 1 || indexShift > 30) {
    throw new Error(`Lucene doc-values [${label}] has invalid terms-dictionary metadata`);
  }
  const indexCount = 1 + Math.ceil(termCount / 2 ** indexShift);
  skipDirectMonotonicMetadata(input, indexCount, blockShift, `${label} terms index addresses`);
  input.readInt64();
  input.readInt64();
  input.readInt64();
  input.readInt64();
  return {
    termCount,
    blockShift,
    addressBlocks,
    maxTermLength,
    maxBlockLength,
    dataOffset,
    dataLength,
    addressesOffset,
    addressesLength,
  };
}

function readNumericEntry(input: LuceneFileInput, label: string): NumericEntry {
  const docsWithFieldOffset = input.readInt64();
  const docsWithFieldLength = input.readInt64();
  const jumpTableEntryCount = input.readBytes(2).readInt16LE(0);
  const denseRankPower = input.readSignedByte();
  const rawNumValues = input.readInt64();
  const numValues = safeNumber(rawNumValues, `${label} value count`);
  if (numValues > MAX_NUMERIC_VALUES) throw new Error(`Lucene doc-values [${label}] has too many values`);

  const tableSize = input.readInt32();
  if (tableSize > 256) throw new Error(`Lucene doc-values [${label}] has an oversized lookup table`);
  let table: bigint[] | undefined;
  if (tableSize >= 0) {
    table = Array.from({ length: tableSize }, () => input.readInt64());
  }
  const blockShift = tableSize < -1 ? -2 - tableSize : -1;
  const bitsPerValue = input.readByte();
  const minValue = input.readInt64();
  const gcd = input.readInt64();
  const valuesOffset = input.readInt64();
  const valuesLength = input.readInt64();
  const valueJumpTableOffset = input.readInt64();

  if (docsWithFieldOffset < -2n || docsWithFieldLength < 0n
    || (docsWithFieldOffset < 0n && docsWithFieldLength !== 0n)
    || (docsWithFieldOffset >= 0n && (jumpTableEntryCount < -1
      || (denseRankPower !== -1 && (denseRankPower < 7 || denseRankPower > 15))))
    || (docsWithFieldOffset === -2n && numValues !== 0)
    || valuesOffset < 0n || valuesLength < 0n || valueJumpTableOffset < -1n
    || (bitsPerValue !== 0 && bitsPerValue !== 255 && !DIRECT_WRITER_BITS_PER_VALUE.has(bitsPerValue))
    || (blockShift >= 0 && (blockShift < 1 || blockShift > 30))) {
    throw new Error(`Lucene doc-values [${label}] has invalid numeric metadata`);
  }
  if (valueJumpTableOffset >= 0n && (valueJumpTableOffset < valuesOffset
    || valueJumpTableOffset > valuesOffset + valuesLength)) {
    throw new Error(`Lucene doc-values [${label}] has an invalid numeric jump table`);
  }

  return {
    docsWithFieldOffset,
    docsWithFieldLength,
    jumpTableEntryCount,
    denseRankPower,
    numValues,
    ...(table ? { table } : {}),
    blockShift,
    bitsPerValue,
    minValue,
    gcd,
    valuesOffset,
    valuesLength,
    valueJumpTableOffset,
  };
}

function skipNumericEntry(input: LuceneFileInput, label: string): void {
  readNumericEntry(input, label);
}

function skipBinaryEntry(input: LuceneFileInput, label: string): void {
  input.readInt64();
  input.readInt64();
  input.readInt64();
  input.readInt64();
  input.readBytes(2);
  input.readSignedByte();
  const numDocs = safeCount(input.readInt32(), `${label} document`);
  const minLength = input.readInt32();
  const maxLength = input.readInt32();
  if (minLength < 0 || maxLength < minLength || maxLength > MAX_VALUE_BYTES) {
    throw new Error(`Lucene doc-values [${label}] has invalid binary dimensions`);
  }
  if (minLength < maxLength) {
    input.readInt64();
    const blockShift = input.readVInt();
    skipDirectMonotonicMetadata(input, numDocs + 1, blockShift, `${label} binary addresses`);
    input.readInt64();
  }
}

function skipSortedNumericEntry(input: LuceneFileInput, label: string): void {
  const numeric = readNumericEntry(input, label);
  const numDocs = safeCount(input.readInt32(), `${label} document`);
  if (numDocs > numeric.numValues) throw new Error(`Lucene doc-values [${label}] has more documents than values`);
  if (numeric.numValues > numDocs) {
    input.readInt64();
    const blockShift = input.readVInt();
    skipDirectMonotonicMetadata(input, numDocs + 1, blockShift, `${label} sorted-numeric addresses`);
    input.readInt64();
  }
}

function skipFieldType(input: LuceneFileInput, type: number, label: string): void {
  switch (type) {
    case 0:
      skipNumericEntry(input, label);
      break;
    case 1:
      skipBinaryEntry(input, label);
      break;
    case 2:
      skipNumericEntry(input, label);
      skipTermsDictionary(input, label);
      break;
    case 3: {
      const multiValued = input.readByte();
      if (multiValued === 0) {
        skipNumericEntry(input, label);
        skipTermsDictionary(input, label);
      } else if (multiValued === 1) {
        skipSortedNumericEntry(input, label);
        skipTermsDictionary(input, label);
      } else {
        throw new Error(`Lucene doc-values [${label}] has an invalid sorted-set flag`);
      }
      break;
    }
    case 4:
      skipSortedNumericEntry(input, label);
      break;
    default:
      throw new Error(`Lucene doc-values [${label}] uses unsupported type [${type}]`);
  }
}

function readPackedUnsigned(bytes: Buffer, start: number, bitsPerValue: number, index: number, label: string): bigint {
  if (bitsPerValue === 0) return 0n;
  if (!DIRECT_WRITER_BITS_PER_VALUE.has(bitsPerValue) || !Number.isSafeInteger(index) || index < 0) {
    throw new Error(`Lucene doc-values [${label}] has invalid packed-value metadata`);
  }
  let bitPosition = index * bitsPerValue;
  let bitsRemaining = bitsPerValue;
  let resultShift = 0n;
  let value = 0n;
  while (bitsRemaining > 0) {
    const byteOffset = start + Math.floor(bitPosition / 8);
    if (byteOffset < start || byteOffset >= bytes.length) throw new Error(`Lucene doc-values [${label}] packed value exceeds its block`);
    const bitOffset = bitPosition & 7;
    const count = Math.min(8 - bitOffset, bitsRemaining);
    const mask = (1 << count) - 1;
    value |= BigInt((bytes[byteOffset]! >>> bitOffset) & mask) << resultShift;
    bitPosition += count;
    bitsRemaining -= count;
    resultShift += BigInt(count);
  }
  return value;
}

function decodeIndexedDocuments(bytes: Buffer, entry: NumericEntry, maxDoc: number, label: string): number[] {
  if (entry.docsWithFieldOffset === -2n) return [];
  if (entry.docsWithFieldOffset === -1n) return Array.from({ length: maxDoc }, (_, docId) => docId);

  const jumpBytes = entry.jumpTableEntryCount < 0 ? 0 : entry.jumpTableEntryCount * 8;
  if (jumpBytes > bytes.length) throw new Error(`Lucene doc-values [${label}] has a truncated jump table`);
  const blockLength = bytes.length - jumpBytes;
  const input = new LuceneFileInput(label, bytes, 0, blockLength);
  const docs: number[] = [];
  let previousBlock = -1;
  let foundSentinel = false;

  while (input.remaining > 0) {
    if (input.remaining < 4) throw new Error(`Lucene doc-values [${label}] has a truncated block header`);
    const block = input.readBytes(2).readUInt16LE(0);
    const count = input.readBytes(2).readUInt16LE(0) + 1;
    if (block < previousBlock) throw new Error(`Lucene doc-values [${label}] blocks are not ordered`);

    if (block === 0x7fff && count === 1) {
      const onlyDoc = input.readBytes(2).readUInt16LE(0);
      if (onlyDoc === 0xffff) {
        if (input.remaining !== 0) throw new Error(`Lucene doc-values [${label}] has bytes after its end marker`);
        foundSentinel = true;
        break;
      }
      if (block === previousBlock || (docs.length > 0 && Math.floor(docs[docs.length - 1]! / 0x1_0000) === block)) {
        throw new Error(`Lucene doc-values [${label}] repeats a document block`);
      }
      const docId = block * 0x1_0000 + onlyDoc;
      if (docId >= maxDoc) throw new Error(`Lucene doc-values [${label}] references document [${docId}] outside the segment`);
      docs.push(docId);
      previousBlock = block;
      continue;
    }
    if (block === previousBlock) throw new Error(`Lucene doc-values [${label}] blocks are not ordered`);
    previousBlock = block;

    const appendDoc = (lower: number): void => {
      const docId = block * 0x1_0000 + lower;
      if (docId >= maxDoc) throw new Error(`Lucene doc-values [${label}] references document [${docId}] outside the segment`);
      docs.push(docId);
    };
    if (count <= 4095) {
      let previousLower = -1;
      for (let index = 0; index < count; index += 1) {
        const lower = input.readBytes(2).readUInt16LE(0);
        if (lower <= previousLower) {
          throw new Error(`Lucene doc-values [${label}] sparse block contains unordered documents`);
        }
        previousLower = lower;
        appendDoc(lower);
      }
    } else if (count === 0x1_0000) {
      for (let lower = 0; lower < count; lower += 1) appendDoc(lower);
    } else {
      const rankLength = entry.denseRankPower === -1 ? 0 : 1 << (17 - entry.denseRankPower);
      input.skip(rankLength);
      const bitSet = input.readBytes(8192);
      let actualCount = 0;
      for (let lower = 0; lower < 0x1_0000; lower += 1) {
        const word = bitSet.readBigUInt64LE(Math.floor(lower / 64) * 8);
        if ((word & (1n << BigInt(lower & 63))) !== 0n) {
          appendDoc(lower);
          actualCount += 1;
        }
      }
      if (actualCount !== count) throw new Error(`Lucene doc-values [${label}] dense block count does not match its bitset`);
    }
  }

  if (!foundSentinel || docs.length !== entry.numValues) {
    throw new Error(`Lucene doc-values [${label}] document count does not match its numeric values`);
  }
  return docs;
}

function decodeNumericValues(bytes: Buffer, entry: NumericEntry, label: string): bigint[] {
  if (entry.numValues === 0) return [];
  if (entry.bitsPerValue === 255) {
    if (entry.blockShift < 1 || entry.gcd < 0n) throw new Error(`Lucene doc-values [${label}] has invalid variable-width metadata`);
    const jumpTableStart = entry.valueJumpTableOffset < 0n ? bytes.length : safeNumber(entry.valueJumpTableOffset - entry.valuesOffset, `${label} jump table`);
    if (jumpTableStart < 0 || jumpTableStart > bytes.length) throw new Error(`Lucene doc-values [${label}] jump table exceeds its values`);
    const input = new LuceneFileInput(label, bytes, 0, jumpTableStart);
    const values: bigint[] = [];
    const blockSize = 2 ** entry.blockShift;
    while (values.length < entry.numValues) {
      const count = Math.min(blockSize, entry.numValues - values.length);
      const bitsPerValue = input.readByte();
      const delta = input.readInt64();
      if (bitsPerValue === 0) {
        for (let index = 0; index < count; index += 1) values.push(delta);
      } else {
        const packedLength = input.readInt32();
        const expectedLength = Math.ceil((count * bitsPerValue) / 8);
        if (!DIRECT_WRITER_BITS_PER_VALUE.has(bitsPerValue) || packedLength < expectedLength
          || packedLength > expectedLength + 8 || packedLength > input.remaining) {
          throw new Error(`Lucene doc-values [${label}] has invalid variable-width block dimensions`);
        }
        const packed = input.readBytes(packedLength);
        for (let index = 0; index < count; index += 1) {
          values.push(BigInt.asIntN(64, delta + readPackedUnsigned(packed, 0, bitsPerValue, index, label) * entry.gcd));
        }
      }
    }
    if (input.remaining !== 0) throw new Error(`Lucene doc-values [${label}] has trailing variable-width data`);
    return values;
  }

  if (entry.bitsPerValue === 0) return Array.from({ length: entry.numValues }, () => entry.minValue);
  if (entry.blockShift >= 0 || !DIRECT_WRITER_BITS_PER_VALUE.has(entry.bitsPerValue)) {
    throw new Error(`Lucene doc-values [${label}] uses unsupported numeric packing`);
  }
  const expectedLength = Math.ceil((entry.numValues * entry.bitsPerValue) / 8);
  if (bytes.length < expectedLength || bytes.length > expectedLength + 8) {
    throw new Error(`Lucene doc-values [${label}] packed values have an invalid length`);
  }
  const values: bigint[] = [];
  for (let index = 0; index < entry.numValues; index += 1) {
    const packed = readPackedUnsigned(bytes, 0, entry.bitsPerValue, index, label);
    if (entry.table) {
      const ordinal = Number(packed);
      const value = entry.table[ordinal];
      if (value === undefined) throw new Error(`Lucene doc-values [${label}] references missing table entry [${ordinal}]`);
      values.push(value);
    } else {
      if (entry.gcd < 0n) throw new Error(`Lucene doc-values [${label}] has a negative numeric gcd`);
      values.push(BigInt.asIntN(64, entry.minValue + packed * entry.gcd));
    }
  }
  return values;
}

async function readBoundedData(
  file: LuceneFileSource,
  offset: bigint,
  length: bigint,
  headerEnd: number,
  footerStart: number,
  label: string,
): Promise<Buffer> {
  const start = safeNumber(offset, `${label} offset`);
  const size = safeNumber(length, `${label} length`);
  if (size > MAX_VALUE_BYTES || start < headerEnd || start > footerStart || size > footerStart - start) {
    throw new Error(`Lucene doc-values [${label}] is outside the data file bounds`);
  }
  return file.read(start, size);
}

async function readTermsDictionary(
  dataFile: LuceneFileSource,
  metadata: TermsDictionaryMetadata,
  headerEnd: number,
  footerStart: number,
  label: string,
): Promise<string[]> {
  if (metadata.termCount === 0) return [];
  const termsData = await readBoundedData(
    dataFile,
    metadata.dataOffset,
    metadata.dataLength,
    headerEnd,
    footerStart,
    `${label} terms`,
  );
  const addressesData = await readBoundedData(
    dataFile,
    metadata.addressesOffset,
    metadata.addressesLength,
    headerEnd,
    footerStart,
    `${label} term addresses`,
  );
  const addressCount = Math.ceil(metadata.termCount / 64);
  const blockAddresses = decodeDirectMonotonic(
    addressesData,
    metadata.addressBlocks,
    addressCount,
    metadata.blockShift,
    `${label} term addresses`,
  );
  if (blockAddresses.length !== addressCount || blockAddresses[0] !== 0
    || blockAddresses.some((address, index) => address < 0 || address >= termsData.length
      || (index > 0 && address <= blockAddresses[index - 1]!))) {
    throw new Error(`Lucene doc-values [${label}] has invalid terms block addresses`);
  }

  const terms: Buffer[] = [];
  const blockCount = blockAddresses.length;
  for (let blockIndex = 0; blockIndex < blockCount; blockIndex += 1) {
    const blockStart = blockAddresses[blockIndex]!;
    const blockEnd = blockIndex + 1 < blockCount ? blockAddresses[blockIndex + 1]! : termsData.length;
    const input = new LuceneFileInput(`${label} terms block`, termsData, blockStart, blockEnd);
    const firstLength = input.readVInt();
    if (firstLength > metadata.maxTermLength || firstLength > input.remaining) {
      throw new Error(`Lucene doc-values [${label}] has an invalid first term length`);
    }
    let previous = Buffer.from(input.readBytes(firstLength));
    terms.push(previous);
    const termsInBlock = Math.min(64, metadata.termCount - blockIndex * 64);
    if (termsInBlock === 1) {
      if (input.remaining > 0) {
        const uncompressedLength = input.readVInt();
        const trailing = input.readBytes(input.remaining);
        if (uncompressedLength !== 0 || (trailing.length !== 0 && !(trailing.length === 1 && trailing[0] === 0))) {
          throw new Error(`Lucene doc-values [${label}] has unexpected data after a single-term block`);
        }
      }
      continue;
    }
    const uncompressedLength = input.readVInt();
    if (uncompressedLength > metadata.maxBlockLength) {
      throw new Error(`Lucene doc-values [${label}] terms block exceeds its maximum length`);
    }
    const compressed = input.readBytes(input.remaining);
    const suffixBytes = decompressLz4Block(compressed, uncompressedLength, previous);
    const suffixInput = new LuceneFileInput(`${label} term suffixes`, suffixBytes);
    for (let termInBlock = 1; termInBlock < termsInBlock; termInBlock += 1) {
      const token = suffixInput.readByte();
      let prefixLength = token & 0x0f;
      let suffixLength = 1 + (token >>> 4);
      if (prefixLength === 15) prefixLength += suffixInput.readVInt();
      if (suffixLength === 16) suffixLength += suffixInput.readVInt();
      if (prefixLength > previous.length || prefixLength + suffixLength > metadata.maxTermLength) {
        throw new Error(`Lucene doc-values [${label}] has invalid prefix-compressed term lengths`);
      }
      const term = Buffer.allocUnsafe(prefixLength + suffixLength);
      previous.copy(term, 0, 0, prefixLength);
      suffixInput.readBytes(suffixLength).copy(term, prefixLength);
      if (Buffer.compare(previous, term) >= 0) {
        throw new Error(`Lucene doc-values [${label}] terms are not strictly ordered`);
      }
      terms.push(term);
      previous = term;
    }
    if (suffixInput.remaining !== 0) throw new Error(`Lucene doc-values [${label}] has trailing term suffix data`);
  }
  if (terms.length !== metadata.termCount) throw new Error(`Lucene doc-values [${label}] term count does not match its metadata`);
  try {
    return terms.map((term) => new TextDecoder("utf-8", { fatal: true }).decode(term));
  } catch {
    throw new Error(`Lucene doc-values [${label}] contains a term that is not valid UTF-8`);
  }
}

interface SortedSetFieldEntry {
  numeric: NumericEntry;
  numDocs: number;
  terms: TermsDictionaryMetadata;
  addresses?: {
    offset: bigint;
    length: bigint;
    blockShift: number;
    blocks: DirectMonotonicBlock[];
  };
}

function readSortedSetFieldEntry(input: LuceneFileInput, maxDoc: number, label: string): SortedSetFieldEntry {
  const multiValued = input.readByte();
  if (multiValued === 0) {
    const numeric = readNumericEntry(input, label);
    return {
      numeric,
      numDocs: numeric.numValues,
      terms: readTermsDictionaryMetadata(input, label),
    };
  }
  if (multiValued !== 1) throw new Error(`Lucene doc-values [${label}] has an invalid sorted-set flag`);

  const numeric = readNumericEntry(input, label);
  const numDocs = safeCount(input.readInt32(), `${label} document`);
  if (numDocs > maxDoc || numDocs > numeric.numValues || (numDocs === 0) !== (numeric.numValues === 0)) {
    throw new Error(`Lucene doc-values [${label}] has inconsistent sorted-set document counts`);
  }
  let addresses: SortedSetFieldEntry["addresses"];
  if (numeric.numValues !== numDocs) {
    if (numeric.numValues < numDocs) throw new Error(`Lucene doc-values [${label}] has fewer ordinals than documents`);
    const offset = input.readInt64();
    const blockShift = input.readVInt();
    const blocks = readDirectMonotonicMetadata(input, numDocs + 1, blockShift, `${label} sorted-set addresses`);
    const length = input.readInt64();
    if (offset < 0n || length < 0n) throw new Error(`Lucene doc-values [${label}] has invalid sorted-set addresses`);
    addresses = { offset, length, blockShift, blocks };
  }
  return { numeric, numDocs, ...(addresses ? { addresses } : {}), terms: readTermsDictionaryMetadata(input, label) };
}

async function decodeSortedSetField(
  entry: SortedSetFieldEntry,
  dataFile: LuceneFileSource,
  segment: LuceneSegmentInfo,
  headerEnd: number,
  footerStart: number,
  label: string,
): Promise<Map<number, string[]>> {
  const valuesBytes = entry.numeric.bitsPerValue === 0 || entry.numeric.numValues === 0
    ? Buffer.alloc(0)
    : await readBoundedData(dataFile, entry.numeric.valuesOffset, entry.numeric.valuesLength,
      headerEnd, footerStart, `${label} ordinals`);
  const ordinals = decodeNumericValues(valuesBytes, entry.numeric, label);
  if (ordinals.length !== entry.numeric.numValues) throw new Error(`Lucene doc-values [${label}] ordinal count is inconsistent`);

  const docsEntry: NumericEntry = { ...entry.numeric, numValues: entry.numDocs };
  const docsBytes = entry.numeric.docsWithFieldOffset >= 0n
    ? await readBoundedData(dataFile, entry.numeric.docsWithFieldOffset, entry.numeric.docsWithFieldLength,
      headerEnd, footerStart, `${label} document IDs`)
    : Buffer.alloc(0);
  const docIds = decodeIndexedDocuments(docsBytes, docsEntry, segment.maxDoc, label);
  if (docIds.length !== entry.numDocs) throw new Error(`Lucene doc-values [${label}] document count is inconsistent`);

  const dictionary = await readTermsDictionary(
    dataFile,
    entry.terms,
    headerEnd,
    footerStart,
    label,
  );
  if (entry.numeric.numValues > 0 && dictionary.length === 0) {
    throw new Error(`Lucene doc-values [${label}] has ordinals but no terms`);
  }
  const addresses = entry.addresses
    ? decodeDirectMonotonic(
      await readBoundedData(dataFile, entry.addresses.offset, entry.addresses.length,
        headerEnd, footerStart, `${label} sorted-set addresses`),
      entry.addresses.blocks,
      entry.numDocs + 1,
      entry.addresses.blockShift,
      `${label} sorted-set addresses`,
    )
    : undefined;
  if (addresses && (addresses[0] !== 0 || addresses.at(-1) !== entry.numeric.numValues
    || addresses.some((address, index) => address < 0 || address > entry.numeric.numValues
      || (index > 0 && address < addresses[index - 1]!)))) {
    throw new Error(`Lucene doc-values [${label}] has invalid sorted-set ordinal addresses`);
  }

  const valuesByDocument = new Map<number, string[]>();
  let ordinalOffset = 0;
  for (let documentIndex = 0; documentIndex < docIds.length; documentIndex += 1) {
    const start = addresses?.[documentIndex] ?? documentIndex;
    const end = addresses?.[documentIndex + 1] ?? documentIndex + 1;
    if (end <= start) throw new Error(`Lucene doc-values [${label}] contains a document without an ordinal`);
    const values: string[] = [];
    let previousOrdinal = -1n;
    for (let ordinalIndex = start; ordinalIndex < end; ordinalIndex += 1) {
      const ordinal = ordinals[ordinalIndex];
      if (ordinal === undefined || ordinal < 0n || ordinal >= BigInt(dictionary.length) || ordinal <= previousOrdinal) {
        throw new Error(`Lucene doc-values [${label}] contains an invalid or unordered ordinal`);
      }
      values.push(dictionary[Number(ordinal)]!);
      previousOrdinal = ordinal;
      ordinalOffset += 1;
    }
    valuesByDocument.set(docIds[documentIndex]!, values);
  }
  if (ordinalOffset !== entry.numeric.numValues) throw new Error(`Lucene doc-values [${label}] ordinal count does not match its documents`);
  return valuesByDocument;
}

export async function readLuceneSortedSetDocValues(
  directory: { openFile(name: string): Promise<LuceneFileSource> },
  segment: LuceneSegmentInfo,
  fieldInfos: LuceneSegmentFieldInfos,
  targetFields: ReadonlySet<string>,
): Promise<Map<string, Map<number, string[]>>> {
  const groups = new Map<string, FieldDocValuesGroup>();
  const fields = [...fieldInfos.byName.values()].filter((field) =>
    field.docValuesType === 4 && targetFields.has(field.name));
  for (const field of fields) {
    if (field.docValuesGeneration !== -1n) {
      throw new Error(`Lucene field [${field.name}] has unsupported sorted-set doc-values updates`);
    }
    const format = field.attributes["PerFieldDocValuesFormat.format"];
    const suffix = field.attributes["PerFieldDocValuesFormat.suffix"];
    if (!format || !suffix || !/^\d+$/.test(suffix)) {
      throw new Error(`Lucene field [${field.name}] is missing its per-field doc-values format`);
    }
    const key = metadataGroupKey(format, suffix);
    let group = groups.get(key);
    if (!group) {
      group = { format, suffix, fields: [] };
      groups.set(key, group);
    }
    group.fields.push(field);
  }

  const valuesByField = new Map<string, Map<number, string[]>>();
  for (const group of groups.values()) {
    if (group.format !== "Lucene90") {
      throw new Error(`Lucene sorted-set doc-values use unsupported format [${group.format}]`);
    }
    const codecSuffix = `${group.format}_${group.suffix}`;
    const metaName = `${segment.name}_${codecSuffix}.dvm`;
    const dataName = `${segment.name}_${codecSuffix}.dvd`;
    if (!segment.files.has(metaName) || !segment.files.has(dataName)) {
      throw new Error(`Lucene segment [${segment.name}] is missing per-field doc-values files for [${codecSuffix}]`);
    }
    const [metaFile, dataFile] = await Promise.all([directory.openFile(metaName), directory.openFile(dataName)]);
    if (metaFile.length < FOOTER_LENGTH || dataFile.length < FOOTER_LENGTH) {
      throw new Error(`Lucene doc-values group [${codecSuffix}] is truncated`);
    }
    const metaBytes = await metaFile.readAll(MAX_METADATA_BYTES);
    verifyLuceneFooter(metaName, metaBytes);
    const metaInput = new LuceneFileInput(metaName, metaBytes, 0, metaBytes.length - FOOTER_LENGTH);
    const metaHeader = metaInput.readIndexHeader();
    if (metaHeader.codec !== "Lucene90DocValuesMetadata" || metaHeader.version < 0 || metaHeader.version > 2
      || metaHeader.suffix !== codecSuffix || !metaHeader.id.equals(segment.id)) {
      throw new Error(`Lucene doc-values metadata [${metaName}] has an unsupported header [${metaHeader.codec}]`);
    }

    const dataHeaderBytes = await dataFile.read(0, Math.min(512, dataFile.length - FOOTER_LENGTH));
    const dataHeaderInput = new LuceneFileInput(dataName, dataHeaderBytes);
    const dataHeader = dataHeaderInput.readIndexHeader();
    if (dataHeader.codec !== "Lucene90DocValuesData" || dataHeader.version !== metaHeader.version
      || dataHeader.suffix !== codecSuffix || !dataHeader.id.equals(segment.id)) {
      throw new Error(`Lucene doc-values data [${dataName}] has an unsupported header [${dataHeader.codec}]`);
    }
    const footerStart = dataFile.length - FOOTER_LENGTH;
    verifyLuceneFooterTrailer(dataName, await dataFile.read(footerStart, FOOTER_LENGTH));
    const targetsByNumber = new Map(group.fields.map((field) => [field.number, field]));
    const foundTargets = new Set<number>();
    let fieldNumber = metaInput.readInt32();
    while (fieldNumber !== -1) {
      const info = fieldInfos.byNumber.get(fieldNumber);
      if (!info) throw new Error(`Lucene doc-values metadata [${metaName}] references unknown field [${fieldNumber}]`);
      const codecType = metaInput.readByte();
      if (CODEC_TYPE_TO_FIELD_INFO_TYPE[codecType] !== info.docValuesType) {
        throw new Error(`Lucene doc-values metadata [${metaName}] disagrees with field [${info.name}]`);
      }
      if (info.docValuesSkipIndexType !== 0) {
        if (metaHeader.version < 1) throw new Error(`Lucene doc-values [${info.name}] has an unsupported skip-index version`);
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt32();
        metaInput.readInt32();
        if (metaHeader.version >= 2) metaInput.readInt32();
      }

      const target = targetsByNumber.get(fieldNumber);
      if (target && codecType === 3) {
        const entry = readSortedSetFieldEntry(metaInput, segment.maxDoc, target.name);
        valuesByField.set(target.name, await decodeSortedSetField(
          entry,
          dataFile,
          segment,
          dataHeader.position,
          footerStart,
          target.name,
        ));
        foundTargets.add(fieldNumber);
      } else {
        skipFieldType(metaInput, codecType, info.name);
      }
      fieldNumber = metaInput.readInt32();
    }
    if (metaInput.remaining !== 0) throw new Error(`Lucene doc-values metadata [${metaName}] contains trailing data`);
    for (const field of group.fields) {
      if (!foundTargets.has(field.number)) throw new Error(`Lucene doc-values metadata [${metaName}] is missing field [${field.name}]`);
    }
  }
  return valuesByField;
}

function metadataGroupKey(format: string, suffix: string): string {
  return `${format}\u0000${suffix}`;
}

export async function readLuceneNumericDocValues(
  directory: { openFile(name: string): Promise<LuceneFileSource> },
  segment: LuceneSegmentInfo,
  fieldInfos: LuceneSegmentFieldInfos,
): Promise<Map<string, Map<number, bigint>>> {
  const groups = new Map<string, FieldDocValuesGroup>();
  const targets = [...fieldInfos.byName.values()].filter((field) => TARGET_FIELDS.has(field.name));
  for (const field of targets) {
    if (field.docValuesType !== 1 || field.docValuesGeneration !== -1n) {
      throw new Error(`Lucene field [${field.name}] has unsupported doc-values type or updates`);
    }
    const format = field.attributes["PerFieldDocValuesFormat.format"];
    const suffix = field.attributes["PerFieldDocValuesFormat.suffix"];
    if (!format || !suffix || !/^\d+$/.test(suffix)) {
      throw new Error(`Lucene field [${field.name}] is missing its per-field doc-values format`);
    }
    const key = metadataGroupKey(format, suffix);
    let group = groups.get(key);
    if (!group) {
      group = { format, suffix, fields: [] };
      groups.set(key, group);
    }
    group.fields.push(field);
  }

  const valuesByField = new Map<string, Map<number, bigint>>();
  for (const group of groups.values()) {
    if (group.format !== "Lucene90") {
      throw new Error(`Lucene numeric doc-values use unsupported format [${group.format}]`);
    }
    const codecSuffix = `${group.format}_${group.suffix}`;
    const metaName = `${segment.name}_${codecSuffix}.dvm`;
    const dataName = `${segment.name}_${codecSuffix}.dvd`;
    if (!segment.files.has(metaName) || !segment.files.has(dataName)) {
      throw new Error(`Lucene segment [${segment.name}] is missing per-field doc-values files for [${codecSuffix}]`);
    }
    const [metaFile, dataFile] = await Promise.all([directory.openFile(metaName), directory.openFile(dataName)]);
    if (metaFile.length < FOOTER_LENGTH || dataFile.length < FOOTER_LENGTH) {
      throw new Error(`Lucene doc-values group [${codecSuffix}] is truncated`);
    }
    const metaBytes = await metaFile.readAll(MAX_METADATA_BYTES);
    verifyLuceneFooter(metaName, metaBytes);
    const metaInput = new LuceneFileInput(metaName, metaBytes, 0, metaBytes.length - FOOTER_LENGTH);
    const metaHeader = metaInput.readIndexHeader();
    if (metaHeader.codec !== "Lucene90DocValuesMetadata" || metaHeader.version < 0 || metaHeader.version > 2
      || metaHeader.suffix !== codecSuffix || !metaHeader.id.equals(segment.id)) {
      throw new Error(`Lucene doc-values metadata [${metaName}] has an unsupported header [${metaHeader.codec}]`);
    }

    const dataHeaderBytes = await dataFile.read(0, Math.min(512, dataFile.length - FOOTER_LENGTH));
    const dataHeaderInput = new LuceneFileInput(dataName, dataHeaderBytes);
    const dataHeader = dataHeaderInput.readIndexHeader();
    if (dataHeader.codec !== "Lucene90DocValuesData" || dataHeader.version !== metaHeader.version
      || dataHeader.suffix !== codecSuffix || !dataHeader.id.equals(segment.id)) {
      throw new Error(`Lucene doc-values data [${dataName}] has an unsupported header [${dataHeader.codec}]`);
    }
    const footerStart = dataFile.length - FOOTER_LENGTH;
    verifyLuceneFooterTrailer(dataName, await dataFile.read(footerStart, FOOTER_LENGTH));

    const targetsByNumber = new Map(group.fields.map((field) => [field.number, field]));
    const foundTargets = new Set<number>();
    let fieldNumber = metaInput.readInt32();
    while (fieldNumber !== -1) {
      const info = fieldInfos.byNumber.get(fieldNumber);
      if (!info) throw new Error(`Lucene doc-values metadata [${metaName}] references unknown field [${fieldNumber}]`);
      const codecType = metaInput.readByte();
      if (CODEC_TYPE_TO_FIELD_INFO_TYPE[codecType] !== info.docValuesType) {
        throw new Error(`Lucene doc-values metadata [${metaName}] disagrees with field [${info.name}]`);
      }
      if (info.docValuesSkipIndexType !== 0) {
        if (metaHeader.version < 1) throw new Error(`Lucene doc-values [${info.name}] has an unsupported skip-index version`);
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt64();
        metaInput.readInt32();
        metaInput.readInt32();
        if (metaHeader.version >= 2) metaInput.readInt32();
      }

      const target = targetsByNumber.get(fieldNumber);
      if (target && codecType === 0) {
        const entry = readNumericEntry(metaInput, target.name);
        if (entry.numValues > segment.maxDoc) throw new Error(`Lucene field [${target.name}] has too many values for its segment`);
        if (entry.docsWithFieldOffset >= 0n && (entry.jumpTableEntryCount < -1
          || (entry.docsWithFieldLength === 0n && entry.numValues > 0))) {
          throw new Error(`Lucene field [${target.name}] has invalid document-presence metadata`);
        }
        if (entry.numValues > 0 && (entry.bitsPerValue === 0 || entry.bitsPerValue === 255) && entry.gcd < 0n) {
          throw new Error(`Lucene field [${target.name}] has a negative numeric gcd`);
        }
        const docsBytes = entry.docsWithFieldOffset >= 0n
          ? await readBoundedData(dataFile, entry.docsWithFieldOffset, entry.docsWithFieldLength,
            dataHeader.position, footerStart, `${target.name} document IDs`)
          : Buffer.alloc(0);
        const docIds = decodeIndexedDocuments(docsBytes, entry, segment.maxDoc, target.name);
        const encodedBytes = entry.bitsPerValue === 0 || entry.numValues === 0
          ? Buffer.alloc(0)
          : await readBoundedData(dataFile, entry.valuesOffset, entry.valuesLength,
            dataHeader.position, footerStart, `${target.name} values`);
        const decodedValues = decodeNumericValues(encodedBytes, entry, target.name);
        if (decodedValues.length !== docIds.length) {
          throw new Error(`Lucene field [${target.name}] has inconsistent numeric value counts`);
        }
        const byDoc = new Map<number, bigint>();
        for (let index = 0; index < docIds.length; index += 1) byDoc.set(docIds[index]!, decodedValues[index]!);
        valuesByField.set(target.name, byDoc);
        foundTargets.add(fieldNumber);
      } else {
        skipFieldType(metaInput, codecType, info.name);
      }
      fieldNumber = metaInput.readInt32();
    }
    if (metaInput.remaining !== 0) throw new Error(`Lucene doc-values metadata [${metaName}] contains trailing data`);
    for (const field of group.fields) {
      if (!foundTargets.has(field.number)) throw new Error(`Lucene doc-values metadata [${metaName}] is missing field [${field.name}]`);
    }
  }
  return valuesByField;
}
