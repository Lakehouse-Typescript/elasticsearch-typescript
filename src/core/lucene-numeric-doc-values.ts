import { LuceneFileInput, verifyLuceneFooter, verifyLuceneFooterTrailer } from "./lucene-binary.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneFieldInfo, LuceneSegmentFieldInfos } from "./lucene-field-info.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";

const FOOTER_LENGTH = 16;
const MAX_METADATA_BYTES = 64 * 1024 * 1024;
const MAX_NUMERIC_VALUES = 2_147_483_647;
const MAX_VALUE_BYTES = 512 * 1024 * 1024;
const DIRECT_WRITER_BITS_PER_VALUE = new Set([1, 2, 4, 8, 12, 16, 20, 24, 28, 32, 40, 48, 56, 64]);
const TARGET_FIELDS = new Set(["_seq_no", "_primary_term", "_version", "_tombstone"]);
const CODEC_TYPE_TO_FIELD_INFO_TYPE = [1, 2, 3, 5, 4];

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
    || !Number.isSafeInteger(blockShift) || blockShift < 2 || blockShift > 22) {
    throw new Error(`Lucene doc-values [${label}] has invalid monotonic dimensions`);
  }
  const blocks = Math.ceil(valueCount / 2 ** blockShift);
  input.skip(blocks * 21);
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

function readNumericEntry(input: LuceneFileInput, label: string): NumericEntry {
  const docsWithFieldOffset = input.readInt64();
  const docsWithFieldLength = input.readInt64();
  const jumpTableEntryCount = input.readBytes(2).readInt16BE(0);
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
    const block = input.readBytes(2).readUInt16BE(0);
    const count = input.readBytes(2).readUInt16BE(0) + 1;
    if (block < previousBlock) throw new Error(`Lucene doc-values [${label}] blocks are not ordered`);

    if (block === 0x7fff && count === 1) {
      const onlyDoc = input.readBytes(2).readUInt16BE(0);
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
        const lower = input.readBytes(2).readUInt16BE(0);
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
        const word = bitSet.readBigUInt64BE(Math.floor(lower / 64) * 8);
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
