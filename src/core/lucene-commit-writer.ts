import { randomBytes } from "node:crypto";
import { indexedSource } from "./indexed-source.js";
import { zstdCompressSync } from "node:zlib";
import { analyzedTokens } from "./analysis.js";
import { ownValue } from "./safe-path.js";
import type { CcrRestoreFileMetadata } from "./ccr-restore-transport.js";
import type { StoredDocument } from "./types.js";
import { sourceWithoutRankVectorValues } from "./rank-vector-storage.js";

const CODEC_MAGIC = 0x3fd76c17;
const FOOTER_MAGIC = (~CODEC_MAGIC) >>> 0;
const SEGMENTS_FORMAT_VERSION = 10;
const INDEX_CREATED_VERSION_MAJOR = 10;
const LUCENE_VERSION = "10.5.2";
const COMMIT_GENERATION = 1;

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

function encodeVInt(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new RangeError("Lucene VInt must be a non-negative signed 32-bit integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  while ((remaining & ~0x7f) !== 0) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining >>>= 7;
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function encodeVLong(value: number | bigint): Buffer {
  const encoded = typeof value === "bigint" ? value : BigInt(value);
  if ((typeof value === "number" && !Number.isSafeInteger(value)) || encoded < 0n) {
    throw new RangeError("Lucene VLong must be a non-negative safe integer");
  }
  let remaining = encoded;
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeVInt(bytes.length), bytes]);
}

function encodeInt32(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32BE(value);
  return bytes;
}

function encodeLong(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(value);
  return bytes;
}

function crc32(bytes: Buffer): number {
  let value = 0xffff_ffff;
  for (const byte of bytes) value = CRC32_TABLE[(value ^ byte) & 0xff]! ^ (value >>> 8);
  return (value ^ 0xffff_ffff) >>> 0;
}

function encodeSegmentsHeader(id: Buffer): Buffer {
  const codec = Buffer.from("segments", "ascii");
  const suffix = Buffer.from(COMMIT_GENERATION.toString(36), "ascii");
  return Buffer.concat([
    encodeInt32(CODEC_MAGIC),
    encodeVInt(codec.length),
    codec,
    encodeInt32(SEGMENTS_FORMAT_VERSION),
    id,
    Buffer.from([suffix.length]),
    suffix,
  ]);
}

function encodeStringMap(values: Record<string, string>): Buffer {
  const entries = Object.entries(values).sort(([left], [right]) => left.localeCompare(right));
  return Buffer.concat([
    encodeVInt(entries.length),
    ...entries.flatMap(([key, value]) => [encodeString(key), encodeString(value)]),
  ]);
}

export interface LuceneCommitFile extends CcrRestoreFileMetadata {
  content: Buffer;
}

export interface LuceneCommitWriterResult {
  file: LuceneCommitFile;
  generation: number;
}

export interface LuceneStoredDocument {
  id: string;
  source: Record<string, unknown>;
  rankVectorValues?: StoredDocument["rankVectorValues"];
  version: number;
  seqNo: number;
  primaryTerm: number;
  routing?: string;
}

export interface LuceneStoredSegmentWriterResult {
  files: LuceneCommitFile[];
  generation: number;
  numDocs: number;
}

const STORED_FIELDS_CHUNK_SIZE = 81_920;
const STORED_FIELDS_MAX_DOCS_PER_CHUNK = 127;
const DIRECT_MONOTONIC_BLOCK_SHIFT = 10;
const DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT = 16;
const DOC_VALUES_SUFFIX = "Lucene90_0";
const SEGMENT_NAME = "_0";
const POSTINGS_FORMAT_NAME = "Lucene104";
const POSTINGS_BLOCK_SIZE = 256;
const POSTINGS_LEVEL1_BLOCKS = 32;
const POSTINGS_LEVEL1_MASK = POSTINGS_BLOCK_SIZE * POSTINGS_LEVEL1_BLOCKS - 1;
const DOC_VALUES_TERMS_BLOCK_SHIFT = 6;
const DOC_VALUES_REVERSE_INDEX_SHIFT = 10;

interface LucenePostingField {
  name: string;
  indexOptions: 1 | 2 | 3;
  terms: Map<string, Map<number, LucenePosting>>;
  documents: Set<number>;
}

interface LuceneSortedDocValuesField {
  name: string;
  valuesByDocument: Map<number, Set<string>>;
}

interface LucenePosting {
  frequency: number;
  positions: number[];
}

interface LucenePostingTermState {
  docStartFP: number;
  singletonDocID: number;
  posStartFP: number;
}

function encodeInt32LittleEndian(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32LE(value);
  return bytes;
}

function encodeInt16LittleEndian(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(2);
  bytes.writeInt16LE(value);
  return bytes;
}

function encodeLongLittleEndian(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64LE(value);
  return bytes;
}

function encodeUnsignedLongLittleEndian(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigUInt64LE(BigInt.asUintN(64, value));
  return bytes;
}

function encodeIndexHeader(codecName: string, version: number, id: Buffer, suffix = ""): Buffer {
  const codec = Buffer.from(codecName, "ascii");
  const suffixBytes = Buffer.from(suffix, "ascii");
  if (codec.length === 0 || codec.length >= 128 || suffixBytes.length >= 256 || id.length !== 16) {
    throw new RangeError("Lucene index header contains invalid codec, suffix, or ID data");
  }
  return Buffer.concat([
    encodeInt32(CODEC_MAGIC),
    encodeVInt(codec.length),
    codec,
    encodeInt32(version),
    id,
    Buffer.from([suffixBytes.length]),
    suffixBytes,
  ]);
}

function encodeLuceneFooter(body: Buffer): { content: Buffer; checksum: number } {
  const footerPrefix = Buffer.allocUnsafe(8);
  footerPrefix.writeUInt32BE(FOOTER_MAGIC, 0);
  footerPrefix.writeUInt32BE(0, 4);
  const checksummed = Buffer.concat([body, footerPrefix]);
  const checksum = crc32(checksummed);
  const footerChecksum = Buffer.allocUnsafe(8);
  footerChecksum.writeBigUInt64BE(BigInt(checksum));
  return { content: Buffer.concat([checksummed, footerChecksum]), checksum };
}

function luceneFile(
  name: string,
  body: Buffer,
  writerUuid: Buffer,
): LuceneCommitFile {
  const { content, checksum } = encodeLuceneFooter(body);
  return {
    name,
    length: content.length,
    checksum: checksum.toString(36),
    writtenBy: LUCENE_VERSION,
    hash: Buffer.from(content),
    writerUuid: Buffer.from(writerUuid),
    content,
  };
}

function encodeStringSet(values: Iterable<string>): Buffer {
  const sorted = [...values].sort((left, right) => left.localeCompare(right));
  return Buffer.concat([encodeVInt(sorted.length), ...sorted.map(encodeString)]);
}

function unsignedBitsRequired(value: bigint): number {
  if (value < 0n) throw new RangeError("Lucene packed values must be non-negative");
  let bits = 0;
  while (value !== 0n) {
    bits += 1;
    value >>= 1n;
  }
  return bits;
}

function encodePackedUnsigned(values: bigint[], bitsPerValue: number): Buffer {
  if (bitsPerValue === 0) return Buffer.alloc(0);
  if (!Number.isSafeInteger(bitsPerValue) || bitsPerValue < 1 || bitsPerValue > 64) {
    throw new RangeError(`Lucene packed values use an unsupported bit width [${bitsPerValue}]`);
  }
  const bytes = Buffer.alloc(Math.ceil(values.length * bitsPerValue / 8));
  let bitPosition = 0;
  for (const value of values) {
    if (value < 0n || value >= (1n << BigInt(bitsPerValue))) {
      throw new RangeError("Lucene packed value exceeds its bit width");
    }
    for (let bit = 0; bit < bitsPerValue; bit += 1) {
      if (((value >> BigInt(bit)) & 1n) === 1n) {
        const bytePosition = Math.floor(bitPosition / 8);
        bytes[bytePosition] = bytes[bytePosition]! | (1 << (bitPosition & 7));
      }
      bitPosition += 1;
    }
  }
  return bytes;
}

const DIRECT_WRITER_BITS = [1, 2, 4, 8, 12, 16, 20, 24, 28, 32, 40, 48, 56, 64] as const;

function directWriterBitsRequired(maximum: bigint): number {
  const required = Math.max(1, unsignedBitsRequired(maximum));
  const supported = DIRECT_WRITER_BITS.find((bits) => bits >= required);
  if (supported === undefined) throw new RangeError("Lucene packed value requires more than 64 bits");
  return supported;
}

function directWriterPaddingBytes(bitsPerValue: number): number {
  const storageBits = bitsPerValue > 32 ? 64 : bitsPerValue > 16 ? 32 : bitsPerValue > 8 ? 16 : bitsPerValue;
  return storageBits === bitsPerValue ? 0 : Math.ceil((storageBits - bitsPerValue) / 8);
}

function encodeDirectPacked(values: bigint[], bitsPerValue: number): Buffer {
  if (bitsPerValue === 0) return Buffer.alloc(0);
  const packed = encodePackedUnsigned(values, bitsPerValue);
  const padding = directWriterPaddingBytes(bitsPerValue);
  return padding === 0 ? packed : Buffer.concat([packed, Buffer.alloc(padding)]);
}

function encodeDirectMonotonic(
  values: number[],
  blockShift = DIRECT_MONOTONIC_BLOCK_SHIFT,
): { metadata: Buffer; data: Buffer } {
  if (values.length < 1 || values.length > 2_147_483_648) {
    throw new RangeError("Lucene direct-monotonic values have an invalid count");
  }
  if (!Number.isSafeInteger(blockShift) || blockShift < 1 || blockShift > 30) {
    throw new RangeError("Lucene direct-monotonic values have an invalid block shift");
  }
  if (values.some((value, index) => !Number.isSafeInteger(value) || value < 0 || (index > 0 && value < values[index - 1]!))) {
    throw new RangeError("Lucene direct-monotonic values must be non-negative and ordered");
  }

  const metadata: Buffer[] = [];
  const data: Buffer[] = [];
  let dataOffset = 0;
  const blockSize = 2 ** blockShift;
  for (let start = 0; start < values.length; start += blockSize) {
    const blockValues = values.slice(start, Math.min(values.length, start + blockSize));
    const average = Math.fround(
      (blockValues[blockValues.length - 1]! - blockValues[0]!) / Math.max(1, blockValues.length - 1),
    );
    const offsets = blockValues.map((value, index) => BigInt(value) - BigInt(Math.trunc(Math.fround(average * index))));
    const minimum = offsets.reduce((current, value) => value < current ? value : current, offsets[0]!);
    const deltas = offsets.map((value) => value - minimum);
    const maximumDelta = deltas.reduce((current, value) => current | value, 0n);
    const bitsPerValue = maximumDelta === 0n ? 0 : directWriterBitsRequired(maximumDelta);
    const packed = encodeDirectPacked(deltas, bitsPerValue);
    const averageBytes = Buffer.allocUnsafe(4);
    averageBytes.writeFloatLE(average);
    metadata.push(
      encodeLongLittleEndian(minimum),
      averageBytes,
      encodeLongLittleEndian(BigInt(dataOffset)),
      Buffer.from([bitsPerValue]),
    );
    data.push(packed);
    dataOffset += packed.length;
  }
  return { metadata: Buffer.concat(metadata), data: Buffer.concat(data) };
}

function encodeStoredFieldsInts(values: number[]): Buffer {
  if (values.length === 0) return Buffer.alloc(0);
  if (values.some((value) => !Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff)) {
    throw new RangeError("Lucene stored-field integer is outside the supported range");
  }
  if (values.length === 1) return encodeVInt(values[0]!);
  if (values.every((value) => value === values[0])) {
    return Buffer.concat([Buffer.from([0]), encodeVInt(values[0]!)]);
  }
  const maximumBits = values.reduce((current, value) => current | value, 0);
  if (maximumBits <= 0xff) {
    return Buffer.concat([Buffer.from([8]), Buffer.from(values)]);
  }
  if (maximumBits <= 0xffff) {
    return Buffer.concat([Buffer.from([16]), ...values.map(encodeInt16LittleEndian)]);
  }
  return Buffer.concat([Buffer.from([32]), ...values.map(encodeInt32LittleEndian)]);
}

function encodeLz4LiteralBlock(bytes: Buffer): Buffer {
  if (bytes.length === 0) return Buffer.from([0]);
  const literalPrefix: number[] = [];
  const literalNibble = Math.min(bytes.length, 15);
  if (bytes.length >= 15) {
    let remaining = bytes.length - 15;
    while (remaining >= 255) {
      literalPrefix.push(255);
      remaining -= 255;
    }
    literalPrefix.push(remaining);
  }
  return Buffer.concat([Buffer.from([(literalNibble << 4)]), Buffer.from(literalPrefix), bytes]);
}

function compressLz4WithDictionary(bytes: Buffer): Buffer {
  const dictionaryBlock = Buffer.from([0]);
  const compressed = encodeLz4LiteralBlock(bytes);
  return Buffer.concat([
    encodeVInt(0),
    encodeVInt(Math.max(1, bytes.length)),
    encodeVInt(dictionaryBlock.length),
    encodeVInt(compressed.length),
    dictionaryBlock,
    compressed,
  ]);
}

function encodeStoredDocument(document: LuceneStoredDocument, fieldNumbers: Map<string, number>): Buffer {
  const idNumber = fieldNumbers.get("_id")!;
  const sourceNumber = fieldNumbers.get("_source")!;
  const fields: Buffer[] = [];
  const encodedId = Buffer.concat([Buffer.from([0xff]), Buffer.from(document.id, "utf8")]);
  const source = Buffer.from(JSON.stringify(sourceWithoutRankVectorValues(document.source, document.rankVectorValues)), "utf8");
  fields.push(encodeVLong(BigInt((idNumber << STORED_FIELD_TYPE_BITS) | STORED_FIELD_BINARY)));
  fields.push(encodeVInt(encodedId.length), encodedId);
  fields.push(encodeVLong(BigInt((sourceNumber << STORED_FIELD_TYPE_BITS) | STORED_FIELD_BINARY)));
  fields.push(encodeVInt(source.length), source);
  if (document.rankVectorValues && Object.keys(document.rankVectorValues).length > 0) {
    const rankVectorValuesNumber = fieldNumbers.get("_rank_vector_values");
    if (rankVectorValuesNumber === undefined) throw new Error("Lucene stored document has rank vectors without a rank-vector field");
    const rankVectorValues = Buffer.from(JSON.stringify(document.rankVectorValues), "utf8");
    fields.push(encodeVLong(BigInt((rankVectorValuesNumber << STORED_FIELD_TYPE_BITS) | STORED_FIELD_BINARY)));
    fields.push(encodeVInt(rankVectorValues.length), rankVectorValues);
  }
  if (document.routing !== undefined) {
    const routingNumber = fieldNumbers.get("_routing");
    if (routingNumber === undefined) throw new Error("Lucene stored document has routing without a routing field");
    fields.push(encodeVLong(BigInt(routingNumber << STORED_FIELD_TYPE_BITS)));
    fields.push(encodeString(document.routing));
  }
  return Buffer.concat(fields);
}

const STORED_FIELD_TYPE_BITS = 3;
const STORED_FIELD_BINARY = 1;

function writeStoredFieldsFiles(
  documents: LuceneStoredDocument[],
  id: Buffer,
  storedFieldsMode: "BEST_SPEED" | "BEST_COMPRESSION",
): {
  dataFile: LuceneCommitFile;
  indexFile: LuceneCommitFile;
  metadataFile: LuceneCommitFile;
} {
  const fieldNames = ["_id", "_source", "_seq_no", "_primary_term", "_version"];
  if (documents.some((document) => document.routing !== undefined)) fieldNames.push("_routing");
  if (documents.some((document) => document.rankVectorValues && Object.keys(document.rankVectorValues).length > 0)) {
    fieldNames.push("_rank_vector_values");
  }
  const fieldNumbers = new Map(fieldNames.map((name, index) => [name, index]));
  const chunks: Array<{
    docBase: number;
    documents: LuceneStoredDocument[];
    raw: Buffer;
    startPointer: number;
    payloadLength: number;
    dirty: boolean;
  }> = [];
  let group: LuceneStoredDocument[] = [];
  let groupBytes: Buffer[] = [];
  let groupLength = 0;
  let docBase = 0;
  const flushGroup = (dirty: boolean): void => {
    if (group.length === 0) return;
    chunks.push({ docBase, documents: group, raw: Buffer.concat(groupBytes), startPointer: 0, payloadLength: 0, dirty });
    docBase += group.length;
    group = [];
    groupBytes = [];
    groupLength = 0;
  };
  for (const document of documents) {
    const serialized = encodeStoredDocument(document, fieldNumbers);
    group.push(document);
    groupBytes.push(serialized);
    groupLength += serialized.length;
    if (group.length >= STORED_FIELDS_MAX_DOCS_PER_CHUNK || groupLength >= STORED_FIELDS_CHUNK_SIZE) flushGroup(false);
  }
  flushGroup(true);

  const dataHeader = encodeIndexHeader(
    storedFieldsMode === "BEST_COMPRESSION" ? "ZstdStoredFields814" : "Lucene90StoredFieldsFastData",
    1,
    id,
  );
  const compressBlock = (raw: Buffer): Buffer => {
    if (storedFieldsMode === "BEST_SPEED") return compressLz4WithDictionary(raw);
    const compressed = zstdCompressSync(raw);
    return Buffer.concat([encodeVInt(compressed.length), compressed]);
  };
  const chunkPayloads = chunks.map((chunk, index) => {
    chunk.startPointer = dataHeader.length + chunks.slice(0, index).reduce((length, previous) => length + previous.payloadLength!, 0);
    const fieldCounts = chunk.documents.map((document) => 2
      + (document.routing === undefined ? 0 : 1)
      + (document.rankVectorValues && Object.keys(document.rankVectorValues).length > 0 ? 1 : 0));
    const fieldLengths = chunk.documents.map((document) => encodeStoredDocument(document, fieldNumbers).length);
    const sliced = chunk.raw.length >= 2 * STORED_FIELDS_CHUNK_SIZE;
    const chunkHeader = Buffer.concat([
      encodeVInt(chunk.docBase),
      encodeVInt((chunk.documents.length << 2) | (chunk.dirty ? 2 : 0) | (sliced ? 1 : 0)),
      encodeStoredFieldsInts(fieldCounts),
      encodeStoredFieldsInts(fieldLengths),
    ]);
    const compressed = sliced
      ? Buffer.concat(Array.from({ length: Math.ceil(chunk.raw.length / STORED_FIELDS_CHUNK_SIZE) }, (_, part) =>
        compressBlock(chunk.raw.subarray(part * STORED_FIELDS_CHUNK_SIZE, Math.min(chunk.raw.length, (part + 1) * STORED_FIELDS_CHUNK_SIZE)))))
      : compressBlock(chunk.raw);
    const payload = Buffer.concat([chunkHeader, compressed]);
    chunk.payloadLength = payload.length;
    return payload;
  });
  const dataBody = Buffer.concat([dataHeader, ...chunkPayloads]);
  const dataFilename = `${SEGMENT_NAME}.fdt`;

  const chunkDocIds = [0];
  const chunkStartPointers = chunks.map((chunk) => chunk.startPointer);
  for (const chunk of chunks) chunkDocIds.push(chunkDocIds[chunkDocIds.length - 1]! + chunk.documents.length);
  chunkStartPointers.push(dataBody.length);
  const docIdsStartPointer = encodeIndexHeader("Lucene90FieldsIndexIdx", 0, id).length;
  const docIds = encodeDirectMonotonic(chunkDocIds);
  const startPointers = encodeDirectMonotonic(chunkStartPointers);
  const indexHeader = encodeIndexHeader("Lucene90FieldsIndexIdx", 0, id);
  const indexBody = Buffer.concat([indexHeader, docIds.data, startPointers.data]);
  const indexFilename = `${SEGMENT_NAME}.fdx`;
  const metadataFilename = `${SEGMENT_NAME}.fdm`;
  const dirtyChunks = chunks.filter((chunk) => chunk.dirty);
  const metadataBody = Buffer.concat([
    encodeIndexHeader("Lucene90FieldsIndexMeta", 1, id),
    encodeVInt(STORED_FIELDS_CHUNK_SIZE),
    encodeInt32LittleEndian(documents.length),
    encodeInt32LittleEndian(DIRECT_MONOTONIC_BLOCK_SHIFT),
    encodeInt32LittleEndian(chunkDocIds.length),
    encodeLongLittleEndian(BigInt(docIdsStartPointer)),
    docIds.metadata,
    encodeLongLittleEndian(BigInt(docIdsStartPointer + docIds.data.length)),
    startPointers.metadata,
    encodeLongLittleEndian(BigInt(docIdsStartPointer + docIds.data.length + startPointers.data.length)),
    encodeLongLittleEndian(BigInt(dataBody.length)),
    encodeVLong(BigInt(chunks.length)),
    encodeVLong(dirtyChunks.length),
    encodeVLong(dirtyChunks.reduce((count, chunk) => count + chunk.documents.length, 0)),
  ]);
  return {
    dataFile: luceneFile(dataFilename, dataBody, id),
    indexFile: luceneFile(indexFilename, indexBody, id),
    metadataFile: luceneFile(metadataFilename, metadataBody, id),
  };
}

function gcd(left: bigint, right: bigint): bigint {
  let a = left < 0n ? -left : left;
  let b = right < 0n ? -right : right;
  while (b !== 0n) [a, b] = [b, a % b];
  return a;
}

function encodeNumericDocValuesField(fieldNumber: number, values: bigint[], dataOffset: number): {
  metadata: Buffer;
  values: Buffer;
} {
  if (values.length === 0 || values.some((value) => value < 0n)) {
    throw new RangeError("Lucene numeric document values must be non-empty and non-negative");
  }
  let minimum = values[0]!;
  let maximum = minimum;
  let divisor = 0n;
  const unique = new Set<bigint>();
  for (const value of values) {
    if (value < minimum) minimum = value;
    if (value > maximum) maximum = value;
    divisor = gcd(divisor, value - values[0]!);
    unique.add(value);
  }

  let table: bigint[] | undefined;
  let storedMinimum = minimum;
  let storedDivisor = divisor;
  let encodedValues: bigint[];
  let bitsPerValue = 0;
  if (minimum === maximum) {
    encodedValues = [];
  } else {
    const range = (maximum - minimum) / divisor;
    const sortedUnique = [...unique].sort((left, right) => left < right ? -1 : left > right ? 1 : 0);
    const tableBits = directWriterBitsRequired(BigInt(sortedUnique.length - 1));
    const rangeBits = directWriterBitsRequired(range);
    if (sortedUnique.length > 1 && sortedUnique.length <= 256 && tableBits < rangeBits) {
      table = sortedUnique;
      storedMinimum = 0n;
      storedDivisor = 1n;
      const ordinals = new Map(table.map((value, index) => [value, BigInt(index)]));
      encodedValues = values.map((value) => ordinals.get(value)!);
      bitsPerValue = tableBits;
    } else {
      encodedValues = values.map((value) => (value - minimum) / divisor);
      bitsPerValue = directWriterBitsRequired(range);
    }
  }

  const packed = bitsPerValue === 0 ? Buffer.alloc(0) : encodeDirectPacked(encodedValues, bitsPerValue);
  const tableBytes = table ? Buffer.concat([encodeInt32LittleEndian(table.length), ...table.map(encodeLongLittleEndian)])
    : encodeInt32LittleEndian(-1);
  const metadata = Buffer.concat([
    encodeInt32LittleEndian(fieldNumber),
    Buffer.from([0]),
    encodeLongLittleEndian(-1n),
    encodeLongLittleEndian(0n),
    encodeInt16LittleEndian(-1),
    Buffer.from([0xff]),
    encodeLongLittleEndian(BigInt(values.length)),
    tableBytes,
    Buffer.from([bitsPerValue]),
    encodeLongLittleEndian(storedMinimum),
    encodeLongLittleEndian(storedDivisor),
    encodeLongLittleEndian(BigInt(dataOffset)),
    encodeLongLittleEndian(BigInt(packed.length)),
    encodeLongLittleEndian(-1n),
  ]);
  return { metadata, values: packed };
}

function encodeLuceneIndexedDocIds(documentIds: number[]): { bytes: Buffer; jumpTableEntryCount: number } {
  if (documentIds.length === 0 || documentIds.some((documentId, index) =>
    !Number.isSafeInteger(documentId) || documentId < 0 || documentId >= 0x7fff_ffff
      || (index > 0 && documentId <= documentIds[index - 1]!))) {
    throw new RangeError("Lucene sorted document values require increasing document IDs");
  }

  const documentsByBlock = new Map<number, number[]>();
  for (const documentId of documentIds) {
    const block = documentId >>> 16;
    const documents = documentsByBlock.get(block) ?? [];
    documents.push(documentId);
    documentsByBlock.set(block, documents);
  }

  const parts: Buffer[] = [];
  const jumps: number[] = [];
  let byteLength = 0;
  let totalCardinality = 0;
  let lastBlock = 0;
  const addJumps = (offset: number, index: number, startBlock: number, endBlock: number): void => {
    for (let block = startBlock; block < endBlock; block += 1) jumps.push(index, offset);
  };
  const append = (bytes: Buffer): void => {
    parts.push(bytes);
    byteLength += bytes.length;
  };
  const appendBlockHeader = (block: number, cardinality: number): void => {
    const header = Buffer.allocUnsafe(4);
    header.writeUInt16LE(block);
    header.writeUInt16LE(cardinality - 1, 2);
    append(header);
  };

  for (const [block, documents] of documentsByBlock) {
    addJumps(byteLength, totalCardinality, lastBlock, block + 1);
    lastBlock = block + 1;
    appendBlockHeader(block, documents.length);
    if (documents.length <= 4095) {
      const localIds = Buffer.allocUnsafe(documents.length * 2);
      documents.forEach((documentId, index) => localIds.writeUInt16LE(documentId & 0xffff, index * 2));
      append(localIds);
    } else if (documents.length < 65_536) {
      const words = Array.from({ length: 1024 }, () => 0n);
      for (const documentId of documents) {
        const localId = documentId & 0xffff;
        const word = localId >>> 6;
        words[word] = words[word]! | (1n << BigInt(localId & 63));
      }
      const rank = Buffer.alloc(256);
      let cardinalityBeforeWord = 0;
      for (let word = 0; word < words.length; word += 1) {
        if ((word & 7) === 0) rank.writeUInt16BE(cardinalityBeforeWord, (word >>> 3) * 2);
        let bits = words[word]!;
        while (bits !== 0n) {
          bits &= bits - 1n;
          cardinalityBeforeWord += 1;
        }
      }
      append(rank);
      append(Buffer.concat(words.map(encodeUnsignedLongLittleEndian)));
    }
    totalCardinality += documents.length;
  }

  addJumps(byteLength, totalCardinality, lastBlock, lastBlock + 1);
  appendBlockHeader(0x7fff, 1);
  const sentinel = Buffer.allocUnsafe(2);
  sentinel.writeUInt16LE(0xffff);
  append(sentinel);

  const blockCount = lastBlock + 1;
  const jumpTableEntryCount = blockCount === 2 ? -1 : blockCount;
  if (jumpTableEntryCount > 0) {
    if (jumps.length !== jumpTableEntryCount * 2) {
      throw new Error("Lucene sorted document-value jump table has an invalid length");
    }
    for (const value of jumps) {
      if (value < 0 || value > 0x7fff_ffff) throw new RangeError("Lucene sorted document-value jump table exceeds signed int range");
    }
    append(Buffer.concat(jumps.map(encodeInt32LittleEndian)));
  }
  return { bytes: Buffer.concat(parts), jumpTableEntryCount };
}

function commonLuceneTermPrefix(left: Buffer, right: Buffer): number {
  const maximum = Math.min(left.length, right.length);
  let prefix = 0;
  while (prefix < maximum && left[prefix] === right[prefix]) prefix += 1;
  return prefix;
}

function encodeLuceneSortedSetDocValuesField(
  fieldNumber: number,
  valuesByDocument: Map<number, Set<string>>,
  maxDoc: number,
  dataOffset: number,
): { metadata: Buffer; data: Buffer } {
  const terms = [...new Set([...valuesByDocument.values()].flatMap((values) => [...values]))]
    .sort(compareLuceneTerms)
    .map((term) => Buffer.from(term, "utf8"));
  if (terms.length === 0) throw new RangeError("Lucene sorted-set document values require at least one term");
  const ordByTerm = new Map(terms.map((term, ordinal) => [term.toString("utf8"), ordinal]));
  const documentIds = [...valuesByDocument.keys()].sort((left, right) => left - right);
  if (documentIds.some((documentId) => documentId >= maxDoc)) {
    throw new RangeError("Lucene sorted-set document values refer to a document outside the segment");
  }
  const ordinalsByDocument = documentIds.map((documentId) => [...valuesByDocument.get(documentId)!]
    .map((value) => ordByTerm.get(value)!)
    .sort((left, right) => left - right));
  const multiValued = ordinalsByDocument.some((ordinals) => ordinals.length > 1);
  const flattenedOrdinals = ordinalsByDocument.flat();
  const maxOrdinal = terms.length - 1;
  const bitsPerValue = maxOrdinal === 0 ? 0 : directWriterBitsRequired(BigInt(maxOrdinal));
  const packedOrdinals = encodeDirectPacked(flattenedOrdinals.map(BigInt), bitsPerValue);
  const dataParts: Buffer[] = [];
  let dataLength = dataOffset;
  const appendData = (bytes: Buffer): number => {
    const start = dataLength;
    if (bytes.length > 0) dataParts.push(bytes);
    dataLength += bytes.length;
    return start;
  };

  let docsWithFieldOffset = -1n;
  let docsWithFieldLength = 0n;
  let jumpTableEntryCount = -1;
  let denseRankPower = -1;
  if (documentIds.length !== maxDoc) {
    const encodedDocs = encodeLuceneIndexedDocIds(documentIds);
    docsWithFieldOffset = BigInt(dataLength);
    docsWithFieldLength = BigInt(encodedDocs.bytes.length);
    jumpTableEntryCount = encodedDocs.jumpTableEntryCount;
    denseRankPower = 9;
    appendData(encodedDocs.bytes);
  }

  const valuesOffset = dataLength;
  appendData(packedOrdinals);
  let valuesAddresses: { metadata: Buffer; data: Buffer } | undefined;
  if (multiValued) {
    const cumulativeValues = [0];
    let count = 0;
    for (const ordinals of ordinalsByDocument) {
      count += ordinals.length;
      cumulativeValues.push(count);
    }
    valuesAddresses = encodeDirectMonotonic(cumulativeValues, DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT);
  }

  const metadataParts: Buffer[] = [
    encodeInt32LittleEndian(fieldNumber),
    Buffer.from([3, multiValued ? 1 : 0]),
    encodeLongLittleEndian(docsWithFieldOffset),
    encodeLongLittleEndian(docsWithFieldLength),
    encodeInt16LittleEndian(jumpTableEntryCount),
    Buffer.from([denseRankPower & 0xff]),
    encodeLongLittleEndian(BigInt(flattenedOrdinals.length)),
    encodeInt32LittleEndian(-1),
    Buffer.from([bitsPerValue]),
    encodeLongLittleEndian(0n),
    encodeLongLittleEndian(maxOrdinal === 0 ? 0n : 1n),
    encodeLongLittleEndian(BigInt(valuesOffset)),
    encodeLongLittleEndian(BigInt(packedOrdinals.length)),
    encodeLongLittleEndian(-1n),
  ];

  if (multiValued) {
    metadataParts.push(encodeInt32LittleEndian(documentIds.length));
    if (flattenedOrdinals.length > documentIds.length) {
      const addresses = valuesAddresses!;
      const addressStart = appendData(addresses.data);
      metadataParts.push(
        encodeLongLittleEndian(BigInt(addressStart)),
        encodeVInt(DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT),
        addresses.metadata,
        encodeLongLittleEndian(BigInt(addresses.data.length)),
      );
    }
  }

  const dictionaryDataStart = dataLength;
  const dictionaryAddresses: number[] = [];
  const dictionaryDataParts: Buffer[] = [];
  let dictionaryDataLength = 0;
  let maximumTermLength = 0;
  let maximumUncompressedBlockLength = 0;
  const termsPerBlock = 1 << DOC_VALUES_TERMS_BLOCK_SHIFT;
  for (let start = 0; start < terms.length; start += termsPerBlock) {
    const block = terms.slice(start, Math.min(terms.length, start + termsPerBlock));
    dictionaryAddresses.push(dictionaryDataLength);
    const firstTerm = block[0]!;
    const firstTermData = Buffer.concat([encodeVInt(firstTerm.length), firstTerm]);
    const compressedTerms: Buffer[] = [];
    let previous = firstTerm;
    for (const term of block.slice(1)) {
      const prefixLength = commonLuceneTermPrefix(previous, term);
      const suffix = term.subarray(prefixLength);
      if (suffix.length === 0) throw new Error("Lucene sorted-set terms contain duplicates");
      const header = Buffer.from([
        Math.min(prefixLength, 15) | (Math.min(15, suffix.length - 1) << 4),
      ]);
      if (prefixLength >= 15) compressedTerms.push(encodeVInt(prefixLength - 15));
      if (suffix.length >= 16) compressedTerms.push(encodeVInt(suffix.length - 16));
      compressedTerms.push(header, suffix);
      maximumTermLength = Math.max(maximumTermLength, term.length);
      previous = term;
    }
    maximumTermLength = Math.max(maximumTermLength, firstTerm.length);
    const uncompressed = Buffer.concat(compressedTerms);
    maximumUncompressedBlockLength = Math.max(maximumUncompressedBlockLength, uncompressed.length);
    const compressed = Buffer.concat([encodeVInt(uncompressed.length), encodeLz4LiteralBlock(uncompressed)]);
    dictionaryDataParts.push(firstTermData, compressed);
    dictionaryDataLength += firstTermData.length + compressed.length;
  }
  appendData(Buffer.concat(dictionaryDataParts));
  const dictionaryAddressesEncoding = encodeDirectMonotonic(
    dictionaryAddresses,
    DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT,
  );
  const dictionaryAddressesStart = appendData(dictionaryAddressesEncoding.data);

  const reverseIndexShift = DOC_VALUES_REVERSE_INDEX_SHIFT;
  const reverseIndexAddresses: number[] = [];
  const reverseIndexDataParts: Buffer[] = [];
  let reverseIndexDataLength = 0;
  for (let ordinal = 0; ordinal < terms.length; ordinal += 1) {
    if ((ordinal & ((1 << reverseIndexShift) - 1)) === 0) {
      reverseIndexAddresses.push(reverseIndexDataLength);
      if (ordinal > 0) {
        const previous = terms[ordinal - 1]!;
        const current = terms[ordinal]!;
        const sortKeyLength = commonLuceneTermPrefix(previous, current) + 1;
        const sortKey = current.subarray(0, sortKeyLength);
        reverseIndexDataParts.push(sortKey);
        reverseIndexDataLength += sortKey.length;
      }
    }
  }
  reverseIndexAddresses.push(reverseIndexDataLength);
  const reverseIndexData = Buffer.concat(reverseIndexDataParts);
  const reverseIndexDataStart = appendData(reverseIndexData);
  const reverseIndexAddressEncoding = encodeDirectMonotonic(
    reverseIndexAddresses,
    DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT,
  );
  const reverseIndexAddressesStart = appendData(reverseIndexAddressEncoding.data);

  metadataParts.push(
    encodeVLong(BigInt(terms.length)),
    encodeInt32LittleEndian(DOC_VALUES_DIRECT_MONOTONIC_BLOCK_SHIFT),
    dictionaryAddressesEncoding.metadata,
    encodeInt32LittleEndian(maximumTermLength),
    encodeInt32LittleEndian(maximumUncompressedBlockLength),
    encodeLongLittleEndian(BigInt(dictionaryDataStart)),
    encodeLongLittleEndian(BigInt(dictionaryDataLength)),
    encodeLongLittleEndian(BigInt(dictionaryAddressesStart)),
    encodeLongLittleEndian(BigInt(dictionaryAddressesEncoding.data.length)),
    encodeInt32LittleEndian(reverseIndexShift),
    reverseIndexAddressEncoding.metadata,
    encodeLongLittleEndian(BigInt(reverseIndexDataStart)),
    encodeLongLittleEndian(BigInt(reverseIndexData.length)),
    encodeLongLittleEndian(BigInt(reverseIndexAddressesStart)),
    encodeLongLittleEndian(BigInt(reverseIndexAddressEncoding.data.length)),
  );

  return { metadata: Buffer.concat(metadataParts), data: Buffer.concat(dataParts) };
}

function writeNumericDocValuesFiles(
  documents: LuceneStoredDocument[],
  fieldNumbers: Map<string, number>,
  id: Buffer,
  sortedDocValuesFields: Map<string, LuceneSortedDocValuesField>,
): LuceneCommitFile[] {
  const suffix = DOC_VALUES_SUFFIX;
  const dataHeader = encodeIndexHeader("Lucene90DocValuesData", 2, id, suffix);
  const metadataHeader = encodeIndexHeader("Lucene90DocValuesMetadata", 2, id, suffix);
  const skipHeader = encodeIndexHeader("Lucene90DocValuesSkipIndex", 2, id, suffix);
  const dataParts: Buffer[] = [dataHeader];
  const metadataParts: Buffer[] = [metadataHeader];
  let dataLength = dataHeader.length;

  for (const fieldName of ["_seq_no", "_primary_term", "_version"]) {
    const fieldNumber = fieldNumbers.get(fieldName);
    if (fieldNumber === undefined) throw new Error(`Lucene numeric field [${fieldName}] is missing`);
    const values = documents.map((document) => BigInt(document[fieldName === "_seq_no"
      ? "seqNo"
      : fieldName === "_primary_term" ? "primaryTerm" : "version"]));
    const field = encodeNumericDocValuesField(fieldNumber, values, dataLength);
    metadataParts.push(field.metadata);
    dataParts.push(field.values);
    dataLength += field.values.length;
  }
  for (const [fieldName, field] of sortedDocValuesFields) {
    const fieldNumber = fieldNumbers.get(fieldName);
    if (fieldNumber === undefined) throw new Error(`Lucene sorted field [${fieldName}] is missing`);
    const encoded = encodeLuceneSortedSetDocValuesField(fieldNumber, field.valuesByDocument, documents.length, dataLength);
    metadataParts.push(encoded.metadata);
    dataParts.push(encoded.data);
    dataLength += encoded.data.length;
  }
  metadataParts.push(encodeInt32LittleEndian(-1));

  return [
    luceneFile(`${SEGMENT_NAME}_${suffix}.dvd`, Buffer.concat(dataParts), id),
    luceneFile(`${SEGMENT_NAME}_${suffix}.dvm`, Buffer.concat(metadataParts), id),
    luceneFile(`${SEGMENT_NAME}_${suffix}.dvs`, skipHeader, id),
  ];
}

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function resolveMappedField(
  mappings: Record<string, unknown>,
  path: string,
): { mapping?: Record<string, unknown>; dynamic: boolean } {
  let current = mappings;
  let dynamic = current.dynamic !== false;
  for (const segment of path.split(".")) {
    dynamic = current.dynamic === false ? false : dynamic;
    const properties = objectValue(current.properties) ?? {};
    const child = objectValue(ownValue(properties, segment));
    if (!child) return { dynamic };
    current = child;
  }
  return { mapping: current, dynamic: true };
}

function addLucenePosting(
  field: LucenePostingField,
  term: string,
  documentId: number,
  position?: number,
): void {
  const postings = field.terms.get(term) ?? new Map<number, LucenePosting>();
  const posting = postings.get(documentId) ?? { frequency: 0, positions: [] };
  posting.frequency += 1;
  if (position !== undefined) posting.positions.push(position);
  postings.set(documentId, posting);
  field.terms.set(term, postings);
  field.documents.add(documentId);
}

function addLuceneSortedDocValue(
  fields: Map<string, LuceneSortedDocValuesField>,
  fieldName: string,
  value: string,
  documentId: number,
): void {
  let field = fields.get(fieldName);
  if (!field) {
    field = { name: fieldName, valuesByDocument: new Map() };
    fields.set(fieldName, field);
  }
  const values = field.valuesByDocument.get(documentId) ?? new Set<string>();
  values.add(value);
  field.valuesByDocument.set(documentId, values);
}

function addLuceneMappedValue(
  fields: Map<string, LucenePostingField>,
  docValuesFields: Map<string, LuceneSortedDocValuesField>,
  fieldName: string,
  mapping: Record<string, unknown> | undefined,
  value: unknown,
  documentId: number,
  settings: Record<string, unknown>,
  positionOffsets: Map<string, number>,
): void {
  const type = String(mapping?.type ?? "text");
  if (type === "constant_keyword") {
    const configuredValue = mapping?.value;
    if (configuredValue !== undefined && String(value) !== String(configuredValue)) {
      throw new Error(`Lucene constant_keyword field [${fieldName}] only accepts its configured mapping value`);
    }
    return;
  }
  if (["text", "keyword"].includes(type)) {
    const isText = type === "text";
    const ignoreAbove = Number(mapping?.ignore_above ?? Number.POSITIVE_INFINITY);
    const text = String(value);
    const valueIsAccepted = !Number.isFinite(ignoreAbove) || ignoreAbove < 0 || text.length <= ignoreAbove;
    if (valueIsAccepted && !isText && mapping?.doc_values !== false) {
      addLuceneSortedDocValue(docValuesFields, fieldName, text, documentId);
    }
    if (valueIsAccepted && mapping?.index !== false) {
      const configuredOptions = mapping?.index_options;
      const indexOptions: 1 | 2 | 3 = configuredOptions === "docs" ? 1
        : configuredOptions === "freqs" ? 2
          : isText ? 3 : 1;
      let field = fields.get(fieldName);
      if (!field) {
        field = { name: fieldName, indexOptions, terms: new Map(), documents: new Set() };
        fields.set(fieldName, field);
      }
      const analyzer = String(mapping?.analyzer ?? (isText ? "standard" : "keyword"));
      const tokens = analyzedTokens(text, analyzer, [], settings);
      const basePosition = positionOffsets.get(fieldName) ?? 0;
      for (const token of tokens) {
        addLucenePosting(field, token.token, documentId, indexOptions === 3 ? basePosition + token.position : undefined);
      }
      if (indexOptions === 3 && tokens.length > 0) {
        const positionGap = Number(mapping?.position_increment_gap ?? 100);
        if (!Number.isSafeInteger(positionGap) || positionGap < 0) {
          throw new RangeError(`Lucene text field [${fieldName}] has an invalid position increment gap`);
        }
        positionOffsets.set(fieldName, basePosition + Math.max(...tokens.map((token) => token.position)) + positionGap + 1);
      }
    }
  }

  const multiFields = objectValue(mapping?.fields) ?? {};
  for (const [name, rawMapping] of Object.entries(multiFields)) {
    const multiField = objectValue(rawMapping);
    if (multiField) {
      addLuceneMappedValue(fields, docValuesFields, `${fieldName}.${name}`, multiField, value, documentId, settings, positionOffsets);
    }
  }
}

function collectLucenePostingFields(
  documents: LuceneStoredDocument[],
  mappings: Record<string, unknown>,
  settings: Record<string, unknown>,
): { postings: Map<string, LucenePostingField>; docValues: Map<string, LuceneSortedDocValuesField> } {
  const fields = new Map<string, LucenePostingField>();
  const docValuesFields = new Map<string, LuceneSortedDocValuesField>();
  const idField: LucenePostingField = { name: "_id", indexOptions: 1, terms: new Map(), documents: new Set() };
  fields.set(idField.name, idField);
  documents.forEach((document, documentId) => {
    addLucenePosting(idField, document.id, documentId);
    const positionOffsets = new Map<string, number>();

    const visit = (value: unknown, path: string): void => {
      if (Array.isArray(value)) {
        for (const entry of value) visit(entry, path);
        return;
      }
      if (value !== null && typeof value === "object") {
        for (const [name, entry] of Object.entries(value as Record<string, unknown>)) {
          visit(entry, path ? `${path}.${name}` : name);
        }
        return;
      }
      if (!path || value === null || value === undefined) return;
      const resolved = resolveMappedField(mappings, path);
      if (resolved.mapping) {
        addLuceneMappedValue(fields, docValuesFields, path, resolved.mapping, value, documentId, settings, positionOffsets);
      } else if (resolved.dynamic) {
        addLuceneMappedValue(fields, docValuesFields, path, undefined, value, documentId, settings, positionOffsets);
      }
    };
    visit(indexedSource(document.source, mappings, settings).source, "");
  });
  return { postings: fields, docValues: docValuesFields };
}

function numberBitsRequired(value: number): number {
  return value === 0 ? 0 : 32 - Math.clz32(value);
}

function encodePackedIntegerBlock(values: number[], bitsPerValue: number): Buffer {
  if (values.length !== POSTINGS_BLOCK_SIZE) throw new RangeError("Lucene packed postings blocks contain 256 values");
  if (bitsPerValue === 0) return Buffer.alloc(0);
  if (!Number.isSafeInteger(bitsPerValue) || bitsPerValue < 1 || bitsPerValue > 32) {
    throw new RangeError("Lucene packed postings blocks use between 1 and 32 bits per value");
  }
  if (values.some((value) => !Number.isSafeInteger(value) || value < 0 || numberBitsRequired(value) > bitsPerValue)) {
    throw new RangeError("Lucene packed postings value exceeds its block width");
  }

  const primitiveSize = bitsPerValue <= 8 ? 8 : bitsPerValue <= 16 ? 16 : 32;
  const integers = [...values];
  if (primitiveSize === 8) {
    for (let index = 0; index < POSTINGS_BLOCK_SIZE / 4; index += 1) {
      integers[index] = ((values[index]! << 24)
        | (values[POSTINGS_BLOCK_SIZE / 4 + index]! << 16)
        | (values[POSTINGS_BLOCK_SIZE / 2 + index]! << 8)
        | values[(POSTINGS_BLOCK_SIZE * 3) / 4 + index]!) | 0;
    }
  } else if (primitiveSize === 16) {
    for (let index = 0; index < POSTINGS_BLOCK_SIZE / 2; index += 1) {
      integers[index] = ((values[index]! << 16) | values[POSTINGS_BLOCK_SIZE / 2 + index]!) | 0;
    }
  }

  const mask = (width: number): number => {
    const base = width === 0 ? 0 : width === 32 ? -1 : (1 << width) - 1;
    if (primitiveSize === 8) return (base | (base << 8) | (base << 16) | (base << 24)) | 0;
    if (primitiveSize === 16) return (base | (base << 16)) | 0;
    return base;
  };
  const numIntegers = POSTINGS_BLOCK_SIZE * primitiveSize / 32;
  const integersPerShift = bitsPerValue * 8;
  const packed = new Array<number>(integersPerShift).fill(0);
  let index = 0;
  let shift = primitiveSize - bitsPerValue;
  for (let packedIndex = 0; packedIndex < integersPerShift; packedIndex += 1) {
    packed[packedIndex] = (integers[index++]! << shift) | 0;
  }
  for (shift -= bitsPerValue; shift >= 0; shift -= bitsPerValue) {
    for (let packedIndex = 0; packedIndex < integersPerShift; packedIndex += 1) {
      packed[packedIndex] = (packed[packedIndex]! | (integers[index++]! << shift)) | 0;
    }
  }

  const remainingBitsPerInteger = shift + bitsPerValue;
  const remainingBitMask = mask(remainingBitsPerInteger);
  let packedIndex = 0;
  let remainingBitsPerValue = bitsPerValue;
  while (index < numIntegers) {
    if (remainingBitsPerValue >= remainingBitsPerInteger) {
      remainingBitsPerValue -= remainingBitsPerInteger;
      packed[packedIndex] = (packed[packedIndex]! | ((integers[index]! >>> remainingBitsPerValue) & remainingBitMask)) | 0;
      if (remainingBitsPerValue === 0) {
        index += 1;
        packedIndex += 1;
        remainingBitsPerValue = bitsPerValue;
      }
    } else {
      const firstMask = mask(remainingBitsPerValue);
      const secondMask = mask(remainingBitsPerInteger - remainingBitsPerValue);
      packed[packedIndex] = (packed[packedIndex]! | ((integers[index++]! & firstMask) << (remainingBitsPerInteger - remainingBitsPerValue))) | 0;
      remainingBitsPerValue = bitsPerValue - remainingBitsPerInteger + remainingBitsPerValue;
      packed[packedIndex++] = (packed[packedIndex]! | ((integers[index]! >>> remainingBitsPerValue) & secondMask)) | 0;
    }
  }

  const bytes = Buffer.allocUnsafe(packed.length * 4);
  packed.forEach((word, wordIndex) => bytes.writeUInt32LE(word >>> 0, wordIndex * 4));
  return bytes;
}

function encodePForBlock(values: number[]): Buffer {
  if (values.length !== POSTINGS_BLOCK_SIZE) throw new RangeError("Lucene PFor postings blocks contain 256 values");
  const histogram = new Array<number>(33).fill(0);
  let maximumBits = 0;
  for (const value of values) {
    if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
      throw new RangeError("Lucene PFor postings values must be non-negative signed 32-bit integers");
    }
    const bits = numberBitsRequired(value);
    histogram[bits] = histogram[bits]! + 1;
    maximumBits = Math.max(maximumBits, bits);
  }

  const minimumBits = Math.max(0, maximumBits - 8);
  let cumulativeExceptions = 0;
  let patchedBits = maximumBits;
  let exceptionCount = 0;
  for (let bits = maximumBits; bits >= minimumBits; bits -= 1) {
    if (cumulativeExceptions > 7) break;
    patchedBits = bits;
    exceptionCount = cumulativeExceptions;
    cumulativeExceptions += histogram[bits]!;
  }

  const maximumUnpatchedValue = 2 ** patchedBits - 1;
  const lowValues = [...values];
  const exceptions: number[] = [];
  for (let index = 0; index < lowValues.length; index += 1) {
    if (lowValues[index]! > maximumUnpatchedValue) {
      exceptions.push(index, Math.floor(lowValues[index]! / (2 ** patchedBits)));
      lowValues[index] = lowValues[index]! & maximumUnpatchedValue;
    }
  }
  if (exceptions.length / 2 !== exceptionCount) throw new Error("Lucene PFor exception count did not match its histogram");

  if (lowValues.every((value) => value === lowValues[0]) && maximumBits <= 8) {
    const adjusted = exceptions.map((value, index) => index % 2 === 0 ? value : (value << patchedBits) & 0xff);
    return Buffer.concat([
      Buffer.from([(exceptionCount << 5) & 0xff]),
      encodeVInt(lowValues[0]!),
      Buffer.from(adjusted),
    ]);
  }

  return Buffer.concat([
    Buffer.from([((exceptionCount << 5) | patchedBits) & 0xff]),
    encodePackedIntegerBlock(lowValues, patchedBits),
    Buffer.from(exceptions.map((value) => value & 0xff)),
  ]);
}

function encodeGroupVInts(values: number[]): Buffer {
  const parts: Buffer[] = [];
  let offset = 0;
  while (offset + 4 <= values.length) {
    const group = values.slice(offset, offset + 4);
    const byteLengths = group.map((value) => Math.max(1, Math.ceil(numberBitsRequired(value) / 8)));
    const flag = byteLengths.reduce((result, length, index) => result | ((length - 1) << (6 - index * 2)), 0);
    const encoded = Buffer.alloc(1 + byteLengths.reduce((sum, length) => sum + length, 0));
    encoded[0] = flag;
    let cursor = 1;
    group.forEach((value, index) => {
      let remaining = value;
      for (let byte = 0; byte < byteLengths[index]!; byte += 1) {
        encoded[cursor++] = remaining & 0xff;
        remaining = Math.floor(remaining / 256);
      }
    });
    parts.push(encoded);
    offset += 4;
  }
  for (; offset < values.length; offset += 1) parts.push(encodeVInt(values[offset]!));
  return Buffer.concat(parts);
}

function encodeVInt15(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError("Lucene VInt15 must be non-negative");
  const first = Buffer.allocUnsafe(2);
  if (value <= 0x7fff) {
    first.writeUInt16LE(value);
    return first;
  }
  first.writeUInt16LE(0x8000 | (value & 0x7fff));
  return Buffer.concat([first, encodeVLong(Math.floor(value / 0x8000))]);
}

function encodeVLong15(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError("Lucene VLong15 must be non-negative");
  const first = Buffer.allocUnsafe(2);
  if (value <= 0x7fff) {
    first.writeUInt16LE(value);
    return first;
  }
  first.writeUInt16LE(0x8000 | (value & 0x7fff));
  return Buffer.concat([first, encodeVLong(Math.floor(value / 0x8000))]);
}

function encodeLucene104DocDeltas(deltas: number[]): Buffer {
  const docRange = deltas.reduce((sum, delta) => sum + delta, 0);
  if (docRange === POSTINGS_BLOCK_SIZE) return Buffer.from([0]);
  let or = 0;
  for (const delta of deltas) or |= delta;
  const bitsPerValue = numberBitsRequired(or);
  const bitSetLongs = Math.ceil(docRange / 64);
  if (Math.min(32, bitsPerValue + 1) * POSTINGS_BLOCK_SIZE <= docRange) {
    if (bitsPerValue < 1 || bitsPerValue > 32) throw new RangeError("Lucene postings block has an invalid delta width");
    return Buffer.concat([Buffer.from([bitsPerValue]), encodePackedIntegerBlock(deltas, bitsPerValue)]);
  }
  {
    if (bitSetLongs < 1 || bitSetLongs > POSTINGS_BLOCK_SIZE / 2) {
      throw new RangeError("Lucene postings bit set exceeds its block capacity");
    }
    const words = Array.from({ length: bitSetLongs }, () => 0n);
    let position = -1;
    for (const delta of deltas) {
      position += delta;
      const word = Math.floor(position / 64);
      words[word] = words[word]! | (1n << BigInt(position & 63));
    }
    return Buffer.concat([
      Buffer.from([(-bitSetLongs) & 0xff]),
      ...words.map((word) => encodeUnsignedLongLittleEndian(word)),
    ]);
  }
}

interface Lucene104DocFileBuilder {
  parts: Buffer[];
  length: number;
  maxNumImpactsAtLevel0: number;
  maxImpactNumBytesAtLevel0: number;
  maxNumImpactsAtLevel1: number;
  maxImpactNumBytesAtLevel1: number;
}

interface Lucene104PositionFileBuilder {
  parts: Buffer[];
  length: number;
}

interface Lucene104PositionState {
  level0LastFP: number;
  level1LastFP: number;
  bufferedDeltas: number[];
  totalTermFreq: number;
}

function appendLucene104DocBytes(builder: Lucene104DocFileBuilder, bytes: Buffer): void {
  if (bytes.length === 0) return;
  builder.parts.push(bytes);
  builder.length += bytes.length;
}

function appendLucene104PositionBytes(builder: Lucene104PositionFileBuilder, bytes: Buffer): void {
  if (bytes.length === 0) return;
  builder.parts.push(bytes);
  builder.length += bytes.length;
}

function appendLucene104Position(state: Lucene104PositionState, positionDelta: number): void {
  if (!Number.isSafeInteger(positionDelta) || positionDelta < 0 || positionDelta > 0x7fff_ffff) {
    throw new RangeError("Lucene text positions must be non-negative signed 32-bit integers");
  }
  state.bufferedDeltas.push(positionDelta);
  state.totalTermFreq += 1;
}

function flushLucene104PositionBlock(
  builder: Lucene104PositionFileBuilder,
  state: Lucene104PositionState,
): void {
  if (state.bufferedDeltas.length !== POSTINGS_BLOCK_SIZE) {
    throw new RangeError("Lucene packed position blocks contain 256 values");
  }
  appendLucene104PositionBytes(builder, encodePForBlock(state.bufferedDeltas));
  state.bufferedDeltas = [];
}

function encodeLucene104Impacts(maxFrequency: number): Buffer {
  return encodeVInt((maxFrequency - 1) * 2);
}

function writeLucene104FullDocBlock(
  builder: Lucene104DocFileBuilder,
  positionBuilder: Lucene104PositionFileBuilder,
  positionState: Lucene104PositionState,
  level1Parts: Buffer[],
  block: Array<{ docId: number; frequency: number; positions: number[] }>,
  previousBlockLastDocId: number,
  processedDocuments: number,
  hasFrequencies: boolean,
  hasPositions: boolean,
  level1State: { lastDocId: number; maxFrequency: number },
): number {
  const deltas: number[] = [];
  const frequencies: number[] = [];
  let previousDocId = previousBlockLastDocId;
  let maximumFrequency = 1;
  for (const posting of block) {
    deltas.push(posting.docId - previousDocId);
    frequencies.push(posting.frequency);
    previousDocId = posting.docId;
    maximumFrequency = Math.max(maximumFrequency, posting.frequency);
  }

  const impactBytes = hasFrequencies ? encodeLucene104Impacts(maximumFrequency) : Buffer.alloc(0);
  if (hasFrequencies) {
    builder.maxNumImpactsAtLevel0 = Math.max(builder.maxNumImpactsAtLevel0, 1);
    builder.maxImpactNumBytesAtLevel0 = Math.max(builder.maxImpactNumBytesAtLevel0, impactBytes.length);
  }
  const level0SkipParts: Buffer[] = [];
  if (hasFrequencies) level0SkipParts.push(encodeVLong(impactBytes.length), impactBytes);
  if (hasPositions) {
    level0SkipParts.push(
      encodeVLong(positionBuilder.length - positionState.level0LastFP),
      Buffer.from([positionState.bufferedDeltas.length]),
    );
    positionState.level0LastFP = positionBuilder.length;
  }
  const level0SkipLength = level0SkipParts.reduce((sum, part) => sum + part.length, 0);
  const level0DataParts = [encodeLucene104DocDeltas(deltas)];
  if (hasFrequencies) level0DataParts.push(encodePForBlock(frequencies));
  const level0 = Buffer.concat([...level0SkipParts, ...level0DataParts]);

  const docId = block[block.length - 1]!.docId;
  const scratch = Buffer.concat([
    encodeVInt15(docId - previousBlockLastDocId),
    encodeVLong15(level0.length),
  ]);
  const skipBytes = level0SkipLength + scratch.length;
  level1Parts.push(encodeVLong(skipBytes), scratch, level0);
  level1State.maxFrequency = Math.max(level1State.maxFrequency, maximumFrequency);

  if ((processedDocuments & POSTINGS_LEVEL1_MASK) === 0) {
    const level1Impacts = hasFrequencies ? encodeLucene104Impacts(level1State.maxFrequency) : Buffer.alloc(0);
    const level1ExtraParts: Buffer[] = [];
    if (hasPositions) {
      level1ExtraParts.push(
        encodeVLong(positionBuilder.length - positionState.level1LastFP),
        Buffer.from([positionState.bufferedDeltas.length]),
      );
      positionState.level1LastFP = positionBuilder.length;
    }
    const level1Scratch = Buffer.concat([level1Impacts, ...level1ExtraParts]);
    if (hasFrequencies) {
      builder.maxNumImpactsAtLevel1 = Math.max(builder.maxNumImpactsAtLevel1, 1);
      builder.maxImpactNumBytesAtLevel1 = Math.max(builder.maxImpactNumBytesAtLevel1, level1Impacts.length);
      const level1Length = 2 * 2 + level1Scratch.length + level1Parts.reduce((sum, part) => sum + part.length, 0);
      appendLucene104DocBytes(builder, Buffer.concat([
        encodeVInt(docId - level1State.lastDocId),
        encodeVLong(level1Length),
        encodeInt16LittleEndian(level1Scratch.length + 2),
        encodeInt16LittleEndian(level1Impacts.length),
        level1Scratch,
        ...level1Parts,
      ]));
    } else {
      const level1Length = level1Scratch.length + level1Parts.reduce((sum, part) => sum + part.length, 0);
      appendLucene104DocBytes(builder, Buffer.concat([
        encodeVInt(docId - level1State.lastDocId),
        encodeVLong(level1Length),
        level1Scratch,
        ...level1Parts,
      ]));
    }
    level1Parts.length = 0;
    level1State.lastDocId = docId;
    level1State.maxFrequency = 1;
  }
  return docId;
}

function writeLucene104DocPostings(
  builder: Lucene104DocFileBuilder,
  positionBuilder: Lucene104PositionFileBuilder,
  postings: Array<{ docId: number; frequency: number; positions: number[] }>,
  indexOptions: 1 | 2 | 3,
): { singletonDocID: number; posStartFP: number; lastPosBlockOffset: number } {
  const hasFrequencies = indexOptions !== 1;
  const hasPositions = indexOptions === 3;
  const posStartFP = hasPositions ? positionBuilder.length : 0;
  const positionState: Lucene104PositionState = {
    level0LastFP: posStartFP,
    level1LastFP: posStartFP,
    bufferedDeltas: [],
    totalTermFreq: 0,
  };
  const addDocumentPositions = (posting: { frequency: number; positions: number[] }): void => {
    if (!hasPositions) return;
    if (posting.positions.length !== posting.frequency) {
      throw new Error("Lucene text posting frequency does not match its positions");
    }
    let lastPosition = 0;
    for (const position of posting.positions) {
      if (!Number.isSafeInteger(position) || position < lastPosition || position > 0x7fff_ffff) {
        throw new RangeError("Lucene text positions must be ordered non-negative signed 32-bit integers");
      }
      appendLucene104Position(positionState, position - lastPosition);
      lastPosition = position;
      if (positionState.bufferedDeltas.length === POSTINGS_BLOCK_SIZE) {
        flushLucene104PositionBlock(positionBuilder, positionState);
      }
    }
  };
  const finishPositions = (): number => {
    const lastPosBlockOffset = hasPositions && positionState.totalTermFreq > POSTINGS_BLOCK_SIZE
      ? positionBuilder.length - posStartFP
      : -1;
    if (hasPositions && positionState.bufferedDeltas.length > 0) {
      appendLucene104PositionBytes(positionBuilder, Buffer.concat(positionState.bufferedDeltas.map(encodeVInt)));
      positionState.bufferedDeltas = [];
    }
    return lastPosBlockOffset;
  };

  if (postings.length === 1) {
    addDocumentPositions(postings[0]!);
    return {
      singletonDocID: postings[0]!.docId,
      posStartFP,
      lastPosBlockOffset: finishPositions(),
    };
  }
  const level1Parts: Buffer[] = [];
  const level1State = { lastDocId: -1, maxFrequency: 1 };
  let previousBlockLastDocId = -1;
  let processedDocuments = 0;
  let offset = 0;
  while (offset + POSTINGS_BLOCK_SIZE <= postings.length) {
    const block = postings.slice(offset, offset + POSTINGS_BLOCK_SIZE);
    for (const posting of block) addDocumentPositions(posting);
    processedDocuments += block.length;
    previousBlockLastDocId = writeLucene104FullDocBlock(
      builder,
      positionBuilder,
      positionState,
      level1Parts,
      block,
      previousBlockLastDocId,
      processedDocuments,
      hasFrequencies,
      hasPositions,
      level1State,
    );
    offset += POSTINGS_BLOCK_SIZE;
  }

  const tail = postings.slice(offset);
  if (tail.length > 0) {
    for (const posting of tail) addDocumentPositions(posting);
    const deltas: number[] = [];
    let lastDocId = previousBlockLastDocId;
    for (const posting of tail) {
      const delta = posting.docId - lastDocId;
      deltas.push(hasFrequencies ? delta * 2 + (posting.frequency === 1 ? 1 : 0) : delta);
      lastDocId = posting.docId;
    }
    const tailParts = [encodeGroupVInts(deltas)];
    if (hasFrequencies) {
      tailParts.push(...tail.filter((posting) => posting.frequency !== 1).map((posting) => encodeVInt(posting.frequency)));
    }
    level1Parts.push(Buffer.concat(tailParts));
  }

  if (level1Parts.length > 0) appendLucene104DocBytes(builder, Buffer.concat(level1Parts));
  return {
    singletonDocID: -1,
    posStartFP,
    lastPosBlockOffset: finishPositions(),
  };
}

function compareLuceneTerms(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
}

function encodeLuceneTermStats(field: LucenePostingField, terms: Array<{ term: string; postings: Array<{ docId: number; frequency: number; positions: number[] }> }>): Buffer {
  const parts: Buffer[] = [];
  let singletonCount = 0;
  const hasFrequencies = field.indexOptions !== 1;
  const flushSingletons = (): void => {
    if (singletonCount === 0) return;
    parts.push(encodeVInt(((singletonCount - 1) << 1) | 1));
    singletonCount = 0;
  };
  for (const entry of terms) {
    const docFreq = entry.postings.length;
    const totalTermFreq = entry.postings.reduce((sum, posting) => sum + posting.frequency, 0);
    if (docFreq === 1 && (!hasFrequencies || totalTermFreq === 1)) {
      singletonCount += 1;
      continue;
    }
    flushSingletons();
    parts.push(encodeVInt(docFreq * 2));
    if (hasFrequencies) parts.push(encodeVLong(totalTermFreq - docFreq));
  }
  flushSingletons();
  return Buffer.concat(parts);
}

function encodeLuceneBlockTreeRoot(
  field: LucenePostingField,
  fieldNumber: number,
  terms: Array<{ term: string; postings: Array<{ docId: number; frequency: number; positions: number[] }> }>,
  termStartFP: number,
  tipStartFP: number,
  tipParts: Buffer[],
  docBuilder: Lucene104DocFileBuilder,
  positionBuilder: Lucene104PositionFileBuilder,
): { block: Buffer; fieldMetadata: Buffer; tipLength: number } {
  const suffixes = terms.map(({ term }) => Buffer.from(term, "utf8"));
  const suffixLengths = suffixes.map((suffix) => encodeVInt(suffix.length));
  const suffixLengthsBytes = Buffer.concat(suffixLengths);
  const suffixBytes = Buffer.concat(suffixes);
  const allSuffixLengthsEqual = suffixLengthsBytes.length > 0
    && suffixLengthsBytes.every((value) => value === suffixLengthsBytes[0]);
  const compressedSuffixLengths = allSuffixLengthsEqual
    ? Buffer.concat([encodeVInt((suffixLengthsBytes.length << 1) | 1), Buffer.from([suffixLengthsBytes[0]!])])
    : Buffer.concat([encodeVInt(suffixLengthsBytes.length << 1), suffixLengthsBytes]);
  const stats = encodeLuceneTermStats(field, terms);
  const termMetadataParts: Buffer[] = [];
  let lastState: LucenePostingTermState = { docStartFP: 0, singletonDocID: -1, posStartFP: 0 };
  for (const entry of terms) {
    const docStartFP = docBuilder.length;
    const postings = [...entry.postings].sort((left, right) => left.docId - right.docId);
    const postingState = writeLucene104DocPostings(docBuilder, positionBuilder, postings, field.indexOptions);
    const state = {
      docStartFP,
      singletonDocID: postingState.singletonDocID,
      posStartFP: postingState.posStartFP,
    };
    if (lastState.singletonDocID >= 0 && state.singletonDocID >= 0 && state.docStartFP === lastState.docStartFP) {
      const delta = BigInt(state.singletonDocID - lastState.singletonDocID);
      const zigzag = delta >= 0n ? delta << 1n : ((-delta) << 1n) - 1n;
      termMetadataParts.push(encodeVLong((zigzag << 1n) | 1n));
    } else {
      termMetadataParts.push(encodeVLong(BigInt(state.docStartFP - lastState.docStartFP) << 1n));
      if (state.singletonDocID >= 0) termMetadataParts.push(encodeVInt(state.singletonDocID));
    }
    if (field.indexOptions === 3) {
      termMetadataParts.push(encodeVLong(state.posStartFP - lastState.posStartFP));
      if (postingState.lastPosBlockOffset >= 0) termMetadataParts.push(encodeVLong(postingState.lastPosBlockOffset));
    }
    lastState = state;
  }
  const termMetadata = Buffer.concat(termMetadataParts);
  const block = Buffer.concat([
    encodeVInt((terms.length << 1) | 1),
    encodeVLong((BigInt(suffixBytes.length) << 3n) | 4n),
    suffixBytes,
    compressedSuffixLengths,
    encodeVInt(stats.length),
    stats,
    encodeVInt(termMetadata.length),
    termMetadata,
  ]);

  const minTerm = suffixes[0]!;
  const maxTerm = suffixes[suffixes.length - 1]!;
  const indexNode = Buffer.concat([
    Buffer.from([32 | ((Math.max(1, Math.ceil(numberBitsRequired(termStartFP) / 8)) - 1) << 2)]),
    (() => {
      const size = Math.max(1, Math.ceil(numberBitsRequired(termStartFP) / 8));
      const bytes = Buffer.alloc(size);
      let remaining = termStartFP;
      for (let index = 0; index < size; index += 1) {
        bytes[index] = remaining & 0xff;
        remaining = Math.floor(remaining / 256);
      }
      return bytes;
    })(),
    Buffer.alloc(8),
  ]);
  tipParts.push(indexNode);
  const tipEndFP = tipStartFP + indexNode.length;
  const hasFrequencies = field.indexOptions !== 1;
  const sumDocFreq = terms.reduce((sum, entry) => sum + entry.postings.length, 0);
  const sumTotalTermFreq = terms.reduce((sum, entry) => sum + entry.postings.reduce((count, posting) => count + posting.frequency, 0), 0);
  const fieldMetadata = Buffer.concat([
    encodeVInt(fieldNumber),
    encodeVLong(terms.length),
    ...(hasFrequencies ? [encodeVLong(sumTotalTermFreq)] : []),
    encodeVLong(sumDocFreq),
    encodeVInt(field.documents.size),
    encodeVInt(minTerm.length),
    minTerm,
    encodeVInt(maxTerm.length),
    maxTerm,
    encodeVLong(tipStartFP),
    encodeVLong(0),
    encodeVLong(tipEndFP),
  ]);
  return { block, fieldMetadata, tipLength: tipEndFP };
}

function writeLucene104PostingsFiles(
  fields: Map<string, LucenePostingField>,
  fieldNumbers: Map<string, number>,
  id: Buffer,
): LuceneCommitFile[] {
  const suffix = `${POSTINGS_FORMAT_NAME}_0`;
  const docHeader = encodeIndexHeader("Lucene104PostingsWriterDoc", 0, id, suffix);
  const metaHeader = encodeIndexHeader("Lucene104PostingsWriterMeta", 0, id, suffix);
  const termsHeader = encodeIndexHeader("Lucene104PostingsWriterTerms", 0, id, suffix);
  const termsDictionaryHeader = encodeIndexHeader("BlockTreeTermsDict", 0, id, suffix);
  const termsIndexHeader = encodeIndexHeader("BlockTreeTermsIndex", 0, id, suffix);
  const termsMetadataHeader = encodeIndexHeader("BlockTreeTermsMeta", 0, id, suffix);
  const hasPositions = [...fields.values()].some((field) => field.indexOptions === 3);
  const positionHeader = hasPositions
    ? encodeIndexHeader("Lucene104PostingsWriterPos", 0, id, suffix)
    : undefined;
  const positionBuilder: Lucene104PositionFileBuilder = {
    parts: positionHeader ? [positionHeader] : [],
    length: positionHeader?.length ?? 0,
  };
  const docBuilder: Lucene104DocFileBuilder = {
    parts: [docHeader],
    length: docHeader.length,
    maxNumImpactsAtLevel0: 0,
    maxImpactNumBytesAtLevel0: 0,
    maxNumImpactsAtLevel1: 0,
    maxImpactNumBytesAtLevel1: 0,
  };
  const timParts: Buffer[] = [termsDictionaryHeader];
  const tipParts: Buffer[] = [termsIndexHeader];
  const fieldMetadataParts: Buffer[] = [];
  let timLength = termsDictionaryHeader.length;
  let tipLength = termsIndexHeader.length;
  const nonEmptyFields = [...fields.values()]
    .filter((field) => field.terms.size > 0)
    .sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);

  for (const field of nonEmptyFields) {
    const fieldNumber = fieldNumbers.get(field.name);
    if (fieldNumber === undefined) throw new Error(`Lucene postings field [${field.name}] has no field number`);
    const terms = [...field.terms.entries()]
      .sort(([left], [right]) => compareLuceneTerms(left, right))
      .map(([term, postings]) => ({
        term,
        postings: [...postings.entries()].map(([docId, posting]) => ({ docId, ...posting })),
      }));
    const root = encodeLuceneBlockTreeRoot(
      field,
      fieldNumber,
      terms,
      timLength,
      tipLength,
      tipParts,
      docBuilder,
      positionBuilder,
    );
    timParts.push(root.block);
    fieldMetadataParts.push(root.fieldMetadata);
    timLength += root.block.length;
    tipLength = root.tipLength;
  }

  const docFile = luceneFile(`${SEGMENT_NAME}_${suffix}.doc`, Buffer.concat(docBuilder.parts), id);
  const positionFile = positionHeader
    ? luceneFile(`${SEGMENT_NAME}_${suffix}.pos`, Buffer.concat(positionBuilder.parts), id)
    : undefined;
  const timFile = luceneFile(`${SEGMENT_NAME}_${suffix}.tim`, Buffer.concat(timParts), id);
  const tipFile = luceneFile(`${SEGMENT_NAME}_${suffix}.tip`, Buffer.concat(tipParts), id);
  const metadataBody = Buffer.concat([
    termsMetadataHeader,
    termsHeader,
    encodeVInt(POSTINGS_BLOCK_SIZE),
    encodeVInt(fieldMetadataParts.length),
    ...fieldMetadataParts,
    encodeLongLittleEndian(BigInt(tipFile.length)),
    encodeLongLittleEndian(BigInt(timFile.length)),
  ]);
  const postingsMetadataFile = luceneFile(`${SEGMENT_NAME}_${suffix}.tmd`, metadataBody, id);
  const postingsFormatMetadataFile = luceneFile(`${SEGMENT_NAME}_${suffix}.psm`, Buffer.concat([
    metaHeader,
    encodeInt32LittleEndian(docBuilder.maxNumImpactsAtLevel0),
    encodeInt32LittleEndian(docBuilder.maxImpactNumBytesAtLevel0),
    encodeInt32LittleEndian(docBuilder.maxNumImpactsAtLevel1),
    encodeInt32LittleEndian(docBuilder.maxImpactNumBytesAtLevel1),
    encodeLongLittleEndian(BigInt(docFile.length)),
    ...(positionFile ? [encodeLongLittleEndian(BigInt(positionFile.length))] : []),
  ]), id);
  return [docFile, ...(positionFile ? [positionFile] : []), timFile, tipFile, postingsMetadataFile, postingsFormatMetadataFile];
}

function writeFieldInfosFile(
  fieldNames: string[],
  docValuesTypes: Map<string, number>,
  id: Buffer,
  indexedFields: Map<string, LucenePostingField>,
): LuceneCommitFile {
  const entries = fieldNames.map((name, number) => {
    const docValuesType = docValuesTypes.get(name) ?? 0;
    const indexedField = indexedFields.get(name);
    const attributes: Record<string, string> = {};
    if (docValuesType !== 0) Object.assign(attributes, {
      "PerFieldDocValuesFormat.format": "Lucene90",
      "PerFieldDocValuesFormat.suffix": "0",
    });
    if (indexedField) Object.assign(attributes, {
      "PerFieldPostingsFormat.format": POSTINGS_FORMAT_NAME,
      "PerFieldPostingsFormat.suffix": "0",
    });
    return Buffer.concat([
      encodeString(name),
      encodeVInt(number),
      Buffer.from([indexedField ? 2 : 0]),
      Buffer.from([indexedField?.indexOptions ?? 0]),
      Buffer.from([docValuesType]),
      Buffer.from([0]),
      encodeLongLittleEndian(-1n),
      encodeStringMap(attributes),
      encodeVInt(0),
      encodeVInt(0),
      Buffer.from([0, 0]),
    ]);
  });
  const body = Buffer.concat([
    encodeIndexHeader("Lucene94FieldInfos", 2, id),
    encodeVInt(fieldNames.length),
    ...entries,
  ]);
  return luceneFile(`${SEGMENT_NAME}.fnm`, body, id);
}

function writeSegmentInfoFile(
  fileNames: string[],
  numDocs: number,
  id: Buffer,
  storedFieldsMode: "BEST_SPEED" | "BEST_COMPRESSION",
): LuceneCommitFile {
  const version = Buffer.concat([
    encodeInt32LittleEndian(10),
    encodeInt32LittleEndian(5),
    encodeInt32LittleEndian(2),
  ]);
  const diagnostics = encodeStringMap({ source: "flush" });
  const body = Buffer.concat([
    encodeIndexHeader("Lucene90SegmentInfo", 0, id),
    version,
    Buffer.from([1]),
    version,
    encodeInt32LittleEndian(numDocs),
    Buffer.from([0xff, 0xff]),
    diagnostics,
    encodeStringSet(fileNames),
    encodeStringMap({ "Lucene90StoredFieldsFormat.mode": storedFieldsMode }),
    encodeVInt(0),
  ]);
  return luceneFile(`${SEGMENT_NAME}.si`, body, id);
}

function writeSegmentsCommit(
  userData: Record<string, string>,
  numDocs: number,
  segmentId?: Buffer,
): LuceneCommitFile {
  const commitId = randomBytes(16);
  const bodyParts = [
    encodeIndexHeader("segments", SEGMENTS_FORMAT_VERSION, commitId, COMMIT_GENERATION.toString(36)),
    encodeVInt(10),
    encodeVInt(5),
    encodeVInt(2),
    encodeVInt(INDEX_CREATED_VERSION_MAJOR),
    encodeLong(1n),
    encodeVLong(numDocs === 0 ? 0 : 1),
    encodeInt32(numDocs === 0 ? 0 : 1),
  ];
  if (numDocs > 0) {
    const id = segmentId;
    if (!id || id.length !== 16) throw new Error("Lucene segment commit requires a 16-byte segment ID");
    bodyParts.push(
      encodeVInt(10),
      encodeVInt(5),
      encodeVInt(2),
      encodeString(SEGMENT_NAME),
      id,
      encodeString("Lucene104"),
      encodeLong(-1n),
      encodeInt32(0),
      encodeLong(-1n),
      encodeLong(-1n),
      encodeInt32(0),
      Buffer.from([1]),
      randomBytes(16),
      encodeVInt(0),
      encodeInt32(0),
    );
  }
  bodyParts.push(encodeStringMap(userData));
  return luceneFile(`segments_${COMMIT_GENERATION.toString(36)}`, Buffer.concat(bodyParts), commitId);
}

export function writeLuceneStoredDocumentsCommit(
  documents: LuceneStoredDocument[],
  userData: Record<string, string>,
  mappings: Record<string, unknown> = {},
  settings: Record<string, unknown> = {},
): LuceneStoredSegmentWriterResult {
  if (documents.length === 0) throw new RangeError("Use writeEmptyLuceneCommit for a commit with no stored documents");
  if (Object.values(userData).some((value) => typeof value !== "string")) {
    throw new TypeError("Lucene commit user data values must be strings");
  }
  const ids = new Set<string>();
  for (const document of documents) {
    if (!document.id || ids.has(document.id)) throw new Error(`Lucene commit contains an empty or duplicate document ID [${document.id}]`);
    ids.add(document.id);
    if (!Number.isSafeInteger(document.version) || document.version < 0
      || !Number.isSafeInteger(document.seqNo) || document.seqNo < 0
      || !Number.isSafeInteger(document.primaryTerm) || document.primaryTerm < 1) {
      throw new RangeError(`Lucene document [${document.id}] has invalid sequence or version metadata`);
    }
    if (document.source === null || typeof document.source !== "object" || Array.isArray(document.source)) {
      throw new TypeError(`Lucene document [${document.id}] source must be an object`);
    }
  }

  const segmentId = randomBytes(16);
  const fieldNames = ["_id", "_source", "_seq_no", "_primary_term", "_version"];
  if (documents.some((document) => document.routing !== undefined)) fieldNames.push("_routing");
  if (documents.some((document) => document.rankVectorValues && Object.keys(document.rankVectorValues).length > 0)) {
    fieldNames.push("_rank_vector_values");
  }
  const collectedFields = collectLucenePostingFields(documents, mappings, settings);
  const indexedFields = collectedFields.postings;
  const sortedDocValuesFields = collectedFields.docValues;
  for (const fieldName of indexedFields.keys()) {
    if (!fieldNames.includes(fieldName)) fieldNames.push(fieldName);
  }
  for (const fieldName of sortedDocValuesFields.keys()) {
    if (!fieldNames.includes(fieldName)) fieldNames.push(fieldName);
  }
  const fieldNumbers = new Map(fieldNames.map((name, number) => [name, number]));
  const docValuesTypes = new Map<string, number>([
    ["_seq_no", 1],
    ["_primary_term", 1],
    ["_version", 1],
    ...[...sortedDocValuesFields.keys()].map((fieldName): [string, number] => [fieldName, 4]),
  ]);
  const nestedIndexSettings = settings.index !== null && typeof settings.index === "object" && !Array.isArray(settings.index)
    ? settings.index as Record<string, unknown>
    : {};
  const storedFieldsMode = (settings["index.codec"] ?? nestedIndexSettings.codec) === "best_compression"
    ? "BEST_COMPRESSION"
    : "BEST_SPEED";
  const storedFields = writeStoredFieldsFiles(documents, segmentId, storedFieldsMode);
  const files = [storedFields.metadataFile, storedFields.dataFile, storedFields.indexFile];
  files.push(...writeNumericDocValuesFiles(documents, fieldNumbers, segmentId, sortedDocValuesFields));
  files.push(...writeLucene104PostingsFiles(indexedFields, fieldNumbers, segmentId));
  files.push(writeFieldInfosFile(
    fieldNames,
    docValuesTypes,
    segmentId,
    indexedFields,
  ));
  const segmentFileNames = [...files.map((file) => file.name), `${SEGMENT_NAME}.si`];
  files.push(writeSegmentInfoFile(segmentFileNames, documents.length, segmentId, storedFieldsMode));
  const writerUuid = randomBytes(16);
  const commit = writeSegmentsCommit(userData, documents.length, segmentId);
  commit.writerUuid = writerUuid;
  for (const file of files) file.writerUuid = Buffer.from(writerUuid);
  files.push(commit);
  return { files, generation: COMMIT_GENERATION, numDocs: documents.length };
}

export function writeEmptyLuceneCommit(userData: Record<string, string>): LuceneCommitWriterResult {
  if (Object.values(userData).some((value) => typeof value !== "string")) {
    throw new TypeError("Lucene commit user data values must be strings");
  }
  const id = randomBytes(16);
  const body = Buffer.concat([
    encodeSegmentsHeader(id),
    encodeVInt(10),
    encodeVInt(5),
    encodeVInt(2),
    encodeVInt(INDEX_CREATED_VERSION_MAJOR),
    encodeLong(1n),
    encodeVLong(0),
    encodeInt32(0),
    encodeStringMap(userData),
  ]);
  const footerPrefix = Buffer.allocUnsafe(8);
  footerPrefix.writeUInt32BE(FOOTER_MAGIC, 0);
  footerPrefix.writeUInt32BE(0, 4);
  const checksummed = Buffer.concat([body, footerPrefix]);
  const checksum = crc32(checksummed);
  const footerChecksum = Buffer.allocUnsafe(8);
  footerChecksum.writeBigUInt64BE(BigInt(checksum));
  const content = Buffer.concat([checksummed, footerChecksum]);
  return {
    generation: COMMIT_GENERATION,
    file: {
      name: `segments_${COMMIT_GENERATION.toString(36)}`,
      length: content.length,
      checksum: checksum.toString(36),
      writtenBy: LUCENE_VERSION,
      hash: Buffer.from(content),
      writerUuid: id,
      content,
    },
  };
}
