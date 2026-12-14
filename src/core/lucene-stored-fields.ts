import { inflateRawSync, zstdDecompressSync } from "node:zlib";
import { LuceneFileInput } from "./lucene-binary.js";
import type { LuceneFieldInfo, LuceneSegmentFieldInfos } from "./lucene-field-info.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneStoredFieldsChunkIndex } from "./lucene-stored-fields-index.js";

const STORED_FIELD_STRING = 0;
const STORED_FIELD_BINARY = 1;
const STORED_FIELD_INT = 2;
const STORED_FIELD_FLOAT = 3;
const STORED_FIELD_LONG = 4;
const STORED_FIELD_DOUBLE = 5;
const MAX_LZ4_DICTIONARY_BYTES = 1 << 16;
const STORED_FIELDS_INT_BLOCK_SIZE = 128;
const STORED_FIELDS_TYPE_BITS = 3;
const STORED_FIELDS_TYPE_MASK = (1 << STORED_FIELDS_TYPE_BITS) - 1;
const MAX_STORED_FIELD_CHUNK_BYTES = 0x7fff_ffff;

export type LuceneStoredFieldType = "string" | "binary" | "int" | "float" | "long" | "double";

export interface LuceneStoredField {
  name: string;
  number: number;
  type: LuceneStoredFieldType;
  value: string | Buffer | number | bigint;
}

export interface LuceneStoredDocumentFields {
  docId: number;
  fields: Map<string, LuceneStoredField[]>;
}

function readStoredFieldsInts(input: LuceneFileInput, count: number, fileName: string): number[] {
  if (count < 1) return [];
  const values = new Array<number>(count);
  if (count === 1) {
    values[0] = input.readVInt();
    return values;
  }

  const bitsPerValue = input.readByte();
  if (bitsPerValue === 0) {
    values.fill(input.readVInt());
    return values;
  }
  if (bitsPerValue === 8) {
    let index = 0;
    for (; index < count - (STORED_FIELDS_INT_BLOCK_SIZE - 1); index += STORED_FIELDS_INT_BLOCK_SIZE) {
      const packed = input.readBytes(128);
      for (let lane = 0; lane < 16; lane += 1) {
        const block = packed.readBigUInt64BE(lane * 8);
        for (let slot = 0; slot < 8; slot += 1) {
          values[index + lane + slot * 16] = Number((block >> BigInt(56 - slot * 8)) & 0xffn);
        }
      }
    }
    for (; index < count; index += 1) values[index] = input.readByte();
    return values;
  }
  if (bitsPerValue === 16) {
    let index = 0;
    for (; index < count - (STORED_FIELDS_INT_BLOCK_SIZE - 1); index += STORED_FIELDS_INT_BLOCK_SIZE) {
      const packed = input.readBytes(256);
      for (let lane = 0; lane < 32; lane += 1) {
        const block = packed.readBigUInt64BE(lane * 8);
        for (let slot = 0; slot < 4; slot += 1) {
          values[index + lane + slot * 32] = Number((block >> BigInt(48 - slot * 16)) & 0xffffn);
        }
      }
    }
    for (; index < count; index += 1) values[index] = input.readBytes(2).readUInt16BE(0);
    return values;
  }
  if (bitsPerValue === 32) {
    let index = 0;
    for (; index < count - (STORED_FIELDS_INT_BLOCK_SIZE - 1); index += STORED_FIELDS_INT_BLOCK_SIZE) {
      const packed = input.readBytes(512);
      for (let lane = 0; lane < 64; lane += 1) {
        const block = packed.readBigUInt64BE(lane * 8);
        values[index + lane] = Number((block >> 32n) & 0xffff_ffffn);
        values[index + lane + 64] = Number(block & 0xffff_ffffn);
      }
    }
    for (; index < count; index += 1) values[index] = input.readUInt32();
    return values;
  }
  throw new Error(`Lucene stored-fields file [${fileName}] uses unsupported integer packing [${bitsPerValue}]`);
}

function readLengthPrefixedCompressedBytes(input: LuceneFileInput, label: string): Buffer {
  const length = input.readVInt();
  if (length > input.remaining) throw new Error(`Lucene stored-fields ${label} exceeds the compressed chunk`);
  return input.readBytes(length);
}

function readCompressedBlockLengths(input: LuceneFileInput, originalLength: number, dictionaryLength: number, blockLength: number): number[] {
  const lengths = [input.readVInt()];
  let describedLength = dictionaryLength;
  while (describedLength < originalLength) {
    if (blockLength <= 0) throw new Error("Lucene stored-fields compression has a zero-sized block");
    lengths.push(input.readVInt());
    describedLength += blockLength;
  }
  return lengths;
}

function decompressLz4Block(
  compressed: Buffer<ArrayBufferLike>,
  originalLength: number,
  dictionary: Buffer<ArrayBufferLike> = Buffer.alloc(0),
): Buffer {
  if (originalLength === 0) {
    if (compressed.length !== 1 || compressed[0] !== 0) throw new Error("Lucene LZ4 block has invalid empty output");
    return Buffer.alloc(0);
  }
  const output = Buffer.allocUnsafe(dictionary.length + originalLength);
  dictionary.copy(output);
  const outputEnd = dictionary.length + originalLength;
  let sourceOffset = 0;
  let outputOffset = dictionary.length;

  const readExtendedLength = (baseLength: number): number => {
    let length = baseLength;
    if (baseLength !== 0x0f) return length;
    let value = 0xff;
    while (value === 0xff) {
      if (sourceOffset >= compressed.length) throw new Error("Lucene LZ4 block ended inside a length");
      value = compressed[sourceOffset]!;
      sourceOffset += 1;
      length += value;
    }
    return length;
  };

  while (outputOffset < outputEnd) {
    if (sourceOffset >= compressed.length) throw new Error("Lucene LZ4 block ended before its output");
    const token = compressed[sourceOffset]!;
    sourceOffset += 1;
    const literalLength = readExtendedLength(token >>> 4);
    if (literalLength > compressed.length - sourceOffset || literalLength > outputEnd - outputOffset) {
      throw new Error("Lucene LZ4 literal is outside its block bounds");
    }
    compressed.copy(output, outputOffset, sourceOffset, sourceOffset + literalLength);
    sourceOffset += literalLength;
    outputOffset += literalLength;
    if (outputOffset === outputEnd) break;

    if (sourceOffset + 2 > compressed.length) throw new Error("Lucene LZ4 block ended inside a match offset");
    const matchOffset = compressed.readUInt16BE(sourceOffset);
    sourceOffset += 2;
    if (matchOffset === 0 || matchOffset > outputOffset) throw new Error(`Lucene LZ4 block has invalid match offset [${matchOffset}]`);
    const matchLength = readExtendedLength(token & 0x0f) + 4;
    if (matchLength > outputEnd - outputOffset) throw new Error("Lucene LZ4 match exceeds its output bounds");
    for (let index = 0; index < matchLength; index += 1) {
      output[outputOffset + index] = output[outputOffset + index - matchOffset]!;
    }
    outputOffset += matchLength;
  }

  if (outputOffset !== outputEnd || sourceOffset !== compressed.length) {
    throw new Error("Lucene LZ4 block lengths do not match the stored-fields chunk");
  }
  return output.subarray(dictionary.length);
}

function decompressLz4WithDictionary(input: LuceneFileInput, originalLength: number): Buffer {
  const dictionaryLength = input.readVInt();
  const blockLength = input.readVInt();
  if (dictionaryLength > originalLength || dictionaryLength > MAX_LZ4_DICTIONARY_BYTES
    || (originalLength > dictionaryLength && blockLength < 1)) {
    throw new Error("Lucene LZ4 stored-fields chunk has invalid dictionary dimensions");
  }
  const compressedLengths = readCompressedBlockLengths(input, originalLength, dictionaryLength, blockLength);
  const dictionary = decompressLz4Block(input.readBytes(compressedLengths[0]!), dictionaryLength);
  const output = Buffer.allocUnsafe(originalLength);
  let outputOffset = 0;
  for (let index = 1; index < compressedLengths.length; index += 1) {
    const blockBytes = Math.min(blockLength, originalLength - dictionaryLength - outputOffset);
    const compressed = input.readBytes(compressedLengths[index]!);
    const block = decompressLz4Block(compressed, blockBytes, dictionary);
    block.copy(output, outputOffset);
    outputOffset += blockBytes;
  }
  if (outputOffset !== originalLength - dictionaryLength) {
    throw new Error("Lucene LZ4 stored-fields blocks do not fill their chunk");
  }
  dictionary.copy(output, 0);
  return output;
}

function inflateRawBlock(compressed: Buffer, originalLength: number, dictionary?: Buffer): Buffer {
  if (originalLength === 0) {
    if (compressed.length !== 0) throw new Error("Lucene Deflate block has bytes but no output");
    return Buffer.alloc(0);
  }
  let output: Buffer;
  try {
    output = inflateRawSync(compressed, {
      maxOutputLength: originalLength,
      ...(dictionary ? { dictionary } : {}),
    });
  } catch (error) {
    throw new Error("Lucene Deflate stored-fields block could not be decoded", { cause: error });
  }
  if (output.length !== originalLength) throw new Error(`Lucene Deflate block produced [${output.length}] bytes; expected [${originalLength}]`);
  return output;
}

function decompressDeflateWithDictionary(input: LuceneFileInput, originalLength: number): Buffer {
  const dictionaryLength = input.readVInt();
  const blockLength = input.readVInt();
  if (dictionaryLength > originalLength || (originalLength > dictionaryLength && blockLength < 1)) {
    throw new Error("Lucene Deflate stored-fields chunk has invalid dictionary dimensions");
  }
  const compressedLengths = readCompressedBlockLengths(input, originalLength, dictionaryLength, blockLength);
  const dictionary = inflateRawBlock(input.readBytes(compressedLengths[0]!), dictionaryLength);
  const output = Buffer.allocUnsafe(originalLength);
  let outputOffset = 0;
  for (let index = 1; index < compressedLengths.length; index += 1) {
    const blockBytes = Math.min(blockLength, originalLength - dictionaryLength - outputOffset);
    const compressed = input.readBytes(compressedLengths[index]!);
    const block = inflateRawBlock(compressed, blockBytes, dictionary);
    block.copy(output, outputOffset);
    outputOffset += blockBytes;
  }
  if (outputOffset !== originalLength - dictionaryLength) {
    throw new Error("Lucene Deflate stored-fields blocks do not fill their chunk");
  }
  dictionary.copy(output, 0);
  return output;
}

function decompressZstandard(input: LuceneFileInput, originalLength: number): Buffer {
  const compressed = readLengthPrefixedCompressedBytes(input, "Zstandard block");
  if (originalLength === 0) {
    if (compressed.length !== 0) throw new Error("Lucene Zstandard block has bytes but no output");
    return Buffer.alloc(0);
  }
  let output: Buffer;
  try {
    output = zstdDecompressSync(compressed, { maxOutputLength: originalLength });
  } catch (error) {
    throw new Error("Lucene Zstandard stored-fields block could not be decoded", { cause: error });
  }
  if (output.length !== originalLength) throw new Error(`Lucene Zstandard block produced [${output.length}] bytes; expected [${originalLength}]`);
  return output;
}

function decompressChunk(codec: string, chunkSize: number, sliced: boolean, compressed: Buffer, originalLength: number, fileName: string): Buffer {
  if (!Number.isSafeInteger(originalLength) || originalLength < 0 || originalLength > MAX_STORED_FIELD_CHUNK_BYTES) {
    throw new RangeError(`Lucene stored-fields chunk [${fileName}] exceeds the supported size`);
  }
  if (originalLength === 0 && codec === "ZstdStoredFields814") {
    if (compressed.length !== 0) throw new Error(`Lucene Zstandard stored-fields chunk [${fileName}] has unexpected bytes`);
    return Buffer.alloc(0);
  }
  const input = new LuceneFileInput(fileName, compressed);
  const output = Buffer.allocUnsafe(originalLength);
  let outputOffset = 0;
  do {
    const blockLength = sliced ? Math.min(chunkSize, originalLength - outputOffset) : originalLength;
    let block: Buffer;
    switch (codec) {
      case "Lucene90StoredFieldsFastData":
        block = decompressLz4WithDictionary(input, blockLength);
        break;
      case "Lucene90StoredFieldsHighData":
        block = decompressDeflateWithDictionary(input, blockLength);
        break;
      case "ZstdStoredFields814":
        block = decompressZstandard(input, blockLength);
        break;
      default:
        throw new Error(`Lucene stored-fields file [${fileName}] uses unsupported codec [${codec}]`);
    }
    block.copy(output, outputOffset);
    outputOffset += blockLength;
  } while (sliced && outputOffset < originalLength);
  if (outputOffset !== originalLength || input.remaining !== 0) {
    throw new Error(`Lucene stored-fields chunk [${fileName}] does not match its compressed bounds`);
  }
  return output;
}

function safeNumber(value: bigint, fileName: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new Error(`Lucene stored-field value in [${fileName}] exceeds the safe integer range`);
  return number;
}

function readZFloat(input: LuceneFileInput): number {
  const first = input.readByte();
  if (first === 0xff) return input.readBytes(4).readFloatBE(0);
  if ((first & 0x80) !== 0) return (first & 0x7f) - 1;
  const bytes = Buffer.allocUnsafe(4);
  bytes[0] = first;
  input.readBytes(3).copy(bytes, 1);
  return bytes.readFloatBE(0);
}

function readZDouble(input: LuceneFileInput): number {
  const first = input.readByte();
  if (first === 0xff) return input.readBytes(8).readDoubleBE(0);
  if (first === 0xfe) return input.readBytes(4).readFloatBE(0);
  if ((first & 0x80) !== 0) return (first & 0x7f) - 1;
  const bytes = Buffer.allocUnsafe(8);
  bytes[0] = first;
  input.readBytes(7).copy(bytes, 1);
  return bytes.readDoubleBE(0);
}

function readTLong(input: LuceneFileInput): bigint {
  const header = input.readByte();
  let encoded = BigInt(header & 0x1f);
  if ((header & 0x20) !== 0) encoded |= input.readVLong() << 5n;
  let value = (encoded >> 1n) ^ -(encoded & 1n);
  switch (header & 0xc0) {
    case 0x00:
      break;
    case 0x40:
      value *= 1_000n;
      break;
    case 0x80:
      value *= 3_600_000n;
      break;
    case 0xc0:
      value *= 86_400_000n;
      break;
  }
  return value;
}

function appendStoredField(
  fields: Map<string, LuceneStoredField[]>,
  info: LuceneFieldInfo,
  type: LuceneStoredFieldType,
  value: LuceneStoredField["value"],
): void {
  const field: LuceneStoredField = { name: info.name, number: info.number, type, value };
  const values = fields.get(info.name);
  if (values) values.push(field);
  else fields.set(info.name, [field]);
}

function readDocumentFields(bytes: Buffer, docId: number, fieldInfos: LuceneSegmentFieldInfos, fileName: string): LuceneStoredDocumentFields {
  const input = new LuceneFileInput(fileName, bytes);
  const fields = new Map<string, LuceneStoredField[]>();
  while (input.remaining > 0) {
    const infoAndBits = input.readVLong();
    const fieldNumber = Number(infoAndBits >> BigInt(STORED_FIELDS_TYPE_BITS));
    const type = Number(infoAndBits & BigInt(STORED_FIELDS_TYPE_MASK));
    const info = fieldInfos.byNumber.get(fieldNumber);
    if (!info) throw new Error(`Lucene stored document [${docId}] references unknown field number [${fieldNumber}]`);
    switch (type) {
      case STORED_FIELD_STRING:
        appendStoredField(fields, info, "string", input.readString());
        break;
      case STORED_FIELD_BINARY:
        appendStoredField(fields, info, "binary", Buffer.from(input.readBytes(input.readVInt())));
        break;
      case STORED_FIELD_INT:
        appendStoredField(fields, info, "int", input.readZInt());
        break;
      case STORED_FIELD_FLOAT:
        appendStoredField(fields, info, "float", readZFloat(input));
        break;
      case STORED_FIELD_LONG: {
        const value = readTLong(input);
        appendStoredField(fields, info, "long", value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)
          ? Number(value)
          : value);
        break;
      }
      case STORED_FIELD_DOUBLE:
        appendStoredField(fields, info, "double", readZDouble(input));
        break;
      default:
        throw new Error(`Lucene stored document [${docId}] has unsupported field type [${type}]`);
    }
  }
  return { docId, fields };
}

export async function readLuceneStoredFieldsChunk(
  file: LuceneFileSource,
  chunkIndex: LuceneStoredFieldsChunkIndex,
  chunkNumber: number,
  fieldInfos: LuceneSegmentFieldInfos,
): Promise<LuceneStoredDocumentFields[]> {
  const chunk = chunkIndex.chunkAt(chunkNumber);
  const chunkLength = chunk.endPointer - chunk.startPointer;
  if (chunkLength < 0 || chunkLength > MAX_STORED_FIELD_CHUNK_BYTES) {
    throw new RangeError(`Lucene stored-fields chunk [${chunkNumber}] exceeds the supported compressed size`);
  }
  const bytes = await file.read(chunk.startPointer, chunkLength);
  const header = new LuceneFileInput(file.name, bytes);
  const docBase = header.readVInt();
  const token = header.readVInt();
  const docCount = token >>> 2;
  const sliced = (token & 1) !== 0;
  if (docBase !== chunk.docBase || docCount !== chunk.docCount || docCount < 1) {
    throw new Error(`Lucene stored-fields chunk [${chunkNumber}] has invalid document metadata`);
  }

  const fieldCounts = readStoredFieldsInts(header, docCount, file.name);
  const documentLengths = readStoredFieldsInts(header, docCount, file.name);
  let originalLength = 0;
  for (let index = 0; index < docCount; index += 1) {
    const length = documentLengths[index]!;
    const fieldCount = fieldCounts[index]!;
    if ((length === 0) !== (fieldCount === 0)) {
      throw new Error(`Lucene stored-fields chunk [${chunkNumber}] has inconsistent document lengths`);
    }
    if (!Number.isSafeInteger(originalLength + length)) throw new Error(`Lucene stored-fields chunk [${chunkNumber}] is too large`);
    originalLength += length;
  }
  if (originalLength > MAX_STORED_FIELD_CHUNK_BYTES) throw new RangeError(`Lucene stored-fields chunk [${chunkNumber}] exceeds the supported size`);

  const compressed = bytes.subarray(header.position);
  const serialized = decompressChunk(chunkIndex.codec, chunkIndex.chunkSize, sliced, compressed, originalLength, file.name);
  const documents: LuceneStoredDocumentFields[] = [];
  let offset = 0;
  for (let index = 0; index < docCount; index += 1) {
    const length = documentLengths[index]!;
    const docId = docBase + index;
    const fields = readDocumentFields(serialized.subarray(offset, offset + length), docId, fieldInfos, file.name);
    let storedFieldCount = 0;
    for (const values of fields.fields.values()) storedFieldCount += values.length;
    if (storedFieldCount !== fieldCounts[index]) {
      throw new Error(`Lucene stored document [${docId}] has an invalid stored-field count`);
    }
    documents.push(fields);
    offset += length;
  }
  if (offset !== serialized.length) throw new Error(`Lucene stored-fields chunk [${chunkNumber}] has trailing document data`);
  return documents;
}
