import { deflateRawSync, inflateRawSync } from "node:zlib";
import {
  createTransportActionRequestPacket,
  encodeTransportPacket,
  type ElasticsearchTransportPacket,
} from "./transport-wire.js";

const TRANSPORT_COMPRESS_STATUS = 0x04;
const MAX_DECOMPRESSED_MESSAGE_BYTES = 64 * 1024 * 1024;
const DEFLATE_HEADER = Buffer.from([0x44, 0x46, 0x4c, 0]);
const LZ4_HEADER = Buffer.from([0x4c, 0x5a, 0x34, 0]);
const LZ4_BLOCK_MAGIC = Buffer.from("LZ4Block", "ascii");
const LZ4_BLOCK_HEADER_BYTES = 21;
const LZ4_BLOCK_SIZE = 1 << 16;
const LZ4_COMPRESSION_LEVEL = 6;
const XXHASH32_SEED = 0x9747b28c;

export type TransportCompressionScheme = "deflate" | "lz4";

export function encodeCompressedTransportActionRequest(options: {
  requestId: bigint;
  transportVersion: number;
  action: string;
  payload: Buffer;
  compressionScheme: TransportCompressionScheme;
}): Buffer {
  const { compressionScheme, ...request } = options;
  return encodeTransportPacket(compressTransportPacket(createTransportActionRequestPacket(request), compressionScheme));
}

export function transportCompressionScheme(packet: ElasticsearchTransportPacket): TransportCompressionScheme | undefined {
  if ((packet.status & TRANSPORT_COMPRESS_STATUS) === 0) return undefined;
  const header = packet.message.subarray(packet.variableHeaderLength, packet.variableHeaderLength + 4);
  if (header.equals(DEFLATE_HEADER)) return "deflate";
  if (header.equals(LZ4_HEADER)) return "lz4";
  throw new Error("transport message is marked compressed but has an unknown compression header");
}

export function compressTransportPacket(
  packet: ElasticsearchTransportPacket,
  scheme: TransportCompressionScheme,
): ElasticsearchTransportPacket {
  if ((packet.status & TRANSPORT_COMPRESS_STATUS) !== 0) {
    throw new Error("transport message is already compressed");
  }
  if (packet.message.length > MAX_DECOMPRESSED_MESSAGE_BYTES) {
    throw new RangeError(`transport message exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
  }
  const variableHeader = packet.message.subarray(0, packet.variableHeaderLength);
  const body = packet.message.subarray(packet.variableHeaderLength);
  const compressedBody = scheme === "deflate"
    ? Buffer.concat([DEFLATE_HEADER, deflateRawSync(body)])
    : scheme === "lz4"
      ? Buffer.concat([LZ4_HEADER, encodeLz4Blocks(body)])
      : (() => { throw new Error(`unsupported transport compression scheme [${String(scheme)}]`); })();
  return {
    ...packet,
    status: packet.status | TRANSPORT_COMPRESS_STATUS,
    message: Buffer.concat([variableHeader, compressedBody]),
  };
}

export function decompressTransportPacket(packet: ElasticsearchTransportPacket): ElasticsearchTransportPacket {
  const scheme = transportCompressionScheme(packet);
  if (!scheme) return packet;
  const compressed = packet.message.subarray(packet.variableHeaderLength + 4);
  const decompressed = scheme === "deflate"
    ? inflateRawSync(compressed, { maxOutputLength: MAX_DECOMPRESSED_MESSAGE_BYTES })
    : decodeLz4Blocks(compressed);
  if (decompressed.length > MAX_DECOMPRESSED_MESSAGE_BYTES) {
    throw new RangeError(`decompressed transport message exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
  }
  return {
    ...packet,
    status: packet.status & ~TRANSPORT_COMPRESS_STATUS,
    message: Buffer.concat([packet.message.subarray(0, packet.variableHeaderLength), decompressed]),
  };
}

export function transportBlockChecksum(bytes: Buffer): number {
  const prime1 = 0x9e3779b1;
  const prime2 = 0x85ebca77;
  const prime3 = 0xc2b2ae3d;
  const prime4 = 0x27d4eb2f;
  const prime5 = 0x165667b1;
  const rotateLeft = (value: number, bits: number): number => (value << bits) | (value >>> (32 - bits));
  const round = (accumulator: number, input: number): number => {
    accumulator = (accumulator + Math.imul(input, prime2)) | 0;
    accumulator = rotateLeft(accumulator, 13);
    return Math.imul(accumulator, prime1) | 0;
  };

  let offset = 0;
  let hash: number;
  if (bytes.length >= 16) {
    let first = (XXHASH32_SEED + prime1 + prime2) | 0;
    let second = (XXHASH32_SEED + prime2) | 0;
    let third = XXHASH32_SEED | 0;
    let fourth = (XXHASH32_SEED - prime1) | 0;
    const limit = bytes.length - 16;
    do {
      first = round(first, bytes.readInt32LE(offset)); offset += 4;
      second = round(second, bytes.readInt32LE(offset)); offset += 4;
      third = round(third, bytes.readInt32LE(offset)); offset += 4;
      fourth = round(fourth, bytes.readInt32LE(offset)); offset += 4;
    } while (offset <= limit);
    hash = (rotateLeft(first, 1) + rotateLeft(second, 7) + rotateLeft(third, 12) + rotateLeft(fourth, 18)) | 0;
  } else {
    hash = (XXHASH32_SEED + prime5) | 0;
  }

  hash = (hash + bytes.length) | 0;
  while (offset + 4 <= bytes.length) {
    hash = (hash + Math.imul(bytes.readInt32LE(offset), prime3)) | 0;
    hash = Math.imul(rotateLeft(hash, 17), prime4) | 0;
    offset += 4;
  }
  while (offset < bytes.length) {
    hash = (hash + Math.imul(bytes[offset]!, prime5)) | 0;
    hash = Math.imul(rotateLeft(hash, 11), prime1) | 0;
    offset += 1;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, prime2) | 0;
  hash ^= hash >>> 13;
  hash = Math.imul(hash, prime3) | 0;
  hash ^= hash >>> 16;
  return hash >>> 0;
}

function encodeLz4Blocks(source: Buffer): Buffer {
  const chunks: Buffer[] = [];
  for (let offset = 0; offset < source.length; offset += LZ4_BLOCK_SIZE) {
    const block = source.subarray(offset, Math.min(source.length, offset + LZ4_BLOCK_SIZE));
    const compressed = compressLz4Block(block);
    const useCompressed = compressed.length < block.length;
    const data = useCompressed ? compressed : block;
    chunks.push(encodeLz4BlockHeader(useCompressed ? 0x20 : 0x10, data.length, block.length, transportBlockChecksum(block)), data);
  }
  chunks.push(encodeLz4BlockHeader(0x10, 0, 0, 0));
  return Buffer.concat(chunks);
}

function encodeLz4BlockHeader(method: number, compressedLength: number, decompressedLength: number, checksum: number): Buffer {
  const header = Buffer.alloc(LZ4_BLOCK_HEADER_BYTES);
  LZ4_BLOCK_MAGIC.copy(header);
  header[8] = method | LZ4_COMPRESSION_LEVEL;
  header.writeInt32LE(compressedLength, 9);
  header.writeInt32LE(decompressedLength, 13);
  header.writeUInt32LE(checksum, 17);
  return header;
}

function compressLz4Block(source: Buffer): Buffer {
  if (source.length < 13) return source;
  const output = Buffer.allocUnsafe(source.length + Math.ceil(source.length / 255) + 16);
  const hashTable = new Int32Array(1 << 16);
  hashTable.fill(-1);
  let outputOffset = 0;
  let anchor = 0;
  let cursor = 0;
  const lastMatchStart = source.length - 12;
  const lastMatchEnd = source.length - 5;

  while (cursor <= lastMatchStart) {
    const sequence = source.readUInt32LE(cursor);
    const hash = (Math.imul(sequence, 2_654_435_761) >>> 16) & 0xffff;
    const previous = hashTable[hash]!;
    hashTable[hash] = cursor;
    if (previous < 0 || cursor - previous > 0xffff || source.readUInt32LE(previous) !== sequence) {
      cursor += 1;
      continue;
    }

    let matchEnd = cursor + 4;
    const safeMatchEnd = Math.min(lastMatchEnd, source.length);
    while (matchEnd < safeMatchEnd && source[previous + (matchEnd - cursor)] === source[matchEnd]) matchEnd += 1;
    const literalLength = cursor - anchor;
    const matchLength = matchEnd - cursor;
    const tokenOffset = outputOffset++;
    output[tokenOffset] = (Math.min(literalLength, 15) << 4) | Math.min(matchLength - 4, 15);
    if (literalLength >= 15) outputOffset = writeLz4Length(output, outputOffset, literalLength - 15);
    source.copy(output, outputOffset, anchor, cursor);
    outputOffset += literalLength;
    output.writeUInt16LE(cursor - previous, outputOffset);
    outputOffset += 2;
    if (matchLength - 4 >= 15) outputOffset = writeLz4Length(output, outputOffset, matchLength - 19);

    const matchedFrom = cursor;
    cursor = matchEnd;
    anchor = cursor;
    for (let position = matchedFrom + 1; position < cursor && position <= lastMatchStart; position += 1) {
      const nextSequence = source.readUInt32LE(position);
      const nextHash = (Math.imul(nextSequence, 2_654_435_761) >>> 16) & 0xffff;
      hashTable[nextHash] = position;
    }
  }

  const literalLength = source.length - anchor;
  output[outputOffset++] = Math.min(literalLength, 15) << 4;
  if (literalLength >= 15) outputOffset = writeLz4Length(output, outputOffset, literalLength - 15);
  source.copy(output, outputOffset, anchor);
  outputOffset += literalLength;
  return output.subarray(0, outputOffset);
}

function writeLz4Length(output: Buffer, offset: number, length: number): number {
  while (length >= 255) {
    output[offset++] = 255;
    length -= 255;
  }
  output[offset++] = length;
  return offset;
}

function decodeLz4Blocks(stream: Buffer): Buffer {
  const blocks: Buffer[] = [];
  let totalLength = 0;
  let offset = 0;
  let terminated = false;

  while (offset < stream.length) {
    if (stream.length - offset < LZ4_BLOCK_HEADER_BYTES || !stream.subarray(offset, offset + 8).equals(LZ4_BLOCK_MAGIC)) {
      throw new Error("invalid LZ4 transport block header");
    }
    const token = stream[offset + 8]!;
    const blockType = token & 0xf0;
    const compressionLevel = (token & 0x0f) + 10;
    const compressedLength = stream.readInt32LE(offset + 9);
    const decompressedLength = stream.readInt32LE(offset + 13);
    const checksum = stream.readUInt32LE(offset + 17);
    offset += LZ4_BLOCK_HEADER_BYTES;

    if (compressedLength < 0 || decompressedLength < 0 || compressedLength > 32 * 1024 * 1024
      || decompressedLength > 2 ** compressionLevel) {
      throw new RangeError("invalid LZ4 transport block length");
    }
    if (decompressedLength === 0 && compressedLength === 0) {
      if (blockType !== 0x10 || checksum !== 0) throw new Error("invalid LZ4 transport terminator");
      terminated = true;
      break;
    }
    if (decompressedLength === 0 || compressedLength === 0 || stream.length - offset < compressedLength) {
      throw new Error("truncated LZ4 transport block");
    }
    const source = stream.subarray(offset, offset + compressedLength);
    offset += compressedLength;
    const block = blockType === 0x10
      ? Buffer.from(source)
      : blockType === 0x20
        ? decompressLz4Block(source, decompressedLength)
        : undefined;
    if (!block) throw new Error(`unsupported LZ4 transport block type [${blockType}]`);
    if (block.length !== decompressedLength) throw new Error("LZ4 transport block length did not match its header");
    if (transportBlockChecksum(block) !== checksum) throw new Error("LZ4 transport block checksum did not match");
    totalLength += block.length;
    if (totalLength > MAX_DECOMPRESSED_MESSAGE_BYTES) {
      throw new RangeError(`decompressed transport message exceeds [${MAX_DECOMPRESSED_MESSAGE_BYTES}] bytes`);
    }
    blocks.push(block);
  }

  if (!terminated || offset !== stream.length) throw new Error("LZ4 transport stream is missing its terminator or has trailing data");
  return Buffer.concat(blocks, totalLength);
}

function decompressLz4Block(source: Buffer, expectedLength: number): Buffer {
  const output = Buffer.allocUnsafe(expectedLength);
  let inputOffset = 0;
  let outputOffset = 0;

  while (inputOffset < source.length) {
    const token = source[inputOffset++]!;
    let literalLength = token >>> 4;
    if (literalLength === 15) {
      let extension: number;
      do {
        if (inputOffset >= source.length) throw new Error("truncated LZ4 literal length");
        extension = source[inputOffset++]!;
        literalLength += extension;
      } while (extension === 255);
    }
    if (inputOffset + literalLength > source.length || outputOffset + literalLength > expectedLength) {
      throw new Error("invalid LZ4 literal run");
    }
    source.copy(output, outputOffset, inputOffset, inputOffset + literalLength);
    inputOffset += literalLength;
    outputOffset += literalLength;
    if (inputOffset === source.length) break;
    if (inputOffset + 2 > source.length) throw new Error("truncated LZ4 match offset");

    const matchOffset = source.readUInt16LE(inputOffset);
    inputOffset += 2;
    if (matchOffset === 0 || matchOffset > outputOffset) throw new Error("invalid LZ4 match offset");
    let matchLength = (token & 0x0f) + 4;
    if ((token & 0x0f) === 15) {
      let extension: number;
      do {
        if (inputOffset >= source.length) throw new Error("truncated LZ4 match length");
        extension = source[inputOffset++]!;
        matchLength += extension;
      } while (extension === 255);
    }
    if (outputOffset + matchLength > expectedLength) throw new Error("invalid LZ4 match run");
    for (let index = 0; index < matchLength; index += 1) {
      output[outputOffset + index] = output[outputOffset + index - matchOffset]!;
    }
    outputOffset += matchLength;
  }

  if (outputOffset !== expectedLength) throw new Error("LZ4 block did not produce its declared decompressed length");
  return output;
}
