const CODEC_MAGIC = 0x3fd76c17;
const FOOTER_MAGIC = (~CODEC_MAGIC) >>> 0;
const FOOTER_LENGTH = 16;
const MAX_COLLECTION_SIZE = 1_000_000;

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

export interface LuceneIndexHeader {
  codec: string;
  version: number;
  id: Buffer;
  suffix: string;
  position: number;
}

export class LuceneFileInput {
  readonly fileName: string;
  readonly #bytes: Buffer;
  readonly #end: number;
  #position: number;

  constructor(fileName: string, bytes: Buffer, start = 0, end = bytes.length) {
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end < start || end > bytes.length) {
      throw new RangeError(`Lucene file [${fileName}] has an invalid input range`);
    }
    this.fileName = fileName;
    this.#bytes = bytes;
    this.#position = start;
    this.#end = end;
  }

  get position(): number {
    return this.#position;
  }

  get remaining(): number {
    return this.#end - this.#position;
  }

  readByte(): number {
    this.#ensure(1);
    return this.#bytes[this.#position++]!;
  }

  readSignedByte(): number {
    const value = this.readByte();
    return value > 0x7f ? value - 0x100 : value;
  }

  readInt32(): number {
    this.#ensure(4);
    const value = this.#bytes.readInt32LE(this.#position);
    this.#position += 4;
    return value;
  }

  readInt32BE(): number {
    this.#ensure(4);
    const value = this.#bytes.readInt32BE(this.#position);
    this.#position += 4;
    return value;
  }

  readUInt32(): number {
    this.#ensure(4);
    const value = this.#bytes.readUInt32BE(this.#position);
    this.#position += 4;
    return value;
  }

  readUInt32LE(): number {
    this.#ensure(4);
    const value = this.#bytes.readUInt32LE(this.#position);
    this.#position += 4;
    return value;
  }

  readInt64(): bigint {
    this.#ensure(8);
    const value = this.#bytes.readBigInt64LE(this.#position);
    this.#position += 8;
    return value;
  }

  readInt64BE(): bigint {
    this.#ensure(8);
    const value = this.#bytes.readBigInt64BE(this.#position);
    this.#position += 8;
    return value;
  }

  readVInt(): number {
    let value = 0;
    let shift = 0;
    for (let index = 0; index < 5; index += 1) {
      const byte = this.readByte();
      if (index === 4 && (byte & 0xf0) !== 0) throw this.#invalid("VInt exceeds the 32-bit range");
      value += (byte & 0x7f) * 2 ** shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw this.#invalid("VInt exceeds five bytes");
  }

  readVLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 9; index += 1) {
      const byte = this.readByte();
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (value > 0x7fff_ffff_ffff_ffffn) throw this.#invalid("VLong exceeds the signed 64-bit range");
        return value;
      }
      shift += 7n;
    }
    throw this.#invalid("VLong exceeds nine bytes");
  }

  readZInt(): number {
    const value = this.readVInt();
    return (value >>> 1) ^ -(value & 1);
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw this.#invalid(`string length [${length}] exceeds the remaining file`);
    const value = this.#bytes.toString("utf8", this.#position, this.#position + length);
    this.#position += length;
    return value;
  }

  readBytes(length: number): Buffer {
    this.#ensure(length);
    const value = this.#bytes.subarray(this.#position, this.#position + length);
    this.#position += length;
    return value;
  }

  skip(length: number): void {
    this.#ensure(length);
    this.#position += length;
  }

  readStringMap(): Record<string, string> {
    const count = this.#readCollectionSize("map");
    const values: Record<string, string> = Object.create(null) as Record<string, string>;
    for (let index = 0; index < count; index += 1) values[this.readString()] = this.readString();
    return values;
  }

  readStringSet(): Set<string> {
    const count = this.#readCollectionSize("set");
    const values = new Set<string>();
    for (let index = 0; index < count; index += 1) {
      const value = this.readString();
      if (values.has(value)) throw this.#invalid(`set contains duplicate value [${value}]`);
      values.add(value);
    }
    return values;
  }

  readIndexHeader(): LuceneIndexHeader {
    if (this.readUInt32() !== CODEC_MAGIC) throw this.#invalid("codec header magic does not match");
    const codec = this.readString();
    const version = this.readInt32BE();
    const id = this.readBytes(16);
    const suffix = this.#readStringBytes();
    return { codec, version, id: Buffer.from(id), suffix, position: this.#position };
  }

  #readCollectionSize(label: string): number {
    const size = this.readVInt();
    if (size > MAX_COLLECTION_SIZE) throw this.#invalid(`${label} size [${size}] exceeds [${MAX_COLLECTION_SIZE}]`);
    return size;
  }

  #readStringBytes(): string {
    const length = this.readByte();
    if (length > this.remaining) throw this.#invalid(`string length [${length}] exceeds the remaining file`);
    const value = this.#bytes.toString("utf8", this.#position, this.#position + length);
    this.#position += length;
    return value;
  }

  #ensure(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
      throw this.#invalid(`read length [${length}] exceeds the remaining file`);
    }
  }

  #invalid(message: string): Error {
    return new Error(`Invalid Lucene file [${this.fileName}]: ${message}`);
  }
}

export function verifyLuceneFooter(fileName: string, bytes: Buffer): void {
  if (bytes.length < FOOTER_LENGTH) throw new Error(`Lucene file [${fileName}] is shorter than its footer`);
  const footerOffset = bytes.length - FOOTER_LENGTH;
  verifyLuceneFooterTrailer(fileName, bytes.subarray(footerOffset));
  let checksum = 0xffff_ffff;
  for (let position = 0; position < bytes.length - 8; position += 1) {
    checksum = CRC32_TABLE[(checksum ^ bytes[position]!) & 0xff]! ^ (checksum >>> 8);
  }
  const actual = BigInt((checksum ^ 0xffff_ffff) >>> 0);
  const expected = bytes.readBigUInt64BE(bytes.length - 8);
  if (actual !== expected) throw new Error(`Lucene file [${fileName}] failed its footer checksum`);
}

export function verifyLuceneFooterTrailer(fileName: string, footer: Buffer): void {
  if (footer.length !== FOOTER_LENGTH
    || footer.readUInt32BE(0) !== FOOTER_MAGIC
    || footer.readUInt32BE(4) !== 0) {
    throw new Error(`Lucene file [${fileName}] has an invalid footer`);
  }
}
