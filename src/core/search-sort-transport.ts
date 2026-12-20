import { decodeTransportVInt, encodeTransportVInt } from "./transport-wire.js";

const MAX_SORTS = 1_024;
const SORT_MODES = ["min", "max", "sum", "avg", "median"] as const;

type SortFieldOptions = {
  order?: unknown;
  missing?: unknown;
  mode?: unknown;
  unmapped_type?: unknown;
  numeric_type?: unknown;
  format?: unknown;
  nested?: unknown;
};

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeOptionalString(value: unknown, name: string): Buffer {
  if (value === undefined) return Buffer.from([0]);
  if (typeof value !== "string") throw new TypeError(`cross-cluster Search sort [${name}] must be a string`);
  return Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

function encodeInt32(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32BE(value);
  return bytes;
}

function encodeInt64(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(value);
  return bytes;
}

function encodeGenericSortValue(value: unknown): Buffer {
  if (value === null || value === undefined) return Buffer.from([0xff]);
  if (typeof value === "string") return Buffer.concat([Buffer.from([0]), encodeString(value)]);
  if (typeof value === "boolean") return Buffer.from([5, value ? 1 : 0]);
  if (typeof value === "number" && Number.isFinite(value)) {
    if (Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff) {
      return Buffer.concat([Buffer.from([1]), encodeInt32(value)]);
    }
    if (Number.isSafeInteger(value)) return Buffer.concat([Buffer.from([2]), encodeInt64(BigInt(value))]);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleBE(value);
    return Buffer.concat([Buffer.from([4]), bytes]);
  }
  throw new TypeError("cross-cluster Search sort [missing] must be a string, number, boolean, null, or _first/_last");
}

function normalizeSortEntries(sort: unknown): unknown[] {
  if (sort === undefined || sort === null) return [];
  if (Array.isArray(sort)) return sort;
  if (typeof sort === "string") return [sort];
  if (typeof sort === "object") return Object.entries(sort).map(([field, order]) => ({ [field]: order }));
  throw new TypeError("cross-cluster Search [sort] must be a string, object, or array");
}

function sortOrder(value: unknown): "asc" | "desc" {
  if (value === undefined) return "asc";
  if (typeof value !== "string" || (value.toLowerCase() !== "asc" && value.toLowerCase() !== "desc")) {
    throw new TypeError("cross-cluster Search sort [order] must be [asc] or [desc]");
  }
  return value.toLowerCase() as "asc" | "desc";
}

function sortBuilder(entry: unknown): Buffer {
  if (typeof entry === "string") entry = { [entry]: entry === "_score" ? "desc" : "asc" };
  if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
    throw new TypeError("cross-cluster Search sort entries must name one field");
  }
  const fields = Object.entries(entry);
  if (fields.length !== 1) throw new TypeError("cross-cluster Search sort entries must name exactly one field");
  const [field, rawOptions] = fields[0]!;
  if (field.length === 0) throw new TypeError("cross-cluster Search sort field cannot be empty");
  const options: SortFieldOptions = typeof rawOptions === "string" || rawOptions === undefined
    ? { order: rawOptions }
    : typeof rawOptions === "object" && rawOptions !== null && !Array.isArray(rawOptions)
      ? rawOptions as SortFieldOptions
      : (() => { throw new TypeError(`cross-cluster Search sort [${field}] must be a direction or object`); })();
  const order = sortOrder(field === "_score" ? options.order ?? "desc" : options.order);
  if (field === "_score") {
    const unsupported = Object.entries(options).find(([key, value]) => key !== "order" && value !== undefined);
    if (unsupported) throw new TypeError(`cross-cluster Search [_score] sort does not support [${unsupported[0]}]`);
    return Buffer.concat([encodeString("_score"), encodeTransportVInt(order === "asc" ? 0 : 1)]);
  }

  if (options.nested !== undefined) throw new TypeError("cross-cluster Search field sort does not yet support [nested]");
  const mode = options.mode;
  const modeOrdinal = mode === undefined ? undefined : SORT_MODES.indexOf(String(mode).toLowerCase() as typeof SORT_MODES[number]);
  if (mode !== undefined && modeOrdinal === -1) throw new TypeError("cross-cluster Search sort [mode] is invalid");
  const missing = options.missing;
  const missingBytes = encodeGenericSortValue(missing);
  return Buffer.concat([
    encodeString("field_sort"),
    encodeString(field),
    missingBytes,
    Buffer.from([1]), encodeTransportVInt(order === "asc" ? 0 : 1),
    modeOrdinal === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeTransportVInt(modeOrdinal)]),
    encodeOptionalString(options.unmapped_type, "unmapped_type"),
    Buffer.from([0]), // nested sort
    encodeOptionalString(options.numeric_type, "numeric_type"),
    encodeOptionalString(options.format, "format"),
  ]);
}

export function encodeSearchSorts(sort: unknown): Buffer {
  const entries = normalizeSortEntries(sort);
  if (entries.length > MAX_SORTS) throw new RangeError(`cross-cluster Search supports at most [${MAX_SORTS}] sort fields`);
  if (entries.length === 0) return Buffer.from([0]);
  return Buffer.concat([Buffer.from([1]), encodeTransportVInt(entries.length), ...entries.map(sortBuilder)]);
}

class SortReader {
  readonly buffer: Buffer;
  #offset: number;

  constructor(buffer: Buffer, offset: number) {
    this.buffer = buffer;
    this.#offset = offset;
  }

  get offset(): number { return this.#offset; }
  get remaining(): number { return this.buffer.length - this.#offset; }

  readByte(): number {
    if (this.remaining < 1) throw new RangeError("incomplete Elasticsearch Search sort payload");
    return this.buffer[this.#offset++]!;
  }

  readVInt(): number {
    const decoded = decodeTransportVInt(this.buffer, this.#offset);
    this.#offset += decoded.bytesRead;
    return decoded.value;
  }

  readInt(): number {
    if (this.remaining < 4) throw new RangeError("incomplete Elasticsearch Search sort integer");
    const value = this.buffer.readInt32BE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readLong(): bigint {
    if (this.remaining < 8) throw new RangeError("incomplete Elasticsearch Search sort long");
    const value = this.buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readFloat(): number {
    if (this.remaining < 4) throw new RangeError("incomplete Elasticsearch Search sort float");
    const value = this.buffer.readFloatBE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readDouble(): number {
    if (this.remaining < 8) throw new RangeError("incomplete Elasticsearch Search sort double");
    const value = this.buffer.readDoubleBE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete Elasticsearch Search sort string");
    const value = this.buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readOptionalString(): string | undefined {
    const present = this.readByte();
    if (present === 0) return undefined;
    if (present !== 1) throw new Error(`invalid Elasticsearch Search sort optional-string flag [${present}]`);
    return this.readString();
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value === 0) return false;
    if (value === 1) return true;
    throw new Error(`invalid Elasticsearch Search sort boolean [${value}]`);
  }

  readGenericValue(): unknown {
    const type = this.readByte();
    switch (type) {
      case 0: return this.readString();
      case 1: return this.readInt();
      case 2: {
        const value = this.readLong();
        return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
      }
      case 3: return this.readFloat();
      case 4: return this.readDouble();
      case 5: {
        const value = this.readByte();
        if (value !== 0 && value !== 1) throw new Error(`invalid Elasticsearch Search sort boolean [${value}]`);
        return value === 1;
      }
      case 6: {
        const length = this.readVInt();
        if (length > this.remaining) throw new RangeError("incomplete Elasticsearch Search sort byte array");
        const value = Buffer.from(this.buffer.subarray(this.#offset, this.#offset + length));
        this.#offset += length;
        return value.toString("utf8");
      }
      case 255: return null;
      default: throw new Error(`unsupported Elasticsearch Search sort missing-value type [${type}]`);
    }
  }

  readBytesRef(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete Elasticsearch Search sort bytes reference");
    const value = this.buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readOptionalSortString(): string | undefined { return this.readOptionalString(); }

  readSortOrder(): "asc" | "desc" {
    const value = this.readVInt();
    if (value === 0) return "asc";
    if (value === 1) return "desc";
    throw new Error(`invalid Elasticsearch Search sort order [${value}]`);
  }
}

function decodeFieldSort(reader: SortReader): Record<string, unknown> {
  const field = reader.readString();
  const missing = reader.readGenericValue();
  const hasOrder = reader.readByte();
  const order = hasOrder === 0 ? "asc" : hasOrder === 1 ? reader.readSortOrder() : undefined;
  if (order === undefined) throw new Error(`invalid Elasticsearch Search sort order flag [${hasOrder}]`);
  const hasMode = reader.readByte();
  let mode: string | undefined;
  if (hasMode === 1) {
    const ordinal = reader.readVInt();
    mode = SORT_MODES[ordinal];
    if (mode === undefined) throw new Error(`invalid Elasticsearch Search sort mode [${ordinal}]`);
  } else if (hasMode !== 0) {
    throw new Error(`invalid Elasticsearch Search sort mode flag [${hasMode}]`);
  }
  const unmappedType = reader.readOptionalSortString();
  const hasNested = reader.readByte();
  if (hasNested !== 0) throw new Error("cross-cluster Search does not yet support nested field sorts");
  const numericType = reader.readOptionalSortString();
  const format = reader.readOptionalSortString();
  const options: Record<string, unknown> = { order };
  if (missing !== null && missing !== undefined) options.missing = missing;
  if (mode !== undefined) options.mode = mode;
  if (unmappedType !== undefined) options.unmapped_type = unmappedType;
  if (numericType !== undefined) options.numeric_type = numericType;
  if (format !== undefined) options.format = format;
  return { [field]: options };
}

export function decodeSearchSorts(buffer: Buffer, offset: number): { sorts: unknown[]; bytesRead: number } {
  const reader = new SortReader(buffer, offset);
  const count = reader.readVInt();
  if (count > MAX_SORTS) throw new RangeError(`Elasticsearch Search sort count exceeds [${MAX_SORTS}]`);
  const sorts: unknown[] = [];
  for (let index = 0; index < count; index += 1) {
    const type = reader.readString();
    if (type === "_score") {
      sorts.push({ _score: reader.readSortOrder() });
    } else if (type === "field_sort") {
      sorts.push(decodeFieldSort(reader));
    } else {
      throw new Error(`cross-cluster Search does not yet support sort builder [${type}]`);
    }
  }
  return { sorts, bytesRead: reader.offset - offset };
}

function encodeLuceneSortValue(value: unknown): Buffer {
  if (value === null || value === undefined) return Buffer.from([0]);
  if (typeof value === "string") return Buffer.concat([Buffer.from([1]), encodeString(value)]);
  if (typeof value === "boolean") return Buffer.from([8, value ? 1 : 0]);
  if (typeof value === "number" && Number.isFinite(value)) {
    if (Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff) {
      return Buffer.concat([Buffer.from([2]), encodeInt32(value)]);
    }
    if (Number.isSafeInteger(value)) return Buffer.concat([Buffer.from([3]), encodeInt64(BigInt(value))]);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleBE(value);
    return Buffer.concat([Buffer.from([5]), bytes]);
  }
  throw new TypeError("cross-cluster Search cannot encode this sort value type");
}

export function encodeSearchSortValues(values: unknown[] | undefined): Buffer {
  const encoded = values ?? [];
  return Buffer.concat([encodeTransportVInt(encoded.length), ...encoded.map(encodeLuceneSortValue)]);
}

function readLuceneSortValue(reader: SortReader): unknown {
  const type = reader.readByte();
  switch (type) {
    case 0: return null;
    case 1: return reader.readString();
    case 2: return reader.readInt();
    case 3: {
      const value = reader.readLong();
      return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
    }
    case 4: return reader.readFloat();
    case 5: return reader.readDouble();
    case 6: return ((reader.readByte() << 24) >> 24);
    case 7: {
      const first = reader.readByte();
      const second = reader.readByte();
      return (first << 8 | second) << 16 >> 16;
    }
    case 8: {
      const value = reader.readByte();
      if (value !== 0 && value !== 1) throw new Error(`invalid Elasticsearch Search sort boolean [${value}]`);
      return value === 1;
    }
    case 9: return reader.readBytesRef();
    case 10: return reader.readString();
    default: throw new Error(`unsupported Elasticsearch Search sort value type [${type}]`);
  }
}

function decodeLuceneSortValues(reader: SortReader): unknown[] {
  const count = reader.readVInt();
  if (count > MAX_SORTS) throw new RangeError(`Elasticsearch Search sort value count exceeds [${MAX_SORTS}]`);
  return Array.from({ length: count }, () => readLuceneSortValue(reader));
}

export function decodeSearchSortValues(buffer: Buffer, offset: number): { formatted: unknown[]; bytesRead: number } {
  const reader = new SortReader(buffer, offset);
  const formatted = decodeLuceneSortValues(reader);
  decodeLuceneSortValues(reader);
  return { formatted, bytesRead: reader.offset - offset };
}

export function decodeSearchSortFieldMetadata(buffer: Buffer, offset: number): { bytesRead: number } {
  const reader = new SortReader(buffer, offset);
  const present = reader.readByte();
  if (present === 1) {
    const count = reader.readVInt();
    if (count > MAX_SORTS) throw new RangeError(`Elasticsearch Search sort-field count exceeds [${MAX_SORTS}]`);
    for (let index = 0; index < count; index += 1) {
      const hasField = reader.readByte();
      if (hasField === 1) reader.readString();
      else if (hasField !== 0) throw new Error(`invalid Elasticsearch Search sort-field name flag [${hasField}]`);
      reader.readVInt(); // Lucene sort field type
      const missingType = reader.readByte();
      if (missingType === 0) reader.readGenericValue();
      else if (missingType !== 1 && missingType !== 2) {
        throw new Error(`invalid Elasticsearch Search sort-field missing-value type [${missingType}]`);
      }
      reader.readBoolean(); // reverse
    }
  } else if (present !== 0) {
    throw new Error(`invalid Elasticsearch Search sort-field metadata flag [${present}]`);
  }
  return { bytesRead: reader.offset - offset };
}
