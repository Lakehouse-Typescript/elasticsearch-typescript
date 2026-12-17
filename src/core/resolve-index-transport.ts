import { encodeTransportVInt, type ElasticsearchTransportPacket } from "./transport-wire.js";
import type {
  IndexModeName,
  ResolveIndexResponse,
  ResolvedAliasEntry,
  ResolvedDataStreamEntry,
  ResolvedIndexEntry,
} from "./resolve-index.js";

export const RESOLVE_INDEX_ACTION = "indices:admin/resolve/index";

export class RemoteResolveIndexActionError extends Error {
  constructor() {
    super("remote Resolve Index transport action failed");
    this.name = "RemoteResolveIndexActionError";
  }
}

const TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE = 9_192_000;
const TRANSPORT_VERSION_RESOLVE_INDEX_MODE_ADDED = 9_141_000;
const TRANSPORT_VERSION_RESOLVE_INDEX_MODE_FILTER = 9_149_000;
const TRANSPORT_VERSION_RESOLVED_INDEX_EXPRESSIONS = 9_187_000;
const MAX_COLLECTION_SIZE = 100_000;
const INDEX_MODES: readonly IndexModeName[] = [
  "standard",
  "time_series",
  "logsdb",
  "lookup",
  "columnar",
  "logsdb_columnar",
  "vectordb_document",
  "vectordb_columnar",
];

export interface ResolveIndexRequestOptions {
  allowNoIndices?: boolean;
  ignoreUnavailable?: boolean;
  expandOpen?: boolean;
  expandClosed?: boolean;
  expandHidden?: boolean;
  modes?: IndexModeName[];
}

export interface ResolveIndexRequest {
  names: string[];
  options: Required<ResolveIndexRequestOptions>;
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeStringArray(values: string[]): Buffer {
  return Buffer.concat([encodeTransportVInt(values.length), ...values.map(encodeString)]);
}

function encodeEnumSet(values: number[]): Buffer {
  const ordinals = [...new Set(values)].sort((left, right) => left - right);
  return Buffer.concat([encodeTransportVInt(ordinals.length), ...ordinals.map(encodeTransportVInt)]);
}

function encodeBoolean(value: boolean): Buffer {
  return Buffer.from([value ? 1 : 0]);
}

class ResolveIndexReader {
  readonly #buffer: Buffer;
  #offset: number;

  constructor(buffer: Buffer, offset = 0) {
    this.#buffer = buffer;
    this.#offset = offset;
  }

  get remaining(): number {
    return this.#buffer.length - this.#offset;
  }

  readByte(): number {
    if (this.remaining < 1) throw new RangeError("incomplete Resolve Index transport payload");
    return this.#buffer[this.#offset++]!;
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value !== 0 && value !== 1) throw new Error(`invalid Resolve Index transport boolean [${value}]`);
    return value === 1;
  }

  readLong(): bigint {
    if (this.remaining < 8) throw new RangeError("incomplete Resolve Index parent task ID");
    const value = this.#buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readVInt(): number {
    let value = 0;
    let shift = 0;
    for (let index = 0; index < 5; index += 1) {
      const byte = this.readByte();
      if (index === 4 && (byte & 0xf8) !== 0) throw new RangeError("Resolve Index transport VInt exceeds signed 32-bit range");
      value += (byte & 0x7f) * 2 ** shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw new RangeError("Resolve Index transport VInt exceeds five bytes");
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete Resolve Index transport string");
    const value = this.#buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readCount(label: string): number {
    const count = this.readVInt();
    if (count > MAX_COLLECTION_SIZE) throw new RangeError(`Resolve Index ${label} exceeds [${MAX_COLLECTION_SIZE}]`);
    return count;
  }

  readEnumSet(label: string): number[] {
    return Array.from({ length: this.readCount(label) }, () => this.readVInt());
  }

  readStringArray(label: string): string[] {
    return Array.from({ length: this.readCount(label) }, () => this.readString());
  }

  readOptionalString(): string | undefined {
    return this.readBoolean() ? this.readString() : undefined;
  }

  expectEnd(): void {
    if (this.remaining !== 0) throw new Error("Resolve Index transport request contains trailing bytes");
  }
}

function decodeModes(ordinals: number[]): IndexModeName[] {
  return ordinals.map((ordinal) => {
    const value = INDEX_MODES[ordinal];
    if (value === undefined) throw new Error(`Resolve Index request contains unsupported index mode [${ordinal}]`);
    return value;
  });
}

function modeCode(mode: number): IndexModeName {
  const value = INDEX_MODES[mode];
  if (value === undefined) throw new Error(`Resolve Index response contains unsupported index mode [${mode}]`);
  return value;
}

export function encodeResolveIndexRequestPayload(
  names: string[],
  options: ResolveIndexRequestOptions,
  transportVersion: number,
): Buffer {
  const optionOrdinals = [
    ...(options.ignoreUnavailable ? [0] : []),
    ...(options.allowNoIndices !== false ? [2] : []),
    7,
  ];
  const wildcardOrdinals = [
    ...(options.expandOpen !== false ? [0] : []),
    ...(options.expandClosed ? [1] : []),
    ...(options.expandHidden ? [2] : []),
  ];
  const modeOrdinals = (options.modes ?? []).map((mode) => {
    const ordinal = INDEX_MODES.indexOf(mode);
    if (ordinal < 0) throw new TypeError(`unsupported Elasticsearch index mode [${mode}]`);
    return ordinal;
  });
  return Buffer.concat([
    encodeString(""),
    encodeStringArray(names),
    encodeEnumSet(optionOrdinals),
    encodeEnumSet(wildcardOrdinals),
    ...(transportVersion >= TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE ? [encodeBoolean(false)] : []),
    ...(transportVersion >= TRANSPORT_VERSION_RESOLVE_INDEX_MODE_FILTER ? [encodeEnumSet(modeOrdinals)] : []),
  ]);
}

export function decodeResolveIndexRequestPayload(payload: Buffer, transportVersion: number): ResolveIndexRequest {
  const reader = new ResolveIndexReader(payload);
  const parentTaskNodeId = reader.readString();
  if (parentTaskNodeId.length > 0) reader.readLong();
  const names = reader.readStringArray("names");
  const optionOrdinals = new Set(reader.readEnumSet("indices options"));
  const wildcardOrdinals = new Set(reader.readEnumSet("wildcard states"));
  if (transportVersion >= TRANSPORT_VERSION_9_2_4_INDICES_OPTIONS_RESOLUTION_MODE) reader.readBoolean();
  const modes = transportVersion >= TRANSPORT_VERSION_RESOLVE_INDEX_MODE_FILTER
    ? decodeModes(reader.readEnumSet("index modes"))
    : [];
  reader.expectEnd();
  return {
    names,
    options: {
      ignoreUnavailable: optionOrdinals.has(0),
      allowNoIndices: optionOrdinals.has(2),
      expandOpen: wildcardOrdinals.has(0),
      expandClosed: wildcardOrdinals.has(1),
      expandHidden: wildcardOrdinals.has(2),
      modes,
    },
  };
}

function encodeIndex(index: ResolvedIndexEntry, transportVersion: number): Buffer {
  const parts = [
    encodeString(index.name),
    encodeStringArray(index.aliases ?? []),
    encodeStringArray(index.attributes),
    index.data_stream === undefined
      ? encodeBoolean(false)
      : Buffer.concat([encodeBoolean(true), encodeString(index.data_stream)]),
  ];
  if (transportVersion >= TRANSPORT_VERSION_RESOLVE_INDEX_MODE_ADDED) {
    const mode = index.mode ?? "standard";
    parts.push(Buffer.from([INDEX_MODES.indexOf(mode)]));
  }
  return Buffer.concat(parts);
}

function encodeAlias(alias: ResolvedAliasEntry): Buffer {
  return Buffer.concat([encodeString(alias.name), encodeStringArray(alias.indices)]);
}

function encodeDataStream(dataStream: ResolvedDataStreamEntry): Buffer {
  return Buffer.concat([
    encodeString(dataStream.name),
    encodeStringArray(dataStream.backing_indices),
    encodeString(dataStream.timestamp_field),
  ]);
}

export function encodeResolveIndexResponsePayload(response: ResolveIndexResponse, transportVersion: number): Buffer {
  return Buffer.concat([
    encodeTransportVInt(response.indices.length),
    ...response.indices.map((index) => encodeIndex(index, transportVersion)),
    encodeTransportVInt(response.aliases.length),
    ...response.aliases.map(encodeAlias),
    encodeTransportVInt(response.data_streams.length),
    ...response.data_streams.map(encodeDataStream),
    ...(transportVersion >= TRANSPORT_VERSION_RESOLVED_INDEX_EXPRESSIONS ? [encodeBoolean(false)] : []),
  ]);
}

export function decodeResolveIndexResponse(
  packet: ElasticsearchTransportPacket,
  requestTransportVersion = packet.transportVersion,
): ResolveIndexResponse {
  if ((packet.status & 0x02) !== 0) throw new RemoteResolveIndexActionError();
  const reader = new ResolveIndexReader(packet.message, packet.variableHeaderLength);
  const indices = Array.from({ length: reader.readCount("index count") }, (): ResolvedIndexEntry => {
    const name = reader.readString();
    const aliases = reader.readStringArray("index aliases");
    const attributes = reader.readStringArray("index attributes");
    const data_stream = reader.readOptionalString();
    const mode = requestTransportVersion >= TRANSPORT_VERSION_RESOLVE_INDEX_MODE_ADDED
      ? modeCode(reader.readByte())
      : undefined;
    return {
      name,
      ...(aliases.length > 0 ? { aliases } : {}),
      attributes,
      ...(data_stream === undefined ? {} : { data_stream }),
      ...(mode === undefined ? {} : { mode }),
    };
  });
  const aliases = Array.from({ length: reader.readCount("alias count") }, (): ResolvedAliasEntry => ({
    name: reader.readString(),
    indices: reader.readStringArray("alias indices"),
  }));
  const data_streams = Array.from({ length: reader.readCount("data stream count") }, (): ResolvedDataStreamEntry => ({
    name: reader.readString(),
    backing_indices: reader.readStringArray("data stream backing indices"),
    timestamp_field: reader.readString(),
  }));
  return { indices, aliases, data_streams };
}
