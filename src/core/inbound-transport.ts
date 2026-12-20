import { createHash } from "node:crypto";
import { lookup } from "node:dns/promises";
import { isIP, type Socket } from "node:net";
import { deflateRawSync } from "node:zlib";
import type { IndexMetadata } from "./types.js";
import {
  decodeTransportVInt,
  encodeTransportPacket,
  encodeTransportVInt,
  encodeTransportPing,
  ElasticsearchTransportFrameDecoder,
  HANDSHAKE_ACTION_NAME,
  TRANSPORT_HANDSHAKE_ACTION_NAME,
  V9_HANDSHAKE_PROTOCOL_VERSION,
  type ElasticsearchTransportPacket,
} from "./transport-wire.js";
import {
  encodeRemoteTransportNode,
  decompressTransportPacket,
  REMOTE_CLUSTER_STATE_ACTION,
  type RemoteTransportNode,
} from "./transport-cluster-state.js";
import {
  compressTransportPacket,
  transportCompressionScheme,
  type TransportCompressionScheme,
} from "./transport-compression.js";

const TRANSPORT_VERSION_9_6_0 = 9_610_006;
const RELEASE_VERSION_ID_9_6_0 = 9_060_000;
const RELEASE_VERSION_9_6_0 = "9.6.0";
const INDEX_VERSION_9_6_0 = 9_127_000;
const MAPPING_TYPE = "_doc";
const DEFLATE_HEADER = Buffer.from([0x44, 0x46, 0x4c, 0]);
const EMPTY_TRANSPORT_HEADERS = Buffer.from([0, 0]);
const TRANSPORT_REQUEST_STATUS = 0x00;
const TRANSPORT_RESPONSE_STATUS = 0x01;
const TRANSPORT_HANDSHAKE_REQUEST_STATUS = 0x08;
const TRANSPORT_HANDSHAKE_RESPONSE_STATUS = 0x09;

export interface InboundTransportNodeInfo {
  id: string;
  name: string;
  host: string;
  ip: string;
  port: number;
  roles: string[];
}

export interface InboundTransportIndexMetadata {
  metadata: IndexMetadata;
  primaryTerms: number[];
}

export interface InboundTransportRequestContext {
  requestHeaders: ReadonlyMap<string, string>;
  responseHeaders: ReadonlyMap<string, string[]>;
  parentTaskId?: string;
  signal: AbortSignal;
}

export type InboundTransportActionHandler = (
  action: string,
  payload: Buffer,
  transportVersion: number,
  localNode: RemoteTransportNode,
  requestContext: InboundTransportRequestContext,
) => Buffer | undefined | Promise<Buffer | undefined>;

const ROLE_ABBREVIATIONS: Record<string, string> = {
  master: "m",
  data: "d",
  data_content: "c",
  data_hot: "h",
  data_warm: "w",
  data_cold: "c",
  data_frozen: "f",
  ingest: "i",
  ml: "l",
  remote_cluster_client: "r",
  transform: "t",
  voting_only: "v",
};

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function decodeString(buffer: Buffer, offset: number): { value: string; bytesRead: number } {
  const length = decodeTransportVInt(buffer, offset);
  const start = offset + length.bytesRead;
  const end = start + length.value;
  if (end > buffer.length) throw new RangeError("incomplete Elasticsearch transport string");
  return { value: buffer.toString("utf8", start, end), bytesRead: length.bytesRead + length.value };
}

function decodeStringMap(buffer: Buffer, offset: number): { values: Map<string, string>; bytesRead: number } {
  const count = decodeTransportVInt(buffer, offset);
  let cursor = offset + count.bytesRead;
  const values = new Map<string, string>();
  for (let index = 0; index < count.value; index += 1) {
    const key = decodeString(buffer, cursor);
    cursor += key.bytesRead;
    const value = decodeString(buffer, cursor);
    cursor += value.bytesRead;
    values.set(key.value, value.value);
  }
  return { values, bytesRead: cursor - offset };
}

function decodeStringListMap(buffer: Buffer, offset: number): { values: Map<string, string[]>; bytesRead: number } {
  const count = decodeTransportVInt(buffer, offset);
  let cursor = offset + count.bytesRead;
  const values = new Map<string, string[]>();
  for (let index = 0; index < count.value; index += 1) {
    const key = decodeString(buffer, cursor);
    cursor += key.bytesRead;
    const valueCount = decodeTransportVInt(buffer, cursor);
    cursor += valueCount.bytesRead;
    const list: string[] = [];
    for (let valueIndex = 0; valueIndex < valueCount.value; valueIndex += 1) {
      const value = decodeString(buffer, cursor);
      cursor += value.bytesRead;
      list.push(value.value);
    }
    values.set(key.value, list);
  }
  return { values, bytesRead: cursor - offset };
}

export function decodeElasticsearchTransportActionRequest(packet: ElasticsearchTransportPacket): {
  action: string;
  payload: Buffer;
  requestContext: Omit<InboundTransportRequestContext, "signal">;
} {
  if (packet.variableHeaderLength > packet.message.length) {
    throw new Error("Elasticsearch transport variable header exceeds its message");
  }
  const requestHeaders = decodeStringMap(packet.message, 0);
  const responseHeaders = decodeStringListMap(packet.message, requestHeaders.bytesRead);
  const actionOffset = requestHeaders.bytesRead + responseHeaders.bytesRead;
  const actionLength = decodeTransportVInt(packet.message, actionOffset);
  const actionStart = actionOffset + actionLength.bytesRead;
  const actionEnd = actionStart + actionLength.value;
  if (actionLength.value === 0 || actionEnd !== packet.variableHeaderLength) {
    throw new Error("Elasticsearch transport action name does not match its variable header");
  }
  const action = packet.message.toString("utf8", actionStart, actionEnd);
  let payloadOffset = packet.variableHeaderLength;
  const parentNode = decodeString(packet.message, payloadOffset);
  payloadOffset += parentNode.bytesRead;
  let parentTaskId: string | undefined;
  if (parentNode.value.length > 0) {
    if (packet.message.length - payloadOffset < 8) {
      throw new Error("Elasticsearch transport request has an incomplete parent task ID");
    }
    const taskId = packet.message.readBigInt64BE(payloadOffset);
    payloadOffset += 8;
    parentTaskId = `${parentNode.value}:${taskId}`;
  }
  return {
    action,
    payload: packet.message.subarray(payloadOffset),
    requestContext: {
      requestHeaders: requestHeaders.values,
      responseHeaders: responseHeaders.values,
      ...(parentTaskId === undefined ? {} : { parentTaskId }),
    },
  };
}

function decodeTcpHandshakePayload(payload: Buffer): { transportVersion: number; releaseVersion: string } {
  const length = decodeTransportVInt(payload, 0);
  const payloadStart = length.bytesRead;
  const payloadEnd = payloadStart + length.value;
  if (payloadEnd !== payload.length) throw new Error("invalid Elasticsearch TCP handshake payload length");
  const version = decodeTransportVInt(payload, payloadStart);
  const releaseVersion = decodeString(payload, payloadStart + version.bytesRead);
  if (payloadStart + version.bytesRead + releaseVersion.bytesRead !== payloadEnd) {
    throw new Error("Elasticsearch TCP handshake payload contains trailing bytes");
  }
  return { transportVersion: version.value, releaseVersion: releaseVersion.value };
}

function encodeTcpHandshakeResponse(request: ElasticsearchTransportPacket): Buffer {
  return encodeTransportPacket({
    requestId: request.requestId,
    status: TRANSPORT_HANDSHAKE_RESPONSE_STATUS,
    transportVersion: V9_HANDSHAKE_PROTOCOL_VERSION,
    variableHeaderLength: EMPTY_TRANSPORT_HEADERS.length,
    message: Buffer.concat([
      EMPTY_TRANSPORT_HEADERS,
      encodeTransportVInt(TRANSPORT_VERSION_9_6_0),
      encodeString(RELEASE_VERSION_9_6_0),
    ]),
  });
}

function encodeTransportHandshakeResponse(
  request: ElasticsearchTransportPacket,
  clusterName: string,
  node: RemoteTransportNode,
): Buffer {
  const payload = Buffer.concat([
    encodeTransportVInt(RELEASE_VERSION_ID_9_6_0),
    encodeString("typescript-source"),
    encodeRemoteTransportNode(node),
    encodeString(clusterName),
  ]);
  return encodeTransportPacket({
    requestId: request.requestId,
    status: TRANSPORT_RESPONSE_STATUS,
    transportVersion: request.transportVersion,
    variableHeaderLength: EMPTY_TRANSPORT_HEADERS.length,
    message: Buffer.concat([EMPTY_TRANSPORT_HEADERS, payload]),
  });
}

function encodeLong(value: bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(value);
  return bytes;
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("transport VLong must be a non-negative signed 64-bit integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function decodeVLong(buffer: Buffer, offset: number): { value: bigint; bytesRead: number } {
  let value = 0n;
  let shift = 0n;
  for (let index = 0; index < 9; index += 1) {
    const byte = buffer[offset + index];
    if (byte === undefined) throw new RangeError("incomplete Elasticsearch transport VLong");
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      if (value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("Elasticsearch transport VLong exceeds signed 64-bit range");
      return { value, bytesRead: index + 1 };
    }
    shift += 7n;
  }
  throw new RangeError("Elasticsearch transport VLong exceeds nine bytes");
}

function decodeZLong(buffer: Buffer, offset: number): { value: bigint; bytesRead: number } {
  const encoded = decodeVLong(buffer, offset);
  return { value: (encoded.value >> 1n) ^ -(encoded.value & 1n), bytesRead: encoded.bytesRead };
}

function decodeClusterStateRequest(payload: Buffer, transportVersion: number): {
  indices: string[];
  includeNodes: boolean;
  includeMetadata: boolean;
  includeRoutingTable: boolean;
  includeBlocks: boolean;
  includeCustoms: boolean;
} {
  let offset = 0;
  const masterTimeout = decodeZLong(payload, offset);
  offset += masterTimeout.bytesRead;
  if (offset >= payload.length) throw new RangeError("incomplete cluster-state request timeout unit");
  offset += 1;
  const masterTerm = decodeVLong(payload, offset);
  offset += masterTerm.bytesRead;
  if (offset >= payload.length || (payload[offset] !== 0 && payload[offset] !== 1)) {
    throw new Error("invalid cluster-state request local flag");
  }
  offset += 1;
  const flags = payload.subarray(offset, offset + 5);
  if (flags.length !== 5 || [...flags].some((flag) => flag !== 0 && flag !== 1)) {
    throw new Error("invalid cluster-state request flags");
  }
  offset += 5;
  const indexCount = decodeTransportVInt(payload, offset);
  offset += indexCount.bytesRead;
  const indices: string[] = [];
  for (let index = 0; index < indexCount.value; index += 1) {
    const name = decodeString(payload, offset);
    offset += name.bytesRead;
    indices.push(name.value);
  }
  for (let index = 0; index < 6; index += 1) {
    const option = decodeTransportVInt(payload, offset);
    offset += option.bytesRead;
  }
  if (transportVersion >= 9_192_000) {
    if (offset >= payload.length) throw new RangeError("incomplete cluster-state request resolution mode");
    offset += 1;
  }
  const nodesTimeout = decodeZLong(payload, offset);
  offset += nodesTimeout.bytesRead;
  if (offset >= payload.length) throw new RangeError("incomplete cluster-state request node timeout unit");
  offset += 1;
  if (offset >= payload.length || (payload[offset] !== 0 && payload[offset] !== 1)) {
    throw new Error("invalid cluster-state request metadata-version flag");
  }
  return {
    indices,
    includeRoutingTable: flags[0] === 1,
    includeNodes: flags[1] === 1,
    includeMetadata: flags[2] === 1,
    includeBlocks: flags[3] === 1,
    includeCustoms: flags[4] === 1,
  };
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  if (value === null || typeof value !== "object" || Array.isArray(value) || Buffer.isBuffer(value)) return undefined;
  return value as Record<string, unknown>;
}

function flattenSettings(value: Record<string, unknown>, prefix = "", result: Record<string, unknown> = {}): Record<string, unknown> {
  for (const [key, entry] of Object.entries(value)) {
    const name = prefix ? `${prefix}.${key}` : key;
    const nested = objectRecord(entry);
    if (nested) flattenSettings(nested, name, result);
    else result[name] = entry;
  }
  return result;
}

function encodeGenericSettingValue(value: unknown): Buffer {
  if (value === null || value === undefined) return Buffer.from([255]);
  if (Array.isArray(value)) {
    const strings = value.map((entry) => entry === null || entry === undefined ? "" : String(entry));
    return Buffer.concat([
      Buffer.from([7]),
      encodeTransportVInt(strings.length),
      ...strings.map((entry) => Buffer.concat([Buffer.from([0]), encodeString(entry)])),
    ]);
  }
  return Buffer.concat([Buffer.from([0]), encodeString(typeof value === "string" ? value : String(value))]);
}

function encodeOptionalBoolean(value: boolean | undefined): Buffer {
  return Buffer.from([value === undefined ? 2 : value ? 1 : 0]);
}

function normalizedIndexSettings(index: InboundTransportIndexMetadata): { values: Record<string, unknown>; routingShards: number } {
  const metadata = index.metadata;
  const values: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(flattenSettings(metadata.settings))) {
    values[name.startsWith("index.") ? name : `index.${name}`] = value;
  }
  const numberOfShards = index.primaryTerms.length;
  if (numberOfShards < 1) throw new Error(`index [${metadata.name}] has no primary shards`);
  const rawRoutingShards = values["index.number_of_routing_shards"];
  const routingShards = rawRoutingShards === undefined ? numberOfShards : Number(rawRoutingShards);
  if (!Number.isSafeInteger(routingShards) || routingShards < numberOfShards) {
    throw new Error(`index [${metadata.name}] has invalid routing shard count [${String(rawRoutingShards)}]`);
  }
  const createdAt = Date.parse(metadata.createdAt);
  if (!Number.isSafeInteger(createdAt) || createdAt < 0) {
    throw new Error(`index [${metadata.name}] has an invalid creation date`);
  }
  const uuid = metadata.uuid ?? createHash("sha256").update(`${metadata.name}\0${metadata.createdAt}`).digest("base64url").slice(0, 22);
  Object.assign(values, {
    "index.uuid": uuid,
    "index.creation_date": createdAt,
    "index.provided_name": metadata.name,
    "index.version.created": INDEX_VERSION_9_6_0,
    "index.number_of_shards": numberOfShards,
    "index.number_of_replicas": values["index.number_of_replicas"] ?? 1,
    "index.number_of_routing_shards": routingShards,
  });
  return { values, routingShards };
}

function encodeIndexSettings(values: Record<string, unknown>): Buffer {
  const entries = Object.entries(values).sort(([left], [right]) => left.localeCompare(right));
  return Buffer.concat([
    encodeTransportVInt(entries.length),
    ...entries.flatMap(([name, value]) => [encodeString(name), encodeGenericSettingValue(value)]),
  ]);
}

function compressedXContent(content: Buffer): { sha256: string; bytes: Buffer } {
  return {
    sha256: createHash("sha256").update(content).digest("base64"),
    bytes: Buffer.concat([DEFLATE_HEADER, deflateRawSync(content)]),
  };
}

function encodeCompressedXContentField(content: Buffer): Buffer {
  const compressed = compressedXContent(content);
  return Buffer.concat([encodeString(compressed.sha256), encodeTransportVInt(compressed.bytes.length), compressed.bytes]);
}

function mappingMetadata(index: InboundTransportIndexMetadata): {
  sha256: string;
  bytes: Buffer;
  routingRequired: boolean;
} {
  const mapping = index.metadata.mappings;
  const compressed = compressedXContent(Buffer.from(JSON.stringify({ [MAPPING_TYPE]: mapping }), "utf8"));
  const routing = objectRecord(mapping._routing);
  return { sha256: compressed.sha256, bytes: compressed.bytes, routingRequired: routing?.required === true };
}

function encodeMappingMetadataMap(mappings: Map<string, { bytes: Buffer; routingRequired: boolean }>): Buffer {
  const entries = [...mappings.entries()].sort(([left], [right]) => left.localeCompare(right));
  return Buffer.concat([
    encodeTransportVInt(entries.length),
    ...entries.flatMap(([sha256, mapping]) => [
      encodeString(MAPPING_TYPE),
      encodeString(sha256),
      encodeTransportVInt(mapping.bytes.length),
      mapping.bytes,
      Buffer.from([mapping.routingRequired ? 1 : 0]),
    ]),
  ]);
}

function encodeAliasMetadata(aliases: Record<string, unknown>): Buffer {
  const entries = Object.entries(aliases).sort(([left], [right]) => left.localeCompare(right));
  const encoded: Buffer[] = [encodeTransportVInt(entries.length)];
  for (const [name, rawOptions] of entries) {
    const options = objectRecord(rawOptions) ?? {};
    const filter = objectRecord(options.filter);
    const routing = typeof options.routing === "string" ? options.routing : undefined;
    const indexRouting = typeof options.index_routing === "string" ? options.index_routing : routing;
    const searchRouting = typeof options.search_routing === "string" ? options.search_routing : routing;
    const writeIndex = typeof options.is_write_index === "boolean" ? options.is_write_index : undefined;
    const hidden = typeof options.is_hidden === "boolean" ? options.is_hidden : undefined;
    encoded.push(
      encodeString(name),
      Buffer.from([filter ? 1 : 0]),
      ...(filter ? [encodeCompressedXContentField(Buffer.from(JSON.stringify(filter), "utf8"))] : []),
      Buffer.from([indexRouting === undefined ? 0 : 1]),
      ...(indexRouting === undefined ? [] : [encodeString(indexRouting)]),
      Buffer.from([searchRouting === undefined ? 0 : 1]),
      ...(searchRouting === undefined ? [] : [encodeString(searchRouting)]),
      encodeOptionalBoolean(writeIndex),
      encodeOptionalBoolean(hidden),
    );
  }
  return Buffer.concat(encoded);
}

function encodeIndexMetadata(index: InboundTransportIndexMetadata, mappingHash: string): Buffer {
  const metadata = index.metadata;
  const settings = normalizedIndexSettings(index);
  const version = (value: number | undefined): bigint => {
    const resolved = value ?? 1;
    if (!Number.isSafeInteger(resolved) || resolved < 0) throw new Error(`index [${metadata.name}] has an invalid metadata version`);
    return BigInt(resolved);
  };
  const routingShards = Buffer.allocUnsafe(4);
  routingShards.writeInt32BE(settings.routingShards);
  return Buffer.concat([
    encodeString(metadata.name),
    encodeLong(version(metadata.metadataVersion)),
    encodeTransportVInt(TRANSPORT_VERSION_9_6_0),
    encodeVLong(version(metadata.mappingVersion)),
    encodeVLong(version(metadata.settingsVersion)),
    encodeVLong(version(metadata.aliasesVersion)),
    routingShards,
    Buffer.from([metadata.state === "closed" ? 1 : 0]),
    encodeIndexSettings(settings.values),
    encodeTransportVInt(index.primaryTerms.length),
    ...index.primaryTerms.map((term) => encodeVLong(version(term))),
    encodeTransportVInt(1),
    encodeString(mappingHash),
    encodeTransportVInt(0),
    encodeAliasMetadata(metadata.aliases),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(INDEX_VERSION_9_6_0),
    Buffer.from([0]),
    Buffer.from([1]),
    Buffer.from([0]),
    Buffer.from([0]),
    Buffer.from([0]),
    Buffer.from([1]),
    Buffer.from([0]),
  ]);
}

function encodeClusterMetadata(
  clusterUuid: string,
  coordinationTerm: number,
  includeMetadata: boolean,
  indices: InboundTransportIndexMetadata[],
): Buffer {
  const mappings = new Map<string, { bytes: Buffer; routingRequired: boolean }>();
  const mappingHashes = new Map<string, string>();
  if (includeMetadata) {
    for (const index of indices) {
      const mapping = mappingMetadata(index);
      mappings.set(mapping.sha256, { bytes: mapping.bytes, routingRequired: mapping.routingRequired });
      mappingHashes.set(index.metadata.name, mapping.sha256);
    }
  }
  return Buffer.concat([
    encodeLong(0n),
    encodeString(clusterUuid),
    Buffer.from([clusterUuid.length > 0 ? 1 : 0]),
    encodeLong(BigInt(coordinationTerm)),
    encodeTransportVInt(0), // last committed voting configuration
    encodeTransportVInt(0), // last accepted voting configuration
    encodeTransportVInt(0), // voting configuration exclusions
    encodeTransportVInt(0), // transient settings
    encodeTransportVInt(0), // persistent settings
    Buffer.from([10]), // generic HashMap of consistent-setting hashes
    encodeTransportVInt(0), // consistent-setting hashes
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(1),
    encodeString("default"),
    encodeString("default"),
    encodeMappingMetadataMap(mappings),
    encodeTransportVInt(includeMetadata ? indices.length : 0),
    ...(includeMetadata ? indices.map((index) => encodeIndexMetadata(index, mappingHashes.get(index.metadata.name)!)) : []),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
  ]);
}

function matchesIndexSelector(selector: string, value: string): boolean {
  if (selector === "_all" || selector === "*") return true;
  if (!selector.includes("*") && !selector.includes("?")) return selector === value;
  const expression = new RegExp(`^${selector.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`);
  return expression.test(value);
}

function selectClusterStateIndices(
  indices: InboundTransportIndexMetadata[],
  selectors: string[],
): InboundTransportIndexMetadata[] {
  if (selectors.length === 0) return [...indices].sort((left, right) => left.metadata.name.localeCompare(right.metadata.name));
  const resources = new Map<string, InboundTransportIndexMetadata[]>();
  for (const index of indices) {
    resources.set(index.metadata.name, [index]);
    for (const alias of Object.keys(index.metadata.aliases)) {
      const targets = resources.get(alias) ?? [];
      targets.push(index);
      resources.set(alias, targets);
    }
  }
  const selected = new Set<string>();
  for (const expression of selectors) {
    const excluded = expression.startsWith("-");
    const selector = excluded ? expression.slice(1) : expression;
    const wildcard = selector.includes("*") || selector.includes("?") || selector === "_all";
    for (const [resource, targets] of resources) {
      if (wildcard && !targets.some((index) => index.metadata.state === "open")) continue;
      if (!matchesIndexSelector(selector, resource)) continue;
      if (excluded) selected.delete(resource);
      else selected.add(resource);
    }
  }
  const selectedIndices = new Map<string, InboundTransportIndexMetadata>();
  for (const resource of selected) {
    for (const index of resources.get(resource) ?? []) selectedIndices.set(index.metadata.name, index);
  }
  return [...selectedIndices.values()].sort((left, right) => left.metadata.name.localeCompare(right.metadata.name));
}

function encodeClusterStateResponse(
  request: ElasticsearchTransportPacket,
  options: {
    clusterName: string;
    clusterUuid: string;
    coordinationTerm: number;
    masterNodeId?: string;
    includeMetadata: boolean;
    indices: InboundTransportIndexMetadata[];
    includeNodes: boolean;
    node: RemoteTransportNode;
  },
  compressionScheme?: TransportCompressionScheme,
): Buffer {
  const nodes = options.includeNodes ? [encodeRemoteTransportNode(options.node)] : [];
  const payload = Buffer.concat([
    encodeString(options.clusterName),
    Buffer.from([1]),
    encodeString(options.clusterName),
    encodeLong(BigInt(options.coordinationTerm)),
    encodeString(options.clusterUuid),
    encodeClusterMetadata(options.clusterUuid, options.coordinationTerm, options.includeMetadata, options.indices),
    encodeTransportVInt(0),
    Buffer.from([options.masterNodeId ? 1 : 0]),
    ...(options.masterNodeId ? [encodeString(options.masterNodeId)] : []),
    encodeVLong(0n),
    encodeTransportVInt(nodes.length),
    ...nodes,
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    Buffer.from([0]),
  ]);
  const response: ElasticsearchTransportPacket = {
    requestId: request.requestId,
    status: TRANSPORT_RESPONSE_STATUS,
    transportVersion: request.transportVersion,
    variableHeaderLength: EMPTY_TRANSPORT_HEADERS.length,
    message: Buffer.concat([EMPTY_TRANSPORT_HEADERS, payload]),
  };
  return encodeTransportPacket(compressionScheme ? compressTransportPacket(response, compressionScheme) : response);
}

function encodeActionResponse(
  request: ElasticsearchTransportPacket,
  payload: Buffer | undefined,
  compressionScheme?: TransportCompressionScheme,
): Buffer {
  const hasPayload = payload !== undefined;
  const response: ElasticsearchTransportPacket = {
    requestId: request.requestId,
    status: hasPayload ? TRANSPORT_RESPONSE_STATUS : TRANSPORT_RESPONSE_STATUS | 0x02,
    transportVersion: request.transportVersion,
    variableHeaderLength: EMPTY_TRANSPORT_HEADERS.length,
    message: Buffer.concat([EMPTY_TRANSPORT_HEADERS, payload ?? Buffer.alloc(0)]),
  };
  return encodeTransportPacket(compressionScheme ? compressTransportPacket(response, compressionScheme) : response);
}

function encodeOptionalTransportString(value: string | undefined): Buffer {
  return value === undefined
    ? Buffer.from([0])
    : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

function encodeRemoteActionException(
  request: ElasticsearchTransportPacket,
  action: string,
  error: unknown,
  localNode: InboundTransportNodeInfo,
  compressionScheme?: TransportCompressionScheme,
): Buffer {
  const failure = objectRecord(error);
  const type = typeof failure?.type === "string" ? failure.type : "internal_server_error";
  const reason = error instanceof Error ? error.message : String(error);
  const statusCode = typeof failure?.statusCode === "number" ? failure.statusCode : 500;
  const restStatus = new Map([
    [400, "BAD_REQUEST"],
    [401, "UNAUTHORIZED"],
    [403, "FORBIDDEN"],
    [404, "NOT_FOUND"],
    [408, "REQUEST_TIMEOUT"],
    [409, "CONFLICT"],
    [410, "GONE"],
    [413, "PAYLOAD_TOO_LARGE"],
    [415, "UNSUPPORTED_MEDIA_TYPE"],
    [422, "UNPROCESSABLE_ENTITY"],
    [429, "TOO_MANY_REQUESTS"],
    [500, "INTERNAL_SERVER_ERROR"],
    [502, "BAD_GATEWAY"],
    [503, "SERVICE_UNAVAILABLE"],
    [504, "GATEWAY_TIMEOUT"],
  ]).get(statusCode) ?? "INTERNAL_SERVER_ERROR";
  const wrappedCause = Buffer.concat([
    Buffer.from([1]),
    encodeTransportVInt(0),
    encodeTransportVInt(62),
    encodeOptionalTransportString(`${type}: ${reason}`),
    Buffer.from([0]),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeString(type),
    encodeString(restStatus),
  ]);
  const remoteAddress = localNode.ip.includes(":")
    ? `[${localNode.ip}]:${localNode.port}`
    : `${localNode.ip}:${localNode.port}`;
  const exception = Buffer.concat([
    Buffer.from([1]),
    encodeTransportVInt(0),
    encodeTransportVInt(103),
    encodeOptionalTransportString(`[${localNode.name}][${remoteAddress}][${action}]`),
    wrappedCause,
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
    encodeTransportVInt(0),
  ]);
  const response: ElasticsearchTransportPacket = {
    requestId: request.requestId,
    status: TRANSPORT_RESPONSE_STATUS | 0x02,
    transportVersion: request.transportVersion,
    variableHeaderLength: EMPTY_TRANSPORT_HEADERS.length,
    message: Buffer.concat([EMPTY_TRANSPORT_HEADERS, exception]),
  };
  return encodeTransportPacket(compressionScheme ? compressTransportPacket(response, compressionScheme) : response);
}

function ipv6AddressBytes(value: string): Buffer {
  const address = value.split("%", 1)[0]!;
  const [leftText = "", rightText] = address.split("::", 2);
  const left = leftText.length === 0 ? [] : leftText.split(":");
  const right = rightText === undefined || rightText.length === 0 ? [] : rightText.split(":");
  const expandIpv4Tail = (parts: string[]): string[] => {
    const tail = parts.at(-1);
    if (!tail?.includes(".")) return parts;
    const octets = tail.split(".").map(Number);
    if (octets.length !== 4 || octets.some((octet) => !Number.isInteger(octet) || octet < 0 || octet > 255)) {
      throw new Error("invalid embedded IPv4 address in Elasticsearch transport node address");
    }
    return [
      ...parts.slice(0, -1),
      ((octets[0]! << 8) | octets[1]!).toString(16),
      ((octets[2]! << 8) | octets[3]!).toString(16),
    ];
  };
  const leftParts = expandIpv4Tail(left);
  const rightParts = expandIpv4Tail(right);
  const missing = 8 - leftParts.length - rightParts.length;
  if (missing < 0 || rightText === undefined && missing !== 0 || rightText !== undefined && missing < 1) {
    throw new Error("invalid IPv6 address in Elasticsearch transport node metadata");
  }
  const parts = [...leftParts, ...Array.from({ length: missing }, () => "0"), ...rightParts];
  if (parts.length !== 8 || parts.some((part) => !/^[0-9a-f]{1,4}$/i.test(part))) {
    throw new Error("invalid IPv6 address in Elasticsearch transport node metadata");
  }
  const bytes = Buffer.alloc(16);
  parts.forEach((part, index) => bytes.writeUInt16BE(Number.parseInt(part, 16), index * 2));
  return bytes;
}

async function nodeAddressBytes(value: string): Promise<Buffer> {
  let address = value;
  if (isIP(address) === 0) {
    try {
      address = (await lookup(address)).address;
    } catch {
      address = "127.0.0.1";
    }
  }
  const addressType = isIP(address);
  if (addressType === 4) return Buffer.from(address.split(".").map(Number));
  if (addressType === 6) return ipv6AddressBytes(address);
  throw new Error("Elasticsearch transport node address did not resolve to an IP address");
}

async function toRemoteTransportNode(
  node: InboundTransportNodeInfo,
  ephemeralId: string,
): Promise<RemoteTransportNode> {
  return {
    id: node.id,
    name: node.name,
    ephemeralId,
    hostName: node.host,
    hostAddress: node.ip,
    address: node.host.includes(":") ? "[" + node.host + "]:" + node.port : node.host + ":" + node.port,
    addressHost: node.host,
    addressIpBytes: await nodeAddressBytes(node.ip),
    port: node.port,
    versionId: RELEASE_VERSION_ID_9_6_0,
    minimumIndexVersion: 8_000_000,
    minimumReadOnlyIndexVersion: 8_000_000,
    maximumIndexVersion: RELEASE_VERSION_ID_9_6_0,
    externalId: "",
    roles: [...new Set(node.roles)].map((name) => ({
      name,
      abbreviation: ROLE_ABBREVIATIONS[name] ?? name.slice(0, 1),
      canContainData: name === "data" || name.startsWith("data_"),
    })),
    attributes: {},
  };
}

export function handleElasticsearchTransportConnection(
  socket: Socket,
  initialBytes: Buffer,
  options: {
    clusterName: string;
    clusterUuid?: string;
    coordinationTerm?: number;
    masterNodeId?: string;
    localNode: InboundTransportNodeInfo;
    ephemeralId: string;
    metadataProvider?: () => InboundTransportIndexMetadata[];
    actionHandler?: InboundTransportActionHandler;
  },
): void {
  socket.setTimeout(0);
  socket.setNoDelay(true);
  let negotiatedTransportVersion: number | undefined;
  let closed = false;
  const decoder = new ElasticsearchTransportFrameDecoder();
  const inFlightActions = new Set<AbortController>();
  const close = (): void => {
    if (closed) return;
    closed = true;
    for (const controller of inFlightActions) controller.abort();
    inFlightActions.clear();
    socket.destroy();
  };
  const localTransportNode = toRemoteTransportNode(options.localNode, options.ephemeralId);
  const handleFrame = (frame: ElasticsearchTransportPacket | { type: "ping" }): void => {
    if ("type" in frame) {
      socket.write(encodeTransportPing());
      return;
    }
    let packet: ElasticsearchTransportPacket;
    let compressionScheme: TransportCompressionScheme | undefined;
    let request: ReturnType<typeof decodeElasticsearchTransportActionRequest>;
    try {
      compressionScheme = transportCompressionScheme(frame);
      packet = (frame.status & 0x04) === 0 ? frame : decompressTransportPacket(frame);
      request = decodeElasticsearchTransportActionRequest(packet);
    } catch {
      close();
      return;
    }
    if (packet.status === TRANSPORT_HANDSHAKE_REQUEST_STATUS
      && packet.transportVersion === V9_HANDSHAKE_PROTOCOL_VERSION
      && request.action === HANDSHAKE_ACTION_NAME
      && negotiatedTransportVersion === undefined) {
      try {
        const remote = decodeTcpHandshakePayload(request.payload);
        if (remote.transportVersion < 8_190_000 || !remote.releaseVersion) {
          close();
          return;
        }
        negotiatedTransportVersion = Math.min(TRANSPORT_VERSION_9_6_0, remote.transportVersion);
        socket.write(encodeTcpHandshakeResponse(packet));
      } catch {
        close();
      }
      return;
    }
    if (packet.status === TRANSPORT_REQUEST_STATUS
      && request.action === TRANSPORT_HANDSHAKE_ACTION_NAME
      && request.payload.length === 0
      && (negotiatedTransportVersion === undefined
        ? packet.transportVersion >= 8_190_000 && packet.transportVersion <= TRANSPORT_VERSION_9_6_0
        : packet.transportVersion === negotiatedTransportVersion)) {
      negotiatedTransportVersion ??= packet.transportVersion;
      void localTransportNode
        .then((node) => {
          if (!closed && !socket.destroyed) socket.write(encodeTransportHandshakeResponse(packet, options.clusterName, node));
        })
        .catch(close);
      return;
    }
    if (packet.status === TRANSPORT_REQUEST_STATUS
      && negotiatedTransportVersion === undefined
      && packet.transportVersion >= 8_190_000
      && packet.transportVersion <= TRANSPORT_VERSION_9_6_0) {
      negotiatedTransportVersion = packet.transportVersion;
    }
    if (packet.status === TRANSPORT_REQUEST_STATUS
      && negotiatedTransportVersion !== undefined
      && packet.transportVersion === negotiatedTransportVersion
      && request.action === REMOTE_CLUSTER_STATE_ACTION) {
      try {
        const stateRequest = decodeClusterStateRequest(request.payload, negotiatedTransportVersion);
        if (stateRequest.includeBlocks || stateRequest.includeCustoms) {
          close();
          return;
        }
        const indices = stateRequest.includeMetadata
          ? selectClusterStateIndices(options.metadataProvider?.() ?? [], stateRequest.indices)
          : [];
        void localTransportNode
          .then((node) => {
            if (!closed && !socket.destroyed) {
              socket.write(encodeClusterStateResponse(packet, {
                clusterName: options.clusterName,
                clusterUuid: options.clusterUuid ?? "",
                coordinationTerm: options.coordinationTerm ?? 0,
                ...(options.masterNodeId ? { masterNodeId: options.masterNodeId } : {}),
                includeMetadata: stateRequest.includeMetadata,
                indices,
                includeNodes: stateRequest.includeNodes,
                node,
              }, compressionScheme));
            }
          })
          .catch(close);
      } catch {
        close();
      }
      return;
    }
    if ((packet.status & (TRANSPORT_RESPONSE_STATUS | 0x02 | TRANSPORT_HANDSHAKE_REQUEST_STATUS)) === 0
      && negotiatedTransportVersion !== undefined
      && packet.transportVersion === negotiatedTransportVersion) {
      const controller = new AbortController();
      inFlightActions.add(controller);
      void localTransportNode
        .then((node) => options.actionHandler?.(request.action, request.payload, packet.transportVersion, node, {
          ...request.requestContext,
          signal: controller.signal,
        }))
        .then((payload) => {
          if (closed || socket.destroyed) return;
          if (payload === undefined) {
            socket.write(encodeRemoteActionException(
              packet,
              request.action,
              new Error(`transport action [${request.action}] is not supported`),
              options.localNode,
              compressionScheme,
            ));
            return;
          }
          socket.write(encodeActionResponse(packet, payload, compressionScheme));
        })
        .catch((error) => {
          if (closed || socket.destroyed) return;
          socket.write(encodeRemoteActionException(packet, request.action, error, options.localNode, compressionScheme));
        })
        .finally(() => inFlightActions.delete(controller));
      return;
    }
    close();
  };
  const onData = (chunk: Buffer): void => {
    try {
      for (const frame of decoder.push(chunk)) handleFrame(frame);
    } catch {
      close();
    }
  };
  socket.once("error", close);
  socket.once("close", close);
  socket.on("data", onData);
  onData(initialBytes);
}
