const TRANSPORT_MAGIC = Buffer.from("ES", "ascii");
const FRAME_PREFIX_SIZE = 6;
const FIXED_HEADER_SIZE = 17;
const COMPLETE_HEADER_SIZE = FRAME_PREFIX_SIZE + FIXED_HEADER_SIZE;
const DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024;
export const V9_HANDSHAKE_PROTOCOL_VERSION = 8_800_000;
export const HANDSHAKE_ACTION_NAME = "internal:tcp/handshake";
export const TRANSPORT_HANDSHAKE_ACTION_NAME = "internal:transport/handshake";

const HANDSHAKE_REQUEST_STATUS = 0x08;
const HANDSHAKE_RESPONSE_STATUS = 0x09;
const TRANSPORT_REQUEST_STATUS = 0x00;
const TRANSPORT_RESPONSE_STATUS = 0x01;

export interface ElasticsearchTransportPacket {
  requestId: bigint;
  status: number;
  transportVersion: number;
  variableHeaderLength: number;
  message: Buffer;
}

export interface ElasticsearchTransportPing {
  type: "ping";
}

export type ElasticsearchTransportFrame = ElasticsearchTransportPacket | ElasticsearchTransportPing;

export function encodeTransportPacket(packet: ElasticsearchTransportPacket): Buffer {
  if (packet.requestId < 0n || packet.requestId > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("transport request ID must be a non-negative signed 64-bit integer");
  }
  if (!Number.isInteger(packet.status) || packet.status < 0 || packet.status > 0xff) {
    throw new RangeError("transport status must be a byte");
  }
  if (!Number.isInteger(packet.transportVersion) || packet.transportVersion < 0 || packet.transportVersion > 0x7fff_ffff) {
    throw new RangeError("transport version must be a non-negative signed 32-bit integer");
  }
  if (!Number.isInteger(packet.variableHeaderLength) || packet.variableHeaderLength < 0 || packet.variableHeaderLength > packet.message.length) {
    throw new RangeError("transport variable header length must fit within the message");
  }

  const frameLength = FIXED_HEADER_SIZE + packet.message.length;
  const frame = Buffer.allocUnsafe(FRAME_PREFIX_SIZE + frameLength);
  TRANSPORT_MAGIC.copy(frame, 0);
  frame.writeInt32BE(frameLength, 2);
  frame.writeBigInt64BE(packet.requestId, 6);
  frame.writeUInt8(packet.status, 14);
  frame.writeInt32BE(packet.transportVersion, 15);
  frame.writeInt32BE(packet.variableHeaderLength, 19);
  packet.message.copy(frame, COMPLETE_HEADER_SIZE);
  return frame;
}

export function encodeTransportPing(): Buffer {
  const ping = Buffer.alloc(6);
  TRANSPORT_MAGIC.copy(ping, 0);
  ping.writeInt32BE(0, 2);
  return ping;
}

export class ElasticsearchTransportFrameDecoder {
  readonly #maximumFrameBytes: number;
  #buffer = Buffer.alloc(0);

  constructor(maximumFrameBytes = DEFAULT_MAX_FRAME_BYTES) {
    if (!Number.isSafeInteger(maximumFrameBytes) || maximumFrameBytes < COMPLETE_HEADER_SIZE) {
      throw new RangeError("maximum transport frame size must be at least 23 bytes");
    }
    this.#maximumFrameBytes = maximumFrameBytes;
  }

  push(chunk: Buffer): ElasticsearchTransportFrame[] {
    if (chunk.length === 0) return [];
    this.#buffer = this.#buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.#buffer, chunk]);
    const frames: ElasticsearchTransportFrame[] = [];
    let offset = 0;

    while (this.#buffer.length - offset >= FRAME_PREFIX_SIZE) {
      if (this.#buffer[offset] !== TRANSPORT_MAGIC[0] || this.#buffer[offset + 1] !== TRANSPORT_MAGIC[1]) {
        throw new Error("invalid Elasticsearch transport frame marker");
      }
      const frameLength = this.#buffer.readInt32BE(offset + 2);
      if (frameLength === 0) {
        frames.push({ type: "ping" });
        offset += FRAME_PREFIX_SIZE;
        continue;
      }
      if (frameLength < FIXED_HEADER_SIZE) throw new Error(`invalid Elasticsearch transport frame length [${frameLength}]`);
      if (frameLength > this.#maximumFrameBytes) {
        throw new Error(`Elasticsearch transport frame exceeds maximum size [${this.#maximumFrameBytes}]`);
      }
      const fullFrameLength = FRAME_PREFIX_SIZE + frameLength;
      if (this.#buffer.length - offset < fullFrameLength) break;

      const messageOffset = offset + COMPLETE_HEADER_SIZE;
      const messageLength = frameLength - FIXED_HEADER_SIZE;
      const variableHeaderLength = this.#buffer.readInt32BE(offset + 19);
      if (variableHeaderLength < 0 || variableHeaderLength > messageLength) {
        throw new Error(`invalid Elasticsearch transport variable header length [${variableHeaderLength}]`);
      }
      frames.push({
        requestId: this.#buffer.readBigInt64BE(offset + 6),
        status: this.#buffer.readUInt8(offset + 14),
        transportVersion: this.#buffer.readInt32BE(offset + 15),
        variableHeaderLength,
        message: Buffer.from(this.#buffer.subarray(messageOffset, offset + fullFrameLength)),
      });
      offset += fullFrameLength;
    }

    if (offset > 0) this.#buffer = Buffer.from(this.#buffer.subarray(offset));
    if (this.#buffer.length > this.#maximumFrameBytes + FRAME_PREFIX_SIZE) {
      throw new Error(`incomplete Elasticsearch transport frame exceeds maximum size [${this.#maximumFrameBytes}]`);
    }
    return frames;
  }

  reset(): void {
    this.#buffer = Buffer.alloc(0);
  }
}

export function encodeTransportVInt(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new RangeError("transport VInt must be a non-negative signed 32-bit integer");
  }
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining % 0x80) | 0x80);
    remaining = Math.floor(remaining / 0x80);
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

export function decodeTransportVInt(buffer: Buffer, offset = 0): { value: number; bytesRead: number } {
  let value = 0;
  let shift = 0;
  for (let index = 0; index < 5; index += 1) {
    const byte = buffer[offset + index];
    if (byte === undefined) throw new RangeError("incomplete transport VInt");
    if (index === 4 && (byte & 0xf8) !== 0) throw new RangeError("transport VInt exceeds signed 32-bit range");
    value += (byte & 0x7f) * 2 ** shift;
    if ((byte & 0x80) === 0) return { value, bytesRead: index + 1 };
    shift += 7;
  }
  throw new RangeError("transport VInt exceeds five bytes");
}

function encodeTransportString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function decodeTransportString(buffer: Buffer, offset: number): { value: string; bytesRead: number } {
  const { value: length, bytesRead: prefixLength } = decodeTransportVInt(buffer, offset);
  const start = offset + prefixLength;
  const end = start + length;
  if (end > buffer.length) throw new RangeError("incomplete transport string");
  return { value: buffer.toString("utf8", start, end), bytesRead: prefixLength + length };
}

export function encodeV9HandshakeRequest(options: {
  requestId: bigint;
  transportVersion: number;
  releaseVersion: string;
}): Buffer {
  const action = encodeTransportString(HANDSHAKE_ACTION_NAME);
  const variableHeader = Buffer.concat([Buffer.from([0, 0]), action, Buffer.from([0])]);
  const payload = Buffer.concat([
    encodeTransportVInt(options.transportVersion),
    encodeTransportString(options.releaseVersion),
  ]);
  const payloadReference = Buffer.concat([encodeTransportVInt(payload.length), payload]);
  return encodeTransportPacket({
    requestId: options.requestId,
    status: HANDSHAKE_REQUEST_STATUS,
    transportVersion: V9_HANDSHAKE_PROTOCOL_VERSION,
    variableHeaderLength: 0x19,
    message: Buffer.concat([variableHeader, payloadReference]),
  });
}

export function decodeV9HandshakeResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId?: bigint,
): { transportVersion: number; releaseVersion: string } {
  if (expectedRequestId !== undefined && packet.requestId !== expectedRequestId) {
    throw new Error(`unexpected handshake response request ID [${packet.requestId}]`);
  }
  if (packet.status !== HANDSHAKE_RESPONSE_STATUS) throw new Error(`unexpected handshake response status [${packet.status}]`);
  if (packet.transportVersion !== V9_HANDSHAKE_PROTOCOL_VERSION) {
    throw new Error(`unsupported handshake protocol version [${packet.transportVersion}]`);
  }
  if (packet.variableHeaderLength !== 2 || packet.message.length < 2
    || packet.message[0] !== 0 || packet.message[1] !== 0) {
    throw new Error("invalid handshake response headers");
  }
  const version = decodeTransportVInt(packet.message, packet.variableHeaderLength);
  const release = decodeTransportString(packet.message, packet.variableHeaderLength + version.bytesRead);
  if (packet.variableHeaderLength + version.bytesRead + release.bytesRead !== packet.message.length) {
    throw new Error("handshake response contains trailing bytes");
  }
  return { transportVersion: version.value, releaseVersion: release.value };
}

export function encodeTransportHandshakeActionRequest(options: {
  requestId: bigint;
  transportVersion: number;
}): Buffer {
  return encodeTransportActionRequest({
    ...options,
    action: TRANSPORT_HANDSHAKE_ACTION_NAME,
    payload: Buffer.alloc(0),
  });
}

export function encodeTransportActionRequest(options: {
  requestId: bigint;
  transportVersion: number;
  action: string;
  payload: Buffer;
}): Buffer {
  return encodeTransportPacket(createTransportActionRequestPacket(options));
}

export function createTransportActionRequestPacket(options: {
  requestId: bigint;
  transportVersion: number;
  action: string;
  payload: Buffer;
}): ElasticsearchTransportPacket {
  if (options.action.length === 0) throw new RangeError("transport action name must not be empty");
  const variableHeader = Buffer.concat([Buffer.from([0, 0]), encodeTransportString(options.action)]);
  return {
    requestId: options.requestId,
    status: TRANSPORT_REQUEST_STATUS,
    transportVersion: options.transportVersion,
    variableHeaderLength: variableHeader.length,
    message: Buffer.concat([variableHeader, Buffer.from([0]), options.payload]),
  };
}

export function decodeTransportHandshakeActionResponse(
  packet: ElasticsearchTransportPacket,
  expectedRequestId: bigint,
  expectedTransportVersion: number,
): void {
  if (packet.requestId !== expectedRequestId) {
    throw new Error(`unexpected transport handshake action response request ID [${packet.requestId}]`);
  }
  if (packet.status !== TRANSPORT_RESPONSE_STATUS) {
    throw new Error(`unexpected transport handshake action response status [${packet.status}]`);
  }
  if (packet.transportVersion !== expectedTransportVersion) {
    throw new Error(`unexpected transport handshake action response version [${packet.transportVersion}]`);
  }
  if (packet.variableHeaderLength !== 2 || packet.message.length <= packet.variableHeaderLength
    || packet.message[0] !== 0 || packet.message[1] !== 0) {
    throw new Error("invalid transport handshake action response");
  }
}
