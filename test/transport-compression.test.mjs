import assert from "node:assert/strict";
import test from "node:test";

import {
  compressTransportPacket,
  decompressTransportPacket,
  transportBlockChecksum,
  transportCompressionScheme,
} from "../dist/core/transport-compression.js";

const packet = (body) => ({
  requestId: 7n,
  status: 1,
  transportVersion: 9_610_006,
  variableHeaderLength: 2,
  message: Buffer.concat([Buffer.from([0, 0]), body]),
});

test("transport deflate compression preserves headers and payloads", () => {
  const original = packet(Buffer.from("transport payload ".repeat(100)));
  const compressed = compressTransportPacket(original, "deflate");
  assert.equal(transportCompressionScheme(compressed), "deflate");
  assert.deepEqual(decompressTransportPacket(compressed), original);
});

test("transport LZ4 compression handles empty, repetitive, and multi-block payloads", () => {
  assert.equal(transportBlockChecksum(Buffer.from("a")), 0x12b7e114);
  for (const body of [
    Buffer.alloc(0),
    Buffer.from("same block data ".repeat(10_000)),
    Buffer.from(Array.from({ length: 150_000 }, (_, index) => (index * 73 + 19) & 0xff)),
  ]) {
    const original = packet(body);
    const compressed = compressTransportPacket(original, "lz4");
    assert.equal(transportCompressionScheme(compressed), "lz4");
    assert.deepEqual(decompressTransportPacket(compressed), original);
  }
});

test("transport LZ4 compression validates block checksums", () => {
  const compressed = compressTransportPacket(packet(Buffer.from("integrity check ".repeat(100))), "lz4");
  const corrupted = { ...compressed, message: Buffer.from(compressed.message) };
  corrupted.message[corrupted.variableHeaderLength + 4 + 17] ^= 1;
  assert.throws(() => decompressTransportPacket(corrupted), /checksum did not match/);
});
