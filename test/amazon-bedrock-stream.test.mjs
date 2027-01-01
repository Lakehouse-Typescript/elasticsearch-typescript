import assert from "node:assert/strict";
import test from "node:test";
import { crc32 } from "node:zlib";
import { wrapAmazonBedrockCompletionStream } from "../dist/core/amazon-bedrock-inference.js";

function frame(type, payload) {
  const name = Buffer.from(":event-type");
  const headers = Buffer.concat([Buffer.of(name.length), name, Buffer.of(7, 0, type.length), Buffer.from(type)]);
  const body = Buffer.from(JSON.stringify(payload));
  const bytes = Buffer.alloc(16 + headers.length + body.length);
  bytes.writeUInt32BE(bytes.length);
  bytes.writeUInt32BE(headers.length, 4);
  bytes.writeUInt32BE(crc32(bytes.subarray(0, 8)), 8);
  headers.copy(bytes, 12);
  body.copy(bytes, 12 + headers.length);
  bytes.writeUInt32BE(crc32(bytes.subarray(0, -4)), bytes.length - 4);
  return bytes;
}

async function decode(chunks) {
  const stream = new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
  });
  const result = [];
  for await (const event of wrapAmazonBedrockCompletionStream(stream)) {
    result.push(JSON.parse(new TextDecoder().decode(event).split("data: ")[1]));
  }
  assert.equal(stream.locked, false);
  return result;
}

const delta = frame("contentBlockDelta", { delta: { text: "café 🌍" } });
const stop = frame("messageStop", {});

test("Bedrock EventStream preserves adjacent events at every split", async () => {
  const wire = Buffer.concat([delta, stop]);
  const expected = [{ completion: [{ delta: "café 🌍" }] }, "[DONE]"];
  for (let i = 0; i <= wire.length; i++) {
    assert.deepEqual(await decode([wire.subarray(0, i), wire.subarray(i)]), expected);
  }
  assert.deepEqual(await decode(Array.from(wire, byte => Uint8Array.of(byte))), expected);
});

test("Bedrock rejects partial frames and bad checksums", async () => {
  const corrupt = Buffer.from(delta);
  corrupt[15] ^= 1;
  for (const bytes of [delta.subarray(0, 3), delta.subarray(0, -1), corrupt, Buffer.alloc(12)]) {
    await assert.rejects(decode([bytes]), /streaming error/);
  }
});

test("Bedrock cancels upstream after messageStop", async () => {
  let cancelled = false;
  const stream = new ReadableStream({
    start(controller) { controller.enqueue(stop); },
    cancel() { cancelled = true; },
  });
  await Array.fromAsync(wrapAmazonBedrockCompletionStream(stream));
  assert.equal(cancelled, true);
  assert.equal(stream.locked, false);
});

test("Bedrock grows a fragmented frame and resumes at its exact byte boundary", async () => {
  const text = "模型".repeat(8192);
  const large = frame("contentBlockDelta", { delta: { text } });
  const wire = Buffer.concat([large, delta, stop]);
  const chunks = [];
  for (let i = 0; i < wire.length; i += 257) chunks.push(wire.subarray(i, i + 257));
  assert.deepEqual(await decode(chunks), [
    { completion: [{ delta: text }] },
    { completion: [{ delta: "café 🌍" }] },
    "[DONE]",
  ]);
});
