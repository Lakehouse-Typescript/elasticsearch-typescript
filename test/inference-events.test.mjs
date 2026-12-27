import assert from "node:assert/strict";
import test from "node:test";
import {
  wrapAnthropicChatCompletionStream,
  wrapAnthropicCompletionStream,
  wrapCohereCompletionStream,
  wrapOpenAiChatCompletionStream,
  wrapOpenAiCompletionStream,
} from "../dist/core/inference-service.js";
import { wrapAzureAiStudioCompletionStream } from "../dist/core/azure-ai-studio-inference.js";
import { wrapGoogleAiStudioCompletionStream } from "../dist/core/google-ai-studio-inference.js";
import { wrapGoogleVertexAiStream } from "../dist/core/google-vertex-ai-inference.js";

const done = "event: message\ndata: [DONE]\n\n";
const text = new TextDecoder();

test("provider streams accept split UTF-8, CR-only and multiline events and finish once", async () => {
  const input = ':ping\r\ndata: {"choices":\r\ndata: [{"text":"東京"}]}\r\rdata: [DONE]';
  for (const wrap of [wrapOpenAiCompletionStream, wrapOpenAiChatCompletionStream,
    wrapAzureAiStudioCompletionStream, wrapGoogleVertexAiStream]) {
    const body = new ReadableStream({
      start(controller) {
        for (const byte of Buffer.from(input)) controller.enqueue(Uint8Array.of(byte));
        controller.close();
      },
    });
    const records = await Array.fromAsync(wrap(body, "completion"), (chunk) => text.decode(chunk));
    assert.equal(records.length, 2);
    assert.match(records[0], /東京/);
    assert.equal(records[1], done);
    assert.equal(body.locked, false);
  }
});

test("all provider adapters stop at the terminal frame on an open connection", { timeout: 5000 }, async () => {
  for (const wrap of [wrapOpenAiCompletionStream, wrapOpenAiChatCompletionStream,
    wrapAnthropicChatCompletionStream, wrapAnthropicCompletionStream, wrapCohereCompletionStream,
    wrapAzureAiStudioCompletionStream, wrapGoogleVertexAiStream, wrapGoogleAiStudioCompletionStream]) {
    let canceled = false;
    const body = new ReadableStream({
      start(controller) { controller.enqueue(Buffer.from("data: [DONE]\r\r")); },
      cancel() { canceled = true; return new Promise(() => {}); },
    });
    const records = await Array.fromAsync(wrap(body, "completion"), (chunk) => text.decode(chunk));
    assert.deepEqual(records, [done]);
    assert.equal(canceled, true);
    assert.equal(body.locked, false);
  }
});

test("early exit and provider errors release the input stream", async () => {
  for (const fail of [true, false]) {
    const input = fail ? "event: error\n\n" : 'data: {"choices":[{"text":"first"}]}\n\n';
    let canceled = false;
    const body = new ReadableStream({
      start(controller) { controller.enqueue(Buffer.from(input)); },
      cancel() { canceled = true; throw Error("cleanup failed"); },
    });
    if (fail) await assert.rejects(wrapAnthropicCompletionStream(body).next(), /streaming error/);
    else for await (const _ of wrapOpenAiCompletionStream(body)) break;
    assert.equal(canceled, true);
    assert.equal(body.locked, false);
  }
});
