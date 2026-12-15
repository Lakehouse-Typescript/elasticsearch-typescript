import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  azureAiStudioCompletionResults,
  normalizedAzureAiStudioServiceSettings,
  normalizedAzureAiStudioTaskSettings,
  parseAzureAiStudioEmbedding,
  validateAzureAiStudioServiceSettings,
  validateAzureAiStudioTaskSettings,
  wrapAzureAiStudioCompletionStream,
} from "../dist/core/azure-ai-studio-inference.js";
import { listenElasticsearchServer } from "../dist/index.js";

function settings(provider, endpointType = "token", extra = {}) {
  return {
    api_key: "provider-secret",
    endpoint_type: endpointType,
    provider,
    target: "https://ai.example.com/deployment",
    ...extra,
  };
}

test("Azure AI Studio completion provider matrix follows the 9.6 endpoint capabilities", () => {
  for (const [provider, endpointType] of [
    ["openai", "token"],
    ["mistral", "realtime"],
    ["meta", "token"],
    ["meta", "realtime"],
    ["microsoft_phi", "realtime"],
    ["cohere", "token"],
    ["databricks", "realtime"],
  ]) {
    assert.doesNotThrow(() => validateAzureAiStudioServiceSettings("completion", settings(provider, endpointType)));
  }
  assert.throws(() => validateAzureAiStudioServiceSettings("completion", settings("mistral", "token")), { statusCode: 400 });
  assert.throws(() => validateAzureAiStudioServiceSettings("completion", settings("databricks", "token")), { statusCode: 400 });
});

test("Azure AI Studio embeddings and reranking enforce supported providers", () => {
  assert.doesNotThrow(() => validateAzureAiStudioServiceSettings("text_embedding", settings("openai")));
  assert.doesNotThrow(() => validateAzureAiStudioServiceSettings("text_embedding", settings("cohere")));
  assert.doesNotThrow(() => validateAzureAiStudioServiceSettings("rerank", settings("cohere")));
  assert.throws(() => validateAzureAiStudioServiceSettings("text_embedding", settings("openai", "realtime")), { statusCode: 400 });
  assert.throws(() => validateAzureAiStudioServiceSettings("rerank", settings("mistral")), { statusCode: 400 });
});

test("Azure AI Studio settings apply defaults and manage embedding dimensions", () => {
  const normalized = normalizedAzureAiStudioServiceSettings("text_embedding", settings("openai", "token", { dimensions: 768 }));
  assert.deepEqual(normalized.rate_limit, { requests_per_minute: 240 });
  assert.equal(normalized.dimensions_set_by_user, true);
  assert.equal(normalized.provider, "openai");
  assert.equal(normalized.endpoint_type, "token");
  assert.throws(() => validateAzureAiStudioServiceSettings(
    "text_embedding",
    settings("openai", "token", { dimensions_set_by_user: true }),
  ), { statusCode: 400 });
  assert.throws(() => validateAzureAiStudioServiceSettings(
    "text_embedding",
    settings("openai", "token", { rate_limit: { requests_per_minute: 0 } }),
  ), { statusCode: 400 });
});

test("Azure AI Studio task settings validate provider parameters", () => {
  assert.deepEqual(
    normalizedAzureAiStudioTaskSettings("completion", { temperature: 0.5, top_p: 1, do_sample: true, max_new_tokens: 128 }),
    { temperature: 0.5, top_p: 1, do_sample: true, max_new_tokens: 128 },
  );
  assert.doesNotThrow(() => validateAzureAiStudioTaskSettings("text_embedding", { user: "customer-42" }));
  assert.doesNotThrow(() => validateAzureAiStudioTaskSettings("rerank", { top_n: 3, return_documents: true }));
  assert.throws(() => validateAzureAiStudioTaskSettings("completion", { temperature: 2.1 }), { statusCode: 400 });
  assert.throws(() => validateAzureAiStudioTaskSettings("rerank", { top_n: 0 }), { statusCode: 400 });
  assert.throws(() => validateAzureAiStudioTaskSettings("text_embedding", { unsupported: true }), { statusCode: 400 });
});

test("Azure AI Studio completion and embedding results preserve Elasticsearch result shapes", () => {
  assert.deepEqual(azureAiStudioCompletionResults({
    choices: [
      { message: { content: "first" } },
      { message: { content: "second" } },
    ],
  }, "token"), [{ result: "first" }, { result: "second" }]);
  assert.deepEqual(azureAiStudioCompletionResults({ output: "realtime output" }, "realtime"), [
    { result: "realtime output" },
  ]);
  assert.deepEqual(parseAzureAiStudioEmbedding([0.25, -0.5]), [0.25, -0.5]);
  assert.deepEqual(parseAzureAiStudioEmbedding("AACAPwAAAEA="), [1, 2]);
  assert.equal(parseAzureAiStudioEmbedding("invalid-base64"), undefined);
});

test("Azure AI Studio completion streams normalize chat and realtime event payloads", async () => {
  const encoder = new TextEncoder();
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode('data: {"choices":[{"delta":{"content":"Hello"}}]}\n\n'));
      controller.enqueue(encoder.encode('data: {"output":" world"}\n\n'));
      controller.enqueue(encoder.encode("data: [DONE]\n\n"));
      controller.close();
    },
  });
  const chunks = [];
  for await (const chunk of wrapAzureAiStudioCompletionStream(body)) chunks.push(new TextDecoder().decode(chunk));
  const output = chunks.join("");
  assert.match(output, /"completion":\[\{"delta":"Hello"\}\]/);
  assert.match(output, /"completion":\[\{"delta":" world"\}\]/);
  assert.match(output, /data: \[DONE\]/);
});

test("Azure AI Studio endpoints redact API keys and keep plaintext out of durable records", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-azure-ai-studio-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  context.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    await rm(dataPath, { recursive: true, force: true });
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/_inference/completion/azure-ai-studio-test`;
  const created = await fetch(url, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service: "azureaistudio",
      service_settings: settings("meta", "token"),
      task_settings: { temperature: 0.5 },
    }),
  });
  assert.equal(created.status, 200);
  const createdBody = await created.json();
  assert.equal(createdBody.service_settings.api_key, "[redacted]");
  assert.deepEqual(createdBody.service_settings.rate_limit, { requests_per_minute: 240 });

  const updated = await fetch(`${url}/_update`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service_settings: { api_key: "rotated-secret", rate_limit: { requests_per_minute: 90 } },
      task_settings: { temperature: 0.8 },
    }),
  });
  assert.equal(updated.status, 200);
  const updatedBody = await updated.json();
  assert.equal(updatedBody.service_settings.api_key, "[redacted]");
  assert.deepEqual(updatedBody.service_settings.rate_limit, { requests_per_minute: 90 });
  assert.equal(updatedBody.task_settings.temperature, 0.8);

  const readBack = await fetch(url);
  assert.equal(readBack.status, 200);
  const readBody = await readBack.json();
  assert.equal(readBody.endpoints[0].service_settings.api_key, "[redacted]");
  assert.deepEqual(readBody.endpoints[0].service_settings.rate_limit, { requests_per_minute: 90 });
  const eventLog = await readFile(join(dataPath, "translog", "events.jsonl"), "utf8");
  assert.equal(eventLog.includes("provider-secret"), false);
  assert.equal(eventLog.includes("rotated-secret"), false);
});
