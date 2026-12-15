import assert from "node:assert/strict";
import { createServer as createHttpServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  validateElserChunkingSettings,
  validateElserServiceSettings,
} from "../dist/core/elser-inference.js";
import { listenElasticsearchServer } from "../dist/index.js";

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
}

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("ELSER allocation, threading, and chunking settings follow the 9.6 API", () => {
  assert.deepEqual(validateElserServiceSettings("sparse_embedding", { num_allocations: 1, num_threads: 2 }), {
    num_allocations: 1,
    num_threads: 2,
  });
  assert.deepEqual(validateElserServiceSettings("sparse_embedding", {
    adaptive_allocations: { enabled: true, min_number_of_allocations: 0, max_number_of_allocations: 4 },
    num_threads: 1,
  }), {
    num_threads: 1,
    adaptive_allocations: { enabled: true, min_number_of_allocations: 0, max_number_of_allocations: 4 },
  });
  assert.deepEqual(validateElserChunkingSettings({ strategy: "word", max_chunk_size: 200, overlap: 20 }), {
    strategy: "word",
    max_chunk_size: 200,
    overlap: 20,
  });
  assert.throws(() => validateElserServiceSettings("text_embedding", { num_allocations: 1, num_threads: 1 }), { statusCode: 400 });
  assert.throws(() => validateElserServiceSettings("sparse_embedding", { num_allocations: 1, num_threads: 3 }), { statusCode: 400 });
  assert.throws(() => validateElserServiceSettings("sparse_embedding", {
    adaptive_allocations: { enabled: true }, num_allocations: 1, num_threads: 1,
  }), { statusCode: 400 });
  assert.throws(() => validateElserChunkingSettings({ max_chunk_size: 301 }), { statusCode: 400 });
  assert.throws(() => validateElserChunkingSettings({ strategy: "recursive", max_chunk_size: 100 }), { statusCode: 400 });
});

test("ELSER endpoint lifecycle and sparse inference use the compatible runtime route", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, headers: request.headers, body });
    const inputs = typeof body.input === "string" ? [body.input] : body.input;
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({
      sparse_embedding: inputs.map((input) => ({
        is_truncated: false,
        embedding: { [input.toLowerCase().replaceAll(" ", "_")]: 0.75 },
      })),
    }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION = "ApiKey local-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-elser-inference-"));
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
    await close(server);
    await close(upstream);
    await rm(dataPath, { recursive: true, force: true });
    if (previousUrl === undefined) delete process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
    else process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL = previousUrl;
    if (previousAuthorization === undefined) delete process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION;
    else process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION = previousAuthorization;
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const createResponse = await fetch(`${baseUrl}/_inference/sparse_embedding/articles`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service: "elser",
      service_settings: { num_allocations: 1, num_threads: 1 },
      chunking_settings: { strategy: "word", max_chunk_size: 200, overlap: 20 },
    }),
  });
  assert.equal(createResponse.status, 200);
  assert.deepEqual(await createResponse.json(), {
    inference_id: "articles",
    task_type: "sparse_embedding",
    service: "elser",
    service_settings: { num_allocations: 1, num_threads: 1 },
    task_settings: {},
    chunking_settings: { strategy: "word", max_chunk_size: 200, overlap: 20 },
  });

  const invalidSettings = await fetch(`${baseUrl}/_inference/sparse_embedding/invalid`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ service: "elser", service_settings: { num_allocations: 1, num_threads: 3 } }),
  });
  assert.equal(invalidSettings.status, 400);

  const update = await fetch(`${baseUrl}/_inference/sparse_embedding/articles/_update`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ service_settings: { num_allocations: 2 } }),
  });
  assert.equal(update.status, 200);
  assert.equal((await update.json()).service_settings.num_allocations, 2);

  const inference = await fetch(`${baseUrl}/_inference/sparse_embedding/articles`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: ["First document", "Second document"], input_type: "search" }),
  });
  assert.equal(inference.status, 200);
  assert.deepEqual(await inference.json(), {
    sparse_embedding: [
      { is_truncated: false, embedding: { first_document: 0.75 } },
      { is_truncated: false, embedding: { second_document: 0.75 } },
    ],
  });
  assert.deepEqual(upstreamRequests[0].body, { input: ["First document", "Second document"], input_type: "search" });
  assert.equal(upstreamRequests[0].url, "/_inference/sparse_embedding/articles");
  assert.equal(upstreamRequests[0].headers.authorization, "ApiKey local-test");

  const configuredUrl = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
  delete process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
  const runtimeNotConfigured = await fetch(`${baseUrl}/_inference/sparse_embedding/articles`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "A document" }),
  });
  assert.equal(runtimeNotConfigured.status, 503);
  process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL = configuredUrl;

  const fetched = await fetch(`${baseUrl}/_inference/sparse_embedding/articles`);
  assert.equal(fetched.status, 200);
  assert.equal((await fetched.json()).endpoints[0].service, "elser");
  const deleted = await fetch(`${baseUrl}/_inference/sparse_embedding/articles`, { method: "DELETE" });
  assert.equal(deleted.status, 200);
  assert.deepEqual(await deleted.json(), { acknowledged: true, pipelines: [] });
});
