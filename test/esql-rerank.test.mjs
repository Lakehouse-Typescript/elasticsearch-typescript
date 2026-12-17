import assert from "node:assert/strict";
import { createServer as createHttpServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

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

async function request(baseUrl, path, method, body) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL RERANK scores rows through inference endpoints", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, body });
    const results = body.documents.map((document, index) => {
      const suffix = Number(/-(\d+)$/.exec(document.value)?.[1] ?? 0);
      return { index, relevance_score: suffix / 10 };
    });
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ results }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = "ApiKey esql-rerank-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-rerank-"));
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
    await rm(dataPath, { recursive: true, force: true });
    await close(upstream);
    if (previousUrl === undefined) delete process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
    else process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = previousUrl;
    if (previousAuthorization === undefined) delete process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
    else process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = previousAuthorization;
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const endpoint = await request(baseUrl, "/_inference/rerank/reranker", "PUT", {
    service: "elastic",
    service_settings: { model_id: "rerank-test-model" },
  });
  assert.equal(endpoint.status, 200, JSON.stringify(endpoint.body));

  const ranked = await request(baseUrl, "/_query", "POST", {
    query: 'ROW id = 1, title = ["doc-1", "doc-8"], extra = ["doc-3"] | MV_EXPAND title | RERANK semantic_score = "useful query" ON title, extra WITH {"inference_id":"reranker", "timeout":"1m"} | KEEP title, semantic_score',
  });
  assert.equal(ranked.status, 200, JSON.stringify(ranked.body));
  assert.deepEqual(ranked.body.columns, [
    { name: "title", type: "keyword" },
    { name: "semantic_score", type: "double" },
  ]);
  assert.deepEqual(ranked.body.values, [["doc-1", 0.3], ["doc-8", 0.8]]);
  assert.equal(upstreamRequests.at(-1).body.query.value, "useful query");
  assert.deepEqual(upstreamRequests.at(-1).body.documents.map(({ value }) => value), ["doc-1", "doc-3", "doc-8", "doc-3"]);

  const sorted = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["doc-1", "doc-8"] | MV_EXPAND title | RERANK "useful query" ON title | SORT _score DESC',
  });
  assert.equal(sorted.status, 200, JSON.stringify(sorted.body));
  assert.deepEqual(sorted.body.values, [["doc-8", 0.8], ["doc-1", 0.1]]);
  assert.equal(upstreamRequests.at(-1).body.model, ".rerank-v1");

  const parameterized = await request(baseUrl, "/_query", "POST", {
    query: "ROW title = \"doc-7\" | RERANK ? ON title",
    params: ["parameterized query"],
  });
  assert.equal(parameterized.status, 200, JSON.stringify(parameterized.body));
  assert.equal(upstreamRequests.at(-1).body.query.value, "parameterized query");

  const forked = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "doc-2" | FORK (RERANK "query" ON title) (RERANK "query" ON title)',
  });
  assert.equal(forked.status, 200, JSON.stringify(forked.body));
  assert.deepEqual(forked.body.values, [["doc-2", 0.2, "fork1"], ["doc-2", 0.2, "fork2"]]);

  const batched = await request(baseUrl, "/_query", "POST", {
    query: `ROW title = [${Array.from({ length: 12 }, (_, index) => `"doc-${index}"`).join(", ")}] | MV_EXPAND title | RERANK "query" ON title`,
  });
  assert.equal(batched.status, 200, JSON.stringify(batched.body));
  assert.equal(batched.body.values.length, 12);
  const rerankRequests = upstreamRequests.filter(({ body }) => body.model === ".rerank-v1");
  assert.deepEqual(rerankRequests.slice(-2).map(({ body }) => body.documents.length), [10, 2]);

  const limited = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.rerank.limit": 2 },
  });
  assert.equal(limited.status, 200, JSON.stringify(limited.body));
  const rowLimit = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["doc-1", "doc-2", "doc-3"] | MV_EXPAND title | RERANK "query" ON title',
  });
  assert.equal(rowLimit.status, 200, JSON.stringify(rowLimit.body));
  assert.equal(rowLimit.body.values.length, 2);

  const invalidLimit = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.rerank.limit": 0 },
  });
  assert.equal(invalidLimit.status, 400, JSON.stringify(invalidLimit.body));

  const invalidTimeout = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "doc-1" | RERANK "query" ON title WITH {"timeout":"soon"}',
  });
  assert.equal(invalidTimeout.status, 400, JSON.stringify(invalidTimeout.body));
  assert.match(invalidTimeout.body.error.reason, /timeout/);

  const missingEndpoint = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "doc-1" | RERANK "query" ON title WITH {"inference_id":"missing-reranker"}',
  });
  assert.equal(missingEndpoint.status, 404, JSON.stringify(missingEndpoint.body));

  const disabled = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.rerank.enabled": false },
  });
  assert.equal(disabled.status, 200, JSON.stringify(disabled.body));
  const rejected = await request(baseUrl, "/_query", "POST", { query: 'ROW title = "doc-1" | RERANK "query" ON title' });
  assert.equal(rejected.status, 400, JSON.stringify(rejected.body));
  assert.match(rejected.body.error.reason, /RERANK is disabled/);
});
