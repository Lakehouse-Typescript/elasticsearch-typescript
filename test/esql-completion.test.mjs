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

async function request(baseUrl, path, method, body, headers = {}) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json", ...headers },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL COMPLETION generates one inference result per row", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, headers: request.headers, body });
    const prompt = body.messages?.[0]?.content;
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({
      choices: [{ message: { role: "assistant", content: `answer: ${prompt}` } }],
    }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = "ApiKey esql-completion-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-completion-"));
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
  const endpoint = await request(baseUrl, "/_inference/completion/writer", "PUT", {
    service: "elastic",
    service_settings: { model_id: "completion-test-model" },
  });
  assert.equal(endpoint.status, 200, JSON.stringify(endpoint.body));

  const generated = await request(baseUrl, "/_query", "POST", {
    query: 'ROW question = ["What is search?", "What is analytics?"] | MV_EXPAND question | EVAL prompt = CONCAT("Explain briefly: ", question) | COMPLETION answer = prompt WITH {"inference_id":"writer", "timeout":"1m"} | KEEP question, answer',
  }, {
    "x-elastic-trace-id": "trace-esql-completion",
    "x-elastic-space-id": "space-esql-completion",
  });
  assert.equal(generated.status, 200, JSON.stringify(generated.body));
  assert.deepEqual(generated.body.columns, [
    { name: "question", type: "keyword" },
    { name: "answer", type: "keyword" },
  ]);
  assert.deepEqual(generated.body.values, [
    ["What is search?", "answer: Explain briefly: What is search?"],
    ["What is analytics?", "answer: Explain briefly: What is analytics?"],
  ]);
  assert.equal(upstreamRequests.length, 2);
  assert.deepEqual(upstreamRequests.map(({ body }) => body.messages[0].content), [
    "Explain briefly: What is search?",
    "Explain briefly: What is analytics?",
  ]);
  assert.deepEqual(upstreamRequests.map(({ headers }) => [headers["x-elastic-trace-id"], headers["x-elastic-space-id"]]), [
    ["trace-esql-completion", "space-esql-completion"],
    ["trace-esql-completion", "space-esql-completion"],
  ]);

  const shorthand = await request(baseUrl, "/_query", "POST", {
    query: 'ROW prompt = "Summarize this" | COMPLETION prompt WITH writer',
  });
  assert.equal(shorthand.status, 200, JSON.stringify(shorthand.body));
  assert.deepEqual(shorthand.body.columns, [
    { name: "prompt", type: "keyword" },
    { name: "completion", type: "keyword" },
  ]);
  assert.deepEqual(shorthand.body.values, [["Summarize this", "answer: Summarize this"]]);

  const parameterized = await request(baseUrl, "/_query", "POST", {
    query: "ROW prompt = \"Describe this\" | COMPLETION prompt WITH ?",
    params: ["writer"],
  });
  assert.equal(parameterized.status, 200, JSON.stringify(parameterized.body));
  assert.deepEqual(parameterized.body.values, [["Describe this", "answer: Describe this"]]);

  const limited = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.completion.limit": 1 },
  });
  assert.equal(limited.status, 200, JSON.stringify(limited.body));
  const capped = await request(baseUrl, "/_query", "POST", {
    query: 'ROW prompt = ["first", "second"] | MV_EXPAND prompt | COMPLETION prompt WITH writer',
  });
  assert.equal(capped.status, 200, JSON.stringify(capped.body));
  assert.equal(capped.body.values.length, 1);

  const invalidLimit = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.completion.limit": 0 },
  });
  assert.equal(invalidLimit.status, 400, JSON.stringify(invalidLimit.body));

  const invalidTimeout = await request(baseUrl, "/_query", "POST", {
    query: 'ROW prompt = "test" | COMPLETION prompt WITH {"inference_id":"writer", "timeout":"soon"}',
  });
  assert.equal(invalidTimeout.status, 400, JSON.stringify(invalidTimeout.body));
  assert.match(invalidTimeout.body.error.reason, /timeout/);

  const missingEndpoint = await request(baseUrl, "/_query", "POST", {
    query: 'ROW prompt = "test" | COMPLETION prompt WITH missing-writer',
  });
  assert.equal(missingEndpoint.status, 404, JSON.stringify(missingEndpoint.body));

  const disabled = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.completion.enabled": false },
  });
  assert.equal(disabled.status, 200, JSON.stringify(disabled.body));
  const rejected = await request(baseUrl, "/_query", "POST", {
    query: 'ROW prompt = "test" | COMPLETION prompt WITH writer',
  });
  assert.equal(rejected.status, 400, JSON.stringify(rejected.body));
  assert.match(rejected.body.error.reason, /COMPLETION is disabled/);
});
