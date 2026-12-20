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
  return { status: response.status, warning: response.headers.get("warning"), body: await response.json() };
}

test("ES|QL DENSE_VECTOR embeds text and image fields through configured inference endpoints", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, body, headers: request.headers });
    if (body.input.some((entry) => JSON.stringify(entry).includes("request-failure"))) {
      response.writeHead(429, { "content-type": "application/json" });
      response.end(JSON.stringify({ error: "request limit reached" }));
      return;
    }
    const vectors = body.input.map((entry) => {
      const text = typeof entry === "string" ? entry
        : typeof entry.content?.[0]?.value === "string" ? entry.content[0].value : JSON.stringify(entry);
      return [text.length, text.charCodeAt(0) || 0, text.charCodeAt(text.length - 1) || 0];
    });
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ data: vectors }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = "ApiKey esql-dense-vector-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-dense-vector-"));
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
  const createEndpoint = async (taskType, id) => request(baseUrl, `/_inference/${taskType}/${id}`, "PUT", {
    service: "elastic",
    service_settings: {
      model_id: `${id}-model`,
      ...(taskType === "text_embedding" ? { dimensions: 3 } : {}),
    },
  });

  const missingDefault = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "first" | DENSE_VECTOR title',
  });
  assert.equal(missingDefault.status, 400, JSON.stringify(missingDefault.body));
  assert.match(missingDefault.body.error.reason, /no inference endpoint is available/);

  const textEndpoint = await createEndpoint("text_embedding", "dense-text");
  assert.equal(textEndpoint.status, 200, JSON.stringify(textEndpoint.body));
  const preferredDefaultEndpoint = await createEndpoint("text_embedding", ".jina-embeddings-v5-text-small");
  assert.equal(preferredDefaultEndpoint.status, 200, JSON.stringify(preferredDefaultEndpoint.body));
  const imageEndpoint = await createEndpoint("embedding", "multimodal");
  assert.equal(imageEndpoint.status, 200, JSON.stringify(imageEndpoint.body));
  const completionEndpoint = await createEndpoint("completion", "writer");
  assert.equal(completionEndpoint.status, 200, JSON.stringify(completionEndpoint.body));

  const embedded = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["first", "second", "third"], summary = "short" | MV_EXPAND title | DENSE_VECTOR title, summary WITH {"inference_id":"dense-text", "timeout":"1m"} | KEEP title, summary, title_dense_vector, summary_dense_vector',
  });
  assert.equal(embedded.status, 200, JSON.stringify(embedded.body));
  assert.deepEqual(embedded.body.columns, [
    { name: "title", type: "keyword" },
    { name: "summary", type: "keyword" },
    { name: "title_dense_vector", type: "dense_vector" },
    { name: "summary_dense_vector", type: "dense_vector" },
  ]);
  assert.deepEqual(embedded.body.values, [
    ["first", "short", [5, 102, 116], [5, 115, 116]],
    ["second", "short", [6, 115, 100], [5, 115, 116]],
    ["third", "short", [5, 116, 100], [5, 115, 116]],
  ]);
  const textRequest = upstreamRequests.at(-2);
  assert.equal(textRequest.url, "/api/v1/embed/text/dense");
  assert.deepEqual(textRequest.body.input, ["first", "second", "third"]);
  assert.equal(textRequest.body.usage_context, "ingest");
  assert.equal(textRequest.headers["x-elastic-product-use-case"], "internal_ingest");

  const defaultEndpointQuery = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "default" | DENSE_VECTOR title',
  });
  assert.equal(defaultEndpointQuery.status, 200, JSON.stringify(defaultEndpointQuery.body));
  assert.equal(upstreamRequests.at(-1).body.model, ".jina-embeddings-v5-text-small-model");

  const suffix = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "cat", description = "dog" | DENSE_VECTOR suffix = "_dv" ON title, description WITH {"inference_id":"dense-text"}',
  });
  assert.equal(suffix.status, 200, JSON.stringify(suffix.body));
  assert.deepEqual(suffix.body.columns.slice(-2), [
    { name: "title_dv", type: "dense_vector" },
    { name: "description_dv", type: "dense_vector" },
  ]);

  const named = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "cat" | DENSE_VECTOR vector = title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(named.status, 200, JSON.stringify(named.body));
  assert.deepEqual(named.body.columns.map(({ name }) => name), ["title", "vector"]);
  assert.deepEqual(named.body.values[0], ["cat", [3, 99, 116]]);

  const multiValue = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["kept", "discarded"] | DENSE_VECTOR title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(multiValue.status, 200, JSON.stringify(multiValue.body));
  assert.deepEqual(multiValue.body.values[0], [["kept", "discarded"], [4, 107, 116]]);
  assert.match(multiValue.warning ?? "", /only the first value was embedded/);

  const failedBatch = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["ok", "request-failure"] | MV_EXPAND title | DENSE_VECTOR title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(failedBatch.status, 200, JSON.stringify(failedBatch.body));
  assert.deepEqual(failedBatch.body.values, [["ok", null], ["request-failure", null]]);
  assert.match(failedBatch.warning ?? "", /inference request .*failed/);

  const imageData = "data:image/png;base64,aGVsbG8=";
  const image = await request(baseUrl, "/_query", "POST", {
    query: `ROW image = "${imageData}" | DENSE_VECTOR image_vector = image WITH {"inference_id":"multimodal", "type":"image"}`,
  });
  assert.equal(image.status, 200, JSON.stringify(image.body));
  assert.deepEqual(image.body.values[0], [imageData, [imageData.length, imageData.charCodeAt(0), imageData.charCodeAt(imageData.length - 1)]]);
  const imageRequest = upstreamRequests.at(-1);
  assert.equal(imageRequest.url, "/api/v1/embed/dense");
  assert.deepEqual(imageRequest.body.input, [{
    content: [{ type: "image", format: "base64", value: imageData }],
  }]);

  const configuredDefault = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.dense_vector.default_inference_id": "multimodal" },
  });
  assert.equal(configuredDefault.status, 200, JSON.stringify(configuredDefault.body));
  const imageWithClusterDefault = await request(baseUrl, "/_query", "POST", {
    query: `ROW image = "${imageData}" | DENSE_VECTOR image_vector = image WITH {"type":"image"}`,
  });
  assert.equal(imageWithClusterDefault.status, 200, JSON.stringify(imageWithClusterDefault.body));
  assert.deepEqual(imageWithClusterDefault.body.values[0][1], [imageData.length, imageData.charCodeAt(0), imageData.charCodeAt(imageData.length - 1)]);
  const resetDefault = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.dense_vector.default_inference_id": null },
  });
  assert.equal(resetDefault.status, 200, JSON.stringify(resetDefault.body));

  const unsupportedTask = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "first" | DENSE_VECTOR title WITH {"inference_id":"writer"}',
  });
  assert.equal(unsupportedTask.status, 400, JSON.stringify(unsupportedTask.body));
  assert.match(unsupportedTask.body.error.reason, /cannot use inference endpoint \[writer\].*task type \[completion\]/);

  const invalidSuffix = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "first" | DENSE_VECTOR suffix = "  " ON title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(invalidSuffix.status, 400, JSON.stringify(invalidSuffix.body));
  assert.match(invalidSuffix.body.error.reason, /suffix.*blank/);

  const invalidFieldType = await request(baseUrl, "/_query", "POST", {
    query: 'ROW value = 1 | DENSE_VECTOR value WITH {"inference_id":"dense-text"}',
  });
  assert.equal(invalidFieldType.status, 400, JSON.stringify(invalidFieldType.body));
  assert.match(invalidFieldType.body.error.reason, /must be \[text\] or \[keyword\]/);

  const limited = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "esql.command.dense_vector.limit": 2,
      "esql.command.dense_vector.batch_size": 1,
    },
  });
  assert.equal(limited.status, 200, JSON.stringify(limited.body));
  const capped = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = ["first", "second", "third"] | MV_EXPAND title | DENSE_VECTOR title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(capped.status, 200, JSON.stringify(capped.body));
  assert.equal(capped.body.values.length, 2);
  const recentTextRequests = upstreamRequests.filter(({ url, body }) => url === "/api/v1/embed/text/dense"
    && body.input.every((value) => ["first", "second", "third"].includes(value)));
  assert.deepEqual(recentTextRequests.slice(-2).map(({ body }) => body.input.length), [1, 1]);

  const invalidBatchSize = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.dense_vector.batch_size": 1_001 },
  });
  assert.equal(invalidBatchSize.status, 400, JSON.stringify(invalidBatchSize.body));
  const disabled = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.command.dense_vector.enabled": false },
  });
  assert.equal(disabled.status, 200, JSON.stringify(disabled.body));
  const rejected = await request(baseUrl, "/_query", "POST", {
    query: 'ROW title = "first" | DENSE_VECTOR title WITH {"inference_id":"dense-text"}',
  });
  assert.equal(rejected.status, 400, JSON.stringify(rejected.body));
  assert.match(rejected.body.error.reason, /DENSE_VECTOR is disabled/);
});
