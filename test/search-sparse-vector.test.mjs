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

async function startElasticsearch(dataPath) {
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
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return { server, baseUrl: `http://127.0.0.1:${address.port}` };
}

async function jsonRequest(baseUrl, path, body, method = "POST") {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { response, body: await response.json() };
}

test("sparse_vector query scores precomputed token weights and applies pruning options", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sparse-vector-"));
  const { server, baseUrl } = await startElasticsearch(dataPath);
  context.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const created = await jsonRequest(baseUrl, "/sparse_docs", {
    mappings: { properties: {
      tokens: { type: "sparse_vector", index_options: { prune: false } },
    } },
  }, "PUT");
  assert.equal(created.response.status, 200, JSON.stringify(created.body));

  for (const [id, tokens] of [
    ["one", { common: 0.8, rare: 0.5 }],
    ["two", { common: 0.7 }],
    ["three", { other: 0.9 }],
  ]) {
    const indexed = await jsonRequest(baseUrl, `/sparse_docs/_doc/${id}?refresh=true`, { tokens }, "PUT");
    assert.ok([200, 201].includes(indexed.response.status), JSON.stringify(indexed.body));
  }

  const precomputed = await jsonRequest(baseUrl, "/sparse_docs/_search", {
    _source: { exclude_vectors: false },
    query: { sparse_vector: {
      field: "tokens",
      query_vector: { common: 1, rare: 2 },
      prune: false,
      boost: 2,
    } },
  });
  assert.equal(precomputed.response.status, 200, JSON.stringify(precomputed.body));
  assert.deepEqual(precomputed.body.hits.hits.map((hit) => hit._id), ["one", "two"]);
  assert.equal(precomputed.body.hits.hits[0]._score, 3.6);
  assert.deepEqual(precomputed.body.hits.hits[0]._source.tokens, { common: 0.8, rare: 0.5 });

  const pruned = await jsonRequest(baseUrl, "/sparse_docs/_search", {
    query: { sparse_vector: {
      field: "tokens",
      query_vector: { common: 0.3, rare: 0.7 },
      prune: true,
      pruning_config: { tokens_freq_ratio_threshold: 1, tokens_weight_threshold: 0.4 },
    } },
  });
  assert.equal(pruned.response.status, 200, JSON.stringify(pruned.body));
  assert.deepEqual(pruned.body.hits.hits.map((hit) => hit._id), ["one"]);
  assert.equal(pruned.body.hits.hits[0]._score, 0.35);
  assert.equal(Object.hasOwn(pruned.body.hits.hits[0]._source, "tokens"), false);

  const prunedOnly = await jsonRequest(baseUrl, "/sparse_docs/_search", {
    query: { sparse_vector: {
      field: "tokens",
      query_vector: { common: 0.3, rare: 0.7 },
      prune: true,
      pruning_config: {
        tokens_freq_ratio_threshold: 1,
        tokens_weight_threshold: 0.4,
        only_score_pruned_tokens: true,
      },
    } },
  });
  assert.equal(prunedOnly.response.status, 200, JSON.stringify(prunedOnly.body));
  assert.deepEqual(prunedOnly.body.hits.hits.map((hit) => hit._id), ["one", "two"]);
  assert.equal(prunedOnly.body.hits.hits[0]._score, 0.24);

  const invalidVector = await jsonRequest(baseUrl, "/sparse_docs/_search", {
    query: { sparse_vector: { field: "tokens", query_vector: { invalid: 0 } } },
  });
  assert.equal(invalidVector.response.status, 400, JSON.stringify(invalidVector.body));

  const multiIndex = await jsonRequest(baseUrl, "/sparse_multi_docs", {
    mappings: { properties: { tokens: { type: "sparse_vector", index_options: { prune: false } } } },
  }, "PUT");
  assert.equal(multiIndex.response.status, 200, JSON.stringify(multiIndex.body));
  const multiDocument = await jsonRequest(baseUrl, "/sparse_multi_docs/_doc/one?refresh=true", {
    tokens: [{ shared: 0.5, left: 0.3 }, { shared: 0.9, right: 0.4 }],
  }, "PUT");
  assert.ok([200, 201].includes(multiDocument.response.status), JSON.stringify(multiDocument.body));
  const multiValueSearch = await jsonRequest(baseUrl, "/sparse_multi_docs/_search", {
    query: { sparse_vector: {
      field: "tokens",
      query_vector: { shared: 1, left: 1, right: 1 },
      prune: false,
    } },
  });
  assert.equal(multiValueSearch.response.status, 200, JSON.stringify(multiValueSearch.body));
  assert.equal(multiValueSearch.body.hits.hits[0]._score, 1.6);

  const rankFeaturesIndex = await jsonRequest(baseUrl, "/legacy_rank_features", {
    mappings: { properties: { features: { type: "rank_features" } } },
  }, "PUT");
  assert.equal(rankFeaturesIndex.response.status, 200, JSON.stringify(rankFeaturesIndex.body));
  const rankFeaturesDoc = await jsonRequest(baseUrl, "/legacy_rank_features/_doc/one?refresh=true", {
    features: { relevant: 0.7, other: 0.3 },
  }, "PUT");
  assert.ok([200, 201].includes(rankFeaturesDoc.response.status), JSON.stringify(rankFeaturesDoc.body));
  const weightedTokens = await jsonRequest(baseUrl, "/legacy_rank_features/_search", {
    query: { weighted_tokens: { features: { tokens: { relevant: 2 } } } },
  });
  assert.equal(weightedTokens.response.status, 200, JSON.stringify(weightedTokens.body));
  assert.equal(weightedTokens.body.hits.hits[0]._score, 1.3984375);
});

test("sparse_vector query inference is prepared for search and count APIs", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, body });
    const inputs = typeof body.input === "string" ? [body.input] : body.input;
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({
      sparse_embedding: inputs.map(() => ({ is_truncated: false, embedding: { weather: 0.75 } })),
    }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION = "ApiKey sparse-vector-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sparse-vector-inference-"));
  const { server, baseUrl } = await startElasticsearch(dataPath);
  context.after(async () => {
    await close(server);
    await close(upstream);
    await rm(dataPath, { recursive: true, force: true });
    if (previousUrl === undefined) delete process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
    else process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL = previousUrl;
    if (previousAuthorization === undefined) delete process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION;
    else process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION = previousAuthorization;
  });

  const endpoint = await jsonRequest(baseUrl, "/_inference/sparse_embedding/test_sparse_query", {
    service: "elser",
    service_settings: { num_allocations: 1, num_threads: 1 },
  }, "PUT");
  assert.equal(endpoint.response.status, 200, JSON.stringify(endpoint.body));
  const defaultEndpoint = await jsonRequest(baseUrl, "/_inference/sparse_embedding/.elser-2-elasticsearch", {
    service: "elser",
    service_settings: { num_allocations: 1, num_threads: 1 },
  }, "PUT");
  assert.equal(defaultEndpoint.response.status, 200, JSON.stringify(defaultEndpoint.body));

  const created = await jsonRequest(baseUrl, "/inferred_sparse_docs", {
    mappings: { properties: {
      tokens: { type: "sparse_vector", index_options: { prune: false } },
      content: {
        type: "semantic_text",
        inference_id: "test_sparse_query",
        index_options: { sparse_vector: { prune: false } },
      },
    } },
  }, "PUT");
  assert.equal(created.response.status, 200, JSON.stringify(created.body));
  const indexed = await jsonRequest(baseUrl, "/inferred_sparse_docs/_doc/one?refresh=true", {
    tokens: { weather: 0.8, forecast: 0.2 },
    content: "A weather query",
  }, "PUT");
  assert.ok([200, 201].includes(indexed.response.status), JSON.stringify(indexed.body));

  const query = { sparse_vector: {
    field: "tokens",
    inference_id: "test_sparse_query",
    query: "weather query",
    prune: false,
  } };
  const searched = await jsonRequest(baseUrl, "/inferred_sparse_docs/_search", { query });
  assert.equal(searched.response.status, 200, JSON.stringify(searched.body));
  assert.deepEqual(searched.body.hits.hits.map((hit) => hit._id), ["one"]);
  assert.ok(Math.abs(searched.body.hits.hits[0]._score - 0.6) < 1e-12);

  const textExpanded = await jsonRequest(baseUrl, "/inferred_sparse_docs/_search", {
    query: { text_expansion: { tokens: {
      model_id: ".elser_model_2",
      model_text: "weather query",
    } } },
  });
  assert.equal(textExpanded.response.status, 200, JSON.stringify(textExpanded.body));
  assert.deepEqual(textExpanded.body.hits.hits.map((hit) => hit._id), ["one"]);
  assert.ok(Math.abs(textExpanded.body.hits.hits[0]._score - 0.6) < 1e-12);

  const semanticTextSearch = await jsonRequest(baseUrl, "/inferred_sparse_docs/_search", {
    query: { sparse_vector: { field: "content", query_vector: { weather: 1 } } },
  });
  assert.equal(semanticTextSearch.response.status, 200, JSON.stringify(semanticTextSearch.body));
  assert.ok(Math.abs(semanticTextSearch.body.hits.hits[0]._score - 0.75) < 1e-12);

  const counted = await jsonRequest(baseUrl, "/inferred_sparse_docs/_count", { query });
  assert.equal(counted.response.status, 200, JSON.stringify(counted.body));
  assert.equal(counted.body.count, 1);
  assert.equal(upstreamRequests.length, 4);
  assert.equal(upstreamRequests.filter((entry) => entry.url === "/_inference/sparse_embedding/test_sparse_query").length, 3);
  assert.equal(upstreamRequests.filter((entry) => entry.url === "/_inference/sparse_embedding/.elser-2-elasticsearch").length, 1);
});
