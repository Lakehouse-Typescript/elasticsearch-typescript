import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL KNN forwards BBQ Disk visit and rescore options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-knn-options-"));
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
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const trial = await request(baseUrl, "/_license/start_trial?type=enterprise&acknowledge=true", "POST", {});
    assert.equal(trial.status, 200, JSON.stringify(trial.body));

    const created = await request(baseUrl, "/knn-option-items", "PUT", {
      mappings: { properties: {
        embedding: {
          type: "dense_vector",
          dims: 2,
          similarity: "cosine",
          index_options: { type: "bbq_disk", bits: 1, cluster_size: 64 },
        },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const bulkLines = [];
    for (let position = 0; position < 64; position += 1) {
      bulkLines.push(JSON.stringify({ index: { _index: "knn-option-items", _id: `positive-${position}` } }));
      bulkLines.push(JSON.stringify({ embedding: [1, 0] }));
    }
    for (let position = 0; position < 64; position += 1) {
      bulkLines.push(JSON.stringify({ index: { _index: "knn-option-items", _id: `negative-${position}` } }));
      bulkLines.push(JSON.stringify({ embedding: [-1, 0] }));
    }
    const bulk = await fetch(`${baseUrl}/_bulk?refresh=true`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: `${bulkLines.join("\n")}\n`,
    });
    const bulkBody = await bulk.json();
    assert.equal(bulk.status, 200, JSON.stringify(bulkBody));
    assert.equal(bulkBody.errors, false, JSON.stringify(bulkBody));

    const directSearch = await request(baseUrl, "/knn-option-items/_search", "POST", {
      knn: {
        field: "embedding",
        query_vector: [1, 0],
        k: 65,
        num_candidates: 65,
        visit_percentage: 100,
        rescore_vector: { oversample: 1.5 },
      },
      size: 65,
    });
    assert.equal(directSearch.status, 200, JSON.stringify(directSearch.body));
    const directIds = directSearch.body.hits.hits.map((hit) => hit._id).sort();
    assert.equal(directIds.length, 65);

    const esql = await request(baseUrl, "/_query", "POST", {
      query: 'FROM knn-option-items METADATA _id | WHERE KNN(embedding, [1, 0], {"k":65,"min_candidates":65,"visit_percentage":100,"rescore_oversample":1.5}) | KEEP _id | SORT _id',
      drop_null_columns: false,
    });
    assert.equal(esql.status, 200, JSON.stringify(esql.body));
    const esqlIds = esql.body.values.map(([id]) => id);
    assert.equal(esqlIds.length, 65);
    assert.deepEqual(esqlIds, directIds);

    const invalidRescore = await request(baseUrl, "/_query", "POST", {
      query: 'FROM knn-option-items | WHERE KNN(embedding, [1, 0], {"k":1,"rescore_oversample":0.5}) | KEEP embedding',
      drop_null_columns: false,
    });
    assert.equal(invalidRescore.status, 400, JSON.stringify(invalidRescore.body));
    assert.match(invalidRescore.body.error.reason, /rescore_vector requires/u);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
