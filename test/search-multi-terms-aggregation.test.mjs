import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("multi_terms builds compound buckets, applies missing values, and reduces metric ordering across shards", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-multi-terms-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "multi-terms-test", undefined, join(dataPath, "config"));
    await engine.createIndex("products", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          product: { type: "keyword" },
          quantity: { type: "long" },
          timestamp: { type: "date" },
        },
      },
    });

    const metadata = engine.getIndex("products");
    const idsByShard = [0, 1].map((shardId) => {
      let candidate = 0;
      return () => {
        while (shardForDocument(metadata, `doc-${candidate}`) !== shardId) candidate += 1;
        const id = `doc-${candidate}`;
        candidate += 1;
        return id;
      };
    });
    const documents = [
      [0, { category: "g", product: "A", quantity: 9 }],
      [0, { category: "g", product: "B", quantity: 10 }],
      [1, { category: "g", product: "A", quantity: 9 }],
      [1, { category: "g", product: "C", quantity: 10 }],
      [0, { category: ["multi-a", "multi-b"], product: "X", quantity: 1 }],
      [1, { category: "missing-group", quantity: 3 }],
      [0, { category: "dated", product: "Event", quantity: 0, timestamp: "2025-03-04T23:00:00Z" }],
    ];
    for (const [shardId, source] of documents) {
      await engine.indexDocument("products", idsByShard[shardId](), source);
    }

    const localResult = engine.search("products", {
      size: 0,
      aggs: {
        pairs: {
          multi_terms: {
            terms: [{ field: "category" }, { field: "product", missing: "(missing)" }],
            size: 20,
            show_term_doc_count_error: true,
          },
        },
        scriptedPairs: {
          multi_terms: {
            terms: [
              { script: { source: "doc['category'].value" }, value_type: "string" },
              { field: "product", missing: "(missing)" },
            ],
            size: 20,
          },
        },
        datePairs: {
          multi_terms: {
            terms: [
              { field: "timestamp", format: "yyyy-MM-dd", time_zone: "+02:00" },
              { field: "category" },
            ],
            size: 10,
          },
        },
      },
    });
    const pairBuckets = localResult.aggregations.pairs.buckets;
    const pairMap = new Map(pairBuckets.map((bucket) => [JSON.stringify(bucket.key), bucket]));
    assert.equal(pairMap.get(JSON.stringify(["g", "A"])).doc_count, 2);
    assert.equal(pairMap.get(JSON.stringify(["g", "A"])).key_as_string, "g|A");
    assert.equal(pairMap.get(JSON.stringify(["g", "A"])).doc_count_error_upper_bound, 0);
    assert.equal(pairMap.get(JSON.stringify(["g", "(missing)"])), undefined);
    assert.equal(pairMap.get(JSON.stringify(["missing-group", "(missing)"])).doc_count, 1);
    assert.equal(pairMap.get(JSON.stringify(["multi-a", "X"])).doc_count, 1);
    assert.equal(pairMap.get(JSON.stringify(["multi-b", "X"])).doc_count, 1);
    const scriptedBucket = localResult.aggregations.scriptedPairs.buckets.find(({ key }) => key[0] === "g" && key[1] === "A");
    assert.equal(scriptedBucket.doc_count, 2);
    assert.deepEqual(localResult.aggregations.datePairs.buckets[0].key, [Date.parse("2025-03-04T23:00:00Z"), "dated"]);
    assert.equal(localResult.aggregations.datePairs.buckets[0].key_as_string, "2025-03-05|dated");

    assert.throws(() => engine.search("products", {
      size: 0,
      aggs: { invalid: { multi_terms: { terms: [{ field: "category" }] } } },
    }), (error) => error.statusCode === 400 && /at least \[2\]/u.test(error.message));
    assert.throws(() => engine.search("products", {
      size: 0,
      aggs: {
        invalid: {
          multi_terms: {
            terms: [{ field: "category" }, { field: "product" }],
            min_doc_count: 0,
          },
        },
      },
    }), (error) => error.statusCode === 400 && /min_doc_count.*positive integer/u.test(error.message));
    await engine.putStoredScript("composite-category-label", {
      lang: "painless",
      source: "params.prefix + doc['category'].value",
    });

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "multi-terms-test",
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
    const response = await fetch(`http://127.0.0.1:${address.port}/products/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 0,
        aggs: {
          pairs: {
            multi_terms: {
              terms: [{ field: "category" }, { field: "product", missing: "(missing)" }],
              size: 1,
              order: { total_quantity: "desc" },
            },
            aggs: { total_quantity: { sum: { field: "quantity" } } },
          },
          scriptedLabels: {
            composite: {
              size: 10,
              sources: [{ label: { terms: {
                script: { id: "composite-category-label", params: { prefix: "cat-" } },
                value_type: "string",
              } } }],
            },
          },
        },
      }),
    });
    const responseBody = await response.json();
    assert.equal(response.status, 200, JSON.stringify(responseBody));
    assert.equal(responseBody.aggregations.pairs.buckets.length, 1);
    assert.deepEqual(responseBody.aggregations.pairs.buckets[0].key, ["g", "A"]);
    assert.equal(responseBody.aggregations.pairs.buckets[0].key_as_string, "g|A");
    assert.equal(responseBody.aggregations.pairs.buckets[0].doc_count, 2);
    assert.equal(responseBody.aggregations.pairs.buckets[0].total_quantity.value, 18);
    assert.equal(responseBody.aggregations.pairs.sum_other_doc_count, 6);
    assert.deepEqual(responseBody.aggregations.scriptedLabels.buckets.map(({ key, doc_count }) => [key.label, doc_count]), [
      ["cat-dated", 1],
      ["cat-g", 4],
      ["cat-missing-group", 1],
      ["cat-multi-a", 1],
    ]);
  } finally {
    if (server) await closeServer(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
