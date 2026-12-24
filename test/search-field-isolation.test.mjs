import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/core/engine.js";

test("isolates nested fields and searches mapped multi-fields", async () => {
  const directory = await mkdtemp(join(tmpdir(), "search-field-isolation-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(directory, "field-isolation", undefined, join(directory, "config"));
    await engine.createIndex("products", {
      mappings: {
        properties: {
          title: { type: "text", fields: { keyword: { type: "keyword" }, raw_text: { type: "text" } } },
          items: {
            type: "nested",
            properties: {
              sku: { type: "keyword" },
              offers: { type: "nested", properties: { seller: { type: "keyword" } } },
            },
          },
        },
      },
    });
    await engine.createIndex("empty", {});
    assert.throws(() => engine.search("empty", { query: { unknown_query_type: {} } }), /unknown query/);
    let deep = { match_all: {} };
    for (let index = 0; index < 150; index += 1) deep = { bool: { must: deep } };
    assert.throws(() => engine.search("empty", { query: deep }), /nesting/);
    await engine.indexDocument("products", "1", {
      title: "Red Apple",
      items: [{ sku: "a", offers: [{ seller: "one" }] }, { sku: "b", offers: [{ seller: "two" }] }],
    });
    const count = (query) => engine.search("products", { query }).hits.total.value;
    assert.equal(count({ term: { "items.sku": "a" } }), 0);
    assert.equal(count({ bool: { filter: [{ term: { "items.sku": "a" } }] } }), 0);
    assert.equal(count({ nested: { path: "items", query: { term: { "items.sku": "a" } } } }), 1);
    assert.equal(count({ function_score: { query: { nested: { path: "items", query: { term: { "items.sku": "a" } } } } } }), 1);
    assert.equal(count({ nested: { path: "items", query: { term: { "items.offers.seller": "one" } } } }), 0);
    assert.equal(count({ nested: { path: "items", query: { nested: { path: "items.offers", query: { term: { "items.offers.seller": "one" } } } } } }), 1);
    assert.equal(count({ term: { "title.keyword": "Red Apple" } }), 1);
    assert.equal(count({ match: { "title.raw_text": "apple" } }), 1);
    assert.equal(count({ multi_match: { query: "Red Apple", fields: ["title.keyword"] } }), 1);
    assert.throws(() => count({ unknown_query_type: {} }), /unknown query/);
  } finally {
    await engine?.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("size-zero aggregation keeps counts, missing values, repeated keys and post filters", async () => {
  const directory = await mkdtemp(join(tmpdir(), "aggregation-only-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(directory, "aggregation-only", undefined, join(directory, "config"));
    await engine.createIndex("sales", { mappings: { properties: { group: { type: "long" }, price: { type: "double" } } } });
    await engine.indexDocument("sales", "1", { group: 1, price: 3 });
    await engine.indexDocument("sales", "2", { group: [1, 1], price: [4, 5] });
    await engine.indexDocument("sales", "3", {});
    const request = { size: 0, aggs: { groups: { terms: { field: "group", missing: 2 },
      aggs: { total: { sum: { field: "price", missing: 7 } } } } } };
    const result = engine.search("sales", request);
    assert.equal(result.hits.total.value, 3);
    assert.deepEqual(result.hits.hits, []);
    assert.deepEqual(result.aggregations.groups.buckets.map(b => [b.key, b.doc_count, b.total.value]), [[1, 2, 12], [2, 1, 7]]);
    const filtered = engine.search("sales", { ...request, post_filter: { exists: { field: "price" } } });
    assert.equal(filtered.hits.total.value, 2);
    assert.deepEqual(filtered.aggregations, result.aggregations);
  } finally {
    await engine?.close();
    await rm(directory, { recursive: true, force: true });
  }
});
