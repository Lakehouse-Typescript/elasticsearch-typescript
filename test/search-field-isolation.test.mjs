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
