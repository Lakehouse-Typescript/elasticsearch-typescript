import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

function expectStatus(action, statusCode, message, label = "action") {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    if (message) assert.match(error.message, message);
    return true;
  }, `${label} should return status ${statusCode}`);
}

test("search.allow_expensive_queries covers documented query categories and mapping exceptions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-expensive-queries-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "expensive-queries-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          title: { type: "text" },
          title_prefix: { type: "text", index_prefixes: { min_chars: 2, max_chars: 4 } },
          tag: { type: "keyword" },
          keyword_doc_values: { type: "keyword", index: false, doc_values: true },
          integer_doc_values: { type: "integer", index: false, doc_values: true },
          wildcard_tag: { type: "wildcard" },
          relation: { type: "join", relations: { parent: "child" } },
          comments: { type: "nested", properties: { author: { type: "keyword" } } },
        },
        runtime: {
          query_runtime: { type: "keyword", script: { source: "emit('ready');" } },
        },
      },
    });
    await engine.indexDocument("events", "one", {
      title: "elasticsearch guide",
      title_prefix: "elasticsearch guide",
      tag: "search",
      keyword_doc_values: "source-only",
      integer_doc_values: 3,
      wildcard_tag: "search-guide",
      relation: "parent",
      comments: [{ author: "nik" }],
    });
    assert.equal(engine.search("events", {
      query: { nested: { path: "comments", query: { term: { "comments.author": "nik" } } } },
    }).hits.total.value, 1);
    await engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": false } });
    const blockedMessage = /search\.allow_expensive_queries.*false/u;
    const blockedQueries = [
      ["script query", { script: { script: { source: "return true;" } } }],
      ["script_score query", { script_score: { query: { match_all: {} }, script: { source: "return _score;" } } }],
      ["percolate query", { percolate: { field: "title", document: { title: "search" } } }],
      ["nested join", { nested: { path: "comments", query: { term: { "comments.author": "nik" } } } }],
      ["has_child join", { has_child: { type: "child", query: { match_all: {} } } }],
      ["has_parent join", { has_parent: { parent_type: "parent", query: { match_all: {} } } }],
      ["parent_id join", { parent_id: { type: "child", id: "parent" } }],
      ["fuzzy query", { fuzzy: { title: "elasticsarch" } }],
      ["match fuzziness", { match: { title: { query: "elasticsarch", fuzziness: "AUTO" } } }],
      ["regexp query", { regexp: { tag: "se.*" } }],
      ["prefix query", { prefix: { title: "elas" } }],
      ["match_bool_prefix query", { match_bool_prefix: { title: "elasticsearch gu" } }],
      ["wildcard query", { wildcard: { tag: "sea*" } }],
      ["text range query", { range: { title: { gte: "a" } } }],
      ["keyword range query", { range: { tag: { gte: "a" } } }],
      ["doc-values term query", { term: { keyword_doc_values: "source-only" } }],
      ["doc-values numeric query", { range: { integer_doc_values: { gte: 1 } } }],
      ["runtime field query", { term: { query_runtime: "ready" } }],
      ["query-string prefix", { query_string: { query: "title:elas*" } }],
      ["query-string regexp", { query_string: { query: "title:/elasticsearch.*/" } }],
      ["simple query-string prefix", { simple_query_string: { query: "elas*", fields: ["title"] } }],
      ["nested expensive query", { bool: { filter: [{ term: { keyword_doc_values: "source-only" } }] } }],
    ];
    for (const [label, query] of blockedQueries) {
      expectStatus(() => engine.search("events", { query }), 400, blockedMessage, label);
    }

    expectStatus(() => engine.search("events", {
      runtime_mappings: { query_runtime: { type: "keyword", script: { source: "emit('ready');" } } },
      query: { term: { query_runtime: "ready" } },
    }), 400, blockedMessage);
    expectStatus(() => engine.search("events", { post_filter: { script: { script: { source: "return true;" } } } }), 400, blockedMessage);
    expectStatus(() => engine.search("events", { query: { match_all: {} }, knn: {
      field: "vector", query_vector: [1, 2], k: 1,
      filter: { script: { script: { source: "return true;" } } },
    } }), 400, blockedMessage);
    expectStatus(() => engine.count("events", { script: { script: { source: "return true;" } } }), 400, blockedMessage);
    expectStatus(() => engine.documentsMatchingQuery("events", { script: { script: { source: "return true;" } } }), 400, blockedMessage);
    await assert.rejects(engine.deleteByQuery("events", { script: { script: { source: "return true;" } } }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, blockedMessage);
      return true;
    });
    await assert.rejects(engine.updateByQuery("events", { script: { script: { source: "return true;" } } }, { blocked: true }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, blockedMessage);
      return true;
    });

    assert.equal(engine.search("events", {
      query: { simple_query_string: { query: "unknown*", fields: ["title"], lenient: true } },
    }).hits.total.value, 0);
    assert.equal(engine.search("events", { query: { prefix: { title_prefix: "e" } } }).hits.total.value, 1);
    assert.equal(engine.search("events", { query: { match_bool_prefix: { title_prefix: "elasticsearch gui" } } }).hits.total.value, 1);
    assert.doesNotThrow(() => engine.search("events", { query: { fuzzy: { wildcard_tag: "search" } } }));
    assert.equal(engine.search("events", { query: { regexp: { wildcard_tag: "search-.*" } } }).hits.total.value, 1);
    assert.equal(engine.search("events", {
      query: { query_string: { query: "wildcard_tag:/search-.*/" } },
    }).hits.total.value, 1);
    assert.equal(engine.search("events", { query: { prefix: { wildcard_tag: "search" } } }).hits.total.value, 1);
    assert.equal(engine.search("events", { query: { wildcard: { wildcard_tag: "search-*" } } }).hits.total.value, 1);
    await engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": null } });
    assert.equal(engine.search("events", { query: { prefix: { title: "elas" } } }).hits.total.value, 1);
    assert.equal(engine.search("events", {
      query: { query_string: { query: "title:/elasticsearch.*/" } },
    }).hits.total.value, 1);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
