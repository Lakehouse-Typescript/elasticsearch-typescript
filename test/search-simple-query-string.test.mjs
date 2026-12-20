import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

function queryIds(engine, query, options = {}) {
  return engine.search("notes", {
    query: { simple_query_string: { query, fields: ["title"], ...options } },
  }).hits.hits.map((hit) => hit._id).sort();
}

function expectStatus(action, statusCode, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    if (message) assert.match(error.message, message);
    return true;
  });
}

test("simple_query_string applies Elasticsearch operator flags and expensive-query gating", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-simple-query-string-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "simple-query-string-test", undefined, join(dataPath, "config"));
    await engine.createIndex("notes", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { title: { type: "text" } } },
    });
    for (const [id, title] of [
      ["1", "red fox"],
      ["2", "blue wolf"],
      ["3", "red wolf"],
      ["4", "green fox"],
    ]) {
      await engine.indexDocument("notes", id, { title });
    }

    assert.deepEqual(queryIds(engine, "red fox", { default_operator: "AND", flags: "WHITESPACE" }), ["1"]);
    assert.deepEqual(queryIds(engine, "red + wolf", { flags: "AND|WHITESPACE" }), ["3"]);
    assert.deepEqual(queryIds(engine, "red+wolf", { flags: 129 }), ["3"]);
    assert.deepEqual(queryIds(engine, "red|blue", { flags: "OR|WHITESPACE" }), ["1", "2", "3"]);
    assert.deepEqual(queryIds(engine, "red -fox", { default_operator: "AND", flags: "NOT|WHITESPACE" }), ["3"]);
    assert.deepEqual(queryIds(engine, "\"red fox\"", { flags: "PHRASE|WHITESPACE" }), ["1"]);
    assert.deepEqual(queryIds(engine, "red | blue + fox", { flags: "AND|OR|WHITESPACE" }), ["1"]);
    assert.deepEqual(queryIds(engine, "red | (blue + fox)", { flags: "AND|OR|PRECEDENCE|WHITESPACE" }), ["1", "3"]);
    assert.deepEqual(queryIds(engine, "wol*", { flags: "WHITESPACE" }), []);
    assert.deepEqual(queryIds(engine, "wol*", { flags: "PREFIX|WHITESPACE" }), ["2", "3"]);
    assert.deepEqual(queryIds(engine, "reed~1", { flags: "FUZZY|WHITESPACE" }), ["1", "3"]);
    expectStatus(() => engine.search("notes", {
      query: { simple_query_string: { query: "word", fields: ["title"], flags: "UNKNOWN" } },
    }), 400, /Unknown simple_query_string flag/u);

    await engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": false } });
    assert.deepEqual(queryIds(engine, "wol*", { flags: "WHITESPACE" }), []);
    assert.deepEqual(queryIds(engine, "reed~1", { flags: "WHITESPACE" }), []);
    expectStatus(() => engine.search("notes", {
      query: { simple_query_string: { query: "wol*", fields: ["title"], flags: "PREFIX|WHITESPACE" } },
    }), 400, /search\.allow_expensive_queries.*false/u);
    expectStatus(() => engine.search("notes", {
      query: { simple_query_string: { query: "reed~1", fields: ["title"], flags: "FUZZY|WHITESPACE" } },
    }), 400, /search\.allow_expensive_queries.*false/u);
    assert.deepEqual(queryIds(engine, "wol*", { flags: "PREFIX|WHITESPACE", lenient: true }), []);
    assert.deepEqual(queryIds(engine, "reed~1", { flags: "FUZZY|WHITESPACE", lenient: true }), []);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
