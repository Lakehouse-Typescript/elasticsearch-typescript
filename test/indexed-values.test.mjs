import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { executeEql } from "../dist/core/eql.js";
import { parseJsonWithNumberTokens } from "../dist/core/json-number-tokens.js";

async function withEngine(run) {
  const path = await mkdtemp(join(tmpdir(), "elastic-indexed-values-"));
  let engine = await ElasticsearchEngine.open(path);
  const restart = async () => {
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    return engine;
  };
  try {
    await run(engine, restart);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
}

const search = (engine, query, body = {}) => engine.search("docs", { size: 50, query, ...body }).hits.hits;
const ids = (engine, query) => search(engine, query).map((hit) => hit._id).sort();
const terms = (engine, field) => engine.search("docs", { size: 0, aggs: { a: { terms: { field, order: { _key: "asc" } } } } })
  .aggregations.a.buckets.map((bucket) => [bucket.key_as_string ?? bucket.key, bucket.doc_count]);

test("dotted field names are objects for mappings, queries and aggregations", async () => {
  await withEngine(async (engine, restart) => {
    const dotted = { "@timestamp": "2024-01-01T00:00:00Z", "log.level": "info", "http.response.status": 200 };
    await engine.indexDocument("docs", "1", dotted);
    await engine.indexDocument("docs", "2", { log: { level: "warn" }, http: { "response.status": 500 } });
    const check = (current) => {
      const { properties } = current.getMappings("docs").docs.mappings;
      assert.equal(properties.log.properties.level.type, "text");
      assert.equal(properties.http.properties.response.properties.status.type, "long");
      assert.deepEqual(ids(current, { match: { "log.level": "info" } }), ["1"]);
      assert.deepEqual(ids(current, { range: { "http.response.status": { gte: 500 } } }), ["2"]);
      assert.deepEqual(terms(current, "log.level.keyword"), [["info", 1], ["warn", 1]]);
      assert.deepEqual(search(current, { ids: { values: ["1"] } })[0]._source, dotted, "_source keeps the notation of the document");
      assert.deepEqual(search(current, { ids: { values: ["1"] } }, { _source: "log" })[0]._source, { "log.level": "info" });
    };
    check(engine);
    check(await restart());
  });
});

test("copy_to, null_value and coercion apply to searches but not to _source", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", {
      mappings: { properties: {
        first: { type: "keyword", copy_to: "all" }, last: { type: "text", copy_to: ["all", "exact"] },
        all: { type: "text" }, exact: { type: "keyword" },
        status: { type: "keyword", null_value: "NONE" }, count: { type: "integer" }, active: { type: "boolean" },
      } },
    });
    const source = { first: "John", last: "Smith", status: null, count: "5", active: "true" };
    await engine.indexDocument("docs", "1", source);
    await engine.indexDocument("docs", "2", { first: "Ann", last: "Jones", status: ["open", null], count: 5.9, active: false });
    const check = (current) => {
      assert.deepEqual(ids(current, { match: { all: { query: "john smith", operator: "and" } } }), ["1"]);
      assert.deepEqual(ids(current, { term: { exact: "Jones" } }), ["2"]);
      assert.deepEqual(ids(current, { term: { status: "NONE" } }), ["1", "2"]);
      assert.deepEqual(terms(current, "count"), [[5, 2]]);
      assert.deepEqual(terms(current, "active"), [["false", 1], ["true", 1]]);
      assert.deepEqual(search(current, { ids: { values: ["1"] } }, { fields: ["count", "active"] })[0].fields, { count: [5], active: [true] });
      assert.deepEqual(current.getDocument("docs", "1")._source, source);
    };
    check(engine);
    check(await restart());
  });
});

test("ignored values are reported in _ignored and cannot be found", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", {
      mappings: { properties: {
        number: { type: "integer", ignore_malformed: true }, short: { type: "keyword", ignore_above: 3 },
        strict: { type: "integer" }, off: { type: "object", enabled: false },
      } },
    });
    await engine.indexDocument("docs", "1", { number: "abc", short: "toolong", off: { a: { b: "anything" } } });
    await engine.indexDocument("docs", "2", { number: [3, "bad"], short: "ok" });
    await assert.rejects(engine.indexDocument("docs", "3", { strict: "abc" }), { statusCode: 400, type: "document_parsing_exception" });
    const check = (current) => {
      assert.deepEqual(search(current, { ids: { values: ["1"] } })[0]._ignored, ["number", "short"]);
      assert.deepEqual(ids(current, { exists: { field: "number" } }), ["2"]);
      assert.deepEqual(ids(current, { term: { _ignored: "short" } }), ["1"]);
      assert.deepEqual(ids(current, { exists: { field: "_ignored" } }), ["1", "2"]);
      assert.deepEqual(ids(current, { term: { short: "toolong" } }), []);
      assert.deepEqual(ids(current, { exists: { field: "off.a.b" } }), []);
    };
    check(engine);
    check(await restart());
  });
});

test("ASCII folding expands sharp S and preserves case across restart", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", {
      settings: { analysis: { normalizer: { fold: { type: "custom", filter: ["asciifolding"] } } } },
      mappings: { properties: { tag: { type: "keyword", normalizer: "fold" } } },
    });
    await engine.indexDocument("docs", "1", { tag: "Straße" });
    await engine.indexDocument("docs", "2", { tag: "STRASSE" });
    const check = (current) => {
      assert.deepEqual(ids(current, { term: { tag: "Strasse" } }), ["1"]);
      assert.deepEqual(ids(current, { term: { tag: "STRAẞE" } }), ["2"]);
    };
    check(engine);
    check(await restart());
  });
});

test("keyword normalizers apply to values and to the terms of every query", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", {
      settings: { analysis: { normalizer: { fold: { type: "custom", filter: ["lowercase", "asciifolding"] } } } },
      mappings: { properties: {
        "@timestamp": { type: "date" }, event: { properties: { category: { type: "keyword" } } },
        tag: { type: "keyword", normalizer: "fold" },
        user: { type: "text", fields: { folded: { type: "keyword", normalizer: "fold" }, keyword: { type: "keyword" } } },
      } },
    });
    for (const [id, tag, user] of [["1", "BÀR", "Ann Lee"], ["2", "bar", "ann lee"], ["3", "Zed", "Bob"]]) {
      await engine.indexDocument("docs", id, { "@timestamp": "2026-01-01T00:00:00Z", event: { category: "login" }, tag, user });
    }
    const check = (current) => {
      for (const query of [
        { term: { tag: "BAR" } }, { terms: { tag: ["BÀR"] } }, { match: { tag: "Bàr" } }, { prefix: { tag: "BÀ" } },
        { wildcard: { tag: "B*R" } }, { regexp: { tag: "BA." } }, { range: { tag: { gte: "BAR", lt: "E" } } },
        { query_string: { query: "tag:BAR" } }, { term: { "user.folded": "ANN LEE" } }, { regexp: { "user.folded": "ann.*" } },
      ]) assert.deepEqual(ids(current, query), ["1", "2"], JSON.stringify(query));
      assert.deepEqual(ids(current, { term: { "user.keyword": "ann lee" } }), ["2"]);
      assert.deepEqual(terms(current, "tag"), [["bar", 2], ["zed", 1]]);
      assert.deepEqual(search(current, { ids: { values: ["1"] } }, { fields: ["tag", "user.folded"] })[0].fields,
        { tag: ["bar"], "user.folded": ["ann lee"] });
      assert.deepEqual(executeEql(current, "docs", { query: 'login where tag == "bar"' }).hits.events.map((hit) => hit._id).sort(), ["1", "2"]);
    };
    check(engine);
    check(await restart());
  });
});

test("text sorts by code point and addresses sort by value", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("docs", { mappings: { properties: { word: { type: "keyword" }, ip: { type: "ip" } } } });
    const words = ["été", "Zed", "abc", "Abc", "\u{1F600}", "\uFF5E"];
    const addresses = ["10.0.0.10", "9.1.1.1", "2001:db8::1", "10.0.0.9", "::1", "192.168.0.1"];
    for (const [index, word] of words.entries()) await engine.indexDocument("docs", String(index), { word, ip: addresses[index] });
    const sorted = (field, body = {}) => engine.search("docs", { sort: [field], ...body }).hits.hits.map((hit) => hit.sort[0]);
    assert.deepEqual(sorted("word"), ["Abc", "Zed", "abc", "été", "\uFF5E", "\u{1F600}"]);
    const byAddress = ["::1", "9.1.1.1", "10.0.0.9", "10.0.0.10", "192.168.0.1", "2001:db8::1"];
    assert.deepEqual(sorted("ip"), byAddress);
    assert.deepEqual(sorted("ip", { search_after: ["10.0.0.9"] }), byAddress.slice(3));
    assert.deepEqual(terms(engine, "ip").map(([key]) => key), byAddress);
  });
});

test("async search snapshots preserve exact sort keys across restore and restart", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", { mappings: { properties: { id: { type: "long" } } } });
    await engine.indexDocument("docs", "1", parseJsonWithNumberTokens('{"id":9007199254740993}'));
    const { id } = await engine.submitAsyncSearch("docs", { sort: ["id"] }, { keepOnCompletion: true, waitForCompletionTimeout: -1 });
    const snapshot = JSON.parse(JSON.stringify(engine.captureSnapshotContents(undefined, true, ["async_search"])));
    await engine.resetSnapshotFeatureStates();
    await engine.restoreSnapshotContents(snapshot, { featureStates: ["async_search"], renamePattern: "^docs$", renameReplacement: "copy" });
    const restored = await (await restart()).getAsyncSearch(id);
    assert.deepEqual(restored.response.hits.hits[0].sort, [9007199254740993n]);
  });
});

test("a restart finds the same documents for a field that was mapped after they were indexed", async () => {
  await withEngine(async (engine, restart) => {
    await engine.createIndex("docs", { mappings: { dynamic: false, properties: { known: { type: "keyword" } } } });
    await engine.indexDocument("docs", "1", { known: "a", extra: "x" });
    assert.deepEqual(ids(engine, { match: { extra: "x" } }), []);
    await engine.putMapping("docs", { properties: { extra: { type: "keyword" } } });
    await engine.indexDocument("docs", "2", { known: "b", extra: "x" });
    const before = ids(engine, { term: { extra: "x" } });
    assert.ok(before.includes("2"));
    assert.deepEqual(ids(await restart(), { term: { extra: "x" } }), before);
  });
});

test("transforms group by multi-fields and give their destination the mappings of the source", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("docs", { mappings: { properties: {
      user: { type: "text", fields: { keyword: { type: "keyword" } } }, amount: { type: "integer" }, at: { type: "date" },
    } } });
    for (const [id, user, amount] of [["1", "Ann Lee", 1], ["2", "Bob", 3], ["3", "Bob", 4]]) {
      await engine.indexDocument("docs", id, { user, amount, at: `2026-01-0${id}T00:00:00Z` });
    }
    const pivot = {
      source: { index: "docs" }, dest: { index: "totals" },
      pivot: {
        group_by: { user: { terms: { field: "user.keyword" } } },
        aggregations: { total: { sum: { field: "amount" } }, last: { max: { field: "at" } } },
      },
    };
    const expected = [
      { user: "Ann Lee", total: 1, last: Date.parse("2026-01-01T00:00:00Z") },
      { user: "Bob", total: 7, last: Date.parse("2026-01-03T00:00:00Z") },
    ];
    const properties = { user: { type: "keyword" }, total: { type: "double" }, last: { type: "date" } };
    const preview = engine.previewDataTransform(pivot);
    assert.deepEqual(preview.preview, expected);
    assert.deepEqual(preview.generated_dest_index.mappings.properties, properties);
    await engine.putDataTransform("totals", pivot);
    await engine.startDataTransform("totals");
    assert.equal(await engine.executeDataTransform("totals", Date.now() + 5_000), true);
    assert.deepEqual(engine.getMappings("totals").totals.mappings.properties, properties);
    assert.deepEqual(engine.search("totals", { sort: ["user"] }).hits.hits.map((hit) => hit._source), expected);
    const latest = engine.previewDataTransform({
      source: { index: "docs" }, dest: { index: "latest" }, latest: { unique_key: ["user.keyword"], sort: "at" },
    });
    assert.deepEqual(latest.preview.map((document) => document.amount).sort(), [1, 4]);
  });
});
