import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { reduceAggregations } from "../dist/core/query.js";

const mappings = { properties: {
  name: { type: "text", fields: { raw: { type: "keyword" } } }, plain: { type: "text" }, fruit: { type: "keyword" },
  label: { type: "alias", path: "fruit" }, hidden: { type: "keyword", doc_values: false }, price: { type: "double" },
  amount: { type: "integer" }, sold: { type: "boolean" }, ip: { type: "ip" }, at: { type: "date", format: "dd/MM/yyyy" },
  lines: { type: "nested", properties: { sku: { type: "keyword" }, count: { type: "integer" } } },
} };
const documents = [
  { name: "Red Fox", fruit: "apple", amount: 1, price: 1.5, sold: true, ip: "10.0.0.1", at: "01/02/2024", lines: [{ sku: "x", count: 1 }, { sku: "y", count: 2 }] },
  { name: "Red Fox", fruit: "avocado", amount: 2, price: 2.5, sold: false, ip: "10.0.0.9", at: "05/02/2024", lines: [{ sku: "x", count: 2 }] },
  { name: "Blue Fox", fruit: "banana", amount: 3, price: 0.5, sold: true, ip: "10.1.0.1", at: "01/03/2024" },
  { name: "Red Fox", fruit: "apple", amount: 10, price: 4, ip: "192.168.0.1", at: "01/03/2024" },
];

/** Runs an aggregation once over all indices and once reduced from the results of each index, as a cluster does. */
async function withAggregations(run) {
  const path = await mkdtemp(join(tmpdir(), "elastic-aggregation-options-"));
  const engine = await ElasticsearchEngine.open(path);
  try {
    const names = ["shop-1", "shop-2", "shop-3"];
    for (const name of names) await engine.createIndex(name, { mappings });
    for (const [index, source] of documents.entries()) await engine.indexDocument(names[index % 3], String(index + 1), source);
    const aggregate = (definition, body = {}) => {
      const aggs = { a: definition };
      const whole = engine.search("shop-*", { size: 0, aggs, ...body }).aggregations;
      const partials = names.map((name) => engine.search(name, { size: 0, aggs, ...body }, {}, true).aggregations);
      assert.deepEqual(reduceAggregations(aggs, partials), whole, `reduced result of ${JSON.stringify(definition)}`);
      return whole.a;
    };
    await run(aggregate, engine);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
}

const buckets = (result) => result.buckets.map((bucket) => [bucket.key_as_string ?? bucket.key, bucket.doc_count]);
const rejects = (run, reason) => assert.throws(run, (error) => {
  assert.equal(error.statusCode, 400);
  assert.match(error.message, reason);
  return true;
});

test("terms honours include, exclude, order, min_doc_count and size", async () => {
  await withAggregations((aggregate) => {
    const terms = (options, aggs) => aggregate({ terms: { field: "fruit", ...options }, ...(aggs ? { aggs } : {}) });
    assert.deepEqual(buckets(terms({ include: "a.*" })), [["apple", 2], ["avocado", 1]]);
    assert.deepEqual(buckets(terms({ exclude: "a.*" })), [["banana", 1]]);
    assert.deepEqual(buckets(terms({ include: ["banana", "apple"], exclude: ["apple"] })), [["banana", 1]]);
    assert.deepEqual(buckets(aggregate({ terms: { field: "amount", include: [1, 10] } })), [[1, 1], [10, 1]]);
    const partitions = [0, 1, 2].flatMap((partition) => buckets(terms({ include: { partition, num_partitions: 3 } })));
    assert.deepEqual(partitions.map(([key]) => key).sort(), ["apple", "avocado", "banana"], "partitions cover each term once");
    assert.deepEqual(buckets(terms({ order: [{ _count: "asc" }, { _key: "desc" }] })), [["banana", 1], ["avocado", 1], ["apple", 2]]);
    assert.deepEqual(buckets(terms({ order: { "s.max": "desc" } }, { s: { stats: { field: "amount" } } })), [["apple", 2], ["banana", 1], ["avocado", 1]]);
    assert.deepEqual(buckets(terms({ order: { "cheap>total": "desc" } }, {
      cheap: { filter: { range: { price: { lt: 3 } } }, aggs: { total: { sum: { field: "amount" } } } },
    })), [["banana", 1], ["avocado", 1], ["apple", 2]]);
    assert.deepEqual(buckets(terms({ min_doc_count: 2 })), [["apple", 2]]);
    const limited = terms({ size: 1 });
    assert.deepEqual([buckets(limited), limited.sum_other_doc_count], [[["apple", 2]], 2]);
    rejects(() => terms({ size: 0 }), /\[size\] must be greater than 0/);
    rejects(() => terms({ order: { missing: "asc" } }), /Invalid aggregation order path \[missing\]/);
    rejects(() => terms({ unexpected: 1 }), /unknown field \[unexpected\]/);
    rejects(() => aggregate({ terms: { field: "amount", include: "1.*" } }), /cannot support regular expression/);
  });
});

test("terms with min_doc_count 0 lists the terms that only other documents have", async () => {
  await withAggregations((_, engine) => {
    const result = engine.search("shop-*", {
      size: 0, query: { term: { fruit: "banana" } }, aggs: { a: { terms: { field: "fruit", min_doc_count: 0 } } },
    }).aggregations.a;
    assert.deepEqual(buckets(result), [["banana", 1], ["apple", 0], ["avocado", 0]]);
  });
});

test("terms writes keys in the type and format of their field", async () => {
  await withAggregations((aggregate) => {
    assert.deepEqual(aggregate({ terms: { field: "sold" } }).buckets, [
      { key: 1, key_as_string: "true", doc_count: 2 }, { key: 0, key_as_string: "false", doc_count: 1 },
    ]);
    assert.deepEqual(aggregate({ terms: { field: "at", size: 1 } }).buckets, [
      { key: Date.UTC(2024, 2, 1), key_as_string: "01/03/2024", doc_count: 2 },
    ]);
    assert.deepEqual(buckets(aggregate({ terms: { field: "label" } })), [["apple", 2], ["avocado", 1], ["banana", 1]]);
  });
});

test("filter and filters use the mappings of their index", async () => {
  await withAggregations((aggregate) => {
    const count = (query) => aggregate({ filter: query }).doc_count;
    assert.equal(count({ term: { "name.raw": "Red Fox" } }), 3);
    assert.equal(count({ term: { label: "apple" } }), 2);
    assert.equal(count({ term: { ip: "10.0.0.0/24" } }), 2);
    assert.equal(count({ range: { at: { gte: "01/03/2024" } } }), 2);
    assert.equal(count({ term: { _index: "shop-1" } }), 2);
    assert.equal(count({ nested: { path: "lines", query: { term: { "lines.sku": "y" } } } }), 1);
    const { buckets: named } = aggregate({ filters: { filters: { red: { match: { name: "red" } }, blue: { match: { name: "blue" } } } } });
    assert.deepEqual([named.red.doc_count, named.blue.doc_count], [3, 1]);
    const nested = aggregate({ nested: { path: "lines" }, aggs: {
      x: { filter: { term: { "lines.sku": "x" } }, aggs: { total: { sum: { field: "lines.count" } } } },
    } });
    assert.deepEqual([nested.doc_count, nested.x.doc_count, nested.x.total.value], [3, 2, 3]);
  });
});

test("metric and terms aggregations read values from scripts", async () => {
  await withAggregations((aggregate) => {
    assert.equal(aggregate({ sum: { script: "doc['amount'].value * 2" } }).value, 32);
    assert.equal(aggregate({ max: { field: "amount", script: { source: "_value + 1" } } }).value, 11);
    assert.deepEqual(buckets(aggregate({ terms: { script: "doc['amount'].value % 2" } })), [[0, 2], [1, 2]]);
  });
});

test("metrics of dates and formatted numbers include text values", async () => {
  await withAggregations((aggregate) => {
    const day = (text) => Date.parse(`${text}T00:00:00Z`);
    assert.deepEqual(aggregate({ max: { field: "at" } }), { value: day("2024-03-01"), value_as_string: "01/03/2024" });
    const stats = aggregate({ stats: { field: "at" } });
    assert.deepEqual([stats.min_as_string, stats.max_as_string], ["01/02/2024", "01/03/2024"]);
    assert.deepEqual(aggregate({ avg: { field: "amount", format: "0.00" } }), { value: 4, value_as_string: "4.00" });
    assert.deepEqual(aggregate({ sum: { field: "amount" } }), { value: 16 });
    const months = aggregate({ date_histogram: { field: "at", calendar_interval: "month" } });
    assert.deepEqual(buckets(months), [["01/02/2024", 2], ["01/03/2024", 2]]);
  });
});

test("aggregation metadata is returned at every level", async () => {
  await withAggregations((aggregate) => {
    const result = aggregate({ meta: { color: "red" }, terms: { field: "fruit", size: 1 }, aggs: { m: { meta: { unit: "pcs" }, sum: { field: "amount" } } } });
    assert.deepEqual(result.meta, { color: "red" });
    assert.deepEqual(result.buckets[0].m, { value: 11, meta: { unit: "pcs" } });
  });
});

test("top_hits honours sort, from, size, fields and highlight", async () => {
  await withAggregations((aggregate, engine) => {
    const hits = (options) => aggregate({ top_hits: options }).hits;
    const sorted = hits({ sort: [{ amount: "desc" }], from: 1, size: 2, _source: ["amount"] });
    assert.deepEqual(sorted.hits.map((hit) => [hit._id, hit._index, hit._source, hit.sort, hit._score]), [
      ["3", "shop-3", { amount: 3 }, [3], null], ["2", "shop-2", { amount: 2 }, [2], null],
    ]);
    assert.deepEqual([sorted.total, sorted.max_score], [{ value: 4, relation: "eq" }, null]);
    const [first] = hits({ sort: ["amount"], size: 1, _source: false, fields: ["name.raw"], docvalue_fields: ["amount"] }).hits;
    assert.deepEqual([first.fields, first._source], [{ "name.raw": ["Red Fox"], amount: [1] }, undefined]);
    const matched = engine.search("shop-*", {
      size: 0, query: { match: { name: "blue" } }, aggs: { a: { top_hits: { highlight: { fields: { name: {} } } } } },
    }).aggregations.a.hits;
    assert.ok(matched.hits[0]._score > 0);
    assert.equal(matched.max_score, matched.hits[0]._score);
    assert.deepEqual(matched.hits[0].highlight, { name: ["<em>Blue</em> Fox"] });
    rejects(() => hits({ from: 90, size: 20 }), /Top hits result window is too large/);
  });
});

test("aggregations reject fields whose values they cannot read", async () => {
  await withAggregations((aggregate) => {
    rejects(() => aggregate({ terms: { field: "plain" } }), /Fielddata is disabled on \[plain\] in \[shop-\d\]/);
    rejects(() => aggregate({ cardinality: { field: "hidden" } }), /Can't load fielddata on \[hidden\]/);
    rejects(() => aggregate({ sum: { field: "fruit" } }), /Field \[fruit\] of type \[keyword\] is not supported for aggregation \[sum\]/);
    rejects(() => aggregate({ terms: { field: "_id" } }), /Fielddata access on the _id field is disallowed/);
    assert.deepEqual(buckets(aggregate({ terms: { field: "_index" } })), [["shop-1", 2], ["shop-2", 1], ["shop-3", 1]]);
    assert.deepEqual(aggregate({ terms: { field: "unknown" } }).buckets, []);
  });
});
