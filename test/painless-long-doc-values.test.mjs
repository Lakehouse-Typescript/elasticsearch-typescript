import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { parseJsonWithNumberTokens } from "../dist/core/json-number-tokens.js";
import { listenElasticsearchServer } from "../dist/http/server.js";

test("Painless doc values preserve exact signed long equality, arithmetic, and aggregation keys", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-long-doc-values-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "painless-long-doc-values-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { count: { type: "long" } } },
    });
    await engine.indexDocument("events", "max", parseJsonWithNumberTokens('{"count":9223372036854775807}'));
    await engine.indexDocument("events", "previous", parseJsonWithNumberTokens('{"count":9223372036854775806}'));

    const result = engine.search("events", {
      runtime_mappings: {
        is_max: { type: "boolean", script: "emit(doc['count'].value == 9223372036854775807L)" },
        is_previous: { type: "boolean", script: "emit(doc['count'].value == 9223372036854775806L)" },
        incremented: { type: "long", script: "emit(doc['count'].value + 1)" },
      },
      query: { term: { incremented: "9223372036854775807" } },
      fields: ["is_max", "is_previous", "incremented"],
      aggs: { incremented: { terms: { field: "incremented" } } },
    });

    assert.equal(result.hits.total.value, 1);
    assert.equal(result.hits.hits[0]._id, "previous");
    assert.deepEqual(result.hits.hits[0].fields, {
      is_max: [false],
      is_previous: [true],
      incremented: [9_223_372_036_854_775_807n],
    });
    assert.deepEqual(result.aggregations.incremented.buckets.map(({ key, doc_count }) => [key, doc_count]), [
      [9_223_372_036_854_775_807n, 1],
    ]);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("Painless unsigned_long doc values preserve signed long bit patterns and unsigned operations", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-unsigned-long-doc-values-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "painless-unsigned-long-doc-values-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { counter: { type: "unsigned_long" }, counters: { type: "unsigned_long" } } },
    });
    await engine.indexDocument("events", "max", parseJsonWithNumberTokens('{"counter":18446744073709551615}'));
    await engine.indexDocument("events", "upper-half", parseJsonWithNumberTokens('{"counter":9223372036854775808}'));
    await engine.indexDocument("events", "multi", parseJsonWithNumberTokens('{"counter":0,"counters":[18446744073709551615,9223372036854775808,9223372036854775807]}'));

    const result = engine.search("events", {
      runtime_mappings: {
        signed_bits: { type: "long", script: "emit(doc['counter'].value)" },
        unsigned_compare: { type: "long", script: "emit(Long.compareUnsigned(doc['counter'].value, 0L))" },
        unsigned_quotient: { type: "long", script: "emit(Long.divideUnsigned(doc['counter'].value, 10L))" },
        unsigned_remainder: { type: "long", script: "emit(Long.remainderUnsigned(doc['counter'].value, 10L))" },
        first_unsigned_sorted_value: { type: "long", script: "if (doc['counters'].size() > 0) emit(doc['counters'].get(0))" },
      },
      fields: ["signed_bits", "unsigned_compare", "unsigned_quotient", "unsigned_remainder", "first_unsigned_sorted_value"],
    });
    const fieldsById = Object.fromEntries(result.hits.hits.map((hit) => [hit._id, hit.fields]));

    assert.deepEqual(fieldsById.max, {
      signed_bits: [-1n],
      unsigned_compare: [1],
      unsigned_quotient: [1_844_674_407_370_955_161n],
      unsigned_remainder: [5n],
    });
    assert.deepEqual(fieldsById["upper-half"], {
      signed_bits: [-9_223_372_036_854_775_808n],
      unsigned_compare: [1],
      unsigned_quotient: [922_337_203_685_477_580n],
      unsigned_remainder: [8n],
    });
    assert.deepEqual(fieldsById.multi, {
      signed_bits: [0n],
      unsigned_compare: [0],
      unsigned_quotient: [0n],
      unsigned_remainder: [0n],
      first_unsigned_sorted_value: [9_223_372_036_854_775_807n],
    });
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("HTTP search responses serialize Painless long fields and aggregation keys as exact JSON integers", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-long-http-"));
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
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const request = (path, method, body) => fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    body,
  });

  const index = await request("/events", "PUT", '{"settings":{"number_of_replicas":0},"mappings":{"properties":{"count":{"type":"long"}}}}');
  assert.equal(index.status, 200);
  const max = await request("/events/_doc/max?refresh=true", "PUT", '{"count":9223372036854775807}');
  assert.equal(max.status, 201);
  const previous = await request("/events/_doc/previous?refresh=true", "PUT", '{"count":9223372036854775806}');
  assert.equal(previous.status, 201);

  const result = await request("/events/_search", "POST", JSON.stringify({
    runtime_mappings: {
      is_max: { type: "boolean", script: "emit(doc['count'].value == 9223372036854775807L)" },
      incremented: { type: "long", script: "emit(doc['count'].value + 1)" },
    },
    query: { term: { incremented: "9223372036854775807" } },
    fields: ["is_max", "incremented"],
    aggs: { incremented: { terms: { field: "incremented" } } },
  }));
  assert.equal(result.status, 200);
  const body = await result.text();
  assert.match(body, /"is_max":\[false\]/u);
  assert.match(body, /"incremented":\[9223372036854775807\]/u);
  assert.match(body, /"key":9223372036854775807/u);
});

test("HTTP search responses serialize unsigned_long Painless arithmetic as exact JSON integers", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-unsigned-long-http-"));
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
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const request = (path, method, body) => fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    body,
  });

  const index = await request("/events", "PUT", '{"settings":{"number_of_replicas":0},"mappings":{"properties":{"counter":{"type":"unsigned_long"}}}}');
  assert.equal(index.status, 200);
  const max = await request("/events/_doc/max?refresh=true", "PUT", '{"counter":18446744073709551615}');
  assert.equal(max.status, 201);

  const result = await request("/events/_search", "POST", JSON.stringify({
    runtime_mappings: {
      unsigned_quotient: { type: "long", script: "emit(Long.divideUnsigned(doc['counter'].value, 10L))" },
    },
    fields: ["unsigned_quotient"],
  }));
  assert.equal(result.status, 200);
  const body = await result.text();
  assert.match(body, /"unsigned_quotient":\[1844674407370955161\]/u);
});
