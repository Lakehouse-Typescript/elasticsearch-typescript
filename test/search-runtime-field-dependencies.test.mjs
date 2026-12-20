import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

test("Painless runtime fields resolve dependent fields independent of declaration order", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-runtime-field-dependencies-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "runtime-field-dependencies-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          occurred_at: { type: "date" },
        },
      },
    });
    await engine.indexDocument("events", "one", { category: "ready", occurred_at: "2026-02-03T04:05:06.789Z" });

    const result = engine.search("events", {
      runtime_mappings: {
        category_label: {
          type: "keyword",
          script: { source: "emit(doc[params.input].value.toUpperCase() + '-derived')", params: { input: "category_copy" } },
        },
        occurred_at_millis: { type: "long", script: "emit(doc['occurred_at_runtime'].value.toInstant().toEpochMilli())" },
        category_copy: { type: "keyword", script: "emit(doc['category'].value)" },
        occurred_at_runtime: { type: "date", script: "emit(doc['occurred_at'].value.toInstant().toEpochMilli())" },
      },
      query: { term: { category_label: "READY-derived" } },
      fields: ["category_label", "category_copy", "occurred_at_millis"],
      aggs: {
        labels: { terms: { field: "category_label" } },
        event_times: { stats: { field: "occurred_at_millis" } },
      },
    });

    const expectedMillis = Date.parse("2026-02-03T04:05:06.789Z");
    assert.equal(result.hits.total.value, 1);
    assert.deepEqual(result.hits.hits[0].fields.category_label, ["READY-derived"]);
    assert.deepEqual(result.hits.hits[0].fields.category_copy, ["ready"]);
    assert.equal(Number(result.hits.hits[0].fields.occurred_at_millis[0]), expectedMillis);
    assert.deepEqual(result.aggregations.labels.buckets.map(({ key, doc_count }) => [key, doc_count]), [["READY-derived", 1]]);
    assert.equal(result.aggregations.event_times.avg, expectedMillis);

    assert.throws(() => engine.search("events", {
      runtime_mappings: {
        cycle_a: { type: "long", script: "emit(doc['cycle_b'].value)" },
        cycle_b: { type: "long", script: "emit(doc['cycle_a'].value)" },
      },
      query: { exists: { field: "cycle_a" } },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, /runtime field \[cycle_[ab]\] has a cyclic dependency/u);
      return true;
    });
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("runtime field on_script_error continue skips failed document values and fail preserves the exception", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-runtime-script-errors-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "runtime-script-errors-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: { tag: { type: "keyword" } },
        runtime: {
          computed: {
            type: "keyword",
            on_script_error: "continue",
            script: "emit(doc['tag'].value)",
          },
        },
      },
    });
    await engine.indexDocument("events", "one", { tag: "ready" });
    await engine.indexDocument("events", "two", { other: "missing" });

    const continued = engine.search("events", {
      query: { match_all: {} },
      fields: ["computed"],
      aggs: { values: { terms: { field: "computed" } } },
    });
    assert.equal(continued.hits.total.value, 2);
    assert.deepEqual(continued.hits.hits[0].fields.computed, ["ready"]);
    assert.equal(continued.hits.hits[1].fields, undefined);
    assert.deepEqual(continued.aggregations.values.buckets.map(({ key, doc_count }) => [key, doc_count]), [["ready", 1]]);

    assert.throws(() => engine.search("events", {
      runtime_mappings: {
        computed: { type: "keyword", on_script_error: "fail", script: "emit(doc['tag'].value)" },
      },
      query: { match_all: {} },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.equal(error.type, "script_exception");
      return true;
    });

    assert.throws(() => engine.search("events", {
      runtime_mappings: {
        computed: { type: "keyword", on_script_error: "skip", script: "emit(doc['tag'].value)" },
      },
      query: { match_all: {} },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.equal(error.type, "mapper_parsing_exception");
      assert.match(error.message, /accepted values are \[fail, continue\]/u);
      return true;
    });
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("runtime fields without scripts read source values using their declared types", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-runtime-source-fields-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "runtime-source-fields-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          amount: { type: "text" },
          request_amount: { type: "text" },
        },
        runtime: {
          doubled_amount: { type: "long", script: "emit(doc['amount'].value * 2)" },
          amount: { type: "long" },
        },
      },
    });
    await engine.indexDocument("events", "one", { amount: "21", request_amount: "2.5" });

    const result = engine.search("events", {
      runtime_mappings: {
        request_total: { type: "double", script: "emit(doc['request_amount'].value * 2)" },
        request_amount: { type: "double" },
      },
      query: { range: { request_total: { gte: 5 } } },
      fields: ["amount", "doubled_amount", "request_amount", "request_total"],
      aggs: {
        doubled_amount: { stats: { field: "doubled_amount" } },
        request_total: { stats: { field: "request_total" } },
      },
    });

    assert.equal(result.hits.total.value, 1);
    assert.deepEqual(result.hits.hits[0].fields, {
      amount: [21],
      doubled_amount: [42n],
      request_amount: [2.5],
      request_total: [5],
    });
    assert.equal(result.aggregations.doubled_amount.avg, 42);
    assert.equal(result.aggregations.request_total.avg, 5);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
