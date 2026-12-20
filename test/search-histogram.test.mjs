import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { decodeSearchAggregationResults, encodeSearchAggregationResults } from "../dist/core/search-aggregation-transport.js";
import { reduceAggregations } from "../dist/core/query.js";

test("histogram applies offsets, bounds, missing values, counts, ordering, formatting, and keyed output", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-histogram-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "histogram-test", undefined, join(dataPath, "config"));
    await engine.createIndex("metrics", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { level: { type: "double" }, amount: { type: "long" }, category: { type: "keyword" } } },
    });
    for (const [id, source] of [
      ["1", { level: -2.5, amount: 100, category: "outside" }],
      ["2", { level: -1.2, amount: 4, category: "blue" }],
      ["3", { level: 0.2, amount: 6, category: "blue" }],
      ["4", { level: 2.5, amount: 3, category: "red" }],
      ["5", { level: 5.8, amount: 8, category: "red" }],
      ["6", { amount: 5, category: "missing" }],
    ]) await engine.indexDocument("metrics", id, source);

    const aggregations = {
      by_level: {
        histogram: {
          field: "level",
          interval: 2,
          offset: 0.5,
          keyed: true,
          min_doc_count: 0,
          order: { total: "desc" },
          format: "0.00",
          missing: 3,
          extended_bounds: { min: -1.5, max: 4.5 },
          hard_bounds: { min: -2, max: 5 },
        },
        aggs: {
          total: { sum: { field: "amount" } },
          by_category: { terms: { field: "category", size: 4 } },
        },
      },
    };
    const result = engine.search("metrics", { size: 0, aggs: aggregations });
    const buckets = result.aggregations.by_level.buckets;
    assert.deepEqual(Object.keys(buckets), ["-1.50", "2.50", "4.50", "0.50"]);
    assert.deepEqual(Object.values(buckets).map(({ key, key_as_string, doc_count, total }) => [key, key_as_string, doc_count, total.value]), [
      [-1.5, "-1.50", 2, 10],
      [2.5, "2.50", 2, 8],
      [4.5, "4.50", 1, 8],
      [0.5, "0.50", 0, 0],
    ]);
    assert.deepEqual(buckets["0.50"].by_category.buckets, []);

    const shardResponse = encodeSearchAggregationResults(result.aggregations, aggregations);
    const decoded = decodeSearchAggregationResults(shardResponse, 0);
    assert.equal(decoded.bytesRead, shardResponse.length);
    assert.equal(decoded.aggregations?.by_level.buckets["0.50"].doc_count, 0);

    const minimumCount = engine.search("metrics", {
      size: 0,
      aggs: { by_level: { histogram: { field: "level", interval: 2, offset: 0.5, min_doc_count: 2, missing: 3 } } },
    });
    assert.deepEqual(minimumCount.aggregations.by_level.buckets.map(({ key, doc_count }) => [key, doc_count]), [[-1.5, 2], [2.5, 2]]);

    const empty = engine.search("metrics", {
      size: 0,
      query: { match_none: {} },
      aggs: { by_level: { histogram: { field: "level", interval: 2, extended_bounds: { min: 0, max: 4 } } } },
    });
    assert.deepEqual(empty.aggregations.by_level.buckets.map(({ key, doc_count }) => [key, doc_count]), [[0, 0], [2, 0], [4, 0]]);

    const reduced = reduceAggregations({
      by_level: {
        histogram: {
          field: "level",
          interval: 2,
          min_doc_count: 0,
          order: { _count: "desc" },
          extended_bounds: { min: 0, max: 6 },
        },
        aggs: { total: { sum: { field: "amount" } } },
      },
    }, [
      { by_level: { buckets: [{ key: 0, doc_count: 1, total: { value: 2 } }, { key: 4, doc_count: 1, total: { value: 5 } }] } },
      { by_level: { buckets: [{ key: 0, doc_count: 2, total: { value: 6 } }] } },
    ]);
    assert.deepEqual(reduced.by_level.buckets.map(({ key, doc_count, total }) => [key, doc_count, total.value]), [
      [0, 3, 8], [4, 1, 5], [2, 0, 0], [6, 0, 0],
    ]);

    assert.throws(() => engine.search("metrics", {
      size: 0,
      aggs: { invalid: { histogram: { field: "level", interval: 0 } } },
    }), /interval.*positive finite/u);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
