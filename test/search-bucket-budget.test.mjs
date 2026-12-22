import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { aggregateDocuments, finalizeHistogramAggregations, reduceAggregations } from "../dist/core/query.js";

const tooManyBuckets = (error) => error.statusCode === 400 && error.type === "too_many_buckets_exception";
const dates = (min, max) => ({
  date_histogram: { field: "time", fixed_interval: "1s", extended_bounds: { min, max } },
});

test("limits date buckets across sibling and nested aggregations", () => {
  assert.throws(() => aggregateDocuments({ dates: dates(0, 4000) }, [], { maxBuckets: 3 }), tooManyBuckets);
  assert.throws(() => aggregateDocuments({ first: dates(0, 1000), second: dates(0, 1000) }, [],
    { maxBuckets: 3 }), tooManyBuckets);
  const result = aggregateDocuments({ dates: dates(0, 2000) }, [], { maxBuckets: 3 });
  assert.equal(result.dates.buckets.length, 3);

  const nested = {
    parents: { filters: { filters: [{ match_all: {} }, { match_all: {} }] }, aggs: { dates: dates(0, 1000) } },
  };
  assert.throws(() => aggregateDocuments(nested, [], { maxBuckets: 5 }), tooManyBuckets);
});

test("enforces the budget during shard reduction and finalization", () => {
  const definitions = { dates: dates(0, 4000) };
  const partials = [{ dates: { buckets: [{ key: 0, doc_count: 1 }] } }];
  assert.throws(() => reduceAggregations(definitions, partials, {}, undefined, false, 3), tooManyBuckets);
  const histogram = { values: { histogram: { field: "value", interval: 1, extended_bounds: { min: 0, max: 4 } } } };
  assert.throws(() => finalizeHistogramAggregations(histogram, { values: { buckets: [] } }, 3), tooManyBuckets);
});

test("uses the cluster setting and rejects invalid nesting", async () => {
  const path = await mkdtemp(join(tmpdir(), "search-bucket-budget-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(path, "bucket-budget", undefined, join(path, "config"));
    await engine.createIndex("events", { settings: { number_of_shards: 1, number_of_replicas: 0 } });
    await engine.updateClusterSettings({ persistent: { "search.max_buckets": 3 } });
    assert.throws(() => engine.search("events", { size: 0, aggs: { dates: dates(0, 4000) } }), tooManyBuckets);
    const result = engine.search("events", { size: 0, aggs: { dates: dates(0, 2000) } });
    assert.equal(result.aggregations.dates.buckets.length, 3);
    let definition = { sum: { field: "value" } };
    for (let i = 0; i < 65; i++) definition = { filter: { match_all: {} }, aggs: { child: definition } };
    assert.throws(() => engine.search("events", { size: 0, aggs: { root: definition } }), /nesting exceeds/);
  } finally {
    await engine?.close();
    await rm(path, { recursive: true, force: true });
  }
});
