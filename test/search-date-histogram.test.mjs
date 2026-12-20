import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

test("date_histogram applies calendar time zones, bounds, formatting, missing values, ordering, and keyed output", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-date-histogram-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "date-histogram-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { occurred_at: { type: "date" }, amount: { type: "long" } } },
    });
    for (const [id, source] of [
      ["1", { occurred_at: "2025-03-30T00:30:00Z", amount: 10 }],
      ["2", { occurred_at: "2025-03-30T01:30:00Z", amount: 20 }],
      ["3", { occurred_at: "2025-03-31T01:30:00Z", amount: 5 }],
      ["4", { amount: 7 }],
    ]) await engine.indexDocument("events", id, source);

    const result = engine.search("events", {
      size: 0,
      aggs: {
        daily: {
          date_histogram: {
            field: "occurred_at",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            format: "yyyy-MM-dd",
            extended_bounds: { min: "2025-03-29", max: "2025-04-01" },
            keyed: true,
          },
          aggs: { total: { sum: { field: "amount" } } },
        },
        with_missing: {
          date_histogram: {
            field: "occurred_at",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            format: "yyyy-MM-dd",
            missing: "2025-03-31T12:00:00Z",
            hard_bounds: { min: "2025-03-30", max: "2025-03-31" },
            order: { total: "desc" },
          },
          aggs: { total: { sum: { field: "amount" } } },
        },
        custom_format_bounds: {
          date_histogram: {
            field: "occurred_at",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            format: "dd/MM/yyyy",
            extended_bounds: { min: "29/03/2025", max: "01/04/2025" },
            hard_bounds: { min: "29/03/2025", max: "31/03/2025" },
            keyed: true,
          },
          aggs: { total: { sum: { field: "amount" } } },
        },
      },
    });

    assert.deepEqual(Object.keys(result.aggregations.daily.buckets), ["2025-03-29", "2025-03-30", "2025-03-31", "2025-04-01"]);
    assert.deepEqual(Object.values(result.aggregations.daily.buckets).map(({ doc_count, total }) => [doc_count, total.value]), [
      [0, 0], [2, 30], [1, 5], [0, 0],
    ]);
    assert.deepEqual(result.aggregations.with_missing.buckets.map(({ key_as_string, doc_count, total }) => [key_as_string, doc_count, total.value]), [
      ["2025-03-30", 2, 30], ["2025-03-31", 2, 12],
    ]);
    assert.deepEqual(Object.entries(result.aggregations.custom_format_bounds.buckets).map(([key, { doc_count, total }]) => [key, doc_count, total.value]), [
      ["29/03/2025", 0, 0], ["30/03/2025", 2, 30], ["31/03/2025", 1, 5], ["01/04/2025", 0, 0],
    ]);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
