import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

async function withEngine(run) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-transform-top-metrics-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "transform-top-metrics-test", undefined, join(dataPath, "config"));
    await run(engine);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
}

test("top_metrics returns ordered metric rows and persists flattened and top values in pivot transforms", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("events", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          group: { type: "keyword" },
          "@timestamp": { type: "date" },
          amount: { type: "double" },
          status: { type: "keyword" },
        },
      },
    });
    await engine.indexDocument("events", "a-early", {
      group: "a", "@timestamp": "2026-01-01T00:00:00Z", amount: 4, status: "started",
    });
    await engine.indexDocument("events", "a-mid", {
      group: "a", "@timestamp": "2026-01-01T01:00:00Z", amount: 7, status: "queued",
    });
    await engine.indexDocument("events", "a-late", {
      group: "a", "@timestamp": "2026-01-01T02:00:00Z", amount: 9, status: "finished",
    });
    await engine.indexDocument("events", "b-late", {
      group: "b", "@timestamp": "2026-01-01T03:00:00Z", amount: 11,
    });

    const search = engine.search("events", {
      size: 0,
      aggs: {
        latest: {
          top_metrics: {
            metrics: [{ field: "status", missing: "unknown" }, { field: "amount" }],
            sort: { "@timestamp": "desc" },
            size: 2,
          },
        },
        latest_by_group: {
          terms: { field: "group", size: 10, order: { "latest.amount": "desc" } },
          aggs: {
            latest: {
              top_metrics: { metrics: { field: "amount" }, sort: { "@timestamp": "desc" } },
            },
          },
        },
      },
    });
    assert.deepEqual(search.aggregations.latest.top, [
      {
        sort: ["2026-01-01T03:00:00.000Z"],
        metrics: { status: "unknown", amount: 11 },
      },
      {
        sort: ["2026-01-01T02:00:00.000Z"],
        metrics: { status: "finished", amount: 9 },
      },
    ]);
    assert.deepEqual(search.aggregations.latest_by_group.buckets.map(({ key }) => key), ["b", "a"]);

    const config = {
      source: { index: "events" },
      dest: { index: "event-summary" },
      pivot: {
        group_by: { group: { terms: { field: "group" } } },
        aggregations: {
          latest: {
            top_metrics: {
              metrics: [{ field: "status", missing: "unknown" }, { field: "amount" }],
              sort: { "@timestamp": "desc" },
              size: 2,
            },
          },
        },
      },
    };
    const preview = engine.previewDataTransform(config).preview;
    const byGroup = Object.fromEntries(preview.map((document) => [document.group, document]));
    assert.deepEqual(byGroup.a.latest, {
      status: "finished",
      amount: 9,
      top: [
        {
          sort: ["2026-01-01T02:00:00.000Z"],
          metrics: { status: "finished", amount: 9 },
        },
        {
          sort: ["2026-01-01T01:00:00.000Z"],
          metrics: { status: "queued", amount: 7 },
        },
      ],
    });
    assert.deepEqual(byGroup.b.latest, {
      status: "unknown",
      amount: 11,
      top: [
        {
          sort: ["2026-01-01T03:00:00.000Z"],
          metrics: { status: "unknown", amount: 11 },
        },
      ],
    });

    await engine.putDataTransform("latest-status", config);
    await engine.startDataTransform("latest-status");
    assert.equal(await engine.executeDataTransform("latest-status", Date.now() + 5_000), true);
    const persisted = engine.search("event-summary", { size: 10, sort: [{ group: "asc" }] });
    assert.equal(persisted.hits.total.value, 2);
    assert.deepEqual(persisted.hits.hits[0]._source, byGroup.a);
    assert.deepEqual(persisted.hits.hits[1]._source, byGroup.b);
  });
});

test("top_metrics validates the 9.6 single-field sort and bounded result size", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("events", {
      mappings: { properties: { amount: { type: "double" }, status: { type: "keyword" } } },
    });
    await engine.indexDocument("events", "one", { amount: 1, status: "started" });
    const run = (top_metrics) => engine.search("events", { size: 0, aggs: { latest: { top_metrics } } });
    assert.throws(() => run({ metrics: { field: "status" }, sort: { amount: "desc" }, size: 11 }), {
      statusCode: 400,
      message: /size.*between 1 and 10/u,
    });
    assert.throws(() => run({ metrics: { field: "status" }, sort: [{ amount: "asc" }, { amount: "desc" }] }), {
      statusCode: 400,
      message: /single field in \[sort\]/u,
    });
  });
});

test("top_metrics_max_size applies from index creation and dynamic settings updates", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("large-events", {
      settings: { top_metrics_max_size: 12 },
      mappings: { properties: { timestamp: { type: "long" }, amount: { type: "double" } } },
    });
    for (let timestamp = 1; timestamp <= 12; timestamp += 1) {
      await engine.indexDocument("large-events", `event-${timestamp}`, { timestamp, amount: timestamp * 2 });
    }
    const run = (size) => engine.search("large-events", {
      size: 0,
      aggs: { latest: { top_metrics: { metrics: { field: "amount" }, sort: { timestamp: "desc" }, size } } },
    });
    assert.equal(run(12).aggregations.latest.top.length, 12);
    assert.throws(() => run(13), { statusCode: 400, message: /between 1 and 12/u });

    await engine.putSettings("large-events", { top_metrics_max_size: 13 });
    await engine.indexDocument("large-events", "event-13", { timestamp: 13, amount: 26 });
    assert.equal(run(13).aggregations.latest.top.length, 13);
    await assert.rejects(engine.putSettings("large-events", { top_metrics_max_size: 0 }), {
      statusCode: 400,
      message: /top_metrics_max_size.*positive integer/u,
    });
    await assert.rejects(engine.createIndex("invalid-top-metrics", { settings: { top_metrics_max_size: 1.5 } }), {
      statusCode: 400,
      message: /top_metrics_max_size.*positive integer/u,
    });
  });
});
