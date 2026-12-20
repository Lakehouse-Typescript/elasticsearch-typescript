import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

async function withEngine(run) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-transform-rare-terms-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "transform-rare-terms-test", undefined, join(dataPath, "config"));
    await run(engine);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
}

test("rare_terms counts distinct document values, filters terms, and runs child aggregations", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("events", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          group: { type: "keyword" },
          tag: { type: "keyword" },
          score: { type: "double" },
        },
      },
    });
    await engine.indexDocument("events", "one", { group: "a", tag: "rare-a", score: 2 });
    await engine.indexDocument("events", "two", { group: "a", tag: "common", score: 3 });
    await engine.indexDocument("events", "three", { group: "a", tag: "rare-a", score: 4 });
    await engine.indexDocument("events", "four", { group: "a", tag: "common", score: 5 });
    await engine.indexDocument("events", "five", { group: "a", tag: ["rare-b", "rare-a"], score: 7 });
    await engine.indexDocument("events", "six", { group: "a", score: 11 });
    await engine.indexDocument("events", "seven", { group: "b", tag: "rare-c", score: 13 });

    const result = engine.search("events", {
      size: 0,
      aggs: {
        tags: {
          rare_terms: {
            field: "tag",
            max_doc_count: 3,
            include: "rare.*",
            exclude: ["rare-b"],
          },
          aggs: { total_score: { sum: { field: "score" } } },
        },
        including_missing: {
          rare_terms: { field: "tag", max_doc_count: 1, missing: "unknown" },
        },
      },
    });
    assert.deepEqual(result.aggregations.tags.buckets, [
      { key: "rare-c", doc_count: 1, total_score: { value: 13 } },
      { key: "rare-a", doc_count: 3, total_score: { value: 13 } },
    ]);
    assert.deepEqual(result.aggregations.including_missing.buckets, [
      { key: "rare-b", doc_count: 1 },
      { key: "rare-c", doc_count: 1 },
      { key: "unknown", doc_count: 1 },
    ]);

    assert.throws(() => engine.search("events", {
      size: 0,
      aggs: { invalid: { rare_terms: { field: "tag", max_doc_count: 0 } } },
    }), { statusCode: 400, message: /max_doc_count.*positive integer/u });
    assert.throws(() => engine.search("events", {
      size: 0,
      aggs: { invalid: { rare_terms: { field: "tag", precision: 0.000001 } } },
    }), { statusCode: 400, message: /precision.*0\.00001/u });

    const config = {
      source: { index: "events" },
      dest: { index: "rare-summary" },
      pivot: {
        group_by: { group: { terms: { field: "group" } } },
        aggregations: {
          rare_tags: { rare_terms: { field: "tag", max_doc_count: 1, missing: "unknown" } },
        },
      },
    };
    const preview = engine.previewDataTransform(config).preview;
    const byGroup = Object.fromEntries(preview.map((document) => [document.group, document]));
    assert.deepEqual(byGroup.a.rare_tags.buckets, [
      { key: "rare-b", doc_count: 1 },
      { key: "unknown", doc_count: 1 },
    ]);
    assert.deepEqual(byGroup.b.rare_tags.buckets, [{ key: "rare-c", doc_count: 1 }]);

    await engine.putDataTransform("rare-summary", config);
    await engine.startDataTransform("rare-summary");
    assert.equal(await engine.executeDataTransform("rare-summary", Date.now() + 5_000), true);
    const persisted = engine.search("rare-summary", { size: 10, sort: [{ group: "asc" }] });
    assert.deepEqual(persisted.hits.hits.map(({ _source }) => _source), preview);
  });
});
