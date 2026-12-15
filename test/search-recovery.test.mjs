import assert from "node:assert/strict";
import { appendFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { executeEsql } from "../dist/core/esql.js";
import { averageFieldLength, createInvertedIndex, indexDocument, removeDocument } from "../dist/core/inverted-index.js";

test("index field statistics follow updates and deletes", () => {
  const index = createInvertedIndex();
  indexDocument(index, "a", { title: "one two" });
  indexDocument(index, "b", { title: "three" });
  assert.equal(averageFieldLength(index, "title"), 1.5);
  indexDocument(index, "a", { title: "one two three four" });
  assert.equal(averageFieldLength(index, "title"), 2.5);
  removeDocument(index, "b");
  assert.equal(averageFieldLength(index, "title"), 4);
});

test("search, aggregation, scroll and recovery retain the latest documents", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "search-recovery-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { date: { type: "date" }, title: { type: "text" }, rank: { type: "integer" }, group: { type: "keyword" } } },
    });
    const date = new Date().toISOString();
    for (const [id, rank] of [["a", 2], ["b", 1], ["c", undefined], ["d", 3]]) {
      await engine.indexDocument("events", id, { date, title: "coffee", group: "drinks", ...(rank === undefined ? {} : { rank }) });
    }
    await engine.indexDocument("events", "a", { date, title: "coffee", group: "drinks", rank: 4 });
    await engine.deleteDocument("events", "d");
    assert.equal(engine.count("events", { range: { date: { gte: "now-1d" } } }), 3);
    assert.equal(engine.count("events", { match: { title: { query: "cofee", fuzziness: 1 } } }), 3);
    assert.equal(engine.count("events", { bool: { must: [{ match_all: {} }], must_not: [{ match: { title: "tea" } }] } }), 3);
    const expressions = await executeEsql(engine, 'ROW value = "coffee" | EVAL matches = value LIKE "co*", regex = value RLIKE "co.*", day = DATE_TRUNC(1 day, TO_DATETIME("2024-02-29T13:05:06Z"))');
    assert.deepEqual(expressions.values, [["coffee", true, true, "2024-02-29T00:00:00.000Z"]]);
    const result = engine.search("events", {
      size: 10, sort: [{ rank: { order: "desc" } }],
      aggs: { groups: { terms: { field: "group" } } },
    });
    assert.deepEqual(result.hits.hits.map((hit) => hit._id), ["a", "b", "c"]);
    assert.equal(result.aggregations.groups.buckets[0].doc_count, 3);
    const first = engine.search("events", { size: 2, scroll: "1m", sort: [{ rank: "asc" }] });
    const second = engine.scroll(first._scroll_id, "1m");
    assert.deepEqual([...first.hits.hits, ...second.hits.hits].map((hit) => hit._id), ["b", "a", "c"]);
    engine.clearScroll(first._scroll_id);
    const pit = engine.openPointInTime("events", "1m");
    await engine.indexDocument("events", "b", { date, title: "tea", group: "drinks", rank: 1 });
    assert.equal(engine.count("events", { term: { title: "coffee" } }), 2);
    assert.equal(engine.search(undefined, { pit: { id: pit.id }, query: { term: { title: "coffee" } } }).hits.total.value, 3);
    engine.closePointInTime(pit.id);
    await engine.close();
    engine = undefined;
    await appendFile(join(dataPath, "translog", "events.jsonl"), '{"incomplete":');
    engine = await ElasticsearchEngine.open(dataPath, "test", undefined, join(dataPath, "config"));
    assert.equal(engine.count("events"), 3);
    assert.equal(engine.getDocument("events", "a")._source.rank, 4);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
