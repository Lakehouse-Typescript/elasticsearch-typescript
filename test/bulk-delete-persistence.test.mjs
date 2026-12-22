import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/core/engine.js";

test("delete by query persists every matching document across recovery", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-bulk-delete-"));
  let engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items", {
      settings: { "index.number_of_shards": 2, "index.number_of_replicas": 0 },
      mappings: { properties: { group: { type: "keyword" }, value: { type: "long" } } },
    });
    await engine.withShardWriteBatch(async () => {
      for (let i = 0; i < 1200; i += 1) {
        await engine.indexDocument("items", String(i), { group: i % 2 ? "keep" : "remove", value: i });
      }
    });
    const result = await engine.deleteByQuery("items", { term: { group: "remove" } });
    assert.equal(result.deleted, 600);
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    const count = (group) => engine.search("items", {
      query: { term: { group } }, size: 0, track_total_hits: true,
    }).hits.total.value;
    assert.equal(count("remove"), 0);
    assert.equal(count("keep"), 600);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});
