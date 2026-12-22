import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/index.js";

test("Index statistics reuse shard byte counts after writes and deletes", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-index-stats-"));
  const engine = await ElasticsearchEngine.open(path, "index-stats-test");
  try {
    await engine.createIndex("items", { settings: { "index.number_of_shards": 2, "index.number_of_replicas": 0 } });
    await engine.indexDocument("items", "a", { value: "one" });
    await engine.indexDocument("items", "b", { value: "two" });
    const first = engine.indexStats("items")[0];
    assert.equal(first.documentCount, 2);
    assert.equal(first.storeBytes, Buffer.byteLength('{"value":"one"}') + Buffer.byteLength('{"value":"two"}'));
    const stringify = JSON.stringify;
    let calls = 0;
    JSON.stringify = (...args) => { calls += 1; return stringify(...args); };
    try {
      assert.equal(engine.indexStats("items")[0].storeBytes, first.storeBytes);
      assert.equal(calls, 0);
    } finally {
      JSON.stringify = stringify;
    }
    await engine.indexDocument("items", "a", { value: "replacement" });
    await engine.deleteDocument("items", "b");
    const updated = engine.indexStats("items")[0];
    assert.equal(updated.documentCount, 1);
    assert.equal(updated.storeBytes, Buffer.byteLength('{"value":"replacement"}'));
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});
