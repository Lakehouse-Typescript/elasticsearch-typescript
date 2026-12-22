import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/index.js";

test("cached shard byte stats track indexed, replaced, and deleted documents", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-stats-"));
  const engine = await ElasticsearchEngine.open(dataPath, "shard-stats-test");
  try {
    await engine.createIndex("items");
    await engine.indexDocument("items", "a", { value: "small" });
    assert.deepEqual(engine.shardStats("items", 0), {
      documentCount: 1,
      storeBytes: Buffer.byteLength(JSON.stringify({ value: "small" })),
    });

    const replacement = { value: "a wider replacement", extra: 4 };
    await engine.indexDocument("items", "a", replacement);
    await engine.indexDocument("items", "b", { value: "second" });
    assert.deepEqual(engine.shardStats("items", 0), {
      documentCount: 2,
      storeBytes: Buffer.byteLength(JSON.stringify(replacement))
        + Buffer.byteLength(JSON.stringify({ value: "second" })),
    });

    await engine.deleteDocument("items", "a");
    assert.deepEqual(engine.shardStats("items", 0), {
      documentCount: 1,
      storeBytes: Buffer.byteLength(JSON.stringify({ value: "second" })),
    });
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
