import assert from "node:assert/strict";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ShardDataStore } from "../dist/core/shard-storage.js";

test("Translog byte counts include pending writes and survive flush and recovery", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "elastic-translog-bytes-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const metadata = { name: "items", uuid: "items-uuid", settings: {}, mappings: {} };
  const path = join(root, Buffer.from(metadata.uuid).toString("hex"), "0", "translog.jsonl");
  const document = { id: "1", shardId: 0, source: { value: "café" }, version: 1, seqNo: 0,
    primaryTerm: 1, indexedAt: "2026-01-01T00:00:00.000Z" };
  const event = { type: "put-document", index: "items", document };
  const store = new ShardDataStore(root);
  assert.equal(await store.translogBytes(metadata, 0), 0);
  await store.withWriteBatch(async () => {
    await store.appendIfNew(metadata, 0, event);
    assert.equal(await store.translogBytes(metadata, 0), Buffer.byteLength(JSON.stringify(event)) + 1);
  });
  assert.equal(await store.translogBytes(metadata, 0), (await stat(path)).size);
  const recovered = new ShardDataStore(root);
  assert.equal(await recovered.translogBytes(metadata, 0), (await stat(path)).size);
  await recovered.flushShard(metadata, 0, 1, 1, [document]);
  assert.equal(await recovered.translogBytes(metadata, 0), 0);
  assert.equal((await stat(path)).size, 0);
});
