import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/index.js";
import { ShardWriteBatchFlushError } from "../dist/core/shard-storage.js";

test("bulk shard writes preserve request order when another write arrives", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-batch-"));
  let engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-test");
  try {
    const metadata = await engine.createIndex("items");
    let releaseBatch;
    let signalFirstWrite;
    const holdBatch = new Promise((resolve) => { releaseBatch = resolve; });
    const firstWrite = new Promise((resolve) => { signalFirstWrite = resolve; });
    const bulkWrite = engine.withShardWriteBatch(async () => {
      await engine.indexDocument("items", "batch-1", { value: 1 });
      signalFirstWrite();
      await holdBatch;
      await engine.indexDocument("items", "batch-2", { value: 3 });
    });

    await firstWrite;
    const interleavedWrite = engine.indexDocument("items", "interleaved", { value: 2 });
    await new Promise((resolve) => setImmediate(resolve));
    releaseBatch();
    await Promise.all([bulkWrite, interleavedWrite]);

    const shardDirectory = join(dataPath, "shards", Buffer.from(metadata.uuid).toString("hex"), "0");
    for (const filename of ["translog.jsonl", "history.jsonl"]) {
      const events = (await readFile(join(shardDirectory, filename), "utf8"))
        .trim().split("\n").map((line) => JSON.parse(line)).filter((event) => event.type);
      assert.deepEqual(events.map((event) => event.seqNo ?? event.document?.seqNo), [0, 1, 2]);
    }

    await engine.close();
    engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-test");
    assert.equal(engine.getDocument("items", "batch-1")._source.value, 1);
    assert.equal(engine.getDocument("items", "interleaved")._source.value, 2);
    assert.equal(engine.getDocument("items", "batch-2")._source.value, 3);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("write-batch cache values are reused only within the matching batch version", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-batch-cache-"));
  const engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-cache-test");
  try {
    let created = 0;
    const create = () => ({ created: ++created });
    const outsideBatch = engine.getOrCreateShardWriteBatchValue("allocation-plan", 1, create);
    assert.notStrictEqual(engine.getOrCreateShardWriteBatchValue("allocation-plan", 1, create), outsideBatch);

    let firstBatchValue;
    await engine.withShardWriteBatch(async () => {
      firstBatchValue = engine.getOrCreateShardWriteBatchValue("allocation-plan", 1, create);
      assert.strictEqual(engine.getOrCreateShardWriteBatchValue("allocation-plan", 1, create), firstBatchValue);
      assert.notStrictEqual(engine.getOrCreateShardWriteBatchValue("allocation-plan", 2, create), firstBatchValue);
    });

    assert.notStrictEqual(engine.getOrCreateShardWriteBatchValue("allocation-plan", 1, create), firstBatchValue);
    assert.equal(created, 5);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("regular index writes keep their source isolated from the caller", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-source-isolation-"));
  const engine = await ElasticsearchEngine.open(dataPath, "shard-write-source-isolation-test");
  try {
    await engine.createIndex("items");
    const source = { value: "before" };
    await engine.indexDocument("items", "one", source);
    source.value = "after";
    assert.equal(engine.getDocument("items", "one")._source.value, "before");
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("bulk shard-log flush failures are surfaced with their cause", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-batch-error-"));
  const engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-error-test");
  try {
    const metadata = await engine.createIndex("items");
    await engine.indexDocument("items", "initial", { value: 0 });
    const historyPath = join(dataPath, "shards", Buffer.from(metadata.uuid).toString("hex"), "0", "history.jsonl");
    await rm(historyPath, { force: true });
    await mkdir(historyPath, { recursive: true });
    await assert.rejects(
      engine.withShardWriteBatch(() => engine.indexDocument("items", "batched", { value: 1 })),
      (error) => error instanceof ShardWriteBatchFlushError && error.cause?.code === "EISDIR",
    );
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("work started in a shard batch can write after the batch closes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-batch-late-"));
  const engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-late-test");
  try {
    await engine.createIndex("items");
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let late;
    await engine.withShardWriteBatch(async () => {
      await engine.indexDocument("items", "first", { value: 1 });
      late = gate.then(() => engine.withShardWriteBatch(() => engine.indexDocument("items", "second", { value: 2 })));
    });
    release();
    await late;
    assert.equal(engine.getDocument("items", "second")._source.value, 2);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("a failed event log commit leaves shard files unchanged after restart", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "shard-write-batch-commit-"));
  let engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-commit-test");
  try {
    const metadata = await engine.createIndex("items");
    await engine.indexDocument("items", "existing", { value: 1 });
    const shardPath = join(dataPath, "shards", Buffer.from(metadata.uuid).toString("hex"), "0", "translog.jsonl");
    const before = await readFile(shardPath, "utf8");
    const eventPath = join(dataPath, "translog", "events.jsonl");
    await rename(eventPath, eventPath + ".saved");
    await mkdir(eventPath);
    await assert.rejects(
      engine.withShardWriteBatch(() => engine.indexDocument("items", "failed", { value: 2 })),
      (error) => error instanceof ShardWriteBatchFlushError && error.cause?.code === "EISDIR",
    );
    await assert.rejects(engine.flush("items"), { code: "EISDIR" });
    await assert.rejects(engine.forceMerge("items"), { code: "EISDIR" });
    assert.equal(await readFile(shardPath, "utf8"), before);
    await rm(eventPath, { recursive: true });
    await rename(eventPath + ".saved", eventPath);
    await engine.close();
    engine = await ElasticsearchEngine.open(dataPath, "shard-write-batch-commit-test");
    assert.equal(engine.getDocument("items", "existing")._source.value, 1);
    assert.throws(() => engine.getDocument("items", "failed"), { statusCode: 404 });
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
