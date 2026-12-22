import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { EventLog } from "../dist/core/storage.js";

test("local event log batches commit a complete hash chain and recover it", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-batch-"));
  try {
    const path = join(dataPath, "events.jsonl");
    const log = new EventLog(path);
    await log.load();

    const positions = await log.withAppendBatch(async (flush) => {
      const first = await log.append({ type: "marker", value: "one" });
      const second = await log.append({ type: "marker", value: "two" });
      assert.equal(log.position, 0);
      assert.equal(log.committedPosition, 0);
      await flush();
      assert.equal(log.position, 2);
      assert.equal(log.committedPosition, 2);
      return [first, second];
    });

    assert.deepEqual(positions, [0, 1]);
    const reopened = new EventLog(path);
    const replayed = [];
    await reopened.load(async (event) => { replayed.push(event); });
    assert.deepEqual(replayed, [
      { type: "marker", value: "one" },
      { type: "marker", value: "two" },
    ]);
    assert.equal(reopened.committedPosition, 2);
    assert.equal(reopened.hash, log.hash);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("local event log batches flush successful appends when an operation fails", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-batch-error-"));
  try {
    const log = new EventLog(join(dataPath, "events.jsonl"));
    await log.load();
    await assert.rejects(log.withAppendBatch(async () => {
      await log.append({ type: "marker", value: "written" });
      throw new Error("later item failed");
    }), /later item failed/);
    assert.equal(log.committedPosition, 1);
    assert.equal(log.read(0)?.event.value, "written");
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("a failed event log batch is retried before the next append", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-batch-retry-"));
  try {
    const path = join(dataPath, "events.jsonl");
    const log = new EventLog(path);
    await log.load();
    await rm(path, { force: true });
    await mkdir(path);

    await assert.rejects(log.withAppendBatch(async () => {
      await log.append({ type: "marker", value: "first" });
    }), (error) => error.cause?.code === "EISDIR");

    await rm(path, { recursive: true, force: true });
    assert.equal(await log.append({ type: "marker", value: "second" }), 1);
    assert.equal(log.committedPosition, 2);
    assert.deepEqual([log.read(0)?.event.value, log.read(1)?.event.value], ["first", "second"]);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("work started in a batch can append after the batch closes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-late-"));
  try {
    const log = new EventLog(join(dataPath, "events.jsonl"));
    await log.load();
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let late;
    await log.withAppendBatch(async () => {
      await log.append({ type: "marker", value: "first" });
      late = gate.then(() => log.withAppendBatch(() => log.append({ type: "marker", value: "second" })));
    });
    release();
    assert.equal(await late, 1);
    assert.equal(log.committedPosition, 2);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("a local leader publishes each batched entry before committing once", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-published-"));
  try {
    const log = new EventLog(join(dataPath, "events.jsonl"));
    await log.load();
    const published = [], commits = [];
    log.setProposer(async () => { throw new Error("unexpected remote proposal"); });
    log.setPublisher(async (entry) => { published.push(entry); });
    log.setCommitPublisher(async (position) => { commits.push(position); });
    log.setLocalBatchAllowed(() => true);
    await log.withAppendBatch(async () => {
      await log.append({ type: "marker", value: "one" });
      await log.append({ type: "marker", value: "two" });
      assert.equal(published.length, 0);
    });
    assert.deepEqual(published.map((entry) => entry.sequence), [0, 1]);
    assert.equal(published[1].previousHash, published[0].hash);
    assert.deepEqual(commits, [2]);
    const reopened = new EventLog(log.path);
    await reopened.load();
    assert.equal(reopened.committedPosition, 2);
    assert.equal(reopened.hash, log.hash);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("a leadership change aborts an unpublished batch", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-leadership-"));
  try {
    const log = new EventLog(join(dataPath, "events.jsonl"));
    await log.load();
    let leader = true;
    const aborted = [];
    log.setLocalBatchAllowed(() => leader);
    log.setPublisher(async () => { leader = false; });
    log.setAbortPublisher(async (position) => { aborted.push(position); });
    await assert.rejects(log.withAppendBatch(async () => {
      await log.append({ type: "marker", value: "one" });
      await log.append({ type: "marker", value: "two" });
    }), /local event batching is no longer available/);
    assert.equal(log.committedPosition, 0);
    assert.equal(log.position, 0);
    assert.deepEqual(aborted, [0]);
    const reopened = new EventLog(log.path);
    await reopened.load();
    assert.equal(reopened.committedPosition, 0);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});
