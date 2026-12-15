import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { EMPTY_EVENT_LOG_HASH, EventLog } from "../dist/core/storage.js";

test("event log proposals recover from an uncommitted replica tail", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-log-"));
  try {
    const staleLog = new EventLog(join(dataPath, "stale.jsonl"));
    const coordinatorLog = new EventLog(join(dataPath, "coordinator.jsonl"));
    const primaryLog = new EventLog(join(dataPath, "primary.jsonl"));
    await Promise.all([staleLog.load(), coordinatorLog.load(), primaryLog.load()]);

    const staleEvent = { type: "marker", value: "uncommitted" };
    await staleLog.append(staleEvent);

    const preparedEvent = { type: "marker", value: "prepared" };
    await coordinatorLog.append(preparedEvent);
    const staleEntry = staleLog.read(0);
    assert.ok(staleEntry);
    await primaryLog.appendReplicated(staleEntry);

    let proposalCount = 0;
    primaryLog.setProposer(async (event, position, hash) => {
      proposalCount += 1;
      assert.deepEqual(event, preparedEvent);
      assert.equal(position, 0);
      assert.equal(hash, EMPTY_EVENT_LOG_HASH);
      const entry = coordinatorLog.read(position);
      assert.ok(entry);
      await primaryLog.appendReplicated(entry);
      await primaryLog.commitThrough(position + 1);
      return position;
    });

    assert.equal(await primaryLog.append(preparedEvent), 0);
    assert.equal(proposalCount, 1);
    assert.equal(primaryLog.committedPosition, 1);
    assert.deepEqual(primaryLog.read(0)?.event, preparedEvent);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("event offsets survive replay and truncation with UTF-8 data", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-event-offsets-"));
  try {
    const path = join(dataPath, "events.jsonl");
    const source = new EventLog(path);
    await source.load();
    const first = { type: "marker", value: "café ☕" };
    await source.append(first);
    const replica = new EventLog(join(dataPath, "replica.jsonl"));
    await replica.load();
    await replica.appendReplicated(source.read(0));
    await replica.commitThrough(1);
    await source.append({ type: "marker", value: "later" });
    await replica.appendReplicated(source.read(1));

    const reopened = new EventLog(replica.path);
    const replayed = [];
    await reopened.load(async (event) => { replayed.push(event); });
    assert.deepEqual(replayed, [first]);
    assert.deepEqual(reopened.read(0), source.read(0));
    await reopened.truncateUncommittedFrom(1);
    assert.equal(reopened.read(1), undefined);
    assert.deepEqual(reopened.read(0)?.event, first);
    await reopened.append({ type: "marker", value: "after recovery" });
    assert.equal(reopened.read(1)?.event.value, "after recovery");
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});
