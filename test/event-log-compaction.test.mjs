import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { decodeEventLogCheckpoint } from "../dist/core/storage.js";
import { ClusterMembership } from "../dist/core/cluster.js";

test("event log checkpoints retain current shards and replay subsequent writes", async () => {
  const path = await mkdtemp(join(tmpdir(), "event-checkpoint-"));
  const log = join(path, "translog", "events.jsonl");
  const open = () => ElasticsearchEngine.open(path, "test", undefined, join(path, "config"));
  let engine;
  try {
    engine = await open();
    await engine.createIndex("items", { settings: { number_of_shards: 2, number_of_replicas: 0 } });
    await engine.createIndex("removed");
    for (let i = 0; i < 60; i++) {
      await engine.indexDocument("items", "a", { revision: i, content: "x".repeat(200) });
    }
    await engine.indexDocument("items", "b", { revision: 1 });
    await engine.deleteDocument("items", "b");
    await engine.deleteIndex("removed");
    const position = engine.committedEventLogPosition;
    const hash = engine.committedEventLogHash;
    const size = (await readFile(log)).length;
    assert.equal(await engine.compactEventLog(), true);
    assert.equal(engine.committedEventLogPosition, position);
    assert.equal(engine.committedEventLogHash, hash);
    assert.ok((await readFile(log)).length < size / 2);
    assert.equal(await engine.compactEventLog(), false);
    await engine.indexDocument("items", "c", { revision: 2 });
    await engine.close();
    engine = undefined;

    engine = await open();
    assert.equal(engine.getDocument("items", "a")._source.revision, 59);
    assert.throws(() => engine.getDocument("items", "b"), { statusCode: 404 });
    assert.equal(engine.getDocument("items", "c")._source.revision, 2);
    assert.equal(engine.count("items"), 2);
    assert.throws(() => engine.getIndex("removed"), { statusCode: 404 });
    await engine.indexDocument("items", "a", { revision: 60 });
    await engine.compactEventLog();
    await engine.close();
    engine = undefined;

    engine = await open();
    assert.equal(engine.getDocument("items", "a")._source.revision, 60);
    assert.equal(engine.count("items"), 2);
    await engine.close();
    engine = undefined;

    const contents = await readFile(log, "utf8");
    await writeFile(log, contents.replace('"revision":60', '"revision":61'));
    await assert.rejects(open(), /Invalid event log entry/);
  } finally {
    if (engine) await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("a lagging engine installs a checkpoint and continues from its hash", async () => {
  const paths = await Promise.all([0, 1].map(() => mkdtemp(join(tmpdir(), "event-checkpoint-replica-"))));
  const engines = [];
  try {
    for (const path of paths) engines.push(await ElasticsearchEngine.open(path, "test", undefined, join(path, "config")));
    const [leader, follower] = engines;
    const autoscalingPolicy = { roles: ["voting_only"], deciders: { fixed: { storage: "1gb" } } };
    await leader.putAutoscalingPolicy("checkpoint-capacity", autoscalingPolicy);
    await leader.createIndex("items", { settings: { number_of_shards: 1, number_of_replicas: 0 } });
    await leader.indexDocument("items", "a", { value: "x".repeat(700_000) });
    await leader.compactEventLog();
    const position = leader.eventLogCheckpointPosition;
    const chunks = [];
    let offset = 0;
    while (true) {
      const chunk = await leader.readEventLogCheckpointChunk(position, offset, 100_000);
      assert.ok(chunk);
      chunks.push(chunk.bytes);
      offset += chunk.bytes.length;
      if (offset === chunk.total) break;
    }
    const checkpoint = decodeEventLogCheckpoint(Buffer.concat(chunks));
    await follower.installEventLogCheckpoint(checkpoint);
    assert.equal(follower.committedEventLogHash, leader.committedEventLogHash);
    assert.equal(follower.getDocument("items", "a")._source.value.length, 700_000);
    assert.deepEqual(follower.getAutoscalingPolicy("checkpoint-capacity"), autoscalingPolicy);
    await leader.indexDocument("items", "a", { value: "updated" });
    await follower.prepareReplicatedEvent(leader.readEventLog(position));
    await follower.commitReplicatedEvents(position + 1);
    assert.equal(follower.getDocument("items", "a")._source.value, "updated");
    assert.equal(follower.committedEventLogHash, leader.committedEventLogHash);
    await follower.close();
    engines.pop();
    const reopened = await ElasticsearchEngine.open(paths[1], "test", undefined, join(paths[1], "config"));
    engines.push(reopened);
    assert.equal(reopened.getDocument("items", "a")._source.value, "updated");
  } finally {
    for (const engine of engines) await engine.close();
    for (const path of paths) await rm(path, { recursive: true, force: true });
  }
});

test("a joining cluster node downloads a compacted log", async () => {
  const paths = await Promise.all([0, 1].map(() => mkdtemp(join(tmpdir(), "event-checkpoint-cluster-"))));
  const engines = [];
  const nodes = [];
  try {
    for (const path of paths) engines.push(await ElasticsearchEngine.open(path, "checkpoint-test", undefined, join(path, "config")));
    const [leader, follower] = engines;
    await leader.createIndex("items", { settings: { number_of_shards: 1, number_of_replicas: 0 } });
    await leader.indexDocument("items", "a", { value: "x".repeat(700_000) });
    await leader.compactEventLog();
    for (const [index, engine] of engines.entries()) {
      const node = await ClusterMembership.open({
        dataPath: paths[index], clusterName: "checkpoint-test",
        transportHost: "127.0.0.1", transportPort: 0,
        ...(index ? { discoverySeedHosts: [nodes[0].localNode.transportAddress] } : {}),
      });
      nodes.push(node);
      node.setReplicationLog({
        position: () => engine.eventLogPosition,
        hash: () => engine.eventLogHash,
        committedPosition: () => engine.committedEventLogPosition,
        committedHash: () => engine.committedEventLogHash,
        read: (sequence) => engine.readEventLog(sequence),
        checkpointPosition: () => engine.eventLogCheckpointPosition,
        readCheckpointChunk: (position, offset, length) => engine.readEventLogCheckpointChunk(position, offset, length),
        installCheckpoint: (checkpoint) => engine.installEventLogCheckpoint(checkpoint),
        prepare: (entry) => engine.prepareReplicatedEvent(entry),
        appendProposed: (event, position, hash) => engine.appendProposedEvent(event, position, hash),
        commit: (position) => engine.commitReplicatedEvents(position),
        abort: (position) => engine.abortReplicatedEvents(position),
      });
      await node.start();
    }
    let replicatedDocument;
    for (let attempt = 0; attempt < 100; attempt++) {
      if (follower.committedEventLogPosition >= leader.committedEventLogPosition) {
        try {
          replicatedDocument = follower.getDocument("items", "a");
        } catch {}
        if (replicatedDocument?._source.value.length === 700_000) break;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.equal(follower.committedEventLogHash, leader.committedEventLogHash);
    assert.equal(replicatedDocument?._source.value.length, 700_000);
  } finally {
    for (const node of nodes.reverse()) await node.close();
    for (const engine of engines) await engine.close();
    for (const path of paths) await rm(path, { recursive: true, force: true });
  }
});
