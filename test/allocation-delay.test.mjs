import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { planShardAllocations } from "../dist/core/allocation.js";
import {
  DEFAULT_NODE_LEFT_DELAY_MILLISECONDS,
  delayedAllocationState,
  nodeLeftAllocationDelay,
  parseNodeLeftAllocationDelay,
} from "../dist/core/allocation-delay.js";
import { validateIndexAllocationControlSettings } from "../dist/core/allocation-controls.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

const index = {
  name: "events",
  uuid: "events-uuid",
  createdAt: "2026-01-01T00:00:00.000Z",
  state: "open",
  settings: {
    "index.number_of_shards": 1,
    "index.number_of_replicas": 1,
  },
  mappings: { dynamic: true, properties: {} },
  aliases: {},
};

function dataNode(id) {
  return {
    id,
    name: id,
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: `${id}:9300`,
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: `${id}:9200`,
    logPosition: 4,
    logHash: "a".repeat(64),
    lastLogPosition: 4,
    lastLogHash: "a".repeat(64),
    roles: ["master", "data"],
  };
}

function planAt(metadata, nodes, assignments, now) {
  return planShardAllocations(
    [metadata],
    nodes,
    assignments,
    {},
    nodes,
    false,
    new Map(),
    true,
    new Map(),
    now,
  ).get(metadata.name).get(0);
}

test("node-left allocation delay parses settings and defaults to one minute", () => {
  assert.equal(nodeLeftAllocationDelay(index), DEFAULT_NODE_LEFT_DELAY_MILLISECONDS);
  assert.equal(parseNodeLeftAllocationDelay("30s"), 30_000);
  assert.equal(parseNodeLeftAllocationDelay("2m"), 120_000);
  assert.equal(parseNodeLeftAllocationDelay("-1"), 0);
  assert.equal(parseNodeLeftAllocationDelay(-1), 0);
  assert.equal(nodeLeftAllocationDelay({
    ...index,
    settings: { index: { unassigned: { node_left: { delayed_timeout: "15s" } } } },
  }), 15_000);
  validateIndexAllocationControlSettings({ "index.unassigned.node_left.delayed_timeout": "0ms" });
  assert.throws(() => parseNodeLeftAllocationDelay("soon"), /failed to parse duration/);
  assert.throws(() => validateIndexAllocationControlSettings({
    "index.unassigned.node_left.delayed_timeout": "-2s",
  }), /failed to parse duration/);
});

test("only node-left replica copies remain delayed until their timeout expires", () => {
  const nodeA = dataNode("node-a");
  const nodeB = dataNode("node-b");
  const nodeC = dataNode("node-c");
  const metadata = {
    ...index,
    settings: { ...index.settings, "index.unassigned.node_left.delayed_timeout": "30s" },
  };
  const unassignedAt = 100_000;
  const assignments = [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: nodeA.id },
    {
      index: "events",
      shard: 0,
      copy: 1,
      primary: false,
      state: "UNASSIGNED",
      unassignedReason: "NODE_LEFT",
      unassignedAt,
      unassignedFromNodeId: nodeB.id,
    },
  ];

  const replicaOnDepartedNode = planAt(metadata, [nodeA, nodeC], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: nodeA.id },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: nodeB.id },
  ], unassignedAt);
  assert.equal(replicaOnDepartedNode[1].state, "UNASSIGNED");
  assert.equal(replicaOnDepartedNode[1].unassignedReason, "NODE_LEFT");
  assert.equal(replicaOnDepartedNode[1].unassignedAt, unassignedAt);
  assert.equal(replicaOnDepartedNode[1].unassignedFromNodeId, nodeB.id);

  const waiting = planAt(metadata, [nodeA, nodeC], assignments, unassignedAt + 20_000);
  assert.equal(waiting[1].state, "UNASSIGNED");
  assert.equal(waiting[1].unassignedAt, unassignedAt);
  assert.equal(waiting[1].unassignedFromNodeId, nodeB.id);

  const expired = planAt(metadata, [nodeA, nodeC], assignments, unassignedAt + 30_000);
  assert.equal(expired[1].state, "STARTED");
  assert.equal(expired[1].node.id, nodeC.id);

  const returned = planAt(metadata, [nodeA, nodeB], assignments, unassignedAt + 5_000);
  assert.equal(returned[1].state, "STARTED");
  assert.equal(returned[1].node.id, nodeB.id);
});

test("primaries are allocated immediately after node loss", () => {
  const metadata = {
    ...index,
    settings: {
      ...index.settings,
      "index.number_of_replicas": 0,
      "index.unassigned.node_left.delayed_timeout": "1m",
    },
  };
  const copies = planAt(metadata, [dataNode("node-b")], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" },
  ], 100_000);

  assert.equal(copies[0].state, "STARTED");
  assert.equal(copies[0].node.id, "node-b");
});

test("cluster health counts only replicas whose node-left delay is active", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-delay-"));
  const engine = await ElasticsearchEngine.open(dataPath, "allocation-delay-test", undefined, join(dataPath, "config"));
  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.createIndex("events", { settings: { number_of_shards: 1, number_of_replicas: 1 } });
  const now = Date.now();
  const assignments = (unassignedAt) => [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" },
    {
      index: "events",
      shard: 0,
      copy: 1,
      primary: false,
      state: "UNASSIGNED",
      unassignedReason: "NODE_LEFT",
      unassignedAt,
      unassignedFromNodeId: "node-b",
    },
  ];

  await engine.updateShardAllocationAssignments(assignments(now - 1_000));
  assert.equal(engine.health(undefined, 2).delayed_unassigned_shards, 1);

  await engine.updateShardAllocationAssignments(assignments(now - DEFAULT_NODE_LEFT_DELAY_MILLISECONDS - 1));
  assert.equal(engine.health(undefined, 2).delayed_unassigned_shards, 0);
});

test("delayed allocation state reports remaining delay only for node-left replicas", () => {
  const unassignedAt = 10_000;
  const expected = { delayed: true, configuredDelay: 60_000, remainingDelay: 15_000 };
  assert.deepEqual(delayedAllocationState(index, {
    primary: false,
    unassignedReason: "NODE_LEFT",
    unassignedAt,
  }, 55_000), expected);
  assert.equal(delayedAllocationState(index, {
    primary: true,
    unassignedReason: "NODE_LEFT",
    unassignedAt,
  }, 55_000).delayed, false);
  assert.equal(delayedAllocationState(index, {
    primary: false,
    unassignedReason: "REPLICA_ADDED",
    unassignedAt,
  }, 55_000).delayed, false);
});
