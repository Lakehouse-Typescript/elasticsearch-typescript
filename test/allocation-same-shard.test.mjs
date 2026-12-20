import assert from "node:assert/strict";
import test from "node:test";

import { allocationSameShardHostDecision } from "../dist/core/allocation-same-shard.js";
import { planShardAllocations } from "../dist/core/allocation.js";

function index(settings = {}) {
  return {
    name: "same-host-index",
    uuid: "same-host-index-uuid",
    createdAt: "2026-01-01T00:00:00.000Z",
    state: "open",
    settings: {
      "index.number_of_shards": 1,
      "index.number_of_replicas": 1,
      ...settings,
    },
    mappings: { dynamic: true, properties: {} },
    aliases: {},
  };
}

function dataNode(id, ip) {
  return {
    id,
    name: id,
    host: ip,
    ip,
    port: 9300,
    transportAddress: `${ip}:9300`,
    httpHost: ip,
    httpPort: 9200,
    httpAddress: `${ip}:9200`,
    logPosition: 4,
    logHash: "a".repeat(64),
    lastLogPosition: 4,
    lastLogHash: "a".repeat(64),
    roles: ["master", "data"],
  };
}

test("same-host allocation stays disabled by default and separates copies when enabled", () => {
  const metadata = index();
  const nodes = [
    dataNode("node-a", "10.0.0.1"),
    dataNode("node-b", "10.0.0.1"),
    dataNode("node-c", "10.0.0.2"),
  ];
  const defaultPlan = planShardAllocations([metadata], nodes);
  const protectedPlan = planShardAllocations([metadata], nodes, [], {
    "cluster.routing.allocation.same_shard.host": true,
  });
  const defaultCopies = defaultPlan.get(metadata.name).get(0);
  const protectedCopies = protectedPlan.get(metadata.name).get(0);

  assert.equal(defaultCopies.every((copy) => copy.state === "STARTED"), true);
  assert.equal(protectedCopies.every((copy) => copy.state === "STARTED"), true);
  assert.equal(new Set(protectedCopies.map((copy) => copy.node.ip)).size, 2);
  assert.equal(allocationSameShardHostDecision(metadata, nodes[1], [
    { state: "STARTED", node: nodes[0] },
  ], { "cluster.routing.allocation.same_shard.host": true }).decision, "NO");
});

test("same-host setting leaves replicas unassigned when every node shares one address", () => {
  const metadata = index();
  const nodes = [dataNode("node-a", "10.0.0.1"), dataNode("node-b", "10.0.0.1")];
  const plan = planShardAllocations([metadata], nodes, [], {
    "cluster.routing.allocation.same_shard.host": true,
  });

  assert.deepEqual(plan.get(metadata.name).get(0).map((copy) => copy.state), ["STARTED", "UNASSIGNED"]);
});

test("existing started copies remain in place after enabling same-host allocation", () => {
  const metadata = index();
  const nodes = [dataNode("node-a", "10.0.0.1"), dataNode("node-b", "10.0.0.1")];
  const plan = planShardAllocations([metadata], nodes, [
    { index: metadata.name, shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" },
    { index: metadata.name, shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: "node-b" },
  ], { "cluster.routing.allocation.same_shard.host": true });

  assert.deepEqual(plan.get(metadata.name).get(0).map((copy) => copy.node.id), ["node-a", "node-b"]);
});

test("auto-expand-to-all indices may place shard copies on a shared host", () => {
  const metadata = index({ "index.auto_expand_replicas": "0-all" });
  const nodes = [dataNode("node-a", "10.0.0.1"), dataNode("node-b", "10.0.0.1")];
  const plan = planShardAllocations([metadata], nodes, [], {
    "cluster.routing.allocation.same_shard.host": true,
  });

  assert.equal(plan.get(metadata.name).get(0).every((copy) => copy.state === "STARTED"), true);
});

test("bounded auto-expand replicas track available data nodes", () => {
  const metadata = index({ "index.auto_expand_replicas": "0-1" });
  const nodes = [
    dataNode("node-a", "10.0.0.1"),
    dataNode("node-b", "10.0.0.2"),
    dataNode("node-c", "10.0.0.3"),
  ];

  const oneNode = planShardAllocations([metadata], nodes.slice(0, 1)).get(metadata.name).get(0);
  const twoNodes = planShardAllocations([metadata], nodes.slice(0, 2)).get(metadata.name).get(0);
  const threeNodes = planShardAllocations([metadata], nodes).get(metadata.name).get(0);

  assert.deepEqual(oneNode.map((copy) => copy.primary), [true]);
  assert.deepEqual(twoNodes.map((copy) => copy.primary), [true, false]);
  assert.deepEqual(threeNodes.map((copy) => copy.primary), [true, false]);
  assert.equal(twoNodes.every((copy) => copy.state === "STARTED"), true);
  assert.equal(threeNodes.every((copy) => copy.state === "STARTED"), true);
});
