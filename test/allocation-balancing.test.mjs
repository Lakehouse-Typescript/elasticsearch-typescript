import assert from "node:assert/strict";
import test from "node:test";

import { allocationBalanceWeights } from "../dist/core/allocation-balancing.js";
import {
  allocationRebalanceLimits,
  CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING,
  CLUSTER_CONCURRENT_REBALANCE_SETTING,
} from "../dist/core/allocation-concurrency.js";
import { planShardAllocations } from "../dist/core/allocation.js";

function index(name, numberOfShards) {
  return {
    name,
    uuid: `${name}-uuid`,
    createdAt: "2026-01-01T00:00:00.000Z",
    state: "open",
    settings: {
      "index.number_of_shards": numberOfShards,
      "index.number_of_replicas": 0,
    },
    mappings: { dynamic: true, properties: {} },
    aliases: {},
  };
}

function dataNode(id, roles = ["master", "data"]) {
  return {
    id,
    name: id,
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: "127.0.0.1:9300",
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 4,
    logHash: "a".repeat(64),
    lastLogPosition: 4,
    lastLogHash: "a".repeat(64),
    roles,
  };
}

function assignment(indexName, shard, nodeId) {
  return { index: indexName, shard, copy: 0, primary: true, state: "STARTED", nodeId };
}

function shardLoads(plan, nodes = []) {
  return [...plan.values()].flatMap((shards) => [...shards.values()].flat()).reduce((loads, copy) => {
    if (copy.node) loads.set(copy.node.id, (loads.get(copy.node.id) ?? 0) + 1);
    return loads;
  }, new Map(nodes.map((node) => [node.id, 0])));
}

test("balancing weights normalize Elasticsearch 9.6 defaults and accept nested settings", () => {
  const defaults = allocationBalanceWeights();
  assert.equal(defaults.shard, 0.45 / 11.00000000002);
  assert.equal(defaults.index, 0.55 / 11.00000000002);
  assert.equal(defaults.writeLoad, 10 / 11.00000000002);
  assert.equal(defaults.threshold, 1);

  const configured = allocationBalanceWeights({
    cluster: { routing: { allocation: { balance: { shard: 1, index: 2, write_load: 3, disk_usage: 4, threshold: 2 } } } },
  });
  assert.equal(configured.shard, 0.1);
  assert.equal(configured.diskUsage, 0.4);
  assert.equal(configured.threshold, 2);
});

test("balance threshold controls the minimum shard-count improvement", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const metadata = index("logs", 4);
  const assignments = Array.from({ length: 4 }, (_, shard) => assignment(metadata.name, shard, "node-a"));
  const defaultPlan = planShardAllocations([metadata], nodes, assignments);
  const thresholdPlan = planShardAllocations([metadata], nodes, assignments, {
    "cluster.routing.allocation.balance.threshold": 3,
  });

  assert.deepEqual([...shardLoads(defaultPlan, nodes).values()].sort(), [2, 2]);
  assert.deepEqual([...shardLoads(thresholdPlan, nodes).values()].sort(), [1, 3]);
});

test("concurrent rebalance settings cap standard moves and allow unlimited mode", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const metadata = index("recovery", 6);
  const assignments = Array.from({ length: 6 }, (_, shard) => assignment(metadata.name, shard, "node-a"));
  const defaultLimit = planShardAllocations([metadata], nodes, assignments);
  const disabledLimit = planShardAllocations([metadata], nodes, assignments, {
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: 0,
  });
  const unlimited = planShardAllocations([metadata], nodes, assignments, {
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: -1,
  });

  assert.deepEqual([...shardLoads(defaultLimit, nodes).values()].sort(), [2, 4]);
  assert.deepEqual([...shardLoads(disabledLimit, nodes).values()].sort(), [0, 6]);
  assert.deepEqual([...shardLoads(unlimited, nodes).values()].sort(), [3, 3]);
  assert.deepEqual(allocationRebalanceLimits(), { standard: 2, frozen: 2 });
  assert.deepEqual(allocationRebalanceLimits({
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: 3,
    [CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING]: 1,
  }), { standard: 3, frozen: 1 });
});

test("frozen relocation limit inherits the standard cap and supports its own value", () => {
  const nodes = [dataNode("frozen-a", ["data_frozen"]), dataNode("frozen-b", ["data_frozen"])];
  const metadata = {
    ...index("frozen", 4),
    settings: {
      ...index("frozen", 4).settings,
      "index.routing.allocation.include._tier_preference": "data_frozen",
    },
  };
  const assignments = Array.from({ length: 4 }, (_, shard) => assignment(metadata.name, shard, "frozen-a"));
  const inheritedZero = planShardAllocations([metadata], nodes, assignments, {
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: 0,
  });
  const explicitFrozenOne = planShardAllocations([metadata], nodes, assignments, {
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: 0,
    [CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING]: 1,
  });

  assert.deepEqual([...shardLoads(inheritedZero, nodes).values()].sort(), [0, 4]);
  assert.deepEqual([...shardLoads(explicitFrozenOne, nodes).values()].sort(), [1, 3]);
});

test("index balance weight spreads indices while keeping cluster shard counts even", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const indices = [index("alpha", 4), index("beta", 4)];
  const assignments = [
    ...Array.from({ length: 4 }, (_, shard) => assignment("alpha", shard, "node-a")),
    ...Array.from({ length: 4 }, (_, shard) => assignment("beta", shard, "node-b")),
  ];
  const plan = planShardAllocations(indices, nodes, assignments, {
    [CLUSTER_CONCURRENT_REBALANCE_SETTING]: -1,
  });

  assert.deepEqual([...shardLoads(plan, nodes).values()].sort(), [4, 4]);
  for (const shards of plan.values()) {
    assert.deepEqual([...shardLoads(new Map([["index", shards]]), nodes).values()].sort(), [2, 2]);
  }
});

test("disk-usage weight can move a large shard from a fuller node", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const metadata = index("sized", 4);
  const assignments = [assignment("sized", 0, "node-a"), assignment("sized", 1, "node-a"),
    assignment("sized", 2, "node-b"), assignment("sized", 3, "node-b")];
  const shardSizes = new Map([
    ["sized\u00000", 100_000_000_000],
    ["sized\u00001", 100_000_000_000],
    ["sized\u00002", 0],
    ["sized\u00003", 0],
  ]);
  const plan = planShardAllocations([metadata], nodes, assignments, {
    "cluster.routing.allocation.balance.shard": 0,
    "cluster.routing.allocation.balance.index": 0,
    "cluster.routing.allocation.balance.write_load": 0,
    "cluster.routing.allocation.balance.disk_usage": 1,
  }, nodes, true, shardSizes);

  assert.deepEqual([...shardLoads(plan, nodes).values()].sort(), [1, 3]);
  const diskLoads = new Map(nodes.map((node) => [node.id, 0]));
  for (const copies of plan.get("sized").values()) {
    for (const copy of copies) {
      if (copy.node) diskLoads.set(copy.node.id, diskLoads.get(copy.node.id) + shardSizes.get(`sized\u0000${copy.shard}`));
    }
  }
  assert.deepEqual([...diskLoads.values()], [100_000_000_000, 100_000_000_000]);
});

test("write-load weight uses per-index shard forecasts when supplied", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const hot = index("hot", 2);
  const cold = index("cold", 2);
  const assignments = [
    assignment("hot", 0, "node-a"), assignment("hot", 1, "node-a"),
    assignment("cold", 0, "node-b"), assignment("cold", 1, "node-b"),
  ];
  const plan = planShardAllocations([hot, cold], nodes, assignments, {
    "cluster.routing.allocation.balance.shard": 0,
    "cluster.routing.allocation.balance.index": 0,
    "cluster.routing.allocation.balance.write_load": 1,
    "cluster.routing.allocation.balance.disk_usage": 0,
  }, nodes, true, new Map(), true, new Map([["hot", 100], ["cold", 0]]));

  assert.deepEqual([...shardLoads(plan, nodes).values()].sort(), [1, 3]);
  const hotCopies = [...plan.get("hot").values()].flat();
  assert.deepEqual(hotCopies.map((copy) => copy.node.id).sort(), ["node-a", "node-b"]);
});

test("balancing factors allow zero individually and require a positive combined weight", () => {
  assert.equal(allocationBalanceWeights({
    "cluster.routing.allocation.balance.shard": 0,
    "cluster.routing.allocation.balance.index": 0,
    "cluster.routing.allocation.balance.write_load": 0,
    "cluster.routing.allocation.balance.disk_usage": 2,
  }).diskUsage, 1);
  assert.throws(() => allocationBalanceWeights({
    "cluster.routing.allocation.balance.shard": 0,
    "cluster.routing.allocation.balance.index": 0,
    "cluster.routing.allocation.balance.write_load": 0,
    "cluster.routing.allocation.balance.disk_usage": 0,
  }), /must sum to a value greater than/);
  assert.throws(() => allocationBalanceWeights({
    "cluster.routing.allocation.balance.threshold": 0.5,
  }), /greater than or equal to \[1\]/);
});
