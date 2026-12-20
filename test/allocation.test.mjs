import assert from "node:assert/strict";
import test from "node:test";

import { assignmentsFromPlan, planShardAllocations } from "../dist/core/allocation.js";
import { allocationAwarenessDecisions } from "../dist/core/allocation-awareness.js";
import { allocationFilterDecisions } from "../dist/core/allocation-filters.js";
import { allocationTierDecisions } from "../dist/core/allocation-tiers.js";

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

function dataNode(id, attributes = {}, roles = ["master", "data"]) {
  return {
    id,
    name: id,
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: `127.0.0.1:9300`,
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 4,
    logHash: "a".repeat(64),
    lastLogPosition: 4,
    lastLogHash: "a".repeat(64),
    roles,
    attributes,
  };
}

function copiesFor(nodes, assignments) {
  return planShardAllocations([index], nodes, assignments).get("events").get(0);
}

test("node loss promotes a started replica and immediately replaces its copy when delay is disabled", () => {
  const replica = dataNode("node-b");
  const spare = dataNode("node-c");
  const noDelayIndex = {
    ...index,
    settings: { ...index.settings, "index.unassigned.node_left.delayed_timeout": "0ms" },
  };
  const copies = planShardAllocations([noDelayIndex], [replica, spare], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a", allocationId: "lost-primary-copy" },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: replica.id, allocationId: "replica-copy" },
  ]).get("events").get(0);

  assert.deepEqual(copies.map(({ copy, primary, state, node, allocationId }) => ({
    copy,
    primary,
    state,
    node: node?.id,
    allocationId,
  })), [
    { copy: 0, primary: true, state: "STARTED", node: "node-b", allocationId: "replica-copy" },
    { copy: 1, primary: false, state: "STARTED", node: "node-c", allocationId: "events-uuid:0:node-c" },
  ]);
});

test("node loss delays the replacement replica after promoting a started replica", () => {
  const replica = dataNode("node-b");
  const spare = dataNode("node-c");
  const copies = copiesFor([replica, spare], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a", allocationId: "lost-primary-copy" },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: replica.id, allocationId: "replica-copy" },
  ]);

  assert.equal(copies[0].state, "STARTED");
  assert.equal(copies[0].node?.id, replica.id);
  assert.equal(copies[0].allocationId, "replica-copy");
  assert.equal(copies[1].state, "UNASSIGNED");
  assert.equal(copies[1].unassignedReason, "NODE_LEFT");
  assert.equal(copies[1].unassignedFromNodeId, "node-a");
  assert.equal(typeof copies[1].unassignedAt, "number");
});

test("node loss can promote a replica when the primary is already marked unassigned", () => {
  const replica = dataNode("node-b");
  const spare = dataNode("node-c");
  const copies = copiesFor([replica, spare], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "UNASSIGNED", unassignedReason: "NODE_LEFT" },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: replica.id, allocationId: "replica-copy" },
  ]);

  assert.equal(copies[0].node?.id, replica.id);
  assert.equal(copies[0].allocationId, "replica-copy");
  assert.equal(copies[1].state, "UNASSIGNED");
  assert.equal(copies[1].unassignedReason, "NODE_LEFT");
  assert.equal(copies[1].unassignedFromNodeId, undefined);
});

test("a replica on a departed node is not selected for promotion", () => {
  const available = dataNode("node-c");
  const copies = copiesFor([available], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: "node-b" },
  ]);

  assert.equal(copies[0].node?.id, available.id);
  assert.equal(copies[0].primary, true);
  assert.equal(copies[1].state, "UNASSIGNED");
});

test("an explicit primary reroute cancellation remains unassigned", () => {
  const replica = dataNode("node-b");
  const spare = dataNode("node-c");
  const copies = copiesFor([replica, spare], [
    { index: "events", shard: 0, copy: 0, primary: true, state: "UNASSIGNED", unassignedReason: "REROUTE_CANCELLED" },
    { index: "events", shard: 0, copy: 1, primary: false, state: "STARTED", nodeId: replica.id, allocationId: "replica-copy" },
  ]);

  assert.equal(copies[0].state, "UNASSIGNED");
  assert.equal(copies[0].unassignedReason, "REROUTE_CANCELLED");
  assert.equal(copies[1].node?.id, replica.id);
});

test("index and cluster allocation filters combine across attributes", () => {
  const filteredIndex = {
    ...index,
    settings: {
      ...index.settings,
      "index.routing.allocation.require.zone": "zone-a",
      "index.routing.allocation.include._name": "node-a,node-c",
      "index.routing.allocation.exclude.rack": "rack-2",
    },
  };
  const nodes = [
    dataNode("node-a", { zone: "zone-a", rack: "rack-1" }),
    dataNode("node-b", { zone: "zone-a", rack: "rack-1" }),
    dataNode("node-c", { zone: "zone-a", rack: "rack-2" }),
  ];
  const clusterSettings = {
    "cluster.routing.allocation.include.rack": "rack-1",
    "cluster.routing.allocation.exclude._name": "node-b",
  };
  const copies = planShardAllocations([filteredIndex], nodes, [], clusterSettings).get("events").get(0);

  assert.deepEqual(copies.map(({ node, state }) => ({ node: node?.id, state })), [
    { node: "node-a", state: "STARTED" },
    { node: undefined, state: "UNASSIGNED" },
  ]);
  assert.ok(allocationFilterDecisions(filteredIndex, nodes[1], clusterSettings)
    .some((decision) => decision.setting === "cluster.routing.allocation.exclude._name" && decision.decision === "NO"));
});

test("tier preference uses the first tier with active data nodes and moves when preference changes", () => {
  const hot = dataNode("node-hot", {}, ["data_hot"]);
  const warm = dataNode("node-warm", {}, ["data_warm"]);
  const tieredIndex = {
    ...index,
    settings: {
      ...index.settings,
      "index.number_of_replicas": 0,
      "index.routing.allocation.include._tier_preference": "data_cold,data_warm,data_hot",
    },
  };

  const warmPlan = planShardAllocations([tieredIndex], [hot, warm]).get("events").get(0);
  assert.equal(warmPlan[0].node.id, warm.id);
  assert.equal(allocationTierDecisions(tieredIndex, hot, [hot, warm])[0].decision, "NO");
  assert.equal(allocationTierDecisions(tieredIndex, warm, [hot, warm])[0].decision, "YES");

  const hotPreferredIndex = {
    ...tieredIndex,
    settings: {
      ...tieredIndex.settings,
      "index.routing.allocation.include._tier_preference": "data_hot,data_warm",
    },
  };
  const hotPlan = planShardAllocations([hotPreferredIndex], [hot, warm]).get("events").get(0);
  assert.equal(hotPlan[0].node.id, hot.id);
});

test("generic data nodes satisfy every data tier preference", () => {
  const generic = dataNode("node-generic", {}, ["data"]);
  const tieredIndex = {
    ...index,
    settings: {
      ...index.settings,
      "index.routing.allocation.include._tier_preference": "data_cold,data_hot",
    },
  };

  assert.equal(allocationTierDecisions(tieredIndex, generic, [generic])[0].decision, "YES");
});

test("allocation filters support wildcards and built-in node attributes", () => {
  const filteredIndex = {
    ...index,
    settings: { ...index.settings, "index.routing.allocation.require._name": "search-*" },
  };
  const matching = dataNode("search-east", { rack: "rack-a" });
  const nonMatching = dataNode("batch-east", { rack: "rack-a" });

  assert.equal(allocationFilterDecisions(filteredIndex, matching)[0].decision, "YES");
  assert.equal(allocationFilterDecisions(filteredIndex, nonMatching)[0].decision, "NO");
});

test("no matching node leaves a new primary unassigned", () => {
  const filteredIndex = {
    ...index,
    settings: { ...index.settings, "index.routing.allocation.require.zone": "zone-b" },
  };
  const copies = planShardAllocations([filteredIndex], [dataNode("node-a", { zone: "zone-a" })])
    .get("events").get(0);

  assert.equal(copies[0].state, "UNASSIGNED");
  assert.equal(copies[0].unassignedReason, "INDEX_CREATED");
});

test("allocation awareness spreads copies across active attribute values", () => {
  const nodes = [
    dataNode("node-a", { zone: "zone-a" }),
    dataNode("node-b", { zone: "zone-b" }),
  ];
  const plan = planShardAllocations([index], nodes, [], {
    "cluster.routing.allocation.awareness.attributes": "zone",
  });
  const copies = plan.get("events").get(0);

  assert.equal(copies.every((copy) => copy.state === "STARTED"), true);
  assert.deepEqual(new Set(copies.map((copy) => copy.node.attributes.zone)), new Set(["zone-a", "zone-b"]));
});

test("forced awareness keeps copies unassigned until a forced value is available", () => {
  const sameZoneNodes = [
    dataNode("node-a", { zone: "zone-a" }),
    dataNode("node-b", { zone: "zone-a" }),
  ];
  const settings = {
    "cluster.routing.allocation.awareness.attributes": "zone",
    "cluster.routing.allocation.awareness.force.zone.values": "zone-a,zone-b",
  };
  const initialPlan = planShardAllocations([index], sameZoneNodes, [], settings);
  const initialCopies = initialPlan.get("events").get(0);

  assert.equal(initialCopies[0].state, "STARTED");
  assert.equal(initialCopies[1].state, "UNASSIGNED");
  assert.equal(allocationAwarenessDecisions(index, sameZoneNodes[1], [initialCopies[0]], sameZoneNodes, settings)[0].decision, "NO");

  const relocationDecision = allocationAwarenessDecisions(index, dataNode("node-c", { zone: "zone-a" }), [
    { state: "STARTED", node: sameZoneNodes[0] },
    { state: "STARTED", node: sameZoneNodes[1] },
  ], [...sameZoneNodes, dataNode("node-d", { zone: "zone-b" })], settings, sameZoneNodes[0]);
  assert.equal(relocationDecision[0].decision, "NO");

  const recoveredPlan = planShardAllocations([index], [...sameZoneNodes, dataNode("node-c", { zone: "zone-b" })],
    assignmentsFromPlan(initialPlan), settings);
  const recoveredCopies = recoveredPlan.get("events").get(0);
  assert.equal(recoveredCopies.every((copy) => copy.state === "STARTED"), true);
  assert.ok(recoveredCopies.some((copy) => copy.node.attributes.zone === "zone-b"));
});

test("awareness counts attribute values on all active data nodes", () => {
  const eligibleNodes = [
    dataNode("node-a", { zone: "zone-a" }),
    dataNode("node-b", { zone: "zone-a" }),
  ];
  const awarenessNodes = [...eligibleNodes, dataNode("node-c", { zone: "zone-b" })];
  const copies = planShardAllocations([index], eligibleNodes, [], {
    "cluster.routing.allocation.awareness.attributes": "zone",
  }, awarenessNodes).get("events").get(0);

  assert.equal(copies[0].state, "STARTED");
  assert.equal(copies[1].state, "UNASSIGNED");
});

test("awareness rejects nodes missing a configured attribute", () => {
  const node = dataNode("node-a");
  const decision = allocationAwarenessDecisions(index, node, [], [node], {
    "cluster.routing.allocation.awareness.attributes": "zone",
  });

  assert.equal(decision[0].decision, "NO");
  assert.match(decision[0].explanation, /does not contain the awareness attribute/);
});
