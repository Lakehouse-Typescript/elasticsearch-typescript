import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  allocationAllowRebalanceDecision,
  allocationClusterRebalanceDecision,
  allocationEnableDecision,
  allocationRebalanceDecision,
  allocationShardLimitDecision,
  validateAllowRebalanceValue,
  validateAllocationEnableValue,
  validateIndexAllocationControlSettings,
  validateRebalanceEnableValue,
  validateTotalShardsPerNodeValue,
} from "../dist/core/allocation-controls.js";
import { planShardAllocations } from "../dist/core/allocation.js";
import { listenElasticsearchServer } from "../dist/index.js";

const index = {
  name: "controlled-index",
  uuid: "controlled-index-uuid",
  createdAt: "2026-01-01T00:00:00.000Z",
  state: "open",
  settings: {
    "index.number_of_shards": 2,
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
    transportAddress: `127.0.0.1:9300`,
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 4,
    logHash: "a".repeat(64),
    lastLogPosition: 4,
    lastLogHash: "a".repeat(64),
    roles: ["master", "data"],
  };
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("allocation enable modes select new primaries, primaries, and all shard copies", () => {
  assert.equal(allocationEnableDecision(index, true, "INDEX_CREATED", {
    "cluster.routing.allocation.enable": "new_primaries",
  }).decision, "YES");
  assert.equal(allocationEnableDecision(index, true, "NODE_LEFT", {
    "cluster.routing.allocation.enable": "new_primaries",
  }).decision, "NO");
  assert.equal(allocationEnableDecision(index, false, "REPLICA_ADDED", {
    "cluster.routing.allocation.enable": "primaries",
  }).decision, "NO");
  assert.equal(allocationEnableDecision({
    ...index,
    settings: { ...index.settings, "index.routing.allocation.enable": "ALL" },
  }, false, "REPLICA_ADDED", { "cluster.routing.allocation.enable": "none" }).decision, "YES");
});

test("rebalance modes apply cluster and index settings and wait for the configured shard activity", () => {
  assert.equal(allocationRebalanceDecision(index, true, {
    "cluster.routing.rebalance.enable": "replicas",
  }).decision, "NO");
  assert.equal(allocationRebalanceDecision({
    ...index,
    settings: { ...index.settings, "index.routing.rebalance.enable": "all" },
  }, true, { "cluster.routing.rebalance.enable": "none" }).decision, "YES");
  assert.equal(allocationRebalanceDecision(index, false, {
    "cluster.routing.rebalance.enable": "replicas",
  }).decision, "YES");
  assert.equal(allocationClusterRebalanceDecision([index], {
    "cluster.routing.rebalance.enable": "none",
  }).decision, "NO");
  assert.equal(allocationClusterRebalanceDecision([{
    ...index,
    settings: { ...index.settings, "index.routing.rebalance.enable": "replicas" },
  }], {
    "cluster.routing.rebalance.enable": "none",
  }).decision, "YES");

  assert.equal(allocationAllowRebalanceDecision({}, {
    allPrimaryShardsActive: true,
    allShardsActive: false,
  }).decision, "NO");
  assert.equal(allocationAllowRebalanceDecision({
    "cluster.routing.allocation.allow_rebalance": "indices_primaries_active",
  }, {
    allPrimaryShardsActive: true,
    allShardsActive: false,
  }).decision, "YES");
  assert.equal(allocationAllowRebalanceDecision({
    "cluster.routing.allocation.allow_rebalance": "always",
  }, {
    allPrimaryShardsActive: false,
    allShardsActive: false,
  }).decision, "YES");

  validateRebalanceEnableValue("REPLICAS", "cluster.routing.rebalance.enable");
  validateAllowRebalanceValue("ALWAYS", "cluster.routing.allocation.allow_rebalance");
  assert.throws(() => validateRebalanceEnableValue("replica", "cluster.routing.rebalance.enable"), /must be one of/);
  assert.throws(() => validateAllowRebalanceValue("primaries", "cluster.routing.allocation.allow_rebalance"), /must be one of/);
});

test("shard-per-node limits distinguish allocation from remaining on a node", () => {
  const node = dataNode("node-a");
  const assignments = [
    { index: "controlled-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: node.id },
  ];
  const settings = { "cluster.routing.allocation.total_shards_per_node": 1 };
  assert.equal(allocationShardLimitDecision(index, node, assignments, settings, "allocate").decision, "NO");
  assert.equal(allocationShardLimitDecision(index, node, assignments, settings, "remain").decision, "YES");
  assert.equal(allocationShardLimitDecision(index, node, [
    ...assignments,
    { index: "another-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: node.id },
  ], settings, "remain").decision, "NO");

  const indexLimit = { ...index, settings: { ...index.settings, "index.routing.allocation.total_shards_per_node": 1 } };
  assert.equal(allocationShardLimitDecision(indexLimit, node, assignments, {}, "allocate").decision, "NO");
});

test("allocation controls validate mode names and shard limit bounds", () => {
  validateAllocationEnableValue("NEW_PRIMARIES", "cluster.routing.allocation.enable");
  validateIndexAllocationControlSettings({
    "index.routing.allocation.enable": "primaries",
    "index.routing.allocation.total_shards_per_node": "4",
  });
  assert.equal(validateTotalShardsPerNodeValue("-1", "cluster.routing.allocation.total_shards_per_node"), -1);
  assert.throws(() => validateAllocationEnableValue("replicas", "index.routing.allocation.enable"), /must be one of/);
  assert.throws(() => validateTotalShardsPerNodeValue(1.5, "cluster.routing.allocation.total_shards_per_node"), /integer/);
  assert.throws(() => validateTotalShardsPerNodeValue(-2, "index.routing.allocation.total_shards_per_node"), /greater than or equal/);
});

test("allocation planner applies enable modes and global and index shard limits", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const noReplicaIndex = { ...index, settings: { ...index.settings, "index.number_of_replicas": 0 } };
  const limitedPlan = planShardAllocations([noReplicaIndex], nodes, [], {
    "cluster.routing.allocation.total_shards_per_node": 1,
  });
  const limitedCopies = [...limitedPlan.get(index.name).values()].flat();
  assert.equal(limitedCopies.filter((copy) => copy.state === "STARTED").length, 2);
  assert.equal(new Set(limitedCopies.filter((copy) => copy.state === "STARTED").map((copy) => copy.node.id)).size, 2);

  const primariesOnly = planShardAllocations([index], nodes, [], {
    "cluster.routing.allocation.enable": "primaries",
  }).get(index.name);
  assert.equal([...primariesOnly.values()].flat().filter((copy) => copy.primary && copy.state === "STARTED").length, 2);
  assert.equal([...primariesOnly.values()].flat().filter((copy) => !copy.primary && copy.state === "STARTED").length, 0);

  const newPrimaries = planShardAllocations([index], nodes, [], {
    "cluster.routing.allocation.enable": "new_primaries",
  }).get(index.name);
  assert.equal([...newPrimaries.values()].flat().filter((copy) => copy.primary && copy.state === "STARTED").length, 2);
  assert.equal([...newPrimaries.values()].flat().filter((copy) => !copy.primary && copy.state === "STARTED").length, 0);

  const disabled = planShardAllocations([noReplicaIndex], nodes, [], {
    "cluster.routing.allocation.enable": "none",
  }).get(index.name);
  assert.equal([...disabled.values()].flat().every((copy) => copy.state === "UNASSIGNED"), true);

  const constrainedIndex = {
    ...noReplicaIndex,
    settings: {
      ...noReplicaIndex.settings,
      "index.number_of_shards": 1,
      "index.routing.allocation.require.zone": "zone-b",
    },
  };
  const existingAssignment = {
    index: constrainedIndex.name,
    shard: 0,
    copy: 0,
    primary: true,
    state: "STARTED",
    nodeId: nodes[0].id,
  };
  const disabledRelocation = planShardAllocations([constrainedIndex], [
    { ...nodes[0], attributes: { zone: "zone-a" } },
    { ...nodes[1], attributes: { zone: "zone-b" } },
  ], [existingAssignment], { "cluster.routing.allocation.enable": "none" }).get(index.name).get(0);
  assert.equal(disabledRelocation[0].node.id, nodes[0].id);
});

test("allocation planner rebalances active copies and observes cluster and index modes", () => {
  const nodes = [dataNode("node-a"), dataNode("node-b")];
  const primaryOnlyIndex = {
    ...index,
    settings: { ...index.settings, "index.number_of_shards": 4, "index.number_of_replicas": 0 },
  };
  const assignments = Array.from({ length: 4 }, (_, shard) => ({
    index: index.name,
    shard,
    copy: 0,
    primary: true,
    state: "STARTED",
    nodeId: nodes[0].id,
  }));
  const balanced = planShardAllocations([primaryOnlyIndex], nodes, assignments).get(index.name);
  assert.deepEqual(nodes.map((node) => [...balanced.values()].flat()
    .filter((copy) => copy.node?.id === node.id).length), [2, 2]);

  const disabled = planShardAllocations([primaryOnlyIndex], nodes, assignments, {
    "cluster.routing.rebalance.enable": "none",
  }).get(index.name);
  assert.deepEqual(nodes.map((node) => [...disabled.values()].flat()
    .filter((copy) => copy.node?.id === node.id).length), [4, 0]);

  const replicaOnly = planShardAllocations([primaryOnlyIndex], nodes, assignments, {
    "cluster.routing.rebalance.enable": "replicas",
  }).get(index.name);
  assert.deepEqual(nodes.map((node) => [...replicaOnly.values()].flat()
    .filter((copy) => copy.node?.id === node.id).length), [4, 0]);

  const indexOverride = {
    ...primaryOnlyIndex,
    settings: { ...primaryOnlyIndex.settings, "index.routing.rebalance.enable": "all" },
  };
  const overrideBalanced = planShardAllocations([indexOverride], nodes, assignments, {
    "cluster.routing.rebalance.enable": "none",
  }).get(index.name);
  assert.deepEqual(nodes.map((node) => [...overrideBalanced.values()].flat()
    .filter((copy) => copy.node?.id === node.id).length), [2, 2]);

  const allocationDisabled = planShardAllocations([primaryOnlyIndex], nodes, assignments, {
    "cluster.routing.allocation.enable": "none",
  }).get(index.name);
  assert.deepEqual(nodes.map((node) => [...allocationDisabled.values()].flat()
    .filter((copy) => copy.node?.id === node.id).length), [4, 0]);
});

test("allocation control APIs update dynamic settings and explain limits", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-controls-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    clusterName: "allocation-controls-test",
    nodeName: "allocation-controls-node",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    nodeRoles: ["master", "data", "ingest"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const disabled = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.enable": "none",
      "cluster.routing.rebalance.enable": "none",
      "cluster.routing.allocation.allow_rebalance": "always",
    },
  });
  assert.equal(disabled.status, 200, JSON.stringify(disabled.body));

  const created = await request(baseUrl, "/allocation-disabled", "PUT", {
    settings: { number_of_replicas: 0 },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const explain = await request(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: "allocation-disabled",
    shard: 0,
    primary: true,
  });
  assert.equal(explain.body.can_allocate, "no");
  assert.ok(explain.body.node_allocation_decisions[0].deciders.some((decision) =>
    decision.decider === "enable" && decision.decision === "NO"));

  const manualAllocation = await request(baseUrl, "/_cluster/reroute?explain=true", "POST", {
    commands: [{ allocate_empty_primary: {
      index: "allocation-disabled",
      shard: 0,
      node: "allocation-controls-node",
      accept_data_loss: true,
    } }],
  });
  assert.equal(manualAllocation.status, 200, JSON.stringify(manualAllocation.body));
  assert.ok(manualAllocation.body.explanations[0].decisions.some((decision) =>
    decision.decider === "enable" && decision.decision === "YES"));

  const indexOverride = await request(baseUrl, "/allocation-override", "PUT", {
    settings: {
      number_of_replicas: 0,
      "index.routing.allocation.enable": "all",
      "index.routing.rebalance.enable": "all",
    },
  });
  assert.equal(indexOverride.status, 200, JSON.stringify(indexOverride.body));
  const replicaSettingUpdates = [
    [{ number_of_replicas: 1 }, "1"],
    [{ index: { number_of_replicas: 2 } }, "2"],
    [{ "index.number_of_replicas": 3 }, "3"],
    [{ settings: { index: { number_of_replicas: 4 } } }, "4"],
  ];
  for (const [settings, expected] of replicaSettingUpdates) {
    const updatedReplicas = await request(baseUrl, "/allocation-override/_settings?flat_settings=true", "PUT", settings);
    assert.equal(updatedReplicas.status, 200, JSON.stringify(updatedReplicas.body));
    assert.equal(updatedReplicas.body["allocation-override"].settings["index.number_of_replicas"], expected);
  }
  const resetReplicas = await request(baseUrl, "/allocation-override/_settings?flat_settings=true", "PUT", {
    number_of_replicas: null,
  });
  assert.equal(resetReplicas.status, 200, JSON.stringify(resetReplicas.body));
  assert.equal(resetReplicas.body["allocation-override"].settings["index.number_of_replicas"], "1");
  const preservedReplicas = await request(baseUrl,
    "/allocation-override/_settings?preserve_existing=true&flat_settings=true", "PUT", { number_of_replicas: 7 });
  assert.equal(preservedReplicas.status, 200, JSON.stringify(preservedReplicas.body));
  assert.equal(preservedReplicas.body["allocation-override"].settings["index.number_of_replicas"], "1");
  const overrideRouting = await request(baseUrl, "/_cluster/state/routing_table/allocation-override");
  assert.equal(overrideRouting.body.routing_table.indices["allocation-override"].shards["0"][0].state, "STARTED");
  const rebalanceExplain = await request(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: "allocation-override",
    shard: 0,
    primary: true,
  });
  assert.equal(rebalanceExplain.body.can_rebalance_cluster, "yes");

  const shardLimit = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.enable": "all",
      "cluster.routing.allocation.total_shards_per_node": 1,
    },
  });
  assert.equal(shardLimit.status, 200, JSON.stringify(shardLimit.body));
  const capped = await request(baseUrl, "/allocation-capped", "PUT", {
    settings: { number_of_shards: 2, number_of_replicas: 0 },
  });
  assert.equal(capped.status, 200, JSON.stringify(capped.body));
  const cappedExplanation = await request(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: "allocation-capped",
    shard: 1,
    primary: true,
  });
  assert.equal(cappedExplanation.body.can_allocate, "no");
  assert.ok(cappedExplanation.body.node_allocation_decisions[0].deciders.some((decision) =>
    decision.decider === "shards_limit" && decision.decision === "NO"));

  const invalidClusterSetting = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "cluster.routing.allocation.enable": "replicas" },
  });
  assert.equal(invalidClusterSetting.status, 400);
  const invalidIndexSetting = await request(baseUrl, "/allocation-override/_settings", "PUT", {
    "index.routing.allocation.total_shards_per_node": 1.5,
  });
  assert.equal(invalidIndexSetting.status, 400);

  const rebalanceSettings = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.rebalance.enable": "primaries",
      "cluster.routing.allocation.allow_rebalance": "always",
    },
  });
  assert.equal(rebalanceSettings.status, 200, JSON.stringify(rebalanceSettings.body));
  const balanceSettings = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.balance.shard": 0.7,
      "cluster.routing.allocation.balance.index": 0.3,
      "cluster.routing.allocation.balance.write_load": 0,
      "cluster.routing.allocation.balance.disk_usage": 0,
      "cluster.routing.allocation.balance.threshold": 2,
    },
  });
  assert.equal(balanceSettings.status, 200, JSON.stringify(balanceSettings.body));
  const rebalanceConcurrency = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.cluster_concurrent_rebalance": 1,
      "cluster.routing.allocation.cluster_concurrent_frozen_rebalance": -1,
    },
  });
  assert.equal(rebalanceConcurrency.status, 200, JSON.stringify(rebalanceConcurrency.body));
  const sameHost = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "cluster.routing.allocation.same_shard.host": true },
  });
  assert.equal(sameHost.status, 200, JSON.stringify(sameHost.body));
  const invalidSameHost = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: { "cluster.routing.allocation.same_shard.host": "enabled" },
  });
  assert.equal(invalidSameHost.status, 400);
  const recoveryConcurrency = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.node_concurrent_recoveries": 1,
      "cluster.routing.allocation.node_concurrent_incoming_recoveries": 1,
      "cluster.routing.allocation.node_concurrent_outgoing_recoveries": 1,
    },
    transient: { "cluster.routing.allocation.node_initial_primaries_recoveries": 0 },
  });
  assert.equal(recoveryConcurrency.status, 200, JSON.stringify(recoveryConcurrency.body));
  const invalidRecoveryConcurrency = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: { "cluster.routing.allocation.node_initial_primaries_recoveries": -1 },
  });
  assert.equal(invalidRecoveryConcurrency.status, 400);
  const invalidRebalanceConcurrency = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: { "cluster.routing.allocation.cluster_concurrent_rebalance": -2 },
  });
  assert.equal(invalidRebalanceConcurrency.status, 400);
  const zeroBalanceWeights = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: {
      "cluster.routing.allocation.balance.shard": 0,
      "cluster.routing.allocation.balance.index": 0,
      "cluster.routing.allocation.balance.write_load": 0,
      "cluster.routing.allocation.balance.disk_usage": 0,
    },
  });
  assert.equal(zeroBalanceWeights.status, 400);
  const lowBalanceThreshold = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: { "cluster.routing.allocation.balance.threshold": 0.5 },
  });
  assert.equal(lowBalanceThreshold.status, 400);
  const invalidRebalanceSetting = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "cluster.routing.rebalance.enable": "primary" },
  });
  assert.equal(invalidRebalanceSetting.status, 400);
  const indexRebalanceOverride = await request(baseUrl, "/allocation-override/_settings", "PUT", {
    "index.routing.rebalance.enable": "replicas",
  });
  assert.equal(indexRebalanceOverride.status, 200, JSON.stringify(indexRebalanceOverride.body));
});
