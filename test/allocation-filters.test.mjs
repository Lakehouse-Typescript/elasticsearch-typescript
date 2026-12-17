import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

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

test("node attributes and allocation filters control placement and explain decisions", async (t) => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-filter-a-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-filter-b-")),
  ]);
  const servers = [];
  const startNode = async (position, nodeName, zone, discoverySeedHosts = []) => {
    const configPath = join(dataPaths[position], "config");
    await mkdir(configPath, { recursive: true });
    await writeFile(join(configPath, "elasticsearch.yml"), `node:\n  attr:\n    zone: ${zone}\n`, "utf8");
    const server = await listenElasticsearchServer({
      dataPath: dataPaths[position],
      configPath,
      clusterName: "allocation-filter-test",
      nodeName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      discoverySeedHosts,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  t.after(async () => {
    await Promise.all(servers.filter((server) => server.listening).map(close));
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  });

  const firstUrl = await startNode(0, "allocation-a", "zone-a");
  const localNodes = await request(firstUrl, "/_nodes/_local");
  const firstNode = Object.values(localNodes.body.nodes)[0];
  assert.ok(firstNode?.transport_address);
  await startNode(1, "allocation-b", "zone-b", [firstNode.transport_address]);

  let clusterJoined = false;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const state = await request(firstUrl, "/_cluster/state");
    if (Object.keys(state.body.nodes ?? {}).length === 2 && state.body.master_node) {
      clusterJoined = true;
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.equal(clusterJoined, true, "two-node cluster should form before allocation checks");

  const nodes = await request(firstUrl, "/_nodes");
  const nodesByName = new Map(Object.values(nodes.body.nodes).map((node) => [node.name, node]));
  assert.deepEqual(nodesByName.get("allocation-a").attributes, { zone: "zone-a" });
  assert.deepEqual(nodesByName.get("allocation-b").attributes, { zone: "zone-b" });

  const defaultIndex = "allocation-tier-default";
  const defaultCreated = await request(firstUrl, `/${defaultIndex}`, "PUT", { settings: { number_of_replicas: 0 } });
  assert.equal(defaultCreated.status, 200, JSON.stringify(defaultCreated.body));
  const defaultSettings = await request(firstUrl, `/${defaultIndex}/_settings?flat_settings=true`);
  assert.equal(defaultSettings.body[defaultIndex].settings["index.routing.allocation.include._tier_preference"], "data_content");
  const replicaCountUpdated = await request(firstUrl, `/${defaultIndex}/_settings?flat_settings=true`, "PUT", {
    number_of_replicas: 1,
  });
  assert.equal(replicaCountUpdated.status, 200, JSON.stringify(replicaCountUpdated.body));
  assert.equal(replicaCountUpdated.body[defaultIndex].settings["index.number_of_replicas"], "1");
  let peerRecovery;
  const replicaRecoveryDeadline = Date.now() + 15_000;
  while (Date.now() < replicaRecoveryDeadline) {
    const recovery = await request(firstUrl, `/_recovery/${defaultIndex}`);
    peerRecovery = recovery.body.indices?.[defaultIndex]?.shards?.find((status) => status.type === "PEER");
    if (peerRecovery?.stage === "DONE") break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.equal(peerRecovery?.stage, "DONE", JSON.stringify(peerRecovery));
  let replicaCopies = [];
  const routingDeadline = Date.now() + 15_000;
  while (Date.now() < routingDeadline) {
    const replicasRouting = await request(firstUrl, `/_cluster/state/routing_table/${defaultIndex}`);
    replicaCopies = replicasRouting.body.routing_table?.indices?.[defaultIndex]?.shards?.["0"] ?? [];
    if (replicaCopies.length === 2 && replicaCopies.every((copy) => copy.state === "STARTED")) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.equal(replicaCopies.length, 2, JSON.stringify(replicaCopies));
  assert.ok(replicaCopies.every((copy) => copy.state === "STARTED"), JSON.stringify(replicaCopies));

  const index = "allocation-filter-events";
  const created = await request(firstUrl, `/${index}`, "PUT", {
    settings: {
      number_of_shards: 1,
      number_of_replicas: 1,
      "index.routing.allocation.require.zone": "zone-a",
    },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const filteredSettings = await request(firstUrl, `/${index}/_settings?flat_settings=true`);
  assert.equal(Object.hasOwn(filteredSettings.body[index].settings,
    "index.routing.allocation.include._tier_preference"), false);

  const getRouting = async () => request(firstUrl, `/_cluster/state/routing_table/${index}`);
  const initialRouting = await getRouting();
  const firstNodeId = Object.entries(nodes.body.nodes).find(([, node]) => node.name === "allocation-a")?.[0];
  assert.ok(firstNodeId);
  const primaryNode = initialRouting.body.routing_table.indices[index].shards["0"].find((copy) => copy.primary);
  assert.equal(primaryNode.node, firstNodeId, JSON.stringify(initialRouting.body));

  const replicaExplanation = await request(firstUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index,
    shard: 0,
    primary: false,
  });
  assert.equal(replicaExplanation.status, 200, JSON.stringify(replicaExplanation.body));
  assert.equal(replicaExplanation.body.can_allocate, "no");
  const zoneBDecision = replicaExplanation.body.node_allocation_decisions.find((decision) => decision.node_name === "allocation-b");
  assert.equal(zoneBDecision.node_attributes.zone, "zone-b");
  assert.ok(zoneBDecision.deciders.some((decision) => decision.decider === "filter" && decision.decision === "NO"));

  const forbiddenMove = await request(firstUrl, "/_cluster/reroute", "POST", {
    commands: [{ move: { index, shard: 0, from_node: "allocation-a", to_node: "allocation-b" } }],
  });
  assert.equal(forbiddenMove.status, 400, JSON.stringify(forbiddenMove.body));
  assert.match(forbiddenMove.body.error.reason, /does not satisfy allocation filter/);

  const restricted = await request(firstUrl, "/_cluster/settings", "PUT", {
    persistent: { "cluster.routing.allocation.include._name": "allocation-b" },
  });
  assert.equal(restricted.status, 200, JSON.stringify(restricted.body));
  const currentExplanation = await request(firstUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index,
    shard: 0,
    primary: true,
  });
  assert.equal(currentExplanation.body.can_remain_on_current_node, "no", JSON.stringify(currentExplanation.body));
  assert.ok(currentExplanation.body.can_remain_decisions.some((decision) =>
    decision.setting === "cluster.routing.allocation.include._name" && decision.decision === "NO"));

  const updated = await request(firstUrl, `/${index}/_settings`, "PUT", {
    "index.routing.allocation.require.zone": "zone-b",
  });
  assert.equal(updated.status, 200, JSON.stringify(updated.body));
  let movedToZoneB = false;
  const secondNodeId = Object.entries(nodes.body.nodes).find(([, node]) => node.name === "allocation-b")[0];
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const routing = await getRouting();
    const primary = routing.body.routing_table.indices[index].shards["0"].find((copy) => copy.primary);
    if (primary?.state === "STARTED" && primary.node === secondNodeId) {
      movedToZoneB = true;
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.equal(movedToZoneB, true, "the primary should relocate to the node satisfying updated filters");

  const awarenessSettings = await request(firstUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.awareness.attributes": "zone",
      "cluster.routing.allocation.awareness.force.zone.values": "zone-a,zone-b",
    },
  });
  assert.equal(awarenessSettings.status, 200, JSON.stringify(awarenessSettings.body));
  const awarenessExplanation = await request(firstUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index,
    shard: 0,
    primary: false,
  });
  assert.equal(awarenessExplanation.status, 200, JSON.stringify(awarenessExplanation.body));
  const awarenessZoneBDecision = awarenessExplanation.body.node_allocation_decisions.find((decision) => decision.node_name === "allocation-b");
  assert.ok(awarenessZoneBDecision.deciders.some((decision) => decision.decider === "awareness" && decision.decision === "NO"));
});
