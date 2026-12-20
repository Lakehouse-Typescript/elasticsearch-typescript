import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function requestJson(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(5_000),
  });
  return { status: response.status, body: await response.json() };
}

function startNode(dataPath, nodeName, seed, importUrl, nodes) {
  const source = `import { listenElasticsearchServer } from ${JSON.stringify(importUrl)};
const server = await listenElasticsearchServer({
  dataPath: process.env.FAILOVER_DATA_PATH,
  clusterName: "shard-failover-test",
  nodeName: process.env.FAILOVER_NODE_NAME,
  host: "127.0.0.1",
  port: 0,
  transportHost: "127.0.0.1",
  transportPort: 0,
  discoverySeedHosts: process.env.FAILOVER_SEED ? [process.env.FAILOVER_SEED] : [],
  securityEnabled: false,
  httpTls: false,
  transportTls: false,
});
const address = server.address();
const response = await fetch("http://127.0.0.1:" + address.port + "/_nodes/_local");
const local = await response.json();
const [id, node] = Object.entries(local.nodes)[0];
process.stdout.write(JSON.stringify({ id, name: node.name, transport: node.transport_address, http: "http://127.0.0.1:" + address.port }) + "\\n");
process.stdin.resume();
`;
  const child = spawn(process.execPath, ["--input-type=module", "-e", source], {
    env: {
      ...process.env,
      FAILOVER_DATA_PATH: dataPath,
      FAILOVER_NODE_NAME: nodeName,
      FAILOVER_SEED: seed ?? "",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const node = { child, stderr: "" };
  nodes.push(node);
  return new Promise((resolve, reject) => {
    let output = "";
    const startupTimer = setTimeout(() => reject(new Error(`node [${nodeName}] did not start, stderr [${node.stderr}]`)), 20_000);
    child.stdout.on("data", (chunk) => {
      output += chunk.toString("utf8");
      const lines = output.split("\n");
      output = lines.pop() ?? "";
      for (const line of lines) {
        try {
          const details = JSON.parse(line);
          if (!details.id || !details.transport || !details.http) continue;
          clearTimeout(startupTimer);
          Object.assign(node, details);
          resolve(node);
        } catch {
          // Startup diagnostics can precede the node details.
        }
      }
    });
    child.stderr.on("data", (chunk) => { node.stderr += chunk.toString("utf8"); });
    child.on("error", (error) => {
      clearTimeout(startupTimer);
      reject(error);
    });
    child.on("exit", (code, signal) => {
      clearTimeout(startupTimer);
      if (!node.id) reject(new Error(`node [${nodeName}] exited before startup with [${code ?? signal}], stderr [${node.stderr}]`));
    });
  });
}

test("a lost primary promotes its started replica and accepts writes", async () => {
  const root = fileURLToPath(new URL("../", import.meta.url));
  const importUrl = pathToFileURL(join(root, "dist/index.js")).href;
  const dataPaths = await Promise.all([0, 1, 2].map((position) =>
    mkdtemp(join(tmpdir(), `elasticsearch-ts-shard-failover-${position}-`))));
  const nodes = [];
  try {
    const first = await startNode(dataPaths[0], "failover-0", undefined, importUrl, nodes);
    await startNode(dataPaths[1], "failover-1", first.transport, importUrl, nodes);
    await startNode(dataPaths[2], "failover-2", first.transport, importUrl, nodes);

    let joined = false;
    const joinDeadline = Date.now() + 20_000;
    while (Date.now() < joinDeadline) {
      try {
        const state = (await requestJson(first.http, "/_cluster/state")).body;
        if (Object.keys(state.nodes ?? {}).length === 3
          && state.metadata?.cluster_coordination?.last_committed_config?.length === 3) {
          joined = true;
          break;
        }
      } catch {
        // Cluster formation can briefly return a not-ready response.
      }
      await delay(100);
    }
    assert.equal(joined, true, "three-node voting configuration should form");

    const incomingRecoveryBlocked = await requestJson(first.http, "/_cluster/settings", "PUT", {
      persistent: {
        "cluster.routing.allocation.node_initial_primaries_recoveries": 0,
        "cluster.routing.allocation.node_concurrent_incoming_recoveries": 0,
      },
    });
    assert.equal(incomingRecoveryBlocked.status, 200, JSON.stringify(incomingRecoveryBlocked.body));

    const created = await requestJson(first.http, "/replica_failover", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 1 },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const readCopies = async () => {
      const response = await requestJson(first.http, "/_cluster/state/routing_table/replica_failover");
      return response.body.routing_table?.indices?.replica_failover?.shards?.["0"] ?? [];
    };
    const waitForCopies = async (predicate) => {
      const deadline = Date.now() + 10_000;
      let currentCopies = [];
      while (Date.now() < deadline) {
        currentCopies = await readCopies();
        if (predicate(currentCopies)) return currentCopies;
        await delay(100);
      }
      return currentCopies;
    };
    const readRecoveries = async () => {
      const response = await requestJson(first.http, "/_recovery/replica_failover");
      return response.body.indices?.replica_failover?.shards ?? [];
    };
    const readPeerRecoveries = async () => (await readRecoveries()).filter((recovery) => recovery.type === "PEER");
    await delay(1_200);
    assert.equal((await readRecoveries()).length, 0);

    const primaryRecoveryEnabled = await requestJson(first.http, "/_cluster/settings", "PUT", {
      persistent: { "cluster.routing.allocation.node_initial_primaries_recoveries": 4 },
    });
    assert.equal(primaryRecoveryEnabled.status, 200, JSON.stringify(primaryRecoveryEnabled.body));
    const primaryRecoveryDeadline = Date.now() + 10_000;
    let recoveries = [];
    while (Date.now() < primaryRecoveryDeadline) {
      recoveries = await readRecoveries();
      if (recoveries.some((recovery) => recovery.type === "LOCAL_SHARDS" && recovery.stage === "DONE")) break;
      await delay(100);
    }
    assert.ok(recoveries.some((recovery) => recovery.type === "LOCAL_SHARDS" && recovery.stage === "DONE"), JSON.stringify(recoveries));
    assert.equal(recoveries.filter((recovery) => recovery.type === "PEER").length, 0);

    const incomingRecoveryEnabled = await requestJson(first.http, "/_cluster/settings", "PUT", {
      persistent: {
        "cluster.routing.allocation.node_concurrent_incoming_recoveries": 1,
        "cluster.routing.allocation.node_concurrent_outgoing_recoveries": 0,
      },
    });
    assert.equal(incomingRecoveryEnabled.status, 200, JSON.stringify(incomingRecoveryEnabled.body));
    await delay(1_200);
    assert.equal((await readPeerRecoveries()).length, 0);

    const outgoingRecoveryEnabled = await requestJson(first.http, "/_cluster/settings", "PUT", {
      persistent: { "cluster.routing.allocation.node_concurrent_outgoing_recoveries": 1 },
    });
    assert.equal(outgoingRecoveryEnabled.status, 200, JSON.stringify(outgoingRecoveryEnabled.body));
    const peerRecoveryDeadline = Date.now() + 10_000;
    let peerRecoveries = [];
    while (Date.now() < peerRecoveryDeadline) {
      peerRecoveries = await readPeerRecoveries();
      if (peerRecoveries.some((recovery) => recovery.stage === "DONE")) break;
      await delay(100);
    }
    assert.ok(peerRecoveries.some((recovery) => recovery.stage === "DONE"), JSON.stringify(peerRecoveries));
    let copies = await waitForCopies((currentCopies) => currentCopies.length === 2
      && currentCopies.every((copy) => copy.state === "STARTED"));
    assert.equal(copies.length, 2);
    assert.ok(copies.every((copy) => copy.state === "STARTED"));

    let indexed;
    const writeDeadline = Date.now() + 10_000;
    while (Date.now() < writeDeadline) {
      indexed = await requestJson(first.http, "/replica_failover/_doc/stable?refresh=true", "PUT", { value: "preserved" });
      if (indexed.status === 201) break;
      await delay(100);
    }
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    assert.deepEqual(indexed.body._shards, { total: 2, successful: 2, failed: 0 });

    const originalPrimaryId = copies.find((copy) => copy.primary).node;
    const originalReplicaId = copies.find((copy) => !copy.primary).node;
    const failedPrimary = nodes.find((node) => node.id === originalPrimaryId);
    assert.ok(failedPrimary);
    failedPrimary.child.kill("SIGKILL");

    let promotedCopies = [];
    let promoted = false;
    const promotionDeadline = Date.now() + 45_000;
    while (Date.now() < promotionDeadline) {
      const observer = nodes.find((node) => node !== failedPrimary);
      try {
        const response = await requestJson(observer.http, "/_cluster/state/routing_table/replica_failover");
        promotedCopies = response.body.routing_table?.indices?.replica_failover?.shards?.["0"] ?? [];
        if (promotedCopies.some((copy) => copy.primary && copy.state === "STARTED" && copy.node === originalReplicaId)) {
          promoted = true;
          break;
        }
      } catch {
        // Election and node failure detection proceed asynchronously.
      }
      await delay(250);
    }
    assert.equal(promoted, true, `a started replica should become primary, current copies ${JSON.stringify(promotedCopies)}`);

    const observer = nodes.find((node) => node !== failedPrimary);
    const read = await requestJson(observer.http, "/replica_failover/_doc/stable");
    assert.equal(read.status, 200, JSON.stringify(read.body));
    assert.equal(read.body._source.value, "preserved");

    let afterFailover;
    const postFailoverWriteDeadline = Date.now() + 10_000;
    while (Date.now() < postFailoverWriteDeadline) {
      afterFailover = await requestJson(observer.http, "/replica_failover/_doc/after?refresh=true", "PUT", { value: "after-failover" });
      if (afterFailover.status === 201) break;
      await delay(100);
    }
    assert.equal(afterFailover.status, 201, JSON.stringify(afterFailover.body));
    assert.equal(afterFailover.body._primary_term, indexed.body._primary_term + 1);
    assert.deepEqual(afterFailover.body._shards, { total: 1, successful: 1, failed: 0 });
    const health = await requestJson(observer.http, "/_cluster/health/replica_failover");
    assert.equal(health.body.delayed_unassigned_shards, 1, JSON.stringify(health.body));
  } finally {
    for (const node of nodes) {
      if (node.child.exitCode === null && node.child.signalCode === null) node.child.kill("SIGKILL");
    }
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});

test("a lost replica waits for its node and reports the active allocation delay", async () => {
  const root = fileURLToPath(new URL("../", import.meta.url));
  const importUrl = pathToFileURL(join(root, "dist/index.js")).href;
  const dataPaths = await Promise.all([0, 1, 2].map((position) =>
    mkdtemp(join(tmpdir(), `elasticsearch-ts-delayed-replica-${position}-`))));
  const nodes = [];
  try {
    const first = await startNode(dataPaths[0], "delayed-replica-0", undefined, importUrl, nodes);
    await startNode(dataPaths[1], "delayed-replica-1", first.transport, importUrl, nodes);
    await startNode(dataPaths[2], "delayed-replica-2", first.transport, importUrl, nodes);

    let joined = false;
    const joinDeadline = Date.now() + 20_000;
    while (Date.now() < joinDeadline) {
      try {
        const state = (await requestJson(first.http, "/_cluster/state")).body;
        if (Object.keys(state.nodes ?? {}).length === 3
          && state.metadata?.cluster_coordination?.last_committed_config?.length === 3) {
          joined = true;
          break;
        }
      } catch {
        // Cluster formation can briefly return a not-ready response.
      }
      await delay(100);
    }
    assert.equal(joined, true, "three-node voting configuration should form");

    const index = "delayed_replica";
    const created = await requestJson(first.http, `/${index}`, "PUT", {
      settings: {
        number_of_shards: 1,
        number_of_replicas: 1,
        "index.unassigned.node_left.delayed_timeout": "2m",
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const savedSettings = await requestJson(first.http, `/${index}/_settings?flat_settings=true`);
    assert.equal(savedSettings.body[index].settings["index.unassigned.node_left.delayed_timeout"], "2m");

    const readCopies = async (baseUrl) => {
      const response = await requestJson(baseUrl, `/_cluster/state/routing_table/${index}`);
      return response.body.routing_table?.indices?.[index]?.shards?.["0"] ?? [];
    };
    const allocationDeadline = Date.now() + 15_000;
    let copies = [];
    while (Date.now() < allocationDeadline) {
      copies = await readCopies(first.http);
      if (copies.length === 2 && copies.every((copy) => copy.state === "STARTED")) break;
      await delay(100);
    }
    assert.equal(copies.length, 2, JSON.stringify(copies));
    assert.ok(copies.every((copy) => copy.state === "STARTED"), JSON.stringify(copies));

    const recoveryDeadline = Date.now() + 15_000;
    let peerRecoveryDone = false;
    while (Date.now() < recoveryDeadline) {
      const recoveries = await requestJson(first.http, `/_recovery/${index}`);
      peerRecoveryDone = Object.values(recoveries.body.indices?.[index]?.shards ?? {})
        .flat()
        .some((recovery) => recovery.type === "PEER" && recovery.stage === "DONE");
      if (peerRecoveryDone) break;
      await delay(100);
    }
    assert.equal(peerRecoveryDone, true, "initial replica recovery should complete before node loss");
    await delay(500);

    const replica = copies.find((copy) => !copy.primary);
    assert.ok(replica);
    const failedNode = nodes.find((node) => node.id === replica.node);
    assert.ok(failedNode);
    const observer = nodes.find((node) => node !== failedNode && node.child.exitCode === null);
    assert.ok(observer);
    failedNode.child.kill("SIGKILL");

    let health;
    let delayedCopies = [];
    let delayed = false;
    const departureDeadline = Date.now() + 45_000;
    while (Date.now() < departureDeadline) {
      try {
        health = (await requestJson(observer.http, `/_cluster/health/${index}`)).body;
        delayedCopies = await readCopies(observer.http);
        const replicaAfterDeparture = delayedCopies.find((copy) => !copy.primary);
        if (health.number_of_nodes === 2
          && (replicaAfterDeparture?.state === "UNASSIGNED" || replicaAfterDeparture?.node !== failedNode.id)) {
          delayed = health.delayed_unassigned_shards === 1;
          break;
        }
      } catch {
        // Membership and shard routing update asynchronously after node loss.
      }
      await delay(150);
    }
    assert.equal(delayed, true, JSON.stringify({ health, copies: delayedCopies, failedNode: failedNode.name }));
    assert.equal(health.status, "yellow");
    assert.equal(health.unassigned_shards, 1);

    const routingState = await requestJson(observer.http, `/_cluster/state/routing_table/${index}`);
    const unassignedReplica = routingState.body.routing_table.indices[index].shards["0"]
      .find((copy) => !copy.primary);
    assert.equal(unassignedReplica.unassigned_info.reason, "NODE_LEFT");
    assert.equal(unassignedReplica.unassigned_info.delayed, true);
    assert.equal(unassignedReplica.unassigned_info.last_allocation_status, "no_attempt");

    const explanation = await requestJson(observer.http, "/_cluster/allocation/explain", "POST", {
      index,
      shard: 0,
      primary: false,
    });
    assert.equal(explanation.status, 200, JSON.stringify(explanation.body));
    assert.equal(explanation.body.can_allocate, "allocation_delayed");
    assert.equal(explanation.body.unassigned_info.reason, "NODE_LEFT");
    assert.equal(explanation.body.unassigned_info.delayed, true);
    assert.equal(explanation.body.configured_delay, "2m");
    assert.equal(explanation.body.configured_delay_in_millis, 120_000);
    assert.ok(explanation.body.remaining_delay_in_millis > 0);

    const restored = await startNode(
      dataPaths[Number(failedNode.name.at(-1))],
      failedNode.name,
      observer.transport,
      importUrl,
      nodes,
    );
    assert.equal(restored.id, failedNode.id);
    const rejoinDeadline = Date.now() + 20_000;
    let returned = false;
    while (Date.now() < rejoinDeadline) {
      const restoredState = (await requestJson(observer.http, "/_cluster/state")).body;
      copies = await readCopies(observer.http);
      if (Object.keys(restoredState.nodes ?? {}).length === 3
        && copies.some((copy) => !copy.primary && copy.state === "STARTED" && copy.node === restored.id)) {
        returned = true;
        break;
      }
      await delay(150);
    }
    assert.equal(returned, true, JSON.stringify(copies));
  } finally {
    for (const node of nodes) {
      if (node.child.exitCode === null && node.child.signalCode === null) node.child.kill("SIGKILL");
    }
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});
