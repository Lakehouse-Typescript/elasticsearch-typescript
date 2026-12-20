import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { allocationMaxRetryDecision, DEFAULT_INDEX_ALLOCATION_MAX_RETRIES, resetAllocationFailures,
  validateIndexAllocationMaxRetriesValue, validateIndexAllocationControlSettings } from "../dist/core/allocation-controls.js";
import { planShardAllocations } from "../dist/core/allocation.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { listenElasticsearchServer } from "../dist/index.js";

const index = {
  name: "retry-index",
  uuid: "retry-index-uuid",
  createdAt: "2026-01-01T00:00:00.000Z",
  state: "open",
  settings: { "index.number_of_shards": 1, "index.number_of_replicas": 1 },
  mappings: { dynamic: true, properties: {} },
  aliases: {},
};

const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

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

function failedReplica(failedAttempts) {
  return {
    index: "retry-index",
    shard: 0,
    copy: 1,
    primary: false,
    state: "UNASSIGNED",
    unassignedReason: "ALLOCATION_FAILED",
    failedAttempts,
    failedNodeIds: ["node-b"],
    failureDetails: "failed shard on node [node-b]: simulated recovery failure",
    lastAllocationStatus: "no_attempt",
    lastAllocatedNodeId: "node-b",
  };
}

function allocationPlan(metadata, assignments, nodes = [dataNode("node-a"), dataNode("node-b")]) {
  const plan = planShardAllocations([metadata], nodes, assignments, {}, nodes, false);
  return plan.get(metadata.name).get(0);
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function requestJson(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function startServer(dataPath, configPath, options = {}) {
  return listenElasticsearchServer({
    dataPath,
    configPath,
    clusterName: "allocation-retry-test",
    nodeName: options.nodeName ?? "allocation-retry-node",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    discoverySeedHosts: options.discoverySeedHosts ?? [],
    nodeRoles: ["master", "data", "ingest"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
}

test("index allocation retry limits default to five and validate non-negative integers", () => {
  assert.equal(DEFAULT_INDEX_ALLOCATION_MAX_RETRIES, 5);
  assert.equal(validateIndexAllocationMaxRetriesValue("3"), 3);
  validateIndexAllocationControlSettings({ "index.allocation.max_retries": 0 });
  validateIndexAllocationControlSettings({ index: { allocation: { max_retries: "2" } } });
  assert.throws(() => validateIndexAllocationMaxRetriesValue(-1), /greater than or equal to \[0\]/);
  assert.throws(() => validateIndexAllocationMaxRetriesValue("2.5"), /greater than or equal to \[0\]/);
  assert.throws(() => validateIndexAllocationControlSettings({ "index.allocation.max_retries": -1 }), /greater than or equal/);
});

test("allocation planner holds shards at the per-index retry limit and permits attempts below it", () => {
  const primary = { index: "retry-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" };
  const exhausted = allocationPlan(index, [primary, failedReplica(5)]);
  assert.equal(exhausted[1].state, "UNASSIGNED");
  assert.equal(exhausted[1].unassignedReason, "ALLOCATION_FAILED");
  assert.equal(exhausted[1].failedAttempts, 5);
  assert.equal(allocationMaxRetryDecision(index, exhausted[1]).decision, "NO");

  const belowLimit = allocationPlan({
    ...index,
    settings: { ...index.settings, "index.allocation.max_retries": 2 },
  }, [primary, failedReplica(1)]);
  assert.equal(belowLimit[1].state, "STARTED");
  assert.equal(belowLimit[1].node.id, "node-b");

  const noFurtherRetries = allocationPlan({
    ...index,
    settings: { ...index.settings, "index.allocation.max_retries": 0 },
  }, [primary, failedReplica(1)]);
  assert.equal(noFurtherRetries[1].state, "UNASSIGNED");
});

test("retry reset clears failed attempts and records a manual retry", () => {
  const failure = failedReplica(5);
  const reset = resetAllocationFailures(failure);
  assert.equal(reset.failedAttempts, 0);
  assert.equal(reset.unassignedReason, "MANUAL_ALLOCATION");
  assert.deepEqual(reset.failedNodeIds, []);
  assert.equal(reset.failureDetails, failure.failureDetails);
  assert.equal(allocationMaxRetryDecision(index, reset).decision, "YES");
});

test("allocation failures persist in the cluster event log across engine restarts", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-retry-state-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const open = () => ElasticsearchEngine.open(dataPath, "allocation-retry-state-test", undefined, configPath);
  let engine = await open();
  t.after(async () => {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.createIndex("retry-index", { settings: { number_of_shards: 1, number_of_replicas: 1 } });
  const assignments = [
    { index: "retry-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: "node-a" },
    failedReplica(5),
  ];
  await engine.updateShardAllocationAssignments(assignments);
  await engine.close();
  engine = await open();
  assert.deepEqual(engine.getShardAllocationAssignments().find((assignment) => assignment.copy === 1), failedReplica(5));
});

test("reroute retry_failed exposes a dry-run reset and durably starts a new retry round", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-retry-api-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const originalConsoleError = console.error;
  const allocationReconciliationErrors = [];
  console.error = (...args) => {
    if (args[0] === "Shard allocation reconciliation failed" && args[1]?.code === "ENOENT") {
      allocationReconciliationErrors.push(args[1]);
    }
    else originalConsoleError(...args);
  };
  let peerDataPath;
  let peerServer;
  let server;
  let baseUrl;
  t.after(async () => {
    try {
      if (server) await closeServer(server);
      if (peerServer) await closeServer(peerServer);
    } finally {
      console.error = originalConsoleError;
      await rm(dataPath, { recursive: true, force: true });
      if (peerDataPath) await rm(peerDataPath, { recursive: true, force: true });
    }
  });
  server = await startServer(dataPath, configPath);
  baseUrl = `http://127.0.0.1:${server.address().port}`;

  const created = await requestJson(baseUrl, "/retry-index", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 1, "index.allocation.max_retries": 5 },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const localNodes = await requestJson(baseUrl, "/_nodes/_local");
  const nodeId = Object.keys(localNodes.body.nodes)[0];
  await closeServer(server);

  let engine = await ElasticsearchEngine.open(dataPath, "allocation-retry-test", undefined, configPath);
  const assignments = [
    { index: "retry-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId },
    failedReplica(5),
  ];
  await engine.updateShardAllocationAssignments(assignments);
  await engine.close();

  server = await startServer(dataPath, configPath);
  baseUrl = `http://127.0.0.1:${server.address().port}`;
  const exhausted = await requestJson(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: "retry-index",
    shard: 0,
    primary: false,
  });
  assert.equal(exhausted.body.unassigned_info.reason, "ALLOCATION_FAILED");
  assert.equal(exhausted.body.unassigned_info.failed_attempts, 5);
  assert.ok(exhausted.body.node_allocation_decisions[0].deciders.some((decision) =>
    decision.decider === "max_retry" && decision.decision === "NO"));

  const dryRun = await requestJson(baseUrl, "/_cluster/reroute?dry_run=true&retry_failed=true", "POST", { commands: [] });
  const simulatedReplica = dryRun.body.state.routing_table.indices["retry-index"].shards["0"].find((copy) => !copy.primary);
  assert.equal(dryRun.status, 200, JSON.stringify(dryRun.body));
  assert.equal(simulatedReplica.unassigned_info.reason, "MANUAL_ALLOCATION");
  assert.equal(simulatedReplica.unassigned_info.failed_attempts, undefined);

  const retried = await requestJson(baseUrl, "/_cluster/reroute?retry_failed=true", "POST", { commands: [] });
  assert.equal(retried.status, 200, JSON.stringify(retried.body));
  const afterRetry = await requestJson(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: "retry-index",
    shard: 0,
    primary: false,
  });
  assert.equal(afterRetry.body.unassigned_info.reason, "MANUAL_ALLOCATION");
  assert.equal(afterRetry.body.unassigned_info.failed_attempts, undefined);
  assert.ok(afterRetry.body.node_allocation_decisions[0].deciders.some((decision) =>
    decision.decider === "max_retry" && decision.decision === "YES"));

  await closeServer(server);
  server = undefined;
  engine = await ElasticsearchEngine.open(dataPath, "allocation-retry-test", undefined, configPath);
  await engine.updateShardAllocationAssignments([
    { index: "retry-index", shard: 0, copy: 0, primary: true, state: "STARTED", nodeId },
    failedReplica(5),
  ]);
  await engine.close();

  server = await startServer(dataPath, configPath);
  baseUrl = `http://127.0.0.1:${server.address().port}`;
  const localNodeResponse = await requestJson(baseUrl, "/_nodes/_local");
  const localNode = Object.values(localNodeResponse.body.nodes)[0];
  peerDataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-retry-peer-"));
  const peerConfigPath = join(peerDataPath, "config");
  await mkdir(peerConfigPath, { recursive: true });
  peerServer = await startServer(peerDataPath, peerConfigPath, {
    nodeName: "allocation-retry-peer",
    discoverySeedHosts: [localNode.transport_address],
  });

  const deadline = Date.now() + 15_000;
  let health;
  while (Date.now() < deadline) {
    health = await requestJson(baseUrl, "/_cluster/health");
    if (health.body.number_of_data_nodes === 2 && health.body.status === "green") break;
    await delay(250);
  }
  assert.equal(health.body.number_of_data_nodes, 2, JSON.stringify(health.body));
  assert.equal(health.body.status, "green", JSON.stringify(health.body));
  await closeServer(peerServer);
  peerServer = undefined;
  await closeServer(server);
  server = undefined;
  assert.deepEqual(allocationReconciliationErrors, []);
});
