import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  clusterFaultDetectionFailureWindow,
  DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS,
  loadClusterFaultDetectionSettings,
  parseClusterFaultDetectionSettings,
} from "../dist/core/cluster-fault-detection.js";
import { ClusterMembership } from "../dist/core/cluster.js";

test("cluster fault detection defaults match Elasticsearch 9.6", () => {
  assert.deepEqual(parseClusterFaultDetectionSettings(undefined), DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS);
  assert.equal(clusterFaultDetectionFailureWindow(1_000, 10_000, 3), 32_000);
});

test("cluster fault detection settings load from nested and flat YAML", async (context) => {
  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-cluster-fault-detection-"));
  context.after(() => rm(configPath, { recursive: true, force: true }));
  await mkdir(configPath, { recursive: true });
  await writeFile(join(configPath, "elasticsearch.yml"), [
    "cluster:",
    "  fault_detection:",
    "    leader_check:",
    "      interval: 250ms",
    "      timeout: 2s",
    "      retry_count: 4",
    "cluster.fault_detection.follower_check.interval: 500ms",
    "cluster.fault_detection.follower_check.timeout: 3s",
    "cluster.fault_detection.follower_check.retry_count: 5",
  ].join("\n"));

  assert.deepEqual(await loadClusterFaultDetectionSettings(configPath), {
    leaderCheckIntervalMs: 250,
    leaderCheckTimeoutMs: 2_000,
    leaderCheckRetryCount: 4,
    followerCheckIntervalMs: 500,
    followerCheckTimeoutMs: 3_000,
    followerCheckRetryCount: 5,
  });
});

test("cluster fault detection rejects values outside Elasticsearch bounds", () => {
  assert.throws(() => parseClusterFaultDetectionSettings({
    cluster: { fault_detection: { leader_check: { interval: "99ms" } } },
  }), /cluster\.fault_detection\.leader_check\.interval/);
  assert.throws(() => parseClusterFaultDetectionSettings({
    "cluster.fault_detection.follower_check.retry_count": 0,
  }), /cluster\.fault_detection\.follower_check\.retry_count/);
});

test("single-node membership and replication checks avoid full node snapshots", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-cluster-membership-"));
  const cluster = await ClusterMembership.open({
    dataPath,
    clusterName: "membership-getters-test",
    transportHost: "127.0.0.1",
    transportPort: 0,
  });
  context.after(async () => {
    await cluster.close();
    await rm(dataPath, { recursive: true, force: true });
  });
  const nodeId = cluster.localNode.id;
  await cluster.start();
  const deadline = Date.now() + 5_000;
  while (cluster.masterNodeId !== nodeId && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(cluster.masterNodeId, nodeId);

  cluster.nodes = () => {
    throw new Error("getter accessed fully materialized node information");
  };
  assert.equal(cluster.nodeCount, 1);
  assert.equal(cluster.masterNodeId, nodeId);
  cluster.setDataReplicationRequirementProvider(() => ({
    primaryAssigned: true,
    primaryNodeId: nodeId,
    nodeIds: [nodeId],
  }));
  await cluster.replicateEvent({
    sequence: 0,
    hash: "single-node-event",
    event: { type: "update-cluster-settings", settings: { persistent: {}, transient: {} } },
  });
});
