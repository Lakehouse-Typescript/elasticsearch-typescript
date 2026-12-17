import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  DISK_FLOOD_STAGE_WATERMARK_SETTING,
  DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING,
  DISK_HIGH_WATERMARK_SETTING,
  DISK_LOW_WATERMARK_SETTING,
  allocationDiskDecision,
  diskRerouteIntervalMilliseconds,
  diskWatermarkBlockChanges,
  diskWatermarkFreeBytes,
  validateDiskMaxHeadroomValue,
  validateDiskRerouteIntervalValue,
  validateDiskWatermarkSettings,
} from "../dist/core/allocation-disk.js";
import { planShardAllocations } from "../dist/core/allocation.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { listenElasticsearchServer } from "../dist/index.js";

const gibibyte = 1024 ** 3;
const metadata = {
  name: "disk-index",
  uuid: "disk-index-uuid",
  createdAt: "2026-01-01T00:00:00.000Z",
  state: "open",
  settings: { "index.number_of_shards": 1, "index.number_of_replicas": 0 },
  mappings: { dynamic: true, properties: {} },
  aliases: {},
};

function dataNode(id, availableBytes, roles = ["master", "data_content"]) {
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
    metrics: {
      dataPath: `/data/${id}`,
      fsTotalBytes: 1_000,
      fsFreeBytes: availableBytes,
      fsAvailableBytes: availableBytes,
    },
  };
}

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("disk watermark defaults, max headroom, and setting validation follow Elasticsearch semantics", () => {
  const largeDisk = 1_000 * gibibyte;
  assert.equal(diskWatermarkFreeBytes(largeDisk, {}, "low"), 150 * gibibyte);
  assert.equal(diskWatermarkFreeBytes(largeDisk, {}, "high"), 100 * gibibyte);
  assert.equal(diskWatermarkFreeBytes(largeDisk, {}, "flood_stage"), 50 * gibibyte);
  assert.equal(diskWatermarkFreeBytes(largeDisk, {}, "flood_stage.frozen"), 20 * gibibyte);
  assert.equal(diskWatermarkFreeBytes(largeDisk, {
    [DISK_LOW_WATERMARK_SETTING]: "80%",
  }, "low"), 200 * gibibyte);

  validateDiskWatermarkSettings({
    [DISK_LOW_WATERMARK_SETTING]: "80%",
    [DISK_HIGH_WATERMARK_SETTING]: "90%",
    [DISK_FLOOD_STAGE_WATERMARK_SETTING]: "95%",
    "cluster.routing.allocation.disk.watermark.low.max_headroom": "100gb",
    "cluster.routing.allocation.disk.watermark.high.max_headroom": "80gb",
    "cluster.routing.allocation.disk.watermark.flood_stage.max_headroom": "60gb",
  });
  assert.equal(validateDiskMaxHeadroomValue(0, "headroom"), "0b");
  assert.equal(validateDiskRerouteIntervalValue("1m"), "1m");
  assert.equal(validateDiskRerouteIntervalValue(500), "500ms");
  assert.equal(diskRerouteIntervalMilliseconds({}), 60_000);
  assert.equal(diskRerouteIntervalMilliseconds({ "cluster.routing.allocation.disk.reroute_interval": "2m" }), 120_000);
  assert.throws(() => validateDiskMaxHeadroomValue(-1, "headroom"), /byte size/);
  assert.throws(() => validateDiskRerouteIntervalValue("0s"), /positive time value/);
  assert.throws(() => validateDiskWatermarkSettings({
    [DISK_LOW_WATERMARK_SETTING]: "90%",
    [DISK_HIGH_WATERMARK_SETTING]: "85%",
  }), /ordered from \[low\] to \[high\]/);
  assert.throws(() => validateDiskWatermarkSettings({
    [DISK_LOW_WATERMARK_SETTING]: "80%",
    [DISK_HIGH_WATERMARK_SETTING]: "900mb",
  }), /all use percentages or all use byte sizes/);
  assert.throws(() => validateDiskWatermarkSettings({
    [DISK_LOW_WATERMARK_SETTING]: "80%",
    [DISK_HIGH_WATERMARK_SETTING]: "90%",
    [DISK_FLOOD_STAGE_WATERMARK_SETTING]: "95%",
    "cluster.routing.allocation.disk.watermark.low.max_headroom": "100gb",
  }), /high.max_headroom.*must be set/);
  assert.throws(() => validateDiskWatermarkSettings({
    "cluster.routing.allocation.disk.watermark.low.max_headroom": "100gb",
    "cluster.routing.allocation.disk.watermark.high.max_headroom": "120gb",
  }), /high.max_headroom.*less than or equal/);
  assert.throws(() => validateDiskWatermarkSettings({
    "cluster.routing.allocation.disk.watermark.low.max_headroom": "-1",
    "cluster.routing.allocation.disk.watermark.high.max_headroom": "-1",
    "cluster.routing.allocation.disk.watermark.flood_stage.max_headroom": "-1",
  }), /cannot be set to a negative value/);
});

test("disk decider applies low and high watermarks, primary exception, frozen limits, and index overrides", () => {
  const crowded = dataNode("crowded", 120);
  assert.equal(allocationDiskDecision(metadata, crowded, {}, "allocate", 10, false, "REPLICA_ADDED").decision, "NO");
  assert.equal(allocationDiskDecision(metadata, crowded, {}, "allocate", 10, true, "INDEX_CREATED").decision, "YES");
  assert.equal(allocationDiskDecision(metadata, dataNode("full", 90), {}, "allocate", 0, true, "INDEX_CREATED").decision, "NO");
  assert.equal(allocationDiskDecision(metadata, dataNode("full", 90), {}, "remain").decision, "NO");
  assert.equal(allocationDiskDecision({
    ...metadata,
    settings: { ...metadata.settings, "index.routing.allocation.disk.watermark.ignore": true },
  }, dataNode("ignored", 0)).decision, "YES");
  assert.equal(allocationDiskDecision(metadata, { ...dataNode("unknown", 0), metrics: undefined }).decision, "YES");

  const frozenSettings = {
    [DISK_FLOOD_STAGE_WATERMARK_SETTING]: "95%",
    [DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING]: "90%",
  };
  const frozen = dataNode("frozen", 120, ["data_frozen"]);
  assert.equal(allocationDiskDecision(metadata, frozen, frozenSettings).decision, "NO");
  assert.equal(allocationDiskDecision(metadata, dataNode("full", 0), {
    "cluster.routing.allocation.disk.threshold_enabled": false,
  }).decision, "YES");

  const oneShardIndex = {
    ...metadata,
    settings: { ...metadata.settings, "index.number_of_shards": 1 },
  };
  const source = dataNode("source", 90);
  const target = dataNode("target", 1_000);
  const assignment = {
    index: metadata.name,
    shard: 0,
    copy: 0,
    primary: true,
    state: "STARTED",
    nodeId: source.id,
  };
  const heldDuringRerouteInterval = planShardAllocations(
    [oneShardIndex], [source, target], [assignment], {}, [source, target], false, new Map(), false,
  );
  assert.equal(heldDuringRerouteInterval.get(metadata.name).get(0)[0].node.id, source.id);
  const movedAfterRerouteInterval = planShardAllocations(
    [oneShardIndex], [source, target], [assignment], {}, [source, target], false,
  );
  assert.equal(movedAfterRerouteInterval.get(metadata.name).get(0)[0].node.id, target.id);
});

test("disk monitor decisions apply flood blocks and clear them after recovery", () => {
  const assignment = {
    index: metadata.name,
    shard: 0,
    copy: 0,
    primary: true,
    state: "STARTED",
    nodeId: "node-a",
  };
  assert.deepEqual(diskWatermarkBlockChanges([metadata], [assignment], [dataNode("node-a", 40)]), {
    set: [metadata.name],
    clear: [],
  });
  const blocked = {
    ...metadata,
    settings: { ...metadata.settings, "index.blocks.read_only_allow_delete": true },
  };
  assert.deepEqual(diskWatermarkBlockChanges([blocked], [assignment], [dataNode("node-a", 110)]), {
    set: [],
    clear: [metadata.name],
  });
  assert.deepEqual(diskWatermarkBlockChanges([blocked], [assignment], [dataNode("node-a", 40)], {
    "cluster.routing.allocation.disk.threshold_enabled": false,
  }), { set: [], clear: [metadata.name] });
  const ignoredBlocked = {
    ...blocked,
    settings: { ...blocked.settings, "index.routing.allocation.disk.watermark.ignore": true },
  };
  assert.deepEqual(diskWatermarkBlockChanges([ignoredBlocked], [assignment], [dataNode("node-a", 40)]), {
    set: [],
    clear: [],
  });
  assert.deepEqual(diskWatermarkBlockChanges([metadata], [assignment], [dataNode("node-a", 40, ["data_frozen"])], {
    [DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING]: "90%",
  }), { set: [], clear: [] });
});

test("disk allocation explain reports node and shard filesystem details", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-disk-explain-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    clusterName: "allocation-disk-explain-test",
    nodeName: "allocation-disk-explain",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    nodeRoles: ["master", "data_content", "ingest"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });

  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const created = await request(baseUrl, "/disk-explain-index", "PUT", { settings: { number_of_replicas: 0 } });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const explanation = await request(baseUrl, "/_cluster/allocation/explain?include_disk_info=true", "POST", {
    index: "disk-explain-index",
    shard: 0,
    primary: true,
  });
  assert.equal(explanation.status, 200, JSON.stringify(explanation.body));
  assert.ok(Object.keys(explanation.body.cluster_info.nodes).length > 0);
  assert.ok(Object.keys(explanation.body.cluster_info.shard_sizes).length > 0);
});

test("read-only-allow-delete preserves deletes while blocking writes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-disk-engine-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "allocation-disk-engine-test", undefined, join(dataPath, "config"));
    await engine.createIndex("disk-block-index", { settings: { number_of_replicas: 0 } });
    await engine.indexDocument("disk-block-index", "1", { value: 1 });
    await engine.indexDocument("disk-block-index", "2", { value: 2 });
    await engine.putSettings("disk-block-index", { "index.blocks.read_only_allow_delete": true });
    await assert.rejects(engine.indexDocument("disk-block-index", "3", { value: 3 }), (error) => {
      assert.equal(error.statusCode, 429);
      assert.equal(error.type, "cluster_block_exception");
      return true;
    });
    assert.equal((await engine.deleteDocument("disk-block-index", "1")).result, "deleted");
    assert.equal((await engine.deleteByQuery("disk-block-index", { match_all: {} })).deleted, 1);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("disk cluster settings validate watermark order and units", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-disk-block-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    clusterName: "allocation-disk-block-test",
    nodeName: "allocation-disk-block",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    nodeRoles: ["master", "data_content", "ingest"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });

  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const validSettings = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "cluster.routing.allocation.disk.watermark.low": "80%",
      "cluster.routing.allocation.disk.watermark.high": "90%",
      "cluster.routing.allocation.disk.watermark.flood_stage": "95%",
      "cluster.routing.allocation.disk.reroute_interval": "5m",
    },
  });
  assert.equal(validSettings.status, 200, JSON.stringify(validSettings.body));
  const storedSettings = await request(baseUrl, "/_cluster/settings?flat_settings=true");
  assert.equal(storedSettings.body.persistent["cluster.routing.allocation.disk.reroute_interval"], "5m");
  const invalidSettings = await request(baseUrl, "/_cluster/settings", "PUT", {
    transient: {
      "cluster.routing.allocation.disk.watermark.low": "92%",
    },
  });
  assert.equal(invalidSettings.status, 400, JSON.stringify(invalidSettings.body));
});
