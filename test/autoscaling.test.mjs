import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { autoscalingCapacityResponse } from "../dist/core/autoscaling.js";
import { resetAutoscalingMlDownscaleTimers } from "../dist/core/autoscaling-ml.js";
import { minimumTotalSizeBelowLowWatermark } from "../dist/core/allocation-disk.js";
import { proactiveStorageCapacity } from "../dist/core/autoscaling-proactive-storage.js";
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

async function startServer(dataPath, clusterName) {
  return listenElasticsearchServer({
    dataPath,
    clusterName,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
}

async function startEnterpriseTrial(baseUrl) {
  const result = await request(baseUrl, "/_license/start_trial?type=enterprise&acknowledge=true", "POST", {});
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.equal(result.body.acknowledged, true);
}

test("autoscaling current capacity sums matching node resources and uses largest node resources", () => {
  const nodes = [
    {
      name: "data-small",
      roles: ["data"],
      metrics: { fsTotalBytes: 100, memoryTotalBytes: 200, availableProcessors: 2 },
    },
    {
      name: "data-large",
      roles: ["data"],
      metrics: { fsTotalBytes: 400, memoryTotalBytes: 800, availableProcessors: 8 },
    },
    {
      name: "master-only",
      roles: ["master"],
      metrics: { fsTotalBytes: 1_000, memoryTotalBytes: 300, availableProcessors: 4 },
    },
    {
      name: "stateless-index",
      roles: ["index"],
      metrics: { fsTotalBytes: 250, memoryTotalBytes: 600, availableProcessors: 3 },
    },
    {
      name: "stateless-search",
      roles: ["search"],
      metrics: { fsTotalBytes: 350, memoryTotalBytes: 700, availableProcessors: 5 },
    },
  ];
  const policies = [
    { name: "data", policy: { roles: ["data"], deciders: { fixed: { storage: "1b" } } } },
    { name: "master", policy: { roles: ["master"], deciders: { fixed: { memory: "1b" } } } },
    { name: "index", policy: { roles: ["index"], deciders: { fixed: { storage: "1b" } } } },
    { name: "search", policy: { roles: ["search"], deciders: { fixed: { storage: "1b" } } } },
  ];

  const response = autoscalingCapacityResponse(policies, nodes);
  assert.deepEqual(response.policies.data.current_capacity, {
    total: { storage: 500, memory: 1_000, processors: 10 },
    node: { storage: 400, memory: 800, processors: 8 },
  });
  assert.deepEqual(response.policies.master.current_capacity, {
    total: { storage: 0, memory: 300, processors: 4 },
    node: { storage: 0, memory: 300, processors: 4 },
  });
  assert.equal(response.policies.index.current_capacity.total.storage, 250);
  assert.equal(response.policies.search.current_capacity.total.storage, 350);
  assert.equal(response.policies.data.deciders.reactive_storage.required_capacity.node.storage, 10 * 1024 * 1024);
  assert.equal(response.policies.data.deciders.proactive_storage.required_capacity.node.storage, 0);
});

test("ML autoscaling estimates opened jobs, analytics work, and model allocations", () => {
  const response = autoscalingCapacityResponse([
    { name: "ml", policy: { roles: ["ml"], deciders: { ml: {} } } },
  ], [], [], undefined, {
    anomalyJobs: [{
      id: "anomaly-open",
      config: { analysis_config: { detectors: [{ function: "count", by_field_name: "host" }] }, analysis_limits: { model_memory_limit: "64mb" } },
      create_time: 1,
      state: "opened",
      modelState: { hostA: { count: 10, mean: 1, m2: 2 }, hostB: { count: 5, mean: 2, m2: 3 } },
    }],
    analyticsJobs: [{
      id: "analytics-started",
      config: { limits: { model_memory_limit: "256mb" } },
      create_time: 2,
      state: "started",
      progress: [],
      stats: { documents_processed: 10_000, documents_indexed: 0, model_bytes: 128 * 1_048_576, feature_count: 8 },
    }],
    trainedModels: [{
      model_id: "model-a",
      config: { model_size_bytes: 64 * 1_048_576 },
      create_time: 3,
      aliases: [],
      deployment: {
        deployment_id: "deployment-a",
        state: "started",
        start_time: 3,
        number_of_allocations: 2,
        threads_per_allocation: 2,
        queue_capacity: 100,
        cache_size: "32mb",
        priority: "normal",
      },
      stats: { inference_count: 0, missing_all_fields_count: 0, error_count: 0, timeout_count: 0, cache_hit_count: 0, cache_miss_count: 0 },
    }],
  }, 10_000);

  const decider = response.policies.ml.deciders.ml;
  assert.ok(decider.required_capacity.total.memory > decider.required_capacity.node.memory);
  assert.equal(decider.required_capacity.total.processors, 4);
  assert.deepEqual(decider.reason_details.anomaly_jobs, ["anomaly-open"]);
  assert.deepEqual(decider.reason_details.analytics_jobs, ["analytics-started"]);
  assert.deepEqual(decider.reason_details.trained_models, ["model-a"]);

  const lowPriority = autoscalingCapacityResponse([
    { name: "ml-low", policy: { roles: ["ml"], deciders: { ml: {} } } },
  ], [], [], undefined, {
    anomalyJobs: [],
    analyticsJobs: [],
    trainedModels: [{
      model_id: "model-low",
      config: { model_size_bytes: 1_024 },
      create_time: 3,
      aliases: [],
      deployment: {
        deployment_id: "deployment-low",
        state: "started",
        start_time: 3,
        number_of_allocations: 1,
        threads_per_allocation: 4,
        queue_capacity: 100,
        cache_size: "0b",
        priority: "low",
      },
      stats: { inference_count: 0, missing_all_fields_count: 0, error_count: 0, timeout_count: 0, cache_hit_count: 0, cache_miss_count: 0 },
    }],
  }, 11_000).policies["ml-low"].deciders.ml;
  assert.equal(lowPriority.required_capacity.total.processors, 0.1);
  assert.equal(lowPriority.required_capacity.node.processors, 0);
});

test("ML autoscaling capacity includes persisted job state through the HTTP API", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-autoscaling-ml-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "autoscaling-ml-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    nodeRoles: ["master", "ml"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  await startEnterpriseTrial(baseUrl);
  const policy = await request(baseUrl, "/_autoscaling/policy/ml", "PUT", { roles: ["ml"] });
  assert.equal(policy.status, 200, JSON.stringify(policy.body));
  const job = await request(baseUrl, "/_ml/anomaly_detectors/autoscaling-job", "PUT", {
    analysis_config: { detectors: [{ function: "count", by_field_name: "host" }] },
    data_description: { time_field: "timestamp" },
  });
  assert.equal(job.status, 200, JSON.stringify(job.body));
  const opened = await request(baseUrl, "/_ml/anomaly_detectors/autoscaling-job/_open", "POST", {});
  assert.equal(opened.status, 200, JSON.stringify(opened.body));

  const result = await request(baseUrl, "/_autoscaling/capacity");
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.policies.ml.deciders.ml.reason_details.anomaly_jobs, ["autoscaling-job"]);
  assert.ok(result.body.policies.ml.deciders.ml.required_capacity.total.memory > 0);
});

test("ML autoscaling honors analytics queue allowances and delays downscaling", () => {
  resetAutoscalingMlDownscaleTimers();
  const waitingAnalyticsJob = (id) => ({
    id,
    config: { limits: { model_memory_limit: "128mb" } },
    create_time: 1,
    state: "starting",
    progress: [],
    stats: { documents_processed: 0, documents_indexed: 0, model_bytes: 0, feature_count: 0 },
  });
  const mlNode = {
    id: "ml-1", name: "ml-1", host: "127.0.0.1", ip: "127.0.0.1", port: 9300,
    transportAddress: "127.0.0.1:9300", httpHost: "127.0.0.1", httpPort: 9200,
    httpAddress: "127.0.0.1:9200", logPosition: 0, logHash: "", lastLogPosition: 0,
    lastLogHash: "", roles: ["ml"],
    metrics: { fsTotalBytes: 1_000_000, fsAvailableBytes: 500_000, memoryTotalBytes: 8 * 1_073_741_824, availableProcessors: 8, dataPath: "/ml" },
  };
  const policy = { name: "ml-queue", policy: { roles: ["ml"], deciders: { ml: { num_analytics_jobs_in_queue: 1 } } } };
  const withinQueue = autoscalingCapacityResponse([policy], [mlNode], [], undefined, {
    anomalyJobs: [], analyticsJobs: [waitingAnalyticsJob("queued-one")], trainedModels: [],
  }, 20_000).policies["ml-queue"].deciders.ml;
  assert.equal(withinQueue.required_capacity.total.memory, mlNode.metrics.memoryTotalBytes);
  assert.deepEqual(withinQueue.reason_details.analytics_jobs_to_scale, []);

  const aboveQueue = autoscalingCapacityResponse([policy], [mlNode], [], undefined, {
    anomalyJobs: [], analyticsJobs: [waitingAnalyticsJob("queued-one"), waitingAnalyticsJob("queued-two")], trainedModels: [],
  }, 21_000).policies["ml-queue"].deciders.ml;
  assert.ok(aboveQueue.required_capacity.total.memory > mlNode.metrics.memoryTotalBytes);
  assert.equal(aboveQueue.reason_details.analytics_jobs_to_scale.length, 1);

  const emptyContext = { anomalyJobs: [], analyticsJobs: [], trainedModels: [] };
  const downscalePolicy = { name: "ml-downscale", policy: { roles: ["ml"], deciders: { ml: {} } } };
  const waiting = autoscalingCapacityResponse([downscalePolicy], [mlNode], [], undefined, emptyContext, 30_000).policies["ml-downscale"].deciders.ml;
  assert.equal(waiting.required_capacity.total.memory, 8 * 1_073_741_824);
  const scaledDown = autoscalingCapacityResponse([downscalePolicy], [mlNode], [], undefined, emptyContext, 3_630_000).policies["ml-downscale"].deciders.ml;
  assert.equal(scaledDown.required_capacity.total.memory, 0);
  assert.equal(scaledDown.required_capacity.total.processors, 0);
  resetAutoscalingMlDownscaleTimers();
});

test("frozen autoscaling deciders use tier preference for shards and storage and ILM phase for existence", () => {
  const response = autoscalingCapacityResponse([
    { name: "frozen", policy: { roles: ["data_frozen"], deciders: {} } },
  ], [], [
    {
      metadata: {
        name: "frozen-tier-index",
        createdAt: "2026-01-01T00:00:00.000Z",
        state: "open",
        settings: {
          index: {
            number_of_shards: 2,
            number_of_replicas: 1,
            routing: { allocation: { include: { _tier_preference: "data_frozen" } } },
          },
        },
        mappings: {},
        aliases: {},
      },
      storeBytes: 1_000,
    },
    {
      metadata: {
        name: "hot-tier-frozen-phase",
        createdAt: "2026-01-02T00:00:00.000Z",
        state: "open",
        settings: { "index.routing.allocation.include._tier_preference": "data_hot" },
        mappings: {},
        aliases: {},
        ilm: { phase: "frozen" },
      },
      storeBytes: 20_000,
    },
  ]);

  assert.equal(response.policies.frozen.deciders.frozen_shards.reason_details.shards, 4);
  assert.equal(response.policies.frozen.deciders.frozen_shards.required_capacity.total.memory, 4 * 33_554_432);
  assert.equal(response.policies.frozen.deciders.frozen_storage.reason_details.total_data_set_size, 2_000);
  assert.equal(response.policies.frozen.deciders.frozen_storage.required_capacity.total.storage, 100);
  assert.deepEqual(response.policies.frozen.deciders.frozen_existence.reason_details.indices, ["hot-tier-frozen-phase"]);
});

test("reactive storage counts shards blocked only by disk watermarks", () => {
  const dataNode = {
    id: "data-1",
    name: "data-1",
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: "127.0.0.1:9300",
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 0,
    logHash: "",
    lastLogPosition: 0,
    lastLogHash: "",
    roles: ["data"],
    metrics: { fsTotalBytes: 1_000_000, fsAvailableBytes: 1_000, memoryTotalBytes: 1_000_000, availableProcessors: 1, dataPath: "/data" },
  };
  const metadata = {
    name: "disk-blocked",
    createdAt: "2026-01-01T00:00:00.000Z",
    state: "open",
    settings: { "index.number_of_shards": 1, "index.number_of_replicas": 0 },
    mappings: {},
    aliases: {},
  };
  const response = autoscalingCapacityResponse([
    { name: "data", policy: { roles: ["data"], deciders: { reactive_storage: {} } } },
  ], [dataNode], [{ metadata, storeBytes: 75_000 }], {
    nodes: [dataNode],
    awarenessNodes: [dataNode],
    assignments: [{ index: metadata.name, shard: 0, copy: 0, primary: true, state: "UNASSIGNED", unassignedReason: "INDEX_CREATED" }],
    shardSizes: new Map([[`${metadata.name}\u00000`, 75_000]]),
    clusterSettings: {},
  });

  const decider = response.policies.data.deciders.reactive_storage;
  assert.equal(decider.reason_summary, "not enough storage available, needs 73.2kb");
  assert.equal(decider.reason_details.unassigned, 75_000);
  assert.deepEqual(decider.reason_details.unassigned_shards, ["disk-blocked[0]"]);
  assert.equal(decider.reason_details.unassigned_shards_count, 1);
  assert.equal(decider.reason_details.assigned, 0);
  assert.equal(response.policies.data.required_capacity.total.storage, 1_075_000);
  assert.equal(response.policies.data.required_capacity.node.storage,
    minimumTotalSizeBelowLowWatermark(0, {}) + 10 * 1024 * 1024);
});

test("reactive storage accounts for unmovable shards and ignores allocation-disabled blockers", () => {
  const dataNode = {
    id: "data-1",
    name: "data-1",
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: "127.0.0.1:9300",
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 0,
    logHash: "",
    lastLogPosition: 0,
    lastLogHash: "",
    roles: ["data"],
    metrics: { fsTotalBytes: 1_000_000, fsAvailableBytes: 10_000, memoryTotalBytes: 1_000_000, availableProcessors: 1, dataPath: "/data" },
  };
  const metadata = {
    name: "disk-full",
    createdAt: "2026-01-01T00:00:00.000Z",
    state: "open",
    settings: { "index.number_of_shards": 1, "index.number_of_replicas": 0 },
    mappings: {},
    aliases: {},
  };
  const startedAssignment = { index: metadata.name, shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: dataNode.id };
  const context = {
    nodes: [dataNode],
    awarenessNodes: [dataNode],
    assignments: [startedAssignment],
    shardSizes: new Map([[`${metadata.name}\u00000`, 80_000]]),
    clusterSettings: {},
  };
  const policy = [{ name: "data", policy: { roles: ["data"], deciders: { reactive_storage: {} } } }];
  const started = autoscalingCapacityResponse(policy, [dataNode], [{ metadata, storeBytes: 80_000 }], context).policies.data.deciders.reactive_storage;
  assert.equal(started.reason_details.assigned, 90_000);
  assert.deepEqual(started.reason_details.assigned_shards, ["disk-full[0]"]);

  const unassigned = { ...startedAssignment, state: "UNASSIGNED", nodeId: undefined, unassignedReason: "INDEX_CREATED" };
  const disabled = autoscalingCapacityResponse(policy, [dataNode], [{ metadata, storeBytes: 80_000 }], {
    ...context,
    assignments: [unassigned],
    clusterSettings: { "cluster.routing.allocation.enable": "none" },
  }).policies.data.deciders.reactive_storage;
  assert.equal(disabled.reason_details.unassigned, 0);
  assert.equal(disabled.reason_summary, "storage ok");
});

test("low-watermark node sizing honors percentage, headroom, and byte watermarks", () => {
  assert.equal(minimumTotalSizeBelowLowWatermark(85, {}), 100);
  assert.equal(minimumTotalSizeBelowLowWatermark(100, { "cluster.routing.allocation.disk.watermark.low": "80%" }), 125);
  assert.equal(minimumTotalSizeBelowLowWatermark(100, { "cluster.routing.allocation.disk.watermark.low": "1gb" }), 1_073_741_924);
});

test("proactive storage forecasts recent data-stream backing-index growth", () => {
  const now = Date.now();
  const createdAt = new Date(now - 60_000).toISOString();
  const dataNode = {
    id: "data-1",
    name: "data-1",
    host: "127.0.0.1",
    ip: "127.0.0.1",
    port: 9300,
    transportAddress: "127.0.0.1:9300",
    httpHost: "127.0.0.1",
    httpPort: 9200,
    httpAddress: "127.0.0.1:9200",
    logPosition: 0,
    logHash: "",
    lastLogPosition: 0,
    lastLogHash: "",
    roles: ["data"],
    metrics: { fsTotalBytes: 1_000_000, fsAvailableBytes: 1_000, memoryTotalBytes: 1_000_000, availableProcessors: 1, dataPath: "/data" },
  };
  const metadata = {
    name: ".ds-events-2026.12.17-000001",
    createdAt,
    state: "open",
    settings: { "index.number_of_shards": 1, "index.number_of_replicas": 0 },
    mappings: {},
    aliases: {},
  };
  const response = proactiveStorageCapacity(
    { roles: ["data"], deciders: { proactive_storage: { forecast_window: "2m" } } },
    [dataNode],
    1_000_000,
    [metadata],
    120_000,
    {
      nodes: [dataNode],
      awarenessNodes: [dataNode],
      assignments: [{ index: metadata.name, shard: 0, copy: 0, primary: true, state: "STARTED", nodeId: dataNode.id }],
      shardSizes: new Map([[`${metadata.name}\u00000`, 80_000]]),
      clusterSettings: {},
      dataStreams: [{
        name: "events",
        aliases: {},
        timestampField: "@timestamp",
        generation: 1,
        indices: [metadata.name],
        createdAt,
        templateName: "events-template",
        hidden: true,
        allowCustomRouting: false,
      }],
    },
    now,
  );

  assert.equal(response.summary, "not enough storage available, needs 174.8kb");
  assert.deepEqual(response.capacity, { total: { storage: 1_179_000 }, node: { storage: 80_000 } });
  assert.deepEqual(response.details, {
    reason: "not enough storage available, needs 174.8kb",
    unassigned: 80_000,
    assigned: 99_000,
    forecasted: 80_000,
    forecast_window: "2m",
  });
});

test("autoscaling policy APIs validate, update, calculate fixed capacity, and persist", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-autoscaling-"));
  let server = await startServer(dataPath, "autoscaling-local-test");
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = () => `http://127.0.0.1:${server.address().port}`;

  const unlicensedCapacity = await request(baseUrl(), "/_autoscaling/capacity");
  assert.equal(unlicensedCapacity.status, 403);
  assert.equal(unlicensedCapacity.body.error.type, "license_exception");

  await startEnterpriseTrial(baseUrl());
  assert.deepEqual((await request(baseUrl(), "/_autoscaling/capacity")).body, { policies: {} });

  const invalidPolicies = [
    {},
    { roles: ["not_a_node_role"] },
    { roles: ["data"], deciders: { unknown: {} } },
    { roles: ["data"], deciders: { fixed: { unknown: 0 } } },
    { roles: ["data"], deciders: { fixed: { storage: "bad" } } },
    { roles: [], deciders: {} },
  ];
  for (const body of invalidPolicies) {
    const result = await request(baseUrl(), "/_autoscaling/policy/invalid-policy", "PUT", body);
    assert.equal(result.status, 400, JSON.stringify({ body, result }));
  }

  const fixed = await request(baseUrl(), "/_autoscaling/policy/fixed-policy", "PUT", {
    roles: ["voting_only"],
    deciders: { fixed: { storage: "1337b", memory: "7331b", processors: 2, nodes: 10 } },
  });
  assert.deepEqual(fixed, { status: 200, body: { acknowledged: true } });

  const policy = await request(baseUrl(), "/_autoscaling/policy/fixed-policy");
  assert.deepEqual(policy.body, {
    roles: ["voting_only"],
    deciders: { fixed: { storage: "1337b", memory: "7331b", processors: 2, nodes: 10 } },
  });

  const capacity = await request(baseUrl(), "/_autoscaling/capacity");
  assert.equal(capacity.status, 200, JSON.stringify(capacity.body));
  assert.deepEqual(capacity.body.policies["fixed-policy"].required_capacity, {
    total: { storage: 13_370, memory: 73_310, processors: 20 },
    node: { storage: 1_337, memory: 7_331, processors: 2 },
  });
  assert.deepEqual(capacity.body.policies["fixed-policy"].current_capacity, {
    total: { storage: 0, memory: 0, processors: 0 },
    node: { storage: 0, memory: 0, processors: 0 },
  });
  assert.equal(capacity.body.policies["fixed-policy"].deciders.fixed.reason_summary,
    "fixed storage [1.3kb] memory [7.1kb] processors [2.0] nodes [10]");
  assert.deepEqual(capacity.body.policies["fixed-policy"].current_nodes, []);

  const partialUpdate = await request(baseUrl(), "/_autoscaling/policy/fixed-policy", "PUT", { roles: ["master"] });
  assert.equal(partialUpdate.status, 200, JSON.stringify(partialUpdate.body));
  const updated = await request(baseUrl(), "/_autoscaling/policy/fixed-policy");
  assert.deepEqual(updated.body, {
    roles: ["master"],
    deciders: { fixed: { storage: "1337b", memory: "7331b", processors: 2, nodes: 10 } },
  });

  const defaultPolicy = await request(baseUrl(), "/_autoscaling/policy/default-policy", "PUT", {
    roles: ["data"],
  });
  assert.equal(defaultPolicy.status, 200, JSON.stringify(defaultPolicy.body));
  const defaultCapacity = await request(baseUrl(), "/_autoscaling/capacity");
  const clusterStats = await request(baseUrl(), "/_cluster/stats");
  assert.ok(defaultCapacity.body.policies["default-policy"].current_nodes.length > 0);
  const current = defaultCapacity.body.policies["default-policy"].current_capacity;
  const expectedNodeResources = {
    storage: clusterStats.body.nodes.fs.total_in_bytes,
    memory: clusterStats.body.nodes.os.mem.total_in_bytes,
    processors: clusterStats.body.nodes.os.available_processors,
  };
  assert.deepEqual(current.total, expectedNodeResources);
  assert.deepEqual(current.node, expectedNodeResources);
  assert.ok(defaultCapacity.body.policies["default-policy"].deciders.reactive_storage);
  const deciderUpdate = await request(baseUrl(), "/_autoscaling/policy/default-policy", "PUT", {
    deciders: { fixed: { memory: "1024b" } },
  });
  assert.equal(deciderUpdate.status, 200, JSON.stringify(deciderUpdate.body));
  assert.deepEqual((await request(baseUrl(), "/_autoscaling/policy/default-policy")).body, {
    roles: ["data"],
    deciders: { fixed: { memory: "1024b" } },
  });

  const missing = await request(baseUrl(), "/_autoscaling/policy/does_not_exist");
  assert.equal(missing.status, 404);
  assert.equal(missing.body.error.reason, "autoscaling policy with name [does_not_exist] does not exist");
  const missingDelete = await request(baseUrl(), "/_autoscaling/policy/does_not_exist", "DELETE");
  assert.equal(missingDelete.status, 404);

  const wildcardDelete = await request(baseUrl(), "/_autoscaling/policy/default-*", "DELETE");
  assert.equal(wildcardDelete.status, 200, JSON.stringify(wildcardDelete.body));
  const emptyWildcardDelete = await request(baseUrl(), "/_autoscaling/policy/no-matching-*", "DELETE");
  assert.equal(emptyWildcardDelete.status, 200, JSON.stringify(emptyWildcardDelete.body));

  const persisted = await request(baseUrl(), "/_autoscaling/policy/fixed-policy", "PUT", { roles: ["master"] });
  assert.equal(persisted.status, 200, JSON.stringify(persisted.body));
  await close(server);
  server = await startServer(dataPath, "autoscaling-local-test");
  const recovered = await request(baseUrl(), "/_autoscaling/policy/fixed-policy");
  assert.deepEqual(recovered.body, {
    roles: ["master"],
    deciders: { fixed: { storage: "1337b", memory: "7331b", processors: 2, nodes: 10 } },
  });
});

test("autoscaling APIs require the manage_autoscaling cluster privilege", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-autoscaling-auth-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "autoscaling-auth-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    httpTls: false,
    elasticPassword: "test-password",
  });
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const adminAuthorization = `Basic ${Buffer.from("elastic:test-password").toString("base64")}`;
  const createdRole = await fetch(`${baseUrl}/_security/role/no-autoscaling`, {
    method: "PUT",
    headers: { authorization: adminAuthorization, "content-type": "application/json" },
    body: JSON.stringify({ cluster: [], indices: [] }),
  });
  assert.equal(createdRole.status, 200, await createdRole.text());
  const createdUser = await fetch(`${baseUrl}/_security/user/autoscaling-reader`, {
    method: "PUT",
    headers: { authorization: adminAuthorization, "content-type": "application/json" },
    body: JSON.stringify({ password: "reader-password", roles: ["no-autoscaling"] }),
  });
  assert.equal(createdUser.status, 200, await createdUser.text());
  const denied = await fetch(`${baseUrl}/_autoscaling/capacity`, {
    headers: { authorization: `Basic ${Buffer.from("autoscaling-reader:reader-password").toString("base64")}` },
  });
  assert.equal(denied.status, 403);
  const body = await denied.json();
  assert.match(body.error.reason, /manage_autoscaling/u);
});
