import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/index.js";

async function createEngine(t, name) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-" + name + "-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, name + "-test", undefined, configPath);
  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });
  return engine;
}

function timestampAtCurrentHour(offsetMinutes) {
  const currentHour = Math.floor(Date.now() / 3_600_000) * 3_600_000;
  return new Date(currentHour + offsetMinutes * 60_000).toISOString();
}

function timeSeriesTemplate(policy, indexPattern, options = {}) {
  return {
    index_patterns: [indexPattern],
    priority: 500,
    ...(options.dataStream ? { data_stream: {} } : {}),
    template: {
      settings: {
        "index.mode": "time_series",
        "index.routing_path": ["host"],
        "index.lifecycle.name": policy,
        ...(options.rolloverAlias ? { "index.lifecycle.rollover_alias": options.rolloverAlias } : {}),
      },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword", time_series_dimension: true },
        cpu: { type: "double", time_series_metric: "gauge" },
      } },
      ...(options.rolloverAlias
        ? { aliases: { [options.rolloverAlias]: { is_write_index: true } } }
        : {}),
    },
  };
}

async function runIlm(engine, iterations = 10) {
  for (let iteration = 0; iteration < iterations; iteration += 1) await engine.runIlmIteration();
}

test("ILM downsamples a rolled-over time-series data stream index and advances lifecycle state", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-stream");
  await engine.putIlmPolicy("stream-downsample-policy", {
    phases: { hot: { actions: {
      downsample: { fixed_interval: "1h", sampling_method: "aggregate", force_merge_index: true },
      rollover: { max_docs: 1 },
    } } },
  });
  await engine.putIndexTemplate(
    "stream-downsample-template",
    timeSeriesTemplate("stream-downsample-policy", "ilm-downsample-stream*", { dataStream: true }),
  );
  const streamName = "ilm-downsample-stream";
  const stream = await engine.createDataStream(streamName);
  const sourceIndex = stream.indices[0];
  await engine.indexDocument(streamName, "first", {
    "@timestamp": timestampAtCurrentHour(5),
    host: "node-a",
    cpu: 10,
  });
  await engine.indexDocument(streamName, "second", {
    "@timestamp": timestampAtCurrentHour(15),
    host: "node-a",
    cpu: 20,
  });

  await runIlm(engine);

  const targetIndex = "downsample-1h-" + sourceIndex;
  const updatedStream = engine.getDataStreams(streamName)[0];
  assert.ok(updatedStream.indices.includes(targetIndex));
  assert.equal(updatedStream.indices.includes(sourceIndex), false);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  const target = engine.getIndex(targetIndex);
  assert.equal(target.downsample.fixed_interval, "1h");
  assert.equal(target.downsample.sampling_method, "aggregate");
  assert.equal(target.downsample.origin_index_name, sourceIndex);
  assert.equal(target.settings["index.blocks.write"], true);
  assert.equal(target.settings["index.hidden"], true);
  assert.equal(target.ilm?.action, "complete");
  assert.equal(engine.getIndexSegments(targetIndex, 0).committedCount, 1);
  await engine.refresh(targetIndex);
  assert.equal(engine.search(targetIndex, { size: 10 }).hits.hits.length, 1);
  assert.equal(engine.getIndexSegments(targetIndex, 0).searchCount, 1);
});

test("ILM replaces a rolled-over alias index with its downsampled index", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-alias");
  const alias = "ilm-downsample-write";
  await engine.putIlmPolicy("alias-downsample-policy", {
    phases: { hot: { actions: {
      rollover: { max_docs: 1 },
      downsample: { fixed_interval: "1h" },
    } } },
  });
  await engine.putIndexTemplate(
    "alias-downsample-template",
    timeSeriesTemplate("alias-downsample-policy", "ilm-downsample-alias-*", { rolloverAlias: alias }),
  );
  const sourceIndex = "ilm-downsample-alias-000001";
  await engine.createIndex(sourceIndex);
  await engine.indexDocument(sourceIndex, "first", {
    "@timestamp": timestampAtCurrentHour(5),
    host: "node-a",
    cpu: 10,
  });
  await engine.indexDocument(sourceIndex, "second", {
    "@timestamp": timestampAtCurrentHour(15),
    host: "node-a",
    cpu: 20,
  });

  await runIlm(engine);

  const targetIndex = "downsample-1h-" + sourceIndex;
  const target = engine.getIndex(targetIndex);
  assert.equal(target.aliases[alias].is_write_index, false);
  assert.equal(target.settings["index.hidden"], undefined);
  assert.equal(target.ilm?.action, "complete");
  assert.equal(target.downsample.sampling_method, "aggregate");
  assert.equal(engine.getIndexSegments(targetIndex, 0).committedCount, 0);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  const currentWriteIndex = engine.listIndices(alias).find((index) => index.aliases[alias]?.is_write_index === true);
  assert.ok(currentWriteIndex);
  assert.notEqual(currentWriteIndex.name, targetIndex);
  await engine.refresh(targetIndex);
  assert.equal(engine.search(alias, { size: 10 }).hits.hits.length, 1);
});

test("ILM waits for a time-series end time before making the source read-only", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-end-time");
  await engine.putIlmPolicy("end-time-downsample-policy", {
    phases: { hot: { actions: {
      rollover: { max_docs: 1 },
      downsample: { fixed_interval: "1h" },
    } } },
  });
  await engine.putIndexTemplate(
    "end-time-downsample-template",
    timeSeriesTemplate("end-time-downsample-policy", "ilm-downsample-end-time*", { dataStream: true }),
  );
  const streamName = "ilm-downsample-end-time";
  const sourceIndex = (await engine.createDataStream(streamName)).indices[0];
  await engine.indexDocument(streamName, "first", {
    "@timestamp": timestampAtCurrentHour(5),
    host: "node-a",
    cpu: 10,
  });
  await engine.indexDocument(streamName, "second", {
    "@timestamp": timestampAtCurrentHour(15),
    host: "node-a",
    cpu: 20,
  });
  await runIlm(engine, 3);

  await engine.putSettings(sourceIndex, {
    "index.time_series.end_time": new Date(Date.now() + 60_000).toISOString(),
  });
  await engine.runIlmIteration();
  assert.equal(engine.getIndex(sourceIndex).ilm?.action, "downsample");
  assert.equal(engine.getIndex(sourceIndex).settings["index.blocks.write"], undefined);

  await engine.putSettings(sourceIndex, {
    "index.time_series.end_time": new Date(Date.now() - 60_000).toISOString(),
  });
  await engine.runIlmIteration();
  assert.equal(engine.getDataStreams(streamName)[0].indices.includes(sourceIndex), false);
  assert.ok(engine.getIndex("downsample-1h-" + sourceIndex));
});

test("ILM unfollows a CCR index before downsampling when the lifecycle handler is configured", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-ccr");
  await engine.putIlmPolicy("ccr-downsample-policy", {
    phases: { warm: { actions: { downsample: { fixed_interval: "1h" } } } },
  });
  const sourceIndex = "ilm-downsample-ccr-index";
  await engine.createCcrFollowerIndex(sourceIndex, {
    settings: {
      "index.mode": "time_series",
      "index.routing_path": ["host"],
      "index.lifecycle.name": "ccr-downsample-policy",
    },
    mappings: { properties: {
      "@timestamp": { type: "date" },
      host: { type: "keyword", time_series_dimension: true },
      cpu: { type: "double", time_series_metric: "gauge" },
    } },
  }, {
    followerIndex: sourceIndex,
    remoteCluster: "remote",
    leaderIndex: "leader-metrics",
    leaderIndexUuid: "leader-uuid",
    status: "active",
    options: {},
    settingsOverrides: {},
    mappingVersion: 1,
    settingsVersion: 1,
    aliasesVersion: 1,
    shards: [],
    createdAt: Date.now(),
  });
  const unfollowed = [];
  engine.setIlmCcrUnfollowHandler(async (indexName) => {
    unfollowed.push(indexName);
    const follower = engine.getCcrFollowerRecord(indexName);
    await engine.putCcrFollowerRecord({ ...follower, status: "paused" });
    await engine.closeIndex(indexName);
    await engine.unfollowCcrIndex(indexName);
    await engine.openIndex(indexName);
  });

  await runIlm(engine, 5);

  assert.deepEqual(unfollowed, [sourceIndex]);
  assert.throws(() => engine.getCcrFollowerRecord(sourceIndex), /is not a cross-cluster replication follower/);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  assert.equal(engine.getIndex("downsample-1h-" + sourceIndex).downsample.fixed_interval, "1h");
});

test("ILM unfollows a CCR index before hot-phase rollover", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-ccr-rollover");
  const alias = "ilm-downsample-ccr-write";
  await engine.putIlmPolicy("ccr-rollover-policy", {
    phases: { hot: { actions: {
      downsample: { fixed_interval: "1h" },
      rollover: {},
    } } },
  });
  await engine.putIndexTemplate("ccr-rollover-template", {
    index_patterns: ["ilm-downsample-ccr-rollover-*"],
    priority: 500,
    template: {
      settings: {
        "index.mode": "time_series",
        "index.routing_path": ["host"],
        "index.lifecycle.name": "ccr-rollover-policy",
        "index.lifecycle.rollover_alias": alias,
      },
      aliases: { [alias]: { is_write_index: true } },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword", time_series_dimension: true },
        cpu: { type: "double", time_series_metric: "gauge" },
      } },
    },
  });
  const sourceIndex = "ilm-downsample-ccr-rollover-000001";
  await engine.createCcrFollowerIndex(sourceIndex, {}, {
    followerIndex: sourceIndex,
    remoteCluster: "remote",
    leaderIndex: "leader-metrics",
    leaderIndexUuid: "leader-uuid",
    status: "active",
    options: {},
    settingsOverrides: {},
    mappingVersion: 1,
    settingsVersion: 1,
    aliasesVersion: 1,
    shards: [],
    createdAt: Date.now(),
  });
  const unfollowed = [];
  engine.setIlmCcrUnfollowHandler(async (indexName) => {
    unfollowed.push(indexName);
    const follower = engine.getCcrFollowerRecord(indexName);
    await engine.putCcrFollowerRecord({ ...follower, status: "paused" });
    await engine.closeIndex(indexName);
    await engine.unfollowCcrIndex(indexName);
    await engine.openIndex(indexName);
  });

  await runIlm(engine, 6);

  assert.deepEqual(unfollowed, [sourceIndex]);
  assert.throws(() => engine.getCcrFollowerRecord(sourceIndex), /is not a cross-cluster replication follower/);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  const target = engine.getIndex("downsample-1h-" + sourceIndex);
  assert.equal(target.aliases[alias].is_write_index, false);
  const currentWriteIndex = engine.listIndices(alias).find((index) => index.aliases[alias]?.is_write_index === true);
  assert.equal(currentWriteIndex?.name, "ilm-downsample-ccr-rollover-000002");
});

test("ILM validates downsample phases and 9.6 action options", async (t) => {
  const engine = await createEngine(t, "ilm-downsample-invalid");
  const policy = (phase, action) => ({ phases: { [phase]: { actions: { downsample: action } } } });

  await assert.rejects(
    engine.putIlmPolicy("downsample-wrong-phase", policy("frozen", { fixed_interval: "1h" })),
    /only allowed in the \[hot\], \[warm\], or \[cold\] phase/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-hot-without-rollover", policy("hot", { fixed_interval: "1h" })),
    /requires a \[rollover\] action/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-missing-interval", policy("warm", {})),
    /fixed_interval/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-invalid-interval", policy("warm", { fixed_interval: "0s" })),
    /positive whole-millisecond interval/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-invalid-timeout", policy("warm", { fixed_interval: "1h", wait_timeout: "tomorrow" })),
    /wait_timeout/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-invalid-force-merge", policy("warm", { fixed_interval: "1h", force_merge_index: "true" })),
    /force_merge_index.*boolean/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-invalid-sampling", policy("warm", { fixed_interval: "1h", sampling_method: "average" })),
    /sampling_method.*aggregate.*last_value/,
  );
  await assert.rejects(
    engine.putIlmPolicy("downsample-unsupported-option", policy("warm", { fixed_interval: "1h", target_index: "other" })),
    /unsupported option \[target_index\]/,
  );
  await engine.putIlmPolicy("downsample-9-6-options", {
    phases: { cold: { actions: {
      downsample: { fixed_interval: "1h", wait_timeout: "1d", sampling_method: "last_value", force_merge_index: false },
    } } },
  });
});
