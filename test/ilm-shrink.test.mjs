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

async function runIlm(engine, iterations = 12) {
  for (let iteration = 0; iteration < iterations; iteration += 1) await engine.runIlmIteration();
}

test("ILM shrink replaces a rolled-over data stream backing index and preserves lifecycle state", async (t) => {
  const engine = await createEngine(t, "ilm-shrink-stream");
  const policy = "stream-shrink-policy";
  await engine.putIlmPolicy(policy, {
    phases: { hot: { actions: {
      rollover: { max_docs: 1 },
      shrink: { number_of_shards: 1 },
    } } },
  });
  await engine.putIndexTemplate("stream-shrink-template", {
    index_patterns: ["ilm-shrink-stream"],
    data_stream: {},
    template: {
      settings: { "index.number_of_shards": 4, "index.lifecycle.name": policy },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        message: { type: "keyword" },
      } },
    },
  });

  const stream = await engine.createDataStream("ilm-shrink-stream");
  const sourceIndex = stream.indices[0];
  const originalCreatedAt = engine.getIndex(sourceIndex).createdAt;
  await engine.indexDocument(stream.name, "one", { "@timestamp": new Date().toISOString(), message: "retained" });

  await runIlm(engine);

  const targetIndex = engine.getDataStreams(stream.name)[0].indices.find((name) => name.startsWith("shrink-"));
  assert.ok(targetIndex);
  assert.equal(engine.getDataStreams(stream.name)[0].indices.includes(sourceIndex), false);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  const target = engine.getIndex(targetIndex);
  assert.equal(engine.shardCount(targetIndex), 1);
  assert.equal(target.createdAt, originalCreatedAt);
  assert.equal(target.settings["index.blocks.write"], true);
  assert.equal(target.ilm?.action, "complete");
  await engine.refresh(targetIndex);
  assert.equal(engine.search(targetIndex, { size: 10 }).hits.hits.length, 1);
});

test("ILM shrink transfers rollover aliases and honors allow_write_after_shrink", async (t) => {
  const engine = await createEngine(t, "ilm-shrink-alias");
  const alias = "ilm-shrink-write";
  const policy = "alias-shrink-policy";
  await engine.putIlmPolicy(policy, {
    phases: { hot: { actions: {
      rollover: { max_docs: 1 },
      shrink: { number_of_shards: 1, allow_write_after_shrink: true },
    } } },
  });
  await engine.putIndexTemplate("alias-shrink-template", {
    index_patterns: ["ilm-shrink-alias-*"],
    template: {
      settings: {
        "index.number_of_shards": 3,
        "index.lifecycle.name": policy,
        "index.lifecycle.rollover_alias": alias,
      },
      mappings: { properties: { message: { type: "keyword" } } },
      aliases: { [alias]: { is_write_index: true } },
    },
  });

  const sourceIndex = "ilm-shrink-alias-000001";
  await engine.createIndex(sourceIndex);
  await engine.indexDocument(sourceIndex, "one", { message: "retained" });

  await runIlm(engine);

  const targetIndex = engine.listIndices(alias).find((index) => index.name.startsWith("shrink-"))?.name;
  assert.ok(targetIndex);
  assert.throws(() => engine.getIndex(sourceIndex), /no such index/);
  const target = engine.getIndex(targetIndex);
  assert.equal(engine.shardCount(targetIndex), 1);
  assert.equal(target.aliases[alias].is_write_index, false);
  assert.equal(target.settings["index.blocks.write"], undefined);
  assert.equal(target.ilm?.action, "complete");
  const writeIndex = engine.listIndices(alias).find((index) => index.aliases[alias]?.is_write_index === true);
  assert.ok(writeIndex);
  assert.notEqual(writeIndex.name, targetIndex);
  await engine.refresh(targetIndex);
  assert.equal(engine.search(alias, { size: 10 }).hits.hits.length, 1);
});

test("ILM shrink derives a compatible shard count from max_primary_shard_size", async (t) => {
  const engine = await createEngine(t, "ilm-shrink-size");
  await engine.putIlmPolicy("size-shrink-policy", {
    phases: { warm: { actions: { shrink: { max_primary_shard_size: "1gb" } } } },
  });
  await engine.createIndex("ilm-shrink-size-index", {
    settings: {
      "index.number_of_shards": 8,
      "index.lifecycle.name": "size-shrink-policy",
    },
  });
  await engine.indexDocument("ilm-shrink-size-index", "one", { message: "retained" });

  await runIlm(engine);

  const targetIndex = engine.listIndices().find((index) => index.name.startsWith("shrink-"))?.name;
  assert.ok(targetIndex);
  assert.equal(engine.shardCount(targetIndex), 1);
  assert.equal(engine.getIndex(targetIndex).settings["index.blocks.write"], true);
  assert.equal(engine.getIndex(targetIndex).ilm?.action, "complete");
  await engine.refresh(targetIndex);
  assert.equal(engine.search(targetIndex, { size: 10 }).hits.hits.length, 1);
});

test("ILM shrink waits for shard preparation and clears its temporary allocation settings", async (t) => {
  const engine = await createEngine(t, "ilm-shrink-allocation");
  await engine.putIlmPolicy("allocation-shrink-policy", {
    phases: { warm: { actions: {
      migrate: { enabled: false },
      shrink: { number_of_shards: 1 },
    } } },
  });
  await engine.createIndex("ilm-shrink-allocation-index", {
    settings: {
      "index.number_of_shards": 4,
      "index.lifecycle.name": "allocation-shrink-policy",
    },
  });
  let preparationAttempts = 0;
  let sourceWasReadOnly = false;
  engine.setIlmShrinkPrepareHandler(async (indexName) => {
    preparationAttempts += 1;
    sourceWasReadOnly = engine.getIndex(indexName).settings["index.blocks.write"] === true;
    return preparationAttempts > 1;
  });

  await runIlm(engine);

  const target = engine.listIndices().find((index) => index.name.startsWith("shrink-"));
  assert.ok(target);
  assert.equal(preparationAttempts, 2);
  assert.equal(sourceWasReadOnly, true);
  assert.equal(target.settings["index.routing.allocation.require._id"], undefined);
  assert.equal(target.settings["index.routing.allocation.total_shards_per_node"], undefined);
  assert.equal(target.ilm?.action, "complete");
});

test("ILM validates shrink phases and action options", async (t) => {
  const engine = await createEngine(t, "ilm-shrink-validation");
  const policy = (phase, action) => ({ phases: { [phase]: { actions: { shrink: action } } } });

  await assert.rejects(engine.putIlmPolicy("shrink-delete-phase", policy("delete", { number_of_shards: 1 })), /only allowed in the \[hot\] or \[warm\] phase/);
  await assert.rejects(engine.putIlmPolicy("shrink-hot-without-rollover", policy("hot", { number_of_shards: 1 })), /requires a \[rollover\] action/);
  await assert.rejects(engine.putIlmPolicy("shrink-missing-size", policy("warm", {})), /requires \[number_of_shards\] or \[max_primary_shard_size\]/);
  await assert.rejects(engine.putIlmPolicy("shrink-both-size-options", policy("warm", { number_of_shards: 1, max_primary_shard_size: "1gb" })), /cannot set both/);
  await assert.rejects(engine.putIlmPolicy("shrink-invalid-number", policy("warm", { number_of_shards: 0 })), /positive integer/);
  await assert.rejects(engine.putIlmPolicy("shrink-invalid-size", policy("warm", { max_primary_shard_size: "0gb" })), /positive byte size/);
  await assert.rejects(engine.putIlmPolicy("shrink-invalid-write-option", policy("warm", { number_of_shards: 1, allow_write_after_shrink: "true" })), /must be a boolean/);
  await assert.rejects(engine.putIlmPolicy("shrink-unknown-option", policy("warm", { number_of_shards: 1, target_index: "other" })), /unsupported option \[target_index\]/);
});
