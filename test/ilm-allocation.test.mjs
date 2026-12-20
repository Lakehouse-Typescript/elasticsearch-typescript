import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/index.js";

test("ILM allocate updates replicas and allocation settings in warm and cold phases", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ilm-allocation-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, "ilm-allocation-test", undefined, configPath);

  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.putIlmPolicy("warm-allocation", {
    phases: {
      warm: {
        min_age: "0ms",
        actions: {
          allocate: {
            number_of_replicas: 2,
            total_shards_per_node: 3,
            include: { box_type: "warm,cold" },
            exclude: { rack: "rack-2" },
            require: { storage: "ssd" },
          },
        },
      },
    },
  });
  await engine.createIndex("ilm-warm-allocation", {
    settings: {
      "index.lifecycle.name": "warm-allocation",
      "index.auto_expand_replicas": "0-1",
    },
  });

  await engine.runIlmIteration();
  await engine.runIlmIteration();
  await engine.runIlmIteration();
  await engine.runIlmIteration();

  const settings = engine.getIndex("ilm-warm-allocation").settings;
  assert.equal(settings["index.number_of_replicas"], 2);
  assert.equal(Object.hasOwn(settings, "index.auto_expand_replicas"), false);
  assert.equal(settings["index.routing.allocation.total_shards_per_node"], 3);
  assert.equal(settings["index.routing.allocation.include.box_type"], "warm,cold");
  assert.equal(settings["index.routing.allocation.exclude.rack"], "rack-2");
  assert.equal(settings["index.routing.allocation.require.storage"], "ssd");
  assert.equal(settings["index.routing.allocation.include._tier_preference"], "data_warm,data_hot");

  const coldIndex = "ilm-cold-allocation";
  await engine.putIlmPolicy("cold-allocation", {
    phases: {
      cold: {
        actions: { allocate: { require: { box_type: "cold" } } },
      },
    },
  });
  await engine.createIndex(coldIndex, { settings: { "index.lifecycle.name": "cold-allocation" } });
  await engine.runIlmIteration();
  await engine.runIlmIteration();
  await engine.runIlmIteration();
  await engine.runIlmIteration();
  assert.equal(engine.getIndex(coldIndex).settings["index.routing.allocation.require.box_type"], "cold");
  assert.equal(engine.getIndex(coldIndex).settings["index.routing.allocation.include._tier_preference"], "data_cold,data_warm,data_hot");

  await engine.putIlmPolicy("disabled-migration", {
    phases: {
      warm: { actions: { migrate: { enabled: false }, allocate: { include: { rack_id: "one" } } } },
    },
  });
  await engine.createIndex("ilm-disabled-migration", { settings: { "index.lifecycle.name": "disabled-migration" } });
  for (let iteration = 0; iteration < 4; iteration += 1) await engine.runIlmIteration();
  assert.equal(engine.getIndex("ilm-disabled-migration").settings["index.routing.allocation.include._tier_preference"], "data_content");
});

test("ILM rejects allocate actions with unsupported phases or invalid options", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ilm-allocation-invalid-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, "ilm-allocation-invalid-test", undefined, configPath);

  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await assert.rejects(
    engine.putIlmPolicy("hot-allocation", { phases: { hot: { actions: { allocate: { number_of_replicas: 1 } } } } }),
    /only allowed in the \[warm\] or \[cold\] phase/,
  );
  await assert.rejects(
    engine.putIlmPolicy("empty-allocation", { phases: { warm: { actions: { allocate: { total_shards_per_node: 2 } } } } }),
    /requires \[number_of_replicas\] or at least one non-empty allocation filter/,
  );
  await assert.rejects(
    engine.putIlmPolicy("invalid-replicas", { phases: { warm: { actions: { allocate: { number_of_replicas: -1 } } } } }),
    /number_of_replicas.*non-negative integer/,
  );
  await assert.rejects(
    engine.putIlmPolicy("invalid-filter", { phases: { warm: { actions: { allocate: { require: { box_type: 2 } } } } } }),
    /must map node attributes to strings/,
  );
  await assert.rejects(
    engine.putIlmPolicy("unsupported-option", { phases: { warm: { actions: { allocate: { data_tier: "data_warm", number_of_replicas: 1 } } } } }),
    /unsupported option \[data_tier\]/,
  );
  await assert.rejects(
    engine.putIlmPolicy("hot-migration", { phases: { hot: { actions: { migrate: {} } } } }),
    /only allowed in the \[warm\] or \[cold\] phase/,
  );
  await assert.rejects(
    engine.putIlmPolicy("invalid-migration", { phases: { warm: { actions: { migrate: { enabled: "false" } } } } }),
    /migrate.enabled.*boolean/,
  );
  await assert.rejects(
    engine.putIlmPolicy("legacy-migration-option", { phases: { warm: { actions: { migrate: { data_tier: "data_warm" } } } } }),
    /unsupported option \[data_tier\]/,
  );
});
