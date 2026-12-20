import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { planShardAllocations } from "../dist/core/allocation.js";
import {
  DEFAULT_INDEX_PRIORITY,
  indexRecoveryPriority,
  validateIndexAllocationControlSettings,
  validateIndexPriorityValue,
} from "../dist/core/allocation-controls.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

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

function metadata(name, createdAt, priority) {
  return {
    name,
    uuid: `${name}-uuid`,
    createdAt,
    state: "open",
    settings: {
      "index.number_of_shards": 1,
      "index.number_of_replicas": 0,
      ...(priority === undefined ? {} : { "index.priority": priority }),
    },
    mappings: { dynamic: true, properties: {} },
    aliases: {},
  };
}

function firstAllocatedIndex(indices) {
  const node = dataNode("node-a");
  const plan = planShardAllocations(indices, [node], [], {
    "cluster.routing.allocation.total_shards_per_node": 1,
  }, [node], false);
  const allocated = [...plan].find(([, shards]) => shards.get(0)?.[0]?.state === "STARTED");
  return { allocatedIndex: allocated?.[0], plan };
}

test("index recovery priority defaults to one and validates integer values", () => {
  const defaultIndex = metadata("default", "2026-01-01T00:00:00.000Z");
  assert.equal(DEFAULT_INDEX_PRIORITY, 1);
  assert.equal(indexRecoveryPriority(defaultIndex), 1);
  assert.equal(validateIndexPriorityValue(10), 10);
  assert.equal(validateIndexPriorityValue("-2"), -2);
  validateIndexAllocationControlSettings({ index: { priority: "3" } });
  assert.throws(() => validateIndexAllocationControlSettings({ "index.priority": 1.5 }), /must be an integer/);
  assert.throws(() => validateIndexAllocationControlSettings({ "index.priority": "high" }), /must be an integer/);
});

test("unassigned indices recover by priority, creation date, and descending name", () => {
  const cases = [
    {
      indices: [
        metadata("new-low-priority", "2026-03-01T00:00:00.000Z", 1),
        metadata("old-high-priority", "2026-01-01T00:00:00.000Z", 9),
      ],
      winner: "old-high-priority",
    },
    {
      indices: [
        metadata("older", "2026-01-01T00:00:00.000Z", 2),
        metadata("newer", "2026-02-01T00:00:00.000Z", 2),
      ],
      winner: "newer",
    },
    {
      indices: [
        metadata("alpha", "2026-02-01T00:00:00.000Z", 2),
        metadata("zeta", "2026-02-01T00:00:00.000Z", 2),
      ],
      winner: "zeta",
    },
  ];

  for (const { indices, winner } of cases) {
    const { allocatedIndex, plan } = firstAllocatedIndex(indices);
    assert.equal(allocatedIndex, winner);
    assert.deepEqual([...plan.keys()], indices.map(({ name }) => name).sort());
  }
});

test("index priority updates dynamically and rejects non-integer values", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-priority-"));
  const configPath = join(dataPath, "config");
  const engine = await ElasticsearchEngine.open(dataPath, "allocation-priority-test", undefined, configPath);
  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.createIndex("priority-a", { settings: { number_of_shards: 1, number_of_replicas: 0 } });
  await engine.createIndex("priority-z", { settings: { number_of_shards: 1, number_of_replicas: 0 } });
  await engine.putSettings("priority-z", { priority: 10 });
  await assert.rejects(() => engine.putSettings("priority-z", { priority: 1.5 }), /must be an integer/);

  const { allocatedIndex } = firstAllocatedIndex(engine.listIndices());
  assert.equal(allocatedIndex, "priority-z");
  assert.equal(engine.getIndex("priority-z").settings["index.priority"], 10);
});
