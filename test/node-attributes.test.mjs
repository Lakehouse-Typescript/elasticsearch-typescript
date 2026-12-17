import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { loadNodeAttributes, parseNodeAttributes } from "../dist/core/node-attributes.js";

test("node attributes load from nested and flattened Elasticsearch YAML settings", () => {
  assert.deepEqual(parseNodeAttributes({
    node: { attr: { zone: "west", enabled: true } },
    "node.attr.rack": 4,
    "node.name": "search-a",
  }), { zone: "west", rack: "4", enabled: "true" });
});

test("node attribute configuration rejects structured values", () => {
  assert.throws(() => parseNodeAttributes({ node: { attr: { zone: ["west", "east"] } } }), /node\.attr\.zone/);
  assert.throws(() => parseNodeAttributes({ node: { attr: "west" } }), /\[node\.attr\]/);
});

test("node attribute loader reads elasticsearch.yml and defaults to no attributes", async (t) => {
  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-node-attributes-"));
  t.after(() => rm(configPath, { recursive: true, force: true }));

  assert.deepEqual(await loadNodeAttributes(configPath), {});
  await mkdir(configPath, { recursive: true });
  await writeFile(join(configPath, "elasticsearch.yml"), "node:\n  attr:\n    zone: west\n    rack: rack-1\n", "utf8");
  assert.deepEqual(await loadNodeAttributes(configPath), { zone: "west", rack: "rack-1" });
});
