import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

const MAX_VALUES = 100;
const MAX_CHARS = 1024 * 1024;

test("Painless runtime fields enforce Elasticsearch 9.6 emission limits", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-runtime-output-limits-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "runtime-output-limits-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", { settings: { number_of_replicas: 0 } });
    await engine.indexDocument("events", "one", { marker: "present" });

    const manyEmits = (count) => Array.from({ length: count }, (_, value) => `emit(${value});`).join("\n");
    const searchWithRuntimeField = (name, definition) => engine.search("events", {
      runtime_mappings: { [name]: definition },
      query: { match_all: {} },
    });

    assert.doesNotThrow(() => searchWithRuntimeField("within_limit", {
      type: "long",
      script: { source: manyEmits(MAX_VALUES) },
    }));
    assert.throws(() => searchWithRuntimeField("over_limit", {
      type: "long",
      script: { source: manyEmits(MAX_VALUES + 1) },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, /Runtime field \[over_limit\] is emitting \[101\] values while the maximum number of values allowed is \[100\]/u);
      return true;
    });

    assert.doesNotThrow(() => searchWithRuntimeField("within_chars", {
      type: "keyword",
      script: { source: "emit(params.payload);", params: { payload: "x".repeat(MAX_CHARS) } },
    }));
    assert.throws(() => searchWithRuntimeField("over_chars", {
      type: "keyword",
      script: {
        source: "emit(params.first); emit(params.second);",
        params: { first: "x".repeat(MAX_CHARS / 2), second: "x".repeat(MAX_CHARS / 2 + 1) },
      },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, /Runtime field \[over_chars\] is emitting \[1048577\] characters while the maximum number of values allowed is \[1048576\]/u);
      return true;
    });

    assert.doesNotThrow(() => searchWithRuntimeField("boolean_values", {
      type: "boolean",
      script: { source: manyEmits(MAX_VALUES + 1).replaceAll(/emit\((\d+)\);/gu, "emit(true);") },
    }));

    assert.throws(() => searchWithRuntimeField("composite_values", {
      type: "composite",
      script: { source: manyEmits(MAX_VALUES + 1).replaceAll(/emit\((\d+)\);/gu, "emit('value', 1);") },
    }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, /Runtime field \[composite_values\] is emitting \[101\] values while the maximum number of values allowed is \[100\]/u);
      return true;
    });
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
