import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/index.js";

test("ILM forcemerge merges to the requested segment count and applies best compression", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ilm-forcemerge-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, "ilm-forcemerge-test", undefined, configPath);

  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.putIlmPolicy("merge-warm", {
    phases: {
      warm: {
        min_age: "0ms",
        actions: { forcemerge: { max_num_segments: 1, index_codec: "best_compression" } },
      },
    },
  });
  const index = "ilm-forcemerge-index";
  await engine.createIndex(index, { settings: { "index.lifecycle.name": "merge-warm" } });
  for (let document = 0; document < 3; document += 1) {
    await engine.indexDocument(index, `doc-${document}`, { value: document });
    await engine.refresh(index);
  }
  assert.equal(engine.getIndexSegments(index, 0).searchCount, 3);

  for (let iteration = 0; iteration < 4; iteration += 1) await engine.runIlmIteration();

  assert.equal(engine.getIndexSegments(index, 0).searchCount, 1);
  assert.equal(engine.getIndex(index).settings["index.codec"], "best_compression");
  const commit = await engine.getCcrLocalShardCommit(index, 0);
  const storedFields = commit.files.find((file) => file.name === "_0.fdt");
  assert.ok(storedFields?.content.includes(Buffer.from("ZstdStoredFields814")));
});

test("ILM validates forcemerge phase, rollover, segment, and codec options", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ilm-forcemerge-invalid-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, "ilm-forcemerge-invalid-test", undefined, configPath);

  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await assert.rejects(
    engine.putIlmPolicy("cold-forcemerge", { phases: { cold: { actions: { forcemerge: { max_num_segments: 1 } } } } }),
    /only allowed in the \[hot\] or \[warm\] phase/,
  );
  await assert.rejects(
    engine.putIlmPolicy("hot-forcemerge-without-rollover", { phases: { hot: { actions: { forcemerge: { max_num_segments: 1 } } } } }),
    /requires a \[rollover\] action/,
  );
  await assert.rejects(
    engine.putIlmPolicy("invalid-segment-count", { phases: { warm: { actions: { forcemerge: { max_num_segments: 0 } } } } }),
    /max_num_segments.*positive integer/,
  );
  await assert.rejects(
    engine.putIlmPolicy("invalid-codec", { phases: { warm: { actions: { forcemerge: { max_num_segments: 1, index_codec: "default" } } } } }),
    /index_codec.*best_compression/,
  );
});
