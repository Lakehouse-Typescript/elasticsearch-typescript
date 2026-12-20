import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { availableParallelism, tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Worker } from "node:worker_threads";

import { ElasticsearchEngine, vectorMergeWorkerLimit } from "../dist/core/engine.js";

test("background Disk-BBQ merges run concurrently across independent shards", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-vector-merge-pool-"));
  const engine = await ElasticsearchEngine.open(dataPath, "vector-merge-pool", undefined, join(dataPath, "config"));
  const indexNames = Array.from({ length: 4 }, (_, position) => `vector-shard-${position}`);
  const expectedConcurrency = Math.min(indexNames.length, vectorMergeWorkerLimit(availableParallelism()));
  const originalPostMessage = Worker.prototype.postMessage;
  const activeWorkers = new Set();
  const startedShardPrefixes = new Set();
  const workerStarts = [];
  const pendingWorkerMessages = [];
  let maximumConcurrentMerges = 0;
  Worker.prototype.postMessage = function (...args) {
    const [request] = args;
    if (request && typeof request === "object" && Array.isArray(request.documents)
      && request.mappings && request.diskBbqMergeProfiles) {
      const prefix = request.documents[0]?.id?.split("-")[0];
      if (prefix) startedShardPrefixes.add(prefix);
      activeWorkers.add(this);
      workerStarts.push({ threadId: this.threadId, active: activeWorkers.size, prefix });
      maximumConcurrentMerges = Math.max(maximumConcurrentMerges, activeWorkers.size);
      this.once("message", () => activeWorkers.delete(this));
      pendingWorkerMessages.push({ worker: this, args });
      if (pendingWorkerMessages.length >= expectedConcurrency || startedShardPrefixes.size === indexNames.length) {
        for (const pending of pendingWorkerMessages.splice(0)) {
          originalPostMessage.apply(pending.worker, pending.args);
        }
      }
      return;
    }
    return originalPostMessage.apply(this, args);
  };

  try {
    await engine.startTrialLicense(true, "enterprise");
    for (const indexName of indexNames) {
      await engine.createIndex(indexName, {
        settings: { number_of_shards: 1, "index.merge.enabled": false },
        mappings: {
          properties: {
            embedding: {
              type: "dense_vector",
              dims: 2,
              similarity: "l2_norm",
              index_options: { type: "bbq_disk", bits: 2, cluster_size: 64 },
            },
          },
        },
      });
    }

    for (let generation = 0; generation < 9; generation += 1) {
      for (const indexName of indexNames) {
        await engine.indexDocument(indexName, `${indexName.replaceAll("-", "")}-${generation}`, {
          embedding: [generation / 10, 1 - generation / 10],
        });
      }
      await engine.refresh("*");
    }

    for (const indexName of indexNames) {
      await engine.putSettings(indexName, { "index.merge.enabled": true });
      await engine.indexDocument(indexName, `${indexName.replaceAll("-", "")}-merge-trigger`, { embedding: [0.25, 0.75] });
    }
    await engine.refresh("*");

    const deadline = Date.now() + 5_000;
    while ((startedShardPrefixes.size < indexNames.length || activeWorkers.size > 0) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(startedShardPrefixes.size, indexNames.length);
    assert.equal(activeWorkers.size, 0);
    assert.ok(maximumConcurrentMerges >= expectedConcurrency,
      `expected up to [${expectedConcurrency}] concurrent merges, observed [${maximumConcurrentMerges}] in [${JSON.stringify(workerStarts)}]`);

    for (const indexName of indexNames) {
      const results = engine.search(indexName, { query: { match_all: {} }, size: 20 });
      assert.equal(results.hits.total.value, 10);
    }
  } finally {
    Worker.prototype.postMessage = originalPostMessage;
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
