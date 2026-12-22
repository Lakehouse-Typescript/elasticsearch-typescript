import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

test("a disconnected bulk stops after its in-flight item", { timeout: 15_000 }, async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-disconnect-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let reached;
  const inFlight = new Promise((resolve) => { reached = resolve; });
  let flushed;
  const finished = new Promise((resolve) => { flushed = resolve; });
  let count = 0;
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const created = await fetch(`${base}/orders`, { method: "PUT", body: "{}" });
    assert.equal(created.status, 200);
    const indexDocument = ElasticsearchEngine.prototype.indexDocument;
    t.mock.method(ElasticsearchEngine.prototype, "indexDocument", async function (...args) {
      const result = await indexDocument.apply(this, args);
      count += 1;
      if (count === 10) {
        reached();
        await gate;
      }
      return result;
    });
    const withBatch = ElasticsearchEngine.prototype.withShardWriteBatch;
    t.mock.method(ElasticsearchEngine.prototype, "withShardWriteBatch", async function (...args) {
      try { return await withBatch.apply(this, args); }
      finally { if (count >= 10) flushed(); }
    });
    const body = Array.from({ length: 150 }, (_, i) =>
      `${JSON.stringify({ index: { _index: "orders", _id: String(i) } })}\n${JSON.stringify({ value: i })}\n`).join("");
    const outgoing = request(`${base}/_bulk`, { method: "POST", headers: { "content-type": "application/x-ndjson" } });
    outgoing.on("error", () => {});
    outgoing.end(body);
    await inFlight;
    outgoing.destroy();
    await delay(50);
    release();
    await finished;
    assert.equal(count, 10);
    const document = await fetch(`${base}/orders/_doc/9`);
    assert.equal(document.status, 200);
    assert.equal((await document.json())._source.value, 9);
  } finally {
    release();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
