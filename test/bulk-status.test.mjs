import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

test("bulk items report individual operation statuses", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-status-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const address = server.address();
    const response = await fetch(`http://127.0.0.1:${address.port}/_bulk`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: [
        { index: { _index: "items", _id: "a" } }, { value: 1 },
        { index: { _index: "items", _id: "a" } }, { value: 2 },
        { delete: { _index: "items", _id: "missing" } },
      ].map(JSON.stringify).join("\n") + "\n",
    });
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.deepEqual(body.items.map((item) => Object.values(item)[0].status), [201, 200, 404]);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
