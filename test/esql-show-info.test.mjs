import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function query(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL SHOW INFO returns deployment build metadata as a source table", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-show-info-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;

    const info = await query(baseUrl, "SHOW INFO");
    assert.equal(info.status, 200, JSON.stringify(info.body));
    assert.deepEqual(info.body.columns, [
      { name: "version", type: "keyword" },
      { name: "date", type: "keyword" },
      { name: "hash", type: "keyword" },
    ]);
    assert.deepEqual(info.body.values, [["9.6.0", "1970-01-01T00:00:00.000Z", "typescript-source"]]);

    const projected = await query(baseUrl, "SHOW INFO | KEEP version, hash");
    assert.equal(projected.status, 200, JSON.stringify(projected.body));
    assert.deepEqual(projected.body.values, [["9.6.0", "typescript-source"]]);

    const unsupported = await query(baseUrl, "SHOW CAPABILITIES");
    assert.equal(unsupported.status, 400, JSON.stringify(unsupported.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
