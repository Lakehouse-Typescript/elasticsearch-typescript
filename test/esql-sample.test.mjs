import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function query(baseUrl, queryText, params) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText, ...(params === undefined ? {} : { params }) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL SAMPLE retains a random fraction of pipeline rows", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-sample-"));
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
    const values = Array.from({ length: 100 }, (_, position) => position + 1).join(",");
    const sample = await query(baseUrl, `ROW values = [${values}] | MV_EXPAND values | SAMPLE ?`, [0.5]);
    assert.equal(sample.status, 200, JSON.stringify(sample.body));
    assert.ok(sample.body.values.length > 0 && sample.body.values.length < 100);
    assert.deepEqual(sample.body.values.flat().sort((left, right) => left - right),
      [...new Set(sample.body.values.flat())].sort((left, right) => left - right));

    for (const probability of ["0", "1", "-0.2", "1.1", "field"]) {
      const invalid = await query(baseUrl, `ROW value = 1 | SAMPLE ${probability}`);
      assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
