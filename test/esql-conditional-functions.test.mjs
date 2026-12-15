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

test("ES|QL conditional functions provide 9.6 clamp and extreme behavior", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-conditional-"));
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
    const result = await query(baseUrl, `ROW low = -2, middle = 5, high = 12, word1 = "apple", word2 = "zebra"
      | EVAL greatest = GREATEST(low, middle, high), least = LEAST(low, middle, high), clamp_low = CLAMP(middle, 0, 3), clamp_high = CLAMP(middle, 7, 10), clamp_reversed = CLAMP(middle, 10, 0), clamp_min = CLAMP_MIN(low, 0), clamp_max = CLAMP_MAX(high, 10), greatest_word = GREATEST(word1, word2), least_word = LEAST(word1, word2), greatest_boolean = GREATEST(false, true), least_boolean = LEAST(false, true)`);
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.deepEqual(result.body.values[0].slice(-11), [12, -2, 3, 7, 0, 0, 10, "zebra", "apple", true, false]);

    const nulls = await query(baseUrl, "ROW value = NULL | EVAL greatest = GREATEST(value, 1), clamp = CLAMP(value, 0, 5), clamp_min = CLAMP_MIN(value, 0), clamp_max = CLAMP_MAX(value, 5)");
    assert.equal(nulls.status, 200, JSON.stringify(nulls.body));
    assert.deepEqual(nulls.body.values[0].slice(-4), [null, null, null, null]);

    const mismatch = await query(baseUrl, "ROW value = 1 | EVAL greatest = GREATEST(value, \"2\")");
    assert.equal(mismatch.status, 400);
    const invalidArity = await query(baseUrl, "ROW value = 1 | EVAL clamp = CLAMP(value, 0)");
    assert.equal(invalidArity.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
