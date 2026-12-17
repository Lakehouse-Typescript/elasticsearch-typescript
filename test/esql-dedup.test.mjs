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

test("ES|QL DEDUP keeps the first row for each full-row value and validates restrictions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-dedup-"));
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

    const nulls = await query(baseUrl, "ROW value = [1, 1, 2, NULL, NULL] | MV_EXPAND value | DEDUP");
    assert.equal(nulls.status, 200, JSON.stringify(nulls.body));
    assert.deepEqual(nulls.body.values, [[1], [2], [null]]);

    const combinations = await query(baseUrl,
      'ROW a = [1, 1, 2, 2], b = ["x", "x", "x", "y"] | MV_EXPAND a | MV_EXPAND b | DEDUP | SORT a, b');
    assert.equal(combinations.status, 200, JSON.stringify(combinations.body));
    assert.deepEqual(combinations.body.values, [[1, "x"], [1, "y"], [2, "x"], [2, "y"]]);

    const unsupported = await query(baseUrl, 'ROW maps = [{"k": 1}, {"k": 2}] | MV_EXPAND maps | DEDUP');
    assert.equal(unsupported.status, 200, JSON.stringify(unsupported.body));
    assert.deepEqual(unsupported.body.values, [[{ k: 1 }]]);

    const precedingMatch = await query(baseUrl,
      'ROW text = "elastic search" | WHERE MATCH(TO_TEXT(text), "elastic") | DEDUP');
    assert.equal(precedingMatch.status, 200, JSON.stringify(precedingMatch.body));
    assert.deepEqual(precedingMatch.body.values, [["elastic search"]]);

    for (const invalid of [
      "ROW value = 1 | DEDUP value",
      'ROW text = "elastic search" | DEDUP | WHERE MATCH(text, "elastic")',
      'ROW text = "elastic search" | DEDUP | WHERE text : "elastic"',
      'ROW value = 1 | FORK (EVAL text = "elastic search" | DEDUP | WHERE MATCH(text, "elastic")) (LIMIT 1)',
      'ROW span = TO_DATE_RANGE("2024-01-01", "2024-01-02") | DEDUP',
    ]) {
      const response = await query(baseUrl, invalid);
      assert.equal(response.status, 400, `${invalid}: ${JSON.stringify(response.body)}`);
    }

    const literals = await query(baseUrl,
      'ROW text = "MATCH(text, x)" | DEDUP | EVAL object = {"k": 1}');
    assert.equal(literals.status, 200, JSON.stringify(literals.body));
    assert.equal(literals.body.values.length, 1);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
