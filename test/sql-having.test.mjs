import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("SQL HAVING filters grouped results using aliases and aggregate expressions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-having-"));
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

    const created = await request(baseUrl, "/sql_having_events", "PUT", {
      mappings: { properties: { team: { type: "keyword" }, score: { type: "integer" } } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { team: "a", score: 1 }],
      ["2", { team: "a", score: 2 }],
      ["3", { team: "a", score: 3 }],
      ["4", { team: "b", score: 5 }],
      ["5", { team: "c", score: null }],
      ["6", { team: "d", score: 10 }],
      ["7", { team: "d", score: 20 }],
    ]) {
      const indexed = await request(baseUrl, `/sql_having_events/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const byAlias = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT team, COUNT(*) AS c FROM sql_having_events GROUP BY team HAVING c >= ? ORDER BY team LIMIT 1 OFFSET 1",
      params: [2],
    });
    assert.equal(byAlias.status, 200, JSON.stringify(byAlias.body));
    assert.deepEqual(byAlias.body.rows, [["d", 2]]);

    const hiddenAggregates = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT team FROM sql_having_events GROUP BY team HAVING COUNT(*) > 1 AND SUM(score) > 5 ORDER BY team",
    });
    assert.equal(hiddenAggregates.status, 200, JSON.stringify(hiddenAggregates.body));
    assert.deepEqual(hiddenAggregates.body.rows, [["a"], ["d"]]);

    const invalid = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT team FROM sql_having_events GROUP BY team HAVING team = 'a'",
    });
    assert.equal(invalid.status, 400);

    const ungroupedField = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT team, COUNT(*) AS c FROM sql_having_events GROUP BY team HAVING score > 2",
    });
    assert.equal(ungroupedField.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
