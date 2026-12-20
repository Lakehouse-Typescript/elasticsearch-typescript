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

function rowsByColumn(result) {
  return result.values.map((values) => Object.fromEntries(result.columns.map((column, position) => [column.name, values[position]])));
}

test("ES|QL SPARKLINE builds zero-filled time buckets for STATS and INLINE STATS", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-sparkline-"));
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
    const created = await request(baseUrl, "/sparkline-events", "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        team: { type: "keyword" },
        value: { type: "integer" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { "@timestamp": "2025-01-15T00:00:00Z", team: "alpha", value: 2 }],
      ["2", { "@timestamp": "2025-01-20T00:00:00Z", team: "alpha", value: 3 }],
      ["3", { "@timestamp": "2025-02-05T00:00:00Z", team: "alpha", value: 7 }],
      ["4", { "@timestamp": "2025-04-02T00:00:00Z", team: "alpha", value: 11 }],
      ["5", { "@timestamp": "2025-02-03T00:00:00Z", team: "beta", value: 5 }],
      ["6", { "@timestamp": "2025-04-03T00:00:00Z", team: "beta", value: 5 }],
      ["7", { "@timestamp": "2025-05-01T00:00:00Z", team: "alpha", value: 100 }],
    ]) {
      const indexed = await request(baseUrl, `/sparkline-events/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const stats = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | STATS count_trend = SPARKLINE(COUNT(*), @timestamp, 4, "2025-01-01", "2025-05-01"), sum_trend = SPARKLINE(SUM(value), @timestamp, 4, "2025-01-01", "2025-05-01") BY team | SORT team',
    });
    assert.equal(stats.status, 200, JSON.stringify(stats.body));
    assert.deepEqual(stats.body.columns.map((column) => [column.name, column.type]), [
      ["count_trend", "long"], ["sum_trend", "double"], ["team", "keyword"],
    ]);
    assert.deepEqual(rowsByColumn(stats.body).map(({ team, count_trend, sum_trend }) => [team, count_trend, sum_trend]), [
      ["alpha", [2, 1, 0, 1], [5, 7, 0, 11]],
      ["beta", [0, 1, 0, 1], [0, 5, 0, 5]],
    ]);

    const inline = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | INLINE STATS trend = SPARKLINE(AVG(value), @timestamp, 4, "2025-01-01", "2025-05-01") BY team | KEEP team, trend | SORT team',
    });
    assert.equal(inline.status, 200, JSON.stringify(inline.body));
    assert.deepEqual(rowsByColumn(inline.body).map(({ team, trend }) => [team, trend]), [
      ["alpha", [2.5, 7, 0, 11]],
      ["alpha", [2.5, 7, 0, 11]],
      ["alpha", [2.5, 7, 0, 11]],
      ["alpha", [2.5, 7, 0, 11]],
      ["alpha", [2.5, 7, 0, 11]],
      ["beta", [0, 5, 0, 5]],
      ["beta", [0, 5, 0, 5]],
    ]);

    const empty = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | WHERE team == "missing" | STATS trend = SPARKLINE(COUNT(*), @timestamp, 4, "2025-01-01", "2025-05-01")',
    });
    assert.equal(empty.status, 200, JSON.stringify(empty.body));
    assert.deepEqual(empty.body.values, [[[0, 0, 0, 0]]]);

    const annual = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | STATS trend = SPARKLINE(COUNT(*), @timestamp, 20, "2025-01-01", "2026-01-01")',
    });
    assert.equal(annual.status, 200, JSON.stringify(annual.body));
    assert.equal(annual.body.values[0][0].length, 12);

    const queryTime = await request(baseUrl, "/_query", "POST", { query: "ROW now = NOW()" });
    assert.equal(queryTime.status, 200, JSON.stringify(queryTime.body));

    const relative = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | STATS trend = SPARKLINE(COUNT(*), @timestamp, 24, "2025-01-01", NOW())',
    });
    assert.equal(relative.status, 200, JSON.stringify(relative.body));
    assert.ok(relative.body.values[0][0].length > 0 && relative.body.values[0][0].length <= 24);

    for (const query of [
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), @timestamp, 0, "2025-01-01", "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), @timestamp, 101, "2025-01-01", "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), team, 4, "2025-01-01", "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(VALUES(value), @timestamp, 4, "2025-01-01", "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), @timestamp, 4, "not-a-date", "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), @timestamp, 4, value, "2025-05-01")',
      'FROM sparkline-events | STATS invalid = SPARKLINE(COUNT(*), @timestamp, 4, 1, "2025-05-01")',
    ]) {
      const invalid = await request(baseUrl, "/_query", "POST", { query });
      assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    }

    const mismatched = await request(baseUrl, "/_query", "POST", {
      query: 'FROM sparkline-events | STATS first = SPARKLINE(COUNT(*), @timestamp, 4, "2025-01-01", "2025-05-01"), second = SPARKLINE(SUM(value), @timestamp, 5, "2025-01-01", "2025-05-01")',
    });
    assert.equal(mismatched.status, 400, JSON.stringify(mismatched.body));
    assert.match(mismatched.body.error.reason, /All SPARKLINE functions in a single STATS command must share/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
