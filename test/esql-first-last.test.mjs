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

test("ES|QL FIRST, LAST, EARLIEST, and LATEST select ordered non-null values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-first-last-"));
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
    const created = await request(baseUrl, "/first-last-events", "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        team: { type: "keyword" },
        ordinal: { type: "integer" },
        sort_nanos: { type: "date_nanos" },
        value: { type: "keyword" },
        numbers: { type: "integer" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { "@timestamp": "2025-01-01T00:00:00Z", team: "alpha", ordinal: 3, sort_nanos: "2025-01-01T00:00:00.000000002Z", value: "alpha-first-by-time", numbers: [10, 11] }],
      ["2", { "@timestamp": "2025-01-02T00:00:00Z", team: "alpha", ordinal: 2, sort_nanos: "2025-01-01T00:00:00.000000003Z", value: "alpha-middle", numbers: [20] }],
      ["3", { "@timestamp": "2025-01-03T00:00:00Z", team: "alpha", ordinal: 1, sort_nanos: "2025-01-01T00:00:00.000000001Z", value: "alpha-last-by-time", numbers: [30, 31] }],
      ["4", { "@timestamp": "2025-01-04T00:00:00Z", team: "alpha", ordinal: 4, sort_nanos: "2025-01-01T00:00:00.000000004Z", value: null, numbers: null }],
      ["5", { "@timestamp": "2025-01-01T00:00:00Z", team: "beta", ordinal: 1, sort_nanos: "2025-01-01T00:00:00.000000001Z", value: "beta-first", numbers: [40] }],
      ["6", { "@timestamp": "2025-01-02T00:00:00Z", team: "beta", ordinal: 2, sort_nanos: "2025-01-01T00:00:00.000000002Z", value: "beta-last", numbers: [50] }],
      ["7", { "@timestamp": "2025-01-01T00:00:00Z", team: "gamma", ordinal: 1, sort_nanos: "2025-01-01T00:00:00.000000001Z", value: null, numbers: null }],
    ]) {
      const indexed = await request(baseUrl, `/first-last-events/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const stats = await request(baseUrl, "/_query", "POST", {
      query: "FROM first-last-events | STATS first_by_order = FIRST(value, ordinal), last_by_order = LAST(value, ordinal), first_by_nanos = FIRST(value, sort_nanos), earliest = EARLIEST(value), latest = LATEST(value), first_numbers = FIRST(numbers, @timestamp), latest_numbers = LATEST(numbers) BY team",
    });
    assert.equal(stats.status, 200, JSON.stringify(stats.body));
    assert.deepEqual(stats.body.columns.map((column) => [column.name, column.type]), [
      ["first_by_order", "keyword"], ["last_by_order", "keyword"], ["first_by_nanos", "keyword"],
      ["earliest", "keyword"], ["latest", "keyword"], ["first_numbers", "integer"], ["latest_numbers", "integer"], ["team", "keyword"],
    ]);
    assert.deepEqual(rowsByColumn(stats.body).map(({ team, first_by_order, last_by_order, first_by_nanos, earliest, latest, first_numbers, latest_numbers }) => [
      team, first_by_order, last_by_order, first_by_nanos, earliest, latest, first_numbers, latest_numbers,
    ]), [
      ["alpha", "alpha-last-by-time", "alpha-first-by-time", "alpha-last-by-time", "alpha-first-by-time", "alpha-last-by-time", [10, 11], [30, 31]],
      ["beta", "beta-first", "beta-last", "beta-first", "beta-first", "beta-last", [40], [50]],
      ["gamma", null, null, null, null, null, null, null],
    ]);

    const inline = await request(baseUrl, "/_query", "POST", {
      query: "FROM first-last-events | INLINE STATS latest = LATEST(value) BY team | KEEP team, latest",
    });
    assert.equal(inline.status, 200, JSON.stringify(inline.body));
    assert.deepEqual(rowsByColumn(inline.body).map(({ team, latest }) => [team, latest]), [
      ["alpha", "alpha-last-by-time"], ["alpha", "alpha-last-by-time"], ["alpha", "alpha-last-by-time"],
      ["alpha", "alpha-last-by-time"], ["beta", "beta-last"], ["beta", "beta-last"], ["gamma", null],
    ]);

    const empty = await request(baseUrl, "/_query", "POST", {
      query: 'FROM first-last-events | WHERE team == "missing" | STATS first_value = FIRST(value, ordinal), latest = LATEST(value)',
    });
    assert.equal(empty.status, 200, JSON.stringify(empty.body));
    assert.deepEqual(empty.body.values, [[null, null]]);

    for (const query of [
      "FROM first-last-events | STATS invalid = FIRST(value)",
      "FROM first-last-events | STATS invalid = EARLIEST(value, ordinal)",
      "FROM first-last-events | STATS invalid = FIRST(value, team)",
    ]) {
      const invalid = await request(baseUrl, "/_query", "POST", { query });
      assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
