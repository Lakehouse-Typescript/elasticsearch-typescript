import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function post(baseUrl, path, body = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function put(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function query(baseUrl, queryText) {
  return post(baseUrl, "/_query", { query: queryText, drop_null_columns: false });
}

test("ES|QL CHANGE_POINT detects and annotates changes by ordered groups", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-change-point-"));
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
    const keys = Array.from({ length: 25 }, (_value, index) => index + 1).join(",");

    const basicLicense = await query(baseUrl,
      `ROW key=[${keys}] | MV_EXPAND key | EVAL value=CASE(key < 13, 0, 50) | CHANGE_POINT value ON key`);
    assert.equal(basicLicense.status, 403, JSON.stringify(basicLicense.body));

    const trial = await post(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true");
    assert.equal(trial.status, 200, JSON.stringify(trial.body));
    assert.equal(trial.body.type, "platinum");

    const step = await query(baseUrl,
      `ROW key=[${keys}] | MV_EXPAND key | EVAL value=CASE(key < 13, 0, 50) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(step.status, 200, JSON.stringify(step.body));
    assert.deepEqual(step.body.columns, [
      { name: "key", type: "long" },
      { name: "value", type: "long" },
      { name: "type", type: "keyword" },
      { name: "pvalue", type: "double" },
    ]);
    assert.deepEqual(step.body.values, [[13, 50, "step_change", 0]]);

    const aliases = await query(baseUrl,
      `ROW key=[${keys}] | MV_EXPAND key | EVAL value=CASE(key < 13, 0, 50) | CHANGE_POINT value ON key AS kind, significance | WHERE kind IS NOT NULL`);
    assert.equal(aliases.status, 200, JSON.stringify(aliases.body));
    assert.deepEqual(aliases.body.columns.map(({ name }) => name), ["key", "value", "kind", "significance"]);
    assert.deepEqual(aliases.body.values, [[13, 50, "step_change", 0]]);

    const grouped = await query(baseUrl,
      `ROW k=[${keys}], location=[12,13,14] | MV_EXPAND k | MV_EXPAND location | EVAL value=CASE(k < location, 0, 50) | CHANGE_POINT value ON k BY location | WHERE type IS NOT NULL | SORT location, k`);
    assert.equal(grouped.status, 200, JSON.stringify(grouped.body));
    assert.deepEqual(grouped.body.values, [
      [12, 12, 50, "step_change", 0],
      [13, 13, 50, "step_change", 0],
      [14, 14, 50, "step_change", 0],
    ]);

    const timestampIndex = await put(baseUrl, "/change-point-events", {
      mappings: { properties: { "@timestamp": { type: "date" }, value: { type: "long" } } },
    });
    assert.equal(timestampIndex.status, 200, JSON.stringify(timestampIndex.body));
    for (let minute = 24; minute >= 0; minute -= 1) {
      const timestamp = new Date(Date.UTC(2024, 0, 1, 0, minute)).toISOString();
      const indexed = await put(baseUrl, `/change-point-events/_doc/${minute}?refresh=true`, {
        "@timestamp": timestamp,
        value: minute < 12 ? 0 : 50,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const defaultKey = await query(baseUrl,
      "FROM change-point-events | CHANGE_POINT value | WHERE type IS NOT NULL");
    assert.equal(defaultKey.status, 200, JSON.stringify(defaultKey.body));
    const timestampColumn = defaultKey.body.columns.findIndex(({ name }) => name === "@timestamp");
    const detectedTypeColumn = defaultKey.body.columns.findIndex(({ name }) => name === "type");
    assert.equal(defaultKey.body.values.length, 1);
    assert.equal(defaultKey.body.values[0][timestampColumn], "2024-01-01T00:12:00.000Z");
    assert.equal(defaultKey.body.values[0][detectedTypeColumn], "step_change");

    const twoChangesKeys = Array.from({ length: 39 }, (_value, index) => index + 1).join(",");
    const twoChanges = await query(baseUrl,
      `ROW key=[${twoChangesKeys}] | MV_EXPAND key | EVAL value=CASE(key < 13, 0, key < 26, 25, 50) | CHANGE_POINT value ON key | WHERE type IS NOT NULL | SORT key`);
    assert.equal(twoChanges.status, 200, JSON.stringify(twoChanges.body));
    assert.deepEqual(twoChanges.body.values.map((row) => [row[0], row[2]]), [[13, "step_change"], [26, "step_change"]]);

    const insufficient = await query(baseUrl,
      "ROW key=[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21] | MV_EXPAND key | EVAL value=key | CHANGE_POINT value ON key");
    assert.equal(insufficient.status, 200, JSON.stringify(insufficient.body));
    assert.equal(insufficient.body.columns.at(-2).name, "type");
    assert.equal(insufficient.body.columns.at(-1).name, "pvalue");
    assert.ok(insufficient.body.values.every((row) => row.at(-2) === null && row.at(-1) === null));

    const spike = await query(baseUrl,
      `ROW key=[${keys}] | MV_EXPAND key | EVAL value=CASE(key == 13, 100, 1) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(spike.status, 200, JSON.stringify(spike.body));
    assert.deepEqual(spike.body.values.map((row) => [row[0], row[2]]), [[13, "spike"]]);

    const dip = await query(baseUrl,
      `ROW key=[${keys}] | MV_EXPAND key | EVAL value=CASE(key == 13, -100, 1) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(dip.status, 200, JSON.stringify(dip.body));
    assert.deepEqual(dip.body.values.map((row) => [row[0], row[2]]), [[13, "dip"]]);

    const trendKeys = Array.from({ length: 40 }, (_value, index) => index + 1).join(",");
    const trend = await query(baseUrl,
      `ROW key=[${trendKeys}] | MV_EXPAND key | EVAL value=CASE(key < 21, key, 20 + 4 * (key - 20)) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(trend.status, 200, JSON.stringify(trend.body));
    assert.deepEqual(trend.body.values.map((row) => [row[0], row[2]]), [[20, "trend_change"]]);

    const spreadChange = await query(baseUrl,
      `ROW key=[${trendKeys}] | MV_EXPAND key | EVAL value=CASE(key % 3 == 0, 0, key % 3 == 1, -1, 1) * CASE(key < 21, 1, 10) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(spreadChange.status, 200, JSON.stringify(spreadChange.body));
    assert.equal(spreadChange.body.values.length, 1);
    assert.ok(Math.abs(spreadChange.body.values[0][0] - 21) <= 1);
    assert.equal(spreadChange.body.values[0][2], "distribution_change");

    const beyondLimitKeys = Array.from({ length: 1_020 }, (_value, index) => index + 1).join(",");
    const beyondLimit = await query(baseUrl,
      `ROW key=[${beyondLimitKeys}] | MV_EXPAND key | EVAL value=CASE(key < 1001, 0, 100) | CHANGE_POINT value ON key | WHERE type IS NOT NULL`);
    assert.equal(beyondLimit.status, 200, JSON.stringify(beyondLimit.body));
    assert.deepEqual(beyondLimit.body.values, []);

    for (const invalid of [
      "ROW value=1 | CHANGE_POINT value",
      "ROW key=1, value=1 | CHANGE_POINT value AS kind",
      "ROW key=1, value=1 | CHANGE_POINT value BY key ON key",
      'ROW key=1, value="one" | CHANGE_POINT value ON key',
    ]) {
      const response = await query(baseUrl, invalid);
      assert.equal(response.status, 400, `${invalid}: ${JSON.stringify(response.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
