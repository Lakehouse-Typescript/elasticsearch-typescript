import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function post(baseUrl, body) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function postText(baseUrl, body) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.text() };
}

test("ES|QL DATE_UNIT_COUNT counts calendar, fixed, and DST-adjusted units", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-date-unit-count-"));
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
    const calendar = await post(baseUrl, {
      query: "ROW leap=TO_DATETIME(\"2024-06-01T00:00:00Z\"), normal=TO_DATETIME(\"2023-06-01T00:00:00Z\"), feb=TO_DATETIME(\"2024-02-15T00:00:00Z\"), week=TO_DATETIME(\"2024-03-15T00:00:00Z\") | EVAL leap_days=DATE_UNIT_COUNT(\"day\",\"year\",leap), normal_days=DATE_UNIT_COUNT(\"dy\",\"yy\",normal), feb_days=DATE_UNIT_COUNT(\"day\",\"month\",feb), weeks=DATE_UNIT_COUNT(\"week\",\"year\",week), days_in_week=DATE_UNIT_COUNT(\"day\",\"week\",week), quarters=DATE_UNIT_COUNT(\"quarter\",\"year\",week)",
      drop_null_columns: false,
    });
    assert.equal(calendar.status, 200, JSON.stringify(calendar.body));
    assert.deepEqual(calendar.body.values[0].slice(4), [366, 365, 29, 52, 7, 4]);
    assert.equal(calendar.body.columns.at(-1).type, "long");

    const dynamic = await post(baseUrl, {
      query: "ROW to_unit=\"hour\", from_unit=\"day\", dt=TO_DATETIME(\"2024-03-15T10:30:00Z\") | EVAL count=DATE_UNIT_COUNT(to_unit,from_unit,dt)",
      drop_null_columns: false,
    });
    assert.equal(dynamic.status, 200, JSON.stringify(dynamic.body));
    assert.equal(dynamic.body.values[0][3], 24);

    const dst = await post(baseUrl, {
      query: "ROW spring=TO_DATETIME(\"2024-03-31T12:00:00Z\"), fall=TO_DATETIME(\"2024-10-27T12:00:00Z\") | EVAL spring_hours=DATE_UNIT_COUNT(\"hour\",\"day\",spring), fall_hours=DATE_UNIT_COUNT(\"hour\",\"day\",fall)",
      time_zone: "Europe/Berlin",
      drop_null_columns: false,
    });
    assert.equal(dst.status, 200, JSON.stringify(dst.body));
    assert.deepEqual(dst.body.values, [["2024-03-31T14:00:00.000+02:00", "2024-10-27T13:00:00.000+01:00", 23, 25]]);

    const nanos = await post(baseUrl, {
      query: "ROW dt=TO_DATE_NANOS(\"2024-03-15T10:30:00.000123456Z\") | EVAL hour_nanos=DATE_UNIT_COUNT(\"nanosecond\",\"hour\",dt)",
      drop_null_columns: false,
    });
    assert.equal(nanos.status, 200, JSON.stringify(nanos.body));
    assert.equal(nanos.body.values[0][1], 3_600_000_000_000);

    const longNanos = await postText(baseUrl, {
      query: "ROW dt=TO_DATETIME(\"2024-06-15T00:00:00Z\") | EVAL year_nanos=DATE_UNIT_COUNT(\"nanosecond\",\"year\",dt)",
      drop_null_columns: false,
    });
    assert.equal(longNanos.status, 200, longNanos.body);
    assert.match(longNanos.body, /31622400000000000/u);

    const nullDate = await post(baseUrl, {
      query: "ROW marker=1 | EVAL count=DATE_UNIT_COUNT(\"invalid\",\"month\",null)",
      drop_null_columns: false,
    });
    assert.equal(nullDate.status, 200, JSON.stringify(nullDate.body));
    assert.deepEqual(nullDate.body.values, [[1, null]]);

    for (const query of [
      "ROW marker=1 | EVAL count=DATE_UNIT_COUNT(\"invalid\",\"month\",TO_DATETIME(\"2024-01-01T00:00:00Z\"))",
      "ROW marker=1 | EVAL count=DATE_UNIT_COUNT(1,\"month\",TO_DATETIME(\"2024-01-01T00:00:00Z\"))",
      "ROW marker=1 | EVAL count=DATE_UNIT_COUNT(\"day\",\"hour\",TO_DATETIME(\"2024-01-01T00:00:00Z\"))",
      "ROW marker=1 | EVAL count=DATE_UNIT_COUNT(\"day\",\"month\")",
    ]) {
      const invalid = await post(baseUrl, { query });
      assert.equal(invalid.status, 400, `${query}\n${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
