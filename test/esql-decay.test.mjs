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
    body: JSON.stringify({ query: queryText, drop_null_columns: false }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL DECAY scores numeric, date, and spatial values with 9.6 decay functions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-decay-"));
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

    const numeric = await query(baseUrl,
      'ROW value=5, offset_value=15 | EVAL linear=DECAY(value, 0, 10, {"decay":0.25,"type":"linear"}), exponential=DECAY(value, 0, 10, {"decay":0.25,"type":"exp"}), gaussian=DECAY(value, 0, 10, {"decay":0.25,"type":"gauss"}), offset=DECAY(offset_value, 0, 10, {"offset":5,"type":"linear"})');
    assert.equal(numeric.status, 200, JSON.stringify(numeric.body));
    const numericValues = numeric.body.values[0].slice(2);
    assert.ok(Math.abs(numericValues[0] - 0.625) < 1e-12);
    assert.ok(Math.abs(numericValues[1] - 0.5) < 1e-12);
    assert.ok(Math.abs(numericValues[2] - Math.SQRT1_2) < 1e-12);
    assert.equal(numericValues[3], 0.5);

    const temporal = await query(baseUrl,
      'ROW value=TO_DATETIME("2024-01-01T00:00:10Z") | EVAL exponential=DECAY(value, TO_DATETIME("2024-01-01T00:00:00Z"), TO_TIMEDURATION("10s"), {"type":"exp"}), offset=DECAY(value, TO_DATETIME("2024-01-01T00:00:00Z"), TO_TIMEDURATION("10s"), {"offset":TO_TIMEDURATION("5s")})');
    assert.equal(temporal.status, 200, JSON.stringify(temporal.body));
    assert.deepEqual(temporal.body.values[0].slice(1), [0.5, 0.75]);

    const nanos = await query(baseUrl,
      'ROW value=TO_DATE_NANOS("1970-01-01T00:00:00.000000001Z") | EVAL score=DECAY(value, TO_DATE_NANOS("1970-01-01T00:00:00Z"), TO_TIMEDURATION("1ms"))');
    assert.equal(nanos.status, 200, JSON.stringify(nanos.body));
    assert.ok(Math.abs(nanos.body.values[0][1] - 0.9999995) < 1e-12);

    const spatial = await query(baseUrl,
      'ROW geo=TO_GEOPOINT("POINT (0 1)"), cartesian=TO_CARTESIANPOINT("POINT (3 4)") | EVAL geo_score=DECAY(geo, TO_GEOPOINT("POINT (0 0)"), "222390m"), cartesian_score=DECAY(cartesian, TO_CARTESIANPOINT("POINT (0 0)"), 10)');
    assert.equal(spatial.status, 200, JSON.stringify(spatial.body));
    assert.ok(Math.abs(spatial.body.values[0][2] - 0.75) < 0.002);
    assert.equal(spatial.body.values[0][3], 0.75);

    const missing = await query(baseUrl,
      'ROW value=TO_DATETIME(NULL) | EVAL score=DECAY(value, TO_DATETIME("2024-01-01T00:00:00Z"), TO_TIMEDURATION("1s"))');
    assert.equal(missing.status, 200, JSON.stringify(missing.body));
    assert.equal(missing.body.values[0][1], null);

    for (const queryText of [
      'ROW value=5, origin=0 | EVAL score=DECAY(value, origin, 0)',
      'ROW value=5, origin=0, scale=10 | EVAL score=DECAY(value, origin, scale)',
      'ROW value="text" | EVAL score=DECAY(value, 0, 10)',
      'ROW value=5 | EVAL score=DECAY(value, 0, 10, {"type":"unsupported"})',
      'ROW value=5 | EVAL score=DECAY(value, 0, 10, {"decay":1.2})',
      'ROW value=5 | EVAL score=DECAY(value, 0, 10, {"offset":-1})',
      'ROW value=TO_DATETIME("2024-01-01T00:00:01Z") | EVAL score=DECAY(value, TO_DATETIME("2024-01-01T00:00:00Z"), TO_TIMEDURATION("1s"), {"offset":TO_TIMEDURATION("-1s")})',
    ]) {
      const invalid = await query(baseUrl, queryText);
      assert.equal(invalid.status, 400, `${queryText}: ${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
