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

test("ES|QL angle conversions support numeric scalar and multivalue inputs", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-angle-conversions-"));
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
    const converted = await query(baseUrl, `ROW radians = [1.57, 3.14, 4.71], degrees = [90.0, 180.0, 270.0],
      nullable = [90.0, NULL, -90.0], whole_number = 90, decimal_number = 1.57,
      maximum = TO_UNSIGNED_LONG("18446744073709551615"), missing_value = NULL
      | EVAL degree_values = TO_DEGREES(radians), radian_values = TO_RADIANS(degrees),
        nullable_radians = TO_RADIANS(nullable), scalar_degrees = TO_DEGREES(PI()),
        scalar_radians = TO_RADIANS(whole_number), decimal_degrees = TO_DEGREES(decimal_number),
        unsigned_degrees = TO_DEGREES(maximum), null_result = TO_RADIANS(missing_value)`);
    assert.equal(converted.status, 200, JSON.stringify(converted.body));

    const types = Object.fromEntries(converted.body.columns.map(({ name, type }) => [name, type]));
    for (const name of ["degree_values", "radian_values", "nullable_radians", "scalar_degrees", "scalar_radians", "decimal_degrees", "unsigned_degrees", "null_result"]) {
      assert.equal(types[name], "double", `${name} should have double type`);
    }

    const row = Object.fromEntries(converted.body.columns.map(({ name }, index) => [name, converted.body.values[0][index]]));
    assert.deepEqual(row.degree_values, [89.95437383553924, 179.9087476710785, 269.86312150661774]);
    assert.deepEqual(row.radian_values, [Math.PI / 2, Math.PI, 3 * Math.PI / 2]);
    assert.deepEqual(row.nullable_radians, [Math.PI / 2, null, -Math.PI / 2]);
    assert.equal(row.scalar_degrees, 180);
    assert.equal(row.scalar_radians, Math.PI / 2);
    assert.equal(row.decimal_degrees, 89.95437383553924);
    assert.equal(row.unsigned_degrees, Number(BigInt("18446744073709551615")) * 180 / Math.PI);
    assert.equal(row.null_result, null);

    for (const invalidQuery of [
      "ROW value = TO_DEGREES()",
      "ROW value = TO_RADIANS(1, 2)",
      'ROW text = "1" | EVAL value = TO_DEGREES(text)',
      "ROW flag = true | EVAL value = TO_RADIANS(flag)",
    ]) {
      const invalid = await query(baseUrl, invalidQuery);
      assert.equal(invalid.status, 400, `${invalidQuery}: ${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
