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

test("ES|QL aggregate metric, dense vector, and unsigned long conversions follow 9.6 types", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-scalar-conversions-"));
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
    const converted = await query(baseUrl, `ROW date = TO_DATETIME("1970-01-02T00:00:00Z"),
      amount = "2147483648.2", truth = true, flags = [true, false],
      single = 3892095203, numbers = [5032, 11111, 40814],
      vector_values = [1, 2, 3], vector_hex = "0x3f80000040000000", invalid = "not a number"
      | EVAL unsigned_date = TO_UNSIGNED_LONG(date), unsigned_text = TO_UNSIGNED_LONG(amount),
        unsigned_cast = amount::unsigned_long, unsigned_alias = TO_UL(amount), long_alias = TO_ULONG(single),
        unsigned_flags = TO_UNSIGNED_LONG(flags), invalid_unsigned = TO_UNSIGNED_LONG(invalid),
        aggregate_single = TO_AGGREGATE_METRIC_DOUBLE(single),
        aggregate_multi = TO_AGGREGATE_METRIC_DOUBLE(numbers),
        aggregate_identity = aggregate_single::aggregate_metric_double,
        vector = TO_DENSE_VECTOR(vector_values), vector_cast = vector_values::dense_vector,
        vector_from_hex = TO_DENSE_VECTOR(vector_hex)`);
    assert.equal(converted.status, 200, JSON.stringify(converted.body));
    const types = Object.fromEntries(converted.body.columns.map(({ name, type }) => [name, type]));
    assert.deepEqual({
      unsigned_date: types.unsigned_date,
      unsigned_text: types.unsigned_text,
      unsigned_cast: types.unsigned_cast,
      unsigned_alias: types.unsigned_alias,
      long_alias: types.long_alias,
      unsigned_flags: types.unsigned_flags,
      invalid_unsigned: types.invalid_unsigned,
      aggregate_single: types.aggregate_single,
      aggregate_multi: types.aggregate_multi,
      aggregate_identity: types.aggregate_identity,
      vector: types.vector,
      vector_cast: types.vector_cast,
      vector_from_hex: types.vector_from_hex,
    }, {
      unsigned_date: "unsigned_long",
      unsigned_text: "unsigned_long",
      unsigned_cast: "unsigned_long",
      unsigned_alias: "unsigned_long",
      long_alias: "unsigned_long",
      unsigned_flags: "unsigned_long",
      invalid_unsigned: "unsigned_long",
      aggregate_single: "aggregate_metric_double",
      aggregate_multi: "aggregate_metric_double",
      aggregate_identity: "aggregate_metric_double",
      vector: "dense_vector",
      vector_cast: "dense_vector",
      vector_from_hex: "dense_vector",
    });

    const row = Object.fromEntries(converted.body.columns.map(({ name }, index) => [name, converted.body.values[0][index]]));
    assert.deepEqual({
      unsigned_date: row.unsigned_date,
      unsigned_text: row.unsigned_text,
      unsigned_cast: row.unsigned_cast,
      unsigned_alias: row.unsigned_alias,
      long_alias: row.long_alias,
      unsigned_flags: row.unsigned_flags,
      invalid_unsigned: row.invalid_unsigned,
      aggregate_single: row.aggregate_single,
      aggregate_multi: row.aggregate_multi,
      aggregate_identity: row.aggregate_identity,
      vector: row.vector,
      vector_cast: row.vector_cast,
      vector_from_hex: row.vector_from_hex,
    }, {
      unsigned_date: 86_400_000,
      unsigned_text: 2_147_483_648,
      unsigned_cast: 2_147_483_648,
      unsigned_alias: 2_147_483_648,
      long_alias: 3_892_095_203,
      unsigned_flags: [1, 0],
      invalid_unsigned: null,
      aggregate_single: { min: 3_892_095_203, max: 3_892_095_203, sum: 3_892_095_203, value_count: 1 },
      aggregate_multi: { min: 5_032, max: 40_814, sum: 56_957, value_count: 3 },
      aggregate_identity: { min: 3_892_095_203, max: 3_892_095_203, sum: 3_892_095_203, value_count: 1 },
      vector: [1, 2, 3],
      vector_cast: [1, 2, 3],
      vector_from_hex: [1, 2],
    });

    const exactResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: 'ROW maximum = TO_UNSIGNED_LONG("18446744073709551615"), overflow = TO_UNSIGNED_LONG("18446744073709551616"), negative = TO_UNSIGNED_LONG(-1)' }),
    });
    assert.equal(exactResponse.status, 200);
    assert.match(await exactResponse.text(), /"values":\[\[18446744073709551615,null,null\]\]/);

    for (const invalidQuery of [
      "ROW value = TO_UNSIGNED_LONG()",
      "ROW value = TO_AGGREGATE_METRIC_DOUBLE(1, 2)",
      "ROW value = TO_DENSE_VECTOR([1, 2], [3])",
      'ROW text = "not numeric" | EVAL value = TO_AGGREGATE_METRIC_DOUBLE(text)',
      "ROW flag = true | EVAL value = TO_DENSE_VECTOR(flag)",
      'ROW text = "not numeric" | EVAL value = text::aggregate_metric_double',
    ]) {
      const invalidResult = await query(baseUrl, invalidQuery);
      assert.equal(invalidResult.status, 400, `${invalidQuery}: ${JSON.stringify(invalidResult.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
