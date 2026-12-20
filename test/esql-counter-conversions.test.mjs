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

test("ES|QL counter and gauge conversions preserve values and expose converted types", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-counter-conversions-"));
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
    const conversions = await query(baseUrl, `ROW int_value = 5::integer, long_value = 7, double_value = 2.5,
      numbers = [1, 2], missing = NULL
      | EVAL integer_counter = TO_COUNTER(int_value), long_counter = TO_COUNTER(long_value),
        double_counter = TO_COUNTER(double_value), cast_counter = long_value::counter,
        repeated_counter = TO_COUNTER(long_counter), integer_gauge = TO_GAUGE(integer_counter),
        long_gauge = long_counter::gauge, double_gauge = TO_GAUGE(double_counter),
        plain_gauge = TO_GAUGE(double_value), number_array_counter = TO_COUNTER(numbers),
        number_array_gauge = TO_GAUGE(number_array_counter), null_counter = TO_COUNTER(missing),
        null_gauge = missing::gauge`);
    assert.equal(conversions.status, 200, JSON.stringify(conversions.body));

    const columns = Object.fromEntries(conversions.body.columns.map(({ name, type }) => [name, type]));
    assert.deepEqual(Object.fromEntries(Object.entries(columns).filter(([name]) => name.includes("counter") || name.includes("gauge"))), {
      integer_counter: "counter_integer",
      long_counter: "counter_long",
      double_counter: "counter_double",
      cast_counter: "counter_long",
      repeated_counter: "counter_long",
      integer_gauge: "integer",
      long_gauge: "long",
      double_gauge: "double",
      plain_gauge: "double",
      number_array_counter: "counter_long",
      number_array_gauge: "long",
      null_counter: "null",
      null_gauge: "null",
    });

    const row = Object.fromEntries(conversions.body.columns.map(({ name }, index) => [name, conversions.body.values[0][index]]));
    assert.deepEqual({
      integer_counter: row.integer_counter,
      long_counter: row.long_counter,
      double_counter: row.double_counter,
      cast_counter: row.cast_counter,
      repeated_counter: row.repeated_counter,
      integer_gauge: row.integer_gauge,
      long_gauge: row.long_gauge,
      double_gauge: row.double_gauge,
      plain_gauge: row.plain_gauge,
      number_array_counter: row.number_array_counter,
      number_array_gauge: row.number_array_gauge,
      null_counter: row.null_counter,
      null_gauge: row.null_gauge,
    }, {
      integer_counter: 5,
      long_counter: 7,
      double_counter: 2.5,
      cast_counter: 7,
      repeated_counter: 7,
      integer_gauge: 5,
      long_gauge: 7,
      double_gauge: 2.5,
      plain_gauge: 2.5,
      number_array_counter: [1, 2],
      number_array_gauge: [1, 2],
      null_counter: null,
      null_gauge: null,
    });

    for (const invalidQuery of [
      "ROW value = TO_COUNTER()",
      "ROW value = TO_GAUGE(1, 2)",
      'ROW value = TO_COUNTER("not numeric")',
      "ROW value = TO_GAUGE(true)",
      'ROW value = "not numeric" | EVAL converted = value::counter',
    ]) {
      const invalid = await query(baseUrl, invalidQuery);
      assert.equal(invalid.status, 400, `${invalidQuery}: ${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
