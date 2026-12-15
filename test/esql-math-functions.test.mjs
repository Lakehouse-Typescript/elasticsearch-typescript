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

test("ES|QL math functions provide 9.6 scalar behavior", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-math-"));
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

    const math = await query(baseUrl, "ROW x = 0.5 | EVAL acos = ACOS(x), acosh = ACOSH(2), asin = ASIN(x), asinh = ASINH(2), atan = ATAN(1), atan2 = ATAN2(1, 1), atanh = ATANH(x), cbrt = CBRT(-8), copy_sign = COPY_SIGN(2, -1), cos = COS(0), cosh = COSH(0), e = E(), exp = EXP(1), hypot = HYPOT(3, 4), log = LOG(2, 8), natural_log = LOG(8), log10 = LOG10(100), pi = PI(), rounded = ROUND_TO(8, 10, 0, 5), low = ROUND_TO(-1, 10, 0, 5), high = ROUND_TO(11, 10, 0, 5), scaled = SCALB(3, 10), sign = SIGNUM(-4), sin = SIN(0), sinh = SINH(0), sqrt = SQRT(4), tau = TAU(), tan = TAN(0), tanh = TANH(0), rounded_negative_precision = ROUND(1250, -2), rounded_fraction = ROUND(1.235, 2), rounded_negative_tie = ROUND(-2.5), rounded_null = ROUND(2, NULL)");
    assert.equal(math.status, 200, JSON.stringify(math.body));
    const values = math.body.values[0].slice(1);
    const expected = [
      Math.acos(0.5), Math.acosh(2), Math.asin(0.5), Math.asinh(2), Math.atan(1), Math.atan2(1, 1), Math.atanh(0.5), -2, -2,
      1, 1, Math.E, Math.E, 5, 3, Math.log(8), 2, Math.PI, 5, 0, 10, 3072, -1, 0, 0, 2, 2 * Math.PI, 0, 0, 1300, 1.24, -3, null,
    ];
    assert.equal(values.length, expected.length);
    values.forEach((value, index) => {
      if (expected[index] === null) assert.equal(value, null);
      else assert.ok(Math.abs(value - expected[index]) < 1e-12, `${index} expected ${expected[index]}, received ${value}`);
    });

    const invalidDomains = await query(baseUrl, "ROW invalid_acos = ACOS(2), invalid_log = LOG(1, 8), invalid_natural_log = LOG(0), invalid_atanh = ATANH(1), overflow = EXP(1000)");
    assert.equal(invalidDomains.status, 200, JSON.stringify(invalidDomains.body));
    assert.deepEqual(invalidDomains.body.values, [[null, null, null, null, null]]);
    const invalidScale = await query(baseUrl, "ROW scaled = SCALB(3, 2.5)");
    assert.equal(invalidScale.status, 400);

    const nonConstantPoint = await query(baseUrl, "ROW value = 8, point = 5 | EVAL rounded = ROUND_TO(value, point, 10)");
    assert.equal(nonConstantPoint.status, 400);
    const invalidArity = await query(baseUrl, "ROW value = 8 | EVAL rounded = ROUND_TO(value)");
    assert.equal(invalidArity.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
