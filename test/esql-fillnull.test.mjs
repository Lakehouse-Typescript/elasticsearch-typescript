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
  return {
    status: response.status,
    body: await response.json(),
    warning: response.headers.get("warning"),
  };
}

test("ES|QL FILLNULL preserves types, applies defaults and coercions, and reports unfillable fields", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-fillnull-"));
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

    const defaults = await request(baseUrl, "/_query", "POST", {
      query: "ROW i = null, l = null, d = null, k = null, t = null, b = null | EVAL i = i::integer, l = l::long, d = d::double, k = k::keyword, t = t::text, b = b::boolean | FILLNULL DEFAULT ON *",
    });
    assert.equal(defaults.status, 200, JSON.stringify(defaults.body));
    assert.deepEqual(defaults.body.columns.map((column) => column.type), ["integer", "long", "double", "keyword", "text", "boolean"]);
    assert.deepEqual(defaults.body.values, [[0, 0, 0, "", "", false]]);
    assert.equal(defaults.warning, null);

    const explicitNumeric = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL 7 ON count",
    });
    assert.equal(explicitNumeric.status, 200, JSON.stringify(explicitNumeric.body));
    assert.deepEqual(explicitNumeric.body.values, [[7]]);

    const created = await request(baseUrl, "/fillnull-docs", "PUT", {
      mappings: {
        properties: {
          count: { type: "integer" },
          label: { type: "keyword" },
          message: { type: "text" },
          enabled: { type: "boolean" },
          event_date: { type: "date" },
          event_nanos: { type: "date_nanos" },
          address: { type: "ip" },
          release: { type: "version" },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const first = await request(baseUrl, "/fillnull-docs/_doc/1?refresh=true", "PUT", {
      count: 7,
      label: "kept",
      message: "existing",
      enabled: true,
      event_date: "2022-03-04T05:06:07Z",
      event_nanos: "2022-03-04T05:06:07.123456789Z",
      address: "192.0.2.8",
      release: "1.2.3",
    });
    assert.equal(first.status, 201, JSON.stringify(first.body));
    const second = await request(baseUrl, "/fillnull-docs/_doc/2?refresh=true", "PUT", {});
    assert.equal(second.status, 201, JSON.stringify(second.body));

    const defaultMapped = await request(baseUrl, "/_query", "POST", {
      query: "FROM fillnull-docs | FILLNULL DEFAULT ON *",
    });
    assert.equal(defaultMapped.status, 200, JSON.stringify(defaultMapped.body));
    assert.deepEqual(defaultMapped.body.columns.map((column) => column.type), ["integer", "keyword", "text", "boolean", "date", "date_nanos", "ip", "version"]);
    assert.deepEqual(defaultMapped.body.values[1], [0, "", "", false, null, null, null, null]);
    assert.match(defaultMapped.warning ?? "", /no default fill value/);
    assert.equal("warnings" in defaultMapped.body, false);

    const coerced = await request(baseUrl, "/_query", "POST", {
      query: 'FROM fillnull-docs | FILLNULL "2024-01-02T03:04:05Z" ON event_date | FILLNULL "2024-01-02T03:04:05.123456789Z" ON event_nanos | FILLNULL "2001:db8::1" ON address | FILLNULL "2.10.0" ON release',
    });
    assert.equal(coerced.status, 200, JSON.stringify(coerced.body));
    assert.deepEqual(coerced.body.values[1].slice(4), [
      "2024-01-02T03:04:05.000Z",
      "2024-01-02T03:04:05.123456789Z",
      "2001:db8::1",
      "2.10.0",
    ]);
    assert.equal(coerced.warning, null);
    assert.equal(coerced.body.values[0][0], 7);
    assert.equal(coerced.body.values[0][1], "kept");

    const invalidVersion = await request(baseUrl, "/_query", "POST", {
      query: 'FROM fillnull-docs | FILLNULL "not-a-version" ON release',
    });
    assert.equal(invalidVersion.status, 200, JSON.stringify(invalidVersion.body));
    assert.equal(invalidVersion.body.values[1][7], "not-a-version");
    assert.equal(invalidVersion.warning, null);

    const toVersion = await request(baseUrl, "/_query", "POST", {
      query: 'ROW release = TO_VERSION("1.2.3"), opaque = TO_VER("not-a-version"), missing = TO_VERSION(NULL)',
    });
    assert.equal(toVersion.status, 200, JSON.stringify(toVersion.body));
    assert.deepEqual(toVersion.body.columns.map((column) => column.type), ["version", "version", "version"]);
    assert.deepEqual(toVersion.body.values, [["1.2.3", "not-a-version", null]]);

    const toVersionTypeMismatch = await request(baseUrl, "/_query", "POST", {
      query: "ROW release = TO_VERSION(1)",
    });
    assert.equal(toVersionTypeMismatch.status, 400, JSON.stringify(toVersionTypeMismatch.body));

    const booleanCoercion = await request(baseUrl, "/_query", "POST", {
      query: 'ROW enabled = null | EVAL enabled = enabled::boolean | FILLNULL "FALSE" ON enabled',
    });
    assert.equal(booleanCoercion.status, 200, JSON.stringify(booleanCoercion.body));
    assert.deepEqual(booleanCoercion.body.values, [[false]]);

    const mismatch = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL 1.5 ON count",
    });
    assert.equal(mismatch.status, 200, JSON.stringify(mismatch.body));
    assert.deepEqual(mismatch.body.values, [[null]]);
    assert.match(mismatch.warning ?? "", /fill value could not be applied/);

    const asyncMismatch = await request(baseUrl, "/_query/async?wait_for_completion_timeout=5s", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL 1.5 ON count",
      keep_on_completion: true,
    });
    assert.equal(asyncMismatch.status, 200, JSON.stringify(asyncMismatch.body));
    assert.match(asyncMismatch.warning ?? "", /fill value could not be applied/);
    assert.equal("warnings" in asyncMismatch.body, false);

    const multiValue = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL ? ON count",
      params: [[1, 2]],
    });
    assert.equal(multiValue.status, 200, JSON.stringify(multiValue.body));
    assert.deepEqual(multiValue.body.values, [[null]]);
    assert.match(multiValue.warning ?? "", /found \[2\] values/);

    const nullParameter = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL ? ON count",
      params: [null],
    });
    assert.equal(nullParameter.status, 400, JSON.stringify(nullParameter.body));
    const explicitNull = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL NULL ON count",
    });
    assert.equal(explicitNull.status, 200, JSON.stringify(explicitNull.body));
    assert.deepEqual(explicitNull.body.values, [[null]]);
    assert.equal(explicitNull.warning, null);

    const unmatched = await request(baseUrl, "/_query", "POST", {
      query: "ROW count = null | EVAL count = count::integer | FILLNULL DEFAULT ON *, missing*",
    });
    assert.equal(unmatched.status, 400, JSON.stringify(unmatched.body));

    const privateColumn = await request(baseUrl, "/_query", "POST", {
      query: 'ROW _private = null, value = null | EVAL _private = _private::keyword, value = value::keyword | FILLNULL "x" ON * | FILLNULL "private" ON _pr*',
    });
    assert.equal(privateColumn.status, 200, JSON.stringify(privateColumn.body));
    assert.deepEqual(privateColumn.body.values, [["private", "x"]]);

    const invalidSetting = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.max_fillnull_fields": 10_001 },
    });
    assert.equal(invalidSetting.status, 400, JSON.stringify(invalidSetting.body));
    const setting = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.max_fillnull_fields": 1 },
    });
    assert.equal(setting.status, 200, JSON.stringify(setting.body));
    const overLimit = await request(baseUrl, "/_query", "POST", {
      query: "ROW a = null, b = null | EVAL a = a::integer, b = b::integer | FILLNULL DEFAULT ON a | FILLNULL DEFAULT ON b",
    });
    assert.equal(overLimit.status, 400, JSON.stringify(overLimit.body));
    const reset = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.max_fillnull_fields": null },
    });
    assert.equal(reset.status, 200, JSON.stringify(reset.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
