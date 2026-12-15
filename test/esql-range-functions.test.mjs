import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { decode as decodeCbor } from "cbor2";
import { decode as decodeSmile } from "smile-js";
import { tableFromIPC } from "apache-arrow";
import { parse as parseYaml } from "yaml";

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

test("ES|QL range functions parse, construct, extract, and compare half-open ranges", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-ranges-"));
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

    const yamlResponse = await fetch(`${baseUrl}/_query?format=yaml`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "ROW answer = 42" }),
    });
    assert.equal(yamlResponse.status, 200);
    assert.equal(yamlResponse.headers.get("content-type"), "application/yaml; charset=utf-8");
    const yamlResult = parseYaml(await yamlResponse.text());
    assert.equal(yamlResult.is_partial, false);
    assert.equal(typeof yamlResult.took, "number");
    delete yamlResult.is_partial;
    delete yamlResult.took;
    assert.deepEqual(yamlResult, {
      columns: [{ name: "answer", type: "long" }],
      values: [[42]],
    });

    for (const format of ["cbor", "smile"]) {
      const binaryResponse = await fetch(`${baseUrl}/_query`, {
        method: "POST",
        headers: { "content-type": "application/json", accept: `application/${format}` },
        body: JSON.stringify({ query: 'ROW answer = 42, greeting = "hello"', columnar: format === "cbor" }),
      });
      assert.equal(binaryResponse.status, 200);
      assert.equal(binaryResponse.headers.get("content-type"), `application/${format}`);
      const bytes = new Uint8Array(await binaryResponse.arrayBuffer());
      const decoded = format === "cbor" ? decodeCbor(bytes) : decodeSmile(bytes);
      assert.deepEqual(decoded.columns.map((column) => column.name), ["answer", "greeting"]);
      assert.deepEqual(decoded.values, format === "cbor" ? [[42], ["hello"]] : [[42, "hello"]]);
      assert.equal(decoded.is_partial, false);
      assert.equal(typeof decoded.took, "number");
    }

    const arrowResponse = await fetch(`${baseUrl}/_query?format=arrow`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: 'ROW answer = 42, greeting = "hello", when = TO_DATETIME("2024-01-01T00:00:00.123Z"), span = TO_DOUBLE_RANGE("1.5..4.5")' }),
    });
    assert.equal(arrowResponse.status, 200);
    assert.equal(arrowResponse.headers.get("content-type"), "application/vnd.apache.arrow.stream");
    const arrowTable = tableFromIPC(new Uint8Array(await arrowResponse.arrayBuffer()));
    assert.deepEqual(arrowTable.schema.fields.map((field) => field.name), ["answer", "greeting", "when", "span"]);
    assert.deepEqual(arrowTable.schema.fields.map((field) => field.metadata.get("elastic:type")), ["long", "keyword", "date", "double_range"]);
    assert.equal(arrowTable.getChildAt(0).get(0), 42n);
    assert.equal(arrowTable.getChildAt(1).get(0), "hello");
    assert.equal(arrowTable.getChildAt(2).get(0), Date.parse("2024-01-01T00:00:00.123Z"));
    assert.deepEqual(arrowTable.getChildAt(3).get(0).toJSON(), { from: 1.5, to: 4.5 });

    const markdownResponse = await fetch(`${baseUrl}/_query?format=md`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: 'ROW answer = 42, greeting = "hello|world"' }),
    });
    assert.equal(markdownResponse.status, 200);
    assert.equal(markdownResponse.headers.get("content-type"), "text/markdown; charset=utf-8");
    assert.equal(await markdownResponse.text(), "| answer | greeting |\n| --- | --- |\n| 42 | hello\\|world |\n");

    const markdownAcceptResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "text/markdown" },
      body: JSON.stringify({ query: "ROW answer = 42" }),
    });
    assert.equal(markdownAcceptResponse.headers.get("content-type"), "text/markdown; charset=utf-8");
    assert.match(await markdownAcceptResponse.text(), /^\| answer \|\n\| --- \|\n/);

    const markdownHeaderAbsent = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "text/markdown; header=absent" },
      body: JSON.stringify({ query: "ROW answer = 42" }),
    });
    assert.equal(markdownHeaderAbsent.status, 400);
    assert.match((await markdownHeaderAbsent.json()).error.reason, /markdown tables require a header row/);

    const csvHeaderAbsent = await fetch(`${baseUrl}/_query?format=csv&header=absent`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "ROW answer = 42" }),
    });
    assert.equal(csvHeaderAbsent.headers.get("content-type"), "text/csv; charset=utf-8; header=absent");
    assert.equal(await csvHeaderAbsent.text(), "42\r\n");

    const arrowAcceptResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "application/vnd.apache.arrow.stream" },
      body: JSON.stringify({ query: "ROW answer = 7" }),
    });
    assert.equal(arrowAcceptResponse.status, 200);
    assert.equal(arrowAcceptResponse.headers.get("content-type"), "application/vnd.apache.arrow.stream");
    const arrowAcceptTable = tableFromIPC(new Uint8Array(await arrowAcceptResponse.arrayBuffer()));
    assert.equal(arrowAcceptTable.getChildAt(0).get(0), 7n);

    const arrowMultivalueResponse = await fetch(`${baseUrl}/_query?format=arrow`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "ROW a = [1, 2], b = [3] | EVAL appended = MV_APPEND(a, b)" }),
    });
    assert.equal(arrowMultivalueResponse.status, 200);
    const arrowMultivalueTable = tableFromIPC(new Uint8Array(await arrowMultivalueResponse.arrayBuffer()));
    const appendedColumn = arrowMultivalueTable.getChild("appended");
    assert.equal(arrowMultivalueTable.schema.fields.find((field) => field.name === "appended").type.toString(), "List<Int64>");
    assert.deepEqual(Array.from(appendedColumn.get(0).toArray()), [1n, 2n, 3n]);

    const arrowDropNullResponse = await fetch(`${baseUrl}/_query?format=arrow&drop_null_columns=true`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "ROW answer = 42, missing = null" }),
    });
    assert.equal(arrowDropNullResponse.status, 200);
    const arrowDropNullTable = tableFromIPC(new Uint8Array(await arrowDropNullResponse.arrayBuffer()));
    assert.deepEqual(arrowDropNullTable.schema.fields.map((field) => field.name), ["answer"]);

    const asyncSubmit = await fetch(`${baseUrl}/_query/async?wait_for_completion_timeout=0s`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "ROW answer = 13", keep_on_completion: true }),
    });
    assert.equal(asyncSubmit.status, 200);
    const asyncStatus = await asyncSubmit.json();
    const asyncId = asyncSubmit.headers.get("x-elasticsearch-async-id") ?? asyncStatus.id;
    assert.equal(typeof asyncId, "string");
    for (let attempt = 0; attempt < 40; attempt++) {
      const statusResponse = await fetch(`${baseUrl}/_query/async/${asyncId}`);
      const status = await statusResponse.json();
      if (!status.is_running) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const asyncArrowResponse = await fetch(`${baseUrl}/_query/async/${asyncId}?format=arrow`);
    assert.equal(asyncArrowResponse.status, 200);
    assert.equal(asyncArrowResponse.headers.get("content-type"), "application/vnd.apache.arrow.stream");
    const asyncArrowTable = tableFromIPC(new Uint8Array(await asyncArrowResponse.arrayBuffer()));
    assert.equal(asyncArrowTable.getChildAt(0).get(0), 13n);

    const result = await request(baseUrl, "/_query", "POST", {
      query: 'ROW start = TO_DATETIME("2024-01-01T00:00:00Z"), middle = TO_DATETIME("2024-01-02T00:00:00Z"), end = TO_DATETIME("2024-01-03T00:00:00Z"), low = 1.5, high = 4.5 | EVAL dates = TO_RANGE(start, end), parsed_dates = TO_DATE_RANGE("2024-01-01T00:00:00Z..2024-01-03T00:00:00Z"), doubles = TO_RANGE(low, high), parsed_doubles = TO_DOUBLE_RANGE("1.5..4.5") | EVAL date_min = RANGE_MIN(dates), date_max = RANGE_MAX(dates), double_min = RANGE_MIN(doubles), double_max = RANGE_MAX(doubles), date_contains = RANGE_CONTAINS(dates, middle), upper_is_exclusive = RANGE_WITHIN(end, dates), subrange_is_within = RANGE_WITHIN(TO_RANGE(middle, end), dates), overlap = RANGE_INTERSECTS(dates, parsed_dates), upper_touch_does_not_overlap = RANGE_INTERSECTS(dates, TO_DATE_RANGE("2024-01-03T00:00:00Z..2024-01-04T00:00:00Z")), double_contains = RANGE_CONTAINS(doubles, 4.49), double_upper_is_exclusive = RANGE_WITHIN(high, doubles), invalid_date_range = TO_DATE_RANGE("not-a-date-range")',
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.deepEqual(result.body.columns.slice(5, 9).map((column) => column.type), ["date_range", "date_range", "double_range", "double_range"]);
    assert.deepEqual(result.body.values[0], [
      "2024-01-01T00:00:00.000Z", "2024-01-02T00:00:00.000Z", "2024-01-03T00:00:00.000Z", 1.5, 4.5,
      "2024-01-01T00:00:00.000Z..2024-01-03T00:00:00.000Z", "2024-01-01T00:00:00.000Z..2024-01-03T00:00:00.000Z",
      "1.5..4.5", "1.5..4.5", "2024-01-01T00:00:00.000Z", "2024-01-03T00:00:00.000Z", 1.5, 4.5,
      true, false, true, true, false, true, false, null,
    ]);

    const invalidTypes = await request(baseUrl, "/_query", "POST", { query: 'ROW invalid = TO_RANGE("2024-01-01", "2024-01-02")' });
    assert.equal(invalidTypes.status, 400);
    const integerRange = await request(baseUrl, "/_query", "POST", { query: "ROW range = TO_RANGE(10000000, 20000000)" });
    assert.equal(integerRange.status, 200, JSON.stringify(integerRange.body));
    assert.deepEqual(integerRange.body.values, [["1.0E7..2.0E7"]]);
    const offsetDates = await request(baseUrl, "/_query", "POST", {
      query: 'ROW range = TO_DATE_RANGE("2024-01-01T00:00:00+02:00..2024-01-02T00:00:00+02:00"), invalid_calendar = TO_DATE_RANGE("2024-02-30..2024-03-02")',
    });
    assert.equal(offsetDates.status, 200, JSON.stringify(offsetDates.body));
    assert.deepEqual(offsetDates.body.values, [["2023-12-31T22:00:00.000Z..2024-01-01T22:00:00.000Z", null]]);

    const created = await request(baseUrl, "/range-docs", "PUT", {
      mappings: { properties: { dates: { type: "date_range" }, doubles: { type: "double_range" } } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, "/range-docs/_doc/1?refresh=true", "PUT", {
      dates: { gte: "2024-01-01T00:00:00Z", lt: "2024-01-03T00:00:00Z" },
      doubles: { gte: 1.5, lt: 4.5 },
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    const mapped = await request(baseUrl, "/_query", "POST", {
      query: 'FROM range-docs | EVAL date_start = RANGE_MIN(dates), date_end = RANGE_MAX(dates), date_contains = RANGE_CONTAINS(dates, TO_DATETIME("2024-01-02T00:00:00Z")), double_contains = RANGE_CONTAINS(doubles, 4.49)',
    });
    assert.equal(mapped.status, 200, JSON.stringify(mapped.body));
    assert.deepEqual(mapped.body.values, [[
      "2024-01-01T00:00:00.000Z..2024-01-03T00:00:00.000Z", "1.5..4.5",
      "2024-01-01T00:00:00.000Z", "2024-01-03T00:00:00.000Z", true, true,
    ]]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
