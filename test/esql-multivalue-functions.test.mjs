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

test("ES|QL multivalue functions provide 9.6 collection, reduction and predicate behavior", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-mv-"));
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
    const result = await query(baseUrl, `ROW a = [1, 2, 2, 4], b = [2, 4], words = ["x", "y", "z"], ranks = [70.0, 45.0, 21.0, 21.0, 21.0]
      | EVAL appended = MV_APPEND(a, b), average = MV_AVG(a), joined = MV_CONCAT(words, "-"), contains = MV_CONTAINS(a, b), count = MV_COUNT(a), unique = MV_DEDUPE(a), difference = MV_DIFFERENCE(a, b), first = MV_FIRST(a), greater = MV_GREATER(a, 4, {"include_bound": true}), in_range = MV_IN_RANGE(a, 2, 4), intersection = MV_INTERSECTION(a, b), intersects = MV_INTERSECTS(a, b), last = MV_LAST(a), less = MV_LESS(a, 0), like = MV_LIKE(words, "?"), maximum = MV_MAX(a), median = MV_MEDIAN(a), mad = MV_MEDIAN_ABSOLUTE_DEVIATION(a), minimum = MV_MIN(a), p50 = MV_PERCENTILE(a, 50), weighted = MV_PSERIES_WEIGHTED_SUM(ranks, 1.5), regex = MV_RLIKE(words, "x|z"), slice = MV_SLICE(a, -3, -1), sorted = MV_SORT(a, "DESC"), total = MV_SUM(a), union = MV_UNION(a, b), zipped = MV_ZIP(words, ["1", "2"]), open_range = MV_IN_RANGE(a, 1, 4, {"include_lower": false, "include_upper": false})`);
    assert.equal(result.status, 200, JSON.stringify(result.body));
    const columnNames = result.body.columns.map((column) => column.name);
    const row = result.body.values[0];
    const value = (name) => row[columnNames.indexOf(name)];
    assert.deepEqual(value("appended"), [1, 2, 2, 4, 2, 4]);
    assert.equal(value("average"), 2.25);
    assert.equal(value("joined"), "x-y-z");
    assert.equal(value("contains"), true);
    assert.equal(value("count"), 4);
    assert.deepEqual(value("unique"), [1, 2, 4]);
    assert.equal(value("difference"), 1);
    assert.equal(value("first"), 1);
    assert.equal(value("greater"), true);
    assert.equal(value("in_range"), true);
    assert.deepEqual(value("intersection"), [2, 4]);
    assert.equal(value("intersects"), true);
    assert.equal(value("last"), 4);
    assert.equal(value("less"), false);
    assert.equal(value("like"), true);
    assert.equal(value("maximum"), 4);
    assert.equal(value("median"), 2);
    assert.equal(value("mad"), 0);
    assert.equal(value("minimum"), 1);
    assert.equal(value("p50"), 2);
    assert.ok(Math.abs(value("weighted") - 94.45465156212452) < 1e-12);
    assert.equal(value("regex"), true);
    assert.deepEqual(value("slice"), [2, 2, 4]);
    assert.deepEqual(value("sorted"), [4, 2, 2, 1]);
    assert.equal(value("total"), 9);
    assert.deepEqual(value("union"), [1, 2, 4]);
    assert.deepEqual(value("zipped"), ["x,1", "y,2", "z"]);
    assert.equal(value("open_range"), true);

    const nulls = await query(baseUrl, "ROW absent = NULL, values = [1, 2], empty = [] | EVAL null_count = MV_COUNT(absent), empty_subset = MV_CONTAINS(absent, empty), null_intersection = MV_INTERSECTS(absent, values), empty_slice = MV_SLICE(values, 5), zip_with_null = MV_ZIP(absent, [\"x\", \"y\"]), invalid_percentile = MV_PERCENTILE(values, 101)");
    assert.equal(nulls.status, 200, JSON.stringify(nulls.body));
    assert.deepEqual(nulls.body.values[0].slice(-6), [null, true, false, null, ["x", "y"], null]);

    const invalidSort = await query(baseUrl, "ROW values = [1, 2] | EVAL sorted = MV_SORT(values, \"SIDEWAYS\")");
    assert.equal(invalidSort.status, 400);
    const invalidOption = await query(baseUrl, "ROW values = [1, 2] | EVAL result = MV_GREATER(values, 1, {\"include_lower\": true})");
    assert.equal(invalidOption.status, 400);
    const dynamicPattern = await query(baseUrl, "ROW values = [\"x\"], pattern = \"x\" | EVAL result = MV_LIKE(values, pattern)");
    assert.equal(dynamicPattern.status, 400);
    const invalidSlice = await query(baseUrl, "ROW values = [1, 2] | EVAL result = MV_SLICE(values, -1, 0)");
    assert.equal(invalidSlice.status, 400);
    const nullOrder = await query(baseUrl, "ROW values = [1, 2] | EVAL result = MV_SORT(values, NULL)");
    assert.equal(nullOrder.status, 400);
    const nonNumericReduction = await query(baseUrl, "ROW values = [\"x\"] | EVAL result = MV_SUM(values)");
    assert.equal(nonNumericReduction.status, 400);
    const interpolation = await query(baseUrl, "ROW decimals = [1.5, 2.5], integers = [1, 2] | EVAL decimal_median = MV_MEDIAN(decimals), decimal_p50 = MV_PERCENTILE(decimals, 50), integer_p50 = MV_PERCENTILE(integers, 50), single_slice = MV_SLICE(integers, -1)");
    assert.equal(interpolation.status, 200, JSON.stringify(interpolation.body));
    assert.deepEqual(interpolation.body.values[0].slice(-4), [2, 2, 1, 2]);
    const luceneRegex = await query(baseUrl, "ROW values = [\"5\"] | EVAL interval = MV_RLIKE(values, \"<1-10>\"), complement = MV_RLIKE(values, \"~5\")");
    assert.equal(luceneRegex.status, 200, JSON.stringify(luceneRegex.body));
    assert.deepEqual(luceneRegex.body.values[0].slice(-2), [true, false]);
    const invalidRegex = await query(baseUrl, "ROW values = NULL | EVAL match = MV_RLIKE(values, \"[\")");
    assert.equal(invalidRegex.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
