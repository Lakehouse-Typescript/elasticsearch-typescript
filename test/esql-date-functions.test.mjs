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

test("ES|QL date functions provide 9.6 parsing, formatting, differences, and calendar parts", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-dates-"));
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

    const parts = await query(baseUrl, 'ROW date = TO_DATETIME("2024-02-29T13:05:06.789Z") | EVAL formatted = DATE_FORMAT("yyyy-MM-dd HH:mm:ss.SSS", date), default_format = DATE_FORMAT(date), parsed = DATE_PARSE("yyyy-MM-dd", "2024-02-29"), default_parsed = DATE_PARSE("2024-02-29T13:05:06.789Z"), day = DAY(date), month = MONTH(date), year = YEAR(date), hour = HOUR(date), day_name = DAY_NAME(date), month_name = MONTH_NAME(date), day_of_year = DATE_EXTRACT("day_of_year", date), quarter = DATE_EXTRACT("quarter_of_year", date)');
    assert.equal(parts.status, 200, JSON.stringify(parts.body));
    assert.deepEqual(parts.body.values, [[
      "2024-02-29T13:05:06.789Z",
      "2024-02-29 13:05:06.789",
      "2024-02-29T13:05:06.789Z",
      "2024-02-29T00:00:00.000Z",
      "2024-02-29T13:05:06.789Z",
      29,
      2,
      2024,
      13,
      "Thursday",
      "February",
      60,
      1,
    ]]);
    assert.deepEqual(parts.body.columns.slice(1).map((column) => column.type), [
      "keyword", "keyword", "date", "date", "long", "long", "long", "long", "keyword", "keyword", "long", "long",
    ]);

    const differences = await query(baseUrl, 'ROW end_of_year = TO_DATETIME("2023-12-31T23:59:59.999Z"), new_year = TO_DATETIME("2024-01-01T00:00:00.000Z"), jan = TO_DATETIME("2024-01-31T00:00:00.000Z"), feb = TO_DATETIME("2024-02-29T00:00:00.000Z") | EVAL whole_years = DATE_DIFF("year", end_of_year, new_year), full_months = DATE_DIFF("month", jan, feb), negative_days = DATE_DIFF("day", TO_DATETIME("2024-01-02T00:00:00.000Z"), new_year), milliseconds = DATE_DIFF("microseconds", end_of_year, new_year)');
    assert.equal(differences.status, 200, JSON.stringify(differences.body));
    assert.deepEqual(differences.body.values, [[
      "2023-12-31T23:59:59.999Z", "2024-01-01T00:00:00.000Z", "2024-01-31T00:00:00.000Z", "2024-02-29T00:00:00.000Z", 0, 1, -1, 1000,
    ]]);

    const options = await query(baseUrl, 'ROW parsed = DATE_PARSE("yyyy-MM-dd HH:mm", "2024-02-29 00:00", {time_zone: "+01:00"}), localized = DATE_PARSE("dd MMMM yyyy", "29 février 2024", {locale: "fr-FR"}), parsed_with_options_only = DATE_PARSE("2024-02-29 00:00:00", {time_zone: "UTC"}), missing = DATE_PARSE(NULL), null_date = DATE_FORMAT("yyyy-MM-dd", NULL)');
    assert.equal(options.status, 200, JSON.stringify(options.body));
    assert.deepEqual(options.body.values, [[
      "2024-02-28T23:00:00.000Z", "2024-02-29T00:00:00.000Z", "2024-02-29T00:00:00.000Z", null, null,
    ]]);

    const invalidUnit = await query(baseUrl, 'ROW difference = DATE_DIFF("fortnight", TO_DATETIME("2024-01-01"), TO_DATETIME("2024-02-01"))');
    assert.equal(invalidUnit.status, 400);
    const invalidPattern = await query(baseUrl, 'ROW parsed = DATE_PARSE("yyyy-QQ", "2024-01")');
    assert.equal(invalidPattern.status, 400);
    const invalidArity = await query(baseUrl, "ROW date = DATE_DIFF(\"day\", NOW())");
    assert.equal(invalidArity.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
