import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { EsqlCategorizer } from "../dist/core/esql-categorize.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function post(baseUrl, path, body = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function put(baseUrl, path, body) {
  const response = await fetch(baseUrl + path, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

function rowsByColumn(result) {
  return result.values.map((values) => Object.fromEntries(
    result.columns.map((column, position) => [column.name, values[position]]),
  ));
}

test("ES|QL CATEGORIZE groups similar text and supports its output options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-categorize-"));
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
    const query = "ROW message=[\"Connected to 10.1.0.1\",\"Connected to 10.1.0.2\",\"Connected to 10.1.0.3\",\"Connection error\",\"Connection error\",\"Connection error\",\"Disconnected\"] | MV_EXPAND message | STATS count=COUNT() BY category=CATEGORIZE(message) | SORT count DESC, category";

    const basicLicense = await post(baseUrl, "/_query", { query });
    assert.equal(basicLicense.status, 403, JSON.stringify(basicLicense.body));

    const trial = await post(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true");
    assert.equal(trial.status, 200, JSON.stringify(trial.body));
    assert.equal(trial.body.type, "platinum");

    const categorized = await post(baseUrl, "/_query", { query, drop_null_columns: false });
    assert.equal(categorized.status, 200, JSON.stringify(categorized.body));
    assert.deepEqual(Object.fromEntries(categorized.body.columns.map(({ name, type }) => [name, type])), {
      category: "keyword",
      count: "long",
    });
    assert.deepEqual(rowsByColumn(categorized.body), [
      { category: ".*?Connected.+?to.*?", count: 3 },
      { category: ".*?Connection.+?error.*?", count: 3 },
      { category: ".*?Disconnected.*?", count: 1 },
    ]);

    const tokens = await post(baseUrl, "/_query", {
      query: "ROW message=[\"Connected to 10.1.0.1\",\"Connected to 10.1.0.2\",\"Connected to 10.1.0.3\"] | MV_EXPAND message | STATS count=COUNT() BY category=CATEGORIZE(message, {\"output_format\":\"tokens\"}) | SORT category",
      drop_null_columns: false,
    });
    assert.equal(tokens.status, 200, JSON.stringify(tokens.body));
    assert.deepEqual(rowsByColumn(tokens.body), [{ category: "Connected to", count: 3 }]);

    const distinct = await post(baseUrl, "/_query", {
      query: "ROW message=[\"Connected to 10.1.0.1\",\"Connected to 10.1.0.2\",\"Connected to 10.1.0.3\"] | MV_EXPAND message | STATS count=COUNT() BY category=CATEGORIZE(message, {\"similarity_threshold\":99}) | SORT category",
      drop_null_columns: false,
    });
    assert.equal(distinct.status, 200, JSON.stringify(distinct.body));
    assert.deepEqual(rowsByColumn(distinct.body), [
      { category: ".*?Connected.+?to.+?10\\.1\\.0\\.1.*?", count: 1 },
      { category: ".*?Connected.+?to.+?10\\.1\\.0\\.2.*?", count: 1 },
      { category: ".*?Connected.+?to.+?10\\.1\\.0\\.3.*?", count: 1 },
    ]);

    const multiValue = await post(baseUrl, "/_query", {
      query: "ROW message=[\"connected to first\",\"disconnected\"] | STATS count=COUNT() BY category=CATEGORIZE(message, {\"output_format\":\"tokens\"}) | SORT category",
      drop_null_columns: false,
    });
    assert.equal(multiValue.status, 200, JSON.stringify(multiValue.body));
    assert.deepEqual(rowsByColumn(multiValue.body), [
      { category: "connected to first", count: 1 },
      { category: "disconnected", count: 1 },
    ]);

    const dateWords = await post(baseUrl, "/_query", {
      query: "ROW message=[\"Mon Tue connected to a\",\"Jul Aug connected to b September\",\"UTC connected GMT to c UTC\",null,\"   \",\"\"] | MV_EXPAND message | STATS count=COUNT() BY category=CATEGORIZE(message, {\"output_format\":\"tokens\"}) | SORT category",
      drop_null_columns: false,
    });
    assert.equal(dateWords.status, 200, JSON.stringify(dateWords.body));
    assert.deepEqual(rowsByColumn(dateWords.body), [
      { category: "connected to", count: 3 },
      { category: null, count: 3 },
    ]);

    const configuredAnalyzer = await post(baseUrl, "/_query", {
      query: "ROW message=[\"Connected to 10.1.0.1\",\"Connected to 10.1.0.2\",\"Connected to 10.1.0.3\"] | MV_EXPAND message | STATS count=COUNT() BY category=CATEGORIZE(message, {\"analyzer\":\"stop\"}) | SORT count DESC, category",
      drop_null_columns: false,
    });
    assert.equal(configuredAnalyzer.status, 200, JSON.stringify(configuredAnalyzer.body));
    assert.deepEqual(rowsByColumn(configuredAnalyzer.body), [{ category: ".*?connected.*?", count: 3 }]);

    const customIndex = await put(baseUrl, "/categorize-custom", {
      settings: {
        analysis: {
          analyzer: {
            categorize_whitespace: { type: "custom", tokenizer: "whitespace", filter: ["lowercase"] },
          },
        },
      },
      mappings: { properties: { message: { type: "keyword" } } },
    });
    assert.equal(customIndex.status, 200, JSON.stringify(customIndex.body));
    for (const [id, message] of [["1", "Node failure"], ["2", "node failure"]]) {
      const indexed = await put(baseUrl, "/categorize-custom/_doc/" + id + "?refresh=true", { message });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const customAnalyzer = await post(baseUrl, "/_query", {
      query: "FROM categorize-custom | STATS count=COUNT() BY category=CATEGORIZE(message, {\"analyzer\":\"categorize_whitespace\",\"output_format\":\"tokens\"}) | SORT category",
      drop_null_columns: false,
    });
    assert.equal(customAnalyzer.status, 200, JSON.stringify(customAnalyzer.body));
    assert.deepEqual(rowsByColumn(customAnalyzer.body), [{ category: "node failure", count: 2 }]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL CATEGORIZE validates placement, types, and options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-categorize-validation-"));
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
    const trial = await post(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true");
    assert.equal(trial.status, 200, JSON.stringify(trial.body));

    const invalidQueries = [
      "ROW message=\"connected\" | EVAL category=CATEGORIZE(message)",
      "ROW message=\"connected\" | INLINE STATS count=COUNT() BY category=CATEGORIZE(message)",
      "ROW value=1 | STATS count=COUNT() BY category=CATEGORIZE(value)",
      "ROW message=\"connected\" | STATS count=COUNT() BY category=CATEGORIZE(message, {\"output_format\":\"json\"})",
      "ROW message=\"connected\" | STATS count=COUNT() BY category=CATEGORIZE(message, {\"similarity_threshold\":0})",
      "ROW message=\"connected\" | STATS count=COUNT() BY category=CATEGORIZE(message), other=CATEGORIZE(message)",
      "ROW message=null | STATS count=COUNT() BY category=CATEGORIZE(message, {\"analyzer\":\"missing\"})",
    ];
    for (const query of invalidQueries) {
      const response = await post(baseUrl, "/_query", { query });
      assert.equal(response.status, 400, `${query}\n${JSON.stringify(response.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL CATEGORIZE token labels enforce the UTF-8 key-size budget", () => {
  const categorizer = new EsqlCategorizer({ outputFormat: "tokens", similarityThreshold: 70 });
  const accepted = categorizer.categorize("é".repeat(5000));
  const truncated = categorizer.categorize("ø".repeat(5001));

  assert.equal(categorizer.label(accepted)?.length, 5000);
  assert.equal(categorizer.label(truncated), "");
});
