import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "POST", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: body === undefined ? {} : { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await response.text();
  let parsed = text;
  try { parsed = JSON.parse(text); } catch {}
  return { status: response.status, headers: response.headers, body: parsed };
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function startServer(dataPath, clusterName, configPath) {
  return listenElasticsearchServer({
    dataPath,
    ...(configPath === undefined ? {} : { configPath }),
    clusterName,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
}

test("SQL metadata commands report local catalogs, tables, columns, and executable functions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-metadata-"));
  const server = await startServer(dataPath, "sql-metadata-test");
  try {
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const index = await request(baseUrl, "/metadata_people", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      aliases: { metadata_people_view: {} },
      mappings: { properties: {
        address: { properties: { city: { type: "keyword" } } },
        age: { type: "integer" },
        born: { type: "date" },
        name: { type: "text", fields: { raw: { type: "keyword" } } },
      } },
    });
    assert.equal(index.status, 200, JSON.stringify(index.body));
    const hidden = await request(baseUrl, "/metadata_hidden", "PUT", {
      settings: { "index.hidden": true },
      mappings: { properties: { internal: { type: "keyword" } } },
    });
    assert.equal(hidden.status, 200, JSON.stringify(hidden.body));
    const frozen = await request(baseUrl, "/metadata_frozen", "PUT", {
      settings: { "index.frozen": true },
      mappings: { properties: { archived: { type: "keyword" } } },
    });
    assert.equal(frozen.status, 200, JSON.stringify(frozen.body));
    const template = await request(baseUrl, "/_index_template/metadata_events_template", "PUT", {
      index_patterns: ["metadata-events"],
      data_stream: {},
      template: { mappings: { properties: { "@timestamp": { type: "date" }, event: { type: "keyword" } } } },
    });
    assert.equal(template.status, 200, JSON.stringify(template.body));
    const stream = await request(baseUrl, "/_data_stream/metadata-events", "PUT");
    assert.equal(stream.status, 200, JSON.stringify(stream.body));

    const catalogs = await request(baseUrl, "/_sql", "POST", { query: "SHOW CATALOGS" });
    assert.equal(catalogs.status, 200, JSON.stringify(catalogs.body));
    assert.deepEqual(catalogs.body.columns, [{ name: "name", type: "keyword" }, { name: "type", type: "keyword" }]);
    assert.deepEqual(catalogs.body.rows, [["sql-metadata-test", "local"]]);

    const tables = await request(baseUrl, "/_sql", "POST", { query: "SHOW TABLES" });
    assert.equal(tables.status, 200, JSON.stringify(tables.body));
    assert.deepEqual(tables.body.columns.map(({ name }) => name), ["catalog", "name", "type", "kind"]);
    assert.ok(tables.body.rows.some((row) => row[1] === "metadata_people" && row[2] === "TABLE" && row[3] === "INDEX"));
    assert.ok(tables.body.rows.some((row) => row[1] === "metadata_people_view" && row[2] === "VIEW" && row[3] === "ALIAS"));
    assert.ok(tables.body.rows.some((row) => row[1] === "metadata-events" && row[3] === "DATA_STREAM"));
    assert.ok(!tables.body.rows.some((row) => row[1] === "metadata_hidden" || row[1].startsWith(".ds-metadata-events")));
    assert.ok(!tables.body.rows.some((row) => row[1] === "metadata_frozen"));
    const frozenTables = await request(baseUrl, "/_sql", "POST", { query: "SHOW TABLES INCLUDE FROZEN" });
    assert.ok(frozenTables.body.rows.some((row) => row[1] === "metadata_frozen"));

    const matchingTables = await request(baseUrl, "/_sql", "POST", {
      query: "SHOW TABLES CATALOG LIKE 'sql-metadata%' LIKE 'metadata_peo%'",
    });
    assert.equal(matchingTables.status, 200, JSON.stringify(matchingTables.body));
    assert.deepEqual(matchingTables.body.rows.map((row) => row[1]), ["metadata_people", "metadata_people_view"]);
    const excludedTable = await request(baseUrl, "/_sql", "POST", { query: 'SHOW TABLES "*,-metadata_people"' });
    assert.ok(!excludedTable.body.rows.some((row) => row[1] === "metadata_people"));
    const wildcardTable = await request(baseUrl, "/_sql", "POST", { query: "SHOW TABLES metadata_peo*" });
    assert.ok(wildcardTable.body.rows.some((row) => row[1] === "metadata_people"));

    const columns = await request(baseUrl, "/_sql", "POST", { query: "SHOW COLUMNS FROM metadata_people" });
    assert.equal(columns.status, 200, JSON.stringify(columns.body));
    assert.deepEqual(columns.body.columns.map(({ name }) => name), ["column", "type", "mapping"]);
    assert.deepEqual(columns.body.rows, [
      ["address", "STRUCT", "object"],
      ["address.city", "VARCHAR", "keyword"],
      ["age", "INTEGER", "integer"],
      ["born", "TIMESTAMP", "datetime"],
      ["name", "VARCHAR", "text"],
      ["name.raw", "VARCHAR", "keyword"],
    ]);
    const described = await request(baseUrl, "/_sql", "POST", { query: "DESC metadata_people" });
    assert.equal(described.status, 200, JSON.stringify(described.body));
    assert.deepEqual(described.body.rows, columns.body.rows);
    const describedTable = await request(baseUrl, "/_sql", "POST", { query: "DESCRIBE TABLE metadata_people" });
    assert.equal(describedTable.status, 200, JSON.stringify(describedTable.body));
    assert.deepEqual(describedTable.body.rows, columns.body.rows);
    const columnsByPattern = await request(baseUrl, "/_sql", "POST", { query: "SHOW COLUMNS FROM LIKE 'metadata_people%'" });
    assert.equal(columnsByPattern.status, 200, JSON.stringify(columnsByPattern.body));
    assert.deepEqual(columnsByPattern.body.rows, columns.body.rows);
    const frozenColumns = await request(baseUrl, "/_sql", "POST", { query: "SHOW COLUMNS INCLUDE FROZEN FROM metadata_frozen" });
    assert.equal(frozenColumns.status, 200, JSON.stringify(frozenColumns.body));
    assert.deepEqual(frozenColumns.body.rows, [["archived", "VARCHAR", "keyword"]]);

    const functions = await request(baseUrl, "/_sql", "POST", { query: "SHOW FUNCTIONS LIKE 'ABS'" });
    assert.equal(functions.status, 200, JSON.stringify(functions.body));
    assert.deepEqual(functions.body.rows, [["ABS", "SCALAR"]]);
    const aggregateFunctions = await request(baseUrl, "/_sql", "POST", { query: "SHOW FUNCTIONS LIKE 'COUNT'" });
    assert.deepEqual(aggregateFunctions.body.rows, [["COUNT", "AGGREGATE"]]);
    const statisticalAggregateFunctions = await request(baseUrl, "/_sql", "POST", { query: "SHOW FUNCTIONS LIKE 'STDDEV_POP'" });
    assert.deepEqual(statisticalAggregateFunctions.body.rows, [["STDDEV_POP", "AGGREGATE"]]);
    const percentileAggregateFunctions = await request(baseUrl, "/_sql", "POST", { query: "SHOW FUNCTIONS LIKE 'PERCENTILE%'" });
    assert.deepEqual(percentileAggregateFunctions.body.rows, [
      ["PERCENTILE", "AGGREGATE"], ["PERCENTILE_RANK", "AGGREGATE"],
    ]);
    for (const name of ["KURTOSIS", "MAD", "SKEWNESS"]) {
      const functionResult = await request(baseUrl, "/_sql", "POST", { query: `SHOW FUNCTIONS LIKE '${name}'` });
      assert.deepEqual(functionResult.body.rows, [[name, "AGGREGATE"]]);
    }
    const unsupportedFunction = await request(baseUrl, "/_sql", "POST", { query: "SHOW FUNCTIONS LIKE 'FORMAT'" });
    assert.deepEqual(unsupportedFunction.body.rows, []);

    const csv = await request(baseUrl, "/_sql?format=csv", "POST", { query: "SHOW CATALOGS" });
    assert.equal(csv.status, 200);
    assert.equal(csv.headers.get("content-type"), "text/csv; charset=utf-8");
    assert.equal(csv.body, "name,type\nsql-metadata-test,local\n");
    const columnar = await request(baseUrl, "/_sql", "POST", { query: "SHOW CATALOGS", columnar: true });
    assert.deepEqual(columnar.body.rows, [["sql-metadata-test"], ["local"]]);
    const invalid = await request(baseUrl, "/_sql", "POST", { query: "SHOW COLUMNS" });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
  } finally {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("SQL metadata commands include configured remote catalogs and mappings", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-metadata-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-metadata-local-")),
  ]);
  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-metadata-config-"));
  await writeFile(join(configPath, "elasticsearch.yml"), "transport:\n  compress: true\n");
  const servers = [];
  try {
    const remote = await startServer(dataPaths[0], "sql-metadata-remote");
    servers.push(remote);
    const local = await startServer(dataPaths[1], "sql-metadata-local", configPath);
    servers.push(local);
    const remoteUrl = `http://127.0.0.1:${remote.address().port}`;
    const localUrl = `http://127.0.0.1:${local.address().port}`;
    const remoteIndex = await request(remoteUrl, "/remote_notes", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      aliases: { remote_notes_view: {} },
      mappings: { properties: { body: { type: "text" }, published: { type: "date" } } },
    });
    assert.equal(remoteIndex.status, 200, JSON.stringify(remoteIndex.body));
    const nodes = await request(remoteUrl, "/_nodes/_local", "GET");
    const node = Object.values(nodes.body.nodes)[0];
    const configured = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [node.transport_address], "cluster.remote.warehouse.skip_unavailable": false },
    });
    assert.equal(configured.status, 200, JSON.stringify(configured.body));

    const catalogs = await request(localUrl, "/_sql", "POST", { query: "SHOW CATALOGS" });
    assert.equal(catalogs.status, 200, JSON.stringify(catalogs.body));
    assert.ok(catalogs.body.rows.some((row) => row[0] === "warehouse" && row[1] === "remote"));
    const tables = await request(localUrl, "/_sql", "POST", { query: "SHOW TABLES CATALOG 'warehouse'" });
    assert.equal(tables.status, 200, JSON.stringify(tables.body));
    assert.ok(tables.body.rows.some((row) => row[0] === "warehouse" && row[1] === "remote_notes"));
    assert.ok(tables.body.rows.some((row) => row[1] === "remote_notes_view" && row[3] === "ALIAS"));
    const columns = await request(localUrl, "/_sql", "POST", {
      query: "SHOW COLUMNS CATALOG warehouse FROM remote_notes",
    });
    assert.equal(columns.status, 200, JSON.stringify(columns.body));
    assert.deepEqual(columns.body.rows, [
      ["body", "VARCHAR", "text"],
      ["published", "TIMESTAMP", "datetime"],
    ]);
  } finally {
    await Promise.all(servers.map(closeServer));
    await Promise.all(dataPaths.map((path) => rm(path, { recursive: true, force: true })));
    await rm(configPath, { recursive: true, force: true });
  }
});
