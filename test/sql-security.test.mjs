import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function basicAuthorization(username, password) {
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

async function request(baseUrl, path, method, body, authorization) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      ...(body === undefined ? {} : { "content-type": "application/json" }),
      ...(authorization === undefined ? {} : { authorization }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("SQL and EQL searches enforce Elasticsearch owner and cancellation privileges", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-security-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    securityEnabled: true,
    elasticPassword: "test-elastic-password",
    httpTls: false,
  });
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const elastic = basicAuthorization("elastic", "test-elastic-password");
    const alice = basicAuthorization("sql-alice", "test-alice-password");
    const bob = basicAuthorization("sql-bob", "test-bob-password");
    const observer = basicAuthorization("sql-observer", "test-observer-password");
    const canceller = basicAuthorization("sql-canceller", "test-canceller-password");
    const index = "sql_secure";

    for (const [role, definition] of [
      ["sql-reader", { cluster: [], indices: [{ names: [index], privileges: ["read"] }] }],
      ["sql-observer", { cluster: [], indices: [] }],
      ["sql-canceller", { cluster: ["cancel_task"], indices: [] }],
    ]) {
      const createdRole = await request(baseUrl, `/_security/role/${role}`, "PUT", definition, elastic);
      assert.equal(createdRole.status, 200, JSON.stringify(createdRole.body));
    }
    for (const [username, password, roles] of [
      ["sql-alice", "test-alice-password", ["sql-reader"]],
      ["sql-bob", "test-bob-password", ["sql-reader"]],
      ["sql-observer", "test-observer-password", ["sql-observer"]],
      ["sql-canceller", "test-canceller-password", ["sql-canceller"]],
    ]) {
      const createdUser = await request(baseUrl, `/_security/user/${username}`, "PUT", { password, roles }, elastic);
      assert.equal(createdUser.status, 200, JSON.stringify(createdUser.body));
    }

    const createdIndex = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        position: { type: "integer" },
        "@timestamp": { type: "date" },
        event: { properties: { category: { type: "keyword" } } },
      } },
    }, elastic);
    assert.equal(createdIndex.status, 200, JSON.stringify(createdIndex.body));
    for (const position of [1, 2]) {
      const indexed = await request(baseUrl, `/${index}/_doc/${position}?refresh=true`, "PUT", {
        position,
        "@timestamp": `2026-01-02T00:00:0${position}Z`,
        event: { category: "test" },
      }, elastic);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const deniedQuery = await request(baseUrl, "/_sql", "POST", {
      query: `SELECT position FROM ${index}`,
    }, observer);
    assert.equal(deniedQuery.status, 403, JSON.stringify(deniedQuery.body));

    const alicePage = await request(baseUrl, "/_sql", "POST", {
      query: `SELECT position FROM ${index} ORDER BY position`,
      fetch_size: 1,
    }, alice);
    assert.equal(alicePage.status, 200, JSON.stringify(alicePage.body));
    assert.equal(typeof alicePage.body.cursor, "string");
    const bobPage = await request(baseUrl, "/_sql", "POST", { cursor: alicePage.body.cursor }, bob);
    assert.equal(bobPage.status, 403, JSON.stringify(bobPage.body));
    const bobClose = await request(baseUrl, "/_sql/close", "POST", { cursor: alicePage.body.cursor }, bob);
    assert.equal(bobClose.status, 403, JSON.stringify(bobClose.body));
    const aliceClose = await request(baseUrl, "/_sql/close", "POST", { cursor: alicePage.body.cursor }, alice);
    assert.deepEqual(aliceClose.body, { succeeded: true });

    const asyncSearch = await request(baseUrl, "/_sql", "POST", {
      query: `SELECT position FROM ${index} ORDER BY position`,
      fetch_size: 1,
      wait_for_completion_timeout: 0,
      keep_on_completion: true,
    }, alice);
    assert.equal(asyncSearch.status, 200, JSON.stringify(asyncSearch.body));
    assert.equal(typeof asyncSearch.body.id, "string");
    const asyncPath = `/_sql/async/${asyncSearch.body.id}`;
    const statusPath = `/_sql/async/status/${asyncSearch.body.id}`;
    const aliceStatus = await request(baseUrl, statusPath, "GET", undefined, alice);
    assert.equal(aliceStatus.status, 200, JSON.stringify(aliceStatus.body));
    const bobStatus = await request(baseUrl, statusPath, "GET", undefined, bob);
    assert.equal(bobStatus.status, 403, JSON.stringify(bobStatus.body));
    const bobResults = await request(baseUrl, asyncPath, "GET", undefined, bob);
    assert.equal(bobResults.status, 403, JSON.stringify(bobResults.body));
    const bobDelete = await request(baseUrl, `/_sql/async/delete/${asyncSearch.body.id}`, "DELETE", undefined, bob);
    assert.equal(bobDelete.status, 403, JSON.stringify(bobDelete.body));

    const aliceResults = await request(baseUrl, asyncPath, "GET", undefined, alice);
    assert.equal(aliceResults.status, 200, JSON.stringify(aliceResults.body));
    assert.deepEqual(aliceResults.body.rows, [[1]]);
    assert.equal(typeof aliceResults.body.cursor, "string");
    const cancelOtherSearch = await request(baseUrl, `/_sql/async/delete/${asyncSearch.body.id}`, "DELETE", undefined, canceller);
    assert.deepEqual(cancelOtherSearch.body, { acknowledged: true });

    const asyncEql = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: "any where position >= 1",
      wait_for_completion_timeout: 0,
      keep_on_completion: true,
    }, alice);
    assert.equal(asyncEql.status, 200, JSON.stringify(asyncEql.body));
    assert.equal(typeof asyncEql.body.id, "string");
    const eqlStatusPath = `/_eql/search/status/${asyncEql.body.id}`;
    const eqlResultsPath = `/_eql/search/${asyncEql.body.id}`;
    const aliceEqlStatus = await request(baseUrl, eqlStatusPath, "GET", undefined, alice);
    assert.equal(aliceEqlStatus.status, 200, JSON.stringify(aliceEqlStatus.body));
    const aliceEqlResults = await request(baseUrl, eqlResultsPath, "GET", undefined, alice);
    assert.equal(aliceEqlResults.status, 200, JSON.stringify(aliceEqlResults.body));
    assert.equal(aliceEqlResults.body.hits.total.value, 2);
    const bobEqlResults = await request(baseUrl, eqlResultsPath, "GET", undefined, bob);
    assert.equal(bobEqlResults.status, 404, JSON.stringify(bobEqlResults.body));
    const bobEqlDelete = await request(baseUrl, eqlResultsPath, "DELETE", undefined, bob);
    assert.equal(bobEqlDelete.status, 404, JSON.stringify(bobEqlDelete.body));
    const cancelOtherEql = await request(baseUrl, eqlResultsPath, "DELETE", undefined, canceller);
    assert.deepEqual(cancelOtherEql.body, { acknowledged: true });
    const deletedEqlStatus = await request(baseUrl, eqlStatusPath, "GET", undefined, alice);
    assert.equal(deletedEqlStatus.status, 404, JSON.stringify(deletedEqlStatus.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
