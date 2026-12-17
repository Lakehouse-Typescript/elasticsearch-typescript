import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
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

test("search API q parameter parses regular-expression terms and enforces the expensive-query setting", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-query-string-"));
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
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;

  const created = await request(baseUrl, "/query-string-events", "PUT", {
    settings: { number_of_replicas: 0 },
    mappings: { properties: { title: { type: "text" } } },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const indexed = await request(baseUrl, "/query-string-events/_doc/one?refresh=true", "PUT", {
    title: "elasticsearch guide",
  });
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

  const setting = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "search.allow_expensive_queries": false },
  });
  assert.equal(setting.status, 200, JSON.stringify(setting.body));
  const query = new URLSearchParams({ q: "title:/elastic.*/" });
  const blocked = await request(baseUrl, `/query-string-events/_search?${query}`, "GET");
  assert.equal(blocked.status, 400, JSON.stringify(blocked.body));
  assert.match(JSON.stringify(blocked.body), /search\.allow_expensive_queries/u);

  const reset = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "search.allow_expensive_queries": null },
  });
  assert.equal(reset.status, 200, JSON.stringify(reset.body));
  const allowed = await request(baseUrl, `/query-string-events/_search?${query}`, "GET");
  assert.equal(allowed.status, 200, JSON.stringify(allowed.body));
  assert.equal(allowed.body.hits.total.value, 1);
});

test("query_string supports grouped clauses, field scopes, and group boosts", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-query-string-groups-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "query-string-groups-test", undefined, join(dataPath, "config"));
    await engine.createIndex("query-string-groups", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { count: { type: "integer" }, status: { type: "keyword" }, title: { type: "text" } } },
    });
    for (const [id, status, title, count] of [
      ["1", "active", "quick brown fox", 10],
      ["2", "pending", "quick fox", 15],
      ["3", "archived", "brown fox", 20],
      ["4", "active", "quick dog", 25],
    ]) {
      await engine.indexDocument("query-string-groups", id, { status, title, count });
    }
    await engine.indexDocument("query-string-groups", "5", { title: "quick fox", count: 30 });
    await engine.indexDocument("query-string-groups", "6", { status: null, title: "quiet owl", count: 35 });
    await engine.indexDocument("query-string-groups", "7", { status: [], title: "quiet owl", count: 40 });
    const ids = (query) => engine.search("query-string-groups", {
      query: { query_string: { query, fields: ["title"] } },
    }).hits.hits.map((hit) => hit._id).sort();

    assert.deepEqual(ids("(quick OR brown) AND fox"), ["1", "2", "3", "5"]);
    assert.deepEqual(ids("status:(active OR pending)"), ["1", "2", "4"]);
    assert.deepEqual(ids("status:(active OR pending) AND title:fox"), ["1", "2"]);
    assert.deepEqual(ids("quick OR brown AND fox"), ["1", "3"]);
    assert.deepEqual(ids("status:*").sort(), ["1", "2", "3", "4"]);
    assert.deepEqual(ids("_exists_:status").sort(), ["1", "2", "3", "4"]);
    assert.deepEqual(ids("count:[10 TO 20]"), ["1", "2", "3"]);
    assert.deepEqual(ids("count:{10 TO 20}"), ["2"]);
    assert.deepEqual(ids("count:[10 TO 20}"), ["1", "2"]);
    assert.deepEqual(ids("count:[10 TO *]"), ["1", "2", "3", "4", "5", "6", "7"]);
    assert.deepEqual(ids("count:>=15"), ["2", "3", "4", "5", "6", "7"]);
    assert.deepEqual(ids("count:(>=15 AND <25)"), ["2", "3"]);
    const regexpIds = (query) => engine.search("query-string-groups", { query }).hits.hits.map((hit) => hit._id).sort();
    assert.deepEqual(regexpIds({ regexp: { status: { value: "a.*&.*e", flags: "INTERSECTION" } } }), ["1", "4"]);
    assert.deepEqual(regexpIds({ regexp: { status: { value: "ACTIVE", case_insensitive: true } } }), ["1", "4"]);
    assert.deepEqual(regexpIds({ regexp: { status: { value: "a.*&.*e", flags: "NONE" } } }), []);
    assert.deepEqual(regexpIds({ query_string: { query: "status:/a.*&.*e/", fields: ["title"] } }), ["1", "4"]);
    assert.deepEqual(regexpIds({ regexp: { title: "quick.*" } }), ["1", "2", "4", "5"]);

    const plainScore = engine.search("query-string-groups", {
      query: { query_string: { query: "quick OR brown", fields: ["title"] } },
    }).hits.hits.find((hit) => hit._id === "1")?._score;
    const boostedScore = engine.search("query-string-groups", {
      query: { query_string: { query: "(quick OR brown)^2", fields: ["title"] } },
    }).hits.hits.find((hit) => hit._id === "1")?._score;
    assert.ok(typeof plainScore === "number" && typeof boostedScore === "number" && boostedScore > plainScore);
    assert.throws(() => engine.search("query-string-groups", {
      query: { query_string: { query: "(quick OR brown", fields: ["title"] } },
    }), (error) => error.statusCode === 400 && /unmatched opening parenthesis/u.test(error.message));
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
