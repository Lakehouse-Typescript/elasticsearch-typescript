import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("search and count apply Elasticsearch index options to explicit and implicit targets", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-search-index-options-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "search-index-options-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  for (const [name, hidden] of [["search-open", false], ["search-hidden", true], ["search-closed", false]]) {
    const created = await request(baseUrl, `/${name}`, "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0, ...(hidden ? { "index.hidden": true } : {}) },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, `/${name}/_doc/one`, "PUT", { value: name });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  }
  const closed = await request(baseUrl, "/search-closed/_close", "POST");
  assert.equal(closed.status, 200, JSON.stringify(closed.body));

  const defaultSearch = await request(baseUrl, "/_search?size=100");
  assert.equal(defaultSearch.status, 200, JSON.stringify(defaultSearch.body));
  assert.deepEqual(defaultSearch.body.hits.hits.map(({ _index }) => _index), ["search-open"]);

  const expandedSearch = await request(baseUrl, "/_search?size=100&expand_wildcards=open%2Chidden");
  assert.equal(expandedSearch.status, 200, JSON.stringify(expandedSearch.body));
  assert.deepEqual(expandedSearch.body.hits.hits.map(({ _index }) => _index).sort(), ["search-hidden", "search-open"]);

  const hiddenOnly = await request(baseUrl, "/_search?size=100&expand_wildcards=hidden");
  assert.equal(hiddenOnly.status, 200, JSON.stringify(hiddenOnly.body));
  assert.deepEqual(hiddenOnly.body.hits.hits, []);

  const explicitHidden = await request(baseUrl, "/search-hidden/_search");
  assert.equal(explicitHidden.status, 200, JSON.stringify(explicitHidden.body));
  assert.equal(explicitHidden.body.hits.total.value, 1);

  const expandedCount = await request(baseUrl, "/_count?expand_wildcards=open%2Chidden");
  assert.equal(expandedCount.status, 200, JSON.stringify(expandedCount.body));
  assert.equal(expandedCount.body.count, 2);

  const defaultCount = await request(baseUrl, "/_count");
  assert.equal(defaultCount.status, 200, JSON.stringify(defaultCount.body));
  assert.equal(defaultCount.body.count, 1);

  const missingIgnored = await request(baseUrl, "/missing-index/_search?ignore_unavailable=true");
  assert.equal(missingIgnored.status, 200, JSON.stringify(missingIgnored.body));
  assert.deepEqual(missingIgnored.body.hits.hits, []);

  const missingDisallowed = await request(baseUrl, "/missing-*/_search?allow_no_indices=false");
  assert.equal(missingDisallowed.status, 404, JSON.stringify(missingDisallowed.body));

  const closedExplicit = await request(baseUrl, "/search-closed/_search");
  assert.equal(closedExplicit.status, 400, JSON.stringify(closedExplicit.body));
  assert.equal(closedExplicit.body.error.type, "index_closed_exception");

  const closedWildcard = await request(baseUrl, "/_search?expand_wildcards=all");
  assert.equal(closedWildcard.status, 400, JSON.stringify(closedWildcard.body));
  assert.equal(closedWildcard.body.error.type, "index_closed_exception");
});
