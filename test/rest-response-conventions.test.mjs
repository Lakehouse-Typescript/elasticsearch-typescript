import assert from "node:assert/strict";
import test from "node:test";

import { applyFilterPath, parseFilterPath } from "../dist/http/filter-path.js";
import { createElasticsearchTestServer } from "../dist/testing/index.js";

async function withServer(run) {
  const elasticsearch = await createElasticsearchTestServer();
  const request = async (method, path, body, contentType = "application/json") => {
    const response = await fetch(`${elasticsearch.url}${path}`, {
      method,
      signal: AbortSignal.timeout(10_000),
      ...(body === undefined ? {} : {
        headers: { "content-type": contentType },
        body: typeof body === "string" ? body : JSON.stringify(body),
      }),
    });
    const text = await response.text();
    const isJson = response.headers.get("content-type")?.startsWith("application/json");
    return { status: response.status, text, body: isJson && text ? JSON.parse(text) : undefined };
  };
  try {
    await run(request);
  } finally {
    await elasticsearch.close();
  }
}

const ndjson = (lines) => lines.map((line) => typeof line === "string" ? line : JSON.stringify(line)).join("\n") + "\n";

test("filter_path includes, excludes, wildcards, and dotted field names", () => {
  const response = {
    took: 1,
    _shards: { total: 1, failed: 0 },
    hits: { total: { value: 2 }, hits: [{ _id: "a", _source: { name: "x" } }, { _id: "b", _source: { name: "y" } }] },
  };
  const filter = (expression, value = response) => applyFilterPath(value, parseFilterPath(expression));
  assert.deepEqual(filter("hits.hits._id"), { hits: { hits: [{ _id: "a" }, { _id: "b" }] } });
  assert.deepEqual(filter("**._id"), { hits: { hits: [{ _id: "a" }, { _id: "b" }] } });
  assert.deepEqual(filter("hits.total.*"), { hits: { total: { value: 2 } } });
  assert.deepEqual(filter("_sh*.tot*"), { _shards: { total: 1 } });
  assert.deepEqual(filter("-hits,-_shards"), { took: 1 });
  assert.deepEqual(filter("hits.hits,-hits.hits._source"), { hits: { hits: [{ _id: "a" }, { _id: "b" }] } });
  assert.deepEqual(filter("missing"), {});
  assert.deepEqual(filter("docs.count", [{ index: "a", "docs.count": "3" }]), [{ "docs.count": "3" }]);
  assert.deepEqual(filter("nothing", [{ index: "a" }]), []);
  assert.equal(parseFilterPath(" , "), undefined);
});

test("REST responses honour filter_path and pretty, and never filter error bodies", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    assert.equal((await request("PUT", "/books/_doc/1?refresh=true", { title: "Dune" })).status, 201);

    const filtered = await request("GET", "/books/_search?filter_path=hits.hits._id,hits.total.value");
    assert.deepEqual(filtered.body, { hits: { total: { value: 1 }, hits: [{ _id: "1" }] } });

    const pretty = await request("GET", "/_cluster/health?pretty&filter_path=status");
    assert.match(pretty.text, /^\{\n {2}"status": "(?:green|yellow|red)"\n\}\n$/);

    const missing = await request("GET", "/missing/_search?filter_path=hits");
    assert.equal(missing.status, 404);
    assert.equal(missing.body.error.type, "index_not_found_exception");
  });
});

test("search hits include version, sequence, and sort metadata only when requested", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    const bulk = await request("POST", "/_bulk?refresh=true", ndjson([
      { index: { _index: "books", _id: "1" } }, { rank: 2 },
      { index: { _index: "books", _id: "2" } }, { rank: 1 },
    ]), "application/x-ndjson");
    assert.equal(bulk.body.errors, false);

    const plain = await request("POST", "/books/_search", { query: { match_all: {} } });
    for (const hit of plain.body.hits.hits) {
      assert.deepEqual(Object.keys(hit).sort(), ["_id", "_index", "_score", "_source"]);
    }

    const requested = await request("POST", "/books/_search", { version: true, seq_no_primary_term: true, size: 1 });
    assert.equal(requested.body.hits.hits[0]._version, 1);
    assert.equal(typeof requested.body.hits.hits[0]._seq_no, "number");
    assert.equal(requested.body.hits.hits[0]._primary_term, 1);
    assert.equal(requested.body.hits.hits[0].sort, undefined);

    const fromUrl = await request("GET", "/books/_search?version=true&size=1");
    assert.equal(fromUrl.body.hits.hits[0]._version, 1);
    assert.equal(fromUrl.body.hits.hits[0]._seq_no, undefined);

    const sorted = await request("POST", "/books/_search", { sort: [{ rank: "asc" }] });
    assert.deepEqual(sorted.body.hits.hits.map((hit) => [hit._id, hit.sort]), [["2", [1]], ["1", [2]]]);

    const multi = await request("POST", "/_msearch", ndjson([{ index: "books" }, { size: 1 }]), "application/x-ndjson");
    assert.equal(multi.body.responses[0].hits.hits[0]._version, undefined);

    const firstPage = await request("POST", "/books/_search?scroll=1m&size=1", {});
    assert.equal(firstPage.body.hits.hits[0].sort, undefined);
    const secondPage = await request("POST", "/_search/scroll", { scroll_id: firstPage.body._scroll_id, scroll: "1m" });
    assert.equal(secondPage.body.hits.hits.length, 1);
    assert.notEqual(secondPage.body.hits.hits[0]._id, firstPage.body.hits.hits[0]._id);
    assert.equal(secondPage.body.hits.hits[0].sort, undefined);
    assert.equal(secondPage.body.hits.hits[0]._seq_no, undefined);
  });
});

test("bulk rejects a malformed request before applying any item", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    const malformedAction = await request("POST", "/_bulk?refresh=true", ndjson([
      { index: { _index: "items", _id: "1" } }, { value: 1 },
      "{\"index\":",
    ]), "application/x-ndjson");
    assert.equal(malformedAction.status, 400);

    const unknownAction = await request("POST", "/_bulk?refresh=true", ndjson([
      { index: { _index: "items", _id: "2" } }, { value: 2 },
      { upsert: { _index: "items", _id: "3" } }, { value: 3 },
    ]), "application/x-ndjson");
    assert.equal(unknownAction.status, 400);
    assert.match(unknownAction.body.error.reason, /Malformed action\/metadata line \[3\]/);

    const missingDocument = await request("POST", "/_bulk?refresh=true", ndjson([
      { index: { _index: "items", _id: "4" } }, { value: 4 },
      { index: { _index: "items", _id: "5" } },
    ]), "application/x-ndjson");
    assert.equal(missingDocument.status, 400);

    assert.equal((await request("GET", "/items/_doc/1")).status, 404);
    assert.equal((await request("GET", "/items/_doc/2")).status, 404);
    assert.equal((await request("GET", "/items/_doc/4")).status, 404);
  });
});

test("bulk reports a malformed document as a failure of that item only", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    const response = await request("POST", "/_bulk?refresh=true", ndjson([
      { index: { _index: "items", _id: "1" } }, "{\"value\":",
      { index: { _index: "items", _id: "2" } }, { value: 2 },
    ]), "application/x-ndjson");
    assert.equal(response.status, 200);
    assert.equal(response.body.errors, true);
    assert.equal(response.body.items[0].index.status, 400);
    assert.equal(response.body.items[0].index.error.type, "document_parsing_exception");
    assert.equal(response.body.items[1].index.status, 201);
    assert.equal((await request("GET", "/items/_count")).body.count, 1);
  });
});

test("document IDs longer than 512 bytes are rejected", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    const tooLong = await request("PUT", `/items/_doc/${"é".repeat(257)}`, { value: 1 });
    assert.equal(tooLong.status, 400);
    assert.equal(tooLong.body.error.type, "action_request_validation_exception");
    assert.match(tooLong.body.error.reason, /must be no longer than 512 bytes but was: 514/);

    assert.equal((await request("PUT", `/items/_doc/${"x".repeat(512)}`, { value: 1 })).status, 201);

    const bulk = await request("POST", "/_bulk", ndjson([
      { index: { _index: "items", _id: "y".repeat(513) } }, { value: 2 },
    ]), "application/x-ndjson");
    assert.equal(bulk.body.items[0].index.status, 400);
    assert.equal(bulk.body.items[0].index.error.type, "action_request_validation_exception");
  });
});

test("CAT APIs print aligned tables, headers for v, and string values in JSON", { timeout: 20_000 }, async () => {
  await withServer(async (request) => {
    assert.equal((await request("PUT", "/books/_doc/1?refresh=true", { title: "Dune" })).status, 201);

    for (const verbose of ["v", "v=true"]) {
      const indices = await request("GET", `/_cat/indices?${verbose}`);
      const [header, row] = indices.text.trimEnd().split("\n");
      assert.match(header, /^health +status +index +uuid +pri +rep +docs\.count +docs\.deleted +store\.size +pri\.store\.size +dataset\.size$/);
      assert.match(row, /^(?:green|yellow) +open +books /);
      assert.equal(header.indexOf("status"), row.indexOf("open"));
    }
    assert.doesNotMatch((await request("GET", "/_cat/indices?v=false")).text, /^health/);

    const projected = await request("GET", "/_cat/indices?h=index,docs.count&format=json");
    assert.deepEqual(projected.body, [{ index: "books", "docs.count": "1" }]);
    const filtered = await request("GET", "/_cat/indices?format=json&filter_path=index");
    assert.deepEqual(filtered.body, [{ index: "books" }]);

    const health = await request("GET", "/_cat/health?format=json");
    const clusterHealth = await request("GET", "/_cluster/health");
    assert.equal(health.body[0].status, clusterHealth.body.status);
    assert.equal(health.body[0].shards, String(clusterHealth.body.active_shards));
    assert.ok(Math.abs(Number(health.body[0].epoch) - Date.now() / 1_000) < 60, "epoch is in seconds");
    assert.match((await request("GET", "/_cat/health?v&ts=false")).text, /^cluster +status/);

    const shards = await request("GET", "/_cat/shards/books?v&h=index,shard,prirep,state");
    assert.match(shards.text, /^index shard prirep state\nbooks +0 p +STARTED/);
  });
});
