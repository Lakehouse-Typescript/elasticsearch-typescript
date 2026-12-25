import assert from "node:assert/strict";
import test from "node:test";

import { createElasticsearchTestServer } from "../dist/testing/index.js";

async function withServer(run) {
  const elasticsearch = await createElasticsearchTestServer();
  const request = async (method, path, body) => {
    const response = await fetch(`${elasticsearch.url}${path}`, {
      method,
      signal: AbortSignal.timeout(20_000),
      ...(body === undefined ? {} : {
        headers: { "content-type": typeof body === "string" ? "application/x-ndjson" : "application/json" },
        body: typeof body === "string" ? body : JSON.stringify(body),
      }),
    });
    return { status: response.status, body: await response.json() };
  };
  const ok = async (...args) => {
    const response = await request(...args);
    assert.ok(response.status < 300, JSON.stringify(response.body));
    return response.body;
  };
  try {
    await run({ request, ok });
  } finally {
    await elasticsearch.close();
  }
}

const ids = (body) => body.hits.hits.map((hit) => hit._id);

test("queries, sorts and aggregations read _id, _index and _routing", async () => {
  await withServer(async ({ request, ok }) => {
    await ok("PUT", "/logs-1", { aliases: { recent: {} }, mappings: { properties: { n: { type: "integer" } } } });
    await ok("PUT", "/logs-2", { mappings: { properties: { n: { type: "integer" } } } });
    await ok("PUT", "/logs-1/_doc/1?refresh=true", { n: 1 });
    await ok("PUT", "/logs-1/_doc/2?refresh=true&routing=r1", { n: 2 });
    await ok("PUT", "/logs-2/_doc/3?refresh=true", { n: 3 });
    const find = async (query) => ids(await ok("POST", "/logs-*/_search", { query, sort: ["n"] }));
    assert.deepEqual(await find({ term: { _id: "1" } }), ["1"]);
    assert.deepEqual(await find({ terms: { _id: ["1", "3"] } }), ["1", "3"]);
    assert.deepEqual(await find({ bool: { must_not: { terms: { _id: ["1", "3"] } } } }), ["2"]);
    assert.deepEqual(await find({ query_string: { query: "_id:2" } }), ["2"]);
    assert.deepEqual(await find({ term: { _index: "logs-2" } }), ["3"]);
    assert.deepEqual(await find({ term: { _index: "recent" } }), ["1", "2"]);
    assert.deepEqual(await find({ prefix: { _index: "logs" } }), ["1", "2", "3"]);
    assert.deepEqual(await find({ wildcard: { _index: "*-2" } }), ["3"]);
    assert.deepEqual(await find({ term: { _routing: "r1" } }), ["2"]);
    assert.deepEqual(await find({ exists: { field: "_routing" } }), ["2"]);
    assert.deepEqual(ids(await ok("POST", "/logs-*/_search", { sort: [{ _index: "desc" }, "n"] })), ["3", "1", "2"]);
    const { aggregations } = await ok("POST", "/logs-*/_search", { size: 0, aggs: { a: { terms: { field: "_index" } } } });
    assert.deepEqual(aggregations.a.buckets, [{ key: "logs-1", doc_count: 2 }, { key: "logs-2", doc_count: 1 }]);
    const range = await request("POST", "/logs-1/_search", { query: { range: { _id: { gt: "1" } } } });
    assert.deepEqual([range.status, range.body.error.root_cause[0].type], [400, "query_shard_exception"]);
  });
});

test("_delete_by_query keeps the documents that must_not excludes by _id", async () => {
  await withServer(async ({ ok }) => {
    for (const id of ["keep", "drop"]) await ok("PUT", `/items/_doc/${id}?refresh=true`, { n: 1 });
    const result = await ok("POST", "/items/_delete_by_query?refresh=true", { query: { bool: { must_not: { term: { _id: "keep" } } } } });
    assert.equal(result.deleted, 1);
    assert.deepEqual(ids(await ok("POST", "/items/_search", {})), ["keep"]);
  });
});

test("a filtered alias on _id only shows its documents", async () => {
  await withServer(async ({ ok }) => {
    for (const id of ["1", "2"]) await ok("PUT", `/items/_doc/${id}?refresh=true`, { n: 1 });
    await ok("POST", "/_aliases", { actions: [{ add: { index: "items", alias: "one", filter: { term: { _id: "1" } } } }] });
    assert.deepEqual(ids(await ok("POST", "/one/_search", {})), ["1"]);
  });
});

test("sorts by script, distance and nested values, and reports fields that cannot be sorted", async () => {
  await withServer(async ({ request, ok }) => {
    await ok("PUT", "/places", { mappings: { properties: {
      n: { type: "integer" }, title: { type: "text" }, at: { type: "geo_point" }, hidden: { type: "keyword", doc_values: false },
      secret: { type: "keyword", index: false, doc_values: false },
      offers: { type: "nested", properties: { price: { type: "integer" }, kind: { type: "keyword" } } },
    } } });
    await ok("PUT", "/places/_doc/1?refresh=true", { n: 1, at: { lat: 0, lon: 2 }, offers: [{ price: 9, kind: "a" }, { price: 1, kind: "b" }] });
    await ok("PUT", "/places/_doc/2?refresh=true", { n: 2, at: { lat: 0, lon: 1 }, offers: [{ price: 5, kind: "a" }] });
    await ok("PUT", "/places/_doc/3?refresh=true", { n: 3 });
    const sorted = async (sort) => (await ok("POST", "/places/_search", { sort: [sort, "n"] })).hits.hits.map((hit) => [hit._id, hit.sort[0]]);
    assert.deepEqual(await sorted({ _script: { type: "number", script: "doc['n'].value * -1" } }), [["3", -3], ["2", -2], ["1", -1]]);
    const distance = await sorted({ _geo_distance: { at: [0, 0], unit: "km" } });
    assert.deepEqual(distance.map(([id]) => id), ["2", "1", "3"]);
    assert.ok(Math.abs(distance[0][1] - 111.2) < 0.2, String(distance[0][1]));
    assert.equal(distance[2][1], "Infinity");
    assert.deepEqual((await sorted({ "offers.price": { order: "asc", nested: { path: "offers" } } })).map(([id]) => id), ["1", "2", "3"]);
    assert.deepEqual((await sorted({ "offers.price": { order: "asc", nested: { path: "offers", filter: { term: { "offers.kind": "a" } } } } })).slice(0, 2),
      [["2", 5], ["1", 9]]);
    assert.deepEqual((await sorted({ unknown: { unmapped_type: "long" } })).map(([id]) => id), ["1", "2", "3"]);
    const fails = async (body, type, reason) => {
      const response = await request("POST", "/places/_search", body);
      assert.equal(response.status, 400, JSON.stringify(response.body));
      assert.equal(response.body.error.root_cause[0].type, type);
      assert.match(response.body.error.root_cause[0].reason, reason);
    };
    await fails({ sort: ["unknown"] }, "query_shard_exception", /No mapping found for \[unknown\] in order to sort on/);
    await fails({ sort: ["title"] }, "illegal_argument_exception", /Fielddata is disabled on \[title\] in \[places\]/);
    await fails({ sort: ["hidden"] }, "illegal_argument_exception", /Can't load fielddata on \[hidden\]/);
    await fails({ query: { term: { secret: "x" } } }, "query_shard_exception", /Cannot search on field \[secret\] since it is not indexed nor has doc values/);
  });
});

test("totals follow track_total_hits and rest_total_hits_as_int", async () => {
  await withServer(async ({ request, ok }) => {
    const count = 10_050;
    await ok("PUT", "/many", { mappings: { properties: { n: { type: "integer" } } } });
    await ok("POST", "/many/_bulk?refresh=true", Array.from({ length: count }, (_, n) => `{"index":{}}\n{"n":${n}}\n`).join(""));
    const total = async (body, parameters = "") => (await ok("POST", `/many/_search${parameters}`, { size: 0, ...body })).hits.total;
    assert.deepEqual(await total({}), { value: 10_000, relation: "gte" });
    assert.deepEqual(await total({ query: { range: { n: { lt: 7 } } } }), { value: 7, relation: "eq" });
    assert.deepEqual(await total({ track_total_hits: true }), { value: count, relation: "eq" });
    assert.deepEqual(await total({ track_total_hits: 5 }), { value: 5, relation: "gte" });
    assert.equal(await total({ track_total_hits: false }), undefined);
    assert.equal(await total({}, "?rest_total_hits_as_int=true"), count);
    assert.equal((await ok("POST", "/many/_count", {})).count, count);
    const scroll = await ok("POST", "/many/_search?scroll=1m", { size: 1 });
    assert.deepEqual(scroll.hits.total, { value: count, relation: "eq" });
    assert.deepEqual((await ok("POST", "/_search/scroll", { scroll_id: scroll._scroll_id, scroll: "1m" })).hits.total, { value: count, relation: "eq" });
    assert.equal((await request("POST", "/many/_search?scroll=1m", { track_total_hits: false })).status, 400);
    assert.equal((await request("POST", "/many/_search?rest_total_hits_as_int=true", { track_total_hits: 5 })).status, 400);
  });
});

test("typed_keys names the type of every aggregation and suggester", async () => {
  await withServer(async ({ ok }) => {
    await ok("PUT", "/items", { mappings: { properties: { kind: { type: "keyword" }, n: { type: "integer" }, title: { type: "text" } } } });
    await ok("PUT", "/items/_doc/1?refresh=true", { kind: "a", n: 1, title: "quick fox" });
    const body = {
      size: 0,
      aggs: {
        kinds: { terms: { field: "kind" }, aggs: { total: { sum: { field: "n" } }, twice: { bucket_script: { buckets_path: { t: "total" }, script: "params.t * 2" } } } },
        numbers: { terms: { field: "n" } }, none: { terms: { field: "unknown" } },
        named: { filters: { filters: { one: { term: { n: 1 } } } }, aggs: { best: { max: { field: "n" } } } },
        only: { filter: { term: { n: 1 } }, aggs: { p: { percentiles: { field: "n" } } } },
      },
      suggest: { spelling: { text: "quik", term: { field: "title" } } },
    };
    const typed = await ok("POST", "/items/_search?typed_keys=true", body);
    assert.deepEqual(Object.keys(typed.aggregations).sort(), ["filter#only", "filters#named", "lterms#numbers", "sterms#kinds", "umterms#none"]);
    assert.deepEqual(typed.aggregations["sterms#kinds"].buckets, [{ key: "a", doc_count: 1, "sum#total": { value: 1 }, "simple_value#twice": { value: 2 } }]);
    assert.deepEqual(typed.aggregations["filters#named"].buckets.one, { doc_count: 1, "max#best": { value: 1 } });
    assert.ok(typed.aggregations["filter#only"]["tdigest_percentiles#p"].values);
    assert.deepEqual(Object.keys(typed.suggest), ["term#spelling"]);
    const plain = await ok("POST", "/items/_search", body);
    assert.deepEqual(Object.keys(plain.aggregations).sort(), ["kinds", "named", "none", "numbers", "only"]);
  });
});

test("collapsed hits include the value that they share", async () => {
  await withServer(async ({ ok }) => {
    await ok("PUT", "/items", { mappings: { properties: { kind: { type: "keyword" }, n: { type: "integer" } } } });
    for (const [n, kind] of ["a", "a", "b"].entries()) await ok("PUT", `/items/_doc/${n}?refresh=true`, { kind, n });
    const { hits } = await ok("POST", "/items/_search", { sort: ["n"], collapse: { field: "kind" } });
    assert.deepEqual(hits.hits.map((hit) => [hit._id, hit.fields]), [["0", { kind: ["a"] }], ["2", { kind: ["b"] }]]);
  });
});
