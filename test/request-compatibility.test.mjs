import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deflateRawSync, deflateSync, gzipSync } from "node:zlib";
import { Client } from "@elastic/elasticsearch";

import { ApiError } from "../dist/error-definitions.js";
import { listenElasticsearchServer } from "../dist/index.js";

const listenOptions = {
  host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
  securityEnabled: false, httpTls: false, transportTls: false,
};

async function withServer(run, options = {}) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-requests-"));
  let server;
  let url;
  const start = async () => {
    server = await listenElasticsearchServer({ ...listenOptions, ...options, dataPath });
    url = `http://127.0.0.1:${server.address().port}`;
  };
  const stop = () => new Promise((resolve) => server.close(resolve));
  const request = async (method, path, body, headers = {}) => {
    const response = await fetch(`${url}${path}`, {
      method,
      signal: AbortSignal.timeout(10_000),
      ...(body === undefined ? {} : {
        headers: { "content-type": "application/json", ...headers },
        body: typeof body === "string" || Buffer.isBuffer(body) ? body : JSON.stringify(body),
      }),
    });
    const text = await response.text();
    return { status: response.status, headers: response.headers, text, body: text ? JSON.parse(text) : undefined };
  };
  await start();
  try {
    await run(request, { url, restart: async () => { await stop(); await start(); } });
  } finally {
    await stop();
    await rm(dataPath, { recursive: true, force: true });
  }
}

test("compressed request bodies are decoded and bounded", { timeout: 30_000 }, async () => {
  await withServer(async (request, { url }) => {
    const client = new Client({ node: url, compression: true, maxRetries: 0 });
    try {
      const response = await client.bulk({ refresh: true, operations: [{ index: { _index: "items", _id: "1" } }, { n: 1 }] });
      assert.equal(response.errors, false);
    } finally {
      await client.close();
    }
    const query = Buffer.from('{"query":{"term":{"n":1}}}');
    for (const [encoding, body] of [["gzip", gzipSync(query)], ["deflate", deflateSync(query)], ["deflate", deflateRawSync(query)], ["identity", query]]) {
      const response = await request("POST", "/items/_count", body, { "content-encoding": encoding });
      assert.equal(response.body.count, 1, `${encoding}: ${response.text}`);
    }
    assert.equal((await request("POST", "/items/_count", query, { "content-encoding": "gzip" })).status, 400);
    assert.equal((await request("POST", "/items/_count", query, { "content-encoding": "br" })).status, 415);
    const oversized = gzipSync(Buffer.from(JSON.stringify({ text: "a".repeat(200_000) })));
    assert.ok(oversized.length < 100_000);
    assert.equal((await request("PUT", "/items/_doc/2", oversized, { "content-encoding": "gzip" })).status, 413);
    assert.equal((await request("GET", "/items/_count")).body.count, 1);
  }, { maxRequestBytes: 100_000 });
});

test("fields named like built-in object properties behave like any other field", { timeout: 60_000 }, async () => {
  const names = ["constructor", "toString", "valueOf", "hasOwnProperty"];
  await withServer(async (request, { restart }) => {
    const document = { ...Object.fromEntries(names.map((name) => [name, "red bull"])), nested: { constructor: 3 } };
    assert.equal((await request("PUT", "/names/_doc/1?refresh=true", document)).status, 201);
    const verify = async () => {
      assert.deepEqual((await request("GET", "/names/_source/1")).body, document);
      for (const name of names) {
        const response = await request("POST", "/names/_search", {
          query: { match: { [name]: "bull" } },
          fields: [name],
          aggs: { values: { terms: { field: `${name}.keyword` } } },
          sort: [{ "nested.constructor": "desc" }],
        });
        assert.equal(response.status, 200, response.text);
        assert.equal(response.body.hits.total.value, 1, name);
        assert.deepEqual(response.body.hits.hits[0].fields, { [name]: ["red bull"] });
        assert.deepEqual(response.body.hits.hits[0].sort, [3]);
        assert.deepEqual(response.body.aggregations.values.buckets, [{ key: "red bull", doc_count: 1 }]);
      }
    };
    await verify();
    await restart();
    await verify();
  });
});

test("malformed searches are rejected instead of being reinterpreted", { timeout: 30_000 }, async () => {
  await withServer(async (request) => {
    await request("PUT", "/items/_doc/1?refresh=true", { n: 1 });
    for (const [body, reason] of [
      [{ querry: { match_all: {} } }, /^Unknown key for a START_OBJECT in \[querry\]\.$/],
      ["[]", /^Expected \[START_OBJECT\] but found \[START_ARRAY\]$/],
      [{ query: { matches: { n: 1 } } }, /unknown query \[matches\]/],
      [{ query: { term: { n: 1 }, match: { n: 1 } } }, /malformed query, expected \[END_OBJECT\] but found \[FIELD_NAME\]/],
    ]) {
      const response = await request("POST", "/items/_search", body);
      assert.equal(response.status, 400, response.text);
      assert.equal(response.body.error.type, "parsing_exception");
      assert.match(response.body.error.reason, reason);
      assert.deepEqual(response.body.error.root_cause, [{ type: "parsing_exception", reason: response.body.error.reason }]);
    }
  });
});

test("creating an existing index is a 400 with a root cause, and new documents have a location", { timeout: 30_000 }, async () => {
  await withServer(async (request) => {
    const settings = { number_of_replicas: 0, refresh_interval: "5s", analysis: { analyzer: { plain: { type: "custom", tokenizer: "standard" } } } };
    assert.equal((await request("PUT", "/items", { settings })).status, 200);
    const duplicate = await request("PUT", "/items");
    assert.equal(duplicate.status, 400);
    assert.equal(duplicate.body.error.type, "resource_already_exists_exception");
    assert.equal(duplicate.body.error.root_cause[0].type, "resource_already_exists_exception");

    const index = (await request("GET", "/items/_settings")).body.items.settings.index;
    assert.equal(index.number_of_replicas, "0");
    assert.equal(index.refresh_interval, "5s");
    assert.equal(index.provided_name, "items");
    assert.match(index.creation_date, /^\d{13}$/);
    assert.ok(index.uuid);
    assert.equal(index.analysis.analyzer.plain.tokenizer, "standard");
    const flat = (await request("GET", "/items?flat_settings=true")).body.items.settings;
    assert.equal(flat["index.analysis.analyzer.plain.tokenizer"], "standard");
    assert.equal(flat["index.number_of_shards"], "1");

    const created = await request("PUT", "/items/_doc/a%20b", { n: 1 });
    assert.equal(created.status, 201);
    assert.equal(created.headers.get("location"), "/items/_doc/a%20b");
    assert.equal((await request("PUT", "/items/_doc/a%20b", { n: 2 })).headers.get("location"), null);
  });
});

test("scores follow the sort order and max_score covers every match", { timeout: 30_000 }, async () => {
  await withServer(async (request) => {
    for (const [id, text] of [["1", "fox"], ["2", "fox and hound and hare"], ["3", "fox fox"]]) {
      await request("PUT", `/animals/_doc/${id}?refresh=true`, { text, rank: Number(id) });
    }
    const search = async (body) => (await request("POST", "/animals/_search", { query: { match: { text: "fox" } }, ...body })).body.hits;
    const all = await search({});
    assert.ok(all.hits[0]._score > all.hits[2]._score);
    assert.equal(all.max_score, all.hits[0]._score);
    assert.equal((await search({ from: 2 })).max_score, all.max_score);
    assert.equal((await search({ size: 0 })).max_score, null);

    const sorted = await search({ sort: [{ rank: "desc" }] });
    assert.equal(sorted.max_score, null);
    assert.deepEqual(sorted.hits.map((hit) => hit._score), [null, null, null]);
    const tracked = await search({ size: 1, sort: [{ rank: "asc" }], track_scores: true });
    assert.equal(tracked.max_score, all.max_score);
    assert.equal(tracked.hits[0]._score, all.hits.find((hit) => hit._id === "1")._score);
  });
});

test("documents and search hits report their custom routing", { timeout: 30_000 }, async () => {
  await withServer(async (request) => {
    await request("PUT", "/orders/_doc/1?routing=eu&refresh=true", { n: 1 });
    await request("PUT", "/orders/_doc/2?refresh=true", { n: 2 });
    assert.equal((await request("GET", "/orders/_doc/1?routing=eu")).body._routing, "eu");
    const many = (await request("POST", "/orders/_mget", { docs: [{ _id: "1", routing: "eu" }, { _id: "2" }] })).body.docs;
    assert.deepEqual(many.map((document) => document._routing), ["eu", undefined]);
    const { hits } = (await request("POST", "/orders/_search", { sort: [{ n: "asc" }] })).body.hits;
    assert.deepEqual(hits.map((hit) => hit._routing), ["eu", undefined]);
  });
});

test("the fields option returns repeated values", { timeout: 30_000 }, async () => {
  await withServer(async (request) => {
    await request("PUT", "/items/_doc/1?refresh=true", { scores: [5, 5, 7] });
    const { hits } = (await request("POST", "/items/_search", { fields: ["scores"], _source: false })).body.hits;
    assert.deepEqual(hits[0].fields, { scores: [5, 5, 7] });
  });
});

test("a failed search names the cause of each shard failure", () => {
  const error = new ApiError(503, "search_phase_execution_exception", "all shards failed");
  const reason = { type: "exception", reason: "disk read failed" };
  error.failedShards = [{ shard: 0, index: "items", node: "n1", reason }, { shard: 1, index: "items", reason }];
  assert.deepEqual(error.toResponse(), {
    error: {
      root_cause: [reason],
      type: "search_phase_execution_exception",
      reason: "all shards failed",
      phase: "query",
      grouped: true,
      failed_shards: error.failedShards,
    },
    status: 503,
  });
});
