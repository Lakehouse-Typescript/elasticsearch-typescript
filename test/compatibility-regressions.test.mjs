import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine, listenElasticsearchServer } from "../dist/index.js";
import { analyzedTokens } from "../dist/core/analysis.js";
import { executeEsql } from "../dist/core/esql.js";
import { createInvertedIndex, indexDocument as indexInvertedDocument } from "../dist/core/inverted-index.js";
import { matchesStoredQuery } from "../dist/core/query.js";
import { EventLog } from "../dist/core/storage.js";
import { jsonNumberTokensFor, parseJsonWithNumberTokens } from "../dist/core/json-number-tokens.js";

async function withEngine(run) {
  const directory = await mkdtemp(join(tmpdir(), "elastic-compatibility-"));
  const engine = await ElasticsearchEngine.open(directory, "compatibility", undefined, join(directory, "config"));
  try {
    await run(engine);
  } finally {
    await engine.close();
    await rm(directory, { recursive: true, force: true });
  }
}

test("filtered aliases constrain searches and mutations, including wildcard aliases", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("orders", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { tenant: { type: "keyword" }, state: { type: "keyword" } } },
      aliases: {
        "tenant-a": { filter: { term: { tenant: "a" } } },
        "tenant-b": { filter: { term: { tenant: "b" } } },
      },
    });
    for (const [id, tenant] of [["1", "a"], ["2", "a"], ["3", "b"]]) {
      await engine.indexDocument("orders", id, { tenant, state: "new" });
    }
    assert.equal(engine.count("tenant-a"), 2);
    assert.equal(engine.count("tenant-a*"), 2);
    assert.equal(engine.count("tenant-*"), 3);
    assert.equal(engine.count("orders,tenant-a"), 3);
    assert.equal((await engine.updateByQuery("tenant-a", { match_all: {} }, { state: "updated" })).updated, 2);
    assert.equal(engine.getDocument("orders", "3")._source.state, "new");
    assert.equal((await engine.deleteByQuery("tenant-a", { match_all: {} })).deleted, 2);
    assert.equal(engine.count("orders"), 1);
    assert.equal(engine.getDocument("orders", "3")._source.tenant, "b");
  });
});

test("mapped fields, IP ranges, collapse, and mapping validation return consistent results", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("products", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: {
        title: { type: "text", fields: { keyword: { type: "keyword" } } },
        group: { type: "keyword" }, rank: { type: "integer" }, address: { type: "ip" }, date: { type: "date" },
      } },
    });
    await engine.indexDocument("products", "1", { title: "Red Apple", group: "a", rank: 2, address: "10.0.0.2", date: "2024-02-01T13:00:00Z" });
    await engine.indexDocument("products", "2", { title: "Red Pear", group: "a", rank: 1, address: "10.0.0.10", date: "2024-02-20T09:00:00Z" });
    await engine.indexDocument("products", "3", { title: "Green Apple", group: "b", rank: 3, address: "10.0.1.1", date: "2024-03-01T00:00:00Z" });
    const count = (query) => engine.search("products", { query }).hits.total.value;
    assert.equal(count({ prefix: { "title.keyword": "Red" } }), 2);
    assert.equal(count({ wildcard: { "title.keyword": "*Apple" } }), 2);
    assert.equal(count({ term: { address: "10.0.0.0/24" } }), 2);
    assert.equal(count({ range: { address: { gte: "10.0.0.3", lt: "10.0.1.0" } } }), 1);
    const collapsed = engine.search("products", { sort: [{ rank: "desc" }], collapse: { field: "group" } });
    assert.equal(collapsed.hits.total.value, 3);
    assert.deepEqual(collapsed.hits.hits.map((hit) => hit._id), ["3", "1"]);
    await assert.rejects(engine.indexDocument("products", "bad-ip", { address: "999.1.1.1" }), /failed to parse field/);
    await assert.rejects(engine.indexDocument("products", "bad-date", { date: "2024-02-30T00:00:00Z" }), /failed to parse field/);
    await assert.rejects(engine.putMapping("products", { properties: { group: { type: "long" } } }), /cannot be changed/);
    const metrics = engine.search("products", { size: 0, aggs: { first: { min: { field: "date" } }, last: { max: { field: "date" } } } }).aggregations;
    assert.equal(metrics.first.value, Date.parse("2024-02-01T13:00:00Z"));
    assert.equal(metrics.last.value, Date.parse("2024-03-01T00:00:00Z"));
    assert.ok(metrics.first.value_as_string);
    assert.throws(() => engine.search("products", { aggs: { typo: { summm: { field: "rank" } } } }), /Unknown aggregation type/);
  });
});

test("IP, geohash, and significant terms aggregations produce buckets", async () => {
  await withEngine(async (engine) => {
    await engine.createIndex("places", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { ip: { type: "ip" }, location: { type: "geo_point" }, tag: { type: "keyword" }, area: { type: "keyword" } } },
    });
    for (let index = 0; index < 6; index += 1) {
      await engine.indexDocument("places", String(index), {
        ip: index < 3 ? `10.0.0.${index + 1}` : `10.0.1.${index + 1}`,
        location: index < 3 ? { lat: 52.37, lon: 4.9 } : { lat: 48.86, lon: 2.33 },
        tag: index < 3 ? "local" : "other", area: index < 3 ? "north" : "south",
      });
    }
    const aggregations = engine.search("places", {
      size: 0, query: { term: { area: "north" } }, aggs: {
        ips: { ip_range: { field: "ip", ranges: [{ mask: "10.0.0.0/24" }, { from: "10.0.1.0" }] } },
        grid: { geohash_grid: { field: "location", precision: 3 } },
        significant: { significant_terms: { field: "tag", min_doc_count: 1 } },
      },
    }).aggregations;
    assert.deepEqual(aggregations.ips.buckets.map((bucket) => [bucket.key, bucket.doc_count]), [["10.0.0.0/24", 3], ["10.0.1.0-*", 0]]);
    assert.equal(aggregations.ips.buckets[0].to, "10.0.1.0");
    assert.equal(aggregations.grid.buckets[0].key.length, 3);
    assert.equal(aggregations.grid.buckets[0].doc_count, 3);
    assert.equal(aggregations.significant.buckets[0].key, "local");
    assert.equal(aggregations.significant.buckets[0].bg_count, 3);
    assert.ok(aggregations.significant.buckets[0].score > 0);
  });
});

test("edge ngrams, unknown analyzers, and calendar truncation", async () => {
  const settings = { analysis: { analyzer: { autocomplete: { type: "custom", tokenizer: "standard", filter: ["lowercase", "edge"] } },
    filter: { edge: { type: "edge_ngram", min_gram: 2, max_gram: 4 } } } };
  assert.deepEqual(analyzedTokens("Quick Fox", "autocomplete", [], settings).map((entry) => entry.token), ["qu", "qui", "quic", "fo", "fox"]);
  assert.throws(() => analyzedTokens("hello", "missing_analyzer", []), /Failed to find global analyzer/);
  assert.throws(() => analyzedTokens("hello", "standard", ["missing_filter"]), /Failed to find token filter/);
  await withEngine(async (engine) => {
    const result = await executeEsql(engine, 'ROW first = DATE_TRUNC(1 month, TO_DATETIME("2024-02-01T13:05:06Z")), second = DATE_TRUNC(1 month, TO_DATETIME("2024-02-20T09:10:11Z"))');
    assert.deepEqual(result.values, [["2024-02-01T00:00:00.000Z", "2024-02-01T00:00:00.000Z"]]);
  });
});

test("nested searches reuse the same document collection across matches", () => {
  const mappings = { properties: { items: { type: "nested", properties: { name: { type: "text" } } } } };
  let sourceReads = 0;
  const documents = Array.from({ length: 200 }, (_, index) => {
    const items = [{ name: index % 2 === 0 ? "red apple" : "green apple" }];
    const source = {};
    Object.defineProperty(source, "items", { enumerable: true, get() { sourceReads += 1; return items; } });
    return { id: String(index), source, version: 1, seqNo: index, primaryTerm: 1, indexedAt: "" };
  });
  const query = { nested: { path: "items", query: { match: { "items.name": "red" } } } };
  assert.equal(documents.filter((document) => matchesStoredQuery(document, query, documents, mappings)).length, 100);
  assert.ok(sourceReads < documents.length * 8, `read nested sources ${sourceReads} times`);
});

test("ignored keyword values skip indexing while independent multi-fields remain indexed", async () => {
  const mappings = { properties: { label: { type: "keyword", ignore_above: 3, fields: { full: { type: "keyword" } } } } };
  const inverted = createInvertedIndex();
  indexInvertedDocument(inverted, "1", { label: "long" }, mappings);
  assert.equal(inverted.fields.has("label"), false);
  assert.equal(inverted.fields.has("label.full"), true);
  await withEngine(async (engine) => {
    await engine.createIndex("labels", { settings: { number_of_replicas: 0 }, mappings });
    await engine.indexDocument("labels", "1", { label: "long" });
    assert.equal(engine.search("labels", { query: { term: { label: "long" } } }).hits.total.value, 0);
    assert.equal(engine.search("labels", { query: { term: { "label.full": "long" } } }).hits.total.value, 1);
  });
});

test("large integer arrays index each value without running a text analyzer", () => {
  const inverted = createInvertedIndex();
  indexInvertedDocument(inverted, "1", { values: Array(200_000).fill(1) }, {
    properties: { values: { type: "long" } },
  });
  const field = inverted.fields.get("values");
  assert.equal(field.documents.get("1").length, 200_000);
  assert.equal(field.postings.get("1").has("1"), true);
});

test("integer indexing honors custom tokenization", () => {
  const inverted = createInvertedIndex();
  indexInvertedDocument(inverted, "1", { value: 123 }, { properties: { value: { type: "long" } } }, {
    analysis: { analyzer: { standard: { type: "custom", tokenizer: "standard", filter: ["edge_ngram"] } } },
  });
  const terms = inverted.fields.get("value").documents.get("1").terms;
  assert.equal(terms.get("1"), 1);
  assert.equal(terms.get("12"), 1);
  assert.equal(terms.has("123"), false);
});

test("a standalone log discards an uncommitted tail before the next write", async () => {
  const directory = await mkdtemp(join(tmpdir(), "elastic-tail-"));
  try {
    const path = join(directory, "events.jsonl");
    const writer = new EventLog(path);
    await writer.load();
    await writer.append({ type: "marker", value: "committed" });
    let pending;
    writer.setPublisher(async (entry) => { pending = entry; throw new Error("interrupted"); });
    await assert.rejects(writer.append({ type: "marker", value: "unfinished" }), /interrupted/);
    writer.setPublisher(undefined);
    await writer.appendReplicated(pending);
    const reopened = new EventLog(path);
    const replayed = [];
    await reopened.load(async (event) => { replayed.push(event.value); });
    assert.deepEqual(replayed, ["committed"]);
    await reopened.withAppendBatch(() => reopened.append({ type: "marker", value: "next" }));
    assert.equal(reopened.committedPosition, 2);
    assert.equal(reopened.read(1).event.value, "next");
    const final = new EventLog(path);
    const recovered = [];
    await final.load(async (event) => { recovered.push(event.value); });
    assert.deepEqual(recovered, ["committed", "next"]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("a single node restarts with an unfinished write and accepts new writes", async () => {
  const directory = await mkdtemp(join(tmpdir(), "elastic-restart-tail-"));
  const options = {
    dataPath: directory, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  };
  let server;
  const close = async () => {
    if (!server) return;
    const current = server;
    server = undefined;
    await new Promise((resolve, reject) => current.close((error) => error ? reject(error) : resolve()));
  };
  const request = async (path, method, body) => {
    const response = await fetch(`http://127.0.0.1:${server.address().port}${path}`, {
      method, headers: { "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = await response.json();
    assert.ok(response.ok, JSON.stringify(result));
    return result;
  };
  try {
    server = await listenElasticsearchServer(options);
    await request("/records", "PUT", { settings: { number_of_replicas: 0 } });
    await request("/other", "PUT", { settings: { number_of_replicas: 0 } });
    await request("/records/_doc/1?refresh=true", "PUT", { value: "first" });
    await close();

    const log = new EventLog(join(directory, "translog", "events.jsonl"));
    await log.load();
    let pending;
    log.setPublisher(async (entry) => { pending = entry; throw new Error("interrupted"); });
    await assert.rejects(log.append({
      type: "update-cluster-settings", settings: { persistent: {}, transient: {} },
    }), /interrupted/);
    log.setPublisher(undefined);
    await log.appendReplicated(pending);
    assert.equal(log.position, log.committedPosition + 1);

    server = await listenElasticsearchServer(options);
    await request("/other/_doc/1?refresh=true", "PUT", { value: "unrelated" });
    await request("/new-index", "PUT", { settings: { number_of_replicas: 0 } });
    await request("/records/_doc/2?refresh=true", "PUT", { value: "second" });
    await close();
    server = await listenElasticsearchServer(options);
    assert.equal((await request("/other/_doc/1", "GET"))._source.value, "unrelated");
    assert.ok((await request("/new-index", "GET"))["new-index"]);
    assert.equal((await request("/records/_doc/1", "GET"))._source.value, "first");
    assert.equal((await request("/records/_doc/2", "GET"))._source.value, "second");
  } finally {
    await close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("large numeric arrays preserve their original JSON number tokens", () => {
  const count = 200_000;
  const parsed = parseJsonWithNumberTokens(`{"values":[${Array(count).fill("1.0").join(",")}]}`);
  assert.equal(parsed.values.length, count);
  const tokens = jsonNumberTokensFor(parsed).values;
  assert.equal(tokens.length, count);
  assert.equal(tokens[0], "1.0");
  assert.equal(tokens.at(-1), "1.0");
});

test("HTTP searches apply alias filters and query-string parameters with security disabled", async () => {
  const directory = await mkdtemp(join(tmpdir(), "elastic-http-compatibility-"));
  const server = await listenElasticsearchServer({
    dataPath: directory, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const request = async (path, method, body) => {
      const response = await fetch(base + path, { method, headers: { "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      const result = await response.json();
      assert.ok(response.ok, JSON.stringify(result));
      return result;
    };
    await request("/records", "PUT", { settings: { number_of_replicas: 0 }, aliases: { "only-a": { filter: { term: { tenant: "a" } } } },
      mappings: { properties: { tenant: { type: "keyword" }, title: { type: "text" } } } });
    await request("/records/_doc/1?refresh=true", "PUT", { tenant: "a", title: "red apple" });
    await request("/records/_doc/2?refresh=true", "PUT", { tenant: "b", title: "green apple" });
    assert.equal((await request("/only-a/_search?q=title:apple", "GET")).hits.total.value, 1);
    assert.equal((await request("/only-a/_delete_by_query", "POST", { query: { match_all: {} } })).deleted, 1);
    assert.equal((await request("/records/_search?q=title:apple", "GET")).hits.total.value, 1);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
