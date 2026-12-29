import assert from "node:assert/strict";
import test from "node:test";

import { createElasticsearchTestServer } from "../dist/testing/index.js";

async function withServer(run) {
  const elasticsearch = await createElasticsearchTestServer();
  const ok = async (method, path, body, reviver) => {
    const response = await fetch(`${elasticsearch.url}${path}`, {
      method,
      ...(body === undefined ? {} : {
        headers: { "content-type": typeof body === "string" ? "application/x-ndjson" : "application/json" },
        body: typeof body === "string" ? body : JSON.stringify(body),
      }),
    });
    const text = await response.text();
    assert.ok(response.ok, `${method} ${path}: ${response.status} ${text}`);
    return JSON.parse(text, reviver);
  };
  const bulk = async (index, documents) => {
    const response = await ok("POST", `/${index}/_bulk?refresh=true`, documents.map((source, id) =>
      `{"index":{"_id":"${id}"}}\n${typeof source === "string" ? source : JSON.stringify(source)}\n`).join(""));
    assert.equal(response.errors, false, JSON.stringify(response.items.find((item) => item.index.error)));
  };
  const ids = async (index, body) =>
    (await ok("POST", `/${index}/_search`, { size: 1_000, ...body })).hits.hits.map((hit) => Number(hit._id));
  try {
    await run({ ok, bulk, ids });
  } finally {
    await elasticsearch.close();
  }
}

test("queries select the same documents as a check of every document", async () => {
  await withServer(async ({ ok, bulk, ids }) => {
    await ok("PUT", "/items", {
      settings: { number_of_shards: 3 },
      mappings: { properties: { kind: { type: "keyword" }, price: { type: "double" }, day: { type: "date" }, text: { type: "text" } } },
    });
    const words = ["red", "green", "blue", "dark", "light"];
    const documents = Array.from({ length: 200 }, (_, n) => ({
      ...(n % 7 ? { kind: `k${n % 5}` } : {}),
      ...(n % 11 ? { price: n * 13 % 100 / 4 } : { price: [1, 20] }),
      day: new Date(Date.UTC(2024, 0, 1 + n % 60)).toISOString(),
      text: `${words[n % 5]} ${words[n % 3]}`,
    }));
    const check = async (query, matches) => {
      const expected = documents.flatMap((document, id) => matches(document, id) ? [id] : []);
      assert.ok(expected.length > 0 && expected.length < documents.length);
      assert.deepEqual((await ids("items", { query })).sort((left, right) => left - right), expected, JSON.stringify(query));
      assert.equal((await ok("POST", "/items/_count", { query })).count, expected.length);
    };
    const checkAll = async () => {
      const prices = (document) => [document.price].flat();
      await check({ term: { kind: "k1" } }, ({ kind }) => kind === "k1");
      await check({ terms: { kind: ["k1", "k3", "none"] } }, ({ kind }) => kind === "k1" || kind === "k3");
      await check({ prefix: { kind: "k" } }, ({ kind }) => kind !== undefined);
      await check({ wildcard: { kind: "*2" } }, ({ kind }) => kind === "k2");
      await check({ range: { price: { gte: 5, lt: 20 } } }, (document) => prices(document).some((price) => price >= 5 && price < 20));
      await check({ range: { day: { gt: "2024-01-20", lte: "2024-02-10" } } }, ({ day }) => day >= "2024-01-21" && day < "2024-02-11");
      await check({ match: { text: "dark blue" } }, ({ text }) => /dark|blue/u.test(text));
      await check({ match: { text: { query: "dark red", operator: "and" } } }, ({ text }) => /dark/u.test(text) && /red/u.test(text));
      await check({ match_phrase: { text: "dark red" } }, ({ text }) => text.includes("dark red"));
      await check({ bool: { must: { match: { text: "green" } }, filter: { exists: { field: "kind" } }, must_not: { term: { kind: "k1" } } } },
        ({ text, kind }) => text.includes("green") && kind !== undefined && kind !== "k1");
      await check({ bool: { should: [{ term: { kind: "k0" } }, { range: { price: { gte: 24 } } }], minimum_should_match: 1 } },
        (document) => document.kind === "k0" || prices(document).some((price) => price >= 24));
      await check({ ids: { values: ["3", "77", "missing"] } }, (_document, id) => id === 3 || id === 77);
    };
    await bulk("items", documents);
    await checkAll();

    // The plans follow later writes.
    documents[3] = { ...documents[3], kind: "k1", price: 7, text: "dark red" };
    documents[8] = { ...documents[8], kind: undefined, price: 24.5 };
    await bulk("items", documents);
    await checkAll();
  });
});

test("sorted pages agree with the order of all hits", async () => {
  await withServer(async ({ ok, bulk, ids }) => {
    await ok("PUT", "/numbers", { mappings: { properties: { big: { type: "long" }, group: { type: "integer" } } } });
    const values = ['"9007199254740993"', "9007199254740992", '"-9007199254740993"', "5", '"9223372036854775807"', '"9007199254740994"', "0"];
    await bulk("numbers", values.map((value, n) => `{"big":${value},"group":${n % 2}}`));
    assert.deepEqual(await ids("numbers", { sort: [{ big: "asc" }] }), [2, 6, 3, 1, 0, 5, 4]);
    assert.deepEqual(await ids("numbers", { sort: [{ big: "desc" }], size: 1, from: 1 }), [5]);
    assert.deepEqual(await ids("numbers", { sort: ["group", { big: "desc" }], size: 5 }), [4, 0, 6, 2, 5]);
  });
});

test("queries on multi-fields use their own analyzer, and missing values match no pattern", async () => {
  await withServer(async ({ ok, bulk, ids }) => {
    await ok("PUT", "/texts", {
      mappings: { properties: {
        title: { type: "text", fields: { en: { type: "text", analyzer: "english" }, raw: { type: "keyword" } } },
        tag: { type: "keyword" },
      } },
    });
    await bulk("texts", [{ title: "They searched", tag: "a" }, { title: "Quick fox" }, { title: "searching" }]);
    assert.deepEqual((await ids("texts", { query: { match: { "title.en": "searching" } } })).sort(), [0, 2]);
    assert.deepEqual(await ids("texts", { query: { match: { title: "searching" } } }), [2]);
    assert.deepEqual(await ids("texts", { query: { match: { "title.raw": "Quick fox" } } }), [1]);
    assert.deepEqual(await ids("texts", { query: { prefix: { tag: "" } } }), [0]);
    assert.deepEqual(await ids("texts", { query: { wildcard: { tag: "*" } } }), [0]);
    assert.deepEqual(await ids("texts", { query: { match: { title: { query: "quick bear", operator: "and", minimum_should_match: 1 } } } }), []);
  });
});

test("exists finds values in every type of field", async () => {
  await withServer(async ({ ok, bulk, ids }) => {
    const properties = {
      user: { properties: { name: { type: "keyword" }, address: { properties: { city: { type: "text" } } } } },
      who: { type: "alias", path: "user.name" }, place: { type: "geo_point" }, vector: { type: "dense_vector", dims: 2 },
      span: { type: "integer_range" }, labels: { type: "flattened" }, title: { type: "text", fields: { raw: { type: "keyword", ignore_above: 5 } } },
    };
    const documents = [
      { user: { name: "ann" } }, { user: { address: { city: "Hue" } } }, { user: {} }, { user: { name: null } }, { place: { lat: 1, lon: 2 } },
      { vector: [1, 2] }, { span: { gte: 1, lt: 3 } }, { labels: { env: "prod" } }, { title: "short" }, { title: "much longer" },
    ];
    const expected = {
      user: [0, 1], "user.name": [0], "user.address": [1], who: [0], place: [4], vector: [5], span: [6], labels: [7],
      title: [8, 9], "title.raw": [8], unknown: [],
    };
    // Queries on indices with nested fields are evaluated in another way.
    for (const [index, extra] of [["plain", {}], ["nesting", { items: { type: "nested", properties: { n: { type: "integer" } } } }]]) {
      await ok("PUT", `/${index}`, { mappings: { properties: { ...properties, ...extra } } });
      await bulk(index, documents);
      for (const [field, found] of Object.entries(expected)) {
        const exists = { exists: { field } };
        assert.deepEqual((await ids(index, { query: exists })).sort(), found, `${index} ${field}`);
        assert.deepEqual((await ids(index, { query: { bool: { must_not: exists } } })).sort(),
          documents.flatMap((_document, id) => found.includes(id) ? [] : [id]), `${index} not ${field}`);
        assert.deepEqual((await ids(index, { query: { dis_max: { queries: [exists, { term: { "user.name": "ann" } }] } } })).sort(),
          [...new Set([0, ...found])].sort(), `${index} ${field} or ann`);
      }
    }
  });
});

test("histograms with sub-aggregations work inside other buckets", async () => {
  await withServer(async ({ ok, bulk }) => {
    await ok("PUT", "/sales", { mappings: { properties: { ok: { type: "boolean" }, day: { type: "date" }, price: { type: "integer" } } } });
    await bulk("sales", [
      { ok: true, day: "2024-01-05", price: 10 }, { ok: true, day: "2024-02-05", price: 20 }, { ok: false, day: "2024-01-09", price: 30 },
    ]);
    const total = { total: { sum: { field: "price" } } };
    const { aggregations } = await ok("POST", "/sales/_search", {
      size: 0,
      aggs: { state: { terms: { field: "ok", order: { _key: "asc" } }, aggs: {
        months: { date_histogram: { field: "day", calendar_interval: "month", min_doc_count: 1 }, aggs: total },
        prices: { histogram: { field: "price", interval: 20, min_doc_count: 1 }, aggs: total },
      } } },
    });
    const totals = (name) => aggregations.state.buckets.map((bucket) => bucket[name].buckets.map((entry) => entry.total.value));
    assert.deepEqual(totals("months"), [[30], [10, 20]]);
    assert.deepEqual(totals("prices"), [[30], [10, 20]]);
  });
});

test("ES|QL reads tables that are larger than a result window without changing documents", async () => {
  await withServer(async ({ ok, bulk }) => {
    const count = 10_050;
    await ok("PUT", "/rows", {
      settings: { "index.max_result_window": 100 },
      mappings: { properties: { n: { type: "integer" }, day: { type: "date", format: "yyyy/MM/dd" }, inner: { properties: { x: { type: "integer" } } } } },
    });
    await bulk("rows", Array.from({ length: count }, (_, n) => ({ n, day: `2024/01/0${1 + n % 9}`, inner: { x: 1 } })));
    const query = (text) => ok("POST", "/_query", { query: text }).then((response) => response.values);
    assert.deepEqual(await query("FROM rows | STATS c = COUNT(*), s = SUM(n), d = COUNT_DISTINCT(day)"), [[count, count * (count - 1) / 2, 9]]);
    assert.deepEqual(await query("FROM rows | EVAL inner.x = inner.x + 1 | STATS s = SUM(inner.x)"), [[count * 2]]);
    assert.deepEqual(await query("FROM rows | WHERE n == 10 | KEEP day, inner.x"), [["2024-01-02T00:00:00.000Z", 1]]);
    assert.deepEqual((await ok("GET", "/rows/_doc/10"))._source, { n: 10, day: "2024/01/02", inner: { x: 1 } });
  });
});

test("date_nanos sort and search_after retain sub-millisecond order across shards", async () => {
  await withServer(async ({ ok, bulk }) => {
    await ok("PUT", "/receipts", {
      settings: { number_of_shards: 3 },
      mappings: { properties: { stamp: { type: "date_nanos" }, receipt: { type: "unsigned_long" } } },
    });
    const stamps = [
      "2024-02-29T12:34:56.123456001Z",
      "2024-02-29T12:34:56.123456Z",
      "2024-02-29T13:34:56.123455999+01:00",
      "2024-02-29T12:34:56.123457Z",
      "2024-02-29T12:34:56.123456000Z",
      ["2024-02-29T12:34:56.123458Z", "2024-02-29T12:34:56.123454Z"],
      1709210096123,
    ];
    await bulk("receipts", stamps.map((stamp, i) => ({ stamp, receipt: String(9007199254740993n + BigInt(i)) })));
    for (const [order, expected] of [["asc", [6, 5, 2, 1, 4, 0, 3]], ["desc", [5, 3, 0, 1, 4, 2, 6]]]) {
      const sort = [{ stamp: { order, format: "strict_date_optional_time_nanos" } }, "receipt"];
      const search = (body) => ok("POST", "/receipts/_search", { sort, ...body },
        (_, value, context) => Number.isInteger(value) && !Number.isSafeInteger(value) ? context.source : value,
      ).then((result) => result.hits.hits);
      const all = await search({ size: stamps.length });
      assert.deepEqual(all.map((hit) => Number(hit._id)), expected);
      let search_after;
      for (const id of expected) {
        const [hit] = await search({ size: 1, search_after });
        assert.equal(hit?._id, String(id));
        const stamp = stamps[id];
        assert.equal(hit.sort[0], Array.isArray(stamp) ? stamp[order === "asc" ? 1 : 0] : stamp);
        assert.equal(hit.sort[1], hit._source.receipt);
        search_after = hit.sort;
      }
      assert.deepEqual(await search({ size: 1, search_after }), []);
    }
  });
});
