import assert from "node:assert/strict";
import test from "node:test";

import { dateMillis, dateQueryInterval } from "../dist/core/date-query.js";
import { createElasticsearchTestServer } from "../dist/testing/index.js";

// Dates without a time zone are UTC, whatever the time zone of the server is.
process.env.TZ = "America/New_York";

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
    return { status: response.status, body: JSON.parse(text), text };
  };
  const search = async (index, body) => {
    const response = await request("POST", `/${index}/_search`, body);
    assert.equal(response.status, 200, JSON.stringify(response.body));
    return response.body;
  };
  const matching = async (index, query) => (await search(index, typeof query === "string" ? `{"query":${query}}` : { query }))
    .hits.hits.map((hit) => hit._id).sort().join("");
  try {
    await run({ request, search, matching });
  } finally {
    await elasticsearch.close();
  }
}

const iso = (timestamp) => new Date(timestamp).toISOString();

test("query dates cover the unit that they leave out or round to", () => {
  const now = Date.parse("2024-03-15T10:20:30.400Z");
  for (const [value, from, to, options] of [
    ["2024", "2024-01-01T00:00:00.000Z", "2024-12-31T23:59:59.999Z"],
    ["2024-02", "2024-02-01T00:00:00.000Z", "2024-02-29T23:59:59.999Z"],
    ["2024-02-10", "2024-02-10T00:00:00.000Z", "2024-02-10T23:59:59.999Z"],
    ["2024-02-10T05", "2024-02-10T05:00:00.000Z", "2024-02-10T05:59:59.999Z"],
    ["2024-02-10T05:06+02:00", "2024-02-10T03:06:00.000Z", "2024-02-10T03:06:59.999Z"],
    ["2024-02-10T05:06:07.008Z", "2024-02-10T05:06:07.008Z", "2024-02-10T05:06:07.008Z"],
    ["now", "2024-03-15T10:20:30.400Z", "2024-03-15T10:20:30.400Z"],
    ["now-1d/d", "2024-03-14T00:00:00.000Z", "2024-03-14T23:59:59.999Z"],
    ["2024-01-31||+1M/M", "2024-02-01T00:00:00.000Z", "2024-02-29T23:59:59.999Z"],
    ["10/02/2024", "2024-02-10T00:00:00.000Z", "2024-02-10T23:59:59.999Z", { format: "dd/MM/yyyy" }],
    ["2024-03-31", "2024-03-30T23:00:00.000Z", "2024-03-31T21:59:59.999Z", { timeZone: "Europe/Paris" }],
    [1_700_000_000, "2023-11-14T22:13:20.000Z", "2023-11-14T22:13:20.000Z", { format: "epoch_second" }],
  ]) {
    const interval = dateQueryInterval(value, { now, ...options });
    assert.deepEqual([iso(interval.from), iso(interval.to)], [from, to], String(value));
  }
  assert.throws(() => dateQueryInterval("nonsense", { now }), { statusCode: 400, type: "parse_exception" });
  assert.equal(iso(dateMillis("2024-01-01T10:00:00")), "2024-01-01T10:00:00.000Z");
  assert.equal(iso(dateMillis("2024/01/31", "yyyy/MM/dd")), "2024-01-31T00:00:00.000Z");
});

test("date queries compare points in time instead of strings", { timeout: 30_000 }, async () => {
  await withServer(async ({ request, matching }) => {
    await request("PUT", "/events", { mappings: { properties: { at: { type: "date" }, nanos: { type: "date_nanos" } } } });
    const documents = { a: "2024-01-01", b: "2024-01-01T10:00:00Z", c: "2024-01-01T11:00:00.000+01:00", d: 1_704_103_200_000, e: "2024-01-31T23:00:00", f: "2024-02-01" };
    for (const [id, at] of Object.entries(documents)) await request("PUT", `/events/_doc/${id}?refresh=true`, { at });
    for (const [expected, query] of [
      ["abcd", { term: { at: "2024-01-01" } }],
      ["bcd", { term: { at: "2024-01-01T10:00:00Z" } }],
      ["bcd", { term: { at: 1_704_103_200_000 } }],
      ["bcdf", { terms: { at: ["2024-01-01T10:00:00Z", "2024-02-01"] } }],
      ["abcd", { match: { at: "2024-01-01" } }],
      ["abcde", { range: { at: { lte: "2024-01-31" } } }],
      ["ef", { range: { at: { gt: "2024-01-01" } } }],
      ["abcd", { range: { at: { gte: "2024-01-01", lt: "2024-01-31" } } }],
      ["abcde", { range: { at: { gte: "2024-01-31||/M", lte: "2024-01-05||/M" } } }],
      ["abcde", { range: { at: { gte: "01/01/2024", lte: "31/01/2024", format: "dd/MM/yyyy" } } }],
      ["ef", { range: { at: { gte: "2024-02-01", time_zone: "+01:00" } } }],
      ["abcde", { query_string: { query: "at:[2024-01-01 TO 2024-01-31]" } }],
      ["ef", { bool: { must_not: { term: { at: "2024-01-01" } } } }],
    ]) assert.equal(await matching("events", query), expected, JSON.stringify(query));

    await request("PUT", "/events/_doc/x?refresh=true", { nanos: "2024-01-01T00:00:00.000000005Z" });
    await request("PUT", "/events/_doc/y?refresh=true", { nanos: "2024-01-01T00:00:00.000000006Z" });
    assert.equal(await matching("events", { term: { nanos: "2024-01-01T00:00:00.000000005Z" } }), "x");
    assert.equal(await matching("events", { range: { nanos: { gt: "2024-01-01T00:00:00.000000005Z" } } }), "y");
    assert.equal(await matching("events", { term: { nanos: "2024-01-01" } }), "xy");
    const invalid = await request("POST", "/events/_search", { query: { range: { at: { gte: "nonsense" } } } });
    assert.equal(invalid.status, 400);
    assert.equal(invalid.body.error.type, "parse_exception");
  });
});

test("dates in any mapped format sort, page, and aggregate as milliseconds", { timeout: 30_000 }, async () => {
  await withServer(async ({ request, search }) => {
    for (const [index, format, values, formatted] of [
      ["european", "dd/MM/yyyy", ["31/01/2024", "01/02/2024"], ["31/01/2024", "01/02/2024"]],
      ["seconds", "epoch_second", [1_706_659_200, "1706745600"], ["1706659200", "1706745600"]],
      ["mixed", undefined, ["2024-01-31", 1_706_745_600_000], ["2024-01-31T00:00:00.000Z", "2024-02-01T00:00:00.000Z"]],
    ]) {
      await request("PUT", `/${index}`, { mappings: { properties: { at: { type: "date", ...(format ? { format } : {}) } } } });
      for (const [id, at] of values.entries()) await request("PUT", `/${index}/_doc/${id}?refresh=true`, { at });
      const body = {
        sort: [{ at: "asc" }],
        fields: ["at"],
        aggs: {
          days: { date_histogram: { field: "at", calendar_interval: "day" } },
          dates: { terms: { field: "at", order: { _key: "asc" } } },
          last: { max: { field: "at" } },
        },
      };
      const result = await search(index, body);
      assert.deepEqual(result.hits.hits.map((hit) => hit.sort), [[1_706_659_200_000], [1_706_745_600_000]], index);
      assert.deepEqual(result.hits.hits.map((hit) => hit.fields.at[0]), formatted);
      assert.deepEqual(result.hits.hits.map((hit) => hit._source.at), values);
      assert.deepEqual(result.aggregations.days.buckets.map((bucket) => [bucket.key, bucket.doc_count]), [[1_706_659_200_000, 1], [1_706_745_600_000, 1]]);
      assert.deepEqual(result.aggregations.dates.buckets, [
        { key: 1_706_659_200_000, key_as_string: formatted[0], doc_count: 1 },
        { key: 1_706_745_600_000, key_as_string: formatted[1], doc_count: 1 },
      ]);
      assert.equal(result.aggregations.last.value, 1_706_745_600_000);
      for (const after of [1_706_659_200_000, ...(format === "epoch_second" ? [] : [values[0]])]) {
        const next = await search(index, { ...body, search_after: [after] });
        assert.deepEqual(next.hits.hits.map((hit) => hit._id), ["1"], `${index} after ${after}`);
      }
    }
  });
});

test("sort and search_after keep adjacent 64-bit integers distinct", { timeout: 30_000 }, async () => {
  await withServer(async ({ request, search }) => {
    const properties = {
      signed: { type: "long" }, counter: { type: "unsigned_long" }, values: { type: "long" },
      tag: { type: "keyword" }, ratio: { type: "double" },
    };
    await request("PUT", "/counters", { settings: { number_of_shards: 2 }, mappings: { properties } });
    const min = -(1n << 63n);
    const max = (1n << 64n) - 1n;
    for (const i of [0n, 1n, 2n]) {
      const counter = i === 1n ? `"${max - i}"` : max - i;
      const ratio = (9n + i) * 10n ** 15n;
      const doc = `{"signed":${min + i},"counter":${counter},"values":[${min + i},"0",${-min - i - 1n}],"tag":"x","ratio":${ratio}}`;
      const indexed = await request("PUT", `/counters/_doc/${2n - i}?refresh=true`, doc);
      assert.equal(indexed.status, 201);
    }

    for (const [field, order, start, step] of [
      ["signed", "asc", min, 1n], ["counter", "desc", max, -1n],
      ["values", "asc", min, 1n], ["values", "desc", -min - 1n, -1n],
    ]) {
      const sort = [{ [field]: order }];
      const page = await request("POST", "/counters/_search", { sort, _source: false });
      // Inspect the JSON number tokens before the client rounds them.
      const hits = JSON.parse(page.text, (_key, value, context) =>
        typeof value === "number" && !Number.isSafeInteger(value) ? BigInt(context.source) : value).hits.hits;
      assert.deepEqual(hits.map((hit) => [hit._id, ...hit.sort]), [
        ["2", start], ["1", start + step], ["0", start + 2n * step],
      ], field);
      for (const cursor of [String(start + step), `"${start + step}"`]) {
        const next = await search("counters", `{"sort":${JSON.stringify(sort)},"search_after":[${cursor}]}`);
        assert.deepEqual(next.hits.hits.map((hit) => hit._id), ["0"], field);
      }
    }
    const after = `{"sort":["tag","counter"],"search_after":["x",${max - 1n}]}`;
    const multiple = await request("POST", "/counters/_msearch", `{}\n${after}\n`, "application/x-ndjson");
    assert.deepEqual(multiple.body.responses[0].hits.hits.map((hit) => hit._id), ["2"]);
    const retrieved = await search("counters", `{"retriever":{"standard":${after}}}`);
    assert.deepEqual(retrieved.hits.hits.map((hit) => hit._id), ["2"]);
    const collapsed = await search("counters", { sort: ["signed"], collapse: { field: "signed" } });
    assert.deepEqual(collapsed.hits.hits.map((hit) => hit._id), ["2", "1", "0"]);
    const decimal = await search("counters", '{"sort":["ratio"],"search_after":[9007199254740992]}');
    assert.deepEqual(decimal.hits.hits.map((hit) => hit._id), ["1", "0"]);
  });
});

test("term-level queries match every digit of a long value", { timeout: 30_000 }, async () => {
  await withServer(async ({ request, matching }) => {
    const properties = { id: { type: "long" }, unsigned: { type: "unsigned_long" }, text: { type: "keyword" }, ratio: { type: "double" } };
    await request("PUT", "/ids", { mappings: { properties } });
    for (const digit of [2, 3, 4]) {
      await request("PUT", `/ids/_doc/${digit}?refresh=true`,
        `{"id":900719925474099${digit},"list":[1,900719925474099${digit}],"unsigned":1844674407370955161${digit},"text":"900719925474099${digit}","ratio":2.50}`);
    }
    const id = "9007199254740993";
    for (const [expected, query] of [
      ["3", `{"term":{"id":${id}}}`],
      ["3", `{"term":{"id":"${id}"}}`],
      ["34", `{"terms":{"id":[${id},9007199254740994]}}`],
      ["3", `{"match":{"id":{"query":${id}}}}`],
      ["3", `{"term":{"text":${id}}}`],
      ["3", `{"term":{"list":${id}}}`],
      ["4", `{"range":{"id":{"gt":${id}}}}`],
      ["2", `{"range":{"id":{"lt":${id}}}}`],
      ["24", `{"bool":{"must_not":{"term":{"id":${id}}}}}`],
      ["3", `{"query_string":{"query":"id:${id}"}}`],
      ["3", '{"term":{"unsigned":18446744073709551613}}'],
      ["4", '{"range":{"unsigned":{"gt":18446744073709551613}}}'],
      ["234", '{"term":{"ratio":"2.5"}}'],
    ]) assert.equal(await matching("ids", query), expected, query);

    const multiple = await request("POST", "/_msearch", `{"index":"ids"}\n{"query":{"term":{"id":${id}}}}\n`, "application/x-ndjson");
    assert.deepEqual(multiple.body.responses[0].hits.hits.map((hit) => hit._id), ["3"]);
    assert.equal((await request("GET", `/ids/_count?q=text:${id}`)).body.count, 1);
    assert.equal((await request("POST", "/ids/_explain/3", `{"query":{"term":{"id":${id}}}}`)).body.matched, true);
    assert.equal((await request("POST", "/ids/_explain/2", `{"query":{"term":{"id":${id}}}}`)).body.matched, false);
    const invalid = await request("POST", "/ids/_delete_by_query?refresh=true", {
      query: { bool: { must_not: [{ mtach: { text: id } }] } },
    });
    assert.equal(invalid.status, 400);
    assert.match(invalid.body.error.reason, /unknown query \[mtach\]/);
    assert.equal(await matching("ids", { match_all: {} }), "234");
    assert.equal((await request("POST", "/ids/_delete_by_query?refresh=true", `{"query":{"term":{"id":${id}}}}`)).body.deleted, 1);
    assert.equal(await matching("ids", { match_all: {} }), "24");
  });
});

test("SQL, ES|QL, and EQL read dates in the mapping format", { timeout: 30_000 }, async () => {
  await withServer(async ({ request }) => {
    const properties = { at: { type: "date", format: "dd/MM/yyyy" }, nested: { properties: { at: { type: "date", format: "epoch_second" } } }, plain: { type: "date" }, id: { type: "keyword" } };
    await request("PUT", "/events", { mappings: { properties } });
    const documents = [
      { id: "a", at: "31/01/2024", nested: { at: 1_706_659_200 }, plain: "2024-01-31" },
      { id: "b", at: "01/02/2024", nested: { at: "1706745600" }, plain: "2024-02-01T10:00:00" },
    ];
    for (const document of documents) await request("PUT", `/events/_doc/${document.id}?refresh=true`, document);
    const january = "2024-01-31T00:00:00.000Z";
    const february = "2024-02-01T00:00:00.000Z";

    const sql = async (query) => {
      const response = await request("POST", "/_sql?format=json", { query });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      return response.body.rows;
    };
    assert.deepEqual(await sql("SELECT id, at, MONTH(at) FROM events ORDER BY at"), [["a", january, 1], ["b", february, 2]]);
    assert.deepEqual(await sql("SELECT at, COUNT(*) FROM events GROUP BY at ORDER BY at"), [[january, 1], [february, 1]]);
    assert.deepEqual(await sql("SELECT MIN(at), MAX(plain) FROM events"), [[january, "2024-02-01T10:00:00.000Z"]]);
    for (const [condition, expected] of [
      ["at = '2024-02-01'", "b"], ["at <> '2024-02-01'", "a"], ["at IN ('2024-01-31', '2020-01-01')", "a"],
      ["at > '2024-01-31'", "b"], ["at BETWEEN '2024-01-31' AND '2024-02-01'", "ab"], ["plain >= '2024-02-01'", "b"],
    ]) assert.equal((await sql(`SELECT id FROM events WHERE ${condition} ORDER BY id`)).join(""), expected, condition);

    const esql = async (query) => {
      const response = await request("POST", "/_query", { query });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      return response.body.values;
    };
    assert.deepEqual(await esql("FROM events | SORT at | KEEP at, nested.at"), [[january, january], [february, february]]);
    for (const [condition, expected] of [
      ['at == "2024-01-31"', "a"], ['at != "2024-01-31"', "b"], ['at > "2024-01-31"', "b"], ['at IN ("2024-02-01")', "b"],
      ['nested.at >= "2024-02-01"', "b"], ['plain == "2024-01-31"', "a"], ["plain > at", "b"],
    ]) assert.equal((await esql(`FROM events | WHERE ${condition} | SORT id | KEEP id`)).join(""), expected, condition);

    for (const [condition, expected] of [['at > "2024-01-31"', "b"], ['at == "2024-01-31"', "a"], ["true", "ab"]]) {
      const response = await request("POST", "/events/_eql/search", { query: `any where ${condition}`, timestamp_field: "at", event_category_field: "id" });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      assert.equal(response.body.hits.events.map((event) => event._id).join(""), expected, condition);
      for (const event of response.body.hits.events) assert.deepEqual(event._source, documents.find(({ id }) => id === event._id));
    }
  });
});
