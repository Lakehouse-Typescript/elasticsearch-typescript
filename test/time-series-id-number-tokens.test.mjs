import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { jsonNumberTokensFor, parseJsonWithNumberTokens } from "../dist/core/json-number-tokens.js";
import { timeSeriesIdForDocument } from "../dist/core/time-series-id.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function start(dataPath) {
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
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return { server, baseUrl: `http://127.0.0.1:${address.port}` };
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function requestRaw(baseUrl, path, method, body, contentType = "application/json") {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": contentType },
    body,
  });
  return { status: response.status, body: await response.json() };
}

async function tsids(baseUrl, index) {
  const result = await request(baseUrl, `/${index}/_search`, "POST", {
    fields: ["_tsid"],
    _source: false,
    sort: [{ _id: "asc" }],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  return Object.fromEntries(result.body.hits.hits.map((hit) => [hit._id, hit.fields?._tsid?.[0]]));
}

test("TSID hashing preserves JSON number types through updates, reindex, and restart", async () => {
  const parsedInteger = parseJsonWithNumberTokens('{"metric":1}');
  const parsedDecimal = parseJsonWithNumberTokens('{"metric":1.0}');
  assert.deepEqual(parsedInteger, parsedDecimal);
  assert.deepEqual(jsonNumberTokensFor(parsedInteger), { metric: ["1"] });
  assert.deepEqual(jsonNumberTokensFor(parsedDecimal), { metric: ["1.0"] });
  const parsedNested = parseJsonWithNumberTokens('{"docs":[{"_source":{"metric":1.0}},{"_source":{"metric":1}}]}');
  assert.deepEqual(jsonNumberTokensFor(parsedNested), { "docs._source.metric": ["1.0", "1"] });
  assert.deepEqual(jsonNumberTokensFor(parsedNested.docs[0]._source), { metric: ["1.0"] });
  assert.deepEqual(jsonNumberTokensFor(parsedNested.docs[1]._source), { metric: ["1"] });
  const parsedArray = parseJsonWithNumberTokens('{"counters":[18446744073709551615,9223372036854775808,9223372036854775807]}');
  assert.deepEqual(jsonNumberTokensFor(parsedArray), {
    counters: ["18446744073709551615", "9223372036854775808", "9223372036854775807"],
  });

  const mappings = { properties: { metric: { type: "double", time_series_dimension: true } } };
  const settings = { "index.mode": "time_series", "index.routing_path": ["metric"] };
  const integerTsid = timeSeriesIdForDocument(parsedInteger, mappings, settings, jsonNumberTokensFor(parsedInteger));
  const decimalTsid = timeSeriesIdForDocument(parsedDecimal, mappings, settings, jsonNumberTokensFor(parsedDecimal));
  assert.notEqual(integerTsid, decimalTsid);
  const maxLong = parseJsonWithNumberTokens('{"metric":9223372036854775807}');
  const belowMaxLong = parseJsonWithNumberTokens('{"metric":9223372036854775806}');
  assert.notEqual(
    timeSeriesIdForDocument(maxLong, mappings, settings, jsonNumberTokensFor(maxLong)),
    timeSeriesIdForDocument(belowMaxLong, mappings, settings, jsonNumberTokensFor(belowMaxLong)),
  );
  const aboveLong = parseJsonWithNumberTokens('{"metric":9223372036854775808}');
  const aboveLongPlusOne = parseJsonWithNumberTokens('{"metric":9223372036854775809}');
  assert.notEqual(
    timeSeriesIdForDocument(aboveLong, mappings, settings, jsonNumberTokensFor(aboveLong)),
    timeSeriesIdForDocument(aboveLongPlusOne, mappings, settings, jsonNumberTokensFor(aboveLongPlusOne)),
  );

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-tsid-number-tokens-"));
  let running = await start(dataPath);
  try {
    for (const index of ["numeric-tsid", "numeric-tsid-copy"]) {
      const created = await request(running.baseUrl, `/${index}`, "PUT", { settings, mappings });
      assert.equal(created.status, 200, JSON.stringify(created.body));
    }
    assert.equal((await requestRaw(running.baseUrl, "/numeric-tsid/_doc/integer?refresh=true", "PUT", '{"metric":1}')).status, 201);
    assert.equal((await requestRaw(running.baseUrl, "/numeric-tsid/_doc/decimal?refresh=true", "PUT", '{"metric":1.0}')).status, 201);
    const bulk = await requestRaw(running.baseUrl, "/_bulk?refresh=true", "POST",
      '{"index":{"_index":"numeric-tsid","_id":"exponent"}}\n{"metric":1e0}\n', "application/x-ndjson");
    assert.equal(bulk.status, 200, JSON.stringify(bulk.body));
    assert.equal(bulk.body.items[0].index.status, 201);

    const originalTsids = await tsids(running.baseUrl, "numeric-tsid");
    assert.deepEqual(originalTsids, { integer: integerTsid, decimal: decimalTsid, exponent: decimalTsid });

    const esql = await request(running.baseUrl, "/_query", "POST", {
      query: "FROM numeric-tsid METADATA _tsid | KEEP _tsid",
    });
    assert.equal(esql.status, 200, JSON.stringify(esql.body));
    assert.deepEqual([...new Set(esql.body.values.map(([value]) => value))].sort(), [integerTsid, decimalTsid].sort());

    const copied = await request(running.baseUrl, "/_reindex", "POST", {
      source: { index: "numeric-tsid" },
      dest: { index: "numeric-tsid-copy" },
    });
    assert.equal(copied.status, 200, JSON.stringify(copied.body));
    assert.deepEqual(await tsids(running.baseUrl, "numeric-tsid-copy"), originalTsids);

    const updated = await requestRaw(running.baseUrl, "/numeric-tsid/_update/integer?refresh=true", "POST", '{"doc":{"metric":1.0}}');
    assert.equal(updated.status, 200, JSON.stringify(updated.body));
    const afterUpdate = await tsids(running.baseUrl, "numeric-tsid");
    assert.equal(afterUpdate.integer, decimalTsid);

    await close(running.server);
    running = await start(dataPath);
    assert.deepEqual(await tsids(running.baseUrl, "numeric-tsid"), afterUpdate);
    assert.deepEqual(await tsids(running.baseUrl, "numeric-tsid-copy"), originalTsids);
  } finally {
    await close(running.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
