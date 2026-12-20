import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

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

test("ES|QL TS reads time-series indices newest-first and skips ordinary indices", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-ts-"));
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
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const metrics = await request(baseUrl, "/metrics-ts", "PUT", {
      settings: { "index.mode": "time_series", "index.routing_path": ["host"] },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword", time_series_dimension: true },
        cpu: { type: "double", time_series_metric: "gauge" },
        requests: { type: "double", time_series_metric: "counter" },
      } },
    });
    assert.equal(metrics.status, 200, JSON.stringify(metrics.body));
    const events = await request(baseUrl, "/events", "PUT", {
      mappings: { properties: { "@timestamp": { type: "date" }, message: { type: "keyword" } } },
    });
    assert.equal(events.status, 200, JSON.stringify(events.body));
    for (const [id, timestamp, cpu, requests] of [
      ["old", "2024-01-01T00:00:00Z", 10, 10],
      ["new", "2024-01-01T00:01:00Z", 20, 20],
    ]) {
      const indexed = await request(baseUrl, `/metrics-ts/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        host: "node-a",
        cpu,
        requests,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const event = await request(baseUrl, "/events/_doc/event-1?refresh=true", "PUT", {
      "@timestamp": "2024-01-01T00:02:00Z",
      message: "ordinary index",
    });
    assert.equal(event.status, 201, JSON.stringify(event.body));

    const result = await request(baseUrl, "/_query", "POST", {
      query: "TS * | KEEP @timestamp, host, cpu",
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.deepEqual(result.body.values, [
      ["2024-01-01T00:01:00.000Z", "node-a", 20],
      ["2024-01-01T00:00:00.000Z", "node-a", 10],
    ]);

    const tsidResult = await request(baseUrl, "/_query", "POST", {
      query: "FROM metrics-ts METADATA _tsid | KEEP _tsid, host | SORT host",
    });
    assert.equal(tsidResult.status, 200, JSON.stringify(tsidResult.body));
    assert.deepEqual(tsidResult.body.values, [
      ["rmr5JPAdn874y-MKKU6gSQ", "node-a"],
      ["rmr5JPAdn874y-MKKU6gSQ", "node-a"],
    ]);

    const searchTsid = await request(baseUrl, "/metrics-ts/_search", "POST", {
      fields: ["_tsid"],
      _source: false,
      sort: [{ "@timestamp": "asc" }],
    });
    assert.equal(searchTsid.status, 200, JSON.stringify(searchTsid.body));
    assert.deepEqual(searchTsid.body.hits.hits.map((hit) => hit.fields?._tsid?.[0]), [
      "rmr5JPAdn874y-MKKU6gSQ",
      "rmr5JPAdn874y-MKKU6gSQ",
    ]);

    const routingPathOnly = await request(baseUrl, "/metrics-routing", "PUT", {
      settings: { "index.mode": "time_series", "index.routing_path": ["host", "rack"] },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword" },
        rack: { type: "long" },
      } },
    });
    assert.equal(routingPathOnly.status, 200, JSON.stringify(routingPathOnly.body));
    const routingDocument = await request(baseUrl, "/metrics-routing/_doc/routing-1?refresh=true", "PUT", {
      "@timestamp": "2024-01-01T00:00:00Z",
      host: "node-a",
      rack: 12,
    });
    assert.equal(routingDocument.status, 201, JSON.stringify(routingDocument.body));

    const routingPathSearch = await request(baseUrl, "/metrics-routing/_search", "POST", {
      fields: ["_tsid"],
      _source: false,
    });
    assert.equal(routingPathSearch.status, 200, JSON.stringify(routingPathSearch.body));
    const routingPathTsid = routingPathSearch.body.hits.hits[0]?.fields?._tsid?.[0];
    assert.equal(routingPathTsid, "KJGs0uhx31iiBgfKuDxBMwBi-sRfuSvbzyb1LFmDwJi5Qxs9YXOkY-U");

    const routingPathEsql = await request(baseUrl, "/_query", "POST", {
      query: "FROM metrics-routing METADATA _tsid | KEEP _tsid",
    });
    assert.equal(routingPathEsql.status, 200, JSON.stringify(routingPathEsql.body));
    assert.deepEqual(routingPathEsql.body.values, [[routingPathTsid]]);

    const explicitOrder = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | SORT @timestamp ASC | KEEP @timestamp",
    });
    assert.equal(explicitOrder.status, 200, JSON.stringify(explicitOrder.body));
    assert.deepEqual(explicitOrder.body.values, [
      ["2024-01-01T00:00:00.000Z"],
      ["2024-01-01T00:01:00.000Z"],
    ]);

    const perSeriesAverage = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS AVG_OVER_TIME(cpu)",
    });
    assert.equal(perSeriesAverage.status, 200, JSON.stringify(perSeriesAverage.body));
    assert.deepEqual(perSeriesAverage.body.values, [[15, '{"host":"node-a"}']]);

    const perSeriesDistinct = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS COUNT_DISTINCT_OVER_TIME(cpu)",
    });
    assert.equal(perSeriesDistinct.status, 200, JSON.stringify(perSeriesDistinct.body));
    assert.deepEqual(perSeriesDistinct.body.values, [[2, '{"host":"node-a"}']]);

    const perSeriesPercentile = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS PERCENTILE_OVER_TIME(cpu, 95)",
    });
    assert.equal(perSeriesPercentile.status, 200, JSON.stringify(perSeriesPercentile.body));
    assert.deepEqual(perSeriesPercentile.body.values, [[19.5, '{"host":"node-a"}']]);

    const perSeriesRate = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS RATE(requests)",
    });
    assert.equal(perSeriesRate.status, 200, JSON.stringify(perSeriesRate.body));
    assert.deepEqual(perSeriesRate.body.values, [[10 / 60, '{"host":"node-a"}']]);

    const rateAcrossSeries = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS total_rate = SUM(RATE(requests)) BY host",
    });
    assert.equal(rateAcrossSeries.status, 200, JSON.stringify(rateAcrossSeries.body));
    assert.deepEqual(rateAcrossSeries.body.values, [[10 / 60, "node-a"]]);

    const bucketedAverage = await request(baseUrl, "/_query", "POST", {
      query: 'TS metrics-ts | STATS max_avg = MAX(AVG_OVER_TIME(cpu)) BY host, bucket = TBUCKET(1 minute) | SORT bucket',
    });
    assert.equal(bucketedAverage.status, 200, JSON.stringify(bucketedAverage.body));
    assert.deepEqual(bucketedAverage.body.values, [
      [10, "node-a", "2024-01-01T00:00:00.000Z"],
      [20, "node-a", "2024-01-01T00:01:00.000Z"],
    ]);

    const ordinaryIndex = await request(baseUrl, "/_query", "POST", {
      query: "TS events | KEEP message",
    });
    assert.equal(ordinaryIndex.status, 400, JSON.stringify(ordinaryIndex.body));

    const implicitLast = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS AVG(cpu)",
    });
    assert.equal(implicitLast.status, 200, JSON.stringify(implicitLast.body));
    assert.deepEqual(implicitLast.body.values, [[20]]);

    const gaugeRate = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | STATS RATE(cpu)",
    });
    assert.equal(gaugeRate.status, 400, JSON.stringify(gaugeRate.body));

    const reorderedBeforeStats = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-ts | SORT @timestamp DESC | STATS RATE(requests)",
    });
    assert.equal(reorderedBeforeStats.status, 400, JSON.stringify(reorderedBeforeStats.body));

    const windowMetrics = await request(baseUrl, "/metrics-window", "PUT", {
      settings: { "index.mode": "time_series", "index.routing_path": ["host"] },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword", time_series_dimension: true },
        cpu: { type: "double", time_series_metric: "gauge" },
      } },
    });
    assert.equal(windowMetrics.status, 200, JSON.stringify(windowMetrics.body));
    for (const [id, timestamp, cpu] of [
      ["first", "2024-01-01T00:00:45Z", 10],
      ["second", "2024-01-01T00:01:45Z", 20],
    ]) {
      const indexed = await request(baseUrl, `/metrics-window/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        host: "node-window",
        cpu,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const shorterThanBucketWindow = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-window | STATS AVG(AVG_OVER_TIME(cpu, 30s)) BY bucket = TBUCKET(1 minute) | SORT bucket",
    });
    assert.equal(shorterThanBucketWindow.status, 200, JSON.stringify(shorterThanBucketWindow.body));
    assert.deepEqual(shorterThanBucketWindow.body.values, [
      [10, "2024-01-01T00:00:00.000Z"],
      [20, "2024-01-01T00:01:00.000Z"],
    ]);

    const nonMultipleWindow = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-window | STATS AVG(AVG_OVER_TIME(cpu, 90s)) BY bucket = TBUCKET(1 minute) | SORT bucket",
    });
    assert.equal(nonMultipleWindow.status, 200, JSON.stringify(nonMultipleWindow.body));
    assert.deepEqual(nonMultipleWindow.body.values, [
      [10, "2024-01-01T00:00:00.000Z"],
      [15, "2024-01-01T00:01:00.000Z"],
    ]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
