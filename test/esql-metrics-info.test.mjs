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
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json(), warning: response.headers.get("warning") };
}

test("ES|QL METRICS_INFO and TS_INFO discover populated time-series metrics and series", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-metrics-info-"));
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
    const baseUrl = "http://127.0.0.1:" + address.port;
    const template = await request(baseUrl, "/_index_template/metrics-info-template", "PUT", {
      index_patterns: ["metrics-info-*"],
      data_stream: {},
      template: {
        settings: { "index.mode": "time_series", "index.routing_path": ["host"] },
        mappings: { properties: {
          "@timestamp": { type: "date" },
          host: { type: "keyword", time_series_dimension: true },
          region: { type: "keyword", time_series_dimension: true },
          cpu: { type: "double", time_series_metric: "gauge", meta: { unit: "percent" } },
          requests: { type: "long", time_series_metric: "counter", meta: { unit: "requests" } },
          historical: { type: "double", time_series_metric: "gauge", meta: { unit: "seconds" } },
          unused: { type: "double", time_series_metric: "gauge" },
        } },
      },
    });
    assert.equal(template.status, 200, JSON.stringify(template.body));
    const stream = await request(baseUrl, "/_data_stream/metrics-info-hosts", "PUT");
    assert.equal(stream.status, 200, JSON.stringify(stream.body));

    const now = Date.now();
    const records = [
      ["old", now - 3 * 86_400_000, "node-old", "eu", 1, 10, 2],
      ["recent", now - 90 * 60_000, "node-a", "eu", 10, 100, null],
      ["latest", now - 5 * 60_000, "node-b", "us", 20, 200, null],
    ];
    for (const [id, timestamp, host, region, cpu, requests, historical] of records) {
      const document = {
        "@timestamp": new Date(timestamp).toISOString(),
        host,
        region,
        cpu,
        requests,
        ...(historical === null ? {} : { historical }),
      };
      const indexed = await request(baseUrl, "/metrics-info-hosts/_doc?refresh=true&op_type=create", "POST", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const metrics = await request(baseUrl, "/_query", "POST", { query: "TS metrics-info-hosts | METRICS_INFO" });
    assert.equal(metrics.status, 200, JSON.stringify(metrics.body));
    assert.deepEqual(metrics.body.columns, [
      { name: "metric_name", type: "keyword" },
      { name: "data_stream", type: "keyword" },
      { name: "unit", type: "keyword" },
      { name: "metric_type", type: "keyword" },
      { name: "field_type", type: "keyword" },
      { name: "dimension_fields", type: "keyword" },
    ]);
    assert.deepEqual(metrics.body.values, [
      ["cpu", "metrics-info-hosts", "percent", "gauge", "double", ["host", "region"]],
      ["requests", "metrics-info-hosts", "requests", "counter", "long", ["host", "region"]],
    ]);

    const series = await request(baseUrl, "/_query", "POST", { query: "TS metrics-info-hosts | TS_INFO | SORT metric_name, dimensions" });
    assert.equal(series.status, 200, JSON.stringify(series.body));
    assert.deepEqual(series.body.values, [
      ["cpu", "metrics-info-hosts", "percent", "gauge", "double", ["host", "region"], '{"host":"node-a","region":"eu"}'],
      ["cpu", "metrics-info-hosts", "percent", "gauge", "double", ["host", "region"], '{"host":"node-b","region":"us"}'],
      ["requests", "metrics-info-hosts", "requests", "counter", "long", ["host", "region"], '{"host":"node-a","region":"eu"}'],
      ["requests", "metrics-info-hosts", "requests", "counter", "long", ["host", "region"], '{"host":"node-b","region":"us"}'],
    ]);

    const secondStream = await request(baseUrl, "/_data_stream/metrics-info-other", "PUT");
    assert.equal(secondStream.status, 200, JSON.stringify(secondStream.body));
    const secondRecord = await request(baseUrl, "/metrics-info-other/_doc?refresh=true&op_type=create", "POST", {
      "@timestamp": new Date(now - 2 * 60_000).toISOString(),
      host: "node-c",
      region: "ap",
      cpu: 30,
      requests: 300,
    });
    assert.equal(secondRecord.status, 201, JSON.stringify(secondRecord.body));
    const sharedMetrics = await request(baseUrl, "/_query", "POST", { query: "TS metrics-info-* | METRICS_INFO" });
    assert.equal(sharedMetrics.status, 200, JSON.stringify(sharedMetrics.body));
    assert.deepEqual(sharedMetrics.body.values, [
      ["cpu", ["metrics-info-hosts", "metrics-info-other"], "percent", "gauge", "double", ["host", "region"]],
      ["requests", ["metrics-info-hosts", "metrics-info-other"], "requests", "counter", "long", ["host", "region"]],
    ]);

    const filtered = await request(baseUrl, "/_query", "POST", {
      query: 'TS metrics-info-hosts | WHERE host == "node-a" | TS_INFO | KEEP metric_name, dimensions',
    });
    assert.equal(filtered.status, 200, JSON.stringify(filtered.body));
    assert.deepEqual(filtered.body.values, [
      ["cpu", '{"host":"node-a","region":"eu"}'],
      ["requests", '{"host":"node-a","region":"eu"}'],
    ]);

    const afterProjection = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-info-hosts | KEEP @timestamp | METRICS_INFO",
    });
    assert.equal(afterProjection.status, 200, JSON.stringify(afterProjection.body));
    assert.deepEqual(afterProjection.body.values, [
      ["cpu", "metrics-info-hosts", "percent", "gauge", "double", ["host", "region"]],
      ["requests", "metrics-info-hosts", "requests", "counter", "long", ["host", "region"]],
    ]);

    const aggregate = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-info-hosts | METRICS_INFO | STATS metric_count = COUNT(*)",
    });
    assert.equal(aggregate.status, 200, JSON.stringify(aggregate.body));
    assert.deepEqual(aggregate.body.values, [[2]]);

    const wrongSource = await request(baseUrl, "/_query", "POST", { query: "FROM metrics-info-hosts | METRICS_INFO" });
    assert.equal(wrongSource.status, 400);
    const lateInfo = await request(baseUrl, "/_query", "POST", { query: "TS metrics-info-hosts | SORT @timestamp | METRICS_INFO" });
    assert.equal(lateInfo.status, 400);
    const invalidSetting = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": "0d" },
    });
    assert.equal(invalidSetting.status, 400);

    const broadRange = 'TS metrics-info-hosts | WHERE @timestamp >= "' + new Date(now - 4 * 86_400_000).toISOString()
      + '" AND @timestamp <= "' + new Date(now).toISOString() + '" | METRICS_INFO';
    const capped = await request(baseUrl, "/_query", "POST", { query: broadRange });
    assert.equal(capped.status, 200, JSON.stringify(capped.body));
    assert.deepEqual(capped.body.values.map((row) => row[0]), ["cpu", "requests"]);
    assert.equal(capped.warning, '299 Elasticsearch-9.6.0 "METRICS_INFO and TS_INFO are limited to the most recent [1d]"');

    const cappedQueryFilter = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-info-hosts | METRICS_INFO",
      filter: { range: { "@timestamp": {
        gte: new Date(now - 4 * 86_400_000).toISOString(),
        lte: new Date(now).toISOString(),
      } } },
    });
    assert.equal(cappedQueryFilter.status, 200, JSON.stringify(cappedQueryFilter.body));
    assert.deepEqual(cappedQueryFilter.body.values.map((row) => row[0]), ["cpu", "requests"]);
    assert.equal(cappedQueryFilter.warning, '299 Elasticsearch-9.6.0 "METRICS_INFO and TS_INFO are limited to the most recent [1d]"');

    const expandedLookback = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": "4d" },
    });
    assert.equal(expandedLookback.status, 200, JSON.stringify(expandedLookback.body));
    const uncapped = await request(baseUrl, "/_query", "POST", { query: broadRange });
    assert.equal(uncapped.status, 200, JSON.stringify(uncapped.body));
    assert.deepEqual(uncapped.body.values.map((row) => row[0]), ["cpu", "historical", "requests"]);
    assert.equal(uncapped.warning, null);

    const unlimited = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": "-1" },
    });
    assert.equal(unlimited.status, 200, JSON.stringify(unlimited.body));
    const unlimitedResult = await request(baseUrl, "/_query", "POST", { query: broadRange });
    assert.equal(unlimitedResult.status, 200, JSON.stringify(unlimitedResult.body));
    assert.deepEqual(unlimitedResult.body.values.map((row) => row[0]), ["cpu", "historical", "requests"]);
    assert.equal(unlimitedResult.warning, null);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
