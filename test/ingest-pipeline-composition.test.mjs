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

async function startServer(t) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ingest-pipeline-"));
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
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}`;
}

async function putPipeline(baseUrl, name, pipeline) {
  const result = await request(baseUrl, `/_ingest/pipeline/${name}`, "PUT", pipeline);
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.equal(result.body.acknowledged, true);
}

test("foreach transforms list values, nested objects, and map keys through ingest metadata", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "region-transform", {
    processors: [{ uppercase: { field: "region" } }],
  });
  await putPipeline(baseUrl, "composed", {
    processors: [
      { foreach: { field: "tags", processor: { uppercase: { field: "_ingest._value" } } } },
      { foreach: { field: "items", processor: { remove: { field: "_ingest._value.secret" } } } },
      { foreach: { field: "labels", processor: { set: { field: "_ingest._key", value: "{{_ingest._key}}_seen" } } } },
      { pipeline: { name: "{{nested_pipeline}}" } },
    ],
  });

  const source = {
    nested_pipeline: "region-transform",
    region: "de",
    tags: ["alpha", "Beta"],
    items: [{ id: "1", secret: "private" }, { id: "2", secret: "hidden" }],
    labels: { primary: "one", secondary: "two" },
  };
  const simulated = await request(baseUrl, "/_ingest/pipeline/composed/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _id: "1", _source: source }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.deepEqual(simulated.body.docs[0].doc._source, {
    ...source,
    region: "DE",
    tags: ["ALPHA", "BETA"],
    items: [{ id: "1" }, { id: "2" }],
    labels: { primary_seen: "one", secondary_seen: "two" },
  });
  assert.equal(Object.hasOwn(simulated.body.docs[0].doc._source, "_ingest"), false);

  const created = await request(baseUrl, "/pipeline-index", "PUT", {
    settings: { "index.default_pipeline": "composed" },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const indexed = await request(baseUrl, "/pipeline-index/_doc/1?refresh=true", "PUT", source);
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  const loaded = await request(baseUrl, "/pipeline-index/_doc/1", "GET");
  assert.equal(loaded.status, 200, JSON.stringify(loaded.body));
  assert.deepEqual(loaded.body._source, simulated.body.docs[0].doc._source);
});

test("foreach validates list and map inputs and honors ignore_missing", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "optional-foreach", {
    processors: [{ foreach: { field: "maybe", ignore_missing: true, processor: { uppercase: { field: "_ingest._value" } } } }],
  });
  const missing = await request(baseUrl, "/_ingest/pipeline/optional-foreach/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { stable: true } }],
  });
  assert.equal(missing.status, 200, JSON.stringify(missing.body));
  assert.deepEqual(missing.body.docs[0].doc._source, { stable: true });

  await putPipeline(baseUrl, "required-foreach", {
    processors: [{ foreach: { field: "maybe", processor: { uppercase: { field: "_ingest._value" } } } }],
  });
  const invalid = await request(baseUrl, "/_ingest/pipeline/required-foreach/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { maybe: "scalar" } }],
  });
  assert.equal(invalid.status, 200, JSON.stringify(invalid.body));
  assert.equal(invalid.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(invalid.body.docs[0].doc.error.reason, /cannot be cast to a list or map/u);
});

test("pipeline processor supports missing references and bounds recursive execution", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "optional-nested", {
    processors: [{ pipeline: { name: "{{target}}", ignore_missing_pipeline: true } }],
  });
  const skipped = await request(baseUrl, "/_ingest/pipeline/optional-nested/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { target: "missing", stable: true } }],
  });
  assert.deepEqual(skipped.body.docs[0].doc._source, { target: "missing", stable: true });

  await putPipeline(baseUrl, "recursive", {
    processors: [{ pipeline: { name: "recursive" } }],
  });
  const recursive = await request(baseUrl, "/_ingest/pipeline/recursive/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { stable: true } }],
  });
  assert.equal(recursive.status, 200, JSON.stringify(recursive.body));
  assert.equal(recursive.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(recursive.body.docs[0].doc.error.reason, /maximum nesting depth/u);
});

test("dissect supports delimited fields, skipped keys, ordered appends, and dynamic references", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "dissect-events", {
    processors: [
      { dissect: { field: "message", pattern: "%{date} %{level} %{body}" } },
      { dissect: { field: "reference", pattern: "%{*dynamic}=%{&dynamic}" } },
      { dissect: { field: "parts", pattern: "%{joined} %{+joined/2} %{?ignored} %{+joined/1}", append_separator: "-" } },
    ],
  });
  const result = await request(baseUrl, "/_ingest/pipeline/dissect-events/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: {
      message: "2026-12-16 WARN service started",
      reference: "status=ready",
      parts: "first second ignored third",
    } }],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.docs[0].doc._source, {
    message: "2026-12-16 WARN service started",
    reference: "status=ready",
    parts: "first second ignored third",
    date: "2026-12-16",
    level: "WARN",
    body: "service started",
    status: "ready",
    joined: "first-third-second",
  });
});

test("CSV parses escaped quotes, custom separators, trimming, and empty values", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "csv-events", {
    processors: [{ csv: {
      field: "message",
      target_fields: ["name", "comment", "count", "empty"],
      separator: ";",
      trim: true,
      empty_value: 0,
    } }],
  });
  const result = await request(baseUrl, "/_ingest/pipeline/csv-events/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: {
      message: '  Ada  ;"notes; with ""quotes"""; 42;;tail',
    } }],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.docs[0].doc._source, {
    message: '  Ada  ;"notes; with ""quotes"""; 42;;tail',
    name: "Ada",
    comment: 'notes; with "quotes"',
    count: "42",
    empty: 0,
  });

  await putPipeline(baseUrl, "invalid-csv-events", {
    processors: [{ csv: { field: "message", target_fields: ["first"], trim: true } }],
  });
  const invalid = await request(baseUrl, "/_ingest/pipeline/invalid-csv-events/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { message: '"unfinished' } }],
  });
  assert.equal(invalid.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(invalid.body.docs[0].doc.error.reason, /Unmatched quote/u);
});

test("date_index_name routes simulation and writes to the formatted date index", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "route-daily-events", {
    processors: [{ date_index_name: {
      field: "@timestamp",
      date_formats: ["ISO8601"],
      date_rounding: "{{rounding}}",
      index_name_format: "{{date_format}}",
      index_name_prefix: "daily-{{tenant}}-",
    } }],
  });
  const source = { "@timestamp": "2026-12-16T12:34:56Z", rounding: "d", date_format: "yyyy.MM.dd", tenant: "north", message: "started" };
  const simulated = await request(baseUrl, "/_ingest/pipeline/route-daily-events/_simulate", "POST", {
    docs: [{ _index: "incoming-events", _id: "1", _source: source }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.equal(simulated.body.docs[0].doc._index, "<daily-north-{2026.12.16||/d{yyyy.MM.dd|UTC}}>");

  const indexSimulation = await request(baseUrl, "/_ingest/incoming-events/_simulate?pipeline=route-daily-events", "POST", {
    docs: [{ _id: "2", _source: source }],
  });
  assert.equal(indexSimulation.status, 200, JSON.stringify(indexSimulation.body));
  assert.equal(indexSimulation.body.docs[0]._index, "<daily-north-{2026.12.16||/d{yyyy.MM.dd|UTC}}>");

  const indexed = await request(baseUrl, "/incoming-events/_doc/1?pipeline=route-daily-events", "PUT", source);
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  assert.equal(indexed.body._index, "daily-north-2026.12.16");
  const loaded = await request(baseUrl, "/daily-north-2026.12.16/_doc/1", "GET");
  assert.equal(loaded.status, 200, JSON.stringify(loaded.body));
  assert.equal(loaded.body._source.message, "started");

  await putPipeline(baseUrl, "route-default-date", {
    processors: [{ date_index_name: { field: "@timestamp", date_rounding: "y", index_name_format: "yyyyMMdd", index_name_prefix: "events-" } }],
  });
  const defaultFormat = await request(baseUrl, "/_ingest/pipeline/route-default-date/_simulate", "POST", {
    docs: [{ _index: "incoming-events", _source: { "@timestamp": "2016-04-25T12:24:20.101Z" } }],
  });
  assert.equal(defaultFormat.body.docs[0].doc._index, "<events-{20160425||/y{yyyyMMdd|UTC}}>");
});

test("reroute destination redirects writes and stops the remaining processors", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "tenant-enrichment", {
    processors: [{ set: { field: "destination_default_ran", value: true } }],
  });
  const template = await request(baseUrl, "/_index_template/tenant-template", "PUT", {
    index_patterns: ["tenant-*"],
    template: { settings: { "index.default_pipeline": "tenant-enrichment" } },
  });
  assert.equal(template.status, 200, JSON.stringify(template.body));
  await putPipeline(baseUrl, "route-tenant-events", {
    processors: [
      { reroute: { destination: "tenant-north" } },
      { set: { field: "after_reroute", value: true } },
    ],
  });
  const source = { tenant: "north", message: "arrived" };
  const simulated = await request(baseUrl, "/_ingest/pipeline/route-tenant-events/_simulate", "POST", {
    docs: [{ _index: "incoming-events", _id: "1", _source: source }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.equal(simulated.body.docs[0].doc._index, "tenant-north");
  assert.equal(Object.hasOwn(simulated.body.docs[0].doc._source, "after_reroute"), false);

  const indexSimulation = await request(baseUrl, "/_ingest/incoming-events/_simulate?pipeline=route-tenant-events", "POST", {
    docs: [{ _id: "2", _source: source }],
  });
  assert.equal(indexSimulation.status, 200, JSON.stringify(indexSimulation.body));
  assert.equal(indexSimulation.body.docs[0]._index, "tenant-north");
  assert.equal(indexSimulation.body.docs[0]._source.destination_default_ran, true);
  assert.equal(Object.hasOwn(indexSimulation.body.docs[0]._source, "after_reroute"), false);

  const indexed = await request(baseUrl, "/incoming-events/_doc/1?pipeline=route-tenant-events", "PUT", source);
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  assert.equal(indexed.body._index, "tenant-north");
  const loaded = await request(baseUrl, "/tenant-north/_doc/1", "GET");
  assert.equal(loaded.status, 200, JSON.stringify(loaded.body));
  assert.equal(Object.hasOwn(loaded.body._source, "after_reroute"), false);
  assert.equal(loaded.body._source.destination_default_ran, true);
});

test("reroute data stream components update metadata and create a template-backed stream", async (t) => {
  const baseUrl = await startServer(t);
  const template = await request(baseUrl, "/_index_template/logs-template", "PUT", {
    index_patterns: ["logs-*"],
    data_stream: {},
    template: { mappings: { properties: { "@timestamp": { type: "date" } } } },
  });
  assert.equal(template.status, 200, JSON.stringify(template.body));
  await putPipeline(baseUrl, "route-service-logs", {
    processors: [{ reroute: { type: "logs", dataset: "{{service.name}}", namespace: "prod-west" } }],
  });

  const indexed = await request(baseUrl, "/logs-source-prod-west/_create/1?pipeline=route-service-logs", "PUT", {
    "@timestamp": "2026-12-16T12:00:00Z",
    service: { name: "gateway-blue" },
    data_stream: { type: "logs", dataset: "source", namespace: "prod-west" },
    event: { dataset: "source" },
  });
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  assert.match(indexed.body._index, /^\.ds-logs-gateway_blue-prod-west-/u);
  const loaded = await request(baseUrl, "/logs-gateway_blue-prod-west/_doc/1", "GET");
  assert.equal(loaded.status, 200, JSON.stringify(loaded.body));
  assert.deepEqual(loaded.body._source.data_stream, { type: "logs", dataset: "gateway_blue", namespace: "prod-west" });
  assert.deepEqual(loaded.body._source.event, { dataset: "gateway_blue" });
});
