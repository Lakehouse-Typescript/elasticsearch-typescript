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

test("drop honors processor conditions, on_failure handlers, simulation output, and update upserts", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "conditional-drop", {
    processors: [{ drop: { if: "ctx.status == 'discard'" } }],
  });
  const droppedSimulation = await request(baseUrl, "/_ingest/pipeline/conditional-drop/_simulate", "POST", {
    docs: [{ _index: "drop-events", _id: "drop-simulated", _source: { status: "discard" } }],
  });
  assert.equal(droppedSimulation.status, 200, JSON.stringify(droppedSimulation.body));
  assert.deepEqual(droppedSimulation.body.docs, [{ doc: null }]);
  const keptSimulation = await request(baseUrl, "/_ingest/pipeline/conditional-drop/_simulate", "POST", {
    docs: [{ _index: "drop-events", _id: "keep-simulated", _source: { status: "keep" } }],
  });
  assert.deepEqual(keptSimulation.body.docs[0].doc._source, { status: "keep" });

  const dropped = await request(baseUrl, "/drop-events/_doc/conditional?pipeline=conditional-drop", "PUT", { status: "discard" });
  assert.equal(dropped.status, 200, JSON.stringify(dropped.body));
  assert.equal(dropped.body.result, "noop");
  assert.equal(dropped.body._version, -3);
  const missing = await request(baseUrl, "/drop-events/_doc/conditional", "GET");
  assert.equal(missing.status, 404, JSON.stringify(missing.body));
  assert.equal(missing.body.found, false);
  const kept = await request(baseUrl, "/drop-events/_doc/kept?pipeline=conditional-drop", "PUT", { status: "keep" });
  assert.equal(kept.status, 201, JSON.stringify(kept.body));

  await putPipeline(baseUrl, "failure-drop", {
    processors: [{ fail: { message: "discarded by policy", on_failure: [{ drop: {} }] } }],
  });
  const failureDrop = await request(baseUrl, "/drop-events/_doc/failure?pipeline=failure-drop", "PUT", { status: "error" });
  assert.equal(failureDrop.status, 200, JSON.stringify(failureDrop.body));
  assert.equal(failureDrop.body.result, "noop");
  const failureMissing = await request(baseUrl, "/drop-events/_doc/failure", "GET");
  assert.equal(failureMissing.status, 404);

  await putPipeline(baseUrl, "drop-upsert", { processors: [{ drop: {} }] });
  const bulkResponse = await fetch(`${baseUrl}/_bulk?pipeline=drop-upsert&refresh=true`, {
    method: "POST",
    headers: { "content-type": "application/x-ndjson" },
    body: `${JSON.stringify({ update: { _index: "drop-events", _id: "bulk-upsert" } })}\n${JSON.stringify({ upsert: { status: "discard" } })}\n`,
  });
  const bulk = await bulkResponse.json();
  assert.equal(bulkResponse.status, 200, JSON.stringify(bulk));
  assert.equal(bulk.errors, false, JSON.stringify(bulk));
  assert.equal(bulk.items[0].update.result, "noop");
  assert.equal(bulk.items[0].update._version, -3);
  assert.equal(bulk.items[0].update.status, 200);
  const bulkMissing = await request(baseUrl, "/drop-events/_doc/bulk-upsert", "GET");
  assert.equal(bulkMissing.status, 404);

  const defaultIndex = await request(baseUrl, "/drop-default", "PUT", {
    settings: { "index.default_pipeline": "drop-upsert" },
  });
  assert.equal(defaultIndex.status, 200, JSON.stringify(defaultIndex.body));
  const update = await request(baseUrl, "/drop-default/_update/default-upsert", "POST", {
    script: { source: "ctx._source.status = 'discard'" },
    upsert: { status: "discard" },
  });
  assert.equal(update.status, 200, JSON.stringify(update.body));
  assert.equal(update.body.result, "noop");
  const defaultMissing = await request(baseUrl, "/drop-default/_doc/default-upsert", "GET");
  assert.equal(defaultMissing.status, 404);

  const scriptedUpsert = await request(baseUrl, "/scripted-upsert/_update/created", "POST", {
    scripted_upsert: true,
    script: {
      source: "if (ctx.op == 'create') { ctx._source.count = params.count; } else { ctx._source.count += params.count; }",
      params: { count: 4 },
    },
    upsert: {},
  });
  assert.equal(scriptedUpsert.status, 200, JSON.stringify(scriptedUpsert.body));
  assert.equal(scriptedUpsert.body.result, "created");
  const scriptedDocument = await request(baseUrl, "/scripted-upsert/_doc/created", "GET");
  assert.equal(scriptedDocument.body._source.count, 4);

  const scriptedBulkResponse = await fetch(`${baseUrl}/_bulk?refresh=true`, {
    method: "POST",
    headers: { "content-type": "application/x-ndjson" },
    body: `${JSON.stringify({ update: { _index: "scripted-bulk-upsert", _id: "created" } })}\n${JSON.stringify({
      scripted_upsert: true,
      script: { source: "ctx._source.count = params.count;", params: { count: 3 } },
      upsert: {},
    })}\n`,
  });
  const scriptedBulk = await scriptedBulkResponse.json();
  assert.equal(scriptedBulkResponse.status, 200, JSON.stringify(scriptedBulk));
  assert.equal(scriptedBulk.errors, false, JSON.stringify(scriptedBulk));
  assert.equal(scriptedBulk.items[0].update.result, "created");
  assert.equal(scriptedBulk.items[0].update.status, 201);
  const scriptedBulkDocument = await request(baseUrl, "/scripted-bulk-upsert/_doc/created", "GET");
  assert.equal(scriptedBulkDocument.body._source.count, 3);

  const updateIndex = await request(baseUrl, "/drop-update-by-query", "PUT", {
    settings: { "index.default_pipeline": "drop-upsert" },
  });
  assert.equal(updateIndex.status, 200, JSON.stringify(updateIndex.body));
  const existing = await request(baseUrl, "/drop-update-by-query/_doc/existing?pipeline=_none", "PUT", { status: "keep" });
  assert.equal(existing.status, 201, JSON.stringify(existing.body));
  const updateByQuery = await request(baseUrl, "/drop-update-by-query/_update_by_query?refresh=true", "POST", {
    query: { match_all: {} },
    doc: { status: "discard" },
  });
  assert.equal(updateByQuery.status, 200, JSON.stringify(updateByQuery.body));
  assert.equal(updateByQuery.body.total, 1);
  assert.equal(updateByQuery.body.updated, 0);
  assert.equal(updateByQuery.body.noops, 1);
  const existingAfterNoop = await request(baseUrl, "/drop-update-by-query/_doc/existing", "GET");
  assert.equal(existingAfterNoop.body._source.status, "keep");

  const reindexSource = await request(baseUrl, "/drop-reindex-source/_doc/source", "PUT", { status: "discard" });
  assert.equal(reindexSource.status, 201, JSON.stringify(reindexSource.body));
  const reindexed = await request(baseUrl, "/_reindex", "POST", {
    source: { index: "drop-reindex-source" },
    dest: { index: "drop-reindex-destination", pipeline: "drop-upsert" },
  });
  assert.equal(reindexed.status, 200, JSON.stringify(reindexed.body));
  assert.equal(reindexed.body.total, 1);
  assert.equal(reindexed.body.created, 0);
  assert.equal(reindexed.body.updated, 0);
  assert.equal(reindexed.body.noops, 1);
  const reindexMissing = await request(baseUrl, "/drop-reindex-destination/_doc/source", "GET");
  assert.equal(reindexMissing.status, 404);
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

test("string processors preserve strict string types, target fields, and ignore_missing", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "normalize-strings", {
    processors: [
      { trim: { field: "message", target_field: "normalized.message" } },
      { lowercase: { field: "tags" } },
      { uppercase: { field: "title" } },
      { trim: { field: "optional", ignore_missing: true } },
    ],
  });
  const simulated = await request(baseUrl, "/_ingest/pipeline/normalize-strings/_simulate", "POST", {
    docs: [{ _index: "string-events", _source: { message: "  ready  ", tags: ["North", "SOUTH"], title: "Mixed Case" } }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.deepEqual(simulated.body.docs[0].doc._source, {
    message: "  ready  ",
    normalized: { message: "ready" },
    tags: ["north", "south"],
    title: "MIXED CASE",
  });

  await putPipeline(baseUrl, "strict-string-scalar", { processors: [{ trim: { field: "count" } }] });
  const scalar = await request(baseUrl, "/_ingest/pipeline/strict-string-scalar/_simulate", "POST", {
    docs: [{ _index: "string-events", _source: { count: 42 } }],
  });
  assert.equal(scalar.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(scalar.body.docs[0].doc.error.reason, /java.lang.Integer.*java.lang.String/u);

  await putPipeline(baseUrl, "strict-string-list", { processors: [{ lowercase: { field: "tags" } }] });
  const list = await request(baseUrl, "/_ingest/pipeline/strict-string-list/_simulate", "POST", {
    docs: [{ _index: "string-events", _source: { tags: ["north", 42] } }],
  });
  assert.equal(list.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(list.body.docs[0].doc.error.reason, /in list field \[tags\].*java.lang.String/u);

  await putPipeline(baseUrl, "required-string", { processors: [{ uppercase: { field: "missing" } }] });
  const missing = await request(baseUrl, "/_ingest/pipeline/required-string/_simulate", "POST", {
    docs: [{ _index: "string-events", _source: {} }],
  });
  assert.match(missing.body.docs[0].doc.error.reason, /is null, cannot process it/u);

  for (const [name, config, reason] of [
    ["string-ignore-missing-type", { field: "value", ignore_missing: "true" }, "ignore_missing"],
    ["string-target-field-type", { field: "value", target_field: 1 }, "target_field"],
  ]) {
    const invalid = await request(baseUrl, `/_ingest/pipeline/${name}`, "PUT", {
      processors: [{ trim: config }],
    });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    assert.equal(invalid.body.error.type, "parse_exception");
    assert.match(invalid.body.error.reason, new RegExp(reason));
  }
});

test("html_strip removes markup, decodes entities, and handles list and missing values", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "html-strip", {
    processors: [{ html_strip: { field: "html", target_field: "plain" } }],
  });
  await putPipeline(baseUrl, "html-strip-list", {
    processors: [{ html_strip: { field: "html", target_field: "plain", ignore_missing: true } }],
  });
  const result = await request(baseUrl, "/_ingest/pipeline/html-strip/_simulate", "POST", {
    docs: [
      { _index: "html-events", _source: { html: "<p><b>Tom &amp; Jerry</b></p>" } },
      { _index: "html-events", _source: { html: "<p><b>test</b>value<p><b>test</b>" } },
      { _index: "html-events", _source: { html: "<p>&euro; &Alpha; &#x1F600;</p>" } },
      { _index: "html-events", _source: { html: "<a>one</a><span>two</span><custom>three</custom>" } },
      { _index: "html-events", _source: { html: "<script>alert(1)</script>visible<style>.x{color:red}</style>end" } },
      { _index: "html-events", _source: { html: "&amp;" } },
    ],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.equal(result.body.docs[0].doc._source.plain, "\nTom & Jerry\n");
  assert.equal(result.body.docs[1].doc._source.plain, "\ntestvalue\ntest");
  assert.equal(result.body.docs[2].doc._source.plain, "\n€ Α 😀\n");
  assert.equal(result.body.docs[3].doc._source.plain, "onetwo\nthree\n");
  assert.equal(result.body.docs[4].doc._source.plain, "\nvisible\nend");
  assert.equal(result.body.docs[5].doc._source.plain, "&amp;");

  const list = await request(baseUrl, "/_ingest/pipeline/html-strip-list/_simulate", "POST", {
    docs: [{ _index: "html-events", _source: { html: ["<i>one</i>", "<p>two</p>"] } }],
  });
  assert.deepEqual(list.body.docs[0].doc._source.plain, ["one", "\ntwo\n"]);
  const missing = await request(baseUrl, "/_ingest/pipeline/html-strip-list/_simulate", "POST", {
    docs: [{ _index: "html-events", _source: { other: true } }],
  });
  assert.deepEqual(missing.body.docs[0].doc._source, { other: true });

  const invalid = await request(baseUrl, "/_ingest/pipeline/html-strip-invalid", "PUT", {
    processors: [{ html_strip: { field: "html", target_field: 1 } }],
  });
  assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
  assert.equal(invalid.body.error.type, "parse_exception");
  assert.match(invalid.body.error.reason, /target_field/u);
});

test("set_security_user writes the authenticated user and API key context into documents", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-security-user-pipeline-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-password",
    httpTls: false,
  });
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const basic = (username, password) => `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
  const elastic = basic("elastic", "test-password");
  const requestAs = async (path, method, body, authorization = elastic) => {
    const response = await fetch(`${baseUrl}${path}`, {
      method,
      headers: { authorization, "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: await response.json() };
  };
  assert.equal((await requestAs("/_security/user/ingest-writer", "PUT", {
    password: "writer-password",
    roles: ["superuser"],
    full_name: "Ingest Writer",
    email: "writer@example.test",
    metadata: { team: "search" },
  })).status, 200);
  assert.equal((await requestAs("/_ingest/pipeline/security-user", "PUT", {
    processors: [{ set_security_user: { field: "caller" } }],
  })).status, 200);
  assert.equal((await requestAs("/_ingest/pipeline/security-user-selected", "PUT", {
    processors: [{ set_security_user: { field: "caller", properties: ["username", "realm"] } }],
  })).status, 200);

  const writer = basic("ingest-writer", "writer-password");
  const simulated = await requestAs("/_ingest/pipeline/security-user/_simulate", "POST", {
    docs: [{ _index: "security-events", _source: { caller: { keep: "value", username: "old", realm: { id: 7 } } } }],
  }, writer);
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.deepEqual(simulated.body.docs[0].doc._source.caller, {
    keep: "value",
    username: "ingest-writer",
    full_name: "Ingest Writer",
    email: "writer@example.test",
    roles: ["superuser"],
    metadata: { team: "search" },
    realm: { id: 7, name: "native", type: "native" },
    authentication_type: "REALM",
  });

  const selected = await requestAs("/_ingest/pipeline/security-user-selected/_simulate", "POST", {
    docs: [{ _index: "security-events", _source: { caller: { keep: "value", username: "old", email: "old@example.test" } } }],
  }, writer);
  assert.deepEqual(selected.body.docs[0].doc._source.caller, {
    keep: "value", username: "ingest-writer", email: "old@example.test", realm: { name: "native", type: "native" },
  });

  const index = await requestAs("/security-events", "PUT", {
    settings: { "index.default_pipeline": "security-user" },
  }, writer);
  assert.equal(index.status, 200, JSON.stringify(index.body));
  const indexed = await requestAs("/security-events/_doc/1?refresh=true", "PUT", { message: "authenticated write" }, writer);
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  const loaded = await requestAs("/security-events/_doc/1", "GET", undefined, writer);
  assert.deepEqual(loaded.body._source.caller, {
    username: "ingest-writer",
    full_name: "Ingest Writer",
    email: "writer@example.test",
    roles: ["superuser"],
    metadata: { team: "search" },
    realm: { name: "native", type: "native" },
    authentication_type: "REALM",
  });

  const createdKey = await requestAs("/_security/api_key", "POST", {
    name: "ingest-key", metadata: { purpose: "pipeline" },
  }, writer);
  assert.equal(createdKey.status, 200, JSON.stringify(createdKey.body));
  const apiKeyAuth = `ApiKey ${createdKey.body.encoded}`;
  const apiKeyDocument = await requestAs("/_ingest/pipeline/security-user/_simulate", "POST", {
    docs: [{ _index: "security-events", _source: {} }],
  }, apiKeyAuth);
  assert.equal(apiKeyDocument.status, 200, JSON.stringify(apiKeyDocument.body));
  assert.deepEqual(apiKeyDocument.body.docs[0].doc._source.caller, {
    username: "ingest-writer",
    api_key: { name: "ingest-key", id: createdKey.body.id, metadata: { purpose: "pipeline" } },
    realm: { name: "native", type: "native" },
    authentication_type: "API_KEY",
  });
});

test("set_security_user reports when security is disabled", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "security-user-disabled", {
    processors: [{ set_security_user: { field: "caller" } }],
  });
  const simulated = await request(baseUrl, "/_ingest/pipeline/security-user-disabled/_simulate", "POST", {
    docs: [{ _index: "security-events", _source: {} }],
  });
  assert.match(simulated.body.docs[0].doc.error.reason,
    /Security \(authentication\) is not enabled on this cluster/u);
});

test("sort and urldecode processors follow Elasticsearch field and value behavior", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "sort-and-decode", {
    processors: [
      { urldecode: { field: "url", target_field: "decoded.url" } },
      { bytes: { field: "fractional_size", target_field: "size_bytes" } },
      { bytes: { field: "sizes", target_field: "sizes_bytes" } },
      { sort: { field: "names" } },
      { sort: { field: "scores", order: "desc", target_field: "scores_sorted" } },
    ],
  });
  const simulated = await request(baseUrl, "/_ingest/pipeline/sort-and-decode/_simulate", "POST", {
    docs: [{ _index: "sort-events", _source: {
      url: "https%3A%2F%2Felastic.co%2F%3Fq%3Dhello+world",
      fractional_size: "1.1kb",
      sizes: ["1kb", "2mb"],
      names: ["zeta", "alpha", "beta"],
      scores: [3, 10, 2],
    } }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.deepEqual(simulated.body.docs[0].doc._source, {
    url: "https%3A%2F%2Felastic.co%2F%3Fq%3Dhello+world",
    decoded: { url: "https://elastic.co/?q=hello world" },
    fractional_size: "1.1kb",
    size_bytes: 1127,
    sizes: ["1kb", "2mb"],
    sizes_bytes: [1024, 2_097_152],
    names: ["alpha", "beta", "zeta"],
    scores: [3, 10, 2],
    scores_sorted: [10, 3, 2],
  });

  await putPipeline(baseUrl, "sort-non-list", { processors: [{ sort: { field: "names" } }] });
  const nonList = await request(baseUrl, "/_ingest/pipeline/sort-non-list/_simulate", "POST", {
    docs: [{ _index: "sort-events", _source: { names: "alpha" } }],
  });
  assert.match(nonList.body.docs[0].doc.error.reason, /java.lang.String.*java.util.List/u);

  const invalidOrder = await request(baseUrl, "/_ingest/pipeline/sort-invalid-order", "PUT", {
    processors: [{ sort: { field: "names", order: "sideways" } }],
  });
  assert.equal(invalidOrder.status, 400, JSON.stringify(invalidOrder.body));
  assert.match(invalidOrder.body.error.reason, /Valid values are: \[asc, desc\]/u);

  await putPipeline(baseUrl, "invalid-byte-size", { processors: [{ bytes: { field: "size" } }] });
  const invalidByteSize = await request(baseUrl, "/_ingest/pipeline/invalid-byte-size/_simulate", "POST", {
    docs: [{ _index: "sort-events", _source: { size: "1" } }],
  });
  assert.equal(invalidByteSize.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(invalidByteSize.body.docs[0].doc.error.reason, /could not be parsed as a size in bytes/u);
});

test("kv processor extracts, filters, trims, prefixes, and appends key-value fields", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "extract-key-values", {
    processors: [
      { kv: { field: "message", field_split: "\\s+", value_split: "=" } },
      { kv: {
        field: "{{field_name}}",
        target_field: "{{target}}",
        field_split: "\\s+",
        value_split: "=",
        include_keys: ["keep", "drop"],
        exclude_keys: ["drop"],
        prefix: "prefix_",
        trim_key: " ",
        trim_value: " ",
        strip_brackets: true,
      } },
      { kv: { field: "{{missing_field}}", field_split: " ", value_split: "=", ignore_missing: true } },
    ],
  });
  const simulated = await request(baseUrl, "/_ingest/pipeline/extract-key-values/_simulate", "POST", {
    docs: [{ _index: "key-value-events", _source: {
      message: "hello=world count=3",
      field_name: "pairs",
      target: "data",
      pairs: "keep=\"hello\" keep=again drop=ignored",
    } }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.deepEqual(simulated.body.docs[0].doc._source, {
    message: "hello=world count=3",
    hello: "world",
    count: "3",
    field_name: "pairs",
    target: "data",
    pairs: "keep=\"hello\" keep=again drop=ignored",
    data: { prefix_keep: ["hello", "again"] },
  });

  const invalid = await request(baseUrl, "/_ingest/pipeline/invalid-key-value", "PUT", {
    processors: [{ kv: { field: "message", field_split: " ", value_split: "=", include_keys: [1] } }],
  });
  assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
  assert.equal(invalid.body.error.type, "parse_exception");
});

test("uri_parts parses URI components with Elasticsearch target and retention options", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "uri-parts", { processors: [{ uri_parts: { field: "my_uri" } }] });
  const uri = "https://user:pw@testing.google.com:8080/foo/bar.txt?foo1=bar1&foo2=bar2#anchorVal";
  const parsed = await request(baseUrl, "/_ingest/pipeline/uri-parts/_simulate", "POST", {
    docs: [{ _index: "uri-events", _source: { my_uri: uri } }],
  });
  assert.equal(parsed.status, 200, JSON.stringify(parsed.body));
  assert.deepEqual(parsed.body.docs[0].doc._source, {
    my_uri: uri,
    url: {
      domain: "testing.google.com",
      fragment: "anchorVal",
      path: "/foo/bar.txt",
      extension: "txt",
      port: 8080,
      query: "foo1=bar1&foo2=bar2",
      scheme: "https",
      user_info: "user:pw",
      username: "user",
      password: "pw",
      original: uri,
    },
  });

  await putPipeline(baseUrl, "uri-parts-remove", {
    processors: [{ uri_parts: { field: "url", target_field: "parts", keep_original: false, remove_if_successful: true } }],
  });
  const removed = await request(baseUrl, "/_ingest/pipeline/uri-parts-remove/_simulate", "POST", {
    docs: [{ _index: "uri-events", _source: { url: "https://elastic.co/path/file.txt" } }],
  });
  assert.deepEqual(removed.body.docs[0].doc._source, {
    parts: { domain: "elastic.co", path: "/path/file.txt", extension: "txt", scheme: "https" },
  });

  await putPipeline(baseUrl, "uri-parts-ignore-missing", {
    processors: [{ uri_parts: { field: "missing", ignore_missing: true } }],
  });
  const missing = await request(baseUrl, "/_ingest/pipeline/uri-parts-ignore-missing/_simulate", "POST", {
    docs: [{ _index: "uri-events", _source: { stable: true } }],
  });
  assert.deepEqual(missing.body.docs[0].doc._source, { stable: true });

  const invalid = await request(baseUrl, "/_ingest/pipeline/uri-parts/_simulate", "POST", {
    docs: [{ _index: "uri-events", _source: { my_uri: "not a valid uri" } }],
  });
  assert.match(invalid.body.docs[0].doc.error.reason, /unable to parse URI/u);
});

test("registered_domain writes suffix data at nested or root targets", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "registered-domain-nested", {
    processors: [{ registered_domain: { field: "host", target_field: "parsed" } }],
  });
  await putPipeline(baseUrl, "registered-domain-root", {
    processors: [{ registered_domain: { field: "host" } }],
  });
  await putPipeline(baseUrl, "registered-domain-required", {
    processors: [{ registered_domain: { field: "host", target_field: "parsed", ignore_missing: false } }],
  });

  const parsed = await request(baseUrl, "/_ingest/pipeline/registered-domain-nested/_simulate", "POST", {
    docs: [
      { _index: "domains", _source: { host: "www.books.amazon.co.uk" } },
      { _index: "domains", _source: { host: "com" } },
      { _index: "domains", _source: { host: "foo.bar.baz" } },
      { _index: "domains", _source: { other: "value" } },
    ],
  });
  assert.equal(parsed.status, 200, JSON.stringify(parsed.body));
  assert.deepEqual(parsed.body.docs[0].doc._source, {
    host: "www.books.amazon.co.uk",
    parsed: {
      domain: "www.books.amazon.co.uk",
      registered_domain: "amazon.co.uk",
      top_level_domain: "co.uk",
      subdomain: "www.books",
    },
  });
  assert.deepEqual(parsed.body.docs[1].doc._source, {
    host: "com",
    parsed: { domain: "com", top_level_domain: "com" },
  });
  assert.deepEqual(parsed.body.docs[2].doc._source, { host: "foo.bar.baz" });
  assert.deepEqual(parsed.body.docs[3].doc._source, { other: "value" });

  const root = await request(baseUrl, "/_ingest/pipeline/registered-domain-root/_simulate", "POST", {
    docs: [{ _index: "domains", _source: { host: "www.google.com" } }],
  });
  assert.deepEqual(root.body.docs[0].doc._source, {
    host: "www.google.com",
    domain: "www.google.com",
    registered_domain: "google.com",
    top_level_domain: "com",
    subdomain: "www",
  });

  const missing = await request(baseUrl, "/_ingest/pipeline/registered-domain-required/_simulate", "POST", {
    docs: [{ _index: "domains", _source: { other: "value" } }],
  });
  assert.match(missing.body.docs[0].doc.error.reason, /field \[host\] not present as part of path \[host\]/u);

  const invalid = await request(baseUrl, "/_ingest/pipeline/registered-domain-required/_simulate", "POST", {
    docs: [{ _index: "domains", _source: { host: "foo.bar.baz" } }],
  });
  assert.match(invalid.body.docs[0].doc.error.reason, /unable to set domain information for document/u);
});

test("user_agent selects parsed properties and supports the default parser", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "user-agent-default", {
    processors: [{ user_agent: { field: "agent", target_field: "parsed", extract_device_type: true } }],
  });
  await putPipeline(baseUrl, "user-agent-selected", {
    processors: [{ user_agent: { field: "agent", properties: ["name", "version"] } }],
  });
  await putPipeline(baseUrl, "user-agent-ignore-missing", {
    processors: [{ user_agent: { field: "agent", target_field: "parsed", ignore_missing: true } }],
  });

  const browser = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
  const parsed = await request(baseUrl, "/_ingest/pipeline/user-agent-default/_simulate", "POST", {
    docs: [{ _index: "agents", _source: { agent: browser } }],
  });
  assert.equal(parsed.status, 200, JSON.stringify(parsed.body));
  assert.deepEqual(parsed.body.docs[0].doc._source.parsed, {
    name: "Chrome",
    os: { name: "Windows", version: "10", full: "Windows 10" },
    device: { name: "Other", type: "Desktop" },
    original: browser,
    version: "126.0.0.0",
  });

  const selected = await request(baseUrl, "/_ingest/pipeline/user-agent-selected/_simulate", "POST", {
    docs: [{ _index: "agents", _source: { agent: "curl/8.4.0" } }],
  });
  assert.deepEqual(selected.body.docs[0].doc._source.user_agent, { name: "curl", version: "8.4.0" });

  const missing = await request(baseUrl, "/_ingest/pipeline/user-agent-ignore-missing/_simulate", "POST", {
    docs: [{ _index: "agents", _source: { stable: true } }],
  });
  assert.deepEqual(missing.body.docs[0].doc._source, { stable: true });
});

test("fingerprint follows Elasticsearch field ordering, digest methods, salt, and missing-field options", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "fingerprint-default", {
    processors: [{ fingerprint: { fields: ["foo", "bar"] } }],
  });
  await putPipeline(baseUrl, "fingerprint-murmur", {
    processors: [{ fingerprint: { fields: ["foo", "bar"], method: "MurmurHash3" } }],
  });
  await putPipeline(baseUrl, "fingerprint-salted", {
    processors: [{ fingerprint: { fields: ["foo"], salt: "salt" } }],
  });
  await putPipeline(baseUrl, "fingerprint-ignore-missing", {
    processors: [{ fingerprint: { fields: ["foo", "bar", "baz"], ignore_missing: true } }],
  });
  await putPipeline(baseUrl, "fingerprint-map", {
    processors: [{ fingerprint: { fields: ["data"], target_field: "metadata.fingerprint", method: "SHA-256" } }],
  });
  await putPipeline(baseUrl, "fingerprint-number", {
    processors: [{ fingerprint: { fields: ["value"] } }],
  });
  const additionalMethodVectors = [
    ["MD5", "b+3QyaPYdnUF1lb5IKE+1g=="],
    ["SHA-256", "zDQYTy34tBlmNedlDdn++N7NN+wBY15mCoPDINmUxXc="],
    ["SHA-512", "xNIpYyJzRmg5R0T44ZORC2tgh8N4tVtTFzD5AdBqxmdOuRUjibQQ64lgefkbuZFl8Hv9ze9U6PAmrlgJPcRPGA=="],
  ];
  for (const [method] of additionalMethodVectors) {
    await putPipeline(baseUrl, `fingerprint-${method.toLowerCase()}`, {
      processors: [{ fingerprint: { fields: ["foo", "bar"], method } }],
    });
  }

  const hash = async (pipeline, source) => {
    const result = await request(baseUrl, `/_ingest/pipeline/${pipeline}/_simulate`, "POST", {
      docs: [{ _index: "fingerprints", _source: source }],
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    return result.body.docs[0].doc._source;
  };
  assert.equal((await hash("fingerprint-default", { foo: "foo", bar: "bar" })).fingerprint,
    "SX/93t223OurJvgMUOCtSl9hcpg=");
  assert.equal((await hash("fingerprint-murmur", { foo: "foo", bar: "bar" })).fingerprint,
    "yjfaOoy2UQ3EHZRAzFK9sw==");
  for (const [method, expected] of additionalMethodVectors) {
    assert.equal((await hash(`fingerprint-${method.toLowerCase()}`, { foo: "foo", bar: "bar" })).fingerprint, expected);
  }
  assert.equal((await hash("fingerprint-salted", { foo: "foo" })).fingerprint,
    "rWTTCYvRPQAzKXydmKwyC+//dmM=");
  assert.equal((await hash("fingerprint-ignore-missing", { foo: "foo" })).fingerprint,
    "WoyqQDn9vALAGmScjA9Z2yg7sos=");

  const ordered = await hash("fingerprint-map", { data: { alpha: "one", omega: "two" } });
  const shuffled = await hash("fingerprint-map", { data: { omega: "two", alpha: "one" } });
  assert.equal(ordered.metadata.fingerprint, shuffled.metadata.fingerprint);

  const missing = await request(baseUrl, "/_ingest/pipeline/fingerprint-default/_simulate", "POST", {
    docs: [{ _index: "fingerprints", _source: { foo: "foo" } }],
  });
  assert.match(missing.body.docs[0].doc.error.reason, /missing field \[bar\] when calculating fingerprint/u);

  const decimalWrite = await fetch(`${baseUrl}/fingerprint-numbers/_doc/decimal?pipeline=fingerprint-number`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: '{"value":1.0}',
  });
  assert.equal(decimalWrite.status, 201, await decimalWrite.text());
  const integerWrite = await fetch(`${baseUrl}/fingerprint-numbers/_doc/integer?pipeline=fingerprint-number`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: '{"value":1}',
  });
  assert.equal(integerWrite.status, 201, await integerWrite.text());
  const decimalDocument = await request(baseUrl, "/fingerprint-numbers/_doc/decimal", "GET");
  const integerDocument = await request(baseUrl, "/fingerprint-numbers/_doc/integer", "GET");
  assert.equal(decimalDocument.body._source.fingerprint, "qyhmdpy4UWvdFFzNf0cGBV35ZL0=");
  assert.equal(integerDocument.body._source.fingerprint, "brt4dhr75kKf0G6PD5OUzI4GHFk=");
  const simulatedNumbers = await fetch(`${baseUrl}/_ingest/pipeline/fingerprint-number/_simulate`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: '{"docs":[{"_index":"fingerprints","_source":{"value":1.0}},{"_index":"fingerprints","_source":{"value":1}}]}',
  });
  const simulatedNumbersBody = await simulatedNumbers.json();
  assert.equal(simulatedNumbers.status, 200, JSON.stringify(simulatedNumbersBody));
  assert.equal(simulatedNumbersBody.docs[0].doc._source.fingerprint, "qyhmdpy4UWvdFFzNf0cGBV35ZL0=");
  assert.equal(simulatedNumbersBody.docs[1].doc._source.fingerprint, "brt4dhr75kKf0G6PD5OUzI4GHFk=");
});

test("network_direction supports CIDR, named networks, templates, and dynamic network fields", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "network-direction-cidr", {
    processors: [{ network_direction: { internal_networks: ["10.0.0.0/8"] } }],
  });
  await putPipeline(baseUrl, "network-direction-private", {
    processors: [{ network_direction: { internal_networks: ["private"] } }],
  });
  await putPipeline(baseUrl, "network-direction-public", {
    processors: [{ network_direction: { internal_networks: ["public"] } }],
  });
  await putPipeline(baseUrl, "network-direction-unspecified", {
    processors: [{ network_direction: { internal_networks: ["unspecified"] } }],
  });
  await putPipeline(baseUrl, "network-direction-field", {
    processors: [{ network_direction: { internal_networks_field: "trusted_networks" } }],
  });
  await putPipeline(baseUrl, "network-direction-template", {
    processors: [{ network_direction: { internal_networks: ["{{trusted_range}}"] } }],
  });
  await putPipeline(baseUrl, "network-direction-required", {
    processors: [{ network_direction: { internal_networks: ["10.0.0.0/8"], ignore_missing: false } }],
  });

  const simulate = async (pipeline, source) => {
    const result = await request(baseUrl, `/_ingest/pipeline/${pipeline}/_simulate`, "POST", {
      docs: [{ _index: "network-events", _source: source }],
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    return result.body.docs[0].doc;
  };
  assert.equal((await simulate("network-direction-cidr", {
    source: { ip: "10.0.1.1" }, destination: { ip: "192.168.1.2" },
  }))._source.network.direction, "outbound");
  assert.equal((await simulate("network-direction-cidr", {
    source: { ip: "192.168.1.2" }, destination: { ip: "10.0.1.1" },
  }))._source.network.direction, "inbound");
  assert.equal((await simulate("network-direction-private", {
    source: { ip: "192.168.1.1" }, destination: { ip: "fd12:3456:789a:1::1" },
  }))._source.network.direction, "internal");
  assert.equal((await simulate("network-direction-public", {
    source: { ip: "192.168.1.1" }, destination: { ip: "10.0.1.1" },
  }))._source.network.direction, "external");
  assert.equal((await simulate("network-direction-cidr", {
    source: { ip: "0.0.0.0" }, destination: { ip: "::" },
  }))._source.network.direction, "external");
  assert.equal((await simulate("network-direction-unspecified", {
    source: { ip: "0.0.0.0" }, destination: { ip: "::" },
  }))._source.network.direction, "internal");

  assert.equal((await simulate("network-direction-field", {
    source: { ip: "10.0.0.5" }, destination: { ip: "8.8.8.8" }, trusted_networks: ["10.0.0.0/8"],
  }))._source.network.direction, "outbound");
  assert.equal((await simulate("network-direction-template", {
    source: { ip: "10.0.0.5" }, destination: { ip: "8.8.8.8" }, trusted_range: "10.0.0.0/8",
  }))._source.network.direction, "outbound");

  const ignored = await simulate("network-direction-cidr", { source: { ip: "10.0.0.5" } });
  assert.deepEqual(ignored._source, { source: { ip: "10.0.0.5" } });
  const required = await simulate("network-direction-required", { source: { ip: "10.0.0.5" } });
  assert.match(required.error.reason, /unable to calculate network direction from document/u);
  const invalidIp = await simulate("network-direction-cidr", {
    source: { ip: "invalid" }, destination: { ip: "8.8.8.8" },
  });
  assert.match(invalidIp.error.reason, /'invalid' is not an IP string literal/u);
});

test("community_id matches Elasticsearch flow hashes and supports protocol-specific fields", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "community-default", { processors: [{ community_id: {} }] });
  await putPipeline(baseUrl, "community-seed", { processors: [{ community_id: { seed: 123 } }] });
  await putPipeline(baseUrl, "community-icmp", { processors: [{ community_id: {} }] });
  await putPipeline(baseUrl, "community-ipv6", { processors: [{ community_id: {} }] });
  await putPipeline(baseUrl, "community-igmp-required", { processors: [{ community_id: { ignore_missing: false } }] });
  await putPipeline(baseUrl, "community-required", { processors: [{ community_id: { ignore_missing: false } }] });
  await putPipeline(baseUrl, "community-iana", { processors: [{ community_id: {} }] });

  const simulate = async (pipeline, source) => {
    const result = await request(baseUrl, `/_ingest/pipeline/${pipeline}/_simulate`, "POST", {
      docs: [{ _index: "community-events", _source: source }],
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    return result.body.docs[0].doc;
  };
  const tcp = {
    source: { ip: "128.232.110.120", port: 34855 },
    destination: { ip: "66.35.250.204", port: 80 },
    network: { transport: "tcp" },
  };
  assert.equal((await simulate("community-default", tcp))._source.network.community_id,
    "1:LQU9qZlK+B5F3KDmev6m5PMibrg=");
  assert.equal((await simulate("community-seed", tcp))._source.network.community_id,
    "1:hTSGlFQnR58UCk+NfKRZzA32dPg=");

  const reverseTcp = {
    source: { ip: tcp.destination.ip, port: tcp.destination.port },
    destination: { ip: tcp.source.ip, port: tcp.source.port },
    network: { transport: "tcp" },
  };
  assert.equal((await simulate("community-default", reverseTcp))._source.network.community_id,
    "1:LQU9qZlK+B5F3KDmev6m5PMibrg=");

  const icmp = {
    source: { ip: tcp.source.ip },
    destination: { ip: tcp.destination.ip },
    network: { transport: "icmp" },
    icmp: { type: 3, code: 3 },
  };
  assert.equal((await simulate("community-icmp", icmp))._source.network.community_id,
    "1:KF3iG9XD24nhlSy4r1TcYIr5mfE=");
  assert.equal((await simulate("community-icmp", {
    ...icmp, icmp: { type: 10, code: 3 },
  }))._source.network.community_id, "1:L8wnzpmRHIESLqLBy+zTqW3Pmqs=");
  assert.equal((await simulate("community-icmp", {
    source: { ip: tcp.source.ip }, destination: { ip: tcp.destination.ip }, network: { transport: "icmp" },
  }))._source.network.community_id, "1:PAE85ZfR4SbNXl5URZwWYyDehwU=");

  assert.equal((await simulate("community-igmp-required", {
    source: { ip: tcp.source.ip }, destination: { ip: tcp.destination.ip }, network: { transport: "igmp" },
  }))._source.network.community_id, "1:D3t8Q1aFA6Ev0A/AO4i9PnU3AeI=");
  assert.equal((await simulate("community-iana", {
    ...tcp, network: { iana_number: 6 },
  }))._source.network.community_id, "1:LQU9qZlK+B5F3KDmev6m5PMibrg=");
  assert.equal((await simulate("community-iana", {
    source: { ip: "192.168.1.2" }, destination: { ip: "10.1.2.3" },
    network: { transport: "tcp", iana_number: 4 },
  }))._source.network.community_id, "1:KXQzmk3bdsvD6UXj7dvQ4bM6Zvw=");

  const ipv6 = {
    source: { ip: "2001:0db8:85a3:0000:0000:8a2e:0370:7334", port: 34855 },
    destination: { ip: "2001:0:9d38:6ab8:1c48:3a1c:a95a:b1c2", port: 80 },
    network: { transport: "tcp" },
  };
  assert.equal((await simulate("community-ipv6", {
    ...ipv6, network: { transport: "tcp" },
  }))._source.network.community_id, "1:YC1+javPJ2LpK5xVyw1udfT83Qs=");

  assert.deepEqual((await simulate("community-default", {
    source: { ip: tcp.source.ip }, destination: { ip: tcp.destination.ip },
  }))._source, { source: { ip: tcp.source.ip }, destination: { ip: tcp.destination.ip } });
  const requiredMissing = await simulate("community-required", { source: { ip: tcp.source.ip } });
  assert.match(requiredMissing.error.reason, /field \[ip\] not present as part of path \[destination.ip\]/u);
  const invalidProtocol = await simulate("community-default", {
    ...tcp, network: { transport: "xyz" },
  });
  assert.match(invalidProtocol.error.reason, /could not convert string \[xyz\] to transport protocol/u);
  const invalidPort = await simulate("community-default", {
    ...tcp, source: { ...tcp.source, port: 0 },
  });
  assert.match(invalidPort.error.reason, /invalid source port \[0\]/u);
});

test("terminate stops only the current ingest pipeline and preserves final-pipeline execution", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "conditional-terminate", {
    processors: [
      { append: { field: "steps", value: "before" } },
      { terminate: { if: "ctx.number < 50" } },
      { append: { field: "steps", value: "after" } },
    ],
  });
  await putPipeline(baseUrl, "final-step", { processors: [{ append: { field: "steps", value: "final" } }] });
  await putPipeline(baseUrl, "outer-terminate", {
    processors: [
      { pipeline: { name: "conditional-terminate" } },
      { append: { field: "steps", value: "outer" } },
    ],
  });
  const defaultIndex = await request(baseUrl, "/terminate-default", "PUT", {
    settings: {
      "index.default_pipeline": "conditional-terminate",
      "index.final_pipeline": "final-step",
    },
  });
  assert.equal(defaultIndex.status, 200, JSON.stringify(defaultIndex.body));

  const terminated = await request(baseUrl, "/terminate-default/_doc/terminated?refresh=true", "PUT", { number: 40, steps: [] });
  assert.equal(terminated.status, 201, JSON.stringify(terminated.body));
  const continued = await request(baseUrl, "/terminate-default/_doc/continued?refresh=true", "PUT", { number: 60, steps: [] });
  assert.equal(continued.status, 201, JSON.stringify(continued.body));
  const terminatedDocument = await request(baseUrl, "/terminate-default/_doc/terminated", "GET");
  const continuedDocument = await request(baseUrl, "/terminate-default/_doc/continued", "GET");
  assert.deepEqual(terminatedDocument.body._source.steps, ["before", "final"]);
  assert.deepEqual(continuedDocument.body._source.steps, ["before", "after", "final"]);

  const nested = await request(baseUrl, "/terminate-nested/_doc/1?pipeline=outer-terminate", "PUT", { number: 40, steps: [] });
  assert.equal(nested.status, 201, JSON.stringify(nested.body));
  const nestedDocument = await request(baseUrl, "/terminate-nested/_doc/1", "GET");
  assert.deepEqual(nestedDocument.body._source.steps, ["before", "outer"]);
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

test("CSV applies empty_value to trailing empty fields but leaves missing fields unset", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "csv-orders", {
    processors: [{ csv: {
      field: "message",
      target_fields: ["id", "status", "region"],
      empty_value: "UNKNOWN",
      trim: true,
    } }],
  });
  const cases = [
    ["42,paid,", { id: "42", status: "paid", region: "UNKNOWN" }],
    ['42,paid,""', { id: "42", status: "paid", region: "UNKNOWN" }],
    ["42,paid,  ", { id: "42", status: "paid", region: "UNKNOWN" }],
    ["42,,", { id: "42", status: "UNKNOWN", region: "UNKNOWN" }],
    ["42,paid", { id: "42", status: "paid" }],
    ["", {}],
  ];
  const result = await request(baseUrl, "/_ingest/pipeline/csv-orders/_simulate", "POST", {
    docs: cases.map(([message]) => ({ _source: { message } })),
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(
    result.body.docs.map(({ doc }) => doc._source),
    cases.map(([message, fields]) => ({ message, ...fields })),
  );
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
      message: '  User01  ;"notes; with ""quotes"""; 42;;tail',
    } }],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.docs[0].doc._source, {
    message: '  User01  ;"notes; with ""quotes"""; 42;;tail',
    name: "User01",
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

test("dot_expander expands dotted source keys by field, path, and wildcard", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "expand-dotted-fields", {
    processors: [
      { dot_expander: { field: "user.name" }, description: "Expand the user field" },
      { dot_expander: { field: "*", path: "payload" } },
    ],
  });
  const result = await request(baseUrl, "/_ingest/pipeline/expand-dotted-fields/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: {
      "user.name": "Ada",
      payload: { "device.id": "sensor-7", unchanged: true },
    } }],
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.docs[0].doc._source, {
    user: { name: "Ada" },
    payload: { device: { id: "sensor-7" }, unchanged: true },
  });

  const createdIndex = await request(baseUrl, "/pipeline-expanded-index", "PUT", {
    settings: { "index.default_pipeline": "expand-dotted-fields" },
  });
  assert.equal(createdIndex.status, 200, JSON.stringify(createdIndex.body));
  const indexed = await request(baseUrl, "/pipeline-expanded-index/_doc/1?refresh=true", "PUT", {
    "user.name": "Ada",
    payload: { "device.id": "sensor-7", unchanged: true },
  });
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  const loaded = await request(baseUrl, "/pipeline-expanded-index/_doc/1", "GET");
  assert.equal(loaded.status, 200, JSON.stringify(loaded.body));
  assert.deepEqual(loaded.body._source, result.body.docs[0].doc._source);
});

test("dot_expander appends existing values by default and replaces them when overridden", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "expand-with-append", {
    processors: [{ dot_expander: { field: "foo.bar" } }],
  });
  await putPipeline(baseUrl, "expand-with-override", {
    processors: [{ dot_expander: { field: "foo.bar", override: true } }],
  });
  const source = { "foo.bar": "flat", foo: { bar: ["nested"] } };
  const appended = await request(baseUrl, "/_ingest/pipeline/expand-with-append/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: source }],
  });
  assert.equal(appended.status, 200, JSON.stringify(appended.body));
  assert.deepEqual(appended.body.docs[0].doc._source, { foo: { bar: ["nested", "flat"] } });

  const replaced = await request(baseUrl, "/_ingest/pipeline/expand-with-override/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: source }],
  });
  assert.equal(replaced.status, 200, JSON.stringify(replaced.body));
  assert.deepEqual(replaced.body.docs[0].doc._source, { foo: { bar: "flat" } });
});

test("dot_expander validates field syntax and reports scalar path conflicts", async (t) => {
  const baseUrl = await startServer(t);
  for (const [id, config, reason] of [
    ["missing-dot", { field: "plain" }, "[field] field does not contain a dot and is not a wildcard"],
    ["leading-dot", { field: ".leading" }, "[field] Field can't start or end with a dot"],
    ["adjacent-dots", { field: "foo..bar" }, "[field] No space between dots"],
    ["invalid-path-type", { field: "foo.bar", path: 7 }, "[path] property isn't a string, but of type [java.lang.Integer]"],
    ["invalid-override-type", { field: "foo.bar", override: "true" }, "[override] property isn't a boolean, but of type [java.lang.String]"],
    ["unknown-option", { field: "foo.bar", unsupported: true }, "processor [dot_expander] doesn't support one or more provided configuration parameters [unsupported]"],
  ]) {
    const invalid = await request(baseUrl, `/_ingest/pipeline/${id}`, "PUT", {
      processors: [{ dot_expander: config }],
    });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    assert.equal(invalid.body.error.type, "parse_exception");
    assert.equal(invalid.body.error.reason, reason);
  }

  await putPipeline(baseUrl, "expand-scalar-conflict", {
    processors: [{ dot_expander: { field: "foo.bar" } }],
  });
  const conflict = await request(baseUrl, "/_ingest/pipeline/expand-scalar-conflict/_simulate", "POST", {
    docs: [{ _index: "pipeline-test", _source: { "foo.bar": "flat", foo: "scalar" } }],
  });
  assert.equal(conflict.status, 200, JSON.stringify(conflict.body));
  assert.equal(conflict.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.equal(
    conflict.body.docs[0].doc.error.reason,
    "cannot expand [foo.bar], because [foo] is not an object field, but a value field",
  );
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

test("json parses JSON values into a target field and preserves numeric source tokens", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "parse-json-values", {
    processors: [{ json: { field: "raw", target_field: "parsed" } }],
  });
  await putPipeline(baseUrl, "fingerprint-json-number", {
    processors: [
      { json: { field: "raw", target_field: "value" } },
      { fingerprint: { fields: ["value"] } },
    ],
  });
  const rawValues = [
    ["{\"name\":\"Ada\"}", { name: "Ada" }],
    ["\"a string\"", "a string"],
    ["27", 27],
    ["true", true],
    ["null", null],
    ["[1,2]", [1, 2]],
  ];
  const result = await request(baseUrl, "/_ingest/pipeline/parse-json-values/_simulate", "POST", {
    docs: rawValues.map(([raw], index) => ({ _index: "json-values", _id: String(index), _source: { raw } })),
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.docs.map((item) => item.doc._source.parsed), rawValues.map(([, parsed]) => parsed));

  const parsedNumber = await request(baseUrl, "/_ingest/pipeline/fingerprint-json-number/_simulate", "POST", {
    docs: [{ _index: "json-values", _source: { raw: "1.0" } }],
  });
  assert.equal(parsedNumber.status, 200, JSON.stringify(parsedNumber.body));
  assert.equal(parsedNumber.body.docs[0].doc._source.fingerprint, "qyhmdpy4UWvdFFzNf0cGBV35ZL0=");
});

test("json adds parsed objects to the root with replace and recursive merge strategies", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "json-add-to-root", {
    processors: [{ json: { field: "raw", add_to_root: true } }],
  });
  await putPipeline(baseUrl, "json-merge-to-root", {
    processors: [{ json: { field: "raw", add_to_root: true, add_to_root_conflict_strategy: "merge" } }],
  });
  const replaced = await request(baseUrl, "/_ingest/pipeline/json-add-to-root/_simulate", "POST", {
    docs: [{ _index: "json-root", _source: {
      raw: "{\"profile\":{\"name\":\"Ada\"},\"enabled\":true}",
      profile: { name: "Old", retained: true },
      retained: "outside",
    } }],
  });
  assert.equal(replaced.status, 200, JSON.stringify(replaced.body));
  assert.deepEqual(replaced.body.docs[0].doc._source, {
    raw: "{\"profile\":{\"name\":\"Ada\"},\"enabled\":true}",
    profile: { name: "Ada" },
    enabled: true,
    retained: "outside",
  });

  const merged = await request(baseUrl, "/_ingest/pipeline/json-merge-to-root/_simulate", "POST", {
    docs: [{ _index: "json-root", _source: {
      raw: "{\"profile\":{\"name\":\"Ada\",\"city\":\"London\"}}",
      profile: { name: "Old", retained: true },
    } }],
  });
  assert.equal(merged.status, 200, JSON.stringify(merged.body));
  assert.deepEqual(merged.body.docs[0].doc._source.profile, { name: "Ada", retained: true, city: "London" });
});

test("json duplicate-key and strict-parsing options follow Elasticsearch behavior", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "json-strict", { processors: [{ json: { field: "raw" } }] });
  await putPipeline(baseUrl, "json-duplicates", {
    processors: [{ json: { field: "raw", allow_duplicate_keys: true } }],
  });
  await putPipeline(baseUrl, "json-lenient", {
    processors: [{ json: { field: "raw", strict_json_parsing: false } }],
  });

  const duplicate = await request(baseUrl, "/_ingest/pipeline/json-strict/_simulate", "POST", {
    docs: [{ _index: "json-options", _source: { raw: "{\"value\":1,\"value\":2}" } }],
  });
  assert.equal(duplicate.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.match(duplicate.body.docs[0].doc.error.reason, /Duplicate field 'value'/u);

  const allowedDuplicate = await request(baseUrl, "/_ingest/pipeline/json-duplicates/_simulate", "POST", {
    docs: [{ _index: "json-options", _source: { raw: "{\"value\":1,\"value\":2}" } }],
  });
  assert.equal(allowedDuplicate.status, 200, JSON.stringify(allowedDuplicate.body));
  assert.equal(allowedDuplicate.body.docs[0].doc._source.raw.value, 2);

  const strict = await request(baseUrl, "/_ingest/pipeline/json-strict/_simulate", "POST", {
    docs: [{ _index: "json-options", _source: { raw: "{\"valid\":true} trailing" } }],
  });
  assert.match(strict.body.docs[0].doc.error.reason, /strict_json_parsing parameter is true/u);
  const lenient = await request(baseUrl, "/_ingest/pipeline/json-lenient/_simulate", "POST", {
    docs: [{ _index: "json-options", _source: { raw: "{\"valid\":true} trailing" } }],
  });
  assert.equal(lenient.status, 200, JSON.stringify(lenient.body));
  assert.deepEqual(lenient.body.docs[0].doc._source.raw, { valid: true });
});

test("json validates root configuration and requires an object for root expansion", async (t) => {
  const baseUrl = await startServer(t);
  for (const [id, config, reason] of [
    ["json-target-with-root", { field: "raw", add_to_root: true, target_field: "parsed" }, "Cannot set a target field while also setting `add_to_root` to true"],
    ["json-strategy-without-root", { field: "raw", add_to_root_conflict_strategy: "merge" }, "Cannot set `add_to_root_conflict_strategy` if `add_to_root` is false"],
    ["json-bad-strategy", { field: "raw", add_to_root: true, add_to_root_conflict_strategy: "append" }, "conflict strategy [append] not supported, cannot convert field."],
    ["json-unknown-option", { field: "raw", unsupported: true }, "processor [json] doesn't support one or more provided configuration parameters [unsupported]"],
  ]) {
    const invalid = await request(baseUrl, `/_ingest/pipeline/${id}`, "PUT", { processors: [{ json: config }] });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    assert.equal(invalid.body.error.type, "parse_exception");
    assert.equal(invalid.body.error.reason, reason);
  }

  await putPipeline(baseUrl, "json-root-needs-object", {
    processors: [{ json: { field: "raw", add_to_root: true } }],
  });
  const invalidRoot = await request(baseUrl, "/_ingest/pipeline/json-root-needs-object/_simulate", "POST", {
    docs: [{ _index: "json-options", _source: { raw: "true" } }],
  });
  assert.equal(invalidRoot.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.equal(invalidRoot.body.docs[0].doc.error.reason, "cannot add non-map fields to root of document");
});

test("date parses ordered formats with timezone, locale, and output-format settings", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "date-local-time", {
    processors: [{ date: { field: "created", formats: ["yyyy-MM-dd HH:mm:ss"], timezone: "Europe/Berlin" } }],
  });
  await putPipeline(baseUrl, "date-templated-locale", {
    processors: [{
      date: {
        field: "created",
        target_field: "event.timestamp",
        formats: ["dd MMMM yyyy", "UNIX_MS"],
        timezone: "{{{zone}}}",
        locale: "{{{locale}}}",
        output_format: "yyyy-MM-dd HH:mm:ss.SSSXXX",
      },
    }],
  });
  await putPipeline(baseUrl, "date-iso-nanos", {
    processors: [{
      date: {
        field: "created",
        formats: ["ISO8601"],
        output_format: "HH:mm:ss.SSSSSSSSS",
      },
    }],
  });
  await putPipeline(baseUrl, "date-legacy-eight-prefix", {
    processors: [{ date: { field: "created", formats: ["8dd/MM"], timezone: "Europe/Amsterdam" } }],
  });
  await putPipeline(baseUrl, "date-explicit-offset", {
    processors: [{ date: { field: "created", formats: ["yyyy dd MM HH:mm:ss XXX"] } }],
  });
  await putPipeline(baseUrl, "date-unix-millis-precision", {
    processors: [{ date: { field: "created", formats: ["UNIX"], output_format: "HH:mm:ss.SSSSSSSSS" } }],
  });
  await putPipeline(baseUrl, "date-iso-default", {
    processors: [{ date: { field: "created", formats: ["ISO8601"] } }],
  });
  await putPipeline(baseUrl, "date-tai64n", {
    processors: [{ date: { field: "created", formats: ["TAI64N"], timezone: "+02:00" } }],
  });
  await putPipeline(baseUrl, "date-pattern-output", {
    processors: [{
      date: {
        field: "created",
        formats: ["ISO8601"],
        timezone: "Europe/Berlin",
        locale: "en-US",
        output_format: "EEEE|e|ee|eee|eeee|eeeee|c|F|W|w|Y|g|A|n|N|B|a|O|OOOO|X|XX|XXX|XXXX|XXXXX|x|xx|xxx|xxxx|xxxxx|Z|ZZZZZ|z|zzzz|v|vvvv|VV|QQQQ|qqqq|'hour='pppH|[yyyy-MM-dd]",
      },
    }],
  });

  const local = await request(baseUrl, "/_ingest/pipeline/date-local-time/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "2025-10-15 10:30:00" } }],
  });
  assert.equal(local.status, 200, JSON.stringify(local.body));
  assert.equal(local.body.docs[0].doc._source["@timestamp"], "2025-10-15T10:30:00.000+02:00");

  const localized = await request(baseUrl, "/_ingest/pipeline/date-templated-locale/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "15 octobre 2025", zone: "Europe/Paris", locale: "fr" } }],
  });
  assert.equal(localized.status, 200, JSON.stringify(localized.body));
  assert.equal(localized.body.docs[0].doc._source.event.timestamp, "2025-10-15 00:00:00.000+02:00");

  const epoch = await request(baseUrl, "/_ingest/pipeline/date-templated-locale/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "1000500", zone: "UTC", locale: "en" } }],
  });
  assert.equal(epoch.status, 200, JSON.stringify(epoch.body));
  assert.equal(epoch.body.docs[0].doc._source.event.timestamp, "1970-01-01 00:16:40.500Z");

  const nanos = await request(baseUrl, "/_ingest/pipeline/date-iso-nanos/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "1970-01-01T00:00:00.123456789Z" } }],
  });
  assert.equal(nanos.status, 200, JSON.stringify(nanos.body));
  assert.equal(nanos.body.docs[0].doc._source["@timestamp"], "00:00:00.123456789");

  const yearless = await request(baseUrl, "/_ingest/pipeline/date-legacy-eight-prefix/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "12/06" } }],
  });
  assert.equal(yearless.status, 200, JSON.stringify(yearless.body));
  assert.equal(
    yearless.body.docs[0].doc._source["@timestamp"],
    `${new Date().getUTCFullYear()}-06-12T00:00:00.000+02:00`,
  );

  const offset = await request(baseUrl, "/_ingest/pipeline/date-explicit-offset/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "2010 12 06 00:00:00 -02:00" } }],
  });
  assert.equal(offset.status, 200, JSON.stringify(offset.body));
  assert.equal(offset.body.docs[0].doc._source["@timestamp"], "2010-06-12T02:00:00.000Z");

  const unixFraction = await request(baseUrl, "/_ingest/pipeline/date-unix-millis-precision/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "1000.123456" } }],
  });
  assert.equal(unixFraction.status, 200, JSON.stringify(unixFraction.body));
  assert.equal(unixFraction.body.docs[0].doc._source["@timestamp"], "00:16:40.123000000");

  const isoVariants = await request(baseUrl, "/_ingest/pipeline/date-iso-default/_simulate", "POST", {
    docs: [
      { _index: "date-events", _source: { created: "2025-10-15T10" } },
      { _index: "date-events", _source: { created: "2025-10-15T10:30" } },
      { _index: "date-events", _source: { created: "2025-10-15T10:30Europe/Berlin" } },
      { _index: "date-events", _source: { created: "2025-10" } },
    ],
  });
  assert.equal(isoVariants.status, 200, JSON.stringify(isoVariants.body));
  assert.deepEqual(isoVariants.body.docs.map((item) => item.doc._source["@timestamp"]), [
    "2025-10-15T10:00:00.000Z",
    "2025-10-15T10:30:00.000Z",
    "2025-10-15T08:30:00.000Z",
    "2025-10-01T00:00:00.000Z",
  ]);

  const commaFraction = await request(baseUrl, "/_ingest/pipeline/date-iso-nanos/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "1970-01-01T00:00:00,123456789Z" } }],
  });
  assert.equal(commaFraction.status, 200, JSON.stringify(commaFraction.body));
  assert.equal(commaFraction.body.docs[0].doc._source["@timestamp"], "00:00:00.123456789");

  const tai = await request(baseUrl, "/_ingest/pipeline/date-tai64n/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "@4000000050d506482dbdf024" } }],
  });
  assert.equal(tai.status, 200, JSON.stringify(tai.body));
  assert.equal(tai.body.docs[0].doc._source["@timestamp"], "2012-12-22T03:00:46.767+02:00");

  const patternOutput = await request(baseUrl, "/_ingest/pipeline/date-pattern-output/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "2025-10-15T10:30:00.123456789" } }],
  });
  assert.equal(patternOutput.status, 200, JSON.stringify(patternOutput.body));
  assert.equal(
    patternOutput.body.docs[0].doc._source["@timestamp"],
    "Wednesday|4|04|Wed|Wednesday|W|4|3|3|42|2025|60963|37800123|123456789|37800123456789|in the morning|AM|GMT+2|GMT+02:00|+02|+0200|+02:00|+0200|+02:00|+02|+0200|+02:00|+0200|+02:00|+0200|+02:00|CEST|Central European Summer Time|CET|Central European Time|Europe/Berlin|4th quarter|4th quarter|hour= 10|2025-10-15",
  );
});

test("date parses Java pattern optionals, week fields, and date-time precision", async (t) => {
  const baseUrl = await startServer(t);
  const outputFormat = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS";
  for (const [id, format, options = {}] of [
    ["date-pattern-optional-input", "uuuu-MM-dd['T'HH:mm[:ss[.SSSSSSSSS]]]", { output_format: outputFormat }],
    ["date-pattern-ordinal-input", "uuuu-DDD", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-week-input", "YYYY-'W'ww-e", { locale: "en-US", output_format: "yyyy-MM-dd" }],
    ["date-pattern-mjd-input", "g", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-nanoday-input", "uuuu-MM-dd N", { output_format: "HH:mm:ss.SSSSSSSSS" }],
    ["date-pattern-short-year-input", "yy-MM-dd", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-pad-input", "pppH", { output_format: "HH" }],
    ["date-pattern-zone-input", "uuuu-MM-dd HH:mm VV", { output_format: outputFormat }],
    ["date-pattern-weekday-input", "EEEE, d MMMM uuuu", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-quarter-input", "uuuu QQQQ", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-partial-day-input", "yyyy-dd", { output_format: "yyyy-MM-dd" }],
    ["date-pattern-localized-digits-input", "uuuu-MM-dd", { locale: "ar-EG", output_format: "yyyy-MM-dd" }],
    ["date-pattern-fraction-width-input", "uuuu-MM-dd'T'HH:mm:ss.SSS", { output_format: outputFormat }],
    ["date-pattern-am-pm-input", "hh:mm a", { output_format: "HH:mm" }],
  ]) {
    await putPipeline(baseUrl, id, {
      processors: [{ date: { field: "created", formats: [format], timezone: "UTC", ...options } }],
    });
  }

  const simulate = async (id, created) => request(baseUrl, `/_ingest/pipeline/${id}/_simulate`, "POST", {
    docs: [{ _index: "date-patterns", _source: { created } }],
  });
  const optionalDate = await simulate("date-pattern-optional-input", "2025-10-15");
  assert.equal(optionalDate.body.docs[0].doc._source["@timestamp"], "2025-10-15 00:00:00.000000000");
  const optionalTime = await simulate("date-pattern-optional-input", "2025-10-15T10:30:00.123456789");
  assert.equal(optionalTime.body.docs[0].doc._source["@timestamp"], "2025-10-15 10:30:00.123456789");

  const ordinal = await simulate("date-pattern-ordinal-input", "2024-366");
  assert.equal(ordinal.body.docs[0].doc._source["@timestamp"], "2024-12-31");
  const week = await simulate("date-pattern-week-input", "2025-W42-3");
  assert.equal(week.body.docs[0].doc._source["@timestamp"], "2025-10-14");
  const modifiedJulian = await simulate("date-pattern-mjd-input", "60963");
  assert.equal(modifiedJulian.body.docs[0].doc._source["@timestamp"], "2025-10-15");
  const nanoDay = await simulate("date-pattern-nanoday-input", "2025-10-15 37800123456789");
  assert.equal(nanoDay.body.docs[0].doc._source["@timestamp"], "10:30:00.123456789");
  const shortYear = await simulate("date-pattern-short-year-input", "25-10-15");
  assert.equal(shortYear.body.docs[0].doc._source["@timestamp"], "2025-10-15");
  const paddedHour = await simulate("date-pattern-pad-input", " 10");
  assert.equal(paddedHour.body.docs[0].doc._source["@timestamp"], "10");
  const regionZone = await simulate("date-pattern-zone-input", "2025-10-15 10:30 Europe/Berlin");
  assert.equal(regionZone.body.docs[0].doc._source["@timestamp"], "2025-10-15 08:30:00.000000000");
  const weekday = await simulate("date-pattern-weekday-input", "Wednesday, 15 October 2025");
  assert.equal(weekday.body.docs[0].doc._source["@timestamp"], "2025-10-15");
  const quarter = await simulate("date-pattern-quarter-input", "2025 4th quarter");
  assert.equal(quarter.body.docs[0].doc._source["@timestamp"], "2025-01-01");
  const partialDay = await simulate("date-pattern-partial-day-input", "2025-12");
  assert.equal(partialDay.body.docs[0].doc._source["@timestamp"], "2025-01-01");
  const localizedDigits = await simulate("date-pattern-localized-digits-input", "٢٠٢٥-١٠-١٥");
  assert.equal(localizedDigits.body.docs[0].doc._source["@timestamp"], "2025-10-15");
  const mismatchedWeekday = await simulate("date-pattern-weekday-input", "Tuesday, 15 October 2025");
  assert.equal(mismatchedWeekday.body.docs[0].doc.error.reason, "unable to parse date [Tuesday, 15 October 2025]");
  const shortFraction = await simulate("date-pattern-fraction-width-input", "2025-10-15T10:30:00.12");
  assert.equal(shortFraction.body.docs[0].doc.error.reason, "unable to parse date [2025-10-15T10:30:00.12]");
  const amPm = await simulate("date-pattern-am-pm-input", "10:30 PM");
  assert.equal(amPm.body.docs[0].doc._source["@timestamp"], "22:30");
});

test("date reports parsing failures and validates processor configuration", async (t) => {
  const baseUrl = await startServer(t);
  for (const [id, config, reason] of [
    ["date-missing-formats", { field: "created" }, "[formats] required property is missing"],
    ["date-invalid-formats", { field: "created", formats: "ISO8601" }, "[formats] property isn't a list, but of type [java.lang.String]"],
    ["date-invalid-output", { field: "created", formats: ["ISO8601"], output_format: "invalid" }, "invalid output format [invalid]"],
    ["date-invalid-zone-width", { field: "created", formats: ["ISO8601"], output_format: "VVV" }, "invalid output format [VVV]"],
    ["date-invalid-fraction-width", { field: "created", formats: ["ISO8601"], output_format: "SSSSSSSSSS" }, "invalid output format [SSSSSSSSSS]"],
    ["date-pad-missing-value", { field: "created", formats: ["ISO8601"], output_format: "pp" }, "invalid output format [pp]"],
    ["date-unknown-option", { field: "created", formats: ["ISO8601"], unsupported: true }, "processor [date] doesn't support one or more provided configuration parameters [unsupported]"],
  ]) {
    const invalid = await request(baseUrl, `/_ingest/pipeline/${id}`, "PUT", { processors: [{ date: config }] });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    assert.equal(invalid.body.error.type, "parse_exception");
    assert.equal(invalid.body.error.reason, reason);
  }

  await putPipeline(baseUrl, "date-unparseable", {
    processors: [{ date: { field: "created", formats: ["ISO8601"] } }],
  });
  const failed = await request(baseUrl, "/_ingest/pipeline/date-unparseable/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "not-a-date" } }],
  });
  assert.equal(failed.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.equal(failed.body.docs[0].doc.error.reason, "unable to parse date [not-a-date]");

  await putPipeline(baseUrl, "date-invalid-timezone", {
    processors: [{ date: { field: "created", formats: ["yyyy"], timezone: "invalid_timezone" } }],
  });
  const invalidTimezone = await request(baseUrl, "/_ingest/pipeline/date-invalid-timezone/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "2010" } }],
  });
  assert.equal(invalidTimezone.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.equal(invalidTimezone.body.docs[0].doc.error.reason, "unable to parse date [2010]");

  await putPipeline(baseUrl, "date-invalid-locale", {
    processors: [{ date: { field: "created", formats: ["yyyy"], locale: "invalid_locale" } }],
  });
  const invalidLocale = await request(baseUrl, "/_ingest/pipeline/date-invalid-locale/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "2010" } }],
  });
  assert.equal(invalidLocale.body.docs[0].doc.error.type, "ingest_processor_exception");
  assert.equal(invalidLocale.body.docs[0].doc.error.reason, "unable to parse date [2010]");
});

test("date failure handlers receive root-cause metadata for processors and pipelines", async (t) => {
  const baseUrl = await startServer(t);
  const failureFields = [
    { set: { field: "captured.message", value: "{{_ingest.on_failure_message}}" } },
    { set: { field: "captured.type", value: "{{_ingest.on_failure_processor_type}}" } },
    { set: { field: "captured.tag", value: "{{_ingest.on_failure_processor_tag}}" } },
    { set: { field: "captured.pipeline", value: "{{_ingest.on_failure_pipeline}}" } },
  ];
  const expectedCause = "failed to parse date field [not-a-date] with format [iso8601]";

  await putPipeline(baseUrl, "date-processor-failure-metadata", {
    processors: [
      {
        date: { field: "created", formats: ["ISO8601"] },
        tag: "date-failure",
        on_failure: failureFields,
      },
      { set: { field: "captured.after_failure_message", value: "{{_ingest.on_failure_message}}" } },
    ],
  });
  const processorFailure = await request(baseUrl, "/_ingest/pipeline/date-processor-failure-metadata/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "not-a-date" } }],
  });
  assert.equal(processorFailure.status, 200, JSON.stringify(processorFailure.body));
  assert.deepEqual(processorFailure.body.docs[0].doc._source.captured, {
    message: expectedCause,
    type: "date",
    tag: "date-failure",
    pipeline: "date-processor-failure-metadata",
    after_failure_message: "",
  });

  await putPipeline(baseUrl, "date-pipeline-failure-metadata", {
    processors: [{ date: { field: "created", formats: ["ISO8601"] }, tag: "pipeline-date-failure" }],
    on_failure: failureFields,
  });
  const pipelineFailure = await request(baseUrl, "/_ingest/pipeline/date-pipeline-failure-metadata/_simulate", "POST", {
    docs: [{ _index: "date-events", _source: { created: "not-a-date" } }],
  });
  assert.equal(pipelineFailure.status, 200, JSON.stringify(pipelineFailure.body));
  assert.deepEqual(pipelineFailure.body.docs[0].doc._source.captured, {
    message: expectedCause,
    type: "date",
    tag: "pipeline-date-failure",
    pipeline: "date-pipeline-failure-metadata",
  });
});

test("recover_failure_document restores the source and original write metadata", async (t) => {
  const baseUrl = await startServer(t);
  await putPipeline(baseUrl, "recover-failure-store", {
    processors: [
      { recover_failure_document: {} },
      { set: { field: "captured.current_index", value: "{{_index}}" } },
      { set: { field: "captured.current_id", value: "{{_id}}" } },
      { set: { field: "captured.current_routing", value: "{{_routing}}" } },
      { set: { field: "captured.previous_index", value: "{{_ingest.pre_recovery._index}}" } },
      { set: { field: "captured.previous_id", value: "{{_ingest.pre_recovery._id}}" } },
      { set: { field: "captured.previous_document_index", value: "{{_ingest.pre_recovery.document.index}}" } },
      { set: { field: "captured.previous_document_source", value: "{{_ingest.pre_recovery.document.source}}" } },
    ],
  });
  const failureSource = {
    "@timestamp": "2026-12-19T12:00:00Z",
    error: { type: "mapper_parsing_exception", message: "bad original mapping" },
    document: {
      index: "recovered-events",
      id: "recovered-id",
      routing: "recovered-route",
      source: { event: { action: "login" }, count: 3 },
    },
  };
  const simulated = await request(baseUrl, "/_ingest/pipeline/recover-failure-store/_simulate", "POST", {
    docs: [{ _index: "failure-events", _id: "failure-id", _routing: "failure-route", _source: failureSource }],
  });
  assert.equal(simulated.status, 200, JSON.stringify(simulated.body));
  assert.equal(simulated.body.docs[0].doc._index, "recovered-events");
  assert.equal(simulated.body.docs[0].doc._id, "recovered-id");
  assert.deepEqual(simulated.body.docs[0].doc._source, {
    event: { action: "login" },
    count: 3,
    captured: {
      current_index: "recovered-events",
      current_id: "recovered-id",
      current_routing: "recovered-route",
      previous_index: "failure-events",
      previous_id: "failure-id",
      previous_document_index: "recovered-events",
      previous_document_source: "",
    },
  });

  await putPipeline(baseUrl, "recover-failure-write", {
    processors: [{ recover_failure_document: {} }],
  });
  const written = await request(
    baseUrl,
    "/failure-store/_doc/failure-id?routing=failure-route&pipeline=recover-failure-write",
    "PUT",
    failureSource,
  );
  assert.equal(written.status, 201, JSON.stringify(written.body));
  assert.equal(written.body._index, "recovered-events");
  assert.equal(written.body._id, "recovered-id");
  const recovered = await request(baseUrl, "/recovered-events/_doc/recovered-id?routing=recovered-route", "GET");
  assert.equal(recovered.status, 200, JSON.stringify(recovered.body));
  assert.deepEqual(recovered.body._source, { event: { action: "login" }, count: 3 });

  for (const [id, source, reason] of [
    ["recover-missing-document", { error: {} }, "failure store document has unexpected structure, missing required [document] field"],
    ["recover-missing-source", { error: {}, document: { index: "events" } }, "failure store document has unexpected structure, missing required [document.source] field"],
    ["recover-missing-error", { document: { source: {} } }, "failure store document has unexpected structure, missing required [error] field"],
  ]) {
    await putPipeline(baseUrl, id, { processors: [{ recover_failure_document: {} }] });
    const invalid = await request(baseUrl, `/_ingest/pipeline/${id}/_simulate`, "POST", {
      docs: [{ _index: "failure-events", _source: source }],
    });
    assert.equal(invalid.body.docs[0].doc.error.reason, reason);
  }
});
