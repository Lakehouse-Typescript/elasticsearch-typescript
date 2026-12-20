import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function requestRaw(baseUrl, path, method, body) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    body,
  });
  return { status: response.status, body: await response.json() };
}

async function openServer(dataPath) {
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
  return { server, baseUrl: "http://127.0.0.1:" + address.port };
}

async function startServer(t) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ingest-pipeline-limits-"));
  const opened = await openServer(dataPath);
  t.after(async () => {
    await close(opened.server);
    await rm(dataPath, { recursive: true, force: true });
  });
  return opened.baseUrl;
}

async function setSettings(baseUrl, persistent) {
  return request(baseUrl, "/_cluster/settings", "PUT", { persistent });
}

test("ingest pipeline limit defaults and dynamic pipeline-count enforcement match 9.6", async (t) => {
  const baseUrl = await startServer(t);
  const defaults = await request(baseUrl, "/_cluster/settings?include_defaults=true&flat_settings=true");
  assert.equal(defaults.status, 200);
  assert.equal(defaults.body.defaults["ingest.pipeline.max_pipelines"], "10000");
  assert.equal(defaults.body.defaults["ingest.pipeline.max_pipeline_size"], "1mb");
  assert.equal(defaults.body.defaults["ingest.pipeline.max_total_metadata_size"], "25mb");

  const settings = await setSettings(baseUrl, {
    "ingest.pipeline.max_pipelines": 1,
    "ingest.pipeline.max_pipeline_size": "1kb",
    "ingest.pipeline.max_total_metadata_size": "1kb",
  });
  assert.equal(settings.status, 200, JSON.stringify(settings.body));
  const first = await request(baseUrl, "/_ingest/pipeline/first", "PUT", { processors: [] });
  assert.equal(first.status, 200, JSON.stringify(first.body));
  const storedFirst = await request(baseUrl, "/_ingest/pipeline/first");
  assert.equal(typeof storedFirst.body.first.created_date_millis, "number");
  assert.equal(typeof storedFirst.body.first.modified_date_millis, "number");
  const createdAt = storedFirst.body.first.created_date_millis;
  const modifiedAt = storedFirst.body.first.modified_date_millis;
  const rejectedCreate = await request(baseUrl, "/_ingest/pipeline/second", "PUT", { processors: [] });
  assert.equal(rejectedCreate.status, 400);
  assert.match(rejectedCreate.body.error.reason, /maximum number of pipelines \[1\]/u);

  const updateExisting = await request(baseUrl, "/_ingest/pipeline/first", "PUT", { processors: [] });
  assert.equal(updateExisting.status, 200, JSON.stringify(updateExisting.body));
  const updatedFirst = await request(baseUrl, "/_ingest/pipeline/first");
  assert.equal(updatedFirst.body.first.created_date_millis, createdAt);
  assert.equal(updatedFirst.body.first.modified_date_millis, modifiedAt);
  const deleted = await request(baseUrl, "/_ingest/pipeline/first", "DELETE");
  assert.equal(deleted.status, 200);
  const createdAfterDelete = await request(baseUrl, "/_ingest/pipeline/second", "PUT", { processors: [] });
  assert.equal(createdAfterDelete.status, 200, JSON.stringify(createdAfterDelete.body));

  const invalid = await setSettings(baseUrl, { "ingest.pipeline.max_pipelines": 0 });
  assert.equal(invalid.status, 400);
  const managedProperty = await request(baseUrl, "/_ingest/pipeline/managed", "PUT", {
    created_date_millis: 1,
    processors: [],
  });
  assert.equal(managedProperty.status, 400);
  assert.match(managedProperty.body.error.reason, /managed by the system: created_date_millis/u);
});

test("ingest pipeline stored-size checks use serialized bytes after the raw-body pre-filter", async (t) => {
  const baseUrl = await startServer(t);
  const configured = await setSettings(baseUrl, {
    "ingest.pipeline.max_pipeline_size": "18b",
    "ingest.pipeline.max_total_metadata_size": "1kb",
  });
  assert.equal(configured.status, 200, JSON.stringify(configured.body));

  const compact = "{\"processors\":[]}";
  assert.equal(Buffer.byteLength(compact), 17);
  const storedSizeRejected = await requestRaw(baseUrl, "/_ingest/pipeline/x", "PUT", compact);
  assert.equal(storedSizeRejected.status, 400);
  assert.match(storedSizeRejected.body.error.reason, /of size \[79b\]/u);
  assert.match(storedSizeRejected.body.error.reason, /ingest\.pipeline\.max_pipeline_size/u);

  const rawBodyRejected = await requestRaw(baseUrl, "/_ingest/pipeline/x", "PUT", " ".repeat(2) + compact);
  assert.equal(rawBodyRejected.status, 413);
  assert.match(rawBodyRejected.body.error.reason, /request body exceeds 18 bytes/u);
});

test("ingest pipeline total metadata limits allow non-growing replacement and reject growth", async (t) => {
  const baseUrl = await startServer(t);
  const configured = await setSettings(baseUrl, {
    "ingest.pipeline.max_pipeline_size": "1kb",
    "ingest.pipeline.max_total_metadata_size": "200b",
  });
  assert.equal(configured.status, 200, JSON.stringify(configured.body));

  for (const id of ["a", "b"]) {
    const created = await request(baseUrl, "/_ingest/pipeline/" + id, "PUT", { processors: [] });
    assert.equal(created.status, 200, JSON.stringify(created.body));
  }
  const aggregateRejected = await request(baseUrl, "/_ingest/pipeline/c", "PUT", { processors: [] });
  assert.equal(aggregateRejected.status, 400);
  assert.match(aggregateRejected.body.error.reason, /total size of all ingest pipelines/u);
  assert.match(aggregateRejected.body.error.reason, /ingest\.pipeline\.max_total_metadata_size/u);

  const lowered = await setSettings(baseUrl, { "ingest.pipeline.max_total_metadata_size": "150b" });
  assert.equal(lowered.status, 200, JSON.stringify(lowered.body));
  const sameSizeReplacement = await request(baseUrl, "/_ingest/pipeline/a", "PUT", { processors: [] });
  assert.equal(sameSizeReplacement.status, 200, JSON.stringify(sameSizeReplacement.body));
  const growingReplacement = await request(baseUrl, "/_ingest/pipeline/a", "PUT", {
    description: "x",
    processors: [],
  });
  assert.equal(growingReplacement.status, 400);
  assert.match(growingReplacement.body.error.reason, /total size of all ingest pipelines/u);
});

test("ingest pipeline serialized sizes remain available after a durable restart", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-ingest-pipeline-limits-restart-"));
  let opened = await openServer(dataPath);
  t.after(async () => {
    await close(opened.server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const configured = await setSettings(opened.baseUrl, {
    "ingest.pipeline.max_pipeline_size": "1kb",
    "ingest.pipeline.max_total_metadata_size": "200b",
  });
  assert.equal(configured.status, 200, JSON.stringify(configured.body));
  for (const id of ["a", "b"]) {
    const created = await request(opened.baseUrl, "/_ingest/pipeline/" + id, "PUT", { processors: [] });
    assert.equal(created.status, 200, JSON.stringify(created.body));
  }
  const firstBeforeRestart = await request(opened.baseUrl, "/_ingest/pipeline/a");
  const createdAt = firstBeforeRestart.body.a.created_date_millis;
  await close(opened.server);
  opened = await openServer(dataPath);

  const lowered = await setSettings(opened.baseUrl, { "ingest.pipeline.max_total_metadata_size": "150b" });
  assert.equal(lowered.status, 200, JSON.stringify(lowered.body));
  const unchanged = await request(opened.baseUrl, "/_ingest/pipeline/a", "PUT", { processors: [] });
  assert.equal(unchanged.status, 200, JSON.stringify(unchanged.body));
  const afterRestart = await request(opened.baseUrl, "/_ingest/pipeline/a");
  assert.equal(afterRestart.body.a.created_date_millis, createdAt);
  const growing = await request(opened.baseUrl, "/_ingest/pipeline/a", "PUT", {
    description: "x",
    processors: [],
  });
  assert.equal(growing.status, 400);
  assert.match(growing.body.error.reason, /total size of all ingest pipelines/u);
});
