import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { shardForDocument } from "../dist/core/routing.js";

test("bulk creates multiple indices while preserving generated IDs and item order", {
  timeout: 15_000,
}, async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-auto-create-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const response = await fetch(`${base}/_bulk?refresh=true`, {
      method: "POST", signal: AbortSignal.timeout(10_000),
      headers: { "content-type": "application/x-ndjson" },
      body: [
        { index: { _index: "first" } }, { value: 1 },
        { index: { _index: "second", _id: "two" } }, { value: 2 },
        { index: { _index: "first", _id: "three" } }, { value: 3 },
      ].map(JSON.stringify).join("\n") + "\n",
    });
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.errors, false);
    assert.deepEqual(body.items.map(({ index }) => index._index), ["first", "second", "first"]);
    assert.match(body.items[0].index._id, /^[0-9a-f-]{36}$/);
    assert.deepEqual(body.items.slice(1).map(({ index }) => index._id), ["two", "three"]);
    assert.deepEqual(body.items.map(({ index }) => index.status), [201, 201, 201]);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("bulk missing deletes are not_found results without failing the request", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-status-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const address = server.address();
    const response = await fetch(`http://127.0.0.1:${address.port}/_bulk`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: [
        { index: { _index: "items", _id: "a" } }, { value: 1 },
        { index: { _index: "items", _id: "a" } }, { value: 2 },
        { delete: { _index: "items", _id: "missing" } },
      ].map(JSON.stringify).join("\n") + "\n",
    });
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.errors, false);
    assert.deepEqual(body.items.map((item) => Object.values(item)[0].status), [201, 200, 404]);
    assert.deepEqual(body.items[0].index._shards, { total: 1, successful: 1, failed: 0 });
    const missing = body.items[2].delete;
    assert.equal(missing._index, "items");
    assert.equal(missing._id, "missing");
    assert.equal(missing.result, "not_found");
    assert.equal(missing.status, 404);
    assert.equal(missing._version, 1);
    assert.ok(Number.isSafeInteger(missing._seq_no));
    assert.equal(missing._primary_term, 1);
    assert.deepEqual(missing._shards, { total: 1, successful: 1, failed: 0 });

    const missingIndex = await fetch(`http://127.0.0.1:${address.port}/_bulk`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: `${JSON.stringify({ delete: { _index: "missing-index", _id: "missing" } })}\n`,
    });
    const missingIndexBody = await missingIndex.json();
    assert.equal(missingIndexBody.errors, true);
    assert.equal(missingIndexBody.items[0].delete.error.type, "index_not_found_exception");
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("bulk shard-log flush failures remain per-item errors", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-flush-error-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const address = server.address();
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const first = await fetch(`${baseUrl}/_bulk`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: `${JSON.stringify({ index: { _index: "items", _id: "initial" } })}\n${JSON.stringify({ value: 0 })}\n`,
    });
    assert.equal((await first.json()).errors, false);
    const eventLines = (await readFile(join(dataPath, "translog", "events.jsonl"), "utf8"))
      .trim().split("\n").map((line) => JSON.parse(line));
    const metadata = eventLines.find((event) => event.type === "create-index" && event.metadata.name === "items").metadata;
    const historyPath = join(dataPath, "shards", Buffer.from(metadata.uuid).toString("hex"), "0", "history.jsonl");
    await rm(historyPath, { force: true });
    await mkdir(historyPath, { recursive: true });

    const response = await fetch(`${baseUrl}/_bulk`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body: `${JSON.stringify({ index: { _index: "items", _id: "a" } })}\n${JSON.stringify({ value: 1 })}\n`,
    });
    assert.equal(response.status, 200);
    const body = await response.json();
    assert.equal(body.errors, true);
    assert.equal(body.items[0].index.status, 500);
    assert.equal(body.items[0].index.error.type, "internal_server_error");
    assert.equal(body.items[0].index.result, undefined);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("bulk flush failures affect only their shard and can be retried", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "bulk-shard-failure-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  let historyPath;
  let backupPath;
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const request = (path, method, body, contentType = "application/json") => fetch(base + path, {
      method, headers: { "content-type": contentType }, body,
    }).then(async (response) => ({ status: response.status, body: await response.json() }));
    assert.equal((await request("/records", "PUT", JSON.stringify({
      settings: { number_of_shards: 2, number_of_replicas: 0 },
    }))).status, 200);
    const events = (await readFile(join(dataPath, "translog", "events.jsonl"), "utf8"))
      .trim().split("\n").map(JSON.parse);
    const metadata = events.find((event) => event.type === "create-index" && event.metadata.name === "records").metadata;
    const ids = [[], []];
    for (let n = 0; ids.some((group) => group.length < 4); n++) {
      const id = String(n);
      ids[shardForDocument(metadata, id)].push(id);
    }
    const bulk = (actions) => request("/_bulk", "POST", actions.map((value) => JSON.stringify(value)).join("\n") + "\n",
      "application/x-ndjson");
    assert.equal((await bulk([
      { index: { _index: "records", _id: ids[0][0] } }, { value: 0 },
      { index: { _index: "records", _id: ids[1][0] } }, { value: 0 },
    ])).body.errors, false);
    historyPath = join(dataPath, "shards", Buffer.from(metadata.uuid).toString("hex"), "0", "history.jsonl");
    backupPath = historyPath + ".backup";
    await rename(historyPath, backupPath);
    await mkdir(historyPath);
    const result = (await bulk([
      { index: { _index: "records", _id: ids[0][1] } }, { value: 1 },
      { index: { _index: "records", _id: ids[1][1] } }, { value: 1 },
      { delete: { _index: "records", _id: ids[0][0] } },
      { update: { _index: "records", _id: ids[1][0] } }, { doc: { value: 2 } },
    ])).body;
    assert.equal(result.errors, true);
    assert.deepEqual(result.items.map((item) => Object.values(item)[0].status), [500, 201, 500, 200]);
    assert.equal((await bulk([{ index: { _index: "records", _id: ids[1][2] } }, { value: 3 }])).body.errors, false);
    await rm(historyPath, { recursive: true });
    await rename(backupPath, historyPath);
    historyPath = undefined;
    assert.equal((await bulk([{ index: { _index: "records", _id: ids[0][2] } }, { value: 3 }])).body.errors, false);
  } finally {
    if (historyPath && backupPath) {
      await rm(historyPath, { recursive: true, force: true });
      await rename(backupPath, historyPath).catch(() => undefined);
    }
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
