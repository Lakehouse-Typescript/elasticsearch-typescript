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

test("lookup-mode indices require one primary shard, including template settings", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-lookup-index-mode-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const defaultShards = await request(baseUrl, "/lookup-default", "PUT", {
      settings: { "index.mode": "lookup" },
    });
    assert.equal(defaultShards.status, 200, JSON.stringify(defaultShards.body));

    const oneShard = await request(baseUrl, "/lookup-one-shard", "PUT", {
      settings: { "index.mode": "lookup", "index.number_of_shards": 1 },
    });
    assert.equal(oneShard.status, 200, JSON.stringify(oneShard.body));

    const multipleShards = await request(baseUrl, "/lookup-multiple-shards", "PUT", {
      settings: { "index.mode": "lookup", "index.number_of_shards": 2 },
    });
    assert.equal(multipleShards.status, 400, JSON.stringify(multipleShards.body));
    assert.equal(
      multipleShards.body.error.reason,
      "index with [lookup] mode must have [index.number_of_shards] set to 1 or unset; provided 2",
    );

    const template = await request(baseUrl, "/_index_template/lookup-multiple-shards-template", "PUT", {
      index_patterns: ["lookup-from-template-*"],
      template: {
        settings: { "index.mode": "lookup", "index.number_of_shards": 2 },
      },
    });
    assert.equal(template.status, 200, JSON.stringify(template.body));

    const templateIndex = await request(baseUrl, "/lookup-from-template-invalid", "PUT");
    assert.equal(templateIndex.status, 400, JSON.stringify(templateIndex.body));
    assert.equal(
      templateIndex.body.error.reason,
      "index with [lookup] mode must have [index.number_of_shards] set to 1 or unset; provided 2",
    );
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
