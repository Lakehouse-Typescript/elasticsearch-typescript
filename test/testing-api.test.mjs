import assert from "node:assert/strict";
import { access } from "node:fs/promises";
import test from "node:test";
import { createElasticsearchTestServer } from "elasticsearch-typescript/testing";

test("public testing subpath starts a local server with temporary storage", async () => {
  const elasticsearch = await createElasticsearchTestServer();
  const dataPath = elasticsearch.dataPath;
  assert.equal(elasticsearch.address.host, "127.0.0.1");
  assert.ok(elasticsearch.address.port > 0);
  assert.equal(elasticsearch.url, `http://${elasticsearch.address.host}:${elasticsearch.address.port}`);

  try {
    const response = await fetch(`${elasticsearch.url}/`);
    assert.equal(response.status, 200);
  } finally {
    await Promise.all([elasticsearch.close(), elasticsearch.close()]);
  }

  await assert.rejects(access(dataPath), { code: "ENOENT" });
});

test("async disposal closes the server and removes temporary storage", async () => {
  const elasticsearch = await createElasticsearchTestServer();
  const dataPath = elasticsearch.dataPath;

  await elasticsearch[Symbol.asyncDispose]();

  await assert.rejects(access(dataPath), { code: "ENOENT" });
});
