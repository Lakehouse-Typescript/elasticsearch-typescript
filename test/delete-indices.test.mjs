import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { listenElasticsearchServer } from "../dist/index.js";

test("Delete indices resolves names and options before changing indices", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elastic-delete-indices-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${server.address().port}`;
  const request = async (path, method = "GET", body) => {
    const response = await fetch(base + path, {
      method, headers: { "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    await response.arrayBuffer();
    return response.status;
  };
  for (const name of ["logs-one", "logs-two", "keep"]) {
    assert.equal(await request("/" + name, "PUT", { settings: { number_of_replicas: 0 },
      ...(name === "keep" ? { aliases: { "keep-alias": {} } } : {}) }), 200);
  }
  assert.equal(await request("/logs-one,missing", "DELETE"), 404);
  assert.equal(await request("/logs-one", "HEAD"), 200);
  assert.equal(await request("/keep-alias", "DELETE"), 400);
  assert.equal(await request("/keep", "HEAD"), 200);
  assert.equal(await request("/missing?ignore_unavailable=true", "DELETE"), 200);
  assert.equal(await request("/missing?ignore_unavailable=true&allow_no_indices=false", "DELETE"), 404);
  assert.equal(await request("/logs-*", "DELETE"), 400);
  assert.equal(await request("/logs-one,missing,logs-two?ignore_unavailable=true", "DELETE"), 200);
  assert.equal(await request("/logs-one", "HEAD"), 404);
  assert.equal(await request("/logs-two", "HEAD"), 404);
  assert.equal(await request("/keep", "HEAD"), 200);

  assert.equal(await request("/_cluster/settings", "PUT", {
    persistent: { "action.destructive_requires_name": false },
  }), 200);
  assert.equal(await request("/logs-*?expand_wildcards=none", "DELETE"), 400);
  for (const name of ["logs-three", "logs-four"]) {
    assert.equal(await request("/" + name, "PUT", { settings: { number_of_replicas: 0 } }), 200);
  }
  assert.equal(await request("/logs-hidden", "PUT", {
    settings: { number_of_replicas: 0, "index.hidden": true }, aliases: { "logs-public-alias": {} },
  }), 200);
  assert.equal(await request("/logs-*,-logs-four", "DELETE"), 200);
  assert.equal(await request("/logs-three", "HEAD"), 404);
  assert.equal(await request("/logs-four", "HEAD"), 200);
  assert.equal(await request("/logs-hidden", "HEAD"), 200);
});
