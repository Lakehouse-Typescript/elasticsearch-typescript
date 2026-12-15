import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

test("resolved indices require read privileges and restricted grants fail closed", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "index-authorization-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: true, elasticPassword: "test-password", httpTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const basic = (name, password) => `Basic ${Buffer.from(`${name}:${password}`).toString("base64")}`;
    const admin = basic("elastic", "test-password");
    async function request(path, method, body, authorization = admin) {
      const response = await fetch(base + path, {
        method, headers: { authorization, "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json() };
    }
    for (const [name, role] of [
      ["reader", { indices: [{ names: ["visible"], privileges: ["read"] }] }],
      ["restricted", { indices: [{ names: ["visible"], privileges: ["read"], query: '{"term":{"group":"a"}}' }] }],
      ["observer", { cluster: ["monitor"], indices: [] }],
    ]) {
      assert.equal((await request(`/_security/role/${name}`, "PUT", role)).status, 200);
      assert.equal((await request(`/_security/user/${name}`, "PUT", { password: "test-password", roles: [name] })).status, 200);
    }
    for (const index of ["visible", "private"]) {
      assert.equal((await request(`/${index}`, "PUT", {})).status, 200);
      assert.equal((await request(`/${index}/_doc/1?refresh=true`, "PUT", { group: "a" })).status, 201);
    }
    const reader = basic("reader", "test-password");
    assert.equal((await request("/visible/_search", "GET", undefined, reader)).status, 200);
    assert.equal((await request("/_all/_search", "GET", undefined, reader)).status, 403);
    assert.equal((await request("/visible,private/_search", "GET", undefined, reader)).status, 403);
    assert.equal((await request("/visible/_search", "GET", undefined, basic("restricted", "test-password"))).status, 403);
    assert.equal((await request("/_all/_search", "GET", undefined, basic("observer", "test-password"))).status, 403);
    assert.equal((await request("/_query", "POST", { query: "FROM private | LIMIT 1" }, reader)).status, 403);
    assert.equal((await request("/_fleet/_fleet_msearch", "POST", { searches: [{ header: {}, body: {} }] }, reader)).status, 403);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
