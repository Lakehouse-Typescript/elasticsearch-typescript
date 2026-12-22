import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Client } from "@elastic/elasticsearch";
import { listenElasticsearchServer } from "../dist/index.js";

test("official JavaScript client receives upstream bulk missing-delete semantics", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-client-interop-"));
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
  const client = new Client({ node: `http://127.0.0.1:${address.port}` });

  try {
    const response = await client.bulk({
      operations: [
        { index: { _index: "interop-items", _id: "present" } },
        { value: 1 },
        { delete: { _index: "interop-items", _id: "missing" } },
      ],
    });
    const body = response.body ?? response;
    assert.equal(body.errors, false);
    const missing = body.items[1]?.delete;
    assert.equal(missing._index, "interop-items");
    assert.equal(missing._id, "missing");
    assert.equal(missing.result, "not_found");
    assert.equal(missing.status, 404);
    assert.equal(missing._version, 1);
    assert.ok(Number.isSafeInteger(missing._seq_no));
    assert.equal(missing._primary_term, 1);
  } finally {
    await client.close();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
