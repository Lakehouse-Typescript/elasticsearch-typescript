import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function query(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL IP functions provide 9.6 CIDR matching and IPv4 and IPv6 prefixes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-ip-"));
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
    const baseUrl = `http://127.0.0.1:${address.port}`;

    const results = await query(baseUrl, 'ROW ip4 = TO_IP("1.2.3.4"), ip6 = TO_IP("fe80::cae2:65ff:fece:feb9"), invalid = TO_IP("300.1.1.1") | EVAL ip4_prefix = IP_PREFIX(ip4, 24, 0), ip6_prefix = IP_PREFIX(ip6, 0, 112), any_ipv4_range = CIDR_MATCH(ip4, "10.0.0.0/8", "1.2.3.0/24"), ipv6_range = CIDR_MATCH(ip6, "fe80::/10"), miss = CIDR_MATCH(ip4, "10.0.0.0/8"), null_block = CIDR_MATCH(ip4, "1.2.3.0/24", NULL), all_ipv4 = IP_PREFIX(ip4, 0, 0), all_ipv6 = IP_PREFIX(ip6, 0, 0), cast_ip = CAST("192.0.2.1" AS ip)');
    assert.equal(results.status, 200, JSON.stringify(results.body));
    assert.deepEqual(results.body.values, [[
      "1.2.3.4", "fe80::cae2:65ff:fece:feb9", null,
      "1.2.3.0", "fe80::cae2:65ff:fece:0", true, true, false, null, "0.0.0.0", "::", "192.0.2.1",
    ]]);
    assert.deepEqual(results.body.columns.map((column) => column.type), [
      "ip", "ip", "ip", "ip", "ip", "boolean", "boolean", "boolean", "boolean", "ip", "ip", "ip",
    ]);

    const invalidV4Prefix = await query(baseUrl, 'ROW prefix = IP_PREFIX(TO_IP("1.2.3.4"), 33, 0)');
    assert.equal(invalidV4Prefix.status, 400);
    const invalidV6Prefix = await query(baseUrl, 'ROW prefix = IP_PREFIX(TO_IP("::1"), 0, 129)');
    assert.equal(invalidV6Prefix.status, 400);
    const invalidArity = await query(baseUrl, 'ROW match = CIDR_MATCH(TO_IP("1.2.3.4"))');
    assert.equal(invalidArity.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
