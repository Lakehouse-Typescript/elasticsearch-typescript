import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { parseEsqlRegisteredDomain } from "../dist/core/esql-registered-domain.js";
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
  return { status: response.status, warning: response.headers.get("warning"), body: await response.json() };
}

async function startServer(t) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-registered-domain-"));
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

test("ES|QL REGISTERED_DOMAIN creates four typed prefixed columns", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW domain = "www.example.co.uk"
    | REGISTERED_DOMAIN parts = domain
    | KEEP parts.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "parts.domain", type: "keyword" },
    { name: "parts.registered_domain", type: "keyword" },
    { name: "parts.top_level_domain", type: "keyword" },
    { name: "parts.subdomain", type: "keyword" },
  ]);
  assert.deepEqual(result.body.values, [["www.example.co.uk", "example.co.uk", "co.uk", "www"]]);
});

test("ES|QL REGISTERED_DOMAIN returns null fields for invalid and multi-value inputs", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW invalid = "$", unknown = "foo.bar.baz", blank = "  ", missing = NULL,
      many = ["www.example.com", "elastic.co"]
    | REGISTERED_DOMAIN invalid_parts = invalid
    | REGISTERED_DOMAIN unknown_parts = unknown
    | REGISTERED_DOMAIN blank_parts = blank
    | REGISTERED_DOMAIN null_parts = missing
    | REGISTERED_DOMAIN many_parts = many
    | KEEP invalid_parts.domain, unknown_parts.domain, blank_parts.domain, null_parts.domain, many_parts.domain`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.values, [[null, null, null, null, null]]);
  assert.ok(result.warning);
  assert.match(result.warning, /\[REGISTERED_DOMAIN\] Invalid domain \[\$\]/);
  assert.match(result.warning, /\[REGISTERED_DOMAIN\] Invalid domain \[foo\.bar\.baz\]/);
  assert.match(result.warning, /\[REGISTERED_DOMAIN\] This command doesn't support multi-value input/);
});

test("ES|QL REGISTERED_DOMAIN validates string input and command syntax", async (t) => {
  const baseUrl = await startServer(t);
  const wrongType = await query(baseUrl, "ROW value = 42 | REGISTERED_DOMAIN p = value");
  assert.equal(wrongType.status, 400);
  assert.match(JSON.stringify(wrongType.body), /Input for REGISTERED_DOMAIN must be of type \[string\] but is \[long\]/);

  const invalidSyntax = await query(baseUrl, "ROW value = \"www.example.com\" | REGISTERED_DOMAIN value");
  assert.equal(invalidSyntax.status, 400);
  assert.match(JSON.stringify(invalidSyntax.body), /REGISTERED_DOMAIN requires \[prefix = expression\]/);
});

test("registered-domain parsing follows the Elasticsearch Java suffix matcher", () => {
  assert.deepEqual(parseEsqlRegisteredDomain("www.example.co.uk"), {
    domain: "www.example.co.uk",
    registered_domain: "example.co.uk",
    top_level_domain: "co.uk",
    subdomain: "www",
  });
  assert.deepEqual(parseEsqlRegisteredDomain("elastic.co"), {
    domain: "elastic.co",
    registered_domain: "elastic.co",
    top_level_domain: "co",
    subdomain: null,
  });
  assert.deepEqual(parseEsqlRegisteredDomain("content-autofill.googleapis.com"), {
    domain: "content-autofill.googleapis.com",
    registered_domain: "googleapis.com",
    top_level_domain: "com",
    subdomain: "content-autofill",
  });
  assert.deepEqual(parseEsqlRegisteredDomain("com"), {
    domain: "com",
    registered_domain: null,
    top_level_domain: "com",
    subdomain: null,
  });
  assert.deepEqual(parseEsqlRegisteredDomain("global.ssl.fastly.net"), {
    domain: "global.ssl.fastly.net",
    registered_domain: "global.ssl.fastly.net",
    top_level_domain: "ssl.fastly.net",
    subdomain: null,
  });
  assert.deepEqual(parseEsqlRegisteredDomain("1.www.global.ssl.fastly.net"), {
    domain: "1.www.global.ssl.fastly.net",
    registered_domain: "global.ssl.fastly.net",
    top_level_domain: "ssl.fastly.net",
    subdomain: "1.www",
  });
  assert.deepEqual(parseEsqlRegisteredDomain("foo.blogspot.com"), {
    domain: "foo.blogspot.com",
    registered_domain: "blogspot.com",
    top_level_domain: "com",
    subdomain: "foo",
  });
  assert.deepEqual(parseEsqlRegisteredDomain("www.city.kawasaki.jp"), {
    domain: "www.city.kawasaki.jp",
    registered_domain: "city.kawasaki.jp",
    top_level_domain: "kawasaki.jp",
    subdomain: "www",
  });
  assert.equal(parseEsqlRegisteredDomain("foo.bar.baz"), null);
  assert.equal(parseEsqlRegisteredDomain("  "), null);
});
