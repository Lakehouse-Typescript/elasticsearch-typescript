import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { parseEsqlUriParts } from "../dist/core/esql-uri-parts.js";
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
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-uri-parts-"));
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

test("ES|QL URI_PARTS extracts typed URI components into prefixed fields", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW uri = "http://user:pass@www.example.com:8080/foo.gif?key=1#fragment"
    | URI_PARTS parts = uri
    | KEEP parts.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "parts.domain", type: "keyword" },
    { name: "parts.fragment", type: "keyword" },
    { name: "parts.path", type: "keyword" },
    { name: "parts.extension", type: "keyword" },
    { name: "parts.port", type: "integer" },
    { name: "parts.query", type: "keyword" },
    { name: "parts.scheme", type: "keyword" },
    { name: "parts.user_info", type: "keyword" },
    { name: "parts.username", type: "keyword" },
    { name: "parts.password", type: "keyword" },
  ]);
  assert.deepEqual(result.body.values, [[
    "www.example.com",
    "fragment",
    "/foo.gif",
    "gif",
    8080,
    "key=1",
    "http",
    "user:pass",
    "user",
    "pass",
  ]]);
});

test("ES|QL URI_PARTS decodes URI components and handles missing pieces", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW uri = "https://elastic.co/a%20b/file.?q=hello%20world#part%20two"
    | URI_PARTS p = uri
    | KEEP p.domain, p.path, p.extension, p.port, p.query, p.fragment, p.username, p.password`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.values, [[
    "elastic.co",
    "/a b/file.",
    "",
    null,
    "q=hello world",
    "part two",
    null,
    null,
  ]]);
});

test("ES|QL URI_PARTS returns null components with warnings for invalid and multi-value inputs", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW invalid = "not a valid url", missing = NULL,
      many = ["https://one.test/path", "https://two.test/path"]
    | URI_PARTS invalid_parts = invalid
    | URI_PARTS null_parts = missing
    | URI_PARTS many_parts = many
    | KEEP invalid_parts.domain, null_parts.domain, many_parts.domain`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.values, [[null, null, null]]);
  assert.ok(result.warning);
  assert.match(result.warning, /\[URI_PARTS\] unable to parse URI \[not a valid url\]/);
  assert.match(result.warning, /\[URI_PARTS\] This command doesn't support multi-value input/);
});

test("ES|QL URI_PARTS validates its expression type and command syntax", async (t) => {
  const baseUrl = await startServer(t);
  const wrongType = await query(baseUrl, "ROW value = 42 | URI_PARTS p = value");
  assert.equal(wrongType.status, 400);
  assert.match(JSON.stringify(wrongType.body), /Input for URI_PARTS must be of type \[string\] but is \[long\]/);

  const invalidSyntax = await query(baseUrl, "ROW value = \"https://example.test\" | URI_PARTS value");
  assert.equal(invalidSyntax.status, 400);
  assert.match(JSON.stringify(invalidSyntax.body), /URI_PARTS requires \[prefix = expression\]/);
});

test("URI component parsing follows Elasticsearch 9.6 URI examples", () => {
  assert.deepEqual(parseEsqlUriParts("http://www.google.com"), {
    domain: "www.google.com",
    fragment: null,
    path: "",
    extension: null,
    port: null,
    query: null,
    scheme: "http",
    user_info: null,
    username: null,
    password: null,
  });
  assert.deepEqual(parseEsqlUriParts("https://user:@Host.test:88/foo with spaces/file.#part"), {
    domain: "Host.test",
    fragment: "part",
    path: "/foo with spaces/file.",
    extension: "",
    port: 88,
    query: null,
    scheme: "https",
    user_info: "user:",
    username: "user",
    password: "",
  });
  assert.deepEqual(parseEsqlUriParts("ldap://[2001:db8::7]/c=GB?objectClass?one"), {
    domain: "[2001:db8::7]",
    fragment: null,
    path: "/c=GB",
    extension: null,
    port: null,
    query: "objectClass?one",
    scheme: "ldap",
    user_info: null,
    username: null,
    password: null,
  });
  assert.deepEqual(parseEsqlUriParts("mailto:user@example.com"), {
    domain: null,
    fragment: null,
    path: null,
    extension: null,
    port: null,
    query: null,
    scheme: "mailto",
    user_info: null,
    username: null,
    password: null,
  });
});
