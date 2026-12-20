import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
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
  return { status: response.status, warning: response.headers.get("warning"), body: await response.json() };
}

async function startServer(t) {
  const rootPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-user-agent-"));
  const dataPath = join(rootPath, "data");
  const configPath = join(rootPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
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
    await rm(rootPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return { baseUrl: `http://127.0.0.1:${address.port}`, configPath };
}

test("ES|QL USER_AGENT returns typed default parser fields", async (t) => {
  const { baseUrl } = await startServer(t);
  const result = await query(baseUrl, `ROW ua = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_2) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/33.0.1750.149 Safari/537.36"
    | USER_AGENT ua_parsed = ua WITH { extract_device_type: true }
    | KEEP ua_parsed.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "ua_parsed.name", type: "keyword" },
    { name: "ua_parsed.version", type: "keyword" },
    { name: "ua_parsed.os.name", type: "keyword" },
    { name: "ua_parsed.os.version", type: "keyword" },
    { name: "ua_parsed.os.full", type: "keyword" },
    { name: "ua_parsed.device.name", type: "keyword" },
    { name: "ua_parsed.device.type", type: "keyword" },
  ]);
  assert.deepEqual(result.body.values, [[
    "Chrome",
    "33.0.1750.149",
    "Mac OS X",
    "10.9.2",
    "Mac OS X 10.9.2",
    "Mac",
    "Desktop",
  ]]);
});

test("ES|QL USER_AGENT emits only selected properties in request order", async (t) => {
  const { baseUrl } = await startServer(t);
  const result = await query(baseUrl, `ROW ua = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_2) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/33.0.1750.149 Safari/537.36"
    | USER_AGENT ua_parsed = ua WITH { properties: ["device", "name"] }
    | KEEP ua_parsed.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "ua_parsed.device.name", type: "keyword" },
    { name: "ua_parsed.name", type: "keyword" },
  ]);
  assert.deepEqual(result.body.values, [["Mac", "Chrome"]]);
});

test("ES|QL USER_AGENT returns nulls for missing, blank, unknown, and multivalue inputs", async (t) => {
  const { baseUrl } = await startServer(t);
  const result = await query(baseUrl, `ROW missing = NULL, blank = "  ", unknown = "unknown browser", many = ["Chrome/33", "Firefox/128"]
    | USER_AGENT missing_parsed = missing WITH { properties: ["name"] }
    | USER_AGENT blank_parsed = blank WITH { properties: ["name"] }
    | USER_AGENT unknown_parsed = unknown WITH { properties: ["name"] }
    | USER_AGENT many_parsed = many WITH { properties: ["name"] }
    | KEEP missing_parsed.name, blank_parsed.name, unknown_parsed.name, many_parsed.name`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.values, [[null, null, null, null]]);
  assert.ok(result.warning);
  assert.match(result.warning, /USER_AGENT.*multi-value input/);
});

test("ES|QL USER_AGENT validates expression types, syntax, and properties", async (t) => {
  const { baseUrl } = await startServer(t);
  const wrongType = await query(baseUrl, "ROW value = 42 | USER_AGENT parsed = value");
  assert.equal(wrongType.status, 400);
  assert.match(JSON.stringify(wrongType.body), /Input for USER_AGENT must be of type \[string\] but is \[long\]/);

  const invalidSyntax = await query(baseUrl, "ROW value = \"Chrome/33\" | USER_AGENT value");
  assert.equal(invalidSyntax.status, 400);
  assert.match(JSON.stringify(invalidSyntax.body), /USER_AGENT requires \[prefix = expression\]/);

  const invalidProperty = await query(baseUrl, "ROW value = \"Chrome/33\" | USER_AGENT parsed = value WITH { properties: [\"agent\"] }");
  assert.equal(invalidProperty.status, 400);
  assert.match(JSON.stringify(invalidProperty.body), /Unknown property \[agent\] in USER_AGENT/);
});

test("ES|QL USER_AGENT loads custom regex files from config at startup", async (t) => {
  const rootPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-user-agent-custom-"));
  const dataPath = join(rootPath, "data");
  const configPath = join(rootPath, "config");
  const userAgentPath = join(configPath, "user-agent");
  await mkdir(userAgentPath, { recursive: true });
  await writeFile(join(userAgentPath, "acme.yml"), `user_agent_parsers:
  - regex: '(AcmeBrowser)/(\\d+)\\.(\\d+)'
    family_replacement: 'Acme Browser'
  - regex: '(LiteralBrowser)/(\\d+)'
    family_replacement: 'Literal Browser'
    v1_replacement: '$1'
os_parsers: []
device_parsers: []
`);

  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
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
    await rm(rootPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const result = await query(baseUrl, `ROW ua = "AcmeBrowser/4.7"
    | USER_AGENT parsed = ua WITH { regex_file: "acme.yml", properties: ["name", "version"] }
    | KEEP parsed.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "parsed.name", type: "keyword" },
    { name: "parsed.version", type: "keyword" },
  ]);
  assert.deepEqual(result.body.values, [["Acme Browser", "4.7"]]);

  const literalReplacement = await query(baseUrl, `ROW ua = "LiteralBrowser/9"
    | USER_AGENT parsed = ua WITH { regex_file: "acme.yml", properties: ["name", "version"] }
    | KEEP parsed.*`);
  assert.equal(literalReplacement.status, 200, JSON.stringify(literalReplacement.body));
  assert.deepEqual(literalReplacement.body.values, [["Literal Browser", "$1"]]);
});
