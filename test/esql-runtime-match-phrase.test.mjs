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

test("ES|QL MATCH_PHRASE searches computed text and keyword expressions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-runtime-phrase-"));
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

    const matched = await query(baseUrl, 'ROW title = "The quick-brown fox", keyword_value = "The Quick Brown Fox" | EVAL summary = TO_TEXT(CONCAT(title, " jumps")), normalized = TO_LOWER(keyword_value) | WHERE MATCH_PHRASE(summary, "quick brown") AND MATCH_PHRASE(normalized, "the quick brown fox") | KEEP summary, normalized');
    assert.equal(matched.status, 200, JSON.stringify(matched.body));
    assert.deepEqual(matched.body.values, [["The quick-brown fox jumps", "the quick brown fox"]]);

    const textOrder = await query(baseUrl, 'ROW title = "The quick-brown fox" | WHERE MATCH_PHRASE(TO_TEXT(title), "brown quick")');
    assert.equal(textOrder.status, 200, JSON.stringify(textOrder.body));
    assert.deepEqual(textOrder.body.values, []);

    const keywordWholeValue = await query(baseUrl, 'ROW keyword_value = "hello world" | EVAL normalized = TO_LOWER(keyword_value) | WHERE MATCH_PHRASE(normalized, "hello")');
    assert.equal(keywordWholeValue.status, 200, JSON.stringify(keywordWholeValue.body));
    assert.deepEqual(keywordWholeValue.body.values, []);

    const invalidFieldExtract = await query(baseUrl, 'ROW attributes = {"host": "web-1"} | EVAL host = FIELD_EXTRACT(attributes, "host")');
    assert.equal(invalidFieldExtract.status, 400, JSON.stringify(invalidFieldExtract.body));
    assert.match(invalidFieldExtract.body.error.reason, /requires a flattened field/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
