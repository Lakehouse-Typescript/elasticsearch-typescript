import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method = "POST", body = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    body: method === "HEAD" ? undefined : JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function query(baseUrl, queryText) {
  return request(baseUrl, "/_query", "POST", { query: queryText });
}

test("ES|QL MATCH uses analyzers, match options, and runtime expressions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-match-"));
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

    const runtime = await query(baseUrl, 'ROW content = "The quick brown fox jumps", keywords = "quick brown fox", values = ["quiet trees", "fast running fox"] | EVAL text_value = TO_TEXT(content), has_quick = MATCH(text_value, "quick"), requires_all = MATCH(text_value, "quick absent", {"operator": "AND"}), minimum_one = MATCH(text_value, "quick absent", {"minimum_should_match": 1}), fuzzy = MATCH(text_value, "quik", {"fuzziness": "AUTO"}), stopped = MATCH(TO_TEXT(content, {"analyzer": "stop"}), "the", {"zero_terms_query": "all"}), keyword_exact = MATCH(keywords, "quick"), keyword_full = MATCH(keywords, "quick brown fox"), array_text = MATCH(TO_TEXT(values), "running") | KEEP has_quick, requires_all, minimum_one, fuzzy, stopped, keyword_exact, keyword_full, array_text');
    assert.equal(runtime.status, 200, JSON.stringify(runtime.body));
    assert.deepEqual(runtime.body.values, [[
      true, false, true, true, true, false, true, true,
    ]]);

    const sourceRow = await query(baseUrl, 'ROW content = "quick-fox", matched = MATCH(TO_TEXT(content, {"analyzer": "whitespace"}), "quick-fox")');
    assert.equal(sourceRow.status, 200, JSON.stringify(sourceRow.body));
    assert.deepEqual(sourceRow.body.values, [["quick-fox", true]]);

    const created = await request(baseUrl, "/docs", "PUT", {
      settings: {
        analysis: {
          analyzer: {
            folded_whitespace: { type: "custom", tokenizer: "whitespace", filter: ["lowercase"] },
          },
        },
      },
      mappings: {
        properties: {
          content: { type: "text", analyzer: "folded_whitespace" },
          amount: { type: "double" },
          created: { type: "date" },
          enabled: { type: "boolean" },
          address: { type: "ip" },
          release: { type: "version" },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, "/docs/_doc/1?refresh=true", "PUT", {
      content: "Quick-Fox",
      amount: 1.5,
      created: "2025-02-02T00:00:00Z",
      enabled: true,
      address: "2001:0db8:0:0:0:0:0:1",
      release: "1.2.3",
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const mappedMatch = await query(baseUrl, 'FROM docs | WHERE MATCH(content, "quick-fox", {"operator": "AND"}) | KEEP content');
    assert.equal(mappedMatch.status, 200, JSON.stringify(mappedMatch.body));
    assert.deepEqual(mappedMatch.body.values, [["Quick-Fox"]]);

    const mappedMiss = await query(baseUrl, 'FROM docs | WHERE MATCH(content, "quick fox", {"operator": "AND"})');
    assert.equal(mappedMiss.status, 200, JSON.stringify(mappedMiss.body));
    assert.deepEqual(mappedMiss.body.values, []);

    const computedAnalyzer = await query(baseUrl, 'FROM docs | EVAL runtime_text = TO_TEXT(content, {"analyzer": "whitespace"}) | WHERE MATCH(runtime_text, "quick fox", {"operator": "AND"})');
    assert.equal(computedAnalyzer.status, 200, JSON.stringify(computedAnalyzer.body));
    assert.deepEqual(computedAnalyzer.body.values, []);

    const typedMatch = await query(baseUrl, 'FROM docs | WHERE MATCH(amount, "1.5") AND MATCH(created, "2025-02-02") AND MATCH(enabled, "true") AND MATCH(address, "2001:db8::1") AND MATCH(release, "1.2.3") | KEEP content');
    assert.equal(typedMatch.status, 200, JSON.stringify(typedMatch.body));
    assert.deepEqual(typedMatch.body.values, [["Quick-Fox"]]);

    const numericFalsePositive = await query(baseUrl, 'FROM docs | WHERE MATCH(amount, "1.2")');
    assert.equal(numericFalsePositive.status, 200, JSON.stringify(numericFalsePositive.body));
    assert.deepEqual(numericFalsePositive.body.values, []);

    const lenientScalar = await query(baseUrl, 'FROM docs | WHERE MATCH(amount, "not-a-number")');
    assert.equal(lenientScalar.status, 200, JSON.stringify(lenientScalar.body));
    assert.deepEqual(lenientScalar.body.values, []);

    const strictScalar = await query(baseUrl, 'FROM docs | WHERE MATCH(amount, "not-a-number", {"lenient": false})');
    assert.equal(strictScalar.status, 400, JSON.stringify(strictScalar.body));

    const dslMatch = await request(baseUrl, "/docs/_search", "POST", { query: { match: { amount: "1.2" } } });
    assert.equal(dslMatch.status, 200, JSON.stringify(dslMatch.body));
    assert.equal(dslMatch.body.hits.total.value, 0);

    for (const invalidQuery of [
      'ROW content = "quick" | WHERE MATCH(content, "quick", {"unknown": true})',
      'ROW content = "quick", query = "quick" | WHERE MATCH(content, query)',
      'ROW content = "quick" | WHERE MATCH(content, "quick", {"operator": "XOR"})',
      'ROW content = "quick" | WHERE MATCH(content, "quick", {"max_expansions": 0})',
      'ROW content = "quick" | EVAL text = TO_TEXT(content, {"unknown": "standard"})',
    ]) {
      const invalid = await query(baseUrl, invalidQuery);
      assert.equal(invalid.status, 400, `${invalidQuery}\n${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
