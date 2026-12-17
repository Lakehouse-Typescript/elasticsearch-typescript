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
  const payload = response.status === 404 ? undefined : await response.json();
  return { status: response.status, body: payload };
}

async function query(baseUrl, queryText) {
  return request(baseUrl, "/_query", "POST", { query: queryText });
}

test("ES|QL TOP_SNIPPETS selects, orders, highlights, and validates text snippets", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-top-snippets-"));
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

    const highlighted = await query(baseUrl, 'ROW content = "Quiet water moves beside tall green trees. Server search returns concise, relevant answers fast." | EVAL snippet = TOP_SNIPPETS(content, "server search", {"num_words": 0, "highlight": true})');
    assert.equal(highlighted.status, 200, JSON.stringify(highlighted.body));
    assert.equal(highlighted.body.values[0][1], "Quiet water moves beside tall green trees. <em>Server</em> <em>search</em> returns concise, relevant answers fast.");

    const ranked = await query(baseUrl, 'ROW chunks = ["alpha beta", "beta beta alpha", "gamma alpha beta"] | EVAL best = TOP_SNIPPETS(chunks, "alpha beta", {"num_words": 0, "num_snippets": 2})');
    assert.equal(ranked.status, 200, JSON.stringify(ranked.body));
    assert.deepEqual(ranked.body.values[0][1], ["beta beta alpha", "alpha beta"]);

    const sourceOrder = await query(baseUrl, 'ROW chunks = ["alpha beta", "beta beta alpha", "gamma alpha beta"] | EVAL best = TOP_SNIPPETS(chunks, "alpha beta", {"num_words": 0, "num_snippets": 2, "order": "none"})');
    assert.equal(sourceOrder.status, 200, JSON.stringify(sourceOrder.body));
    assert.deepEqual(sourceOrder.body.values[0][1], ["alpha beta", "beta beta alpha"]);

    const encoded = await query(baseUrl, 'ROW content = "<rabbit> & rabbit" | EVAL snippet = TOP_SNIPPETS(content, "rabbit", {"num_words": 0, "highlight": true, "pre_tag": "<b>", "post_tag": "</b>", "encoder": "html"})');
    assert.equal(encoded.status, 200, JSON.stringify(encoded.body));
    assert.equal(encoded.body.values[0][1], "&lt;<b>rabbit</b>&gt; &amp; <b>rabbit</b>");

    const missing = await query(baseUrl, 'ROW content = "water and trees" | EVAL snippet = TOP_SNIPPETS(content, "server")');
    assert.equal(missing.status, 200, JSON.stringify(missing.body));
    assert.equal(missing.body.values[0][1], null);

    const defaults = await query(baseUrl, 'ROW chunks = ["needle", "needle", "needle", "needle", "needle", "needle"] | EVAL best = TOP_SNIPPETS(chunks, "needle")');
    assert.equal(defaults.status, 200, JSON.stringify(defaults.body));
    assert.equal(defaults.body.values[0][1].length, 5);

    const longText = `${"word ".repeat(149)}needle ${"word ".repeat(150)}word.`;
    const defaultWordLimit = await query(baseUrl, `ROW content = ${JSON.stringify(longText)} | EVAL snippet = TOP_SNIPPETS(content, "needle", {"num_snippets": 1})`);
    assert.equal(defaultWordLimit.status, 200, JSON.stringify(defaultWordLimit.body));
    assert.equal(defaultWordLimit.body.values[0][1].trim().split(/\s+/u).length, 300);

    const relevance = await query(baseUrl, 'ROW chunks = ["Senior Team Lead", "Lead Architect"] | EVAL best = TOP_SNIPPETS(chunks, "lead", {"num_words": 0})');
    assert.equal(relevance.status, 200, JSON.stringify(relevance.body));
    assert.deepEqual(relevance.body.values[0][1], ["Lead Architect", "Senior Team Lead"]);

    const analyzedQueryText = await query(baseUrl, 'ROW content = " red OR blue " | EVAL snippet = TOP_SNIPPETS(content, "red OR blue", {"num_words": 0})');
    assert.equal(analyzedQueryText.status, 200, JSON.stringify(analyzedQueryText.body));
    assert.equal(analyzedQueryText.body.values[0][1], "red OR blue");

    const invalidQueries = [
      'ROW content = "text" | EVAL snippet = TOP_SNIPPETS(content, "text", {"num_words": -1})',
      'ROW content = "text" | EVAL snippet = TOP_SNIPPETS(content, "text", {"encoder": "xml"})',
      'ROW content = "text" | EVAL snippet = TOP_SNIPPETS(content, "text", {"unknown": true})',
      'ROW content = "text", count = 1 | EVAL snippet = TOP_SNIPPETS(count, "text")',
      'ROW content = "text", size = 1 | EVAL snippet = TOP_SNIPPETS(content, "text", {"num_words": size})',
      'ROW content = "text" | EVAL snippet = TOP_SNIPPETS(content, "text", {"analyzer": "unregistered"})',
      'ROW content = "text" | EVAL snippet = TOP_SNIPPETS(content, "text", {"encoder": "html"})',
      'ROW content = "text", q = "text" | EVAL snippet = TOP_SNIPPETS(content, q)',
    ];
    for (const invalidQuery of invalidQueries) {
      const invalid = await query(baseUrl, invalidQuery);
      assert.equal(invalid.status, 400, `${invalidQuery}\n${JSON.stringify(invalid.body)}`);
    }

    const created = await request(baseUrl, "/docs", "PUT", {
      settings: {
        analysis: {
          analyzer: {
            folded: { type: "custom", tokenizer: "standard", filter: ["lowercase"] },
          },
        },
      },
      mappings: { properties: { content: { type: "text" } } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, "/docs/_doc/1?refresh=true", "PUT", { content: "Elasticsearch offers useful query APIs." });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    const customAnalyzer = await query(baseUrl, 'FROM docs | EVAL snippet = TOP_SNIPPETS(content, "ELASTICSEARCH", {"analyzer": "folded", "highlight": true})');
    assert.equal(customAnalyzer.status, 200, JSON.stringify(customAnalyzer.body));
    assert.match(customAnalyzer.body.values[0][1], /<em>Elasticsearch<\/em>/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
