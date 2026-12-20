import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL LOOKUP JOIN evaluates full-text predicates with lookup field mappings", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-lookup-join-"));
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

    for (const [path, body] of [
      ["/events", { mappings: { properties: { event_key: { type: "keyword" } } } }],
      ["/catalog", {
        settings: {
          "index.mode": "lookup",
          "index.number_of_shards": 1,
          analysis: {
            analyzer: {
              folded_whitespace: { type: "custom", tokenizer: "whitespace", filter: ["lowercase"] },
            },
          },
        },
        mappings: { properties: {
          lookup_key: { type: "keyword" },
          description: { type: "text", analyzer: "folded_whitespace" },
          label: { type: "keyword" },
        } },
      }],
    ]) {
      const created = await request(baseUrl, path, "PUT", body);
      assert.equal(created.status, 200, JSON.stringify(created.body));
    }

    const event = await request(baseUrl, "/events/_doc/event-1?refresh=true", "PUT", { event_key: "item-1" });
    assert.equal(event.status, 201, JSON.stringify(event.body));
    const lookup = await request(baseUrl, "/catalog/_doc/item-1?refresh=true", "PUT", {
      lookup_key: "item-1",
      description: "Quick-Fox",
      label: "exact",
    });
    assert.equal(lookup.status, 201, JSON.stringify(lookup.body));

    const directMatch = await request(baseUrl, "/_query", "POST", {
      query: 'FROM catalog | WHERE MATCH(description, "quick-fox", {"operator": "AND"}) | KEEP description',
    });
    assert.equal(directMatch.status, 200, JSON.stringify(directMatch.body));
    assert.deepEqual(directMatch.body.values, [["Quick-Fox"]]);

    for (const [predicate, expected] of [
      ['MATCH(description, "quick fox", {"operator": "AND"})', null],
      ['QSTR("quick fox", {"fields": ["description"], "default_operator": "AND"})', null],
      ['KQL("description:quick")', null],
      ['MATCH(description, "quick-fox", {"operator": "AND"})', "exact"],
      ['QSTR("quick-fox", {"fields": ["description"], "default_operator": "AND"})', "exact"],
      ['KQL("description:quick-fox")', "exact"],
    ]) {
      const result = await request(baseUrl, "/_query", "POST", {
        query: `FROM events | LOOKUP JOIN catalog ON ${predicate} AND event_key == lookup_key | KEEP event_key, label`,
      });
      assert.equal(result.status, 200, `${predicate}\n${JSON.stringify(result.body)}`);
      assert.deepEqual(result.body.values, [["item-1", expected]], predicate);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
