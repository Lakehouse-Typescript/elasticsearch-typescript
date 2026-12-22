import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { listenElasticsearchServer } from "../dist/index.js";
import { analyzedTokens } from "../dist/core/analysis.js";

test("English and Porter analysis preserve token positions and offsets", () => {
  assert.deepEqual(analyzedTokens("The jackets running", "english", []).map(
    ({ token, position, start_offset, end_offset }) => [token, position, start_offset, end_offset],
  ), [["jacket", 1, 4, 11], ["run", 2, 12, 19]]);
  assert.deepEqual(analyzedTokens("the foxes jumping quickly", "standard", ["porter_stem"]).map(
    ({ token }) => token,
  ), ["the", "fox", "jump", "quickli"]);
  assert.deepEqual(analyzedTokens("Alice's jackets", "english", []).map(({ token }) => token), ["alic", "jacket"]);
  const settings = { analysis: { analyzer: {
    protected_english: { type: "english", stem_exclusion: ["running"], stopwords: "_none_" },
  } } };
  assert.deepEqual(analyzedTokens("the running jackets", "protected_english", [], settings).map(
    ({ token }) => token,
  ), ["the", "running", "jacket"]);
});

test("English and custom Porter analyzers work during indexing and search", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elastic-english-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${server.address().port}`;
  const request = async (path, method, body) => {
    const response = await fetch(base + path, {
      method, headers: { "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = await response.json();
    assert.ok(response.ok, JSON.stringify(result));
    return result;
  };
  await request("/clothes", "PUT", {
    settings: { number_of_replicas: 0, analysis: { analyzer: {
      custom_porter: { type: "custom", tokenizer: "standard", filter: ["lowercase", "porter_stem"] },
    } } },
    mappings: { properties: { english: { type: "text", analyzer: "english" },
      porter: { type: "text", analyzer: "custom_porter" } } },
  });
  await request("/clothes/_doc/1?refresh=true", "PUT", { english: "a jacket", porter: "the fox" });
  for (const [field, value] of [["english", "jackets"], ["porter", "foxes"]]) {
    const result = await request("/clothes/_search", "POST", { query: { match: { [field]: value } } });
    assert.equal(result.hits.total.value, 1);
  }
});
