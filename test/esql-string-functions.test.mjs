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
  const body = await response.json();
  return { status: response.status, body };
}

test("ES|QL string functions follow Unicode and UTF-8 string semantics", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-strings-"));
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

    const lengths = await query(baseUrl, 'ROW value = "A😀é!" | EVAL chars = LENGTH(value), bytes = BYTE_LENGTH(value), bits = BIT_LENGTH(value), left = LEFT(value, 2), right = RIGHT(value, 2), substring = SUBSTRING(value, -3, 2), substring_null = SUBSTRING(value, 2, NULL), located = LOCATE(value, "é"), reversed = REVERSE(value)');
    assert.equal(lengths.status, 200, JSON.stringify(lengths.body));
    assert.deepEqual(lengths.body.values, [["A😀é!", 4, 8, 64, "A😀", "é!", "😀é", null, 3, "!é😀A"]]);
    assert.deepEqual(lengths.body.columns.slice(1, 4).map((column) => column.type), ["integer", "integer", "integer"]);

    const transforms = await query(baseUrl, 'ROW value = "  Alpha;Beta;" | EVAL left_trimmed = LTRIM(value), right_trimmed = RTRIM(value), split = SPLIT(TRIM(value), ";"), repeated = REPEAT("xy", 3), spaces = SPACE(3), lower = TO_LOWER("ELASTIC"), upper = TO_UPPER("search")');
    assert.equal(transforms.status, 200, JSON.stringify(transforms.body));
    assert.deepEqual(transforms.body.values, [["  Alpha;Beta;", "Alpha;Beta;", "  Alpha;Beta;", ["Alpha", "Beta", ""], "xyxyxy", "   ", "elastic", "SEARCH"]]);

    const leading = await query(baseUrl, 'ROW decoded = FROM_BASE64("77u/YQ==")');
    assert.equal(leading.status, 200, JSON.stringify(leading.body));
    assert.deepEqual(leading.body.values, [["\ufeffa"]]);

    const encodings = await query(baseUrl, 'ROW value = "a b+c" | EVAL base64 = TO_BASE64(value), decoded = FROM_BASE64(TO_BASE64(value)), url = URL_ENCODE(value), component = URL_ENCODE_COMPONENT(value), punctuation = URL_ENCODE("~*\'()"), url_decoded = URL_DECODE("a+b%2Bc"), invalid_url = URL_DECODE("%"), invalid_base64 = FROM_BASE64("not base64"), md5 = MD5("abc"), sha1 = SHA1("abc"), sha256 = SHA256("abc")');
    assert.equal(encodings.status, 200, JSON.stringify(encodings.body));
    assert.deepEqual(encodings.body.values, [[
      "a b+c", "YSBiK2M=", "a b+c", "a+b%2Bc", "a%20b%2Bc", "~%2A%27%28%29", "a b+c", null, null,
      "900150983cd24fb0d6963f7d28e17f72",
      "a9993e364706816aba3e25717850c26c9cd0d89d",
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    ]]);

    const json = JSON.stringify({ user: { name: "City16" }, "user.name": "literal", items: [{ score: 42 }, null] });
    const extracted = await query(baseUrl, `ROW json = ${JSON.stringify(json)} | EVAL name = JSON_EXTRACT(json, "$.user.name"), literal_key = JSON_EXTRACT(json, "$['user.name']"), item = JSON_EXTRACT(json, "$.items[0]"), missing = JSON_EXTRACT(json, "$.unknown"), malformed = JSON_EXTRACT("{", "$.key"), empty_path = JSON_EXTRACT(json, "")`);
    assert.equal(extracted.status, 200, JSON.stringify(extracted.body));
    assert.deepEqual(extracted.body.values, [[json, "City16", "literal", '{"score":42}', null, null, null]]);

    const jsonString = await query(baseUrl, 'ROW city = "City16", population = 5312163, active = true, numbers = [1, 2], missing = NULL | EVAL json = JSON_STRING("city", city, "population", population, "active", active, "numbers", numbers, "missing", missing)');
    assert.equal(jsonString.status, 200, JSON.stringify(jsonString.body));
    assert.deepEqual(jsonString.body.values, [["City16", 5312163, true, [1, 2], null, '{"city":"City16","population":5312163,"active":true,"numbers":[1,2],"missing":null}']]);

    const hashesAndReplace = await query(baseUrl, 'ROW value = "Hello World 123" | EVAL hash = HASH("sha256", "abc"), sha_alias = HASH("SHA", "abc"), unsupported_hash = HASH("unknown", "abc"), replaced = REPLACE(value, "World [0-9]+", "Universe"), invalid_regex = REPLACE(value, "[", "x")');
    assert.equal(hashesAndReplace.status, 200, JSON.stringify(hashesAndReplace.body));
    assert.deepEqual(hashesAndReplace.body.values, [[
      "Hello World 123",
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
      "a9993e364706816aba3e25717850c26c9cd0d89d",
      null,
      "Hello Universe",
      null,
    ]]);

    const created = await fetch(`${baseUrl}/esql-flattened`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ mappings: { properties: { attributes: { type: "flattened" } } } }),
    });
    assert.equal(created.status, 200, await created.text());
    const indexed = await fetch(`${baseUrl}/esql-flattened/_doc/1?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ attributes: { host: { name: "web-1" }, tags: ["b", "a", "a"], count: 10, object: { leaf: "x" } } }),
    });
    assert.equal(indexed.status, 201, await indexed.text());
    const flattened = await query(baseUrl, 'FROM esql-flattened | EVAL host = FIELD_EXTRACT(attributes, "host.name"), tags = FIELD_EXTRACT(attributes, "tags"), count = FIELD_EXTRACT(attributes, "count"), object = FIELD_EXTRACT(attributes, "object"), missing = FIELD_EXTRACT(attributes, "absent")');
    assert.equal(flattened.status, 200, JSON.stringify(flattened.body));
    assert.deepEqual(flattened.body.values, [[{ host: { name: "web-1" }, tags: ["b", "a", "a"], count: 10, object: { leaf: "x" } }, "web-1", ["a", "b"], "10", null, null]]);

    const invalidSplit = await query(baseUrl, 'ROW value = SPLIT("a😀b", "😀")');
    assert.equal(invalidSplit.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
