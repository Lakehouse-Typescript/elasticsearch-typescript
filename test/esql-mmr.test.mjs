import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("ES|QL MMR selects diverse dense-vector rows in their original order", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-mmr-"));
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
  context.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const created = await request(baseUrl, "/mmr_text_vector_keyword", "PUT", {
    mappings: { properties: {
      text_body: { type: "text" },
      keyword_field: { type: "keyword" },
      text_vector: { type: "dense_vector", dims: 3 },
      byte_vector: { type: "dense_vector", dims: 3, similarity: "l2_norm", element_type: "byte" },
      bit_vector: { type: "dense_vector", dims: 16, similarity: "l2_norm", element_type: "bit" },
    } },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));

  const documents = [
    ["test1", "first text", [0.4, 0.2, 0.4], [10, 20, 30], [13, 112]],
    ["test2", "second text", [0.4, 0.2, 0.3], [40, 50, 60], [112, 13]],
    ["test2_dup", "second text duplicate", [0.4, 0.2, 0.3], [40, 50, 60], [112, 13]],
    ["test3", "third text", [0.4, 0.1, 0.3], [70, 80, 90], [48, 56]],
    ["test3_dup", "third text duplicate", [0.4, 0.1, 0.3], [70, 80, 90], [48, 56]],
    ["test4", "fourth text", [0.9, 0.5, 0.6], [45, 52, 68], [105, -55]],
    ["test5", "fifth text", [0.1, 0.5, 0.9], [33, 33, 28], [44, 87]],
    ["test6", "sixth text", [0.1, 0.1, 0.1], [102, 30, 45], [44, 127]],
    ["test7", "seventh text", [0.1, 0.4, 0.9], [-120, -100, -18], [127, 127]],
    ["test8", "eighth text", [0.1, 0.7, 0.9], [38, -78, 68], [63, -127]],
    ["test9", "ninth text", [0.2, 0.05, 0.05], [56, -105, 95], [77, 99]],
  ];
  for (const [id, text_body, text_vector, byte_vector, bit_vector] of documents) {
    const indexed = await request(baseUrl, `/mmr_text_vector_keyword/_doc/${id}?refresh=true`, "PUT", {
      text_body,
      keyword_field: id,
      text_vector,
      byte_vector,
      bit_vector,
    });
    assert.ok([200, 201].includes(indexed.status), JSON.stringify(indexed.body));
  }
  const vectorless = await request(baseUrl, "/mmr_text_vector_keyword/_doc/test0?refresh=true", "PUT", {
    text_body: "a row without vectors",
    keyword_field: "test0",
  });
  assert.ok([200, 201].includes(vectorless.status), JSON.stringify(vectorless.body));

  async function query(query) {
    const result = await request(baseUrl, "/_query", "POST", { query });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    return result.body.values.map(([keyword]) => keyword);
  }

  const withoutQueryVector = await query(
    "FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR ON text_vector LIMIT 3 | KEEP keyword_field",
  );
  assert.deepEqual(withoutQueryVector, ["test1", "test3", "test6"]);

  const lowLambda = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR [0.1, 0.2, 0.3] ON text_vector LIMIT 3 WITH { "lambda": 0.1 } | KEEP keyword_field',
  );
  assert.deepEqual(lowLambda, ["test3", "test6", "test8"]);

  const highLambda = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR [0.1, 0.2, 0.3] ON text_vector LIMIT 3 WITH { "lambda": 0.9 } | KEEP keyword_field',
  );
  assert.deepEqual(highLambda, ["test4", "test5", "test8"]);

  const evaluatedQueryVector = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | EVAL qv = [0.1, 0.2, 0.3]::dense_vector | MMR qv ON text_vector LIMIT 3 WITH { "lambda": 0.9 } | KEEP keyword_field',
  );
  assert.deepEqual(evaluatedQueryVector, ["test4", "test5", "test8"]);

  const byteVector = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR [15, 25, -35] ON byte_vector LIMIT 3 WITH { "lambda": 0.9 } | KEEP keyword_field',
  );
  assert.deepEqual(byteVector, ["test5", "test6", "test7"]);

  const bitVector = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR [126, 126] ON bit_vector LIMIT 3 WITH { "lambda": 0.9 } | KEEP keyword_field',
  );
  assert.deepEqual(bitVector, ["test5", "test6", "test7"]);

  const encodedBitVector = await query(
    'FROM mmr_text_vector_keyword | SORT keyword_field | LIMIT 11 | MMR "7e7e" ON bit_vector LIMIT 3 WITH { "lambda": 0.9 } | KEEP keyword_field',
  );
  assert.deepEqual(encodedBitVector, bitVector);

  const missingInputLimit = await request(baseUrl, "/_query", "POST", {
    query: "FROM mmr_text_vector_keyword | MMR ON text_vector LIMIT 3",
  });
  assert.equal(missingInputLimit.status, 400, JSON.stringify(missingInputLimit.body));
  assert.match(missingInputLimit.body.error.reason, /LIMIT before MMR/);

  const nonVectorField = await request(baseUrl, "/_query", "POST", {
    query: "FROM mmr_text_vector_keyword | LIMIT 10 | MMR ON keyword_field LIMIT 3",
  });
  assert.equal(nonVectorField.status, 400, JSON.stringify(nonVectorField.body));
  assert.match(nonVectorField.body.error.reason, /dense vector field/);

  const invalidLambda = await request(baseUrl, "/_query", "POST", {
    query: 'FROM mmr_text_vector_keyword | LIMIT 10 | MMR ON text_vector LIMIT 3 WITH { "lambda": 1.1 }',
  });
  assert.equal(invalidLambda.status, 400, JSON.stringify(invalidLambda.body));
  assert.match(invalidLambda.body.error.reason, /lambda value/);

  const invalidOutputLimit = await request(baseUrl, "/_query", "POST", {
    query: "FROM mmr_text_vector_keyword | LIMIT 10 | MMR ON text_vector LIMIT 0",
  });
  assert.equal(invalidOutputLimit.status, 400, JSON.stringify(invalidOutputLimit.body));
  assert.match(invalidOutputLimit.body.error.reason, /positive integer/);
});
