import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function post(baseUrl, body) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function put(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL vector similarity functions evaluate dense vectors", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-vector-functions-"));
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
    const literals = await post(baseUrl, {
      query: "ROW marker=1 | EVAL cosine=V_COSINE([1,2,3],[0,1,2]), dot=V_DOT_PRODUCT([1,2,3],[0,1,2]), hamming=V_HAMMING([1,2,3],[0,1,2]), l1=V_L1_NORM([1,2,3],[0,1,2]), l2=V_L2_NORM([1,2,3],[0,1,2]), magnitude=V_MAGNITUDE([1,2,3])",
      drop_null_columns: false,
    });
    assert.equal(literals.status, 200, JSON.stringify(literals.body));
    assert.deepEqual(literals.body.columns.map(({ name, type }) => [name, type]), [
      ["marker", "long"],
      ["cosine", "double"],
      ["dot", "double"],
      ["hamming", "double"],
      ["l1", "double"],
      ["l2", "double"],
      ["magnitude", "double"],
    ]);
    const [cosine, dot, hamming, l1, l2, magnitude] = literals.body.values[0].slice(1);
    assert.ok(Math.abs(cosine - 0.9561829) < 1e-6);
    assert.equal(dot, 8);
    assert.equal(hamming, 4);
    assert.equal(l1, 3);
    assert.ok(Math.abs(l2 - Math.sqrt(3)) < 1e-6);
    assert.ok(Math.abs(magnitude - Math.sqrt(14)) < 1e-6);

    const hammingOverflow = await post(baseUrl, {
      query: "ROW marker=1 | EVAL distance=V_HAMMING([2147483648],[0])",
      drop_null_columns: false,
    });
    assert.equal(hammingOverflow.status, 200, JSON.stringify(hammingOverflow.body));
    assert.deepEqual(hammingOverflow.body.values, [[1, 8]]);
    const fusedDot = await post(baseUrl, {
      query: "ROW marker=1 | EVAL dot=V_DOT_PRODUCT([48.680084228515625,-571.4193115234375],[-312.88348388671875,751.6508178710938])",
      drop_null_columns: false,
    });
    assert.equal(fusedDot.status, 200, JSON.stringify(fusedDot.body));
    assert.equal(fusedDot.body.values[0][1], -444739);

    const vectorsIndex = await put(baseUrl, "/vector-functions", {
      mappings: {
        properties: {
          vector: { type: "dense_vector", dims: 3 },
          bfloat: { type: "dense_vector", dims: 2, element_type: "bfloat16" },
          byteVector: { type: "dense_vector", dims: 2048, element_type: "byte", similarity: "l2_norm" },
          unindexedByteVector: { type: "dense_vector", dims: 2048, element_type: "byte", index: false },
          unindexedFloatVector: { type: "dense_vector", dims: 3, index: false },
        },
      },
    });
    assert.equal(vectorsIndex.status, 200, JSON.stringify(vectorsIndex.body));
    const indexed = await put(baseUrl, "/vector-functions/_doc/1?refresh=true", {
      vector: [1, 2, 3],
      bfloat: [0.1, 1.1],
      byteVector: Array(2048).fill(127),
      unindexedByteVector: Array(2048).fill(127),
      unindexedFloatVector: [1, 2, 3],
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    const retrieved = await post(baseUrl, {
      query: "FROM vector-functions | KEEP vector, bfloat",
      drop_null_columns: false,
    });
    assert.equal(retrieved.status, 200, JSON.stringify(retrieved.body));
    assert.deepEqual(retrieved.body.values, [[[1, 2, 3], [0.10009765625, 1.1015625]]]);

    const field = await post(baseUrl, {
      query: "FROM vector-functions | EVAL magnitude=V_MAGNITUDE(vector), dot=V_DOT_PRODUCT(vector,[0,1,2]) | KEEP vector, magnitude, dot",
      drop_null_columns: false,
    });
    assert.equal(field.status, 200, JSON.stringify(field.body));
    assert.deepEqual(field.body.values[0][0], [1, 2, 3]);
    assert.ok(Math.abs(field.body.values[0][1] - Math.sqrt(14)) < 1e-6, JSON.stringify(field.body));
    assert.equal(field.body.values[0][2], 8);
    const bfloatDot = await post(baseUrl, {
      query: "FROM vector-functions | EVAL dot=V_DOT_PRODUCT(bfloat,[0,1]) | KEEP dot",
      drop_null_columns: false,
    });
    assert.equal(bfloatDot.status, 200, JSON.stringify(bfloatDot.body));
    assert.equal(bfloatDot.body.values[0][0], 1.1015625);
    const byteQueryVector = "[" + Array(2048).fill(127).join(",") + "]";
    const byteDots = await post(baseUrl, {
      query: "FROM vector-functions | EVAL indexed=V_DOT_PRODUCT(byteVector," + byteQueryVector
        + "), unindexed=V_DOT_PRODUCT(unindexedByteVector," + byteQueryVector + ") | KEEP indexed, unindexed",
      drop_null_columns: false,
    });
    assert.equal(byteDots.status, 200, JSON.stringify(byteDots.body));
    assert.deepEqual(byteDots.body.values, [[33_032_192, 33_031_184]]);

    for (const [field, literal] of [["vector", "[0,1,2]"], ["bfloat", "[0,1]"]]) {
      const indexedFloatHamming = await post(baseUrl, {
        query: `FROM vector-functions | EVAL distance=V_HAMMING(${field},${literal}) | KEEP distance`,
      });
      assert.equal(indexedFloatHamming.status, 500, JSON.stringify(indexedFloatHamming.body));
      assert.equal(indexedFloatHamming.body.error.type, "unsupported_operation_exception");
      assert.equal(indexedFloatHamming.body.error.reason, "Hamming distance is not supported for float vectors");
    }

    const hammingZeros = "[" + Array(2048).fill(0).join(",") + "]";
    const byteHamming = await post(baseUrl, {
      query: `FROM vector-functions | EVAL distance=V_HAMMING(byteVector,${hammingZeros}) | KEEP distance`,
      drop_null_columns: false,
    });
    assert.equal(byteHamming.status, 200, JSON.stringify(byteHamming.body));
    assert.deepEqual(byteHamming.body.values, [[14_336]]);

    const unindexedFloatHamming = await post(baseUrl, {
      query: "FROM vector-functions | EVAL distance=V_HAMMING(unindexedFloatVector,[0,1,2]) | KEEP distance",
      drop_null_columns: false,
    });
    assert.equal(unindexedFloatHamming.status, 200, JSON.stringify(unindexedFloatHamming.body));
    assert.deepEqual(unindexedFloatHamming.body.values, [[4]]);

    const subquery = await post(baseUrl, {
      query: "FROM (FROM vector-functions | KEEP vector) | EVAL magnitude=V_MAGNITUDE(vector) | KEEP magnitude",
      drop_null_columns: false,
    });
    assert.equal(subquery.status, 200, JSON.stringify(subquery.body));
    assert.ok(Math.abs(subquery.body.values[0][0] - Math.sqrt(14)) < 1e-6, JSON.stringify(subquery.body));

    const nullVector = await post(baseUrl, {
      query: "ROW marker=1 | EVAL magnitude=V_MAGNITUDE(null)",
      drop_null_columns: false,
    });
    assert.equal(nullVector.status, 200, JSON.stringify(nullVector.body));
    assert.deepEqual(nullVector.body.values, [[1, null]]);

    const badArity = await post(baseUrl, { query: "ROW marker=1 | EVAL magnitude=V_MAGNITUDE()" });
    assert.equal(badArity.status, 400, JSON.stringify(badArity.body));
    const badType = await post(baseUrl, { query: "ROW value=1 | EVAL magnitude=V_MAGNITUDE(value)" });
    assert.equal(badType.status, 400, JSON.stringify(badType.body));
    const badDimensions = await post(baseUrl, {
      query: "ROW marker=1 | EVAL dot=V_DOT_PRODUCT([1,2],[1])",
    });
    assert.equal(badDimensions.status, 400, JSON.stringify(badDimensions.body));
    assert.equal(badDimensions.body.error.reason, "vector dimensions differ:2!=1");
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
