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

test("ES|QL converts histogram types through functions and casts", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-histogram-conversions-"));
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
    const created = await request(baseUrl, "/histogram-conversions", "PUT", {
      mappings: { properties: {
        legacy: { type: "histogram" },
        signed_legacy: { type: "histogram" },
        empty_legacy: { type: "histogram" },
        digest: { type: "tdigest" },
        exponential: { type: "exponential_histogram" },
        value: { type: "double" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const legacy = {
      values: [0.1, 0.2, 0.3, 0.4, 0.5],
      counts: [3, 7, 23, 12, 6],
      min: 0.1,
      max: 0.5,
      sum: 16.4,
    };
    const digest = { centroids: [1, 2], counts: [4, 1], min: 0.5, max: 2.5, sum: 7.5 };
    const exponential = {
      scale: 0,
      zero: { threshold: 0.5, count: 1 },
      negative: { indices: [0], counts: [3] },
      positive: { indices: [0], counts: [2] },
      min: -1.5,
      max: 2,
      sum: -1.333333333333333,
    };
    const indexed = await request(baseUrl, "/histogram-conversions/_doc/one?refresh=true", "PUT", {
      legacy,
      signed_legacy: { values: [-0.5, 0, 0.5], counts: [1, 2, 3] },
      empty_legacy: { values: [], counts: [] },
      digest,
      exponential,
      value: 12,
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const converted = await request(baseUrl, "/_query", "POST", {
      query: `FROM histogram-conversions
        | EVAL legacy_digest = TO_TDIGEST(legacy), legacy_exponential = TO_EXPONENTIAL_HISTOGRAM(legacy),
          signed_exponential = TO_EXPONENTIAL_HISTOGRAM(signed_legacy), empty_exponential = TO_EXPONENTIAL_HISTOGRAM(empty_legacy),
          exponential_digest = TO_TDIGEST(exponential), digest_exponential = TO_EXPONENTIAL_HISTOGRAM(digest),
          cast_digest = legacy::tdigest, cast_exponential = digest::exponential_histogram,
          digest_identity = TO_TDIGEST(digest), exponential_identity = TO_EXPONENTIAL_HISTOGRAM(exponential)
        | KEEP legacy_digest, legacy_exponential, signed_exponential, empty_exponential,
          exponential_digest, digest_exponential,
          cast_digest, cast_exponential, digest_identity, exponential_identity`,
    });
    assert.equal(converted.status, 200, JSON.stringify(converted.body));
    assert.deepEqual(converted.body.columns.map(({ name, type }) => [name, type]), [
      ["legacy_digest", "tdigest"],
      ["legacy_exponential", "exponential_histogram"],
      ["signed_exponential", "exponential_histogram"],
      ["empty_exponential", "exponential_histogram"],
      ["exponential_digest", "tdigest"],
      ["digest_exponential", "exponential_histogram"],
      ["cast_digest", "tdigest"],
      ["cast_exponential", "exponential_histogram"],
      ["digest_identity", "tdigest"],
      ["exponential_identity", "exponential_histogram"],
    ]);

    const row = Object.fromEntries(converted.body.columns.map(({ name }, index) => [name, converted.body.values[0][index]]));
    assert.deepEqual(row.legacy_digest, {
      min: 0.1,
      max: 0.5,
      sum: 16.4,
      centroids: [0.1, 0.2, 0.3, 0.4, 0.5],
      counts: [3, 7, 23, 12, 6],
    });
    assert.deepEqual(row.legacy_exponential, {
      scale: 38,
      sum: 16.4,
      min: 0.1,
      max: 0.5,
      positive: {
        indices: [-913124641742, -638246734798, -477453466959, -363368827854, -274877906945],
        counts: [3, 7, 23, 12, 6],
      },
    });
    assert.deepEqual(row.signed_exponential, {
      scale: 38,
      sum: 1,
      min: -0.5,
      max: 0.5,
      zero: { threshold: 0, count: 2 },
      negative: { indices: [-274877906945], counts: [1] },
      positive: { indices: [-274877906945], counts: [3] },
    });
    assert.deepEqual(row.empty_exponential, { scale: 38 });
    assert.deepEqual(row.exponential_digest, {
      min: -1.5,
      max: 2,
      sum: -1.333333333333333,
      centroids: [-1.3333333333333333, 0, 1.3333333333333333],
      counts: [3, 1, 2],
    });
    assert.deepEqual(row.cast_digest, row.legacy_digest);
    assert.deepEqual(row.digest_identity, digest);
    assert.deepEqual(row.exponential_identity, exponential);
    assert.deepEqual(row.digest_exponential, row.cast_exponential);

    for (const invalidQuery of [
      "ROW result = TO_TDIGEST()",
      "ROW result = TO_EXPONENTIAL_HISTOGRAM(1, 2)",
      "FROM histogram-conversions | EVAL result = TO_TDIGEST(value)",
      "FROM histogram-conversions | EVAL result = TO_EXPONENTIAL_HISTOGRAM(value)",
      "FROM histogram-conversions | EVAL result = value::tdigest",
    ]) {
      const invalid = await request(baseUrl, "/_query", "POST", { query: invalidQuery });
      assert.equal(invalid.status, 400, `${invalidQuery}: ${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
