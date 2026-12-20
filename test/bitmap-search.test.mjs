import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { decodePortableRoaringBitmap, emptyPortableRoaringBitmap, encodePortableRoaringBitmap } from "../dist/core/roaring-bitmap.js";
import { shardForDocument } from "../dist/core/routing.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("bitmap_terms and roaring_bitmap round-trip exact values across shards", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-bitmap-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "bitmap-test", undefined, join(dataPath, "config"));
    await engine.createIndex("products", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          integer_id: { type: "integer" },
          integer_alias: { type: "alias", path: "integer_id" },
          long_id: { type: "long" },
          label: { type: "keyword" },
        },
      },
    });

    const metadata = engine.getIndex("products");
    const idsByShard = [0, 1].map((shardId) => {
      let candidate = 0;
      return () => {
        while (shardForDocument(metadata, `doc-${candidate}`) !== shardId) candidate += 1;
        const id = `doc-${candidate}`;
        candidate += 1;
        return id;
      };
    });
    const docs = [
      [0, { integer_id: 1, long_id: "4294967297", label: "keep" }],
      [0, { integer_id: 3, long_id: "9007199254740993", label: "keep" }],
      [1, { integer_id: 5, long_id: "4294967297", label: "skip" }],
      [1, { long_id: "9223372036854775807", label: "keep" }],
    ];
    for (const [shardId, source] of docs) await engine.indexDocument("products", idsByShard[shardId](), source);

    const integerBitmap = "OjAAAAEAAAAAAAIAEAAAAAEAAwAFAA==";
    const integerSearch = engine.search("products", {
      query: { bitmap_terms: { field: "integer_alias", value: integerBitmap, boost: 2 } },
      sort: ["integer_id"],
    });
    assert.deepEqual(integerSearch.hits.hits.map(({ _source, _score }) => [_source.integer_id, _score]), [[1, 2], [3, 2], [5, 2]]);

    const expectedLongBitmap = encodePortableRoaringBitmap([
      4_294_967_297n,
      9_007_199_254_740_993n,
      9_223_372_036_854_775_807n,
    ], "long");
    const localAggregation = engine.search("products", {
      size: 0,
      aggs: { ids: { roaring_bitmap: { field: "long_id" } } },
    });
    assert.equal(localAggregation.aggregations.ids.value, expectedLongBitmap);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "bitmap-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/products/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 0,
        aggs: {
          ids: { roaring_bitmap: { field: "long_id" } },
          kept: {
            filter: { term: { label: "keep" } },
            aggs: { ids: { roaring_bitmap: { field: "long_id" } } },
          },
        },
      }),
    });
    assert.equal(response.status, 200);
    const payload = await response.json();
    assert.equal(payload.aggregations.ids.value, expectedLongBitmap);
    const keptValues = decodePortableRoaringBitmap(payload.aggregations.kept.ids.value, "long");
    assert.equal(keptValues.has(4_294_967_297n), true);
    assert.equal(keptValues.has(9_007_199_254_740_993n), true);
    assert.equal(keptValues.has(9_223_372_036_854_775_807n), true);
    assert.equal(keptValues.has(1n), false);

    const queryResponse = await fetch(`http://127.0.0.1:${address.port}/products/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 10,
        sort: ["_id"],
        query: { bitmap_terms: { field: "long_id", value: payload.aggregations.ids.value } },
      }),
    });
    assert.equal(queryResponse.status, 200);
    assert.equal((await queryResponse.json()).hits.total.value, 4);
  } finally {
    if (server) await closeServer(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("bitmap endpoints validate mappings, values, and aggregation placement", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-bitmap-validation-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "bitmap-validation", undefined, join(dataPath, "config"));
    await engine.createIndex("values", {
      mappings: {
        properties: {
          integer_id: { type: "integer" },
          long_id: { type: "long" },
          label: { type: "keyword" },
          disabled: { type: "integer", index: false },
          signed: { type: "integer" },
        },
      },
    });
    await engine.indexDocument("values", "one", { integer_id: 1, long_id: 2, label: "a", signed: -1 });
    await engine.indexDocument("values", "two", { long_id: 3, label: "b" });

    assert.throws(() => engine.search("values", {
      query: { bitmap_terms: { field: "label", value: "OjAAAAAAAAA=" } },
    }), /only supported on \[integer\] and \[long\]/u);
    assert.throws(() => engine.search("values", {
      query: { bitmap_terms: { field: "disabled", value: "OjAAAAAAAAA=" } },
    }), /indexed with points or terms/u);
    assert.throws(() => engine.search("values", {
      query: { bitmap_terms: { field: "integer_id", value: "not-base64" } },
    }), /valid serialized RoaringBitmap/u);
    assert.throws(() => engine.search("values", {
      query: { bitmap_terms: { field: "integer_id", value: "AQAAAAAAAAAAAAAAOjAAAAEAAAAAAAIAEAAAAAEAAwAFAA==" } },
    }), /valid serialized RoaringBitmap/u);
    const negativeIntegerBytes = Buffer.alloc(18);
    negativeIntegerBytes.writeUInt32LE(12_346, 0);
    negativeIntegerBytes.writeUInt32LE(1, 4);
    negativeIntegerBytes.writeUInt16LE(32_768, 8);
    negativeIntegerBytes.writeUInt16LE(0, 10);
    negativeIntegerBytes.writeUInt32LE(16, 12);
    negativeIntegerBytes.writeUInt16LE(0, 16);
    assert.throws(() => engine.search("values", {
      query: { bitmap_terms: { field: "integer_id", value: negativeIntegerBytes.toString("base64") } },
    }), /only supports non-negative values/u);
    assert.throws(() => engine.search("values", {
      aggs: { ids: { roaring_bitmap: { field: "label" } } },
    }), /only supported on \[integer\] and \[long\]/u);
    assert.throws(() => engine.search("values", {
      aggs: { ids: { roaring_bitmap: { field: "signed" } } },
    }), /only supports non-negative values/u);
    assert.throws(() => engine.search("values", {
      aggs: {
        labels: {
          terms: { field: "label" },
          aggs: { ids: { roaring_bitmap: { field: "integer_id" } } },
        },
      },
    }), /inside a multi-bucket aggregation/u);
    assert.throws(() => engine.search("values", {
      aggs: {
        ids: {
          roaring_bitmap: { field: "integer_id" },
          aggs: { count: { value_count: { field: "integer_id" } } },
        },
      },
    }), /does not support sub-aggregations/u);
    assert.throws(() => engine.search("values", {
      aggs: {
        sampled: {
          sampler: { shard_size: 10 },
          aggs: { ids: { roaring_bitmap: { field: "integer_id" } } },
        },
      },
    }), /does not support sampling/u);

    const missing = engine.search("values", {
      size: 0,
      aggs: { ids: { roaring_bitmap: { field: "integer_id", missing: 0 } } },
    });
    assert.equal(decodePortableRoaringBitmap(missing.aggregations.ids.value, "integer").has(0n), true);
    const unmapped = engine.search("values", {
      size: 0,
      aggs: { ids: { roaring_bitmap: { field: "unmapped" } } },
    });
    assert.equal(unmapped.aggregations.ids.value, null);
    const noMatches = engine.search("values", {
      size: 0,
      query: { match_none: {} },
      aggs: { ids: { roaring_bitmap: { field: "long_id" } } },
    });
    assert.equal(noMatches.aggregations.ids.value, emptyPortableRoaringBitmap("long"));

    await engine.createIndex("empty", {
      mappings: { properties: { integer_id: { type: "integer" }, label: { type: "keyword" } } },
    });
    assert.throws(() => engine.search("empty", {
      query: { bitmap_terms: { field: "integer_id", value: "not-base64" } },
    }), /valid serialized RoaringBitmap/u);
    assert.throws(() => engine.search("empty", {
      query: { bitmap_terms: { field: "label", value: "OjAAAAAAAAA=" } },
    }), /only supported on \[integer\] and \[long\]/u);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
