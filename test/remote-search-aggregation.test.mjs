import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    ...(body === undefined ? {} : {
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    }),
  });
  return { status: response.status, body: await response.json() };
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("runs metric aggregations across a native remote Search connection", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-search-aggregation-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-search-aggregation-local-")),
  ]);
  const servers = [];
  const startServer = async (dataPath, clusterName) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(dataPaths[0], "search-aggregation-remote");
    const localUrl = await startServer(dataPaths[1], "search-aggregation-local");
    const created = await request(remoteUrl, "/metrics", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          price: { type: "double" },
          title: { type: "keyword" },
          occurred_at: { type: "date" },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { price: 12.5, title: "alpha", occurred_at: "2025-01-02T01:00:00Z" }],
      ["2", { price: 4.5, title: "beta", occurred_at: "2025-01-03T01:00:00Z" }],
      ["3", { title: "unpriced", occurred_at: "2025-01-03T23:00:00Z" }],
    ]) {
      const indexed = await request(remoteUrl, `/metrics/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const localSearch = await request(remoteUrl, "/metrics/_search", "POST", {
      size: 0,
      aggs: {
        average_price: { avg: { field: "price" } },
        revenue_with_missing: { sum: { field: "price", missing: 3 } },
        price_stats: { stats: { field: "price" } },
        priced_documents_with_missing: { value_count: { field: "price", missing: 0 } },
      },
    });
    assert.equal(localSearch.status, 200, JSON.stringify(localSearch.body));
    assert.deepEqual(localSearch.body.aggregations, {
      average_price: { value: 8.5 },
      revenue_with_missing: { value: 20 },
      price_stats: { count: 2, min: 4.5, max: 12.5, avg: 8.5, sum: 17 },
      priced_documents_with_missing: { value: 3 },
    });

    const nodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(nodes.body.nodes)[0];
    assert.equal(typeof remoteNode?.transport_address, "string");
    const configured = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(configured.status, 200, JSON.stringify(configured.body));

    const search = await request(localUrl, "/warehouse:metrics/_search", "POST", {
      size: 0,
      aggs: {
        revenue: { sum: { field: "price" }, meta: { unit: "EUR" } },
        revenue_with_missing: { sum: { field: "price", missing: 3 } },
        average_price: { avg: { field: "price" } },
        price_stats: { stats: { field: "price" }, meta: { unit: "EUR" } },
        lowest: { min: { field: "price" } },
        highest: { max: { field: "price" } },
        priced_documents: { value_count: { field: "price" } },
        priced_documents_with_missing: { value_count: { field: "price", missing: 0 } },
      },
    });

    assert.equal(search.status, 200, JSON.stringify(search.body));
    assert.deepEqual(search.body.aggregations, {
      revenue: { value: 17, meta: { unit: "EUR" } },
      revenue_with_missing: { value: 20 },
      average_price: { value: 8.5 },
      price_stats: { count: 2, min: 4.5, max: 12.5, avg: 8.5, sum: 17, meta: { unit: "EUR" } },
      lowest: { value: 4.5 },
      highest: { value: 12.5 },
      priced_documents: { value: 2 },
      priced_documents_with_missing: { value: 3 },
    });

    const dateHistogramSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", {
      size: 0,
      aggs: {
        by_day: {
          date_histogram: {
            field: "occurred_at",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            format: "yyyy-MM-dd",
            offset: "+6h",
            keyed: true,
            extended_bounds: { min: "2025-01-01", max: "2025-01-04" },
            hard_bounds: { min: "2025-01-01", max: "2025-01-04" },
            order: { revenue: "desc" },
          },
          meta: { dimension: "time" },
          aggs: {
            revenue: { sum: { field: "price", missing: 0 } },
            average: { avg: { field: "price" } },
          },
        },
      },
    });
    assert.equal(dateHistogramSearch.status, 200, JSON.stringify(dateHistogramSearch.body));
    const dateBuckets = dateHistogramSearch.body.aggregations.by_day.buckets;
    assert.deepEqual(Object.keys(dateBuckets), ["2025-01-01", "2025-01-02", "2025-01-03", "2025-01-04"]);
    assert.deepEqual(Object.values(dateBuckets).map(({ doc_count, revenue, average }) => [doc_count, revenue.value, average.value]), [
      [1, 12.5, 12.5], [1, 4.5, 4.5], [1, 0, null], [0, 0, null],
    ]);
    assert.deepEqual(dateBuckets["2025-01-02"].key_as_string, "2025-01-02");

    const emptyMetrics = await request(localUrl, "/warehouse:metrics/_search", "POST", {
      size: 0,
      aggs: {
        revenue: { sum: { field: "unmapped_price" } },
        average_price: { avg: { field: "unmapped_price" } },
        price_stats: { stats: { field: "unmapped_price" } },
        lowest: { min: { field: "unmapped_price" } },
        highest: { max: { field: "unmapped_price" } },
        priced_documents: { value_count: { field: "unmapped_price" } },
      },
    });
    assert.equal(emptyMetrics.status, 200, JSON.stringify(emptyMetrics.body));
    assert.deepEqual(emptyMetrics.body.aggregations, {
      revenue: { value: 0 },
      average_price: { value: null },
      price_stats: { count: 0, min: null, max: null, avg: null, sum: 0 },
      lowest: { value: null },
      highest: { value: null },
      priced_documents: { value: 0 },
    });

    const catalog = await request(remoteUrl, "/catalog", "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { category: { type: "keyword" }, price: { type: "double" } } },
    });
    assert.equal(catalog.status, 200, JSON.stringify(catalog.body));
    const catalogDocuments = [
      ["1", { category: "alpha", price: 10 }],
      ["2", { category: "alpha", price: 14 }],
      ["3", { category: "beta", price: 6 }],
      ["4", { price: 5 }],
      ["5", {}],
    ];
    for (const [id, document] of catalogDocuments) {
      const indexed = await request(remoteUrl, `/catalog/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const localCatalog = await request(localUrl, "/catalog", "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { category: { type: "keyword" }, price: { type: "double" } } },
    });
    assert.equal(localCatalog.status, 200, JSON.stringify(localCatalog.body));
    for (const [id, document] of catalogDocuments) {
      const indexed = await request(localUrl, `/catalog/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const termsRequest = {
      size: 0,
      aggs: {
        by_category: {
          terms: { field: "category", missing: "unlabelled", size: 10, order: { _count: "desc" } },
          meta: { dimension: "catalog" },
          aggs: {
            revenue: { sum: { field: "price", missing: 2 } },
            average_price: { avg: { field: "price" } },
            price_stats: { stats: { field: "price" } },
            priced_documents: { value_count: { field: "price", missing: 0 } },
          },
        },
      },
    };
    const termsSearch = await request(localUrl, "/warehouse:catalog/_search", "POST", termsRequest);
    assert.equal(termsSearch.status, 200, JSON.stringify(termsSearch.body));
    assert.deepEqual(termsSearch.body.aggregations, {
      by_category: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [
          {
            key: "alpha",
            doc_count: 2,
            revenue: { value: 24 },
            average_price: { value: 12 },
            price_stats: { count: 2, min: 10, max: 14, avg: 12, sum: 24 },
            priced_documents: { value: 2 },
          },
          {
            key: "unlabelled",
            doc_count: 2,
            revenue: { value: 7 },
            average_price: { value: 5 },
            price_stats: { count: 1, min: 5, max: 5, avg: 5, sum: 5 },
            priced_documents: { value: 2 },
          },
          {
            key: "beta",
            doc_count: 1,
            revenue: { value: 6 },
            average_price: { value: 6 },
            price_stats: { count: 1, min: 6, max: 6, avg: 6, sum: 6 },
            priced_documents: { value: 1 },
          },
        ],
        meta: { dimension: "catalog" },
      },
    });

    const localNodes = await request(localUrl, "/_nodes/_local");
    const localNode = Object.values(localNodes.body.nodes)[0];
    const reverseConfigured = await request(remoteUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.local.seeds": [localNode.transport_address] },
    });
    assert.equal(reverseConfigured.status, 200, JSON.stringify(reverseConfigured.body));
    const reverseTermsSearch = await request(remoteUrl, "/local:catalog/_search", "POST", termsRequest);
    assert.equal(reverseTermsSearch.status, 200, JSON.stringify(reverseTermsSearch.body));
    assert.deepEqual(reverseTermsSearch.body.aggregations, termsSearch.body.aggregations);

    const nestedBucketRequest = {
      size: 0,
      aggs: {
        by_day: {
          date_histogram: { field: "occurred_at", calendar_interval: "day" },
          aggs: {
            by_title: {
              terms: { field: "title", size: 10 },
              aggs: { revenue: { sum: { field: "price" } } },
            },
          },
        },
      },
    };
    const directNestedSearch = await request(remoteUrl, "/metrics/_search", "POST", nestedBucketRequest);
    assert.equal(directNestedSearch.status, 200, JSON.stringify(directNestedSearch.body));
    const crossClusterNestedSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", nestedBucketRequest);
    assert.equal(crossClusterNestedSearch.status, 200, JSON.stringify(crossClusterNestedSearch.body));
    assert.deepEqual(crossClusterNestedSearch.body.aggregations, directNestedSearch.body.aggregations);
    assert.deepEqual(Object.values(crossClusterNestedSearch.body.aggregations.by_day.buckets).map((bucket) => [
      new Date(bucket.key).toISOString().slice(0, 10),
      bucket.by_title.buckets.map(({ key, doc_count, revenue }) => [key, doc_count, revenue.value]),
    ]), [
      ["2025-01-02", [["alpha", 1, 12.5]]],
      ["2025-01-03", [["beta", 1, 4.5], ["unpriced", 1, 0]]],
    ]);

    const emptyNestedBucketRequest = {
      size: 0,
      aggs: {
        by_day: {
          date_histogram: {
            field: "occurred_at",
            calendar_interval: "day",
            extended_bounds: { min: "2025-01-01", max: "2025-01-04" },
          },
          aggs: { by_title: { terms: { field: "title" } } },
        },
      },
    };
    const directEmptyNestedSearch = await request(remoteUrl, "/metrics/_search", "POST", emptyNestedBucketRequest);
    assert.equal(directEmptyNestedSearch.status, 200, JSON.stringify(directEmptyNestedSearch.body));
    const crossClusterEmptyNestedSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", emptyNestedBucketRequest);
    assert.equal(crossClusterEmptyNestedSearch.status, 200, JSON.stringify(crossClusterEmptyNestedSearch.body));
    assert.deepEqual(crossClusterEmptyNestedSearch.body.aggregations, directEmptyNestedSearch.body.aggregations);

    const histogramRequest = {
      size: 0,
      aggs: {
        by_price: {
          histogram: {
            field: "price",
            interval: 4,
            keyed: true,
            min_doc_count: 0,
            extended_bounds: { min: 0, max: 16 },
          },
          meta: { dimension: "price" },
          aggs: {
            revenue: { sum: { field: "price", missing: 0 } },
            priced_documents: { value_count: { field: "price" } },
          },
        },
      },
    };
    const directHistogramSearch = await request(remoteUrl, "/metrics/_search", "POST", histogramRequest);
    assert.equal(directHistogramSearch.status, 200, JSON.stringify(directHistogramSearch.body));
    const crossClusterHistogramSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", histogramRequest);
    assert.equal(crossClusterHistogramSearch.status, 200, JSON.stringify(crossClusterHistogramSearch.body));
    assert.deepEqual(crossClusterHistogramSearch.body.aggregations, directHistogramSearch.body.aggregations);

    const rangeRequest = {
      size: 0,
      aggs: {
        price_bands: {
          range: {
            field: "price",
            format: "0.00",
            missing: 3,
            keyed: true,
            ranges: [{ key: "under-5", to: 5 }, { from: 5, to: 10 }, { key: "at-least-10", from: 10 }],
          },
          meta: { dimension: "price" },
          aggs: { revenue: { sum: { field: "price" } } },
        },
        by_period: {
          date_range: {
            field: "occurred_at",
            format: "yyyy-MM-dd",
            time_zone: "Europe/Berlin",
            keyed: true,
            ranges: [
              { key: "before", to: "2025-01-03" },
              { key: "after", from: "2025-01-03", to: "2025-01-04" },
            ],
          },
          aggs: { event_count: { value_count: { field: "occurred_at" } } },
        },
      },
    };
    const directRangeSearch = await request(remoteUrl, "/metrics/_search", "POST", rangeRequest);
    assert.equal(directRangeSearch.status, 200, JSON.stringify(directRangeSearch.body));
    const crossClusterRangeSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", rangeRequest);
    assert.equal(crossClusterRangeSearch.status, 200, JSON.stringify(crossClusterRangeSearch.body));
    assert.deepEqual(crossClusterRangeSearch.body.aggregations, directRangeSearch.body.aggregations);
    assert.deepEqual(directRangeSearch.body.aggregations.price_bands.buckets, {
      "under-5": { to: 5, to_as_string: "5.00", doc_count: 2, revenue: { value: 4.5 } },
      "5.00-10.00": { from: 5, from_as_string: "5.00", to: 10, to_as_string: "10.00", doc_count: 0, revenue: { value: 0 } },
      "at-least-10": { from: 10, from_as_string: "10.00", doc_count: 1, revenue: { value: 12.5 } },
    });
    assert.deepEqual(directRangeSearch.body.aggregations.by_period.buckets, {
      before: { to: Date.parse("2025-01-02T23:00:00Z"), to_as_string: "2025-01-03", doc_count: 1, event_count: { value: 1 } },
      after: {
        from: Date.parse("2025-01-02T23:00:00Z"),
        from_as_string: "2025-01-03",
        to: Date.parse("2025-01-03T23:00:00Z"),
        to_as_string: "2025-01-04",
        doc_count: 1,
        event_count: { value: 1 },
      },
    });

    const filterRequest = {
      size: 0,
      aggs: {
        matching: {
          filter: { bool: { filter: [{ term: { title: "alpha" } }, { range: { price: { gte: 10 } } }] } },
          meta: { dimension: "matching" },
          aggs: { revenue: { sum: { field: "price" } } },
        },
        by_segment: {
          filters: {
            filters: {
              premium: { range: { price: { gte: 10 } } },
              titled: { exists: { field: "title" } },
            },
            other_bucket: true,
            other_bucket_key: "unmatched",
            keyed: false,
          },
          meta: { dimension: "segment" },
          aggs: { revenue: { sum: { field: "price" } } },
        },
        by_position: {
          filters: { filters: [{ term: { title: "beta" } }, { term: { title: "unpriced" } }] },
          aggs: { price_count: { value_count: { field: "price" } } },
        },
      },
    };
    const directFilterSearch = await request(remoteUrl, "/metrics/_search", "POST", filterRequest);
    assert.equal(directFilterSearch.status, 200, JSON.stringify(directFilterSearch.body));
    const crossClusterFilterSearch = await request(localUrl, "/warehouse:metrics/_search", "POST", filterRequest);
    assert.equal(crossClusterFilterSearch.status, 200, JSON.stringify(crossClusterFilterSearch.body));
    assert.deepEqual(crossClusterFilterSearch.body.aggregations, directFilterSearch.body.aggregations);
    assert.deepEqual(directFilterSearch.body.aggregations, {
      matching: { doc_count: 1, revenue: { value: 12.5 }, meta: { dimension: "matching" } },
      by_segment: {
        buckets: [
          { key: "premium", doc_count: 1, revenue: { value: 12.5 } },
          { key: "titled", doc_count: 3, revenue: { value: 17 } },
          { key: "unmatched", doc_count: 0, revenue: { value: 0 } },
        ],
        meta: { dimension: "segment" },
      },
      by_position: {
        buckets: [
          { doc_count: 1, price_count: { value: 1 } },
          { doc_count: 1, price_count: { value: 0 } },
        ],
      },
    });
  } finally {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});

test("runs nested and reverse_nested aggregations across native remote Search connections in both directions", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-nested-aggregation-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-nested-aggregation-local-")),
  ]);
  const servers = [];
  const startServer = async (dataPath, clusterName) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(dataPaths[0], "nested-aggregation-remote");
    const localUrl = await startServer(dataPaths[1], "nested-aggregation-local");
    const created = await request(remoteUrl, "/catalog", "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          tags: { type: "keyword" },
          summary: { type: "keyword" },
          comments: {
            type: "nested",
            properties: {
              author: { type: "keyword" },
              votes: { type: "nested", properties: { voter: { type: "keyword" } } },
            },
          },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const localCreated = await request(localUrl, "/catalog", "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          tags: { type: "keyword" },
          summary: { type: "keyword" },
          comments: {
            type: "nested",
            properties: {
              author: { type: "keyword" },
              votes: { type: "nested", properties: { voter: { type: "keyword" } } },
            },
          },
        },
      },
    });
    assert.equal(localCreated.status, 200, JSON.stringify(localCreated.body));
    for (const [id, document] of [
      ["book-1", {
        tags: ["shared", "first"],
        summary: "present",
        comments: [
          { author: "a", votes: [{ voter: "x" }, { voter: "x" }] },
          { author: "b", votes: [{ voter: "x" }] },
        ],
      }],
      ["book-2", { tags: ["shared"], comments: [{ author: "a", votes: [] }] }],
    ]) {
      const indexed = await request(remoteUrl, `/catalog/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
      const localIndexed = await request(localUrl, `/catalog/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(localIndexed.status, 201, JSON.stringify(localIndexed.body));
    }

    const aggregations = {
      comments: {
        nested: { path: "comments" },
        meta: { scope: "comment" },
        aggs: {
          authors: {
            terms: { field: "comments.author", size: 10 },
            aggs: {
              books: {
                reverse_nested: {},
                meta: { scope: "root" },
                aggs: { tags: { terms: { field: "tags", size: 10 } } },
              },
            },
          },
        },
      },
      votes: {
        nested: { path: "comments.votes" },
        aggs: {
          voters: {
            terms: { field: "comments.votes.voter", size: 10 },
            aggs: { comments: { reverse_nested: { path: "comments" } } },
          },
        },
      },
      all_documents: {
        global: {},
        meta: { scope: "index" },
        aggs: { tag_count: { value_count: { field: "tags" } } },
      },
      missing_summary: {
        missing: { field: "summary" },
        meta: { scope: "missing-summary" },
        aggs: { tags: { terms: { field: "tags", size: 10 } } },
      },
    };
    const searchRequest = { size: 0, aggs: aggregations };
    const direct = await request(remoteUrl, "/catalog/_search", "POST", searchRequest);
    assert.equal(direct.status, 200, JSON.stringify(direct.body));

    const remoteNodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(remoteNodes.body.nodes)[0];
    const connected = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(connected.status, 200, JSON.stringify(connected.body));
    const outgoingRemoteSearch = await request(localUrl, "/warehouse:catalog/_search", "POST", searchRequest);
    assert.equal(outgoingRemoteSearch.status, 200, JSON.stringify(outgoingRemoteSearch.body));
    assert.deepEqual(outgoingRemoteSearch.body.aggregations, direct.body.aggregations);

    const localNodes = await request(localUrl, "/_nodes/_local");
    const localNode = Object.values(localNodes.body.nodes)[0];
    const reverseConnected = await request(remoteUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.local.seeds": [localNode.transport_address] },
    });
    assert.equal(reverseConnected.status, 200, JSON.stringify(reverseConnected.body));
    const incomingRemoteSearch = await request(remoteUrl, "/local:catalog/_search", "POST", searchRequest);
    assert.equal(incomingRemoteSearch.status, 200, JSON.stringify(incomingRemoteSearch.body));
    assert.deepEqual(incomingRemoteSearch.body.aggregations, direct.body.aggregations);
    assert.equal(direct.body.aggregations.comments.doc_count, 3);
    assert.equal(direct.body.aggregations.comments.meta.scope, "comment");
    const authors = Object.fromEntries(direct.body.aggregations.comments.authors.buckets.map(({ key, ...bucket }) => [key, bucket]));
    assert.equal(authors.a.doc_count, 2);
    assert.equal(authors.a.books.doc_count, 2);
    assert.deepEqual(authors.a.books.tags.buckets.map(({ key, doc_count }) => [key, doc_count]), [["shared", 2], ["first", 1]]);
    assert.equal(authors.a.books.meta.scope, "root");
    assert.equal(direct.body.aggregations.votes.doc_count, 3);
    assert.equal(direct.body.aggregations.votes.voters.buckets[0].comments.doc_count, 2);
    assert.equal(direct.body.aggregations.all_documents.doc_count, 2);
    assert.equal(direct.body.aggregations.all_documents.tag_count.value, 3);
    assert.equal(direct.body.aggregations.all_documents.meta.scope, "index");
    assert.equal(direct.body.aggregations.missing_summary.doc_count, 1);
    assert.deepEqual(direct.body.aggregations.missing_summary.tags.buckets, [{ key: "shared", doc_count: 1 }]);

    const scopedRequest = {
      size: 0,
      query: { term: { tags: "first" } },
      aggs: {
        selected_tags: { value_count: { field: "tags" } },
        all_documents: { global: {}, aggs: { tag_count: { value_count: { field: "tags" } } } },
      },
    };
    const scopedDirect = await request(remoteUrl, "/catalog/_search", "POST", scopedRequest);
    assert.equal(scopedDirect.status, 200, JSON.stringify(scopedDirect.body));
    const scopedOutgoing = await request(localUrl, "/warehouse:catalog/_search", "POST", scopedRequest);
    assert.equal(scopedOutgoing.status, 200, JSON.stringify(scopedOutgoing.body));
    assert.deepEqual(scopedOutgoing.body.aggregations, scopedDirect.body.aggregations);
    const scopedIncoming = await request(remoteUrl, "/local:catalog/_search", "POST", scopedRequest);
    assert.equal(scopedIncoming.status, 200, JSON.stringify(scopedIncoming.body));
    assert.deepEqual(scopedIncoming.body.aggregations, scopedDirect.body.aggregations);
    assert.equal(scopedDirect.body.aggregations.selected_tags.value, 2);
    assert.equal(scopedDirect.body.aggregations.all_documents.doc_count, 2);
    assert.equal(scopedDirect.body.aggregations.all_documents.tag_count.value, 3);
  } finally {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});

test("runs children aggregations across native remote Search connections in both directions", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-children-aggregation-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-children-aggregation-local-")),
  ]);
  const servers = [];
  const startServer = async (dataPath, clusterName) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(dataPaths[0], "children-aggregation-remote");
    const localUrl = await startServer(dataPaths[1], "children-aggregation-local");
    const mappings = {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          relation: { type: "join", relations: { question: "answer" } },
          status: { type: "keyword" },
          score: { type: "integer" },
        },
      },
    };
    for (const base of [remoteUrl, localUrl]) {
      const created = await request(base, "/qa", "PUT", mappings);
      assert.equal(created.status, 200, JSON.stringify(created.body));
      for (const [id, routing, document] of [
        ["q1", "q1", { relation: "question", status: "open" }],
        ["a1", "q1", { relation: { name: "answer", parent: "q1" }, status: "accepted", score: 5 }],
        ["a2", "q1", { relation: { name: "answer", parent: "q1" }, status: "accepted", score: 3 }],
        ["q2", "q2", { relation: "question", status: "closed" }],
        ["a3", "q2", { relation: { name: "answer", parent: "q2" }, status: "rejected", score: 8 }],
      ]) {
        const indexed = await request(base, `/qa/_doc/${id}?routing=${routing}&refresh=true`, "PUT", document);
        assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
      }
    }

    const searchRequest = {
      size: 0,
      query: { term: { status: "open" } },
      aggs: {
        answers: {
          children: { type: "answer" },
          meta: { relation: "answer" },
          aggs: {
            by_status: { terms: { field: "status", size: 10 } },
            total_score: { sum: { field: "score" } },
          },
        },
      },
    };
    const direct = await request(remoteUrl, "/qa/_search", "POST", searchRequest);
    assert.equal(direct.status, 200, JSON.stringify(direct.body));
    const remoteNodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(remoteNodes.body.nodes)[0];
    const connected = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(connected.status, 200, JSON.stringify(connected.body));
    const outgoing = await request(localUrl, "/warehouse:qa/_search", "POST", searchRequest);
    assert.equal(outgoing.status, 200, JSON.stringify(outgoing.body));
    assert.deepEqual(outgoing.body.aggregations, direct.body.aggregations);

    const localNodes = await request(localUrl, "/_nodes/_local");
    const localNode = Object.values(localNodes.body.nodes)[0];
    const reverseConnected = await request(remoteUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.local.seeds": [localNode.transport_address] },
    });
    assert.equal(reverseConnected.status, 200, JSON.stringify(reverseConnected.body));
    const incoming = await request(remoteUrl, "/local:qa/_search", "POST", searchRequest);
    assert.equal(incoming.status, 200, JSON.stringify(incoming.body));
    assert.deepEqual(incoming.body.aggregations, direct.body.aggregations);
    assert.equal(direct.body.aggregations.answers.doc_count, 2);
    assert.equal(direct.body.aggregations.answers.total_score.value, 8);
    assert.equal(direct.body.aggregations.answers.by_status.buckets[0].key, "accepted");
    assert.equal(direct.body.aggregations.answers.by_status.buckets[0].doc_count, 2);
    assert.equal(direct.body.aggregations.answers.meta.relation, "answer");
  } finally {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});

test("runs composite aggregations with paging across native remote Search connections in both directions", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-composite-aggregation-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-composite-aggregation-local-")),
  ]);
  const servers = [];
  const startServer = async (dataPath, clusterName) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(dataPaths[0], "composite-aggregation-remote");
    const localUrl = await startServer(dataPaths[1], "composite-aggregation-local");
    const indexDefinition = {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          price: { type: "double" },
          timestamp: { type: "date" },
          location: { type: "geo_point" },
        },
      },
    };
    const documents = [
      ["1", { category: "alpha", price: 4, timestamp: "2025-01-01T09:00:00Z", location: { lat: 52.5, lon: 13.4 } }],
      ["2", { category: "alpha", price: 16, timestamp: "2025-01-02T09:00:00Z", location: { lat: 37.7, lon: -122.4 } }],
      ["3", { category: "beta", price: 25, timestamp: "2025-01-02T09:00:00Z", location: { lat: 35.7, lon: 139.7 } }],
      ["4", { price: 5, timestamp: "2025-01-03T09:00:00Z" }],
      ["5", { category: "beta", price: 8, timestamp: "2025-01-01T09:00:00Z", location: { lat: 52.5, lon: 13.4 } }],
    ];
    for (const base of [remoteUrl, localUrl]) {
      const created = await request(base, "/events", "PUT", indexDefinition);
      assert.equal(created.status, 200, JSON.stringify(created.body));
      for (const [id, document] of documents) {
        const indexed = await request(base, `/events/_doc/${id}?refresh=true`, "PUT", document);
        assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
      }
    }

    const makeRequest = (after) => ({
      size: 0,
      aggs: {
        page: {
          composite: {
            size: 2,
            sources: [
              { category: { terms: { field: "category", order: "asc", missing_bucket: true, missing_order: "last" } } },
              { price_band: { histogram: { field: "price", interval: 10, order: "desc" } } },
              { day: { date_histogram: { field: "timestamp", calendar_interval: "day", format: "yyyy-MM-dd" } } },
              { tile: { geotile_grid: { field: "location", precision: 5, missing_bucket: true, missing_order: "last" } } },
            ],
            ...(after === undefined ? {} : { after }),
          },
          meta: { dimension: "daily revenue" },
          aggs: { revenue: { sum: { field: "price" } } },
        },
      },
    });
    const remoteNodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(remoteNodes.body.nodes)[0];
    const connected = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(connected.status, 200, JSON.stringify(connected.body));
    const localNodes = await request(localUrl, "/_nodes/_local");
    const localNode = Object.values(localNodes.body.nodes)[0];
    const reverseConnected = await request(remoteUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.local.seeds": [localNode.transport_address] },
    });
    assert.equal(reverseConnected.status, 200, JSON.stringify(reverseConnected.body));

    const directFirstPage = await request(remoteUrl, "/events/_search", "POST", makeRequest());
    assert.equal(directFirstPage.status, 200, JSON.stringify(directFirstPage.body));
    for (const [base, index] of [[localUrl, "warehouse:events"], [remoteUrl, "local:events"]]) {
      const firstPage = await request(base, `/${index}/_search`, "POST", makeRequest());
      assert.equal(firstPage.status, 200, JSON.stringify(firstPage.body));
      assert.deepEqual(firstPage.body.aggregations, directFirstPage.body.aggregations);
      assert.equal(firstPage.body.aggregations.page.buckets.length, 2);
      assert.deepEqual(firstPage.body.aggregations.page.meta, { dimension: "daily revenue" });
      assert.ok(firstPage.body.aggregations.page.after_key);

      const directSecondPage = await request(remoteUrl, "/events/_search", "POST", makeRequest(directFirstPage.body.aggregations.page.after_key));
      const secondPage = await request(base, `/${index}/_search`, "POST", makeRequest(firstPage.body.aggregations.page.after_key));
      assert.equal(directSecondPage.status, 200, JSON.stringify(directSecondPage.body));
      assert.equal(secondPage.status, 200, JSON.stringify(secondPage.body));
      assert.deepEqual(secondPage.body.aggregations, directSecondPage.body.aggregations);
    }
    assert.deepEqual(directFirstPage.body.aggregations.page.buckets[0].key, {
      category: "alpha",
      price_band: 10,
      day: "2025-01-02",
      tile: "5/5/12",
    });
    assert.equal(directFirstPage.body.aggregations.page.buckets[0].revenue.value, 16);
  } finally {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});
