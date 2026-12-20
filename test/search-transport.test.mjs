import assert from "node:assert/strict";
import test from "node:test";

import {
  decodeRemoteSearchQueryRequestPayload,
  decodeRemoteSearchResponse,
  encodeRemoteSearchQueryRequestPayload,
  encodeRemoteSearchRequestPayload,
  encodeRemoteSearchResponsePayload,
} from "../dist/core/search-transport.js";
import {
  decodeSearchAggregationBuilders,
  decodeSearchAggregationResults,
  encodeSearchAggregationBuilders,
  encodeSearchAggregationResults,
} from "../dist/core/search-aggregation-transport.js";
import { decodeSearchSortFieldMetadata } from "../dist/core/search-sort-transport.js";
import { aggregateDocuments } from "../dist/core/query.js";

const transportVersion = 9_610_006;
const stockSearchResponse = Buffer.from(
  "00000102003f800000023f800000ffffffff0f000000013100000000000000000103001a7b226e616d65223a22616c706861222c2276616c7565223a317d00000000000000010100000016675249587157586253674b50586a4e6e35737a6149510b72656d6f74652d646f637316325465486c7a543752342d585f7339615733517245410000003f800000ffffffff0f00000001320000000000000000010300197b226e616d65223a2262657461222c2276616c7565223a327d00000000000000010100000016675249587157586253674b50586a4e6e35737a6149510b72656d6f74652d646f637316325465486c7a543752342d585f73396157335172454100000000000000000002000101010000000000017846476c75593278315a47566659323975644756346446393164576c6b445846315a584a355157356b526d563059326742466d564e554564515755316e55576379593168334f566c495657733562326341414141414141414145685a6e556b6c5963566459596c4e6e53314259616b35754e584e3659556c5202000000",
  "hex",
);

test("encodes a 9.6 Search request with valid string and collection prefixes", () => {
  const payload = encodeRemoteSearchRequestPayload("remote-docs", 10, transportVersion);
  assert.deepEqual(payload.subarray(0, 14), Buffer.concat([
    Buffer.from([1, 1, 11]),
    Buffer.from("remote-docs"),
  ]));
  assert.throws(() => encodeRemoteSearchRequestPayload("remote-docs", 10_001, transportVersion), RangeError);
});

test("encodes remote Query DSL, paging, routing, and exact total-hit tracking", () => {
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-*"], {
    from: 2,
    size: 3,
    routing: "tenant-1",
    query: { term: { name: "alpha" } },
    track_total_hits: true,
  }, transportVersion);

  assert.equal(payload[0], 1, "Elasticsearch encodes its default QUERY_THEN_FETCH search type as 1");
  assert.ok(payload.includes(Buffer.from("remote-*")));
  assert.ok(payload.includes(Buffer.from("tenant-1")));
  assert.ok(payload.includes(Buffer.from("term")));
  assert.ok(payload.includes(Buffer.from("name")));
  assert.ok(payload.includes(Buffer.from([1, 0x7f, 0xff, 0xff, 0xff])));
  const noTotalCount = encodeRemoteSearchQueryRequestPayload(["remote-*"], {
    size: 1,
    track_total_hits: false,
  }, transportVersion);
  assert.ok(noTotalCount.includes(Buffer.from([1, 0xff, 0xff, 0xff, 0xff])));
});

test("round-trips field and score sorts in the 9.6 Search request", () => {
  const sort = [
    { _score: "desc" },
    { rank: { order: "asc", missing: "_last", mode: "min", unmapped_type: "long" } },
  ];
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-docs"], { sort }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);
  assert.deepEqual(decoded.request.sort, sort);
});

test("round-trips supported metric aggregations and metadata in a 9.6 Search request", () => {
  const aggregations = {
    revenue: { sum: { field: "price", missing: 0 }, meta: { unit: "EUR", labels: ["gross", "monthly"] } },
    average_price: { avg: { field: "price" } },
    price_stats: { stats: { field: "price" } },
    documents: { value_count: { field: "price" } },
  };
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-sales"], { size: 0, aggregations }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);

  assert.deepEqual(decoded.request.aggs, aggregations);
});

test("round-trips terms bucket requests with metric children in the 9.6 Search request", () => {
  const aggregations = {
    by_category: {
      terms: {
        field: "category",
        size: 5,
        min_doc_count: 1,
        shard_min_doc_count: 0,
        show_term_doc_count_error: true,
        order: { _count: "desc" },
        missing: "(missing)",
      },
      meta: { unit: "items" },
      aggs: {
        revenue: { sum: { field: "price", missing: 0 } },
        average_price: { avg: { field: "price" } },
        price_stats: { stats: { field: "price" } },
      },
    },
  };
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-sales"], { size: 0, aggs: aggregations }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);

  assert.deepEqual(decoded.request.aggs, aggregations);
});

test("round-trips date histogram options and metric children in the 9.6 Search request", () => {
  const aggregations = {
    by_day: {
      date_histogram: {
        field: "timestamp",
        calendar_interval: "day",
        time_zone: "Europe/Berlin",
        format: "yyyy-MM-dd",
        offset: "+6h",
        keyed: true,
        min_doc_count: 0,
        order: { revenue: "desc" },
        extended_bounds: { min: "2025-03-29", max: "2025-04-01" },
        hard_bounds: { min: 1743200000000, max: 1743550000000 },
      },
      meta: { dimension: "time" },
      aggs: {
        revenue: { sum: { field: "amount", missing: 0 } },
        average: { avg: { field: "amount" } },
      },
    },
  };
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-events"], { size: 0, aggs: aggregations }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);

  assert.deepEqual(decoded.request.aggs, {
    by_day: {
      date_histogram: {
        field: "timestamp",
        calendar_interval: "day",
        time_zone: "Europe/Berlin",
        format: "yyyy-MM-dd",
        offset: 21_600_000,
        keyed: true,
        min_doc_count: 0,
        order: { revenue: "desc" },
        extended_bounds: { min: "2025-03-29", max: "2025-04-01" },
        hard_bounds: { min: 1_743_200_000_000, max: 1_743_550_000_000 },
      },
      meta: { dimension: "time" },
      aggs: {
        revenue: { sum: { field: "amount", missing: 0 } },
        average: { avg: { field: "amount" } },
      },
    },
  });
});

test("round-trips recursive terms and date histogram builders in a 9.6 Search request", () => {
  const aggregations = {
    by_day: {
      date_histogram: {
        field: "timestamp",
        fixed_interval: "1d",
        offset: 0,
        keyed: false,
        min_doc_count: 0,
        order: { _key: "asc" },
      },
      aggs: {
        by_category: {
          terms: {
            field: "category",
            size: 3,
            min_doc_count: 1,
            shard_min_doc_count: 0,
            show_term_doc_count_error: false,
            order: { _count: "desc" },
          },
          aggs: {
            nested_day: {
              date_histogram: {
                field: "timestamp",
                calendar_interval: "day",
                offset: 0,
                keyed: false,
                min_doc_count: 0,
                order: { _key: "asc" },
              },
              aggs: { revenue: { sum: { field: "price" } } },
            },
          },
        },
      },
    },
  };
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-sales"], { size: 0, aggs: aggregations }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);

  assert.deepEqual(decoded.request.aggs, aggregations);
});

test("round-trips numeric histogram options and nested aggregations in a 9.6 Search request", () => {
  const aggregations = {
    by_level: {
      histogram: {
        field: "level",
        interval: 2,
        offset: 0.5,
        keyed: true,
        min_doc_count: 0,
        order: { total: "desc" },
        format: "0.00",
        missing: 0,
        extended_bounds: { min: -1.5, max: 4.5 },
        hard_bounds: { min: -2, max: 5 },
      },
      meta: { dimension: "level" },
      aggs: {
        total: { sum: { field: "amount" } },
        by_category: {
          terms: {
            field: "category",
            size: 4,
            min_doc_count: 1,
            shard_min_doc_count: 0,
            show_term_doc_count_error: false,
            order: { _count: "desc" },
          },
        },
      },
    },
  };
  const payload = encodeRemoteSearchQueryRequestPayload(["remote-metrics"], { size: 0, aggs: aggregations }, transportVersion);
  const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);
  const builderPayload = encodeSearchAggregationBuilders(aggregations);
  const builderDecoded = decodeSearchAggregationBuilders(builderPayload, 0);

  assert.deepEqual(decoded.request.aggs, aggregations);
  assert.equal(builderDecoded.bytesRead, builderPayload.length);
  assert.equal(builderDecoded.definitions?.by_level.histogram.interval, 2);
  assert.equal(builderDecoded.definitions?.by_level.histogram.offset, 0.5);
  assert.equal(builderDecoded.definitions?.by_level.aggs.by_category.terms.field, "category");
});

test("round-trips range and date_range builders with bounds, format, timezone, children, and metadata", () => {
  const aggregations = {
    price_bands: {
      range: {
        field: "price",
        format: "0.00",
        missing: 0,
        keyed: true,
        ranges: [{ key: "under-5", to: 5 }, { from: 5, to: 10 }, { from: 10 }],
      },
      meta: { dimension: "price" },
      aggs: { revenue: { sum: { field: "amount" } } },
    },
    by_period: {
      date_range: {
        field: "occurred_at",
        format: "yyyy-MM-dd",
        time_zone: "Europe/Berlin",
        keyed: false,
        ranges: [{ key: "early", to: "2025-01-03" }, { from: "2025-01-03", to: "2025-01-05" }],
      },
      aggs: { count: { value_count: { field: "occurred_at" } } },
    },
  };
  const builderPayload = encodeSearchAggregationBuilders(aggregations);
  const builderDecoded = decodeSearchAggregationBuilders(builderPayload, 0);
  assert.equal(builderDecoded.bytesRead, builderPayload.length);
  assert.deepEqual(builderDecoded.definitions, aggregations);

  const requestPayload = encodeRemoteSearchQueryRequestPayload(["remote-sales"], { size: 0, aggs: aggregations }, transportVersion);
  assert.deepEqual(decodeRemoteSearchQueryRequestPayload(requestPayload, transportVersion).request.aggs, aggregations);
});

test("round-trips filter and filters query builders with nested aggregations", () => {
  const aggregations = {
    matching: {
      filter: { bool: { filter: [{ term: { status: "open" } }, { range: { price: { gte: 5 } } }] } },
      meta: { dimension: "matching" },
      aggs: { revenue: { sum: { field: "price" } } },
    },
    by_status: {
      filters: {
        filters: {
          open: { term: { status: "open" } },
          expensive: { range: { price: { gte: 10 } } },
        },
        other_bucket: true,
        other_bucket_key: "other",
        keyed: false,
      },
      aggs: { revenue: { sum: { field: "price" } } },
    },
    by_position: {
      filters: { filters: [{ term: { status: "open" } }, { term: { status: "closed" } }] },
    },
  };
  const payload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const decoded = decodeSearchAggregationBuilders(payload, 0, transportVersion);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.definitions?.matching.filter, {
    bool: { filter: [{ term: { status: { value: "open" } } }, { range: { price: { gte: 5 } } }] },
  });
  assert.deepEqual(decoded.definitions?.matching.aggs, aggregations.matching.aggs);
  assert.deepEqual(decoded.definitions?.by_status.filters.filters, {
    expensive: aggregations.by_status.filters.filters.expensive,
    open: { term: { status: { value: "open" } } },
  });
  assert.equal(decoded.definitions?.by_status.filters.keyed, false);
  assert.equal(decoded.definitions?.by_status.filters.other_bucket, true);
  assert.equal(decoded.definitions?.by_status.filters.other_bucket_key, "other");
  assert.deepEqual(decoded.definitions?.by_position.filters.filters, [
    { term: { status: { value: "open" } } },
    { term: { status: { value: "closed" } } },
  ]);
});

test("round-trips nested and reverse_nested builders with paths, metadata, and children", () => {
  const aggregations = {
    comments: {
      nested: { path: "comments" },
      meta: { scope: "comment" },
      aggs: {
        authors: {
          terms: { field: "comments.author", size: 10, min_doc_count: 1, shard_min_doc_count: 0, order: { _count: "desc" }, show_term_doc_count_error: false },
          aggs: {
            books: {
              reverse_nested: {},
              meta: { scope: "root" },
              aggs: { tags: { terms: { field: "tags", size: 10, min_doc_count: 1, shard_min_doc_count: 0, order: { _count: "desc" }, show_term_doc_count_error: false } } },
            },
          },
        },
      },
    },
    votes: {
      nested: { path: "comments.votes" },
      aggs: {
        voters: {
          terms: { field: "comments.votes.voter", size: 10, min_doc_count: 1, shard_min_doc_count: 0, order: { _count: "desc" }, show_term_doc_count_error: false },
          aggs: { comments: { reverse_nested: { path: "comments" } } },
        },
      },
    },
  };
  const payload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const decoded = decodeSearchAggregationBuilders(payload, 0, transportVersion);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.definitions, aggregations);
});

test("round-trips composite source definitions, paging keys, metadata, and metric children", () => {
  const aggregations = {
    page: {
      composite: {
        size: 3,
        sources: [
          { category: { terms: { field: "category", order: "asc", missing_bucket: true, missing_order: "last" } } },
          { price_band: { histogram: { field: "price", interval: 10, order: "desc" } } },
          { day: { date_histogram: {
            field: "timestamp",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            offset: "+6h",
            format: "yyyy-MM-dd",
          } } },
        ],
        after: { category: "books", price_band: 20, day: "2025-01-02" },
      },
      meta: { dimension: "daily revenue" },
      aggs: { revenue: { sum: { field: "price" } } },
    },
  };
  const payload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const decoded = decodeSearchAggregationBuilders(payload, 0, transportVersion);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.definitions, {
    page: {
      composite: {
        size: 3,
        sources: [
          { category: { terms: { field: "category", order: "asc", missing_bucket: true, missing_order: "last" } } },
          { price_band: { histogram: { field: "price", order: "desc", missing_bucket: false, missing_order: "default", interval: 10 } } },
          { day: { date_histogram: {
            field: "timestamp",
            order: "asc",
            missing_bucket: false,
            missing_order: "default",
            calendar_interval: "day",
            time_zone: "Europe/Berlin",
            format: "yyyy-MM-dd",
            offset: 6 * 60 * 60 * 1000,
          } } },
        ],
        after: { category: "books", price_band: 20, day: "2025-01-02" },
      },
      aggs: { revenue: { sum: { field: "price" } } },
      meta: { dimension: "daily revenue" },
    },
  });
});

test("round-trips composite geotile precision, bounds, and paging keys", () => {
  const aggregations = {
    by_location: {
      composite: {
        size: 4,
        sources: [{ tile: { geotile_grid: {
          field: "location",
          precision: 12,
          bounds: {
            top_left: { lat: 60, lon: -15 },
            bottom_right: { lat: 45, lon: 35 },
          },
          order: "desc",
          missing_bucket: true,
          missing_order: "last",
        } } }],
        after: { tile: "12/2048/1365" },
      },
    },
  };
  const payload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const decoded = decodeSearchAggregationBuilders(payload, 0, transportVersion);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.definitions, {
    by_location: {
      composite: {
        size: 4,
        sources: [{ tile: { geotile_grid: {
          field: "location",
          order: "desc",
          missing_bucket: true,
          missing_order: "last",
          precision: 12,
          bounds: {
            top_left: { lat: 60, lon: -15 },
            bottom_right: { lat: 45, lon: 35 },
          },
        } } }],
        after: { tile: "12/2048/1365" },
      },
    },
  });
  assert.throws(() => encodeSearchAggregationBuilders({ by_location: {
    composite: { sources: [{ tile: { geotile_grid: { field: "location", precision: 30 } } }] },
  } }, transportVersion), /precision.*0 and 29/u);
});

test("round-trips inline and stored scripts in composite source transport", () => {
  const aggregations = {
    script_sources: {
      composite: {
        size: 2,
        sources: [
          { label: { terms: {
            script: {
              source: "params.prefix + doc['category'].value",
              lang: "painless",
              options: { compiler: "test" },
              params: { prefix: "group-" },
            },
            value_type: "string",
          } } },
          { amount_band: { histogram: {
            field: "amount",
            script: { id: "double-amount", params: { factor: 2 } },
            value_type: "double",
            interval: 10,
          } } },
          { day: { date_histogram: {
            script: "params.timestamp",
            value_type: "date",
            fixed_interval: "1d",
          } } },
        ],
      },
    },
  };
  const expected = {
    script_sources: {
      composite: {
        size: 2,
        sources: [
          { label: { terms: {
            script: {
              source: "params.prefix + doc['category'].value",
              lang: "painless",
              options: { compiler: "test" },
              params: { prefix: "group-" },
            },
            value_type: "string",
            order: "asc",
            missing_bucket: false,
            missing_order: "default",
          } } },
          { amount_band: { histogram: {
            field: "amount",
            script: { id: "double-amount", params: { factor: 2 } },
            value_type: "double",
            order: "asc",
            missing_bucket: false,
            missing_order: "default",
            interval: 10,
          } } },
          { day: { date_histogram: {
            script: { source: "params.timestamp", lang: "painless" },
            value_type: "date",
            order: "asc",
            missing_bucket: false,
            missing_order: "default",
            fixed_interval: "1d",
            offset: 0,
          } } },
        ],
      },
    },
  };
  const payload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const decoded = decodeSearchAggregationBuilders(payload, 0, transportVersion);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.definitions, expected);
  const requestPayload = encodeRemoteSearchQueryRequestPayload(["remote-scripts"], { size: 0, aggs: aggregations }, transportVersion);
  assert.deepEqual(decodeRemoteSearchQueryRequestPayload(requestPayload, transportVersion).request.aggs, expected);
  assert.throws(() => encodeSearchAggregationBuilders({ invalid: {
    composite: { sources: [{ bucket: { terms: { script: { source: "return 1", options: { invalid: 1 } } } } }] },
  } }, transportVersion), /options\.invalid.*string/u);
  assert.throws(() => encodeSearchAggregationBuilders({ invalid: {
    composite: { sources: [{ bucket: { terms: { script: "return 1", value_type: "geo_point" } } }] },
  } }, transportVersion), /value_type/u);
});

test("round-trips default composite date keys as numeric epoch values", () => {
  const definitions = {
    by_day: {
      composite: {
        size: 1,
        sources: [{ day: { date_histogram: { field: "timestamp", calendar_interval: "day" } } }],
      },
    },
  };
  const timestamp = Date.parse("2025-01-02T00:00:00.000Z");
  const payload = encodeSearchAggregationResults({
    by_day: { buckets: [{ key: { day: timestamp }, doc_count: 1 }] },
  }, definitions);
  const decoded = decodeSearchAggregationResults(payload, 0);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.aggregations, {
    by_day: {
      buckets: [{ key: { day: timestamp }, doc_count: 1 }],
      after_key: { day: timestamp },
    },
  });
});

test("round-trips packed composite geotile bucket keys through precision 29", () => {
  const definitions = {
    by_location: {
      composite: {
        size: 1,
        sources: [{ tile: { geotile_grid: { field: "location", precision: 29 } } }],
      },
      aggs: { total: { sum: { field: "price" } } },
    },
  };
  const key = "29/536870911/536870911";
  const results = {
    by_location: {
      buckets: [{ key: { tile: key }, doc_count: 2, total: { value: 15 } }],
      after_key: { tile: key },
    },
  };
  const payload = encodeSearchAggregationResults(results, definitions);
  const decoded = decodeSearchAggregationResults(payload, 0);

  assert.equal(decoded.bytesRead, payload.length);
  assert.deepEqual(decoded.aggregations, {
    by_location: {
      buckets: [{ key: { tile: key }, doc_count: 2, total: { value: 15 } }],
      after_key: { tile: key },
    },
  });
});

test("pages local composite geotile buckets with bounds, missing values, and child metrics", () => {
  const documents = [
    { id: "1", source: { location: { lat: 37.7, lon: -122.4 }, price: 2 } },
    { id: "2", source: { location: { lat: 41.9, lon: -87.6 }, price: 3 } },
    { id: "3", source: { location: { lat: 52.5, lon: 13.4 }, price: 5 } },
    { id: "4", source: { location: { lat: 35.7, lon: 139.7 }, price: 7 } },
    { id: "5", source: { price: 11 } },
  ];
  const mappings = { properties: { location: { type: "geo_point" }, price: { type: "double" } } };
  const mappingsByDocument = new WeakMap(documents.map((document) => [document, mappings]));
  const context = { mappingsByDocument };
  const makeDefinitions = (after) => ({
    tiles: {
      composite: {
        size: 2,
        sources: [{ tile: { geotile_grid: {
          field: "location",
          precision: 2,
          bounds: { top_left: { lat: 60, lon: -100 }, bottom_right: { lat: 30, lon: 20 } },
          missing_bucket: true,
          missing_order: "last",
        } } }],
        ...(after === undefined ? {} : { after }),
      },
      aggs: { total: { sum: { field: "price" } } },
    },
  });

  const firstPage = aggregateDocuments(makeDefinitions(), documents, context).tiles;
  assert.deepEqual(firstPage.buckets.map((bucket) => bucket.key.tile), ["2/0/1", "2/1/1"]);
  assert.deepEqual(firstPage.buckets.map((bucket) => bucket.total.value), [2, 3]);
  assert.deepEqual(firstPage.after_key, { tile: "2/1/1" });

  const secondPage = aggregateDocuments(makeDefinitions(firstPage.after_key), documents, context).tiles;
  assert.deepEqual(secondPage.buckets.map((bucket) => bucket.key.tile), ["2/2/1", null]);
  assert.deepEqual(secondPage.buckets.map((bucket) => bucket.total.value), [5, 18]);
});

test("pages composite terms and histogram buckets from stored and field-value scripts", () => {
  const documents = [
    { id: "1", source: { category: "alpha", price: [2, 9] } },
    { id: "2", source: { category: "beta", price: 3 } },
    { id: "3", source: { category: "alpha", price: 13 } },
  ];
  const mappings = { properties: { category: { type: "keyword" }, price: { type: "double" } } };
  const context = {
    mappingsByDocument: new WeakMap(documents.map((document) => [document, mappings])),
    storedScripts: new Map([[
      "category-label",
      { lang: "painless", source: "params.prefix + doc['category'].value" },
    ]]),
  };
  const definitions = (after) => ({
    by_category_and_price: {
      composite: {
        size: 2,
        sources: [
          { label: { terms: {
            script: { id: "category-label", params: { prefix: "cat-" } },
            value_type: "string",
          } } },
          { band: { histogram: {
            field: "price",
            script: { source: "_value * params.factor", params: { factor: 2 } },
            value_type: "double",
            interval: 10,
          } } },
        ],
        ...(after === undefined ? {} : { after }),
      },
      aggs: { total_price: { sum: { field: "price" } } },
    },
  });

  const firstPage = aggregateDocuments(definitions(), documents, context).by_category_and_price;
  assert.deepEqual(firstPage.buckets.map((bucket) => bucket.key), [
    { label: "cat-alpha", band: 0 },
    { label: "cat-alpha", band: 10 },
  ]);
  assert.deepEqual(firstPage.buckets.map((bucket) => bucket.total_price.value), [11, 11]);
  assert.deepEqual(firstPage.after_key, { label: "cat-alpha", band: 10 });

  const secondPage = aggregateDocuments(definitions(firstPage.after_key), documents, context).by_category_and_price;
  assert.deepEqual(secondPage.buckets.map((bucket) => bucket.key), [
    { label: "cat-alpha", band: 20 },
    { label: "cat-beta", band: 0 },
  ]);
  assert.deepEqual(secondPage.buckets.map((bucket) => bucket.total_price.value), [13, 3]);
  assert.throws(() => aggregateDocuments({ by_tile: {
    composite: { sources: [{ tile: { geotile_grid: { script: "doc['location'].value", precision: 2 } } }] },
  } }, documents, context), /geopoint.*not supported by scripts/u);
});

test("rejects range sources outside Elasticsearch 9.6 composite aggregations", () => {
  const definitions = {
    by_price: {
      composite: {
        sources: [{ price_band: { range: { field: "price", ranges: [{ to: 10 }] } } }],
      },
    },
  };

  assert.throws(() => encodeSearchAggregationBuilders(definitions, transportVersion), /does not support \[range\]/u);
  assert.throws(() => aggregateDocuments(definitions, [{ id: "1", source: { price: 5 } }]), /source \[range\] is not supported/u);
});

test("round-trips filter and filters bucket results with keyed and array output", () => {
  const aggregations = {
    matching: {
      filter: { term: { status: "open" } },
      meta: { dimension: "matching" },
      aggs: { revenue: { sum: { field: "price" } } },
    },
    by_status: {
      filters: {
        filters: {
          open: { term: { status: "open" } },
          expensive: { range: { price: { gte: 10 } } },
        },
        other_bucket: true,
        other_bucket_key: "other",
        keyed: false,
      },
      meta: { dimension: "status" },
      aggs: { revenue: { sum: { field: "price" } } },
    },
    by_position: {
      filters: { filters: [{ term: { status: "open" } }, { term: { status: "closed" } }] },
    },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: {
      matching: { doc_count: 2, revenue: { value: 12 } },
      by_status: {
        buckets: [
          { key: "expensive", doc_count: 1, revenue: { value: 10 } },
          { key: "open", doc_count: 2, revenue: { value: 12 } },
          { key: "other", doc_count: 1, revenue: { value: 0 } },
        ],
      },
      by_position: { buckets: [{ doc_count: 2 }, { doc_count: 1 }] },
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    matching: { doc_count: 2, revenue: { value: 12 }, meta: { dimension: "matching" } },
    by_status: {
      buckets: [
        { key: "expensive", doc_count: 1, revenue: { value: 10 } },
        { key: "open", doc_count: 2, revenue: { value: 12 } },
        { key: "other", doc_count: 1, revenue: { value: 0 } },
      ],
      meta: { dimension: "status" },
    },
    by_position: { buckets: [{ doc_count: 2 }, { doc_count: 1 }] },
  });
});

test("round-trips nested and reverse_nested bucket results with metadata and nested metrics", () => {
  const aggregations = {
    comments: {
      nested: { path: "comments" },
      meta: { scope: "comment" },
      aggs: {
        authors: {
          terms: { field: "comments.author", size: 10 },
          aggs: { books: { reverse_nested: {}, meta: { scope: "root" }, aggs: { total: { sum: { field: "price" } } } } },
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
  };
  const results = {
    comments: {
      doc_count: 3,
      meta: { scope: "comment" },
      authors: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [
          { key: "a", doc_count: 2, books: { doc_count: 2, meta: { scope: "root" }, total: { value: 24 } } },
          { key: "b", doc_count: 1, books: { doc_count: 1, meta: { scope: "root" }, total: { value: 7 } } },
        ],
      },
    },
    votes: {
      doc_count: 3,
      voters: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [{ key: "x", doc_count: 3, comments: { doc_count: 2 } }],
      },
    },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: results,
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, results);
});

test("round-trips global and missing builders and their single-bucket results", () => {
  const aggregations = {
    all_documents: {
      global: {},
      meta: { scope: "index" },
      aggs: { tag_count: { value_count: { field: "tags" } } },
    },
    missing_summary: {
      missing: { field: "summary" },
      meta: { scope: "missing-summary" },
      aggs: { lowest_price: { min: { field: "price" } } },
    },
  };
  const builderPayload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const builderDecoded = decodeSearchAggregationBuilders(builderPayload, 0, transportVersion);
  assert.equal(builderDecoded.bytesRead, builderPayload.length);
  assert.deepEqual(builderDecoded.definitions, aggregations);

  const results = {
    all_documents: { doc_count: 5, tag_count: { value: 8 }, meta: { scope: "index" } },
    missing_summary: { doc_count: 2, lowest_price: { value: 1.5 }, meta: { scope: "missing-summary" } },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: results,
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, results);
});

test("round-trips children builders and their single-bucket results", () => {
  const aggregations = {
    answers: {
      children: { type: "answer" },
      meta: { relation: "answer" },
      aggs: { total_score: { sum: { field: "score" } } },
    },
  };
  const builderPayload = encodeSearchAggregationBuilders(aggregations, transportVersion);
  const builderDecoded = decodeSearchAggregationBuilders(builderPayload, 0, transportVersion);
  assert.equal(builderDecoded.bytesRead, builderPayload.length);
  assert.deepEqual(builderDecoded.definitions, aggregations);

  const results = {
    answers: { doc_count: 3, total_score: { value: 27 }, meta: { relation: "answer" } },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: results,
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, results);
});

test("round-trips numeric histogram buckets and empty-bucket child state over the 9.6 Search response", () => {
  const aggregations = {
    by_level: {
      histogram: {
        field: "level",
        interval: 2,
        offset: 0.5,
        keyed: true,
        min_doc_count: 0,
        format: "0.00",
        extended_bounds: { min: -1.5, max: 2.5 },
      },
      meta: { dimension: "level" },
      aggs: {
        total: { sum: { field: "amount" } },
        by_category: { terms: { field: "category", size: 4 } },
        nested_comments: {
          nested: { path: "comments" },
          meta: { scope: "comments" },
          aggs: { author_count: { value_count: { field: "comments.author" } } },
        },
      },
    },
  };
  const results = {
    by_level: {
      buckets: {
        "-1.50": {
          key: -1.5,
          key_as_string: "-1.50",
          doc_count: 2,
          total: { value: 10 },
          by_category: {
            doc_count_error_upper_bound: 0,
            sum_other_doc_count: 0,
            buckets: [{ key: "blue", doc_count: 2 }],
          },
          nested_comments: { doc_count: 2, meta: { scope: "comments" }, author_count: { value: 2 } },
        },
        "0.50": {
          key: 0.5,
          key_as_string: "0.50",
          doc_count: 0,
          total: { value: 0 },
          by_category: { doc_count_error_upper_bound: 0, sum_other_doc_count: 0, buckets: [] },
          nested_comments: { doc_count: 0, meta: { scope: "comments" }, author_count: { value: 0 } },
        },
        "2.50": {
          key: 2.5,
          key_as_string: "2.50",
          doc_count: 1,
          total: { value: 3 },
          by_category: {
            doc_count_error_upper_bound: 0,
            sum_other_doc_count: 0,
            buckets: [{ key: "red", doc_count: 1 }],
          },
          nested_comments: { doc_count: 1, meta: { scope: "comments" }, author_count: { value: 1 } },
        },
      },
      meta: { dimension: "level" },
    },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: results,
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    by_level: {
      buckets: {
        "-1.50": {
          key_as_string: "-1.50",
          key: -1.5,
          doc_count: 2,
          total: { value: 10 },
          by_category: {
            doc_count_error_upper_bound: 0,
            sum_other_doc_count: 0,
            buckets: [{ key: "blue", doc_count: 2 }],
          },
          nested_comments: { doc_count: 2, meta: { scope: "comments" }, author_count: { value: 2 } },
        },
        "0.50": {
          key_as_string: "0.50",
          key: 0.5,
          doc_count: 0,
          total: { value: 0 },
          by_category: { doc_count_error_upper_bound: 0, sum_other_doc_count: 0, buckets: [] },
          nested_comments: { doc_count: 0, meta: { scope: "comments" }, author_count: { value: 0 } },
        },
        "2.50": {
          key_as_string: "2.50",
          key: 2.5,
          doc_count: 1,
          total: { value: 3 },
          by_category: {
            doc_count_error_upper_bound: 0,
            sum_other_doc_count: 0,
            buckets: [{ key: "red", doc_count: 1 }],
          },
          nested_comments: { doc_count: 1, meta: { scope: "comments" }, author_count: { value: 1 } },
        },
      },
      meta: { dimension: "level" },
    },
  });
});

test("round-trips range and date_range bucket results with nested metrics over the 9.6 Search response", () => {
  const aggregations = {
    price_bands: {
      range: {
        field: "price",
        format: "0.00",
        keyed: true,
        ranges: [{ key: "under-5", to: 5 }, { from: 5, to: 10 }],
      },
      meta: { dimension: "price" },
      aggs: { revenue: { sum: { field: "amount" } } },
    },
    by_period: {
      date_range: {
        field: "occurred_at",
        format: "yyyy-MM-dd",
        time_zone: "Europe/Berlin",
        ranges: [{ key: "early", to: "2025-01-03" }, { from: "2025-01-03", to: "2025-01-05" }],
      },
      aggs: { count: { value_count: { field: "occurred_at" } } },
    },
  };
  const results = {
    price_bands: {
      buckets: {
        "*-5.00": { from: -Infinity, to: 5, doc_count: 2, revenue: { value: 8 } },
        "5.00-10.00": { from: 5, to: 10, doc_count: 1, revenue: { value: 6 } },
      },
      meta: { dimension: "price" },
    },
    by_period: {
      buckets: [
        { key: "early", to: Date.parse("2025-01-03T00:00:00Z"), doc_count: 2, count: { value: 2 } },
        { from: Date.parse("2025-01-03T00:00:00Z"), to: Date.parse("2025-01-05T00:00:00Z"), doc_count: 1, count: { value: 1 } },
      ],
    },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: results,
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    price_bands: {
      buckets: {
        "*-5.00": { to: 5, to_as_string: "5.00", doc_count: 2, revenue: { value: 8 } },
        "5.00-10.00": { from: 5, to: 10, from_as_string: "5.00", to_as_string: "10.00", doc_count: 1, revenue: { value: 6 } },
      },
      meta: { dimension: "price" },
    },
    by_period: {
      buckets: [
        {
          key: "early",
          to: Date.parse("2025-01-03T00:00:00Z"),
          to_as_string: "2025-01-03",
          doc_count: 2,
          count: { value: 2 },
        },
        {
          key: "2025-01-03-2025-01-05",
          from: Date.parse("2025-01-03T00:00:00Z"),
          from_as_string: "2025-01-03",
          to: Date.parse("2025-01-05T00:00:00Z"),
          to_as_string: "2025-01-05",
          doc_count: 1,
          count: { value: 1 },
        },
      ],
    },
  });
});

test("encodes date histogram builders with the Elasticsearch 9.6 wire layout", () => {
  const payload = encodeSearchAggregationBuilders({
    by_day: { date_histogram: { field: "occurred_at", calendar_interval: "day" } },
  });

  assert.equal(payload.toString("hex"), "01010e646174655f686973746f6772616d0662795f6461790000ff010b6f636375727265645f6174000000ff000400000103646179020000000000000000000000");
});

test("round-trips date histogram buckets and empty-bucket state over the 9.6 Search response", () => {
  const aggregations = {
    by_day: {
      date_histogram: {
        field: "timestamp",
        calendar_interval: "day",
        time_zone: "Europe/Berlin",
        format: "yyyy-MM-dd",
        keyed: true,
        min_doc_count: 0,
        extended_bounds: { min: "2025-03-29", max: "2025-03-31" },
      },
      meta: { dimension: "time" },
      aggs: {
        revenue: { sum: { field: "amount" } },
        average: { avg: { field: "amount" } },
        statistics: { stats: { field: "amount" } },
      },
    },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: {
      by_day: {
        buckets: [
          {
            key: Date.parse("2025-03-28T23:00:00Z"),
            key_as_string: "2025-03-29",
            doc_count: 0,
            revenue: { value: 0 },
            average: { value: null, __internal_shard_aggregation_state: { sum: 0, count: 0 } },
            statistics: { count: 0, min: null, max: null, avg: null, sum: 0 },
          },
          {
            key: Date.parse("2025-03-29T23:00:00Z"),
            key_as_string: "2025-03-30",
            doc_count: 2,
            revenue: { value: 30 },
            average: { value: 15, __internal_shard_aggregation_state: { sum: 30, count: 2 } },
            statistics: { count: 2, min: 10, max: 20, avg: 15, sum: 30 },
          },
        ],
        meta: { dimension: "time" },
      },
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    by_day: {
      buckets: {
        "2025-03-29": { key: Date.parse("2025-03-28T23:00:00Z"), key_as_string: "2025-03-29", doc_count: 0, revenue: { value: 0 }, average: { value: null }, statistics: { count: 0, min: null, max: null, avg: null, sum: 0 } },
        "2025-03-30": { key: Date.parse("2025-03-29T23:00:00Z"), key_as_string: "2025-03-30", doc_count: 2, revenue: { value: 30 }, average: { value: 15 }, statistics: { count: 2, min: 10, max: 20, avg: 15, sum: 30 } },
      },
      meta: { dimension: "time" },
    },
  });
});

test("round-trips nested bucket results and recursive empty-bucket state", () => {
  const aggregations = {
    by_day: {
      date_histogram: {
        field: "timestamp",
        calendar_interval: "day",
        keyed: false,
        min_doc_count: 0,
      },
      aggs: {
        by_category: {
          terms: { field: "category", size: 5 },
          aggs: {
            nested_day: {
              date_histogram: {
                field: "timestamp",
                calendar_interval: "day",
                keyed: true,
                min_doc_count: 0,
              },
              aggs: { revenue: { sum: { field: "price" } } },
            },
          },
        },
      },
    },
  };
  const day = Date.parse("2025-03-29T00:00:00Z");
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: {
      by_day: {
        buckets: [
          {
            key: day,
            doc_count: 2,
            by_category: {
              doc_count_error_upper_bound: 0,
              sum_other_doc_count: 0,
              buckets: [{
                key: "alpha",
                doc_count: 2,
                nested_day: {
                  buckets: {
                    "2025-03-29T00:00:00.000Z": {
                      key: day,
                      key_as_string: "2025-03-29T00:00:00.000Z",
                      doc_count: 2,
                      revenue: { value: 12 },
                    },
                  },
                },
              }],
            },
          },
          {
            key: day + 86_400_000,
            doc_count: 0,
            by_category: { doc_count_error_upper_bound: null, sum_other_doc_count: 0, buckets: [] },
          },
        ],
      },
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations.by_day.buckets, [
    {
      key: day,
      key_as_string: "2025-03-29T00:00:00.000Z",
      doc_count: 2,
      by_category: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [{
          key: "alpha",
          doc_count: 2,
          nested_day: {
            buckets: {
              "2025-03-29T00:00:00.000Z": {
                key: day,
                key_as_string: "2025-03-29T00:00:00.000Z",
                doc_count: 2,
                revenue: { value: 12 },
              },
            },
          },
        }],
      },
    },
    {
      key: day + 86_400_000,
      key_as_string: "2025-03-30T00:00:00.000Z",
      doc_count: 0,
      by_category: { doc_count_error_upper_bound: null, sum_other_doc_count: 0, buckets: [] },
    },
  ]);
});

test("preserves mapped terms result types in empty date histogram buckets", () => {
  const definitions = {
    by_day: {
      date_histogram: {
        field: "timestamp",
        calendar_interval: "day",
        min_doc_count: 0,
        extended_bounds: { min: "2025-03-28", max: "2025-03-30" },
      },
      aggs: { by_price: { terms: { field: "price" } } },
    },
  };
  const documents = [
    { id: "1", source: { timestamp: "2025-03-29T12:00:00Z", price: 10 }, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" },
    { id: "2", source: { timestamp: "2025-03-30T12:00:00Z", price: 20 }, version: 1, seqNo: 1, primaryTerm: 1, indexedAt: "" },
  ];
  const mappings = { properties: { timestamp: { type: "date" }, price: { type: "long" } } };
  const aggregationContext = {
    mappingsByDocument: new WeakMap(),
    mappingsByIndex: new Map([["sales", mappings]]),
    indexByDocument: new WeakMap(),
  };
  for (const document of documents) {
    aggregationContext.mappingsByDocument.set(document, mappings);
    aggregationContext.indexByDocument.set(document, "sales");
  }

  const results = aggregateDocuments(definitions, documents, aggregationContext);
  const payload = encodeSearchAggregationResults(results, definitions);

  assert.ok(payload.includes(Buffer.from("lterms")), "mapped numeric buckets use the long terms wire type");
  assert.equal(payload.includes(Buffer.from("sterms")), false, "empty buckets retain the mapped numeric terms wire type");
});

test("round-trips metric aggregation results and empty min and max values", () => {
  const aggregations = {
    revenue: { sum: { field: "price" }, meta: { unit: "EUR" } },
    average_price: { avg: { field: "price" } },
    empty_average: { avg: { field: "absent" } },
    price_stats: { stats: { field: "price" }, meta: { unit: "EUR" } },
    empty_stats: { stats: { field: "absent" } },
    first_price: { min: { field: "price" } },
    last_price: { max: { field: "price" } },
    documents: { value_count: { field: "price" } },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: {
      revenue: { value: 12.5 },
      average_price: { value: 6.25, __internal_shard_aggregation_state: { sum: 12.5, count: 2 } },
      empty_average: { value: null, __internal_shard_aggregation_state: { sum: 0, count: 0 } },
      price_stats: { count: 2, min: 1.5, max: 11, avg: 6.25, sum: 12.5 },
      empty_stats: { count: 0, min: null, max: null, avg: null, sum: 0 },
      first_price: { value: null },
      last_price: { value: null },
      documents: { value: 0 },
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    revenue: { value: 12.5, meta: { unit: "EUR" } },
    average_price: { value: 6.25 },
    empty_average: { value: null },
    price_stats: { count: 2, min: 1.5, max: 11, avg: 6.25, sum: 12.5, meta: { unit: "EUR" } },
    empty_stats: { count: 0, min: null, max: null, avg: null, sum: 0 },
    first_price: { value: null },
    last_price: { value: null },
    documents: { value: 0 },
  });
});

test("round-trips string and numeric terms buckets with metric children", () => {
  const aggregations = {
    by_category: {
      terms: { field: "category", size: 10, show_term_doc_count_error: true },
      meta: { unit: "items" },
      aggs: {
        revenue: { sum: { field: "price" } },
        average_price: { avg: { field: "price" } },
        price_stats: { stats: { field: "price" } },
        documents: { value_count: { field: "price" } },
      },
    },
    by_price: { terms: { field: "price", size: 5 } },
    by_year: { terms: { field: "year", size: 5 } },
    no_categories: { terms: { field: "unmapped_category" } },
  };
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
    aggregations: {
      by_category: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [{
          key: "books",
          doc_count: 2,
          doc_count_error_upper_bound: 0,
          revenue: { value: 24.5 },
          average_price: { value: 12.25, __internal_shard_aggregation_state: { sum: 24.5, count: 2 } },
          price_stats: { count: 2, min: 7.5, max: 17, avg: 12.25, sum: 24.5 },
          documents: { value: 2 },
        }],
      },
      by_price: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [{ key: 12.5, doc_count: 1 }],
      },
      by_year: {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: 0,
        buckets: [{ key: 2026, doc_count: 2 }],
      },
      no_categories: { doc_count_error_upper_bound: null, sum_other_doc_count: 0, buckets: [] },
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }), aggregations);
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.deepEqual(response.aggregations, {
    by_category: {
      doc_count_error_upper_bound: 0,
      sum_other_doc_count: 0,
      buckets: [{
        key: "books",
        doc_count: 2,
        doc_count_error_upper_bound: 0,
        revenue: { value: 24.5 },
        average_price: { value: 12.25 },
        price_stats: { count: 2, min: 7.5, max: 17, avg: 12.25, sum: 24.5 },
        documents: { value: 2 },
      }],
      meta: { unit: "items" },
    },
    by_price: {
      doc_count_error_upper_bound: 0,
      sum_other_doc_count: 0,
      buckets: [{ key: 12.5, doc_count: 1 }],
    },
    by_year: {
      doc_count_error_upper_bound: 0,
      sum_other_doc_count: 0,
      buckets: [{ key: 2026, doc_count: 2 }],
    },
    no_categories: { doc_count_error_upper_bound: null, sum_other_doc_count: 0, buckets: [] },
  });
});

test("round-trips composite buckets, explicit date formats, metadata, and child metrics", () => {
  const aggregations = {
    page: {
      composite: {
        size: 2,
        sources: [
          { category: { terms: { field: "category", missing_bucket: true } } },
          { day: { date_histogram: { field: "timestamp", calendar_interval: "day", format: "yyyy-MM-dd" } } },
        ],
      },
      meta: { dimension: "daily revenue" },
      aggs: { revenue: { sum: { field: "price" } } },
    },
  };
  const results = {
    page: {
      buckets: [
        { key: { category: "books", day: "2025-01-02" }, doc_count: 2, revenue: { value: 24.5 } },
        { key: { category: null, day: "2025-01-03" }, doc_count: 1, revenue: { value: 5 } },
      ],
      meta: { ignored_remote_metadata: true },
    },
  };
  const payload = encodeSearchAggregationResults(results, aggregations);
  const decoded = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), encodeRemoteSearchResponsePayload({
      took: 1,
      timed_out: false,
      _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
      hits: { total: { value: 0, relation: "eq" }, max_score: null, hits: [] },
      aggregations: results,
    }, transportVersion, () => ({
      nodeId: "remote-node",
      indexUuid: "remote-index-uuid",
      shard: 0,
      version: 1,
      sequenceNumber: 0,
      primaryTerm: 1,
    }), aggregations)]),
  });

  assert.equal(payload[0], 1);
  assert.deepEqual(decoded.aggregations, {
    page: {
      buckets: [
        { key: { category: "books", day: "2025-01-02" }, doc_count: 2, revenue: { value: 24.5 } },
        { key: { category: null, day: "2025-01-03" }, doc_count: 1, revenue: { value: 5 } },
      ],
      after_key: { category: null, day: "2025-01-03" },
      meta: { dimension: "daily revenue" },
    },
  });
});

test("rejects aggregation forms outside the supported transport slice", () => {
  assert.throws(() => encodeRemoteSearchQueryRequestPayload(["remote-sales"], {
    aggs: { by_category: { terms: { field: "category", min_doc_count: 0 } } },
  }, transportVersion), /min_doc_count.*positive integer/);
  assert.throws(() => encodeRemoteSearchQueryRequestPayload(["remote-sales"], {
    aggs: { by_category: { terms: { field: "category", shard_size: 20 } } },
  }, transportVersion), /does not support explicit \[shard_size\]/);
  assert.throws(() => encodeRemoteSearchQueryRequestPayload(["remote-sales"], {
    aggs: { revenue: { sum: { field: "price" }, aggs: { by_month: { terms: { field: "month" } } } } },
  }, transportVersion), /does not yet support metric sub-aggregations/);
});

test("defaults _score sorting to descending order", () => {
  for (const sort of ["_score", { _score: {} }]) {
    const payload = encodeRemoteSearchQueryRequestPayload(["remote-docs"], { sort }, transportVersion);
    const decoded = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);
    assert.deepEqual(decoded.request.sort, [{ _score: "desc" }]);
  }
});

test("decodes Lucene sort-field metadata in a 9.6 Search response", () => {
  const field = Buffer.from("rank");
  const metadata = Buffer.concat([
    Buffer.from([1, 1, 1, field.length]),
    field,
    Buffer.from([2, 0, 0xff, 1]),
  ]);
  assert.deepEqual(decodeSearchSortFieldMetadata(metadata, 0), { bytesRead: metadata.length });
});

test("decodes stock defaults for unset from and size values", () => {
  const encoded = encodeRemoteSearchQueryRequestPayload(["remote-*"], {}, transportVersion);
  const fromOffset = 20;
  const withoutFrom = Buffer.concat([
    encoded.subarray(0, fromOffset),
    Buffer.from([0xff, 0xff, 0xff, 0xff, 0x0f]),
    encoded.subarray(fromOffset + 1),
  ]);
  const sizeOffset = fromOffset + 5 + 7;
  const stockDefaults = Buffer.concat([
    withoutFrom.subarray(0, sizeOffset),
    Buffer.from([0xff, 0xff, 0xff, 0xff, 0x0f]),
    withoutFrom.subarray(sizeOffset + 1),
  ]);

  const decoded = decodeRemoteSearchQueryRequestPayload(stockDefaults, transportVersion);
  assert.deepEqual(decoded.indices, ["remote-*"]);
  assert.equal(decoded.request.from, undefined);
  assert.equal(decoded.request.size, undefined);
});

test("decodes stock cross-cluster Search coordination fields", () => {
  const encoded = encodeRemoteSearchQueryRequestPayload(["remote-*"], {}, transportVersion);
  const localAliasOffset = encoded.length - 14 + 6;
  assert.equal(encoded[localAliasOffset], 0);
  const alias = Buffer.from("warehouse");
  const stockSubSearch = Buffer.concat([
    encoded.subarray(0, localAliasOffset),
    Buffer.from([1, alias.length]),
    alias,
    Buffer.from([123, 1]),
    encoded.subarray(localAliasOffset + 1),
  ]);

  const decoded = decodeRemoteSearchQueryRequestPayload(stockSubSearch, transportVersion);
  assert.equal(decoded.localClusterAlias, "warehouse");
});

test("encodes the remote cluster alias on stock Search hits", () => {
  const payload = encodeRemoteSearchResponsePayload({
    took: 1,
    timed_out: false,
    _shards: { total: 1, successful: 1, skipped: 0, failed: 0 },
    hits: {
      total: { value: 1, relation: "eq" },
      max_score: 1,
      hits: [{ _index: "warehouse:remote-docs", _id: "1", _score: 1, _source: { name: "alpha" }, sort: [7, "alpha"] }],
    },
  }, transportVersion, () => ({
    nodeId: "remote-node",
    indexUuid: "remote-index-uuid",
    shard: 0,
    version: 1,
    sequenceNumber: 0,
    primaryTerm: 1,
  }));
  const response = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  });

  assert.equal(response.hits[0].index, "warehouse:remote-docs");
  assert.deepEqual(response.hits[0].sort, [7, "alpha"]);
});

test("decodes stock 9.6 Search hits, metadata, and scroll state", () => {
  const result = decodeRemoteSearchResponse({
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: stockSearchResponse,
  });

  assert.equal(result.totalHits, 2);
  assert.equal(result.totalHitsRelation, "eq");
  assert.equal(result.maxScore, 1);
  assert.equal(result.timedOut, false);
  assert.ok(result.took >= 0);
  assert.equal(result.totalShards, 1);
  assert.equal(result.successfulShards, 1);
  assert.ok(result.scrollId);
  assert.deepEqual(result.hits, [
    { id: "1", index: "remote-docs", score: 1, version: 1, source: { name: "alpha", value: 1 } },
    { id: "2", index: "remote-docs", score: 1, version: 1, source: { name: "beta", value: 2 } },
  ]);
});
