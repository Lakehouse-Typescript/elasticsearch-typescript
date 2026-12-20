import assert from "node:assert/strict";
import test from "node:test";

import {
  decodeEqlSearchRequestPayload,
  decodeEqlSearchResponse,
  encodeEqlSearchRequestPayload,
  encodeEqlSearchResponsePayload,
} from "../dist/core/eql-transport.js";

const TRANSPORT_VERSION_9_6_0 = 9_610_006;

test("EQL request payload matches the Elasticsearch 9.6 wire layout", () => {
  const payload = encodeEqlSearchRequestPayload(["i"], { query: "any where true" }, TRANSPORT_VERSION_9_6_0);
  assert.equal(payload.toString("hex"),
    "01016903000207010000000a4074696d657374616d70000e6576656e742e63617465676f72790ae8070e616e79207768657265207472756501000000047461696c000a00000000010202");
});

test("EQL term filters match the Elasticsearch 9.6 query-builder wire layout", () => {
  const payload = encodeEqlSearchRequestPayload(["i"], {
    query: "any where true",
    filter: { term: { status: "finish" } },
  }, TRANSPORT_VERSION_9_6_0);
  assert.equal(payload.toString("hex"),
    "0101690300020701000001047465726d3f8000000006737461747573150666696e697368000a4074696d657374616d70000e6576656e742e63617465676f72790ae8070e616e79207768657265207472756501000000047461696c000a00000000010202");
  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, {
    term: { status: { value: "finish" } },
  });
});

test("EQL filter query builders round-trip through native transport", () => {
  const filter = { bool: {
    filter: [
      { term: { status: { value: "finish", boost: 2, _name: "selected" } } },
      { terms: { priority: [1, 2], boost: 1.5 } },
      { range: { "@timestamp": {
        gte: "2026-01-01T00:00:00Z",
        lt: "2027-01-01T00:00:00Z",
        time_zone: "UTC",
        format: "strict_date_optional_time",
        relation: "INTERSECTS",
        boost: 1.25,
        _name: "time-window",
      } } },
    ],
    should: [{ exists: { field: "host" } }],
    minimum_should_match: "1",
    _name: "selected-events",
  } };
  const payload = encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter,
  }, TRANSPORT_VERSION_9_6_0);
  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, filter);
});

test("EQL term-pattern and ids filters round-trip through native transport", () => {
  const filter = { bool: { filter: [
    { prefix: { host: "web" } },
    { wildcard: { process: { value: "node*", case_insensitive: true, rewrite: "constant_score", boost: 2, _name: "runtime" } } },
    { regexp: { user: { value: "al.*", flags: "INTERSECTION|COMPLEMENT", max_determinized_states: 2_000, case_insensitive: true } } },
    { fuzzy: { message: {
      value: "elasticsearch",
      fuzziness: "AUTO:2,8",
      prefix_length: 2,
      max_expansions: 20,
      transpositions: false,
      rewrite: "constant_score",
      _name: "similar-message",
    } } },
    { ids: { values: ["event-1", "event-2"], boost: 1.5 } },
  ] } };
  const payload = encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter,
  }, TRANSPORT_VERSION_9_6_0);

  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, {
    bool: { filter: [
      { prefix: { host: { value: "web" } } },
      { wildcard: { process: { value: "node*", rewrite: "constant_score", case_insensitive: true, boost: 2, _name: "runtime" } } },
      { regexp: { user: { value: "al.*", flags: "INTERSECTION|COMPLEMENT", max_determinized_states: 2_000, case_insensitive: true } } },
      { fuzzy: { message: {
        value: "elasticsearch",
        fuzziness: "AUTO:2,8",
        prefix_length: 2,
        max_expansions: 20,
        transpositions: false,
        rewrite: "constant_score",
        _name: "similar-message",
      } } },
      { ids: { values: ["event-1", "event-2"], boost: 1.5 } },
    ] } },
  );
});

test("EQL match-family filters round-trip through native transport", () => {
  const filter = { bool: { filter: [
    { match: { message: {
      query: "node booted",
      operator: "and",
      analyzer: "standard",
      minimum_should_match: "2",
      fuzziness: "AUTO:2,8",
      prefix_length: 1,
      max_expansions: 25,
      fuzzy_transpositions: false,
      lenient: true,
      zero_terms_query: "all",
      fuzzy_rewrite: "constant_score",
      auto_generate_synonyms_phrase_query: false,
      boost: 2,
      _name: "match-filter",
    } } },
    { match_phrase: { message: { query: "node booted", slop: 2, analyzer: "standard", zero_terms_query: "all" } } },
    { match_bool_prefix: { message: {
      query: "node boot",
      analyzer: "standard",
      operator: "and",
      minimum_should_match: "2",
      fuzziness: "2",
      prefix_length: 1,
      max_expansions: 25,
      fuzzy_transpositions: false,
      fuzzy_rewrite: "constant_score",
    } } },
    { match_phrase_prefix: { message: {
      query: "node boot",
      slop: 1,
      max_expansions: 30,
      analyzer: "standard",
      zero_terms_query: "all",
    } } },
  ] } };
  const payload = encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter,
  }, TRANSPORT_VERSION_9_6_0);

  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, filter);
});

test("EQL match-family filters reject invalid query options", () => {
  for (const filter of [
    { match: { message: { query: "hello", operator: "xor" } } },
    { match: { message: { query: "hello", max_expansions: 0 } } },
    { match_phrase: { message: { query: "hello", slop: -1 } } },
    { match_bool_prefix: { message: { query: "hello", fuzziness: 3 } } },
    { match_phrase_prefix: { message: { query: "hello", max_expansions: -1 } } },
  ]) {
    assert.throws(() => encodeEqlSearchRequestPayload(["events"], {
      query: "any where true",
      filter,
    }, TRANSPORT_VERSION_9_6_0));
  }
});

test("EQL multi-field full-text filters round-trip through native transport", () => {
  const filter = { bool: { filter: [
    { multi_match: {
      query: "node booted",
      fields: ["details", "message^2"],
      type: "most_fields",
      operator: "and",
      analyzer: "standard",
      slop: 2,
      fuzziness: "AUTO:2,8",
      prefix_length: 1,
      max_expansions: 25,
      minimum_should_match: "2",
      fuzzy_rewrite: "constant_score",
      tie_breaker: 0.25,
      lenient: false,
      zero_terms_query: "all",
      auto_generate_synonyms_phrase_query: false,
      fuzzy_transpositions: false,
      boost: 2,
      _name: "multi-match-filter",
    } },
    { combined_fields: {
      query: "node booted",
      fields: ["details", "message^1.5"],
      operator: "and",
      minimum_should_match: "2",
      zero_terms_query: "all",
      auto_generate_synonyms_phrase_query: false,
      boost: 1.5,
      _name: "combined-fields-filter",
    } },
  ] } };
  const payload = encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter,
  }, TRANSPORT_VERSION_9_6_0);

  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, filter);
});

test("EQL multi-field full-text query builders match Elasticsearch 9.6 wire order", () => {
  const cases = [
    ["multi_match", { multi_match: { query: "hello", fields: ["body", "title^2"] } }, "0b6d756c74695f6d617463683f80000000000568656c6c6f0204626f64793f800000057469746c65400000000000000000003200000002000101"],
    ["combined_fields", { combined_fields: { query: "hello", fields: ["body", "title"] } }, "0f636f6d62696e65645f6669656c64733f80000000000568656c6c6f0204626f64793f800000057469746c653f80000000000001"],
  ];
  for (const [type, filter, expectedHex] of cases) {
    const payload = encodeEqlSearchRequestPayload(["i"], {
      query: "x",
      filter,
    }, TRANSPORT_VERSION_9_6_0);
    const expected = Buffer.from(expectedHex, "hex");
    assert.deepEqual(payload.subarray(11, 11 + expected.length), expected, type);
  }
});

test("EQL multi-field full-text filters reject invalid options", () => {
  for (const filter of [
    { multi_match: { query: "hello", fields: ["body"], type: "unknown" } },
    { multi_match: { query: "hello", fields: ["body"], type: "cross_fields", fuzziness: 1 } },
    { multi_match: { query: "hello", fields: ["body"], type: "bool_prefix", slop: 1 } },
    { combined_fields: { query: "hello", fields: ["body^0.5"] } },
    { combined_fields: { query: "hello", fields: [] } },
  ]) {
    assert.throws(() => encodeEqlSearchRequestPayload(["events"], {
      query: "any where true",
      filter,
    }, TRANSPORT_VERSION_9_6_0));
  }
});

test("EQL query-string filters round-trip through native transport", () => {
  const filter = { bool: { filter: [
    { query_string: {
      query: "status:start",
      fields: ["details", "message^2"],
      default_field: "message",
      default_operator: "and",
      analyzer: "standard",
      quote_analyzer: "standard",
      quote_field_suffix: ".exact",
      allow_leading_wildcard: false,
      analyze_wildcard: true,
      enable_position_increments: false,
      fuzziness: "AUTO:2,8",
      fuzzy_prefix_length: 1,
      fuzzy_max_expansions: 25,
      fuzzy_rewrite: "constant_score",
      phrase_slop: 2,
      type: "most_fields",
      tie_breaker: 0.25,
      rewrite: "constant_score",
      minimum_should_match: "2",
      lenient: false,
      time_zone: "Europe/Berlin",
      escape: true,
      max_determinized_states: 5_000,
      auto_generate_synonyms_phrase_query: false,
      fuzzy_transpositions: false,
      boost: 2,
      _name: "query-string-filter",
    } },
    { simple_query_string: {
      query: "status:start",
      fields: ["status"],
      flags: "AND|FUZZY|NEAR",
      analyzer: "standard",
      default_operator: "and",
      lenient: false,
      analyze_wildcard: true,
      minimum_should_match: "1",
      quote_field_suffix: ".exact",
      auto_generate_synonyms_phrase_query: false,
      fuzzy_prefix_length: 1,
      fuzzy_max_expansions: 25,
      fuzzy_transpositions: false,
      type: "bool_prefix",
      boost: 1.5,
      _name: "simple-query-string-filter",
    } },
  ] } };
  const payload = encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter,
  }, TRANSPORT_VERSION_9_6_0);

  assert.deepEqual(decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0).options.filter, filter);
});

test("EQL query-string builders match Elasticsearch 9.6 wire order", () => {
  const cases = [
    ["query_string", { query_string: { query: "hello" } }, "0c71756572795f737472696e673f800000000568656c6c6f000000000000020201044155544f000032000000000000020000904e0101"],
    ["simple_query_string", { simple_query_string: { query: "hello" } }, "1373696d706c655f71756572795f737472696e673f800000000568656c6c6f00000000ffffffff000000000000000100320101"],
  ];
  for (const [type, filter, expectedHex] of cases) {
    const payload = encodeEqlSearchRequestPayload(["i"], {
      query: "x",
      filter,
    }, TRANSPORT_VERSION_9_6_0);
    const expected = Buffer.from(expectedHex, "hex");
    assert.deepEqual(payload.subarray(11, 11 + expected.length), expected, type);
  }
});

test("EQL query-string filters reject invalid options", () => {
  for (const filter of [
    { query_string: { query: "hello", default_operator: "xor" } },
    { query_string: { query: "hello", fields: "title" } },
    { query_string: { query: "hello", max_determinized_states: 0 } },
    { simple_query_string: { query: "hello", flags: "UNKNOWN" } },
    { simple_query_string: { query: "hello", fields: ["title"], default_operator: "xor" } },
  ]) {
    assert.throws(() => encodeEqlSearchRequestPayload(["events"], {
      query: "any where true",
      filter,
    }, TRANSPORT_VERSION_9_6_0));
  }
});

test("EQL term-level query builders match Elasticsearch 9.6 field wire order", () => {
  const cases = [
    ["prefix", { prefix: { host: "web" } }, "067072656669783f8000000004686f7374037765620000"],
    ["wildcard", { wildcard: { host: "web" } }, "0877696c64636172643f8000000004686f737403776562000000"],
    ["regexp", { regexp: { host: "w.*" } }, "067265676578703f8000000004686f737403772e2aff8104904e0000"],
    ["fuzzy", { fuzzy: { host: "w" } }, "0566757a7a793f8000000004686f7374150177044155544f0000320100"],
    ["ids", { ids: { values: ["1", "2"] } }, "036964733f800000000201310132"],
    ["match", { match: { message: "hello" } }, "056d617463683f80000000076d657373616765000568656c6c6f0000320100000000000001"],
    ["match_phrase", { match_phrase: { message: "hello" } }, "0c6d617463685f7068726173653f80000000076d657373616765000568656c6c6f000000"],
    ["match_bool_prefix", { match_bool_prefix: { message: "hello" } }, "116d617463685f626f6f6c5f7072656669783f80000000076d657373616765000568656c6c6f0000000000320100"],
    ["match_phrase_prefix", { match_phrase_prefix: { message: "hello" } }, "136d617463685f7068726173655f7072656669783f80000000076d657373616765000568656c6c6f00320000"],
  ];
  for (const [type, filter, expectedHex] of cases) {
    const payload = encodeEqlSearchRequestPayload(["i"], {
      query: "x",
      filter,
    }, TRANSPORT_VERSION_9_6_0);
    const expected = Buffer.from(expectedHex, "hex");
    assert.deepEqual(payload.subarray(11, 11 + expected.length), expected, type);
  }
});

test("EQL wildcard filters include the Elasticsearch 9.6 transport field", () => {
  const payload = encodeEqlSearchRequestPayload(["i"], {
    query: "any where true",
    filter: { wildcard: { title: { value: "cat*", boost: 2, _name: "wildcard-filter" } } },
  }, TRANSPORT_VERSION_9_6_0);
  const expectedQueryBuilder = Buffer.from(
    "0877696c646361726440000000010f77696c64636172642d66696c746572057469746c65046361742a000000",
    "hex",
  );
  assert.deepEqual(payload.subarray(11, 11 + expectedQueryBuilder.length), expectedQueryBuilder);
});

test("EQL term-pattern filters reject invalid option values", () => {
  for (const filter of [
    { prefix: { host: { value: "web", case_insensitive: "yes" } } },
    { wildcard: { host: { value: "web*", case_insensitive: null } } },
    { prefix: { host: { value: "web", boost: null } } },
    { regexp: { host: { value: "web.*", flags: "UNSUPPORTED" } } },
    { regexp: { host: { value: "web.*", max_determinized_states: null } } },
    { fuzzy: { host: { value: "web", fuzziness: 3 } } },
    { fuzzy: { host: { value: "web", fuzziness: null } } },
    { ids: { values: ["valid", 1] } },
  ]) {
    assert.throws(() => encodeEqlSearchRequestPayload(["events"], {
      query: "any where true",
      filter,
    }, TRANSPORT_VERSION_9_6_0));
  }
});

test("EQL filter serialization rejects unsupported query builders", () => {
  assert.throws(() => encodeEqlSearchRequestPayload(["events"], {
    query: "any where true",
    filter: { knn: { field: "embedding", query_vector: [0, 1] } },
  }, TRANSPORT_VERSION_9_6_0), /filter query \[knn\] is not supported by native transport/);
});

test("EQL transport request fields round-trip with Elasticsearch 9.6 defaults", () => {
  const options = {
    query: 'any where status == "ready"',
    size: 20,
    fetch_size: 100,
    max_samples_per_key: 3,
    timestamp_field: "@timestamp",
    event_category_field: "event.category",
    tiebreaker_field: "event.id",
    result_position: "head",
    fields: ["host", { field: "@timestamp", format: "epoch_millis", include_unmapped: true }],
    runtime_mappings: { derived: { type: "keyword", script: "emit('ready')" } },
    index_options: {
      ignoreUnavailable: true,
      allowNoIndices: true,
      expandOpen: true,
      expandClosed: false,
      expandHidden: false,
    },
    allow_partial_search_results: true,
    allow_partial_sequence_results: false,
    ccs_minimize_roundtrips: true,
  };
  const payload = encodeEqlSearchRequestPayload(["remote-events"], options, TRANSPORT_VERSION_9_6_0);
  const decoded = decodeEqlSearchRequestPayload(payload, TRANSPORT_VERSION_9_6_0);
  assert.deepEqual(decoded.indices, ["remote-events"]);
  assert.deepEqual(decoded.options, {
    ...options,
    allow_no_indices: true,
    fields: [{ field: "host" }, { field: "@timestamp", format: "epoch_millis", include_unmapped: true }],
    ccs_minimize_roundtrips: true,
  });
  const nonMinimizedPayload = encodeEqlSearchRequestPayload(["remote-events"], {
    ...options,
    ccs_minimize_roundtrips: false,
  }, TRANSPORT_VERSION_9_6_0);
  assert.equal(decodeEqlSearchRequestPayload(nonMinimizedPayload, TRANSPORT_VERSION_9_6_0).options.ccs_minimize_roundtrips, false);
});

test("EQL response decoding matches the Elasticsearch 9.6 wire layout", () => {
  const responsePayload = Buffer.from(
    "05000101000101066576656e74730131127b22737461747573223a227265616479227d0000000000000000",
    "hex",
  );
  const decoded = decodeEqlSearchResponse({
    message: Buffer.concat([Buffer.from([0, 0]), responsePayload]),
    variableHeaderLength: 2,
    transportVersion: TRANSPORT_VERSION_9_6_0,
    status: 1,
  }, "warehouse");
  assert.deepEqual(decoded, {
    took: 5,
    is_partial: false,
    is_running: false,
    timed_out: false,
    hits: {
      total: { value: 1, relation: "eq" },
      events: [{ _index: "warehouse:events", _id: "1", _source: { status: "ready" } }],
    },
  });
});

test("EQL transport response round-trips fields and qualifies remote event indices", () => {
  const result = {
    took: 12,
    is_partial: false,
    is_running: false,
    timed_out: false,
    hits: {
      total: { value: 1, relation: "eq" },
      events: [{
        _index: "remote-events",
        _id: "42",
        _source: { status: "ready", host: "alpha" },
        fields: { host: ["alpha"] },
      }],
    },
  };
  const decoded = decodeEqlSearchResponse({
    message: encodeEqlSearchResponsePayload(result, TRANSPORT_VERSION_9_6_0),
    variableHeaderLength: 0,
    transportVersion: TRANSPORT_VERSION_9_6_0,
  }, "warehouse");
  assert.deepEqual(decoded, {
    ...result,
    hits: {
      ...result.hits,
      events: [{ ...result.hits.events[0], _index: "warehouse:remote-events" }],
    },
  });
});

test("EQL transport response preserves missing sequence events", () => {
  const result = {
    took: 4,
    is_partial: false,
    is_running: false,
    timed_out: false,
    hits: {
      total: { value: 1, relation: "eq" },
      sequences: [{
        join_keys: ["alpha"],
        events: [
          { _index: "remote-events", _id: "42", _source: { status: "ready" } },
          { missing: true },
        ],
      }],
    },
  };
  const decoded = decodeEqlSearchResponse({
    message: encodeEqlSearchResponsePayload(result, TRANSPORT_VERSION_9_6_0),
    variableHeaderLength: 0,
    transportVersion: TRANSPORT_VERSION_9_6_0,
  }, "warehouse");
  assert.deepEqual(decoded, {
    ...result,
    hits: {
      ...result.hits,
      sequences: [{
        join_keys: ["alpha"],
        events: [
          { ...result.hits.sequences[0].events[0], _index: "warehouse:remote-events" },
          { missing: true },
        ],
      }],
    },
  });
});
