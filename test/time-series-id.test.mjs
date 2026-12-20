import assert from "node:assert/strict";
import test from "node:test";

import { encodeTimeSeriesId, timeSeriesIdForDocument } from "../dist/core/time-series-id.js";

const expectedTsid = "v9IVHniJ5Ct6KV0GVhPe1A";

test("time-series IDs match Elasticsearch 9.6's single-prefix-byte hash", () => {
  const actual = encodeTimeSeriesId([
    { path: "test_string", value: "hello" },
    { path: "test_bool", value: true },
    { path: "test_int", value: 42 },
    { path: "test_long", value: 123456789 },
    { path: "test_double", value: 3.14159 },
    { path: "test_array", value: "value1" },
    { path: "test_array", value: "value2" },
  ]);

  assert.equal(actual, expectedTsid);
});

test("time-series IDs use the 9.6 metric-name prefix for OTEL and Prometheus dimensions", () => {
  const dimensions = [
    { path: "test_bool", value: true },
    { path: "test_int", value: 42 },
    { path: "test_long", value: 123456789 },
    { path: "test_double", value: 3.14159 },
    { path: "test_array", value: "value1" },
    { path: "test_array", value: "value2" },
  ];
  const otel = encodeTimeSeriesId([{ path: "_metric_names_hash", value: "random1" }, ...dimensions]);
  const prometheus = encodeTimeSeriesId([{ path: "labels.__name__", value: "random1" }, ...dimensions]);

  assert.equal(Buffer.from(otel, "base64url").toString("hex"), "e3dbccd8eed09bb80b82b55d9756c7a6");
  assert.equal(Buffer.from(prometheus, "base64url").toString("hex"), "e321311bea0fc3c9cbd40c8047c484aa");
});

test("time-series IDs are derived from nested and multi-valued mapped dimensions", () => {
  const settings = { "index.mode": "time_series" };
  const mappings = { properties: {
    labels: { properties: {
      instance: { type: "keyword", time_series_dimension: true },
    } },
    region: { type: "keyword", time_series_dimension: true },
  } };

  const first = timeSeriesIdForDocument({ labels: { instance: ["node-a", "node-b"] }, region: "west" }, mappings, settings);
  const reordered = timeSeriesIdForDocument({ region: "west", labels: { instance: ["node-a", "node-b"] } }, mappings, settings);
  const reversedValues = timeSeriesIdForDocument({ labels: { instance: ["node-b", "node-a"] }, region: "west" }, mappings, settings);

  assert.ok(first);
  assert.equal(reordered, first);
  assert.notEqual(reversedValues, first);
});

test("time-series ID derivation returns no value when mapped dimensions are absent", () => {
  assert.equal(timeSeriesIdForDocument({}, { properties: {
    host: { type: "keyword", time_series_dimension: true },
  } }, { "index.mode": "time_series" }), undefined);
  assert.equal(encodeTimeSeriesId([]), undefined);
  assert.equal(timeSeriesIdForDocument({ host: "node-a" }, { properties: {
    host: { type: "keyword", time_series_dimension: true },
  } }, { "index.mode": "standard" }), undefined);
  assert.equal(timeSeriesIdForDocument({ fallback: "node-a" }, { properties: {
    host: { type: "keyword", time_series_dimension: true },
    fallback: { type: "keyword" },
  } }, { "index.mode": "time_series", "index.routing_path": ["fallback"] }), undefined);
});

test("routing-path-only time-series indices use the 9.6 routing field hash", () => {
  const id = timeSeriesIdForDocument(
    { host: "node-a", rack: 12 },
    { properties: {
      host: { type: "keyword" },
      rack: { type: "long" },
    } },
    { "index.mode": "time_series", "index.routing_path": ["host", "rack"] },
  );

  assert.equal(id, "KJGs0uhx31iiBgfKuDxBMwBi-sRfuSvbzyb1LFmDwJi5Qxs9YXOkY-U");
  assert.equal(timeSeriesIdForDocument(
    { rack: 12, host: "node-a" },
    { properties: {
      rack: { type: "long" },
      host: { type: "keyword" },
    } },
    { "index.mode": "time_series", "index.routing_path": ["rack", "host"] },
  ), id);
});
