import assert from "node:assert/strict";
import test from "node:test";

import { evaluatePromQL, parsePromQL } from "../dist/core/promql.js";

const timestamp = Date.UTC(2026, 11, 15);
const points = Array.from({ length: 100 }, (_, index) => ({
  labels: {
    __name__: "requests_total",
    instance: `node-${String(index).padStart(3, "0")}`,
    job: index % 2 === 0 ? "api" : "worker",
  },
  timestamp,
  value: index,
}));

function query(expression, input = points) {
  return evaluatePromQL(parsePromQL(expression), input, timestamp);
}

test("range extrema use the last timestamp when samples tie", () => {
  const series = [4, 1, 4, 1].map((value, i) => ({
    labels: { __name__: "queue_size" }, timestamp: timestamp - (3 - i) * 1000, value,
  }));
  for (const [fn, expected] of [
    ["min_over_time", 1], ["max_over_time", 4],
    ["ts_of_min_over_time", timestamp / 1000], ["ts_of_max_over_time", timestamp / 1000 - 1],
  ]) {
    assert.equal(query(`${fn}(queue_size[1m])`, series).samples[0].value, expected);
  }
});

test("PromQL limitk selects the first k series and supports by grouping", () => {
  const first = query("limitk(3, requests_total)");
  assert.equal(first.type, "vector");
  assert.deepEqual(first.samples.map((sample) => sample.labels.instance), ["node-000", "node-001", "node-002"]);
  assert.equal(query("limitk(500, requests_total)").samples.length, points.length);

  const grouped = query("limitk(2, requests_total) by (job)");
  assert.deepEqual(grouped.samples.map((sample) => sample.labels.instance), ["node-000", "node-001", "node-002", "node-003"]);
  assert.ok(grouped.samples.every((sample) => Object.hasOwn(sample.labels, "instance")));
});

test("PromQL limit_ratio keeps a deterministic share and inverts negative ratios", () => {
  const positive = query("limit_ratio(0.3, requests_total)");
  const repeated = query("limit_ratio(0.3, requests_total)");
  const negative = query("limit_ratio(-0.3, requests_total)");
  const selected = positive.samples.map((sample) => sample.labels.instance);
  const repeatedSelected = repeated.samples.map((sample) => sample.labels.instance);
  const inverted = new Set(negative.samples.map((sample) => sample.labels.instance));

  assert.deepEqual(repeatedSelected, selected);
  assert.ok(selected.length >= 15 && selected.length <= 45);
  assert.equal(selected.length + inverted.size, points.length);
  assert.ok(selected.every((instance) => !inverted.has(instance)));
  assert.equal(query("limit_ratio(1, requests_total)").samples.length, points.length);
  assert.equal(query("limit_ratio(0, requests_total)").samples.length, 0);

  const grouped = query("limit_ratio(0.3, requests_total) by (job)");
  assert.deepEqual(grouped.samples.map((sample) => sample.labels.instance), selected);
  assert.ok(grouped.samples.every((sample) => Object.hasOwn(sample.labels, "job")));
});

test("PromQL series selectors validate parameters and grouping", () => {
  assert.throws(() => query("limitk(-1, requests_total)"), /non-negative integer/);
  assert.throws(() => query("limitk(1.5, requests_total)"), /non-negative integer/);
  assert.throws(() => parsePromQL("topk(scalar(requests_total), requests_total)"), /requires a numeric literal parameter/);
  assert.throws(() => query("limit_ratio(1.1, requests_total)"), /between -1 and 1/);
  assert.throws(() => parsePromQL("topk(2, requests_total) without (job)"), /does not support a without grouping clause/);
  assert.throws(() => parsePromQL("bottomk(2, requests_total) without (job)"), /does not support a without grouping clause/);
  assert.throws(() => parsePromQL("limitk(2, requests_total) without (job)"), /does not support a without grouping clause/);
  assert.throws(() => parsePromQL("limit_ratio(0.5, requests_total) without (job)"), /does not support a without grouping clause/);
});

test("PromQL accepts only Elasticsearch 9.6 selector and operator forms", () => {
  const nineBranchExpression = "a or b or c or d or e or f or g or h or i";
  assert.throws(() => parsePromQL(nineBranchExpression), /at most \[8\] operands/);
  assert.doesNotThrow(() => parsePromQL(nineBranchExpression, undefined, 9));
  for (const expression of [
    "requests_total{job=\"api\"}",
    "{__name__=\"requests_total\", job=\"api\"}",
    "{\"requests_total\", job=\"api\"}",
    "requests_total or errors_total",
    "requests_total or errors_total or latency_seconds",
    "a or b or c or d or e or f or g or h",
    "requests_total offset 1m / errors_total offset 1m",
    "requests_total offset 1m or errors_total offset 1w",
  ]) {
    assert.doesNotThrow(() => parsePromQL(expression), expression);
  }
  assert.equal(query("{__name__=\"requests_total\", job=\"api\"}").samples.length, 50);
  assert.equal(query("{\"requests_total\", job=\"api\"}").samples.length, 50);

  for (const expression of [
    "{job=\"api\"}",
    "{__name__=~\"requests_.*\"}",
    "{__name__!=\"requests_total\"}",
    "requests_total{__name__!~\"requests_.*\"}",
    "requests_total @ 1700000000",
    "requests_total and errors_total",
    "requests_total unless errors_total",
    "abs(requests_total or errors_total)",
    "requests_total or on (job) errors_total",
    "a or b or c or d or e or f or g or h or i",
    "requests_total offset 1m / errors_total offset 2m",
    "sum(requests_total) without (job) / 2",
    "sum without (job) (max without (instance) (requests_total))",
    "requests_total atan2 errors_total",
    "sort(sort(requests_total))",
    "abs(sort(requests_total))",
    "abs(sort_by_label(requests_total, \"job\"))",
  ]) {
    assert.throws(() => parsePromQL(expression), expression);
  }
});

test("PromQL rejects constructs outside Elasticsearch 9.6 compatibility", () => {
  for (const expression of [
    "absent(requests_total)",
    "predict_linear(requests_total[5m], 60)",
    "resets(requests_total[5m])",
    "histogram_stddev(requests_total[5m])",
    "histogram_stdvar(requests_total[5m])",
    "group(requests_total)",
    'count_values("version", requests_total)',
  ]) {
    assert.throws(() => query(expression), /PromQL (function|aggregation) .* is not supported/, expression);
  }
});

test("PromQL vector matching joins aggregated vectors with group_left and group_right", () => {
  const metrics = [
    { labels: { __name__: "container_cpu_cores", pod: "pod-a", container: "one" }, timestamp, value: 0.2 },
    { labels: { __name__: "container_cpu_cores", pod: "pod-a", container: "two" }, timestamp, value: 0.3 },
    { labels: { __name__: "kube_pod_info", pod: "pod-a", node: "node-1" }, timestamp, value: 1 },
    { labels: { __name__: "kube_pod_info", pod: "pod-b", node: "node-2" }, timestamp, value: 1 },
  ];
  const leftJoin = query(
    "sum by (pod) (container_cpu_cores) * on (pod) group_left (node) max by (pod, node) (kube_pod_info)",
    metrics,
  );
  assert.deepEqual(leftJoin.samples, [{ labels: { pod: "pod-a", node: "node-1" }, timestamp, value: 0.5 }]);

  const rightJoin = query(
    "max by (pod, node) (kube_pod_info) / on (pod) group_right (node) sum by (pod, container) (container_cpu_cores)",
    metrics,
  );
  assert.deepEqual(rightJoin.samples, [
    { labels: { pod: "pod-a", container: "one", node: "node-1" }, timestamp, value: 5 },
    { labels: { pod: "pod-a", container: "two", node: "node-1" }, timestamp, value: 1 / 0.3 },
  ]);

  const ambiguous = [
    ...metrics,
    { labels: { __name__: "kube_pod_info", pod: "pod-a", node: "node-3" }, timestamp, value: 1 },
  ];
  assert.throws(() => query(
    "sum by (pod) (container_cpu_cores) * on (pod) group_left (node) max by (pod, node) (kube_pod_info)",
    ambiguous,
  ), /many-to-many matching is not allowed/);
});

test("PromQL vector arithmetic enforces Elasticsearch aggregation and comparison rules", () => {
  const metrics = [
    { labels: { __name__: "metric_a", instance: "one" }, timestamp, value: 4 },
    { labels: { __name__: "metric_b", instance: "one" }, timestamp, value: 2 },
  ];

  assert.throws(() => query("metric_a / metric_b", metrics), /different metrics require aggregating both operands/);
  assert.throws(() => query("metric_a / on (instance) metric_b", metrics), /vector matching requires both operands to be aggregated/);
  assert.throws(() => query("metric_a > metric_b", metrics), /comparisons between vectors require on\(\) or ignoring\(\)/);
  assert.throws(() => query("sum by (instance) (metric_a) / sum by (job) (metric_b)", metrics), /same aggregation grouping/);
  assert.throws(() => query("sum without (instance) (metric_a) * 2", metrics), /without grouping/);
  assert.throws(() => query("metric_a / scalar(sum(metric_b))", metrics), /scalar operands derived from aggregations/);
  assert.throws(() => query("sum(sum(metric_a)) / sum(metric_b)", metrics), /nested PromQL aggregation/);
  assert.throws(() => query("100 < metric_a", metrics), /scalar comparisons with the scalar on the left/);
  assert.throws(() => query("metric_a > time()", metrics), /numeric literal as the right operand/);
  assert.throws(() => query("(metric_a > 0) + 1", metrics), /comparisons inside another expression/);
  assert.throws(() => query("metric_a atan2 metric_b", metrics), /atan2 binary operator/);
  const histogram = {
    labels: { __name__: "native_histogram", instance: "one" },
    timestamp,
    value: Number.NaN,
    histogram: {
      scale: 0,
      zero: { threshold: 0, count: 1 },
      positive: { indices: [0], counts: [2] },
      negative: { indices: [], counts: [] },
      sum: 3,
    },
  };
  assert.throws(() => query("native_histogram * 2", [histogram]), /native histogram operands/);

  assert.deepEqual(query("metric_a / metric_a", metrics).samples.map((sample) => sample.value), [1]);
  assert.deepEqual(query("sum(metric_a) / sum(metric_b)", metrics).samples.map((sample) => sample.value), [2]);
  assert.deepEqual(query("sum by (instance) (metric_a) > on (instance) sum by (instance) (metric_b)", metrics).samples.map((sample) => sample.value), [4]);
  assert.deepEqual(query("metric_a > 0", metrics).samples.map((sample) => sample.value), [4]);
  assert.deepEqual(query("metric_a + on () 2", metrics).samples.map((sample) => sample.value), [6]);
});

test("PromQL sort places NaN last in both directions", () => {
  const values = [
    { labels: { __name__: "samples", instance: "nan" }, timestamp, value: Number.NaN },
    { labels: { __name__: "samples", instance: "positive-infinity" }, timestamp, value: Number.POSITIVE_INFINITY },
    { labels: { __name__: "samples", instance: "high" }, timestamp, value: 8 },
    { labels: { __name__: "samples", instance: "negative-infinity" }, timestamp, value: Number.NEGATIVE_INFINITY },
    { labels: { __name__: "samples", instance: "middle" }, timestamp, value: 3 },
  ];
  assert.deepEqual(query("sort(samples)", values).samples.map((sample) => sample.labels.instance), [
    "negative-infinity", "middle", "high", "positive-infinity", "nan",
  ]);
  assert.deepEqual(query("sort_desc(samples)", values).samples.map((sample) => sample.labels.instance), [
    "positive-infinity", "high", "middle", "negative-infinity", "nan",
  ]);
});

test("PromQL label_replace expands numbered and named capture groups", () => {
  const values = [
    { labels: { __name__: "instances", instance: "api-123:9200" }, timestamp, value: 1 },
    { labels: { __name__: "instances", instance: "batch-4:9200" }, timestamp, value: 2 },
    { labels: { __name__: "instances", instance: "unmatched", target: "keep" }, timestamp, value: 3 },
  ];
  assert.throws(() => parsePromQL(
    'label_replace(instances, "target", "${service}/$number/${2}", "instance", "(?P<service>[a-z]+)-(?P<number>[0-9]+):.*")',
  ), /must be wrapped in a by aggregation/);
  const result = query(
    'sum by (instance, target) (label_replace(instances, "target", "${service}/$number/${2}", "instance", "(?P<service>[a-z]+)-(?P<number>[0-9]+):.*"))',
    values,
  );
  assert.deepEqual(result.samples.map((sample) => sample.labels.target), ["api/123/123", "batch/4/4", "keep"]);
});

test("PromQL deg and rad convert vector values", () => {
  const angles = [
    { labels: { __name__: "angles", unit: "radians" }, timestamp, value: Math.PI },
    { labels: { __name__: "angles", unit: "degrees" }, timestamp, value: 180 },
  ];
  assert.deepEqual(query("deg(angles)", angles).samples.map((sample) => sample.value), [180, 180 * 180 / Math.PI]);
  assert.deepEqual(query("rad(angles)", angles).samples.map((sample) => sample.value), [Math.PI * Math.PI / 180, Math.PI]);
});

test("PromQL quantiles order NaN consistently and interpolate infinities", () => {
  const permutations = [
    [1, Number.NaN, 3],
    [Number.NaN, 1, 3],
    [1, 3, Number.NaN],
  ];
  for (const values of permutations) {
    const samples = values.map((value, position) => ({
      labels: { __name__: "quantile_samples", instance: String(position) },
      timestamp,
      value,
    }));
    assert.ok(Number.isNaN(query("quantile(0, quantile_samples)", samples).samples[0].value));
    assert.ok(Number.isNaN(query("quantile(0.25, quantile_samples)", samples).samples[0].value));
    assert.equal(query("quantile(0.5, quantile_samples)", samples).samples[0].value, 1);
    assert.equal(query("quantile(0.75, quantile_samples)", samples).samples[0].value, 2);
    assert.equal(query("quantile(1, quantile_samples)", samples).samples[0].value, 3);
  }

  const infiniteSamples = [
    { labels: { __name__: "infinite_samples", instance: "negative" }, timestamp, value: Number.NEGATIVE_INFINITY },
    { labels: { __name__: "infinite_samples", instance: "zero" }, timestamp, value: 0 },
    { labels: { __name__: "infinite_samples", instance: "positive" }, timestamp, value: Number.POSITIVE_INFINITY },
  ];
  assert.equal(query("quantile(0.25, infinite_samples)", infiniteSamples).samples[0].value, Number.NEGATIVE_INFINITY);
  assert.equal(query("quantile(0.75, infinite_samples)", infiniteSamples).samples[0].value, Number.POSITIVE_INFINITY);
  assert.equal(query("quantile(0.5, infinite_samples)", [
    { ...infiniteSamples[2], labels: { ...infiniteSamples[2].labels, instance: "positive-1" } },
    { ...infiniteSamples[2], labels: { ...infiniteSamples[2].labels, instance: "positive-2" } },
  ]).samples[0].value, Number.POSITIVE_INFINITY);
});

test("PromQL quantile_over_time uses NaN-first range sample ordering", () => {
  const samples = [
    { labels: { __name__: "range_samples", instance: "one" }, timestamp: timestamp - 2_000, value: 1 },
    { labels: { __name__: "range_samples", instance: "one" }, timestamp: timestamp - 1_000, value: Number.NaN },
    { labels: { __name__: "range_samples", instance: "one" }, timestamp, value: 3 },
  ];
  assert.ok(Number.isNaN(query("quantile_over_time(0.25, range_samples[5m])", samples).samples[0].value));
  assert.equal(query("quantile_over_time(0.5, range_samples[5m])", samples).samples[0].value, 1);
  assert.equal(query("quantile_over_time(0.75, range_samples[5m])", samples).samples[0].value, 2);
});

test("PromQL min, max, topk, and bottomk rank NaN as Prometheus does", () => {
  const permutations = [
    [1, Number.NaN, 3],
    [Number.NaN, 1, 3],
    [1, 3, Number.NaN],
  ];
  for (const values of permutations) {
    const samples = values.map((value, position) => ({
      labels: { __name__: "rank_samples", instance: String(position) },
      timestamp,
      value,
    }));
    assert.equal(query("min(rank_samples)", samples).samples[0].value, 1);
    assert.equal(query("max(rank_samples)", samples).samples[0].value, 3);
    assert.deepEqual(query("topk(2, rank_samples)", samples).samples.map((sample) => sample.value), [3, 1]);
    assert.deepEqual(query("bottomk(2, rank_samples)", samples).samples.map((sample) => sample.value), [1, 3]);
    const topAll = query("topk(3, rank_samples)", samples).samples;
    const bottomAll = query("bottomk(3, rank_samples)", samples).samples;
    assert.deepEqual(topAll.slice(0, 2).map((sample) => sample.value), [3, 1]);
    assert.ok(Number.isNaN(topAll[2].value));
    assert.deepEqual(bottomAll.slice(0, 2).map((sample) => sample.value), [1, 3]);
    assert.ok(Number.isNaN(bottomAll[2].value));
  }

  const allNaN = [
    { labels: { __name__: "nan_samples", instance: "one" }, timestamp, value: Number.NaN },
    { labels: { __name__: "nan_samples", instance: "two" }, timestamp, value: Number.NaN },
  ];
  assert.ok(Number.isNaN(query("min(nan_samples)", allNaN).samples[0].value));
  assert.ok(Number.isNaN(query("max(nan_samples)", allNaN).samples[0].value));
});
