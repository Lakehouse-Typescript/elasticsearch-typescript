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
  assert.throws(() => query("limit_ratio(1.1, requests_total)"), /between -1 and 1/);
  assert.throws(() => parsePromQL("limitk(2, requests_total) without (job)"), /does not support a without grouping clause/);
  assert.throws(() => parsePromQL("limit_ratio(0.5, requests_total) without (job)"), /does not support a without grouping clause/);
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
