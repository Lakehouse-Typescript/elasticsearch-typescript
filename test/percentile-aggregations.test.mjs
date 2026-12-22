import assert from "node:assert/strict";
import test from "node:test";

import {
  createHDRBuckets,
  createTDigestState,
  hdrPercentiles,
  hdrRanks,
  mergeHDRBuckets,
  mergeTDigestStates,
  percentileKey,
  tdigestMedianAbsoluteDeviation,
  tdigestPercentiles,
} from "../dist/core/percentile.js";

test("percentile keys use Elasticsearch's double representation", () => {
  assert.equal(percentileKey(50), "50.0");
  assert.equal(percentileKey(99.5), "99.5");
  assert.equal(percentileKey(0), "0.0");
  assert.equal(percentileKey(-0), "-0.0");
  assert.equal(percentileKey(0.0001), "1.0E-4");
  assert.equal(percentileKey(10_000_000), "1.0E7");
});

test("t-digest compression is configurable, deterministic, and mergeable", () => {
  const values = Array.from({ length: 5_000 }, (_, position) => Math.exp(position / 500));
  const coarse = createTDigestState(values, 1);
  const detailed = createTDigestState(values, 100);
  const repeated = createTDigestState(values, 100);

  assert.ok(detailed.centroids.length > coarse.centroids.length);
  assert.deepEqual(detailed, repeated);
  const percentiles = tdigestPercentiles(detailed, [50, 90, 99]);
  assert.ok(percentiles["50"] < percentiles["90"]);
  assert.ok(percentiles["90"] < percentiles["99"]);

  const firstShard = createTDigestState(values.filter((_value, position) => position % 2 === 0), 100);
  const secondShard = createTDigestState(values.filter((_value, position) => position % 2 === 1), 100);
  const merged = mergeTDigestStates([firstShard, secondShard], 100);
  assert.equal(merged.count, values.length);
  assert.equal(merged.min, values[0]);
  assert.equal(merged.max, values.at(-1));
  assert.ok(Math.abs(merged.centroids.length - detailed.centroids.length) < values.length / 10);
});

test("HDR percentile buckets honor significant digits and percentile ranks", () => {
  const values = [1, 1, 2, 2, 3, 4];
  const detailed = createHDRBuckets(values, 3);
  const coarse = createHDRBuckets(values, 0);
  const merged = mergeHDRBuckets([createHDRBuckets(values.slice(0, 3), 3), createHDRBuckets(values.slice(3), 3)]);

  assert.deepEqual(merged, detailed);
  assert.equal(hdrPercentiles(detailed, [50])["50"], 2.001953125);
  assert.equal(hdrPercentiles(coarse, [50])["50"], 4);
  assert.ok(Math.abs(hdrRanks(coarse, [2.5], 0)[0] - 250 / 3) < 1e-12);
  assert.throws(() => createHDRBuckets([-1], 3), /negative values/i);
});

test("median absolute deviation uses a reduced t-digest distribution", () => {
  const state = createTDigestState([1, 2, 3, 4], 1000);
  assert.equal(tdigestMedianAbsoluteDeviation(state, 1000), 1);
  assert.equal(tdigestMedianAbsoluteDeviation(createTDigestState([], 1000), 1000), null);
});
