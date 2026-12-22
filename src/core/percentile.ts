export interface TDigestCentroid {
  mean: number;
  count: number;
}

export interface TDigestState {
  centroids: TDigestCentroid[];
  count: number;
  min: number | null;
  max: number | null;
}

export interface HDRBucket {
  lower: number;
  upper: number;
  count: number;
}

export function percentileKey(value: number): string {
  if (Object.is(value, -0)) return "-0.0";
  const magnitude = Math.abs(value);
  if (magnitude !== 0 && (magnitude < 0.001 || magnitude >= 10_000_000)) {
    const [mantissa, exponent] = value.toExponential().split("e");
    return `${mantissa!.includes(".") ? mantissa : `${mantissa}.0`}E${Number(exponent)}`;
  }
  return Number.isInteger(value) ? `${value}.0` : String(value);
}

export function createTDigestState(values: number[], compression: number): TDigestState {
  const frequencies = new Map<number, number>();
  for (const value of values) frequencies.set(value, (frequencies.get(value) ?? 0) + 1);
  let minimum = Number.POSITIVE_INFINITY;
  let maximum = Number.NEGATIVE_INFINITY;
  for (const value of values) {
    minimum = Math.min(minimum, value);
    maximum = Math.max(maximum, value);
  }
  const centroids = compressTDigestCentroids(
    [...frequencies].map(([mean, count]) => ({ mean, count })),
    values.length,
    compression,
  );
  return {
    centroids,
    count: values.length,
    min: values.length === 0 ? null : minimum,
    max: values.length === 0 ? null : maximum,
  };
}

export function mergeTDigestStates(states: TDigestState[], compression: number): TDigestState {
  const count = states.reduce((sum, state) => sum + state.count, 0);
  const nonEmpty = states.filter((state) => state.count > 0);
  const min = nonEmpty.reduce((value, state) => Math.min(value, state.min!), Number.POSITIVE_INFINITY);
  const max = nonEmpty.reduce((value, state) => Math.max(value, state.max!), Number.NEGATIVE_INFINITY);
  return {
    centroids: compressTDigestCentroids(states.flatMap((state) => state.centroids), count, compression),
    count,
    min: nonEmpty.length === 0 ? null : min,
    max: nonEmpty.length === 0 ? null : max,
  };
}

export function tdigestPercentiles(state: TDigestState, percents: number[]): Record<string, number | null> {
  return Object.fromEntries(percents.map((percent) => [String(percent), tdigestQuantile(state, percent / 100)]));
}

export function tdigestRanks(state: TDigestState, targets: number[]): Array<number | null> {
  return targets.map((target) => {
    const rank = tdigestCdf(state, target);
    return rank === null ? null : rank * 100;
  });
}

export function tdigestMedianAbsoluteDeviation(state: TDigestState, compression: number): number | null {
  if (state.count === 0) return null;
  const median = tdigestQuantile(state, 0.5);
  if (median === null) return null;
  const deviations = state.centroids.map(({ mean, count }) => ({ mean: Math.abs(mean - median), count }));
  const deviationCount = deviations.reduce((sum, centroid) => sum + centroid.count, 0);
  const deviationMin = deviations.reduce((minimum, centroid) => Math.min(minimum, centroid.mean), Number.POSITIVE_INFINITY);
  const deviationMax = deviations.reduce((maximum, centroid) => Math.max(maximum, centroid.mean), Number.NEGATIVE_INFINITY);
  const deviationState: TDigestState = {
    centroids: compressTDigestCentroids(deviations, deviationCount, compression),
    count: deviationCount,
    min: deviationMin,
    max: deviationMax,
  };
  return tdigestQuantile(deviationState, 0.5);
}

function compressTDigestCentroids(
  input: TDigestCentroid[],
  totalCount: number,
  compression: number,
): TDigestCentroid[] {
  if (input.length <= 1 || totalCount <= 1) return input.map((centroid) => ({ ...centroid }));
  const ordered = [...input].sort((left, right) => left.mean - right.mean || left.count - right.count);
  const delta = compression <= 0 ? 1 : Math.min(1, 1 / compression);
  const output: TDigestCentroid[] = [];
  let current = { ...ordered[0]! };
  let countBeforeCurrent = 0;
  for (const next of ordered.slice(1)) {
    if (current.mean === next.mean) {
      current = mergeCentroids(current, next);
      continue;
    }
    const combinedCount = current.count + next.count;
    const quantile = (countBeforeCurrent + combinedCount / 2) / totalCount;
    const maximumCentroidWeight = 4 * totalCount * delta * quantile * (1 - quantile);
    if (combinedCount <= maximumCentroidWeight) {
      current = mergeCentroids(current, next);
    } else {
      output.push(current);
      countBeforeCurrent += current.count;
      current = { ...next };
    }
  }
  output.push(current);
  return output;
}

function mergeCentroids(left: TDigestCentroid, right: TDigestCentroid): TDigestCentroid {
  const count = left.count + right.count;
  const leftWeight = left.count / count;
  const rightWeight = right.count / count;
  return { mean: left.mean * leftWeight + right.mean * rightWeight, count };
}

function tdigestQuantile(state: TDigestState, quantile: number): number | null {
  if (state.count === 0 || state.centroids.length === 0) return null;
  if (state.centroids.length === 1) return state.centroids[0]!.mean;
  if (quantile <= 0) return state.min;
  if (quantile >= 1) return state.max;

  const centroids = state.centroids;
  const targetRank = quantile * state.count;
  const first = centroids[0]!;
  const last = centroids.at(-1)!;
  let rankBefore = first.count / 2;
  if (first.count > 1 && targetRank < rankBefore) {
    return weightedMean(state.min!, rankBefore - targetRank, first.mean, targetRank);
  }
  const remainingRank = state.count - targetRank;
  if (last.count > 1 && remainingRank <= last.count / 2 && last.count > 2) {
    const fraction = (remainingRank - 1) / (last.count / 2 - 1);
    return state.max! - fraction * (state.max! - last.mean);
  }
  for (let index = 0; index < centroids.length - 1; index += 1) {
    const left = centroids[index]!;
    const right = centroids[index + 1]!;
    const width = (left.count + right.count) / 2;
    if (rankBefore + width > targetRank) {
      const towardRight = targetRank - rankBefore;
      const towardLeft = rankBefore + width - targetRank;
      return weightedMean(left.mean, towardLeft, right.mean, towardRight);
    }
    rankBefore += width;
  }
  const finalCentroid = centroids.at(-1)!;
  const rankFromCentroid = targetRank - rankBefore;
  const rankToMaximum = finalCentroid.count / 2 - rankFromCentroid;
  return weightedMean(finalCentroid.mean, rankToMaximum, state.max!, rankFromCentroid);
}

function tdigestCdf(state: TDigestState, value: number): number | null {
  if (state.count === 0 || state.centroids.length === 0) return null;
  if (value < state.min!) return 0;
  if (value > state.max!) return 1;
  const centroids = state.centroids;
  if (centroids.length === 1) return 0.5;

  const matchingWeight = centroids
    .filter((centroid) => centroid.mean === value)
    .reduce((sum, centroid) => sum + centroid.count, 0);
  if (matchingWeight > 0) {
    if (value === centroids[0]!.mean) return matchingWeight / 2 / state.count;
    if (value === centroids.at(-1)!.mean) return (state.count - matchingWeight / 2) / state.count;
  }
  if (value === state.min) return 0;
  if (value === state.max) return 1;

  let countBefore = 0;
  const first = centroids[0]!;
  const second = centroids[1]!;
  if (value < first.mean) {
    const halfWidth = (second.mean - first.mean) / 2;
    if (halfWidth <= 0) return 0;
    const fraction = (value - (first.mean - halfWidth)) / (2 * halfWidth);
    return Math.max(0, first.count * fraction / state.count);
  }
  for (let index = 0; index < centroids.length - 1; index += 1) {
    const left = centroids[index]!;
    const right = centroids[index + 1]!;
    if (left.mean <= value && value < right.mean) {
      const halfLeftWeight = left.count / 2;
      const halfRightWeight = right.count / 2;
      const fraction = (value - left.mean) / (right.mean - left.mean);
      return (countBefore + halfLeftWeight + (halfLeftWeight + halfRightWeight) * fraction) / state.count;
    }
    countBefore += left.count;
  }
  const last = centroids.at(-1)!;
  const prior = centroids.at(-2)!;
  const halfWidth = (last.mean - prior.mean) / 2;
  if (halfWidth <= 0) return 1;
  const fraction = (value - (last.mean - halfWidth)) / (2 * halfWidth);
  return Math.min(1, (countBefore + last.count * fraction) / state.count);
}

function weightedMean(left: number, leftWeight: number, right: number, rightWeight: number): number {
  const totalWeight = leftWeight + rightWeight;
  if (totalWeight === 0) return (left + right) / 2;
  return left * (leftWeight / totalWeight) + right * (rightWeight / totalWeight);
}

function hdrBucketBounds(value: number, significantDigits: number): { lower: number; upper: number } {
  if (value < 0) throw new Error("HDR percentiles do not support negative values");
  if (value === 0) return { lower: 0, upper: 0 };
  const subBucketMagnitude = Math.ceil(Math.log2(2 * 10 ** significantDigits));
  const bucketMagnitude = Math.floor(Math.log2(value)) - (subBucketMagnitude - 1);
  const width = 2 ** bucketMagnitude;
  if (width === 0 || !Number.isFinite(width)) return { lower: value, upper: value };
  const lower = Math.floor(value / width) * width;
  const nextBoundary = lower + width;
  return {
    lower: lower > value ? value : lower,
    upper: !Number.isFinite(nextBoundary) ? Number.MAX_VALUE : nextBoundary,
  };
}

export function createHDRBuckets(values: number[], significantDigits: number): HDRBucket[] {
  const buckets = new Map<string, HDRBucket>();
  for (const value of values) {
    const bounds = hdrBucketBounds(value, significantDigits);
    const key = `${bounds.lower}\u0000${bounds.upper}`;
    const bucket = buckets.get(key);
    if (bucket) bucket.count += 1;
    else buckets.set(key, { ...bounds, count: 1 });
  }
  return [...buckets.values()].sort((left, right) => left.lower - right.lower || left.upper - right.upper);
}

export function mergeHDRBuckets(states: HDRBucket[][]): HDRBucket[] {
  const buckets = new Map<string, HDRBucket>();
  for (const state of states) {
    for (const bucket of state) {
      const key = `${bucket.lower}\u0000${bucket.upper}`;
      const current = buckets.get(key);
      if (current) current.count += bucket.count;
      else buckets.set(key, { ...bucket });
    }
  }
  return [...buckets.values()].sort((left, right) => left.lower - right.lower || left.upper - right.upper);
}

export function hdrPercentiles(buckets: HDRBucket[], percents: number[]): Record<string, number | null> {
  const totalCount = buckets.reduce((sum, bucket) => sum + bucket.count, 0);
  return Object.fromEntries(percents.map((percent) => {
    if (totalCount === 0) return [String(percent), null];
    const targetCount = percent === 0 ? 1 : Math.max(1, Math.ceil(percent / 100 * totalCount));
    let seen = 0;
    for (const bucket of buckets) {
      seen += bucket.count;
      if (seen >= targetCount) return [String(percent), percent === 0 ? bucket.lower : bucket.upper];
    }
    return [String(percent), buckets.at(-1)!.upper];
  }));
}

export function hdrRanks(buckets: HDRBucket[], targets: number[], significantDigits: number): Array<number | null> {
  const totalCount = buckets.reduce((sum, bucket) => sum + bucket.count, 0);
  if (totalCount === 0) return targets.map(() => null);
  return targets.map((target) => {
    if (target < 0) return 0;
    const threshold = hdrBucketBounds(target, significantDigits);
    const countAtOrBelow = buckets
      .filter((bucket) => bucket.lower <= threshold.lower)
      .reduce((sum, bucket) => sum + bucket.count, 0);
    return countAtOrBelow / totalCount * 100;
  });
}
