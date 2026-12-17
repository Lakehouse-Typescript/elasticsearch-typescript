export interface EsqlChangePointDetection {
  index: number;
  type: "dip" | "distribution_change" | "spike" | "step_change" | "trend_change";
  pvalue: number;
}

interface Candidate extends EsqlChangePointDetection {}

interface RangeStats {
  count: number;
  mean: number;
  variance: number;
}

interface RegressionStats {
  slope: number;
  slopeVariance: number;
}

const MINIMUM_SIDE_VALUES = 10;
const MINIMUM_VALUES = MINIMUM_SIDE_VALUES * 2 + 2;
const MAXIMUM_VALUES = 1_000;
const SIGNIFICANCE_LEVEL = 0.01;

function logGamma(value: number): number {
  const coefficients = [
    676.5203681218851,
    -1259.1392167224028,
    771.3234287776531,
    -176.6150291621406,
    12.507343278686905,
    -0.13857109526572012,
    9.984369578019572e-6,
    1.5056327351493116e-7,
  ];
  if (value < 0.5) return Math.log(Math.PI) - Math.log(Math.sin(Math.PI * value)) - logGamma(1 - value);
  let adjusted = value - 1;
  let sum = 0.99999999999980993;
  for (let index = 0; index < coefficients.length; index += 1) sum += coefficients[index]! / (adjusted + index + 1);
  const t = adjusted + coefficients.length - 0.5;
  return 0.9189385332046727 + (adjusted + 0.5) * Math.log(t) - t + Math.log(sum);
}

function betaContinuedFraction(a: number, b: number, x: number): number {
  const maximumIterations = 200;
  const epsilon = 3e-14;
  const minimumDenominator = 1e-300;
  const sum = a + b;
  const aPlusOne = a + 1;
  const aMinusOne = a - 1;
  let c = 1;
  let d = 1 - sum * x / aPlusOne;
  if (Math.abs(d) < minimumDenominator) d = minimumDenominator;
  d = 1 / d;
  let fraction = d;
  for (let iteration = 1; iteration <= maximumIterations; iteration += 1) {
    const twice = 2 * iteration;
    let coefficient = iteration * (b - iteration) * x / ((aMinusOne + twice) * (a + twice));
    d = 1 + coefficient * d;
    if (Math.abs(d) < minimumDenominator) d = minimumDenominator;
    c = 1 + coefficient / c;
    if (Math.abs(c) < minimumDenominator) c = minimumDenominator;
    d = 1 / d;
    fraction *= d * c;
    coefficient = -(a + iteration) * (sum + iteration) * x / ((a + twice) * (aPlusOne + twice));
    d = 1 + coefficient * d;
    if (Math.abs(d) < minimumDenominator) d = minimumDenominator;
    c = 1 + coefficient / c;
    if (Math.abs(c) < minimumDenominator) c = minimumDenominator;
    d = 1 / d;
    const delta = d * c;
    fraction *= delta;
    if (Math.abs(delta - 1) < epsilon) break;
  }
  return fraction;
}

function regularizedBeta(x: number, a: number, b: number): number {
  if (x <= 0) return 0;
  if (x >= 1) return 1;
  const logFront = logGamma(a + b) - logGamma(a) - logGamma(b) + a * Math.log(x) + b * Math.log1p(-x);
  const front = Math.exp(logFront);
  if (x < (a + 1) / (a + b + 2)) return Math.max(0, Math.min(1, front * betaContinuedFraction(a, b, x) / a));
  return Math.max(0, Math.min(1, 1 - front * betaContinuedFraction(b, a, 1 - x) / b));
}

function studentTwoSidedP(statistic: number, degreesOfFreedom: number): number {
  if (!Number.isFinite(statistic)) return statistic === Number.POSITIVE_INFINITY ? 0 : 1;
  if (degreesOfFreedom <= 0) return 1;
  const x = degreesOfFreedom / (degreesOfFreedom + statistic * statistic);
  return regularizedBeta(x, degreesOfFreedom / 2, 0.5);
}

function trialsAdjustedP(value: number, trials: number): number {
  return Math.min(1, value * trials);
}

function rangeStats(prefix: number[], prefixSquares: number[], start: number, end: number): RangeStats {
  const count = end - start;
  const sum = prefix[end]! - prefix[start]!;
  const sumSquares = prefixSquares[end]! - prefixSquares[start]!;
  const mean = sum / count;
  return { count, mean, variance: count > 1 ? Math.max(0, (sumSquares - sum * sum / count) / (count - 1)) : 0 };
}

function welchPValue(left: RangeStats, right: RangeStats): number {
  const difference = Math.abs(left.mean - right.mean);
  const leftVariance = left.variance / left.count;
  const rightVariance = right.variance / right.count;
  const standardErrorSquared = leftVariance + rightVariance;
  if (standardErrorSquared === 0) return difference === 0 ? 1 : 0;
  const statistic = difference / Math.sqrt(standardErrorSquared);
  const degreesOfFreedom = standardErrorSquared * standardErrorSquared
    / (leftVariance * leftVariance / (left.count - 1) + rightVariance * rightVariance / (right.count - 1));
  return studentTwoSidedP(statistic, degreesOfFreedom);
}

function regressionStats(values: number[], start: number, end: number): RegressionStats {
  const count = end - start;
  const meanX = (count - 1) / 2;
  const sumXX = count * (count * count - 1) / 12;
  let sumY = 0;
  let sumYSquares = 0;
  let sumXY = 0;
  for (let index = start; index < end; index += 1) {
    const y = values[index]!;
    const x = index - start;
    sumY += y;
    sumYSquares += y * y;
    sumXY += x * y;
  }
  const meanY = sumY / count;
  const slope = (sumXY - count * meanX * meanY) / sumXX;
  const residualSquares = Math.max(0, sumYSquares - count * meanY * meanY - slope * slope * sumXX);
  const residualVariance = count > 2 ? residualSquares / (count - 2) : 0;
  return { slope, slopeVariance: residualVariance / sumXX };
}

function slopeDifferencePValue(values: number[], split: number): number {
  const left = regressionStats(values, 0, split);
  const right = regressionStats(values, split, values.length);
  const standardErrorSquared = left.slopeVariance + right.slopeVariance;
  const difference = Math.abs(left.slope - right.slope);
  if (standardErrorSquared === 0) return difference === 0 ? 1 : 0;
  const statistic = difference / Math.sqrt(standardErrorSquared);
  return studentTwoSidedP(statistic, values.length - 4);
}

function distributionChangePValue(left: RangeStats, right: RangeStats): number {
  if (left.variance === right.variance) return 1;
  if (left.variance === 0 || right.variance === 0) return 0;
  const firstIsLarger = left.variance > right.variance;
  const numeratorDegrees = (firstIsLarger ? left.count : right.count) - 1;
  const denominatorDegrees = (firstIsLarger ? right.count : left.count) - 1;
  const statistic = Math.max(left.variance, right.variance) / Math.min(left.variance, right.variance);
  const x = numeratorDegrees * statistic / (numeratorDegrees * statistic + denominatorDegrees);
  const cdf = regularizedBeta(x, numeratorDegrees / 2, denominatorDegrees / 2);
  return Math.min(1, 2 * Math.min(cdf, 1 - cdf));
}

function median(values: number[]): number {
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[middle - 1]! + sorted[middle]!) / 2 : sorted[middle]!;
}

function spikeOrDipCandidate(values: number[]): Candidate | undefined {
  if (values.length < MINIMUM_VALUES) return undefined;
  let best: Candidate | undefined;
  for (let index = 1; index < values.length - 1; index += 1) {
    const value = values[index]!;
    const isSpike = value > values[index - 1]! && value > values[index + 1]!;
    const isDip = value < values[index - 1]! && value < values[index + 1]!;
    if (!isSpike && !isDip) continue;
    const rest = values.filter((_candidate, position) => position !== index);
    const center = median(rest);
    const deviations = rest.map((candidate) => Math.abs(candidate - center));
    const medianDeviation = median(deviations);
    const spread = medianDeviation === 0
      ? Math.sqrt(rest.reduce((sum, candidate) => sum + (candidate - center) ** 2, 0) / Math.max(1, rest.length - 1))
      : 1.4826 * medianDeviation;
    const pvalue = spread === 0
      ? value === center ? 1 : 0
      : trialsAdjustedP(studentTwoSidedP(Math.abs(value - center) / spread, Math.max(1, rest.length - 1)), values.length - 2);
    if (pvalue < (best?.pvalue ?? SIGNIFICANCE_LEVEL)) {
      best = { index, type: isSpike ? "spike" : "dip", pvalue };
    }
  }
  return best;
}

function bestChange(values: number[]): Candidate | undefined {
  if (values.length < MINIMUM_VALUES) return undefined;
  const prefix = new Array<number>(values.length + 1).fill(0);
  const prefixSquares = new Array<number>(values.length + 1).fill(0);
  for (let index = 0; index < values.length; index += 1) {
    prefix[index + 1] = prefix[index]! + values[index]!;
    prefixSquares[index + 1] = prefixSquares[index]! + values[index]! * values[index]!;
  }
  const suffixDistinct = new Array<number>(values.length + 1).fill(0);
  const suffixValues = new Set<number>();
  for (let index = values.length - 1; index >= 0; index -= 1) {
    suffixValues.add(values[index]!);
    suffixDistinct[index] = suffixValues.size;
  }
  const leftValues = new Set<number>();
  const candidateCount = values.length - 2 * MINIMUM_SIDE_VALUES;
  let best: Candidate | undefined;
  const consider = (candidate: Candidate): void => {
    if (candidate.pvalue < (best?.pvalue ?? SIGNIFICANCE_LEVEL)) best = candidate;
  };
  for (let split = MINIMUM_SIDE_VALUES; split < values.length - MINIMUM_SIDE_VALUES; split += 1) {
    leftValues.add(values[split - 1]!);
    const left = rangeStats(prefix, prefixSquares, 0, split);
    const right = rangeStats(prefix, prefixSquares, split, values.length);
    consider({ index: split, type: "step_change", pvalue: trialsAdjustedP(welchPValue(left, right), candidateCount) });
    consider({ index: split, type: "trend_change", pvalue: trialsAdjustedP(slopeDifferencePValue(values, split), candidateCount) });
    if (leftValues.size >= 3 && suffixDistinct[split]! >= 3) {
      consider({ index: split, type: "distribution_change", pvalue: trialsAdjustedP(distributionChangePValue(left, right), candidateCount) });
    }
  }
  const spikeOrDip = spikeOrDipCandidate(values);
  if (spikeOrDip) consider(spikeOrDip);
  return best;
}

function detectSegment(values: number[], offset: number, output: EsqlChangePointDetection[], depth: number): void {
  if (values.length < MINIMUM_VALUES || depth >= 16) return;
  const candidate = bestChange(values);
  if (!candidate || candidate.pvalue >= SIGNIFICANCE_LEVEL) return;
  output.push({ ...candidate, index: candidate.index + offset });
  if (candidate.type === "spike" || candidate.type === "dip") return;
  detectSegment(values.slice(0, candidate.index), offset, output, depth + 1);
  detectSegment(values.slice(candidate.index), offset + candidate.index, output, depth + 1);
}

export function detectEsqlChangePoints(input: readonly number[]): EsqlChangePointDetection[] {
  const values = input.slice(0, MAXIMUM_VALUES).filter(Number.isFinite);
  if (values.length < MINIMUM_VALUES) return [];
  const output: EsqlChangePointDetection[] = [];
  detectSegment(values, 0, output, 0);
  return output.sort((left, right) => left.index - right.index);
}
