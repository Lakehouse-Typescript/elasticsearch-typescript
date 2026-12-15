import { badRequest } from "./errors.js";
import { compileLuceneRegex } from "./lucene-regex.js";

const multivalueFunctions = new Set([
  "MV_APPEND",
  "MV_AVG",
  "MV_CONCAT",
  "MV_CONTAINS",
  "MV_COUNT",
  "MV_DEDUPE",
  "MV_DIFFERENCE",
  "MV_FIRST",
  "MV_GREATER",
  "MV_IN_RANGE",
  "MV_INTERSECTION",
  "MV_INTERSECTS",
  "MV_LAST",
  "MV_LESS",
  "MV_LIKE",
  "MV_MAX",
  "MV_MEDIAN",
  "MV_MEDIAN_ABSOLUTE_DEVIATION",
  "MV_MIN",
  "MV_PERCENTILE",
  "MV_PSERIES_WEIGHTED_SUM",
  "MV_RLIKE",
  "MV_SLICE",
  "MV_SORT",
  "MV_SUM",
  "MV_UNION",
  "MV_ZIP",
]);

export function isEsqlMultivalueFunction(name: string): boolean {
  return multivalueFunctions.has(name.toUpperCase());
}

function valuesOf(value: unknown): unknown[] {
  if (value === null || value === undefined) return [];
  return Array.isArray(value) ? value.filter((item) => item !== null && item !== undefined) : [value];
}

function hasValue(value: unknown): boolean {
  return value !== null && value !== undefined && (!Array.isArray(value) || value.some((item) => item !== null && item !== undefined));
}

function outputValues(values: unknown[]): unknown {
  if (values.length === 0) return null;
  return values.length === 1 ? values[0] : values;
}

function compareValues(left: unknown, right: unknown): number {
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  if (typeof left === "string" && typeof right === "string") return Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
  if (left === right) return 0;
  return String(left).localeCompare(String(right));
}

function equalityKey(value: unknown): string {
  if (value === null) return "null";
  if (typeof value === "number") return `number:${Object.is(value, -0) ? "0" : String(value)}`;
  if (typeof value === "string") return `string:${value}`;
  if (typeof value === "boolean") return `boolean:${value}`;
  return `${typeof value}:${JSON.stringify(value)}`;
}

function optionsFrom(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return {};
  return value as Record<string, unknown>;
}

function requireNumericValues(name: string, values: unknown[]): number[] {
  if (values.some((value) => typeof value !== "number")) throw badRequest(`ES|QL ${name} requires numeric values`);
  return values as number[];
}

function requireStringValues(name: string, values: unknown[]): string[] {
  if (values.some((value) => typeof value !== "string")) throw badRequest(`ES|QL ${name} requires string values`);
  return values as string[];
}

function requireSameValueTypes(name: string, ...groups: unknown[][]): void {
  const types = groups.flat().map((value) => typeof value);
  if (types.some((type) => type !== types[0])) throw badRequest(`ES|QL ${name} requires matching input types`);
}

function compensatedSum(values: number[]): number {
  let sum = 0;
  let compensation = 0;
  for (const value of values) {
    const adjusted = value - compensation;
    const next = sum + adjusted;
    compensation = next - sum - adjusted;
    sum = next;
  }
  return sum;
}

function percentile(values: number[], requested: number): number | null {
  if (!Number.isFinite(requested) || requested < 0 || requested > 100 || values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  if (sorted.length === 1) return sorted[0]!;
  const index = requested / 100 * (sorted.length - 1);
  const lowerIndex = Math.floor(index);
  const fraction = index - lowerIndex;
  const lower = sorted[lowerIndex]!;
  const upper = sorted[Math.min(lowerIndex + 1, sorted.length - 1)]!;
  if (sorted.every(Number.isInteger)) return lower + Math.trunc(fraction * (upper - lower));
  const interpolated = (1 - fraction) * lower + fraction * upper;
  return Math.max(lower, Math.min(upper, interpolated));
}

function median(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  if (sorted.length % 2 === 1) return sorted[middle]!;
  const lower = sorted[middle - 1]!;
  const upper = sorted[middle]!;
  return sorted.every(Number.isInteger) ? Math.floor((lower + upper) / 2) : (lower + upper) / 2;
}

function likePattern(pattern: string): RegExp {
  let source = "";
  for (let index = 0; index < pattern.length; index += 1) {
    const character = pattern[index]!;
    if (character === "\\" && index + 1 < pattern.length) {
      source += pattern[++index]!.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    } else if (character === "*") source += ".*";
    else if (character === "?") source += ".";
    else source += character.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }
  return new RegExp(`^(?:${source})$`, "s");
}

const patternCache = new Map<string, { test(value: string): boolean }>();

function multivaluePattern(name: string, pattern: string): { test(value: string): boolean } {
  const upper = name.toUpperCase();
  const key = `${upper}\u0000${pattern}`;
  const cached = patternCache.get(key);
  if (cached) return cached;
  const compiled = upper === "MV_LIKE"
    ? likePattern(pattern)
    : compileLuceneRegex(pattern, new Set(["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"]), 10_000, 1_048_576);
  if (patternCache.size >= 128) patternCache.delete(patternCache.keys().next().value!);
  patternCache.set(key, compiled);
  return compiled;
}

export function validateEsqlMultivaluePattern(name: string, pattern: string): void {
  try {
    multivaluePattern(name, pattern);
  } catch {
    throw badRequest(`ES|QL ${name.toUpperCase()} received an invalid pattern [${pattern}]`);
  }
}

function rangeOption(options: Record<string, unknown>, name: string, fallback: boolean): boolean {
  const value = options[name];
  return typeof value === "boolean" ? value : fallback;
}

export function evaluateEsqlMultivalueCall(name: string, args: unknown[]): unknown {
  const upper = name.toUpperCase();
  const [first, second, third, fourth] = args;
  const firstValues = valuesOf(first);
  const secondValues = valuesOf(second);

  switch (upper) {
    case "MV_APPEND":
      requireSameValueTypes(upper, firstValues, secondValues);
      return hasValue(first) && hasValue(second) ? outputValues([...firstValues, ...secondValues]) : null;
    case "MV_AVG": {
      const numbers = requireNumericValues(upper, firstValues);
      if (numbers.length === 0) return null;
      return compensatedSum(numbers) / numbers.length;
    }
    case "MV_CONCAT":
      if (!hasValue(first) || second == null) return null;
      if (typeof second !== "string") throw badRequest("ES|QL MV_CONCAT delimiter must be a string");
      return requireStringValues(upper, firstValues).join(second);
    case "MV_CONTAINS": {
      requireSameValueTypes(upper, firstValues, secondValues);
      const available = new Set(firstValues.map(equalityKey));
      return secondValues.every((value) => available.has(equalityKey(value)));
    }
    case "MV_COUNT":
      return hasValue(first) ? firstValues.length : null;
    case "MV_DEDUPE": {
      if (!hasValue(first)) return null;
      const seen = new Set<string>();
      return outputValues(firstValues.filter((value) => {
        const key = equalityKey(value);
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      }));
    }
    case "MV_DIFFERENCE": {
      if (!hasValue(first)) return null;
      requireSameValueTypes(upper, firstValues, secondValues);
      const excluded = new Set(secondValues.map(equalityKey));
      return outputValues(firstValues.filter((value) => !excluded.has(equalityKey(value))));
    }
    case "MV_FIRST":
      return firstValues[0] ?? null;
    case "MV_GREATER":
    case "MV_LESS": {
      if (firstValues.length === 0 || secondValues.length !== 1) return false;
      requireSameValueTypes(upper, firstValues, secondValues);
      const options = optionsFrom(third);
      const inclusive = options.include_bound === true;
      return firstValues.some((value) => {
        const compared = compareValues(value, secondValues[0]);
        return upper === "MV_GREATER" ? (inclusive ? compared >= 0 : compared > 0) : (inclusive ? compared <= 0 : compared < 0);
      });
    }
    case "MV_IN_RANGE": {
      const lowerValues = secondValues;
      const upperValues = valuesOf(third);
      if (firstValues.length === 0 || lowerValues.length !== 1 || upperValues.length !== 1) return false;
      requireSameValueTypes(upper, firstValues, lowerValues, upperValues);
      const options = optionsFrom(fourth);
      const includeLower = rangeOption(options, "include_lower", true);
      const includeUpper = rangeOption(options, "include_upper", true);
      return firstValues.some((value) => {
        const lowerComparison = compareValues(value, lowerValues[0]);
        const upperComparison = compareValues(value, upperValues[0]);
        return (includeLower ? lowerComparison >= 0 : lowerComparison > 0)
          && (includeUpper ? upperComparison <= 0 : upperComparison < 0);
      });
    }
    case "MV_INTERSECTION": {
      if (!hasValue(first) || !hasValue(second)) return null;
      requireSameValueTypes(upper, firstValues, secondValues);
      const right = new Set(secondValues.map(equalityKey));
      const seen = new Set<string>();
      return outputValues(firstValues.filter((value) => {
        const key = equalityKey(value);
        if (!right.has(key) || seen.has(key)) return false;
        seen.add(key);
        return true;
      }));
    }
    case "MV_INTERSECTS": {
      requireSameValueTypes(upper, firstValues, secondValues);
      const right = new Set(secondValues.map(equalityKey));
      return firstValues.some((value) => right.has(equalityKey(value)));
    }
    case "MV_LAST":
      return firstValues.at(-1) ?? null;
    case "MV_LIKE":
    case "MV_RLIKE": {
      if (second == null) return null;
      if (typeof second !== "string") throw badRequest(`ES|QL ${upper} pattern must be a string`);
      requireStringValues(upper, firstValues);
      validateEsqlMultivaluePattern(upper, second);
      if (!hasValue(first)) return null;
      const matcher = multivaluePattern(upper, second);
      return firstValues.some((value) => matcher.test(String(value)));
    }
    case "MV_MAX":
      requireSameValueTypes(upper, firstValues);
      return firstValues.length === 0 ? null : firstValues.reduce((current, value) => compareValues(current, value) >= 0 ? current : value);
    case "MV_MEDIAN": {
      return median(requireNumericValues(upper, firstValues));
    }
    case "MV_MEDIAN_ABSOLUTE_DEVIATION": {
      const numbers = requireNumericValues(upper, firstValues);
      const center = median(numbers);
      return center === null ? null : median(numbers.map((value) => Math.abs(value - center)));
    }
    case "MV_MIN":
      requireSameValueTypes(upper, firstValues);
      return firstValues.length === 0 ? null : firstValues.reduce((current, value) => compareValues(current, value) <= 0 ? current : value);
    case "MV_PERCENTILE": {
      if (first == null || second == null) return null;
      if (typeof second !== "number") throw badRequest("ES|QL MV_PERCENTILE percentile must be numeric");
      return percentile(requireNumericValues(upper, firstValues), second);
    }
    case "MV_PSERIES_WEIGHTED_SUM": {
      if (!hasValue(first) || second == null) return null;
      if (typeof second !== "number") throw badRequest("ES|QL MV_PSERIES_WEIGHTED_SUM p must be numeric");
      const numbers = requireNumericValues(upper, firstValues);
      const sum = compensatedSum(numbers.map((value, index) => value / (index + 1) ** second));
      return Number.isFinite(sum) ? sum : null;
    }
    case "MV_SLICE": {
      if (first == null || second == null || (args.length > 2 && third == null)) return null;
      if (typeof second !== "number" || (args.length > 2 && typeof third !== "number")) {
        throw badRequest("ES|QL MV_SLICE indexes must be integers");
      }
      if (!Number.isInteger(second) || (args.length > 2 && !Number.isInteger(third))) {
        throw badRequest("ES|QL MV_SLICE indexes must be integers");
      }
      const start = Math.trunc(second);
      const end = args.length > 2 ? Math.trunc(third as number) : start;
      if (!Number.isFinite(start) || !Number.isFinite(end)) throw badRequest("ES|QL MV_SLICE indexes must be finite integers");
      if (start > end) throw badRequest("ES|QL MV_SLICE start offset cannot be greater than end offset");
      if (start < 0 && end >= 0) throw badRequest("ES|QL MV_SLICE start and end offsets must have the same sign");
      const length = firstValues.length;
      const normalizedStart = start < 0 ? Math.max(0, length + start) : Math.min(length, start);
      const normalizedEnd = end < 0 ? Math.min(length - 1, length + end) : Math.min(length - 1, end);
      return outputValues(normalizedStart > normalizedEnd ? [] : firstValues.slice(normalizedStart, normalizedEnd + 1));
    }
    case "MV_SORT": {
      if (!hasValue(first)) return null;
      requireSameValueTypes(upper, firstValues);
      if (args.length > 1 && typeof second !== "string") throw badRequest("ES|QL MV_SORT order must be a string");
      const order = args.length < 2 ? "ASC" : String(second).toUpperCase();
      if (order !== "ASC" && order !== "DESC") throw badRequest(`ES|QL MV_SORT order must be ASC or DESC, received [${order}]`);
      const sorted = [...firstValues].sort(compareValues);
      if (order === "DESC") sorted.reverse();
      return outputValues(sorted);
    }
    case "MV_SUM": {
      const numbers = requireNumericValues(upper, firstValues);
      if (numbers.length === 0) return null;
      return compensatedSum(numbers);
    }
    case "MV_UNION": {
      requireSameValueTypes(upper, firstValues, secondValues);
      const unique = new Map<string, unknown>();
      for (const value of [...firstValues, ...secondValues]) unique.set(equalityKey(value), value);
      return outputValues([...unique.values()]);
    }
    case "MV_ZIP": {
      if (args.length > 2 && third == null) return null;
      requireStringValues(upper, firstValues);
      requireStringValues(upper, secondValues);
      if (args.length > 2 && typeof third !== "string") throw badRequest("ES|QL MV_ZIP delimiter must be a string");
      const delimiter = args.length > 2 ? String(third) : ",";
      const left = firstValues.map(String);
      const right = secondValues.map(String);
      if (left.length === 0 && right.length === 0) return null;
      if (left.length === 0) return outputValues(right);
      if (right.length === 0) return outputValues(left);
      const zipped = Array.from({ length: Math.max(left.length, right.length) }, (_, index) =>
        left[index] === undefined ? right[index]! : right[index] === undefined ? left[index]! : `${left[index]}${delimiter}${right[index]}`);
      return outputValues(zipped);
    }
    default:
      throw badRequest(`ES|QL multivalue function [${name}] is not supported`);
  }
}
