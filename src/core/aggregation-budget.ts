import { ApiError } from "./errors.js";

export const DEFAULT_MAX_BUCKETS = 65_536;
const MAX_AGGREGATION_DEPTH = 64;

export function validateAggregationDepth(definitions: Record<string, unknown>): void {
  const pending = [{ definitions, depth: 1 }];
  const visited = new WeakMap<object, number>();
  while (pending.length) {
    const current = pending.pop()!;
    if (current.depth > MAX_AGGREGATION_DEPTH) {
      throw new ApiError(400, "illegal_argument_exception", "Aggregation nesting exceeds [64] levels");
    }
    if ((visited.get(current.definitions) ?? 0) >= current.depth) continue;
    visited.set(current.definitions, current.depth);
    for (const value of Object.values(current.definitions)) {
      if (!value || typeof value !== "object" || Array.isArray(value)) continue;
      const definition = value as Record<string, unknown>;
      const children = definition.aggs ?? definition.aggregations;
      if (children && typeof children === "object" && !Array.isArray(children)) {
        pending.push({ definitions: children as Record<string, unknown>, depth: current.depth + 1 });
      }
    }
  }
}

export function searchMaxBuckets(value: unknown): number {
  if (value === undefined || value === null) return DEFAULT_MAX_BUCKETS;
  const limit = typeof value === "number" ? value : typeof value === "string" && value.trim() ? Number(value) : NaN;
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw new ApiError(400, "illegal_argument_exception", "[search.max_buckets] must be a non-negative integer");
  }
  return limit;
}

export class AggregationBucketBudget {
  private used = 0;
  constructor(readonly limit: number = DEFAULT_MAX_BUCKETS) {
    if (!Number.isSafeInteger(limit) || limit < 0) {
      throw new ApiError(400, "illegal_argument_exception", "[search.max_buckets] must be a non-negative integer");
    }
  }

  ensure(count: number): void {
    this.check(count, this.limit - this.used);
  }

  ensureRange(count: number): void {
    this.check(count, this.limit);
  }

  private check(count: number, remaining: number): void {
    if (!Number.isSafeInteger(count) || count < 0 || count > remaining) {
      throw new ApiError(400, "too_many_buckets_exception",
        "Trying to create too many buckets. Must be less than or equal to: [" + this.limit + "]");
    }
  }

  consume(count = 1): void {
    this.ensure(count);
    this.used += count;
  }
}
