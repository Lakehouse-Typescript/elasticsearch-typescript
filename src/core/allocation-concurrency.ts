import { badRequest } from "./errors.js";

export const CLUSTER_CONCURRENT_REBALANCE_SETTING = "cluster.routing.allocation.cluster_concurrent_rebalance";
export const CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING = "cluster.routing.allocation.cluster_concurrent_frozen_rebalance";

export const ALLOCATION_CONCURRENCY_DEFAULTS: Record<string, number> = {
  [CLUSTER_CONCURRENT_REBALANCE_SETTING]: 2,
};

export interface AllocationRebalanceLimits {
  standard: number;
  frozen: number;
}

function flattenedSettings(settings: Record<string, unknown>): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  const visit = (value: Record<string, unknown>, prefix = ""): void => {
    for (const [key, entry] of Object.entries(value)) {
      const path = prefix ? `${prefix}.${key}` : key;
      if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) visit(entry as Record<string, unknown>, path);
      else flattened[path] = entry;
    }
  };
  visit(settings);
  return flattened;
}

function relocationLimit(value: unknown, setting: string): number {
  const limit = typeof value === "number" ? value
    : typeof value === "string" && /^-?\d+$/.test(value.trim()) ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(limit) || limit < -1) {
    throw badRequest(`[${setting}] must be an integer greater than or equal to [-1]`);
  }
  return limit;
}

export function validateAllocationRebalanceLimit(value: unknown, setting: string): number {
  if (setting !== CLUSTER_CONCURRENT_REBALANCE_SETTING && setting !== CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING) {
    throw badRequest(`unknown allocation concurrency setting [${setting}]`);
  }
  return relocationLimit(value, setting);
}

export function allocationRebalanceLimits(settings: Record<string, unknown> = {}): AllocationRebalanceLimits {
  const values = flattenedSettings(settings);
  const standard = relocationLimit(
    values[CLUSTER_CONCURRENT_REBALANCE_SETTING] ?? ALLOCATION_CONCURRENCY_DEFAULTS[CLUSTER_CONCURRENT_REBALANCE_SETTING],
    CLUSTER_CONCURRENT_REBALANCE_SETTING,
  );
  return {
    standard,
    frozen: relocationLimit(values[CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING] ?? standard, CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING),
  };
}
