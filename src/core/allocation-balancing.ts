import { badRequest } from "./errors.js";

export const BALANCE_SHARD_SETTING = "cluster.routing.allocation.balance.shard";
export const BALANCE_INDEX_SETTING = "cluster.routing.allocation.balance.index";
export const BALANCE_WRITE_LOAD_SETTING = "cluster.routing.allocation.balance.write_load";
export const BALANCE_DISK_USAGE_SETTING = "cluster.routing.allocation.balance.disk_usage";
export const BALANCE_THRESHOLD_SETTING = "cluster.routing.allocation.balance.threshold";

export const BALANCE_CLUSTER_SETTING_DEFAULTS: Record<string, number> = {
  [BALANCE_SHARD_SETTING]: 0.45,
  [BALANCE_INDEX_SETTING]: 0.55,
  [BALANCE_WRITE_LOAD_SETTING]: 10,
  [BALANCE_DISK_USAGE_SETTING]: 2e-11,
  [BALANCE_THRESHOLD_SETTING]: 1,
};

export interface AllocationBalanceWeights {
  shard: number;
  index: number;
  writeLoad: number;
  diskUsage: number;
  threshold: number;
}

function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) {
      Object.assign(result, flattenSettings(entry as Record<string, unknown>, path));
    } else {
      result[path] = entry;
    }
  }
  return result;
}

function nonNegativeFactor(value: unknown, setting: string): number {
  const factor = typeof value === "number" ? value
    : typeof value === "string" && value.trim() !== "" ? Number(value)
      : Number.NaN;
  if (!Number.isFinite(factor) || factor < 0) throw badRequest(`[${setting}] must be a finite number greater than or equal to [0]`);
  return factor;
}

export function validateAllocationBalanceFactorValue(value: unknown, setting: string): number {
  if (![BALANCE_SHARD_SETTING, BALANCE_INDEX_SETTING, BALANCE_WRITE_LOAD_SETTING, BALANCE_DISK_USAGE_SETTING].includes(setting)) {
    throw badRequest(`unknown allocation balance setting [${setting}]`);
  }
  return nonNegativeFactor(value, setting);
}

export function validateAllocationBalanceThresholdValue(value: unknown, setting = BALANCE_THRESHOLD_SETTING): number {
  const threshold = nonNegativeFactor(value, setting);
  if (threshold < 1) throw badRequest(`[${setting}] must be greater than or equal to [1]`);
  return threshold;
}

export function allocationBalanceWeights(settings: Record<string, unknown> = {}): AllocationBalanceWeights {
  const values = flattenSettings(settings);
  const factors = {
    shard: nonNegativeFactor(values[BALANCE_SHARD_SETTING] ?? BALANCE_CLUSTER_SETTING_DEFAULTS[BALANCE_SHARD_SETTING], BALANCE_SHARD_SETTING),
    index: nonNegativeFactor(values[BALANCE_INDEX_SETTING] ?? BALANCE_CLUSTER_SETTING_DEFAULTS[BALANCE_INDEX_SETTING], BALANCE_INDEX_SETTING),
    writeLoad: nonNegativeFactor(values[BALANCE_WRITE_LOAD_SETTING] ?? BALANCE_CLUSTER_SETTING_DEFAULTS[BALANCE_WRITE_LOAD_SETTING], BALANCE_WRITE_LOAD_SETTING),
    diskUsage: nonNegativeFactor(values[BALANCE_DISK_USAGE_SETTING] ?? BALANCE_CLUSTER_SETTING_DEFAULTS[BALANCE_DISK_USAGE_SETTING], BALANCE_DISK_USAGE_SETTING),
    threshold: validateAllocationBalanceThresholdValue(values[BALANCE_THRESHOLD_SETTING] ?? BALANCE_CLUSTER_SETTING_DEFAULTS[BALANCE_THRESHOLD_SETTING]),
  };
  const sum = factors.shard + factors.index + factors.writeLoad + factors.diskUsage;
  if (!Number.isFinite(sum) || sum <= 0) throw badRequest("allocation balance factors must sum to a value greater than [0]");
  return {
    shard: factors.shard / sum,
    index: factors.index / sum,
    writeLoad: factors.writeLoad / sum,
    diskUsage: factors.diskUsage / sum,
    threshold: factors.threshold,
  };
}
