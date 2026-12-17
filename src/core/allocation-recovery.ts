import { badRequest } from "./errors.js";

export const NODE_CONCURRENT_RECOVERIES_SETTING = "cluster.routing.allocation.node_concurrent_recoveries";
export const NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING = "cluster.routing.allocation.node_concurrent_incoming_recoveries";
export const NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING = "cluster.routing.allocation.node_concurrent_outgoing_recoveries";
export const NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING = "cluster.routing.allocation.node_initial_primaries_recoveries";

export const ALLOCATION_RECOVERY_DEFAULTS: Record<string, number> = {
  [NODE_CONCURRENT_RECOVERIES_SETTING]: 2,
  [NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING]: 4,
};

export interface AllocationRecoveryLimits {
  initialPrimaries: number;
  incoming: number;
  outgoing: number;
}

function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) {
      Object.assign(flattened, flattenSettings(entry as Record<string, unknown>, path));
    } else {
      flattened[path] = entry;
    }
  }
  return flattened;
}

function recoveryLimit(value: unknown, setting: string): number {
  const limit = typeof value === "number" ? value
    : typeof value === "string" && /^\d+$/.test(value.trim()) ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw badRequest(`[${setting}] must be an integer greater than or equal to [0]`);
  }
  return limit;
}

export function validateAllocationRecoveryLimit(value: unknown, setting: string): number {
  if (![NODE_CONCURRENT_RECOVERIES_SETTING, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
    NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING, NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING].includes(setting)) {
    throw badRequest(`unknown allocation recovery setting [${setting}]`);
  }
  return recoveryLimit(value, setting);
}

export function allocationRecoveryLimits(settings: Record<string, unknown> = {}): AllocationRecoveryLimits {
  const values = flattenSettings(settings);
  const concurrent = recoveryLimit(
    values[NODE_CONCURRENT_RECOVERIES_SETTING] ?? ALLOCATION_RECOVERY_DEFAULTS[NODE_CONCURRENT_RECOVERIES_SETTING],
    NODE_CONCURRENT_RECOVERIES_SETTING,
  );
  return {
    initialPrimaries: recoveryLimit(
      values[NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING] ?? ALLOCATION_RECOVERY_DEFAULTS[NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING],
      NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING,
    ),
    incoming: recoveryLimit(values[NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING] ?? concurrent, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING),
    outgoing: recoveryLimit(values[NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING] ?? concurrent, NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING),
  };
}

export function recoveryLimitAllows(limit: number, active: number): boolean {
  return active < limit;
}
