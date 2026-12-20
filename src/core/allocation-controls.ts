import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata, ShardAllocationAssignment } from "./types.js";
import { INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING, validateNodeLeftAllocationDelay } from "./allocation-delay.js";

export type AllocationEnableMode = "all" | "primaries" | "new_primaries" | "none";
export type RebalanceEnableMode = "all" | "primaries" | "replicas" | "none";
export type AllowRebalanceMode = "always" | "indices_primaries_active" | "indices_all_active";
export type ShardLimitDecisionMode = "allocate" | "remain";

export interface AllocationControlDecision {
  decider: "enable" | "shards_limit" | "max_retry";
  decision: "YES" | "NO";
  explanation: string;
  setting?: string;
}

export const CLUSTER_ALLOCATION_ENABLE_SETTING = "cluster.routing.allocation.enable";
export const INDEX_ALLOCATION_ENABLE_SETTING = "index.routing.allocation.enable";
export const CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING = "cluster.routing.allocation.total_shards_per_node";
export const INDEX_TOTAL_SHARDS_PER_NODE_SETTING = "index.routing.allocation.total_shards_per_node";
export const INDEX_PRIORITY_SETTING = "index.priority";
export const DEFAULT_INDEX_PRIORITY = 1;
export const INDEX_ALLOCATION_MAX_RETRIES_SETTING = "index.allocation.max_retries";
export const DEFAULT_INDEX_ALLOCATION_MAX_RETRIES = 5;
export const CLUSTER_REBALANCE_ENABLE_SETTING = "cluster.routing.rebalance.enable";
export const INDEX_REBALANCE_ENABLE_SETTING = "index.routing.rebalance.enable";
export const CLUSTER_ALLOW_REBALANCE_SETTING = "cluster.routing.allocation.allow_rebalance";

const ALLOCATION_ENABLE_MODES = ["all", "primaries", "new_primaries", "none"] as const;
const REBALANCE_ENABLE_MODES = ["all", "primaries", "replicas", "none"] as const;
const ALLOW_REBALANCE_MODES = ["always", "indices_primaries_active", "indices_all_active"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (isRecord(entry)) Object.assign(result, flattenSettings(entry, path));
    else result[path] = entry;
  }
  return result;
}

function settingValue(settings: Record<string, unknown>, name: string): unknown {
  const flattened = flattenSettings(settings);
  if (Object.hasOwn(flattened, name)) return flattened[name];
  const unprefixed = name.startsWith("index.") ? name.slice("index.".length) : name;
  return flattened[unprefixed];
}

function allocationEnableMode(value: unknown): AllocationEnableMode {
  return typeof value === "string" && ALLOCATION_ENABLE_MODES.includes(value.toLowerCase() as AllocationEnableMode)
    ? value.toLowerCase() as AllocationEnableMode
    : "all";
}

function shardLimit(value: unknown): number {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value === "string" && /^-?\d+$/.test(value)) return Number(value);
  return -1;
}

function parseIndexPriorityValue(value: unknown): number | undefined {
  const priority = typeof value === "number" ? value
    : typeof value === "string" && /^-?\d+$/.test(value.trim()) ? Number(value) : Number.NaN;
  return Number.isSafeInteger(priority) ? priority : undefined;
}

export function validateIndexPriorityValue(value: unknown, setting = INDEX_PRIORITY_SETTING): number {
  const priority = parseIndexPriorityValue(value);
  if (priority === undefined) throw badRequest(`[${setting}] must be an integer`);
  return priority;
}

export function indexRecoveryPriority(metadata: IndexMetadata): number {
  const value = settingValue(metadata.settings, INDEX_PRIORITY_SETTING);
  return value === undefined || value === null
    ? DEFAULT_INDEX_PRIORITY
    : parseIndexPriorityValue(value) ?? DEFAULT_INDEX_PRIORITY;
}

function effectiveAllocationMode(metadata: IndexMetadata, clusterSettings: Record<string, unknown>): {
  mode: AllocationEnableMode;
  setting: string;
} {
  const indexMode = settingValue(metadata.settings, INDEX_ALLOCATION_ENABLE_SETTING);
  if (indexMode !== undefined) return { mode: allocationEnableMode(indexMode), setting: INDEX_ALLOCATION_ENABLE_SETTING };
  return {
    mode: allocationEnableMode(settingValue(clusterSettings, CLUSTER_ALLOCATION_ENABLE_SETTING)),
    setting: CLUSTER_ALLOCATION_ENABLE_SETTING,
  };
}

export function allocationEnableDecision(
  metadata: IndexMetadata,
  primary: boolean,
  unassignedReason: string | undefined,
  clusterSettings: Record<string, unknown> = {},
  ignoreDisable = false,
): AllocationControlDecision {
  if (ignoreDisable) {
    return {
      decider: "enable",
      decision: "YES",
      explanation: "manual reroute commands ignore allocation enable settings",
    };
  }

  const { mode, setting } = effectiveAllocationMode(metadata, clusterSettings);
  const allowed = mode === "all"
    || mode === "primaries" && primary
    || mode === "new_primaries" && primary && unassignedReason === "INDEX_CREATED";
  const description = mode === "all"
    ? "all shard allocations are allowed"
    : mode === "none"
      ? "no shard allocations are allowed"
      : mode === "primaries"
        ? primary ? "primary allocations are allowed" : "replica allocations are forbidden"
        : primary && unassignedReason === "INDEX_CREATED"
          ? "new primary allocations are allowed"
          : "only new primary allocations are allowed";
  return {
    decider: "enable",
    decision: allowed ? "YES" : "NO",
    setting,
    explanation: allowed ? description : `${description} due to [${setting}=${mode}]`,
  };
}

function rebalanceEnableMode(value: unknown): RebalanceEnableMode {
  return typeof value === "string" && REBALANCE_ENABLE_MODES.includes(value.toLowerCase() as RebalanceEnableMode)
    ? value.toLowerCase() as RebalanceEnableMode
    : "all";
}

export function allocationRebalanceDecision(
  metadata: IndexMetadata,
  primary: boolean,
  clusterSettings: Record<string, unknown> = {},
): AllocationControlDecision {
  const indexMode = settingValue(metadata.settings, INDEX_REBALANCE_ENABLE_SETTING);
  const mode = rebalanceEnableMode(indexMode ?? settingValue(clusterSettings, CLUSTER_REBALANCE_ENABLE_SETTING));
  const setting = indexMode === undefined ? CLUSTER_REBALANCE_ENABLE_SETTING : INDEX_REBALANCE_ENABLE_SETTING;
  const allowed = mode === "all"
    || mode === "primaries" && primary
    || mode === "replicas" && !primary;
  const explanation = mode === "all"
    ? "all shard rebalancing is allowed"
    : mode === "none"
      ? "no shard rebalancing is allowed"
      : mode === "primaries"
        ? primary ? "primary shard rebalancing is allowed" : "replica shard rebalancing is forbidden"
        : primary ? "primary shard rebalancing is forbidden" : "replica shard rebalancing is allowed";
  return {
    decider: "enable",
    decision: allowed ? "YES" : "NO",
    setting,
    explanation: allowed ? explanation : `${explanation} due to [${setting}=${mode}]`,
  };
}

export function allocationClusterRebalanceDecision(
  indices: IndexMetadata[],
  clusterSettings: Record<string, unknown> = {},
): AllocationControlDecision {
  const clusterMode = rebalanceEnableMode(settingValue(clusterSettings, CLUSTER_REBALANCE_ENABLE_SETTING));
  if (clusterMode !== "none") {
    return {
      decider: "enable",
      decision: "YES",
      setting: CLUSTER_REBALANCE_ENABLE_SETTING,
      explanation: "cluster rebalancing is enabled",
    };
  }
  const indexOverrideAllowsRebalance = indices.some((metadata) => {
    const indexMode = settingValue(metadata.settings, INDEX_REBALANCE_ENABLE_SETTING);
    return indexMode !== undefined && rebalanceEnableMode(indexMode) !== "none";
  });
  return {
    decider: "enable",
    decision: indexOverrideAllowsRebalance ? "YES" : "NO",
    setting: CLUSTER_REBALANCE_ENABLE_SETTING,
    explanation: indexOverrideAllowsRebalance
      ? "rebalancing is permitted on one or more indices"
      : "no shard rebalancing is allowed due to [cluster.routing.rebalance.enable=none]",
  };
}

export function allocationAllowRebalanceDecision(
  clusterSettings: Record<string, unknown>,
  conditions: { allPrimaryShardsActive: boolean; allShardsActive: boolean },
): AllocationControlDecision {
  const flattened = flattenSettings(clusterSettings);
  const value = flattened[CLUSTER_ALLOW_REBALANCE_SETTING] ?? flattened["routing.allocation.allow_rebalance"];
  const mode = typeof value === "string" && ALLOW_REBALANCE_MODES.includes(value.toLowerCase() as AllowRebalanceMode)
    ? value.toLowerCase() as AllowRebalanceMode
    : "indices_all_active";
  const allowed = mode === "always"
    || mode === "indices_primaries_active" && conditions.allPrimaryShardsActive
    || mode === "indices_all_active" && conditions.allShardsActive;
  const explanation = mode === "always"
    ? "rebalancing is always allowed"
    : mode === "indices_primaries_active"
      ? conditions.allPrimaryShardsActive
        ? "all primary shards are active"
        : "rebalancing is not allowed until all primary shards are active"
      : conditions.allShardsActive
        ? "all shards are active"
        : "rebalancing is not allowed until all shards are active";
  return {
    decider: "enable",
    decision: allowed ? "YES" : "NO",
    setting: CLUSTER_ALLOW_REBALANCE_SETTING,
    explanation: allowed ? explanation : `${explanation} due to [${CLUSTER_ALLOW_REBALANCE_SETTING}=${mode}]`,
  };
}

export function allocationShardLimitAllowsCounts(
  metadata: IndexMetadata,
  clusterSettings: Record<string, unknown>,
  nodeShardCount: number,
  nodeIndexShardCount: number,
): boolean {
  const clusterLimit = shardLimit(settingValue(clusterSettings, CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING));
  const indexLimit = shardLimit(settingValue(metadata.settings, INDEX_TOTAL_SHARDS_PER_NODE_SETTING));
  return (clusterLimit <= 0 || nodeShardCount < clusterLimit)
    && (indexLimit <= 0 || nodeIndexShardCount < indexLimit);
}

export function allocationShardLimitDecision(
  metadata: IndexMetadata,
  node: ClusterNodeInfo,
  assignments: ShardAllocationAssignment[],
  clusterSettings: Record<string, unknown> = {},
  mode: ShardLimitDecisionMode = "allocate",
): AllocationControlDecision {
  const nodeAssignments = assignments.filter((assignment) => assignment.state === "STARTED" && assignment.nodeId === node.id);
  const nodeShardCount = nodeAssignments.length;
  const nodeIndexShardCount = nodeAssignments.filter((assignment) => assignment.index === metadata.name).length;
  const clusterLimit = shardLimit(settingValue(clusterSettings, CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING));
  const indexLimit = shardLimit(settingValue(metadata.settings, INDEX_TOTAL_SHARDS_PER_NODE_SETTING));
  const exceedsLimit = mode === "allocate" ? (count: number, limit: number) => count >= limit : (count: number, limit: number) => count > limit;

  if (clusterLimit > 0 && exceedsLimit(nodeShardCount, clusterLimit)) {
    return {
      decider: "shards_limit",
      decision: "NO",
      setting: CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING,
      explanation: `node [${node.name}] has [${nodeShardCount}] shards, over the cluster per-node limit [${clusterLimit}]`,
    };
  }
  if (indexLimit > 0 && exceedsLimit(nodeIndexShardCount, indexLimit)) {
    return {
      decider: "shards_limit",
      decision: "NO",
      setting: INDEX_TOTAL_SHARDS_PER_NODE_SETTING,
      explanation: `node [${node.name}] has [${nodeIndexShardCount}] shards for index [${metadata.name}], over the per-index node limit [${indexLimit}]`,
    };
  }
  return {
    decider: "shards_limit",
    decision: "YES",
    explanation: `node [${node.name}] is within the cluster per-node limit [${clusterLimit}] and index per-node limit [${indexLimit}]`,
  };
}

export function indexAllocationMaxRetries(metadata: IndexMetadata): number {
  const value = settingValue(metadata.settings, INDEX_ALLOCATION_MAX_RETRIES_SETTING);
  if (value === undefined) return DEFAULT_INDEX_ALLOCATION_MAX_RETRIES;
  return validateIndexAllocationMaxRetriesValue(value, INDEX_ALLOCATION_MAX_RETRIES_SETTING);
}

export function allocationMaxRetryDecision(
  metadata: IndexMetadata,
  assignment: Pick<ShardAllocationAssignment, "failedAttempts">,
): AllocationControlDecision {
  const failedAttempts = assignment.failedAttempts ?? 0;
  const maxRetries = indexAllocationMaxRetries(metadata);
  const blocked = failedAttempts > 0 && failedAttempts >= maxRetries;
  return {
    decider: "max_retry",
    decision: blocked ? "NO" : "YES",
    setting: INDEX_ALLOCATION_MAX_RETRIES_SETTING,
    explanation: blocked
      ? `shard has exceeded the maximum number of retries [${maxRetries}] on failed allocation attempts - manually call [POST /_cluster/reroute?retry_failed] to retry`
      : failedAttempts > 0
        ? `shard has failed allocating [${failedAttempts}] times but [${maxRetries}] retries are allowed`
        : "shard has no previous failures",
  };
}

export function resetAllocationFailures(assignment: ShardAllocationAssignment): ShardAllocationAssignment {
  if ((assignment.failedAttempts ?? 0) <= 0) return { ...assignment };
  return {
    ...assignment,
    unassignedReason: "MANUAL_ALLOCATION",
    failedAttempts: 0,
    failedNodeIds: [],
  };
}

export function validateAllocationEnableValue(value: unknown, setting: string): void {
  if (typeof value !== "string" || !ALLOCATION_ENABLE_MODES.includes(value.toLowerCase() as AllocationEnableMode)) {
    throw badRequest(`[${setting}] must be one of [all, primaries, new_primaries, none]`);
  }
}

export function validateRebalanceEnableValue(value: unknown, setting: string): string {
  if (typeof value !== "string" || !REBALANCE_ENABLE_MODES.includes(value.toLowerCase() as RebalanceEnableMode)) {
    throw badRequest(`[${setting}] must be one of [all, primaries, replicas, none]`);
  }
  return value.toLowerCase();
}

export function validateAllowRebalanceValue(value: unknown, setting: string): string {
  if (typeof value !== "string" || !ALLOW_REBALANCE_MODES.includes(value.toLowerCase() as AllowRebalanceMode)) {
    throw badRequest(`[${setting}] must be one of [always, indices_primaries_active, indices_all_active]`);
  }
  return value.toLowerCase();
}

export function validateTotalShardsPerNodeValue(value: unknown, setting: string): number {
  const limit = typeof value === "number" ? value
    : typeof value === "string" && /^-?\d+$/.test(value) ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(limit) || limit < -1) {
    throw badRequest(`[${setting}] must be an integer greater than or equal to [-1]`);
  }
  return limit;
}

export function validateIndexAllocationMaxRetriesValue(value: unknown, setting = INDEX_ALLOCATION_MAX_RETRIES_SETTING): number {
  const limit = typeof value === "number" ? value
    : typeof value === "string" && /^\d+$/.test(value.trim()) ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw badRequest(`[${setting}] must be an integer greater than or equal to [0]`);
  }
  return limit;
}

export function validateIndexAllocationControlSettings(settings: Record<string, unknown>): void {
  for (const [name, value] of Object.entries(flattenSettings(settings))) {
    const normalized = name.startsWith("index.") ? name : `index.${name}`;
    if (value === null) continue;
    if (normalized === INDEX_ALLOCATION_ENABLE_SETTING) validateAllocationEnableValue(value, normalized);
    if (normalized === INDEX_TOTAL_SHARDS_PER_NODE_SETTING) validateTotalShardsPerNodeValue(value, normalized);
    if (normalized === INDEX_PRIORITY_SETTING) validateIndexPriorityValue(value, normalized);
    if (normalized === INDEX_ALLOCATION_MAX_RETRIES_SETTING) validateIndexAllocationMaxRetriesValue(value, normalized);
    if (normalized === INDEX_REBALANCE_ENABLE_SETTING) validateRebalanceEnableValue(value, normalized);
    if (normalized === INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING) validateNodeLeftAllocationDelay(value, normalized);
  }
}
