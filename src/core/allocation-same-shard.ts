import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata } from "./types.js";

export const SAME_SHARD_HOST_SETTING = "cluster.routing.allocation.same_shard.host";
export const SAME_SHARD_CLUSTER_SETTING_DEFAULTS: Record<string, boolean> = {
  [SAME_SHARD_HOST_SETTING]: false,
};

export interface SameShardHostDecision {
  decider: "same_shard";
  decision: "YES" | "NO";
  explanation: string;
  setting?: string;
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

function boolSetting(value: unknown): boolean {
  return value === true || value === "true";
}

function autoExpandToAllNodes(metadata: IndexMetadata): boolean {
  const settings = flattenSettings(metadata.settings);
  const value = settings["index.auto_expand_replicas"] ?? settings.auto_expand_replicas;
  return typeof value === "string" && /^\s*\d+\s*-\s*all\s*$/i.test(value);
}

export function allocationSameShardHostDecision(
  metadata: IndexMetadata,
  node: ClusterNodeInfo,
  copies: Array<{ state: "STARTED" | "UNASSIGNED"; node?: ClusterNodeInfo }>,
  clusterSettings: Record<string, unknown> = {},
): SameShardHostDecision {
  const settings = flattenSettings(clusterSettings);
  const enabled = boolSetting(settings[SAME_SHARD_HOST_SETTING] ?? SAME_SHARD_CLUSTER_SETTING_DEFAULTS[SAME_SHARD_HOST_SETTING]);
  const autoExpands = autoExpandToAllNodes(metadata);
  if (!enabled || autoExpands) {
    return {
      decider: "same_shard",
      decision: "YES",
      setting: SAME_SHARD_HOST_SETTING,
      explanation: autoExpands
        ? "same-host allocation is ignored for indices that auto-expand replicas to all data nodes"
        : "same-host allocation is disabled",
    };
  }
  const existingCopy = copies.find((copy) => copy.state === "STARTED"
    && copy.node !== undefined
    && copy.node.id !== node.id
    && copy.node.ip === node.ip);
  return existingCopy
    ? {
      decider: "same_shard",
      decision: "NO",
      setting: SAME_SHARD_HOST_SETTING,
      explanation: `cannot allocate to node [${node.name}] because a copy of this shard is already on node [${existingCopy.node!.name}] with the same host address [${node.ip}] and [${SAME_SHARD_HOST_SETTING}=true]`,
    }
    : {
      decider: "same_shard",
      decision: "YES",
      setting: SAME_SHARD_HOST_SETTING,
      explanation: `no other node on host address [${node.ip}] holds a copy of this shard`,
    };
}

export function validateSameShardHostValue(value: unknown, setting = SAME_SHARD_HOST_SETTING): boolean {
  if (typeof value === "boolean") return value;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest(`[${setting}] must be a boolean`);
}
