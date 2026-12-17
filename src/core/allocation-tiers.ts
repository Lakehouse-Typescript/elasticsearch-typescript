import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata } from "./types.js";

export const INDEX_TIER_PREFERENCE_SETTING = "index.routing.allocation.include._tier_preference";

const DATA_TIERS = ["data_content", "data_hot", "data_warm", "data_cold", "data_frozen"] as const;
type DataTier = typeof DATA_TIERS[number];

export interface AllocationTierDecision {
  decider: "data_tier";
  decision: "YES" | "NO";
  explanation: string;
  tier_preference: string[];
}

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

function tiersForPreference(value: unknown): string[] {
  if (typeof value !== "string" || value.length === 0) return [];
  return value.split(",");
}

function hasDataTier(node: ClusterNodeInfo, tier: DataTier): boolean {
  return node.roles.includes("data") || node.roles.includes(tier);
}

function preferredAvailableTier(preference: string[], nodes: ClusterNodeInfo[]): DataTier | undefined {
  return preference.find((tier): tier is DataTier => DATA_TIERS.includes(tier as DataTier)
    && nodes.some((node) => hasDataTier(node, tier as DataTier)));
}

export function allocationTierDecisions(
  metadata: IndexMetadata,
  targetNode: ClusterNodeInfo,
  dataNodes: ClusterNodeInfo[],
): AllocationTierDecision[] {
  const preference = tiersForPreference(settingValue(metadata.settings, INDEX_TIER_PREFERENCE_SETTING));
  if (preference.length === 0) return [];

  const preferredTier = preferredAvailableTier(preference, dataNodes);
  const allowed = preferredTier !== undefined && hasDataTier(targetNode, preferredTier);
  return [{
    decider: "data_tier",
    decision: allowed ? "YES" : "NO",
    tier_preference: preference,
    explanation: allowed
      ? `node [${targetNode.name}] belongs to the preferred available data tier [${preferredTier}]`
      : preferredTier === undefined
        ? `none of the preferred data tiers [${preference.join(",")}] has an active data node`
        : `node [${targetNode.name}] is outside the preferred available data tier [${preferredTier}]`,
  }];
}

export function validateIndexTierPreferenceSettings(settings: Record<string, unknown>): void {
  for (const [name, value] of Object.entries(flattenSettings(settings))) {
    const normalized = name.startsWith("index.") ? name : `index.${name}`;
    if (normalized !== INDEX_TIER_PREFERENCE_SETTING) continue;
    if (value === null) continue;
    if (typeof value !== "string") throw badRequest(`[${INDEX_TIER_PREFERENCE_SETTING}] must be a string`);
    const preference = tiersForPreference(value);
    const invalidTier = preference.find((tier) => !DATA_TIERS.includes(tier as DataTier));
    if (invalidTier) {
      throw badRequest(`invalid tier names found in [${value}] allowed values are [${DATA_TIERS.join(", ")}]`);
    }

    const partialSnapshot = settingValue(settings, "index.store.type") === "searchable_snapshot"
      && settingValue(settings, "index.store.snapshot.partial") === true;
    if (partialSnapshot && (preference.length !== 1 || preference[0] !== "data_frozen")) {
      throw badRequest("only the [data_frozen] tier preference may be used for partial searchable snapshots");
    }
    if (!partialSnapshot && preference.includes("data_frozen")) {
      throw badRequest("[data_frozen] tier can only be used for partial searchable snapshots");
    }
  }
}

export function withDefaultIndexTierPreference(
  settings: Record<string, unknown>,
  defaultPreference: string | undefined,
): Record<string, unknown> {
  if (defaultPreference === undefined || settingValue(settings, INDEX_TIER_PREFERENCE_SETTING) !== undefined) return settings;
  const hasCustomFilter = Object.keys(flattenSettings(settings)).some((name) => {
    const normalized = name.startsWith("index.") ? name : `index.${name}`;
    return /^index\.routing\.allocation\.(?:require|include|exclude)\./.test(normalized)
      && normalized !== INDEX_TIER_PREFERENCE_SETTING;
  });
  return hasCustomFilter ? settings : { ...settings, [INDEX_TIER_PREFERENCE_SETTING]: defaultPreference };
}
