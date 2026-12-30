import type { IlmPolicyDefinition } from "../types.js";
import { getSetting, objectRecord } from "./fields.js";

export function timestampSettingMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const numeric = /^\d+$/.test(value) ? Number(value) : Number.NaN;
  const timestamp = Number.isFinite(numeric) ? numeric : Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

export function deleteNestedSetting(settings: Record<string, unknown>, name: string): void {
  delete settings[name];
  const segments = name.split(".");
  const parents: Array<{ value: Record<string, unknown>; key: string }> = [];
  let current: Record<string, unknown> = settings;
  for (const segment of segments.slice(0, -1)) {
    const next = objectRecord(current[segment]);
    if (!next) return;
    parents.push({ value: current, key: segment });
    current = next;
  }
  delete current[segments.at(-1)!];
  for (const parent of parents.reverse()) {
    const child = objectRecord(parent.value[parent.key]);
    if (child && Object.keys(child).length === 0) delete parent.value[parent.key];
    else break;
  }
}

function tierPreferenceForAllocationValue(value: unknown): string | undefined {
  if (typeof value !== "string" || !value) return undefined;
  if (value.startsWith("data_")) return value;
  const tiers: Record<string, string> = {
    hot: "data_hot",
    warm: "data_warm,data_hot",
    cold: "data_cold,data_warm,data_hot",
    frozen: "data_frozen,data_cold,data_warm,data_hot",
  };
  return tiers[value.toLowerCase()];
}

export function migrateAllocationSettings(
  input: Record<string, unknown>,
  nodeAttribute: string,
): { settings: Record<string, unknown>; migrated: boolean } {
  const settings = structuredClone(input);
  const allocationKeys = ["require", "include", "exclude"];
  const paths = allocationKeys.map((key) => `index.routing.allocation.${key}.${nodeAttribute}`);
  const previousTier = paths.map((path) => getSetting(settings, path)).find((value) => value !== undefined);
  const changedPaths = paths.filter((path) => getSetting(settings, path) !== undefined);
  if (changedPaths.length === 0) return { settings, migrated: false };
  const existingPreference = getSetting(settings, "index.routing.allocation.include._tier_preference");
  const preference = tierPreferenceForAllocationValue(previousTier);
  if (existingPreference === undefined && preference !== undefined) {
    settings["index.routing.allocation.include._tier_preference"] = preference;
  }
  for (const path of changedPaths) deleteNestedSetting(settings, path);
  return { settings, migrated: true };
}

export function migrateIlmPolicyAllocation(policy: IlmPolicyDefinition, nodeAttribute: string): IlmPolicyDefinition | undefined {
  const migrated = structuredClone(policy);
  let changed = false;
  for (const phase of Object.values(migrated.policy.phases)) {
    const actions = objectRecord(phase.actions);
    const allocate = objectRecord(actions?.allocate);
    if (!actions || !allocate) continue;
    for (const key of ["require", "include", "exclude"]) {
      const filter = objectRecord(allocate[key]);
      if (filter && Object.hasOwn(filter, nodeAttribute)) {
        delete filter[nodeAttribute];
        if (Object.keys(filter).length === 0) delete allocate[key];
        changed = true;
      }
    }
    if (Object.keys(allocate).length === 0) delete actions.allocate;
  }
  if (!changed) return undefined;
  migrated.version += 1;
  migrated.modified_date = Date.now();
  return migrated;
}
