import { badRequest } from "./errors.js";
import type { SnapshotFeatureStateName } from "./types.js";

export const SNAPSHOT_FEATURE_STATES: Array<{ name: SnapshotFeatureStateName; description: string }> = [
  { name: "async_search", description: "Stores completed asynchronous search results" },
  { name: "query_rules", description: "Stores query rulesets used to customize search results" },
  { name: "rollup", description: "Stores rollup job configurations and execution state" },
  { name: "security", description: "Stores users, roles, credentials, access tokens, and security index settings" },
  { name: "transform", description: "Stores data transforms and upgrade mode" },
  { name: "watcher", description: "Stores watches, settings, and service state" },
];

export const SNAPSHOT_FEATURE_STATE_NAMES = SNAPSHOT_FEATURE_STATES.map(({ name }) => name);

export function normalizeSnapshotFeatureStates(
  value: unknown,
  includeGlobalState: boolean,
  fallbackNames: readonly SnapshotFeatureStateName[] = SNAPSHOT_FEATURE_STATE_NAMES,
): SnapshotFeatureStateName[] {
  if (value === undefined) return includeGlobalState ? [...fallbackNames] : [];
  if (!Array.isArray(value) || !value.every((entry) => typeof entry === "string")) {
    throw badRequest("snapshot [feature_states] must be an array of strings");
  }
  if (value.length === 0) return includeGlobalState ? [...fallbackNames] : [];
  if (value.includes("none")) {
    if (value.length !== 1) throw badRequest("snapshot [feature_states] cannot combine [none] with feature names");
    return [];
  }
  const names: SnapshotFeatureStateName[] = [];
  for (const entry of value) {
    if (!SNAPSHOT_FEATURE_STATE_NAMES.includes(entry as SnapshotFeatureStateName)) {
      throw badRequest(`unknown snapshot feature state [${entry}]`);
    }
    const name = entry as SnapshotFeatureStateName;
    if (!names.includes(name)) names.push(name);
  }
  return names;
}
