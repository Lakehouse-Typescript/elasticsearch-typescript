import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata } from "./types.js";

export type AllocationFilterDecisionName = "YES" | "NO";

export interface AllocationFilterDecision {
  decider: "filter";
  decision: AllocationFilterDecisionName;
  explanation: string;
  setting: string;
}

type AllocationFilterKind = "require" | "include" | "exclude";

interface AllocationFilter {
  setting: string;
  kind: AllocationFilterKind;
  attribute: string;
  values: string[];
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

function normalizeIndexSettingName(name: string): string {
  return name.startsWith("index.") ? name : `index.${name}`;
}

function filtersFromSettings(
  settings: Record<string, unknown>,
  prefix: "cluster.routing.allocation" | "index.routing.allocation",
): AllocationFilter[] {
  const flattened = flattenSettings(settings);
  const filters: AllocationFilter[] = [];
  for (const [rawName, value] of Object.entries(flattened)) {
    const name = prefix.startsWith("index.") ? normalizeIndexSettingName(rawName) : rawName;
    if (!name.startsWith(`${prefix}.`)) continue;
    const suffix = name.slice(prefix.length + 1);
    const separator = suffix.indexOf(".");
    if (separator < 1) continue;
    const kind = suffix.slice(0, separator);
    if (kind !== "require" && kind !== "include" && kind !== "exclude") continue;
    const attribute = suffix.slice(separator + 1);
    if (!attribute) continue;
    if (attribute === "_tier_preference") continue;
    if (typeof value !== "string") continue;
    const values = value.split(",").map((item) => item.trim()).filter(Boolean);
    if (values.length === 0) continue;
    filters.push({ setting: rawName, kind, attribute, values });
  }
  return filters;
}

function wildcardMatches(pattern: string, value: string): boolean {
  const expression = pattern.split("").map((character) => {
    if (character === "*") return ".*";
    if (character === "?") return ".";
    return "|\\{}()[]^$+.".includes(character) ? `\\${character}` : character;
  }).join("");
  return new RegExp(`^${expression}$`).test(value);
}

const DATA_TIERS = ["data_content", "data_hot", "data_warm", "data_cold", "data_frozen"] as const;

function valuesForAttribute(attribute: string, node: ClusterNodeInfo): string[] {
  const attributes = node.attributes ?? {};
  if (attribute === "_name") return [node.name];
  if (attribute === "_id") return [node.id];
  if (attribute === "_host") return [node.host];
  if (attribute === "_host_ip" || attribute === "_publish_ip") return [node.ip];
  if (attribute === "_ip") return [...new Set([node.ip, node.host])];
  if (attribute === "_tier") {
    const tiers = node.roles.filter((role) => DATA_TIERS.includes(role as typeof DATA_TIERS[number]));
    return node.roles.includes("data") ? [...DATA_TIERS, "data"] : tiers;
  }
  return attributes[attribute] === undefined ? [] : [attributes[attribute]!];
}

function filterMatches(filter: AllocationFilter, node: ClusterNodeInfo): boolean {
  const nodeValues = valuesForAttribute(filter.attribute, node);
  return filter.values.some((pattern) => nodeValues.some((value) => wildcardMatches(pattern, value)));
}

export function allocationFilterDecisions(
  metadata: IndexMetadata,
  node: ClusterNodeInfo,
  clusterSettings: Record<string, unknown> = {},
): AllocationFilterDecision[] {
  const filters = [
    ...filtersFromSettings(clusterSettings, "cluster.routing.allocation"),
    ...filtersFromSettings(metadata.settings, "index.routing.allocation"),
  ];
  return filters.map((filter) => {
    const matches = filterMatches(filter, node);
    const allowed = filter.kind === "exclude" ? !matches : matches;
    const settingName = filter.setting.startsWith("cluster.") ? filter.setting
      : filter.setting.startsWith("index.") ? filter.setting : `index.${filter.setting}`;
    return {
      decider: "filter",
      decision: allowed ? "YES" : "NO",
      setting: settingName,
      explanation: allowed
        ? `node [${node.name}] satisfies allocation filter [${settingName}]`
        : `node [${node.name}] does not satisfy allocation filter [${settingName}]`,
    };
  });
}

export function validateIndexAllocationFilterSettings(settings: Record<string, unknown>): void {
  for (const [name, value] of Object.entries(flattenSettings(settings))) {
    const normalized = normalizeIndexSettingName(name);
    if (!/^index\.routing\.allocation\.(?:require|include|exclude)\..+$/.test(normalized)) continue;
    if (value !== null && typeof value !== "string") throw badRequest(`[${normalized}] must be a string`);
  }
}
