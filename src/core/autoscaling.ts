import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { AutoscalingPolicyDefinition, IndexMetadata } from "./types.js";
import { reactiveStorageCapacity, type AutoscalingReactiveStorageContext } from "./autoscaling-reactive-storage.js";
import { proactiveStorageCapacity } from "./autoscaling-proactive-storage.js";
import { mlAutoscalingCapacity, type AutoscalingMlContext } from "./autoscaling-ml.js";

const NODE_ROLES = new Set([
  "data", "data_content", "data_hot", "data_warm", "data_cold", "data_frozen", "ingest", "master",
  "voting_only", "remote_cluster_client", "ml", "transform", "index", "search",
]);
const DATA_CAPACITY_ROLES = new Set([
  "data", "data_content", "data_hot", "data_warm", "data_cold", "data_frozen", "index", "search",
]);

const DECIDER_ROLES: Record<string, string[]> = {
  fixed: [...NODE_ROLES],
  reactive_storage: ["data", "data_content", "data_hot", "data_warm", "data_cold"],
  proactive_storage: ["data", "data_hot"],
  frozen_shards: ["data_frozen"],
  frozen_storage: ["data_frozen"],
  frozen_existence: ["data_frozen"],
  ml: ["ml"],
};

const DECIDER_SETTINGS: Record<string, Set<string>> = {
  fixed: new Set(["storage", "memory", "processors", "nodes"]),
  reactive_storage: new Set(),
  proactive_storage: new Set(["forecast_window"]),
  frozen_shards: new Set(["memory_per_shard"]),
  frozen_storage: new Set(["percentage"]),
  frozen_existence: new Set(),
  ml: new Set(["num_anomaly_jobs_in_queue", "num_analytics_jobs_in_queue", "down_scale_delay"]),
};

const DEFAULT_DECIDERS = [
  "reactive_storage", "proactive_storage", "frozen_shards", "frozen_storage", "frozen_existence", "ml",
];

export interface NamedAutoscalingPolicy {
  name: string;
  policy: AutoscalingPolicyDefinition;
}

export interface AutoscalingIndexInfo {
  metadata: IndexMetadata;
  storeBytes: number;
}

type CapacityResources = { storage?: number; memory?: number; processors?: number };
type Capacity = { total: CapacityResources; node?: CapacityResources };

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function flattenSettings(settings: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(settings)) {
    const path = prefix ? `${prefix}.${key}` : key;
    const nested = asObject(value);
    if (nested) Object.assign(result, flattenSettings(nested, path));
    else result[path] = value;
  }
  return result;
}

function indexSetting(metadata: IndexMetadata, path: string): unknown {
  const flattened = flattenSettings(metadata.settings);
  if (Object.hasOwn(flattened, path)) return flattened[path];
  return flattened[path.startsWith("index.") ? path.slice("index.".length) : `index.${path}`];
}

function isFrozenTierIndex(metadata: IndexMetadata): boolean {
  const preference = indexSetting(metadata, "index.routing.allocation.include._tier_preference");
  return typeof preference === "string" && preference.split(",")[0] === "data_frozen";
}

function indexCountSetting(metadata: IndexMetadata, setting: string, fallback: number): number {
  const value = Number(indexSetting(metadata, setting) ?? fallback);
  return Number.isSafeInteger(value) && value >= 0 ? value : fallback;
}

function parseByteSize(value: unknown, setting: string): number {
  const text = typeof value === "number" ? String(value) : typeof value === "string" ? value.trim().toLowerCase() : "";
  const match = /^([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(b|kb|kib|k|mb|mib|m|gb|gib|g|tb|tib|t|pb|pib|p)?$/u.exec(text);
  if (!match) throw badRequest(`failed to parse byte size value [${String(value)}] for setting [${setting}]`);
  const unit = match[2] ?? "b";
  const power = ({ b: 0, kb: 1, kib: 1, k: 1, mb: 2, mib: 2, m: 2, gb: 3, gib: 3, g: 3, tb: 4, tib: 4, t: 4, pb: 5, pib: 5, p: 5 } as Record<string, number>)[unit]!;
  const bytes = Number(match[1]) * (1024 ** power);
  if (!Number.isSafeInteger(Math.round(bytes)) || bytes < 0) throw badRequest(`invalid byte size value [${String(value)}] for setting [${setting}]`);
  return Math.round(bytes);
}

function parseDuration(value: unknown, setting: string, allowZero = false): number {
  const text = typeof value === "number" ? `${value}ms` : typeof value === "string" ? value.trim().toLowerCase() : "";
  const match = /^([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(ms|s|m|h|d)?$/u.exec(text);
  if (!match) throw badRequest(`failed to parse duration value [${String(value)}] for setting [${setting}]`);
  const multiplier = ({ ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 } as Record<string, number>)[match[2] ?? "ms"]!;
  const milliseconds = Number(match[1]) * multiplier;
  if (!Number.isFinite(milliseconds) || milliseconds < 0 || !allowZero && milliseconds === 0) {
    throw badRequest(`invalid duration value [${String(value)}] for setting [${setting}]`);
  }
  return milliseconds;
}

function validateDeciderSetting(decider: string, setting: string, value: unknown): void {
  if (!DECIDER_SETTINGS[decider]?.has(setting)) {
    throw badRequest(`unknown setting [${setting}] for decider [${decider}]`);
  }
  if (decider === "fixed" && ["storage", "memory"].includes(setting)) {
    parseByteSize(value, setting);
  } else if (decider === "fixed" && setting === "processors") {
    const processors = typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN;
    if (!Number.isFinite(processors) || processors < 0) throw badRequest(`invalid processors value [${String(value)}]`);
  } else if (decider === "fixed" && setting === "nodes") {
    const nodes = typeof value === "number" ? value : typeof value === "string" && /^\d+$/u.test(value) ? Number(value) : NaN;
    if (!Number.isSafeInteger(nodes) || nodes < 0) throw badRequest(`invalid node count [${String(value)}]`);
  } else if (decider === "proactive_storage" && setting === "forecast_window") {
    parseDuration(value, setting);
  } else if (decider === "frozen_shards" && setting === "memory_per_shard") {
    parseByteSize(value, setting);
  } else if (decider === "frozen_storage" && setting === "percentage") {
    const percentage = typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN;
    if (!Number.isFinite(percentage) || percentage < 0) throw badRequest(`invalid percentage value [${String(value)}]`);
  } else if (decider === "ml" && ["num_anomaly_jobs_in_queue", "num_analytics_jobs_in_queue"].includes(setting)) {
    const count = typeof value === "number" ? value : typeof value === "string" && /^\d+$/u.test(value) ? Number(value) : NaN;
    if (!Number.isSafeInteger(count) || count < 0) throw badRequest(`invalid job queue count [${String(value)}]`);
  } else if (decider === "ml" && setting === "down_scale_delay") {
    parseDuration(value, setting, true);
  }
}

export function effectiveAutoscalingDeciders(policy: AutoscalingPolicyDefinition): Record<string, Record<string, unknown>> {
  const deciders = { ...policy.deciders };
  for (const name of DEFAULT_DECIDERS) {
    if ((DECIDER_ROLES[name] ?? []).some((role) => policy.roles.includes(role))) {
      deciders[name] ??= {};
    }
  }
  return Object.fromEntries(Object.entries(deciders).sort(([left], [right]) => left.localeCompare(right)));
}

export function normalizeAutoscalingPolicy(
  name: string,
  value: unknown,
  current?: AutoscalingPolicyDefinition,
): AutoscalingPolicyDefinition {
  if (!name || /[\\/*?"<>| ,#:]/u.test(name)) throw badRequest(`invalid autoscaling policy name [${name}]`);
  const input = asObject(value);
  if (!input) throw badRequest("autoscaling policy must be an object");
  const unknownFields = Object.keys(input).filter((field) => field !== "roles" && field !== "deciders");
  if (unknownFields.length > 0) throw badRequest(`unknown autoscaling policy field [${unknownFields[0]}]`);

  let roles = current?.roles;
  if (Object.hasOwn(input, "roles")) {
    if (!Array.isArray(input.roles) || input.roles.some((role) => typeof role !== "string")) {
      throw badRequest("autoscaling policy [roles] must be an array of node roles");
    }
    roles = [...new Set(input.roles as string[])].sort();
    const invalidRole = roles.find((role) => !NODE_ROLES.has(role));
    if (invalidRole) throw badRequest(`unknown role [${invalidRole}]`);
  }
  if (!roles) throw badRequest("new autoscaling policies require [roles]");

  let deciders = current?.deciders ?? {};
  if (Object.hasOwn(input, "deciders")) {
    const rawDeciders = asObject(input.deciders);
    if (!rawDeciders) throw badRequest("autoscaling policy [deciders] must be an object");
    const next: Record<string, Record<string, unknown>> = {};
    for (const [decider, rawSettings] of Object.entries(rawDeciders)) {
      if (!Object.hasOwn(DECIDER_SETTINGS, decider)) throw badRequest(`unknown decider [${decider}]`);
      const settings = asObject(rawSettings);
      if (!settings) throw badRequest(`decider [${decider}] configuration must be an object`);
      const allowedRoles = DECIDER_ROLES[decider] ?? [];
      if (decider !== "fixed" && !allowedRoles.some((role) => roles!.includes(role))) {
        throw badRequest(`decider [${decider}] not applicable to policy with roles [ ${roles.join(", ")} ]`);
      }
      for (const [setting, settingValue] of Object.entries(settings)) validateDeciderSetting(decider, setting, settingValue);
      next[decider] = { ...settings };
    }
    deciders = next;
  }

  const policy = { roles: [...roles], deciders: { ...deciders } };
  if (Object.keys(effectiveAutoscalingDeciders(policy)).length === 0) {
    throw badRequest(`no default nor user configured deciders for policy [${name}] with roles [${roles.join(", ")}]`);
  }
  return policy;
}

function formatBytes(value: number | undefined): string {
  if (value === undefined) return "null";
  if (value < 1024) return `${value}b`;
  const units = ["kb", "mb", "gb", "tb", "pb"];
  let amount = value;
  for (const unit of units) {
    amount /= 1024;
    if (amount < 1024 || unit === units.at(-1)) return `${(Math.floor(amount * 10) / 10).toFixed(1)}${unit}`;
  }
  return `${value}b`;
}

function capacity(total: CapacityResources, node?: CapacityResources): Capacity {
  return { total, ...(node === undefined ? {} : { node }) };
}

function fixedCapacity(settings: Record<string, unknown>): { capacity?: Capacity; summary: string; details: Record<string, unknown> } {
  const nodeCount = settings.nodes === undefined ? 1 : Number(settings.nodes);
  const storage = settings.storage === undefined ? undefined : parseByteSize(settings.storage, "storage");
  const memory = settings.memory === undefined ? undefined : parseByteSize(settings.memory, "memory");
  const processors = settings.processors === undefined ? undefined : Number(settings.processors);
  const dimensions: CapacityResources = {
    ...(storage === undefined ? {} : { storage }),
    ...(memory === undefined ? {} : { memory }),
    ...(processors === undefined ? {} : { processors }),
  };
  const hasCapacity = Object.keys(dimensions).length > 0;
  const required = hasCapacity
    ? capacity({
      ...(storage === undefined ? {} : { storage: storage * nodeCount }),
      ...(memory === undefined ? {} : { memory: memory * nodeCount }),
      ...(processors === undefined ? {} : { processors: processors * nodeCount }),
    }, dimensions)
    : undefined;
  return {
    ...(required ? { capacity: required } : {}),
    summary: `fixed storage [${formatBytes(storage)}] memory [${formatBytes(memory)}] processors [${processors === undefined ? "null" : processors.toFixed(1)}] nodes [${nodeCount}]`,
    details: {
      ...(storage === undefined ? {} : { storage: formatBytes(storage) }),
      ...(memory === undefined ? {} : { memory: formatBytes(memory) }),
      ...(processors === undefined ? {} : { processors }),
      nodes: nodeCount,
    },
  };
}

function matchingNodes(policy: AutoscalingPolicyDefinition, nodes: ClusterNodeInfo[]): ClusterNodeInfo[] {
  return nodes.filter((node) => policy.roles.some((role) => node.roles.includes(role))).sort((left, right) => left.name.localeCompare(right.name));
}

function currentCapacity(nodes: ClusterNodeInfo[], dimensions: Set<keyof CapacityResources>): Capacity {
  const total: CapacityResources = {};
  const node: CapacityResources = {};
  const fields: Array<[keyof CapacityResources, (metric: NonNullable<ClusterNodeInfo["metrics"]>) => number]> = [
    ["storage", (metric) => metric.fsTotalBytes],
    ["memory", (metric) => metric.memoryTotalBytes],
    ["processors", (metric) => metric.availableProcessors],
  ];
  for (const [dimension, read] of fields) {
    if (!dimensions.has(dimension)) continue;
    const values = nodes.map((candidate) => {
      if (dimension === "storage" && !candidate.roles.some((role) => DATA_CAPACITY_ROLES.has(role))) return 0;
      const value = candidate.metrics ? read(candidate.metrics) : 0;
      return Number.isFinite(value) && value >= 0 ? value : 0;
    });
    if (values.length > 0) {
      total[dimension] = values.reduce((sum, value) => sum + value, 0);
      node[dimension] = Math.max(...values);
    }
  }
  return capacity(total, node);
}

function defaultDeciderResult(
  name: string,
  settings: Record<string, unknown>,
  current: Capacity,
  indices: AutoscalingIndexInfo[],
  policy: AutoscalingPolicyDefinition,
  currentNodes: ClusterNodeInfo[],
  reactiveContext?: AutoscalingReactiveStorageContext,
  mlContext?: AutoscalingMlContext,
  policyName = "",
  now = Date.now(),
): { capacity?: Capacity; summary: string; details: Record<string, unknown> } {
  if (name === "reactive_storage") {
    return reactiveStorageCapacity(policy, currentNodes, current.total.storage, indices.map(({ metadata }) => metadata), reactiveContext);
  }
  if (name === "proactive_storage") {
    const forecastWindow = parseDuration(settings.forecast_window ?? "30m", "forecast_window");
    return proactiveStorageCapacity(
      policy,
      currentNodes,
      current.total.storage,
      indices.map(({ metadata }) => metadata),
      forecastWindow,
      reactiveContext,
    );
  }
  if (name === "frozen_shards") {
    const bytesPerShard = settings.memory_per_shard === undefined ? 33_554_432 : parseByteSize(settings.memory_per_shard, "memory_per_shard");
    const frozenShards = indices
      .filter(({ metadata }) => isFrozenTierIndex(metadata))
      .reduce((total, { metadata }) => total
        + Math.max(1, indexCountSetting(metadata, "index.number_of_shards", 1))
          * (indexCountSetting(metadata, "index.number_of_replicas", 1) + 1), 0);
    const memory = frozenShards * bytesPerShard;
    return { capacity: capacity({ memory }), summary: `shard count [${frozenShards}]`, details: { shards: frozenShards } };
  }
  if (name === "frozen_storage") {
    const percentage = settings.percentage === undefined ? 5 : Number(settings.percentage);
    const totalDataSetSize = indices
      .filter(({ metadata }) => isFrozenTierIndex(metadata))
      .reduce((total, index) => total + index.storeBytes * (indexCountSetting(index.metadata, "index.number_of_replicas", 1) + 1), 0);
    const storage = Math.trunc(percentage * totalDataSetSize / 100);
    return {
      capacity: capacity({ storage }),
      summary: `total data set size [${totalDataSetSize}]`,
      details: { total_data_set_size: totalDataSetSize },
    };
  }
  if (name === "frozen_existence") {
    const frozenIndices = indices.filter(({ metadata }) => metadata.ilm?.phase === "frozen").map(({ metadata }) => metadata.name).slice(0, 10);
    const hasFrozenIndex = frozenIndices.length > 0;
    return {
      capacity: capacity(hasFrozenIndex ? { storage: 8_589_934_592, memory: 1_073_741_824 } : { storage: 0, memory: 0, processors: 0 },
        hasFrozenIndex ? { storage: 8_589_934_592, memory: 1_073_741_824 } : undefined),
      summary: `indices [${frozenIndices.join(", ")}]`,
      details: { indices: frozenIndices },
    };
  }
  if (name === "ml") {
    if (!mlContext) {
      return { capacity: capacity({ memory: 0, processors: 0 }), summary: "no machine learning jobs require capacity", details: { jobs: [] } };
    }
    return mlAutoscalingCapacity(policyName, settings, current, mlContext, now);
  }
  return fixedCapacity(settings);
}

function mergeCapacity(left: Capacity, right: Capacity): Capacity {
  const mergeResources = (a: CapacityResources = {}, b: CapacityResources = {}): CapacityResources => {
    const result: CapacityResources = {};
    for (const key of ["storage", "memory", "processors"] as const) {
      const values = [a[key], b[key]].filter((value): value is number => value !== undefined);
      if (values.length > 0) result[key] = Math.max(...values);
    }
    return result;
  };
  return capacity(mergeResources(left.total, right.total), mergeResources(left.node, right.node));
}

export function autoscalingCapacityResponse(
  policies: NamedAutoscalingPolicy[],
  nodes: ClusterNodeInfo[],
  indices: AutoscalingIndexInfo[] = [],
  reactiveContext?: AutoscalingReactiveStorageContext,
  mlContext?: AutoscalingMlContext,
  now = Date.now(),
): { policies: Record<string, Record<string, unknown>> } {
  const results: Record<string, Record<string, unknown>> = {};
  for (const { name, policy } of policies) {
    const deciders = effectiveAutoscalingDeciders(policy);
    const currentNodes = matchingNodes(policy, nodes);
    const dimensions = new Set<keyof CapacityResources>();
    for (const settings of Object.values(deciders)) {
      if (settings.storage !== undefined) dimensions.add("storage");
      if (settings.memory !== undefined || settings.memory_per_shard !== undefined) dimensions.add("memory");
      if (settings.processors !== undefined) dimensions.add("processors");
    }
    for (const decider of Object.keys(deciders)) {
      if (["reactive_storage", "proactive_storage", "frozen_storage", "frozen_existence"].includes(decider)) dimensions.add("storage");
      if (["frozen_shards", "frozen_existence", "ml"].includes(decider)) dimensions.add("memory");
      if (["frozen_existence", "ml"].includes(decider)) dimensions.add("processors");
    }
    for (const node of currentNodes) {
      if (node.metrics) {
        dimensions.add("storage");
        dimensions.add("memory");
        dimensions.add("processors");
      }
    }
    const current = currentCapacity(currentNodes, dimensions);
    if (currentNodes.length === 0) {
      for (const field of ["storage", "memory", "processors"] as const) {
        const requested = Object.values(deciders).some((settings) => settings[field] !== undefined
          || field === "memory" && settings.memory_per_shard !== undefined)
          || field === "memory" && deciders.ml !== undefined
          || field === "processors" && deciders.ml !== undefined;
        if (requested) {
          current.total[field] = 0;
          current.node![field] = 0;
        }
      }
    }
    const deciderResults: Record<string, Record<string, unknown>> = {};
    let required: Capacity | undefined;
    let indeterminate = false;
    for (const [decider, settings] of Object.entries(deciders)) {
      const result = decider === "fixed"
        ? fixedCapacity(settings)
        : defaultDeciderResult(decider, settings, current, indices, policy, currentNodes, reactiveContext, mlContext, name, now);
      deciderResults[decider] = {
        ...(result.capacity === undefined ? {} : { required_capacity: result.capacity }),
        reason_summary: result.summary,
        reason_details: result.details,
      };
      if (result.capacity === undefined) indeterminate = true;
      else required = required === undefined ? result.capacity : mergeCapacity(required, result.capacity);
    }
    results[name] = {
      ...(required && !indeterminate ? { required_capacity: required } : {}),
      current_capacity: current,
      current_nodes: currentNodes.map(({ name: nodeName }) => ({ name: nodeName })),
      deciders: deciderResults,
    };
  }
  return { policies: results };
}
