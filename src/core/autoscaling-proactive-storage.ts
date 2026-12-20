import type { ClusterNodeInfo } from "./cluster.js";
import {
  reactiveStorageCapacity,
  reactiveStorageMaxShardSize,
  type AutoscalingReactiveStorageContext,
  type AutoscalingReactiveStorageResult,
} from "./autoscaling-reactive-storage.js";
import type { AutoscalingPolicyDefinition, DataStreamMetadata, IndexMetadata, ShardAllocationAssignment } from "./types.js";

const DEFAULT_FORECAST_WINDOW_MS = 30 * 60 * 1_000;

function flattenSettings(settings: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(settings)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (value !== null && typeof value === "object" && !Array.isArray(value)) {
      Object.assign(result, flattenSettings(value as Record<string, unknown>, path));
    } else {
      result[path] = value;
    }
  }
  return result;
}

function indexSetting(metadata: IndexMetadata, name: string): unknown {
  const settings = flattenSettings(metadata.settings);
  if (Object.hasOwn(settings, name)) return settings[name];
  return settings[name.startsWith("index.") ? name.slice("index.".length) : `index.${name}`];
}

function shardCount(metadata: IndexMetadata): number {
  const count = Number(indexSetting(metadata, "index.number_of_shards") ?? 1);
  return Number.isSafeInteger(count) && count > 0 ? count : 1;
}

function replicaCount(metadata: IndexMetadata): number {
  const count = Number(indexSetting(metadata, "index.number_of_replicas") ?? 1);
  return Number.isSafeInteger(count) && count >= 0 ? count : 1;
}

function shardKey(index: string, shard: number): string {
  return `${index}\u0000${shard}`;
}

function shardSize(metadata: IndexMetadata, shard: number, context: AutoscalingReactiveStorageContext): number {
  const size = context.shardSizes.get(shardKey(metadata.name, shard)) ?? 0;
  return size > 0 ? size : 1_024;
}

function observedDataSetSize(
  metadata: IndexMetadata,
  context: AutoscalingReactiveStorageContext,
): number {
  const copies = replicaCount(metadata) + 1;
  let total = 0;
  for (let shard = 0; shard < shardCount(metadata); shard += 1) {
    total += shardSize(metadata, shard, context) * copies;
  }
  return total;
}

function streamAllocatedToPolicy(
  stream: DataStreamMetadata,
  policyNodes: ClusterNodeInfo[],
  context: AutoscalingReactiveStorageContext,
): boolean {
  const policyNodeIds = new Set(policyNodes.map((node) => node.id));
  for (const indexName of [...stream.indices].reverse()) {
    const inPolicyNodes = context.assignments
      .filter((assignment) => assignment.index === indexName && assignment.state === "STARTED" && assignment.nodeId !== undefined)
      .map((assignment) => policyNodeIds.has(assignment.nodeId!));
    if (inPolicyNodes.includes(false)) return false;
    if (inPolicyNodes.includes(true)) return true;
  }
  return false;
}

function formatForecastWindow(milliseconds: number): string {
  if (milliseconds % 86_400_000 === 0) return `${milliseconds / 86_400_000}d`;
  if (milliseconds % 3_600_000 === 0) return `${milliseconds / 3_600_000}h`;
  if (milliseconds % 60_000 === 0) return `${milliseconds / 60_000}m`;
  if (milliseconds % 1_000 === 0) return `${milliseconds / 1_000}s`;
  return `${milliseconds}ms`;
}

interface ForecastResult {
  indices: IndexMetadata[];
  assignments: ShardAllocationAssignment[];
  shardSizes: Map<string, number>;
}

function forecastDataStreams(
  policy: AutoscalingPolicyDefinition,
  policyNodes: ClusterNodeInfo[],
  indices: IndexMetadata[],
  context: AutoscalingReactiveStorageContext,
  forecastWindowMs: number,
  now: number,
): ForecastResult {
  const forecastIndices: IndexMetadata[] = [];
  const forecastAssignments: ShardAllocationAssignment[] = [];
  const forecastSizes = new Map<string, number>();
  const metadataByName = new Map(indices.map((metadata) => [metadata.name, metadata]));

  for (const stream of context.dataStreams ?? []) {
    if (!streamAllocatedToPolicy(stream, policyNodes, context)) continue;
    let oldestCreationDate = Number.POSITIVE_INFINITY;
    let totalSize = 0;
    let count = 0;
    for (const indexName of [...stream.indices].reverse()) {
      const metadata = metadataByName.get(indexName);
      if (!metadata || metadata.state !== "open") continue;
      count += 1;
      const creationDate = Date.parse(metadata.createdAt);
      if (!Number.isFinite(creationDate) || creationDate < 0) {
        totalSize = 0;
        break;
      }
      oldestCreationDate = Math.min(oldestCreationDate, creationDate);
      totalSize += observedDataSetSize(metadata, context);
      if (creationDate <= now - forecastWindowMs) break;
    }
    if (count === 0 || totalSize === 0 || !Number.isFinite(oldestCreationDate)) continue;

    const averageIndexSize = Math.ceil(totalSize / count);
    const actualWindow = now - oldestCreationDate;
    if (actualWindow === 0) continue;
    let scaledTotalSize: number;
    let newIndexCount: number;
    if (actualWindow > forecastWindowMs) {
      const forecastWindow = Math.trunc(forecastWindowMs);
      scaledTotalSize = Number((BigInt(totalSize) * BigInt(forecastWindow)) / BigInt(actualWindow));
      if (scaledTotalSize === 0) continue;
      newIndexCount = Math.min(Math.ceil(scaledTotalSize / averageIndexSize), stream.indices.length);
    } else {
      newIndexCount = count;
      scaledTotalSize = totalSize;
    }

    const writeIndex = metadataByName.get(stream.indices.at(-1) ?? "");
    if (!writeIndex) continue;
    for (let position = 0; position < newIndexCount; position += 1) {
      const estimatedIndexSize = Math.min(averageIndexSize, scaledTotalSize - averageIndexSize * position);
      if (estimatedIndexSize <= 0) break;
      const name = `.autoscaling-forecast-${stream.name}-${stream.generation + position + 1}`;
      const metadata: IndexMetadata = {
        ...writeIndex,
        name,
        uuid: `${stream.name}-${now}-${position}`,
        createdAt: new Date(now).toISOString(),
        state: "open",
        settings: { ...writeIndex.settings },
        mappings: writeIndex.mappings,
        aliases: {},
      };
      forecastIndices.push(metadata);
      const shards = shardCount(metadata);
      const copies = replicaCount(metadata) + 1;
      const estimatedShardSize = Math.floor(estimatedIndexSize / (shards * copies));
      for (let shard = 0; shard < shards; shard += 1) {
        forecastSizes.set(shardKey(metadata.name, shard), estimatedShardSize);
        for (let copy = 0; copy < copies; copy += 1) {
          forecastAssignments.push({
            index: metadata.name,
            shard,
            copy,
            primary: copy === 0,
            state: "UNASSIGNED",
            unassignedReason: "NODE_LEFT",
          });
        }
      }
    }
  }

  return {
    indices: [...indices, ...forecastIndices],
    assignments: [...context.assignments, ...forecastAssignments],
    shardSizes: new Map([...context.shardSizes, ...forecastSizes]),
  };
}

export function proactiveStorageCapacity(
  policy: AutoscalingPolicyDefinition,
  policyNodes: ClusterNodeInfo[],
  currentStorage: number | undefined,
  indices: IndexMetadata[],
  forecastWindowMs = DEFAULT_FORECAST_WINDOW_MS,
  context?: AutoscalingReactiveStorageContext,
  now = Date.now(),
): AutoscalingReactiveStorageResult {
  const window = formatForecastWindow(forecastWindowMs);
  const current = reactiveStorageCapacity(policy, policyNodes, currentStorage, indices, context);
  if (currentStorage === undefined) return current;

  let forecasted = 0;
  let after = current;
  if (context && forecastWindowMs > 0 && (context.dataStreams?.length ?? 0) > 0) {
    const forecast = forecastDataStreams(policy, policyNodes, indices, context, forecastWindowMs, now);
    const forecastContext: AutoscalingReactiveStorageContext = {
      ...context,
      assignments: forecast.assignments,
      shardSizes: forecast.shardSizes,
    };
    after = reactiveStorageCapacity(policy, policyNodes, currentStorage, forecast.indices, forecastContext);
    const beforeUnassigned = Number(current.details.unassigned ?? 0);
    const afterUnassigned = Number(after.details.unassigned ?? 0);
    forecasted = Math.max(0, afterUnassigned - beforeUnassigned);
  }

  if (after.capacity === undefined) return after;
  const unassigned = Number(after.details.unassigned ?? 0);
  const assigned = Number(after.details.assigned ?? 0);
  const maxShardSize = context
    ? reactiveStorageMaxShardSize(policy, policyNodes, indices, context)
    : 0;
  return {
    capacity: {
      total: { storage: currentStorage + unassigned + assigned },
      node: { storage: maxShardSize },
    },
    summary: after.summary,
    details: {
      reason: after.summary,
      unassigned,
      assigned,
      forecasted,
      forecast_window: window,
    },
  };
}
