import type { ClusterNodeInfo } from "./cluster.js";
import {
  allocationAwarenessDecisions,
  type AwarenessAllocationCopy,
} from "./allocation-awareness.js";
import { allocationFilterDecisions } from "./allocation-filters.js";
import { allocationEnableDecision, allocationShardLimitDecision } from "./allocation-controls.js";
import { allocationDiskDecision, diskUsageInfo, diskWatermarkFreeBytes, minimumTotalSizeBelowLowWatermark } from "./allocation-disk.js";
import { allocationSameShardHostDecision } from "./allocation-same-shard.js";
import { allocationTierDecisions } from "./allocation-tiers.js";
import type { AutoscalingPolicyDefinition, DataStreamMetadata, IndexMetadata, ShardAllocationAssignment } from "./types.js";

const NODE_DISK_OVERHEAD = 10 * 1024 * 1024;
const MAX_REASON_SHARDS = 512;
const MAX_SHARD_DECISIONS = 5;

export interface AutoscalingReactiveStorageContext {
  nodes: ClusterNodeInfo[];
  awarenessNodes: ClusterNodeInfo[];
  assignments: ShardAllocationAssignment[];
  shardSizes: ReadonlyMap<string, number>;
  clusterSettings: Record<string, unknown>;
  dataStreams?: DataStreamMetadata[];
}

export interface AutoscalingReactiveStorageResult {
  capacity?: { total: { storage: number }; node: { storage: number } };
  summary: string;
  details: Record<string, unknown>;
}

export function reactiveStorageMaxShardSize(
  policy: AutoscalingPolicyDefinition,
  currentNodes: ClusterNodeInfo[],
  indices: IndexMetadata[],
  context: AutoscalingReactiveStorageContext,
): number {
  const metadataByName = new Map(indices.map((metadata) => [metadata.name, metadata]));
  const currentNodeIds = new Set(currentNodes.map((node) => node.id));
  let maximum = 0;
  for (const assignment of context.assignments) {
    if (assignment.state !== "STARTED" || !assignment.nodeId || !currentNodeIds.has(assignment.nodeId)) continue;
    const metadata = metadataByName.get(assignment.index);
    if (!metadata || metadata.state !== "open" || !policyOwnsIndex(metadata, policy)) continue;
    const size = context.shardSizes.get(shardKey(assignment.index, assignment.shard)) ?? 0;
    maximum = Math.max(maximum, size > 0 ? size : 1_024);
  }
  return maximum;
}

interface ShardCopy {
  metadata: IndexMetadata;
  shard: number;
  sizeBytes: number;
  assignment: ShardAllocationAssignment;
  node?: ClusterNodeInfo;
}

interface AllocationDecision {
  decider: string;
  decision: "YES" | "NO";
  explanation: string;
  setting?: string;
}

interface NodeDecision {
  node_id: string;
  node_name: string;
  roles: string[];
  node_decision: "yes" | "no";
  deciders: AllocationDecision[];
}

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

function indexSetting(metadata: IndexMetadata, setting: string): unknown {
  const flattened = flattenSettings(metadata.settings);
  if (Object.hasOwn(flattened, setting)) return flattened[setting];
  return flattened[setting.startsWith("index.") ? setting.slice("index.".length) : `index.${setting}`];
}

function shardCount(metadata: IndexMetadata): number {
  const value = Number(indexSetting(metadata, "index.number_of_shards") ?? 1);
  return Number.isSafeInteger(value) && value > 0 ? value : 1;
}

function shardKey(index: string, shard: number): string {
  return `${index}\u0000${shard}`;
}

function shardId(index: string, shard: number): string {
  return `${index}[${shard}]`;
}

function shardSize(copy: ShardCopy, copies: ShardCopy[]): number {
  if (copy.sizeBytes > 0) return copy.sizeBytes;
  if (!copy.assignment.primary) {
    const primary = copies.find((candidate) => candidate.assignment.primary);
    if (primary && primary.sizeBytes > 0) return primary.sizeBytes;
  }
  return 1_024;
}

function policyOwnsIndex(metadata: IndexMetadata, policy: AutoscalingPolicyDefinition): boolean {
  const preference = indexSetting(metadata, "index.routing.allocation.include._tier_preference");
  if (typeof preference !== "string" || preference.length === 0) return true;
  const highestTier = preference.split(",")[0];
  return policy.roles.includes("data") || policy.roles.includes(highestTier ?? "");
}

function needsPolicyTier(
  metadata: IndexMetadata,
  policy: AutoscalingPolicyDefinition,
  currentNodes: ClusterNodeInfo[],
  awarenessNodes: ClusterNodeInfo[],
): boolean {
  if (currentNodes.length > 0 || !policyOwnsIndex(metadata, policy)) return false;
  return !awarenessNodes.some((node) => allocationTierDecisions(metadata, node, awarenessNodes)
    .every((decision) => decision.decision === "YES"));
}

function copyAwareness(copies: ShardCopy[]): AwarenessAllocationCopy[] {
  return copies.map((copy) => ({
    state: copy.assignment.state,
    ...(copy.node ? { node: copy.node } : {}),
  }));
}

function allocationDecisions(
  copy: ShardCopy,
  copies: ShardCopy[],
  target: ClusterNodeInfo,
  context: AutoscalingReactiveStorageContext,
  mode: "allocate" | "remain",
): AllocationDecision[] {
  const reason = copy.assignment.unassignedReason
    ?? (copy.assignment.primary ? "INDEX_CREATED" : "REPLICA_ADDED");
  const clusterSettings = context.clusterSettings;
  const shardCopies = copyAwareness(copies);
  const decisions: AllocationDecision[] = [
    ...allocationFilterDecisions(copy.metadata, target, clusterSettings),
    ...allocationTierDecisions(copy.metadata, target, context.awarenessNodes),
  ];
  if (mode === "allocate") {
    const otherCopyOnTarget = copies.some((other) => other.assignment !== copy.assignment
      && other.assignment.state === "STARTED"
      && other.node?.id === target.id);
    decisions.push(
      allocationEnableDecision(copy.metadata, copy.assignment.primary, reason, clusterSettings),
      allocationShardLimitDecision(copy.metadata, target, context.assignments, clusterSettings),
      allocationDiskDecision(copy.metadata, target, clusterSettings, "allocate", shardSize(copy, copies), copy.assignment.primary, reason),
      ...allocationAwarenessDecisions(copy.metadata, target, shardCopies, context.awarenessNodes, clusterSettings),
      {
        decider: "same_shard",
        decision: otherCopyOnTarget ? "NO" : "YES",
        explanation: otherCopyOnTarget
          ? "a copy of this shard is already allocated to this node"
          : "this node does not already hold a copy of this shard",
      },
      allocationSameShardHostDecision(copy.metadata, target, shardCopies, clusterSettings),
    );
  } else {
    decisions.push(
      allocationShardLimitDecision(copy.metadata, target, context.assignments, clusterSettings, "remain"),
      allocationDiskDecision(copy.metadata, target, clusterSettings, "remain", shardSize(copy, copies), copy.assignment.primary),
      ...allocationAwarenessDecisions(copy.metadata, target, shardCopies, context.awarenessNodes, clusterSettings, target),
    );
  }
  return decisions;
}

function nodeDecision(node: ClusterNodeInfo, decisions: AllocationDecision[]): NodeDecision {
  const allowed = decisions.every((decision) => decision.decision === "YES");
  return {
    node_id: node.id,
    node_name: node.name,
    roles: node.roles,
    node_decision: allowed ? "yes" : "no",
    deciders: decisions,
  };
}

function diskOnlyNo(decisions: AllocationDecision[]): boolean {
  const noDecisions = decisions.filter((decision) => decision.decision === "NO");
  return noDecisions.length === 1 && noDecisions[0]?.decider === "disk_threshold";
}

function preferPrimary(left: ShardCopy, right: ShardCopy): ShardCopy {
  return left.assignment.primary ? left : right;
}

function formatBytes(value: number): string {
  if (value < 1_024) return `${value}b`;
  let amount = value;
  for (const unit of ["kb", "mb", "gb", "tb", "pb"]) {
    amount /= 1_024;
    if (amount < 1_024 || unit === "pb") return `${(Math.floor(amount * 10) / 10).toFixed(1)}${unit}`;
  }
  return `${value}b`;
}

function sizeCapacity(currentStorage: number, requiredStorage: number, maxShardSize: number, settings: Record<string, unknown>) {
  const nodeStorage = currentStorage + requiredStorage > 0
    ? minimumTotalSizeBelowLowWatermark(maxShardSize, settings) + NODE_DISK_OVERHEAD
    : 0;
  return { total: { storage: currentStorage + requiredStorage }, node: { storage: nodeStorage } };
}

export function reactiveStorageCapacity(
  policy: AutoscalingPolicyDefinition,
  currentNodes: ClusterNodeInfo[],
  currentStorage: number | undefined,
  indices: IndexMetadata[],
  context?: AutoscalingReactiveStorageContext,
): AutoscalingReactiveStorageResult {
  if (currentStorage === undefined) {
    return { summary: "current capacity not available", details: { unassigned: -1, assigned: -1 } };
  }

  const allocationContext = context ?? {
    nodes: currentNodes,
    awarenessNodes: currentNodes,
    assignments: [],
    shardSizes: new Map<string, number>(),
    clusterSettings: {},
  };
  const nodeById = new Map(allocationContext.nodes.map((node) => [node.id, node]));
  const assignmentsByShard = new Map<string, ShardAllocationAssignment[]>();
  for (const assignment of allocationContext.assignments) {
    const key = shardKey(assignment.index, assignment.shard);
    const existing = assignmentsByShard.get(key) ?? [];
    existing.push(assignment);
    assignmentsByShard.set(key, existing);
  }

  let maxShardSize = 0;
  let unassignedBytes = 0;
  let assignedBytes = 0;
  const unassignedShardIds = new Set<string>();
  const assignedShardIds = new Set<string>();
  const unassignedNodeDecisions: Record<string, unknown> = {};
  const assignedNodeDecisions: Record<string, unknown> = {};
  const groupedUnmovable = new Map<string, ShardCopy[]>();
  const countedUnmovable = new Set<string>();

  for (const metadata of indices) {
    if (metadata.state !== "open" || !policyOwnsIndex(metadata, policy)) continue;
    for (let shard = 0; shard < shardCount(metadata); shard += 1) {
      const key = shardKey(metadata.name, shard);
      const sizeBytes = allocationContext.shardSizes.get(key) ?? 0;
      const copies = (assignmentsByShard.get(key) ?? []).map((assignment) => ({
        metadata,
        shard,
        sizeBytes,
        assignment,
        ...(assignment.nodeId && nodeById.has(assignment.nodeId) ? { node: nodeById.get(assignment.nodeId)! } : {}),
      }));
      const normalizedCopies = copies.map((copy) => ({ ...copy, sizeBytes: shardSize(copy, copies) }));
      const id = shardId(metadata.name, shard);
      for (const copy of normalizedCopies) {
        if (copy.assignment.state === "STARTED" && copy.node && currentNodes.some((node) => node.id === copy.node!.id)) {
          maxShardSize = Math.max(maxShardSize, copy.sizeBytes);
        }
      }

      for (const copy of normalizedCopies) {
        if (copy.assignment.state !== "UNASSIGNED") continue;
        const perNode = currentNodes.map((node) => nodeDecision(node, allocationDecisions(
          copy,
          normalizedCopies,
          node,
          allocationContext,
          "allocate",
        )));
        const canAllocate = perNode.some((decision) => decision.node_decision === "yes");
        const blockedByDisk = perNode.some((decision) => diskOnlyNo(decision.deciders));
        const requiresMissingTier = needsPolicyTier(metadata, policy, currentNodes, allocationContext.awarenessNodes);
        if (!canAllocate && (blockedByDisk || requiresMissingTier)) {
          unassignedBytes += copy.sizeBytes;
          unassignedShardIds.add(id);
          if (Object.keys(unassignedNodeDecisions).length < MAX_SHARD_DECISIONS) {
            unassignedNodeDecisions[id] = { can_allocate_on_nodes: perNode };
          }
        }
      }

      const startedCopies = normalizedCopies.filter((copy) => copy.assignment.state === "STARTED" && copy.node);
      const candidateCopies = new Map<string, ShardCopy>();
      for (const copy of startedCopies) {
        const remainDecisions = allocationDecisions(copy, normalizedCopies, copy.node!, allocationContext, "remain");
        const canRemain = remainDecisions.every((decision) => decision.decision === "YES");
        const hasTierPreference = typeof indexSetting(metadata, "index.routing.allocation.include._tier_preference") === "string"
          && String(indexSetting(metadata, "index.routing.allocation.include._tier_preference")).length > 0;
        const remainsOnHighestPreferredTier = canRemain
          && !(currentNodes.length === 0 && hasTierPreference && policyOwnsIndex(metadata, policy));
        const otherNodeDecisions = currentNodes
          .filter((node) => node.id !== copy.node!.id)
          .map((node) => nodeDecision(node, allocationDecisions(copy, normalizedCopies, node, allocationContext, "allocate")));
        const canAllocateElsewhere = otherNodeDecisions.some((decision) => decision.node_decision === "yes");
        if (remainsOnHighestPreferredTier || canAllocateElsewhere) continue;
        candidateCopies.set(id, candidateCopies.has(id) ? preferPrimary(candidateCopies.get(id)!, copy) : copy);
      }

      for (const copy of candidateCopies.values()) {
        const remainDecisions = allocationDecisions(copy, normalizedCopies, copy.node!, allocationContext, "remain");
        const assignedToPolicyNodes = currentNodes.some((node) => node.id === copy.node!.id);
        if (assignedToPolicyNodes && diskOnlyNo(remainDecisions)) {
          const currentNode = copy.node!;
          const grouped = groupedUnmovable.get(currentNode.id) ?? [];
          grouped.push(copy);
          groupedUnmovable.set(currentNode.id, grouped);
          countedUnmovable.add(id);
          assignedShardIds.add(id);
          if (!Object.hasOwn(assignedNodeDecisions, id) && Object.keys(assignedNodeDecisions).length < MAX_SHARD_DECISIONS) {
            const otherNodeDecisions = currentNodes
              .filter((node) => node.id !== currentNode.id)
              .map((node) => nodeDecision(node, allocationDecisions(copy, normalizedCopies, node, allocationContext, "allocate")));
            assignedNodeDecisions[id] = {
              can_allocate_on_nodes: otherNodeDecisions,
              can_remain_on_current_node: nodeDecision(currentNode, remainDecisions),
            };
          }
          continue;
        }
        if (countedUnmovable.has(id)) continue;
        const perNode = currentNodes.map((node) => nodeDecision(node, allocationDecisions(
          copy,
          normalizedCopies,
          node,
          allocationContext,
          "allocate",
        )));
        const blockedByDisk = perNode.some((decision) => diskOnlyNo(decision.deciders));
        const requiresMissingTier = needsPolicyTier(metadata, policy, currentNodes, allocationContext.awarenessNodes);
        if (blockedByDisk || requiresMissingTier) {
          unassignedBytes += copy.sizeBytes;
          unassignedShardIds.add(id);
          if (Object.keys(unassignedNodeDecisions).length < MAX_SHARD_DECISIONS) {
            unassignedNodeDecisions[id] = {
              can_allocate_on_nodes: perNode,
              can_remain_on_current_node: copy.node
                ? nodeDecision(copy.node, allocationDecisions(copy, normalizedCopies, copy.node, allocationContext, "remain"))
                : undefined,
            };
          }
        }
      }
    }
  }

  for (const [nodeId, copies] of groupedUnmovable) {
    const node = nodeById.get(nodeId);
    const usage = node ? diskUsageInfo(node) : undefined;
    if (!node || !usage) continue;
    const highThreshold = diskWatermarkFreeBytes(usage.total_bytes, allocationContext.clusterSettings, "high");
    const missing = highThreshold - usage.free_bytes;
    assignedBytes += Math.max(missing, Math.min(...copies.map((copy) => copy.sizeBytes)));
  }

  const totalRequired = assignedBytes + unassignedBytes;
  const summary = totalRequired > 0
    ? `not enough storage available, needs ${formatBytes(totalRequired)}`
    : "storage ok";
  const capacity = sizeCapacity(currentStorage, totalRequired, maxShardSize, allocationContext.clusterSettings);
  return {
    capacity,
    summary,
    details: {
      unassigned: unassignedBytes,
      unassigned_shards: [...unassignedShardIds].sort().slice(0, MAX_REASON_SHARDS),
      unassigned_shards_count: unassignedShardIds.size,
      assigned: assignedBytes,
      assigned_shards: [...assignedShardIds].sort().slice(0, MAX_REASON_SHARDS),
      assigned_shards_count: assignedShardIds.size,
      unassigned_node_decisions: unassignedNodeDecisions,
      assigned_node_decisions: assignedNodeDecisions,
    },
  };
}
