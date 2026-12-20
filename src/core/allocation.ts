import { primaryShardCount } from "./routing.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata, ShardAllocationAssignment } from "./types.js";
import { allocationFilterDecisions } from "./allocation-filters.js";
import { allocationAwarenessDecisions } from "./allocation-awareness.js";
import { allocationTierDecisions } from "./allocation-tiers.js";
import { allocationDiskDecision } from "./allocation-disk.js";
import { allocationBalanceWeights } from "./allocation-balancing.js";
import { allocationRebalanceLimits } from "./allocation-concurrency.js";
import { allocationSameShardHostDecision } from "./allocation-same-shard.js";
import { effectiveIndexReplicaCount } from "./index-replicas.js";
import { delayedAllocationState } from "./allocation-delay.js";
import {
  allocationAllowRebalanceDecision,
  allocationEnableDecision,
  allocationMaxRetryDecision,
  allocationRebalanceDecision,
  allocationShardLimitAllowsCounts,
  indexRecoveryPriority,
} from "./allocation-controls.js";

export interface ShardCopyAllocation {
  index: string;
  shard: number;
  copy: number;
  primary: boolean;
  state: "STARTED" | "UNASSIGNED";
  node?: ClusterNodeInfo;
  allocationId?: string;
  unassignedReason?: "INDEX_CREATED" | "NODE_LEFT" | "REPLICA_ADDED" | "REROUTE_CANCELLED" | "ALLOCATION_FAILED" | "MANUAL_ALLOCATION";
  unassignedAt?: number;
  unassignedFromNodeId?: string;
  failedAttempts?: number;
  failedNodeIds?: string[];
  failureDetails?: string;
  lastAllocationStatus?: "no_attempt" | "deciders_no";
  lastAllocatedNodeId?: string;
}

export type ShardAllocationPlan = Map<string, Map<number, ShardCopyAllocation[]>>;

function setting(settings: Record<string, unknown>, name: string): unknown {
  const flat = settings[`index.${name}`] ?? settings[name];
  const nestedIndex = settings.index;
  if (nestedIndex !== null && typeof nestedIndex === "object" && !Array.isArray(nestedIndex)) {
    return flat ?? (nestedIndex as Record<string, unknown>)[name];
  }
  return flat;
}

function rotationFor(index: string, shard: number, nodeCount: number): number {
  let hash = 2166136261;
  for (const character of `${index}\u0000${shard}`) {
    hash ^= character.codePointAt(0) ?? 0;
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0) % nodeCount;
}

function selectNode(
  nodes: ClusterNodeInfo[],
  usedNodeIds: Set<string>,
  loads: Map<string, number>,
  rotation: number,
): ClusterNodeInfo | undefined {
  let selected: ClusterNodeInfo | undefined;
  let selectedLoad = Number.POSITIVE_INFINITY;
  let selectedRank = Number.POSITIVE_INFINITY;
  for (let position = 0; position < nodes.length; position += 1) {
    const node = nodes[(rotation + position) % nodes.length]!;
    if (usedNodeIds.has(node.id)) continue;
    const load = loads.get(node.id) ?? 0;
    if (load < selectedLoad || (load === selectedLoad && position < selectedRank)) {
      selected = node;
      selectedLoad = load;
      selectedRank = position;
    }
  }
  return selected;
}

function assignmentKey(index: string, shard: number, copy: number): string {
  return `${index}\u0000${shard}\u0000${copy}`;
}

function shardKey(index: string, shard: number): string {
  return `${index}\u0000${shard}`;
}

function compareRecoveryPriority(left: IndexMetadata, right: IndexMetadata): number {
  const priorityDifference = indexRecoveryPriority(right) - indexRecoveryPriority(left);
  if (priorityDifference !== 0) return priorityDifference;
  const creationDateOrder = right.createdAt.localeCompare(left.createdAt);
  if (creationDateOrder !== 0) return creationDateOrder;
  return right.name.localeCompare(left.name);
}

export function allocationActivityConditions(plan: ShardAllocationPlan): {
  allPrimaryShardsActive: boolean;
  allShardsActive: boolean;
} {
  let allPrimaryShardsActive = true;
  let allShardsActive = true;
  for (const shards of plan.values()) {
    for (const copies of shards.values()) {
      if (copies.some((copy) => copy.primary && copy.state !== "STARTED")) allPrimaryShardsActive = false;
      if (copies.some((copy) => copy.state !== "STARTED")) allShardsActive = false;
    }
  }
  return { allPrimaryShardsActive, allShardsActive };
}

function rebalancePlan(
  plan: ShardAllocationPlan,
  indices: IndexMetadata[],
  nodes: ClusterNodeInfo[],
  clusterSettings: Record<string, unknown>,
  awarenessNodes: ClusterNodeInfo[],
  loads: Map<string, number>,
  indexLoads: Map<string, Map<string, number>>,
  shardSizes: ReadonlyMap<string, number>,
  diskRelocationAllowed: boolean,
  shardWriteLoads: ReadonlyMap<string, number>,
): void {
  if (nodes.length < 2 || !diskRelocationAllowed
    || allocationAllowRebalanceDecision(clusterSettings, allocationActivityConditions(plan)).decision !== "YES") return;
  const weights = allocationBalanceWeights(clusterSettings);
  const rebalanceLimits = allocationRebalanceLimits(clusterSettings);
  if (rebalanceLimits.standard === 0 && rebalanceLimits.frozen === 0) return;
  const metadataByName = new Map(indices.map((metadata) => [metadata.name, metadata]));
  const nodeDiskLoads = new Map(nodes.map((node) => [node.id, 0]));
  const nodeWriteLoads = new Map(nodes.map((node) => [node.id, 0]));
  const maximumShardSizes = new Map<string, number>();
  for (const metadata of indices) {
    for (let shard = 0; shard < primaryShardCount(metadata); shard += 1) {
      const bytes = Math.max(0, shardSizes.get(shardKey(metadata.name, shard)) ?? 0);
      maximumShardSizes.set(metadata.name, Math.max(maximumShardSizes.get(metadata.name) ?? 0, bytes));
    }
  }
  const shardWriteLoad = (index: string): number => {
    const value = shardWriteLoads.get(index) ?? 0;
    return Number.isFinite(value) && value > 0 ? value : 0;
  };
  let standardRebalances = 0;
  let frozenRebalances = 0;

  while (true) {
    for (const node of nodes) {
      nodeDiskLoads.set(node.id, 0);
      nodeWriteLoads.set(node.id, 0);
    }
    const sourceNodes = [...nodes].sort((left, right) => (loads.get(right.id) ?? 0) - (loads.get(left.id) ?? 0)
      || left.id.localeCompare(right.id));
    const targetNodes = [...nodes].sort((left, right) => (loads.get(left.id) ?? 0) - (loads.get(right.id) ?? 0)
      || left.id.localeCompare(right.id));
    const copiesByNode = new Map(nodes.map((node) => [node.id, [] as ShardCopyAllocation[]]));
    for (const shards of plan.values()) {
      for (const copies of shards.values()) {
        for (const copy of copies) {
          if (copy.state !== "STARTED" || !copy.node) continue;
          copiesByNode.get(copy.node.id)?.push(copy);
          nodeDiskLoads.set(copy.node.id, (nodeDiskLoads.get(copy.node.id) ?? 0)
            + Math.max(0, shardSizes.get(shardKey(copy.index, copy.shard)) ?? 0));
          nodeWriteLoads.set(copy.node.id, (nodeWriteLoads.get(copy.node.id) ?? 0) + shardWriteLoad(copy.index));
        }
      }
    }
    for (const copies of copiesByNode.values()) {
      copies.sort((left, right) => left.index.localeCompare(right.index)
        || left.shard - right.shard || left.copy - right.copy);
    }
    const totalShards = [...loads.values()].reduce((sum, value) => sum + value, 0);
    const averageShards = totalShards / nodes.length;
    const averageDiskUsage = [...nodeDiskLoads.values()].reduce((sum, value) => sum + value, 0) / nodes.length;
    const averageWriteLoad = [...nodeWriteLoads.values()].reduce((sum, value) => sum + value, 0) / nodes.length;
    const averageIndexShards = new Map([...indexLoads].map(([indexName, indexNodeLoads]) => [
      indexName,
      [...indexNodeLoads.values()].reduce((sum, value) => sum + value, 0) / nodes.length,
    ]));
    const nodeWeight = (nodeId: string, indexName: string): number => {
      const indexNodeLoads = indexLoads.get(indexName);
      return weights.shard * ((loads.get(nodeId) ?? 0) - averageShards)
        + weights.index * ((indexNodeLoads?.get(nodeId) ?? 0) - (averageIndexShards.get(indexName) ?? 0))
        + weights.writeLoad * ((nodeWriteLoads.get(nodeId) ?? 0) - averageWriteLoad)
        + weights.diskUsage * ((nodeDiskLoads.get(nodeId) ?? 0) - averageDiskUsage);
    };
    let moved: { copy: ShardCopyAllocation; source: ClusterNodeInfo; target: ClusterNodeInfo; metadata: IndexMetadata } | undefined;

    for (const source of sourceNodes) {
      const sourceIsFrozen = source.roles.includes("data_frozen");
      const currentRebalances = sourceIsFrozen ? frozenRebalances : standardRebalances;
      const rebalanceLimit = sourceIsFrozen ? rebalanceLimits.frozen : rebalanceLimits.standard;
      if (rebalanceLimit !== -1 && currentRebalances >= rebalanceLimit) continue;
      for (const target of targetNodes) {
        if (source.id === target.id) continue;

        const candidates = copiesByNode.get(source.id) ?? [];
        for (const copy of candidates) {
          const metadata = metadataByName.get(copy.index);
          if (!metadata || allocationRebalanceDecision(metadata, copy.primary, clusterSettings).decision !== "YES") continue;
          if (allocationEnableDecision(metadata, copy.primary, "REBALANCE", clusterSettings).decision !== "YES") continue;
          const copies = plan.get(copy.index)?.get(copy.shard) ?? [];
          if (copies.some((other) => other !== copy && other.state === "STARTED" && other.node?.id === target.id)) continue;
          if (!allocationFilterDecisions(metadata, target, clusterSettings).every((decision) => decision.decision === "YES")) continue;
          if (!allocationTierDecisions(metadata, target, awarenessNodes).every((decision) => decision.decision === "YES")) continue;
          if (allocationDiskDecision(
            metadata,
            target,
            clusterSettings,
            "allocate",
            shardSizes.get(shardKey(copy.index, copy.shard)) ?? 0,
            copy.primary,
            "REBALANCE",
          ).decision !== "YES") continue;
          if (!allocationShardLimitAllowsCounts(
            metadata,
            clusterSettings,
            loads.get(target.id) ?? 0,
            indexLoads.get(copy.index)?.get(target.id) ?? 0,
          )) continue;
          if (!allocationAwarenessDecisions(metadata, target, copies, awarenessNodes, clusterSettings, source)
            .every((decision) => decision.decision === "YES")) continue;
          if (allocationSameShardHostDecision(metadata, target, copies, clusterSettings).decision !== "YES") continue;
          const sourceWeight = nodeWeight(source.id, copy.index);
          const targetWeight = nodeWeight(target.id, copy.index);
          const shardSize = maximumShardSizes.get(copy.index) ?? 0;
          const minimumWeightDelta = weights.shard + weights.index
            + weights.writeLoad * shardWriteLoad(copy.index)
            + weights.diskUsage * shardSize;
          if (sourceWeight - targetWeight <= minimumWeightDelta * weights.threshold) continue;
          moved = { copy, source, target, metadata };
          break;
        }
        if (moved) break;
      }
      if (moved) break;
    }

    if (!moved) return;
    moved.copy.node = moved.target;
    moved.copy.allocationId = `${moved.metadata.uuid ?? moved.metadata.createdAt}:${moved.copy.shard}:${moved.target.id}`;
    loads.set(moved.source.id, (loads.get(moved.source.id) ?? 0) - 1);
    loads.set(moved.target.id, (loads.get(moved.target.id) ?? 0) + 1);
    const indexLoad = indexLoads.get(moved.copy.index);
    indexLoad?.set(moved.source.id, (indexLoad.get(moved.source.id) ?? 0) - 1);
    indexLoad?.set(moved.target.id, (indexLoad.get(moved.target.id) ?? 0) + 1);
    if (moved.source.roles.includes("data_frozen")) frozenRebalances += 1;
    else standardRebalances += 1;
  }
}

export function assignmentsFromPlan(plan: ShardAllocationPlan): ShardAllocationAssignment[] {
  const assignments: ShardAllocationAssignment[] = [];
  for (const [index, shards] of plan) {
    for (const [shard, copies] of shards) {
      for (const copy of copies) {
        assignments.push({
          index,
          shard,
          copy: copy.copy,
          primary: copy.primary,
          state: copy.state,
          ...(copy.node ? { nodeId: copy.node.id } : {}),
          ...(copy.allocationId ? { allocationId: copy.allocationId } : {}),
          ...(copy.unassignedReason ? { unassignedReason: copy.unassignedReason } : {}),
          ...(copy.unassignedAt === undefined ? {} : { unassignedAt: copy.unassignedAt }),
          ...(copy.unassignedFromNodeId === undefined ? {} : { unassignedFromNodeId: copy.unassignedFromNodeId }),
          ...(copy.failedAttempts === undefined ? {} : { failedAttempts: copy.failedAttempts }),
          ...(copy.failedNodeIds === undefined ? {} : { failedNodeIds: [...copy.failedNodeIds] }),
          ...(copy.failureDetails === undefined ? {} : { failureDetails: copy.failureDetails }),
          ...(copy.lastAllocationStatus === undefined ? {} : { lastAllocationStatus: copy.lastAllocationStatus }),
          ...(copy.lastAllocatedNodeId === undefined ? {} : { lastAllocatedNodeId: copy.lastAllocatedNodeId }),
        });
      }
    }
  }
  return assignments;
}

export function planShardAllocations(
  indices: IndexMetadata[],
  dataNodes: ClusterNodeInfo[],
  assignments: ShardAllocationAssignment[] = [],
  clusterSettings: Record<string, unknown> = {},
  awarenessNodes: ClusterNodeInfo[] = dataNodes,
  rebalance = true,
  shardSizes: ReadonlyMap<string, number> = new Map(),
  diskRelocationAllowed = true,
  shardWriteLoads: ReadonlyMap<string, number> = new Map(),
  now = Date.now(),
): ShardAllocationPlan {
  const nodes = [...dataNodes].sort((left, right) => left.id.localeCompare(right.id));
  const loads = new Map(nodes.map((node) => [node.id, 0]));
  const indexLoads = new Map<string, Map<string, number>>();
  const plan: ShardAllocationPlan = new Map();
  const assignmentsByCopy = new Map(assignments.map((assignment) => [
    assignmentKey(assignment.index, assignment.shard, assignment.copy), assignment,
  ]));
  const assignmentsByShard = new Map<string, ShardAllocationAssignment[]>();
  for (const assignment of assignments) {
    const key = shardKey(assignment.index, assignment.shard);
    const current = assignmentsByShard.get(key) ?? [];
    current.push(assignment);
    assignmentsByShard.set(key, current);
  }
  const nodeById = new Map(nodes.map((node) => [node.id, node]));

  const stableIndices = [...indices].sort((left, right) => left.name.localeCompare(right.name));
  for (const metadata of stableIndices) plan.set(metadata.name, new Map());
  for (const metadata of [...indices].sort(compareRecoveryPriority)) {
    const shards = plan.get(metadata.name)!;
    if (metadata.state === "closed") continue;
    const count = primaryShardCount(metadata);
    const replicas = effectiveIndexReplicaCount(metadata.settings, awarenessNodes.length);
    const eligibleNodes = nodes.filter((node) => allocationFilterDecisions(metadata, node, clusterSettings)
      .every((decision) => decision.decision === "YES")
      && allocationTierDecisions(metadata, node, awarenessNodes).every((decision) => decision.decision === "YES"));
    const indexLoad = indexLoads.get(metadata.name) ?? new Map<string, number>();
    indexLoads.set(metadata.name, indexLoad);
    for (let shard = 0; shard < count; shard += 1) {
      const copies: ShardCopyAllocation[] = [];
      const usedNodeIds = new Set<string>();
      const rotation = eligibleNodes.length === 0 ? 0 : rotationFor(metadata.name, shard, eligibleNodes.length);
      const shardAssignments = assignmentsByShard.get(shardKey(metadata.name, shard)) ?? [];
      const currentPrimary = assignmentsByCopy.get(assignmentKey(metadata.name, shard, 0));
      const currentPrimaryNode = currentPrimary?.nodeId === undefined
        ? undefined
        : nodeById.get(currentPrimary.nodeId);
      const primaryNodeWasLost = currentPrimary?.state === "UNASSIGNED"
        ? currentPrimary.unassignedReason === "NODE_LEFT"
        : currentPrimary?.state === "STARTED"
          && currentPrimary.nodeId !== undefined
          && currentPrimaryNode === undefined;
      const promotableReplica = primaryNodeWasLost
        ? shardAssignments
          .filter((assignment) => assignment.copy > 0
            && assignment.state === "STARTED"
            && assignment.nodeId !== undefined
            && nodeById.has(assignment.nodeId))
          .sort((left, right) => left.copy - right.copy)[0]
        : undefined;
      const replicasAfterPromotion = promotableReplica
        ? shardAssignments
          .filter((assignment) => assignment.copy > 0
            && assignment !== promotableReplica)
          .sort((left, right) => left.copy - right.copy)
        : [];
      for (let copy = 0; copy <= replicas; copy += 1) {
        const primary = copy === 0;
        const projectedCopies = new Set(copies.map((existingCopy) => existingCopy.copy));
        const copiesForHostCheck = [
          ...copies,
          ...shardAssignments.flatMap((existingAssignment) => {
            if (existingAssignment.state !== "STARTED" || projectedCopies.has(existingAssignment.copy) || !existingAssignment.nodeId) return [];
            const node = nodeById.get(existingAssignment.nodeId);
            return node ? [{ state: "STARTED" as const, node }] : [];
          }),
        ];
        const assignment = copy === 0 && promotableReplica
          ? promotableReplica
          : primaryNodeWasLost && promotableReplica && copy > 0
            ? replicasAfterPromotion[copy - 1] ?? currentPrimary
            : assignmentsByCopy.get(assignmentKey(metadata.name, shard, copy));
        if (assignment?.state === "UNASSIGNED" && assignment.unassignedReason === "REROUTE_CANCELLED") {
          copies.push({
            index: metadata.name,
            shard,
            copy,
            primary,
            state: "UNASSIGNED",
            unassignedReason: assignment.unassignedReason ?? "NODE_LEFT",
          });
          continue;
        }

        const maxRetryDecision = allocationMaxRetryDecision(metadata, assignment ?? {});
        if (maxRetryDecision.decision === "NO") {
          copies.push({
            index: metadata.name,
            shard,
            copy,
            primary,
            state: "UNASSIGNED",
            unassignedReason: "ALLOCATION_FAILED",
            ...(assignment?.failedAttempts === undefined ? {} : { failedAttempts: assignment.failedAttempts }),
            ...(assignment?.failedNodeIds === undefined ? {} : { failedNodeIds: [...assignment.failedNodeIds] }),
            ...(assignment?.failureDetails === undefined ? {} : { failureDetails: assignment.failureDetails }),
            ...(assignment?.lastAllocationStatus === undefined ? {} : { lastAllocationStatus: assignment.lastAllocationStatus }),
            ...(assignment?.lastAllocatedNodeId === undefined ? {} : { lastAllocatedNodeId: assignment.lastAllocatedNodeId }),
          });
          continue;
        }

        const requestedNodeId = assignment?.nodeId
          ?? (assignment?.state === "UNASSIGNED" && assignment.unassignedReason === "NODE_LEFT" ? assignment.unassignedFromNodeId : undefined);
        const requestedNode = requestedNodeId ? nodeById.get(requestedNodeId) : undefined;
        const allocationReason = assignment?.unassignedReason
          ?? (assignment?.state === "STARTED"
            ? assignment.nodeId && !nodeById.has(assignment.nodeId) ? "NODE_LEFT" : undefined
            : assignment?.nodeId && !nodeById.has(assignment.nodeId)
              ? "NODE_LEFT"
              : primary ? "INDEX_CREATED" : "REPLICA_ADDED");
        const unassignedAt = assignment?.unassignedAt ?? (allocationReason === "NODE_LEFT" ? now : undefined);
        const unassignedFromNodeId = assignment?.unassignedFromNodeId
          ?? (assignment?.state === "STARTED" && assignment.nodeId && !nodeById.has(assignment.nodeId) ? assignment.nodeId : undefined);
        const delayState = delayedAllocationState(metadata, {
          primary,
          ...(allocationReason === undefined ? {} : { unassignedReason: allocationReason }),
          ...(unassignedAt === undefined ? {} : { unassignedAt }),
        }, now);
        if (delayState.delayed && requestedNode === undefined) {
          copies.push({
            index: metadata.name,
            shard,
            copy,
            primary,
            state: "UNASSIGNED",
            unassignedReason: "NODE_LEFT",
            ...(unassignedAt === undefined ? {} : { unassignedAt }),
            ...(unassignedFromNodeId === undefined ? {} : { unassignedFromNodeId }),
          });
          continue;
        }
        const shardSizeBytes = shardSizes.get(shardKey(metadata.name, shard)) ?? 0;
        const allocationEnabled = allocationEnableDecision(metadata, primary, allocationReason, clusterSettings).decision === "YES";
        const capacityEligibleNodes = allocationEnabled ? eligibleNodes.filter((candidate) => allocationShardLimitAllowsCounts(
          metadata,
          clusterSettings,
          loads.get(candidate.id) ?? 0,
          indexLoad.get(candidate.id) ?? 0,
        ) && allocationDiskDecision(
          metadata,
          candidate,
          clusterSettings,
          "allocate",
          shardSizeBytes,
          primary,
          allocationReason,
        ).decision === "YES"
        && allocationSameShardHostDecision(metadata, candidate, copiesForHostCheck, clusterSettings).decision === "YES") : [];
        const awarenessEligibleNodes = capacityEligibleNodes.filter((candidate) => allocationAwarenessDecisions(
          metadata,
          candidate,
          copies,
          awarenessNodes,
          clusterSettings,
        ).every((decision) => decision.decision === "YES"));
        const nodeIsEligible = requestedNode !== undefined && eligibleNodes.some((candidate) => candidate.id === requestedNode.id);
        const requestedNodePassesCapacity = requestedNode !== undefined && capacityEligibleNodes.some((candidate) => candidate.id === requestedNode.id);
        const requestedNodePassesAwareness = requestedNode !== undefined
          && awarenessEligibleNodes.some((candidate) => candidate.id === requestedNode.id);
        const requestedNodePassesDisk = requestedNode !== undefined && allocationDiskDecision(
          metadata,
          requestedNode,
          clusterSettings,
          assignment?.state === "STARTED" ? "remain" : "allocate",
          shardSizeBytes,
          primary,
          allocationReason,
        ).decision === "YES";
        const requestedNodePassesSameHost = requestedNode !== undefined
          && allocationSameShardHostDecision(metadata, requestedNode, copiesForHostCheck, clusterSettings).decision === "YES";
        const requestedNodePassesOtherAllocation = requestedNode !== undefined
          && allocationShardLimitAllowsCounts(
            metadata,
            clusterSettings,
            loads.get(requestedNode.id) ?? 0,
            indexLoad.get(requestedNode.id) ?? 0,
          )
          && allocationAwarenessDecisions(metadata, requestedNode, copies, awarenessNodes, clusterSettings)
            .every((decision) => decision.decision === "YES")
          && requestedNodePassesSameHost;
        const deferDiskRelocation = requestedNode !== undefined
          && assignment?.state === "STARTED"
          && !diskRelocationAllowed
          && nodeIsEligible
          && requestedNodePassesOtherAllocation
          && !requestedNodePassesDisk
          && !usedNodeIds.has(requestedNode.id);
        const retainStartedSameHostPlacement = assignment?.state === "STARTED"
          && requestedNode !== undefined && nodeIsEligible && !requestedNodePassesSameHost;
        const node = retainStartedSameHostPlacement
          ? requestedNode
          : deferDiskRelocation
          ? requestedNode
          : requestedNode && assignment?.state === "STARTED" && !allocationEnabled && !usedNodeIds.has(requestedNode.id)
          ? requestedNode
          : requestedNode && nodeIsEligible && requestedNodePassesCapacity && requestedNodePassesAwareness
            && requestedNodePassesDisk && !usedNodeIds.has(requestedNode.id)
          ? requestedNode
          : requestedNode && assignment?.state === "STARTED" && eligibleNodes.length === 0 && !usedNodeIds.has(requestedNode.id)
            ? requestedNode
            : requestedNode && assignment?.state === "STARTED" && capacityEligibleNodes.length === 0 && !usedNodeIds.has(requestedNode.id)
              ? requestedNode
            : requestedNode && assignment?.state === "STARTED" && nodeIsEligible && awarenessEligibleNodes.length === 0 && !usedNodeIds.has(requestedNode.id)
              ? requestedNode
              : selectNode(awarenessEligibleNodes, usedNodeIds, loads, awarenessEligibleNodes.length === 0 ? 0 : (rotation + copy) % awarenessEligibleNodes.length);
        if (!node) {
          copies.push({
            index: metadata.name,
            shard,
            copy,
            primary,
            state: "UNASSIGNED",
            unassignedReason: assignment?.unassignedReason ?? allocationReason ?? (primary ? "INDEX_CREATED" : "REPLICA_ADDED"),
            ...(allocationReason === "NODE_LEFT" && unassignedAt !== undefined ? { unassignedAt } : {}),
            ...(allocationReason === "NODE_LEFT" && unassignedFromNodeId !== undefined ? { unassignedFromNodeId } : {}),
            ...(assignment?.failedAttempts === undefined ? {} : { failedAttempts: assignment.failedAttempts }),
            ...(assignment?.failedNodeIds === undefined ? {} : { failedNodeIds: [...assignment.failedNodeIds] }),
            ...(assignment?.failureDetails === undefined ? {} : { failureDetails: assignment.failureDetails }),
            ...(assignment?.lastAllocationStatus === undefined ? {} : { lastAllocationStatus: assignment.lastAllocationStatus }),
            ...(assignment?.lastAllocatedNodeId === undefined ? {} : { lastAllocatedNodeId: assignment.lastAllocatedNodeId }),
          });
          continue;
        }

        usedNodeIds.add(node.id);
        loads.set(node.id, (loads.get(node.id) ?? 0) + 1);
        indexLoad.set(node.id, (indexLoad.get(node.id) ?? 0) + 1);
        copies.push({
          index: metadata.name,
          shard,
          copy,
          primary,
          state: "STARTED",
          node,
          allocationId: node.id === requestedNode?.id && assignment?.allocationId
            ? assignment.allocationId
            : `${metadata.uuid ?? metadata.createdAt}:${shard}:${node.id}`,
          ...(assignment?.failedAttempts === undefined ? {} : { failedAttempts: assignment.failedAttempts }),
          ...(assignment?.unassignedReason === "MANUAL_ALLOCATION" ? { unassignedReason: "MANUAL_ALLOCATION" } : {}),
        });
      }
      shards.set(shard, copies);
    }
  }
  if (rebalance) rebalancePlan(
    plan,
    indices,
    nodes,
    clusterSettings,
    awarenessNodes,
    loads,
    indexLoads,
    shardSizes,
    diskRelocationAllowed,
    shardWriteLoads,
  );
  return plan;
}
