import { primaryShardCount } from "./routing.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata, ShardAllocationAssignment } from "./types.js";

export interface ShardCopyAllocation {
  index: string;
  shard: number;
  copy: number;
  primary: boolean;
  state: "STARTED" | "UNASSIGNED";
  node?: ClusterNodeInfo;
  allocationId?: string;
  unassignedReason?: "INDEX_CREATED" | "NODE_LEFT" | "REPLICA_ADDED" | "REROUTE_CANCELLED";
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

function replicaCount(metadata: IndexMetadata): number {
  const value = Number(setting(metadata.settings, "number_of_replicas") ?? 1);
  return Number.isSafeInteger(value) && value > 0 ? value : 0;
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
): ShardAllocationPlan {
  const nodes = [...dataNodes].sort((left, right) => left.id.localeCompare(right.id));
  const loads = new Map(nodes.map((node) => [node.id, 0]));
  const plan: ShardAllocationPlan = new Map();
  const assignmentsByCopy = new Map(assignments.map((assignment) => [
    assignmentKey(assignment.index, assignment.shard, assignment.copy), assignment,
  ]));
  const nodeById = new Map(nodes.map((node) => [node.id, node]));

  for (const metadata of [...indices].sort((left, right) => left.name.localeCompare(right.name))) {
    const shards = new Map<number, ShardCopyAllocation[]>();
    plan.set(metadata.name, shards);
    if (metadata.state === "closed") continue;
    const count = primaryShardCount(metadata);
    const replicas = replicaCount(metadata);
    for (let shard = 0; shard < count; shard += 1) {
      const copies: ShardCopyAllocation[] = [];
      const usedNodeIds = new Set<string>();
      const rotation = nodes.length === 0 ? 0 : rotationFor(metadata.name, shard, nodes.length);
      for (let copy = 0; copy <= replicas; copy += 1) {
        const primary = copy === 0;
        const assignment = assignmentsByCopy.get(assignmentKey(metadata.name, shard, copy));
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

        const requestedNode = assignment?.nodeId ? nodeById.get(assignment.nodeId) : undefined;
        const node = requestedNode && !usedNodeIds.has(requestedNode.id)
          ? requestedNode
          : selectNode(nodes, usedNodeIds, loads, nodes.length === 0 ? 0 : (rotation + copy) % nodes.length);
        if (!node) {
          copies.push({
            index: metadata.name,
            shard,
            copy,
            primary,
            state: "UNASSIGNED",
            unassignedReason: assignment?.unassignedReason
              ?? (assignment?.nodeId ? "NODE_LEFT" : primary && nodes.length === 0 ? "INDEX_CREATED" : primary ? "NODE_LEFT" : "REPLICA_ADDED"),
          });
          continue;
        }

        usedNodeIds.add(node.id);
        loads.set(node.id, (loads.get(node.id) ?? 0) + 1);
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
        });
      }
      shards.set(shard, copies);
    }
  }
  return plan;
}
