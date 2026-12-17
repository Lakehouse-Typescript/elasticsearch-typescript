import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata } from "./types.js";

export interface AwarenessAllocationCopy {
  state: "STARTED" | "UNASSIGNED";
  node?: ClusterNodeInfo;
}

export interface AwarenessAllocationDecision {
  decider: "awareness";
  decision: "YES" | "NO";
  explanation: string;
  attribute?: string;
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
  const withClusterPrefix = name.startsWith("cluster.") ? name : `cluster.${name}`;
  return flattened[withClusterPrefix];
}

function stringList(value: unknown): string[] {
  return typeof value === "string" ? value.split(",").map((entry) => entry.trim()).filter(Boolean) : [];
}

function forcedValues(settings: Record<string, unknown>, attribute: string): string[] {
  return stringList(settingValue(settings, `cluster.routing.allocation.awareness.force.${attribute}.values`));
}

export function allocationAwarenessDecisions(
  metadata: IndexMetadata,
  targetNode: ClusterNodeInfo,
  copies: AwarenessAllocationCopy[],
  dataNodes: ClusterNodeInfo[],
  clusterSettings: Record<string, unknown> = {},
  currentNode?: ClusterNodeInfo,
): AwarenessAllocationDecision[] {
  const attributes = stringList(settingValue(clusterSettings, "cluster.routing.allocation.awareness.attributes"));
  if (attributes.length === 0) return [];

  const decisions: AwarenessAllocationDecision[] = [];
  const configuredReplicas = Number(metadata.settings["index.number_of_replicas"] ?? metadata.settings.number_of_replicas ?? 1);
  const shardCopyCount = Number.isSafeInteger(configuredReplicas) && configuredReplicas >= 0 ? configuredReplicas + 1 : 1;
  for (const attribute of attributes) {
    const targetValue = targetNode.attributes?.[attribute];
    if (targetValue === undefined) {
      decisions.push({
        decider: "awareness",
        decision: "NO",
        attribute,
        explanation: `node [${targetNode.name}] does not contain the awareness attribute [${attribute}]`,
      });
      continue;
    }

    const actualValues = new Set(dataNodes
      .map((node) => node.attributes?.[attribute])
      .filter((value): value is string => value !== undefined));
    const forced = forcedValues(clusterSettings, attribute);
    const valueCount = new Set([...actualValues, ...forced]).size;
    const maximumCopies = valueCount === 0 ? shardCopyCount : Math.ceil(shardCopyCount / valueCount);
    const copiesOnTargetValue = copies.filter((copy) => copy.state === "STARTED"
      && copy.node?.attributes?.[attribute] === targetValue).length;
    const currentValue = currentNode?.attributes?.[attribute];
    const proposedCopiesOnValue = copiesOnTargetValue + (currentNode && currentValue === targetValue ? 0 : 1);
    if (proposedCopiesOnValue > maximumCopies) {
      decisions.push({
        decider: "awareness",
        decision: "NO",
        attribute,
        explanation: `allocation would place [${proposedCopiesOnValue}] shard copies on [${attribute}=${targetValue}], above the limit of [${maximumCopies}] across [${valueCount}] awareness values`,
      });
    } else {
      decisions.push({
        decider: "awareness",
        decision: "YES",
        attribute,
        explanation: `node [${targetNode.name}] meets the copy limit for awareness attribute [${attribute}]`,
      });
    }
  }
  return decisions;
}
