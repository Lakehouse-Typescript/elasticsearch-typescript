import { badRequest } from "./errors.js";
import type { IndexMetadata, ShardAllocationAssignment } from "./types.js";

export const INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING = "index.unassigned.node_left.delayed_timeout";
export const DEFAULT_NODE_LEFT_DELAY_MILLISECONDS = 60_000;

const DURATION_UNITS: Record<string, number> = {
  ms: 1,
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
  w: 604_800_000,
};

function flattenSettings(settings: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(settings)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (value !== null && typeof value === "object" && !Array.isArray(value)) {
      Object.assign(flattened, flattenSettings(value as Record<string, unknown>, path));
    } else {
      flattened[path] = value;
    }
  }
  return flattened;
}

export function parseNodeLeftAllocationDelay(value: unknown, setting = INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING): number {
  if (value === -1) return 0;
  const text = typeof value === "number" ? `${value}ms` : typeof value === "string" ? value.trim().toLowerCase() : "";
  if (text === "-1") return 0;
  const match = /^([+]?(?:\d+(?:\.\d*)?|\.\d+))\s*(ms|s|m|h|d|w)?$/u.exec(text);
  if (!match) throw badRequest(`failed to parse duration value [${String(value)}] for setting [${setting}]`);
  const duration = Number(match[1]) * (DURATION_UNITS[match[2] ?? "ms"] ?? 1);
  if (!Number.isFinite(duration) || duration < 0 || duration > Number.MAX_SAFE_INTEGER) {
    throw badRequest(`invalid duration value [${String(value)}] for setting [${setting}]`);
  }
  return Math.trunc(duration);
}

export function validateNodeLeftAllocationDelay(value: unknown, setting = INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING): void {
  parseNodeLeftAllocationDelay(value, setting);
}

export function formatNodeLeftAllocationDelay(milliseconds: number): string {
  if (milliseconds > 0 && milliseconds % 604_800_000 === 0) return `${milliseconds / 604_800_000}w`;
  if (milliseconds > 0 && milliseconds % 86_400_000 === 0) return `${milliseconds / 86_400_000}d`;
  if (milliseconds > 0 && milliseconds % 3_600_000 === 0) return `${milliseconds / 3_600_000}h`;
  if (milliseconds > 0 && milliseconds % 60_000 === 0) return `${milliseconds / 60_000}m`;
  if (milliseconds > 0 && milliseconds % 1_000 === 0) return `${milliseconds / 1_000}s`;
  return `${milliseconds}ms`;
}

export function nodeLeftAllocationDelay(metadata: IndexMetadata): number {
  const settings = flattenSettings(metadata.settings);
  const value = settings[INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING]
    ?? settings[INDEX_UNASSIGNED_NODE_LEFT_DELAY_SETTING.slice("index.".length)];
  return value === undefined ? DEFAULT_NODE_LEFT_DELAY_MILLISECONDS : parseNodeLeftAllocationDelay(value);
}

export function delayedAllocationState(
  metadata: IndexMetadata,
  assignment: Pick<ShardAllocationAssignment, "primary" | "unassignedReason" | "unassignedAt">,
  now = Date.now(),
): { delayed: boolean; configuredDelay: number; remainingDelay: number } {
  const configuredDelay = nodeLeftAllocationDelay(metadata);
  const unassignedAt = assignment.unassignedAt;
  const remainingDelay = assignment.primary || assignment.unassignedReason !== "NODE_LEFT" || configuredDelay <= 0
    || unassignedAt === undefined
    ? 0
    : Math.max(0, configuredDelay - Math.max(0, now - unassignedAt));
  return { delayed: remainingDelay > 0, configuredDelay, remainingDelay };
}
