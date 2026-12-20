import { badRequest } from "./errors.js";
import type { ClusterNodeInfo } from "./cluster.js";
import type { IndexMetadata, ShardAllocationAssignment } from "./types.js";

export type DiskThresholdStage = "low" | "high" | "flood_stage" | "flood_stage.frozen";
export type DiskDecisionMode = "allocate" | "remain";

export interface DiskAllocationDecision {
  decider: "disk_threshold";
  decision: "YES" | "NO";
  explanation: string;
  setting?: string;
  totalBytes?: number;
  availableBytes?: number;
  usedPercent?: number;
  thresholdFreeBytes?: number;
}

export interface DiskUsageInfo {
  path: string;
  total_bytes: number;
  used_bytes: number;
  free_bytes: number;
  free_disk_percent: number;
  used_disk_percent: number;
}

export const DISK_THRESHOLD_ENABLED_SETTING = "cluster.routing.allocation.disk.threshold_enabled";
export const DISK_LOW_WATERMARK_SETTING = "cluster.routing.allocation.disk.watermark.low";
export const DISK_HIGH_WATERMARK_SETTING = "cluster.routing.allocation.disk.watermark.high";
export const DISK_FLOOD_STAGE_WATERMARK_SETTING = "cluster.routing.allocation.disk.watermark.flood_stage";
export const DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING = "cluster.routing.allocation.disk.watermark.flood_stage.frozen";
export const DISK_LOW_HEADROOM_SETTING = "cluster.routing.allocation.disk.watermark.low.max_headroom";
export const DISK_HIGH_HEADROOM_SETTING = "cluster.routing.allocation.disk.watermark.high.max_headroom";
export const DISK_FLOOD_STAGE_HEADROOM_SETTING = "cluster.routing.allocation.disk.watermark.flood_stage.max_headroom";
export const DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING = "cluster.routing.allocation.disk.watermark.flood_stage.frozen.max_headroom";
export const DISK_REROUTE_INTERVAL_SETTING = "cluster.routing.allocation.disk.reroute_interval";

export const DISK_CLUSTER_SETTING_DEFAULTS: Record<string, unknown> = {
  [DISK_THRESHOLD_ENABLED_SETTING]: true,
  [DISK_LOW_WATERMARK_SETTING]: "85%",
  [DISK_HIGH_WATERMARK_SETTING]: "90%",
  [DISK_FLOOD_STAGE_WATERMARK_SETTING]: "95%",
  [DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING]: "95%",
  [DISK_LOW_HEADROOM_SETTING]: "200GB",
  [DISK_HIGH_HEADROOM_SETTING]: "150GB",
  [DISK_FLOOD_STAGE_HEADROOM_SETTING]: "100GB",
  [DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING]: "20GB",
  [DISK_REROUTE_INTERVAL_SETTING]: "60s",
};

type DiskWatermark = { kind: "ratio"; value: number } | { kind: "bytes"; value: number };

const WATERMARK_SETTINGS = [
  DISK_LOW_WATERMARK_SETTING,
  DISK_HIGH_WATERMARK_SETTING,
  DISK_FLOOD_STAGE_WATERMARK_SETTING,
] as const;

const WATERMARK_HEADROOM_SETTINGS = [
  DISK_LOW_HEADROOM_SETTING,
  DISK_HIGH_HEADROOM_SETTING,
  DISK_FLOOD_STAGE_HEADROOM_SETTING,
] as const;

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

function settingsValues(settings: Record<string, unknown>): Record<string, unknown> {
  return flattenSettings(settings);
}

function parseByteSize(value: unknown, setting: string): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value !== "string") throw badRequest(`[${setting}] must be a byte size`);
  const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)?\s*$/i.exec(value);
  if (!match) throw badRequest(`[${setting}] must be a byte size`);
  const unit = (match[2] ?? "b").toLowerCase();
  const multiplier = unit === "pb" ? 1_125_899_906_842_624
    : unit === "tb" ? 1_099_511_627_776
      : unit === "gb" ? 1_073_741_824
        : unit === "mb" ? 1_048_576
          : unit === "kb" ? 1_024 : 1;
  const bytes = Number(match[1]) * multiplier;
  if (!Number.isSafeInteger(Math.ceil(bytes))) throw badRequest(`[${setting}] exceeds the supported byte range`);
  return Math.ceil(bytes);
}

function parseMaxHeadroom(value: unknown, setting: string): number {
  if (value === -1 || value === "-1" || value === "-1b") return -1;
  return parseByteSize(value, setting);
}

function parseWatermark(value: unknown, setting: string): DiskWatermark {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= 1) {
    return { kind: "ratio", value };
  }
  if (typeof value !== "string") throw badRequest(`[${setting}] must be a percentage, ratio, or byte size`);
  const trimmed = value.trim();
  const percent = /^(\d+(?:\.\d+)?)\s*%$/.exec(trimmed);
  if (percent) {
    const number = Number(percent[1]);
    if (number < 0 || number > 100) throw badRequest(`[${setting}] percentage must be between [0%] and [100%]`);
    return { kind: "ratio", value: number / 100 };
  }
  if (/^(?:0(?:\.\d+)?|1(?:\.0+)?)$/.test(trimmed)) {
    const ratio = Number(trimmed);
    return { kind: "ratio", value: ratio };
  }
  return { kind: "bytes", value: parseByteSize(trimmed, setting) };
}

function headroomValue(
  settings: Record<string, unknown>,
  watermarkSetting: string,
  headroomSetting: string,
  defaultHeadroom: string,
): number {
  const value = settings[headroomSetting];
  if (value !== undefined) return parseMaxHeadroom(value, headroomSetting);
  if (Object.hasOwn(settings, watermarkSetting)) return -1;
  return parseMaxHeadroom(defaultHeadroom, headroomSetting);
}

export function validateDiskThresholdEnabledValue(value: unknown, setting = DISK_THRESHOLD_ENABLED_SETTING): boolean {
  if (value === true || value === "true") return true;
  if (value === false || value === "false") return false;
  throw badRequest(`[${setting}] must be a boolean`);
}

export function validateDiskWatermarkSettingValue(value: unknown, setting: string): string {
  const parsed = parseWatermark(value, setting);
  return parsed.kind === "ratio" ? `${parsed.value * 100}%` : `${parsed.value}b`;
}

export function validateDiskMaxHeadroomValue(value: unknown, setting: string): string {
  const bytes = parseByteSize(value, setting);
  return `${bytes}b`;
}

export function validateDiskRerouteIntervalValue(value: unknown, setting = DISK_REROUTE_INTERVAL_SETTING): string {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return `${value}ms`;
  if (typeof value !== "string") throw badRequest(`[${setting}] must be a positive time value`);
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d|w)\s*$/i.exec(value);
  if (!match || Number(match[1]) <= 0) throw badRequest(`[${setting}] must be a positive time value`);
  return `${Number(match[1])}${match[2]!.toLowerCase()}`;
}

export function validateDiskWatermarkSettings(settings: Record<string, unknown>): void {
  const values = settingsValues(settings);
  const effective = { ...DISK_CLUSTER_SETTING_DEFAULTS, ...values };
  const low = parseWatermark(effective[DISK_LOW_WATERMARK_SETTING], DISK_LOW_WATERMARK_SETTING);
  const high = parseWatermark(effective[DISK_HIGH_WATERMARK_SETTING], DISK_HIGH_WATERMARK_SETTING);
  const flood = parseWatermark(effective[DISK_FLOOD_STAGE_WATERMARK_SETTING], DISK_FLOOD_STAGE_WATERMARK_SETTING);
  if (low.kind !== high.kind || high.kind !== flood.kind) {
    throw badRequest("disk watermark settings [low], [high], and [flood_stage] must all use percentages or all use byte sizes");
  }
  const ordered = low.kind === "ratio"
    ? low.value <= high.value && high.value <= flood.value
    : low.value >= high.value && high.value >= flood.value;
  if (!ordered) {
    throw badRequest("disk watermark settings must be ordered from [low] to [high] to [flood_stage]");
  }

  for (const setting of [...WATERMARK_HEADROOM_SETTINGS, DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING]) {
    if (values[setting] !== undefined) {
      if (values[setting] === -1 || values[setting] === "-1" || values[setting] === "-1b") {
        throw badRequest(`[${setting}] cannot be set to a negative value`);
      }
      parseMaxHeadroom(values[setting], setting);
    }
  }
  const lowHeadroom = headroomValue(values, DISK_LOW_WATERMARK_SETTING, DISK_LOW_HEADROOM_SETTING, "200GB");
  const highHeadroom = headroomValue(values, DISK_HIGH_WATERMARK_SETTING, DISK_HIGH_HEADROOM_SETTING, "150GB");
  const floodHeadroom = headroomValue(values, DISK_FLOOD_STAGE_WATERMARK_SETTING, DISK_FLOOD_STAGE_HEADROOM_SETTING, "100GB");
  const frozenFlood = parseWatermark(effective[DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING], DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING);
  if (low.kind === "bytes" && WATERMARK_HEADROOM_SETTINGS.some((setting) => values[setting] !== undefined)) {
    throw badRequest("disk watermark max headroom settings require percentage or ratio watermarks");
  }
  if (frozenFlood.kind !== "ratio" && values[DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING] !== undefined) {
    throw badRequest(`[${DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING}] requires a percentage or ratio watermark`);
  }
  if (lowHeadroom >= 0 && highHeadroom < 0) {
    throw badRequest(`[${DISK_HIGH_HEADROOM_SETTING}] must be set when [${DISK_LOW_HEADROOM_SETTING}] is set`);
  }
  if (highHeadroom >= 0 && floodHeadroom < 0) {
    throw badRequest(`[${DISK_FLOOD_STAGE_HEADROOM_SETTING}] must be set when [${DISK_HIGH_HEADROOM_SETTING}] is set`);
  }
  if (lowHeadroom >= 0 && highHeadroom > lowHeadroom) {
    throw badRequest(`[${DISK_HIGH_HEADROOM_SETTING}] must be less than or equal to [${DISK_LOW_HEADROOM_SETTING}]`);
  }
  if (highHeadroom >= 0 && floodHeadroom > highHeadroom) {
    throw badRequest(`[${DISK_FLOOD_STAGE_HEADROOM_SETTING}] must be less than or equal to [${DISK_HIGH_HEADROOM_SETTING}]`);
  }
}

function effectiveSettings(settings: Record<string, unknown>): Record<string, unknown> {
  return { ...DISK_CLUSTER_SETTING_DEFAULTS, ...settingsValues(settings) };
}

function watermarkAndHeadroom(
  settings: Record<string, unknown>,
  stage: DiskThresholdStage,
): { watermark: DiskWatermark; maxHeadroom: number } {
  const values = settingsValues(settings);
  const effective = effectiveSettings(settings);
  const setting = stage === "low" ? DISK_LOW_WATERMARK_SETTING
    : stage === "high" ? DISK_HIGH_WATERMARK_SETTING
      : stage === "flood_stage.frozen" ? DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING
        : DISK_FLOOD_STAGE_WATERMARK_SETTING;
  const headroomSetting = stage === "low" ? DISK_LOW_HEADROOM_SETTING
    : stage === "high" ? DISK_HIGH_HEADROOM_SETTING
      : stage === "flood_stage.frozen" ? DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING
        : DISK_FLOOD_STAGE_HEADROOM_SETTING;
  const defaultHeadroom = stage === "low" ? "200GB"
    : stage === "high" ? "150GB"
      : stage === "flood_stage.frozen" ? "20GB" : "100GB";
  return {
    watermark: parseWatermark(effective[setting], setting),
    maxHeadroom: headroomValue(values, setting, headroomSetting, defaultHeadroom),
  };
}

export function diskWatermarkFreeBytes(totalBytes: number, settings: Record<string, unknown>, stage: DiskThresholdStage): number {
  const { watermark, maxHeadroom } = watermarkAndHeadroom(settings, stage);
  if (watermark.kind === "bytes") return watermark.value;
  const usedBytes = Math.ceil(totalBytes * (watermark.value * 100) / 100);
  const freeBytes = Math.max(0, totalBytes - usedBytes);
  return maxHeadroom < 0 ? freeBytes : Math.min(freeBytes, maxHeadroom);
}

export function minimumTotalSizeBelowLowWatermark(usedBytes: number, settings: Record<string, unknown> = {}): number {
  const { watermark, maxHeadroom } = watermarkAndHeadroom(settings, "low");
  if (watermark.kind === "bytes") return Math.ceil(usedBytes + watermark.value);
  if (watermark.value >= 1) return Math.ceil(usedBytes);
  const byPercentage = Math.ceil(usedBytes / watermark.value);
  return maxHeadroom < 0 ? byPercentage : Math.min(byPercentage, Math.ceil(usedBytes + maxHeadroom));
}

export function diskThresholdsEnabled(settings: Record<string, unknown> = {}): boolean {
  const value = settingsValues(settings)[DISK_THRESHOLD_ENABLED_SETTING]
    ?? DISK_CLUSTER_SETTING_DEFAULTS[DISK_THRESHOLD_ENABLED_SETTING];
  return value === true || value === "true";
}

export function diskRerouteIntervalMilliseconds(settings: Record<string, unknown> = {}): number {
  const value = settingsValues(settings)[DISK_REROUTE_INTERVAL_SETTING]
    ?? DISK_CLUSTER_SETTING_DEFAULTS[DISK_REROUTE_INTERVAL_SETTING];
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value !== "string") return 60_000;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/i.exec(value.trim());
  if (!match) return 60_000;
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000
    : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  return amount * multiplier;
}

export function diskUsageInfo(node: ClusterNodeInfo): DiskUsageInfo | undefined {
  const metrics = node.metrics;
  if (!metrics || !Number.isFinite(metrics.fsTotalBytes) || !Number.isFinite(metrics.fsAvailableBytes)
    || metrics.fsTotalBytes <= 0 || metrics.fsAvailableBytes < 0) return undefined;
  const totalBytes = metrics.fsTotalBytes;
  const freeBytes = Math.min(metrics.fsAvailableBytes, totalBytes);
  const usedBytes = Math.max(0, totalBytes - freeBytes);
  const freePercent = freeBytes / totalBytes * 100;
  const usedPercent = 100 - freePercent;
  return {
    path: metrics.dataPath,
    total_bytes: totalBytes,
    used_bytes: usedBytes,
    free_bytes: freeBytes,
    free_disk_percent: freePercent,
    used_disk_percent: usedPercent,
  };
}

function diskWatermarkIgnored(metadata: IndexMetadata): boolean {
  const indexSettings = settingsValues(metadata.settings);
  const value = indexSettings["index.routing.allocation.disk.watermark.ignore"];
  return value === true || value === "true";
}

function isFrozenDataNode(node: ClusterNodeInfo): boolean {
  return node.roles.includes("data_frozen");
}

export interface DiskWatermarkBlockChanges {
  set: string[];
  clear: string[];
}

export function diskWatermarkBlockChanges(
  indices: IndexMetadata[],
  assignments: ShardAllocationAssignment[],
  nodes: ClusterNodeInfo[],
  settings: Record<string, unknown> = {},
): DiskWatermarkBlockChanges {
  const set: string[] = [];
  const clear: string[] = [];
  const enabled = diskThresholdsEnabled(settings);
  const nodeById = new Map(nodes.map((node) => [node.id, node]));
  const assignmentsByIndex = new Map<string, ShardAllocationAssignment[]>();
  for (const assignment of assignments) {
    if (assignment.state !== "STARTED" || !assignment.nodeId) continue;
    const copies = assignmentsByIndex.get(assignment.index) ?? [];
    copies.push(assignment);
    assignmentsByIndex.set(assignment.index, copies);
  }

  for (const metadata of indices) {
    const currentlyBlocked = settingsValues(metadata.settings)["index.blocks.read_only_allow_delete"] === true
      || settingsValues(metadata.settings)["index.blocks.read_only_allow_delete"] === "true";
    if (!enabled) {
      if (currentlyBlocked) clear.push(metadata.name);
      continue;
    }
    const indexSettings = settingsValues(metadata.settings);
    const indexWriteBlocked = indexSettings["index.blocks.write"] === true || indexSettings["index.blocks.write"] === "true"
      || indexSettings["index.blocks.read_only"] === true || indexSettings["index.blocks.read_only"] === "true";

    const assignedNodeIds = [...new Set((assignmentsByIndex.get(metadata.name) ?? []).map((assignment) => assignment.nodeId!))];
    const usages = assignedNodeIds.map((nodeId) => {
      const node = nodeById.get(nodeId);
      const usage = node && diskUsageInfo(node);
      return node && usage ? { node, usage } : undefined;
    });
    const hasFloodedNode = usages.some((entry) => {
      if (!entry || isFrozenDataNode(entry.node)) return false;
      return entry.usage.free_bytes < diskWatermarkFreeBytes(entry.usage.total_bytes, settings, "flood_stage");
    });
    if (hasFloodedNode) {
      if (!currentlyBlocked && !indexWriteBlocked) set.push(metadata.name);
      continue;
    }
    if (!currentlyBlocked) continue;

    const anyAssignedNodePreventsRelease = usages.some((entry) => entry === undefined
      || !isFrozenDataNode(entry.node)
        && entry.usage.free_bytes < diskWatermarkFreeBytes(entry.usage.total_bytes, settings, "high"));
    if (assignedNodeIds.length === 0 || !anyAssignedNodePreventsRelease) clear.push(metadata.name);
  }
  return { set, clear };
}

function decision(
  value: "YES" | "NO",
  explanation: string,
  usage?: DiskUsageInfo,
  setting?: string,
  thresholdFreeBytes?: number,
): DiskAllocationDecision {
  return {
    decider: "disk_threshold",
    decision: value,
    explanation,
    ...(setting ? { setting } : {}),
    ...(usage ? {
      totalBytes: usage.total_bytes,
      availableBytes: usage.free_bytes,
      usedPercent: usage.used_disk_percent,
    } : {}),
    ...(thresholdFreeBytes === undefined ? {} : { thresholdFreeBytes }),
  };
}

export function allocationDiskDecision(
  metadata: IndexMetadata,
  node: ClusterNodeInfo,
  settings: Record<string, unknown> = {},
  mode: DiskDecisionMode = "allocate",
  shardSizeBytes = 0,
  primary = false,
  unassignedReason?: string,
): DiskAllocationDecision {
  if (!diskThresholdsEnabled(settings)) return decision("YES", "the disk threshold decider is disabled");
  if (diskWatermarkIgnored(metadata)) {
    return decision("YES", "disk watermarks are ignored on this index");
  }
  const usage = diskUsageInfo(node);
  if (!usage) return decision("YES", "disk usages are unavailable");

  const highThreshold = diskWatermarkFreeBytes(usage.total_bytes, settings, "high");
  if (mode === "remain") {
    return usage.free_bytes < highThreshold
      ? decision("NO", `the shard cannot remain on this node because free space [${usage.free_bytes}b] is below the high watermark threshold [${highThreshold}b]`, usage, DISK_HIGH_WATERMARK_SETTING, highThreshold)
      : decision("YES", `there is enough disk on this node for the shard to remain, free: [${usage.free_bytes}b]`, usage, DISK_HIGH_WATERMARK_SETTING, highThreshold);
  }

  const lowThreshold = diskWatermarkFreeBytes(usage.total_bytes, settings, "low");
  const newPrimary = primary && unassignedReason === "INDEX_CREATED";
  if (usage.free_bytes < lowThreshold && !(newPrimary && usage.free_bytes > highThreshold)) {
    return decision("NO", `the node is above the low watermark and has less than the required [${lowThreshold}b] free space`, usage, DISK_LOW_WATERMARK_SETTING, lowThreshold);
  }
  const freeAfterShard = usage.free_bytes - Math.max(0, shardSizeBytes);
  if (freeAfterShard < highThreshold) {
    return decision("NO", `allocating the shard would bring the node above the high watermark with [${freeAfterShard}b] free, below the required [${highThreshold}b]`, usage, DISK_HIGH_WATERMARK_SETTING, highThreshold);
  }
  return decision("YES", `enough disk for the shard on this node, free: [${usage.free_bytes}b]`, usage, undefined, highThreshold);
}

export function diskNodeInfo(node: ClusterNodeInfo): Record<string, unknown> | undefined {
  const usage = diskUsageInfo(node);
  if (!usage) return undefined;
  return {
    node_name: node.name,
    least_available: usage,
    most_available: usage,
  };
}
