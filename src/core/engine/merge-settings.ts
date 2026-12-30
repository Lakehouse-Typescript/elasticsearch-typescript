import { availableParallelism } from "node:os";
import { badRequest } from "../errors.js";
import type { VectorSegmentMergePolicy } from "../vector-index.js";
import {
  validateIndexTierPreferenceSettings, withDefaultIndexTierPreference,
} from "../allocation-tiers.js";
import { validateIndexAllocationControlSettings } from "../allocation-controls.js";
import type { VectorIndexSegment } from "../types.js";
import { clone, getSetting } from "./fields.js";

export function settingEnabled(settings: Record<string, unknown>, name: string): boolean {
  const value = getSetting(settings, name);
  return value === true || value === "true";
}

export function byteSizeValue(value: unknown, settingName: string): number {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value !== "string") throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb)?\s*$/i.exec(value);
  if (!match) throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  const amount = Number(match[1]);
  const unit = (match[2] ?? "b").toLowerCase();
  const multiplier = unit === "tb" ? 1_099_511_627_776
    : unit === "gb" ? 1_073_741_824
      : unit === "mb" ? 1_048_576
        : unit === "kb" ? 1_024 : 1;
  const bytes = amount * multiplier;
  if (!Number.isFinite(bytes) || bytes < 1) throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  return bytes;
}

export function indexSettingsWithDefaults(
  settings: Record<string, unknown> = {},
  defaultTierPreference?: string,
): Record<string, unknown> {
  const settingsWithTier = withDefaultIndexTierPreference(settings, defaultTierPreference);
  const topMetricsMaxSize = getSetting(settingsWithTier, "index.top_metrics_max_size") ?? settingsWithTier.top_metrics_max_size;
  const resolved = {
    ...clone(settingsWithTier),
    "index.number_of_shards": getSetting(settingsWithTier, "index.number_of_shards") ?? settingsWithTier.number_of_shards ?? 1,
    "index.number_of_replicas": getSetting(settingsWithTier, "index.number_of_replicas") ?? settingsWithTier.number_of_replicas ?? 1,
    "index.translog.flush_threshold_size": getSetting(settingsWithTier, "index.translog.flush_threshold_size") ?? "10gb",
    ...(topMetricsMaxSize === undefined ? {} : { "index.top_metrics_max_size": topMetricsMaxSize }),
    ...(getSetting(settingsWithTier, "index.number_of_routing_shards") === undefined && settingsWithTier.number_of_routing_shards === undefined
      ? {}
      : { "index.number_of_routing_shards": getSetting(settingsWithTier, "index.number_of_routing_shards") ?? settingsWithTier.number_of_routing_shards }),
  };
  const excludeSourceVectors = getSetting(resolved, "index.mapping.exclude_source_vectors");
  if (excludeSourceVectors !== undefined
    && excludeSourceVectors !== true && excludeSourceVectors !== false
    && excludeSourceVectors !== "true" && excludeSourceVectors !== "false") {
    throw badRequest("index setting [index.mapping.exclude_source_vectors] must be a boolean");
  }
  validateTopMetricsMaxSize(resolved);
  validateIndexAllocationControlSettings(resolved);
  validateIndexTierPreferenceSettings(resolved);
  validateVectorSegmentMergePolicySettings(resolved);
  return resolved;
}

export function validateTopMetricsMaxSize(settings: Record<string, unknown>): void {
  const value = getSetting(settings, "index.top_metrics_max_size");
  if (value === undefined || value === null) return;
  const maximum = typeof value === "number" ? value
    : typeof value === "string" && /^\d+$/u.test(value) ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > 2_147_483_647) {
    throw badRequest("index setting [index.top_metrics_max_size] must be a positive integer");
  }
}

export function validateVectorSegmentMergePolicySettings(settings: Record<string, unknown>): void {
  try {
    vectorSegmentMergePolicy(settings);
  } catch (error) {
    if (error instanceof RangeError) throw badRequest(error.message);
    throw error;
  }
}

function mergePolicyByteSize(value: unknown, settingName: string, allowZero = false): number {
  let bytes: number;
  if (typeof value === "number" && Number.isFinite(value)) {
    bytes = value;
  } else if (typeof value === "string") {
    const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)?\s*$/i.exec(value);
    if (!match) throw new RangeError(`index setting [${settingName}] must be a valid byte size`);
    const unit = (match[2] ?? "b").toLowerCase();
    const multiplier = unit === "pb" ? 1_125_899_906_842_624
      : unit === "tb" ? 1_099_511_627_776
        : unit === "gb" ? 1_073_741_824
          : unit === "mb" ? 1_048_576
            : unit === "kb" ? 1_024 : 1;
    bytes = Number(match[1]) * multiplier;
  } else {
    throw new RangeError(`index setting [${settingName}] must be a valid byte size`);
  }
  if (!Number.isSafeInteger(bytes) || bytes < (allowZero ? 0 : 1)) {
    throw new RangeError(`index setting [${settingName}] must be ${allowZero ? "a non-negative" : "a positive"} byte size`);
  }
  return bytes;
}

function mergePolicyNumber(
  settings: Record<string, unknown>,
  settingName: string,
  defaultValue: number,
  minimum: number,
  maximum = Number.POSITIVE_INFINITY,
  integer = false,
): number {
  const value = getSetting(settings, settingName) ?? defaultValue;
  const parsed = typeof value === "number" ? value : typeof value === "string" && value.trim() ? Number(value) : Number.NaN;
  if (!Number.isFinite(parsed) || parsed < minimum || parsed > maximum || (integer && !Number.isSafeInteger(parsed))) {
    const bounds = Number.isFinite(maximum) ? `[${minimum}, ${maximum}]` : `at least [${minimum}]`;
    throw new RangeError(`index setting [${settingName}] must be ${integer ? "an integer " : ""}${bounds}`);
  }
  return parsed;
}

export function vectorSegmentMergePolicy(settings: Record<string, unknown>): VectorSegmentMergePolicy {
  const rawType = getSetting(settings, "index.merge.policy.type");
  const typeName = typeof rawType === "string" ? rawType.toLowerCase() : "unset";
  if (!["unset", "tiered", "time_based"].includes(typeName)) {
    throw new RangeError("index setting [index.merge.policy.type] must be one of [unset, tiered, time_based]");
  }
  const type: VectorSegmentMergePolicy["type"] = typeName === "unset"
    ? getSetting(settings, "index.mode") === "time_series" ? "time_based" : "tiered"
    : typeName as VectorSegmentMergePolicy["type"];
  const maximumSetting = getSetting(settings, "index.merge.policy.max_merged_segment");
  const configuredMaximum = maximumSetting === undefined ? 0 : mergePolicyByteSize(maximumSetting, "index.merge.policy.max_merged_segment", true);
  return {
    type,
    mergesEnabled: getSetting(settings, "index.merge.enabled") !== false && getSetting(settings, "index.merge.enabled") !== "false",
    segmentsPerTier: mergePolicyNumber(settings, "index.merge.policy.segments_per_tier", 8, 2),
    maxMergeAtOnce: mergePolicyNumber(settings, "index.merge.policy.max_merge_at_once", 16, 2, Number.POSITIVE_INFINITY, true),
    floorSegmentBytes: mergePolicyByteSize(getSetting(settings, "index.merge.policy.floor_segment") ?? "16mb", "index.merge.policy.floor_segment"),
    maxMergedSegmentBytes: configuredMaximum || (type === "time_based" ? 100 * 1_073_741_824 : 5 * 1_073_741_824),
    mergeFactor: mergePolicyNumber(settings, "index.merge.policy.merge_factor", 32, 2, Number.POSITIVE_INFINITY, true),
    deletesPctAllowed: mergePolicyNumber(settings, "index.merge.policy.deletes_pct_allowed", 20, 5, 50),
    maxMergeAtOnceExplicit: mergePolicyNumber(settings, "index.merge.policy.max_merge_at_once_explicit", 30, 2, Number.POSITIVE_INFINITY, true),
    expungeDeletesAllowedPct: mergePolicyNumber(settings, "index.merge.policy.expunge_deletes_allowed", 10, 0, 100),
  };
}

export interface BackgroundVectorMergeJob {
  id: number;
  key: string;
  indexName: string;
  indexUuid: string;
  shardId: number;
  vectorSegmentCount: number;
  selectedDocumentSequenceNumbers: Array<[string, number]>;
  mappingVersion: number | undefined;
  settingsVersion: number | undefined;
  vectorSegments: VectorIndexSegment[];
  vectorSegmentOrder: Array<number | null>;
}

export interface BackgroundVectorMergeResult {
  id: number;
  merged?: boolean;
  mergedSegment?: VectorIndexSegment;
  error?: string;
}

export function vectorMergeWorkerLimit(processorCount = availableParallelism()): number {
  if (!Number.isSafeInteger(processorCount) || processorCount < 1) {
    throw new RangeError("vector merge processor count must be a positive integer");
  }
  return Math.max(1, Math.floor(processorCount / 2));
}

export function vectorSegmentsFromMergeResult(
  job: BackgroundVectorMergeJob,
  result: BackgroundVectorMergeResult,
): VectorIndexSegment[] | undefined {
  if (!job.vectorSegmentOrder) return undefined;
  const positions = new Set<number>();
  const segments: VectorIndexSegment[] = [];
  let insertedMergedSegment = false;
  for (const position of job.vectorSegmentOrder) {
    if (position === null) {
      if (!result.mergedSegment || insertedMergedSegment) return undefined;
      segments.push(result.mergedSegment);
      insertedMergedSegment = true;
      continue;
    }
    if (!Number.isSafeInteger(position) || position < 0 || position >= job.vectorSegments.length || positions.has(position)) {
      return undefined;
    }
    positions.add(position);
    segments.push(job.vectorSegments[position]!);
  }
  if ((result.mergedSegment !== undefined) !== insertedMergedSegment) return undefined;
  return segments;
}

export function settingsReferenceSynonymSet(value: unknown, id: string): boolean {
  if (Array.isArray(value)) return value.some((entry) => settingsReferenceSynonymSet(entry, id));
  if (!value || typeof value !== "object") return false;
  return Object.entries(value as Record<string, unknown>).some(([key, entry]) =>
    key === "synonyms_set" && entry === id || settingsReferenceSynonymSet(entry, id));
}
