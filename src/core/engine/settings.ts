import { badRequest } from "../errors.js";
import { DEFAULT_MAX_BUCKETS } from "../aggregation-budget.js";
import {
  BALANCE_CLUSTER_SETTING_DEFAULTS, BALANCE_DISK_USAGE_SETTING, BALANCE_INDEX_SETTING,
  BALANCE_SHARD_SETTING, BALANCE_THRESHOLD_SETTING, BALANCE_WRITE_LOAD_SETTING,
  validateAllocationBalanceFactorValue, validateAllocationBalanceThresholdValue,
} from "../allocation-balancing.js";
import {
  ALLOCATION_CONCURRENCY_DEFAULTS, CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING,
  CLUSTER_CONCURRENT_REBALANCE_SETTING, validateAllocationRebalanceLimit,
} from "../allocation-concurrency.js";
import {
  SAME_SHARD_CLUSTER_SETTING_DEFAULTS, SAME_SHARD_HOST_SETTING, validateSameShardHostValue,
} from "../allocation-same-shard.js";
import {
  ALLOCATION_RECOVERY_DEFAULTS, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
  NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING, NODE_CONCURRENT_RECOVERIES_SETTING,
  NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING, validateAllocationRecoveryLimit,
} from "../allocation-recovery.js";
import {
  CLUSTER_ALLOCATION_ENABLE_SETTING, CLUSTER_ALLOW_REBALANCE_SETTING,
  CLUSTER_REBALANCE_ENABLE_SETTING, CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING,
  validateAllowRebalanceValue, validateAllocationEnableValue, validateRebalanceEnableValue,
  validateTotalShardsPerNodeValue,
} from "../allocation-controls.js";
import {
  DISK_CLUSTER_SETTING_DEFAULTS, DISK_FLOOD_STAGE_HEADROOM_SETTING,
  DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING, DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING,
  DISK_HIGH_HEADROOM_SETTING, DISK_HIGH_WATERMARK_SETTING, DISK_LOW_HEADROOM_SETTING,
  DISK_LOW_WATERMARK_SETTING, DISK_REROUTE_INTERVAL_SETTING, DISK_THRESHOLD_ENABLED_SETTING,
  DISK_FLOOD_STAGE_WATERMARK_SETTING, validateDiskMaxHeadroomValue,
  validateDiskThresholdEnabledValue, validateDiskWatermarkSettingValue,
  validateDiskRerouteIntervalValue,
} from "../allocation-disk.js";
import { ilmDurationMilliseconds } from "../ilm.js";
import { nextSlmExecution } from "../slm.js";
import { normalizeRemoteClusterSetting } from "../remote-clusters.js";
import {
  DEFAULT_DATA_STREAM_LIFECYCLE_ROLLOVER, parseDataStreamRolloverConditions,
  validGlobalRetention,
} from "../data-stream-lifecycle.js";
import { safePathSegments, setSafePathValue } from "../safe-path.js";
import { mergeRecords } from "./ingest-json.js";
import {
  INGEST_PIPELINE_MAX_PIPELINES_SETTING, INGEST_PIPELINE_MAX_SIZE_SETTING,
  INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING, parseIngestPipelineByteSize,
} from "./ingest-limits.js";
import { clone, getSetting, objectRecord } from "./fields.js";
import { deleteNestedSetting } from "./allocation.js";
import { indexSettingsWithDefaults } from "./merge-settings.js";

export function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    safePathSegments(path);
    if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) {
      Object.assign(flattened, flattenSettings(entry as Record<string, unknown>, path));
    } else {
      flattened[path] = entry;
    }
  }
  return flattened;
}

export function normalizeIndexSettingsUpdate(update: Record<string, unknown>): Record<string, unknown> {
  const wrapper = objectRecord(update.settings);
  if (update.settings !== undefined && !wrapper) throw badRequest("index settings [settings] must be an object");
  const source = wrapper ?? update;
  const normalized: Record<string, unknown> = {};
  const addSetting = (name: string, value: unknown): void => {
    const path = name.startsWith("index.") ? name : `index.${name}`;
    safePathSegments(path);
    normalized[path] = clone(value);
    setSafePathValue(normalized, path, value, { cloneValue: clone });
    if (value !== null && typeof value === "object" && !Array.isArray(value)) {
      for (const [nestedName, nestedValue] of Object.entries(flattenSettings(value as Record<string, unknown>))) {
        const nestedPath = `${path}.${nestedName}`;
        normalized[nestedPath] = clone(nestedValue);
        setSafePathValue(normalized, nestedPath, nestedValue, { cloneValue: clone });
      }
    }
  };

  for (const [name, value] of Object.entries(source)) {
    if (name === "index" && value !== null && typeof value === "object" && !Array.isArray(value)) {
      normalized.index = clone(value);
      for (const [nestedName, nestedValue] of Object.entries(flattenSettings(value as Record<string, unknown>))) {
        const path = `index.${nestedName}`;
        normalized[path] = clone(nestedValue);
        setSafePathValue(normalized, path, nestedValue, { cloneValue: clone });
      }
      continue;
    }
    addSetting(name, value);
  }
  return normalized;
}

export function mergeIndexSettingsUpdate(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const merged = mergeRecords(current, update);
  let resetToDefaults = false;
  for (const [name, value] of Object.entries(flattenSettings(update))) {
    if (value !== null) continue;
    resetToDefaults = true;
    deleteNestedSetting(merged, name);
    if (name.startsWith("index.")) deleteNestedSetting(merged, name.slice("index.".length));
  }
  return resetToDefaults ? indexSettingsWithDefaults(merged) : merged;
}

export function indexSettingsMissingFromCurrent(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const missing: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(flattenSettings(update))) {
    if (getSetting(current, name) !== undefined) continue;
    missing[name] = clone(value);
    setSafePathValue(missing, name, value, { cloneValue: clone });
  }
  return missing;
}

export function mergeClusterSettingsScope(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const next = { ...current };
  for (const [key, value] of Object.entries(flattenSettings(update))) {
    if (value === null) delete next[key];
    else next[key] = clone(value);
  }
  return next;
}

const CLUSTER_SETTING_VALIDATORS: Record<string, (value: unknown) => boolean> = {
  "action.destructive_requires_name": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "cluster.blocks.read_only": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "cluster.blocks.read_only_allow_delete": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.otel.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.ecs.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "xpack.metrics.exemplars.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "xpack.otel_data.histogram_field_type": (value) => value === "histogram" || value === "exponential_histogram",
  "search.allow_expensive_queries": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "search.max_buckets": (value) => (typeof value === "number" || typeof value === "string" && value.trim() !== "") && Number.isSafeInteger(Number(value)) && Number(value) >= 0,
  "search.knn_eval.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.rerank.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.rerank.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.completion.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.completion.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.dense_vector.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.dense_vector.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.dense_vector.batch_size": (value) => Number.isSafeInteger(value) && Number(value) >= 1 && Number(value) <= 1_000,
  "esql.command.dense_vector.default_inference_id": (value) => typeof value === "string" && (value.length === 0 || value.trim().length > 0),
  "esql.external.managed_identity.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.query.max_fillnull_fields": (value) => Number.isSafeInteger(value) && Number(value) >= 1 && Number(value) <= 10_000,
  "esql.query.max_branch_count_per_merge": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "xpack.prometheus.query.timeout": (value) => value === -1 || value === "-1"
    || typeof value === "string" && (durationMilliseconds(value) ?? 0) > 0
    || typeof value === "number" && Number.isFinite(value) && value > 0,
  "esql.query.metrics_info_max_time_range": (value) => value === -1 || value === "-1"
    || typeof value === "string" && (durationMilliseconds(value) ?? 0) > 0,
  "ingest.geoip.downloader.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "ingest.geoip.downloader.eager.download": (value) => typeof value === "boolean" || value === "true" || value === "false",
  [INGEST_PIPELINE_MAX_PIPELINES_SETTING]: (value) => Number.isSafeInteger(Number(value))
    && Number(value) >= 1 && Number(value) <= 2_147_483_647,
  [INGEST_PIPELINE_MAX_SIZE_SETTING]: (value) => parseIngestPipelineByteSize(value) !== undefined,
  [INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING]: (value) => parseIngestPipelineByteSize(value) !== undefined,
  "ingest.geoip.downloader.poll.interval": (value) => {
    const duration = durationMilliseconds(value);
    return duration !== undefined && duration >= 86_400_000;
  },
  "slm.retention_schedule": (value) => {
    if (typeof value !== "string") return false;
    try {
      nextSlmExecution(value);
      return true;
    } catch {
      return false;
    }
  },
  "slm.retention_duration": (value) => {
    const duration = ilmDurationMilliseconds(value);
    return duration !== undefined && (duration === -1 || duration >= 0);
  },
  "data_streams.lifecycle.retention.default": validGlobalRetention,
  "data_streams.lifecycle.retention.max": validGlobalRetention,
  "data_streams.lifecycle.retention.failures_default": validGlobalRetention,
  "data_streams.lifecycle.poll_interval": (value) => {
    const duration = ilmDurationMilliseconds(value);
    return duration !== undefined && duration >= 1_000;
  },
  "data_streams.lifecycle.minimum.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "data_streams.failure_store.enabled": (value) => Array.isArray(value)
    && value.every((pattern) => typeof pattern === "string" && pattern.length > 0),
  "cluster.lifecycle.default.rollover": (value) => {
    try {
      parseDataStreamRolloverConditions(value);
      return true;
    } catch {
      return false;
    }
  },
};

export const CLUSTER_SETTING_DEFAULTS: Record<string, unknown> = {
  ...BALANCE_CLUSTER_SETTING_DEFAULTS,
  ...ALLOCATION_CONCURRENCY_DEFAULTS,
  ...SAME_SHARD_CLUSTER_SETTING_DEFAULTS,
  ...ALLOCATION_RECOVERY_DEFAULTS,
  ...DISK_CLUSTER_SETTING_DEFAULTS,
  [CLUSTER_ALLOCATION_ENABLE_SETTING]: "all",
  [CLUSTER_REBALANCE_ENABLE_SETTING]: "all",
  [CLUSTER_ALLOW_REBALANCE_SETTING]: "indices_all_active",
  [CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING]: -1,
  "action.destructive_requires_name": true,
  "cluster.blocks.read_only": false,
  "cluster.blocks.read_only_allow_delete": false,
  "streams.logs.enabled": false,
  "streams.logs.otel.enabled": false,
  "streams.logs.ecs.enabled": false,
  "xpack.metrics.exemplars.enabled": true,
  "xpack.otel_data.histogram_field_type": "exponential_histogram",
  "search.allow_expensive_queries": true,
  "search.max_buckets": DEFAULT_MAX_BUCKETS,
  "search.knn_eval.enabled": true,
  "esql.command.rerank.enabled": true,
  "esql.command.rerank.limit": 1_000,
  "esql.command.completion.enabled": true,
  "esql.command.completion.limit": 100,
  "esql.command.dense_vector.enabled": true,
  "esql.command.dense_vector.limit": 1_000,
  "esql.command.dense_vector.batch_size": 20,
  "esql.command.dense_vector.default_inference_id": "",
  "esql.external.managed_identity.enabled": false,
  "esql.query.max_fillnull_fields": 1_000,
  "esql.query.max_branch_count_per_merge": 8,
  "xpack.prometheus.query.timeout": "2m",
  "esql.query.metrics_info_max_time_range": "1d",
  "ingest.geoip.downloader.enabled": true,
  "ingest.geoip.downloader.eager.download": false,
  "ingest.geoip.downloader.poll.interval": "3d",
  [INGEST_PIPELINE_MAX_PIPELINES_SETTING]: 10_000,
  [INGEST_PIPELINE_MAX_SIZE_SETTING]: "1mb",
  [INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING]: "25mb",
  "slm.retention_schedule": "0 30 1 * * ?",
  "slm.retention_duration": "1h",
  "data_streams.lifecycle.retention.default": -1,
  "data_streams.lifecycle.retention.max": -1,
  "data_streams.lifecycle.retention.failures_default": "30d",
  "data_streams.lifecycle.poll_interval": "5m",
  "data_streams.lifecycle.minimum.enabled": true,
  "cluster.lifecycle.default.rollover": DEFAULT_DATA_STREAM_LIFECYCLE_ROLLOVER,
};

export function normalizeClusterSettingValue(name: string, value: unknown): unknown {
  const remoteValue = normalizeRemoteClusterSetting(name, value);
  if (remoteValue !== undefined) return remoteValue;
  if (name === CLUSTER_ALLOCATION_ENABLE_SETTING) {
    validateAllocationEnableValue(value, name);
    return String(value).toLowerCase();
  }
  if (name === CLUSTER_REBALANCE_ENABLE_SETTING) return validateRebalanceEnableValue(value, name);
  if (name === CLUSTER_ALLOW_REBALANCE_SETTING) return validateAllowRebalanceValue(value, name);
  if (name === CLUSTER_CONCURRENT_REBALANCE_SETTING || name === CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING) {
    return validateAllocationRebalanceLimit(value, name);
  }
  if (name === SAME_SHARD_HOST_SETTING) return validateSameShardHostValue(value, name);
  if ([NODE_CONCURRENT_RECOVERIES_SETTING, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
    NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING, NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING].includes(name)) {
    return validateAllocationRecoveryLimit(value, name);
  }
  if ([BALANCE_SHARD_SETTING, BALANCE_INDEX_SETTING, BALANCE_WRITE_LOAD_SETTING, BALANCE_DISK_USAGE_SETTING].includes(name)) {
    return validateAllocationBalanceFactorValue(value, name);
  }
  if (name === BALANCE_THRESHOLD_SETTING) return validateAllocationBalanceThresholdValue(value, name);
  if (name === DISK_THRESHOLD_ENABLED_SETTING) return validateDiskThresholdEnabledValue(value, name);
  if (name === DISK_REROUTE_INTERVAL_SETTING) return validateDiskRerouteIntervalValue(value, name);
  if ([DISK_LOW_WATERMARK_SETTING, DISK_HIGH_WATERMARK_SETTING, DISK_FLOOD_STAGE_WATERMARK_SETTING,
    DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING].includes(name as typeof DISK_LOW_WATERMARK_SETTING)) {
    return validateDiskWatermarkSettingValue(value, name);
  }
  if ([DISK_LOW_HEADROOM_SETTING, DISK_HIGH_HEADROOM_SETTING, DISK_FLOOD_STAGE_HEADROOM_SETTING,
    DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING].includes(name as typeof DISK_LOW_HEADROOM_SETTING)) {
    return validateDiskMaxHeadroomValue(value, name);
  }
  if (name === CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING) {
    return validateTotalShardsPerNodeValue(value, name);
  }
  if (/^cluster\.routing\.allocation\.(?:require|include|exclude)\..+$/.test(name)) {
    if (name.endsWith("._tier_preference")) throw badRequest(`[${name}] is only valid as an index allocation setting`);
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  if (name === "cluster.routing.allocation.awareness.attributes") {
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  if (/^cluster\.routing\.allocation\.awareness\.force\..+\.values$/.test(name)) {
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  const validate = CLUSTER_SETTING_VALIDATORS[name];
  if (!validate) throw badRequest(`unknown cluster setting [${name}]`);
  if (!validate(value)) throw badRequest(`invalid value for cluster setting [${name}]`);
  return value === "true" || value === "false" ? value === "true" : value;
}

export function durationMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2];
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  return amount * multiplier;
}
