import { badRequest } from "./errors.js";
import { formatIlmDuration, ilmDurationMilliseconds } from "./ilm.js";

export const DEFAULT_DATA_STREAM_LIFECYCLE_ROLLOVER =
  "max_age=auto,max_primary_shard_size=50gb,min_docs=1,max_primary_shard_docs=200000000";

export type DataStreamLifecycleRetentionSource =
  | "data_stream_configuration"
  | "default_global_retention"
  | "default_failures_retention"
  | "max_global_retention";

export interface EffectiveDataStreamRetention {
  milliseconds?: number;
  source: DataStreamLifecycleRetentionSource;
}

const ROLLOVER_SIZE_CONDITIONS = new Set([
  "max_size", "max_primary_shard_size", "min_size", "min_primary_shard_size",
]);
const ROLLOVER_COUNT_CONDITIONS = new Set([
  "max_docs", "max_primary_shard_docs", "min_docs", "min_primary_shard_docs",
]);
const ROLLOVER_AGE_CONDITIONS = new Set(["max_age", "min_age"]);
const ROLLOVER_CONDITIONS = new Set([
  ...ROLLOVER_SIZE_CONDITIONS,
  ...ROLLOVER_COUNT_CONDITIONS,
  ...ROLLOVER_AGE_CONDITIONS,
]);

export function retentionMilliseconds(value: unknown): number | undefined {
  if (value === undefined || value === null || value === -1 || value === "-1") return undefined;
  if (value === 0 || value === "0") return 0;
  const duration = ilmDurationMilliseconds(value);
  if (duration === undefined || duration < 0) return undefined;
  return duration;
}

export function validGlobalRetention(value: unknown): boolean {
  if (value === -1 || value === "-1") return true;
  const duration = retentionMilliseconds(value);
  return duration !== undefined && duration > 10_000;
}

export function effectiveDataStreamRetention(
  lifecycle: Record<string, unknown> | undefined,
  defaultRetention: unknown,
  maxRetention: unknown,
  isInternal = false,
): EffectiveDataStreamRetention {
  const configured = lifecycle?.enabled === false ? undefined : retentionMilliseconds(lifecycle?.data_retention);
  if (isInternal) return { ...(configured === undefined ? {} : { milliseconds: configured }), source: "data_stream_configuration" };

  const globalDefault = retentionMilliseconds(defaultRetention);
  const globalMax = retentionMilliseconds(maxRetention);
  if (configured === undefined) {
    if (globalDefault !== undefined) return { milliseconds: globalDefault, source: "default_global_retention" };
    if (globalMax !== undefined) return { milliseconds: globalMax, source: "max_global_retention" };
    return { source: "data_stream_configuration" };
  }
  if (globalMax !== undefined && globalMax < configured) {
    return { milliseconds: globalMax, source: "max_global_retention" };
  }
  return { milliseconds: configured, source: "data_stream_configuration" };
}

export function effectiveFailureStoreRetention(
  lifecycle: Record<string, unknown> | undefined,
  defaultFailuresRetention: unknown,
  maxRetention: unknown,
): EffectiveDataStreamRetention {
  const retention = effectiveDataStreamRetention(lifecycle, defaultFailuresRetention, maxRetention);
  if (retention.source !== "default_global_retention") return retention;
  const max = retentionMilliseconds(maxRetention);
  if (max !== undefined && retention.milliseconds !== undefined && max < retention.milliseconds) {
    return { milliseconds: max, source: "max_global_retention" };
  }
  return { ...retention, source: "default_failures_retention" };
}

export function formatLifecycleRetention(milliseconds: number): string {
  return milliseconds === 0 ? "0s" : formatIlmDuration(milliseconds);
}

export function dataStreamLifecycleResponse(
  lifecycle: Record<string, unknown> | undefined,
  defaultRetention: unknown,
  maxRetention: unknown,
  isInternal = false,
): Record<string, unknown> {
  const response: Record<string, unknown> = { ...(lifecycle ?? {}), enabled: lifecycle?.enabled ?? true };
  if (!lifecycle) return response;
  if (response.enabled !== true) return response;
  const retention = effectiveDataStreamRetention(lifecycle, defaultRetention, maxRetention, isInternal);
  if (retention.milliseconds !== undefined) {
    response.effective_retention = formatLifecycleRetention(retention.milliseconds);
    response.retention_determined_by = retention.source;
  }
  return response;
}

export function failureStoreLifecycleResponse(
  lifecycle: Record<string, unknown> | undefined,
  defaultFailuresRetention: unknown,
  maxRetention: unknown,
): Record<string, unknown> {
  const response: Record<string, unknown> = { ...(lifecycle ?? {}), enabled: lifecycle?.enabled ?? true };
  if (response.enabled !== true) return response;
  const retention = effectiveFailureStoreRetention(lifecycle, defaultFailuresRetention, maxRetention);
  if (retention.milliseconds !== undefined) {
    response.effective_retention = formatLifecycleRetention(retention.milliseconds);
    response.retention_determined_by = retention.source;
  }
  return response;
}

export function globalRetentionResponse(defaultRetention: unknown, maxRetention: unknown): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  if (retentionMilliseconds(defaultRetention) !== undefined) result.default_retention = defaultRetention;
  if (retentionMilliseconds(maxRetention) !== undefined) result.max_retention = maxRetention;
  return result;
}

function byteSize(value: string): number | undefined {
  const match = /^(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)$/i.exec(value.trim());
  if (!match) return undefined;
  const power = { b: 0, kb: 1, mb: 2, gb: 3, tb: 4, pb: 5 }[match[2]!.toLowerCase() as "b" | "kb" | "mb" | "gb" | "tb" | "pb"];
  return Number(match[1]) * 1_000 ** power;
}

export function parseDataStreamRolloverConditions(value: unknown): Record<string, unknown> {
  if (typeof value !== "string" || !value.trim()) throw badRequest("data stream lifecycle rollover setting must be a non-empty string");
  const conditions: Record<string, unknown> = {};
  for (const part of value.split(",")) {
    const separator = part.indexOf("=");
    if (separator <= 0 || separator === part.length - 1) throw badRequest(`invalid data stream rollover condition [${part}]`);
    const name = part.slice(0, separator).trim();
    const raw = part.slice(separator + 1).trim();
    if (!ROLLOVER_CONDITIONS.has(name) || Object.hasOwn(conditions, name)) {
      throw badRequest(`unsupported or duplicate data stream rollover condition [${name}]`);
    }
    if (ROLLOVER_AGE_CONDITIONS.has(name)) {
      if (raw === "auto" && name === "max_age") conditions[name] = raw;
      else {
        const duration = ilmDurationMilliseconds(raw);
        if (duration === undefined || duration < 0) throw badRequest(`invalid value [${raw}] for data stream rollover condition [${name}]`);
        conditions[name] = raw;
      }
    } else if (ROLLOVER_SIZE_CONDITIONS.has(name)) {
      if (byteSize(raw) === undefined) throw badRequest(`invalid value [${raw}] for data stream rollover condition [${name}]`);
      conditions[name] = raw;
    } else {
      const count = Number(raw);
      if (!Number.isSafeInteger(count) || count < 0) throw badRequest(`invalid value [${raw}] for data stream rollover condition [${name}]`);
      conditions[name] = count;
    }
  }
  return conditions;
}

export function automaticRolloverMaxAge(retention: number | undefined): number {
  if (retention === undefined) return 30 * 86_400_000;
  if (retention <= 86_400_000) return 3_600_000;
  if (retention <= 14 * 86_400_000) return 86_400_000;
  if (retention <= 90 * 86_400_000) return 7 * 86_400_000;
  return 30 * 86_400_000;
}

export function resolvedDataStreamRolloverConditions(
  conditions: Record<string, unknown>,
  retention: number | undefined,
): Record<string, unknown> {
  if (conditions.max_age !== "auto") return { ...conditions };
  return { ...conditions, max_age: formatLifecycleRetention(automaticRolloverMaxAge(retention)) };
}

export function dataStreamRolloverConditionsForExplain(
  conditions: Record<string, unknown>,
): Record<string, unknown> {
  return { ...conditions };
}

export function rolloverConditionsMet(conditions: Record<string, boolean>): boolean {
  const entries = Object.entries(conditions);
  if (entries.length === 0) return true;
  if (entries.some(([condition]) => !condition.startsWith("[min_") && !condition.startsWith("[max_"))) return false;
  const minimums = entries.filter(([condition]) => condition.startsWith("[min_"));
  const maximums = entries.filter(([condition]) => condition.startsWith("[max_"));
  return minimums.every(([, met]) => met) && (maximums.length === 0 || maximums.some(([, met]) => met));
}

export function validateDataStreamLifecycle(lifecycle: Record<string, unknown>): void {
  const supported = new Set(["enabled", "data_retention", "downsampling", "downsampling_method", "frozen_after"]);
  const unknownField = Object.keys(lifecycle).find((field) => !supported.has(field));
  if (unknownField) throw badRequest(`data stream lifecycle does not support [${unknownField}]`);
  if (lifecycle.enabled !== undefined && typeof lifecycle.enabled !== "boolean") {
    throw badRequest("data stream lifecycle [enabled] must be a boolean");
  }
  if (lifecycle.data_retention !== undefined) {
    const duration = retentionMilliseconds(lifecycle.data_retention);
    if (lifecycle.data_retention !== null && lifecycle.data_retention !== -1 && lifecycle.data_retention !== "-1" && duration === undefined) {
      throw badRequest("data stream lifecycle [data_retention] must be a non-negative duration");
    }
  }
  if (lifecycle.frozen_after !== undefined) {
    const duration = ilmDurationMilliseconds(lifecycle.frozen_after);
    if (duration === undefined || duration < 0) throw badRequest("data stream lifecycle [frozen_after] must be a non-negative duration");
  }
  if (lifecycle.downsampling !== undefined) {
    if (!Array.isArray(lifecycle.downsampling)) throw badRequest("data stream lifecycle [downsampling] must be an array");
    for (const [index, rawRound] of lifecycle.downsampling.entries()) {
      if (!rawRound || typeof rawRound !== "object" || Array.isArray(rawRound)) {
        throw badRequest(`data stream lifecycle [downsampling][${index}] must be an object`);
      }
      const round = rawRound as Record<string, unknown>;
      if (Object.keys(round).some((field) => field !== "after" && field !== "fixed_interval")) {
        throw badRequest(`data stream lifecycle [downsampling][${index}] supports [after] and [fixed_interval]`);
      }
      const after = ilmDurationMilliseconds(round.after);
      const interval = ilmDurationMilliseconds(round.fixed_interval);
      if (after === undefined || after < 0 || typeof round.fixed_interval !== "string"
        || !/^\d+(?:\.\d+)?(?:ms|s|m|h|d|w)$/.test(round.fixed_interval.trim())
        || interval === undefined || interval <= 0 || !Number.isSafeInteger(interval)) {
        throw badRequest(`data stream lifecycle [downsampling][${index}] requires valid [after] and [fixed_interval] durations`);
      }
    }
  }
  if (lifecycle.downsampling_method !== undefined && !["aggregate", "last_value"].includes(String(lifecycle.downsampling_method))) {
    throw badRequest("data stream lifecycle [downsampling_method] must be [aggregate] or [last_value]");
  }
  if (lifecycle.downsampling_method !== undefined && (!Array.isArray(lifecycle.downsampling) || lifecycle.downsampling.length === 0)) {
    throw badRequest("data stream lifecycle [downsampling_method] requires [downsampling]");
  }
}
