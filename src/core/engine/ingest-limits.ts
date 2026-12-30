import { badRequest } from "../errors.js";
import { jsonNumberTokensFor } from "../json-number-tokens.js";
import type { IngestPipelineDefinition } from "../types.js";

export const INGEST_PIPELINE_MAX_PIPELINES_SETTING = "ingest.pipeline.max_pipelines";
export const INGEST_PIPELINE_MAX_SIZE_SETTING = "ingest.pipeline.max_pipeline_size";
export const INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING = "ingest.pipeline.max_total_metadata_size";
export const DEFAULT_INGEST_PIPELINE_MAX_SIZE = 1_048_576;
export const DEFAULT_INGEST_PIPELINE_MAX_TOTAL_SIZE = 26_214_400;

export function parseIngestPipelineByteSize(value: unknown): number | undefined {
  if (typeof value === "number") {
    if (value === -1) return value;
    if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0) return undefined;
    return BigInt(value) <= (1n << 63n) - 1n ? value : undefined;
  }
  if (typeof value !== "string") return undefined;
  const normalized = value.trim().toLowerCase();
  if (normalized === "0" || normalized === "0b") return 0;
  if (normalized === "-1" || normalized === "-1b") return -1;
  const match = /^(\d+(?:\.\d{1,2})?)\s*(pb|p|tb|t|gb|g|mb|m|kb|k|b)$/u.exec(normalized);
  if (!match) return undefined;
  const unit = match[2]!;
  const power = unit === "pb" || unit === "p" ? 5
    : unit === "tb" || unit === "t" ? 4
      : unit === "gb" || unit === "g" ? 3
        : unit === "mb" || unit === "m" ? 2
          : unit === "kb" || unit === "k" ? 1 : 0;
  const amountParts = match[1]!.split(".");
  if (power === 0 && amountParts.length > 1) return undefined;
  const decimalPlaces = amountParts[1]?.length ?? 0;
  const numerator = BigInt(amountParts.join(""));
  const denominator = 10n ** BigInt(decimalPlaces);
  const multiplier = 1_024n ** BigInt(power);
  const bytes = (numerator * multiplier + denominator - 1n) / denominator;
  if (bytes > (1n << 63n) - 1n) return undefined;
  return Number(bytes);
}

function variableIntSize(value: number): number {
  let remaining = Math.max(0, Math.trunc(value));
  let size = 1;
  while (remaining >= 128) {
    remaining = Math.floor(remaining / 128);
    size += 1;
  }
  return size;
}

function serializedIngestStringSize(value: string): number {
  return variableIntSize(value.length) + Buffer.byteLength(value, "utf8");
}

export function ingestPipelineConfigsMatch(requested: IngestPipelineDefinition, stored: IngestPipelineDefinition): boolean {
  const managedFields = new Set(["created_date_millis", "modified_date_millis"]);
  const equal = (left: unknown, right: unknown, root = false): boolean => {
    if (Object.is(left, right)) return true;
    if (Array.isArray(left) || Array.isArray(right)) {
      return Array.isArray(left) && Array.isArray(right)
        && left.length === right.length
        && left.every((value, index) => equal(value, right[index]));
    }
    if (left === null || right === null || typeof left !== "object" || typeof right !== "object") return false;
    const leftObject = left as Record<string, unknown>;
    const rightObject = right as Record<string, unknown>;
    const leftKeys = Object.keys(leftObject).filter((key) => !root || !managedFields.has(key)).sort();
    const rightKeys = Object.keys(rightObject).filter((key) => !root || !managedFields.has(key)).sort();
    return leftKeys.length === rightKeys.length
      && leftKeys.every((key, index) => key === rightKeys[index] && equal(leftObject[key], rightObject[key]));
  };
  return equal(requested, stored, true);
}

export function serializedIngestPipelineSize(name: string, pipeline: IngestPipelineDefinition): number {
  const numberTokens = jsonNumberTokensFor(pipeline);
  const numberTokenOffsets = new Map<string, number>();
  const numberTokenAt = (path: string): string | undefined => {
    const tokens = numberTokens?.[path];
    if (!tokens) return undefined;
    const offset = numberTokenOffsets.get(path) ?? 0;
    numberTokenOffsets.set(path, offset + 1);
    return tokens[offset];
  };
  const writeGenericValueSize = (value: unknown, path: string): number => {
    if (value === null || value === undefined) return 1;
    if (typeof value === "string") return 1 + serializedIngestStringSize(value);
    if (typeof value === "boolean") return 2;
    if (typeof value === "number") {
      const token = numberTokenAt(path);
      if (!Number.isFinite(value) || token && /[.eE]/u.test(token) || !token && !Number.isInteger(value)) return 9;
      let integer: bigint;
      try {
        integer = BigInt(token ?? String(value));
      } catch {
        return 9;
      }
      if (integer >= -2_147_483_648n && integer <= 2_147_483_647n) return 5;
      if (integer >= -9_223_372_036_854_775_808n && integer <= 9_223_372_036_854_775_807n) return 9;
      return 1 + serializedIngestStringSize(integer.toString());
    }
    if (Array.isArray(value)) {
      return 1 + variableIntSize(value.length)
        + value.reduce((size, entry) => size + writeGenericValueSize(entry, path), 0);
    }
    if (typeof value === "object") {
      const entries = Object.entries(value);
      return 1 + variableIntSize(entries.length) + entries.reduce((size, [key, entry]) => {
        const childPath = path ? path + "." + key : key;
        return size
          + 1 + serializedIngestStringSize(key)
          + writeGenericValueSize(entry, childPath);
      }, 0);
    }
    return 1;
  };
  return serializedIngestStringSize(name) + writeGenericValueSize(pipeline, "");
}

function formatIngestPipelineByteSize(bytes: number): string {
  if (bytes < 0) return String(bytes) + "b";
  const units = [
    { divisor: 1_125_899_906_842_624, suffix: "pb" },
    { divisor: 1_099_511_627_776, suffix: "tb" },
    { divisor: 1_073_741_824, suffix: "gb" },
    { divisor: 1_048_576, suffix: "mb" },
    { divisor: 1_024, suffix: "kb" },
  ];
  const unit = units.find((candidate) => bytes >= candidate.divisor);
  if (!unit) return String(bytes) + "b";
  return (bytes / unit.divisor).toFixed(1).replace(/\.0$/u, "") + unit.suffix;
}

export function validateIngestPipelineLimits(
  name: string,
  serializedSize: number,
  existingSizes: ReadonlyMap<string, number>,
  limits: { maxPipelines: number; maxPipelineSize: number; maxTotalSize: number },
): void {
  if (serializedSize > limits.maxPipelineSize) {
    throw badRequest(
      "pipeline [" + name + "] of size [" + formatIngestPipelineByteSize(serializedSize)
        + "] exceeds the maximum allowed size of [" + formatIngestPipelineByteSize(limits.maxPipelineSize)
        + "]; this limit is controlled by the [" + INGEST_PIPELINE_MAX_SIZE_SETTING + "] setting",
    );
  }
  const replacedSize = existingSizes.get(name) ?? 0;
  if (!existingSizes.has(name) && existingSizes.size >= limits.maxPipelines) {
    throw badRequest(
      "could not create pipeline [" + name + "] because the maximum number of pipelines ["
        + limits.maxPipelines + "] would be exceeded; this limit is controlled by ["
        + INGEST_PIPELINE_MAX_PIPELINES_SETTING + "] setting",
    );
  }
  if (serializedSize <= replacedSize) return;
  let totalSize = serializedSize;
  for (const [existingName, existingSize] of existingSizes) {
    if (existingName !== name) totalSize += existingSize;
  }
  if (totalSize > limits.maxTotalSize) {
    throw badRequest(
      "could not store pipeline [" + name + "] because the total size of all ingest pipelines ["
        + formatIngestPipelineByteSize(totalSize) + "] would exceed the maximum allowed size of ["
        + formatIngestPipelineByteSize(limits.maxTotalSize) + "]; this limit is controlled by ["
        + INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING + "] setting",
    );
  }
}
