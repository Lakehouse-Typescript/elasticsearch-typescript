import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";

export interface ClusterFaultDetectionSettings {
  leaderCheckIntervalMs: number;
  leaderCheckTimeoutMs: number;
  leaderCheckRetryCount: number;
  followerCheckIntervalMs: number;
  followerCheckTimeoutMs: number;
  followerCheckRetryCount: number;
}

export const DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS: Readonly<ClusterFaultDetectionSettings> = Object.freeze({
  leaderCheckIntervalMs: 1_000,
  leaderCheckTimeoutMs: 10_000,
  leaderCheckRetryCount: 3,
  followerCheckIntervalMs: 1_000,
  followerCheckTimeoutMs: 10_000,
  followerCheckRetryCount: 3,
});

const TIME_UNITS: Readonly<Record<string, number>> = {
  ns: 0.000001,
  micros: 0.001,
  us: 0.001,
  ms: 1,
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
  w: 604_800_000,
};

type RecordValue = Record<string, unknown>;

function isRecord(value: unknown): value is RecordValue {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function durationMilliseconds(value: unknown, name: string, minimum: number): number {
  let milliseconds: number | undefined;
  if (typeof value === "number" && Number.isFinite(value)) {
    milliseconds = value;
  } else if (typeof value === "string") {
    const match = /^(\d+(?:\.\d+)?)\s*(ns|micros|us|ms|s|m|h|d|w)$/i.exec(value.trim());
    if (match) milliseconds = Number(match[1]) * TIME_UNITS[match[2]!.toLowerCase()]!;
  }
  if (milliseconds === undefined || !Number.isSafeInteger(Math.round(milliseconds)) || milliseconds < minimum) {
    throw new Error(`[${name}] must be a time value of at least [${minimum}ms]`);
  }
  const rounded = Math.round(milliseconds);
  return rounded;
}

function retryCount(value: unknown, name: string): number {
  const count = typeof value === "string" && /^\d+$/.test(value) ? Number(value) : value;
  if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 1) {
    throw new Error(`[${name}] must be an integer of at least [1]`);
  }
  return count;
}

export function clusterFaultDetectionFailureWindow(intervalMs: number, timeoutMs: number, retryCountValue: number): number {
  return Math.min(
    Number.MAX_SAFE_INTEGER,
    timeoutMs * retryCountValue + intervalMs * Math.max(0, retryCountValue - 1),
  );
}

export function parseClusterFaultDetectionSettings(value: unknown): ClusterFaultDetectionSettings {
  if (value === null || value === undefined) return { ...DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS };
  if (!isRecord(value)) throw new Error("Elasticsearch configuration must contain a YAML object");
  if (value.cluster !== undefined && !isRecord(value.cluster)) throw new Error("[cluster] must be a YAML object");

  const settings: RecordValue = isRecord(value.cluster) ? value.cluster : {};
  if (settings.fault_detection !== undefined && !isRecord(settings.fault_detection)) {
    throw new Error("[cluster.fault_detection] must be a YAML object");
  }
  const faultDetection = isRecord(settings.fault_detection) ? settings.fault_detection : {};
  if (faultDetection.leader_check !== undefined && !isRecord(faultDetection.leader_check)) {
    throw new Error("[cluster.fault_detection.leader_check] must be a YAML object");
  }
  if (faultDetection.follower_check !== undefined && !isRecord(faultDetection.follower_check)) {
    throw new Error("[cluster.fault_detection.follower_check] must be a YAML object");
  }
  const leader = isRecord(faultDetection.leader_check)
    ? faultDetection.leader_check
    : {};
  const follower = isRecord(faultDetection.follower_check)
    ? faultDetection.follower_check
    : {};
  const defaults = DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS;
  const get = (section: "leader_check" | "follower_check", key: string, nested: RecordValue): unknown => {
    const flatName = `cluster.fault_detection.${section}.${key}`;
    if (Object.hasOwn(value, flatName)) return value[flatName];
    return nested[key];
  };

  return {
    leaderCheckIntervalMs: durationMilliseconds(
      get("leader_check", "interval", leader) ?? defaults.leaderCheckIntervalMs,
      "cluster.fault_detection.leader_check.interval",
      100,
    ),
    leaderCheckTimeoutMs: durationMilliseconds(
      get("leader_check", "timeout", leader) ?? defaults.leaderCheckTimeoutMs,
      "cluster.fault_detection.leader_check.timeout",
      1,
    ),
    leaderCheckRetryCount: retryCount(
      get("leader_check", "retry_count", leader) ?? defaults.leaderCheckRetryCount,
      "cluster.fault_detection.leader_check.retry_count",
    ),
    followerCheckIntervalMs: durationMilliseconds(
      get("follower_check", "interval", follower) ?? defaults.followerCheckIntervalMs,
      "cluster.fault_detection.follower_check.interval",
      100,
    ),
    followerCheckTimeoutMs: durationMilliseconds(
      get("follower_check", "timeout", follower) ?? defaults.followerCheckTimeoutMs,
      "cluster.fault_detection.follower_check.timeout",
      1,
    ),
    followerCheckRetryCount: retryCount(
      get("follower_check", "retry_count", follower) ?? defaults.followerCheckRetryCount,
      "cluster.fault_detection.follower_check.retry_count",
    ),
  };
}

export async function loadClusterFaultDetectionSettings(configPath: string): Promise<ClusterFaultDetectionSettings> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") {
      return { ...DEFAULT_CLUSTER_FAULT_DETECTION_SETTINGS };
    }
    throw error;
  }
  return parseClusterFaultDetectionSettings(parseYaml(source, { prettyErrors: true, uniqueKeys: true }));
}
