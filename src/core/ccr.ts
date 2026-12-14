import { badRequest } from "./errors.js";

const FOLLOW_SETTINGS_DEFAULTS: Record<string, unknown> = {
  max_outstanding_read_requests: 12,
  max_outstanding_write_requests: 9,
  max_read_request_operation_count: 5120,
  max_read_request_size: "32mb",
  max_retry_delay: "500ms",
  max_write_buffer_count: 2_147_483_647,
  max_write_buffer_size: "512mb",
  max_write_request_operation_count: 5120,
  max_write_request_size: "9223372036854775807b",
  read_poll_timeout: "1m",
};

const NUMERIC_SETTINGS = new Set([
  "max_outstanding_read_requests",
  "max_outstanding_write_requests",
  "max_read_request_operation_count",
  "max_write_buffer_count",
  "max_write_request_operation_count",
]);

const BYTE_SETTINGS = new Set([
  "max_read_request_size",
  "max_write_buffer_size",
  "max_write_request_size",
]);

const DURATION_SETTINGS = new Set(["max_retry_delay", "read_poll_timeout"]);
const ALLOWED_FIELDS = new Set([
  "remote_cluster",
  "leader_index_patterns",
  "leader_index_exclusion_patterns",
  "follow_index_pattern",
  "settings",
  ...Object.keys(FOLLOW_SETTINGS_DEFAULTS),
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function normalizePatterns(value: unknown, field: string, required: boolean): string[] {
  if (value === undefined && !required) return [];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry.length === 0)) {
    throw badRequest(`cross-cluster replication [${field}] must be an array of non-empty strings`);
  }
  if (required && value.length === 0) throw badRequest(`cross-cluster replication [${field}] must contain at least one pattern`);
  return [...new Set(value as string[])];
}

function validDuration(value: unknown): value is string {
  return typeof value === "string" && /^(?:-1|0|\d+(?:nanos|micros|ms|s|m|h|d))$/.test(value);
}

function validByteSize(value: unknown): boolean {
  if (typeof value === "number") return Number.isSafeInteger(value) && value > 0;
  return typeof value === "string" && /^\d+(?:b|kb|mb|gb|tb|pb)?$/i.test(value);
}

function normalizeSetting(name: string, value: unknown): unknown {
  if (NUMERIC_SETTINGS.has(name)) {
    if (!Number.isSafeInteger(value) || (value as number) <= 0) {
      throw badRequest(`cross-cluster replication [${name}] must be a positive integer`);
    }
    return value;
  }
  if (BYTE_SETTINGS.has(name)) {
    if (!validByteSize(value)) throw badRequest(`cross-cluster replication [${name}] must be a positive byte size`);
    return value;
  }
  if (DURATION_SETTINGS.has(name)) {
    if (!validDuration(value)) throw badRequest(`cross-cluster replication [${name}] must be a valid duration`);
    return value;
  }
  return value;
}

export function normalizeCcrAutoFollowPattern(name: string, value: unknown): Record<string, unknown> {
  if (!/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(name)) {
    throw badRequest(`invalid cross-cluster replication auto-follow pattern name [${name}]`);
  }
  if (!isRecord(value)) throw badRequest("cross-cluster replication auto-follow pattern must be an object");
  const unknownField = Object.keys(value).find((field) => !ALLOWED_FIELDS.has(field));
  if (unknownField) throw badRequest(`unknown cross-cluster replication auto-follow field [${unknownField}]`);
  if (typeof value.remote_cluster !== "string" || value.remote_cluster.length === 0) {
    throw badRequest("cross-cluster replication auto-follow pattern requires [remote_cluster]");
  }

  const config: Record<string, unknown> = {
    remote_cluster: value.remote_cluster,
    leader_index_patterns: normalizePatterns(value.leader_index_patterns, "leader_index_patterns", true),
    leader_index_exclusion_patterns: normalizePatterns(value.leader_index_exclusion_patterns, "leader_index_exclusion_patterns", false),
    ...structuredClone(FOLLOW_SETTINGS_DEFAULTS),
  };
  if (value.follow_index_pattern !== undefined) {
    if (typeof value.follow_index_pattern !== "string" || value.follow_index_pattern.length === 0) {
      throw badRequest("cross-cluster replication [follow_index_pattern] must be a non-empty string");
    }
    config.follow_index_pattern = value.follow_index_pattern;
  }
  if (value.settings !== undefined) {
    if (!isRecord(value.settings)) throw badRequest("cross-cluster replication [settings] must be an object");
    config.settings = structuredClone(value.settings);
  }
  for (const field of Object.keys(FOLLOW_SETTINGS_DEFAULTS)) {
    if (value[field] !== undefined) config[field] = normalizeSetting(field, value[field]);
  }
  return config;
}

export interface CcrFollowRequest {
  remoteCluster: string;
  leaderIndex: string;
  options: Record<string, unknown>;
  settings: Record<string, unknown>;
  dataStreamName?: string;
}

export function normalizeCcrFollowRequest(value: unknown): CcrFollowRequest {
  if (!isRecord(value)) throw badRequest("cross-cluster replication follow request must be an object");
  const allowedFields = new Set([
    "remote_cluster",
    "leader_index",
    "data_stream_name",
    "settings",
    ...Object.keys(FOLLOW_SETTINGS_DEFAULTS),
  ]);
  const unknownField = Object.keys(value).find((field) => !allowedFields.has(field));
  if (unknownField) throw badRequest(`unknown cross-cluster replication follow field [${unknownField}]`);
  if (typeof value.remote_cluster !== "string" || value.remote_cluster.length === 0) {
    throw badRequest("cross-cluster replication follow request requires [remote_cluster]");
  }
  if (typeof value.leader_index !== "string" || value.leader_index.length === 0 || /[*?,]/.test(value.leader_index)) {
    throw badRequest("cross-cluster replication follow request requires a single [leader_index]");
  }
  const options = structuredClone(FOLLOW_SETTINGS_DEFAULTS);
  for (const field of Object.keys(FOLLOW_SETTINGS_DEFAULTS)) {
    if (value[field] !== undefined) options[field] = normalizeSetting(field, value[field]);
  }
  let settings: Record<string, unknown> = {};
  if (value.settings !== undefined) {
    if (!isRecord(value.settings)) throw badRequest("cross-cluster replication [settings] must be an object");
    settings = structuredClone(value.settings);
  }
  let dataStreamName: string | undefined;
  if (value.data_stream_name !== undefined) {
    if (typeof value.data_stream_name !== "string" || value.data_stream_name.length === 0) {
      throw badRequest("cross-cluster replication [data_stream_name] must be a non-empty string");
    }
    dataStreamName = value.data_stream_name;
  }
  return {
    remoteCluster: value.remote_cluster,
    leaderIndex: value.leader_index,
    options,
    settings,
    ...(dataStreamName === undefined ? {} : { dataStreamName }),
  };
}
