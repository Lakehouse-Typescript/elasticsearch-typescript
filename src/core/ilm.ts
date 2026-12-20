import { badRequest } from "./errors.js";
import type { IlmPolicyDefinition } from "./types.js";

const PHASE_NAMES = new Set(["hot", "warm", "cold", "frozen", "delete"]);
const TIME_UNITS: Record<string, number> = {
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
const BYTE_SIZE_UNITS: Record<string, number> = {
  b: 1,
  kb: 1024,
  mb: 1024 ** 2,
  gb: 1024 ** 3,
  tb: 1024 ** 4,
  pb: 1024 ** 5,
};

const ILM_ALLOCATE_FILTERS = ["include", "exclude", "require"] as const;
type IlmAllocateFilter = typeof ILM_ALLOCATE_FILTERS[number];

const ILM_ACTION_ORDER: Record<string, string[]> = {
  hot: ["set_priority", "unfollow", "rollover", "readonly", "downsample", "shrink", "forcemerge", "searchable_snapshot"],
  warm: ["set_priority", "unfollow", "readonly", "downsample", "allocate", "migrate", "shrink", "forcemerge"],
  cold: ["set_priority", "unfollow", "readonly", "downsample", "searchable_snapshot", "allocate", "migrate", "freeze"],
  frozen: ["unfollow", "searchable_snapshot"],
  delete: ["wait_for_snapshot", "delete"],
};

function validateIlmAllocateAction(
  phaseName: string,
  action: Record<string, unknown>,
): void {
  if (phaseName !== "warm" && phaseName !== "cold") {
    throw badRequest(`lifecycle action [allocate] is only allowed in the [warm] or [cold] phase`);
  }
  const supportedOptions = new Set<string>([
    "number_of_replicas",
    "total_shards_per_node",
    ...ILM_ALLOCATE_FILTERS,
  ]);
  const unsupportedOption = Object.keys(action).find((option) => !supportedOptions.has(option));
  if (unsupportedOption) throw badRequest(`lifecycle action [allocate] has unsupported option [${unsupportedOption}]`);

  let hasFilter = false;
  for (const option of ILM_ALLOCATE_FILTERS) {
    const rawFilter = action[option];
    if (rawFilter === undefined) continue;
    if (!rawFilter || typeof rawFilter !== "object" || Array.isArray(rawFilter)) {
      throw badRequest(`lifecycle action [allocate.${option}] must be an object`);
    }
    const entries = Object.entries(rawFilter as Record<string, unknown>);
    if (entries.length > 0) hasFilter = true;
    for (const [attribute, value] of entries) {
      if (!attribute || typeof value !== "string") {
        throw badRequest(`lifecycle action [allocate.${option}] must map node attributes to strings`);
      }
    }
  }

  const replicas = action.number_of_replicas;
  if (replicas !== undefined && (!Number.isSafeInteger(replicas) || (replicas as number) < 0)) {
    throw badRequest(`lifecycle action [allocate.number_of_replicas] must be a non-negative integer`);
  }
  const shardsPerNode = action.total_shards_per_node;
  if (shardsPerNode !== undefined && (!Number.isSafeInteger(shardsPerNode) || (shardsPerNode as number) < -1)) {
    throw badRequest(`lifecycle action [allocate.total_shards_per_node] must be an integer greater than or equal to [-1]`);
  }
  if (replicas === undefined && !hasFilter) {
    throw badRequest(`lifecycle action [allocate] requires [number_of_replicas] or at least one non-empty allocation filter`);
  }
}

function validateIlmMigrateAction(
  phaseName: string,
  action: Record<string, unknown>,
): void {
  if (phaseName !== "warm" && phaseName !== "cold") {
    throw badRequest(`lifecycle action [migrate] is only allowed in the [warm] or [cold] phase`);
  }
  const unsupportedOption = Object.keys(action).find((option) => option !== "enabled");
  if (unsupportedOption) throw badRequest(`lifecycle action [migrate] has unsupported option [${unsupportedOption}]`);
  if (action.enabled !== undefined && typeof action.enabled !== "boolean") {
    throw badRequest(`lifecycle action [migrate.enabled] must be a boolean`);
  }
}

function validateIlmForceMergeAction(
  phaseName: string,
  phase: Record<string, unknown>,
  action: Record<string, unknown>,
): void {
  if (phaseName !== "hot" && phaseName !== "warm") {
    throw badRequest(`lifecycle action [forcemerge] is only allowed in the [hot] or [warm] phase`);
  }
  const configuredActions = phase.actions;
  const actions = configuredActions && typeof configuredActions === "object" && !Array.isArray(configuredActions)
    ? configuredActions as Record<string, unknown>
    : {};
  if (phaseName === "hot" && !Object.hasOwn(actions, "rollover")) {
    throw badRequest(`lifecycle action [forcemerge] in the [hot] phase requires a [rollover] action`);
  }
  const unsupportedOption = Object.keys(action).find((option) => option !== "max_num_segments" && option !== "index_codec");
  if (unsupportedOption) throw badRequest(`lifecycle action [forcemerge] has unsupported option [${unsupportedOption}]`);
  if (!Number.isSafeInteger(action.max_num_segments) || (action.max_num_segments as number) < 1) {
    throw badRequest(`lifecycle action [forcemerge.max_num_segments] must be a positive integer`);
  }
  if (action.index_codec !== undefined && action.index_codec !== "best_compression") {
    throw badRequest(`lifecycle action [forcemerge.index_codec] must be [best_compression]`);
  }
}

function validateIlmDownsampleAction(
  phaseName: string,
  phase: Record<string, unknown>,
  action: Record<string, unknown>,
): void {
  if (phaseName !== "hot" && phaseName !== "warm" && phaseName !== "cold") {
    throw badRequest("lifecycle action [downsample] is only allowed in the [hot], [warm], or [cold] phase");
  }
  const configuredActions = phase.actions;
  const actions = configuredActions && typeof configuredActions === "object" && !Array.isArray(configuredActions)
    ? configuredActions as Record<string, unknown>
    : {};
  if (phaseName === "hot" && !Object.hasOwn(actions, "rollover")) {
    throw badRequest("lifecycle action [downsample] in the [hot] phase requires a [rollover] action");
  }
  const supportedOptions = new Set(["fixed_interval", "wait_timeout", "force_merge_index", "sampling_method"]);
  const unsupportedOption = Object.keys(action).find((option) => !supportedOptions.has(option));
  if (unsupportedOption) throw badRequest("lifecycle action [downsample] has unsupported option [" + unsupportedOption + "]");

  const fixedInterval = action.fixed_interval;
  if (typeof fixedInterval !== "string" || !/^\d+(?:\.\d+)?(?:ms|s|m|h|d|w)$/.test(fixedInterval.trim())) {
    throw badRequest("lifecycle action [downsample.fixed_interval] must use a fixed time unit");
  }
  const fixedIntervalMilliseconds = ilmDurationMilliseconds(fixedInterval.trim());
  if (fixedIntervalMilliseconds === undefined || fixedIntervalMilliseconds <= 0
    || !Number.isSafeInteger(fixedIntervalMilliseconds)) {
    throw badRequest("lifecycle action [downsample.fixed_interval] must be a positive whole-millisecond interval");
  }
  if (action.wait_timeout !== undefined) {
    const waitTimeout = action.wait_timeout;
    if (typeof waitTimeout !== "string"
      || !/^-?\d+(?:\.\d+)?(?:ns|micros|us|ms|s|m|h|d|w)?$/i.test(waitTimeout.trim())) {
      throw badRequest("lifecycle action [downsample.wait_timeout] must be a time value string");
    }
    const timeoutMilliseconds = waitTimeout.trim() === "-1"
      ? -1
      : ilmDurationMilliseconds(waitTimeout.trim()) ?? Number(waitTimeout.trim());
    if (!Number.isFinite(timeoutMilliseconds) || timeoutMilliseconds < -1) {
      throw badRequest("lifecycle action [downsample.wait_timeout] must be greater than or equal to [-1]");
    }
  }
  if (action.force_merge_index !== undefined && typeof action.force_merge_index !== "boolean") {
    throw badRequest("lifecycle action [downsample.force_merge_index] must be a boolean");
  }
  if (action.sampling_method !== undefined
    && action.sampling_method !== "aggregate" && action.sampling_method !== "last_value") {
    throw badRequest("lifecycle action [downsample.sampling_method] must be [aggregate] or [last_value]");
  }
}

function validateIlmShrinkAction(
  phaseName: string,
  phase: Record<string, unknown>,
  action: Record<string, unknown>,
): void {
  if (phaseName !== "hot" && phaseName !== "warm") {
    throw badRequest("lifecycle action [shrink] is only allowed in the [hot] or [warm] phase");
  }
  const configuredActions = phase.actions;
  const actions = configuredActions && typeof configuredActions === "object" && !Array.isArray(configuredActions)
    ? configuredActions as Record<string, unknown>
    : {};
  if (phaseName === "hot" && !Object.hasOwn(actions, "rollover")) {
    throw badRequest("lifecycle action [shrink] in the [hot] phase requires a [rollover] action");
  }
  const supportedOptions = new Set(["number_of_shards", "max_primary_shard_size", "allow_write_after_shrink"]);
  const unsupportedOption = Object.keys(action).find((option) => !supportedOptions.has(option));
  if (unsupportedOption) throw badRequest(`lifecycle action [shrink] has unsupported option [${unsupportedOption}]`);

  const numberOfShards = action.number_of_shards;
  const maxPrimaryShardSize = action.max_primary_shard_size;
  if (numberOfShards !== undefined && maxPrimaryShardSize !== undefined) {
    throw badRequest("lifecycle action [shrink] cannot set both [number_of_shards] and [max_primary_shard_size]");
  }
  if (numberOfShards === undefined && maxPrimaryShardSize === undefined) {
    throw badRequest("lifecycle action [shrink] requires [number_of_shards] or [max_primary_shard_size]");
  }
  if (numberOfShards !== undefined && (!Number.isSafeInteger(numberOfShards) || (numberOfShards as number) <= 0)) {
    throw badRequest("lifecycle action [shrink.number_of_shards] must be a positive integer");
  }
  if (maxPrimaryShardSize !== undefined && ilmByteSizeBytes(maxPrimaryShardSize) === undefined) {
    throw badRequest("lifecycle action [shrink.max_primary_shard_size] must be a positive byte size such as [50gb]");
  }
  if (action.allow_write_after_shrink !== undefined && typeof action.allow_write_after_shrink !== "boolean") {
    throw badRequest("lifecycle action [shrink.allow_write_after_shrink] must be a boolean");
  }
}

export function ilmByteSizeBytes(value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)$/i.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  const bytes = amount * BYTE_SIZE_UNITS[unit]!;
  return Number.isFinite(bytes) && bytes > 0 ? Math.ceil(bytes) : undefined;
}

export function ilmShrinkTargetShardCount(
  sourceShardCount: number,
  sourceStoreBytes: number,
  action: Record<string, unknown>,
): number {
  if (typeof action.number_of_shards === "number") return action.number_of_shards;
  const maxPrimaryShardSize = ilmByteSizeBytes(action.max_primary_shard_size);
  if (maxPrimaryShardSize === undefined) throw badRequest("lifecycle action [shrink] requires a valid [max_primary_shard_size]");
  const minimumShardCount = Math.ceil(Math.max(0, sourceStoreBytes) / maxPrimaryShardSize);
  if (minimumShardCount > sourceShardCount) return sourceShardCount;
  if (minimumShardCount <= 1) return 1;
  for (let shardCount = minimumShardCount; shardCount <= sourceShardCount; shardCount += 1) {
    if (sourceShardCount % shardCount === 0) return shardCount;
  }
  return sourceShardCount;
}

export function ilmPhaseActionEntries(
  phaseName: string,
  phase: Record<string, unknown>,
): Array<[string, Record<string, unknown>]> {
  const configured = phase.actions;
  const actions = configured && typeof configured === "object" && !Array.isArray(configured)
    ? configured as Record<string, unknown>
    : {};
  const entries = Object.entries(actions) as Array<[string, Record<string, unknown>]>;
  if ((phaseName === "warm" || phaseName === "cold")
    && !Object.hasOwn(actions, "migrate")
    && !Object.hasOwn(actions, "searchable_snapshot")) {
    entries.push(["migrate", { enabled: true }]);
  }
  const order = ILM_ACTION_ORDER[phaseName] ?? [];
  return entries.sort(([left], [right]) => {
    const leftPosition = order.indexOf(left);
    const rightPosition = order.indexOf(right);
    if (leftPosition < 0 && rightPosition < 0) return 0;
    if (leftPosition < 0) return 1;
    if (rightPosition < 0) return -1;
    return leftPosition - rightPosition;
  });
}

export function ilmDurationMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const match = /^(-?\d+(?:\.\d+)?)\s*(ns|micros|us|ms|s|m|h|d|w)$/i.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  return amount * (TIME_UNITS[unit] ?? 1);
}

export function normalizeIlmPolicy(
  name: string,
  value: unknown,
  previous?: IlmPolicyDefinition,
): IlmPolicyDefinition {
  if (!name.trim() || name.includes(",") || name.includes("/")) {
    throw badRequest("lifecycle policy name must be a non-empty identifier");
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw badRequest("lifecycle policy must be an object");
  }
  const policy = structuredClone(value) as Record<string, unknown>;
  const phases = policy.phases;
  if (!phases || typeof phases !== "object" || Array.isArray(phases) || Object.keys(phases).length === 0) {
    throw badRequest("lifecycle policy requires a non-empty [phases] object");
  }
  for (const [phaseName, rawPhase] of Object.entries(phases)) {
    if (!PHASE_NAMES.has(phaseName)) throw badRequest(`lifecycle policy has unsupported phase [${phaseName}]`);
    if (!rawPhase || typeof rawPhase !== "object" || Array.isArray(rawPhase)) {
      throw badRequest(`lifecycle phase [${phaseName}] must be an object`);
    }
    const phase = rawPhase as Record<string, unknown>;
    if (phase.min_age !== undefined) {
      const minAge = ilmDurationMilliseconds(phase.min_age);
      if (minAge === undefined || minAge < 0) throw badRequest(`lifecycle phase [${phaseName}] has an invalid [min_age]`);
    }
    if (phase.actions !== undefined
      && (!phase.actions || typeof phase.actions !== "object" || Array.isArray(phase.actions))) {
      throw badRequest(`lifecycle phase [${phaseName}] [actions] must be an object`);
    }
    for (const [actionName, action] of Object.entries((phase.actions ?? {}) as Record<string, unknown>)) {
      if (!action || typeof action !== "object" || Array.isArray(action)) {
        throw badRequest(`lifecycle action [${actionName}] in phase [${phaseName}] must be an object`);
      }
      if (actionName === "allocate") validateIlmAllocateAction(phaseName, action as Record<string, unknown>);
      if (actionName === "migrate") validateIlmMigrateAction(phaseName, action as Record<string, unknown>);
      if (actionName === "forcemerge") validateIlmForceMergeAction(phaseName, phase, action as Record<string, unknown>);
      if (actionName === "downsample") validateIlmDownsampleAction(phaseName, phase, action as Record<string, unknown>);
      if (actionName === "shrink") validateIlmShrinkAction(phaseName, phase, action as Record<string, unknown>);
    }
  }
  if (policy._meta !== undefined && (!policy._meta || typeof policy._meta !== "object" || Array.isArray(policy._meta))) {
    throw badRequest("lifecycle policy [_meta] must be an object");
  }
  const now = Date.now();
  return {
    name,
    version: (previous?.version ?? 0) + 1,
    modified_date: now,
    policy: policy as IlmPolicyDefinition["policy"],
  };
}

export function formatIlmDuration(milliseconds: number): string {
  const value = Math.max(0, milliseconds);
  if (value >= TIME_UNITS.w! && value % TIME_UNITS.w! === 0) return `${value / TIME_UNITS.w!}w`;
  if (value >= TIME_UNITS.d! && value % TIME_UNITS.d! === 0) return `${value / TIME_UNITS.d!}d`;
  if (value >= TIME_UNITS.h! && value % TIME_UNITS.h! === 0) return `${value / TIME_UNITS.h!}h`;
  if (value >= TIME_UNITS.m! && value % TIME_UNITS.m! === 0) return `${value / TIME_UNITS.m!}m`;
  if (value >= TIME_UNITS.s! && value % TIME_UNITS.s! === 0) return `${value / TIME_UNITS.s!}s`;
  return `${Math.floor(value)}ms`;
}

export function phaseMinAgeMilliseconds(phase: Record<string, unknown>): number {
  if (phase.min_age === undefined) return 0;
  return ilmDurationMilliseconds(phase.min_age) ?? 0;
}
