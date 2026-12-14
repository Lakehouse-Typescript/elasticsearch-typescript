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
