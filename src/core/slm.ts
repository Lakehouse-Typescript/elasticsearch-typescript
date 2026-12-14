import { badRequest } from "./errors.js";
import { normalizeSnapshotFeatureStates } from "./feature-states.js";
import { ilmDurationMilliseconds } from "./ilm.js";
import type { SlmPolicyDefinition } from "./types.js";

interface CronField {
  values: Set<number>;
  wildcard: boolean;
  specials: Array<{ kind: "last_day"; offset: number } | { kind: "last_weekday" } | { kind: "nearest_weekday"; day: number }>;
  lastWeekdays: number[];
  nthWeekdays: Array<{ day: number; occurrence: number }>;
}

interface CronSchedule {
  seconds: CronField;
  minutes: CronField;
  hours: CronField;
  daysOfMonth: CronField;
  months: CronField;
  daysOfWeek: CronField;
}

const MONTH_NAMES: Record<string, number> = {
  JAN: 1, FEB: 2, MAR: 3, APR: 4, MAY: 5, JUN: 6,
  JUL: 7, AUG: 8, SEP: 9, OCT: 10, NOV: 11, DEC: 12,
};

const WEEKDAY_NAMES: Record<string, number> = {
  SUN: 1, MON: 2, TUE: 3, WED: 4, THU: 5, FRI: 6, SAT: 7,
};

function cronNumber(value: string, names: Record<string, number> | undefined, minimum: number, maximum: number): number {
  const normalized = value.toUpperCase();
  const named = names?.[normalized];
  const parsed = named ?? (/^\d+$/.test(value) ? Number(value) : Number.NaN);
  if (!Number.isInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw badRequest(`snapshot lifecycle cron field value [${value}] is outside [${minimum}-${maximum}]`);
  }
  return parsed;
}

function cronField(
  raw: string,
  minimum: number,
  maximum: number,
  names?: Record<string, number>,
  allowQuestion = false,
): CronField {
  const text = raw.trim();
  const wildcard = text === "*" || allowQuestion && text === "?";
  const field: CronField = { values: new Set(), wildcard, specials: [], lastWeekdays: [], nthWeekdays: [] };
  if (text === "?" && !allowQuestion) throw badRequest("snapshot lifecycle cron [ ? ] is only valid for day fields");

  for (const item of text.split(",")) {
    if (allowQuestion && item === "?") {
      for (let value = minimum; value <= maximum; value += 1) field.values.add(value);
      continue;
    }
    if (minimum === 1 && maximum === 31 && (item === "L" || /^L-\d+$/.test(item) || item === "LW" || /^\d+W$/.test(item))) {
      if (item === "LW") field.specials.push({ kind: "last_weekday" });
      else if (item.endsWith("W")) field.specials.push({ kind: "nearest_weekday", day: cronNumber(item.slice(0, -1), undefined, 1, 31) });
      else field.specials.push({ kind: "last_day", offset: item === "L" ? 0 : Number(item.slice(2)) });
      continue;
    }
    if (minimum === 1 && maximum === 7 && /^\d+L$/.test(item)) {
      field.lastWeekdays.push(cronNumber(item.slice(0, -1), names, minimum, maximum));
      continue;
    }
    if (minimum === 1 && maximum === 7 && /^\d+#\d+$/.test(item)) {
      const [dayText, occurrenceText] = item.split("#");
      const occurrence = Number(occurrenceText);
      if (!Number.isInteger(occurrence) || occurrence < 1 || occurrence > 5) throw badRequest(`snapshot lifecycle cron day occurrence [${occurrenceText}] is invalid`);
      field.nthWeekdays.push({ day: cronNumber(dayText!, names, minimum, maximum), occurrence });
      continue;
    }

    const [rangeText, stepText] = item.split("/");
    const step = stepText === undefined ? 1 : Number(stepText);
    if (!Number.isInteger(step) || step < 1) throw badRequest(`snapshot lifecycle cron step [${stepText}] is invalid`);
    let start: number;
    let end: number;
    if (rangeText === "*") {
      start = minimum;
      end = maximum;
    } else if (rangeText?.includes("-")) {
      const [startText, endText] = rangeText.split("-");
      start = cronNumber(startText!, names, minimum, maximum);
      end = cronNumber(endText!, names, minimum, maximum);
      if (end < start) throw badRequest(`snapshot lifecycle cron range [${rangeText}] is reversed`);
    } else {
      start = cronNumber(rangeText!, names, minimum, maximum);
      end = stepText === undefined ? start : maximum;
    }
    for (let value = start; value <= end; value += step) field.values.add(value);
  }

  if (field.values.size === 0 && field.specials.length === 0 && field.lastWeekdays.length === 0 && field.nthWeekdays.length === 0) {
    throw badRequest(`snapshot lifecycle cron field [${raw}] has no valid values`);
  }
  return field;
}

function parseCron(schedule: string): CronSchedule {
  const fields = schedule.trim().split(/\s+/);
  if (fields.length !== 6) throw badRequest("snapshot lifecycle schedule must be an interval or a six-field cron expression");
  return {
    seconds: cronField(fields[0]!, 0, 59),
    minutes: cronField(fields[1]!, 0, 59),
    hours: cronField(fields[2]!, 0, 23),
    daysOfMonth: cronField(fields[3]!, 1, 31, undefined, true),
    months: cronField(fields[4]!, 1, 12, MONTH_NAMES),
    daysOfWeek: cronField(fields[5]!, 1, 7, WEEKDAY_NAMES, true),
  };
}

function matchesDayOfMonth(date: Date, field: CronField): boolean {
  const day = date.getUTCDate();
  const lastDay = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
  if (field.values.has(day) || field.specials.some((special) => special.kind === "last_day" && day === lastDay - special.offset)) return true;
  if (field.specials.some((special) => {
    if (special.kind === "last_weekday") {
      const last = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0));
      const weekday = last.getUTCDay();
      return day === last.getUTCDate() - (weekday === 6 ? 1 : weekday === 0 ? 2 : 0);
    }
    if (special.kind !== "nearest_weekday" || special.day > lastDay) return false;
    const target = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), special.day));
    const weekday = target.getUTCDay();
    const adjusted = weekday === 6 ? special.day === 1 ? 3 : special.day - 1
      : weekday === 0 ? special.day === lastDay ? special.day - 2 : special.day + 1
        : special.day;
    return day === adjusted;
  })) return true;
  return false;
}

function quartzWeekday(date: Date): number {
  return date.getUTCDay() === 0 ? 1 : date.getUTCDay() + 1;
}

function matchesDayOfWeek(date: Date, field: CronField): boolean {
  const weekday = quartzWeekday(date);
  if (field.values.has(weekday)) return true;
  if (field.lastWeekdays.some((day) => weekday === day && new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate() + 7)).getUTCMonth() !== date.getUTCMonth())) return true;
  return field.nthWeekdays.some(({ day, occurrence }) => weekday === day && Math.floor((date.getUTCDate() - 1) / 7) + 1 === occurrence);
}

function matchesCronDay(date: Date, daysOfMonth: CronField, daysOfWeek: CronField): boolean {
  const dom = daysOfMonth.wildcard || matchesDayOfMonth(date, daysOfMonth);
  const dow = daysOfWeek.wildcard || matchesDayOfWeek(date, daysOfWeek);
  if (daysOfMonth.wildcard || daysOfWeek.wildcard) return dom && dow;
  return dom || dow;
}

function nextCronExecution(schedule: string, after: number): number {
  const parsed = parseCron(schedule);
  const firstDay = new Date(Math.floor(after / 1_000) * 1_000 + 1_000);
  const dayCursor = new Date(Date.UTC(firstDay.getUTCFullYear(), firstDay.getUTCMonth(), firstDay.getUTCDate()));
  const lastDay = new Date(dayCursor.getTime() + 366 * 10 * 86_400_000);
  for (; dayCursor <= lastDay; dayCursor.setUTCDate(dayCursor.getUTCDate() + 1)) {
    if (!parsed.months.values.has(dayCursor.getUTCMonth() + 1) || !matchesCronDay(dayCursor, parsed.daysOfMonth, parsed.daysOfWeek)) continue;
    for (const hour of [...parsed.hours.values].sort((left, right) => left - right)) {
      for (const minute of [...parsed.minutes.values].sort((left, right) => left - right)) {
        for (const second of [...parsed.seconds.values].sort((left, right) => left - right)) {
          const candidate = Date.UTC(dayCursor.getUTCFullYear(), dayCursor.getUTCMonth(), dayCursor.getUTCDate(), hour, minute, second);
          if (candidate > after) return candidate;
        }
      }
    }
  }
  throw badRequest(`snapshot lifecycle schedule [${schedule}] has no execution within ten years`);
}

export function nextSlmExecution(schedule: string, after = Date.now()): number {
  const interval = ilmDurationMilliseconds(schedule);
  if (interval !== undefined) {
    if (interval <= 0) throw badRequest(`snapshot lifecycle interval [${schedule}] must be greater than zero`);
    return after + interval;
  }
  return nextCronExecution(schedule, after);
}

function durationIsValid(value: unknown): boolean {
  if (value === -1 || value === 0 || value === "-1" || value === "0") return true;
  const duration = ilmDurationMilliseconds(value);
  return duration !== undefined && duration >= 0;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

export function normalizeSlmPolicy(
  name: string,
  value: unknown,
  previous?: SlmPolicyDefinition,
  now = Date.now(),
): SlmPolicyDefinition {
  if (!name.trim() || name.includes(",") || name.includes("/")) throw badRequest("snapshot lifecycle policy id must be a non-empty identifier");
  const input = asObject(value);
  if (!input) throw badRequest("snapshot lifecycle policy must be an object");
  const unknownPolicyField = Object.keys(input).find((field) => !["schedule", "name", "repository", "config", "retention"].includes(field));
  if (unknownPolicyField) throw badRequest(`unknown snapshot lifecycle policy field [${unknownPolicyField}]`);
  if (typeof input.schedule !== "string" || input.schedule.trim() === "") throw badRequest("snapshot lifecycle policy requires a [schedule]");
  const nextExecution = nextSlmExecution(input.schedule, now);
  if (typeof input.name !== "string" || input.name.trim() === "") throw badRequest("snapshot lifecycle policy requires a [name]");
  if (typeof input.repository !== "string" || input.repository.trim() === "") throw badRequest("snapshot lifecycle policy requires a [repository]");
  const rawConfig = input.config === undefined ? {} : asObject(input.config);
  if (!rawConfig) throw badRequest("snapshot lifecycle policy [config] must be an object");
  const unknownConfigField = Object.keys(rawConfig).find((field) => ![
    "indices", "ignore_unavailable", "include_global_state", "feature_states", "metadata", "partial",
  ].includes(field));
  if (unknownConfigField) throw badRequest(`unknown snapshot lifecycle configuration field [${unknownConfigField}]`);
  const indicesValue = rawConfig.indices;
  const indices = indicesValue === undefined ? undefined
    : typeof indicesValue === "string" ? indicesValue.split(",").map((entry) => entry.trim()).filter(Boolean)
      : Array.isArray(indicesValue) && indicesValue.every((entry) => typeof entry === "string") ? indicesValue.map((entry) => entry.trim()).filter(Boolean)
        : undefined;
  if (indicesValue !== undefined && indices === undefined) throw badRequest("snapshot lifecycle [config.indices] must be a string or an array of strings");
  for (const field of ["ignore_unavailable", "include_global_state", "partial"]) {
    if (rawConfig[field] !== undefined && typeof rawConfig[field] !== "boolean") {
      throw badRequest(`snapshot lifecycle [config.${field}] must be a boolean`);
    }
  }
  const featureStates = rawConfig.feature_states;
  if (featureStates !== undefined && (!Array.isArray(featureStates) || !featureStates.every((entry) => typeof entry === "string"))) {
    throw badRequest("snapshot lifecycle [config.feature_states] must be an array of strings");
  }
  if (featureStates !== undefined) normalizeSnapshotFeatureStates(featureStates, rawConfig.include_global_state !== false);
  const metadata = rawConfig.metadata === undefined ? undefined : asObject(rawConfig.metadata);
  if (rawConfig.metadata !== undefined && !metadata) throw badRequest("snapshot lifecycle [config.metadata] must be an object");
  if (metadata && Buffer.byteLength(JSON.stringify(metadata)) >= 1_024) throw badRequest("snapshot lifecycle [config.metadata] must be less than 1024 bytes");

  let retention: SlmPolicyDefinition["policy"]["retention"];
  if (input.retention !== undefined) {
    const rawRetention = asObject(input.retention);
    if (!rawRetention) throw badRequest("snapshot lifecycle policy [retention] must be an object");
    const unknownRetentionField = Object.keys(rawRetention).find((field) => !["expire_after", "min_count", "max_count"].includes(field));
    if (unknownRetentionField) throw badRequest(`unknown snapshot lifecycle retention field [${unknownRetentionField}]`);
    if (!durationIsValid(rawRetention.expire_after)) throw badRequest("snapshot lifecycle retention requires a valid [expire_after]");
    if (!Number.isSafeInteger(rawRetention.min_count) || Number(rawRetention.min_count) < 0) throw badRequest("snapshot lifecycle retention [min_count] must be a non-negative integer");
    if (!Number.isSafeInteger(rawRetention.max_count) || Number(rawRetention.max_count) < 0) throw badRequest("snapshot lifecycle retention [max_count] must be a non-negative integer");
    if (Number(rawRetention.min_count) > Number(rawRetention.max_count)) throw badRequest("snapshot lifecycle retention [min_count] cannot exceed [max_count]");
    retention = {
      expire_after: rawRetention.expire_after as string | number,
      min_count: Number(rawRetention.min_count),
      max_count: Number(rawRetention.max_count),
    };
  }

  const policy = {
    schedule: input.schedule,
    name: input.name,
    repository: input.repository,
    config: {
      ...(indices === undefined ? {} : { indices }),
      ignore_unavailable: (rawConfig.ignore_unavailable as boolean | undefined) ?? false,
      include_global_state: (rawConfig.include_global_state as boolean | undefined) ?? true,
      ...(Array.isArray(featureStates) ? { feature_states: featureStates as string[] } : {}),
      partial: (rawConfig.partial as boolean | undefined) ?? false,
      ...(metadata ? { metadata } : {}),
    },
    ...(retention ? { retention } : {}),
  } satisfies SlmPolicyDefinition["policy"];

  return {
    name,
    version: (previous?.version ?? 0) + 1,
    modified_date: now,
    policy,
    next_execution_millis: nextExecution,
    stats: previous?.stats ?? {
      policy: name,
      snapshots_taken: 0,
      snapshots_failed: 0,
      snapshots_deleted: 0,
      snapshot_deletion_failures: 0,
    },
    ...(previous?.last_success ? { last_success: previous.last_success } : {}),
    ...(previous?.last_failure ? { last_failure: previous.last_failure } : {}),
    ...(previous?.in_progress ? { in_progress: previous.in_progress } : {}),
  };
}
