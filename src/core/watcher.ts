import { badRequest } from "./errors.js";
import { nextSlmExecution } from "./slm.js";
import type { WatcherRecord } from "./types.js";

type ObjectValue = Record<string, unknown>;

export function normalizeWatcherDefinition(value: unknown): ObjectValue {
  const watch = asObject(value);
  if (!watch) throw badRequest("watch definition must be an object");
  const trigger = asObject(watch.trigger);
  const schedule = asObject(trigger?.schedule);
  if (!schedule) throw badRequest("watch definition requires [trigger.schedule]");
  const scheduleTypes = Object.keys(schedule).filter((key) => key !== "timezone");
  if (scheduleTypes.length !== 1) throw badRequest("watch schedule must define exactly one schedule type");
  const scheduleType = scheduleTypes[0]!;
  if (!["interval", "cron", "hourly", "daily", "weekly", "monthly", "yearly"].includes(scheduleType)) {
    throw badRequest(`watch schedule type [${scheduleType}] is not supported`);
  }
  if (scheduleType === "interval" && schedule.timezone !== undefined) {
    throw badRequest("watch interval schedules do not support [timezone]");
  }
  if (!asObject(watch.input)) throw badRequest("watch definition requires [input]");
  const input = asObject(watch.input)!;
  const inputTypes = Object.keys(input);
  if (inputTypes.length !== 1 || !["simple", "search", "chain", "http"].includes(inputTypes[0]!)) {
    throw badRequest("watch input must define one supported input type");
  }
  if (inputTypes[0] === "search" && !asObject(asObject(input.search)?.request)) {
    throw badRequest("watch search input requires [request]");
  }
  if (inputTypes[0] === "chain" && !Array.isArray(asObject(input.chain)?.inputs)) {
    throw badRequest("watch chain input requires an [inputs] array");
  }
  if (inputTypes[0] === "http" && !asObject(asObject(input.http)?.request)) {
    throw badRequest("watch HTTP input requires [request]");
  }
  const actions = asObject(watch.actions);
  if (!actions) throw badRequest("watch definition requires [actions]");
  for (const [actionId, rawAction] of Object.entries(actions)) {
    const action = asObject(rawAction);
    const actionTypes = Object.keys(action ?? {}).filter((key) => ["email", "webhook", "index", "logging", "slack", "pagerduty"].includes(key));
    if (actionTypes.length !== 1) throw badRequest(`watch action [${actionId}] must define exactly one supported action`);
  }
  if (watch.condition !== undefined) {
    const condition = asObject(watch.condition);
    if (!condition || Object.keys(condition).length !== 1
      || !["always", "never", "compare", "array_compare", "script"].includes(Object.keys(condition)[0]!)) {
      throw badRequest("watch condition must define one supported condition type");
    }
  }
  return {
    ...watch,
    condition: watch.condition ?? { always: {} },
  };
}

export function createWatcherRecord(id: string, definition: ObjectValue, active = true, now = Date.now()): WatcherRecord {
  const watch = normalizeWatcherDefinition(definition);
  const actions = asObject(watch.actions) ?? {};
  return {
    id,
    watch,
    version: 1,
    seq_no: 0,
    primary_term: 1,
    status: {
      actions: Object.fromEntries(Object.keys(actions).map((name) => [name, { ack: { state: "awaits_successful_execution" as const } }])),
      state: { active, timestamp: new Date(now).toISOString() },
      version: 1,
    },
    ...(active ? { next_run_at: nextWatcherExecution(watch, now) } : {}),
  };
}

export function nextWatcherExecution(watch: ObjectValue, after = Date.now()): number {
  const schedule = asObject(asObject(watch.trigger)?.schedule);
  if (!schedule) throw badRequest("watch definition requires [trigger.schedule]");
  const type = Object.keys(schedule).find((key) => key !== "timezone");
  const timezone = typeof schedule.timezone === "string" ? schedule.timezone : undefined;
  if (type === "interval") {
    const expression = schedule[type];
    if (typeof expression !== "string") throw badRequest(`watch schedule [${type}] must be a string`);
    return nextSlmExecution(expression, after);
  }
  if (type === "cron") {
    const expression = schedule[type];
    if (typeof expression !== "string") throw badRequest(`watch schedule [${type}] must be a string`);
    if (!timezone) return nextSlmExecution(expression, after);
    const local = timezoneParts(new Date(after), timezone);
    const localAfter = Date.UTC(local.year, local.month - 1, local.day, local.hour, local.minute, local.second);
    const nextLocal = new Date(nextSlmExecution(expression, localAfter));
    return zonedDateTimeToUtc(nextLocal.getUTCFullYear(), nextLocal.getUTCMonth(), nextLocal.getUTCDate(), nextLocal.getUTCHours(), nextLocal.getUTCMinutes(), timezone);
  }
  const candidates: number[] = [];
  const maxDays = type === "yearly" ? 366 * 5 : type === "monthly" ? 366 : 14;
  const targetDates = scheduleDates(type!, schedule[type!] as unknown);
  for (let offset = 0; offset <= maxDays + 2; offset += 1) {
    const probe = new Date(after + offset * 86_400_000);
    const parts = timezone ? timezoneParts(probe, timezone) : {
      year: probe.getUTCFullYear(), month: probe.getUTCMonth() + 1, day: probe.getUTCDate(), hour: probe.getUTCHours(), minute: probe.getUTCMinutes(), second: probe.getUTCSeconds(),
    };
    const day = new Date(Date.UTC(parts.year, parts.month - 1, parts.day));
    if (!targetDates(day)) continue;
    for (const [hour, minute] of scheduleTimes(type!, schedule[type!] as unknown)) {
      const candidate = timezone
        ? zonedDateTimeToUtc(parts.year, parts.month - 1, parts.day, hour, minute, timezone)
        : Date.UTC(parts.year, parts.month - 1, parts.day, hour, minute);
      if (candidate > after) candidates.push(candidate);
    }
    if (candidates.length > 0) return Math.min(...candidates);
  }
  throw badRequest("watch schedule has no execution in the next five years");
}

export function evaluateWatcherCondition(conditionValue: unknown, context: ObjectValue): boolean {
  const condition = asObject(conditionValue) ?? { always: {} };
  if (Object.hasOwn(condition, "always")) return true;
  if (Object.hasOwn(condition, "never")) return false;
  const comparison = asObject(condition.compare);
  if (comparison) {
    return Object.entries(comparison).every(([path, expected]) => {
      const operators = asObject(expected);
      if (!operators) return false;
      return Object.entries(operators).every(([operator, value]) => compareValues(pathValue(context, path), operator, value));
    });
  }
  const arrayCompare = asObject(condition.array_compare);
  if (arrayCompare) {
    return Object.entries(arrayCompare).every(([path, rawOptions]) => {
      const options = asObject(rawOptions) ?? {};
      const values = pathValue(context, path);
      const items = Array.isArray(values) ? values : [];
      const quantifier = String(options.quantifier ?? "some").toLowerCase();
      const itemPath = typeof options.path === "string" ? options.path : "";
      const comparisons = Object.entries(options).filter(([operator]) => !["path", "quantifier"].includes(operator));
      if (comparisons.length === 0) return false;
      const compareEntry = (item: unknown): boolean => {
        const actual = itemPath ? nestedPathValue(item, itemPath) : item;
        return comparisons.every(([operator, value]) => compareValues(actual, operator, value));
      };
      if (quantifier === "all") return items.every(compareEntry);
      if (quantifier === "none") return items.every((item) => !compareEntry(item));
      return items.some(compareEntry);
    });
  }
  const script = asObject(condition.script);
  if (script) {
    const source = String(script.source ?? script.id ?? "").trim();
    if (source === "true") return true;
    if (source === "false" || source === "") return false;
    const match = source.match(/^(?:return\s+)?ctx\.payload\.([\w.@-]+)\s*(>=|<=|==|!=|>|<)\s*(-?\d+(?:\.\d+)?)\s*;?$/);
    if (match) return compareValues(pathValue(context, `ctx.payload.${match[1]}`), ({ ">": "gt", ">=": "gte", "<": "lt", "<=": "lte", "==": "eq", "!=": "not_eq" } as Record<string, string>)[match[2]!]!, Number(match[3]));
  }
  return false;
}

export function watcherPathValue(context: ObjectValue, path: string): unknown {
  return pathValue(context, path);
}

function scheduleDates(type: string, value: unknown): (date: Date) => boolean {
  const entries = Array.isArray(value) ? value : [value];
  const values = entries.map(asObject).filter((entry): entry is ObjectValue => entry !== undefined);
  if (type === "hourly" || type === "daily") return () => true;
  if (type === "weekly") {
    const weekdays = new Set(values.flatMap((entry) => Array.isArray(entry.on) ? entry.on : []).map((day) => weekdayNumber(day)));
    return (date) => weekdays.has(date.getUTCDay());
  }
  if (type === "monthly") {
    const monthDays = new Set(values.flatMap((entry) => Array.isArray(entry.on) ? entry.on : []).map(Number));
    return (date) => monthDays.has(date.getUTCDate()) || (monthDays.has(-1) && date.getUTCDate() === new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate());
  }
  if (type === "yearly") {
    const months = new Set(values.flatMap((entry) => Array.isArray(entry.in) ? entry.in : []).map(monthNumber));
    const monthDays = new Set(values.flatMap((entry) => Array.isArray(entry.on) ? entry.on : []).map(Number));
    return (date) => months.has(date.getUTCMonth()) && monthDays.has(date.getUTCDate());
  }
  return () => true;
}

function scheduleTimes(type: string, value: unknown): Array<[number, number]> {
  if (type === "hourly") {
    const minutes = (asObject(value)?.minute);
    const values = Array.isArray(minutes) ? minutes.map(Number) : [Number(minutes)];
    const valid = [...new Set(values.filter((minute) => Number.isInteger(minute) && minute >= 0 && minute < 60))];
    return Array.from({ length: 24 }, (_, hour) => valid.map((minute) => [hour, minute] as [number, number])).flat();
  }
  const entries = Array.isArray(value) ? value : [value];
  const times = entries.flatMap((entry) => {
    const options = asObject(entry) ?? {};
    const at = Array.isArray(options.at) ? options.at : [options.at];
    return at.flatMap((time) => {
      const parsed = asObject(time);
      if (parsed) return [[Number(parsed.hour), Number(parsed.minute)] as [number, number]];
      if (typeof time === "string") {
        const match = time.match(/^(\d{1,2}):(\d{2})$/);
        if (match) return [[Number(match[1]), Number(match[2])] as [number, number]];
      }
      return [];
    });
  });
  return times.filter(([hour, minute]) => Number.isInteger(hour) && hour >= 0 && hour < 24 && Number.isInteger(minute) && minute >= 0 && minute < 60);
}

function weekdayNumber(value: unknown): number {
  const name = String(value).toLowerCase();
  const weekdays: Record<string, number> = { sunday: 0, sun: 0, monday: 1, mon: 1, tuesday: 2, tue: 2, wednesday: 3, wed: 3, thursday: 4, thu: 4, friday: 5, fri: 5, saturday: 6, sat: 6 };
  return weekdays[name] ?? -1;
}

function monthNumber(value: unknown): number {
  const name = String(value).toLowerCase();
  const months: Record<string, number> = { january: 0, jan: 0, february: 1, feb: 1, march: 2, mar: 2, april: 3, apr: 3, may: 4, june: 5, jun: 5, july: 6, jul: 6, august: 7, aug: 7, september: 8, sep: 8, october: 9, oct: 9, november: 10, nov: 10, december: 11, dec: 11 };
  return months[name] ?? -1;
}

function timezoneParts(date: Date, timezone: string): { year: number; month: number; day: number; hour: number; minute: number; second: number } {
  try {
    const parts = new Intl.DateTimeFormat("en-CA", {
      timeZone: timezone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
    }).formatToParts(date);
    const read = (type: string): number => Number(parts.find((part) => part.type === type)?.value);
    return { year: read("year"), month: read("month"), day: read("day"), hour: read("hour"), minute: read("minute"), second: read("second") };
  } catch {
    throw badRequest(`invalid watch schedule timezone [${timezone}]`);
  }
}

function zonedDateTimeToUtc(year: number, monthIndex: number, day: number, hour: number, minute: number, timezone: string): number {
  const desiredLocal = Date.UTC(year, monthIndex, day, hour, minute);
  let candidate = desiredLocal;
  for (let iteration = 0; iteration < 4; iteration += 1) {
    const parts = timezoneParts(new Date(candidate), timezone);
    const representedLocal = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
    const difference = desiredLocal - representedLocal;
    if (difference === 0) break;
    candidate += difference;
  }
  return candidate;
}

function pathValue(context: ObjectValue, path: string): unknown {
  const segments = path.split(".").filter((segment) => segment && segment !== "ctx");
  let current: unknown = context;
  for (const segment of segments) {
    if (Array.isArray(current)) current = current.map((entry) => asObject(entry)?.[segment]).filter((entry) => entry !== undefined);
    else current = asObject(current)?.[segment];
  }
  return current;
}

function compareValues(actual: unknown, operator: string, expected: unknown): boolean {
  expected = asObject(expected)?.value ?? expected;
  const order = compare(actual, expected);
  if (operator === "gt") return order > 0;
  if (operator === "gte") return order >= 0;
  if (operator === "lt") return order < 0;
  if (operator === "lte") return order <= 0;
  if (operator === "eq") return order === 0;
  if (operator === "not_eq") return order !== 0;
  if (operator === "contains") return Array.isArray(actual) ? actual.some((item) => compare(item, expected) === 0) : String(actual ?? "").includes(String(expected));
  if (operator === "not_contains") return !compareValues(actual, "contains", expected);
  if (operator === "exists") return actual !== undefined && actual !== null;
  return false;
}

function compare(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  if (typeof left === "number" && typeof right === "number") return left - right;
  return String(left).localeCompare(String(right));
}

function nestedPathValue(value: unknown, path: string): unknown {
  return path.split(".").reduce<unknown>((current, segment) => asObject(current)?.[segment], value);
}

function asObject(value: unknown): ObjectValue | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as ObjectValue : undefined;
}
