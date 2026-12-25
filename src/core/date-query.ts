import { ApiError } from "./errors.js";
import { addDateUnit, applyDateMath } from "./index-date-math.js";
import { parseIngestDateValue } from "./ingest-processors.js";

const defaultDateFormat = "strict_date_optional_time||epoch_millis";
const isoFormats = new Set([
  "strict_date_optional_time", "strict_date_optional_time_nanos", "date_optional_time", "strict_date_time", "date_time", "iso8601",
]);
const utcDate = /^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,3})?)?Z)?$/;

const splitFormats = new Map<string, string[]>();

/** Splits a mapping `format` into the names and patterns that `parseIngestDateValue` understands. Callers must not change the list. */
export function dateFieldFormats(format: unknown): string[] {
  const text = String(format ?? defaultDateFormat);
  const known = splitFormats.get(text);
  if (known) return known;
  const formats = text.split("||").map((entry) => {
    const name = entry.trim();
    if (isoFormats.has(name)) return "ISO8601";
    if (name === "strict_date" || name === "date") return "yyyy-MM-dd";
    if (name === "basic_date") return "yyyyMMdd";
    return name;
  });
  // Requests can name any format, so the list of known ones must not grow forever.
  if (splitFormats.size >= 1_000) splitFormats.clear();
  splitFormats.set(text, formats);
  return formats;
}

function digits(value: string, start: number, count: number): number {
  let number = 0;
  for (let index = start; index < start + count; index += 1) {
    const digit = value.charCodeAt(index) - 48;
    if (digit < 0 || digit > 9) return Number.NaN;
    number = number * 10 + digit;
  }
  return number;
}

/** Reads the most common dates, `2024-01-31` and `2024-01-31T10:20:30.123Z`, or returns NaN. Most of the time of a date aggregation goes into this. */
function plainUtcMillis(value: string): number {
  const length = value.length;
  if (length !== 10 && length !== 20 && length !== 24 || value.charCodeAt(4) !== 45 || value.charCodeAt(7) !== 45) return Number.NaN;
  const year = digits(value, 0, 4);
  const month = digits(value, 5, 2);
  const day = digits(value, 8, 2);
  // `Date.UTC` reads years below 100 differently, and the last days of a month need a calendar.
  if (!(year >= 100 && month >= 1 && month <= 12 && day >= 1 && day <= 28)) return Number.NaN;
  if (length === 10) return Date.UTC(year, month - 1, day);
  if (value.charCodeAt(10) !== 84 || value.charCodeAt(13) !== 58 || value.charCodeAt(16) !== 58 || value.charCodeAt(length - 1) !== 90) return Number.NaN;
  const hour = digits(value, 11, 2);
  const minute = digits(value, 14, 2);
  const second = digits(value, 17, 2);
  if (!(hour <= 23 && minute <= 59 && second <= 59)) return Number.NaN;
  if (length === 20) return Date.UTC(year, month - 1, day, hour, minute, second);
  return value.charCodeAt(19) === 46 ? Date.UTC(year, month - 1, day, hour, minute, second, digits(value, 20, 3)) : Number.NaN;
}

/** Whether a value is a date that every ISO 8601 format accepts. A false answer means nothing. */
export function isPlainUtcDate(value: unknown): boolean {
  return typeof value === "string" && !Number.isNaN(plainUtcMillis(value));
}

/** Whether a date already looks the way `Date.toISOString` writes it. */
export function isPlainUtcTimestamp(value: unknown): boolean {
  return typeof value === "string" && value.length === 24 && !Number.isNaN(plainUtcMillis(value));
}

/** Reads a document date as epoch milliseconds, or NaN. Dates without a time zone are UTC. */
export function dateMillis(value: unknown, format?: unknown): number {
  if (typeof value === "number") {
    if (format === undefined || !Number.isFinite(value)) return value;
    const formats = dateFieldFormats(format);
    if (formats.includes("epoch_millis")) return value;
    return parseIngestDateValue(value, formats, "UTC", "en", true)?.date.getTime() ?? value;
  }
  if (value instanceof Date) return value.getTime();
  if (typeof value !== "string") return Number.NaN;
  const plain = plainUtcMillis(value);
  if (!Number.isNaN(plain)) return plain;
  const timestamp = utcDate.test(value) ? Date.parse(value) : Number.NaN;
  if (Number.isFinite(timestamp)) return timestamp;
  return parseIngestDateValue(value, dateFieldFormats(format), "UTC", "en", true)?.date.getTime()
    ?? (format === undefined ? Date.parse(value) : Number.NaN);
}

/** The inclusive span of time that a date in a query stands for: `2024-01` is the whole month. */
export interface DateInterval {
  from: number;
  to: number;
  fromNanos: bigint;
  toNanos: bigint;
}

type DateUnit = "y" | "M" | "w" | "d" | "h" | "m" | "s" | "ms";

function isoPrecision(value: string): DateUnit {
  const match = /^[+-]?\d{4,}(-\d{2}(-\d{2}([T ]\d{2}(:?\d{2}(:?\d{2}([.,]\d+)?)?)?)?)?)?(?:Z|[+-]\d{2}:?(?:\d{2})?)?$/i.exec(value);
  if (!match) return "ms";
  return match[6] ? "ms" : match[5] ? "s" : match[4] ? "m" : match[3] ? "h" : match[2] ? "d" : match[1] ? "M" : "y";
}

function patternPrecision(pattern: string): DateUnit {
  const symbols = pattern.replace(/'[^']*'/g, "");
  return /[SAnN]/.test(symbols) ? "ms" : symbols.includes("s") ? "s" : symbols.includes("m") ? "m"
    : /[HhKk]/.test(symbols) ? "h" : /[dDeEcF]/.test(symbols) ? "d" : /[wW]/.test(symbols) ? "w" : /[ML]/.test(symbols) ? "M" : "y";
}

/**
 * Resolves a date in a query, including date math such as `now-1d/d` and `2024-01-31||/M`.
 * Missing or rounded parts cover their whole unit, so that `lte` includes the last day and `gt` skips it.
 */
export function dateQueryInterval(
  value: unknown,
  options: { now: number; format?: unknown; timeZone?: string },
): DateInterval {
  if (typeof value === "number" && Number.isFinite(value)) {
    const timestamp = dateMillis(value, options.format);
    const nanos = BigInt(Math.trunc(timestamp)) * 1_000_000n;
    return { from: timestamp, to: timestamp, fromNanos: nanos, toNanos: nanos };
  }
  const invalid = (): ApiError => new ApiError(400, "parse_exception",
    `failed to parse date field [${String(value)}] with format [${String(options.format ?? defaultDateFormat)}]`);
  if (typeof value !== "string" || value.trim() === "") throw invalid();
  const text = value.trim();
  const zone = options.timeZone ?? "UTC";
  const separator = text.indexOf("||");
  const relative = text.startsWith("now");
  const anchor = separator >= 0 ? text.slice(0, separator) : text;
  const math = relative ? text.slice(3).replace(/^\|\|/, "") : separator >= 0 ? text.slice(separator + 2) : "";

  let base = options.now;
  let nanosOfMilli = 0n;
  if (!relative) {
    const parsed = dateFieldFormats(options.format).flatMap((format) => {
      const date = parseIngestDateValue(anchor, [format], zone, "en", true);
      return date ? [{ format, date: date.date, nanosecond: date.nanosecond }] : [];
    })[0];
    if (!parsed) throw invalid();
    base = parsed.date.getTime();
    nanosOfMilli = BigInt(Math.trunc(parsed.nanosecond)) % 1_000_000n;
    if (!math) {
      const unit = parsed.format === "epoch_millis" ? "ms" : parsed.format === "epoch_second" ? "s"
        : parsed.format === "ISO8601" ? isoPrecision(anchor) : patternPrecision(parsed.format);
      const fromNanos = BigInt(base) * 1_000_000n + nanosOfMilli;
      if (unit === "ms") return { from: base, to: base, fromNanos, toNanos: fromNanos };
      const to = addDateUnit(parsed.date, zone, unit, 1).getTime() - 1;
      return { from: base, to, fromNanos, toNanos: BigInt(to) * 1_000_000n + 999_999n };
    }
  }
  const from = applyDateMath(new Date(base), math, zone).getTime();
  const to = applyDateMath(new Date(base), math, zone, true).getTime();
  const rounded = math.includes("/");
  const nanos = rounded ? 0n : nanosOfMilli;
  return { from, to, fromNanos: BigInt(from) * 1_000_000n + nanos, toNanos: BigInt(to) * 1_000_000n + (rounded ? 999_999n : nanos) };
}
