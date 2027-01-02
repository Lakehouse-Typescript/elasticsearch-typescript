import { badRequest } from "./errors.js";
import { compileSafeRegex } from "./safe-regex.js";

export function epochNanoseconds(value: unknown, timeZone: string): bigint | null {
  if (value === null || value === undefined || typeof value === "boolean") return null;
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) return null;
    return BigInt(value) * 1_000_000n;
  }
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : BigInt(value.getTime()) * 1_000_000n;
  if (typeof value !== "string") return null;
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(Z|[+-]\d{2}:?\d{2})?$/i.exec(value);
  if (match) {
    const year = Number(match[1]);
    const month = Number(match[2]);
    const day = Number(match[3]);
    const hour = Number(match[4] ?? 0);
    const minute = Number(match[5] ?? 0);
    const second = Number(match[6] ?? 0);
    const fraction = match[7] ?? "";
    if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return null;
    const local = new Date(0);
    local.setUTCFullYear(year, month - 1, day);
    local.setUTCHours(hour, minute, second, Number(fraction.padEnd(3, "0").slice(0, 3) || 0));
    if (local.getUTCFullYear() !== year || local.getUTCMonth() !== month - 1 || local.getUTCDate() !== day) return null;
    const zone = match[8];
    let offset = 0;
    if (zone && zone.toUpperCase() !== "Z") {
      const offsetMatch = /^([+-])(\d{2}):?(\d{2})$/.exec(zone)!;
      const minutes = Number(offsetMatch[2]) * 60 + Number(offsetMatch[3]);
      if (Number(offsetMatch[2]) > 18 || Number(offsetMatch[3]) > 59
        || Number(offsetMatch[2]) === 18 && Number(offsetMatch[3]) !== 0) return null;
      offset = (offsetMatch[1] === "+" ? 1 : -1) * minutes * 60_000;
    }
    const milliseconds = zone
      ? local.getTime() - offset
      : zonedLocalDateTimeToEpoch(local, timeZone);
    const submillisecondNanoseconds = BigInt(fraction.padEnd(9, "0").slice(3) || "0");
    return BigInt(milliseconds) * 1_000_000n + submillisecondNanoseconds;
  }
  const milliseconds = Date.parse(value);
  return Number.isNaN(milliseconds) ? null : BigInt(milliseconds) * 1_000_000n;
}

function javaDatePatternTokens(pattern: string, apiName = "ES|QL"): Array<{ token: string; literal: boolean }> {
  const tokens: Array<{ token: string; literal: boolean }> = [];
  for (let position = 0; position < pattern.length;) {
    if (pattern[position] === "'") {
      if (pattern[position + 1] === "'") {
        tokens.push({ token: "'", literal: true });
        position += 2;
        continue;
      }
      position += 1;
      let literal = "";
      let closed = false;
      while (position < pattern.length) {
        if (pattern[position] === "'" && pattern[position + 1] === "'") {
          literal += "'";
          position += 2;
        } else if (pattern[position] === "'") {
          position += 1;
          closed = true;
          break;
        } else literal += pattern[position++]!;
      }
      if (!closed) throw badRequest(`${apiName} date pattern contains an unterminated quote`);
      tokens.push({ token: literal, literal: true });
      continue;
    }
    const character = pattern[position]!;
    if (!/[A-Za-z]/.test(character)) {
      tokens.push({ token: character, literal: true });
      position += 1;
      continue;
    }
    let end = position + 1;
    while (pattern[end] === character) end += 1;
    tokens.push({ token: pattern.slice(position, end), literal: false });
    position = end;
  }
  return tokens;
}

function padDatePart(value: number, width: number): string {
  return String(value).padStart(width, "0");
}

const isoDateTimePattern = "yyyy-MM-dd'T'HH:mm:ss.SSSX";

const namedDatePatterns = new Map([
  ["iso8601", isoDateTimePattern],
  ["strict_date_optional_time", isoDateTimePattern],
  ["strict_date_optional_time_nanos", isoDateTimePattern],
  ["strict_date_time", isoDateTimePattern],
  ["date_optional_time", isoDateTimePattern],
  ["date_time", isoDateTimePattern],
  ["strict_date", "yyyy-MM-dd"],
  ["date", "yyyy-MM-dd"],
]);

const parsedDatePatterns = new Map<string, ReturnType<typeof javaDatePatternTokens>>();

function parsedDatePattern(pattern: string, apiName: string): ReturnType<typeof javaDatePatternTokens> {
  let tokens = parsedDatePatterns.get(pattern);
  if (!tokens) {
    tokens = javaDatePatternTokens(pattern, apiName);
    if (parsedDatePatterns.size >= 1_000) parsedDatePatterns.clear();
    parsedDatePatterns.set(pattern, tokens);
  }
  return tokens;
}

const dateNameFormatters = new Map<string, Intl.DateTimeFormat>();

function dateName(date: Date, part: "weekday" | "month", style: "long" | "short", timeZone: string): string {
  const key = `${part}:${style}:${timeZone}`;
  let formatter = dateNameFormatters.get(key);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat("en-US", { [part]: style, timeZone });
    dateNameFormatters.set(key, formatter);
  }
  return formatter.format(date);
}

/** The year, month, day, hour, minute and second of a date in a time zone. */
function dateTimeFields(date: Date, timeZone: string): [number, number, number, number, number, number] {
  // The calendar of `Date` is that of the formatter, which is much slower. Only early years are written differently.
  if (timeZone === "UTC" && date.getUTCFullYear() >= 1_600) {
    return [date.getUTCFullYear(), date.getUTCMonth() + 1, date.getUTCDate(), date.getUTCHours(), date.getUTCMinutes(), date.getUTCSeconds()];
  }
  const values = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(date).map((part) => [part.type, part.value]));
  return [Number(values.year), Number(values.month), Number(values.day), Number(values.hour), Number(values.minute), Number(values.second)];
}

export function formatJavaDate(value: Date, patternValue: unknown, apiName = "ES|QL", timeZone = "UTC"): string {
  const pattern = patternValue == null ? isoDateTimePattern : String(patternValue);
  const patternName = pattern.toLowerCase();
  if (patternName === "epoch_millis") return String(value.getTime());
  if (patternName === "epoch_second") return String(Math.floor(value.getTime() / 1_000));
  const selected = namedDatePatterns.get(patternName) ?? pattern;
  const date = value;
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  const displayDate = fixedOffset === undefined ? date : new Date(date.getTime() + fixedOffset);
  const formatterTimeZone = fixedOffset === undefined ? timeZone : "UTC";
  const [year, month, day, hour, minute, second] = dateTimeFields(displayDate, formatterTimeZone);
  if (selected === isoDateTimePattern && (timeZone === "UTC" || fixedOffset === 0) && year >= 1_600 && year <= 9_999) return date.toISOString();
  const parts: Record<string, number> = {
    y: year, u: year, M: month, L: month,
    d: day, D: Math.floor((Date.UTC(year, month - 1, day) - Date.UTC(year, 0, 1)) / 86_400_000) + 1, H: hour, k: hour || 24,
    K: hour % 12, h: hour % 12 || 12, m: minute, s: second,
  };
  const offsetMinutes = Math.trunc(timeZoneOffsetMilliseconds(date.getTime(), timeZone) / 60_000);
  const offsetSign = offsetMinutes < 0 ? "-" : "+";
  const offsetHour = padDatePart(Math.floor(Math.abs(offsetMinutes) / 60), 2);
  const offsetMinute = padDatePart(Math.abs(offsetMinutes) % 60, 2);
  const offsetCompact = `${offsetSign}${offsetHour}${offsetMinute}`;
  const offsetColon = `${offsetSign}${offsetHour}:${offsetMinute}`;
  const localizedZoneName = (width: number): string => {
    if (fixedOffset !== undefined) {
      if (offsetMinutes === 0) return "GMT";
      return `GMT${offsetSign}${Number(offsetHour)}${offsetMinute === "00" ? "" : `:${offsetMinute}`}`;
    }
    const zoneName = new Intl.DateTimeFormat("en-US", { timeZone, timeZoneName: width >= 4 ? "long" : "short" })
      .formatToParts(date).find((part) => part.type === "timeZoneName")?.value;
    return zoneName ?? timeZone;
  };
  return parsedDatePattern(selected, apiName).map(({ token, literal }) => {
    if (literal) return token;
    const symbol = token[0]!;
    const width = token.length;
    if (["y", "u"].includes(symbol)) return width === 2 ? padDatePart(parts[symbol]! % 100, 2) : padDatePart(parts[symbol]!, width);
    if (["M", "L"].includes(symbol)) return width >= 3 ? dateName(displayDate, "month", width === 3 ? "short" : "long", formatterTimeZone) : padDatePart(parts[symbol]!, width);
    if (symbol === "E") return dateName(displayDate, "weekday", width >= 4 ? "long" : "short", formatterTimeZone);
    if (["H", "k", "K", "h", "m", "s", "d", "D"].includes(symbol)) return padDatePart(parts[symbol]!, width);
    if (symbol === "S") return padDatePart(displayDate.getUTCMilliseconds(), 3).slice(0, width).padEnd(width, "0");
    if (symbol === "a") return hour < 12 ? "AM" : "PM";
    if (symbol === "X") return offsetMinutes === 0 ? "Z" : width === 1 ? `${offsetSign}${offsetHour}` : width === 2 ? offsetCompact : offsetColon;
    if (symbol === "x") return width === 1 ? `${offsetSign}${offsetHour}` : width === 2 ? offsetCompact : offsetColon;
    if (symbol === "Z") return width >= 4 ? `GMT${offsetColon}` : offsetCompact;
    if (symbol === "O") return `GMT${width === 1 ? `${offsetSign}${Number(offsetHour)}${offsetMinute === "00" ? "" : `:${offsetMinute}`}` : offsetColon}`;
    if (symbol === "V" && width === 2) return timeZone;
    if (symbol === "z") return localizedZoneName(width);
    if (symbol === "G") return "AD";
    if (["e", "c"].includes(symbol)) return width >= 3 ? dateName(displayDate, "weekday", width === 3 ? "short" : "long", formatterTimeZone) : padDatePart((displayDate.getUTCDay() + 6) % 7 + 1, width);
    throw badRequest(`${apiName} date pattern contains unsupported field [${token}]`);
  }).join("");
}

const dateTimePartsFormatters = new Map<string, Intl.DateTimeFormat>();

function fixedTimeZoneOffsetMilliseconds(timeZone: string): number | undefined {
  if (/^Z$/i.test(timeZone)) return 0;
  const fixedOffset = /^([+-])(\d{2}):?(\d{2})$/.exec(timeZone);
  if (!fixedOffset) return undefined;
  const hours = Number(fixedOffset[2]);
  const minutes = Number(fixedOffset[3]);
  if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) {
    throw badRequest(`date/time zone has an invalid UTC offset [${timeZone}]`);
  }
  return (fixedOffset[1] === "+" ? 1 : -1) * (hours * 60 + minutes) * 60_000;
}

export function dateTimePartsFormatter(timeZone: string): Intl.DateTimeFormat {
  let formatter = dateTimePartsFormatters.get(timeZone);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat("en-US", {
      timeZone,
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
    });
    dateTimePartsFormatters.set(timeZone, formatter);
  }
  return formatter;
}

const offsetPeriodMilliseconds = 6 * 60 * 60_000;

const offsetPeriodsByTimeZone = new Map<string, Map<number, number | undefined>>();

/** The offset of a named time zone, remembered for each period of six hours in which it does not change. */
export function timeZoneOffsetMilliseconds(timestamp: number, timeZone: string): number {
  if (timeZone === "UTC") return 0;
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  if (fixedOffset !== undefined) return fixedOffset;
  const period = Math.floor(timestamp / offsetPeriodMilliseconds);
  if (!Number.isFinite(period)) return namedTimeZoneOffsetMilliseconds(timestamp, timeZone);
  let periods = offsetPeriodsByTimeZone.get(timeZone);
  if (!periods) offsetPeriodsByTimeZone.set(timeZone, periods = new Map());
  if (!periods.has(period)) {
    if (periods.size >= 20_000) periods.clear();
    const start = period * offsetPeriodMilliseconds;
    // Before 1973, offsets had seconds and could change at any time.
    const offset = start < 94_694_400_000 ? undefined : namedTimeZoneOffsetMilliseconds(start, timeZone);
    periods.set(period, offset !== undefined && offset === namedTimeZoneOffsetMilliseconds(start + offsetPeriodMilliseconds - 1, timeZone) ? offset : undefined);
  }
  return periods.get(period) ?? namedTimeZoneOffsetMilliseconds(timestamp, timeZone);
}

function namedTimeZoneOffsetMilliseconds(timestamp: number, timeZone: string): number {
  const date = new Date(timestamp);
  const fields = dateTimePartsFormatter(timeZone).formatToParts(date);
  const values = Object.fromEntries(fields.map((field) => [field.type, field.value]));
  const localAsUtc = Date.UTC(Number(values.year), Number(values.month) - 1, Number(values.day), Number(values.hour), Number(values.minute), Number(values.second));
  return localAsUtc - Math.floor(timestamp / 1_000) * 1_000;
}

export function zonedLocalDateTimeToEpoch(localDateTime: Date, timeZone: string, preferredOffset?: number): number {
  const localAsUtc = localDateTime.getTime();
  if (!Number.isFinite(localAsUtc)) throw badRequest("ES|QL TRANGE date period is outside the supported range");
  const fixedOffset = timeZone === "UTC" ? 0 : fixedTimeZoneOffsetMilliseconds(timeZone);
  if (fixedOffset !== undefined) return localAsUtc - fixedOffset;
  const offsets = new Set<number>();
  for (const probe of [localAsUtc - 36 * 60 * 60_000, localAsUtc, localAsUtc + 36 * 60 * 60_000]) {
    offsets.add(timeZoneOffsetMilliseconds(probe, timeZone));
  }
  const candidates = [...offsets].map((offset) => localAsUtc - offset);
  const exact = candidates.filter((candidate) => candidate + timeZoneOffsetMilliseconds(candidate, timeZone) === localAsUtc);
  if (preferredOffset !== undefined) {
    const preferred = exact.find((candidate) => timeZoneOffsetMilliseconds(candidate, timeZone) === preferredOffset);
    if (preferred !== undefined) return preferred;
  }
  if (exact.length > 0) return Math.min(...exact);
  const localValues = candidates.map((candidate) => ({
    candidate,
    local: candidate + timeZoneOffsetMilliseconds(candidate, timeZone),
  }));
  const afterGap = localValues.filter((value) => value.local > localAsUtc).sort((left, right) => left.local - right.local)[0];
  if (afterGap) return afterGap.candidate;
  return localValues.sort((left, right) => right.local - left.local)[0]!.candidate;
}

export function parseJavaDate(value: string, patternValue: unknown, optionsValue?: unknown): Date | null {
  const options = optionsValue !== null && typeof optionsValue === "object" && !Array.isArray(optionsValue)
    ? optionsValue as Record<string, unknown>
    : {};
  const timeZone = typeof options.time_zone === "string" ? options.time_zone : "UTC";
  const locale = typeof options.locale === "string" ? options.locale : "en-US";
  const apiName = typeof options.api_name === "string" ? options.api_name : "ES|QL";
  try {
    if (fixedTimeZoneOffsetMilliseconds(timeZone) === undefined) new Intl.DateTimeFormat(locale, { timeZone });
  } catch {
    throw badRequest(`${apiName} DATE_PARSE options contain an invalid locale or time_zone`);
  }
  const pattern = patternValue == null ? "strict_date_optional_time" : String(patternValue);
  const named = ["iso8601", "strict_date_optional_time", "strict_date_optional_time_nanos", "strict_date_time", "date_optional_time", "date_time"];
  if (named.includes(pattern.toLowerCase())) {
    if (/(?:Z|[+-]\d{2}:?\d{2})$/i.test(value)) {
      const parsed = new Date(value);
      return Number.isNaN(parsed.getTime()) ? null : parsed;
    }
    const localMatch = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?$/.exec(value);
    if (!localMatch) return null;
    const local = new Date(0);
    local.setUTCFullYear(Number(localMatch[1]), Number(localMatch[2]) - 1, Number(localMatch[3]));
    local.setUTCHours(Number(localMatch[4] ?? 0), Number(localMatch[5] ?? 0), Number(localMatch[6] ?? 0), Number((localMatch[7] ?? "").padEnd(3, "0").slice(0, 3) || 0));
    if (local.getUTCFullYear() !== Number(localMatch[1]) || local.getUTCMonth() !== Number(localMatch[2]) - 1
      || local.getUTCDate() !== Number(localMatch[3]) || local.getUTCHours() > 23 || local.getUTCMinutes() > 59 || local.getUTCSeconds() > 59) return null;
    const timestamp = local.getTime() - timeZoneOffsetMilliseconds(local.getTime(), timeZone);
    return new Date(timestamp);
  }
  const tokens = javaDatePatternTokens(pattern, apiName);
  const captures: Array<{ token: string; group: string }> = [];
  let source = "^";
  let groupNumber = 0;
  for (const entry of tokens) {
    if (entry.literal) {
      source += entry.token.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      continue;
    }
    const symbol = entry.token[0]!;
    const width = entry.token.length;
    let fragment: string;
    if (["y", "u"].includes(symbol)) fragment = width === 2 ? "\\d{2}" : width === 1 ? "\\d{1,4}" : `\\d{${width}}`;
    else if (["M", "L"].includes(symbol)) fragment = width >= 3 ? "[\\p{L}.]+" : width === 1 ? "\\d{1,2}" : "\\d{2}";
    else if (["d", "H", "h", "k", "K", "m", "s"].includes(symbol)) fragment = width === 1 ? "\\d{1,2}" : "\\d{2}";
    else if (symbol === "S") fragment = `\\d{1,${Math.max(1, width)}}`;
    else if (["X", "x", "Z", "O"].includes(symbol)) fragment = "Z|[+-]\\d{2}:?\\d{2}";
    else if (symbol === "V" && width === 2) fragment = "[A-Za-z_+-][A-Za-z0-9_+./-]*";
    else if (symbol === "a") fragment = "AM|PM|am|pm";
    else throw badRequest(`${apiName} date pattern contains unsupported parse field [${entry.token}]`);
    const group = `f${groupNumber++}`;
    source += `(?<${group}>${fragment})`;
    captures.push({ token: entry.token, group });
  }
  source += "$";
  const match = compileSafeRegex(source, "u", `${apiName} date pattern`).exec(value);
  if (!match?.groups) return null;
  const fields: Record<"y" | "M" | "d" | "H" | "h" | "k" | "K" | "m" | "s" | "S", number> = {
    y: 1970, M: 1, d: 1, H: 0, h: 12, k: 0, K: 0, m: 0, s: 0, S: 0,
  };
  let offsetText: string | undefined;
  let parsedTimeZone = timeZone;
  let isPm = false;
  for (const capture of captures) {
    const raw = match.groups[capture.group]!;
    const symbol = capture.token[0]!;
    const width = capture.token.length;
    if (["X", "x", "Z", "O"].includes(symbol)) offsetText = raw;
    else if (symbol === "V") parsedTimeZone = raw;
    else if (symbol === "a") isPm = raw.toLowerCase() === "pm";
    else if (["M", "L"] .includes(symbol) && width >= 3) {
      const names = Array.from({ length: 12 }, (_, month) => [month + 1, new Intl.DateTimeFormat(locale, { month: width === 3 ? "short" : "long", timeZone: "UTC" }).format(new Date(Date.UTC(2024, month, 1)))] as const);
      const found = names.find(([, name]) => name.toLowerCase().replace(/\\.$/, "") === raw.toLowerCase().replace(/\\.$/, ""));
      if (!found) return null;
      fields.M = found[0];
    } else {
      const value = Number(raw);
      if (["y", "u"].includes(symbol)) fields.y = width === 2 ? 2000 + value : value;
      else if (["M", "L"].includes(symbol)) fields.M = value;
      else if (symbol === "d") fields.d = value;
      else if (["H", "h", "k", "K"].includes(symbol)) fields[symbol as "H" | "h" | "k" | "K"] = value;
      else if (symbol === "m") fields.m = value;
      else if (symbol === "s") fields.s = value;
      else if (symbol === "S") fields.S = Number((raw + "000").slice(0, 3));
    }
  }
  let hour = fields.H;
  if (captures.some(({ token }) => token[0] === "h")) hour = fields.h % 12 + (isPm ? 12 : 0);
  else if (captures.some(({ token }) => token[0] === "k")) hour = fields.k % 24;
  else if (captures.some(({ token }) => token[0] === "K")) hour = fields.K + (isPm ? 12 : 0);
  if (fields.M < 1 || fields.M > 12 || fields.d < 1 || fields.d > 31 || hour < 0 || hour > 23 || fields.m > 59 || fields.s > 59) return null;
  const local = new Date(0);
  local.setUTCFullYear(fields.y, fields.M - 1, fields.d);
  local.setUTCHours(hour, fields.m, fields.s, fields.S);
  if (local.getUTCFullYear() !== fields.y || local.getUTCMonth() !== fields.M - 1 || local.getUTCDate() !== fields.d) return null;
  if (offsetText) {
    if (/^Z$/i.test(offsetText)) return local;
    const offsetMatch = /^([+-])(\d{2}):?(\d{2})$/.exec(offsetText);
    if (!offsetMatch) return local;
    const hours = Number(offsetMatch[2]);
    const minutes = Number(offsetMatch[3]);
    if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) return null;
    const offset = (hours * 60 + minutes) * 60_000 * (offsetMatch[1] === "+" ? 1 : -1);
    return new Date(local.getTime() - offset);
  }
  if (parsedTimeZone !== timeZone && fixedTimeZoneOffsetMilliseconds(parsedTimeZone) === undefined) {
    try {
      new Intl.DateTimeFormat(locale, { timeZone: parsedTimeZone });
    } catch {
      throw badRequest(`${apiName} DATE_PARSE received an invalid time zone [${parsedTimeZone}]`);
    }
  }
  let timestamp = local.getTime() - timeZoneOffsetMilliseconds(local.getTime(), parsedTimeZone);
  timestamp = local.getTime() - timeZoneOffsetMilliseconds(timestamp, parsedTimeZone);
  const result = new Date(timestamp);
  return Number.isNaN(result.getTime()) ? null : result;
}
