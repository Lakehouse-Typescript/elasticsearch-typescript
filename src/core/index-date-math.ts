import { badRequest } from "./errors.js";
import { formatIngestIndexDate } from "./ingest-processors.js";

interface ZonedDateParts {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
  millisecond: number;
}

function fixedOffsetMinutes(timeZone: string): number | undefined {
  if (timeZone === "Z" || timeZone === "UTC" || timeZone === "Etc/UTC" || timeZone === "GMT") return 0;
  const match = /^([+-])(\d{2}):?(\d{2})?$/u.exec(timeZone);
  if (!match) return undefined;
  const hours = Number(match[2]);
  const minutes = Number(match[3] ?? 0);
  if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) return undefined;
  return (match[1] === "-" ? -1 : 1) * (hours * 60 + minutes);
}

function dateParts(date: Date, timeZone: string): ZonedDateParts {
  const offset = fixedOffsetMinutes(timeZone);
  const localDate = offset === undefined ? date : new Date(date.getTime() + offset * 60_000);
  if (offset !== undefined) {
    return {
      year: localDate.getUTCFullYear(),
      month: localDate.getUTCMonth() + 1,
      day: localDate.getUTCDate(),
      hour: localDate.getUTCHours(),
      minute: localDate.getUTCMinutes(),
      second: localDate.getUTCSeconds(),
      millisecond: localDate.getUTCMilliseconds(),
    };
  }
  try {
    const values = new Map(new Intl.DateTimeFormat("en-CA", {
      timeZone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
    }).formatToParts(date).map(({ type, value }) => [type, value]));
    return {
      year: Number(values.get("year")),
      month: Number(values.get("month")),
      day: Number(values.get("day")),
      hour: Number(values.get("hour")),
      minute: Number(values.get("minute")),
      second: Number(values.get("second")),
      millisecond: date.getUTCMilliseconds(),
    };
  } catch {
    throw badRequest(`[time_zone] [${timeZone}] is not supported`);
  }
}

function dateFromParts(parts: ZonedDateParts, timeZone: string): Date {
  const target = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second, parts.millisecond);
  const offset = fixedOffsetMinutes(timeZone);
  if (offset !== undefined) return new Date(target - offset * 60_000);

  let timestamp = target;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    const actual = dateParts(new Date(timestamp), timeZone);
    const actualAsUtc = Date.UTC(actual.year, actual.month - 1, actual.day, actual.hour, actual.minute, actual.second, actual.millisecond);
    const adjustment = target - actualAsUtc;
    timestamp += adjustment;
    if (adjustment === 0) break;
  }
  return new Date(timestamp);
}

function addCalendarUnit(date: Date, timeZone: string, unit: string, amount: number): Date {
  const parts = dateParts(date, timeZone);
  if (unit === "y" || unit === "M") {
    const day = parts.day;
    const monthDate = new Date(Date.UTC(parts.year, parts.month - 1, 1));
    if (unit === "y") monthDate.setUTCFullYear(monthDate.getUTCFullYear() + amount);
    else monthDate.setUTCMonth(monthDate.getUTCMonth() + amount);
    parts.year = monthDate.getUTCFullYear();
    parts.month = monthDate.getUTCMonth() + 1;
    parts.day = Math.min(day, new Date(Date.UTC(parts.year, parts.month, 0)).getUTCDate());
  } else {
    const days = unit === "w" ? amount * 7 : amount;
    const moved = new Date(Date.UTC(parts.year, parts.month - 1, parts.day + days));
    parts.year = moved.getUTCFullYear();
    parts.month = moved.getUTCMonth() + 1;
    parts.day = moved.getUTCDate();
  }
  return dateFromParts(parts, timeZone);
}

function roundDate(date: Date, timeZone: string, unit: string): Date {
  const parts = dateParts(date, timeZone);
  if (unit === "y") {
    parts.month = 1;
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (unit === "M") {
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (unit === "w" || unit === "d") {
    if (unit === "w") {
      const day = new Date(Date.UTC(parts.year, parts.month - 1, parts.day)).getUTCDay();
      const monday = new Date(Date.UTC(parts.year, parts.month - 1, parts.day - (day + 6) % 7));
      parts.year = monday.getUTCFullYear();
      parts.month = monday.getUTCMonth() + 1;
      parts.day = monday.getUTCDate();
    }
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (unit === "h" || unit === "H") {
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (unit === "m") {
    parts.second = 0;
    parts.millisecond = 0;
  } else if (unit === "s") parts.millisecond = 0;
  return dateFromParts(parts, timeZone);
}

/** Moves a date by whole units; days and longer follow the calendar of the time zone. */
export function addDateUnit(date: Date, timeZone: string, unit: string, amount: number): Date {
  return ["y", "M", "w", "d"].includes(unit)
    ? addCalendarUnit(date, timeZone, unit, amount)
    : new Date(date.getTime() + amount * ({ h: 3_600_000, H: 3_600_000, m: 60_000, s: 1_000 }[unit]!));
}

/** Applies date math. With `roundUp`, `/d` gives the last millisecond of the day instead of the first. */
export function applyDateMath(date: Date, expression: string, timeZone: string, roundUp = false): Date {
  let current = date;
  for (let position = 0; position < expression.length;) {
    const operator = expression[position];
    if (operator !== "+" && operator !== "-" && operator !== "/") {
      throw badRequest(`invalid date math expression [${expression}]`);
    }
    position += 1;
    const amountStart = position;
    while (position < expression.length && /\d/u.test(expression[position]!)) position += 1;
    const hasAmount = position > amountStart;
    const amount = hasAmount ? Number(expression.slice(amountStart, position)) : 1;
    const unit = expression[position];
    if (!unit || !["y", "M", "w", "d", "h", "H", "m", "s"].includes(unit)) {
      throw badRequest(`invalid date math expression [${expression}]`);
    }
    position += 1;
    if (operator === "/") {
      if (hasAmount && amount !== 1) throw badRequest(`rounding can only be used on a single date math unit [${expression}]`);
      current = roundDate(current, timeZone, unit);
      if (roundUp) current = new Date(addDateUnit(current, timeZone, unit, 1).getTime() - 1);
    } else {
      current = addDateUnit(current, timeZone, unit, amount * (operator === "-" ? -1 : 1));
    }
  }
  return current;
}

function formatDateMathPlaceholder(value: string, now: number): string {
  const formatStart = value.indexOf("{");
  let dateMath = value;
  let pattern = "uuuu.MM.dd";
  let timeZone = "UTC";
  if (formatStart >= 0) {
    if (!value.endsWith("}")) throw badRequest("date math placeholder is open ended");
    dateMath = value.slice(0, formatStart);
    const formatAndZone = value.slice(formatStart + 1, -1).replace(/\\([{}|])/gu, "$1");
    const separator = formatAndZone.indexOf("|");
    pattern = separator < 0 ? formatAndZone : formatAndZone.slice(0, separator);
    if (!pattern) throw badRequest("date math placeholder is missing a date format");
    if (separator >= 0) timeZone = formatAndZone.slice(separator + 1);
  }

  let base: string;
  let math: string;
  const separator = dateMath.indexOf("||");
  if (dateMath.startsWith("now")) {
    base = "now";
    math = dateMath.slice(3);
  } else if (separator < 0) {
    base = dateMath;
    math = "";
  } else {
    base = dateMath.slice(0, separator);
    math = dateMath.slice(separator + 2);
  }
  let date: Date;
  if (base === "now") date = new Date(now);
  else if (/^-?\d{10,}$/u.test(base)) date = new Date(Number(base));
  else {
    const timestamp = Date.parse(base);
    if (!Number.isFinite(timestamp)) throw badRequest(`invalid date math base [${base}]`);
    date = new Date(timestamp);
  }
  if (!Number.isFinite(date.getTime())) throw badRequest(`invalid date math base [${base}]`);
  const resolved = applyDateMath(date, math, timeZone);
  const offset = fixedOffsetMinutes(timeZone);
  if (offset === undefined) dateParts(resolved, timeZone);
  try {
    return formatIngestIndexDate(
      offset === undefined ? resolved : new Date(resolved.getTime() + offset * 60_000),
      pattern,
      offset === undefined ? timeZone : "UTC",
    );
  } catch {
    throw badRequest(`[format] [${pattern}] is not supported`);
  }
}

export function resolveDateMathIndexExpression(expression: string, now = Date.now()): string {
  if (!expression.startsWith("<") || !expression.endsWith(">")) return expression;
  const content = expression.slice(1, -1);
  let result = "";
  for (let position = 0; position < content.length;) {
    const character = content[position]!;
    if (character === "\\") {
      if (position + 1 < content.length) result += content[position + 1]!;
      position += 2;
      continue;
    }
    if (character === "}") throw badRequest("invalid dynamic index name expression");
    if (character !== "{") {
      result += character;
      position += 1;
      continue;
    }

    let end = position + 1;
    let nested = 0;
    let escaped = false;
    for (; end < content.length; end += 1) {
      const current = content[end]!;
      if (escaped) {
        escaped = false;
      } else if (current === "\\") {
        escaped = true;
      } else if (current === "{") {
        nested += 1;
      } else if (current === "}") {
        if (nested === 0) break;
        nested -= 1;
      }
    }
    if (end >= content.length) throw badRequest("date math placeholder is open ended");
    result += formatDateMathPlaceholder(content.slice(position + 1, end), now);
    position = end + 1;
  }
  if (!result) throw badRequest("date math index expression resolved to an empty name");
  return result;
}
