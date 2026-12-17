type DissectModifier = "none" | "skip" | "append" | "append_order" | "field_name" | "field_value";

interface DissectKey {
  name: string;
  modifier: DissectModifier;
  skipRightPadding: boolean;
  appendOrder?: number;
}

interface DissectPair {
  key: DissectKey;
  delimiter: string;
}

function dissectKey(raw: string): DissectKey {
  const skipRightPadding = raw.endsWith("->");
  const value = skipRightPadding ? raw.slice(0, -2) : raw;
  if (value === "" || value.startsWith("?")) {
    return { name: value.slice(1), modifier: "skip", skipRightPadding };
  }
  if (value.startsWith("+")) {
    const ordered = /^\+(.+)\/(\d+)$/u.exec(value);
    if (ordered) {
      return { name: ordered[1]!, modifier: "append_order", appendOrder: Number(ordered[2]), skipRightPadding };
    }
    if (value.length === 1) throw new Error("The key name could not be determined");
    return { name: value.slice(1), modifier: "append", skipRightPadding };
  }
  if (value.startsWith("*")) return { name: value.slice(1), modifier: "field_name", skipRightPadding };
  if (value.startsWith("&")) return { name: value.slice(1), modifier: "field_value", skipRightPadding };
  if (value.length === 0) return { name: "", modifier: "skip", skipRightPadding };
  return { name: value, modifier: "none", skipRightPadding };
}

function parseDissectPattern(pattern: string): { leading: string; pairs: DissectPair[] } {
  const firstKey = pattern.indexOf("%{");
  if (firstKey < 0) throw new Error("Unable to find any keys or delimiters");
  const leading = pattern.slice(0, firstKey);
  const pairs: DissectPair[] = [];
  let position = firstKey;
  while (position >= 0) {
    const keyStart = position + 2;
    const keyEnd = pattern.indexOf("}", keyStart);
    if (keyEnd < 0) throw new Error("The key name could not be determined");
    const nextKey = pattern.indexOf("%{", keyEnd + 1);
    pairs.push({
      key: dissectKey(pattern.slice(keyStart, keyEnd)),
      delimiter: pattern.slice(keyEnd + 1, nextKey < 0 ? pattern.length : nextKey),
    });
    position = nextKey;
  }
  if (pairs.length === 0 || pairs.every(({ key }) => key.modifier === "skip")) {
    throw new Error("Unable to find any keys or delimiters");
  }
  const references = new Map<string, { names: number; values: number }>();
  for (const { key } of pairs) {
    if (key.modifier === "field_name" || key.modifier === "field_value") {
      const current = references.get(key.name) ?? { names: 0, values: 0 };
      if (key.modifier === "field_name") current.names += 1;
      else current.values += 1;
      references.set(key.name, current);
    }
  }
  for (const [name, reference] of references) {
    if (reference.names !== 1 || reference.values !== 1) {
      throw new Error(`Found invalid key/reference associations for [${name}]`);
    }
  }
  return { leading, pairs };
}

export function dissectIngestFields(input: string, pattern: string, appendSeparator = ""): Record<string, string> | undefined {
  const { leading, pairs } = parseDissectPattern(pattern);
  if (!input.startsWith(leading) || input.length <= leading.length) return undefined;
  let position = leading.length;
  const values: string[] = [];
  for (const pair of pairs) {
    if (pair.delimiter.length === 0) {
      values.push(input.slice(position));
      position = input.length;
      continue;
    }
    const delimiterPosition = input.indexOf(pair.delimiter, position);
    if (delimiterPosition < 0) return undefined;
    values.push(input.slice(position, delimiterPosition));
    position = delimiterPosition + pair.delimiter.length;
    if (pair.key.skipRightPadding) {
      while (input.startsWith(pair.delimiter, position)) position += pair.delimiter.length;
    }
  }

  const appendNames = new Set(pairs.filter(({ key }) => key.modifier === "append" || key.modifier === "append_order").map(({ key }) => key.name));
  const fields: Record<string, string> = {};
  const appended = new Map<string, Array<{ value: string; order: number }>>();
  const references = new Map<string, { field?: string; value?: string }>();
  let implicitAppendOrder = -1000;
  for (let index = 0; index < pairs.length; index += 1) {
    const key = pairs[index]!.key;
    const value = values[index]!;
    if (key.modifier === "skip") continue;
    if (key.modifier === "field_name" || key.modifier === "field_value") {
      const reference = references.get(key.name) ?? {};
      if (key.modifier === "field_name") reference.field = value;
      else reference.value = value;
      references.set(key.name, reference);
      continue;
    }
    if (key.modifier === "append" || key.modifier === "append_order" || appendNames.has(key.name)) {
      const order = key.modifier === "append_order" ? key.appendOrder! : implicitAppendOrder++;
      const entries = appended.get(key.name) ?? [];
      entries.push({ value, order });
      appended.set(key.name, entries);
      continue;
    }
    fields[key.name] = value;
  }
  for (const reference of references.values()) {
    if (reference.field !== undefined && reference.value !== undefined) fields[reference.field] = reference.value;
  }
  for (const [name, entries] of appended) {
    fields[name] = entries.sort((left, right) => left.order - right.order).map(({ value }) => value).join(appendSeparator);
  }
  return Object.keys(fields).length > 0 ? fields : undefined;
}

export function parseIngestCsv(input: string, separator: string, quote: string, trim: boolean): string[] {
  const fields: string[] = [];
  let state: "start" | "unquoted" | "quoted" | "quoted_end" = "start";
  let value = "";
  const push = (): void => {
    fields.push(value);
    value = "";
    state = "start";
  };
  const whitespace = (character: string): boolean => character === " " || character === "\t";
  for (let position = 0; position < input.length; position += 1) {
    const character = input[position]!;
    if (state === "start") {
      if (character === quote) state = "quoted";
      else if (character === separator) push();
      else if (trim && whitespace(character)) continue;
      else if (character === "\n" || character === "\r") throw new Error(`Illegal character inside unquoted field at ${position}`);
      else {
        value = character;
        state = "unquoted";
      }
    } else if (state === "unquoted") {
      if (character === separator) {
        if (trim) value = value.replace(/[ \t]+$/u, "");
        push();
      } else if (character === quote || character === "\n" || character === "\r") {
        throw new Error(`Illegal character inside unquoted field at ${position}`);
      } else value += character;
    } else if (state === "quoted") {
      if (character === quote) {
        if (input[position + 1] === quote) {
          value += quote;
          position += 1;
        } else state = "quoted_end";
      } else value += character;
    } else if (character === separator) push();
    else if (!whitespace(character)) throw new Error(`character [${character}] after quoted field at ${position}`);
  }
  if (state === "quoted") throw new Error("Unmatched quote");
  if (state === "unquoted") {
    if (trim) value = value.replace(/[ \t]+$/u, "");
    fields.push(value);
  } else if (state === "quoted_end") fields.push(value);
  return fields;
}

type ZonedDateParts = { year: number; month: number; day: number; hour: number; minute: number; second: number; millisecond: number };

function zonedDateParts(date: Date, timezone: string): ZonedDateParts & { weekday: string } {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: timezone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    hourCycle: "h23",
    minute: "2-digit",
    second: "2-digit",
    weekday: "short",
  }).formatToParts(date);
  const value = (name: Intl.DateTimeFormatPartTypes): string => parts.find((part) => part.type === name)?.value ?? "0";
  return {
    year: Number(value("year")),
    month: Number(value("month")),
    day: Number(value("day")),
    hour: Number(value("hour")),
    minute: Number(value("minute")),
    second: Number(value("second")),
    millisecond: date.getUTCMilliseconds(),
    weekday: value("weekday"),
  };
}

function dateFromZonedParts(parts: ZonedDateParts, timezone: string): Date {
  const expected = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second, parts.millisecond);
  let timestamp = expected;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const actual = zonedDateParts(new Date(timestamp), timezone);
    const actualTimestamp = Date.UTC(actual.year, actual.month - 1, actual.day, actual.hour, actual.minute, actual.second, actual.millisecond);
    timestamp += expected - actualTimestamp;
  }
  return new Date(timestamp);
}

function parseDateWithPattern(value: string, pattern: string, timezone: string): Date | undefined {
  const fields: Array<{ token: string; group: string }> = [];
  const tokens = ["yyyy", "YYYY", "uuuu", "MMMM", "EEEE", "SSS", "XXX", "ZZ", "MMM", "EEE", "XX", "YY", "yy", "MM", "dd", "HH", "hh", "mm", "ss", "M", "d", "H", "h", "m", "s", "Z", "X"];
  let expression = "^";
  for (let position = 0; position < pattern.length;) {
    if (pattern[position] === "'") {
      if (pattern[position + 1] === "'") {
        expression += "'";
        position += 2;
        continue;
      }
      const end = pattern.indexOf("'", position + 1);
      if (end < 0) return undefined;
      for (const character of pattern.slice(position + 1, end)) {
        expression += character.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
      }
      position = end + 1;
      continue;
    }
    const token = tokens.find((candidate) => pattern.startsWith(candidate, position));
    if (token) {
      const group = `f${fields.length}`;
      const valuePattern = token === "SSS" ? "\\d{1,9}"
        : ["XXX", "XX", "ZZ", "Z", "X"].includes(token) ? "Z|[+-]\\d{2}(?::?\\d{2})?(?::?\\d{2})?"
          : token === "MMM" ? "[A-Za-z]{3,}"
            : token === "MMMM" ? "[A-Za-z]{3,}"
              : token === "EEE" || token === "EEEE" ? "[A-Za-z]{3,}"
                : `\\d{${token.length > 1 ? token.length : "1,2"}}`;
      expression += `(?<${group}>${valuePattern})`;
      fields.push({ token, group });
      position += token.length;
    } else {
      expression += pattern[position]!.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
      position += 1;
    }
  }
  expression += "$";
  const match = new RegExp(expression, "u").exec(value);
  if (!match?.groups) return undefined;
  const offsetField = fields.find(({ token }) => ["XXX", "XX", "ZZ", "Z", "X"].includes(token));
  if (offsetField) {
    const normalized = value.replace(/([+-]\d{2})(\d{2})$/u, "$1:$2");
    const timestamp = Date.parse(normalized);
    return Number.isFinite(timestamp) ? new Date(timestamp) : undefined;
  }
  const parts: ZonedDateParts = { year: 1970, month: 1, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 };
  for (const { token, group } of fields) {
    const rawValue = match.groups[group]!;
    const number = Number(rawValue);
    if (token === "yyyy" || token === "YYYY" || token === "uuuu") parts.year = number;
    else if (token === "yy") parts.year = number + (number >= 70 ? 1900 : 2000);
    else if (token === "M" || token === "MM") parts.month = number;
    else if (token === "MMM" || token === "MMMM") {
      const parsedMonth = new Date(`${rawValue.slice(0, 3)} 1, 2000 UTC`).getUTCMonth();
      if (!Number.isFinite(parsedMonth)) return undefined;
      parts.month = parsedMonth + 1;
    }
    else if (token === "d" || token === "dd") parts.day = number;
    else if (token === "H" || token === "HH" || token === "h" || token === "hh") parts.hour = number;
    else if (token === "m" || token === "mm") parts.minute = number;
    else if (token === "s" || token === "ss") parts.second = number;
    else if (token === "SSS") parts.millisecond = Number(rawValue.slice(0, 3).padEnd(3, "0"));
  }
  if (parts.month < 1 || parts.month > 12 || parts.day < 1 || parts.day > 31
    || parts.hour > 23 || parts.minute > 59 || parts.second > 59) return undefined;
  const calendarDate = new Date(Date.UTC(parts.year, parts.month - 1, parts.day));
  if (calendarDate.getUTCFullYear() !== parts.year || calendarDate.getUTCMonth() + 1 !== parts.month || calendarDate.getUTCDate() !== parts.day) return undefined;
  const timestamp = dateFromZonedParts(parts, timezone);
  return Number.isFinite(timestamp.getTime()) ? timestamp : undefined;
}

function parseIngestDate(value: unknown, formats: string[], timezone: string): Date | undefined {
  if (value === null || value === undefined || typeof value === "object") return undefined;
  const input = String(value);
  for (const format of formats) {
    if (format === "ISO8601") {
      if (!/^\d{4}-\d{2}-\d{2}(?:[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:[Zz]|[+-]\d{2}:?\d{2})?)?$/u.test(input)) continue;
      const isoTimestamp = Date.parse(input);
      if (Number.isFinite(isoTimestamp)) return new Date(isoTimestamp);
    } else if (format === "UNIX" || format === "epoch_second") {
      const seconds = Number(input);
      if (Number.isFinite(seconds)) return new Date(seconds * 1_000);
    } else if (format === "UNIX_MS" || format === "epoch_millis") {
      const milliseconds = Number(input);
      if (Number.isFinite(milliseconds)) return new Date(milliseconds);
    } else if (format === "TAI64N") {
      const tai = input.startsWith("@") ? input.slice(1) : input;
      if (!/^[0-9a-fA-F]{24}$/u.test(tai)) continue;
      try {
        const base = BigInt(`0x${tai.slice(1, 16)}`);
        const remainder = BigInt(`0x${tai.slice(16, 24)}`);
        const timestamp = Number(base * 1_000n - 10_000n + remainder / 1_000_000n);
        const parsedTai = new Date(timestamp);
        if (Number.isFinite(parsedTai.getTime())) return parsedTai;
      } catch {
        continue;
      }
    }
    const custom = parseDateWithPattern(input, format, timezone);
    if (custom) return custom;
  }
  return undefined;
}

function roundedIngestDate(date: Date, rounding: string, timezone: string): Date {
  const parts = zonedDateParts(date, timezone);
  if (rounding === "y" || rounding === "1y") {
    parts.month = 1;
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "M" || rounding === "1M") {
    parts.day = 1;
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "w" || rounding === "1w") {
    const weekday = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"].indexOf(parts.weekday);
    const utcDate = new Date(Date.UTC(parts.year, parts.month - 1, parts.day - ((weekday + 6) % 7)));
    parts.year = utcDate.getUTCFullYear();
    parts.month = utcDate.getUTCMonth() + 1;
    parts.day = utcDate.getUTCDate();
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "d" || rounding === "1d") {
    parts.hour = 0;
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (["h", "H", "1h"].includes(rounding)) {
    parts.minute = 0;
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "m" || rounding === "1m") {
    parts.second = 0;
    parts.millisecond = 0;
  } else if (rounding === "s" || rounding === "1s") {
    parts.millisecond = 0;
  } else throw new Error(`unsupported date_rounding [${rounding}]`);
  return dateFromZonedParts(parts, timezone);
}

export function formatIngestIndexDate(date: Date, format: string, timezone: string): string {
  const parts = zonedDateParts(date, timezone);
  const tokens = ["yyyy", "YYYY", "uuuu", "MMMM", "EEEE", "SSS", "MMM", "EEE", "YY", "yy", "MM", "dd", "HH", "hh", "mm", "ss", "XXX", "ZZ", "XX", "M", "d", "H", "h", "m", "s", "Z", "X"];
  const values: Record<string, string> = {
    yyyy: String(parts.year).padStart(4, "0"), YYYY: String(parts.year).padStart(4, "0"), uuuu: String(parts.year).padStart(4, "0"),
    YY: String(parts.year).slice(-2), yy: String(parts.year).slice(-2),
    MM: String(parts.month).padStart(2, "0"), M: String(parts.month), dd: String(parts.day).padStart(2, "0"), d: String(parts.day),
    HH: String(parts.hour).padStart(2, "0"), H: String(parts.hour), hh: String((parts.hour % 12) || 12).padStart(2, "0"), h: String((parts.hour % 12) || 12),
    mm: String(parts.minute).padStart(2, "0"), m: String(parts.minute), ss: String(parts.second).padStart(2, "0"), s: String(parts.second),
    SSS: String(parts.millisecond).padStart(3, "0"),
  };
  const monthName = (width: "short" | "long"): string => new Intl.DateTimeFormat("en-US", { timeZone: timezone, month: width }).format(date);
  const weekdayName = (width: "short" | "long"): string => new Intl.DateTimeFormat("en-US", { timeZone: timezone, weekday: width }).format(date);
  const offset = new Intl.DateTimeFormat("en-US", { timeZone: timezone, timeZoneName: "longOffset" }).formatToParts(date)
    .find((part) => part.type === "timeZoneName")?.value ?? "GMT";
  const offsetMatch = /^GMT(?:([+-])(\d{2}):(\d{2}))?$/u.exec(offset);
  const offsetText = offsetMatch?.[1] ? `${offsetMatch[1]}${offsetMatch[2]}:${offsetMatch[3]}` : "Z";
  values.XXX = offsetText;
  values.ZZ = offsetText === "Z" ? "+0000" : offsetText.replace(":", "");
  values.XX = values.ZZ;
  values.Z = values.ZZ;
  values.X = offsetText === "Z" ? "Z" : offsetText.slice(0, 3);
  let output = "";
  for (let position = 0; position < format.length;) {
    if (format[position] === "'") {
      if (format[position + 1] === "'") {
        output += "'";
        position += 2;
      } else {
        const end = format.indexOf("'", position + 1);
        if (end < 0) throw new Error(`invalid index_name_format [${format}]`);
        output += format.slice(position + 1, end);
        position = end + 1;
      }
      continue;
    }
    const token = tokens.find((candidate) => format.startsWith(candidate, position));
    if (!token) {
      output += format[position]!;
      position += 1;
    } else {
      output += token === "MMMM" ? monthName("long")
        : token === "MMM" ? monthName("short")
          : token === "EEEE" ? weekdayName("long")
            : token === "EEE" ? weekdayName("short")
              : values[token]!;
      position += token.length;
    }
  }
  return output;
}

export function ingestDateIndexName(
  value: unknown,
  dateFormats: string[],
  dateRounding: string,
  indexNameFormat: string,
  timezone: string,
  indexNamePrefix = "",
): string {
  const parsed = parseIngestDate(value, dateFormats, timezone);
  if (!parsed || !Number.isFinite(parsed.getTime())) throw new Error(`unable to parse date [${String(value)}]`);
  const zone = timezone === "Etc/UTC" || timezone === "Etc/GMT" ? "UTC" : timezone;
  return `<${indexNamePrefix}{${formatIngestIndexDate(parsed, indexNameFormat, timezone)}||/${dateRounding}{${indexNameFormat}|${zone}}}>`;
}

export function resolveIngestDateMathIndexName(indexName: string): string {
  const match = /^<(?<prefix>.*?)\{(?<date>.*?)\|\|\/(?<rounding>[^{}]+)\{(?<format>[^{}]+)\|(?<timezone>[^{}]+)\}\}>$/u.exec(indexName);
  if (!match?.groups) return indexName;
  const { prefix, date, rounding, format, timezone } = match.groups;
  const parsed = parseDateWithPattern(date!, format!, timezone!);
  if (!parsed) throw new Error(`unable to parse date math index name [${indexName}]`);
  return `${prefix}${formatIngestIndexDate(roundedIngestDate(parsed, rounding!, timezone!), format!, timezone!)}`;
}
