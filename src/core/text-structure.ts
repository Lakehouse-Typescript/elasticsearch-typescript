import { badRequest } from "./errors.js";
import { extractGrokFields } from "./grok.js";

export type TextStructureFormat = "delimited" | "ndjson" | "semi_structured_text" | "xml";

export interface TextStructureOptions {
  format?: TextStructureFormat;
  delimiter?: string;
  quote?: string;
  columnNames?: string[];
  hasHeaderRow?: boolean;
  shouldTrimFields?: boolean;
  shouldParseRecursively?: boolean;
  ecsCompatibility?: "disabled" | "v1";
  grokPattern?: string;
  timestampField?: string;
  timestampFormat?: string;
  explain?: boolean;
}

interface StructureInput {
  messages: string[];
  options?: TextStructureOptions;
  charset?: string;
  hasByteOrderMarker?: boolean;
  sourceKind?: "field" | "messages" | "file";
}

const FORMATS: TextStructureFormat[] = ["delimited", "ndjson", "semi_structured_text", "xml"];
const DETECTED_DELIMITERS = [",", "\t", ";", "|"];
const ISO_DATE = /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?$/i;
const LOG_LEVEL = /^(?:TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL)$/i;

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function textLines(messages: string[]): string[] {
  return messages.flatMap((message) => message.replace(/^\uFEFF/, "").split(/\r?\n/u)).filter((line) => line.length > 0);
}

function parseDelimitedLine(line: string, delimiter: string, quote: string): string[] {
  const fields: string[] = [];
  let value = "";
  let inQuotes = false;
  for (let position = 0; position < line.length; position += 1) {
    const character = line[position]!;
    if (character === quote) {
      if (inQuotes && line[position + 1] === quote) {
        value += quote;
        position += 1;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (!inQuotes && character === delimiter) {
      fields.push(value);
      value = "";
    } else {
      value += character;
    }
  }
  fields.push(value);
  return fields;
}

function delimiterCounts(lines: string[], quote: string): Map<string, number[]> {
  return new Map(DETECTED_DELIMITERS.map((delimiter) => [
    delimiter,
    lines.map((line) => parseDelimitedLine(line, delimiter, quote).length),
  ]));
}

function inferDelimiter(lines: string[], quote: string, allowedMismatchRatio = 0): string | undefined {
  for (const [delimiter, counts] of delimiterCounts(lines, quote)) {
    if (counts.length > 0 && counts[0]! > 1
      && counts.filter((count) => count !== counts[0]).length / counts.length <= allowedMismatchRatio) return delimiter;
  }
  return undefined;
}

function parseDelimitedRows(
  lines: string[],
  options: TextStructureOptions,
): { rows: Record<string, unknown>[]; delimiter: string; quote: string; columns: string[]; hasHeader: boolean; shouldTrim: boolean } {
  const allowedMismatchRatio = options.delimiter !== undefined ? 0.1 : options.format === "delimited" ? 0.05 : 0;
  const delimiter = options.delimiter ?? inferDelimiter(lines, options.quote ?? "\"", allowedMismatchRatio);
  if (!delimiter) throw badRequest("delimited text requires a consistent single-character delimiter");
  if (delimiter.length !== 1) throw badRequest("[delimiter] must be a single character");
  const quote = options.quote ?? "\"";
  if (quote.length !== 1) throw badRequest("[quote] must be a single character");
  const parsed = lines.map((line) => parseDelimitedLine(line, delimiter, quote));
  if (parsed.length === 0) throw badRequest("text structure input contains no rows");
  const fieldCount = parsed[0]!.length;
  const differentRows = parsed.filter((row) => row.length !== fieldCount).length;
  if (differentRows / parsed.length > allowedMismatchRatio) {
    throw badRequest("delimited rows must contain a consistent number of fields");
  }
  const firstRow = parsed[0]!;
  const inferredHeader = firstRow.length > 1
    && new Set(firstRow).size === firstRow.length
    && firstRow.some((field) => field.trim().length > 0 && !Number.isFinite(Number(field)));
  const hasHeader = options.hasHeaderRow ?? inferredHeader;
  const headerNames = options.columnNames?.length
    ? options.columnNames
    : hasHeader
      ? firstRow.map((field) => field.trim())
      : firstRow.map((_, index) => `column${index + 1}`);
  if (headerNames.length !== fieldCount) {
    throw badRequest(`[column_names] must contain [${fieldCount}] names to match the delimited data`);
  }
  if (new Set(headerNames).size !== headerNames.length || headerNames.some((name) => name.length === 0)) {
    throw badRequest("[column_names] must contain distinct, non-empty names");
  }
  const shouldTrim = options.shouldTrimFields ?? delimiter === "|";
  const dataRows = hasHeader ? parsed.slice(1) : parsed;
  const rows = dataRows.map((fields) => Object.fromEntries(headerNames.map((name, index) => {
    const rawValue = fields[index] ?? "";
    const value = shouldTrim ? rawValue.trim() : rawValue;
    const normalized = value.trim();
    if (/^(?:true|false)$/i.test(normalized)) return [name, normalized.toLocaleLowerCase() === "true"];
    if (/^[+-]?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/u.test(normalized)) return [name, Number(normalized)];
    return [name, value];
  })));
  return { rows, delimiter, quote, columns: headerNames, hasHeader, shouldTrim };
}

function parseJsonLines(lines: string[]): Record<string, unknown>[] | undefined {
  const rows: Record<string, unknown>[] = [];
  for (const line of lines) {
    let value: unknown;
    try {
      value = JSON.parse(line) as unknown;
    } catch {
      return undefined;
    }
    const row = objectRecord(value);
    if (!row) return undefined;
    rows.push(row);
  }
  return rows.length > 0 ? rows : undefined;
}

function parseXmlRows(lines: string[]): Record<string, unknown>[] | undefined {
  const text = lines.join("\n").trim();
  if (!/^<\?xml\b|^<[A-Za-z_][\w:.-]*(?:\s[^>]*)?>/u.test(text)) return undefined;
  const records: Record<string, unknown>[] = [];
  const recordMatches = [...text.matchAll(/<([A-Za-z_][\w:.-]*)(?:\s[^>]*)?>([\s\S]*?)<\/\1>/gu)];
  for (const recordMatch of recordMatches) {
    const body = recordMatch[2] ?? "";
    const row: Record<string, unknown> = {};
    for (const field of body.matchAll(/<([A-Za-z_][\w:.-]*)(?:\s[^>]*)?>([\s\S]*?)<\/\1>/gu)) {
      row[field[1]!] = (field[2] ?? "").replace(/&amp;/gu, "&").replace(/&lt;/gu, "<").replace(/&gt;/gu, ">").trim();
    }
    if (Object.keys(row).length > 0) records.push(row);
  }
  return records.length > 0 ? records : undefined;
}

function detectedGrokPattern(messages: string[]): string {
  const sample = messages.slice(0, 20).filter(Boolean);
  if (sample.length > 0 && sample.every((message) => /^\[\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/u.test(message))) {
    return "\\[%{TIMESTAMP_ISO8601:timestamp}\\]\\[%{LOGLEVEL:loglevel}\\s*\\](?:\\[%{DATA:component}\\])?(?: \\[%{DATA:node}\\])?\\s*%{GREEDYDATA:message}";
  }
  if (sample.length > 0 && sample.every((message) => /^\S+\s+\S+\s+\S+\s+\[[^\]]+\]\s+"/u.test(message))) {
    return "%{COMBINEDAPACHELOG}";
  }
  if (sample.length > 0 && sample.every((message) => /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/u.test(message))) {
    return "%{TIMESTAMP_ISO8601:timestamp}\\s+%{LOGLEVEL:loglevel}\\s+%{GREEDYDATA:message}";
  }
  if (sample.length > 0 && sample.every((message) => /^[A-Z][a-z]{2}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+/u.test(message))) {
    return "%{SYSLOGBASE}\\s+%{GREEDYDATA:message}";
  }
  return "%{GREEDYDATA:message}";
}

function grokRows(messages: string[], pattern: string): Record<string, unknown>[] {
  return messages.map((message) => ({ ...(extractGrokFields([pattern], message) ?? {}), message }));
}

function flattenRecord(record: Record<string, unknown>, recursive: boolean): Record<string, unknown> {
  if (!recursive) return { ...record };
  const flattened: Record<string, unknown> = {};
  const visit = (value: unknown, prefix: string): void => {
    const nested = objectRecord(value);
    if (!nested) {
      flattened[prefix] = value;
      return;
    }
    for (const [name, child] of Object.entries(nested)) visit(child, prefix ? `${prefix}.${name}` : name);
  };
  for (const [name, value] of Object.entries(record)) visit(value, name);
  return flattened;
}

function uniqueKey(value: unknown): string {
  return JSON.stringify(value);
}

function isDateValue(value: unknown): value is string {
  return typeof value === "string" && ISO_DATE.test(value) && Number.isFinite(Date.parse(value.replace(",", ".")));
}

function dateHasTimezone(value: string): boolean {
  return /(?:Z|[+-]\d{2}:?\d{2})$/iu.test(value);
}

function fieldStatistics(rows: Record<string, unknown>[]): Record<string, Record<string, unknown>> {
  const valuesByField = new Map<string, unknown[]>();
  for (const row of rows) {
    for (const [field, value] of Object.entries(row)) {
      if (value === null || value === undefined) continue;
      const values = Array.isArray(value) ? value : [value];
      valuesByField.set(field, [...(valuesByField.get(field) ?? []), ...values.filter((item) => item !== null && item !== undefined)]);
    }
  }
  return Object.fromEntries([...valuesByField].sort(([left], [right]) => left.localeCompare(right)).map(([field, values]) => {
    const counts = new Map<string, { value: unknown; count: number }>();
    for (const value of values) {
      const key = uniqueKey(value);
      const current = counts.get(key);
      if (current) current.count += 1;
      else counts.set(key, { value, count: 1 });
    }
    const topHits = [...counts.values()].sort((left, right) => right.count - left.count || String(left.value).localeCompare(String(right.value)))
      .slice(0, 10).map((hit) => ({ value: hit.value, count: hit.count }));
    const numbers = values.filter((value): value is number => typeof value === "number" && Number.isFinite(value)).sort((left, right) => left - right);
    const dates = values.filter(isDateValue).sort();
    const stats: Record<string, unknown> = {
      count: values.length,
      cardinality: counts.size,
      top_hits: topHits,
    };
    if (numbers.length > 0) {
      stats.min_value = numbers[0];
      stats.max_value = numbers[numbers.length - 1];
      stats.mean_value = numbers.reduce((sum, value) => sum + value, 0) / numbers.length;
      const middle = Math.floor(numbers.length / 2);
      stats.median_value = numbers.length % 2 ? numbers[middle] : (numbers[middle - 1]! + numbers[middle]!) / 2;
    }
    if (dates.length > 0) {
      stats.earliest = dates[0];
      stats.latest = dates[dates.length - 1];
    }
    return [field, stats];
  }));
}

function fieldMapping(values: unknown[]): Record<string, unknown> {
  const present = values.filter((value) => value !== null && value !== undefined);
  const sample = present.find((value) => value !== "");
  if (sample === undefined) return { type: "keyword" };
  if (typeof sample === "boolean") return { type: "boolean" };
  if (typeof sample === "number") return { type: Number.isInteger(sample) ? "long" : "double" };
  if (objectRecord(sample)) return { type: "object" };
  if (Array.isArray(sample)) return { type: "object" };
  const strings = present.filter((value): value is string => typeof value === "string");
  if (strings.length > 0 && strings.every(isDateValue)) return { type: "date", format: "iso8601" };
  if (strings.some((value) => /\s/u.test(value)) || strings.some((value) => value.length > 256)) {
    return { type: "text", fields: { keyword: { type: "keyword", ignore_above: 256 } } };
  }
  return { type: "keyword" };
}

function mappingProperties(rows: Record<string, unknown>[], timestampField?: string, removeTimestampField = false): Record<string, unknown> {
  const valuesByField = new Map<string, unknown[]>();
  for (const row of rows) for (const [field, value] of Object.entries(row)) {
    valuesByField.set(field, [...(valuesByField.get(field) ?? []), value]);
  }
  const properties: Record<string, unknown> = {};
  for (const [field, values] of valuesByField) {
    if (removeTimestampField && field === timestampField && field !== "@timestamp") continue;
    properties[field] = fieldMapping(values);
  }
  if (timestampField) {
    properties["@timestamp"] = { type: "date" };
    if (timestampField === "@timestamp") properties["@timestamp"] = { type: "date", format: "iso8601" };
  }
  return properties;
}

function chooseTimestampField(rows: Record<string, unknown>[], options: TextStructureOptions): string | undefined {
  if (options.timestampField === "null" || options.timestampFormat === "null") return undefined;
  if (options.timestampField) {
    if (!rows.some((row) => Object.hasOwn(row, options.timestampField!))) {
      throw badRequest(`[timestamp_field] [${options.timestampField}] was not found in the analyzed text`);
    }
    return options.timestampField;
  }
  const candidates = ["@timestamp", "timestamp", "time", "datetime", "date", "release_date"];
  return candidates.find((field) => {
    const values = rows.map((row) => row[field]).filter((value) => value !== null && value !== undefined);
    return values.length > 0 && values.filter(isDateValue).length / values.length >= 0.8;
  });
}

function pipelineFor(
  format: TextStructureFormat,
  fieldName: string,
  rows: Record<string, unknown>[],
  options: TextStructureOptions,
  grokPattern: string | undefined,
  timestampField: string | undefined,
  delimited?: ReturnType<typeof parseDelimitedRows>,
): Record<string, unknown> {
  const processors: Record<string, unknown>[] = [];
  if (format === "semi_structured_text" && grokPattern) {
    processors.push({ grok: { field: fieldName, patterns: [grokPattern], ecs_compatibility: options.ecsCompatibility ?? "disabled" } });
  } else if (format === "delimited" && delimited) {
    processors.push({ csv: {
      field: fieldName,
      separator: delimited.delimiter,
      quote: delimited.quote,
      target_fields: delimited.columns,
      trim: delimited.shouldTrim,
    } });
  } else if (format === "ndjson") {
    processors.push({ json: { field: fieldName, ...(options.shouldParseRecursively ? {} : { add_to_root: true }) } });
  }
  if (timestampField) {
    processors.push({ date: {
      field: timestampField,
      timezone: "{{ event.timezone }}",
      formats: [options.timestampFormat && options.timestampFormat !== "null" ? options.timestampFormat : "ISO8601"],
    } });
    if (format === "semi_structured_text" && timestampField !== "@timestamp") processors.push({ remove: { field: timestampField } });
  }
  return { description: "Ingest pipeline created by text structure finder", processors };
}

function detectedFormat(lines: string[], options: TextStructureOptions): TextStructureFormat {
  if (options.format) return options.format;
  if (options.grokPattern) return "semi_structured_text";
  if (parseJsonLines(lines)) return "ndjson";
  if (options.delimiter !== undefined) {
    if (options.delimiter.length !== 1) throw badRequest("[delimiter] must be a single character");
    const counts = lines.map((line) => parseDelimitedLine(line, options.delimiter!, options.quote ?? "\"").length);
    if (counts.length > 0 && counts[0]! > 1 && counts.filter((count) => count !== counts[0]).length / counts.length <= 0.1) {
      return "delimited";
    }
  }
  if (inferDelimiter(lines, options.quote ?? "\"")) return "delimited";
  if (parseXmlRows(lines)) return "xml";
  return "semi_structured_text";
}

function groupMultilineRecords(lines: string[], sizeLimit: number): string[] {
  const startsMessage = (line: string): boolean => /^\[?\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/u.test(line)
    || /^\S+\s+\S+\s+\S+\s+\[[^\]]+\]\s+"/u.test(line)
    || /^[A-Z][a-z]{2}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+/u.test(line);
  if (lines.filter(startsMessage).length < 2) return lines;
  const messages: string[] = [];
  for (const line of lines) {
    const starts = startsMessage(line);
    const previous = messages[messages.length - 1];
    if (starts || previous === undefined || previous.length + line.length + 1 > sizeLimit) messages.push(line);
    else messages[messages.length - 1] = `${previous}\n${line}`;
  }
  return messages;
}

export function analyzeTextStructure(input: StructureInput): Record<string, unknown> {
  const options = input.options ?? {};
  if (options.format !== undefined && !FORMATS.includes(options.format)) {
    throw badRequest(`[format] must be one of [${FORMATS.join(", ")}]`);
  }
  if (options.ecsCompatibility !== undefined && options.ecsCompatibility !== "disabled" && options.ecsCompatibility !== "v1") {
    throw badRequest("[ecs_compatibility] must be [disabled] or [v1]");
  }
  const lines = textLines(input.messages);
  if (lines.length === 0) throw badRequest("text structure input must contain at least one non-empty message");
  const format = detectedFormat(lines, options);
  let rows: Record<string, unknown>[] = [];
  let delimited: ReturnType<typeof parseDelimitedRows> | undefined;
  let grokPattern: string | undefined;
  let hasHeaderRow: boolean | undefined;
  if (format === "ndjson") {
    const parsed = parseJsonLines(lines);
    if (!parsed) throw badRequest("text does not contain valid newline-delimited JSON objects");
    rows = parsed;
  } else if (format === "delimited") {
    delimited = parseDelimitedRows(lines, options);
    rows = delimited.rows;
    hasHeaderRow = delimited.hasHeader;
  } else if (format === "xml") {
    rows = parseXmlRows(lines) ?? [];
    if (rows.length === 0) throw badRequest("text does not contain recognizable XML records");
  } else {
    grokPattern = options.grokPattern ?? detectedGrokPattern(input.messages);
    rows = grokRows(input.messages, grokPattern);
  }
  if (rows.length === 0) throw badRequest("text structure input contains no analyzable records");
  const flattenedRows = rows.map((row) => flattenRecord(row, options.shouldParseRecursively === true));
  const timestampField = chooseTimestampField(flattenedRows, options);
  const timestampValues = timestampField
    ? flattenedRows.map((row) => row[timestampField]).filter(isDateValue)
    : [];
  const needClientTimezone = timestampValues.some((value) => !dateHasTimezone(value));
  const messagePreview = input.messages.slice(0, 2).join("\n");
  const result: Record<string, unknown> = {
    charset: input.charset ?? "UTF-8",
    format,
    field_stats: fieldStatistics(flattenedRows),
    sample_start: messagePreview.length > 0 ? `${messagePreview}\n` : "",
    num_lines_analyzed: lines.length,
    num_messages_analyzed: input.messages.length,
    mappings: { properties: mappingProperties(flattenedRows, timestampField, format === "semi_structured_text") },
    need_client_timezone: needClientTimezone,
    ingest_pipeline: pipelineFor(format, "message", flattenedRows, options, grokPattern, timestampField, delimited),
    ...(options.ecsCompatibility === undefined ? {} : { ecs_compatibility: options.ecsCompatibility }),
    ...(timestampField === undefined ? {} : { timestamp_field: timestampField }),
    ...(timestampField === undefined ? {} : {
      java_timestamp_formats: [options.timestampFormat && options.timestampFormat !== "null" ? options.timestampFormat : "ISO8601"],
      joda_timestamp_formats: [options.timestampFormat && options.timestampFormat !== "null" ? options.timestampFormat : "ISO8601"],
    }),
    ...(format === "semi_structured_text" && grokPattern ? { grok_pattern: grokPattern } : {}),
    ...(format === "semi_structured_text" && lines.length > 1 && /^\[\d{4}-\d{2}-\d{2}/u.test(lines[0]!)
      ? { multiline_start_pattern: "^\\[\\b\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}" }
      : {}),
    ...(format === "delimited" && delimited ? {
      delimiter: delimited.delimiter,
      quote: delimited.quote,
      column_names: delimited.columns,
      has_header_row: hasHeaderRow,
      should_trim_fields: delimited.shouldTrim,
    } : {}),
    ...(input.sourceKind === "file" ? { has_byte_order_marker: input.hasByteOrderMarker ?? false } : {}),
    ...(options.explain ? { explanation: [`Detected [${format}] format from ${lines.length} sampled lines.`] } : {}),
  };
  return result;
}

export function structureMessages(messages: unknown, options: TextStructureOptions = {}): Record<string, unknown> {
  if (!Array.isArray(messages) || messages.length === 0 || !messages.every((message) => typeof message === "string")) {
    throw badRequest("request body must contain a non-empty [messages] array of strings");
  }
  return analyzeTextStructure({ messages, options, sourceKind: "messages" });
}

export function structureRecords(records: unknown, options: TextStructureOptions = {}, metadata: { charset?: string; lineMergeSizeLimit?: number; hasByteOrderMarker?: boolean } = {}): Record<string, unknown> {
  if (!Array.isArray(records) || records.length === 0 || !records.every((record) => objectRecord(record) !== undefined)) {
    throw badRequest("request body must be a non-empty array of JSON objects");
  }
  const messages = records.map((record) => JSON.stringify(objectRecord(record)!));
  return analyzeTextStructure({
    messages,
    options,
    ...(metadata.charset === undefined ? {} : { charset: metadata.charset }),
    hasByteOrderMarker: metadata.hasByteOrderMarker ?? messages.some((message) => message.charCodeAt(0) === 0xfeff),
    sourceKind: "file",
  });
}

export function structureText(text: string, options: TextStructureOptions = {}, metadata: { charset?: string; linesToSample?: number; lineMergeSizeLimit?: number; hasByteOrderMarker?: boolean } = {}): Record<string, unknown> {
  const lines = text.split(/\r?\n/u).filter((line) => line.length > 0);
  const sampledLines = metadata.linesToSample === undefined ? lines : lines.slice(0, metadata.linesToSample);
  const format = detectedFormat(sampledLines, options);
  const messages = format === "semi_structured_text"
    ? groupMultilineRecords(sampledLines, metadata.lineMergeSizeLimit ?? 10_000)
    : sampledLines;
  return analyzeTextStructure({
    messages,
    options,
    ...(metadata.charset === undefined ? {} : { charset: metadata.charset }),
    hasByteOrderMarker: metadata.hasByteOrderMarker ?? text.charCodeAt(0) === 0xfeff,
    sourceKind: "file",
  });
}

export function structureFieldValues(values: unknown[], options: TextStructureOptions = {}): Record<string, unknown> {
  const valuesAsMessages = values.filter((value) => value !== null && value !== undefined).map((value) => typeof value === "string"
    ? value
    : typeof value === "object" ? JSON.stringify(value) : String(value));
  const format = detectedFormat(textLines(valuesAsMessages), options);
  const messages = format === "semi_structured_text" ? groupMultilineRecords(textLines(valuesAsMessages), 10_000) : valuesAsMessages;
  if (messages.length < 2) throw badRequest("at least two field values are required to find a text structure");
  return analyzeTextStructure({ messages, options, sourceKind: "field" });
}
