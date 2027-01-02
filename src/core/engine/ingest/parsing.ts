import { ApiError } from "../../errors.js";
import { attachJsonNumberTokens, jsonNumberTokensFor, mergeJsonNumberTokens } from "../../json-number-tokens.js";
import { extractGrokFields } from "../../grok.js";
import {
  dissectIngestFields, formatIngestIndexDate, ingestDateParseFailureCause, normalizeIngestLocale,
  parseIngestCsv, parseIngestDateValue, parseIngestJson,
} from "../../ingest-processors.js";
import type { DocumentSource } from "../../types.js";
import { ingestJsonNumberTokensAtTarget, mergeIngestJsonRoot, replaceIngestDocumentSource } from "../ingest-json.js";
import { asAliasOptions, getFieldValue, setFieldValue } from "../fields.js";
import { fail, type DocumentProcessor } from "./processor.js";

export const dissectProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  const pattern = config.pattern;
  if (typeof pattern !== "string") return fail("processor [dissect] requires a string [pattern]");
  if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") return fail("processor [dissect] [ignore_missing] must be a boolean");
  if (config.append_separator !== undefined && typeof config.append_separator !== "string") return fail("processor [dissect] [append_separator] must be a string");
  if (value === undefined || value === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${target}] is null, cannot process it.`);
  }
  if (typeof value !== "string") return fail(`field [${target}] of type [${typeof value}] cannot be cast to a string`);
  try {
    const fields = dissectIngestFields(value, pattern, typeof config.append_separator === "string" ? config.append_separator : "");
    if (!fields) return fail(`Unable to find match for dissect pattern [${pattern}]`);
    for (const [fieldName, fieldValue] of Object.entries(fields)) setFieldValue(source, fieldName, fieldValue);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};

export const csvProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  const targetFields = config.target_fields;
  if (!Array.isArray(targetFields) || targetFields.length === 0 || !targetFields.every((entry) => typeof entry === "string")) {
    return fail("processor [csv] requires a non-empty [target_fields] array of strings");
  }
  const separator = config.separator ?? ",";
  const quote = config.quote ?? "\"";
  if (typeof separator !== "string" || separator.length !== 1) return fail("processor [csv] [separator] must be a single character");
  if (typeof quote !== "string" || quote.length !== 1) return fail("processor [csv] [quote] must be a single character");
  if (config.trim !== undefined && typeof config.trim !== "boolean") return fail("processor [csv] [trim] must be a boolean");
  if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") return fail("processor [csv] [ignore_missing] must be a boolean");
  if (value === undefined || value === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${target}] is null, cannot process it.`);
  }
  if (typeof value !== "string") return fail(`field [${target}] of type [${typeof value}] cannot be cast to a string`);
  try {
    const values = parseIngestCsv(value, separator, quote, config.trim === true);
    for (let index = 0; index < Math.min(values.length, targetFields.length); index += 1) {
      const fieldValue = values[index]!;
      if (fieldValue.length > 0) setFieldValue(source, targetFields[index] as string, fieldValue);
      else if (config.empty_value !== undefined && config.empty_value !== null) setFieldValue(source, targetFields[index] as string, config.empty_value);
    }
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};

export const grokProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined || value === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${target}] is null or missing`);
  }
  if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [grok]`);
  if (!Array.isArray(config.patterns) || config.patterns.length === 0 || !config.patterns.every((pattern) => typeof pattern === "string")) {
    return fail("processor [grok] requires a non-empty patterns array");
  }
  const rawDefinitions = asAliasOptions(config.pattern_definitions) ?? {};
  const patternDefinitions: Record<string, string> = {};
  for (const [patternName, patternDefinition] of Object.entries(rawDefinitions)) {
    if (typeof patternDefinition !== "string") return fail(`processor [grok] pattern definition [${patternName}] must be a string`);
    patternDefinitions[patternName] = patternDefinition;
  }
  let extracted: Record<string, unknown> | undefined;
  try {
    extracted = extractGrokFields(config.patterns as string[], value, patternDefinitions);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  if (!extracted) return fail(`field [${target}] did not match any grok pattern`);
  const targetField = typeof config.target_field === "string" ? config.target_field : "";
  if (targetField) {
    const result: DocumentSource = {};
    for (const [path, captured] of Object.entries(extracted)) setFieldValue(result, path, captured);
    setFieldValue(source, targetField, result);
  } else {
    for (const [path, captured] of Object.entries(extracted)) setFieldValue(source, path, captured);
  }
};

export const kvProcessor: DocumentProcessor = ({ source, config }) => {
  const renderTemplate = (template: string): string => template.replace(/\{\{([^{}]+)\}\}/gu,
    (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""));
  const fieldTemplate = typeof config.field === "string" ? config.field : "";
  const sourceField = renderTemplate(fieldTemplate);
  const kvValue = sourceField ? getFieldValue(source, sourceField) : undefined;
  if (!sourceField || kvValue === undefined) {
    if (config.ignore_missing === true) return;
    return fail(`field [${sourceField}] doesn't exist`);
  }
  if (kvValue === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${sourceField}] is null, cannot extract key-value pairs.`);
  }
  if (typeof kvValue !== "string") return fail(`field [${sourceField}] must be a string for processor [kv]`);
  const fieldSplit = typeof config.field_split === "string" ? config.field_split : "";
  const valueSplit = typeof config.value_split === "string" ? config.value_split : "";
  let fieldPattern: RegExp;
  let valuePattern: RegExp;
  let keyTrimPattern: RegExp | undefined;
  let valueTrimPattern: RegExp | undefined;
  try {
    fieldPattern = new RegExp(fieldSplit, "gu");
    valuePattern = new RegExp(valueSplit, "u");
    if (typeof config.trim_key === "string") keyTrimPattern = new RegExp(`(^([${config.trim_key}]+))|([${config.trim_key}]+$)`, "gu");
    if (typeof config.trim_value === "string") valueTrimPattern = new RegExp(`(^([${config.trim_value}]+))|([${config.trim_value}]+$)`, "gu");
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  const targetTemplate = typeof config.target_field === "string" ? renderTemplate(config.target_field) : "";
  const prefix = typeof config.prefix === "string" ? config.prefix : "";
  const outputPrefix = targetTemplate ? `${targetTemplate}.${prefix}` : prefix;
  const includedKeys = Array.isArray(config.include_keys) ? new Set(config.include_keys as string[]) : undefined;
  const excludedKeys = Array.isArray(config.exclude_keys) ? new Set(config.exclude_keys as string[]) : undefined;
  const parts: string[] = [];
  let previousEnd = 0;
  for (const match of kvValue.matchAll(fieldPattern)) {
    const delimiter = match[0];
    const index = match.index ?? previousEnd;
    if (delimiter.length === 0) {
      if (index === 0 && previousEnd === 0) continue;
      parts.push(kvValue.slice(previousEnd, index));
      previousEnd = index;
      continue;
    }
    parts.push(kvValue.slice(previousEnd, index));
    previousEnd = index + delimiter.length;
  }
  parts.push(kvValue.slice(previousEnd));
  while (parts.at(-1) === "") parts.pop();
  const stripBrackets = (entry: string): string => config.strip_brackets === true
    ? entry.replace(/(^[\(\[<"'])|([\]\)>"']$)/gu, "")
    : entry;
  for (const part of parts) {
    const delimiter = valuePattern.exec(part);
    if (!delimiter) return fail(`field [${sourceField}] does not contain value_split [${valueSplit}]`);
    let key = part.slice(0, delimiter.index);
    let extractedValue = part.slice(delimiter.index + delimiter[0].length);
    if (keyTrimPattern) key = key.replace(keyTrimPattern, "");
    if (includedKeys && !includedKeys.has(key) || excludedKeys?.has(key)) continue;
    extractedValue = stripBrackets(extractedValue);
    if (valueTrimPattern) extractedValue = extractedValue.replace(valueTrimPattern, "");
    const targetField = `${outputPrefix}${key}`;
    const existing = getFieldValue(source, targetField);
    if (existing === undefined) setFieldValue(source, targetField, extractedValue);
    else setFieldValue(source, targetField, [...(Array.isArray(existing) ? existing : [existing]), extractedValue]);
  }
};

export const jsonProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
  const input = value === null ? "null" : String(value);
  const allowDuplicateKeys = config.allow_duplicate_keys === true;
  const strictJsonParsing = config.strict_json_parsing !== false;
  let parsed: ReturnType<typeof parseIngestJson>;
  try {
    parsed = parseIngestJson(input, allowDuplicateKeys, strictJsonParsing);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }

  const existingNumberTokens = jsonNumberTokensFor(source);
  if (config.add_to_root === true) {
    if (parsed.value === null || typeof parsed.value !== "object" || Array.isArray(parsed.value)) {
      return fail("cannot add non-map fields to root of document");
    }
    const incoming = parsed.value as Record<string, unknown>;
    const strategy = String(config.add_to_root_conflict_strategy ?? "replace").toLowerCase();
    const merged = mergeIngestJsonRoot(source, incoming, strategy === "merge");
    replaceIngestDocumentSource(source, merged);
    attachJsonNumberTokens(source, mergeJsonNumberTokens(
      existingNumberTokens,
      incoming,
      parsed.numberTokens,
      source,
    ));
  } else {
    const targetField = typeof config.target_field === "string" ? config.target_field : target;
    const partial: DocumentSource = {};
    setFieldValue(partial, targetField, parsed.value);
    setFieldValue(source, targetField, parsed.value);
    attachJsonNumberTokens(source, mergeJsonNumberTokens(
      existingNumberTokens,
      partial,
      ingestJsonNumberTokensAtTarget(parsed.numberTokens, targetField),
      source,
    ));
  }
};

export const dateProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
  const input = value === null ? "null" : String(value);
  if (!Array.isArray(config.formats) || !config.formats.every((format) => typeof format === "string")) {
    return fail("processor [date] requires [formats] to be a list of strings");
  }
  const renderTemplate = (template: string): string => template.replace(
    /\{\{\{\s*([^{}]+?)\s*\}\}\}|\{\{\s*([^{}]+?)\s*\}\}/gu,
    (_match, unescaped: string | undefined, escaped: string | undefined) => {
      const fieldName = (unescaped ?? escaped ?? "").trim();
      const templateValue = getFieldValue(source, fieldName);
      return templateValue === undefined || templateValue === null ? "" : String(templateValue);
    },
  );
  const rawTimezone = typeof config.timezone === "string" ? renderTemplate(config.timezone) : "UTC";
  const rawLocale = typeof config.locale === "string" ? renderTemplate(config.locale) : "ENGLISH";
  const outputFormat = typeof config.output_format === "string" ? config.output_format : "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: rawTimezone });
    const locale = normalizeIngestLocale(rawLocale);
    const parsed = parseIngestDateValue(value, config.formats as string[], rawTimezone, locale);
    if (!parsed) {
      throw new ApiError(
        400,
        "ingest_processor_exception",
        `unable to parse date [${input}]`,
        ingestDateParseFailureCause(input, config.formats as string[]),
      );
    }
    const output = formatIngestIndexDate(parsed.date, outputFormat, rawTimezone, locale, parsed.nanosecond);
    setFieldValue(source, String(config.target_field ?? "@timestamp"), output);
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw new ApiError(400, "ingest_processor_exception", `unable to parse date [${input}]`, error);
  }
};
