import { createHash, createHmac } from "node:crypto";
import { readFile } from "node:fs/promises";
import { isIP } from "node:net";
import { join } from "node:path";
import { TextDecoder } from "node:util";
import { gunzipSync, zstdDecompressSync } from "node:zlib";
import { DOMParser, type Document as XmlDocument, type Element as XmlElement } from "@xmldom/xmldom";
import { readParquet, readParquetLayout, type ParquetFileLayout } from "parquet-typescript";
import { parse as parseYaml } from "yaml";
import { ApiError, badRequest } from "./errors.js";
import type { EsqlResourceDefinition } from "./types.js";

export interface EsqlFederationColumn {
  name: string;
  type: string;
}

interface ParsedEsqlFederationFile {
  columns: EsqlFederationColumn[];
  rows: Array<Record<string, unknown>>;
  malformedRows: number;
  recordCount: number;
  firstMalformedMessage?: string;
}

interface ParsedEsqlFederationRows {
  rows: Array<Record<string, unknown>>;
  malformedRows: number;
  recordCount: number;
  firstMalformedMessage?: string;
}

interface ParsedEsqlDelimitedRows {
  rows: string[][];
  rowLineNumbers: number[];
  malformedRows: number;
  recordCount: number;
  firstMalformedMessage?: string;
}

interface EsqlFederationPaddedRowWarnings {
  reportedRows: number;
  suppressionReported: boolean;
}

interface EsqlFederationMappedColumn extends EsqlFederationColumn {
  path: string;
  format?: string;
}

interface EsqlFederationMappings {
  dynamic: boolean;
  properties: EsqlFederationMappedColumn[];
}

export interface EsqlFederationTable {
  columns: EsqlFederationColumn[];
  rows: Array<Record<string, unknown>>;
  metadataFields?: string[];
  warnings?: string[];
}

export type EsqlFederationPartitionTransform = "identity" | "year" | "month" | "day" | "hour";

export interface EsqlFederationPartitionBinding {
  key: string;
  column: string;
  transform: EsqlFederationPartitionTransform;
  unit?: "epoch_second" | "epoch_millis";
}

export interface EsqlFederationPartitionWindow {
  column: string;
  beforeMilliseconds: number;
  afterMilliseconds: number;
}

export interface EsqlFederationPartitionSpec {
  bindings: EsqlFederationPartitionBinding[];
  windows: EsqlFederationPartitionWindow[];
}

type EsqlFederationPartitionType = "keyword" | "integer" | "long" | "double" | "boolean";

export type EsqlFederationPartitionPredicate = (
  values: Record<string, unknown>,
  columns: ReadonlySet<string>,
  partitionSpec?: EsqlFederationPartitionSpec,
) => boolean;

const MAX_LISTED_OBJECTS = 1_000_000;
const MAX_OBJECT_BYTES = 100 * 1024 * 1024;
const DEFAULT_PARTITION_SAMPLE_SIZE = 1_000;
const MAX_PARTITION_SAMPLE_SIZE = 10_000_000;
const MAX_PADDED_ROW_WARNINGS = 20;
const IDENTITY_REQUEST_TIMEOUT_MS = 1_000;
const ESQL_FEDERATION_SPECIAL_DOUBLE = /^[+-]?(?:NaN|Infinity)$/;
const ESQL_FEDERATION_DECIMAL_NUMBER = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;
export const ESQL_FILE_METADATA_COLUMNS = [
  "_file.path", "_file.name", "_file.directory", "_file.size", "_file.modified", "_file.record_ref",
] as const;
const ESQL_FEDERATION_RESERVED_PARTITION_NAMES = new Set([
  "_id", "_index", "_version", "_source", "_score", "_ignored", "_index_mode", "_tsid", "_size", "_tier", "_slice", "_class", "_name",
  ...ESQL_FILE_METADATA_COLUMNS, "_rowPosition",
]);
const ESQL_FEDERATION_PARTITION_RENAME_PREFIX = "_partition.";
const DEFAULT_FILE_EXCLUSIONS = ["**/_*", "**/.*", "**/_temporary/**", "**/_delta_log/**"];
let managedIdentityCredentialCache: CachedS3Credentials | undefined;

export async function loadEsqlExternalAllowedEndpointHosts(configPath: string): Promise<string[]> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return [];
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return [];
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const nestedEsql = isRecord(parsed.esql) ? parsed.esql : undefined;
  const nestedExternal = nestedEsql && isRecord(nestedEsql.external) ? nestedEsql.external : undefined;
  const hasFlatSetting = Object.hasOwn(parsed, "esql.external.allowed_endpoint_hosts");
  const setting = hasFlatSetting ? parsed["esql.external.allowed_endpoint_hosts"] : nestedExternal?.allowed_endpoint_hosts;
  return validateAllowedEndpointHosts(setting === undefined ? [] : setting);
}

export function validateAllowedEndpointHosts(value: unknown): string[] {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry.trim().length === 0)) {
    throw new Error("[esql.external.allowed_endpoint_hosts] must be a list of non-empty host:port patterns");
  }
  const hosts = value.map((entry) => (entry as string).trim().toLowerCase());
  for (const pattern of hosts) {
    if (!/^[a-z0-9.*:[\]-]+(?::\*|:[0-9]{1,5})$/.test(pattern) || pattern.includes("..")) {
      throw new Error(`[esql.external.allowed_endpoint_hosts] contains invalid host pattern [${pattern}]`);
    }
    const port = /:(\d+)$/.exec(pattern)?.[1];
    if (port && (Number(port) < 1 || Number(port) > 65_535)) {
      throw new Error(`[esql.external.allowed_endpoint_hosts] contains invalid port in [${pattern}]`);
    }
  }
  return hosts;
}

export function validateEsqlExternalSchemaMaxFields(value: unknown): number {
  const parsed = typeof value === "number" ? value
    : typeof value === "string" && /^\d+$/.test(value) ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 100_000) {
    throw new Error("[esql.external.schema_max_fields] must be an integer from 1 through 100000");
  }
  return parsed;
}

function parseEsqlFederationPartitionSampleSize(value: unknown): number {
  if (value === undefined || value === null) return DEFAULT_PARTITION_SAMPLE_SIZE;
  const normalized = typeof value === "string" ? value.trim() : value;
  const parsed = typeof normalized === "number" ? normalized
    : typeof normalized === "string" && /^\d+$/.test(normalized) ? Number(normalized)
      : Number.NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > MAX_PARTITION_SAMPLE_SIZE) {
    throw badRequest(`ES|QL dataset [partition_sample_size] must be an integer from [1] through [${MAX_PARTITION_SAMPLE_SIZE}]`);
  }
  return parsed;
}

export async function loadEsqlExternalSchemaMaxFields(configPath: string): Promise<number> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return 1_000;
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return 1_000;
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const nestedEsql = isRecord(parsed.esql) ? parsed.esql : undefined;
  const nestedExternal = nestedEsql && isRecord(nestedEsql.external) ? nestedEsql.external : undefined;
  const hasFlatSetting = Object.hasOwn(parsed, "esql.external.schema_max_fields");
  const setting = hasFlatSetting ? parsed["esql.external.schema_max_fields"] : nestedExternal?.schema_max_fields;
  return validateEsqlExternalSchemaMaxFields(setting ?? 1_000);
}

interface S3Credentials {
  accessKey: string;
  secretKey: string;
  sessionToken?: string;
}

interface CachedS3Credentials {
  cacheKey: string;
  credentials: S3Credentials;
  expiresAt: number;
}

interface S3Location {
  bucket: string;
  key: string;
}

interface ListedObject {
  key: string;
  size?: number;
  lastModified?: number;
}

type EsqlFederationSchemaResolution = "first_file_wins" | "union_by_name" | "strict";
type EsqlFederationFileSortBy = "list" | "name" | "mtime";
type EsqlFederationFileOrder = "asc" | "desc";
type EsqlFederationErrorMode = "fail_fast" | "skip_row" | "null_field";

interface EsqlFederationErrorSettings {
  mode: EsqlFederationErrorMode;
  maxErrors?: number;
  maxErrorRatio?: number;
}

interface EsqlFederationCsvSettings {
  delimiter: string;
  quote?: string;
  escape?: string;
  mode: "quoted" | "escaped" | "plain";
  comment: string;
  nullValue?: string;
  encoding: string;
  headerRow: boolean;
  columnPrefix: string;
  trimSpaces: boolean;
  skipRows: number;
  padShortRows: boolean;
  multilineFields: boolean;
  multiValueSyntax: "none" | "brackets";
  datetimeFormat?: string;
  maxFieldSize: number;
}

const ESQL_FEDERATION_MAPPING_TYPES = new Set([
  "boolean", "date", "date_nanos", "double", "integer", "ip", "keyword", "long", "text", "unsigned_long",
]);

interface EsqlFederationFileOrdering {
  resolution: EsqlFederationSchemaResolution;
  sortBy: EsqlFederationFileSortBy;
  order: EsqlFederationFileOrder;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseEsqlFederationMappings(value: unknown): EsqlFederationMappings | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value)) throw badRequest("ES|QL dataset [mappings] must be an object");
  const unknownMappingProperty = Object.keys(value).find((property) => !["dynamic", "properties"].includes(property));
  if (unknownMappingProperty) throw badRequest(`ES|QL dataset [mappings] field [${unknownMappingProperty}] is not supported`);
  const dynamic = value.dynamic ?? true;
  if (typeof dynamic !== "boolean") throw badRequest("ES|QL dataset [mappings.dynamic] must be [true] or [false]");
  const propertiesValue = value.properties ?? {};
  if (!isRecord(propertiesValue)) throw badRequest("ES|QL dataset [mappings.properties] must be an object");
  const properties: EsqlFederationMappedColumn[] = [];
  for (const [name, definitionValue] of Object.entries(propertiesValue)) {
    if (name === "_id") throw badRequest("ES|QL dataset [mappings.properties] cannot include [_id]");
    if (!isRecord(definitionValue)) throw badRequest(`ES|QL dataset mapping [${name}] must be an object`);
    const unknownField = Object.keys(definitionValue).find((field) => !["type", "path", "format"].includes(field));
    if (unknownField) throw badRequest(`ES|QL dataset mapping [${name}] field [${unknownField}] is not supported`);
    const type = definitionValue.type;
    if (typeof type !== "string" || !ESQL_FEDERATION_MAPPING_TYPES.has(type)) {
      throw badRequest(`ES|QL dataset mapping [${name}] requires a supported [type]`);
    }
    const pathValue = definitionValue.path;
    if (pathValue !== undefined && (typeof pathValue !== "string" || pathValue.length === 0)) {
      throw badRequest(`ES|QL dataset mapping [${name}] [path] must be a non-empty string`);
    }
    const formatValue = definitionValue.format;
    if (formatValue !== undefined && (typeof formatValue !== "string" || formatValue.length === 0)) {
      throw badRequest(`ES|QL dataset mapping [${name}] [format] must be a non-empty string`);
    }
    if (formatValue !== undefined && !["date", "date_nanos"].includes(type)) {
      throw badRequest(`ES|QL dataset mapping [${name}] [format] requires [date] or [date_nanos] type`);
    }
    properties.push({
      name,
      type,
      path: pathValue === undefined ? name : pathValue as string,
      ...(formatValue === undefined ? {} : { format: formatValue as string }),
    });
  }
  return { dynamic, properties };
}

function partitionPathColumns(value: unknown): string[] | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || value.trim().length === 0) {
    throw badRequest("ES|QL dataset [partition_path] must be a non-empty path template");
  }
  const columns = value.split("/").map((segment) => {
    const match = /^\{([^{}]+)\}$/.exec(segment);
    if (!match || !match[1]!.trim()) {
      throw badRequest("ES|QL dataset [partition_path] must contain one {column} placeholder per path segment");
    }
    return match[1]!.trim();
  });
  if (new Set(columns).size !== columns.length) throw badRequest("ES|QL dataset [partition_path] cannot repeat a column");
  return columns;
}

function surfaceEsqlFederationPartitionName(name: string): string {
  return ESQL_FEDERATION_RESERVED_PARTITION_NAMES.has(name) ? `${ESQL_FEDERATION_PARTITION_RENAME_PREFIX}${name}` : name;
}

function surfaceEsqlFederationPartitionValues(
  values: Record<string, string | null>,
  warnings: Set<string>,
): Record<string, string | null> {
  const surfaced: Record<string, string | null> = {};
  const renamed: string[] = [];
  for (const [name, value] of Object.entries(values)) {
    const surfacedName = surfaceEsqlFederationPartitionName(name);
    if (surfacedName !== name) renamed.push(name);
    if (Object.hasOwn(surfaced, surfacedName)) {
      throw badRequest(`ES|QL dataset partition columns collide after metadata renaming at [${surfacedName}]`);
    }
    surfaced[surfacedName] = value;
  }
  if (renamed.length > 0) {
    warnings.add(`Partition keys named like a metadata column are renamed to [${ESQL_FEDERATION_PARTITION_RENAME_PREFIX}<key>]`);
    for (const name of renamed) warnings.add(`partition key [${name}] is named [${surfaceEsqlFederationPartitionName(name)}]`);
  }
  return surfaced;
}

function splitPartitionSpec(value: string, separator: string): string[] {
  const parts: string[] = [];
  let start = 0;
  let depth = 0;
  let quoted = false;
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (character === "`") {
      if (quoted && value[position + 1] === "`") {
        position += 1;
      } else {
        quoted = !quoted;
      }
    } else if (!quoted) {
      if (character === "(") depth += 1;
      else if (character === ")") {
        depth -= 1;
        if (depth < 0) throw badRequest("ES|QL dataset [partition_spec] has unbalanced parentheses");
      } else if (character === separator && depth === 0) {
        parts.push(value.slice(start, position).trim());
        start = position + 1;
      }
    }
  }
  if (quoted || depth !== 0) throw badRequest("ES|QL dataset [partition_spec] has unbalanced quotes or parentheses");
  parts.push(value.slice(start).trim());
  return parts;
}

function partitionSpecEquals(value: string): number {
  let depth = 0;
  let quoted = false;
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (character === "`") {
      if (quoted && value[position + 1] === "`") position += 1;
      else quoted = !quoted;
    } else if (!quoted) {
      if (character === "(") depth += 1;
      else if (character === ")") depth -= 1;
      else if (character === "=" && depth === 0) return position;
    }
  }
  return -1;
}

function partitionSpecColumn(value: string): string {
  const name = value.trim();
  if (name.startsWith("`") && name.endsWith("`") && name.length >= 2) {
    const unquoted = name.slice(1, -1).replaceAll("``", "`");
    if (unquoted.length > 0) return unquoted;
  } else if (/^(?:@?[A-Za-z_][A-Za-z0-9_@]*(?:\.[A-Za-z_][A-Za-z0-9_@]*)*)$/.test(name)) {
    return name;
  }
  throw badRequest(`ES|QL dataset [partition_spec] has invalid column [${name}]`);
}

function partitionSpecKey(value: string): string {
  const key = value.trim();
  if (key.startsWith("`") && key.endsWith("`") && key.length >= 2) {
    const unquoted = key.slice(1, -1).replaceAll("``", "`");
    if (unquoted.length > 0) return unquoted;
  } else if (/^[A-Za-z0-9_.@-]+$/.test(key)) {
    return key;
  }
  throw badRequest(`ES|QL dataset [partition_spec] has invalid partition key [${key}]`);
}

function partitionSpecDuration(value: string): number {
  const match = /^\s*(\d+)\s*(ms|s|m|h|d|w)\s*$/i.exec(value);
  if (!match) throw badRequest(`ES|QL dataset [partition_spec] has invalid time duration [${value.trim()}]`);
  const count = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000
    : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  const duration = count * multiplier;
  if (!Number.isSafeInteger(duration)) throw badRequest(`ES|QL dataset [partition_spec] duration [${value.trim()}] is too large`);
  return duration;
}

function parseEsqlFederationPartitionSpec(value: unknown): EsqlFederationPartitionSpec | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || value.trim().length === 0) {
    throw badRequest("ES|QL dataset [partition_spec] must be a non-empty comma-separated string");
  }
  const bindings: EsqlFederationPartitionBinding[] = [];
  const windows = new Map<string, { beforeMilliseconds: number; afterMilliseconds: number }>();
  for (const entry of splitPartitionSpec(value, ",")) {
    if (!entry) throw badRequest("ES|QL dataset [partition_spec] cannot contain an empty binding");
    const equals = partitionSpecEquals(entry);
    const explicitKey = equals < 0 ? undefined : partitionSpecKey(entry.slice(0, equals));
    const expression = (equals < 0 ? entry : entry.slice(equals + 1)).trim();
    const open = expression.indexOf("(");
    const functionName = open < 0 ? undefined : expression.slice(0, open).trim().toLowerCase();
    if (open >= 0 && !expression.endsWith(")")) {
      throw badRequest(`ES|QL dataset [partition_spec] has invalid binding [${entry}]`);
    }
    const argumentsValue = open < 0 ? [] : splitPartitionSpec(expression.slice(open + 1, -1), ",");
    if (functionName === "lag" || functionName === "lead") {
      if (explicitKey !== undefined || argumentsValue.length !== 2) {
        throw badRequest(`ES|QL dataset [partition_spec] has invalid [${functionName}] binding [${entry}]`);
      }
      const column = surfaceEsqlFederationPartitionName(partitionSpecColumn(argumentsValue[0]!));
      const duration = partitionSpecDuration(argumentsValue[1]!);
      const window = windows.get(column) ?? { beforeMilliseconds: 0, afterMilliseconds: 0 };
      if (functionName === "lead") window.beforeMilliseconds += duration;
      else window.afterMilliseconds += duration;
      if (!Number.isSafeInteger(window.beforeMilliseconds) || !Number.isSafeInteger(window.afterMilliseconds)) {
        throw badRequest(`ES|QL dataset [partition_spec] time window for [${column}] is too large`);
      }
      windows.set(column, window);
      continue;
    }

    let transform: EsqlFederationPartitionTransform = "identity";
    let columnText = expression;
    let unit: EsqlFederationPartitionBinding["unit"];
    if (open >= 0) {
      if (!["identity", "year", "month", "day", "hour"].includes(functionName ?? "") || argumentsValue.length < 1 || argumentsValue.length > 2) {
        throw badRequest(`ES|QL dataset [partition_spec] has invalid transform [${functionName ?? ""}]`);
      }
      transform = functionName as EsqlFederationPartitionTransform;
      columnText = argumentsValue[0]!;
      if (argumentsValue.length === 2) {
        const unitValue = argumentsValue[1]!.toLowerCase();
        if (transform === "identity" || !["epoch_second", "epoch_millis"].includes(unitValue)) {
          throw badRequest(`ES|QL dataset [partition_spec] has invalid unit [${argumentsValue[1]}]`);
        }
        unit = unitValue as EsqlFederationPartitionBinding["unit"];
      }
    }
    const column = surfaceEsqlFederationPartitionName(partitionSpecColumn(columnText));
    const key = surfaceEsqlFederationPartitionName(explicitKey ?? (transform === "identity" ? column : transform));
    if (bindings.some((binding) => binding.key === key && binding.column === column)) {
      throw badRequest(`ES|QL dataset [partition_spec] repeats binding [${key}=${column}]`);
    }
    bindings.push({ key, column, transform, ...(transform === "identity" ? {} : { unit: unit ?? "epoch_millis" }) });
  }
  for (const column of windows.keys()) {
    if (!bindings.some((binding) => binding.column === column && binding.transform !== "identity")) {
      throw badRequest(`ES|QL dataset [partition_spec] [lag]/[lead] requires a time-based binding for [${column}]`);
    }
  }
  for (const column of new Set(bindings.filter((binding) => binding.transform !== "identity").map(({ column }) => column))) {
    const units = new Set(bindings.filter((binding) => binding.column === column && binding.transform !== "identity").map(({ unit }) => unit));
    if (units.size > 1) throw badRequest(`ES|QL dataset [partition_spec] uses inconsistent units for [${column}]`);
  }
  return {
    bindings,
    windows: [...windows].map(([column, window]) => ({ column, ...window })),
  };
}

function parseEsqlFederationErrorSettings(settings: Record<string, unknown>): EsqlFederationErrorSettings {
  const modeValue = settings.error_mode;
  if (modeValue !== undefined && !["fail_fast", "skip_row", "null_field"].includes(String(modeValue))) {
    throw badRequest("ES|QL dataset [error_mode] must be [fail_fast], [skip_row], or [null_field]");
  }
  const hasMaxErrors = settings.max_errors !== undefined;
  const hasMaxErrorRatio = settings.max_error_ratio !== undefined;
  if ((hasMaxErrors || hasMaxErrorRatio) && modeValue === undefined) {
    throw badRequest("ES|QL dataset [max_errors] and [max_error_ratio] require an explicit [error_mode] of [skip_row] or [null_field]");
  }
  if ((hasMaxErrors || hasMaxErrorRatio) && modeValue === "fail_fast") {
    throw badRequest("ES|QL dataset [max_errors] and [max_error_ratio] cannot be used with [error_mode] [fail_fast]");
  }
  if (hasMaxErrors && (!Number.isSafeInteger(settings.max_errors) || Number(settings.max_errors) < 0)) {
    throw badRequest("ES|QL dataset [max_errors] must be a non-negative integer");
  }
  if (hasMaxErrorRatio && (typeof settings.max_error_ratio !== "number"
    || !Number.isFinite(settings.max_error_ratio)
    || settings.max_error_ratio < 0
    || settings.max_error_ratio > 1)) {
    throw badRequest("ES|QL dataset [max_error_ratio] must be a number from [0.0] through [1.0]");
  }
  return {
    mode: (modeValue ?? "fail_fast") as EsqlFederationErrorMode,
    ...(hasMaxErrors ? { maxErrors: Number(settings.max_errors) } : {}),
    ...(hasMaxErrorRatio ? { maxErrorRatio: Number(settings.max_error_ratio) } : {}),
  };
}

function csvBooleanSetting(settings: Record<string, unknown>, name: string, fallback: boolean): boolean {
  const value = settings[name];
  if (value === undefined || value === null || value === "") return fallback;
  if (typeof value === "boolean") return value;
  if (typeof value === "string" && /^(?:true|false)$/i.test(value.trim())) return value.trim().toLowerCase() === "true";
  throw badRequest(`ES|QL dataset [${name}] must be a boolean`);
}

function csvOptionCharacter(value: unknown, name: string, fallback?: string): string | undefined {
  if (value === undefined || value === null || value === "") return fallback;
  if (typeof value !== "string") throw badRequest(`ES|QL dataset [${name}] must be a single ASCII character`);
  if (value === "\\t") return "\t";
  if (value === "\\\\") return "\\";
  if (value.length !== 1 || value.charCodeAt(0) > 0x7f || value === "\n" || value === "\r") {
    throw badRequest(`ES|QL dataset [${name}] must be a single ASCII character other than a line break`);
  }
  return value;
}

function parseEsqlFederationCsvSettings(
  settings: Record<string, unknown>,
  format?: "csv" | "tsv",
): EsqlFederationCsvSettings {
  const multiValueValue = settings.multi_value_syntax;
  if (multiValueValue !== undefined && multiValueValue !== null && multiValueValue !== "" && typeof multiValueValue !== "string") {
    throw badRequest("ES|QL dataset [multi_value_syntax] must be [none] or [brackets]");
  }
  const multiValueSyntax = (typeof multiValueValue === "string" && multiValueValue.trim().length > 0
    ? multiValueValue.trim().toLowerCase()
    : "none") as EsqlFederationCsvSettings["multiValueSyntax"];
  if (multiValueSyntax !== "none" && multiValueSyntax !== "brackets") {
    throw badRequest("ES|QL dataset [multi_value_syntax] must be [none] or [brackets]");
  }
  const modeValue = settings.mode;
  if (modeValue !== undefined && modeValue !== null && modeValue !== "" && typeof modeValue !== "string") {
    throw badRequest("ES|QL dataset [mode] must be [quoted], [escaped], or [plain]");
  }
  const explicitMode = typeof modeValue === "string" && modeValue.trim().length > 0;
  const normalizedMode = explicitMode ? modeValue!.trim().toLowerCase() : undefined;
  if (normalizedMode !== undefined && !["quoted", "escaped", "plain"].includes(normalizedMode)) {
    throw badRequest("ES|QL dataset [mode] must be [quoted], [escaped], or [plain]");
  }
  const mode = (normalizedMode ?? (multiValueSyntax === "brackets" || format === "csv" ? "quoted" : "plain")) as EsqlFederationCsvSettings["mode"];
  let quoting = mode === "quoted";
  let escaping = mode !== "plain";
  let quote = quoting ? '"' : undefined;
  let escape = escaping ? "\\" : undefined;
  const quoteValue = settings.quote;
  if (quoteValue !== undefined && quoteValue !== null && quoteValue !== "") {
    if (typeof quoteValue !== "string") throw badRequest("ES|QL dataset [quote] must be a single ASCII character or [none]");
    if (quoteValue.trim().toLowerCase() === "none") {
      quoting = false;
      quote = undefined;
    } else {
      quote = csvOptionCharacter(quoteValue, "quote");
      quoting = true;
    }
  }
  const escapeValue = settings.escape;
  if (escapeValue !== undefined && escapeValue !== null && escapeValue !== "") {
    if (typeof escapeValue !== "string") throw badRequest("ES|QL dataset [escape] must be a single ASCII character or [none]");
    if (escapeValue.trim().toLowerCase() === "none") {
      escaping = false;
      escape = undefined;
    } else {
      escape = csvOptionCharacter(escapeValue, "escape");
      escaping = true;
    }
  }
  if (multiValueSyntax === "brackets" && (normalizedMode === "plain" || normalizedMode === "escaped" || !quoting)) {
    throw badRequest("ES|QL dataset [multi_value_syntax] [brackets] requires quoting");
  }
  const multilineFields = csvBooleanSetting(settings, "multiline_fields", multiValueSyntax === "brackets");
  if (multiValueSyntax === "brackets" && settings.multiline_fields !== undefined && settings.multiline_fields !== null && !multilineFields) {
    throw badRequest("ES|QL dataset [multiline_fields] cannot be [false] when [multi_value_syntax] is [brackets]");
  }
  const delimiter = csvOptionCharacter(settings.delimiter, "delimiter", format === "tsv" ? "\t" : ",")!;
  if (quoting && quote === delimiter) throw badRequest("ES|QL dataset [quote] must differ from [delimiter]");
  if (escaping && escape === delimiter) throw badRequest("ES|QL dataset [escape] must differ from [delimiter]");
  if (quoting && escaping && quote === escape) throw badRequest("ES|QL dataset [quote] and [escape] must differ");
  const comment = settings.comment === undefined ? "//" : settings.comment;
  const columnPrefix = settings.column_prefix === undefined ? "col" : settings.column_prefix;
  const nullValue = settings.null_value;
  if (typeof comment !== "string") throw badRequest("ES|QL dataset [comment] must be a string");
  if (typeof columnPrefix !== "string") throw badRequest("ES|QL dataset [column_prefix] must be a string");
  if (nullValue !== undefined && typeof nullValue !== "string") throw badRequest("ES|QL dataset [null_value] must be a string");
  const encoding = settings.encoding === undefined ? "utf-8" : settings.encoding;
  if (typeof encoding !== "string" || encoding.length === 0) throw badRequest("ES|QL dataset [encoding] must be a character set name");
  try { new TextDecoder(encoding); }
  catch { throw badRequest(`ES|QL dataset [encoding] [${encoding}] is not supported`); }
  const skipRows = settings.skip_rows ?? 0;
  if (!Number.isSafeInteger(skipRows) || Number(skipRows) < 0 || Number(skipRows) > 1000) {
    throw badRequest("ES|QL dataset [skip_rows] must be an integer from [0] through [1000]");
  }
  const maxFieldSize = settings.max_field_size ?? 10 * 1024 * 1024;
  if (!Number.isSafeInteger(maxFieldSize) || Number(maxFieldSize) < 0) {
    throw badRequest("ES|QL dataset [max_field_size] must be a non-negative integer number of bytes");
  }
  const datetimeFormat = settings.datetime_format;
  if (datetimeFormat !== undefined) {
    if (typeof datetimeFormat !== "string" || datetimeFormat.length === 0) {
      throw badRequest("ES|QL dataset [datetime_format] must be a non-empty date format");
    }
    validateEsqlFederationDateFormat(datetimeFormat);
  }
  return {
    delimiter,
    ...(quote === undefined ? {} : { quote }),
    ...(escape === undefined ? {} : { escape }),
    mode,
    comment,
    ...(nullValue === undefined ? {} : { nullValue }),
    encoding,
    headerRow: csvBooleanSetting(settings, "header_row", true),
    columnPrefix,
    trimSpaces: csvBooleanSetting(settings, "trim_spaces", false),
    skipRows: Number(skipRows),
    padShortRows: csvBooleanSetting(settings, "pad_short_rows", false),
    multilineFields,
    multiValueSyntax,
    ...(datetimeFormat === undefined ? {} : { datetimeFormat }),
    maxFieldSize: Number(maxFieldSize),
  };
}

function datasetTextFormat(settings: Record<string, unknown>, resource: unknown): "csv" | "tsv" | undefined {
  if (settings.format === "csv" || settings.format === "tsv") return settings.format;
  if (settings.format !== undefined && settings.format !== "auto") return undefined;
  if (typeof resource !== "string") return undefined;
  const formats = new Set(resource.split(",").map((entry) => objectFormat(entry.trim())).filter((format) => format === "csv" || format === "tsv"));
  return formats.size === 1 ? [...formats][0] as "csv" | "tsv" : undefined;
}

export function validateEsqlS3DatasetSettings(
  value: unknown,
  mappingsValue?: unknown,
  resource?: unknown,
  allowLegacyEscapedQuote = false,
): void {
  const settings = isRecord(value) ? value : {};
  const textFormat = datasetTextFormat(settings, resource);
  if (!allowLegacyEscapedQuote && textFormat !== undefined
    && typeof settings.mode === "string" && settings.mode.trim().toLowerCase() === "escaped"
    && settings.quote !== undefined && settings.quote !== null) {
    throw badRequest("ES|QL dataset [quote] conflicts with [mode] [escaped]");
  }
  parseEsqlFederationErrorSettings(settings);
  parseEsqlFederationCsvSettings(settings, textFormat);
  parseEsqlFederationPartitionSampleSize(settings.partition_sample_size);
  const detection = settings.partition_detection ?? "auto";
  if (!["auto", "hive", "template", "none"].includes(String(detection))) {
    throw badRequest("ES|QL dataset [partition_detection] must be [auto], [hive], [template], or [none]");
  }
  const templateColumns = partitionPathColumns(settings.partition_path);
  if (detection === "template" && !templateColumns) {
    throw badRequest("ES|QL dataset [partition_path] is required when [partition_detection] is [template]");
  }
  if ((detection === "hive" || detection === "none") && templateColumns) {
    throw badRequest(`ES|QL dataset [partition_path] cannot be used when [partition_detection] is [${detection}]`);
  }
  if (settings.schema_sample_size !== undefined) {
    if (!Number.isSafeInteger(settings.schema_sample_size) || Number(settings.schema_sample_size) < 1 || Number(settings.schema_sample_size) > 40_000) {
      throw badRequest("ES|QL dataset [schema_sample_size] must be an integer from [1] through [40000]");
    }
    if (settings.format === "parquet") {
      throw badRequest("ES|QL dataset [schema_sample_size] applies to [ndjson], [csv], and [tsv] formats");
    }
  }
  if (settings.schema_max_fields !== undefined
    && (!Number.isSafeInteger(settings.schema_max_fields) || Number(settings.schema_max_fields) < 1 || Number(settings.schema_max_fields) > 100_000)) {
    throw badRequest("ES|QL dataset [schema_max_fields] must be an integer from [1] through [100000]");
  }
  const partitionSpec = parseEsqlFederationPartitionSpec(settings.partition_spec);
  if (partitionSpec && detection === "none") {
    throw badRequest("ES|QL dataset [partition_spec] cannot be used when [partition_detection] is [none]");
  }
  parseEsqlFederationFileOrdering(settings, "union_by_name");
  const partitionTypes = parseEsqlFederationPartitionTypes(settings.partition_types);
  if (partitionTypes && detection === "none") {
    throw badRequest("ES|QL dataset [partition_types] cannot be used when [partition_detection] is [none]");
  }
  if (partitionTypes && detection === "template") {
    for (const column of partitionTypes.keys()) {
      if (!templateColumns?.some((templateColumn) => surfaceEsqlFederationPartitionName(templateColumn) === column)) {
        throw badRequest(`ES|QL dataset [partition_types] column [${column}] must be a placeholder in [partition_path]`);
      }
    }
  }
  const mappings = parseEsqlFederationMappings(mappingsValue);
  if (settings.schema_max_fields !== undefined && mappings?.dynamic === false
    && mappings.properties.length > Number(settings.schema_max_fields)) {
    throw badRequest(`ES|QL dataset declared schema has [${mappings.properties.length}] columns, exceeding [schema_max_fields] [${settings.schema_max_fields}]`);
  }
  if (partitionTypes && mappings) {
    for (const column of partitionTypes.keys()) {
      if (mappings.properties.some((property) => property.name === column)) {
        throw badRequest(`ES|QL dataset partition column [${column}] cannot also be declared in [mappings]`);
      }
    }
  }
  if (partitionSpec && mappings) {
    for (const binding of partitionSpec.bindings) {
      if (mappings.properties.some(({ name, path }) => name !== path
        && (path === binding.column || surfaceEsqlFederationPartitionName(path) === binding.column))) {
        throw badRequest(`ES|QL dataset [partition_spec] must name mapping fields, not mapping [path] sources`);
      }
    }
  }
  if (partitionSpec && templateColumns) {
    for (const binding of partitionSpec.bindings) {
      if (!templateColumns.some((templateColumn) => surfaceEsqlFederationPartitionName(templateColumn) === binding.key)) {
        throw badRequest(`ES|QL dataset [partition_spec] key [${binding.key}] must be a placeholder in [partition_path]`);
      }
    }
  }
}

function parseEsqlFederationFileOrdering(
  settings: Record<string, unknown>,
  missingResolution: EsqlFederationSchemaResolution,
): EsqlFederationFileOrdering {
  const resolutionValue = settings.schema_resolution === undefined ? missingResolution : settings.schema_resolution;
  if (!(["first_file_wins", "union_by_name", "strict"] as unknown[]).includes(resolutionValue)) {
    throw badRequest("ES|QL dataset [schema_resolution] must be [first_file_wins], [union_by_name], or [strict]");
  }
  const sortByValue = settings.file_sort_by === undefined ? "list" : settings.file_sort_by;
  if (!(["list", "name", "mtime"] as unknown[]).includes(sortByValue)) {
    throw badRequest("ES|QL dataset [file_sort_by] must be [list], [name], or [mtime]");
  }
  const orderValue = settings.file_order === undefined ? "asc" : settings.file_order;
  if (!(["asc", "desc"] as unknown[]).includes(orderValue)) {
    throw badRequest("ES|QL dataset [file_order] must be [asc] or [desc]");
  }
  if (resolutionValue !== "first_file_wins" && (settings.file_sort_by !== undefined || settings.file_order !== undefined)) {
    throw badRequest(`ES|QL dataset [file_sort_by] and [file_order] require [schema_resolution] [first_file_wins]`);
  }
  return {
    resolution: resolutionValue as EsqlFederationSchemaResolution,
    sortBy: sortByValue as EsqlFederationFileSortBy,
    order: orderValue as EsqlFederationFileOrder,
  };
}

function parseEsqlFederationPartitionTypes(value: unknown): Map<string, EsqlFederationPartitionType> | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || value.trim().length === 0) {
    throw badRequest("ES|QL dataset [partition_types] must be a comma-separated list of [column:type] entries");
  }
  const types = new Map<string, EsqlFederationPartitionType>();
  for (const entry of value.split(",")) {
    const separator = entry.lastIndexOf(":");
    const column = surfaceEsqlFederationPartitionName(entry.slice(0, separator).trim());
    const type = entry.slice(separator + 1).trim().toLowerCase();
    if (separator < 1 || !column || !type) {
      throw badRequest(`ES|QL dataset [partition_types] has invalid entry [${entry.trim()}]`);
    }
    if (types.has(column)) throw badRequest(`ES|QL dataset [partition_types] repeats column [${column}]`);
    if (!["keyword", "integer", "long", "double", "boolean"].includes(type)) {
      throw badRequest(`ES|QL dataset [partition_types] has unsupported type [${type}] for column [${column}]`);
    }
    types.set(column, type as EsqlFederationPartitionType);
  }
  return types;
}

function hivePartitionValues(key: string): Record<string, string | null> {
  const values: Record<string, string | null> = {};
  for (const segment of key.split("/").slice(0, -1)) {
    const separator = segment.indexOf("=");
    if (separator < 1) continue;
    const name = segment.slice(0, separator);
    const value = segment.slice(separator + 1);
    values[name] = value === "__HIVE_DEFAULT_PARTITION__" ? null : value;
  }
  return values;
}

function partitionValuesForObject(
  key: string,
  settings: Record<string, unknown>,
  partitionBasePrefix: string,
): Record<string, string | null> {
  const detection = String(settings.partition_detection ?? "auto");
  if (detection === "none") return {};
  const hiveValues = hivePartitionValues(key);
  if (detection === "hive" || (detection === "auto" && Object.keys(hiveValues).length > 0)) return hiveValues;
  const templateColumns = partitionPathColumns(settings.partition_path);
  if (!templateColumns) return {};
  const allDirectories = key.split("/").slice(0, -1);
  const relativeDirectories = key.startsWith(partitionBasePrefix)
    ? key.slice(partitionBasePrefix.length).split("/").slice(0, -1)
    : allDirectories;
  const segments = partitionBasePrefix.length === 0
    ? allDirectories.slice(-templateColumns.length)
    : relativeDirectories.slice(0, templateColumns.length);
  return Object.fromEntries(templateColumns.flatMap((name, index) => {
    const segment = segments[index];
    return segment === undefined ? [] : [[name, segment]];
  }));
}

function partitionColumnTypes(groups: Array<{ partitionValues: Record<string, string | null> }>): Map<string, string> {
  const values = new Map<string, Array<string | null>>();
  for (const group of groups) {
    for (const [name, value] of Object.entries(group.partitionValues)) {
      const entries = values.get(name) ?? [];
      entries.push(value);
      values.set(name, entries);
    }
  }
  return new Map([...values].map(([name, entries]) => {
    const present = entries.filter((value): value is string => value !== null);
    const numeric = present.length > 0 && present.every((value) => /^-?\d+$/.test(value) && Number.isSafeInteger(Number(value)));
    const boolean = present.length > 0 && present.every((value) => /^(?:true|false)$/i.test(value));
    return [name, numeric ? "long" : boolean ? "boolean" : "keyword"];
  }));
}

function declaredPartitionValue(value: string, type: EsqlFederationPartitionType): { value: unknown; valid: boolean } {
  if (type === "keyword") return { value, valid: true };
  if (type === "boolean") {
    if (/^true$/i.test(value)) return { value: true, valid: true };
    if (/^false$/i.test(value)) return { value: false, valid: true };
    return { value: null, valid: false };
  }
  if (type === "integer" || type === "long") {
    if (!/^[+-]?\d+$/.test(value)) return { value: null, valid: false };
    let parsed: bigint;
    try {
      parsed = BigInt(value);
    } catch {
      return { value: null, valid: false };
    }
    const min = type === "integer" ? -2_147_483_648n : -(1n << 63n);
    const max = type === "integer" ? 2_147_483_647n : (1n << 63n) - 1n;
    if (parsed < min || parsed > max) return { value: null, valid: false };
    return { value: type === "long" && (parsed > BigInt(Number.MAX_SAFE_INTEGER) || parsed < BigInt(Number.MIN_SAFE_INTEGER))
      ? parsed
      : Number(parsed), valid: true };
  }
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(value)) return { value: null, valid: false };
  const parsed = Number(value);
  return Number.isFinite(parsed) ? { value: parsed, valid: true } : { value: null, valid: false };
}

function typedPartitionValues(
  values: Record<string, string | null>,
  types: Map<string, string>,
  declaredTypes: Map<string, EsqlFederationPartitionType>,
  warnings: Set<string>,
): Record<string, unknown> {
  return Object.fromEntries([...types].map(([name, type]) => {
    const value = values[name] ?? null;
    if (value === null) return [name, null];
    const declared = declaredTypes.get(name);
    if (declared) {
      const parsed = declaredPartitionValue(value, declared);
      if (!parsed.valid) warnings.add(`One or more values for partition column [${name}] could not be read as [${declared}] and were read as null`);
      return [name, parsed.value];
    }
    return [name, type === "long" ? Number(value) : type === "boolean" ? value.toLowerCase() === "true" : value];
  }));
}

function errorResponse(message: string, statusCode = 502): ApiError {
  return new ApiError(statusCode, "esql_federation_exception", message);
}

function hostPatternMatches(pattern: string, hostname: string, port: string): boolean {
  const unbracketedHost = hostname.startsWith("[") && hostname.endsWith("]") ? hostname.slice(1, -1) : hostname;
  const candidate = `${unbracketedHost.includes(":") ? `[${unbracketedHost}]` : unbracketedHost}:${port}`.toLowerCase();
  const expression = new RegExp(`^${pattern.replace(/[|\\{}()[\]^$+?.]/g, "\\$&").replaceAll("*", ".*")}$`, "i");
  return expression.test(candidate);
}

function isAwsS3Host(hostname: string): boolean {
  return hostname === "s3.amazonaws.com"
    || /^s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com(?:\.cn)?$/.test(hostname)
    || /^[a-z0-9.-]+\.s3\.[a-z0-9-]+\.vpce\.amazonaws\.com$/.test(hostname);
}

function resolveEndpoint(
  sourceSettings: Record<string, unknown>,
  datasetSettings: Record<string, unknown>,
  allowedHosts: string[],
): { endpoint: URL; region: string; addressingStyle: "path" | "virtual_hosted" } {
  const regionValue = datasetSettings.region ?? sourceSettings.region ?? "us-east-1";
  if (typeof regionValue !== "string" || !/^[a-z0-9-]{1,64}$/.test(regionValue)) {
    throw badRequest("ES|QL S3 dataset [region] must be a valid AWS region name");
  }
  const region = regionValue;
  const endpointSetting = sourceSettings.endpoint;
  let endpoint: URL;
  if (endpointSetting === undefined) {
    endpoint = new URL(`https://s3.${region}.amazonaws.com${region.startsWith("cn-") ? ".cn" : ""}`);
  } else {
    if (typeof endpointSetting !== "string") throw badRequest("ES|QL S3 data source [endpoint] must be a URL string");
    try {
      endpoint = new URL(endpointSetting);
    } catch {
      throw badRequest("ES|QL S3 data source [endpoint] must be an absolute URL");
    }
    if (!["https:", "http:"].includes(endpoint.protocol) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
      throw badRequest("ES|QL S3 data source [endpoint] must be an absolute HTTP or HTTPS URL without credentials, query, or fragment");
    }
    const standardAwsEndpoint = endpoint.protocol === "https:" && isAwsS3Host(endpoint.hostname);
    const endpointPort = endpoint.port || (endpoint.protocol === "https:" ? "443" : "80");
    const allowedCustomEndpoint = allowedHosts.some((pattern) => hostPatternMatches(pattern, endpoint.hostname, endpointPort));
    if (!standardAwsEndpoint && !allowedCustomEndpoint) {
      throw new ApiError(403, "security_exception", `S3 endpoint host [${endpoint.host}] is not permitted by [esql.external.allowed_endpoint_hosts]`);
    }
    if (endpoint.protocol === "http:" && !allowedCustomEndpoint) {
      throw new ApiError(403, "security_exception", `HTTP S3 endpoint host [${endpoint.host}] must be listed in [esql.external.allowed_endpoint_hosts]`);
    }
  }
  const style = sourceSettings.addressing_style ?? "auto";
  if (style !== "auto" && style !== "path" && style !== "virtual_hosted") {
    throw badRequest("ES|QL S3 data source [addressing_style] must be [auto], [path], or [virtual_hosted]");
  }
  return { endpoint, region, addressingStyle: style === "virtual_hosted" ? "virtual_hosted" : "path" };
}

function environmentIdentityCredentials(): S3Credentials | undefined {
  const accessKey = process.env.AWS_ACCESS_KEY_ID;
  const secretKey = process.env.AWS_SECRET_ACCESS_KEY;
  if (accessKey === undefined && secretKey === undefined) return undefined;
  return validateCredentials(accessKey, secretKey, process.env.AWS_SESSION_TOKEN ?? process.env.AWS_SECURITY_TOKEN);
}

function containerIdentityUrl(): URL | undefined {
  const fullUri = process.env.AWS_CONTAINER_CREDENTIALS_FULL_URI;
  const relativeUri = process.env.AWS_CONTAINER_CREDENTIALS_RELATIVE_URI;
  if (fullUri === undefined && relativeUri === undefined) return undefined;
  let url: URL;
  try {
    if (fullUri !== undefined) url = new URL(fullUri);
    else {
      if (!relativeUri!.startsWith("/") || relativeUri!.startsWith("//") || /[\r\n\\]/.test(relativeUri!)) {
        throw new Error("invalid relative URI");
      }
      url = new URL(relativeUri!, "http://169.254.170.2");
    }
  } catch {
    throw errorResponse("AWS container identity endpoint is invalid", 502);
  }
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw errorResponse("AWS container identity endpoint must be an HTTP or HTTPS URL without credentials, query, or fragment", 502);
  }
  const hostname = url.hostname.toLowerCase();
  const localOrLinkLocal = hostname === "localhost" || hostname === "127.0.0.1" || hostname === "[::1]"
    || /^169\.254\.(?:\d{1,3})\.(?:\d{1,3})$/.test(hostname);
  if (url.protocol !== "https:" && !localOrLinkLocal) {
    throw errorResponse("AWS container identity endpoint must use HTTPS or a loopback or link-local address", 502);
  }
  return url;
}

function cachedIdentityCredentials(cacheKey: string): S3Credentials | undefined {
  if (managedIdentityCredentialCache?.cacheKey === cacheKey && managedIdentityCredentialCache.expiresAt > Date.now() + 60_000) {
    return managedIdentityCredentialCache.credentials;
  }
  return undefined;
}

async function readIdentityCredentials(
  url: URL,
  headers: Record<string, string>,
  cacheKey = url.href,
): Promise<S3Credentials | undefined> {
  const cached = cachedIdentityCredentials(cacheKey);
  if (cached) return cached;
  try {
    const response = await fetch(url, {
      headers,
      redirect: "error",
      signal: AbortSignal.timeout(IDENTITY_REQUEST_TIMEOUT_MS),
    });
    if (!response.ok) return undefined;
    const body = await response.json();
    if (!isRecord(body) || (body.Code !== undefined && body.Code !== "Success")) return undefined;
    let credentials: S3Credentials;
    try {
      credentials = validateCredentials(
        body.AccessKeyId ?? body.accessKeyId,
        body.SecretAccessKey ?? body.secretAccessKey,
        body.Token ?? body.token ?? body.SessionToken ?? body.sessionToken,
      );
    } catch {
      return undefined;
    }
    const rawExpiration = body.Expiration ?? body.expiration;
    const expiresAt = typeof rawExpiration === "string" ? Date.parse(rawExpiration) : Number.NaN;
    if (Number.isFinite(expiresAt)) managedIdentityCredentialCache = { cacheKey, credentials, expiresAt };
    return credentials;
  } catch {
    return undefined;
  }
}

async function containerIdentityCredentials(): Promise<S3Credentials | undefined> {
  const url = containerIdentityUrl();
  if (!url) return undefined;
  const headers: Record<string, string> = {};
  const authorizationToken = process.env.AWS_CONTAINER_AUTHORIZATION_TOKEN;
  const authorizationTokenFile = process.env.AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE;
  if (authorizationToken !== undefined && authorizationTokenFile !== undefined) {
    throw errorResponse("AWS container identity cannot set both authorization token sources", 502);
  }
  if (authorizationToken !== undefined) headers.authorization = authorizationToken;
  if (authorizationTokenFile !== undefined) {
    try {
      headers.authorization = (await readFile(authorizationTokenFile, "utf8")).trimEnd();
    } catch {
      throw errorResponse("AWS container identity authorization token file could not be read", 502);
    }
    if (headers.authorization.length === 0) throw errorResponse("AWS container identity authorization token file is empty", 502);
  }
  return readIdentityCredentials(url, headers);
}

async function ec2InstanceProfileCredentials(): Promise<S3Credentials | undefined> {
  if (["true", "1"].includes((process.env.AWS_EC2_METADATA_DISABLED ?? "").toLowerCase())) return undefined;
  let endpoint: URL;
  try {
    endpoint = new URL(process.env.AWS_EC2_METADATA_SERVICE_ENDPOINT ?? "http://169.254.169.254");
  } catch {
    return undefined;
  }
  if (!["http:", "https:"].includes(endpoint.protocol) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
    return undefined;
  }
  const cacheKey = `ec2:${endpoint.href}`;
  const cached = cachedIdentityCredentials(cacheKey);
  if (cached) return cached;
  try {
    const tokenResponse = await fetch(new URL("/latest/api/token", endpoint), {
      method: "PUT",
      headers: { "x-aws-ec2-metadata-token-ttl-seconds": "21600" },
      redirect: "error",
      signal: AbortSignal.timeout(IDENTITY_REQUEST_TIMEOUT_MS),
    });
    if (!tokenResponse.ok) return undefined;
    const token = (await tokenResponse.text()).trim();
    if (token.length === 0) return undefined;
    const metadataHeaders = { "x-aws-ec2-metadata-token": token };
    const roleResponse = await fetch(new URL("/latest/meta-data/iam/security-credentials/", endpoint), {
      headers: metadataHeaders,
      redirect: "error",
      signal: AbortSignal.timeout(IDENTITY_REQUEST_TIMEOUT_MS),
    });
    if (!roleResponse.ok) return undefined;
    const roleName = (await roleResponse.text()).split(/\r?\n/).map((value) => value.trim()).find((value) => value.length > 0);
    if (!roleName || !/^[A-Za-z0-9_+=,.@-]+$/.test(roleName)) return undefined;
    return readIdentityCredentials(
      new URL(`/latest/meta-data/iam/security-credentials/${encodeURIComponent(roleName)}`, endpoint),
      metadataHeaders,
      cacheKey,
    );
  } catch {
    return undefined;
  }
}

async function resolveManagedIdentityCredentials(): Promise<S3Credentials> {
  const environmentCredentials = environmentIdentityCredentials();
  if (environmentCredentials) return environmentCredentials;
  const containerCredentials = await containerIdentityCredentials();
  if (containerCredentials) return containerCredentials;
  const instanceCredentials = await ec2InstanceProfileCredentials();
  if (instanceCredentials) return instanceCredentials;
  throw new ApiError(403, "security_exception", "S3 managed identity could not resolve credentials from the node identity providers");
}

async function resolveCredentials(settings: Record<string, unknown>, managedIdentityEnabled: boolean): Promise<S3Credentials | undefined> {
  const accessKey = settings.access_key;
  const secretKey = settings.secret_key;
  const sessionToken = settings.session_token;
  const auth = settings.auth ?? "auto";
  if (auth === "anonymous") {
    if (accessKey !== undefined || secretKey !== undefined || sessionToken !== undefined) {
      throw badRequest("ES|QL S3 anonymous authentication cannot include credential settings");
    }
    return undefined;
  }
  if (auth === "managed_identity") {
    if (!managedIdentityEnabled) throw badRequest("S3 [managed_identity] authentication requires [esql.external.managed_identity.enabled]");
    if (accessKey !== undefined || secretKey !== undefined || sessionToken !== undefined) {
      throw badRequest("S3 managed identity cannot include static credential settings");
    }
    return resolveManagedIdentityCredentials();
  }
  if (auth === "auto" && accessKey !== undefined && secretKey !== undefined) {
    return validateCredentials(accessKey, secretKey, sessionToken);
  }
  if (auth !== "static_credentials") {
    throw badRequest(`ES|QL S3 authentication mode [${String(auth)}] is not supported by this node`);
  }
  if (accessKey === undefined || secretKey === undefined) {
    throw badRequest("ES|QL S3 static credentials require [access_key] and [secret_key]");
  }
  return validateCredentials(accessKey, secretKey, sessionToken);
}

function validateCredentials(accessKey: unknown, secretKey: unknown, sessionToken: unknown): S3Credentials {
  if (typeof accessKey !== "string" || accessKey.length === 0 || typeof secretKey !== "string" || secretKey.length === 0) {
    throw badRequest("ES|QL S3 credentials must be non-empty strings");
  }
  if (sessionToken !== undefined && (typeof sessionToken !== "string" || sessionToken.length === 0)) {
    throw badRequest("ES|QL S3 [session_token] must be a non-empty string");
  }
  return { accessKey, secretKey, ...(sessionToken === undefined ? {} : { sessionToken }) };
}

function awsEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function canonicalPathname(url: URL): string {
  return url.pathname.split("/").map((segment) => {
    let decoded = segment;
    try { decoded = decodeURIComponent(segment); } catch { /* URL validation handles malformed escapes */ }
    return awsEncode(decoded);
  }).join("/") || "/";
}

function canonicalQuery(url: URL): string {
  return [...url.searchParams.entries()]
    .map(([key, value]) => [awsEncode(key), awsEncode(value)] as const)
    .sort(([leftKey, leftValue], [rightKey, rightValue]) => leftKey.localeCompare(rightKey) || leftValue.localeCompare(rightValue))
    .map(([key, value]) => `${key}=${value}`)
    .join("&");
}

function sha256(value: string | Buffer): string {
  return createHash("sha256").update(value).digest("hex");
}

function hmac(key: Buffer | string, value: string): Buffer {
  return createHmac("sha256", key).update(value).digest();
}

function signHeaders(url: URL, region: string, credentials?: S3Credentials, method = "GET"): Record<string, string> {
  const headers: Record<string, string> = {};
  if (!credentials) return headers;
  const now = new Date();
  const dateTime = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const date = dateTime.slice(0, 8);
  const payloadHash = sha256("");
  headers["x-amz-content-sha256"] = payloadHash;
  headers["x-amz-date"] = dateTime;
  if (credentials.sessionToken) headers["x-amz-security-token"] = credentials.sessionToken;
  const headerEntries = [
    ["host", url.host],
    ...Object.entries(headers).map(([name, value]) => [name.toLowerCase(), value.trim().replace(/\s+/g, " ")]),
  ].sort(([left], [right]) => String(left).localeCompare(String(right)));
  const canonicalHeaders = headerEntries.map(([name, value]) => `${name}:${value}\n`).join("");
  const signedHeaders = headerEntries.map(([name]) => name).join(";");
  const canonicalRequest = [method, canonicalPathname(url), canonicalQuery(url), canonicalHeaders, signedHeaders, payloadHash].join("\n");
  const scope = `${date}/${region}/s3/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", dateTime, scope, sha256(canonicalRequest)].join("\n");
  const dateKey = hmac(`AWS4${credentials.secretKey}`, date);
  const regionKey = hmac(dateKey, region);
  const serviceKey = hmac(regionKey, "s3");
  const signingKey = hmac(serviceKey, "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  headers.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKey}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return headers;
}

function buildS3Url(endpoint: URL, bucket: string, key: string | undefined, style: "path" | "virtual_hosted", query?: Record<string, string>): URL {
  const url = new URL(endpoint);
  const endpointPath = url.pathname.replace(/\/$/, "");
  if (style === "virtual_hosted") url.hostname = `${bucket}.${url.hostname}`;
  else url.pathname = `${endpointPath}/${awsEncode(bucket)}`;
  if (key !== undefined && key.length > 0) {
    const path = key.split("/").map(awsEncode).join("/");
    url.pathname = `${url.pathname.replace(/\/$/, "")}/${path}`;
  }
  for (const [name, value] of Object.entries(query ?? {})) url.searchParams.set(name, value);
  return url;
}

async function readResponseBytes(response: Response): Promise<Buffer> {
  const reader = response.body?.getReader();
  if (!reader) return Buffer.alloc(0);
  const chunks: Buffer[] = [];
  let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    const chunk = Buffer.from(value);
    size += chunk.length;
    if (size > MAX_OBJECT_BYTES) {
      await reader.cancel();
      throw errorResponse(`S3 object response exceeded the ${MAX_OBJECT_BYTES} byte limit`, 413);
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, size);
}

async function requestS3Response(
  url: URL,
  region: string,
  credentials: S3Credentials | undefined,
  method: "GET" | "HEAD",
): Promise<{ bytes: Buffer; headers: Headers }> {
  let response: Response;
  try {
    response = await fetch(url, {
      method,
      headers: signHeaders(url, region, credentials, method),
      redirect: "manual",
      signal: AbortSignal.timeout(30_000),
    });
  } catch (error) {
    throw errorResponse(`S3 request to [${url.host}] failed: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (response.status >= 300 && response.status < 400) {
    throw errorResponse(`S3 endpoint [${url.host}] returned a redirect, which is not followed`);
  }
  const bytes = await readResponseBytes(response);
  if (!response.ok) {
    const detail = bytes.toString("utf8").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim().slice(0, 300);
    throw errorResponse(`S3 request failed with HTTP ${response.status}${detail ? `: ${detail}` : ""}`, response.status === 404 ? 404 : 502);
  }
  return { bytes, headers: response.headers };
}

async function requestS3(
  url: URL,
  region: string,
  credentials: S3Credentials | undefined,
): Promise<Buffer> {
  return (await requestS3Response(url, region, credentials, "GET")).bytes;
}

async function headS3Object(
  url: URL,
  region: string,
  credentials: S3Credentials | undefined,
): Promise<Pick<ListedObject, "size" | "lastModified">> {
  const { headers } = await requestS3Response(url, region, credentials, "HEAD");
  const sizeHeader = headers.get("content-length");
  const size = sizeHeader === null ? Number.NaN : Number(sizeHeader);
  const modifiedText = headers.get("last-modified");
  const lastModified = modifiedText === null ? Number.NaN : Date.parse(modifiedText);
  return {
    ...(Number.isSafeInteger(size) && size >= 0 ? { size } : {}),
    ...(Number.isFinite(lastModified) ? { lastModified } : {}),
  };
}

function parseS3Location(resource: string): S3Location {
  const match = /^s3:\/\/([^/]+)(?:\/(.*))?$/i.exec(resource);
  if (!match || !match[1]) {
    throw badRequest(`ES|QL S3 dataset resource [${resource}] must be an s3://bucket/key URI`);
  }
  const bucket = match[1].toLowerCase();
  if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket)
    || bucket.includes("*") || bucket.includes("?") || bucket.endsWith(".mrap") || bucket.endsWith("--x-s3")) {
    throw badRequest("ES|QL S3 dataset resource uses an unsupported bucket identifier");
  }
  let key = match[2] ?? "";
  try { key = decodeURIComponent(key); } catch { throw badRequest("ES|QL S3 dataset resource contains invalid URL escaping"); }
  return { bucket, key };
}

function splitResourceList(resource: string): string[] {
  const values: string[] = [];
  let depth = 0;
  let start = 0;
  for (let position = 0; position < resource.length; position += 1) {
    if (resource[position] === "{") depth += 1;
    else if (resource[position] === "}") depth = Math.max(0, depth - 1);
    else if (resource[position] === "," && depth === 0) {
      const item = resource.slice(start, position).trim();
      if (item) values.push(item);
      start = position + 1;
    }
  }
  const last = resource.slice(start).trim();
  if (last) values.push(last);
  if (values.length === 0) throw badRequest("ES|QL S3 dataset [resource] must include at least one object path");
  return values;
}

function globExpression(pattern: string): RegExp {
  let expression = "^";
  for (let position = 0; position < pattern.length; position += 1) {
    const character = pattern[position]!;
    if (character === "*") {
      if (pattern[position + 1] === "*") {
        position += 1;
        if (pattern[position + 1] === "/") {
          position += 1;
          expression += "(?:.*/)?";
        } else expression += ".*";
      } else expression += "[^/]*";
    } else if (character === "?") expression += "[^/]";
    else if (character === "[") {
      const end = pattern.indexOf("]", position + 1);
      if (end < 0 || pattern.slice(position + 1, end).includes("/")) throw badRequest(`ES|QL S3 resource pattern [${pattern}] has an invalid character class`);
      let group = pattern.slice(position + 1, end);
      if (group.startsWith("!") || group.startsWith("^")) group = `^${group.slice(1)}`;
      expression += `[${group.replaceAll("\\", "\\\\")}]`;
      position = end;
    } else if (character === "{") {
      const end = pattern.indexOf("}", position + 1);
      if (end < 0) throw badRequest(`ES|QL S3 resource pattern [${pattern}] has an unterminated brace group`);
      const content = pattern.slice(position + 1, end);
      const alternatives = content.split(",");
      if (alternatives.length > 1) {
        expression += `(?:${alternatives.map((alternative) => globExpression(alternative).source.slice(1, -1)).join("|")})`;
      } else {
        const range = /^(\d+)\.\.(\d+)$/.exec(content);
        if (!range) expression += escapeRegex(character) + escapeRegex(content) + escapeRegex("}");
        else {
          const first = Number(range[1]);
          const last = Number(range[2]);
          if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || Math.abs(last - first) > 1023) {
            throw badRequest(`ES|QL S3 numeric resource range [${content}] exceeds 1024 values`);
          }
          const width = Math.max(range[1]!.length, range[2]!.length);
          const padded = range[1]!.length > 1 && range[1]!.startsWith("0") || range[2]!.length > 1 && range[2]!.startsWith("0");
          const alternatives = Array.from({ length: Math.abs(last - first) + 1 }, (_, offset) => String(first + Math.sign(last - first || 1) * offset))
            .map((number) => padded ? number.padStart(width, "0") : number);
          expression += `(?:${alternatives.map(escapeRegex).join("|")})`;
        }
      }
      position = end;
    } else expression += escapeRegex(character);
  }
  expression += "$";
  return new RegExp(expression);
}

function escapeRegex(value: string): string {
  return value.replace(/[|\\{}()[\]^$+?.]/g, "\\$&");
}

function resourceListingPrefix(keyPattern: string): string {
  const wildcardPosition = /[*?[{]/.exec(keyPattern)?.index;
  if (wildcardPosition === undefined) return keyPattern;
  const slash = keyPattern.lastIndexOf("/", wildcardPosition);
  return slash < 0 ? "" : keyPattern.slice(0, slash + 1);
}

function isExcluded(key: string, listingPrefix: string, exclusions: string[]): boolean {
  const relative = key.startsWith(listingPrefix) ? key.slice(listingPrefix.length) : key;
  return exclusions.some((pattern) => {
    try { return globExpression(pattern).test(relative); } catch { return false; }
  });
}

function elements(document: XmlDocument | XmlElement, name: string): XmlElement[] {
  return Array.from(document.getElementsByTagName(name));
}

async function listObjects(
  endpoint: URL,
  region: string,
  credentials: S3Credentials | undefined,
  bucket: string,
  keyPattern: string,
  style: "path" | "virtual_hosted",
  exclusions: string[],
): Promise<ListedObject[]> {
  const listingPrefix = resourceListingPrefix(keyPattern);
  const matcher = globExpression(keyPattern);
  const objects: ListedObject[] = [];
  let continuationToken: string | undefined;
  let listed = 0;
  do {
    const query = { "list-type": "2", prefix: listingPrefix, ...(continuationToken ? { "continuation-token": continuationToken } : {}) };
    const bytes = await requestS3(buildS3Url(endpoint, bucket, undefined, style, query), region, credentials);
    let document: XmlDocument;
    try { document = new DOMParser().parseFromString(bytes.toString("utf8"), "application/xml"); }
    catch { throw errorResponse("S3 returned an invalid object listing response"); }
    const parseErrors = elements(document, "parsererror");
    if (parseErrors.length > 0) throw errorResponse("S3 returned an invalid object listing response");
    const errorCode = elements(document, "Code")[0]?.textContent?.trim();
    if (errorCode) throw errorResponse(`S3 object listing failed with [${errorCode}]`);
    const keys = elements(document, "Contents").map((entry) => ({
      key: elements(entry, "Key")[0]?.textContent ?? "",
      size: Number(elements(entry, "Size")[0]?.textContent ?? 0),
      ...(Number.isFinite(Date.parse(elements(entry, "LastModified")[0]?.textContent ?? ""))
        ? { lastModified: Date.parse(elements(entry, "LastModified")[0]!.textContent ?? "") }
        : {}),
    }));
    listed += keys.length;
    if (listed > MAX_LISTED_OBJECTS) throw errorResponse(`S3 object listing exceeded the ${MAX_LISTED_OBJECTS} object limit`, 413);
    for (const object of keys) {
      if (matcher.test(object.key) && !isExcluded(object.key, listingPrefix, exclusions)) objects.push(object);
    }
    const truncated = elements(document, "IsTruncated")[0]?.textContent?.trim() === "true";
    continuationToken = truncated ? elements(document, "NextContinuationToken")[0]?.textContent ?? undefined : undefined;
    if (truncated && !continuationToken) throw errorResponse("S3 object listing omitted its continuation token");
  } while (continuationToken);
  return objects;
}

function objectFormat(key: string): string | undefined {
  const withoutCompression = key.replace(/\.(?:gz|gzip|zst|zstd)$/i, "");
  const extension = withoutCompression.split(".").at(-1)?.toLowerCase();
  if (["ndjson", "jsonl", "json"].includes(extension ?? "")) return "ndjson";
  if (extension === "csv") return "csv";
  if (extension === "tsv") return "tsv";
  if (extension === "parquet" || extension === "parq") return "parquet";
  return undefined;
}

function decompressObject(bytes: Buffer, key: string): Buffer {
  try {
    const normalizedKey = key.toLowerCase();
    if (normalizedKey.endsWith(".gz") || normalizedKey.endsWith(".gzip") || (bytes[0] === 0x1f && bytes[1] === 0x8b)) {
      return gunzipSync(bytes, { maxOutputLength: MAX_OBJECT_BYTES });
    }
    if (normalizedKey.endsWith(".zst") || normalizedKey.endsWith(".zstd") || bytes.subarray(0, 4).equals(Buffer.from([0x28, 0xb5, 0x2f, 0xfd]))) {
      return zstdDecompressSync(bytes, { maxOutputLength: MAX_OBJECT_BYTES });
    }
    return bytes;
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw errorResponse(`S3 object [${key}] could not be decompressed: ${error instanceof Error ? error.message : String(error)}`, 400);
  }
}

function flattenObject(value: Record<string, unknown>, prefix = "", target: Record<string, unknown> = {}): Record<string, unknown> {
  for (const [name, entry] of Object.entries(value)) {
    const field = prefix ? `${prefix}.${name}` : name;
    if (isRecord(entry)) flattenObject(entry, field, target);
    else target[field] = entry;
  }
  return target;
}

function hasDuplicateJsonKeys(text: string): boolean {
  let position = 0;
  const skipWhitespace = (): void => {
    while (/\s/.test(text[position] ?? "")) position += 1;
  };
  const parseString = (): string => {
    const start = position;
    position += 1;
    while (position < text.length) {
      const character = text[position++]!;
      if (character === "\\") position += 1;
      else if (character === '"') break;
    }
    return JSON.parse(text.slice(start, position)) as string;
  };
  const parseObject = (): boolean => {
    position += 1;
    skipWhitespace();
    if (text[position] === "}") {
      position += 1;
      return false;
    }
    const keys = new Set<string>();
    while (position < text.length) {
      skipWhitespace();
      const key = parseString();
      if (keys.has(key)) return true;
      keys.add(key);
      skipWhitespace();
      position += 1;
      if (parseValue()) return true;
      skipWhitespace();
      if (text[position] === ",") position += 1;
      else {
        position += 1;
        return false;
      }
    }
    return false;
  };
  const parseArray = (): boolean => {
    position += 1;
    skipWhitespace();
    if (text[position] === "]") {
      position += 1;
      return false;
    }
    while (position < text.length) {
      if (parseValue()) return true;
      skipWhitespace();
      if (text[position] === ",") position += 1;
      else {
        position += 1;
        return false;
      }
    }
    return false;
  };
  const parseValue = (): boolean => {
    skipWhitespace();
    if (text[position] === "{") return parseObject();
    if (text[position] === "[") return parseArray();
    if (text[position] === '"') {
      parseString();
      return false;
    }
    while (position < text.length && !/[\s,[\]{}]/.test(text[position]!)) position += 1;
    return false;
  };
  try {
    return parseValue();
  } catch {
    return false;
  }
}

function parseNdjson(text: string, key: string): ParsedEsqlFederationRows {
  const rows: Array<Record<string, unknown>> = [];
  let malformedRows = 0;
  let recordCount = 0;
  let firstMalformedMessage: string | undefined;
  for (const [lineIndex, line] of text.split(/\r?\n/).entries()) {
    if (!line.trim()) continue;
    recordCount += 1;
    let value: unknown;
    try { value = JSON.parse(line) as unknown; }
    catch {
      malformedRows += 1;
      firstMalformedMessage ??= `S3 object [${key}] contains invalid NDJSON on line ${lineIndex + 1}`;
      continue;
    }
    if (hasDuplicateJsonKeys(line)) {
      malformedRows += 1;
      firstMalformedMessage ??= `S3 object [${key}] contains duplicate JSON keys on line ${lineIndex + 1}`;
      continue;
    }
    if (!isRecord(value)) {
      malformedRows += 1;
      firstMalformedMessage ??= `S3 object [${key}] NDJSON rows must be JSON objects`;
      continue;
    }
    rows.push(flattenObject(value));
  }
  return { rows, malformedRows, recordCount, ...(firstMalformedMessage ? { firstMalformedMessage } : {}) };
}

function decodeEscapedDelimitedValue(value: string, escape: string): string | null {
  if (value === `${escape}N`) return null;
  let decoded = "";
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (character !== escape || position + 1 >= value.length) {
      decoded += character;
      continue;
    }
    const next = value[++position]!;
    decoded += next === "t" ? "\t" : next === "n" ? "\n" : next === "r" ? "\r"
      : next === "0" ? "\0" : next === "b" ? "\b" : next === "f" ? "\f" : next;
  }
  return decoded;
}

function normalizeDelimitedScalar(value: string, settings: EsqlFederationCsvSettings): unknown {
  let normalized = !settings.quote && settings.escape
    ? decodeEscapedDelimitedValue(value, settings.escape)
    : value;
  if (normalized === null) return null;
  if (settings.trimSpaces) normalized = normalized.replace(/^[\t\n\v\f\r ]+|[\t\n\v\f\r ]+$/g, "");
  if (settings.nullValue !== undefined && normalized === settings.nullValue) return null;
  return normalized;
}

function parseBracketedDelimitedValues(value: string, settings: EsqlFederationCsvSettings, key: string): unknown[] | undefined {
  const candidate = value.trim();
  if (settings.multiValueSyntax !== "brackets" || !candidate.startsWith("[") || !candidate.endsWith("]")) return undefined;
  const content = candidate.slice(1, -1);
  if (content.length === 0) return [];
  const values: unknown[] = [];
  let field = "";
  let inQuote = false;
  const acceptValue = (): void => {
    values.push(normalizeDelimitedScalar(field, settings));
    field = "";
  };
  for (let position = 0; position < content.length; position += 1) {
    const character = content[position]!;
    if (settings.quote && inQuote && settings.escape && character === settings.escape && position + 1 < content.length) {
      field += quotedEscapeCharacter(content[++position]!);
    } else if (settings.quote && character === settings.quote) {
      if (inQuote && content[position + 1] === settings.quote) {
        field += settings.quote;
        position += 1;
      } else if (inQuote) inQuote = false;
      else if (field.trim().length === 0) inQuote = true;
      else field += character;
    } else if (!inQuote && character === settings.delimiter) acceptValue();
    else field += character;
  }
  if (inQuote) throw errorResponse(`S3 object [${key}] has an unclosed quote in a bracketed multi-value`, 400);
  acceptValue();
  return values;
}

function normalizeDelimitedField(value: string, settings: EsqlFederationCsvSettings, key: string): unknown {
  const values = parseBracketedDelimitedValues(value, settings, key);
  return values ?? normalizeDelimitedScalar(value, settings);
}

function quotedEscapeCharacter(value: string): string {
  return value === "t" ? "\t" : value === "n" ? "\n" : value === "r" ? "\r" : value === "0" ? "\0" : value;
}

function decodedFieldByteLength(value: string, encoding: string): number {
  if (encoding.startsWith("utf-16")) return value.length * 2;
  if (/^(?:windows-\d+|iso-8859-\d+|us-ascii|koi8-[ru]|ibm\d+)$/.test(encoding)) return [...value].length;
  if (/^(?:shift_jis|windows-31j|gbk|gb18030|big5|euc-kr|euc-jp)$/.test(encoding)) {
    return [...value].reduce((bytes, character) => bytes + (character.codePointAt(0)! <= 0x7f ? 1 : 2), 0);
  }
  if (Buffer.isEncoding(encoding)) return Buffer.byteLength(value, encoding as BufferEncoding);
  return Buffer.byteLength(value, "utf8");
}

function parseDelimited(text: string, settings: EsqlFederationCsvSettings, key: string): ParsedEsqlDelimitedRows {
  const rows: string[][] = [];
  const rowLineNumbers: number[] = [];
  let row: string[] = [];
  let field = "";
  let lineNumber = 1;
  let recordStartLine = 1;
  const encoding = new TextDecoder(settings.encoding).encoding;
  const completeField = (): string => {
    if (settings.maxFieldSize > 0 && decodedFieldByteLength(field, encoding) > settings.maxFieldSize) {
      throw errorResponse(`S3 object [${key}] has a field larger than [max_field_size] [${settings.maxFieldSize}] bytes`, 400);
    }
    const completed = field;
    field = "";
    return completed;
  };
  let inQuote = false;
  let bracketDepth = 0;
  let lineStart = true;
  let remainingSkipRows = settings.skipRows;
  let recordCount = 0;
  let malformedRows = 0;
  let firstMalformedMessage: string | undefined;
  const acceptRecord = (): void => {
    const completedField = completeField();
    if (remainingSkipRows > 0) remainingSkipRows -= 1;
    else {
      row.push(completedField);
      rows.push(row);
      rowLineNumbers.push(recordStartLine);
      recordCount += 1;
    }
    row = [];
    field = "";
    bracketDepth = 0;
  };
  for (let position = 0; position < text.length; position += 1) {
    if (lineStart && !inQuote && row.length === 0 && field.length === 0) {
      let lineEnd = position;
      while (lineEnd < text.length && text[lineEnd] !== "\n" && text[lineEnd] !== "\r") lineEnd += 1;
      const content = text.slice(position, lineEnd);
      const trimmed = content.trim();
      if (trimmed.length === 0 || (settings.comment.length > 0 && trimmed.startsWith(settings.comment))) {
        if (lineEnd < text.length) {
          lineNumber += 1;
          recordStartLine = lineNumber;
        }
        position = lineEnd;
        if (text[position] === "\r" && text[position + 1] === "\n") position += 1;
        lineStart = true;
        continue;
      }
    }
    const character = text[position]!;
    if (settings.quote && inQuote && settings.escape && character === settings.escape && position + 1 < text.length) {
      const next = text[position + 1]!;
      if (next === "\n" || next === "\r") {
        if (!settings.multilineFields) {
          throw errorResponse(`S3 object [${key}] contains a multiline field while [multiline_fields] is false`, 400);
        }
        field += "\n";
        if (next === "\r" && text[position + 2] === "\n") position += 1;
        position += 1;
        lineNumber += 1;
        lineStart = true;
        continue;
      }
      field += quotedEscapeCharacter(next);
      position += 1;
      lineStart = false;
    } else if (!settings.quote && settings.escape && character === settings.escape && position + 1 < text.length) {
      field += character + text[position + 1]!;
      position += 1;
      lineStart = false;
    } else if (settings.quote && character === settings.quote) {
      if (inQuote && text[position + 1] === settings.quote) {
        field += settings.quote;
        position += 1;
      } else if (inQuote) inQuote = false;
      else if (field.trim().length === 0) inQuote = true;
      else field += character;
      lineStart = false;
    } else if (!inQuote && settings.multiValueSyntax === "brackets" && character === "["
      && (bracketDepth > 0 || field.trim().length === 0)) {
      bracketDepth += 1;
      field += character;
      lineStart = false;
    } else if (!inQuote && settings.multiValueSyntax === "brackets" && character === "]" && bracketDepth > 0) {
      bracketDepth -= 1;
      field += character;
      lineStart = false;
    } else if (!inQuote && bracketDepth === 0 && character === settings.delimiter) {
      row.push(completeField());
      lineStart = false;
    } else if (!inQuote && bracketDepth === 0 && (character === "\n" || character === "\r")) {
      if (character === "\r" && text[position + 1] === "\n") position += 1;
      acceptRecord();
      lineNumber += 1;
      recordStartLine = lineNumber;
      lineStart = true;
    } else if ((inQuote || bracketDepth > 0) && (character === "\n" || character === "\r")) {
      if (!settings.multilineFields) {
        throw errorResponse(`S3 object [${key}] contains a multiline field while [multiline_fields] is false`, 400);
      }
      field += "\n";
      if (character === "\r" && text[position + 1] === "\n") position += 1;
      lineNumber += 1;
      lineStart = true;
    } else {
      field += character;
      lineStart = false;
    }
  }
  if (inQuote || bracketDepth > 0) {
    if (remainingSkipRows > 0) remainingSkipRows -= 1;
    else {
      malformedRows += 1;
      recordCount += 1;
      firstMalformedMessage = inQuote
        ? `S3 object [${key}] has an unclosed quoted field`
        : `S3 object [${key}] has an unclosed bracketed multi-value`;
    }
  } else if (field.length > 0 || row.length > 0 || (!lineStart && text.length > 0)) {
    acceptRecord();
  }
  return { rows, rowLineNumbers, malformedRows, recordCount, ...(firstMalformedMessage ? { firstMalformedMessage } : {}) };
}

function hasValidEsqlFederationCalendarDate(value: string): boolean {
  const match = /^(\d{4})-(\d{2})-(\d{2})(?=$|[Tt ])/.exec(value);
  if (!match) return true;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return false;
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  return date.getUTCFullYear() === year && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
}

function scalarType(value: unknown): string {
  if (typeof value === "bigint") return "long";
  if (value instanceof Date) return "date";
  if (typeof value === "boolean") return "boolean";
  if (typeof value === "number") return Number.isInteger(value) ? (Math.abs(value) <= 2_147_483_647 ? "integer" : "long") : "double";
  const numericText = typeof value === "string" ? value.trim() : undefined;
  if (numericText !== undefined && ESQL_FEDERATION_SPECIAL_DOUBLE.test(numericText)) return "double";
  if (numericText !== undefined && ESQL_FEDERATION_DECIMAL_NUMBER.test(numericText) && Number.isFinite(Number(numericText))) {
    const number = Number(numericText);
    return Number.isInteger(number) ? (Math.abs(number) <= 2_147_483_647 ? "integer" : "long") : "double";
  }
  if (typeof value === "string" && /^(?:true|false)$/i.test(value)) return "boolean";
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}(?:[T ]|$)/.test(value)
    && hasValidEsqlFederationCalendarDate(value) && Number.isFinite(Date.parse(value))) return "date";
  return "keyword";
}

function mergeTypes(left: string | undefined, right: string): string {
  if (left === undefined || left === right) return right;
  if (["integer", "long", "double"].includes(left) && ["integer", "long", "double"].includes(right)) {
    return left === "double" || right === "double" ? "double" : left === "long" || right === "long" ? "long" : "integer";
  }
  return "keyword";
}

function inferColumns(rows: Array<Record<string, unknown>>, datetimeFormat?: string): EsqlFederationColumn[] {
  const fieldTypes = new Map<string, string>();
  for (const row of rows) {
    for (const [name, value] of Object.entries(row)) {
      if (value === null || value === undefined) continue;
      const scalarValue = Array.isArray(value) ? value[0] : value;
      const inferredType = scalarValue !== undefined && scalarValue !== null && datetimeFormat !== undefined
        && castEsqlFederationDate(scalarValue, "date", datetimeFormat).valid
        ? "date"
        : scalarType(scalarValue);
      fieldTypes.set(name, mergeTypes(fieldTypes.get(name), inferredType));
    }
  }
  return [...fieldTypes].map(([name, type]) => ({ name, type }));
}

function parseDelimitedRows(
  text: string,
  format: "csv" | "tsv",
  settings: Record<string, unknown>,
  key: string,
  schemaSampleSize: number,
  schemaMaxFields?: number,
  warnings?: Set<string>,
  paddedRowWarnings?: EsqlFederationPaddedRowWarnings,
): ParsedEsqlFederationFile {
  const csv = parseEsqlFederationCsvSettings(settings, format);
  const data = parseDelimited(text, csv, key);
  const headerRow = csv.headerRow ? data.rows.shift() : undefined;
  if (headerRow) data.rowLineNumbers.shift();
  const header = headerRow?.map((name) => name.trim());
  const recordCount = Math.max(0, data.recordCount - (headerRow ? 1 : 0));
  if (csv.headerRow && (!header || header.some((name) => name.length === 0))) {
    return {
      columns: [], rows: [], malformedRows: data.malformedRows, recordCount,
      ...(data.firstMalformedMessage ? { firstMalformedMessage: data.firstMalformedMessage } : {}),
    };
  }
  if (header && new Set(header).size !== header.length) throw errorResponse(`S3 object [${key}] has duplicate column names in its header`, 400);
  const sampledWidth = header?.length ?? data.rows.slice(0, schemaSampleSize).reduce((width, values) => Math.max(width, values.length), 0);
  if (schemaMaxFields !== undefined && sampledWidth > schemaMaxFields) {
    throw badRequest(`S3 object [${key}] has [${sampledWidth}] columns, exceeding [schema_max_fields] [${schemaMaxFields}]`);
  }
  const names = header ?? Array.from({ length: sampledWidth }, (_, index) => `${csv.columnPrefix}${index}`);
  const rows: Array<Record<string, unknown>> = [];
  let malformedRows = data.malformedRows;
  let firstMalformedMessage = data.firstMalformedMessage;
  for (const [rowIndex, values] of data.rows.entries()) {
    const rowNumber = data.rowLineNumbers[rowIndex] ?? rowIndex + (header === undefined ? 1 : 2);
    const isShortHeaderRow = header !== undefined && values.length < names.length;
    if ((header !== undefined && values.length !== names.length && !(csv.padShortRows && isShortHeaderRow))
      || (header === undefined && values.length > sampledWidth)) {
      malformedRows += 1;
      firstMalformedMessage ??= header === undefined
        ? `S3 object [${key}] row [${rowNumber}] has [${values.length}] fields, more than the inferred schema width [${sampledWidth}]`
        : `S3 object [${key}] row [${rowNumber}] has [${values.length}] fields, but the header has [${names.length}] fields`;
      continue;
    }
    if (csv.padShortRows && isShortHeaderRow && warnings && paddedRowWarnings) {
      if (paddedRowWarnings.reportedRows < MAX_PADDED_ROW_WARNINGS) {
        warnings.add(`S3 object [${key}] row [${rowNumber}] has [${values.length}] fields, fewer than the header's [${names.length}] fields, and missing trailing fields were read as null`);
        paddedRowWarnings.reportedRows += 1;
      } else if (!paddedRowWarnings.suppressionReported) {
        warnings.add(`Further [pad_short_rows] warnings were suppressed after [${MAX_PADDED_ROW_WARNINGS}] padded rows`);
        paddedRowWarnings.suppressionReported = true;
      }
    }
    const row: Record<string, unknown> = {};
    names.forEach((name, index) => { row[name] = index >= values.length ? null : normalizeDelimitedField(values[index]!, csv, key); });
    if (warnings && Object.values(row).some((value) => value === "\\N")) {
      warnings.add("Value [\\N] is read as text; set [mode] to [escaped] to read it as null");
    }
    rows.push(row);
  }
  const inferenceRows = rows.slice(0, schemaSampleSize).map((row) => Object.fromEntries(
    Object.entries(row).map(([name, value]) => [name, typeof value === "string" ? value.trim() : value]),
  ));
  const inferredTypes = new Map(inferColumns(inferenceRows, csv.datetimeFormat).map(({ name, type }) => [name, type]));
  const columns = names.map((name) => ({ name, type: inferredTypes.get(name) ?? "keyword" }));
  return {
    columns, rows, malformedRows, recordCount,
    ...(firstMalformedMessage ? { firstMalformedMessage } : {}),
  };
}

type ParquetNode = ParquetFileLayout["tree"];
type ParquetTimeUnit = "days" | "micros" | "nanos";

function parquetTimestamp(value: bigint, unit: "micros" | "nanos"): string {
  // The reader expands millisecond timestamps to microseconds. BigInt division
  // truncates toward zero, so move negative fractions into the preceding millisecond.
  const scale = unit === "nanos" ? 1_000_000n : 1_000n;
  const remainder = (value % scale + scale) % scale;
  const iso = new Date(Number((value - remainder) / scale)).toISOString();
  if (remainder === 0n) return iso;
  return iso.slice(0, -1) + remainder.toString().padStart(unit === "nanos" ? 6 : 3, "0") + "Z";
}

function normalizeParquetValue(value: unknown, units: ReadonlyMap<string, ParquetTimeUnit>, path = ""): unknown {
  if (typeof value === "bigint") {
    const unit = units.get(path);
    if (unit === "micros" || unit === "nanos") return parquetTimestamp(value, unit);
    return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
  }
  if (typeof value === "number" && units.get(path) === "days") return new Date(value * 86_400_000).toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString("base64");
  if (Array.isArray(value)) return value.map((entry) => normalizeParquetValue(entry, units, path));
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [
      key, normalizeParquetValue(entry, units, path ? `${path}.${key}` : key),
    ]));
  }
  return value;
}

function parquetSchemaColumns(root: ParquetNode) {
  const columns: EsqlFederationColumn[] = [];
  const units = new Map<string, ParquetTimeUnit>();
  const visit = (node: ParquetNode, name = node.path.join(".")): void => {
    const element = node.element;
    const logical = element.logical_type;
    const annotation = logical?.type ?? element.converted_type;
    if (annotation === "LIST") {
      // Primitive lists decode as an array at the field name, with no wrapper keys.
      const repeated = node.children[0];
      const item = repeated?.element.type ? repeated : repeated?.children[0];
      if (item?.element.type && (item === repeated || repeated?.children.length === 1)) {
        visit(item, name);
        return;
      }
    }
    if (node.children.length > 0) {
      for (const child of node.children) visit(child);
      return;
    }
    let type = "keyword";
    if (annotation === "DATE") {
      units.set(name, "days");
      type = "date";
    } else if (annotation === "TIMESTAMP" || annotation === "TIMESTAMP_MILLIS" || annotation === "TIMESTAMP_MICROS" || element.type === "INT96") {
      units.set(name, logical?.type === "TIMESTAMP" && logical.unit === "NANOS" ? "nanos" : "micros");
      type = "date";
    } else if (logical?.type === "INTEGER") {
      type = logical.bitWidth > 32 ? "long" : "integer";
    } else if (annotation === "DECIMAL" || element.type === "FLOAT" || element.type === "DOUBLE") {
      type = "double";
    } else if (element.type === "BOOLEAN") type = "boolean";
    else if (element.type === "INT64") type = "long";
    else if (element.type === "INT32") type = "integer";
    columns.push({ name, type });
  };
  for (const child of root.children) visit(child);
  return { columns, units };
}

function enforceEsqlFederationSchemaLimit(columns: EsqlFederationColumn[], key: string, maxFields?: number): void {
  if (maxFields !== undefined && columns.length > maxFields) {
    throw badRequest(`S3 object [${key}] has [${columns.length}] columns, exceeding [schema_max_fields] [${maxFields}]`);
  }
}

async function parseParquetObject(bytes: Buffer, maxRows: number, key: string, schemaMaxFields?: number): Promise<ParsedEsqlFederationFile> {
  let schema: ReturnType<typeof parquetSchemaColumns>;
  try {
    schema = parquetSchemaColumns((await readParquetLayout(bytes)).tree);
    enforceEsqlFederationSchemaLimit(schema.columns, key, schemaMaxFields);
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw errorResponse(`S3 object [${key}] schema could not be read from Parquet: ${error instanceof Error ? error.message : String(error)}`, 400);
  }
  try {
    const objects = await readParquet(bytes, { limit: maxRows });
    const rows = objects.map((row) => flattenObject(normalizeParquetValue(row, schema.units) as Record<string, unknown>));
    return { columns: schema.columns, rows, malformedRows: 0, recordCount: rows.length };
  } catch (error) {
    throw errorResponse(`S3 object [${key}] could not be read as Parquet: ${error instanceof Error ? error.message : String(error)}`, 400);
  }
}

function parseTextObject(
  text: string,
  format: string,
  settings: Record<string, unknown>,
  key: string,
  schemaSampleSize: number,
  schemaMaxFields?: number,
  warnings?: Set<string>,
  paddedRowWarnings?: EsqlFederationPaddedRowWarnings,
): ParsedEsqlFederationFile {
  if (format === "ndjson") {
    const parsed = parseNdjson(text, key);
    const columns = inferColumns(parsed.rows.slice(0, schemaSampleSize));
    enforceEsqlFederationSchemaLimit(columns, key, schemaMaxFields);
    return { ...parsed, columns };
  }
  if (format === "csv" || format === "tsv") {
    return parseDelimitedRows(text, format, settings, key, schemaSampleSize, schemaMaxFields, warnings, paddedRowWarnings);
  }
  throw badRequest(`ES|QL S3 dataset format [${format}] is not supported`);
}

function inferFormat(datasetSettings: Record<string, unknown>, objects: ListedObject[]): string {
  const configured = datasetSettings.format;
  if (configured !== undefined && typeof configured !== "string") throw badRequest("ES|QL dataset [format] must be a string");
  if (configured && configured !== "auto") {
    if (!["ndjson", "csv", "tsv", "parquet"].includes(configured)) throw badRequest(`ES|QL dataset format [${configured}] is not supported`);
    for (const object of objects) {
      const detected = objectFormat(object.key);
      if (detected !== undefined && detected !== configured) {
        throw badRequest(`S3 object [${object.key}] has format [${detected}] which conflicts with dataset format [${configured}]`);
      }
    }
    return configured;
  }
  const formats = new Set(objects.map((object) => objectFormat(object.key)).filter((format): format is string => format !== undefined));
  if (formats.size !== 1) throw badRequest("ES|QL dataset [format] must be set when its resource does not identify exactly one file format");
  return [...formats][0]!;
}

function schemaOrderGroups<T extends { object: ListedObject }>(
  groups: T[],
  ordering: EsqlFederationFileOrdering,
): T[] {
  if (ordering.sortBy === "list") return ordering.order === "desc" ? [...groups].reverse() : [...groups];
  return [...groups].sort((left, right) => {
    if (ordering.sortBy === "name") {
      const comparison = Buffer.compare(Buffer.from(left.object.key), Buffer.from(right.object.key));
      return ordering.order === "desc" ? -comparison : comparison;
    }
    const leftTime = left.object.lastModified ?? Number.NEGATIVE_INFINITY;
    const rightTime = right.object.lastModified ?? Number.NEGATIVE_INFINITY;
    if (leftTime !== rightTime) {
      const comparison = leftTime < rightTime ? -1 : 1;
      return ordering.order === "desc" ? -comparison : comparison;
    }
    return Buffer.compare(Buffer.from(left.object.key), Buffer.from(right.object.key));
  });
}

function schemaSampleSize(settings: Record<string, unknown>, format: string, resolution: EsqlFederationSchemaResolution, fileCount: number): number {
  const configured = settings.schema_sample_size;
  if (configured !== undefined && (!Number.isSafeInteger(configured) || Number(configured) < 1 || Number(configured) > 40_000)) {
    throw badRequest("ES|QL dataset [schema_sample_size] must be an integer from [1] through [40000]");
  }
  if (format === "parquet") {
    if (configured !== undefined) throw badRequest("ES|QL dataset [schema_sample_size] applies to [ndjson], [csv], and [tsv] formats");
    return 0;
  }
  const total = configured === undefined ? (format === "ndjson" ? 20_000 : 40_000) : Number(configured);
  if (resolution === "first_file_wins" || fileCount <= 1) return total;
  const sampleBuckets = 2 ** Math.ceil(Math.log2(fileCount));
  return Math.max(Math.min(total, 100), Math.ceil(total / sampleBuckets));
}

function resolveEsqlFederationSchema(
  datasetName: string,
  resolution: EsqlFederationSchemaResolution,
  files: Array<{ group: { object: ListedObject }; columns: EsqlFederationColumn[] }>,
): EsqlFederationColumn[] {
  const first = files[0];
  if (!first) return [];
  if (resolution === "first_file_wins") return first.columns.map((column) => ({ ...column }));
  if (resolution === "strict") {
    const firstTypes = new Map(first.columns.map(({ name, type }) => [name, type]));
    for (const file of files.slice(1)) {
      const types = new Map(file.columns.map(({ name, type }) => [name, type]));
      const same = types.size === firstTypes.size && [...firstTypes].every(([name, type]) => types.get(name) === type);
      if (!same) {
        throw badRequest(`ES|QL dataset [${datasetName}] file [${file.group.object.key}] has a schema that differs from [strict] schema resolution`);
      }
    }
    return first.columns.map((column) => ({ ...column }));
  }
  const types = new Map<string, string>();
  for (const file of files) {
    for (const column of file.columns) types.set(column.name, mergeTypes(types.get(column.name), column.type));
  }
  return [...types].map(([name, type]) => ({ name, type }));
}

function escapeEsqlRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function parseEsqlFederationDatePattern(
  value: string,
  pattern: string,
): { milliseconds: number; nanoRemainder: number } | undefined {
  const fields: Record<string, number> = {};
  const tokens: Array<{ value: string; kind: "field" | "literal" }> = [];
  for (let position = 0; position < pattern.length;) {
    const character = pattern[position]!;
    if (character === "'") {
      position += 1;
      let literal = "";
      while (position < pattern.length) {
        if (pattern[position] === "'" && pattern[position + 1] === "'") {
          literal += "'";
          position += 2;
        } else if (pattern[position] === "'") {
          position += 1;
          break;
        } else {
          literal += pattern[position]!;
          position += 1;
        }
      }
      tokens.push({ value: literal, kind: "literal" });
      continue;
    }
    if (/[yMdHhKkmsSaZXx]/.test(character)) {
      let end = position + 1;
      while (pattern[end] === character) end += 1;
      tokens.push({ value: pattern.slice(position, end), kind: "field" });
      position = end;
      continue;
    }
    tokens.push({ value: character, kind: "literal" });
    position += 1;
  }

  let expression = "^";
  let captureIndex = 0;
  const captures: Array<{ token: string; index: number }> = [];
  for (const token of tokens) {
    if (token.kind === "literal") {
      expression += escapeEsqlRegex(token.value);
      continue;
    }
    const symbol = token.value[0]!;
    const width = token.value.length;
    if (symbol === "y") expression += width === 2 ? "(\\d{2})" : "(\\d{1,4})";
    else if (symbol === "M" && width >= 3) expression += "([A-Za-z]+)";
    else if (symbol === "X" || symbol === "x" || symbol === "Z") expression += "(Z|[+-]\\d{2}(?::?\\d{2})?)";
    else if (symbol === "S") expression += "(\\d{1,9})";
    else if (symbol === "a") expression += "(AM|PM|am|pm)";
    else if (/[MdHhKkms]/.test(symbol)) expression += width === 1 ? "(\\d{1,2})" : `(\\d{${width}})`;
    else return undefined;
    captureIndex += 1;
    captures.push({ token: token.value, index: captureIndex });
  }
  expression += "$";
  const match = new RegExp(expression).exec(value);
  if (!match) return undefined;

  let year = 1970;
  let month = 1;
  let day = 1;
  let hour = 0;
  let minute = 0;
  let second = 0;
  let fractionNanoseconds = 0;
  let offsetMinutes = 0;
  let meridiem: string | undefined;
  const monthNames = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
  for (const capture of captures) {
    const rawValue = match[capture.index]!;
    const symbol = capture.token[0]!;
    if (symbol === "y") {
      year = Number(rawValue);
      if (capture.token.length === 2) year += year < 70 ? 2000 : 1900;
    } else if (symbol === "M") {
      if (capture.token.length >= 3) month = monthNames.indexOf(rawValue.slice(0, 3).toLowerCase()) + 1;
      else month = Number(rawValue);
    } else if (symbol === "d") day = Number(rawValue);
    else if (symbol === "H" || symbol === "k") hour = Number(rawValue);
    else if (symbol === "h" || symbol === "K") hour = Number(rawValue);
    else if (symbol === "m") minute = Number(rawValue);
    else if (symbol === "s") second = Number(rawValue);
    else if (symbol === "S") fractionNanoseconds = Number(rawValue.padEnd(9, "0"));
    else if (symbol === "a") meridiem = rawValue.toLowerCase();
    else if (symbol === "X" || symbol === "x" || symbol === "Z") {
      if (rawValue.toUpperCase() !== "Z") {
        const sign = rawValue[0] === "-" ? -1 : 1;
        const digits = rawValue.slice(1).replace(":", "");
        offsetMinutes = sign * (Number(digits.slice(0, 2)) * 60 + Number(digits.slice(2, 4) || 0));
      }
    }
  }
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 24 || minute > 59 || second > 59) return undefined;
  if (meridiem) {
    if (hour < 1 || hour > 12) return undefined;
    hour = hour % 12 + (meridiem === "pm" ? 12 : 0);
  }
  const base = new Date(0);
  base.setUTCFullYear(year, month - 1, day);
  base.setUTCHours(hour, minute, second, 0);
  if (base.getUTCFullYear() !== year || base.getUTCMonth() !== month - 1 || base.getUTCDate() !== day) return undefined;
  const milliseconds = base.getTime() - offsetMinutes * 60_000 + Math.floor(fractionNanoseconds / 1_000_000);
  return Number.isFinite(milliseconds)
    ? { milliseconds, nanoRemainder: fractionNanoseconds % 1_000_000 }
    : undefined;
}

const ESQL_FEDERATION_DATE_FORMATS = new Set([
  "date",
  "date_optional_time",
  "date_optional_time_nanos",
  "epoch_millis",
  "epoch_second",
  "strict_date",
  "strict_date_optional_time",
  "strict_date_optional_time_nanos",
]);

function validateEsqlFederationDateFormat(format: string): void {
  const alternatives = format.split("||");
  if (alternatives.some((candidate) => candidate.length === 0)) {
    throw badRequest("ES|QL dataset [datetime_format] contains an empty date format");
  }
  for (const candidate of alternatives) {
    if (ESQL_FEDERATION_DATE_FORMATS.has(candidate)) continue;
    let quoted = false;
    let hasField = false;
    for (let position = 0; position < candidate.length;) {
      const character = candidate[position]!;
      if (character === "'") {
        if (quoted && candidate[position + 1] === "'") {
          position += 2;
          continue;
        }
        quoted = !quoted;
        position += 1;
        continue;
      }
      if (quoted || !/[A-Za-z]/.test(character)) {
        position += 1;
        continue;
      }
      let end = position + 1;
      while (candidate[end] === character) end += 1;
      const width = end - position;
      const validWidth = character === "y" ? width <= 4
        : character === "M" ? width <= 4
          : character === "S" ? width <= 9
            : ["d", "H", "h", "K", "k", "m", "s"].includes(character) ? width <= 2
              : character === "a" ? width === 1
                : ["X", "x", "Z"].includes(character) ? width <= 5
                  : false;
      if (!validWidth) {
        throw badRequest(`ES|QL dataset [datetime_format] contains an unsupported date pattern [${candidate}]`);
      }
      hasField = true;
      position = end;
    }
    if (quoted || !hasField) {
      throw badRequest(`ES|QL dataset [datetime_format] contains an invalid date pattern [${candidate}]`);
    }
  }
}

function castEsqlFederationDate(value: unknown, type: "date" | "date_nanos", format?: string): { value: unknown; valid: boolean } {
  const formats = (format ?? "strict_date_optional_time||epoch_millis").split("||");
  for (const candidate of formats) {
    if (candidate === "epoch_millis" || candidate === "epoch_second") {
      const numeric = typeof value === "number" ? value
        : typeof value === "bigint" ? Number(value)
          : typeof value === "string" && /^[+-]?\d+(?:\.\d+)?$/.test(value) ? Number(value) : Number.NaN;
      if (!Number.isFinite(numeric)) continue;
      const milliseconds = candidate === "epoch_second" ? numeric * 1_000 : numeric;
      if (type === "date") return { value: milliseconds, valid: Number.isFinite(milliseconds) };
      const nanos = BigInt(Math.trunc(milliseconds)) * 1_000_000n;
      return nanos >= 0n && nanos <= (1n << 63n) - 1n ? { value: nanos, valid: true } : { value: null, valid: false };
    }
    if (typeof value !== "string") continue;
    let parsed = parseEsqlFederationDatePattern(value, candidate);
    if (!parsed && [
      "strict_date_optional_time", "strict_date_optional_time_nanos", "date_optional_time", "date_optional_time_nanos", "strict_date", "date",
    ].includes(candidate)) {
      if (/^[+-]?\d+$/.test(value)) continue;
      if (!hasValidEsqlFederationCalendarDate(value)) continue;
      const milliseconds = Date.parse(value);
      if (Number.isFinite(milliseconds)) {
        const fraction = /[T ]\d{2}:\d{2}:\d{2}\.(\d+)(?=Z|[+-]\d{2}(?::?\d{2})?$)/i.exec(value)?.[1] ?? "";
        const nanoRemainder = fraction ? Number(fraction.padEnd(9, "0").slice(0, 9)) % 1_000_000 : 0;
        parsed = { milliseconds, nanoRemainder };
      }
    }
    if (!parsed) continue;
    if (type === "date") return { value: parsed.milliseconds, valid: true };
    const nanos = BigInt(parsed.milliseconds) * 1_000_000n + BigInt(parsed.nanoRemainder);
    return nanos >= 0n && nanos <= (1n << 63n) - 1n ? { value: nanos, valid: true } : { value: null, valid: false };
  }
  return { value: null, valid: false };
}

function castEsqlFederationValue(value: unknown, type: string, format?: string): { value: unknown; valid: boolean } {
  if (value === null || value === undefined) return { value: null, valid: true };
  if (Array.isArray(value)) {
    const values = value.map((entry) => castEsqlFederationValue(entry, type, format));
    return { value: values.map((entry) => entry.value), valid: values.every((entry) => entry.valid) };
  }
  if (type === "keyword" || type === "text") {
    if (typeof value === "string") return { value, valid: true };
    return { value: typeof value === "object" ? JSON.stringify(value) : String(value), valid: true };
  }
  if (type === "ip") {
    return typeof value === "string" && isIP(value) !== 0 ? { value, valid: true } : { value: null, valid: false };
  }
  if (type === "boolean") {
    if (typeof value === "boolean") return { value, valid: true };
    if (typeof value === "number" && value === 1) return { value: true, valid: true };
    if (typeof value === "number" && value === 0) return { value: false, valid: true };
    if (typeof value === "string" && /^true$/i.test(value)) return { value: true, valid: true };
    if (typeof value === "string" && /^false$/i.test(value)) return { value: false, valid: true };
    return { value: null, valid: false };
  }
  if (type === "integer") {
    const parsed = typeof value === "number" ? value : typeof value === "bigint" ? Number(value)
      : typeof value === "string" && /^[+-]?\d+$/.test(value) ? Number(value) : Number.NaN;
    return Number.isInteger(parsed) && parsed >= -2_147_483_648 && parsed <= 2_147_483_647
      ? { value: parsed, valid: true } : { value: null, valid: false };
  }
  if (type === "long") {
    let parsed: bigint;
    try {
      if (typeof value === "bigint") parsed = value;
      else if (typeof value === "number" && Number.isSafeInteger(value)) parsed = BigInt(value);
      else if (typeof value === "string" && /^[+-]?\d+$/.test(value)) parsed = BigInt(value);
      else return { value: null, valid: false };
    } catch {
      return { value: null, valid: false };
    }
    if (parsed < -(1n << 63n) || parsed > (1n << 63n) - 1n) return { value: null, valid: false };
    return parsed >= BigInt(Number.MIN_SAFE_INTEGER) && parsed <= BigInt(Number.MAX_SAFE_INTEGER)
      ? { value: Number(parsed), valid: true }
      : { value: parsed, valid: true };
  }
  if (type === "unsigned_long") {
    let parsed: bigint;
    try {
      if (typeof value === "bigint") parsed = value;
      else if (typeof value === "number" && Number.isSafeInteger(value)) parsed = BigInt(value);
      else if (typeof value === "string" && /^\+?\d+$/.test(value)) parsed = BigInt(value);
      else return { value: null, valid: false };
    } catch {
      return { value: null, valid: false };
    }
    if (parsed < 0n || parsed > (1n << 64n) - 1n) return { value: null, valid: false };
    return parsed <= BigInt(Number.MAX_SAFE_INTEGER)
      ? { value: Number(parsed), valid: true }
      : { value: parsed, valid: true };
  }
  if (type === "double") {
    if (typeof value === "string") {
      const normalized = value.trim();
      if (!ESQL_FEDERATION_SPECIAL_DOUBLE.test(normalized) && !ESQL_FEDERATION_DECIMAL_NUMBER.test(normalized)) {
        return { value: null, valid: false };
      }
      const parsed = Number(normalized);
      return Number.isFinite(parsed) || ESQL_FEDERATION_SPECIAL_DOUBLE.test(normalized)
        ? { value: parsed, valid: true } : { value: null, valid: false };
    }
    const parsed = typeof value === "bigint" ? Number(value) : value;
    return typeof parsed === "number" && Number.isFinite(parsed)
      ? { value: parsed, valid: true } : { value: null, valid: false };
  }
  if (type === "date") {
    if (format === undefined) {
      if (typeof value === "string" && hasValidEsqlFederationCalendarDate(value) && Number.isFinite(Date.parse(value))) {
        return { value, valid: true };
      }
      if (typeof value === "number" && Number.isFinite(value)) return { value, valid: true };
      return { value: null, valid: false };
    }
    const parsed = castEsqlFederationDate(value, type, format);
    if (!parsed.valid || typeof parsed.value !== "number") return parsed;
    const date = new Date(parsed.value);
    return Number.isFinite(date.getTime()) ? { value: date.toISOString(), valid: true } : { value: null, valid: false };
  }
  if (type === "date_nanos") return castEsqlFederationDate(value, type, format);
  return { value, valid: true };
}

function castEsqlFederationCell(
  value: unknown,
  type: string,
  format: string | undefined,
  mode: EsqlFederationErrorMode,
): { value: unknown; valid: boolean } {
  if (!Array.isArray(value)) return castEsqlFederationValue(value, type, format);
  const converted = value.map((entry) => castEsqlFederationValue(entry, type, format));
  const valid = converted.every((entry) => entry.valid);
  const values = mode === "null_field"
    ? converted.filter((entry) => entry.valid).map((entry) => entry.value)
    : converted.map((entry) => entry.value);
  return { value: mode === "null_field" && values.length === 0 ? null : values, valid };
}

function displayEsqlFederationValue(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "string") return value;
  if (typeof value === "bigint") return value.toString();
  if (Array.isArray(value)) return `[${value.map(displayEsqlFederationValue).join(", ")}]`;
  if (isRecord(value)) {
    try {
      return JSON.stringify(value) ?? String(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}

function applyEsqlFederationMappings(
  inferredColumns: EsqlFederationColumn[],
  mappings: EsqlFederationMappings | undefined,
): EsqlFederationColumn[] {
  if (!mappings) return inferredColumns;
  if (!mappings.dynamic) return mappings.properties.map(({ name, type }) => ({ name, type }));
  const mappedColumns = new Map(mappings.properties.map((column) => [column.name, column]));
  const result = inferredColumns.map((column) => mappedColumns.has(column.name)
    ? { name: column.name, type: mappedColumns.get(column.name)!.type }
    : { ...column });
  for (const column of mappings.properties) {
    if (!inferredColumns.some(({ name }) => name === column.name)) result.push({ name: column.name, type: column.type });
  }
  return result;
}

function applyEsqlFederationSchema(
  row: Record<string, unknown>,
  columns: EsqlFederationColumn[],
  group: { object: ListedObject },
  warnings: Set<string>,
  mappings: EsqlFederationMappings | undefined,
  errorMode: EsqlFederationErrorMode,
  format: string,
  datetimeFormat?: string,
): { row: Record<string, unknown>; errors: string[] } {
  const result: Record<string, unknown> = {};
  const errors: string[] = [];
  const mappedColumns = new Map(mappings?.properties.map((column) => [column.name, column]) ?? []);
  for (const column of columns) {
    const mapped = mappedColumns.get(column.name);
    const sourcePath = mapped?.path ?? column.name;
    if (mapped && !Object.hasOwn(row, sourcePath)) {
      warnings.add(`S3 object [${group.object.key}] is missing mapped column [${column.name}] at path [${sourcePath}] and returns null values for it`);
    }
    const sourceValue = row[sourcePath];
    const castSourceValue = (value: unknown): unknown => typeof value === "string" && ["csv", "tsv"].includes(format)
      && !["keyword", "text"].includes(column.type) ? value.trim() : value;
    const typedSourceValue = Array.isArray(sourceValue) ? sourceValue.map(castSourceValue) : castSourceValue(sourceValue);
    const cast = castEsqlFederationCell(typedSourceValue, column.type, mapped?.format ?? datetimeFormat, errorMode);
    if (!cast.valid) {
      const message = `Value [${displayEsqlFederationValue(typedSourceValue)}] in S3 object [${group.object.key}] could not be read as [${column.type}] for column [${column.name}]`;
      if (format === "parquet" && !mapped) {
        warnings.add(`${message} and were returned as null`);
        result[column.name] = null;
        continue;
      }
      errors.push(message);
      warnings.add(`${message} and were handled according to [error_mode] [${errorMode}]`);
    }
    result[column.name] = cast.value;
  }
  return { row: result, errors };
}

interface EsqlFederationErrorTracker {
  datasetName: string;
  settings: EsqlFederationErrorSettings;
  warnings: Set<string>;
  malformedRows: number;
  recordCount: number;
}

function recordEsqlFederationErrors(
  tracker: EsqlFederationErrorTracker,
  count: number,
  failureMessage: string,
  warning: string,
): void {
  if (count === 0) return;
  if (tracker.settings.mode === "fail_fast") throw errorResponse(failureMessage, 400);
  tracker.malformedRows += count;
  tracker.warnings.add(warning);
  if (tracker.settings.maxErrors !== undefined && tracker.malformedRows > tracker.settings.maxErrors) {
    throw badRequest(`ES|QL dataset [${tracker.datasetName}] exceeded [max_errors] [${tracker.settings.maxErrors}] with [${tracker.malformedRows}] malformed rows`);
  }
}

export async function readEsqlS3Dataset(
  datasetName: string,
  dataset: EsqlResourceDefinition,
  dataSource: EsqlResourceDefinition,
  allowedEndpointHosts: string[],
  maxRows: number,
  managedIdentityEnabled = false,
  partitionPredicate?: EsqlFederationPartitionPredicate,
  nodeSchemaMaxFields = 1_000,
  metadataFields: string[] = [],
): Promise<EsqlFederationTable> {
  if (dataSource.type !== "s3") throw badRequest(`ES|QL data source [${dataSource.name}] type [${String(dataSource.type)}] is not supported`);
  const sourceSettings = isRecord(dataSource.settings) ? dataSource.settings : {};
  const datasetSettings = isRecord(dataset.settings) ? dataset.settings : {};
  validateEsqlS3DatasetSettings(datasetSettings, dataset.mappings, dataset.resource, true);
  const partitionSampleSize = parseEsqlFederationPartitionSampleSize(datasetSettings.partition_sample_size);
  const errorSettings = parseEsqlFederationErrorSettings(datasetSettings);
  const mappings = parseEsqlFederationMappings(dataset.mappings);
  const partitionSpec = parseEsqlFederationPartitionSpec(datasetSettings.partition_spec);
  const { endpoint, region, addressingStyle } = resolveEndpoint(sourceSettings, datasetSettings, allowedEndpointHosts);
  if (addressingStyle === "virtual_hosted") {
    const endpointPort = endpoint.port || (endpoint.protocol === "https:" ? "443" : "80");
    const location = parseS3Location(String(dataset.resource ?? ""));
    const virtualHost = `${location.bucket}.${endpoint.hostname}`;
    if (!isAwsS3Host(endpoint.hostname) && !allowedEndpointHosts.some((pattern) => hostPatternMatches(pattern, virtualHost, endpointPort))) {
      throw new ApiError(403, "security_exception", `S3 virtual-host endpoint [${virtualHost}] is not permitted by [esql.external.allowed_endpoint_hosts]`);
    }
  }
  const rawResource = dataset.resource;
  if (typeof rawResource !== "string" || rawResource.trim().length === 0) throw badRequest(`ES|QL dataset [${datasetName}] requires a valid S3 [resource]`);
  const resources = splitResourceList(rawResource);
  const exclusionsValue = datasetSettings.file_exclusions;
  if (exclusionsValue !== undefined && (!Array.isArray(exclusionsValue) || exclusionsValue.some((entry) => typeof entry !== "string"))) {
    throw badRequest("ES|QL dataset [file_exclusions] must be an array of patterns");
  }
  const exclusions = (exclusionsValue as string[] | undefined) ?? DEFAULT_FILE_EXCLUSIONS;
  const credentials = await resolveCredentials(sourceSettings, managedIdentityEnabled);
  if (credentials && endpoint.protocol !== "https:" && !allowedEndpointHosts.some((pattern) => hostPatternMatches(
    pattern,
    endpoint.hostname,
    endpoint.port || "80",
  ))) {
    throw new ApiError(403, "security_exception", "S3 static credentials require HTTPS unless the HTTP endpoint is explicitly allowed");
  }
  const warnings = new Set<string>();
  if (typeof datasetSettings.mode === "string" && datasetSettings.mode.trim().toLowerCase() === "escaped"
    && typeof datasetSettings.quote === "string" && datasetSettings.quote !== ""
    && datasetSettings.quote.trim().toLowerCase() !== "none") {
    warnings.add("Setting [quote] turns off the [escaped] mode");
  }
  const objectGroups: Array<{
    location: S3Location;
    object: ListedObject;
    partitionBasePrefix: string;
    partitionValues: Record<string, string | null>;
    typedPartitionValues?: Record<string, unknown>;
  }> = [];
  for (const resource of resources) {
    const location = parseS3Location(resource);
    const hasPattern = /[*?[{]/.test(location.key);
    const prefixResource = location.key.endsWith("/");
    const partitionBasePrefix = hasPattern || prefixResource ? resourceListingPrefix(location.key) : "";
    if (!hasPattern && !prefixResource) {
      objectGroups.push({
        location,
        object: { key: location.key },
        partitionBasePrefix,
        partitionValues: surfaceEsqlFederationPartitionValues(
          partitionValuesForObject(location.key, datasetSettings, partitionBasePrefix),
          warnings,
        ),
      });
    }
    else {
      const objects = await listObjects(endpoint, region, credentials, location.bucket, location.key, addressingStyle, exclusions);
      for (const object of objects) {
        objectGroups.push({
          location,
          object,
          partitionBasePrefix,
          partitionValues: surfaceEsqlFederationPartitionValues(
            partitionValuesForObject(object.key, datasetSettings, partitionBasePrefix),
            warnings,
          ),
        });
      }
    }
  }
  if (objectGroups.length === 0) throw errorResponse(`ES|QL dataset [${datasetName}] matched no S3 objects`, 404);
  const needsFileSize = metadataFields.includes("_file.size");
  const needsFileModified = metadataFields.includes("_file.modified");
  if (needsFileSize || needsFileModified) {
    for (const group of objectGroups) {
      const needsSizeLookup = needsFileSize && group.object.size === undefined;
      const needsModifiedLookup = needsFileModified && group.object.lastModified === undefined;
      if (needsSizeLookup || needsModifiedLookup) {
        Object.assign(
          group.object,
          await headS3Object(
            buildS3Url(endpoint, group.location.bucket, group.object.key, addressingStyle),
            region,
            credentials,
          ),
        );
      }
    }
  }
  const partitionSampleGroups = objectGroups.slice(0, partitionSampleSize);
  const format = inferFormat(datasetSettings, objectGroups.map(({ object }) => object));
  const schemaMaxFields = Number(datasetSettings.schema_max_fields ?? nodeSchemaMaxFields);
  const inferredSchemaMaxFields = mappings?.dynamic === false ? undefined : schemaMaxFields;
  const datetimeFormat = ["csv", "tsv"].includes(format)
    ? parseEsqlFederationCsvSettings(datasetSettings, format as "csv" | "tsv").datetimeFormat
    : undefined;
  const declaredPartitionTypes = parseEsqlFederationPartitionTypes(datasetSettings.partition_types) ?? new Map();
  const paddedRowWarnings: EsqlFederationPaddedRowWarnings = { reportedRows: 0, suppressionReported: false };
  for (const [column, type] of declaredPartitionTypes) {
    if (partitionSampleGroups.some(({ partitionValues }) => Object.hasOwn(partitionValues, column))) continue;
    if (datasetSettings.partition_detection === "hive") {
      throw badRequest(`ES|QL dataset [${datasetName}] partition column [${column}] declared in [partition_types] was not detected in Hive paths`);
    }
    warnings.add(`Declared partition column [${column}] was not detected in folder paths`);
  }
  if (partitionSpec) {
    for (const binding of partitionSpec.bindings) {
      if (!partitionSampleGroups.some(({ partitionValues }) => Object.hasOwn(partitionValues, binding.key))) {
        warnings.add(`Partition key [${binding.key}] for column [${binding.column}] was not detected in folder paths and its binding was ignored`);
      }
    }
  }
  const partitionTypes = partitionColumnTypes(partitionSampleGroups);
  if (mappings) {
    for (const mapping of mappings.properties) {
      if (partitionTypes.has(mapping.name)) {
        throw badRequest(`ES|QL dataset partition column [${mapping.name}] cannot also be declared in [mappings]`);
      }
    }
  }
  for (const [column, type] of declaredPartitionTypes) {
    if (partitionTypes.has(column)) partitionTypes.set(column, type);
  }
  const partitionColumns = new Set(partitionTypes.keys());
  for (const group of objectGroups) {
    group.typedPartitionValues = typedPartitionValues(group.partitionValues, partitionTypes, declaredPartitionTypes, warnings);
  }
  const matchingObjectGroups = partitionPredicate
    ? objectGroups.filter(({ typedPartitionValues: values }) => partitionPredicate(values ?? {}, partitionColumns, partitionSpec))
    : objectGroups;
  // Keep the unpruned file set when every path is excluded so file columns remain available to the query.
  const objectsToRead = matchingObjectGroups.length > 0 ? matchingObjectGroups : objectGroups;
  const ordering = parseEsqlFederationFileOrdering(datasetSettings, "union_by_name");
  const perFileSchemaSampleSize = schemaSampleSize(datasetSettings, format, ordering.resolution, objectsToRead.length);
  const schemaSourceGroup = ordering.resolution === "first_file_wins"
    ? schemaOrderGroups(objectsToRead, ordering)[0]
    : undefined;
  const parsedFiles = new Map<(typeof objectGroups)[number], ParsedEsqlFederationFile>();
  const errorTracker: EsqlFederationErrorTracker = {
    datasetName,
    settings: errorSettings,
    warnings,
    malformedRows: 0,
    recordCount: 0,
  };
  const readFile = async (group: (typeof objectGroups)[number], rowLimit: number): Promise<ParsedEsqlFederationFile> => {
    const bytes = await requestS3(
      buildS3Url(endpoint, group.location.bucket, group.object.key, addressingStyle),
      region,
      credentials,
    );
    const decoded = decompressObject(bytes, group.object.key);
    const parsed = format === "parquet"
      ? await parseParquetObject(decoded, Math.max(1, rowLimit), group.object.key, inferredSchemaMaxFields)
      : parseTextObject(
        ["csv", "tsv"].includes(format)
          ? new TextDecoder(parseEsqlFederationCsvSettings(datasetSettings, format as "csv" | "tsv").encoding).decode(decoded)
          : decoded.toString("utf8"),
        format,
        datasetSettings,
        group.object.key,
        perFileSchemaSampleSize,
        inferredSchemaMaxFields,
        warnings,
        paddedRowWarnings,
      );
    errorTracker.recordCount += parsed.recordCount;
    if (parsed.malformedRows > 0) {
      const message = parsed.firstMalformedMessage ?? `S3 object [${group.object.key}] contains malformed rows`;
      recordEsqlFederationErrors(
        errorTracker,
        parsed.malformedRows,
        message,
        `S3 object [${group.object.key}] contains [${parsed.malformedRows}] malformed row(s) and the rows were skipped`,
      );
    }
    return parsed;
  };
  if (schemaSourceGroup) parsedFiles.set(schemaSourceGroup, await readFile(schemaSourceGroup, maxRows));
  const observedSchemas: Array<{ group: (typeof objectGroups)[number]; columns: EsqlFederationColumn[] }> = [];
  const stagedRows: Array<{ group: (typeof objectGroups)[number]; rows: Array<Record<string, unknown>> }> = [];
  let remainingRows = maxRows;
  for (const group of objectsToRead) {
    if (ordering.resolution === "first_file_wins" && remainingRows === 0) break;
    const parsed = parsedFiles.get(group) ?? await readFile(group, remainingRows);
    parsedFiles.set(group, parsed);
    observedSchemas.push({ group, columns: parsed.columns });
    const selectedRows = parsed.rows.slice(0, remainingRows);
    if (selectedRows.length > 0) stagedRows.push({ group, rows: selectedRows });
    remainingRows -= selectedRows.length;
  }
  const schemaFiles = ordering.resolution === "first_file_wins"
    ? schemaSourceGroup && parsedFiles.has(schemaSourceGroup)
      ? [{ group: schemaSourceGroup, columns: parsedFiles.get(schemaSourceGroup)!.columns }]
      : []
    : observedSchemas;
  const inferredColumns = mappings?.dynamic === false
    ? []
    : resolveEsqlFederationSchema(datasetName, ordering.resolution, schemaFiles);
  const resolvedColumns = applyEsqlFederationMappings(inferredColumns, mappings);
  if (resolvedColumns.length > schemaMaxFields) {
    throw badRequest(`ES|QL dataset [${datasetName}] has [${resolvedColumns.length}] columns, exceeding [schema_max_fields] [${schemaMaxFields}]`);
  }
  if (ordering.resolution === "first_file_wins" && ["csv", "tsv"].includes(format) && schemaSourceGroup) {
    const sourceColumns = new Set(schemaSourceGroup === undefined ? [] : parsedFiles.get(schemaSourceGroup)?.columns.map(({ name }) => name));
    for (const file of observedSchemas) {
      if (file.group === schemaSourceGroup) continue;
      for (const column of sourceColumns) {
        if (!file.columns.some(({ name }) => name === column)) {
          warnings.add(`S3 object [${file.group.object.key}] is missing column [${column}] from the schema file and returns null values for it`);
        }
      }
    }
  }
  const rows: Array<Record<string, unknown>> = [];
  const processedGroups = new Set<(typeof objectGroups)[number]>();
  const fileMetadataFields = metadataFields.filter((field) => ESQL_FILE_METADATA_COLUMNS.includes(field as typeof ESQL_FILE_METADATA_COLUMNS[number]));
  for (const file of stagedRows) {
    const partitions = file.group.typedPartitionValues ?? {};
    const selectedRows = new Set(file.rows);
    const parsed = parsedFiles.get(file.group)!;
    processedGroups.add(file.group);
    for (const [rowPosition, sourceRow] of parsed.rows.entries()) {
      const applied = applyEsqlFederationSchema(sourceRow, resolvedColumns, file.group, warnings, mappings, errorSettings.mode, format, datetimeFormat);
      if (applied.errors.length > 0) {
        recordEsqlFederationErrors(
          errorTracker,
          1,
          applied.errors[0]!,
          `S3 object [${file.group.object.key}] has values that could not be converted, affecting [${applied.errors.length}] field(s) in a row`,
        );
      }
      if (!selectedRows.has(sourceRow) || (errorSettings.mode === "skip_row" && applied.errors.length > 0)) continue;
      const metadata: Record<string, unknown> = {};
      for (const field of fileMetadataFields) {
        if (field === "_file.path") metadata[field] = `s3://${file.group.location.bucket}/${file.group.object.key}`;
        else if (field === "_file.name") metadata[field] = file.group.object.key.split("/").at(-1) ?? "";
        else if (field === "_file.directory") {
          const lastSlash = file.group.object.key.lastIndexOf("/");
          const directory = lastSlash <= 0 ? "" : file.group.object.key.slice(0, lastSlash);
          metadata[field] = `s3://${file.group.location.bucket}/${directory}`;
        } else if (field === "_file.size") metadata[field] = file.group.object.size ?? null;
        else if (field === "_file.modified") {
          metadata[field] = file.group.object.lastModified === undefined
            ? null
            : new Date(file.group.object.lastModified).toISOString();
        } else if (field === "_file.record_ref") metadata[field] = rowPosition;
      }
      rows.push({ ...applied.row, ...partitions, ...metadata });
    }
  }
  for (const [group, parsed] of parsedFiles) {
    if (processedGroups.has(group)) continue;
    for (const sourceRow of parsed.rows) {
      const applied = applyEsqlFederationSchema(sourceRow, resolvedColumns, group, warnings, mappings, errorSettings.mode, format, datetimeFormat);
      if (applied.errors.length > 0) {
        recordEsqlFederationErrors(
          errorTracker,
          1,
          applied.errors[0]!,
          `S3 object [${group.object.key}] has values that could not be converted, affecting [${applied.errors.length}] field(s) in a row`,
        );
      }
    }
  }
  if (errorSettings.maxErrorRatio !== undefined
    && errorSettings.maxErrorRatio > 0
    && errorTracker.recordCount > 0
    && errorTracker.malformedRows / errorTracker.recordCount > errorSettings.maxErrorRatio) {
    throw badRequest(`ES|QL dataset [${datasetName}] exceeded [max_error_ratio] [${errorSettings.maxErrorRatio}] with [${errorTracker.malformedRows}] malformed rows out of [${errorTracker.recordCount}]`);
  }
  const columns = new Map(resolvedColumns.map(({ name, type }) => [name, type]));
  for (const [name, type] of partitionTypes) columns.set(name, type);
  for (const field of fileMetadataFields) {
    columns.set(field, field === "_file.size" || field === "_file.record_ref" ? "long"
      : field === "_file.modified" ? "datetime"
        : "keyword");
  }
  return {
    columns: [...columns].map(([name, type]) => ({ name, type })),
    rows,
    ...(warnings.size > 0 ? { warnings: [...warnings] } : {}),
  };
}
