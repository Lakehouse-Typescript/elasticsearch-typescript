import { decodeTransportVInt, encodeTransportVInt } from "./transport-wire.js";
import { dateHistogramBucketKey, dateHistogramBucketKeyAsString } from "./query.js";
import { decodeElasticsearchQueryBuilder, encodeElasticsearchQueryBuilder } from "./eql-transport.js";
import { parseGeoPoints } from "./geo.js";
import { convertEsqlSpatialGridValue, stringifyEsqlSpatialGrid } from "./esql-spatial-grid.js";

const MAX_AGGREGATIONS = 10_000;
const MAX_GENERIC_COLLECTION_SIZE = 1_000_000;
const DEFAULT_TRANSPORT_VERSION = 9_610_006;
const METRIC_TYPES = new Set(["sum", "min", "max", "avg", "stats", "value_count"]);
const aggregationTermsKeyTypeSymbol = Symbol.for("elasticsearch-typescript.search-aggregation-key-type");
const aggregationEmptyChildKeyTypesSymbol = Symbol.for("elasticsearch-typescript.search-aggregation-empty-child-key-types");
type TermsResultKeyType = "sterms" | "lterms" | "dterms" | "umterms";
interface EmptyChildKeyTypes {
  [name: string]: TermsResultKeyType | EmptyChildKeyTypes;
}

type MetricType = "sum" | "min" | "max" | "avg" | "stats" | "value_count";

interface MetricDefinition {
  name: string;
  type: MetricType;
  field: string;
  missing?: unknown;
  metadata?: Record<string, unknown>;
}

interface TermsOrder {
  field: string;
  direction: "asc" | "desc";
}

interface TermsDefinition {
  name: string;
  type: "terms";
  field: string;
  size: number;
  shardSize: number;
  minDocCount: number;
  shardMinDocCount: number;
  showTermDocCountError: boolean;
  order: TermsOrder;
  missing?: unknown;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface DateHistogramDefinition {
  name: string;
  type: "date_histogram";
  field: string;
  interval: string;
  calendarInterval: boolean;
  timeZone?: string;
  format?: string;
  missing?: unknown;
  offset: number;
  keyed: boolean;
  minDocCount: number;
  order: TermsOrder;
  extendedBounds?: Record<string, unknown>;
  hardBounds?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface HistogramDefinition {
  name: string;
  type: "histogram";
  field: string;
  interval: number;
  offset: number;
  keyed: boolean;
  minDocCount: number;
  order: TermsOrder;
  format?: string;
  missing?: unknown;
  extendedBounds?: Record<string, number>;
  hardBounds?: Record<string, number>;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface RangeValue {
  key?: string;
  from?: number | string;
  to?: number | string;
}

interface RangeDefinition {
  name: string;
  type: "range" | "date_range";
  field: string;
  format?: string;
  timeZone?: string;
  missing?: unknown;
  ranges: RangeValue[];
  keyed: boolean;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface FilterDefinition {
  name: string;
  type: "filter";
  filter: Record<string, unknown>;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface FiltersDefinition {
  name: string;
  type: "filters";
  filters: Array<{ key: string; filter: Record<string, unknown> }>;
  keyed: boolean;
  keyedBucket: boolean;
  otherBucket: boolean;
  otherBucketKey: string;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface NestedDefinition {
  name: string;
  type: "nested";
  path: string;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface ReverseNestedDefinition {
  name: string;
  type: "reverse_nested";
  path?: string;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface GlobalDefinition {
  name: string;
  type: "global";
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface MissingDefinition {
  name: string;
  type: "missing";
  field: string;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface ChildrenDefinition {
  name: string;
  type: "children";
  childType: string;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

interface CompositeSourceBase {
  name: string;
  field?: string;
  script?: CompositeScriptDefinition;
  valueType?: string;
  order: "asc" | "desc";
  missingBucket: boolean;
  missingOrder: "default" | "first" | "last";
  format?: string;
}

interface CompositeScriptDefinition {
  type: "inline" | "stored";
  sourceOrId: string;
  lang?: string;
  options?: Record<string, string>;
  params: Record<string, unknown>;
}

interface CompositeTermsSource extends CompositeSourceBase {
  sourceType: "terms";
}

interface CompositeHistogramSource extends CompositeSourceBase {
  sourceType: "histogram";
  interval: number;
}

interface CompositeDateHistogramSource extends CompositeSourceBase {
  sourceType: "date_histogram";
  interval: string;
  calendarInterval: boolean;
  timeZone?: string;
  offset: number;
}

interface CompositeGeoTileBounds {
  top: number;
  bottom: number;
  left: number;
  right: number;
}

interface CompositeGeoTileGridSource extends CompositeSourceBase {
  sourceType: "geotile_grid";
  precision: number;
  bounds?: CompositeGeoTileBounds;
}

type CompositeSourceDefinition = CompositeTermsSource | CompositeHistogramSource | CompositeDateHistogramSource | CompositeGeoTileGridSource;

const COMPOSITE_VALUE_TYPES = new Map<string, { preferredName: string; id: number }>([
  ["string", { preferredName: "string", id: 1 }],
  ["byte", { preferredName: "long", id: 2 }],
  ["short", { preferredName: "long", id: 2 }],
  ["integer", { preferredName: "long", id: 2 }],
  ["long", { preferredName: "long", id: 2 }],
  ["float", { preferredName: "double", id: 3 }],
  ["double", { preferredName: "double", id: 3 }],
  ["number", { preferredName: "number", id: 4 }],
  ["date", { preferredName: "date", id: 5 }],
  ["ip", { preferredName: "ip", id: 6 }],
  ["numeric", { preferredName: "numeric", id: 7 }],
  ["geo_point", { preferredName: "geo_point", id: 8 }],
  ["boolean", { preferredName: "boolean", id: 9 }],
  ["range", { preferredName: "range", id: 10 }],
]);

interface CompositeDefinition {
  name: string;
  type: "composite";
  size: number;
  sources: CompositeSourceDefinition[];
  after?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
  children: AggregationDefinition[];
}

type AggregationDefinition = MetricDefinition | TermsDefinition | DateHistogramDefinition | HistogramDefinition | RangeDefinition
  | FilterDefinition | FiltersDefinition | NestedDefinition | ReverseNestedDefinition | GlobalDefinition | MissingDefinition
  | ChildrenDefinition | CompositeDefinition;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function encodeString(value: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

function encodeBoolean(value: boolean): Buffer {
  return Buffer.from([value ? 1 : 0]);
}

function encodeOptionalString(value: string | undefined): Buffer {
  return value === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}

function encodeInt32(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt32BE(value);
  return bytes;
}

function encodeInt64(value: number | bigint): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeBigInt64BE(typeof value === "bigint" ? value : BigInt(value));
  return bytes;
}

function encodeVLong(value: bigint): Buffer {
  if (value < 0n || value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("Elasticsearch aggregation count must fit a non-negative signed 64-bit value");
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80n) {
    bytes.push(Number(remaining & 0x7fn) | 0x80);
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function encodeZLong(value: bigint): Buffer {
  return encodeVLong(value >= 0n ? value * 2n : -value * 2n - 1n);
}

function encodeDouble(value: number): Buffer {
  const bytes = Buffer.allocUnsafe(8);
  bytes.writeDoubleBE(value);
  return bytes;
}

function encodeGenericValue(value: unknown, depth = 0): Buffer {
  if (depth > 100) throw new TypeError("cross-cluster Search aggregation values cannot exceed 100 levels");
  if (value === null || value === undefined) return Buffer.from([0xff]);
  if (typeof value === "string") return Buffer.concat([Buffer.from([0]), encodeString(value)]);
  if (typeof value === "boolean") return Buffer.from([5, value ? 1 : 0]);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("cross-cluster Search aggregation values must contain finite JSON numbers");
    if (Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff) {
      return Buffer.concat([Buffer.from([1]), encodeInt32(value)]);
    }
    if (Number.isSafeInteger(value)) return Buffer.concat([Buffer.from([2]), encodeInt64(value)]);
    return Buffer.concat([Buffer.from([4]), encodeDouble(value)]);
  }
  if (Array.isArray(value)) {
    if (value.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError("cross-cluster Search aggregation array is too large");
    return Buffer.concat([
      Buffer.from([7]), encodeTransportVInt(value.length),
      ...value.map((item) => encodeGenericValue(item, depth + 1)),
    ]);
  }
  if (isRecord(value)) {
    const entries = Object.entries(value);
    if (entries.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError("cross-cluster Search aggregation object is too large");
    return Buffer.concat([
      Buffer.from([10]), encodeTransportVInt(entries.length),
      ...entries.flatMap(([key, item]) => [encodeGenericValue(key, depth + 1), encodeGenericValue(item, depth + 1)]),
    ]);
  }
  throw new TypeError("cross-cluster Search aggregation metadata and missing values must use JSON values");
}

function encodeGenericMap(value: Record<string, unknown>): Buffer {
  return encodeGenericValue(value);
}

function aggregationMetadata(name: string, rawDefinition: Record<string, unknown>): Record<string, unknown> | undefined {
  const metadata = rawDefinition.meta;
  if (metadata !== undefined && !isRecord(metadata)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [meta] must be an object`);
  }
  if (metadata !== undefined) encodeGenericValue(metadata);
  return metadata;
}

function parseMetricDefinition(name: string, rawDefinition: Record<string, unknown>, type: string, rawOptions: unknown): MetricDefinition {
  if (!METRIC_TYPES.has(type)) throw new TypeError(`cross-cluster Search aggregation [${name}] does not support [${type}]`);
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => key !== "field" && key !== "missing");
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] requires a non-empty [field]`);
  }
  const metadata = aggregationMetadata(name, rawDefinition);
  if (Object.hasOwn(rawOptions, "missing")) encodeGenericValue(rawOptions.missing);
  return {
    name,
    type: type as MetricType,
    field: rawOptions.field,
    ...(Object.hasOwn(rawOptions, "missing") ? { missing: rawOptions.missing } : {}),
    ...(metadata === undefined ? {} : { metadata }),
  };
}

function parseTermsOrder(value: unknown, children: AggregationDefinition[], name: string): TermsOrder {
  if (value === undefined) return { field: "_count", direction: "desc" };
  const entries = isRecord(value) ? Object.entries(value) : [];
  if (entries.length !== 1) throw new TypeError(`cross-cluster Search aggregation [${name}] [order] must contain one sort field`);
  const [field, rawDirection] = entries[0]!;
  const direction = String(rawDirection).toLowerCase();
  if (direction !== "asc" && direction !== "desc") {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [order] must use [asc] or [desc]`);
  }
  if (field !== "_count" && field !== "_key"
    && !children.some((child) => child.name === field && METRIC_TYPES.has(child.type))) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [order] references unsupported metric [${field}]`);
  }
  return { field, direction };
}

function parseDateHistogramOrder(value: unknown, children: AggregationDefinition[], name: string): TermsOrder {
  return value === undefined ? { field: "_key", direction: "asc" } : parseTermsOrder(value, children, name);
}

function parseTermsDefinition(name: string, rawDefinition: Record<string, unknown>, rawOptions: unknown, depth: number): TermsDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [terms] options must be an object`);
  const allowedOptions = new Set([
    "field", "missing", "size", "shard_size", "min_doc_count", "shard_min_doc_count", "show_term_doc_count_error", "order",
  ]);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !allowedOptions.has(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [terms] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [terms] requires a non-empty [field]`);
  }
  if (Object.hasOwn(rawOptions, "missing") && rawOptions.missing !== null
    && (typeof rawOptions.missing === "object" || typeof rawOptions.missing === "function")) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [terms] [missing] must be a scalar JSON value`);
  }
  const rawChildren = rawDefinition.aggs ?? rawDefinition.aggregations;
  const children = parseDefinitions(rawChildren, depth + 1);
  const size = rawOptions.size ?? 10;
  const shardSize = rawOptions.shard_size ?? -1;
  const minDocCount = rawOptions.min_doc_count ?? 1;
  const shardMinDocCount = rawOptions.shard_min_doc_count ?? 0;
  if (typeof size !== "number" || !Number.isSafeInteger(size) || size < 1 || size > MAX_GENERIC_COLLECTION_SIZE) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [size] must be between [1] and [${MAX_GENERIC_COLLECTION_SIZE}]`);
  }
  if (typeof shardSize !== "number" || !Number.isSafeInteger(shardSize) || (shardSize !== -1 && (shardSize < 1 || shardSize > MAX_GENERIC_COLLECTION_SIZE))) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [shard_size] must be [-1] or a positive supported integer`);
  }
  if (Object.hasOwn(rawOptions, "shard_size") && shardSize !== -1) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] does not support explicit [shard_size]`);
  }
  if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 1) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [min_doc_count] must be a positive integer`);
  }
  if (typeof shardMinDocCount !== "number" || !Number.isSafeInteger(shardMinDocCount) || shardMinDocCount < 0) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [shard_min_doc_count] must be a non-negative integer`);
  }
  if (shardMinDocCount !== 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] does not support positive [shard_min_doc_count]`);
  }
  const showTermDocCountError = rawOptions.show_term_doc_count_error ?? false;
  if (typeof showTermDocCountError !== "boolean") {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [show_term_doc_count_error] must be a boolean`);
  }
  const metadata = aggregationMetadata(name, rawDefinition);
  if (Object.hasOwn(rawOptions, "missing")) encodeGenericValue(rawOptions.missing);
  return {
    name,
    type: "terms",
    field: rawOptions.field,
    size,
    shardSize,
    minDocCount,
    shardMinDocCount,
    showTermDocCountError,
    order: parseTermsOrder(rawOptions.order, children, name),
    ...(Object.hasOwn(rawOptions, "missing") ? { missing: rawOptions.missing } : {}),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseDateHistogramOffset(value: unknown, name: string): number {
  if (value === undefined) return 0;
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value !== "string") throw new TypeError(`cross-cluster Search aggregation [${name}] [offset] must be a time value or integer milliseconds`);
  const match = /^([+-])?(\d+)(ms|s|m|h|d)$/u.exec(value);
  if (!match) throw new TypeError(`cross-cluster Search aggregation [${name}] has invalid [offset] [${value}]`);
  const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  const offset = Number(match[2]) * widths[match[3]!]! * (match[1] === "-" ? -1 : 1);
  if (!Number.isSafeInteger(offset)) throw new RangeError(`cross-cluster Search aggregation [${name}] [offset] exceeds the supported range`);
  return offset;
}

function parseDateHistogramBounds(value: unknown, name: string, boundName: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value) || Object.keys(value).some((key) => key !== "min" && key !== "max")
    || value.min === undefined && value.max === undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${boundName}] must contain [min] and/or [max]`);
  }
  const result: Record<string, unknown> = {};
  for (const key of ["min", "max"] as const) {
    const bound = value[key];
    if (bound === undefined) continue;
    if (typeof bound !== "string" && (typeof bound !== "number" || !Number.isSafeInteger(bound))) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [${boundName}] [${key}] must be a date string or integer milliseconds`);
    }
    result[key] = bound;
  }
  return result;
}

function parseDateHistogramDefinition(name: string, rawDefinition: Record<string, unknown>, rawOptions: unknown, depth: number): DateHistogramDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [date_histogram] options must be an object`);
  const allowedOptions = new Set([
    "field", "calendar_interval", "fixed_interval", "time_zone", "format", "missing", "offset", "keyed",
    "min_doc_count", "order", "extended_bounds", "hard_bounds",
  ]);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !allowedOptions.has(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [date_histogram] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [date_histogram] requires a non-empty [field]`);
  }
  const hasCalendarInterval = rawOptions.calendar_interval !== undefined;
  const hasFixedInterval = rawOptions.fixed_interval !== undefined;
  if (hasCalendarInterval === hasFixedInterval) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [date_histogram] must specify exactly one interval`);
  }
  const intervalValue = hasCalendarInterval ? rawOptions.calendar_interval : rawOptions.fixed_interval;
  if (typeof intervalValue !== "string" || intervalValue.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [date_histogram] interval must be a non-empty string`);
  }
  const calendarInterval = hasCalendarInterval;
  const calendarUnits = new Set(["year", "1y", "years", "quarter", "1q", "month", "1M", "months", "week", "1w", "day", "1d", "hour", "1h", "minute", "1m", "second", "1s"]);
  const fixedMatch = /^(\d+)(ms|s|m|h|d)$/u.exec(intervalValue);
  const fixedWidths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  const fixedWidth = fixedMatch ? Number(fixedMatch[1]) * fixedWidths[fixedMatch[2]!]! : NaN;
  if (calendarInterval ? !calendarUnits.has(intervalValue) : !Number.isSafeInteger(fixedWidth) || fixedWidth < 1) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] has invalid interval [${intervalValue}]`);
  }
  const timeZone = rawOptions.time_zone;
  if (timeZone !== undefined) {
    if (typeof timeZone !== "string" || timeZone.length === 0) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [time_zone] must be a non-empty string`);
    }
    const fixedOffset = /^(?:Z|UTC|[+-]\d{2}:?\d{2})$/iu.test(timeZone);
    if (fixedOffset) {
      const offsetMatch = /^([+-])(\d{2}):?(\d{2})$/u.exec(timeZone);
      if (offsetMatch) {
        const hours = Number(offsetMatch[2]);
        const minutes = Number(offsetMatch[3]);
        if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) {
          throw new TypeError(`cross-cluster Search aggregation [${name}] has invalid [time_zone] [${timeZone}]`);
        }
      }
    } else {
      try { new Intl.DateTimeFormat("en-US", { timeZone }); }
      catch { throw new TypeError(`cross-cluster Search aggregation [${name}] has invalid [time_zone] [${timeZone}]`); }
    }
  }
  const format = rawOptions.format;
  if (format !== undefined && (typeof format !== "string" || format.length === 0)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [format] must be a non-empty string`);
  }
  if (Object.hasOwn(rawOptions, "missing")) encodeGenericValue(rawOptions.missing);
  const offset = parseDateHistogramOffset(rawOptions.offset, name);
  const keyed = rawOptions.keyed ?? false;
  if (typeof keyed !== "boolean") throw new TypeError(`cross-cluster Search aggregation [${name}] [keyed] must be a boolean`);
  const minDocCount = rawOptions.min_doc_count ?? 0;
  if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [min_doc_count] must be a non-negative integer`);
  }
  const rawChildren = rawDefinition.aggs ?? rawDefinition.aggregations;
  const children = parseDefinitions(rawChildren, depth + 1);
  const order = parseDateHistogramOrder(rawOptions.order, children, name);
  const extendedBounds = parseDateHistogramBounds(rawOptions.extended_bounds, name, "extended_bounds");
  const hardBounds = parseDateHistogramBounds(rawOptions.hard_bounds, name, "hard_bounds");
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "date_histogram",
    field: rawOptions.field,
    interval: intervalValue,
    calendarInterval,
    ...(timeZone === undefined ? {} : { timeZone }),
    ...(format === undefined ? {} : { format }),
    ...(Object.hasOwn(rawOptions, "missing") ? { missing: rawOptions.missing } : {}),
    offset,
    keyed,
    minDocCount,
    order,
    ...(extendedBounds === undefined ? {} : { extendedBounds }),
    ...(hardBounds === undefined ? {} : { hardBounds }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseHistogramBounds(value: unknown, name: string, boundName: string): Record<string, number> | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value) || Object.keys(value).some((key) => key !== "min" && key !== "max")
    || value.min === undefined && value.max === undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${boundName}] must contain [min] and/or [max]`);
  }
  const result: Record<string, number> = {};
  for (const key of ["min", "max"] as const) {
    const bound = value[key];
    if (bound === undefined || bound === null) continue;
    if (typeof bound !== "number" || !Number.isFinite(bound)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [${boundName}] [${key}] must be a finite number`);
    }
    result[key] = bound;
  }
  if (result.min !== undefined && result.max !== undefined && result.min > result.max) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [${boundName}] [min] must not exceed [max]`);
  }
  return result;
}

function parseHistogramOrder(value: unknown, children: AggregationDefinition[], name: string): TermsOrder {
  if (value === undefined) return { field: "_key", direction: "asc" };
  const order = parseTermsOrder(value, children, name);
  return order;
}

function parseHistogramDefinition(name: string, rawDefinition: Record<string, unknown>, rawOptions: unknown, depth: number): HistogramDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] options must be an object`);
  const allowedOptions = new Set([
    "field", "interval", "offset", "keyed", "min_doc_count", "order", "format", "missing", "extended_bounds", "hard_bounds",
  ]);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !allowedOptions.has(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] requires a non-empty [field]`);
  }
  if (typeof rawOptions.interval !== "number" || !Number.isFinite(rawOptions.interval) || rawOptions.interval <= 0) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [histogram] [interval] must be a positive finite number`);
  }
  const offset = rawOptions.offset ?? 0;
  if (typeof offset !== "number" || !Number.isFinite(offset)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] [offset] must be a finite number`);
  }
  const keyed = rawOptions.keyed ?? false;
  if (typeof keyed !== "boolean") throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] [keyed] must be a boolean`);
  const minDocCount = rawOptions.min_doc_count ?? 0;
  if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [histogram] [min_doc_count] must be a non-negative integer`);
  }
  const format = rawOptions.format;
  if (format !== undefined && (typeof format !== "string" || format.length === 0)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [histogram] [format] must be a non-empty string`);
  }
  if (Object.hasOwn(rawOptions, "missing")) encodeGenericValue(rawOptions.missing);
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const order = parseHistogramOrder(rawOptions.order, children, name);
  const extendedBounds = parseHistogramBounds(rawOptions.extended_bounds, name, "extended_bounds");
  const hardBounds = parseHistogramBounds(rawOptions.hard_bounds, name, "hard_bounds");
  if (hardBounds && extendedBounds
    && (hardBounds.min !== undefined && extendedBounds.min !== undefined && hardBounds.min > extendedBounds.min
      || hardBounds.max !== undefined && extendedBounds.max !== undefined && hardBounds.max < extendedBounds.max)) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] extended bounds must be inside hard bounds`);
  }
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "histogram",
    field: rawOptions.field,
    interval: rawOptions.interval,
    offset,
    keyed,
    minDocCount,
    order,
    ...(format === undefined ? {} : { format }),
    ...(Object.hasOwn(rawOptions, "missing") ? { missing: rawOptions.missing } : {}),
    ...(extendedBounds === undefined ? {} : { extendedBounds }),
    ...(hardBounds === undefined ? {} : { hardBounds }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseRangeDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  type: "range" | "date_range",
  depth: number,
): RangeDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] options must be an object`);
  const allowedOptions = new Set(["field", "format", "missing", "ranges", "keyed", ...(type === "date_range" ? ["time_zone"] : [])]);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !allowedOptions.has(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] requires a non-empty [field]`);
  }
  if (rawOptions.format !== undefined && (typeof rawOptions.format !== "string" || rawOptions.format.length === 0)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] [format] must be a non-empty string`);
  }
  const keyed = rawOptions.keyed ?? false;
  if (typeof keyed !== "boolean") throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] [keyed] must be a boolean`);
  if (!Array.isArray(rawOptions.ranges) || rawOptions.ranges.length === 0 || rawOptions.ranges.length > MAX_GENERIC_COLLECTION_SIZE) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [${type}] [ranges] must be a non-empty supported array`);
  }
  const ranges = rawOptions.ranges.map((rawRange, index): RangeValue => {
    if (!isRecord(rawRange)) throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] range [${index}] must be an object`);
    const unsupportedRangeOption = Object.keys(rawRange).find((key) => key !== "key" && key !== "from" && key !== "to");
    if (unsupportedRangeOption !== undefined) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] range [${index}] does not support [${unsupportedRangeOption}]`);
    }
    if (rawRange.key !== undefined && typeof rawRange.key !== "string") {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] range [${index}] [key] must be a string`);
    }
    for (const boundName of ["from", "to"] as const) {
      const bound = rawRange[boundName];
      if (bound !== undefined && typeof bound !== "string" && (typeof bound !== "number" || !Number.isFinite(bound))) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [${type}] range [${index}] [${boundName}] must be a finite number or string`);
      }
    }
    return {
      ...(rawRange.key === undefined ? {} : { key: rawRange.key }),
      ...(rawRange.from === undefined ? {} : { from: rawRange.from as number | string }),
      ...(rawRange.to === undefined ? {} : { to: rawRange.to as number | string }),
    };
  });
  if (Object.hasOwn(rawOptions, "missing")) encodeGenericValue(rawOptions.missing);
  let timeZone: string | undefined;
  if (type === "date_range" && rawOptions.time_zone !== undefined) {
    if (typeof rawOptions.time_zone !== "string" || rawOptions.time_zone.length === 0) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [date_range] [time_zone] must be a non-empty string`);
    }
    try { new Intl.DateTimeFormat("en-US", { timeZone: rawOptions.time_zone }); }
    catch { throw new TypeError(`cross-cluster Search aggregation [${name}] [date_range] has invalid [time_zone] [${rawOptions.time_zone}]`); }
    timeZone = rawOptions.time_zone;
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type,
    field: rawOptions.field,
    ...(rawOptions.format === undefined ? {} : { format: rawOptions.format }),
    ...(timeZone === undefined ? {} : { timeZone }),
    ...(Object.hasOwn(rawOptions, "missing") ? { missing: rawOptions.missing } : {}),
    ranges,
    keyed,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseFilterQuery(value: unknown, name: string, aggregationType: "filter" | "filters"): Record<string, unknown> {
  if (!isRecord(value)) throw new TypeError(`cross-cluster Search aggregation [${name}] [${aggregationType}] filters must be query objects`);
  encodeElasticsearchQueryBuilder(value, DEFAULT_TRANSPORT_VERSION);
  return value;
}

function parseFilterDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawFilter: unknown,
  depth: number,
): FilterDefinition {
  const filter = parseFilterQuery(rawFilter, name, "filter");
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "filter",
    filter,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseFiltersDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): FiltersDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] options must be an object`);
  const allowedOptions = new Set(["filters", "other_bucket", "other_bucket_key", "keyed"]);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !allowedOptions.has(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] does not support [${unsupportedOption}]`);
  }
  const rawFilters = rawOptions.filters;
  const keyed = isRecord(rawFilters);
  if (!keyed && !Array.isArray(rawFilters)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] requires an object or array of filters`);
  }
  const entries = keyed
    ? Object.entries(rawFilters as Record<string, unknown>).sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
    : (rawFilters as unknown[]).map((filter, index) => [String(index), filter] as const);
  if (entries.length === 0 || entries.length > MAX_GENERIC_COLLECTION_SIZE) {
    throw new RangeError(`cross-cluster Search aggregation [${name}] [filters] requires a non-empty supported collection`);
  }
  const filters = entries.map(([key, filter]) => ({
    key,
    filter: parseFilterQuery(filter, name, "filters"),
  }));
  const otherBucket = rawOptions.other_bucket ?? false;
  if (typeof otherBucket !== "boolean") {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] [other_bucket] must be a boolean`);
  }
  const otherBucketKey = rawOptions.other_bucket_key ?? "_other_";
  if (typeof otherBucketKey !== "string") {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] [other_bucket_key] must be a string`);
  }
  const keyedBucket = rawOptions.keyed ?? true;
  if (typeof keyedBucket !== "boolean") {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [filters] [keyed] must be a boolean`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "filters",
    filters,
    keyed,
    keyedBucket,
    otherBucket,
    otherBucketKey,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseNestedDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): NestedDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [nested] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => key !== "path");
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [nested] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.path !== "string" || rawOptions.path.trim().length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [nested] requires a non-empty [path]`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "nested",
    path: rawOptions.path,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseReverseNestedDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): ReverseNestedDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [reverse_nested] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => key !== "path");
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [reverse_nested] does not support [${unsupportedOption}]`);
  }
  if (rawOptions.path !== undefined && (typeof rawOptions.path !== "string" || rawOptions.path.trim().length === 0)) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [reverse_nested] [path] must be a non-empty string`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "reverse_nested",
    ...(rawOptions.path === undefined ? {} : { path: rawOptions.path as string }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseGlobalDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): GlobalDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [global] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions)[0];
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [global] does not support [${unsupportedOption}]`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return { name, type: "global", ...(metadata === undefined ? {} : { metadata }), children };
}

function parseMissingDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): MissingDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [missing] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => key !== "field");
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [missing] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.field !== "string" || rawOptions.field.trim().length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [missing] requires a non-empty [field]`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return { name, type: "missing", field: rawOptions.field, ...(metadata === undefined ? {} : { metadata }), children };
}

function parseChildrenDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): ChildrenDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [children] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => key !== "type");
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [children] does not support [${unsupportedOption}]`);
  }
  if (typeof rawOptions.type !== "string" || rawOptions.type.trim().length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [children] requires a non-empty [type]`);
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "children",
    childType: rawOptions.type,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseCompositeGeoTileBounds(value: unknown, aggregationName: string, sourceName: string): CompositeGeoTileBounds {
  if (!isRecord(value)) {
    throw new TypeError(`cross-cluster Search composite geotile source [${sourceName}] [bounds] must be an object`);
  }
  let bounds: CompositeGeoTileBounds;
  if (["top", "bottom", "left", "right"].every((key) => Object.hasOwn(value, key))) {
    bounds = {
      top: Number(value.top),
      bottom: Number(value.bottom),
      left: Number(value.left),
      right: Number(value.right),
    };
  } else if (value.top_left !== undefined && value.bottom_right !== undefined) {
    const topLeft = parseGeoPoints(value.top_left)[0];
    const bottomRight = parseGeoPoints(value.bottom_right)[0];
    if (!topLeft || !bottomRight) {
      throw new TypeError(`cross-cluster Search composite geotile source [${sourceName}] [bounds] requires valid top_left and bottom_right points`);
    }
    bounds = { top: topLeft.lat, left: topLeft.lon, bottom: bottomRight.lat, right: bottomRight.lon };
  } else if (value.top_right !== undefined && value.bottom_left !== undefined) {
    const topRight = parseGeoPoints(value.top_right)[0];
    const bottomLeft = parseGeoPoints(value.bottom_left)[0];
    if (!topRight || !bottomLeft) {
      throw new TypeError(`cross-cluster Search composite geotile source [${sourceName}] [bounds] requires valid top_right and bottom_left points`);
    }
    bounds = { top: topRight.lat, right: topRight.lon, bottom: bottomLeft.lat, left: bottomLeft.lon };
  } else {
    throw new TypeError(`cross-cluster Search composite geotile source [${sourceName}] [bounds] requires two opposite corners`);
  }
  if (![bounds.top, bounds.bottom, bounds.left, bounds.right].every(Number.isFinite)
    || bounds.top < bounds.bottom
    || bounds.top > 90
    || bounds.bottom < -90
    || bounds.left < -180
    || bounds.left > 180
    || bounds.right < -180
    || bounds.right > 180) {
    throw new TypeError(`cross-cluster Search aggregation [${aggregationName}] composite geotile source [${sourceName}] has invalid [bounds]`);
  }
  return bounds;
}

function compositeGeoTileBoundsToJson(bounds: CompositeGeoTileBounds): Record<string, unknown> {
  return {
    top_left: { lat: bounds.top, lon: bounds.left },
    bottom_right: { lat: bounds.bottom, lon: bounds.right },
  };
}

function parseCompositeScript(raw: unknown, aggregationName: string, sourceName: string): CompositeScriptDefinition {
  const options = typeof raw === "string" ? { source: raw } : raw;
  if (!isRecord(options)) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script must be a string or object`);
  }
  const unsupportedOption = Object.keys(options).find((key) => !["source", "inline", "id", "stored", "lang", "options", "params"].includes(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${aggregationName}] composite source [${sourceName}] script does not support [${unsupportedOption}]`);
  }
  const inlineFields = ["source", "inline"].filter((key) => Object.hasOwn(options, key));
  const storedFields = ["id", "stored"].filter((key) => Object.hasOwn(options, key));
  if (inlineFields.length > 1 || storedFields.length > 1 || inlineFields.length + storedFields.length !== 1) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script must specify exactly one of [source] or [id]`);
  }
  const type = inlineFields.length === 1 ? "inline" : "stored";
  const bodyKey = inlineFields[0] ?? storedFields[0]!;
  const sourceOrId = options[bodyKey];
  if (typeof sourceOrId !== "string" || sourceOrId.trim().length === 0) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script [${bodyKey}] must be a non-empty string`);
  }
  const lang = options.lang;
  if (lang !== undefined && (typeof lang !== "string" || lang.length === 0)) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script [lang] must be a non-empty string`);
  }
  if (type === "stored" && (lang !== undefined || options.options !== undefined)) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] stored scripts cannot specify [lang] or [options]`);
  }
  const scriptOptions = options.options === undefined ? undefined : options.options;
  if (scriptOptions !== undefined && !isRecord(scriptOptions)) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script [options] must be an object`);
  }
  const normalizedScriptOptions: Record<string, string> | undefined = scriptOptions === undefined
    ? undefined
    : Object.fromEntries(Object.entries(scriptOptions).map(([key, value]) => {
      if (typeof value !== "string") {
        throw new TypeError(`cross-cluster Search composite source [${sourceName}] script [options.${key}] must be a string`);
      }
      return [key, value];
    }));
  const params = options.params === undefined ? {} : options.params;
  if (!isRecord(params)) {
    throw new TypeError(`cross-cluster Search composite source [${sourceName}] script [params] must be an object`);
  }
  encodeGenericValue(params);
  return {
    type,
    sourceOrId,
    ...(type === "inline" ? { lang: typeof lang === "string" ? lang : "painless" } : {}),
    ...(normalizedScriptOptions === undefined ? type === "inline" ? { options: {} } : {} : { options: normalizedScriptOptions }),
    params,
  };
}

function compositeScriptToJson(script: CompositeScriptDefinition): Record<string, unknown> {
  return {
    [script.type === "inline" ? "source" : "id"]: script.sourceOrId,
    ...(script.lang === undefined ? {} : { lang: script.lang }),
    ...(script.options === undefined || Object.keys(script.options).length === 0 ? {} : { options: script.options }),
    ...(Object.keys(script.params).length === 0 ? {} : { params: script.params }),
  };
}

function parseCompositeValueType(raw: unknown, aggregationName: string, sourceName: string): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== "string" || !COMPOSITE_VALUE_TYPES.has(raw.toLowerCase()) || ["geo_point", "range"].includes(raw.toLowerCase())) {
    throw new TypeError(`cross-cluster Search aggregation [${aggregationName}] composite source [${sourceName}] has an unsupported [value_type]`);
  }
  return COMPOSITE_VALUE_TYPES.get(raw.toLowerCase())!.preferredName;
}

function parseCompositeDefinition(
  name: string,
  rawDefinition: Record<string, unknown>,
  rawOptions: unknown,
  depth: number,
): CompositeDefinition {
  if (!isRecord(rawOptions)) throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] options must be an object`);
  const unsupportedOption = Object.keys(rawOptions).find((key) => !["sources", "size", "after"].includes(key));
  if (unsupportedOption !== undefined) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] does not support [${unsupportedOption}]`);
  }
  if (!Array.isArray(rawOptions.sources) || rawOptions.sources.length === 0) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] requires a non-empty [sources] array`);
  }
  const sourceNames = new Set<string>();
  const sources = rawOptions.sources.map((rawSource, index): CompositeSourceDefinition => {
    if (!isRecord(rawSource) || Object.keys(rawSource).length !== 1) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${index}] must contain one named source`);
    }
    const [sourceName, rawSourceDefinition] = Object.entries(rawSource)[0]!;
    if (sourceName.length === 0 || sourceNames.has(sourceName)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source names must be non-empty and unique`);
    }
    sourceNames.add(sourceName);
    if (!isRecord(rawSourceDefinition) || Object.keys(rawSourceDefinition).length !== 1) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] must specify one source type`);
    }
    const [sourceType, rawSourceOptions] = Object.entries(rawSourceDefinition)[0]!;
    if (!isRecord(rawSourceOptions)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] options must be an object`);
    }
    const commonOptions = ["field", "script", "value_type", "valueType", "order", "missing_bucket", "missing_order"];
    const allowedOptions = sourceType === "terms"
      ? commonOptions
      : sourceType === "histogram"
        ? [...commonOptions, "interval"]
        : sourceType === "date_histogram"
          ? [...commonOptions, "fixed_interval", "calendar_interval", "time_zone", "offset", "format"]
          : sourceType === "geotile_grid"
            ? [...commonOptions, "precision", "bounds"]
            : [];
    if (allowedOptions.length === 0) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] does not support [${sourceType}]`);
    }
    const unsupportedSourceOption = Object.keys(rawSourceOptions).find((key) => !allowedOptions.includes(key));
    if (unsupportedSourceOption !== undefined) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] does not support [${unsupportedSourceOption}]`);
    }
    if (Object.hasOwn(rawSourceOptions, "value_type") && Object.hasOwn(rawSourceOptions, "valueType")) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] cannot specify both [value_type] and [valueType]`);
    }
    let field: string | undefined;
    if (rawSourceOptions.field !== undefined) {
      if (typeof rawSourceOptions.field !== "string" || rawSourceOptions.field.trim().length === 0) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] [field] must be a non-empty string`);
      }
      field = rawSourceOptions.field;
    }
    const script = rawSourceOptions.script === undefined
      ? undefined
      : parseCompositeScript(rawSourceOptions.script, name, sourceName);
    if (field === undefined && script === undefined) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] requires a [field] or [script]`);
    }
    const valueType = parseCompositeValueType(rawSourceOptions.value_type ?? rawSourceOptions.valueType, name, sourceName);
    const rawOrder = rawSourceOptions.order ?? "asc";
    if (rawOrder !== "asc" && rawOrder !== "desc") {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] [order] must be [asc] or [desc]`);
    }
    const order: "asc" | "desc" = rawOrder;
    const missingBucket = rawSourceOptions.missing_bucket ?? false;
    if (typeof missingBucket !== "boolean") {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] [missing_bucket] must be a boolean`);
    }
    const rawMissingOrder = rawSourceOptions.missing_order ?? "default";
    if (rawMissingOrder !== "default" && rawMissingOrder !== "first" && rawMissingOrder !== "last") {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] [missing_order] must be [default], [first], or [last]`);
    }
    const missingOrder: "default" | "first" | "last" = rawMissingOrder;
    const base = {
      name: sourceName,
      ...(field === undefined ? {} : { field }),
      ...(script === undefined ? {} : { script }),
      ...(valueType === undefined ? {} : { valueType }),
      order,
      missingBucket,
      missingOrder,
    };
    if (sourceType === "terms") return { ...base, sourceType };
    if (sourceType === "histogram") {
      if (typeof rawSourceOptions.interval !== "number" || !Number.isFinite(rawSourceOptions.interval) || rawSourceOptions.interval <= 0) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] histogram source [${sourceName}] requires a positive finite [interval]`);
      }
      return { ...base, sourceType, interval: rawSourceOptions.interval };
    }
    if (sourceType === "geotile_grid") {
      const precision = Number(rawSourceOptions.precision ?? 7);
      if (!Number.isInteger(precision) || precision < 0 || precision > 29) {
        throw new TypeError(`cross-cluster Search composite geotile source [${sourceName}] [precision] must be an integer between 0 and 29`);
      }
      const bounds = rawSourceOptions.bounds === undefined
        ? undefined
        : parseCompositeGeoTileBounds(rawSourceOptions.bounds, name, sourceName);
      return { ...base, sourceType, precision, ...(bounds === undefined ? {} : { bounds }) };
    }
    if (sourceType !== "date_histogram") {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] source [${sourceName}] does not support [${sourceType}]`);
    }
    const fixedInterval = rawSourceOptions.fixed_interval;
    const calendarInterval = rawSourceOptions.calendar_interval;
    if ((fixedInterval === undefined) === (calendarInterval === undefined)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] must specify exactly one interval`);
    }
    const interval = String(fixedInterval ?? calendarInterval);
    const calendar = fixedInterval === undefined;
    try {
      dateHistogramBucketKey(0, interval, calendar, "UTC");
    } catch {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] uses an unsupported interval`);
    }
    const timeZone = rawSourceOptions.time_zone;
    if (timeZone !== undefined && (typeof timeZone !== "string" || timeZone.length === 0)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] [time_zone] must be a non-empty string`);
    }
    if (typeof timeZone === "string") {
      try { new Intl.DateTimeFormat("en-US", { timeZone }); }
      catch { throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] has an invalid [time_zone]`); }
    }
    let offset = 0;
    if (typeof rawSourceOptions.offset === "number") {
      if (!Number.isSafeInteger(rawSourceOptions.offset)) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] [offset] must be a safe integer`);
      }
      offset = rawSourceOptions.offset;
    } else if (typeof rawSourceOptions.offset === "string") {
      const match = /^([+-]?\d+)(ms|s|m|h|d)$/u.exec(rawSourceOptions.offset);
      const unitMilliseconds: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
      offset = match ? Number(match[1]) * unitMilliseconds[match[2]!]! : NaN;
      if (!Number.isSafeInteger(offset)) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] has an unsupported [offset]`);
      }
    } else if (rawSourceOptions.offset !== undefined) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] has an unsupported [offset]`);
    }
    const format = rawSourceOptions.format;
    if (format !== undefined && (typeof format !== "string" || format.length === 0)) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] date histogram source [${sourceName}] [format] must be a non-empty string`);
    }
    return {
      ...base,
      sourceType,
      interval,
      calendarInterval: calendar,
      ...(timeZone === undefined ? {} : { timeZone }),
      offset,
      ...(format === undefined ? {} : { format }),
    };
  });
  const rawSize = rawOptions.size ?? 10;
  if (typeof rawSize !== "number" || !Number.isSafeInteger(rawSize) || rawSize < 1 || rawSize > MAX_GENERIC_COLLECTION_SIZE) {
    throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] [size] must be a positive integer`);
  }
  let after: Record<string, unknown> | undefined;
  if (rawOptions.after !== undefined) {
    if (!isRecord(rawOptions.after)) throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] [after] must be an object`);
    const afterKeys = Object.keys(rawOptions.after);
    if (afterKeys.length !== sources.length || sources.some((source) => !Object.hasOwn(rawOptions.after as object, source.name))) {
      throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] [after] must contain one value for every source`);
    }
    for (const source of sources) {
      const value = rawOptions.after[source.name];
      if (value === null && !source.missingBucket) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] [after.${source.name}] requires [missing_bucket] for null values`);
      }
      if (value !== null && typeof value !== "string" && typeof value !== "number" && typeof value !== "boolean") {
        throw new TypeError(`cross-cluster Search aggregation [${name}] [composite] [after.${source.name}] must be a scalar value`);
      }
    }
    encodeGenericValue(rawOptions.after);
    after = rawOptions.after;
  }
  const children = parseDefinitions(rawDefinition.aggs ?? rawDefinition.aggregations, depth + 1);
  const metadata = aggregationMetadata(name, rawDefinition);
  return {
    name,
    type: "composite",
    size: rawSize,
    sources,
    ...(after === undefined ? {} : { after }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function parseDefinitions(value: unknown, depth = 0): AggregationDefinition[] {
  if (depth > 100) throw new RangeError("cross-cluster Search aggregation nesting cannot exceed 100 levels");
  if (value === undefined) return [];
  if (!isRecord(value)) throw new TypeError("cross-cluster Search aggregations must be an object");
  const entries = Object.entries(value);
  if (entries.length > MAX_AGGREGATIONS) throw new RangeError(`cross-cluster Search supports at most [${MAX_AGGREGATIONS}] aggregations`);
  return entries.map(([name, rawDefinition]) => {
    if (name.length === 0) throw new TypeError("cross-cluster Search aggregation names cannot be empty");
    if (!isRecord(rawDefinition)) throw new TypeError(`cross-cluster Search aggregation [${name}] must be an object`);
    const metricEntries = Object.entries(rawDefinition).filter(([key]) => key !== "meta" && key !== "aggs" && key !== "aggregations");
    if (metricEntries.length !== 1) throw new TypeError(`cross-cluster Search aggregation [${name}] must specify one metric`);
    const [type, rawOptions] = metricEntries[0]!;
    if (METRIC_TYPES.has(type)) {
      if (rawDefinition.aggs !== undefined || rawDefinition.aggregations !== undefined) {
        throw new TypeError(`cross-cluster Search aggregation [${name}] does not yet support metric sub-aggregations`);
      }
      return parseMetricDefinition(name, rawDefinition, type, rawOptions);
    }
    if (type === "terms") return parseTermsDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "date_histogram") return parseDateHistogramDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "histogram") return parseHistogramDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "range" || type === "date_range") return parseRangeDefinition(name, rawDefinition, rawOptions, type, depth);
    if (type === "filter") return parseFilterDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "filters") return parseFiltersDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "nested") return parseNestedDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "reverse_nested") return parseReverseNestedDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "global") return parseGlobalDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "missing") return parseMissingDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "children") return parseChildrenDefinition(name, rawDefinition, rawOptions, depth);
    if (type === "composite") return parseCompositeDefinition(name, rawDefinition, rawOptions, depth);
    throw new TypeError(`cross-cluster Search aggregation [${name}] does not support [${type}]`);
  });
}

function encodeTermsOrder(order: TermsOrder): Buffer {
  const directionIsAscending = order.direction === "asc";
  if (order.field === "_key") return Buffer.from([directionIsAscending ? 4 : 3]);
  const first = order.field === "_count"
    ? Buffer.from([directionIsAscending ? 2 : 1])
    : Buffer.concat([Buffer.from([0, directionIsAscending ? 1 : 0]), encodeString(order.field)]);
  return Buffer.concat([Buffer.from([0xff]), encodeTransportVInt(2), first, Buffer.from([4])]);
}

function encodeMetricBuilder(metric: MetricDefinition): Buffer {
  return Buffer.concat([
    ...(metric.type === "value_count" ? [encodeBoolean(false)] : []), // no legacy value type
    encodeOptionalString(metric.field),
    encodeBoolean(false), // no script
    encodeBoolean(false), // no user value type
    encodeOptionalString(undefined), // no format
    encodeGenericValue(metric.missing),
    encodeBoolean(false), // no time zone
  ]);
}

function encodeTermsBuilder(terms: TermsDefinition): Buffer {
  return Buffer.concat([
    encodeBoolean(false), // no target value type
    encodeOptionalString(terms.field),
    encodeBoolean(false), // no script
    encodeBoolean(false), // no user value type
    encodeOptionalString(undefined), // no format
    encodeGenericValue(terms.missing),
    encodeBoolean(false), // no time zone
    encodeInt32(terms.size),
    encodeInt32(terms.shardSize),
    encodeInt64(terms.minDocCount),
    encodeInt64(terms.shardMinDocCount),
    encodeBoolean(false), // default sub-aggregation collection mode
    encodeOptionalString(undefined), // no execution hint
    encodeBoolean(false), // no include or exclude filter
    encodeTermsOrder(terms.order),
    encodeBoolean(terms.showTermDocCountError),
    encodeBoolean(false), // do not exclude deleted documents
  ]);
}

function encodeOptionalLong(value: unknown): Buffer {
  if (value === undefined) return encodeBoolean(false);
  if (typeof value !== "number" || !Number.isSafeInteger(value)) throw new TypeError("cross-cluster Search date histogram bounds must use safe integer milliseconds or strings");
  return Buffer.concat([encodeBoolean(true), encodeInt64(value)]);
}

function encodeDateHistogramBounds(bounds: Record<string, unknown> | undefined): Buffer {
  if (bounds === undefined) return encodeBoolean(false);
  return Buffer.concat([
    encodeBoolean(true),
    encodeOptionalLong(typeof bounds.min === "number" ? bounds.min : undefined),
    encodeOptionalLong(typeof bounds.max === "number" ? bounds.max : undefined),
    encodeOptionalString(typeof bounds.min === "string" ? bounds.min : undefined),
    encodeOptionalString(typeof bounds.max === "string" ? bounds.max : undefined),
  ]);
}

function encodeOptionalDouble(value: number | undefined): Buffer {
  return value === undefined ? encodeBoolean(false) : Buffer.concat([encodeBoolean(true), encodeDouble(value)]);
}

function encodeHistogramBounds(bounds: Record<string, number> | undefined): Buffer {
  if (bounds === undefined) return encodeBoolean(false);
  return Buffer.concat([encodeBoolean(true), encodeOptionalDouble(bounds.min), encodeOptionalDouble(bounds.max)]);
}

function encodeDateHistogramBuilder(histogram: DateHistogramDefinition): Buffer {
  return Buffer.concat([
    encodeOptionalString(histogram.field),
    encodeBoolean(false), // no script
    encodeBoolean(false), // no user value type
    encodeOptionalString(histogram.format),
    encodeGenericValue(histogram.missing),
    Buffer.concat([encodeBoolean(histogram.timeZone !== undefined), ...(histogram.timeZone === undefined ? [] : [encodeString(histogram.timeZone)])]),
    encodeTermsOrder(histogram.order),
    encodeBoolean(histogram.keyed),
    encodeVLong(BigInt(histogram.minDocCount)),
    encodeBoolean(true), // interval is present
    encodeString(histogram.interval),
    Buffer.from([histogram.calendarInterval ? 2 : 1]), // DateIntervalWrapper.IntervalTypeEnum
    encodeInt64(histogram.offset),
    encodeDateHistogramBounds(histogram.extendedBounds),
    encodeDateHistogramBounds(histogram.hardBounds),
  ]);
}

function encodeHistogramBuilder(histogram: HistogramDefinition): Buffer {
  return Buffer.concat([
    encodeOptionalString(histogram.field),
    encodeBoolean(false), // no script
    encodeBoolean(false), // no user value type
    encodeOptionalString(histogram.format),
    encodeGenericValue(histogram.missing),
    encodeBoolean(false), // no time zone
    encodeTermsOrder(histogram.order),
    encodeBoolean(histogram.keyed),
    encodeVLong(BigInt(histogram.minDocCount)),
    encodeDouble(histogram.interval),
    encodeDouble(histogram.offset),
    encodeHistogramBounds(histogram.extendedBounds),
    encodeHistogramBounds(histogram.hardBounds),
  ]);
}

function encodeRangeBuilder(range: RangeDefinition): Buffer {
  const encodedRanges = range.ranges.map((entry) => {
    const fromAsString = typeof entry.from === "string" ? entry.from : undefined;
    const toAsString = typeof entry.to === "string" ? entry.to : undefined;
    const from = typeof entry.from === "number" ? entry.from : Number.NEGATIVE_INFINITY;
    const to = typeof entry.to === "number" ? entry.to : Number.POSITIVE_INFINITY;
    return Buffer.concat([
      encodeOptionalString(entry.key),
      encodeOptionalString(fromAsString),
      encodeOptionalString(toAsString),
      encodeDouble(from),
      encodeDouble(to),
      encodeOptionalDouble(from),
      encodeOptionalDouble(to),
    ]);
  });
  return Buffer.concat([
    encodeOptionalString(range.field),
    encodeBoolean(false), // no script
    encodeBoolean(false), // no user value type
    encodeOptionalString(range.format),
    encodeGenericValue(range.missing),
    encodeOptionalString(range.timeZone),
    encodeTransportVInt(encodedRanges.length),
    ...encodedRanges,
    encodeBoolean(range.keyed),
  ]);
}

function encodeFilterBuilder(filter: FilterDefinition, transportVersion: number): Buffer {
  return encodeElasticsearchQueryBuilder(filter.filter, transportVersion);
}

function encodeFiltersBuilder(filters: FiltersDefinition, transportVersion: number): Buffer {
  return Buffer.concat([
    encodeBoolean(filters.keyed),
    encodeTransportVInt(filters.filters.length),
    ...filters.filters.flatMap(({ key, filter }) => [
      ...(filters.keyed ? [encodeString(key)] : []),
      encodeElasticsearchQueryBuilder(filter, transportVersion),
    ]),
    encodeBoolean(filters.otherBucket),
    encodeString(filters.otherBucketKey),
    encodeBoolean(filters.keyedBucket),
  ]);
}

function encodeMissingBuilder(missing: MissingDefinition): Buffer {
  return Buffer.concat([
    encodeBoolean(false),
    encodeOptionalString(missing.field),
    encodeBoolean(false),
    encodeBoolean(false),
    encodeOptionalString(undefined),
    encodeGenericValue(undefined),
    encodeBoolean(false),
  ]);
}

function encodeChildrenBuilder(children: ChildrenDefinition): Buffer {
  return Buffer.concat([
    encodeOptionalString(undefined),
    encodeBoolean(false),
    encodeBoolean(false),
    encodeOptionalString(undefined),
    encodeGenericValue(undefined),
    encodeBoolean(false),
    encodeString(children.childType),
  ]);
}

function encodeConsistentGenericMap(value: Record<string, unknown>): Buffer {
  const entries = Object.entries(value).sort(([left], [right]) => left.localeCompare(right));
  if (entries.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError("cross-cluster Search script map is too large");
  encodeGenericValue(value);
  return Buffer.concat([
    Buffer.from([10]),
    encodeTransportVInt(entries.length),
    ...entries.flatMap(([key, item]) => [encodeGenericValue(key), encodeGenericValue(item)]),
  ]);
}

function encodeCompositeScript(script: CompositeScriptDefinition): Buffer {
  return Buffer.concat([
    encodeTransportVInt(script.type === "inline" ? 0 : 1),
    encodeOptionalString(script.lang),
    encodeString(script.sourceOrId),
    script.type === "inline" ? encodeConsistentGenericMap(script.options ?? {}) : encodeGenericValue(null),
    encodeConsistentGenericMap(script.params),
  ]);
}

function encodeCompositeSource(source: CompositeSourceDefinition): Buffer {
  const sourceTypeCode = source.sourceType === "terms" ? 0 : source.sourceType === "date_histogram" ? 1
    : source.sourceType === "histogram" ? 2 : 3;
  const missingOrderCode = source.missingOrder === "default" ? 0 : source.missingOrder === "first" ? 1 : 2;
  const orderCode = source.order === "asc" ? 0 : 1;
  const valueType = source.valueType === undefined ? undefined : COMPOSITE_VALUE_TYPES.get(source.valueType);
  if (source.valueType !== undefined && valueType === undefined) throw new TypeError(`unsupported composite source value type [${source.valueType}]`);
  const base = [
    Buffer.from([sourceTypeCode]),
    encodeString(source.name),
    encodeOptionalString(source.field),
    encodeBoolean(source.script !== undefined),
    ...(source.script === undefined ? [] : [encodeCompositeScript(source.script)]),
    encodeBoolean(valueType !== undefined),
    ...(valueType === undefined ? [] : [Buffer.from([valueType.id])]),
    encodeBoolean(source.missingBucket),
    encodeTransportVInt(missingOrderCode),
    encodeTransportVInt(orderCode),
    encodeOptionalString(source.sourceType === "date_histogram" ? source.format : undefined),
  ];
  if (source.sourceType === "terms") return Buffer.concat(base);
  if (source.sourceType === "histogram") return Buffer.concat([...base, encodeDouble(source.interval)]);
  if (source.sourceType === "geotile_grid") {
    const bounds = source.bounds;
    return Buffer.concat([
      ...base,
      encodeInt32(source.precision),
      encodeDouble(bounds?.top ?? Number.NaN),
      encodeDouble(bounds?.left ?? Number.NaN),
      encodeDouble(bounds?.bottom ?? Number.NaN),
      encodeDouble(bounds?.right ?? Number.NaN),
    ]);
  }
  return Buffer.concat([
    ...base,
    encodeBoolean(true),
    encodeString(source.interval),
    encodeTransportVInt(source.calendarInterval ? 2 : 1),
    encodeBoolean(source.timeZone !== undefined),
    ...(source.timeZone === undefined ? [] : [encodeString(source.timeZone)]),
    encodeInt64(source.offset),
  ]);
}

function encodeCompositeBuilder(composite: CompositeDefinition): Buffer {
  return Buffer.concat([
    encodeTransportVInt(composite.sources.length),
    ...composite.sources.map(encodeCompositeSource),
    encodeTransportVInt(composite.size),
    encodeBoolean(composite.after !== undefined),
    ...(composite.after === undefined ? [] : [encodeGenericMap(composite.after)]),
  ]);
}

function encodeAggregationBuilder(aggregation: AggregationDefinition, transportVersion: number): Buffer {
  const children = aggregation.type === "terms" || aggregation.type === "date_histogram" || aggregation.type === "histogram"
    || aggregation.type === "range" || aggregation.type === "date_range" || aggregation.type === "filter" || aggregation.type === "filters"
    || aggregation.type === "nested" || aggregation.type === "reverse_nested" || aggregation.type === "global"
    || aggregation.type === "missing" || aggregation.type === "children" || aggregation.type === "composite"
    ? aggregation.children : [];
  return Buffer.concat([
    encodeString(aggregation.type),
    encodeString(aggregation.name),
    encodeTransportVInt(children.length),
    ...children.map((child) => encodeAggregationBuilder(child, transportVersion)),
    encodeTransportVInt(0), // pipeline aggregators
    encodeGenericValue(aggregation.metadata),
    ...(aggregation.type === "terms" ? [encodeTermsBuilder(aggregation)]
      : aggregation.type === "date_histogram" ? [encodeDateHistogramBuilder(aggregation)]
        : aggregation.type === "histogram" ? [encodeHistogramBuilder(aggregation)]
          : aggregation.type === "range" || aggregation.type === "date_range" ? [encodeRangeBuilder(aggregation)]
            : aggregation.type === "filter" ? [encodeFilterBuilder(aggregation, transportVersion)]
              : aggregation.type === "filters" ? [encodeFiltersBuilder(aggregation, transportVersion)]
                : aggregation.type === "nested" ? [encodeString(aggregation.path)]
                  : aggregation.type === "reverse_nested" ? [encodeOptionalString(aggregation.path)]
                    : aggregation.type === "global" ? []
                      : aggregation.type === "missing" ? [encodeMissingBuilder(aggregation)]
                        : aggregation.type === "children" ? [encodeChildrenBuilder(aggregation)]
                          : aggregation.type === "composite" ? [encodeCompositeBuilder(aggregation)]
        : [encodeMetricBuilder(aggregation as MetricDefinition)]),
  ]);
}

export function encodeSearchAggregationBuilders(definitions: unknown, transportVersion = DEFAULT_TRANSPORT_VERSION): Buffer {
  if (definitions === undefined) return Buffer.from([0]);
  const aggregations = parseDefinitions(definitions);
  return Buffer.concat([
    Buffer.from([1]),
    encodeTransportVInt(aggregations.length),
    ...aggregations.map((aggregation) => encodeAggregationBuilder(aggregation, transportVersion)),
    encodeTransportVInt(0),
  ]);
}

class AggregationReader {
  readonly buffer: Buffer;
  #offset: number;

  constructor(buffer: Buffer, offset: number) {
    this.buffer = buffer;
    this.#offset = offset;
  }

  get offset(): number { return this.#offset; }
  get remaining(): number { return this.buffer.length - this.#offset; }

  advance(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
      throw new RangeError("invalid Elasticsearch aggregation transport offset");
    }
    this.#offset += length;
  }

  readByte(): number {
    if (this.remaining < 1) throw new RangeError("incomplete Elasticsearch aggregation transport payload");
    return this.buffer[this.#offset++]!;
  }

  readBoolean(): boolean {
    const value = this.readByte();
    if (value !== 0 && value !== 1) throw new Error(`invalid Elasticsearch aggregation boolean [${value}]`);
    return value === 1;
  }

  readVInt(): number {
    const decoded = decodeTransportVInt(this.buffer, this.#offset);
    this.#offset += decoded.bytesRead;
    if (!Number.isSafeInteger(decoded.value) || decoded.value < 0) throw new RangeError("invalid Elasticsearch aggregation collection size");
    return decoded.value;
  }

  readCollectionSize(): number {
    const size = this.readVInt();
    if (size > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`Elasticsearch aggregation collection exceeds [${MAX_GENERIC_COLLECTION_SIZE}]`);
    return size;
  }

  readString(): string {
    const length = this.readVInt();
    if (length > this.remaining) throw new RangeError("incomplete Elasticsearch aggregation string");
    const value = this.buffer.toString("utf8", this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  readOptionalString(): string | undefined {
    return this.readBoolean() ? this.readString() : undefined;
  }

  readInt32(): number {
    if (this.remaining < 4) throw new RangeError("incomplete Elasticsearch aggregation integer");
    const value = this.buffer.readInt32BE(this.#offset);
    this.#offset += 4;
    return value;
  }

  readInt64(): bigint {
    if (this.remaining < 8) throw new RangeError("incomplete Elasticsearch aggregation long");
    const value = this.buffer.readBigInt64BE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readOptionalLong(): bigint | undefined {
    return this.readBoolean() ? this.readInt64() : undefined;
  }

  readOptionalDouble(): number | undefined {
    return this.readBoolean() ? this.readDouble() : undefined;
  }

  readVLong(): bigint {
    let value = 0n;
    let shift = 0n;
    for (let index = 0; index < 9; index += 1) {
      const byte = this.readByte();
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (value > 0x7fff_ffff_ffff_ffffn) throw new RangeError("Elasticsearch aggregation long exceeds the signed 64-bit range");
        return value;
      }
      shift += 7n;
    }
    throw new RangeError("Elasticsearch aggregation long exceeds nine bytes");
  }

  readZLong(): bigint {
    const value = this.readVLong();
    return value % 2n === 0n ? value / 2n : -(value / 2n) - 1n;
  }

  readDouble(): number {
    if (this.remaining < 8) throw new RangeError("incomplete Elasticsearch aggregation double");
    const value = this.buffer.readDoubleBE(this.#offset);
    this.#offset += 8;
    return value;
  }

  readGenericValue(depth = 0): unknown {
    if (depth > 100) throw new RangeError("Elasticsearch aggregation values cannot exceed 100 levels");
    const type = this.readByte();
    switch (type) {
      case 255: return null;
      case 0: return this.readString();
      case 1: return this.readInt32();
      case 2: {
        const value = this.readInt64();
        return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
      }
      case 3: {
        if (this.remaining < 4) throw new RangeError("incomplete Elasticsearch aggregation float");
        const value = this.buffer.readFloatBE(this.#offset);
        this.#offset += 4;
        return value;
      }
      case 4: return this.readDouble();
      case 5: return this.readBoolean();
      case 7: return Array.from({ length: this.readCollectionSize() }, () => this.readGenericValue(depth + 1));
      case 9:
      case 10: {
        const count = this.readCollectionSize();
        const value: Record<string, unknown> = {};
        for (let index = 0; index < count; index += 1) {
          const key = this.readGenericValue(depth + 1);
          if (typeof key !== "string") throw new Error("Elasticsearch aggregation maps must use string keys");
          Object.defineProperty(value, key, {
            configurable: true,
            enumerable: true,
            value: this.readGenericValue(depth + 1),
            writable: true,
          });
        }
        return value;
      }
      case 21: return this.readString(); // BytesRef composite keys carry UTF-8 keyword values.
      default: throw new Error(`unsupported Elasticsearch aggregation generic value type [${type}]`);
    }
  }

  readGenericMap(): Record<string, unknown> {
    const value = this.readGenericValue();
    if (!isRecord(value)) throw new Error("Elasticsearch composite after key must be a generic map");
    return value;
  }
}

function readMetadata(reader: AggregationReader): Record<string, unknown> | undefined {
  const value = reader.readGenericValue();
  if (value === null) return undefined;
  if (!isRecord(value)) throw new Error("Elasticsearch aggregation metadata must be a map");
  return value;
}

function readTermsOrder(reader: AggregationReader): TermsOrder {
  const firstOrder = (): TermsOrder => {
    const id = reader.readByte();
    if (id === 1) return { field: "_count", direction: "desc" };
    if (id === 2) return { field: "_count", direction: "asc" };
    if (id === 3) return { field: "_key", direction: "desc" };
    if (id === 4) return { field: "_key", direction: "asc" };
    if (id === 0) {
      const direction = reader.readBoolean() ? "asc" : "desc";
      const field = reader.readString();
      return { field, direction };
    }
    throw new Error(`unsupported Elasticsearch terms order [${id}]`);
  };
  const id = reader.readByte();
  if (id !== 0xff) {
    if (id === 1) return { field: "_count", direction: "desc" };
    if (id === 2) return { field: "_count", direction: "asc" };
    if (id === 3) return { field: "_key", direction: "desc" };
    if (id === 4) return { field: "_key", direction: "asc" };
    if (id === 0) {
      const direction = reader.readBoolean() ? "asc" : "desc";
      return { field: reader.readString(), direction };
    }
    throw new Error(`unsupported Elasticsearch terms order [${id}]`);
  }
  const count = reader.readCollectionSize();
  if (count === 0) throw new Error("Elasticsearch terms order cannot be empty");
  const first = firstOrder();
  for (let index = 1; index < count; index += 1) {
    const tieBreaker = firstOrder();
    if (index !== 1 || count !== 2 || tieBreaker.field !== "_key" || tieBreaker.direction !== "asc") {
      throw new Error("Elasticsearch terms order contains unsupported secondary sorting");
    }
  }
  return first;
}

function readLongBounds(reader: AggregationReader, name: string): Record<string, unknown> | undefined {
  if (!reader.readBoolean()) return undefined;
  const minimum = reader.readOptionalLong();
  const maximum = reader.readOptionalLong();
  const minimumAsString = reader.readOptionalString();
  const maximumAsString = reader.readOptionalString();
  const result: Record<string, unknown> = {};
  if (minimumAsString !== undefined) result.min = minimumAsString;
  else if (minimum !== undefined) result.min = safeAggregationNumber(minimum, `date histogram [${name}] minimum bound`);
  if (maximumAsString !== undefined) result.max = maximumAsString;
  else if (maximum !== undefined) result.max = safeAggregationNumber(maximum, `date histogram [${name}] maximum bound`);
  return result;
}

function readHistogramBounds(reader: AggregationReader, name: string): Record<string, number> | undefined {
  if (!reader.readBoolean()) return undefined;
  const min = reader.readOptionalDouble();
  const max = reader.readOptionalDouble();
  if (min !== undefined && !Number.isFinite(min) || max !== undefined && !Number.isFinite(max)) {
    throw new Error(`Elasticsearch histogram [${name}] bounds must be finite numbers`);
  }
  if (min !== undefined && max !== undefined && min > max) throw new Error(`Elasticsearch histogram [${name}] bounds [min] must not exceed [max]`);
  return { ...(min === undefined ? {} : { min }), ...(max === undefined ? {} : { max }) };
}

function readRangeBuilder(
  reader: AggregationReader,
  name: string,
  type: "range" | "date_range",
  metadata: Record<string, unknown> | undefined,
  children: AggregationDefinition[],
): RangeDefinition {
  const field = reader.readOptionalString();
  if (reader.readBoolean()) throw new Error(`Elasticsearch ${type} aggregation [${name}] uses an unsupported script`);
  if (reader.readBoolean()) throw new Error(`Elasticsearch ${type} aggregation [${name}] uses an unsupported value type`);
  const format = reader.readOptionalString();
  const missing = reader.readGenericValue();
  const timeZone = reader.readOptionalString();
  const count = reader.readCollectionSize();
  const ranges: RangeValue[] = [];
  for (let index = 0; index < count; index += 1) {
    const key = reader.readOptionalString();
    const fromAsString = reader.readOptionalString();
    const toAsString = reader.readOptionalString();
    const from = reader.readDouble();
    const to = reader.readDouble();
    const originalFrom = reader.readOptionalDouble();
    const originalTo = reader.readOptionalDouble();
    const lower = fromAsString ?? (originalFrom !== undefined && Number.isFinite(originalFrom)
      ? originalFrom
      : Number.isFinite(from) ? from : undefined);
    const upper = toAsString ?? (originalTo !== undefined && Number.isFinite(originalTo)
      ? originalTo
      : Number.isFinite(to) ? to : undefined);
    ranges.push({
      ...(key === undefined ? {} : { key }),
      ...(lower === undefined ? {} : { from: lower }),
      ...(upper === undefined ? {} : { to: upper }),
    });
  }
  const keyed = reader.readBoolean();
  if (field === undefined || field.length === 0) throw new Error(`Elasticsearch ${type} aggregation [${name}] requires a non-empty field`);
  if (ranges.length === 0) throw new Error(`Elasticsearch ${type} aggregation [${name}] requires at least one range`);
  if (type === "range" && timeZone !== undefined) throw new Error(`Elasticsearch range aggregation [${name}] uses an unsupported time zone`);
  if (timeZone !== undefined) {
    try { new Intl.DateTimeFormat("en-US", { timeZone }); }
    catch { throw new Error(`Elasticsearch date range aggregation [${name}] has an invalid time zone [${timeZone}]`); }
  }
  return {
    name,
    type,
    field,
    ...(format === undefined ? {} : { format }),
    ...(timeZone === undefined ? {} : { timeZone }),
    ...(missing === null ? {} : { missing }),
    ranges,
    keyed,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function readQueryBuilder(reader: AggregationReader, transportVersion: number): Record<string, unknown> {
  const decoded = decodeElasticsearchQueryBuilder(reader.buffer, reader.offset, transportVersion);
  if (decoded.bytesRead === 0) throw new Error("Elasticsearch aggregation filter query is empty");
  reader.advance(decoded.bytesRead);
  return decoded.query;
}

function readFiltersBuilder(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
  children: AggregationDefinition[],
  transportVersion: number,
): FiltersDefinition {
  const keyed = reader.readBoolean();
  const count = reader.readCollectionSize();
  if (count === 0) throw new Error(`Elasticsearch filters aggregation [${name}] requires at least one filter`);
  const filters = Array.from({ length: count }, (_, index) => ({
    key: keyed ? reader.readString() : String(index),
    filter: readQueryBuilder(reader, transportVersion),
  }));
  const otherBucket = reader.readBoolean();
  const otherBucketKey = reader.readString();
  const keyedBucket = reader.readBoolean();
  return {
    name,
    type: "filters",
    filters,
    keyed,
    keyedBucket,
    otherBucket,
    otherBucketKey,
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function readCompositeScript(reader: AggregationReader, sourceName: string): CompositeScriptDefinition {
  const typeCode = reader.readVInt();
  const type = typeCode === 0 ? "inline" : typeCode === 1 ? "stored" : undefined;
  if (type === undefined) throw new Error(`Elasticsearch composite source [${sourceName}] uses unsupported script type [${typeCode}]`);
  const lang = reader.readOptionalString();
  const sourceOrId = reader.readString();
  const rawOptions = reader.readGenericValue();
  const rawParams = reader.readGenericValue();
  const options = rawOptions === null ? undefined : rawOptions;
  if (options !== undefined && !isRecord(options)) {
    throw new Error(`Elasticsearch composite source [${sourceName}] script options must be a map`);
  }
  if (type === "inline" && options === undefined || type === "stored" && options !== undefined) {
    throw new Error(`Elasticsearch composite source [${sourceName}] has invalid script options for [${type}] script`);
  }
  if (options !== undefined && Object.entries(options).some(([, value]) => typeof value !== "string")) {
    throw new Error(`Elasticsearch composite source [${sourceName}] script options must contain strings`);
  }
  if (!isRecord(rawParams)) throw new Error(`Elasticsearch composite source [${sourceName}] script params must be a map`);
  if (sourceOrId.trim().length === 0 || lang !== undefined && lang.length === 0) {
    throw new Error(`Elasticsearch composite source [${sourceName}] uses an invalid script`);
  }
  return {
    type,
    sourceOrId,
    ...(lang === undefined ? {} : { lang }),
    ...(options === undefined ? {} : { options: options as Record<string, string> }),
    params: rawParams,
  };
}

function readCompositeValueType(reader: AggregationReader, sourceName: string): string {
  const id = reader.readByte();
  const type = [...COMPOSITE_VALUE_TYPES.values()].find((candidate) => candidate.id === id);
  if (type === undefined) throw new Error(`Elasticsearch composite source [${sourceName}] uses unsupported value type [${id}]`);
  return type.preferredName;
}

function readCompositeBuilder(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
  children: AggregationDefinition[],
): CompositeDefinition {
  const sourceCount = reader.readCollectionSize();
  if (sourceCount === 0) throw new Error(`Elasticsearch composite aggregation [${name}] requires at least one source`);
  const sourceNames = new Set<string>();
  const sources = Array.from({ length: sourceCount }, (): CompositeSourceDefinition => {
    const code = reader.readByte();
    const sourceType = code === 0 ? "terms" : code === 1 ? "date_histogram" : code === 2 ? "histogram"
      : code === 3 ? "geotile_grid" : undefined;
    if (sourceType === undefined) throw new Error(`Elasticsearch composite aggregation [${name}] uses unsupported source code [${code}]`);
    const sourceName = reader.readString();
    if (sourceName.length === 0 || sourceNames.has(sourceName)) {
      throw new Error(`Elasticsearch composite aggregation [${name}] source names must be non-empty and unique`);
    }
    sourceNames.add(sourceName);
    const field = reader.readOptionalString();
    const script = reader.readBoolean() ? readCompositeScript(reader, sourceName) : undefined;
    const valueType = reader.readBoolean() ? readCompositeValueType(reader, sourceName) : undefined;
    const missingBucket = reader.readBoolean();
    const missingOrderCode = reader.readVInt();
    const missingOrder = (["default", "first", "last"] as const)[missingOrderCode];
    if (missingOrder === undefined) throw new Error(`Elasticsearch composite source [${sourceName}] uses an unsupported missing order`);
    const orderCode = reader.readVInt();
    const order = orderCode === 0 ? "asc" : orderCode === 1 ? "desc" : undefined;
    if (order === undefined) throw new Error(`Elasticsearch composite source [${sourceName}] uses an unsupported order`);
    const format = reader.readOptionalString();
    if (field !== undefined && field.trim().length === 0) {
      throw new Error(`Elasticsearch composite source [${sourceName}] field must be a non-empty string`);
    }
    if (field === undefined && script === undefined) {
      throw new Error(`Elasticsearch composite source [${sourceName}] requires a field or script`);
    }
    if (sourceType === "terms") {
      if (format !== undefined) throw new Error(`Elasticsearch composite terms source [${sourceName}] uses an unsupported format`);
      return { sourceType, name: sourceName, ...(field === undefined ? {} : { field }), ...(script === undefined ? {} : { script }), ...(valueType === undefined ? {} : { valueType }), order, missingBucket, missingOrder };
    }
    if (sourceType === "histogram") {
      if (format !== undefined) throw new Error(`Elasticsearch composite histogram source [${sourceName}] uses an unsupported format`);
      const interval = reader.readDouble();
      if (!Number.isFinite(interval) || interval <= 0) {
        throw new Error(`Elasticsearch composite histogram source [${sourceName}] uses an invalid interval`);
      }
      return { sourceType, name: sourceName, ...(field === undefined ? {} : { field }), ...(script === undefined ? {} : { script }), ...(valueType === undefined ? {} : { valueType }), order, missingBucket, missingOrder, interval };
    }
    if (sourceType === "geotile_grid") {
      if (format !== undefined) throw new Error(`Elasticsearch composite geotile source [${sourceName}] uses an unsupported format`);
      const precision = reader.readInt32();
      if (!Number.isInteger(precision) || precision < 0 || precision > 29) {
        throw new Error(`Elasticsearch composite geotile source [${sourceName}] uses an invalid precision`);
      }
      const boundsValues = [reader.readDouble(), reader.readDouble(), reader.readDouble(), reader.readDouble()];
      const bounds = boundsValues.every(Number.isNaN)
        ? undefined
        : boundsValues.every(Number.isFinite)
          ? parseCompositeGeoTileBounds({ top: boundsValues[0], left: boundsValues[1], bottom: boundsValues[2], right: boundsValues[3] }, name, sourceName)
          : (() => { throw new Error(`Elasticsearch composite geotile source [${sourceName}] uses invalid bounds`); })();
      return { sourceType, name: sourceName, ...(field === undefined ? {} : { field }), ...(script === undefined ? {} : { script }), ...(valueType === undefined ? {} : { valueType }), order, missingBucket, missingOrder, precision, ...(bounds ? { bounds } : {}) };
    }
    const hasInterval = reader.readBoolean();
    const interval = hasInterval ? reader.readString() : undefined;
    const intervalType = reader.readVInt();
    const timeZone = reader.readOptionalString();
    const offset = reader.readInt64();
    if (interval === undefined || intervalType !== 1 && intervalType !== 2) {
      throw new Error(`Elasticsearch composite date histogram source [${sourceName}] uses an unsupported interval`);
    }
    if (offset < BigInt(Number.MIN_SAFE_INTEGER) || offset > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`Elasticsearch composite date histogram source [${sourceName}] uses an unsupported offset`);
    }
    return {
      sourceType,
      name: sourceName,
      ...(field === undefined ? {} : { field }),
      ...(script === undefined ? {} : { script }),
      ...(valueType === undefined ? {} : { valueType }),
      order,
      missingBucket,
      missingOrder,
      interval,
      calendarInterval: intervalType === 2,
      ...(timeZone === undefined ? {} : { timeZone }),
      offset: Number(offset),
      ...(format === undefined ? {} : { format }),
    };
  });
  const size = reader.readVInt();
  if (size < 1 || size > MAX_GENERIC_COLLECTION_SIZE) {
    throw new Error(`Elasticsearch composite aggregation [${name}] uses an unsupported size`);
  }
  const after = reader.readBoolean() ? reader.readGenericMap() : undefined;
  if (after !== undefined && (Object.keys(after).length !== sources.length || sources.some((source) => !Object.hasOwn(after, source.name)))) {
    throw new Error(`Elasticsearch composite aggregation [${name}] [after] must contain one value for every source`);
  }
  return {
    name,
    type: "composite",
    size,
    sources,
    ...(after === undefined ? {} : { after }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function readAggregationBuilder(reader: AggregationReader, transportVersion: number, depth = 0): AggregationDefinition {
  if (depth > 100) throw new RangeError("Elasticsearch aggregation builder nesting cannot exceed 100 levels");
  const type = reader.readString();
  const name = reader.readString();
  const childCount = reader.readCollectionSize();
  const children = Array.from({ length: childCount }, () => readAggregationBuilder(reader, transportVersion, depth + 1));
  if (reader.readCollectionSize() !== 0) throw new Error(`Elasticsearch aggregation [${name}] contains unsupported pipeline aggregations`);
  const metadata = readMetadata(reader);
  if (METRIC_TYPES.has(type)) {
    if (childCount !== 0) throw new Error(`Elasticsearch metric aggregation [${name}] contains unsupported sub-aggregations`);
    if (type === "value_count" && reader.readBoolean()) {
      throw new Error(`Elasticsearch aggregation [${name}] uses an unsupported legacy value type`);
    }
    const field = reader.readOptionalString();
    if (reader.readBoolean()) throw new Error(`Elasticsearch aggregation [${name}] uses an unsupported script`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch aggregation [${name}] uses an unsupported value type`);
    const format = reader.readOptionalString();
    if (format !== undefined) throw new Error(`Elasticsearch aggregation [${name}] uses an unsupported format`);
    const missing = reader.readGenericValue();
    if (reader.readBoolean()) throw new Error(`Elasticsearch aggregation [${name}] uses an unsupported time zone`);
    if (field === undefined || field.length === 0) throw new Error(`Elasticsearch aggregation [${name}] requires a non-empty field`);
    return {
      name,
      type: type as MetricType,
      field,
      ...(missing === null ? {} : { missing }),
      ...(metadata === undefined ? {} : { metadata }),
    };
  }
  if (type === "date_histogram") {
    const field = reader.readOptionalString();
    if (reader.readBoolean()) throw new Error(`Elasticsearch date histogram [${name}] uses an unsupported script`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch date histogram [${name}] uses an unsupported value type`);
    const format = reader.readOptionalString();
    const missing = reader.readGenericValue();
    const timeZone = reader.readOptionalString();
    const order = readTermsOrder(reader);
    const keyed = reader.readBoolean();
    const minDocCount = reader.readVLong();
    const hasInterval = reader.readBoolean();
    const interval = hasInterval ? reader.readString() : undefined;
    const intervalType = reader.readByte();
    const offset = reader.readInt64();
    const extendedBounds = readLongBounds(reader, "extended_bounds");
    const hardBounds = readLongBounds(reader, "hard_bounds");
    if (field === undefined || field.length === 0) throw new Error(`Elasticsearch date histogram [${name}] requires a non-empty field`);
    if (interval === undefined || intervalType !== 1 && intervalType !== 2) {
      throw new Error(`Elasticsearch date histogram [${name}] has an unsupported interval`);
    }
    if (minDocCount > BigInt(Number.MAX_SAFE_INTEGER) || offset < BigInt(Number.MIN_SAFE_INTEGER) || offset > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`Elasticsearch date histogram [${name}] uses values outside the supported safe integer range`);
    }
    if (order.field !== "_key" && order.field !== "_count"
      && !children.some((child) => child.name === order.field && METRIC_TYPES.has(child.type))) {
      throw new Error(`Elasticsearch date histogram [${name}] sorts on an unsupported sub-aggregation`);
    }
    return {
      name,
      type: "date_histogram",
      field,
      interval,
      calendarInterval: intervalType === 2,
      ...(timeZone === undefined ? {} : { timeZone }),
      ...(format === undefined ? {} : { format }),
      ...(missing === null ? {} : { missing }),
      offset: Number(offset),
      keyed,
      minDocCount: Number(minDocCount),
      order,
      ...(extendedBounds === undefined ? {} : { extendedBounds }),
      ...(hardBounds === undefined ? {} : { hardBounds }),
      ...(metadata === undefined ? {} : { metadata }),
      children,
    };
  }
  if (type === "histogram") {
    const field = reader.readOptionalString();
    if (reader.readBoolean()) throw new Error(`Elasticsearch histogram [${name}] uses an unsupported script`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch histogram [${name}] uses an unsupported value type`);
    const format = reader.readOptionalString();
    const missing = reader.readGenericValue();
    if (reader.readBoolean()) throw new Error(`Elasticsearch histogram [${name}] uses an unsupported time zone`);
    const order = readTermsOrder(reader);
    const keyed = reader.readBoolean();
    const minDocCount = reader.readVLong();
    const interval = reader.readDouble();
    const offset = reader.readDouble();
    const extendedBounds = readHistogramBounds(reader, "extended_bounds");
    const hardBounds = readHistogramBounds(reader, "hard_bounds");
    if (field === undefined || field.length === 0) throw new Error(`Elasticsearch histogram [${name}] requires a non-empty field`);
    if (!Number.isFinite(interval) || interval <= 0 || !Number.isFinite(offset)) {
      throw new Error(`Elasticsearch histogram [${name}] uses an invalid interval or offset`);
    }
    if (minDocCount > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`Elasticsearch histogram [${name}] uses a document count threshold outside the supported safe integer range`);
    }
    if (order.field !== "_key" && order.field !== "_count"
      && !children.some((child) => child.name === order.field && METRIC_TYPES.has(child.type))) {
      throw new Error(`Elasticsearch histogram [${name}] sorts on an unsupported sub-aggregation`);
    }
    return {
      name,
      type: "histogram",
      field,
      interval,
      offset,
      keyed,
      minDocCount: Number(minDocCount),
      order,
      ...(format === undefined ? {} : { format }),
      ...(missing === null ? {} : { missing }),
      ...(extendedBounds === undefined ? {} : { extendedBounds }),
      ...(hardBounds === undefined ? {} : { hardBounds }),
      ...(metadata === undefined ? {} : { metadata }),
      children,
    };
  }
  if (type === "range" || type === "date_range") {
    return readRangeBuilder(reader, name, type, metadata, children);
  }
  if (type === "filter") {
    return {
      name,
      type,
      filter: readQueryBuilder(reader, transportVersion),
      ...(metadata === undefined ? {} : { metadata }),
      children,
    };
  }
  if (type === "filters") return readFiltersBuilder(reader, name, metadata, children, transportVersion);
  if (type === "nested") {
    const path = reader.readString();
    if (path.trim().length === 0) throw new Error(`Elasticsearch nested aggregation [${name}] requires a non-empty path`);
    return { name, type, path, ...(metadata === undefined ? {} : { metadata }), children };
  }
  if (type === "reverse_nested") {
    const path = reader.readOptionalString();
    if (path !== undefined && path.trim().length === 0) {
      throw new Error(`Elasticsearch reverse_nested aggregation [${name}] uses an empty path`);
    }
    return { name, type, ...(path === undefined ? {} : { path }), ...(metadata === undefined ? {} : { metadata }), children };
  }
  if (type === "global") return { name, type, ...(metadata === undefined ? {} : { metadata }), children };
  if (type === "missing") {
    if (reader.readBoolean()) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported target value type`);
    const field = reader.readOptionalString();
    if (reader.readBoolean()) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported script`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported value type`);
    if (reader.readOptionalString() !== undefined) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported format`);
    if (reader.readGenericValue() !== null) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported missing value`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch missing aggregation [${name}] uses an unsupported time zone`);
    if (field === undefined || field.trim().length === 0) throw new Error(`Elasticsearch missing aggregation [${name}] requires a non-empty field`);
    return { name, type, field, ...(metadata === undefined ? {} : { metadata }), children };
  }
  if (type === "children") {
    if (reader.readOptionalString() !== undefined) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported field`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported script`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported value type`);
    if (reader.readOptionalString() !== undefined) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported format`);
    if (reader.readGenericValue() !== null) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported missing value`);
    if (reader.readBoolean()) throw new Error(`Elasticsearch children aggregation [${name}] uses an unsupported time zone`);
    const childType = reader.readString();
    if (childType.trim().length === 0) throw new Error(`Elasticsearch children aggregation [${name}] requires a non-empty type`);
    return { name, type, childType, ...(metadata === undefined ? {} : { metadata }), children };
  }
  if (type === "composite") return readCompositeBuilder(reader, name, metadata, children);
  if (type !== "terms") throw new Error(`unsupported Elasticsearch aggregation builder [${type}]`);
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported target value type`);
  const field = reader.readOptionalString();
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported script`);
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported value type`);
  const format = reader.readOptionalString();
  if (format !== undefined) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported format`);
  const missing = reader.readGenericValue();
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported time zone`);
  const size = reader.readInt32();
  const shardSize = reader.readInt32();
  const minDocCount = reader.readInt64();
  const shardMinDocCount = reader.readInt64();
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses an unsupported collection mode`);
  reader.readOptionalString(); // execution hint changes collection strategy only
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses unsupported include or exclude filters`);
  const order = readTermsOrder(reader);
  const showTermDocCountError = reader.readBoolean();
  if (reader.readBoolean()) throw new Error(`Elasticsearch terms aggregation [${name}] uses unsupported deleted-document handling`);
  if (field === undefined || field.length === 0) throw new Error(`Elasticsearch terms aggregation [${name}] requires a non-empty field`);
  if (size < 1 || size > MAX_GENERIC_COLLECTION_SIZE || (shardSize !== -1 && shardSize < 1)) {
    throw new Error(`Elasticsearch terms aggregation [${name}] uses unsupported size thresholds`);
  }
  if (minDocCount < 1n || minDocCount > BigInt(Number.MAX_SAFE_INTEGER)
    || shardMinDocCount < 0n || shardMinDocCount > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new Error(`Elasticsearch terms aggregation [${name}] uses unsupported document count thresholds`);
  }
  if (shardSize !== -1 || shardMinDocCount !== 0n) {
    throw new Error(`Elasticsearch terms aggregation [${name}] uses unsupported shard-level thresholds`);
  }
  if (order.field !== "_count" && order.field !== "_key"
    && !children.some((child) => child.name === order.field && METRIC_TYPES.has(child.type))) {
    throw new Error(`Elasticsearch terms aggregation [${name}] sorts on an unsupported sub-aggregation`);
  }
  return {
    name,
    type: "terms",
    field,
    size,
    shardSize,
    minDocCount: Number(minDocCount),
    shardMinDocCount: Number(shardMinDocCount),
    showTermDocCountError,
    order,
    ...(missing === null ? {} : { missing }),
    ...(metadata === undefined ? {} : { metadata }),
    children,
  };
}

function compositeSourceToJson(source: CompositeSourceDefinition): Record<string, unknown> {
  return {
    [source.name]: {
      [source.sourceType]: {
        ...(source.field === undefined ? {} : { field: source.field }),
        ...(source.script === undefined ? {} : { script: compositeScriptToJson(source.script) }),
        ...(source.valueType === undefined ? {} : { value_type: source.valueType }),
        order: source.order,
        missing_bucket: source.missingBucket,
        missing_order: source.missingOrder,
        ...(source.sourceType === "histogram" ? { interval: source.interval } : {}),
        ...(source.sourceType === "date_histogram" ? {
          [source.calendarInterval ? "calendar_interval" : "fixed_interval"]: source.interval,
          ...(source.timeZone === undefined ? {} : { time_zone: source.timeZone }),
          ...(source.format === undefined ? {} : { format: source.format }),
          offset: source.offset,
        } : {}),
        ...(source.sourceType === "geotile_grid" ? {
          precision: source.precision,
          ...(source.bounds === undefined ? {} : { bounds: compositeGeoTileBoundsToJson(source.bounds) }),
        } : {}),
      },
    },
  };
}

function definitionToJson(definition: AggregationDefinition): Record<string, unknown> {
  if (definition.type === "terms") {
    return {
      terms: {
        field: definition.field,
        size: definition.size,
        min_doc_count: definition.minDocCount,
        shard_min_doc_count: definition.shardMinDocCount,
        order: { [definition.order.field]: definition.order.direction },
        show_term_doc_count_error: definition.showTermDocCountError,
        ...(definition.shardSize === -1 ? {} : { shard_size: definition.shardSize }),
        ...(Object.hasOwn(definition, "missing") ? { missing: definition.missing } : {}),
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "date_histogram") {
    return {
      date_histogram: {
        field: definition.field,
        [definition.calendarInterval ? "calendar_interval" : "fixed_interval"]: definition.interval,
        ...(definition.timeZone === undefined ? {} : { time_zone: definition.timeZone }),
        ...(definition.format === undefined ? {} : { format: definition.format }),
        ...(Object.hasOwn(definition, "missing") ? { missing: definition.missing } : {}),
        offset: definition.offset,
        keyed: definition.keyed,
        min_doc_count: definition.minDocCount,
        order: { [definition.order.field]: definition.order.direction },
        ...(definition.extendedBounds === undefined ? {} : { extended_bounds: definition.extendedBounds }),
        ...(definition.hardBounds === undefined ? {} : { hard_bounds: definition.hardBounds }),
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "histogram") {
    return {
      histogram: {
        field: definition.field,
        interval: definition.interval,
        offset: definition.offset,
        keyed: definition.keyed,
        min_doc_count: definition.minDocCount,
        order: { [definition.order.field]: definition.order.direction },
        ...(definition.format === undefined ? {} : { format: definition.format }),
        ...(Object.hasOwn(definition, "missing") ? { missing: definition.missing } : {}),
        ...(definition.extendedBounds === undefined ? {} : { extended_bounds: definition.extendedBounds }),
        ...(definition.hardBounds === undefined ? {} : { hard_bounds: definition.hardBounds }),
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "range" || definition.type === "date_range") {
    return {
      [definition.type]: {
        field: definition.field,
        ...(definition.format === undefined ? {} : { format: definition.format }),
        ...(definition.type === "date_range" && definition.timeZone !== undefined ? { time_zone: definition.timeZone } : {}),
        ...(Object.hasOwn(definition, "missing") ? { missing: definition.missing } : {}),
        ranges: definition.ranges,
        keyed: definition.keyed,
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "filter") {
    return {
      filter: definition.filter,
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "filters") {
    return {
      filters: {
        filters: definition.keyed
          ? Object.fromEntries(definition.filters.map(({ key, filter }) => [key, filter]))
          : definition.filters.map(({ filter }) => filter),
        other_bucket: definition.otherBucket,
        other_bucket_key: definition.otherBucketKey,
        keyed: definition.keyedBucket,
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "nested" || definition.type === "reverse_nested") {
    return {
      [definition.type]: {
        ...(definition.type === "nested" || definition.path === undefined ? {} : { path: definition.path }),
        ...(definition.type === "nested" ? { path: definition.path } : {}),
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "global") {
    return {
      global: {},
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "missing") {
    return {
      missing: { field: definition.field },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "children") {
    return {
      children: { type: definition.childType },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "composite") {
    return {
      composite: {
        size: definition.size,
        sources: definition.sources.map(compositeSourceToJson),
        ...(definition.after === undefined ? {} : { after: definition.after }),
      },
      ...(definition.children.length === 0 ? {} : { aggs: Object.fromEntries(definition.children.map((child) => [child.name, definitionToJson(child)])) }),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  return {
    [definition.type]: { field: definition.field, ...(Object.hasOwn(definition, "missing") ? { missing: definition.missing } : {}) },
    ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
  };
}

export function decodeSearchAggregationBuilders(
  buffer: Buffer,
  offset: number,
  transportVersion = DEFAULT_TRANSPORT_VERSION,
): {
  bytesRead: number;
  definitions?: Record<string, unknown>;
} {
  const reader = new AggregationReader(buffer, offset);
  if (!reader.readBoolean()) return { bytesRead: 1 };
  const count = reader.readCollectionSize();
  if (count > MAX_AGGREGATIONS) throw new RangeError(`Elasticsearch Search supports at most [${MAX_AGGREGATIONS}] aggregations`);
  const definitions: Record<string, unknown> = {};
  for (let index = 0; index < count; index += 1) {
    const definition = readAggregationBuilder(reader, transportVersion);
    definitions[definition.name] = definitionToJson(definition);
  }
  const pipelineCount = reader.readCollectionSize();
  if (pipelineCount !== 0) throw new Error("Elasticsearch Search contains unsupported pipeline aggregations");
  return { bytesRead: reader.offset - offset, definitions };
}

function encodeMetricResult(metric: MetricDefinition, value: unknown): Buffer {
  if (!isRecord(value) || (metric.type !== "stats" && !Object.hasOwn(value, "value"))) {
    throw new TypeError(`cross-cluster Search aggregation [${metric.name}] is missing its metric value`);
  }
  const rawValue = metric.type === "stats" ? value : value.value;
  const metadata = encodeGenericValue(metric.metadata);
  if (metric.type === "value_count") {
    if (typeof rawValue !== "number" || !Number.isSafeInteger(rawValue) || rawValue < 0) {
      throw new RangeError(`cross-cluster Search aggregation [${metric.name}] value_count must be a non-negative safe integer`);
    }
    const count = BigInt(rawValue);
    return Buffer.concat([encodeString(metric.type), encodeString(metric.name), metadata, encodeVLong(count)]);
  }
  if (metric.type === "avg") {
    const state = value.__internal_shard_aggregation_state;
    if (!isRecord(state) || typeof state.sum !== "number" || typeof state.count !== "number"
      || !Number.isSafeInteger(state.count) || state.count < 0) {
      throw new TypeError(`cross-cluster Search aggregation [${metric.name}] is missing average reduction state`);
    }
    return Buffer.concat([
      encodeString(metric.type), encodeString(metric.name), metadata,
      encodeString("raw"), encodeDouble(state.sum), encodeVLong(BigInt(state.count)),
    ]);
  }
  if (metric.type === "stats") {
    const count = value.count;
    const sum = value.sum;
    if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 0 || typeof sum !== "number") {
      throw new TypeError(`cross-cluster Search aggregation [${metric.name}] returned invalid stats`);
    }
    const min = value.min === null ? Number.POSITIVE_INFINITY : value.min;
    const max = value.max === null ? Number.NEGATIVE_INFINITY : value.max;
    if (typeof min !== "number" || typeof max !== "number") {
      throw new TypeError(`cross-cluster Search aggregation [${metric.name}] returned invalid stats bounds`);
    }
    return Buffer.concat([
      encodeString(metric.type), encodeString(metric.name), metadata,
      encodeString("raw"), encodeVLong(BigInt(count)), encodeDouble(min), encodeDouble(max), encodeDouble(sum),
    ]);
  }
  if (typeof rawValue !== "number" && rawValue !== null) {
    throw new TypeError(`cross-cluster Search aggregation [${metric.name}] must return a numeric value`);
  }
  const resultValue = rawValue === null
    ? metric.type === "min" ? Number.POSITIVE_INFINITY : metric.type === "max" ? Number.NEGATIVE_INFINITY : 0
    : rawValue;
  return Buffer.concat([
    encodeString(metric.type), encodeString(metric.name), metadata,
    encodeString("raw"), encodeDouble(resultValue),
  ]);
}

function integerResult(value: unknown, label: string, minimum = 0): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${label} must be a supported integer`);
  }
  return value;
}

function encodeTermsBucket(bucket: Record<string, unknown>, keyType: "sterms" | "lterms" | "dterms", terms: TermsDefinition): Buffer {
  const docCount = integerResult(bucket.doc_count, `cross-cluster Search aggregation [${terms.name}] bucket doc_count`);
  const children = Object.fromEntries(terms.children
    .filter((child) => Object.hasOwn(bucket, child.name))
    .map((child) => [child.name, bucket[child.name]]));
  const key = bucket.key;
  let encodedKey: Buffer;
  if (keyType === "sterms") {
    if (typeof key !== "string") throw new TypeError(`cross-cluster Search aggregation [${terms.name}] contains mixed bucket key types`);
    encodedKey = encodeString(key);
  } else if (keyType === "lterms") {
    if (typeof key !== "number" || !Number.isSafeInteger(key)) {
      throw new TypeError(`cross-cluster Search aggregation [${terms.name}] contains an unsupported long bucket key`);
    }
    encodedKey = encodeInt64(key);
  } else {
    if (typeof key !== "number" || !Number.isFinite(key)) {
      throw new TypeError(`cross-cluster Search aggregation [${terms.name}] contains an unsupported double bucket key`);
    }
    encodedKey = encodeDouble(key);
  }
  return Buffer.concat([
    encodeVLong(BigInt(docCount)),
    ...(terms.showTermDocCountError ? [encodeInt64(integerResult(bucket.doc_count_error_upper_bound ?? 0, `cross-cluster Search aggregation [${terms.name}] bucket error bound`))] : []),
    encodeAggregationCollection(children, terms.children),
    encodedKey,
  ]);
}

function encodeTermsResult(terms: TermsDefinition, value: unknown): Buffer {
  if (!isRecord(value) || !Array.isArray(value.buckets)) {
    throw new TypeError(`cross-cluster Search aggregation [${terms.name}] must return buckets`);
  }
  if (value.buckets.length > MAX_GENERIC_COLLECTION_SIZE) {
    throw new RangeError(`cross-cluster Search aggregation [${terms.name}] returned too many buckets`);
  }
  const buckets = value.buckets.map((bucket) => {
    if (!isRecord(bucket) || !Object.hasOwn(bucket, "key")) {
      throw new TypeError(`cross-cluster Search aggregation [${terms.name}] returned an invalid bucket`);
    }
    return bucket;
  });
  let keyType: "sterms" | "lterms" | "dterms" | "umterms" = "umterms";
  if (buckets.length > 0) {
    const key = buckets[0]!.key;
    keyType = typeof key === "string" ? "sterms"
      : typeof key !== "number" || !Number.isFinite(key) ? "umterms"
        : Number.isSafeInteger(key) ? "lterms" : "dterms";
    if (keyType === "umterms" || buckets.some((bucket) => {
      const candidate = bucket.key;
      return keyType === "sterms" ? typeof candidate !== "string"
        : keyType === "lterms" ? typeof candidate !== "number" || !Number.isSafeInteger(candidate)
          : typeof candidate !== "number" || !Number.isFinite(candidate);
    })) {
      throw new TypeError(`cross-cluster Search aggregation [${terms.name}] contains unsupported or mixed bucket key types`);
    }
  } else {
    const hintedKeyType = (value as { [key: symbol]: unknown })[aggregationTermsKeyTypeSymbol];
    if (hintedKeyType === "sterms" || hintedKeyType === "lterms" || hintedKeyType === "dterms" || hintedKeyType === "umterms") {
      keyType = hintedKeyType;
    } else if (value.doc_count_error_upper_bound !== null) {
      keyType = "sterms";
    }
  }
  const metadata = encodeGenericValue(terms.metadata);
  const base = [
    encodeString(keyType),
    encodeString(terms.name),
    metadata,
    encodeTermsOrder(terms.order),
    encodeTermsOrder(terms.order),
    encodeTransportVInt(terms.size),
    encodeVLong(BigInt(terms.minDocCount)),
  ];
  if (keyType === "umterms") return Buffer.concat(base);
  const errorBound = integerResult(value.doc_count_error_upper_bound ?? 0, `cross-cluster Search aggregation [${terms.name}] error bound`);
  const otherDocCount = integerResult(value.sum_other_doc_count ?? 0, `cross-cluster Search aggregation [${terms.name}] sum_other_doc_count`);
  const shardSize = Math.max(terms.shardSize === -1 ? 0 : terms.shardSize, terms.size, buckets.length + 1);
  if (shardSize > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`cross-cluster Search aggregation [${terms.name}] returned too many shard buckets`);
  return Buffer.concat([
    ...base,
    encodeBoolean(true),
    encodeZLong(BigInt(errorBound)),
    encodeString("raw"),
    encodeTransportVInt(shardSize),
    encodeBoolean(terms.showTermDocCountError),
    encodeVLong(BigInt(otherDocCount)),
    encodeTransportVInt(buckets.length),
    ...buckets.map((bucket) => encodeTermsBucket(bucket, keyType as "sterms" | "lterms" | "dterms", terms)),
  ]);
}

function encodeDateHistogramRounding(histogram: DateHistogramDefinition): Buffer {
  const timeZone = histogram.timeZone ?? "UTC";
  let rounding: Buffer;
  if (histogram.calendarInterval) {
    const unitIds: Record<string, number> = {
      week: 1, "1w": 1, year: 2, "1y": 2, quarter: 3, "1q": 3, month: 4, "1M": 4,
      day: 5, "1d": 5, hour: 6, "1h": 6, minute: 7, "1m": 7, second: 8, "1s": 8, years: 9, months: 10,
    };
    const unitId = unitIds[histogram.interval];
    if (unitId === undefined) throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] uses an unsupported calendar interval`);
    rounding = Buffer.concat([Buffer.from([1, unitId]), encodeString(timeZone)]);
  } else {
    const match = /^(\d+)(ms|s|m|h|d)$/u.exec(histogram.interval);
    const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
    const width = match ? Number(match[1]) * widths[match[2]!]! : NaN;
    if (!Number.isSafeInteger(width) || width < 1) throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] uses an unsupported fixed interval`);
    rounding = Buffer.concat([Buffer.from([2]), encodeVLong(BigInt(width)), encodeString(timeZone)]);
  }
  return histogram.offset === 0
    ? rounding
    : Buffer.concat([Buffer.from([3]), rounding, encodeZLong(BigInt(histogram.offset))]);
}

function encodeDateHistogramRoundedBounds(
  bounds: Record<string, unknown> | undefined,
  histogram: DateHistogramDefinition,
): Buffer {
  if (bounds === undefined) return encodeBoolean(false);
  const roundBound = (value: unknown): number | undefined => {
    if (value === undefined) return undefined;
    const text = String(value);
    const epoch = typeof value === "number" ? value : /^-?\d{10,}$/u.test(text) ? Number(text) : Date.parse(text);
    if (!Number.isSafeInteger(epoch)) throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] bounds must be parseable date values`);
    return dateHistogramBucketKey(epoch, histogram.interval, histogram.calendarInterval, histogram.timeZone ?? "UTC", histogram.offset);
  };
  const minimum = roundBound(bounds.min);
  const maximum = roundBound(bounds.max);
  return Buffer.concat([
    encodeBoolean(true),
    encodeOptionalLong(minimum),
    encodeOptionalLong(maximum),
    encodeOptionalString(undefined),
    encodeOptionalString(undefined),
  ]);
}

function emptyMetricResult(metric: MetricDefinition): Record<string, unknown> {
  if (metric.type === "avg") return { value: null, __internal_shard_aggregation_state: { sum: 0, count: 0 } };
  if (metric.type === "stats") return { count: 0, min: null, max: null, avg: null, sum: 0 };
  return { value: metric.type === "min" || metric.type === "max" ? null : 0 };
}

function resultBuckets(value: unknown): Record<string, unknown>[] {
  if (!isRecord(value)) return [];
  const rawBuckets = value.buckets;
  const values = Array.isArray(rawBuckets) ? rawBuckets : Object.values(isRecord(rawBuckets) ? rawBuckets : {});
  return values.filter(isRecord);
}

function termsResultKeyType(values: unknown[]): TermsResultKeyType | undefined {
  let sawUnmapped = false;
  let sawMappedEmpty = false;
  for (const value of values) {
    if (!isRecord(value)) continue;
    const hintedKeyType = (value as { [key: symbol]: unknown })[aggregationTermsKeyTypeSymbol];
    if (hintedKeyType === "sterms" || hintedKeyType === "lterms" || hintedKeyType === "dterms" || hintedKeyType === "umterms") {
      return hintedKeyType;
    }
    const buckets = resultBuckets(value);
    if (buckets.length > 0) {
      const key = buckets[0]!.key;
      if (typeof key === "string") return "sterms";
      if (typeof key === "number" && Number.isSafeInteger(key)) return "lterms";
      if (typeof key === "number" && Number.isFinite(key)) return "dterms";
    }
    if (value.doc_count_error_upper_bound === null) sawUnmapped = true;
    else if (Array.isArray(value.buckets) || isRecord(value.buckets)) sawMappedEmpty = true;
  }
  if (sawMappedEmpty) return "sterms";
  return sawUnmapped ? "umterms" : undefined;
}

function emptyChildKeyTypes(
  definition: AggregationDefinition,
  values: unknown[],
): EmptyChildKeyTypes {
  if (definition.type !== "terms" && definition.type !== "date_histogram" && definition.type !== "histogram") return {};
  const childValues = new Map(definition.children.map((child) => [
    child.name,
    values.flatMap((value) => resultBuckets(value).flatMap((bucket) => Object.hasOwn(bucket, child.name) ? [bucket[child.name]] : [])),
  ]));
  const result: EmptyChildKeyTypes = {};
  for (const child of definition.children) {
    const valuesForChild = childValues.get(child.name) ?? [];
    if (child.type === "terms") {
      const keyType = termsResultKeyType(valuesForChild);
      if (keyType !== undefined) result[child.name] = keyType;
    } else if (child.type === "date_histogram" || child.type === "histogram") {
      result[child.name] = emptyChildKeyTypes(child, valuesForChild);
    }
  }
  return result;
}

function emptyAggregationResult(
  definition: AggregationDefinition,
  templateValues: unknown[] = [],
  inheritedKeyTypes?: TermsResultKeyType | EmptyChildKeyTypes,
): Record<string, unknown> {
  if (definition.type === "terms") {
    const result = { doc_count_error_upper_bound: 0, sum_other_doc_count: 0, buckets: [] };
    const keyType = typeof inheritedKeyTypes === "string" ? inheritedKeyTypes : termsResultKeyType(templateValues);
    if (keyType !== undefined) Object.defineProperty(result, aggregationTermsKeyTypeSymbol, { value: keyType });
    return result;
  }
  if (definition.type === "date_histogram") {
    const result = { buckets: definition.keyed ? {} : [] };
    const inferredTypes = emptyChildKeyTypes(definition, templateValues);
    const inheritedTypes = typeof inheritedKeyTypes === "object" ? inheritedKeyTypes : {};
    Object.defineProperty(result, aggregationEmptyChildKeyTypesSymbol, { value: { ...inferredTypes, ...inheritedTypes } });
    return result;
  }
  if (definition.type === "histogram") {
    const result = { buckets: definition.keyed ? {} : [] };
    const inferredTypes = emptyChildKeyTypes(definition, templateValues);
    const inheritedTypes = typeof inheritedKeyTypes === "object" ? inheritedKeyTypes : {};
    Object.defineProperty(result, aggregationEmptyChildKeyTypesSymbol, { value: { ...inferredTypes, ...inheritedTypes } });
    return result;
  }
  if (definition.type === "filter") {
    return {
      doc_count: 0,
      ...Object.fromEntries(definition.children.map((child) => [child.name, emptyAggregationResult(child)])),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "filters") {
    const keys = definition.filters.map(({ key }) => key);
    if (definition.otherBucket) keys.push(definition.otherBucketKey);
    const buckets = keys.map((key) => ({
      doc_count: 0,
      ...Object.fromEntries(definition.children.map((child) => [child.name, emptyAggregationResult(child)])),
    }));
    if (definition.keyed && definition.keyedBucket) {
      return {
        buckets: Object.fromEntries(keys.map((key, index) => [key, buckets[index]])),
        ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
      };
    }
    return {
      buckets: definition.keyed ? buckets.map((bucket, index) => ({ key: keys[index], ...bucket })) : buckets,
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "nested" || definition.type === "reverse_nested"
    || definition.type === "global" || definition.type === "missing" || definition.type === "children") {
    return {
      doc_count: 0,
      ...Object.fromEntries(definition.children.map((child) => [child.name, emptyAggregationResult(child)])),
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  if (definition.type === "composite") {
    return {
      buckets: [],
      ...(definition.metadata === undefined ? {} : { meta: definition.metadata }),
    };
  }
  return emptyMetricResult(definition as MetricDefinition);
}

function encodeDateHistogramBucket(bucket: Record<string, unknown>, histogram: DateHistogramDefinition): Buffer {
  if (typeof bucket.key !== "number" || !Number.isSafeInteger(bucket.key)) {
    throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] bucket key must be integer epoch milliseconds`);
  }
  const children = Object.fromEntries(histogram.children
    .filter((child) => Object.hasOwn(bucket, child.name))
    .map((child) => [child.name, bucket[child.name]]));
  return Buffer.concat([
    encodeInt64(bucket.key),
    encodeVLong(BigInt(integerResult(bucket.doc_count, `cross-cluster Search date histogram [${histogram.name}] bucket doc_count`))),
    encodeAggregationCollection(children, histogram.children),
  ]);
}

function encodeDateHistogramResult(histogram: DateHistogramDefinition, rawValue: unknown): Buffer {
  if (!isRecord(rawValue)) throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] must return a bucket object`);
  const rawBuckets = Array.isArray(rawValue.buckets)
    ? rawValue.buckets
    : Object.values(isRecord(rawValue.buckets) ? rawValue.buckets : {});
  if (rawBuckets.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`cross-cluster Search date histogram [${histogram.name}] returned too many buckets`);
  const buckets = rawBuckets.map((bucket) => {
    if (!isRecord(bucket)) throw new TypeError(`cross-cluster Search date histogram [${histogram.name}] returned an invalid bucket`);
    return bucket;
  });
  const metadata = encodeGenericValue(histogram.metadata);
  const inheritedChildKeyTypes = (rawValue as { [key: symbol]: unknown })[aggregationEmptyChildKeyTypesSymbol];
  const emptyChildKeyTypes = isRecord(inheritedChildKeyTypes) ? inheritedChildKeyTypes : {};
  const childrenForEmptyBucket = Object.fromEntries(histogram.children.map((child) => {
    const childValues = buckets.flatMap((bucket) => Object.hasOwn(bucket, child.name) ? [bucket[child.name]] : []);
    const inheritedKeyTypes = emptyChildKeyTypes[child.name];
    const isTermsKeyType = inheritedKeyTypes === "sterms" || inheritedKeyTypes === "lterms"
      || inheritedKeyTypes === "dterms" || inheritedKeyTypes === "umterms";
    return [child.name, emptyAggregationResult(child, childValues,
      isTermsKeyType || isRecord(inheritedKeyTypes) ? inheritedKeyTypes as TermsResultKeyType | EmptyChildKeyTypes : undefined)];
  }));
  const emptyBucketInfo = histogram.minDocCount === 0
    ? Buffer.concat([
      encodeDateHistogramRounding(histogram),
      encodeAggregationCollection(childrenForEmptyBucket, histogram.children),
      encodeDateHistogramRoundedBounds(histogram.extendedBounds, histogram),
    ])
    : Buffer.alloc(0);
  const pattern = histogram.format ?? "strict_date_optional_time||epoch_millis";
  const dateTimeFormat = Buffer.concat([
    encodeString("date_time"),
    encodeString(pattern),
    encodeString(""), // Locale.ROOT
    encodeString(histogram.timeZone ?? "UTC"),
    encodeTransportVInt(0), // millisecond resolution
    encodeBoolean(false), // format sort values
  ]);
  return Buffer.concat([
    encodeString("date_histogram"),
    encodeString(histogram.name),
    metadata,
    encodeTermsOrder(histogram.order),
    encodeVLong(BigInt(histogram.minDocCount)),
    emptyBucketInfo,
    encodeInt64(histogram.offset),
    dateTimeFormat,
    encodeBoolean(histogram.keyed),
    encodeBoolean(false), // no downsampled-results offset
    encodeTransportVInt(buckets.length),
    ...buckets.map((bucket) => encodeDateHistogramBucket(bucket, histogram)),
  ]);
}

function encodeHistogramBucket(bucket: Record<string, unknown>, histogram: HistogramDefinition): Buffer {
  if (typeof bucket.key !== "number" || !Number.isFinite(bucket.key)) {
    throw new TypeError(`cross-cluster Search histogram [${histogram.name}] bucket key must be a finite number`);
  }
  const children = Object.fromEntries(histogram.children
    .filter((child) => Object.hasOwn(bucket, child.name))
    .map((child) => [child.name, bucket[child.name]]));
  return Buffer.concat([
    encodeDouble(bucket.key),
    encodeVLong(BigInt(integerResult(bucket.doc_count, `cross-cluster Search histogram [${histogram.name}] bucket doc_count`))),
    encodeAggregationCollection(children, histogram.children),
  ]);
}

function encodeHistogramResult(histogram: HistogramDefinition, rawValue: unknown): Buffer {
  if (!isRecord(rawValue)) throw new TypeError(`cross-cluster Search histogram [${histogram.name}] must return a bucket object`);
  const rawBuckets = Array.isArray(rawValue.buckets)
    ? rawValue.buckets
    : Object.values(isRecord(rawValue.buckets) ? rawValue.buckets : {});
  if (rawBuckets.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`cross-cluster Search histogram [${histogram.name}] returned too many buckets`);
  const buckets = rawBuckets.map((bucket) => {
    if (!isRecord(bucket)) throw new TypeError(`cross-cluster Search histogram [${histogram.name}] returned an invalid bucket`);
    return bucket;
  }).sort((left, right) => Number(left.key) - Number(right.key));
  const metadata = encodeGenericValue(histogram.metadata);
  const inheritedChildKeyTypes = (rawValue as { [key: symbol]: unknown })[aggregationEmptyChildKeyTypesSymbol];
  const emptyChildKeyTypes = isRecord(inheritedChildKeyTypes) ? inheritedChildKeyTypes : {};
  const childrenForEmptyBucket = Object.fromEntries(histogram.children.map((child) => {
    const childValues = buckets.flatMap((bucket) => Object.hasOwn(bucket, child.name) ? [bucket[child.name]] : []);
    const inheritedKeyTypes = emptyChildKeyTypes[child.name];
    const isTermsKeyType = inheritedKeyTypes === "sterms" || inheritedKeyTypes === "lterms"
      || inheritedKeyTypes === "dterms" || inheritedKeyTypes === "umterms";
    return [child.name, emptyAggregationResult(child, childValues,
      isTermsKeyType || isRecord(inheritedKeyTypes) ? inheritedKeyTypes as TermsResultKeyType | EmptyChildKeyTypes : undefined)];
  }));
  const emptyBucketInfo = histogram.minDocCount === 0
    ? Buffer.concat([
      encodeDouble(histogram.interval),
      encodeDouble(histogram.offset),
      encodeDouble(histogram.extendedBounds?.min ?? Number.POSITIVE_INFINITY),
      encodeDouble(histogram.extendedBounds?.max ?? Number.NEGATIVE_INFINITY),
      encodeAggregationCollection(childrenForEmptyBucket, histogram.children),
    ])
    : Buffer.alloc(0);
  const format = histogram.format === undefined
    ? encodeString("raw")
    : Buffer.concat([encodeString("decimal"), encodeString(histogram.format)]);
  return Buffer.concat([
    encodeString("histogram"),
    encodeString(histogram.name),
    metadata,
    encodeTermsOrder(histogram.order),
    encodeVLong(BigInt(histogram.minDocCount)),
    emptyBucketInfo,
    format,
    encodeBoolean(histogram.keyed),
    encodeTransportVInt(buckets.length),
    ...buckets.map((bucket) => encodeHistogramBucket(bucket, histogram)),
  ]);
}

interface RangeFormat {
  type: "raw" | "decimal" | "date_time";
  pattern?: string;
  timeZone?: string;
}

function rangeFormat(range: RangeDefinition, buckets: Record<string, unknown>[]): RangeFormat {
  const pattern = range.format;
  const looksLikeDateFormat = pattern !== undefined
    && (/^(?:strict_)?(?:date|time|epoch_)/iu.test(pattern) || /[yMdHhmsSE]/u.test(pattern));
  const hasFormattedDateBounds = buckets.some((bucket) =>
    typeof bucket.from_as_string === "string" || typeof bucket.to_as_string === "string");
  if (range.type === "date_range" || looksLikeDateFormat || pattern === undefined && hasFormattedDateBounds) {
    return {
      type: "date_time",
      pattern: pattern ?? "strict_date_optional_time||epoch_millis",
      timeZone: range.timeZone ?? "UTC",
    };
  }
  if (pattern !== undefined) return { type: "decimal", pattern };
  return { type: "raw" };
}

function encodeRangeFormat(format: RangeFormat): Buffer {
  if (format.type === "raw") return encodeString("raw");
  if (format.type === "decimal") return Buffer.concat([encodeString("decimal"), encodeString(format.pattern ?? "")]);
  return Buffer.concat([
    encodeString("date_time"),
    encodeString(format.pattern ?? "strict_date_optional_time||epoch_millis"),
    encodeString("ROOT"),
    encodeString(format.timeZone ?? "UTC"),
    encodeTransportVInt(0), // millisecond resolution
    encodeBoolean(false), // do not format sort values
  ]);
}

function javaDoubleString(value: number): string {
  if (Object.is(value, -0)) return "-0.0";
  if (Number.isInteger(value) && Math.abs(value) < 1e21) return `${value}.0`;
  return String(value);
}

function formattedRangeBound(value: number, format: RangeFormat): string | undefined {
  if (!Number.isFinite(value)) return undefined;
  if (format.type === "decimal") return formatDecimalBucketKey(value, format.pattern ?? "");
  if (format.type === "date_time") {
    return dateHistogramBucketKeyAsString(value, { format: format.pattern }, format.timeZone ?? "UTC");
  }
  return javaDoubleString(value);
}

function generatedRangeKey(from: number, to: number, format: RangeFormat): string {
  return `${formattedRangeBound(from, format) ?? "*"}-${formattedRangeBound(to, format) ?? "*"}`;
}

function rangeBuckets(value: unknown, name: string): Array<{ mapKey?: string; bucket: Record<string, unknown> }> {
  if (!isRecord(value)) throw new TypeError(`cross-cluster Search range [${name}] must return a bucket object`);
  const rawBuckets: Array<{ mapKey?: string; bucket: unknown }> = Array.isArray(value.buckets)
    ? value.buckets.map((bucket) => ({ bucket }))
    : Object.entries(isRecord(value.buckets) ? value.buckets : {}).map(([mapKey, bucket]) => ({ mapKey, bucket }));
  if (rawBuckets.length > MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`cross-cluster Search range [${name}] returned too many buckets`);
  return rawBuckets.map(({ mapKey, bucket }) => {
    if (!isRecord(bucket)) throw new TypeError(`cross-cluster Search range [${name}] returned an invalid bucket`);
    return { ...(mapKey === undefined ? {} : { mapKey }), bucket };
  });
}

function encodeRangeResult(range: RangeDefinition, rawValue: unknown): Buffer {
  const entries = rangeBuckets(rawValue, range.name);
  const buckets = entries.map(({ bucket }) => bucket);
  const format = rangeFormat(range, buckets);
  const encodedBuckets = entries.map(({ mapKey, bucket }) => {
    const from = typeof bucket.from === "number" && Number.isFinite(bucket.from) ? bucket.from : Number.NEGATIVE_INFINITY;
    const to = typeof bucket.to === "number" && Number.isFinite(bucket.to) ? bucket.to : Number.POSITIVE_INFINITY;
    const outputKey = typeof bucket.key === "string" ? bucket.key : mapKey;
    const configuredKey = range.ranges.find((entry) => entry.key !== undefined && entry.key === outputKey)?.key;
    const children = Object.fromEntries(range.children
      .filter((child) => Object.hasOwn(bucket, child.name))
      .map((child) => [child.name, bucket[child.name]]));
    const docCount = integerResult(bucket.doc_count, `cross-cluster Search range [${range.name}] bucket doc_count`);
    return Buffer.concat([
      encodeOptionalString(configuredKey),
      encodeDouble(from),
      encodeOptionalDouble(from),
      encodeDouble(to),
      encodeOptionalDouble(to),
      encodeVLong(BigInt(docCount)),
      encodeAggregationCollection(children, range.children),
    ]);
  });
  return Buffer.concat([
    encodeString(range.type),
    encodeString(range.name),
    encodeGenericValue(range.metadata),
    encodeRangeFormat(format),
    encodeBoolean(range.keyed),
    encodeTransportVInt(encodedBuckets.length),
    ...encodedBuckets,
  ]);
}

function filterResultChildren(definition: { children: AggregationDefinition[] }, bucket: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(definition.children
    .filter((child) => Object.hasOwn(bucket, child.name))
    .map((child) => [child.name, bucket[child.name]]));
}

function encodeSingleBucketResult(
  definition: FilterDefinition | NestedDefinition | ReverseNestedDefinition | GlobalDefinition | MissingDefinition | ChildrenDefinition,
  rawValue: unknown,
): Buffer {
  if (!isRecord(rawValue)) throw new TypeError(`cross-cluster Search ${definition.type} aggregation [${definition.name}] must return a bucket object`);
  return Buffer.concat([
    encodeString(definition.type),
    encodeString(definition.name),
    encodeGenericValue(definition.metadata),
    encodeVLong(BigInt(integerResult(rawValue.doc_count, `cross-cluster Search ${definition.type} [${definition.name}] doc_count`))),
    encodeAggregationCollection(filterResultChildren(definition, rawValue), definition.children),
  ]);
}

function filtersResultBucket(
  buckets: unknown,
  key: string,
  index: number,
  keyedInput: boolean,
  name: string,
): Record<string, unknown> {
  if (Array.isArray(buckets)) {
    const exact = keyedInput ? buckets.find((candidate) => isRecord(candidate) && candidate.key === key) : undefined;
    const candidate = exact ?? buckets[index];
    if (isRecord(candidate)) return candidate;
  } else if (isRecord(buckets)) {
    const candidate = buckets[key];
    if (isRecord(candidate)) return candidate;
    const exact = Object.values(buckets).find((bucket) => isRecord(bucket) && bucket.key === key);
    if (isRecord(exact)) return exact;
  }
  throw new TypeError(`cross-cluster Search filters [${name}] is missing bucket [${key}]`);
}

function encodeFiltersResult(definition: FiltersDefinition, rawValue: unknown): Buffer {
  if (!isRecord(rawValue)) throw new TypeError(`cross-cluster Search filters [${definition.name}] must return a bucket object`);
  const bucketsValue = rawValue.buckets;
  const keyedFilters = definition.filters.map(({ key }) => key);
  const bucketKeys = definition.otherBucket ? [...keyedFilters, definition.otherBucketKey] : keyedFilters;
  const encodedBuckets = bucketKeys.map((key, index) => {
    const bucket = filtersResultBucket(bucketsValue, key, index, definition.keyed, definition.name);
    return Buffer.concat([
      encodeOptionalString(key),
      encodeVLong(BigInt(integerResult(bucket.doc_count, `cross-cluster Search filters [${definition.name}] bucket doc_count`))),
      encodeAggregationCollection(filterResultChildren(definition, bucket), definition.children),
    ]);
  });
  return Buffer.concat([
    encodeString(definition.type),
    encodeString(definition.name),
    encodeGenericValue(definition.metadata),
    encodeBoolean(definition.keyed),
    encodeBoolean(definition.keyedBucket),
    encodeTransportVInt(encodedBuckets.length),
    ...encodedBuckets,
  ]);
}

function encodeCompositeDocValueFormat(source: CompositeSourceDefinition): Buffer {
  if (source.sourceType === "geotile_grid") return encodeString("geo_tile");
  if (source.sourceType !== "date_histogram" || source.format === undefined) return encodeString("raw");
  return Buffer.concat([
    encodeString("date_time"),
    encodeString(source.format ?? "strict_date_optional_time||epoch_millis"),
    encodeString(""), // Locale.ROOT
    encodeString(source.timeZone ?? "UTC"),
    encodeTransportVInt(0), // millisecond resolution
    encodeBoolean(false), // do not format sort values
  ]);
}

function compositeDateKeyValue(value: unknown, source: CompositeDateHistogramSource): unknown {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value !== "string") throw new TypeError(`cross-cluster Search composite date key [${source.name}] must be a date string or integer`);
  const format = source.format?.split("||").map((part) => part.trim()) ?? [];
  for (const pattern of format) {
    if (pattern === "epoch_millis" && /^-?\d+$/u.test(value)) {
      const milliseconds = Number(value);
      if (Number.isSafeInteger(milliseconds)) return milliseconds;
    }
    if (pattern === "epoch_second" && /^-?\d+$/u.test(value)) {
      const milliseconds = Number(value) * 1_000;
      if (Number.isSafeInteger(milliseconds)) return milliseconds;
    }
  }
  const timestamp = Date.parse(value);
  if (!Number.isSafeInteger(timestamp)) throw new TypeError(`cross-cluster Search composite date key [${source.name}] is invalid`);
  return timestamp;
}

function compositeKeyValues(key: unknown, sources: CompositeSourceDefinition[], label: string): unknown[] {
  if (!isRecord(key)) throw new TypeError(`cross-cluster Search composite ${label} must be an object`);
  return sources.map((source) => {
    if (!Object.hasOwn(key, source.name)) throw new TypeError(`cross-cluster Search composite ${label} is missing [${source.name}]`);
    const value = key[source.name];
    if (value === null && !source.missingBucket) {
      throw new TypeError(`cross-cluster Search composite ${label} [${source.name}] requires [missing_bucket] for null values`);
    }
    return source.sourceType === "date_histogram" && value !== null ? compositeDateKeyValue(value, source) : value;
  });
}

function encodeCompositeKeyValue(value: unknown, source: CompositeSourceDefinition): Buffer {
  if (source.sourceType === "terms" && typeof value === "string") {
    return Buffer.concat([Buffer.from([21]), encodeString(value)]);
  }
  if (source.sourceType === "geotile_grid" && value !== null) {
    const gridId = convertEsqlSpatialGridValue(value, "geotile");
    if (typeof gridId !== "bigint") {
      throw new TypeError(`cross-cluster Search composite geotile key [${source.name}] must use a valid zoom/x/y string`);
    }
    return Buffer.concat([Buffer.from([2]), encodeInt64(gridId)]);
  }
  return encodeGenericValue(value);
}

function encodeCompositeKey(key: unknown, sources: CompositeSourceDefinition[], label: string): Buffer {
  const values = compositeKeyValues(key, sources, label);
  return Buffer.concat([
    encodeTransportVInt(values.length),
    ...values.map((value, index) => encodeCompositeKeyValue(value, sources[index]!)),
  ]);
}

function encodeCompositeResult(definition: CompositeDefinition, rawValue: unknown): Buffer {
  if (!isRecord(rawValue)) throw new TypeError(`cross-cluster Search composite [${definition.name}] must return a bucket object`);
  const buckets = resultBuckets(rawValue);
  const afterKey = rawValue.after_key ?? buckets.at(-1)?.key;
  const encodedBuckets = buckets.map((bucket) => Buffer.concat([
    encodeCompositeKey(bucket.key, definition.sources, `bucket key [${definition.name}]`),
    encodeVLong(BigInt(integerResult(bucket.doc_count, `cross-cluster Search composite [${definition.name}] bucket doc_count`))),
    encodeAggregationCollection(filterResultChildren(definition, bucket), definition.children),
  ]));
  return Buffer.concat([
    encodeString(definition.type),
    encodeString(definition.name),
    encodeGenericValue(definition.metadata),
    encodeTransportVInt(definition.size),
    encodeTransportVInt(definition.sources.length),
    ...definition.sources.map((source) => encodeString(source.name)),
    ...definition.sources.map(encodeCompositeDocValueFormat),
    encodeTransportVInt(definition.sources.length),
    ...definition.sources.map((source) => encodeInt32(source.order === "asc" ? 1 : -1)),
    encodeTransportVInt(definition.sources.length),
    ...definition.sources.map((source) => encodeTransportVInt(source.missingOrder === "default" ? 0 : source.missingOrder === "first" ? 1 : 2)),
    encodeTransportVInt(0), // no per-bucket date formats
    encodeTransportVInt(encodedBuckets.length),
    ...encodedBuckets,
    encodeBoolean(afterKey !== undefined),
    ...(afterKey === undefined ? [] : [encodeCompositeKey(afterKey, definition.sources, `after key [${definition.name}]`)]),
    encodeBoolean(false), // not early terminated
  ]);
}

function encodeAggregationResult(definition: AggregationDefinition, value: unknown): Buffer {
  if (definition.type === "terms") return encodeTermsResult(definition, value);
  if (definition.type === "date_histogram") return encodeDateHistogramResult(definition, value);
  if (definition.type === "histogram") return encodeHistogramResult(definition, value);
  if (definition.type === "range" || definition.type === "date_range") return encodeRangeResult(definition, value);
  if (definition.type === "filter" || definition.type === "nested" || definition.type === "reverse_nested"
    || definition.type === "global" || definition.type === "missing" || definition.type === "children") {
    return encodeSingleBucketResult(definition, value);
  }
  if (definition.type === "filters") return encodeFiltersResult(definition, value);
  if (definition.type === "composite") return encodeCompositeResult(definition, value);
  return encodeMetricResult(definition as MetricDefinition, value);
}

function encodeAggregationCollection(
  values: Record<string, unknown>,
  definitions: AggregationDefinition[],
): Buffer {
  const definitionByName = new Map(definitions.map((definition) => [definition.name, definition]));
  const entries = Object.entries(values);
  if (entries.length > MAX_AGGREGATIONS) throw new RangeError(`cross-cluster Search returned more than [${MAX_AGGREGATIONS}] aggregations`);
  return Buffer.concat([
    encodeTransportVInt(entries.length),
    ...entries.map(([name, value]) => {
      const definition = definitionByName.get(name);
      if (definition === undefined) throw new TypeError(`cross-cluster Search aggregation result [${name}] has no supported request definition`);
      return encodeAggregationResult(definition, value);
    }),
  ]);
}

export function encodeSearchAggregationResults(
  results: Record<string, unknown> | undefined,
  definitions: unknown,
): Buffer {
  if (results === undefined) return Buffer.from([0]);
  const metrics = parseDefinitions(definitions);
  if (!isRecord(results)) throw new TypeError("cross-cluster Search aggregation results must be an object");
  return Buffer.concat([
    Buffer.from([1]),
    encodeAggregationCollection(results, metrics),
  ]);
}

function safeAggregationNumber(value: bigint, label: string): number {
  if (value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`Elasticsearch ${label} exceeds the safe integer range`);
  }
  return Number(value);
}

function decodeMetricResult(reader: AggregationReader, type: MetricType, name: string, metadata: Record<string, unknown> | undefined): Record<string, unknown> {
  let aggregation: Record<string, unknown>;
  if (type === "value_count") {
    aggregation = { value: safeAggregationNumber(reader.readVLong(), `aggregation [${name}] value_count`) };
  } else if (type === "avg") {
    const format = reader.readString();
    if (format !== "raw") throw new Error(`unsupported Elasticsearch aggregation result format [${format}]`);
    const sum = reader.readDouble();
    const averageCount = reader.readVLong();
    aggregation = { value: averageCount === 0n ? null : sum / Number(averageCount) };
    Object.defineProperty(aggregation, "__internal_shard_aggregation_state", {
      configurable: true,
      enumerable: false,
      value: { sum, count: safeAggregationNumber(averageCount, `aggregation [${name}] average count`) },
    });
  } else if (type === "stats") {
    const format = reader.readString();
    if (format !== "raw") throw new Error(`unsupported Elasticsearch aggregation result format [${format}]`);
    const statsCount = reader.readVLong();
    const minimum = reader.readDouble();
    const maximum = reader.readDouble();
    const sum = reader.readDouble();
    aggregation = {
      count: safeAggregationNumber(statsCount, `aggregation [${name}] stats count`),
      min: statsCount === 0n || minimum === Number.POSITIVE_INFINITY ? null : minimum,
      max: statsCount === 0n || maximum === Number.NEGATIVE_INFINITY ? null : maximum,
      avg: statsCount === 0n ? null : sum / Number(statsCount),
      sum,
    };
  } else {
    const format = reader.readString();
    if (format !== "raw") throw new Error(`unsupported Elasticsearch aggregation result format [${format}]`);
    let value = reader.readDouble();
    if ((type === "min" && value === Number.POSITIVE_INFINITY) || (type === "max" && value === Number.NEGATIVE_INFINITY)) {
      value = Number.NaN;
    }
    aggregation = { value: Number.isNaN(value) ? null : value };
  }
  if (metadata !== undefined) aggregation.meta = metadata;
  return aggregation;
}

function readRounding(reader: AggregationReader, depth = 0): void {
  if (depth > 8) throw new RangeError("Elasticsearch date histogram rounding nesting is too deep");
  const id = reader.readByte();
  if (id === 1) {
    const unit = reader.readByte();
    if (unit < 1 || unit > 10) throw new Error(`unsupported Elasticsearch date histogram time unit [${unit}]`);
    reader.readString(); // time zone
    return;
  }
  if (id === 2) {
    const interval = reader.readVLong();
    if (interval < 1n) throw new Error("Elasticsearch date histogram rounding interval must be positive");
    reader.readString(); // time zone
    return;
  }
  if (id === 3) {
    readRounding(reader, depth + 1);
    reader.readZLong();
    return;
  }
  throw new Error(`unsupported Elasticsearch date histogram rounding type [${id}]`);
}

function readDateHistogramFormat(reader: AggregationReader): { pattern?: string; timeZone?: string } {
  const type = reader.readString();
  if (type === "raw") return {};
  if (type !== "date_time") throw new Error(`unsupported Elasticsearch date histogram format [${type}]`);
  const pattern = reader.readString();
  reader.readString(); // locale
  const timeZone = reader.readString();
  const resolution = reader.readVInt();
  if (resolution > 1) throw new Error(`unsupported Elasticsearch date histogram date resolution [${resolution}]`);
  reader.readBoolean(); // format sort values
  return { pattern, timeZone };
}

interface HistogramFormat {
  type: "raw" | "decimal" | "date_time";
  pattern?: string;
  timeZone?: string;
}

function readHistogramFormat(reader: AggregationReader): HistogramFormat {
  const type = reader.readString();
  if (type === "raw") return { type };
  if (type === "decimal") return { type, pattern: reader.readString() };
  if (type === "date_time") return { type, ...readDateHistogramFormatAfterType(reader) };
  throw new Error(`unsupported Elasticsearch histogram format [${type}]`);
}

function readDateHistogramFormatAfterType(reader: AggregationReader): { pattern: string; timeZone: string } {
  const pattern = reader.readString();
  reader.readString(); // locale
  const timeZone = reader.readString();
  const resolution = reader.readVInt();
  if (resolution > 1) throw new Error(`unsupported Elasticsearch histogram date resolution [${resolution}]`);
  reader.readBoolean(); // format sort values
  return { pattern, timeZone };
}

function readRangeFormat(reader: AggregationReader): RangeFormat {
  const type = reader.readString();
  if (type === "raw") return { type };
  if (type === "decimal") return { type, pattern: reader.readString() };
  if (type === "date_time") return { type, ...readDateHistogramFormatAfterType(reader) };
  throw new Error(`unsupported Elasticsearch range aggregation format [${type}]`);
}

function formatDecimalBucketKey(key: number, pattern: string): string {
  const [integerPattern = "", fractionPattern = ""] = pattern.split(".", 2);
  const minimumFractionDigits = [...fractionPattern].filter((character) => character === "0").length;
  const maximumFractionDigits = [...fractionPattern].filter((character) => character === "0" || character === "#").length;
  const options: Intl.NumberFormatOptions = {
    useGrouping: integerPattern.includes(","),
    minimumFractionDigits,
    maximumFractionDigits: Math.max(minimumFractionDigits, maximumFractionDigits),
  };
  return new Intl.NumberFormat("en-US", options).format(key);
}

function histogramBucketKeyAsString(key: number, format: HistogramFormat): string | undefined {
  if (format.type === "raw") return undefined;
  if (format.type === "decimal") return formatDecimalBucketKey(key, format.pattern ?? "");
  return dateHistogramBucketKeyAsString(key, { format: format.pattern }, format.timeZone ?? "UTC");
}

function decodeHistogramResult(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  readTermsOrder(reader); // order
  const minDocCount = reader.readVLong();
  if (minDocCount === 0n) {
    reader.readDouble(); // interval
    reader.readDouble(); // offset
    reader.readDouble(); // extended minimum bound
    reader.readDouble(); // extended maximum bound
    readAggregationCollection(reader); // empty-bucket child aggregations
  }
  const format = readHistogramFormat(reader);
  const keyed = reader.readBoolean();
  const bucketCount = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  for (let index = 0; index < bucketCount; index += 1) {
    const key = reader.readDouble();
    if (!Number.isFinite(key)) throw new Error(`Elasticsearch histogram [${name}] returned a non-finite bucket key`);
    const docCount = safeAggregationNumber(reader.readVLong(), `histogram [${name}] bucket doc_count`);
    const keyAsString = histogramBucketKeyAsString(key, format);
    buckets.push({
      ...(keyAsString === undefined ? {} : { key_as_string: keyAsString }),
      key,
      doc_count: docCount,
      ...readAggregationCollection(reader),
    });
  }
  return {
    buckets: keyed ? Object.fromEntries(buckets.map((bucket) => [String(bucket.key_as_string ?? bucket.key), bucket])) : buckets,
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

function decodeDateHistogramResult(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  readTermsOrder(reader); // order
  const minDocCount = reader.readVLong();
  if (minDocCount === 0n) {
    readRounding(reader);
    readAggregationCollection(reader); // empty-bucket child aggregations
    readLongBounds(reader, "empty bucket bounds");
  }
  reader.readInt64(); // offset
  const format = readDateHistogramFormat(reader);
  const keyed = reader.readBoolean();
  reader.readBoolean(); // downsampled-results offset
  const bucketCount = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  for (let index = 0; index < bucketCount; index += 1) {
    const key = safeAggregationNumber(reader.readInt64(), `date histogram [${name}] bucket key`);
    const docCount = safeAggregationNumber(reader.readVLong(), `date histogram [${name}] bucket doc_count`);
    const keyAsString = dateHistogramBucketKeyAsString(key, { format: format.pattern }, format.timeZone ?? "UTC");
    buckets.push({ key, key_as_string: keyAsString, doc_count: docCount, ...readAggregationCollection(reader) });
  }
  return {
    buckets: keyed ? Object.fromEntries(buckets.map((bucket) => [String(bucket.key_as_string), bucket])) : buckets,
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

function decodeRangeResult(
  reader: AggregationReader,
  type: "range" | "date_range",
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const format = readRangeFormat(reader);
  const keyed = reader.readBoolean();
  const bucketCount = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  const keyedBuckets: Array<[string, Record<string, unknown>]> = [];
  for (let index = 0; index < bucketCount; index += 1) {
    const configuredKey = reader.readOptionalString();
    const fromValue = reader.readDouble();
    const originalFrom = reader.readOptionalDouble();
    const toValue = reader.readDouble();
    const originalTo = reader.readOptionalDouble();
    const from = originalFrom ?? fromValue;
    const to = originalTo ?? toValue;
    const docCount = safeAggregationNumber(reader.readVLong(), `${type} [${name}] bucket doc_count`);
    const children = readAggregationCollection(reader);
    const fromAsString = formattedRangeBound(from, format);
    const toAsString = formattedRangeBound(to, format);
    const key = configuredKey ?? generatedRangeKey(from, to, format);
    buckets.push({
      ...(!keyed ? { key } : {}),
      ...(Number.isFinite(from) ? { from } : {}),
      ...(fromAsString === undefined ? {} : { from_as_string: fromAsString }),
      ...(Number.isFinite(to) ? { to } : {}),
      ...(toAsString === undefined ? {} : { to_as_string: toAsString }),
      doc_count: docCount,
      ...children,
    });
    if (keyed) keyedBuckets.push([key, buckets.at(-1)!]);
  }
  return {
    buckets: keyed ? Object.fromEntries(keyedBuckets) : buckets,
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

function decodeSingleBucketResult(
  reader: AggregationReader,
  name: string,
  type: "filter" | "nested" | "reverse_nested" | "global" | "missing" | "children",
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const docCount = safeAggregationNumber(reader.readVLong(), `${type} [${name}] doc_count`);
  return {
    doc_count: docCount,
    ...readAggregationCollection(reader),
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

function decodeFiltersResult(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const keyed = reader.readBoolean();
  const keyedBucket = reader.readBoolean();
  const count = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  const keyedBuckets: Array<[string, Record<string, unknown>]> = [];
  for (let index = 0; index < count; index += 1) {
    const key = reader.readOptionalString() ?? String(index);
    const docCount = safeAggregationNumber(reader.readVLong(), `filters [${name}] bucket doc_count`);
    const children = readAggregationCollection(reader);
    const bucket = {
      ...(keyed && !keyedBucket ? { key } : {}),
      doc_count: docCount,
      ...children,
    };
    buckets.push(bucket);
    if (keyed && keyedBucket) keyedBuckets.push([key, bucket]);
  }
  return {
    buckets: keyed && keyedBucket ? Object.fromEntries(keyedBuckets) : buckets,
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

type CompositeDocValueFormat =
  | { type: "raw" }
  | { type: "geo_tile" }
  | { type: "date_time"; pattern: string; timeZone: string; resolution: number };

function readCompositeDocValueFormat(reader: AggregationReader): CompositeDocValueFormat {
  const type = reader.readString();
  if (type === "raw") return { type };
  if (type === "geo_tile") return { type };
  if (type === "date_time") {
    const pattern = reader.readString();
    reader.readString(); // locale
    const timeZone = reader.readString();
    const resolution = reader.readVInt();
    reader.readBoolean(); // format sort values
    return { type, pattern, timeZone, resolution };
  }
  throw new Error(`unsupported Elasticsearch composite key format [${type}]`);
}

function compositeFormattedValue(value: unknown, format: CompositeDocValueFormat, sourceName: string): unknown {
  if (value === null || format.type === "raw") return value;
  if (format.type === "geo_tile") {
    const gridKey = stringifyEsqlSpatialGrid(value, "geotile");
    if (typeof gridKey !== "string") throw new Error(`Elasticsearch composite source [${sourceName}] returned an invalid geotile key`);
    return gridKey;
  }
  if (format.resolution !== 0) {
    throw new Error(`Elasticsearch composite source [${sourceName}] uses unsupported date resolution [${format.resolution}]`);
  }
  const epoch = typeof value === "number" ? value : typeof value === "string" && /^-?\d+$/u.test(value) ? Number(value) : NaN;
  if (!Number.isSafeInteger(epoch)) throw new Error(`Elasticsearch composite source [${sourceName}] returned an invalid date key`);
  return dateHistogramBucketKeyAsString(epoch, { format: format.pattern }, format.timeZone);
}

function readCompositeKeyValues(reader: AggregationReader, sourceCount: number): unknown[] {
  const count = reader.readCollectionSize();
  if (count !== sourceCount) throw new Error("Elasticsearch composite key has a different number of values than sources");
  return Array.from({ length: count }, () => reader.readGenericValue());
}

function formatCompositeKey(
  values: unknown[],
  sourceNames: string[],
  formats: CompositeDocValueFormat[],
): Record<string, unknown> {
  if (values.length !== sourceNames.length || formats.length !== sourceNames.length) {
    throw new Error("Elasticsearch composite key metadata has a different number of values than sources");
  }
  return Object.fromEntries(sourceNames.map((sourceName, index) => [
    sourceName,
    compositeFormattedValue(values[index], formats[index]!, sourceName),
  ]));
}

function decodeCompositeResult(
  reader: AggregationReader,
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  reader.readVInt(); // page size
  const sourceCount = reader.readCollectionSize();
  const sourceNames = Array.from({ length: sourceCount }, () => reader.readString());
  if (sourceNames.some((sourceName) => sourceName.length === 0) || new Set(sourceNames).size !== sourceNames.length) {
    throw new Error(`Elasticsearch composite aggregation [${name}] returned invalid source names`);
  }
  const formats = Array.from({ length: sourceCount }, () => readCompositeDocValueFormat(reader));
  const reverseCount = reader.readCollectionSize();
  if (reverseCount !== sourceCount) throw new Error(`Elasticsearch composite aggregation [${name}] returned invalid sort metadata`);
  for (let index = 0; index < reverseCount; index += 1) reader.readInt32();
  const missingOrderCount = reader.readCollectionSize();
  if (missingOrderCount !== sourceCount) throw new Error(`Elasticsearch composite aggregation [${name}] returned invalid missing-order metadata`);
  for (let index = 0; index < missingOrderCount; index += 1) {
    if (reader.readVInt() > 2) throw new Error(`Elasticsearch composite aggregation [${name}] returned invalid missing-order metadata`);
  }
  const bucketFormatCount = reader.readCollectionSize();
  const bucketFormats = new Map<number, CompositeDocValueFormat[]>();
  for (let index = 0; index < bucketFormatCount; index += 1) {
    const bucketIndex = reader.readVInt();
    if (bucketIndex >= MAX_GENERIC_COLLECTION_SIZE) throw new RangeError(`Elasticsearch composite aggregation [${name}] returned an invalid bucket format index`);
    bucketFormats.set(bucketIndex, Array.from({ length: sourceCount }, () => readCompositeDocValueFormat(reader)));
  }
  const bucketCount = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  for (let index = 0; index < bucketCount; index += 1) {
    const keyValues = readCompositeKeyValues(reader, sourceCount);
    const docCount = safeAggregationNumber(reader.readVLong(), `composite [${name}] bucket doc_count`);
    const childAggregations = readAggregationCollection(reader);
    buckets.push({
      key: formatCompositeKey(keyValues, sourceNames, bucketFormats.get(index) ?? formats),
      doc_count: docCount,
      ...childAggregations,
    });
  }
  const afterKey = reader.readBoolean()
    ? formatCompositeKey(readCompositeKeyValues(reader, sourceCount), sourceNames, formats)
    : undefined;
  reader.readBoolean(); // early terminated
  return {
    buckets,
    ...(afterKey === undefined ? {} : { after_key: afterKey }),
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

function readAggregationCollection(reader: AggregationReader, count = reader.readCollectionSize()): Record<string, unknown> {
  if (count > MAX_AGGREGATIONS) throw new RangeError(`Elasticsearch Search returned more than [${MAX_AGGREGATIONS}] aggregations`);
  const aggregations: Record<string, unknown> = {};
  for (let index = 0; index < count; index += 1) {
    const type = reader.readString();
    const name = reader.readString();
    const metadata = readMetadata(reader);
    if (METRIC_TYPES.has(type)) {
      aggregations[name] = decodeMetricResult(reader, type as MetricType, name, metadata);
      continue;
    }
    if (type === "sterms" || type === "lterms" || type === "dterms" || type === "umterms") {
      aggregations[name] = decodeTermsResult(reader, type, name, metadata);
      continue;
    }
    if (type === "date_histogram") {
      aggregations[name] = decodeDateHistogramResult(reader, name, metadata);
      continue;
    }
    if (type === "histogram") {
      aggregations[name] = decodeHistogramResult(reader, name, metadata);
      continue;
    }
    if (type === "range" || type === "date_range") {
      aggregations[name] = decodeRangeResult(reader, type, name, metadata);
      continue;
    }
    if (type === "filter") {
      aggregations[name] = decodeSingleBucketResult(reader, name, type, metadata);
      continue;
    }
    if (type === "nested" || type === "reverse_nested" || type === "global" || type === "missing" || type === "children") {
      aggregations[name] = decodeSingleBucketResult(reader, name, type, metadata);
      continue;
    }
    if (type === "filters") {
      aggregations[name] = decodeFiltersResult(reader, name, metadata);
      continue;
    }
    if (type === "composite") {
      aggregations[name] = decodeCompositeResult(reader, name, metadata);
      continue;
    }
    throw new Error(`unsupported Elasticsearch aggregation result [${type}]`);
  }
  return aggregations;
}

function decodeTermsResult(
  reader: AggregationReader,
  type: "sterms" | "lterms" | "dterms" | "umterms",
  name: string,
  metadata: Record<string, unknown> | undefined,
): Record<string, unknown> {
  readTermsOrder(reader);
  readTermsOrder(reader);
  reader.readVInt(); // required size
  reader.readVLong(); // minimum document count
  if (type === "umterms") {
    return {
      doc_count_error_upper_bound: null,
      sum_other_doc_count: 0,
      buckets: [],
      ...(metadata === undefined ? {} : { meta: metadata }),
    };
  }
  const hasDocCountError = reader.readBoolean();
  const docCountError = hasDocCountError ? safeAggregationNumber(reader.readZLong(), `aggregation [${name}] error bound`) : null;
  const format = reader.readString();
  if (format !== "raw") throw new Error(`unsupported Elasticsearch terms aggregation format [${format}]`);
  reader.readVInt(); // shard size
  const showTermDocCountError = reader.readBoolean();
  const otherDocCount = safeAggregationNumber(reader.readVLong(), `aggregation [${name}] sum_other_doc_count`);
  const bucketCount = reader.readCollectionSize();
  const buckets: Record<string, unknown>[] = [];
  for (let index = 0; index < bucketCount; index += 1) {
    const docCount = safeAggregationNumber(reader.readVLong(), `aggregation [${name}] bucket doc_count`);
    const bucketError = showTermDocCountError
      ? safeAggregationNumber(reader.readInt64(), `aggregation [${name}] bucket error bound`)
      : undefined;
    const children = readAggregationCollection(reader);
    let key: string | number;
    if (type === "sterms") key = reader.readString();
    else if (type === "lterms") key = safeAggregationNumber(reader.readInt64(), `aggregation [${name}] long bucket key`);
    else key = reader.readDouble();
    if (type === "dterms" && !Number.isFinite(key)) throw new Error(`Elasticsearch terms aggregation [${name}] returned a non-finite bucket key`);
    buckets.push({
      key,
      doc_count: docCount,
      ...(bucketError === undefined ? {} : { doc_count_error_upper_bound: bucketError }),
      ...children,
    });
  }
  return {
    doc_count_error_upper_bound: docCountError,
    sum_other_doc_count: otherDocCount,
    buckets,
    ...(metadata === undefined ? {} : { meta: metadata }),
  };
}

export function decodeSearchAggregationResults(buffer: Buffer, offset: number): {
  bytesRead: number;
  aggregations?: Record<string, unknown>;
} {
  const reader = new AggregationReader(buffer, offset);
  if (!reader.readBoolean()) return { bytesRead: 1 };
  const count = reader.readCollectionSize();
  if (count > MAX_AGGREGATIONS) throw new RangeError(`Elasticsearch Search returned more than [${MAX_AGGREGATIONS}] aggregations`);
  const aggregations = readAggregationCollection(reader, count);
  return { bytesRead: reader.offset - offset, aggregations };
}
