import { createHash } from "node:crypto";
import { badRequest } from "./errors.js";
import { parseGeoPoints } from "./geo.js";
import type { DataTransformConfig, DataTransformIndexerStats, DataTransformRecord } from "./types.js";

const EMPTY_STATS: DataTransformIndexerStats = {
  documents_processed: 0,
  documents_indexed: 0,
  documents_deleted: 0,
  search_failures: 0,
  index_failures: 0,
  search_time_in_ms: 0,
  index_time_in_ms: 0,
  processing_time_in_ms: 0,
  search_total: 0,
  index_total: 0,
  processing_total: 0,
  pages_processed: 0,
  trigger_count: 0,
  exponential_avg_checkpoint_duration_ms: 0,
  exponential_avg_documents_indexed: 0,
  exponential_avg_documents_processed: 0,
};

export function initialDataTransformStats(): DataTransformIndexerStats {
  return { ...EMPTY_STATS };
}

export function dataTransformDuration(value: unknown, defaultValue = 60_000): number {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") return defaultValue;
  const match = value.trim().match(/^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/i);
  if (!match) throw badRequest(`invalid transform duration [${value}]`);
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : 86_400_000;
  return amount * multiplier;
}

export function normalizeDataTransformConfig(id: string, raw: unknown, previous?: DataTransformConfig): DataTransformConfig {
  const supplied = asObject(raw);
  if (!supplied) throw badRequest("transform configuration must be an object");
  const config = { ...(previous ?? {}), ...supplied } as Record<string, unknown>;
  for (const key of ["source", "dest", "settings"] as const) {
    const partial = asObject(supplied[key]);
    const original = previous?.[key];
    if (partial && original !== undefined) config[key] = { ...(asObject(original) ?? {}), ...partial };
  }
  const source = asObject(config.source);
  const dest = asObject(config.dest);
  if (!source || source.index === undefined) throw badRequest("transform configuration requires [source.index]");
  if (!dest || typeof dest.index !== "string" || dest.index.length === 0) throw badRequest("transform configuration requires [dest.index]");
  if (typeof source.index !== "string" && (!Array.isArray(source.index) || !source.index.every((index) => typeof index === "string"))) {
    throw badRequest("transform [source.index] must be a string or an array of strings");
  }
  const sourceIndex = Array.isArray(source.index) ? source.index.join(",") : source.index;
  if (sourceIndex.length === 0) throw badRequest("transform [source.index] must include at least one index");
  const hasPivot = config.pivot !== undefined;
  const hasLatest = config.latest !== undefined;
  if (hasPivot === hasLatest) throw badRequest("transform configuration requires exactly one of [pivot] or [latest]");
  if (hasPivot) {
    const pivot = asObject(config.pivot);
    if (!pivot) throw badRequest("transform [pivot] must be an object");
    const groupBy = asObject(pivot.group_by) ?? {};
    const aggregations = asObject(pivot.aggregations) ?? {};
    if (Object.keys(groupBy).length === 0 && Object.keys(aggregations).length === 0) {
      throw badRequest("transform [pivot] requires at least one grouping or aggregation");
    }
    for (const [name, grouping] of Object.entries(groupBy)) {
      const definition = asObject(grouping);
      const types = definition ? Object.keys(definition).filter((key) => ["terms", "date_histogram", "histogram", "geotile_grid"].includes(key)) : [];
      if (types.length !== 1) throw badRequest(`transform [pivot.group_by.${name}] must define exactly one supported grouping`);
      const options = asObject(definition![types[0]!]);
      if (typeof options?.field !== "string" || options.field.length === 0) {
        throw badRequest(`transform [pivot.group_by.${name}] requires a [field]`);
      }
    }
    config.pivot = { ...pivot, group_by: groupBy, aggregations };
  } else {
    const latest = asObject(config.latest);
    if (!latest || typeof latest.sort !== "string" || !Array.isArray(latest.unique_key)
      || latest.unique_key.length === 0 || !latest.unique_key.every((field) => typeof field === "string" && field.length > 0)) {
      throw badRequest("transform [latest] requires [sort] and a non-empty [unique_key]");
    }
    config.latest = latest;
  }
  const settings = asObject(config.settings) ?? {};
  const pageSize = Number(settings.max_page_search_size ?? 500);
  if (!Number.isSafeInteger(pageSize) || pageSize < 10 || pageSize > 65_536) {
    throw badRequest("transform [settings.max_page_search_size] must be between 10 and 65536");
  }
  if (config.frequency !== undefined) {
    const frequency = dataTransformDuration(config.frequency);
    if (frequency < 1_000 || frequency > 3_600_000) throw badRequest("transform [frequency] must be between 1s and 1h");
  }
  if (config.description !== undefined && typeof config.description !== "string") {
    throw badRequest("transform [description] must be a string");
  }
  const normalized: DataTransformConfig = {
    ...(config as DataTransformConfig),
    source: source as DataTransformConfig["source"],
    dest: dest as DataTransformConfig["dest"],
    settings,
  };
  if (id.trim().length === 0) throw badRequest("transform ID must not be empty");
  return normalized;
}

export function transformSourceIndices(config: DataTransformConfig): string {
  return Array.isArray(config.source.index) ? config.source.index.join(",") : config.source.index;
}

export function transformGroupValues(value: unknown, rawDefinition: unknown): unknown[] {
  const definition = asObject(rawDefinition) ?? {};
  const [type, rawOptions] = Object.entries(definition).find(([key]) => ["terms", "date_histogram", "histogram", "geotile_grid"].includes(key)) ?? [];
  if (!type) throw badRequest(`transform grouping [${Object.keys(definition)[0] ?? "unknown"}] is not supported`);
  const options = asObject(rawOptions) ?? {};
  const flattened = flatten(value);
  const unique = (values: unknown[]): unknown[] => [...new Map(values.map((entry) => [JSON.stringify(entry), entry])).values()];
  if (type === "terms") {
    const values: unknown[] = flattened.filter((entry) => entry !== undefined && entry !== null);
    if (values.length === 0 && options.missing_bucket === true) values.push(options.missing ?? null);
    return unique(values);
  }
  if (type === "histogram") {
    const interval = Number(options.interval);
    if (!Number.isFinite(interval) || interval <= 0) throw badRequest("transform histogram interval must be positive");
    const offset = Number(options.offset ?? 0);
    return unique(flattened.map(Number).filter(Number.isFinite)
      .map((entry) => Math.floor((entry - offset) / interval) * interval + offset));
  }
  if (type === "date_histogram") {
    const interval = String(options.fixed_interval ?? options.calendar_interval ?? "1d");
    const calendar = options.fixed_interval === undefined;
    const offset = durationOffset(options.offset);
    const timezone = timezoneOffset(options.time_zone);
    return unique(flattened.flatMap((entry) => {
      const epoch = typeof entry === "number" ? entry : Date.parse(String(entry));
      if (!Number.isFinite(epoch)) return [];
      return [dateBucket(epoch + timezone - offset, interval, calendar) - timezone + offset];
    }));
  }
  const precision = tilePrecision(options.precision);
  const tiles = flattened.flatMap((entry) => parseGeoPoints(entry, { ignoreMalformed: true }).map((point) => {
    const scale = 2 ** precision;
    const latitude = Math.max(-85.05112878, Math.min(85.05112878, point.lat));
    const radians = latitude * Math.PI / 180;
    const x = Math.max(0, Math.min(scale - 1, Math.floor((point.lon + 180) / 360 * scale)));
    const y = Math.max(0, Math.min(scale - 1, Math.floor((1 - Math.log(Math.tan(radians) + 1 / Math.cos(radians)) / Math.PI) / 2 * scale)));
    return `${precision}/${x}/${y}`;
  }));
  return unique(tiles);
}

export function transformDocumentId(id: string, keys: unknown): string {
  return createHash("sha256").update(`${id}\0${JSON.stringify(keys)}`).digest("hex");
}

export function transformMetricValue(value: unknown): unknown {
  const object = asObject(value);
  return object && Object.hasOwn(object, "value") ? object.value : value;
}

export function dataTransformRecord(id: string, config: DataTransformConfig, now = Date.now()): DataTransformRecord {
  return {
    id,
    config,
    create_time: now,
    version: 1,
    state: "stopped",
    checkpoint: 0,
    last_checkpoint: { checkpoint: 0, timestamp_millis: now, docs_processed: 0, docs_indexed: 0, total_docs: 0, duration_ms: 0 },
    stats: initialDataTransformStats(),
  };
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function flatten(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flatten) : [value];
}

function tilePrecision(value: unknown): number {
  if (typeof value === "number" && Number.isInteger(value)) return Math.max(0, Math.min(29, value));
  const text = typeof value === "string" ? value.trim().toLowerCase() : "";
  if (/^\d+$/.test(text)) return Math.max(0, Math.min(29, Number(text)));
  const distance = text.match(/^(\d+(?:\.\d+)?)(m|km|mi)$/);
  if (distance) {
    const meters = Number(distance[1]) * (distance[2] === "km" ? 1_000 : distance[2] === "mi" ? 1_609.344 : 1);
    return Math.max(0, Math.min(29, Math.round(Math.log2(40_075_016.686 / meters))));
  }
  return 7;
}

function durationOffset(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value !== "string") return 0;
  const match = value.trim().match(/^([+-]?\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/i);
  if (!match) return 0;
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  return amount * multiplier;
}

function timezoneOffset(value: unknown): number {
  if (typeof value !== "string" || value === "UTC" || value === "Z") return 0;
  const match = value.match(/^([+-])(\d{2}):?(\d{2})$/);
  if (!match) return 0;
  const minutes = Number(match[2]) * 60 + Number(match[3]);
  return (match[1] === "+" ? 1 : -1) * minutes * 60_000;
}

function dateBucket(epoch: number, interval: string, calendar: boolean): number {
  const simple = interval.match(/^(\d+)(ms|s|m|h|d|w)$/);
  if (!calendar || simple) {
    const amount = Number(simple?.[1] ?? 1);
    const unit = simple?.[2] ?? "d";
    const width = (unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000) * amount;
    return Math.floor(epoch / width) * width;
  }
  const date = new Date(epoch);
  if (["month", "1M", "M"].includes(interval)) {
    date.setUTCDate(1);
    date.setUTCHours(0, 0, 0, 0);
  } else if (["year", "1y", "y"].includes(interval)) {
    date.setUTCMonth(0, 1);
    date.setUTCHours(0, 0, 0, 0);
  } else {
    date.setUTCHours(0, 0, 0, 0);
  }
  return date.getTime();
}
