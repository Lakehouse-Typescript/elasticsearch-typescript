import type { IncomingMessage, ServerResponse } from "node:http";
import { badRequest } from "../core/errors.js";
import { parseGeoPoints } from "../core/geo.js";
import { ownValue } from "../core/safe-path.js";
import { geoShapeFromPoints, parseGeoShape, type GeoShapeGeometry } from "../core/geo-shape.js";
import type { ElasticsearchEngine } from "../core/engine.js";
import {
  clipGeometryToTile,
  encodeVectorTile,
  geohexCell,
  geohexResolution,
  geometryGridSamplePoints,
  geometryBounds,
  geometryDiagonalSquared,
  geometryLabelPosition,
  geotileCell,
  polygonFeature,
  vectorTileBounds,
  vectorTileQueryBounds,
  type MvtGridAggregation,
  type MvtGridType,
  type MvtLayerFeature,
  type MvtTile,
} from "../core/mvt.js";
import type { IndexMetadata, SearchHit, SearchRequest } from "../core/types.js";

type JsonReader = (request: IncomingMessage, maxBytes: number) => Promise<unknown>;
type JsonSender = (response: ServerResponse, statusCode: number, value: unknown) => void;

interface MvtDispatcherOptions {
  engine: ElasticsearchEngine;
  maxRequestBytes: number;
  readJson: JsonReader;
  sendJson: JsonSender;
}

interface GeoFieldMapping {
  type: "geo_point" | "geo_shape";
  coerce: boolean;
  ignoreMalformed: boolean;
  ignoreZ: boolean;
}

interface MvtDocument {
  hit: SearchHit;
  geometries: GeoShapeGeometry[];
  properties: Record<string, unknown>;
  order: number;
}

interface CellBucket {
  key: string;
  geometry: GeoShapeGeometry;
  center: { lon: number; lat: number };
  documents: Map<string, MvtDocument>;
}

interface MetricDefinition {
  name: string;
  type: string;
  options: Record<string, unknown>;
}

interface MetricValue {
  value?: unknown;
  [key: string]: unknown;
}

const MAX_PAGE_SIZE = Number.MAX_SAFE_INTEGER;
const MAX_VECTOR_TILE_EXTENT = 65_536;
const MAX_VECTOR_TILE_BUFFER = 512;

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function parseJsonParameter(value: string, name: string): unknown {
  try { return JSON.parse(value) as unknown; }
  catch { throw badRequest(`vector tile parameter [${name}] must contain valid JSON`); }
}

function parameterValue(body: Record<string, unknown>, url: URL, name: string): unknown {
  if (!url.searchParams.has(name)) return body[name];
  const value = url.searchParams.get(name) ?? "";
  if (["query", "aggs", "aggregations", "runtime_mappings", "sort"].includes(name)) {
    return value.startsWith("{") || value.startsWith("[") ? parseJsonParameter(value, name) : value;
  }
  if (name === "fields") {
    if (value.startsWith("[")) return parseJsonParameter(value, name);
    return value.split(",").map((field) => field.trim()).filter(Boolean);
  }
  return value;
}

function booleanOption(body: Record<string, unknown>, url: URL, name: string, fallback: boolean): boolean {
  const raw = parameterValue(body, url, name);
  if (raw === undefined) return fallback;
  if (typeof raw === "boolean") return raw;
  if (raw === "true") return true;
  if (raw === "false") return false;
  throw badRequest(`vector tile parameter [${name}] must be true or false`);
}

function integerOption(
  body: Record<string, unknown>,
  url: URL,
  name: string,
  fallback: number,
  minimum: number,
  maximum: number,
): number {
  const raw = parameterValue(body, url, name);
  if (raw === undefined) return fallback;
  const value = typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() !== "" ? Number(raw) : Number.NaN;
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw badRequest(`vector tile parameter [${name}] must be an integer between [${minimum}] and [${maximum}]`);
  }
  return value;
}

function numberOption(
  body: Record<string, unknown>,
  url: URL,
  name: string,
  fallback: number,
  minimum: number,
  maximum: number,
): number {
  const raw = parameterValue(body, url, name);
  if (raw === undefined) return fallback;
  const value = typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() !== "" ? Number(raw) : Number.NaN;
  if (!Number.isFinite(value) || value < minimum || value > maximum) {
    throw badRequest(`vector tile parameter [${name}] must be a number between [${minimum}] and [${maximum}]`);
  }
  return value;
}

function textOption(body: Record<string, unknown>, url: URL, name: string, fallback: string): string {
  const raw = parameterValue(body, url, name);
  if (raw === undefined) return fallback;
  if (typeof raw !== "string") throw badRequest(`vector tile parameter [${name}] must be a string`);
  return raw;
}

function fieldsOption(body: Record<string, unknown>, url: URL): string[] | undefined {
  const raw = parameterValue(body, url, "fields");
  if (raw === undefined) return undefined;
  const fields = typeof raw === "string" ? [raw]
    : Array.isArray(raw) ? raw
      : undefined;
  if (!fields || fields.some((field) => typeof field !== "string" || field.length === 0)) {
    throw badRequest("vector tile parameter [fields] must be a string or an array of strings");
  }
  return fields as string[];
}

function mappingForPath(metadata: IndexMetadata, field: string): { mapping?: Record<string, unknown>; nested: boolean } {
  let current: Record<string, unknown> = metadata.mappings;
  let nested = false;
  for (const segment of field.split(".")) {
    const properties = object(current.properties) ?? {};
    const fields = object(current.fields) ?? {};
    const child = ownValue(properties, segment) ?? ownValue(fields, segment);
    const mapping = object(child);
    if (!mapping) return { nested };
    if (String(mapping.type ?? "") === "nested") nested = true;
    current = mapping;
  }
  return { mapping: current, nested };
}

function geoFieldMappings(indices: IndexMetadata[], field: string): Map<string, GeoFieldMapping> {
  const mappings = new Map<string, GeoFieldMapping>();
  for (const index of indices) {
    const selected = mappingForPath(index, field);
    const mapping = selected.mapping;
    if (!mapping || !["geo_point", "geo_shape"].includes(String(mapping.type))) {
      throw badRequest(`field [${field}] must be mapped as [geo_point] or [geo_shape] on index [${index.name}]`);
    }
    if (selected.nested) throw badRequest(`field [${field}] must not be a nested field`);
    if (mapping.doc_values === false) throw badRequest(`field [${field}] must have [doc_values] enabled`);
    mappings.set(index.name, {
      type: mapping.type as GeoFieldMapping["type"],
      coerce: mapping.coerce === true,
      ignoreMalformed: mapping.ignore_malformed === true,
      ignoreZ: mapping.ignore_z_value !== false,
    });
  }
  return mappings;
}

function flattenArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flattenArray) : [value];
}

function sourceValues(source: Record<string, unknown>, field: string): unknown[] {
  let values: unknown[] = [source];
  for (const segment of field.split(".")) {
    values = values.flatMap((value) => {
      const candidates = Array.isArray(value) ? value : [value];
      return candidates.flatMap((candidate) => {
        const objectValue = object(candidate);
        return objectValue && Object.hasOwn(objectValue, segment) ? [objectValue[segment]] : [];
      });
    });
  }
  return values.filter((value) => value !== undefined && value !== null);
}

function sourceLeaves(value: unknown, prefix = ""): Array<[string, unknown]> {
  const current = object(value);
  if (current) return Object.entries(current).flatMap(([key, child]) => sourceLeaves(child, prefix ? `${prefix}.${key}` : key));
  if (Array.isArray(value)) {
    const leaves = value.flatMap((child) => object(child) ? sourceLeaves(child, prefix) : []);
    if (leaves.length > 0) return leaves;
    return prefix && value.length > 0 ? [[prefix, value[0]]] : [];
  }
  return prefix ? [[prefix, value]] : [];
}

function wildcardPattern(pattern: string): RegExp {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
  return new RegExp(`^${escaped}$`, "u");
}

function featureProperties(hit: SearchHit, fields: string[] | undefined, geoField: string): Record<string, unknown> {
  const properties: Record<string, unknown> = { _id: hit._id, _index: hit._index };
  const source = object(hit._source) ?? {};
  const selected = fields === undefined
    ? sourceLeaves(source).filter(([name]) => name !== geoField)
    : fields.flatMap((pattern) => {
      const matcher = wildcardPattern(pattern);
      return sourceLeaves(source).filter(([name]) => name !== geoField && matcher.test(name));
    });
  for (const [name, value] of selected) {
    if (value !== undefined && value !== null && (typeof value === "string" || typeof value === "number" || typeof value === "boolean")) {
      properties[name] = value;
    }
  }
  return properties;
}

function sourceGeometry(value: unknown, mapping: GeoFieldMapping, field: string): GeoShapeGeometry[] {
  if (mapping.type === "geo_point") {
    try {
      const points = parseGeoPoints(value, { coerce: mapping.coerce, ignoreMalformed: mapping.ignoreMalformed, ignoreZ: mapping.ignoreZ });
      return points.length ? [geoShapeFromPoints(points)] : [];
    } catch (error) {
      throw badRequest(`field [${field}] contains an invalid [geo_point]: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  const values = Array.isArray(value) && value.every((entry) => entry !== null && typeof entry === "object" || typeof entry === "string")
    ? value
    : [value];
  return values.flatMap((entry) => {
    if (entry === undefined || entry === null) return [];
    try {
      return [parseGeoShape(entry, { coerce: mapping.coerce, ignoreZ: mapping.ignoreZ })];
    } catch (error) {
      throw badRequest(`field [${field}] contains an invalid [geo_shape]: ${error instanceof Error ? error.message : String(error)}`);
    }
  });
}

function queryParameterSearchRequest(body: Record<string, unknown>, url: URL): Partial<SearchRequest> {
  const request: Partial<SearchRequest> = {};
  if (url.searchParams.has("q")) {
    request.query = {
      query_string: {
        query: url.searchParams.get("q") ?? "",
        default_operator: url.searchParams.get("default_operator") ?? "OR",
        ...(url.searchParams.has("df") ? { default_field: url.searchParams.get("df")! } : {}),
        ...(url.searchParams.has("analyzer") ? { analyzer: url.searchParams.get("analyzer")! } : {}),
        ...(url.searchParams.has("analyze_wildcard") ? { analyze_wildcard: url.searchParams.get("analyze_wildcard") === "true" } : {}),
        ...(url.searchParams.has("lenient") ? { lenient: url.searchParams.get("lenient") === "true" } : {}),
      },
    };
  } else {
    const rawQuery = parameterValue(body, url, "query");
    if (rawQuery !== undefined) request.query = rawQuery;
  }
  const rawSort = parameterValue(body, url, "sort");
  if (rawSort !== undefined) {
    const entries = typeof rawSort === "string" ? rawSort.split(",")
      : Array.isArray(rawSort) ? rawSort
        : [rawSort];
    request.sort = entries.map((entry) => typeof entry === "string" ? { [entry]: { order: "asc" } } : entry);
  }
  const rawFields = fieldsOption(body, url);
  if (rawFields !== undefined) request.fields = rawFields;
  const rawRuntimeMappings = parameterValue(body, url, "runtime_mappings");
  if (rawRuntimeMappings !== undefined) {
    const runtimeMappings = object(rawRuntimeMappings);
    if (!runtimeMappings) throw badRequest("vector tile parameter [runtime_mappings] must be an object");
    request.runtime_mappings = runtimeMappings;
  }
  const rawRouting = url.searchParams.has("routing") ? url.searchParams.get("routing") : body.routing;
  if (rawRouting !== undefined) {
    if (typeof rawRouting !== "string") throw badRequest("vector tile parameter [routing] must be a string");
    request.routing = rawRouting;
  }
  return request;
}

function metricDefinitions(raw: unknown): MetricDefinition[] {
  const definitions = object(raw);
  if (!definitions) {
    if (raw === undefined) return [];
    throw badRequest("vector tile [aggs] must be an object");
  }
  const supported = new Set([
    "avg", "boxplot", "cardinality", "extended_stats", "max", "median_absolute_deviation", "min",
    "percentile_ranks", "percentiles", "stats", "sum", "value_count",
  ]);
  return Object.entries(definitions).map(([name, rawDefinition]) => {
    if (name.startsWith("_mvt_")) throw badRequest(`vector tile aggregation name [${name}] uses a reserved prefix`);
    const definition = object(rawDefinition);
    if (!definition) throw badRequest(`vector tile aggregation [${name}] must be an object`);
    const [type, optionsValue] = Object.entries(definition).find(([key]) => !["meta"].includes(key)) ?? [];
    const options = object(optionsValue);
    if (!type || !options || !supported.has(type)) throw badRequest(`vector tile aggregation [${name}] has an unsupported metric type`);
    if (typeof options.field !== "string" || options.field.length === 0) throw badRequest(`vector tile aggregation [${name}] requires a [field]`);
    return { name, type, options };
  });
}

function percentile(values: number[], percent: number): number | null {
  if (values.length === 0) return null;
  const position = Math.max(0, Math.min(values.length - 1, percent / 100 * (values.length - 1)));
  const lower = Math.floor(position);
  const upper = Math.ceil(position);
  return values[lower]! + (values[upper]! - values[lower]!) * (position - lower);
}

function median(values: number[]): number | null {
  return percentile([...values].sort((left, right) => left - right), 50);
}

function metricValue(definition: MetricDefinition, documents: MvtDocument[]): MetricValue {
  const rawValues = documents.flatMap((document) => sourceValues(object(document.hit._source) ?? {}, String(definition.options.field))).flatMap(flattenArray);
  const numbers = rawValues.filter((value): value is number => typeof value === "number" && Number.isFinite(value)).sort((left, right) => left - right);
  const sum = numbers.reduce((total, value) => total + value, 0);
  const average = numbers.length ? sum / numbers.length : null;
  const min = numbers[0] ?? null;
  const max = numbers.at(-1) ?? null;
  if (definition.type === "value_count") return { value: rawValues.length };
  if (definition.type === "cardinality") return { value: new Set(rawValues.map((value) => JSON.stringify(value))).size };
  if (definition.type === "sum") return { value: sum };
  if (definition.type === "avg") return { value: average };
  if (definition.type === "min") return { value: min };
  if (definition.type === "max") return { value: max };
  if (definition.type === "stats" || definition.type === "extended_stats") {
    const variance = average === null ? null : numbers.reduce((total, value) => total + (value - average) ** 2, 0) / numbers.length;
    const deviation = variance === null ? null : Math.sqrt(variance);
    return {
      count: numbers.length,
      min,
      max,
      avg: average,
      sum,
      ...(definition.type === "extended_stats" ? {
        sum_of_squares: numbers.reduce((total, value) => total + value * value, 0),
        variance,
        variance_population: variance,
        variance_sampling: numbers.length > 1 ? numbers.reduce((total, value) => total + (value - average!) ** 2, 0) / (numbers.length - 1) : null,
        std_deviation: deviation,
        std_deviation_population: deviation,
        std_deviation_sampling: numbers.length > 1 ? Math.sqrt(numbers.reduce((total, value) => total + (value - average!) ** 2, 0) / (numbers.length - 1)) : null,
        std_deviation_bounds: deviation === null ? null : { upper: average! + 2 * deviation, lower: average! - 2 * deviation },
      } : {}),
    };
  }
  if (definition.type === "boxplot") {
    const q1 = percentile(numbers, 25);
    const q2 = percentile(numbers, 50);
    const q3 = percentile(numbers, 75);
    const interquartile = q1 === null || q3 === null ? null : q3 - q1;
    const lowerFence = interquartile === null ? null : q1! - 1.5 * interquartile;
    const upperFence = interquartile === null ? null : q3! + 1.5 * interquartile;
    return {
      min,
      max,
      q1,
      q2,
      q3,
      lower: lowerFence === null ? null : numbers.find((value) => value >= lowerFence) ?? null,
      upper: upperFence === null ? null : [...numbers].reverse().find((value) => value <= upperFence) ?? null,
    };
  }
  if (definition.type === "median_absolute_deviation") {
    const center = median(numbers);
    return { value: center === null ? null : median(numbers.map((value) => Math.abs(value - center))) };
  }
  if (definition.type === "percentiles") {
    const percents = Array.isArray(definition.options.percents) ? definition.options.percents.map(Number) : [1, 5, 25, 50, 75, 95, 99];
    return { values: Object.fromEntries(percents.map((value) => [String(value), percentile(numbers, value)])) };
  }
  if (definition.type === "percentile_ranks") {
    const percents = Array.isArray(definition.options.values) ? definition.options.values.map(Number) : [];
    return { values: Object.fromEntries(percents.map((value) => [String(value), numbers.length === 0 ? null : numbers.filter((entry) => entry <= value).length / numbers.length * 100])) };
  }
  return {};
}

function metricProperties(definitions: MetricDefinition[], documents: MvtDocument[]): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  for (const definition of definitions) {
    const result = metricValue(definition, documents);
    if (Object.hasOwn(result, "value")) {
      properties[`${definition.name}.value`] = result.value;
      continue;
    }
    for (const [key, value] of Object.entries(result)) {
      if (value !== null && typeof value !== "object") properties[`${definition.name}.${key}`] = value;
      else if (object(value)) {
        for (const [nestedKey, nestedValue] of Object.entries(value as Record<string, unknown>)) {
          if (nestedValue !== null && typeof nestedValue !== "object") properties[`${definition.name}.${key}.${nestedKey}`] = nestedValue;
        }
      }
    }
  }
  return properties;
}

function numericSummary(values: number[]): { avg: number; count: number; max: number; min: number; sum: number } | undefined {
  if (values.length === 0) return undefined;
  return {
    avg: values.reduce((sum, value) => sum + value, 0) / values.length,
    count: values.length,
    max: Math.max(...values),
    min: Math.min(...values),
    sum: values.reduce((sum, value) => sum + value, 0),
  };
}

function aggregationMeta(bucketFeatures: MvtLayerFeature[]): Record<string, unknown> {
  const metrics = new Map<string, number[]>();
  for (const feature of bucketFeatures) {
    if (feature.properties._mvt_label_position === true) continue;
    for (const [name, value] of Object.entries(feature.properties)) {
      if (typeof value !== "number" || !Number.isFinite(value)) continue;
      const path = name === "_count" ? "_count" : name.endsWith(".value") ? name.slice(0, -6) : name;
      const values = metrics.get(path) ?? [];
      values.push(value);
      metrics.set(path, values);
    }
  }
  const result: Record<string, unknown> = {};
  for (const [name, values] of metrics) {
    const summary = numericSummary(values);
    if (!summary) continue;
    for (const [metric, value] of Object.entries(summary)) result[`aggregations.${name}.${metric}`] = value;
  }
  return result;
}

function flattenGeometryCollection(geometry: GeoShapeGeometry): GeoShapeGeometry[] {
  return geometry.type === "GeometryCollection" ? geometry.geometries.flatMap(flattenGeometryCollection) : [geometry];
}

function requestBodyHasContent(request: IncomingMessage): boolean {
  return Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
}

function parseSearchTrackTotalHits(body: Record<string, unknown>, url: URL): boolean | number {
  const raw = parameterValue(body, url, "track_total_hits");
  if (raw === undefined) return 10_000;
  if (raw === true || raw === "true") return true;
  if (raw === false || raw === "false") return false;
  const value = typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() !== "" ? Number(raw) : Number.NaN;
  if (!Number.isSafeInteger(value) || value < 0) throw badRequest("vector tile parameter [track_total_hits] must be a non-negative integer or boolean");
  return value;
}

function tileGeometryQuery(field: string, tile: MvtTile): unknown {
  const clauses = vectorTileQueryBounds(tile).map((bounds) => ({
    geo_shape: {
      [field]: {
        shape: {
          type: "envelope",
          coordinates: [[bounds.west, bounds.north], [bounds.east, bounds.south]],
        },
        relation: "intersects",
      },
    },
  }));
  return clauses.length === 1 ? clauses[0] : { bool: { should: clauses, minimum_should_match: 1 } };
}

function documentProperties(
  hit: SearchHit,
  fields: string[] | undefined,
  geoField: string,
): Record<string, unknown> {
  return featureProperties(hit, fields, geoField);
}

function buildHitFeatures(documents: MvtDocument[], tile: MvtTile, withLabels: boolean): Array<{ feature: MvtLayerFeature; diagonal: number; order: number }> {
  const features: Array<{ feature: MvtLayerFeature; diagonal: number; order: number }> = [];
  for (const document of documents) {
    const geometries = document.geometries.flatMap((geometry) => clipGeometryToTile(geometry, tile)).flatMap(flattenGeometryCollection);
    for (const geometry of geometries) {
      const diagonal = geometryDiagonalSquared(geometry, tile);
      features.push({ feature: { geometry, properties: document.properties }, diagonal, order: document.order });
      if (withLabels) {
        const label = geometryLabelPosition(geometry);
        if (label) features.push({ feature: { geometry: { type: "Point", coordinates: label }, properties: { ...document.properties, _mvt_label_position: true } }, diagonal, order: document.order + 0.5 });
      }
    }
  }
  return features;
}

function gridCellFeatures(
  documents: MvtDocument[],
  tile: MvtTile,
  gridAgg: MvtGridAggregation,
  gridPrecision: number,
  gridType: MvtGridType,
  definitions: MetricDefinition[],
  withLabels: boolean,
): MvtLayerFeature[] {
  if (gridPrecision === 0) return [];
  const gridZoom = tile.zoom + gridPrecision;
  const h3Resolution = geohexResolution(tile.zoom, gridPrecision);
  const buckets = new Map<string, CellBucket>();
  for (const document of documents) {
    const clippedGeometries = document.geometries.flatMap((geometry) => clipGeometryToTile(geometry, tile)).flatMap(flattenGeometryCollection);
    const candidates = clippedGeometries.flatMap((geometry) => geometryGridSamplePoints(geometry, tile, gridPrecision, gridAgg, h3Resolution));
    if (candidates.length === 0) continue;
    const uniqueCells = new Set<string>();
    for (const point of candidates) {
      const cell = gridAgg === "geohex" ? geohexCell(point, h3Resolution) : geotileCell(point, gridZoom);
      if (uniqueCells.has(cell.key)) continue;
      uniqueCells.add(cell.key);
      const existing = buckets.get(cell.key) ?? { key: cell.key, geometry: cell.geometry, center: cell.center, documents: new Map() };
      existing.documents.set(`${document.hit._index}\u0000${document.hit._id}`, document);
      buckets.set(cell.key, existing);
    }
  }
  const features: MvtLayerFeature[] = [];
  const orderedBuckets = [...buckets.values()]
    .sort((left, right) => right.documents.size - left.documents.size || left.key.localeCompare(right.key))
    .slice(0, 10_000);
  for (const bucket of orderedBuckets) {
    const bucketDocuments = [...bucket.documents.values()];
    const geometry = gridType === "point" || gridType === "centroid"
      ? { type: "Point" as const, coordinates: bucket.center }
      : bucket.geometry;
    const clipped = clipGeometryToTile(geometry, tile).flatMap(flattenGeometryCollection);
    const properties = { _count: bucket.documents.size, ...metricProperties(definitions, bucketDocuments) };
    for (const featureGeometry of clipped) {
      features.push({ geometry: featureGeometry, properties });
      if (withLabels) {
        const label = geometryLabelPosition(featureGeometry);
        if (label) features.push({ geometry: { type: "Point", coordinates: label }, properties: { ...properties, _mvt_label_position: true } });
      }
    }
  }
  return features;
}

function metaProperties(
  search: ReturnType<ElasticsearchEngine["search"]>,
  bucketFeatures: MvtLayerFeature[],
): Record<string, unknown> {
  const meta: Record<string, unknown> = {
    "_shards.failed": search._shards.failed,
    "_shards.skipped": search._shards.skipped,
    "_shards.successful": search._shards.successful,
    "_shards.total": search._shards.total,
    "hits.total.relation": search.hits.total.relation,
    "hits.total.value": search.hits.total.value,
    timed_out: search.timed_out,
    took: search.took,
  };
  if (search.hits.max_score !== null) meta["hits.max_score"] = search.hits.max_score;
  Object.assign(meta, aggregationMeta(bucketFeatures));
  return meta;
}

function mappingForIndex(
  mappings: Map<string, GeoFieldMapping>,
  index: string,
  field: string,
): GeoFieldMapping {
  const mapping = mappings.get(index);
  if (!mapping) throw badRequest(`field [${field}] is not mapped for index [${index}]`);
  return mapping;
}

export async function dispatchMvtRequest(
  engine: ElasticsearchEngine,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  options: Omit<MvtDispatcherOptions, "engine">,
): Promise<boolean> {
  const [index, operation, field, zoomPart, xPart, yPart] = parts;
  if (!index || operation !== "_mvt" || !field || !zoomPart || !xPart || !yPart || parts.length !== 6
    || (method !== "GET" && method !== "POST")) return false;

  const parsePathCoordinate = (value: string, name: string): number => {
    if (!/^\d+$/u.test(value)) throw badRequest(`vector tile path parameter [${name}] must be a non-negative integer`);
    const number = Number(value);
    if (!Number.isSafeInteger(number)) throw badRequest(`vector tile path parameter [${name}] is outside the supported range`);
    return number;
  };
  const zoom = parsePathCoordinate(zoomPart, "zoom");
  const x = parsePathCoordinate(xPart, "x");
  const y = parsePathCoordinate(yPart, "y");
  if (zoom > 29) throw badRequest("vector tile [zoom] must be between [0] and [29]");
  const tileCount = 2 ** zoom;
  if (x >= tileCount) throw badRequest(`vector tile [x] must be between [0] and [${tileCount - 1}] at zoom [${zoom}]`);
  if (y >= tileCount) throw badRequest(`vector tile [y] must be between [0] and [${tileCount - 1}] at zoom [${zoom}]`);

  const body = requestBodyHasContent(request) ? object(await options.readJson(request, options.maxRequestBytes)) ?? {} : {};
  const exactBounds = booleanOption(body, url, "exact_bounds", false);
  const extent = integerOption(body, url, "extent", 4096, 1, MAX_VECTOR_TILE_EXTENT);
  const gridAggValue = textOption(body, url, "grid_agg", "geotile");
  if (gridAggValue !== "geotile" && gridAggValue !== "geohex") throw badRequest("vector tile [grid_agg] must be [geotile] or [geohex]");
  const gridAgg = gridAggValue as MvtGridAggregation;
  const gridPrecision = integerOption(body, url, "grid_precision", 8, 0, 8);
  if (gridAgg === "geotile" && zoom + gridPrecision > 29) {
    throw badRequest("vector tile [zoom] plus [grid_precision] must not exceed [29] for [geotile]");
  }
  const gridTypeValue = textOption(body, url, "grid_type", "grid");
  if (!["grid", "point", "centroid"].includes(gridTypeValue)) throw badRequest("vector tile [grid_type] must be [grid], [point], or [centroid]");
  const gridType = gridTypeValue as MvtGridType;
  const size = integerOption(body, url, "size", 10_000, 0, 10_000);
  const withLabels = booleanOption(body, url, "with_labels", false);
  const buffer = numberOption(body, url, "buffer", 5, 0, MAX_VECTOR_TILE_BUFFER);
  if (buffer > extent) throw badRequest("vector tile [buffer] must not be greater than [extent]");
  const tile: MvtTile = { zoom, x, y, extent, buffer };
  const trackTotalHits = parseSearchTrackTotalHits(body, url);
  const rawAggs = parameterValue(body, url, "aggs") ?? parameterValue(body, url, "aggregations");
  const definitions = metricDefinitions(rawAggs);
  const fields = fieldsOption(body, url);
  const metadata = engine.listIndices(index);
  if (metadata.length === 0) throw badRequest(`no indices found for vector tile target [${index}]`);
  const mappings = geoFieldMappings(metadata, field);

  const bounds = vectorTileBounds(zoom, x, y);
  const tileQuery = tileGeometryQuery(field, tile);
  const searchRequest = queryParameterSearchRequest(body, url);
  const query = searchRequest.query === undefined
    ? tileQuery
    : { bool: { filter: [tileQuery, searchRequest.query] } };
  const requestBody: SearchRequest = {
    ...searchRequest,
    query,
    size: MAX_PAGE_SIZE,
    _source: true,
    track_total_hits: trackTotalHits,
    ...(fields === undefined ? {} : { fields }),
  };
  const search = engine.search(index, requestBody);
  const documents: MvtDocument[] = [];
  for (const [order, hit] of search.hits.hits.entries()) {
    const mapping = mappingForIndex(mappings, hit._index, field);
    const source = object(hit._source) ?? {};
    const values = sourceValues(source, field);
    const geometries = values.flatMap((value) => sourceGeometry(value, mapping, field));
    if (geometries.length === 0) continue;
    documents.push({ hit, geometries, properties: documentProperties(hit, fields, field), order });
  }

  const hitFeaturesWithSort = buildHitFeatures(documents, tile, withLabels);
  if (searchRequest.sort === undefined) {
    hitFeaturesWithSort.sort((left, right) => right.diagonal - left.diagonal || left.order - right.order);
  } else {
    hitFeaturesWithSort.sort((left, right) => left.order - right.order);
  }
  const hitsFeatures = hitFeaturesWithSort.slice(0, size).map(({ feature }) => feature);
  const bucketFeatures = gridCellFeatures(documents, tile, gridAgg, gridPrecision, gridType, definitions, withLabels);
  const layers = [
    { name: "hits", features: hitsFeatures, extent },
    ...(gridPrecision > 0 ? [{ name: "aggs", features: bucketFeatures, extent }] : []),
    {
      name: "meta",
      features: [{
        geometry: polygonFeature(exactBounds ? geometryBounds(documents.flatMap((document) => document.geometries)) ?? bounds : bounds),
        properties: metaProperties(search, bucketFeatures),
      }],
      extent,
    },
  ];
  const vectorTile = encodeVectorTile(layers, tile);
  response.statusCode = 200;
  response.setHeader("content-type", "application/vnd.mapbox-vector-tile");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(vectorTile);
  return true;
}
