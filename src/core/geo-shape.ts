import earcut from "earcut";
import BufferOp from "jsts/org/locationtech/jts/operation/buffer/BufferOp.js";
import BufferParameters from "jsts/org/locationtech/jts/operation/buffer/BufferParameters.js";
import GeometryFactory from "jsts/org/locationtech/jts/geom/GeometryFactory.js";
import GeoJSONReader from "jsts/org/locationtech/jts/io/GeoJSONReader.js";
import GeoJSONWriter from "jsts/org/locationtech/jts/io/GeoJSONWriter.js";
import IsValidOp from "jsts/org/locationtech/jts/operation/valid/IsValidOp.js";
import OverlayOp from "jsts/org/locationtech/jts/operation/overlay/OverlayOp.js";
import TopologyPreservingSimplifier from "jsts/org/locationtech/jts/simplify/TopologyPreservingSimplifier.js";
import type { GeoPoint } from "./geo.js";

export type GeoShapeRelation = "intersects" | "contains" | "within" | "disjoint";
export type GeoShapeOrientation = "right" | "left";

export type GeoShapeGeometry =
  | { type: "Point"; coordinates: GeoPoint | null }
  | { type: "LineString"; coordinates: GeoPoint[] }
  | { type: "Polygon"; coordinates: GeoPoint[][] }
  | { type: "MultiPoint"; coordinates: GeoPoint[] }
  | { type: "MultiLineString"; coordinates: GeoPoint[][] }
  | { type: "MultiPolygon"; coordinates: GeoPoint[][][] }
  | { type: "GeometryCollection"; geometries: GeoShapeGeometry[] };

export interface GeoShapeParseOptions {
  coerce?: boolean;
  coordinateSystem?: "cartesian" | "geo";
  ignoreZ?: boolean;
  orientation?: unknown;
}

export interface CartesianPointParseOptions {
  ignoreMalformed?: boolean;
  ignoreZ?: boolean;
}

export interface GeoShapeBounds {
  minLon: number;
  maxLon: number;
  minLat: number;
  maxLat: number;
}

export interface GeoShapeTriangle {
  vertices: [GeoPoint, GeoPoint, GeoPoint];
  bounds: GeoShapeBounds;
  edgesFromShape: [boolean, boolean, boolean];
}

export interface GeoShapeFieldEntry {
  shape: GeoShapeGeometry;
  bounds: GeoShapeBounds[];
  triangles: GeoShapeTriangle[];
  source: object;
}

interface GeoShapeRTreeNode {
  bounds: GeoShapeBounds;
  entries?: Array<{ id: string; bounds: GeoShapeBounds }>;
  children?: GeoShapeRTreeNode[];
}

export interface GeoShapeFieldIndex {
  documents: Map<string, GeoShapeFieldEntry>;
  version: number;
  treeVersion: number;
  tree?: GeoShapeRTreeNode;
}

const GEOMETRY_EPSILON = 1e-10;
const GEOJSON_LONGITUDE_LIMIT = 180;
const GEOJSON_LATITUDE_LIMIT = 90;

export function parseGeoShapeOrientation(value: unknown, defaultOrientation: GeoShapeOrientation = "right"): GeoShapeOrientation {
  if (value === undefined) return defaultOrientation;
  if (typeof value !== "string") throw new Error(`unknown geo_shape orientation [${String(value)}]`);
  switch (value.toLowerCase()) {
    case "right":
    case "counterclockwise":
    case "ccw":
      return "right";
    case "left":
    case "clockwise":
    case "cw":
      return "left";
    default:
      throw new Error(`unknown geo_shape orientation [${value}]`);
  }
}

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function normalizedLongitude(value: number): number {
  if (value >= -GEOJSON_LONGITUDE_LIMIT && value <= GEOJSON_LONGITUDE_LIMIT) return value;
  const normalized = ((value + 180) % 360 + 360) % 360 - 180;
  return normalized === -180 && value > 0 ? 180 : normalized;
}

function parsePosition(value: unknown, options: GeoShapeParseOptions): GeoPoint {
  if (!Array.isArray(value) || value.length < 2 || value.length > 3
    || !value.every((entry) => typeof entry === "number" && Number.isFinite(entry))) {
    throw new Error(options.coordinateSystem === "cartesian"
      ? "cartesian_shape coordinates must contain finite x and y values"
      : "geo_shape coordinates must contain finite longitude and latitude values");
  }
  if (value.length === 3 && options.ignoreZ === false) {
    throw new Error(options.coordinateSystem === "cartesian"
      ? "cartesian_shape values with a third coordinate are disabled by ignore_z_value"
      : "geo_shape values with a third coordinate are disabled by ignore_z_value");
  }
  const x = options.coordinateSystem === "cartesian" ? value[0] as number : normalizedLongitude(value[0] as number);
  const y = value[1] as number;
  if (options.coordinateSystem !== "cartesian" && (y < -GEOJSON_LATITUDE_LIMIT || y > GEOJSON_LATITUDE_LIMIT)) {
    throw new Error("geo_shape latitude must be within [-90, 90]");
  }
  return { lon: x, lat: y };
}

function parsePositions(value: unknown, options: GeoShapeParseOptions, minimum: number, label: string): GeoPoint[] {
  if (!Array.isArray(value)) throw new Error(`${label} coordinates must be an array`);
  const positions = value.map((entry) => parsePosition(entry, options));
  if (positions.length < minimum) throw new Error(`${label} requires at least [${minimum}] coordinates`);
  return positions;
}

function splitLineAtDateline(line: GeoPoint[]): GeoPoint[][] {
  const pieces: GeoPoint[][] = [[line[0]!]];
  for (let position = 1; position < line.length; position += 1) {
    const start = line[position - 1]!;
    const end = line[position]!;
    const longitudeDifference = end.lon - start.lon;
    if (Math.abs(longitudeDifference) <= 180) {
      pieces.at(-1)!.push(end);
      continue;
    }
    if (Math.abs(Math.abs(longitudeDifference) - 360) <= GEOMETRY_EPSILON) {
      pieces.at(-1)!.push({ ...end, lon: start.lon });
      continue;
    }
    const crossesEastward = longitudeDifference < -180;
    const dateline = crossesEastward ? 180 : -180;
    const unwrappedEndLongitude = end.lon + (crossesEastward ? 360 : -360);
    const ratio = (dateline - start.lon) / (unwrappedEndLongitude - start.lon);
    const latitude = start.lat + (end.lat - start.lat) * ratio;
    pieces.at(-1)!.push({ lon: dateline, lat: latitude });
    pieces.push([{ lon: -dateline, lat: latitude }, end]);
  }
  return pieces;
}

function lineGeometry(line: GeoPoint[]): GeoShapeGeometry {
  const pieces = splitLineAtDateline(line);
  return pieces.length === 1
    ? { type: "LineString", coordinates: pieces[0]! }
    : { type: "MultiLineString", coordinates: pieces };
}

function multiLineGeometry(lines: GeoPoint[][]): GeoShapeGeometry {
  const coordinates: GeoPoint[][] = [];
  for (const line of lines) {
    if (line.length === 0) coordinates.push([]);
    else coordinates.push(...splitLineAtDateline(line));
  }
  return { type: "MultiLineString", coordinates };
}

function samePosition(left: GeoPoint, right: GeoPoint): boolean {
  return Math.abs(left.lon - right.lon) <= GEOMETRY_EPSILON
    && Math.abs(left.lat - right.lat) <= GEOMETRY_EPSILON;
}

function parseRing(value: unknown, options: GeoShapeParseOptions): GeoPoint[] {
  if (Array.isArray(value) && value.length === 0) return [];
  const ring = parsePositions(value, options, 3, "geo_shape polygon ring");
  if (!samePosition(ring[0]!, ring.at(-1)!)) {
    if (!options.coerce) throw new Error("geo_shape polygon rings must be closed");
    ring.push({ ...ring[0]! });
  }
  if (ring.length < 4) throw new Error("geo_shape polygon rings require at least [4] coordinates");
  return ring;
}

function geometryCollection(geometries: GeoShapeGeometry[]): GeoShapeGeometry {
  return { type: "GeometryCollection", geometries };
}

function polygonFromEnvelope(coordinates: unknown, options: GeoShapeParseOptions): GeoShapeGeometry {
  if (!Array.isArray(coordinates) || coordinates.length !== 2) {
    throw new Error("geo_shape envelope coordinates must contain top-left and bottom-right points");
  }
  const topLeft = parsePosition(coordinates[0], options);
  const bottomRight = parsePosition(coordinates[1], options);
  const topRight = { lon: bottomRight.lon, lat: topLeft.lat };
  const bottomLeft = { lon: topLeft.lon, lat: bottomRight.lat };
  return {
    type: "Polygon",
    coordinates: [[topLeft, topRight, bottomRight, bottomLeft, topLeft]],
  };
}

function parseCoordinateGeometry(type: string, coordinates: unknown, options: GeoShapeParseOptions): GeoShapeGeometry {
  const cartesian = options.coordinateSystem === "cartesian";
  const shapeType = cartesian ? "cartesian_shape" : "geo_shape";
  switch (type.toLowerCase()) {
    case "point":
      if (Array.isArray(coordinates) && coordinates.length === 0) return { type: "Point", coordinates: null };
      return { type: "Point", coordinates: parsePosition(coordinates, options) };
    case "linestring": {
      if (Array.isArray(coordinates) && coordinates.length === 0) return { type: "LineString", coordinates: [] };
      const line = parsePositions(coordinates, options, 2, `${shapeType} LineString`);
      return cartesian ? { type: "LineString", coordinates: line } : lineGeometry(line);
    }
    case "polygon": {
      if (!Array.isArray(coordinates)) throw new Error("geo_shape Polygon coordinates must be an array");
      if (coordinates.length === 0) return { type: "Polygon", coordinates: [[]] };
      return { type: "Polygon", coordinates: coordinates.map((ring) => parseRing(ring, options)) };
    }
    case "multipoint":
      if (Array.isArray(coordinates) && coordinates.length === 0) return { type: "MultiPoint", coordinates: [] };
      return { type: "MultiPoint", coordinates: parsePositions(coordinates, options, 1, "geo_shape MultiPoint") };
    case "multilinestring": {
      if (Array.isArray(coordinates) && coordinates.length === 0) return { type: "MultiLineString", coordinates: [] };
      if (!Array.isArray(coordinates) || coordinates.length === 0) throw new Error(`${shapeType} MultiLineString requires at least one line`);
      const lines = coordinates.map((line) => Array.isArray(line) && line.length === 0
        ? [] : parsePositions(line, options, 2, `${shapeType} MultiLineString`));
      return cartesian ? { type: "MultiLineString", coordinates: lines } : multiLineGeometry(lines);
    }
    case "multipolygon": {
      if (!Array.isArray(coordinates)) throw new Error("geo_shape MultiPolygon coordinates must be an array");
      return {
        type: "MultiPolygon",
        coordinates: coordinates.map((polygon) => {
          if (!Array.isArray(polygon)) throw new Error("geo_shape MultiPolygon polygon coordinates must be an array");
          return polygon.map((ring) => parseRing(ring, options));
        }),
      };
    }
    case "envelope":
      return polygonFromEnvelope(coordinates, options);
    default:
      throw new Error(`unsupported geo_shape type [${type}]`);
  }
}

function stripParentheses(value: string, label: string): string {
  const trimmed = value.trim();
  if (!trimmed.startsWith("(") || !trimmed.endsWith(")")) throw new Error(`invalid geo_shape WKT ${label}`);
  let depth = 0;
  for (let index = 0; index < trimmed.length; index += 1) {
    if (trimmed[index] === "(") depth += 1;
    else if (trimmed[index] === ")") {
      depth -= 1;
      if (depth === 0 && index !== trimmed.length - 1) throw new Error(`invalid geo_shape WKT ${label}`);
      if (depth < 0) throw new Error(`invalid geo_shape WKT ${label}`);
    }
  }
  if (depth !== 0) throw new Error(`invalid geo_shape WKT ${label}`);
  return trimmed.slice(1, -1).trim();
}

function splitWktParts(value: string): string[] {
  const parts: string[] = [];
  let depth = 0;
  let start = 0;
  for (let index = 0; index < value.length; index += 1) {
    if (value[index] === "(") depth += 1;
    else if (value[index] === ")") depth -= 1;
    else if (value[index] === "," && depth === 0) {
      parts.push(value.slice(start, index).trim());
      start = index + 1;
    }
    if (depth < 0) throw new Error("invalid geo_shape WKT parentheses");
  }
  if (depth !== 0) throw new Error("invalid geo_shape WKT parentheses");
  if (value.slice(start).trim()) parts.push(value.slice(start).trim());
  return parts;
}

function parseWktPosition(value: string, options: GeoShapeParseOptions): GeoPoint {
  const ordinates = value.trim().split(/\s+/u).map(Number);
  return parsePosition(ordinates, options);
}

function parseWktLine(value: string, options: GeoShapeParseOptions, label: string): GeoPoint[] {
  const content = stripParentheses(value, label);
  return parsePositions(splitWktParts(content).map((part) => part.split(/\s+/u).map(Number)), options, 2, `geo_shape WKT ${label}`);
}

function parseWktPolygon(value: string, options: GeoShapeParseOptions): GeoShapeGeometry {
  const content = stripParentheses(value, "POLYGON");
  const rings = splitWktParts(content).map((ring) => parseRing(
    splitWktParts(stripParentheses(ring, "POLYGON ring")).map((part) => part.split(/\s+/u).map(Number)),
    options,
  ));
  if (rings.length === 0) throw new Error("geo_shape WKT POLYGON requires at least one ring");
  return { type: "Polygon", coordinates: rings };
}

function emptyWktGeometry(type: string): GeoShapeGeometry {
  switch (type) {
    case "POINT": return { type: "Point", coordinates: null };
    case "LINESTRING": return { type: "LineString", coordinates: [] };
    case "POLYGON":
    case "BBOX": return { type: "Polygon", coordinates: [] };
    case "MULTIPOINT": return { type: "MultiPoint", coordinates: [] };
    case "MULTILINESTRING": return { type: "MultiLineString", coordinates: [] };
    case "MULTIPOLYGON": return { type: "MultiPolygon", coordinates: [] };
    case "GEOMETRYCOLLECTION": return geometryCollection([]);
    default: throw new Error(`unsupported geo_shape WKT type [${type}]`);
  }
}

function parseWkt(value: string, options: GeoShapeParseOptions): GeoShapeGeometry {
  const match = /^\s*([a-z]+)(?:\s+[zm]{1,2})?\s*(.*)$/isu.exec(value);
  if (!match) throw new Error("geo_shape WKT must begin with a geometry type");
  const type = match[1]!.toUpperCase();
  const body = match[2]!.trim();
  if (body.toUpperCase() === "EMPTY") return emptyWktGeometry(type);

  if (type === "BBOX") {
    const values = stripParentheses(body, "BBOX").split(",").map(Number);
    if (values.length !== 4 || values.some((number) => !Number.isFinite(number))) throw new Error("geo_shape WKT BBOX requires minLon, maxLon, maxLat, and minLat");
    return polygonFromEnvelope([[values[0], values[2]], [values[1], values[3]]], options);
  }
  if (type === "POINT") return { type: "Point", coordinates: parseWktPosition(stripParentheses(body, "POINT"), options) };
  if (type === "LINESTRING") {
    const line = parseWktLine(body, options, "LINESTRING");
    return options.coordinateSystem === "cartesian" ? { type: "LineString", coordinates: line } : lineGeometry(line);
  }
  if (type === "POLYGON") return parseWktPolygon(body, options);
  if (type === "MULTIPOINT") {
    const points = splitWktParts(stripParentheses(body, "MULTIPOINT")).map((part) =>
      parseWktPosition(part.trim().startsWith("(") ? stripParentheses(part, "MULTIPOINT point") : part, options));
    if (points.length === 0) throw new Error("geo_shape WKT MULTIPOINT requires at least one point");
    return { type: "MultiPoint", coordinates: points };
  }
  if (type === "MULTILINESTRING") {
    const lines = splitWktParts(stripParentheses(body, "MULTILINESTRING"))
      .map((line) => line.toUpperCase() === "EMPTY" ? [] : parseWktLine(line, options, "MULTILINESTRING line"));
    if (lines.length === 0) throw new Error("geo_shape WKT MULTILINESTRING requires at least one line");
    return options.coordinateSystem === "cartesian" ? { type: "MultiLineString", coordinates: lines } : multiLineGeometry(lines);
  }
  if (type === "MULTIPOLYGON") {
    const polygons = splitWktParts(stripParentheses(body, "MULTIPOLYGON")).map((polygon) => {
      if (polygon.toUpperCase() === "EMPTY") return [];
      const parsed = parseWktPolygon(polygon, options);
      return parsed.type === "Polygon" ? parsed.coordinates : [];
    });
    if (polygons.length === 0) throw new Error("geo_shape WKT MULTIPOLYGON requires at least one polygon");
    return { type: "MultiPolygon", coordinates: polygons };
  }
  if (type === "GEOMETRYCOLLECTION") {
    const geometries = splitWktParts(stripParentheses(body, "GEOMETRYCOLLECTION")).map((part) => parseWkt(part, options));
    return geometryCollection(geometries);
  }
  throw new Error(`unsupported geo_shape WKT type [${type}]`);
}

function signedRingArea(ring: GeoPoint[]): number {
  let area = 0;
  for (let position = 1; position < ring.length; position += 1) {
    const previous = ring[position - 1]!;
    const current = ring[position]!;
    area += previous.lon * current.lat - previous.lat * current.lon;
  }
  return area;
}

function polygonNeedsDatelineTranslation(polygon: GeoPoint[][], orientation: GeoShapeOrientation): boolean {
  const shell = polygon[0];
  if (!shell || shell.length === 0) return false;
  let minLon = Number.POSITIVE_INFINITY;
  let maxLon = Number.NEGATIVE_INFINITY;
  for (const point of shell) {
    minLon = Math.min(minLon, point.lon);
    maxLon = Math.max(maxLon, point.lon);
  }
  const longitudeRange = maxLon - minLon;
  if (longitudeRange < 180 || longitudeRange === 360) return false;
  const area = signedRingArea(shell);
  if (area === 0) return false;
  const ringIsClockwise = area < 0;
  const expectedClockwise = orientation === "left";
  return ringIsClockwise !== expectedClockwise;
}

function clipConvexRingAtLongitude(ring: GeoPoint[], longitude: number, keepWest: boolean): GeoPoint[] {
  if (ring.length === 0) return [];
  const isInside = (point: GeoPoint): boolean => keepWest
    ? point.lon <= longitude + GEOMETRY_EPSILON
    : point.lon >= longitude - GEOMETRY_EPSILON;
  const intersection = (start: GeoPoint, end: GeoPoint): GeoPoint => {
    const delta = end.lon - start.lon;
    if (Math.abs(delta) <= GEOMETRY_EPSILON) return { lon: longitude, lat: start.lat };
    const ratio = (longitude - start.lon) / delta;
    return { lon: longitude, lat: start.lat + (end.lat - start.lat) * ratio };
  };
  const clipped: GeoPoint[] = [];
  let previous = ring.at(-1)!;
  for (const current of ring) {
    const previousInside = isInside(previous);
    const currentInside = isInside(current);
    if (currentInside) {
      if (!previousInside) clipped.push(intersection(previous, current));
      clipped.push(current);
    } else if (previousInside) {
      clipped.push(intersection(previous, current));
    }
    previous = current;
  }
  return clipped.filter((point, position) => position === 0 || !samePosition(point, clipped[position - 1]!));
}

function ringArea(ring: GeoPoint[]): number {
  return Math.abs(signedRingArea([...ring, ...(ring.length > 0 ? [ring[0]!] : [])])) / 2;
}

function shiftedPolygonPieces(polygon: GeoPoint[][]): GeoPoint[][][] {
  const shifted = polygon.map((ring) => ring.map((point) => ({
    lon: point.lon < 0 ? point.lon + 360 : point.lon,
    lat: point.lat,
  })));
  const triangles = tessellateGeoPolygon(shifted);
  if (triangles.length === 0) return [];
  const pieces: GeoPoint[][][] = [];
  for (const triangle of triangles) {
    const openRing = triangle.vertices;
    const west = clipConvexRingAtLongitude(openRing, 180, true);
    if (west.length >= 3 && ringArea(west) > 0) {
      const normalized = west.map((point) => ({ ...point }));
      normalized.push({ ...normalized[0]! });
      pieces.push([normalized]);
    }
    const east = clipConvexRingAtLongitude(openRing, 180, false);
    if (east.length >= 3 && ringArea(east) > 0) {
      const normalized = east.map((point) => ({ lon: point.lon >= 180 ? point.lon - 360 : point.lon, lat: point.lat }));
      normalized.push({ ...normalized[0]! });
      pieces.push([normalized]);
    }
  }
  return pieces;
}

function normalizeGeoShapeOrientation(geometry: GeoShapeGeometry, orientation: GeoShapeOrientation): GeoShapeGeometry {
  switch (geometry.type) {
    case "Polygon": {
      if (!polygonNeedsDatelineTranslation(geometry.coordinates, orientation)) return geometry;
      const pieces = shiftedPolygonPieces(geometry.coordinates);
      return pieces.length > 0 ? { type: "MultiPolygon", coordinates: pieces } : geometry;
    }
    case "MultiPolygon": {
      const polygons = geometry.coordinates.flatMap((polygon) => {
        if (!polygonNeedsDatelineTranslation(polygon, orientation)) return [polygon];
        const pieces = shiftedPolygonPieces(polygon);
        return pieces.length > 0 ? pieces : [polygon];
      });
      return polygons.length === geometry.coordinates.length && polygons.every((polygon, index) => polygon === geometry.coordinates[index])
        ? geometry
        : { type: "MultiPolygon", coordinates: polygons };
    }
    case "GeometryCollection":
      return { type: "GeometryCollection", geometries: geometry.geometries.map((child) => normalizeGeoShapeOrientation(child, orientation)) };
    case "Point":
    case "LineString":
    case "MultiPoint":
    case "MultiLineString":
      return geometry;
  }
}

function parseGeometry(
  value: unknown,
  options: GeoShapeParseOptions,
  geoJsonOrientation: GeoShapeOrientation = "right",
): GeoShapeGeometry {
  if (typeof value === "string") {
    return normalizeGeoShapeOrientation(parseWkt(value, options), parseGeoShapeOrientation(options.orientation));
  }
  if (Array.isArray(value)) {
    if (value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number")) {
      return { type: "Point", coordinates: parsePosition(value, options) };
    }
    if (value.length === 0) throw new Error("geo_shape arrays must contain at least one shape");
    return geometryCollection(value.map((entry) => parseGeometry(entry, options, geoJsonOrientation)));
  }
  const object = objectValue(value);
  if (!object || typeof object.type !== "string") throw new Error("geo_shape value must be GeoJSON, WKT, or an array of shapes");
  const type = object.type.toLowerCase();
  const orientation = parseGeoShapeOrientation(object.orientation, geoJsonOrientation);
  if (type === "geometrycollection") {
    if (!Array.isArray(object.geometries)) throw new Error("geo_shape GeometryCollection requires a geometries array");
    return geometryCollection(object.geometries.map((entry) => parseGeometry(entry, options, orientation)));
  }
  return normalizeGeoShapeOrientation(parseCoordinateGeometry(object.type, object.coordinates, options), orientation);
}

export function parseGeoShape(value: unknown, options: GeoShapeParseOptions = {}): GeoShapeGeometry {
  return parseGeometry(value, options);
}

export function geoShapeToGeoJson(geometry: GeoShapeGeometry): Record<string, unknown> {
  const position = (point: GeoPoint): [number, number] => [point.lon, point.lat];
  const positions = (points: GeoPoint[]): [number, number][] => points.map(position);
  switch (geometry.type) {
    case "Point": return { type: geometry.type, coordinates: geometry.coordinates ? position(geometry.coordinates) : [] };
    case "LineString": return { type: geometry.type, coordinates: positions(geometry.coordinates) };
    case "Polygon": return {
      type: geometry.type,
      coordinates: geometry.coordinates.length === 0 || geometry.coordinates.every((ring) => ring.length === 0)
        ? [] : geometry.coordinates.map(positions),
    };
    case "MultiPoint": return { type: geometry.type, coordinates: positions(geometry.coordinates) };
    case "MultiLineString": return { type: geometry.type, coordinates: geometry.coordinates.map(positions) };
    case "MultiPolygon": return {
      type: geometry.type,
      coordinates: geometry.coordinates.map((polygon) => polygon.length === 0 || polygon.every((ring) => ring.length === 0)
        ? [] : polygon.map(positions)),
    };
    case "GeometryCollection": return { type: geometry.type, geometries: geometry.geometries.map(geoShapeToGeoJson) };
  }
}

export function geoShapeToWkt(geometry: GeoShapeGeometry): string {
  const position = (point: GeoPoint): string => `${String(point.lon)} ${String(point.lat)}`;
  const positions = (points: GeoPoint[]): string => points.map(position).join(", ");
  const rings = (polygons: GeoPoint[][]): string => polygons.map((ring) => `(${positions(ring)})`).join(", ");
  switch (geometry.type) {
    case "Point": return geometry.coordinates ? `POINT (${position(geometry.coordinates)})` : "POINT EMPTY";
    case "LineString": return geometry.coordinates.length === 0 ? "LINESTRING EMPTY" : `LINESTRING (${positions(geometry.coordinates)})`;
    case "Polygon": return geometry.coordinates.length === 0 || geometry.coordinates.every((ring) => ring.length === 0)
      ? "POLYGON EMPTY" : `POLYGON (${rings(geometry.coordinates)})`;
    case "MultiPoint": return geometry.coordinates.length === 0
      ? "MULTIPOINT EMPTY" : `MULTIPOINT (${positions(geometry.coordinates)})`;
    case "MultiLineString": return geometry.coordinates.length === 0
      ? "MULTILINESTRING EMPTY"
      : `MULTILINESTRING (${geometry.coordinates.map((line) => line.length === 0 ? "EMPTY" : `(${positions(line)})`).join(", ")})`;
    case "MultiPolygon": return geometry.coordinates.length === 0
      ? "MULTIPOLYGON EMPTY"
      : `MULTIPOLYGON (${geometry.coordinates.map((polygon) => polygon.length === 0 || polygon.every((ring) => ring.length === 0)
        ? "EMPTY" : `(${rings(polygon)})`).join(", ")})`;
    case "GeometryCollection": return geometry.geometries.length === 0
      ? "GEOMETRYCOLLECTION EMPTY" : `GEOMETRYCOLLECTION (${geometry.geometries.map(geoShapeToWkt).join(", ")})`;
  }
}

export function parseCartesianShape(value: unknown, options: Omit<GeoShapeParseOptions, "coordinateSystem"> = {}): GeoShapeGeometry {
  return parseGeometry(value, { ...options, coordinateSystem: "cartesian" });
}

function cartesianPointsFromGeometry(geometry: GeoShapeGeometry): GeoPoint[] {
  if (geometry.type === "Point") return geometry.coordinates ? [geometry.coordinates] : [];
  if (geometry.type === "GeometryCollection") {
    return geometry.geometries.flatMap((child) => {
      if (child.type !== "Point" && child.type !== "GeometryCollection") {
        throw new Error("cartesian_point values must contain only points");
      }
      return cartesianPointsFromGeometry(child);
    });
  }
  throw new Error("cartesian_point values must contain only points");
}

export function parseCartesianPoints(value: unknown, options: CartesianPointParseOptions = {}): GeoPoint[] {
  if (value === null || value === undefined) return [];
  if (Array.isArray(value) && !(value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number"))) {
    return value.flatMap((entry) => parseCartesianPoints(entry, options));
  }
  try {
    let pointValue = value;
    if (typeof value === "string") {
      const pair = /^\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)\s*,\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)\s*$/iu.exec(value);
      if (pair) pointValue = [Number(pair[1]), Number(pair[2])];
    } else if (value !== null && typeof value === "object" && !Array.isArray(value)) {
      const object = value as Record<string, unknown>;
      if (typeof object.x === "number" || typeof object.y === "number") {
        pointValue = [object.x, object.y, ...(object.z === undefined ? [] : [object.z])];
      }
    }
    return cartesianPointsFromGeometry(parseCartesianShape(pointValue, {
      ...(options.ignoreZ === undefined ? {} : { ignoreZ: options.ignoreZ }),
    }));
  } catch (error) {
    if (options.ignoreMalformed) return [];
    throw error;
  }
}

export function geoShapeFromPoints(points: GeoPoint[]): GeoShapeGeometry {
  return points.length === 1
    ? { type: "Point", coordinates: points[0]! }
    : { type: "MultiPoint", coordinates: points };
}

function pointToSegmentDistance(point: GeoPoint, start: GeoPoint, end: GeoPoint): number {
  const deltaX = end.lon - start.lon;
  const deltaY = end.lat - start.lat;
  const lengthSquared = deltaX * deltaX + deltaY * deltaY;
  if (lengthSquared === 0) return Math.hypot(point.lon - start.lon, point.lat - start.lat);
  const position = Math.max(0, Math.min(1,
    ((point.lon - start.lon) * deltaX + (point.lat - start.lat) * deltaY) / lengthSquared));
  return Math.hypot(point.lon - (start.lon + position * deltaX), point.lat - (start.lat + position * deltaY));
}

function simplifyCoordinates(coordinates: GeoPoint[], tolerance: number): GeoPoint[] {
  if (coordinates.length <= 2) return [...coordinates];
  const keep = new Uint8Array(coordinates.length);
  keep.fill(1);
  const ranges: Array<[number, number]> = [[0, coordinates.length - 1]];
  while (ranges.length > 0) {
    const [startIndex, endIndex] = ranges.pop()!;
    if (startIndex + 1 === endIndex) continue;
    const start = coordinates[startIndex]!;
    const end = coordinates[endIndex]!;
    let farthestIndex = startIndex;
    let farthestDistance = -1;
    for (let index = startIndex + 1; index < endIndex; index++) {
      const distance = pointToSegmentDistance(coordinates[index]!, start, end);
      if (distance > farthestDistance) {
        farthestDistance = distance;
        farthestIndex = index;
      }
    }
    if (farthestDistance <= tolerance) {
      for (let index = startIndex + 1; index < endIndex; index++) keep[index] = 0;
    } else {
      ranges.push([startIndex, farthestIndex], [farthestIndex, endIndex]);
    }
  }
  return coordinates.filter((_, index) => keep[index] === 1);
}

function samePoint(left: GeoPoint, right: GeoPoint): boolean {
  return left.lon === right.lon && left.lat === right.lat;
}

function simplifyRing(ring: GeoPoint[], tolerance: number): GeoPoint[] | undefined {
  let simplified = simplifyCoordinates(ring, tolerance);
  if (ring.length >= 4 && samePoint(ring[0]!, ring.at(-1)!)) {
    if (simplified.length >= 4 && samePoint(simplified[0]!, simplified.at(-1)!)) {
      const start = simplified[0]!;
      const previous = simplified[simplified.length - 2]!;
      const next = simplified[1]!;
      if (pointToSegmentDistance(start, next, previous) <= tolerance) {
        simplified = simplified.slice(1, -1);
        if (simplified.length > 0 && !samePoint(simplified[0]!, simplified.at(-1)!)) {
          simplified.push(simplified[0]!);
        }
      }
    }
  }
  if (simplified.length >= 4) return simplified;
  return undefined;
}

function simplifyPolygon(polygon: GeoPoint[][], tolerance: number): GeoPoint[][] | undefined {
  const shell = polygon[0];
  if (!shell) return undefined;
  const simplifiedShell = simplifyRing(shell, tolerance);
  if (!simplifiedShell) return undefined;
  const holes = polygon.slice(1)
    .map((ring) => simplifyRing(ring, tolerance))
    .filter((ring): ring is GeoPoint[] => ring !== undefined);
  return [simplifiedShell, ...holes];
}

type GeoShapeArea = Extract<GeoShapeGeometry, { type: "Polygon" | "MultiPolygon" }>;

function geoShapeToJstsJson(geometry: GeoShapeGeometry): Record<string, unknown> {
  const coordinates = (points: GeoPoint[]): number[][] => points.map((point) => [point.lon, point.lat]);
  switch (geometry.type) {
    case "Point": return { type: geometry.type, coordinates: geometry.coordinates ? [geometry.coordinates.lon, geometry.coordinates.lat] : [] };
    case "LineString":
    case "MultiPoint": return { type: geometry.type, coordinates: coordinates(geometry.coordinates) };
    case "Polygon":
    case "MultiLineString": return { type: geometry.type, coordinates: geometry.coordinates.map(coordinates) };
    case "MultiPolygon": return { type: geometry.type, coordinates: geometry.coordinates.map((polygon) => polygon.map(coordinates)) };
    case "GeometryCollection": return { type: geometry.type, geometries: geometry.geometries.map(geoShapeToJstsJson) };
  }
}

function geoShapeFromJstsJson(value: Record<string, unknown>): GeoShapeGeometry {
  const point = (position: unknown): GeoPoint => {
    if (!Array.isArray(position) || typeof position[0] !== "number" || typeof position[1] !== "number") {
      throw new Error("JSTS returned an invalid coordinate");
    }
    return { lon: position[0], lat: position[1] };
  };
  const points = (coordinates: unknown): GeoPoint[] => {
    if (!Array.isArray(coordinates)) throw new Error("JSTS returned invalid coordinates");
    return coordinates.map(point);
  };
  switch (value.type) {
    case "Point": return {
      type: "Point",
      coordinates: Array.isArray(value.coordinates) && value.coordinates.length === 0 ? null : point(value.coordinates),
    };
    case "LineString":
    case "MultiPoint":
      return { type: value.type, coordinates: points(value.coordinates) };
    case "Polygon":
    case "MultiLineString": {
      if (!Array.isArray(value.coordinates)) throw new Error("JSTS returned invalid coordinates");
      return { type: value.type, coordinates: value.coordinates.map(points) };
    }
    case "MultiPolygon": {
      if (!Array.isArray(value.coordinates)) throw new Error("JSTS returned invalid coordinates");
      return {
        type: value.type,
        coordinates: value.coordinates.map((polygon) => {
          if (!Array.isArray(polygon)) throw new Error("JSTS returned invalid multipolygon coordinates");
          return polygon.map(points);
        }),
      };
    }
    case "GeometryCollection": {
      if (!Array.isArray(value.geometries)) throw new Error("JSTS returned invalid geometries");
      return { type: value.type, geometries: value.geometries.map((geometry) => {
        if (geometry === null || typeof geometry !== "object" || Array.isArray(geometry)) {
          throw new Error("JSTS returned an invalid geometry");
        }
        return geoShapeFromJstsJson(geometry as Record<string, unknown>);
      }) };
    }
    default:
      throw new Error(`JSTS returned an unsupported geometry type [${String(value.type)}]`);
  }
}

function repairSimplifiedArea(geometry: GeoShapeArea): GeoShapeArea {
  const reader = new GeoJSONReader(new GeometryFactory());
  const writer = new GeoJSONWriter();
  const jstsGeometry = reader.read(geoShapeToJstsJson(geometry));
  if (jstsGeometry.getDimension() === 2 && IsValidOp.isValid(jstsGeometry)) return geometry;
  const repaired = geoShapeFromJstsJson(writer.write(BufferOp.bufferOp(jstsGeometry, 0)) as Record<string, unknown>);
  if (repaired.type !== "Polygon" && repaired.type !== "MultiPolygon") {
    throw new Error(`JSTS returned a non-area geometry [${repaired.type}]`);
  }
  return repaired;
}

export function geoShapeIsEmpty(geometry: GeoShapeGeometry): boolean {
  switch (geometry.type) {
    case "Polygon": return geometry.coordinates.length === 0 || geometry.coordinates[0]?.length === 0;
    case "MultiPolygon": return geometry.coordinates.length === 0
      || geometry.coordinates.every((polygon) => polygon.length === 0 || polygon[0]?.length === 0);
    case "GeometryCollection": return geometry.geometries.every(geoShapeIsEmpty);
    case "Point": return geometry.coordinates === null;
    case "LineString":
    case "MultiPoint": return geometry.coordinates.length === 0;
    case "MultiLineString": return geometry.coordinates.every((line) => line.length === 0);
  }
}

export function simplifyGeoShape(geometry: GeoShapeGeometry, tolerance: number): GeoShapeGeometry {
  if (tolerance < 0) throw new RangeError("tolerance must not be negative");
  switch (geometry.type) {
    case "Point": return geometry;
    case "LineString": return { ...geometry, coordinates: simplifyCoordinates(geometry.coordinates, tolerance) };
    case "MultiPoint": return { ...geometry, coordinates: simplifyCoordinates(geometry.coordinates, tolerance) };
    case "Polygon": return repairSimplifiedArea({
      type: "Polygon",
      coordinates: simplifyPolygon(geometry.coordinates, tolerance) ?? [[]],
    });
    case "MultiLineString": return { ...geometry, coordinates: geometry.coordinates.map((line) => simplifyCoordinates(line, tolerance)) };
    case "MultiPolygon": return repairSimplifiedArea({
      ...geometry,
      coordinates: geometry.coordinates
        .map((polygon) => simplifyPolygon(polygon, tolerance))
        .filter((polygon): polygon is GeoPoint[][] => polygon !== undefined),
    });
    case "GeometryCollection": return {
      ...geometry,
      geometries: geometry.geometries
        .map((child) => simplifyGeoShape(child, tolerance))
        .filter((child) => !geoShapeIsEmpty(child)),
    };
  }
}

export function simplifyGeoShapePreserveTopology(geometry: GeoShapeGeometry, tolerance: number): GeoShapeGeometry {
  if (tolerance < 0) throw new RangeError("tolerance must not be negative");
  const reader = new GeoJSONReader(new GeometryFactory());
  const writer = new GeoJSONWriter();
  const jstsGeometry = reader.read(geoShapeToJstsJson(geometry));
  const simplified = TopologyPreservingSimplifier.simplify(jstsGeometry, tolerance);
  return geoShapeFromJstsJson(writer.write(simplified) as Record<string, unknown>);
}

export interface GeoShapeBufferOptions {
  quad_segs?: number;
  endcap?: "round" | "flat" | "square";
  join?: "round" | "mitre" | "bevel";
  mitre_limit?: number;
}

export function bufferGeoShape(geometry: GeoShapeGeometry, distance: number, options: GeoShapeBufferOptions = {}): GeoShapeGeometry {
  if (distance === 0) return geometry;
  const reader = new GeoJSONReader(new GeometryFactory());
  const writer = new GeoJSONWriter();
  const parameters = new BufferParameters();
  if (options.quad_segs !== undefined) parameters.setQuadrantSegments(options.quad_segs);
  if (options.endcap !== undefined) {
    const endCapStyles = {
      round: BufferParameters.CAP_ROUND,
      flat: BufferParameters.CAP_FLAT,
      square: BufferParameters.CAP_SQUARE,
    };
    parameters.setEndCapStyle(endCapStyles[options.endcap]);
  }
  if (options.join !== undefined) {
    const joinStyles = {
      round: BufferParameters.JOIN_ROUND,
      mitre: BufferParameters.JOIN_MITRE,
      bevel: BufferParameters.JOIN_BEVEL,
    };
    parameters.setJoinStyle(joinStyles[options.join]);
  }
  if (options.mitre_limit !== undefined) parameters.setMitreLimit(options.mitre_limit);
  const jstsGeometry = reader.read(geoShapeToJstsJson(geometry));
  const buffered = BufferOp.bufferOp(jstsGeometry, distance, parameters);
  return geoShapeFromJstsJson(writer.write(buffered) as Record<string, unknown>);
}

export type GeoShapeOverlayOperation = "union" | "intersection" | "difference" | "symDifference";

export function overlayGeoShapes(
  left: GeoShapeGeometry,
  right: GeoShapeGeometry,
  operation: GeoShapeOverlayOperation,
): GeoShapeGeometry {
  if (left.type === "Point" && right.type === "Point") {
    const leftPoint = left.coordinates;
    const rightPoint = right.coordinates;
    const same = leftPoint !== null && rightPoint !== null && samePoint(leftPoint, rightPoint);
    if (operation === "intersection") return same ? left : { type: "Point", coordinates: null };
    if (operation === "difference") return leftPoint !== null && !same ? left : { type: "Point", coordinates: null };
    if (operation === "union" || operation === "symDifference") {
      if (leftPoint === null) return right;
      if (rightPoint === null || operation === "union" && same) return left;
      if (operation === "symDifference" && same) return { type: "Point", coordinates: null };
      return { type: "MultiPoint", coordinates: [leftPoint, rightPoint] };
    }
  }
  const reader = new GeoJSONReader(new GeometryFactory());
  const writer = new GeoJSONWriter();
  const leftGeometry = reader.read(geoShapeToJstsJson(left));
  const rightGeometry = reader.read(geoShapeToJstsJson(right));
  const result = operation === "union" ? OverlayOp.union(leftGeometry, rightGeometry)
    : operation === "intersection" ? OverlayOp.intersection(leftGeometry, rightGeometry)
      : operation === "difference" ? OverlayOp.difference(leftGeometry, rightGeometry)
        : OverlayOp.symDifference(leftGeometry, rightGeometry);
  return geoShapeFromJstsJson(writer.write(result) as Record<string, unknown>);
}

function geometryParts(geometry: GeoShapeGeometry): GeoShapeGeometry[] {
  if (geometry.type !== "GeometryCollection") return [geometry];
  return geometry.geometries.flatMap(geometryParts);
}

export function geoShapePoints(geometry: GeoShapeGeometry): GeoPoint[] {
  switch (geometry.type) {
    case "Point": return geometry.coordinates ? [geometry.coordinates] : [];
    case "LineString": return geometry.coordinates;
    case "Polygon": return geometry.coordinates.flat();
    case "MultiPoint": return geometry.coordinates;
    case "MultiLineString": return geometry.coordinates.flat();
    case "MultiPolygon": return geometry.coordinates.flat(2);
    case "GeometryCollection": return geometry.geometries.flatMap(geoShapePoints);
  }
}

function boundsForPoints(points: GeoPoint[]): GeoShapeBounds | undefined {
  if (points.length === 0) return undefined;
  return points.reduce<GeoShapeBounds>((bounds, point) => ({
    minLon: Math.min(bounds.minLon, point.lon),
    maxLon: Math.max(bounds.maxLon, point.lon),
    minLat: Math.min(bounds.minLat, point.lat),
    maxLat: Math.max(bounds.maxLat, point.lat),
  }), {
    minLon: points[0]!.lon,
    maxLon: points[0]!.lon,
    minLat: points[0]!.lat,
    maxLat: points[0]!.lat,
  });
}

function mergeGeoShapeBounds(bounds: GeoShapeBounds[]): GeoShapeBounds {
  return bounds.reduce<GeoShapeBounds>((merged, current) => ({
    minLon: Math.min(merged.minLon, current.minLon),
    maxLon: Math.max(merged.maxLon, current.maxLon),
    minLat: Math.min(merged.minLat, current.minLat),
    maxLat: Math.max(merged.maxLat, current.maxLat),
  }), { ...bounds[0]! });
}

export function geoShapeBounds(geometry: GeoShapeGeometry): GeoShapeBounds | undefined {
  return boundsForPoints(geoShapePoints(geometry));
}

function triangleEdgeKey(left: number, right: number): string {
  return left < right ? `${left}:${right}` : `${right}:${left}`;
}

function tessellateGeoPolygon(polygon: GeoPoint[][]): GeoShapeTriangle[] {
  if (polygon.length === 0) return [];
  const vertices: GeoPoint[] = [];
  const coordinates: number[] = [];
  const holeIndices: number[] = [];
  const shapeEdges = new Set<string>();
  for (let ringPosition = 0; ringPosition < polygon.length; ringPosition += 1) {
    const ring = polygon[ringPosition]!;
    const openRing = ring.length > 1 && samePosition(ring[0]!, ring.at(-1)!) ? ring.slice(0, -1) : ring;
    if (ringPosition > 0) holeIndices.push(vertices.length);
    const ringStart = vertices.length;
    vertices.push(...openRing);
    for (const point of openRing) coordinates.push(point.lon, point.lat);
    for (let position = 0; position < openRing.length; position += 1) {
      shapeEdges.add(triangleEdgeKey(ringStart + position, ringStart + (position + 1) % openRing.length));
    }
  }
  const triangleIndices = earcut(coordinates, holeIndices, 2);
  const triangles: GeoShapeTriangle[] = [];
  for (let position = 0; position + 2 < triangleIndices.length; position += 3) {
    const aIndex = triangleIndices[position]!;
    const bIndex = triangleIndices[position + 1]!;
    const cIndex = triangleIndices[position + 2]!;
    const verticesForTriangle: [GeoPoint, GeoPoint, GeoPoint] = [vertices[aIndex]!, vertices[bIndex]!, vertices[cIndex]!];
    const bounds = boundsForPoints(verticesForTriangle);
    if (!bounds) continue;
    triangles.push({
      vertices: verticesForTriangle,
      bounds,
      edgesFromShape: [
        shapeEdges.has(triangleEdgeKey(aIndex, bIndex)),
        shapeEdges.has(triangleEdgeKey(bIndex, cIndex)),
        shapeEdges.has(triangleEdgeKey(cIndex, aIndex)),
      ],
    });
  }
  return triangles;
}

interface GeoShapeIndexData {
  bounds: GeoShapeBounds[];
  triangles: GeoShapeTriangle[];
}

function boundsAsIndexData(bounds: GeoShapeBounds | undefined): GeoShapeIndexData {
  return { bounds: bounds ? [bounds] : [], triangles: [] };
}

function lineIndexData(line: GeoPoint[]): GeoShapeIndexData {
  if (line.length === 1) return boundsAsIndexData(boundsForPoints(line));
  const bounds: GeoShapeBounds[] = [];
  for (let position = 1; position < line.length; position += 1) {
    const segmentBounds = boundsForPoints([line[position - 1]!, line[position]!]);
    if (segmentBounds) bounds.push(segmentBounds);
  }
  return { bounds, triangles: [] };
}

function polygonIndexData(polygon: GeoPoint[][]): GeoShapeIndexData {
  const triangles = tessellateGeoPolygon(polygon);
  if (triangles.length > 0) return { bounds: triangles.map(({ bounds }) => bounds), triangles };
  return boundsAsIndexData(boundsForPoints(polygon.flat()));
}

function combineGeoShapeIndexData(parts: GeoShapeIndexData[]): GeoShapeIndexData {
  return {
    bounds: parts.flatMap(({ bounds }) => bounds),
    triangles: parts.flatMap(({ triangles }) => triangles),
  };
}

function geoShapeIndexData(geometry: GeoShapeGeometry): GeoShapeIndexData {
  switch (geometry.type) {
    case "Point": return boundsAsIndexData(geometry.coordinates ? boundsForPoints([geometry.coordinates]) : undefined);
    case "LineString": return lineIndexData(geometry.coordinates);
    case "Polygon": return polygonIndexData(geometry.coordinates);
    case "MultiPoint": return combineGeoShapeIndexData(geometry.coordinates.map((point) => boundsAsIndexData(boundsForPoints([point]))));
    case "MultiLineString": return combineGeoShapeIndexData(geometry.coordinates.map(lineIndexData));
    case "MultiPolygon": return combineGeoShapeIndexData(geometry.coordinates.map(polygonIndexData));
    case "GeometryCollection": return combineGeoShapeIndexData(geometry.geometries.map(geoShapeIndexData));
  }
}

function geoShapeBoundsIntersect(left: GeoShapeBounds, right: GeoShapeBounds): boolean {
  return left.minLon <= right.maxLon + GEOMETRY_EPSILON
    && left.maxLon + GEOMETRY_EPSILON >= right.minLon
    && left.minLat <= right.maxLat + GEOMETRY_EPSILON
    && left.maxLat + GEOMETRY_EPSILON >= right.minLat;
}

const geoShapeRTreeMaximumEntries = 16;

function groupGeoShapeSpatially<T extends { bounds: GeoShapeBounds }>(items: T[]): T[][] {
  const leafCount = Math.ceil(items.length / geoShapeRTreeMaximumEntries);
  const sliceCount = Math.max(1, Math.ceil(Math.sqrt(leafCount)));
  const sliceSize = Math.ceil(items.length / sliceCount);
  const sorted = [...items].sort((left, right) =>
    (left.bounds.minLon + left.bounds.maxLon) - (right.bounds.minLon + right.bounds.maxLon));
  const groups: T[][] = [];
  for (let start = 0; start < sorted.length; start += sliceSize) {
    const slice = sorted.slice(start, start + sliceSize).sort((left, right) =>
      (left.bounds.minLat + left.bounds.maxLat) - (right.bounds.minLat + right.bounds.maxLat));
    for (let position = 0; position < slice.length; position += geoShapeRTreeMaximumEntries) {
      groups.push(slice.slice(position, position + geoShapeRTreeMaximumEntries));
    }
  }
  return groups;
}

function buildGeoShapeRTree(entries: Array<{ id: string; bounds: GeoShapeBounds }>): GeoShapeRTreeNode | undefined {
  if (entries.length === 0) return undefined;
  let nodes: GeoShapeRTreeNode[] = groupGeoShapeSpatially(entries).map((group) => ({
    bounds: mergeGeoShapeBounds(group.map((entry) => entry.bounds)),
    entries: group,
  }));
  while (nodes.length > 1) {
    nodes = groupGeoShapeSpatially(nodes).map((group) => ({
      bounds: mergeGeoShapeBounds(group.map((node) => node.bounds)),
      children: group,
    }));
  }
  return nodes[0];
}

function findGeoShapeCandidates(
  node: GeoShapeRTreeNode | undefined,
  queryBounds: GeoShapeBounds,
  result: Set<string>,
): void {
  if (!node || !geoShapeBoundsIntersect(node.bounds, queryBounds)) return;
  for (const entry of node.entries ?? []) {
    if (geoShapeBoundsIntersect(entry.bounds, queryBounds)) result.add(entry.id);
  }
  for (const child of node.children ?? []) findGeoShapeCandidates(child, queryBounds, result);
}

export function setGeoShapeFieldDocument(
  fields: Map<string, GeoShapeFieldIndex>,
  field: string,
  id: string,
  shape: GeoShapeGeometry,
  source: object,
): void {
  const indexData = geoShapeIndexData(shape);
  if (indexData.bounds.length === 0) return;
  const index = fields.get(field) ?? { documents: new Map<string, GeoShapeFieldEntry>(), version: 0, treeVersion: -1 };
  index.documents.set(id, { shape, ...indexData, source });
  index.version += 1;
  delete index.tree;
  index.treeVersion = -1;
  fields.set(field, index);
}

export function removeGeoShapeFieldDocument(fields: Map<string, GeoShapeFieldIndex>, id: string): void {
  for (const [field, index] of fields) {
    if (!index.documents.delete(id)) continue;
    index.version += 1;
    delete index.tree;
    index.treeVersion = -1;
    if (index.documents.size === 0) fields.delete(field);
  }
}

export function indexedGeoShape(
  index: Map<string, GeoShapeFieldIndex> | undefined,
  field: string,
  id: string,
): GeoShapeFieldEntry | undefined {
  return index?.get(field)?.documents.get(id);
}

export function geoShapeFieldCandidates(
  field: GeoShapeFieldIndex,
  queryShape: GeoShapeGeometry,
): Set<string> {
  const queryBounds = geoShapeIndexData(queryShape).bounds;
  if (queryBounds.length === 0) return new Set();
  if (field.treeVersion !== field.version) {
    const tree = buildGeoShapeRTree([...field.documents].flatMap(([id, entry]) =>
      entry.bounds.map((bounds) => ({ id, bounds }))));
    if (tree) field.tree = tree;
    else delete field.tree;
    field.treeVersion = field.version;
  }
  const candidates = new Set<string>();
  for (const bounds of queryBounds) findGeoShapeCandidates(field.tree, bounds, candidates);
  return candidates;
}

function geometrySegments(geometry: GeoShapeGeometry): Array<[GeoPoint, GeoPoint]> {
  const segments: Array<[GeoPoint, GeoPoint]> = [];
  const addLine = (line: GeoPoint[]): void => {
    for (let index = 1; index < line.length; index += 1) segments.push([line[index - 1]!, line[index]!]);
  };
  switch (geometry.type) {
    case "LineString": addLine(geometry.coordinates); break;
    case "Polygon": geometry.coordinates.forEach(addLine); break;
    case "MultiLineString": geometry.coordinates.forEach(addLine); break;
    case "MultiPolygon": geometry.coordinates.forEach((polygon) => polygon.forEach(addLine)); break;
    case "GeometryCollection": geometry.geometries.forEach((child) => segments.push(...geometrySegments(child))); break;
    case "Point":
    case "MultiPoint": break;
  }
  return segments;
}

function polygonParts(geometry: GeoShapeGeometry): GeoPoint[][][] {
  switch (geometry.type) {
    case "Polygon": return [geometry.coordinates];
    case "MultiPolygon": return geometry.coordinates;
    case "GeometryCollection": return geometry.geometries.flatMap(polygonParts);
    case "Point":
    case "LineString":
    case "MultiPoint":
    case "MultiLineString": return [];
  }
}

function cross(left: GeoPoint, right: GeoPoint, point: GeoPoint): number {
  return (right.lon - left.lon) * (point.lat - left.lat) - (right.lat - left.lat) * (point.lon - left.lon);
}

function onSegment(point: GeoPoint, start: GeoPoint, end: GeoPoint): boolean {
  return Math.abs(cross(start, end, point)) <= GEOMETRY_EPSILON
    && point.lon >= Math.min(start.lon, end.lon) - GEOMETRY_EPSILON
    && point.lon <= Math.max(start.lon, end.lon) + GEOMETRY_EPSILON
    && point.lat >= Math.min(start.lat, end.lat) - GEOMETRY_EPSILON
    && point.lat <= Math.max(start.lat, end.lat) + GEOMETRY_EPSILON;
}

function segmentIntersectionParameters(first: GeoPoint, second: GeoPoint, third: GeoPoint, fourth: GeoPoint): number[] {
  const rx = second.lon - first.lon;
  const ry = second.lat - first.lat;
  const sx = fourth.lon - third.lon;
  const sy = fourth.lat - third.lat;
  const denominator = rx * sy - ry * sx;
  const qpx = third.lon - first.lon;
  const qpy = third.lat - first.lat;
  if (Math.abs(denominator) <= GEOMETRY_EPSILON) {
    if (Math.abs(qpx * ry - qpy * rx) > GEOMETRY_EPSILON) return [];
    const lengthSquared = rx * rx + ry * ry;
    if (lengthSquared <= GEOMETRY_EPSILON) return onSegment(first, third, fourth) ? [0] : [];
    const start = (qpx * rx + qpy * ry) / lengthSquared;
    const end = start + (sx * rx + sy * ry) / lengthSquared;
    return [start, end].filter((value) => value >= -GEOMETRY_EPSILON && value <= 1 + GEOMETRY_EPSILON);
  }
  const firstRatio = (qpx * sy - qpy * sx) / denominator;
  const secondRatio = (qpx * ry - qpy * rx) / denominator;
  return firstRatio >= -GEOMETRY_EPSILON && firstRatio <= 1 + GEOMETRY_EPSILON
    && secondRatio >= -GEOMETRY_EPSILON && secondRatio <= 1 + GEOMETRY_EPSILON
    ? [firstRatio]
    : [];
}

function segmentsIntersect(first: GeoPoint, second: GeoPoint, third: GeoPoint, fourth: GeoPoint): boolean {
  return segmentIntersectionParameters(first, second, third, fourth).length > 0;
}

function pointInRing(point: GeoPoint, ring: GeoPoint[]): -1 | 0 | 1 {
  let inside = false;
  for (let current = 0, previous = ring.length - 1; current < ring.length; previous = current, current += 1) {
    const start = ring[previous]!;
    const end = ring[current]!;
    if (onSegment(point, start, end)) return 0;
    const crosses = (end.lat > point.lat) !== (start.lat > point.lat)
      && point.lon < (start.lon - end.lon) * (point.lat - end.lat) / (start.lat - end.lat) + end.lon;
    if (crosses) inside = !inside;
  }
  return inside ? 1 : -1;
}

function pointInPolygon(point: GeoPoint, polygon: GeoPoint[][]): boolean {
  const outer = polygon[0];
  if (!outer) return false;
  const outerResult = pointInRing(point, outer);
  if (outerResult < 0) return false;
  for (const hole of polygon.slice(1)) {
    const holeResult = pointInRing(point, hole);
    if (holeResult === 1) return false;
  }
  return true;
}

function containsPoint(geometry: GeoShapeGeometry, point: GeoPoint): boolean {
  switch (geometry.type) {
    case "Point": return geometry.coordinates !== null && samePosition(geometry.coordinates, point);
    case "LineString":
      return geometry.coordinates.slice(1).some((end, index) => onSegment(point, geometry.coordinates[index]!, end));
    case "Polygon": return pointInPolygon(point, geometry.coordinates);
    case "MultiPoint": return geometry.coordinates.some((coordinate) => samePosition(coordinate, point));
    case "MultiLineString":
      return geometry.coordinates.some((line) => line.slice(1).some((end, index) => onSegment(point, line[index]!, end)));
    case "MultiPolygon": return geometry.coordinates.some((polygon) => pointInPolygon(point, polygon));
    case "GeometryCollection": return geometry.geometries.some((child) => containsPoint(child, point));
  }
}

function geometriesIntersect(left: GeoShapeGeometry, right: GeoShapeGeometry): boolean {
  const leftSegments = geometrySegments(left);
  const rightSegments = geometrySegments(right);
  if (leftSegments.some(([start, end]) => rightSegments.some(([otherStart, otherEnd]) => segmentsIntersect(start, end, otherStart, otherEnd)))) {
    return true;
  }
  if (geoShapePoints(left).some((point) => containsPoint(right, point))) return true;
  return geoShapePoints(right).some((point) => containsPoint(left, point));
}

function interpolate(start: GeoPoint, end: GeoPoint, ratio: number): GeoPoint {
  return { lon: start.lon + (end.lon - start.lon) * ratio, lat: start.lat + (end.lat - start.lat) * ratio };
}

function segmentWithinGeometry(start: GeoPoint, end: GeoPoint, geometry: GeoShapeGeometry): boolean {
  const divisions = [0, 1];
  for (const [boundaryStart, boundaryEnd] of geometrySegments(geometry)) {
    divisions.push(...segmentIntersectionParameters(start, end, boundaryStart, boundaryEnd));
  }
  divisions.sort((left, right) => left - right);
  const unique = divisions.filter((value, index) => index === 0 || Math.abs(value - divisions[index - 1]!) > GEOMETRY_EPSILON);
  for (const ratio of unique) if (!containsPoint(geometry, interpolate(start, end, ratio))) return false;
  for (let index = 1; index < unique.length; index += 1) {
    const midpoint = (unique[index - 1]! + unique[index]!) / 2;
    if (!containsPoint(geometry, interpolate(start, end, midpoint))) return false;
  }
  return true;
}

function polygonInteriorPoint(ring: GeoPoint[]): GeoPoint | undefined {
  const latitudes = [...new Set(ring.map((point) => point.lat))].sort((left, right) => left - right);
  for (let index = 1; index < latitudes.length; index += 1) {
    const latitude = (latitudes[index - 1]! + latitudes[index]!) / 2;
    const longitudes: number[] = [];
    for (let edge = 0; edge < ring.length; edge += 1) {
      const start = ring[edge]!;
      const end = ring[(edge + 1) % ring.length]!;
      if ((start.lat > latitude) === (end.lat > latitude)) continue;
      longitudes.push(start.lon + (latitude - start.lat) * (end.lon - start.lon) / (end.lat - start.lat));
    }
    longitudes.sort((left, right) => left - right);
    for (let pair = 1; pair < longitudes.length; pair += 2) {
      const point = { lon: (longitudes[pair - 1]! + longitudes[pair]!) / 2, lat: latitude };
      if (pointInRing(point, ring) === 1) return point;
    }
  }
  return undefined;
}

function geometryWithin(inner: GeoShapeGeometry, outer: GeoShapeGeometry): boolean {
  const innerParts = geometryParts(inner);
  if (innerParts.length === 0) return false;
  for (const part of innerParts) {
    const points = geoShapePoints(part);
    if (points.length === 0 || points.some((point) => !containsPoint(outer, point))) return false;
    if (geometrySegments(part).some(([start, end]) => !segmentWithinGeometry(start, end, outer))) return false;
    for (const polygon of polygonParts(part)) {
      const sample = polygonInteriorPoint(polygon[0] ?? []);
      if (sample && (!pointInPolygon(sample, polygon) || !containsPoint(outer, sample))) return false;
    }
  }
  for (const polygon of polygonParts(outer)) {
    for (const hole of polygon.slice(1)) {
      const sample = polygonInteriorPoint(hole);
      if (sample && containsPoint(inner, sample)) return false;
    }
  }
  return true;
}

export function matchesGeoShapeRelation(
  indexedShape: GeoShapeGeometry,
  queryShape: GeoShapeGeometry,
  relation: GeoShapeRelation,
): boolean {
  if (relation === "intersects") return geometriesIntersect(indexedShape, queryShape);
  if (relation === "disjoint") return !geometriesIntersect(indexedShape, queryShape);
  if (relation === "within") return geometryWithin(indexedShape, queryShape);
  return geometryWithin(queryShape, indexedShape);
}
