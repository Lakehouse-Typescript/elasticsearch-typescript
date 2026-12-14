import type { GeoPoint } from "./geo.js";

export type GeoShapeRelation = "intersects" | "contains" | "within" | "disjoint";

export type GeoShapeGeometry =
  | { type: "Point"; coordinates: GeoPoint }
  | { type: "LineString"; coordinates: GeoPoint[] }
  | { type: "Polygon"; coordinates: GeoPoint[][] }
  | { type: "MultiPoint"; coordinates: GeoPoint[] }
  | { type: "MultiLineString"; coordinates: GeoPoint[][] }
  | { type: "MultiPolygon"; coordinates: GeoPoint[][][] }
  | { type: "GeometryCollection"; geometries: GeoShapeGeometry[] };

export interface GeoShapeParseOptions {
  coerce?: boolean;
  ignoreZ?: boolean;
}

const GEOMETRY_EPSILON = 1e-10;
const GEOJSON_LONGITUDE_LIMIT = 180;
const GEOJSON_LATITUDE_LIMIT = 90;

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
    throw new Error("geo_shape coordinates must contain finite longitude and latitude values");
  }
  if (value.length === 3 && options.ignoreZ === false) {
    throw new Error("geo_shape values with a third coordinate are disabled by ignore_z_value");
  }
  const longitude = normalizedLongitude(value[0] as number);
  const latitude = value[1] as number;
  if (latitude < -GEOJSON_LATITUDE_LIMIT || latitude > GEOJSON_LATITUDE_LIMIT) {
    throw new Error("geo_shape latitude must be within [-90, 90]");
  }
  return { lon: longitude, lat: latitude };
}

function parsePositions(value: unknown, options: GeoShapeParseOptions, minimum: number, label: string): GeoPoint[] {
  if (!Array.isArray(value)) throw new Error(`${label} coordinates must be an array`);
  const positions = value.map((entry) => parsePosition(entry, options));
  if (positions.length < minimum) throw new Error(`${label} requires at least [${minimum}] coordinates`);
  return positions;
}

function samePosition(left: GeoPoint, right: GeoPoint): boolean {
  return Math.abs(left.lon - right.lon) <= GEOMETRY_EPSILON
    && Math.abs(left.lat - right.lat) <= GEOMETRY_EPSILON;
}

function parseRing(value: unknown, options: GeoShapeParseOptions): GeoPoint[] {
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
  switch (type.toLowerCase()) {
    case "point":
      return { type: "Point", coordinates: parsePosition(coordinates, options) };
    case "linestring":
      return { type: "LineString", coordinates: parsePositions(coordinates, options, 2, "geo_shape LineString") };
    case "polygon": {
      if (!Array.isArray(coordinates) || coordinates.length === 0) throw new Error("geo_shape Polygon requires at least one ring");
      return { type: "Polygon", coordinates: coordinates.map((ring) => parseRing(ring, options)) };
    }
    case "multipoint":
      return { type: "MultiPoint", coordinates: parsePositions(coordinates, options, 1, "geo_shape MultiPoint") };
    case "multilinestring": {
      if (!Array.isArray(coordinates) || coordinates.length === 0) throw new Error("geo_shape MultiLineString requires at least one line");
      return {
        type: "MultiLineString",
        coordinates: coordinates.map((line) => parsePositions(line, options, 2, "geo_shape MultiLineString")),
      };
    }
    case "multipolygon": {
      if (!Array.isArray(coordinates) || coordinates.length === 0) throw new Error("geo_shape MultiPolygon requires at least one polygon");
      return {
        type: "MultiPolygon",
        coordinates: coordinates.map((polygon) => {
          if (!Array.isArray(polygon) || polygon.length === 0) throw new Error("geo_shape MultiPolygon requires at least one ring per polygon");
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

function parseWkt(value: string, options: GeoShapeParseOptions): GeoShapeGeometry {
  const match = /^\s*([a-z]+)(?:\s+[zm]{1,2})?\s*(.*)$/isu.exec(value);
  if (!match) throw new Error("geo_shape WKT must begin with a geometry type");
  const type = match[1]!.toUpperCase();
  const body = match[2]!.trim();
  if (body.toUpperCase() === "EMPTY") return geometryCollection([]);

  if (type === "BBOX") {
    const values = stripParentheses(body, "BBOX").split(",").map(Number);
    if (values.length !== 4 || values.some((number) => !Number.isFinite(number))) throw new Error("geo_shape WKT BBOX requires minLon, maxLon, maxLat, and minLat");
    return polygonFromEnvelope([[values[0], values[2]], [values[1], values[3]]], options);
  }
  if (type === "POINT") return { type: "Point", coordinates: parseWktPosition(stripParentheses(body, "POINT"), options) };
  if (type === "LINESTRING") return { type: "LineString", coordinates: parseWktLine(body, options, "LINESTRING") };
  if (type === "POLYGON") return parseWktPolygon(body, options);
  if (type === "MULTIPOINT") {
    const points = splitWktParts(stripParentheses(body, "MULTIPOINT")).map((part) =>
      parseWktPosition(part.trim().startsWith("(") ? stripParentheses(part, "MULTIPOINT point") : part, options));
    if (points.length === 0) throw new Error("geo_shape WKT MULTIPOINT requires at least one point");
    return { type: "MultiPoint", coordinates: points };
  }
  if (type === "MULTILINESTRING") {
    const lines = splitWktParts(stripParentheses(body, "MULTILINESTRING")).map((line) => parseWktLine(line, options, "MULTILINESTRING line"));
    if (lines.length === 0) throw new Error("geo_shape WKT MULTILINESTRING requires at least one line");
    return { type: "MultiLineString", coordinates: lines };
  }
  if (type === "MULTIPOLYGON") {
    const polygons = splitWktParts(stripParentheses(body, "MULTIPOLYGON")).map((polygon) => {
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

function parseGeometry(value: unknown, options: GeoShapeParseOptions): GeoShapeGeometry {
  if (typeof value === "string") return parseWkt(value, options);
  if (Array.isArray(value)) {
    if (value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number")) {
      return { type: "Point", coordinates: parsePosition(value, options) };
    }
    if (value.length === 0) throw new Error("geo_shape arrays must contain at least one shape");
    return geometryCollection(value.map((entry) => parseGeometry(entry, options)));
  }
  const object = objectValue(value);
  if (!object || typeof object.type !== "string") throw new Error("geo_shape value must be GeoJSON, WKT, or an array of shapes");
  const type = object.type.toLowerCase();
  if (type === "geometrycollection") {
    if (!Array.isArray(object.geometries)) throw new Error("geo_shape GeometryCollection requires a geometries array");
    return geometryCollection(object.geometries.map((entry) => parseGeometry(entry, options)));
  }
  return parseCoordinateGeometry(object.type, object.coordinates, options);
}

export function parseGeoShape(value: unknown, options: GeoShapeParseOptions = {}): GeoShapeGeometry {
  return parseGeometry(value, options);
}

export function geoShapeFromPoints(points: GeoPoint[]): GeoShapeGeometry {
  return points.length === 1
    ? { type: "Point", coordinates: points[0]! }
    : { type: "MultiPoint", coordinates: points };
}

function geometryParts(geometry: GeoShapeGeometry): GeoShapeGeometry[] {
  if (geometry.type !== "GeometryCollection") return [geometry];
  return geometry.geometries.flatMap(geometryParts);
}

function geometryPoints(geometry: GeoShapeGeometry): GeoPoint[] {
  switch (geometry.type) {
    case "Point": return [geometry.coordinates];
    case "LineString": return geometry.coordinates;
    case "Polygon": return geometry.coordinates.flat();
    case "MultiPoint": return geometry.coordinates;
    case "MultiLineString": return geometry.coordinates.flat();
    case "MultiPolygon": return geometry.coordinates.flat(2);
    case "GeometryCollection": return geometry.geometries.flatMap(geometryPoints);
  }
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
    case "Point": return samePosition(geometry.coordinates, point);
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
  if (geometryPoints(left).some((point) => containsPoint(right, point))) return true;
  return geometryPoints(right).some((point) => containsPoint(left, point));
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
    const points = geometryPoints(part);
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
