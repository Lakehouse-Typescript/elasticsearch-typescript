import { isIP } from "node:net";
import { parseGeoPoints, pointInPolygon, type GeoPoint } from "./geo.js";
import type { EnrichPolicyType } from "./types.js";

export type EnrichShapeRelation = "intersects" | "disjoint" | "within" | "contains";

function values(value: unknown): unknown[] {
  return Array.isArray(value) && !(value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number"))
    ? value.flatMap(values)
    : [value];
}

function ipNumber(value: string): bigint | undefined {
  if (isIP(value) === 4) {
    return value.split(".").reduce((result, part) => result * 256n + BigInt(part), 0n);
  }
  if (isIP(value) !== 6) return undefined;
  let text = value.toLowerCase();
  if (text.includes(".")) {
    const lastColon = text.lastIndexOf(":");
    const ipv4 = ipNumber(text.slice(lastColon + 1));
    if (ipv4 === undefined) return undefined;
    text = `${text.slice(0, lastColon)}:${(ipv4 >> 16n).toString(16)}:${(ipv4 & 0xffffn).toString(16)}`;
  }
  const [leftText, rightText] = text.split("::");
  const left = leftText ? leftText.split(":") : [];
  const right = rightText ? rightText.split(":") : [];
  const missing = 8 - left.length - right.length;
  if (missing < 0 || (!text.includes("::") && missing !== 0)) return undefined;
  const groups = [...left, ...Array.from({ length: missing }, () => "0"), ...right];
  return groups.reduce((result, part) => result * 65_536n + BigInt(`0x${part || "0"}`), 0n);
}

function compare(left: unknown, right: unknown): number | undefined {
  if (left === null || left === undefined || right === null || right === undefined) return undefined;
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : left > right ? 1 : 0;
  const leftText = String(left);
  const rightText = String(right);
  const leftIp = ipNumber(leftText);
  const rightIp = ipNumber(rightText);
  if (leftIp !== undefined && rightIp !== undefined) return leftIp < rightIp ? -1 : leftIp > rightIp ? 1 : 0;
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  if (leftText.trim() !== "" && rightText.trim() !== "" && Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) {
    return leftNumber < rightNumber ? -1 : leftNumber > rightNumber ? 1 : 0;
  }
  const leftDate = Date.parse(leftText);
  const rightDate = Date.parse(rightText);
  if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate < rightDate ? -1 : leftDate > rightDate ? 1 : 0;
  return leftText.localeCompare(rightText);
}

function inRange(value: unknown, range: unknown): boolean {
  if (!range || typeof range !== "object" || Array.isArray(range)) return false;
  const bounds = range as Record<string, unknown>;
  if (bounds.gt !== undefined) {
    const compared = compare(value, bounds.gt);
    if (compared === undefined || compared <= 0) return false;
  }
  if (bounds.gte !== undefined) {
    const compared = compare(value, bounds.gte);
    if (compared === undefined || compared < 0) return false;
  }
  if (bounds.lt !== undefined) {
    const compared = compare(value, bounds.lt);
    if (compared === undefined || compared >= 0) return false;
  }
  if (bounds.lte !== undefined) {
    const compared = compare(value, bounds.lte);
    if (compared === undefined || compared > 0) return false;
  }
  return ["gt", "gte", "lt", "lte"].some((bound) => bounds[bound] !== undefined);
}

interface GeoShapeParts {
  points: GeoPoint[];
  lines: GeoPoint[][];
  polygons: GeoPoint[][][];
}

function geoPoint(value: unknown): GeoPoint | undefined {
  try {
    return parseGeoPoints(value)[0];
  } catch {
    return undefined;
  }
}

function geoLine(value: unknown): GeoPoint[] {
  try {
    return parseGeoPoints(value);
  } catch {
    return [];
  }
}

function shapeParts(value: unknown): GeoShapeParts {
  const parts: GeoShapeParts = { points: [], lines: [], polygons: [] };
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    const point = geoPoint(value);
    if (point) parts.points.push(point);
    return parts;
  }
  const shape = value as Record<string, unknown>;
  const type = String(shape.type ?? "").toLowerCase();
  if (type === "feature") return shapeParts(shape.geometry);
  if (type === "geometrycollection") {
    for (const geometry of Array.isArray(shape.geometries) ? shape.geometries : []) {
      const child = shapeParts(geometry);
      parts.points.push(...child.points);
      parts.lines.push(...child.lines);
      parts.polygons.push(...child.polygons);
    }
    return parts;
  }
  const coordinates = shape.coordinates;
  if (type === "point") {
    const point = geoPoint(coordinates);
    if (point) parts.points.push(point);
  } else if (type === "multipoint") {
    parts.points.push(...geoLine(coordinates));
  } else if (type === "linestring") {
    const line = geoLine(coordinates);
    if (line.length > 0) parts.lines.push(line);
  } else if (type === "multilinestring") {
    for (const rawLine of Array.isArray(coordinates) ? coordinates : []) {
      const line = geoLine(rawLine);
      if (line.length > 0) parts.lines.push(line);
    }
  } else if (type === "polygon") {
    const rings = (Array.isArray(coordinates) ? coordinates : []).map(geoLine).filter((ring) => ring.length > 0);
    if (rings.length > 0) parts.polygons.push(rings);
  } else if (type === "multipolygon") {
    for (const rawPolygon of Array.isArray(coordinates) ? coordinates : []) {
      const rings = (Array.isArray(rawPolygon) ? rawPolygon : []).map(geoLine).filter((ring) => ring.length > 0);
      if (rings.length > 0) parts.polygons.push(rings);
    }
  } else if (type === "envelope" && Array.isArray(coordinates) && coordinates.length === 2) {
    const corners = geoLine(coordinates);
    if (corners.length === 2) {
      const [northWest, southEast] = corners;
      parts.polygons.push([[northWest!, { lat: northWest!.lat, lon: southEast!.lon }, southEast!, { lat: southEast!.lat, lon: northWest!.lon }, northWest!]]);
    }
  } else {
    const point = geoPoint(value);
    if (point) parts.points.push(point);
  }
  return parts;
}

function samePoint(left: GeoPoint, right: GeoPoint): boolean {
  return Math.abs(left.lat - right.lat) < 1e-10 && Math.abs(left.lon - right.lon) < 1e-10;
}

function onSegment(point: GeoPoint, first: GeoPoint, second: GeoPoint): boolean {
  const cross = (point.lon - first.lon) * (second.lat - first.lat) - (point.lat - first.lat) * (second.lon - first.lon);
  if (Math.abs(cross) > 1e-10) return false;
  return point.lon >= Math.min(first.lon, second.lon) - 1e-10 && point.lon <= Math.max(first.lon, second.lon) + 1e-10
    && point.lat >= Math.min(first.lat, second.lat) - 1e-10 && point.lat <= Math.max(first.lat, second.lat) + 1e-10;
}

function segmentsIntersect(a: GeoPoint, b: GeoPoint, c: GeoPoint, d: GeoPoint): boolean {
  const orientation = (first: GeoPoint, second: GeoPoint, third: GeoPoint): number =>
    (second.lon - first.lon) * (third.lat - first.lat) - (second.lat - first.lat) * (third.lon - first.lon);
  const one = orientation(a, b, c);
  const two = orientation(a, b, d);
  const three = orientation(c, d, a);
  const four = orientation(c, d, b);
  if (((one > 0 && two < 0) || (one < 0 && two > 0)) && ((three > 0 && four < 0) || (three < 0 && four > 0))) return true;
  return Math.abs(one) < 1e-10 && onSegment(c, a, b) || Math.abs(two) < 1e-10 && onSegment(d, a, b)
    || Math.abs(three) < 1e-10 && onSegment(a, c, d) || Math.abs(four) < 1e-10 && onSegment(b, c, d);
}

function pointInShape(point: GeoPoint, shape: GeoShapeParts): boolean {
  if (shape.points.some((candidate) => samePoint(point, candidate))) return true;
  if (shape.lines.some((line) => line.slice(1).some((candidate, index) => onSegment(point, line[index]!, candidate)))) return true;
  return shape.polygons.some((rings) => {
    const outer = rings[0] ?? [];
    const insideOuter = pointInPolygon(point, outer) || outer.slice(1).some((candidate, index) => onSegment(point, outer[index]!, candidate));
    if (!insideOuter) return false;
    return !rings.slice(1).some((hole) => pointInPolygon(point, hole) && !hole.slice(1).some((candidate, index) => onSegment(point, hole[index]!, candidate)));
  });
}

function shapeEdges(shape: GeoShapeParts): Array<[GeoPoint, GeoPoint]> {
  const lines = [...shape.lines, ...shape.polygons.flatMap((polygon) => polygon)];
  return lines.flatMap((line) => line.slice(1).map((point, index): [GeoPoint, GeoPoint] => [line[index]!, point]));
}

function shapesIntersect(left: unknown, right: unknown): boolean {
  const leftShape = shapeParts(left);
  const rightShape = shapeParts(right);
  const leftPoints = [...leftShape.points, ...leftShape.lines.flat(), ...leftShape.polygons.flat(2)];
  const rightPoints = [...rightShape.points, ...rightShape.lines.flat(), ...rightShape.polygons.flat(2)];
  if (leftPoints.some((point) => pointInShape(point, rightShape)) || rightPoints.some((point) => pointInShape(point, leftShape))) return true;
  const leftEdges = shapeEdges(leftShape);
  const rightEdges = shapeEdges(rightShape);
  return leftEdges.some(([a, b]) => rightEdges.some(([c, d]) => segmentsIntersect(a, b, c, d)));
}

function shapesWithin(candidate: unknown, container: unknown): boolean {
  const candidateShape = shapeParts(candidate);
  const containerShape = shapeParts(container);
  const points = [...candidateShape.points, ...candidateShape.lines.flat(), ...candidateShape.polygons.flat(2)];
  if (points.length === 0 || !points.every((point) => pointInShape(point, containerShape))) return false;
  return shapeEdges(candidateShape).every(([start, end]) => {
    for (let step = 1; step < 10; step += 1) {
      const ratio = step / 10;
      if (!pointInShape({ lat: start.lat + (end.lat - start.lat) * ratio, lon: start.lon + (end.lon - start.lon) * ratio }, containerShape)) return false;
    }
    return true;
  });
}

export function matchesEnrichValue(
  type: EnrichPolicyType,
  input: unknown,
  matchValue: unknown,
  shapeRelation: EnrichShapeRelation = "intersects",
): boolean {
  if (type === "match") {
    return values(input).some((inputValue) => values(matchValue).some((storedValue) => inputValue === storedValue));
  }
  if (type === "range") {
    return values(input).some((inputValue) => values(matchValue).some((range) => inRange(inputValue, range)));
  }
  const shapes = values(matchValue);
  if (shapeRelation === "disjoint") return shapes.every((shape) => !shapesIntersect(input, shape));
  return shapes.some((shape) => {
    if (shapeRelation === "within") return shapesWithin(shape, input);
    if (shapeRelation === "contains") return shapesWithin(input, shape);
    return shapesIntersect(input, shape);
  });
}
