import type { GeoPoint } from "./geo.js";
import type { GeoShapeGeometry } from "./geo-shape.js";

function esqlQuantizeGeoCoordinate(value: number, longitude: boolean): number {
  const range = longitude ? 360 : 180;
  const boundary = range / 2;
  const decodeScale = 1 / (2 ** 32 / range);
  const bounded = value === boundary ? boundary - Number.EPSILON * boundary : value;
  return Math.floor(bounded / decodeScale) * decodeScale;
}

function esqlSpatialCoordinate(value: number, cartesian: boolean, longitude: boolean): number {
  return cartesian ? Math.fround(value) : esqlQuantizeGeoCoordinate(value, longitude);
}

export function esqlQuantizeSpatialPoint(point: GeoPoint, cartesian: boolean): GeoPoint {
  return {
    lon: esqlSpatialCoordinate(point.lon, cartesian, true),
    lat: esqlSpatialCoordinate(point.lat, cartesian, false),
  };
}

export interface EsqlCentroidTerm {
  dimension: 0 | 1 | 2;
  x: number;
  y: number;
  weight: number;
}

function esqlLineCentroidTerms(points: GeoPoint[]): EsqlCentroidTerm[] {
  const terms: EsqlCentroidTerm[] = [];
  for (let position = 0; position < points.length - 1; position += 1) {
    const left = points[position]!;
    const right = points[position + 1]!;
    const weight = Math.hypot(left.lon - right.lon, left.lat - right.lat);
    if (weight === 0) terms.push({ dimension: 0, x: left.lon, y: left.lat, weight: 1 });
    else terms.push({ dimension: 1, x: (left.lon + right.lon) / 2, y: (left.lat + right.lat) / 2, weight });
  }
  return terms;
}

function esqlRingCentroidTerm(points: GeoPoint[], hole: boolean): EsqlCentroidTerm | null {
  if (points.length < 4) return null;
  let twiceArea = 0;
  let sumX = 0;
  let sumY = 0;
  for (let position = 0; position < points.length - 1; position += 1) {
    const left = points[position]!;
    const right = points[position + 1]!;
    const cross = left.lon * right.lat - right.lon * left.lat;
    twiceArea += cross;
    sumX += cross * (left.lon + right.lon);
    sumY += cross * (left.lat + right.lat);
  }
  if (twiceArea === 0) return null;
  const x = sumX / (3 * twiceArea);
  const y = sumY / (3 * twiceArea);
  const area = Math.abs(twiceArea / 2) * (hole ? -1 : 1);
  return Number.isFinite(x) && Number.isFinite(y) ? { dimension: 2, x, y, weight: area } : null;
}

function esqlPolygonCentroidTerms(rings: GeoPoint[][]): EsqlCentroidTerm[] {
  const ringTerms = rings.flatMap((ring, index) => {
    const term = esqlRingCentroidTerm(ring, index > 0);
    return term ? [term] : [];
  });
  if (ringTerms.reduce((total, term) => total + term.weight, 0) === 0) {
    return esqlLineCentroidTerms(rings[0] ?? []);
  }
  return ringTerms;
}

function esqlShapeCentroidTerms(geometry: GeoShapeGeometry): EsqlCentroidTerm[] {
  switch (geometry.type) {
    case "Point": return geometry.coordinates
      ? [{ dimension: 0, x: geometry.coordinates.lon, y: geometry.coordinates.lat, weight: 1 }]
      : [];
    case "MultiPoint": return geometry.coordinates.map((point) => ({ dimension: 0, x: point.lon, y: point.lat, weight: 1 }));
    case "LineString": return esqlLineCentroidTerms(geometry.coordinates);
    case "MultiLineString": return geometry.coordinates.flatMap(esqlLineCentroidTerms);
    case "Polygon": return esqlPolygonCentroidTerms(geometry.coordinates);
    case "MultiPolygon": return geometry.coordinates.flatMap(esqlPolygonCentroidTerms);
    case "GeometryCollection": return geometry.geometries.flatMap(esqlShapeCentroidTerms);
  }
}

export function esqlShapeCentroidTerm(geometry: GeoShapeGeometry, cartesian: boolean): EsqlCentroidTerm | null {
  const terms = esqlShapeCentroidTerms(geometry);
  if (terms.length === 0) return null;
  const dimension = Math.max(...terms.map((term) => term.dimension)) as EsqlCentroidTerm["dimension"];
  const selected = terms.filter((term) => term.dimension === dimension);
  const weight = selected.reduce((total, term) => total + term.weight, 0);
  if (weight <= 0) return null;
  const x = selected.reduce((total, term) => total + term.x * term.weight, 0) / weight;
  const y = selected.reduce((total, term) => total + term.y * term.weight, 0) / weight;
  return Number.isFinite(x) && Number.isFinite(y) ? {
    dimension,
    x: esqlSpatialCoordinate(x, cartesian, true),
    y: esqlSpatialCoordinate(y, cartesian, false),
    weight,
  } : null;
}
