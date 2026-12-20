import {
  cellToBoundary,
  cellToChildren,
  getRes0Cells,
  getResolution,
  latLngToCell,
} from "h3-js";
import { encodeGeohash, type GeoPoint } from "./geo.js";
import { matchesGeoShapeRelation, type GeoShapeGeometry } from "./geo-shape.js";

export type EsqlSpatialGridType = "geohash" | "geotile" | "geohex";

export const ESQL_SPATIAL_GRID_MAX_CELLS = 10_000;

const GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz";
const GEOHASH_PRECISION_MAX = 12;
const GEOTILE_PRECISION_MAX = 29;
const MAX_MERCATOR_LATITUDE = 85.0511287798066;
const LONG_MASK = (1n << 64n) - 1n;
const LONG_SIGN_BIT = 1n << 63n;

export function validateEsqlSpatialGridPrecision(type: EsqlSpatialGridType, precision: number): void {
  const maximum = type === "geohash" ? GEOHASH_PRECISION_MAX : type === "geotile" ? GEOTILE_PRECISION_MAX : 15;
  const minimum = type === "geohash" ? 1 : 0;
  if (!Number.isInteger(precision) || precision < minimum || precision > maximum) {
    const gridName = type === "geohash" ? "geohash_grid" : type === "geotile" ? "geotile_grid" : "geohex_grid";
    throw new Error(`Invalid ${gridName} precision of ${precision}. Must be between ${minimum} and ${maximum}.`);
  }
}

function signedLong(value: bigint): bigint {
  const bits = value & LONG_MASK;
  return bits >= LONG_SIGN_BIT ? bits - (1n << 64n) : bits;
}

function unsignedLong(value: bigint): bigint {
  return value < 0n ? value + (1n << 64n) : value;
}

function geohashLong(hash: string): bigint {
  let bits = 0n;
  for (const character of hash) {
    const digit = GEOHASH_ALPHABET.indexOf(character);
    if (digit < 0) throw new Error(`Invalid geohash character [${character}].`);
    bits = (bits << 5n) | BigInt(digit);
  }
  return signedLong((bits << 4n) | BigInt(hash.length));
}

function geohashString(value: bigint): string {
  const bits = unsignedLong(value);
  let precision = Number(bits & 15n);
  if (precision < 1 || precision > GEOHASH_PRECISION_MAX) throw new Error("Invalid geohash cell id.");
  let encoded = bits >> 4n;
  const characters = new Array<string>(precision);
  while (precision > 0) {
    characters[--precision] = GEOHASH_ALPHABET[Number(encoded & 31n)]!;
    encoded >>= 5n;
  }
  return characters.join("");
}

function geotileId(point: GeoPoint, precision: number): bigint {
  validateEsqlSpatialGridPrecision("geotile", precision);
  const count = 2 ** precision;
  const x = Math.max(0, Math.min(count - 1, Math.floor(((point.lon + 180) / 360) * count)));
  const latitude = Math.max(-MAX_MERCATOR_LATITUDE, Math.min(MAX_MERCATOR_LATITUDE, point.lat));
  const sine = Math.sin(latitude * Math.PI / 180);
  const yValue = (0.5 - Math.log((1 + sine) / (1 - sine)) / (4 * Math.PI)) * count;
  const y = Math.max(0, Math.min(count - 1, Math.floor(yValue)));
  return (BigInt(precision) << 58n) | (BigInt(x) << 29n) | BigInt(y);
}

function geohexIndex(point: GeoPoint, resolution: number): string {
  validateEsqlSpatialGridPrecision("geohex", resolution);
  return latLngToCell(point.lat, point.lon, resolution);
}

export function encodeEsqlSpatialGridPoint(point: GeoPoint, type: EsqlSpatialGridType, precision: number): bigint {
  validateEsqlSpatialGridPrecision(type, precision);
  if (type === "geohash") return geohashLong(encodeGeohash(point, precision));
  if (type === "geotile") return geotileId(point, precision);
  return BigInt(`0x${geohexIndex(point, precision)}`);
}

function gridPrecision(value: bigint, type: EsqlSpatialGridType): number {
  if (type === "geohash") {
    const precision = Number(unsignedLong(value) & 15n);
    validateEsqlSpatialGridPrecision(type, precision);
    return precision;
  }
  if (type === "geotile") {
    const precision = Number((unsignedLong(value) >> 58n) & 63n);
    validateEsqlSpatialGridPrecision(type, precision);
    return precision;
  }
  const resolution = getResolution(unsignedLong(value).toString(16));
  validateEsqlSpatialGridPrecision(type, resolution);
  return resolution;
}

export function esqlSpatialGridPointMatches(point: GeoPoint, gridValue: unknown, type: EsqlSpatialGridType): boolean {
  const id = asGridLong(gridValue);
  if (id === null) return false;
  try {
    return encodeEsqlSpatialGridPoint(point, type, gridPrecision(id, type)) === id;
  } catch {
    return false;
  }
}

export function stringifyEsqlSpatialGrid(value: unknown, type: EsqlSpatialGridType): unknown {
  if (Array.isArray(value)) return value.map((entry) => stringifyEsqlSpatialGrid(entry, type));
  const id = asGridLong(value);
  if (id === null) return null;
  try {
    if (type === "geohash") return geohashString(id);
    if (type === "geohex") return unsignedH3Index(id);
    const bits = unsignedLong(id);
    const precision = Number((bits >> 58n) & 63n);
    validateEsqlSpatialGridPrecision(type, precision);
    const x = Number((bits >> 29n) & ((1n << 29n) - 1n));
    const y = Number(bits & ((1n << 29n) - 1n));
    return `${precision}/${x}/${y}`;
  } catch {
    return null;
  }
}

export function convertEsqlSpatialGridValue(value: unknown, type: EsqlSpatialGridType): unknown {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map((entry) => convertEsqlSpatialGridValue(entry, type));

  if (typeof value === "string") {
    if (type === "geohash") {
      if (!/^[0123456789bcdefghjkmnpqrstuvwxyz]{1,12}$/.test(value)) return null;
      try {
        const id = geohashLong(value);
        return geohashString(id) === value ? id : null;
      } catch {
        return null;
      }
    }
    if (type === "geotile") {
      const match = /^(\d+)\/(\d+)\/(\d+)$/.exec(value);
      if (!match) return null;
      const precision = Number(match[1]);
      const x = Number(match[2]);
      const y = Number(match[3]);
      try {
        validateEsqlSpatialGridPrecision(type, precision);
        const count = 2 ** precision;
        if (!Number.isSafeInteger(x) || !Number.isSafeInteger(y) || x < 0 || y < 0 || x >= count || y >= count) return null;
        return (BigInt(precision) << 58n) | (BigInt(x) << 29n) | BigInt(y);
      } catch {
        return null;
      }
    }
    if (!/^[0-9a-fA-F]{15}$/.test(value)) return null;
    try {
      const id = BigInt(`0x${value}`);
      const index = unsignedH3Index(id);
      validateEsqlSpatialGridPrecision(type, getResolution(index));
      geohexCell(index);
      return id;
    } catch {
      return null;
    }
  }

  const id = asGridLong(value);
  if (id === null) return null;
  try {
    if (type === "geohash") return geohashLong(String(stringifyEsqlSpatialGrid(id, type))) === id ? id : null;
    if (type === "geotile") {
      const bits = unsignedLong(id);
      const precision = Number((bits >> 58n) & 63n);
      validateEsqlSpatialGridPrecision(type, precision);
      const count = 2 ** precision;
      const x = Number((bits >> 29n) & ((1n << 29n) - 1n));
      const y = Number(bits & ((1n << 29n) - 1n));
      return x < count && y < count ? id : null;
    }
    const index = unsignedH3Index(id);
    validateEsqlSpatialGridPrecision(type, getResolution(index));
    geohexCell(index);
    return id;
  } catch {
    return null;
  }
}

export function esqlSpatialGridShape(value: unknown, type: EsqlSpatialGridType): GeoShapeGeometry | GeoShapeGeometry[] | null {
  if (Array.isArray(value)) {
    const shapes = value.map((entry) => esqlSpatialGridShape(entry, type))
      .flatMap((shape) => shape === null ? [] : Array.isArray(shape) ? shape : [shape]);
    return shapes.length === 0 ? null : shapes;
  }
  const id = asGridLong(value);
  if (id === null) return null;
  try {
    if (type === "geohash") return geohashCell(geohashString(id));
    if (type === "geohex") return geohexCell(unsignedH3Index(id));
    const bits = unsignedLong(id);
    const precision = Number((bits >> 58n) & 63n);
    validateEsqlSpatialGridPrecision(type, precision);
    const x = Number((bits >> 29n) & ((1n << 29n) - 1n));
    const y = Number(bits & ((1n << 29n) - 1n));
    return geotileCellAt(precision, x, y);
  } catch {
    return null;
  }
}

function asGridLong(value: unknown): bigint | null {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^-?\d+$/.test(value)) {
    try {
      return BigInt(value);
    } catch {
      return null;
    }
  }
  return null;
}

function rectangleCell(points: GeoPoint[]): GeoShapeGeometry {
  const first = points[0]!;
  const last = points.at(-1)!;
  const ring = points[0]!.lon === last.lon && points[0]!.lat === last.lat ? points : [...points, { ...first }];
  return { type: "Polygon", coordinates: [ring] };
}

function geohashCellBounds(hash: string): { west: number; east: number; south: number; north: number } {
  let south = -90;
  let north = 90;
  let west = -180;
  let east = 180;
  let longitudeTurn = true;
  for (const character of hash) {
    const digit = GEOHASH_ALPHABET.indexOf(character);
    if (digit < 0) throw new Error(`Invalid geohash [${hash}].`);
    for (let mask = 16; mask > 0; mask >>= 1) {
      if (longitudeTurn) {
        const middle = (west + east) / 2;
        if ((digit & mask) !== 0) west = middle;
        else east = middle;
      } else {
        const middle = (south + north) / 2;
        if ((digit & mask) !== 0) south = middle;
        else north = middle;
      }
      longitudeTurn = !longitudeTurn;
    }
  }
  return { west, east, south, north };
}

function geohashCell(hash: string): GeoShapeGeometry {
  const bounds = geohashCellBounds(hash);
  return rectangleCell([
    { lon: bounds.west, lat: bounds.south },
    { lon: bounds.east, lat: bounds.south },
    { lon: bounds.east, lat: bounds.north },
    { lon: bounds.west, lat: bounds.north },
  ]);
}

function geotileCellAt(precision: number, x: number, y: number): GeoShapeGeometry {
  const count = 2 ** precision;
  const longitude = (column: number): number => column / count * 360 - 180;
  const latitude = (row: number): number => Math.atan(Math.sinh(Math.PI * (1 - 2 * row / count))) * 180 / Math.PI;
  return rectangleCell([
    { lon: longitude(x), lat: latitude(y + 1) },
    { lon: longitude(x + 1), lat: latitude(y + 1) },
    { lon: longitude(x + 1), lat: latitude(y) },
    { lon: longitude(x), lat: latitude(y) },
  ]);
}

function geohexCell(index: string): GeoShapeGeometry {
  const coordinates = cellToBoundary(index, true).map(([lon, lat]) => ({ lon, lat }));
  return rectangleCell(coordinates);
}

function cellIntersects(geometry: GeoShapeGeometry, bounds: GeoShapeGeometry | undefined, cell: GeoShapeGeometry): boolean {
  return matchesGeoShapeRelation(geometry, cell, "intersects")
    && (!bounds || matchesGeoShapeRelation(bounds, cell, "intersects"));
}

function pointGeometries(geometry: GeoShapeGeometry): GeoPoint[] | null {
  if (geometry.type === "Point") return geometry.coordinates ? [geometry.coordinates] : [];
  if (geometry.type === "MultiPoint") return geometry.coordinates;
  return null;
}

function unsignedH3Index(value: bigint): string {
  return unsignedLong(value).toString(16);
}

export interface EsqlSpatialGridCells {
  values: bigint[];
  truncated: boolean;
}

export function esqlSpatialGridCells(
  geometry: GeoShapeGeometry,
  type: EsqlSpatialGridType,
  precision: number,
  bounds?: GeoShapeGeometry,
): EsqlSpatialGridCells {
  validateEsqlSpatialGridPrecision(type, precision);
  const found = new Set<bigint>();
  let truncated = false;
  const add = (value: bigint): boolean => {
    if (found.has(value)) return true;
    if (found.size >= ESQL_SPATIAL_GRID_MAX_CELLS) {
      truncated = true;
      return false;
    }
    found.add(value);
    return true;
  };
  const points = pointGeometries(geometry);
  if (points) {
    for (const point of points) {
      const value = encodeEsqlSpatialGridPoint(point, type, precision);
      const cell = type === "geohash" ? geohashCell(geohashString(value))
        : type === "geotile" ? geotileCellAt(precision,
          Number((value >> 29n) & ((1n << 29n) - 1n)), Number(value & ((1n << 29n) - 1n)))
          : geohexCell(unsignedH3Index(value));
      if (!bounds || matchesGeoShapeRelation(bounds, cell, "intersects")) add(value);
    }
    return { values: [...found].sort((left, right) => left < right ? -1 : left > right ? 1 : 0), truncated };
  }

  const visitGeohash = (prefix: string): boolean => {
    const cell = geohashCell(prefix);
    if (!cellIntersects(geometry, bounds, cell)) return true;
    if (prefix.length === precision) return add(geohashLong(prefix));
    for (const character of GEOHASH_ALPHABET) {
      if (!visitGeohash(prefix + character)) return false;
    }
    return true;
  };

  const visitGeotile = (zoom: number, x: number, y: number): boolean => {
    const cell = geotileCellAt(zoom, x, y);
    if (!cellIntersects(geometry, bounds, cell)) return true;
    if (zoom === precision) return add((BigInt(zoom) << 58n) | (BigInt(x) << 29n) | BigInt(y));
    const nextZoom = zoom + 1;
    for (let dy = 0; dy < 2; dy += 1) {
      for (let dx = 0; dx < 2; dx += 1) {
        if (!visitGeotile(nextZoom, x * 2 + dx, y * 2 + dy)) return false;
      }
    }
    return true;
  };

  const visitGeohex = (index: string, resolution: number): boolean => {
    const cell = geohexCell(index);
    if (!cellIntersects(geometry, bounds, cell)) return true;
    if (resolution === precision) return add(BigInt(`0x${index}`));
    for (const child of cellToChildren(index, resolution + 1)) {
      if (!visitGeohex(child, resolution + 1)) return false;
    }
    return true;
  };

  if (type === "geohash") visitGeohash("");
  else if (type === "geotile") visitGeotile(0, 0, 0);
  else for (const index of getRes0Cells()) {
    if (!visitGeohex(index, 0)) break;
  }
  return { values: [...found].sort((left, right) => left < right ? -1 : left > right ? 1 : 0), truncated };
}
