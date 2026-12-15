export interface GeoPoint {
  lat: number;
  lon: number;
}

export interface GeoPointParseOptions {
  coerce?: boolean;
  ignoreMalformed?: boolean;
  ignoreZ?: boolean;
}

interface RawGeoPoint extends GeoPoint {
  hasZ: boolean;
}

const GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz";
const EARTH_RADIUS_METERS = 6_371_008.8;

function normalizeLongitude(longitude: number): number {
  return ((longitude + 180) % 360 + 360) % 360 - 180;
}

function normalizePoint(point: GeoPoint): GeoPoint {
  let latitude = ((point.lat + 90) % 360 + 360) % 360 - 90;
  let longitude = point.lon;
  if (latitude > 90) {
    latitude = 180 - latitude;
    longitude += 180;
  }
  if (latitude < -90) {
    latitude = -180 - latitude;
    longitude += 180;
  }
  return { lat: latitude, lon: normalizeLongitude(longitude) };
}

function decodeGeohash(value: string): GeoPoint | undefined {
  const hash = value.toLowerCase();
  if (!hash || [...hash].some((character) => !GEOHASH_ALPHABET.includes(character))) return undefined;
  let minLatitude = -90;
  let maxLatitude = 90;
  let minLongitude = -180;
  let maxLongitude = 180;
  let longitudeTurn = true;
  for (const character of hash.slice(0, 12)) {
    const bits = GEOHASH_ALPHABET.indexOf(character);
    for (let mask = 16; mask > 0; mask >>= 1) {
      if (longitudeTurn) {
        const midpoint = (minLongitude + maxLongitude) / 2;
        if (bits & mask) minLongitude = midpoint;
        else maxLongitude = midpoint;
      } else {
        const midpoint = (minLatitude + maxLatitude) / 2;
        if (bits & mask) minLatitude = midpoint;
        else maxLatitude = midpoint;
      }
      longitudeTurn = !longitudeTurn;
    }
  }
  return { lat: (minLatitude + maxLatitude) / 2, lon: (minLongitude + maxLongitude) / 2 };
}

function rawPoint(value: unknown): RawGeoPoint | undefined {
  if (Array.isArray(value)) {
    if (value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number" && Number.isFinite(entry))) {
      return { lon: value[0] as number, lat: value[1] as number, hasZ: value.length === 3 };
    }
    return undefined;
  }
  if (typeof value === "string") {
    const text = value.trim();
    const wkt = /^POINT(?:\s+Z)?\s*\(\s*(-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)\s+(-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)(?:\s+(-?\d+(?:\.\d+)?(?:e[+-]?\d+)?))?\s*\)$/i.exec(text);
    if (wkt) return { lon: Number(wkt[1]), lat: Number(wkt[2]), hasZ: wkt[3] !== undefined };
    const latLon = /^\s*(-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)\s*,\s*(-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)\s*$/i.exec(text);
    if (latLon) return { lat: Number(latLon[1]), lon: Number(latLon[2]), hasZ: false };
    const geohash = decodeGeohash(text);
    return geohash ? { ...geohash, hasZ: false } : undefined;
  }
  if (value === null || typeof value !== "object") return undefined;
  const object = value as Record<string, unknown>;
  if (String(object.type ?? "").toLowerCase() === "point") {
    const coordinates = object.coordinates;
    return rawPoint(coordinates);
  }
  if (typeof object.geohash === "string") {
    const geohash = decodeGeohash(object.geohash);
    return geohash ? { ...geohash, hasZ: false } : undefined;
  }
  const latitude = object.lat ?? object.latitude;
  const longitude = object.lon ?? object.lng ?? object.longitude;
  if (typeof latitude !== "number" || typeof longitude !== "number") return undefined;
  return { lat: latitude, lon: longitude, hasZ: object.z !== undefined };
}

function validatedPoint(point: RawGeoPoint, options: GeoPointParseOptions): GeoPoint {
  if (point.hasZ && options.ignoreZ === false) throw new Error("geo_point values with a third coordinate are disabled by ignore_z_value");
  if (!Number.isFinite(point.lat) || !Number.isFinite(point.lon)) throw new Error("geo_point coordinates must be finite numbers");
  if (point.lat < -90 || point.lat > 90 || point.lon < -180 || point.lon > 180) {
    if (options.coerce || options.ignoreMalformed) return normalizePoint(point);
    throw new Error("geo_point latitude must be within [-90, 90] and longitude within [-180, 180]");
  }
  return { lat: point.lat, lon: point.lon };
}

export function parseGeoPoints(value: unknown, options: GeoPointParseOptions = {}): GeoPoint[] {
  if (value === null || value === undefined) return [];
  if (Array.isArray(value) && !(value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number"))) {
    return value.flatMap((entry) => parseGeoPoints(entry, options));
  }
  const parsed = rawPoint(value);
  if (!parsed) {
    if (options.ignoreMalformed) return [];
    throw new Error("geo_point value must use a supported coordinate format");
  }
  try {
    return [validatedPoint(parsed, options)];
  } catch (error) {
    if (options.ignoreMalformed) return [];
    throw error;
  }
}

export function parseDistanceMeters(value: unknown): number {
  const text = String(value ?? "").trim().toLowerCase();
  const match = /^(-?\d+(?:\.\d+)?)(mm|cm|m|km|in|ft|yd|mi|nmi)?$/.exec(text);
  if (!match) throw new Error(`invalid distance [${text}]`);
  const amount = Number(match[1]);
  if (amount < 0) throw new Error("distance must be non-negative");
  const factors: Record<string, number> = {
    mm: 0.001,
    cm: 0.01,
    m: 1,
    km: 1_000,
    in: 0.0254,
    ft: 0.3048,
    yd: 0.9144,
    mi: 1_609.344,
    nmi: 1_852,
  };
  return amount * factors[match[2] ?? "m"]!;
}

function geohashCellBounds(hash: string): { minLatitude: number; maxLatitude: number; minLongitude: number; maxLongitude: number } {
  let minLatitude = -90;
  let maxLatitude = 90;
  let minLongitude = -180;
  let maxLongitude = 180;
  let longitudeTurn = true;
  for (const character of hash.toLowerCase()) {
    const bits = GEOHASH_ALPHABET.indexOf(character);
    if (bits < 0) throw new Error(`invalid geohash [${hash}]`);
    for (let mask = 16; mask > 0; mask >>= 1) {
      if (longitudeTurn) {
        const midpoint = (minLongitude + maxLongitude) / 2;
        if (bits & mask) minLongitude = midpoint;
        else maxLongitude = midpoint;
      } else {
        const midpoint = (minLatitude + maxLatitude) / 2;
        if (bits & mask) minLatitude = midpoint;
        else maxLatitude = midpoint;
      }
      longitudeTurn = !longitudeTurn;
    }
  }
  return { minLatitude, maxLatitude, minLongitude, maxLongitude };
}

export function encodeGeohash(point: GeoPoint, precision: number): string {
  if (!Number.isInteger(precision) || precision < 1 || precision > 12) {
    throw new Error("geohash precision must be an integer between [1] and [12]");
  }
  if (!Number.isFinite(point.lat) || !Number.isFinite(point.lon)
    || point.lat < -90 || point.lat > 90 || point.lon < -180 || point.lon > 180) {
    throw new Error("geohash coordinates must be valid latitude and longitude values");
  }
  let minLatitude = -90;
  let maxLatitude = 90;
  let minLongitude = -180;
  let maxLongitude = 180;
  let longitudeTurn = true;
  let bits = 0;
  let bitCount = 0;
  let hash = "";
  while (hash.length < precision) {
    bits <<= 1;
    if (longitudeTurn) {
      const midpoint = (minLongitude + maxLongitude) / 2;
      if (point.lon >= midpoint) {
        bits |= 1;
        minLongitude = midpoint;
      } else maxLongitude = midpoint;
    } else {
      const midpoint = (minLatitude + maxLatitude) / 2;
      if (point.lat >= midpoint) {
        bits |= 1;
        minLatitude = midpoint;
      } else maxLatitude = midpoint;
    }
    longitudeTurn = !longitudeTurn;
    bitCount += 1;
    if (bitCount === 5) {
      hash += GEOHASH_ALPHABET[bits]!;
      bits = 0;
      bitCount = 0;
    }
  }
  return hash;
}

export function geohashLevelsForPrecision(value: unknown): number {
  const raw = typeof value === "string" ? value.trim().toLowerCase() : value;
  const numeric = typeof raw === "number" ? raw
    : typeof raw === "string" && /^\d+$/u.test(raw) ? Number(raw)
      : undefined;
  if (numeric !== undefined) {
    if (!Number.isSafeInteger(numeric) || numeric < 1 || numeric > 12) {
      throw new Error("geohash precision must be an integer between [1] and [12]");
    }
    return numeric;
  }
  const meters = parseDistanceMeters(raw);
  if (meters === 0) return 12;
  const earthEquator = 2 * Math.PI * 6_378_137;
  const earthPolarDistance = Math.PI * 6_356_752.314245;
  const ratio = 1 + earthPolarDistance / earthEquator;
  const width = meters / ratio;
  const subdivisions = Math.ceil(earthEquator / width);
  const bits = Math.ceil(Math.log(subdivisions) / Math.log(2));
  const fullLevels = Math.floor(bits / 5);
  const partialBits = bits - fullLevels * 5;
  const evenLevels = fullLevels + (partialBits > 0 ? 1 : 0);
  const oddLevels = fullLevels + (partialBits > 3 ? 1 : 0);
  const precision = evenLevels + oddLevels;
  if (precision < 1 || precision > 12) {
    throw new Error(`distance [${String(raw)}] is outside the supported geohash precision range`);
  }
  return precision;
}

export function geohashNeighbors(hash: string): string[] {
  if (hash.length < 1 || hash.length > 12) throw new Error("geohash must contain between [1] and [12] characters");
  const bounds = geohashCellBounds(hash);
  const latitudeStep = bounds.maxLatitude - bounds.minLatitude;
  const longitudeStep = bounds.maxLongitude - bounds.minLongitude;
  const latitude = (bounds.minLatitude + bounds.maxLatitude) / 2;
  const longitude = (bounds.minLongitude + bounds.maxLongitude) / 2;
  const neighbors = new Set<string>();
  for (const latitudeDirection of [-1, 0, 1]) {
    for (const longitudeDirection of [-1, 0, 1]) {
      if (latitudeDirection === 0 && longitudeDirection === 0) continue;
      const neighborLatitude = latitude + latitudeDirection * latitudeStep;
      if (neighborLatitude < -90 || neighborLatitude > 90) continue;
      let neighborLongitude = longitude + longitudeDirection * longitudeStep;
      if (neighborLongitude < -180) neighborLongitude += 360;
      if (neighborLongitude > 180) neighborLongitude -= 360;
      neighbors.add(encodeGeohash({ lat: neighborLatitude, lon: neighborLongitude }, hash.length));
    }
  }
  return [...neighbors];
}

export function geoDistanceMeters(first: GeoPoint, second: GeoPoint, distanceType = "arc"): number {
  const latitudeOne = first.lat * Math.PI / 180;
  const latitudeTwo = second.lat * Math.PI / 180;
  const deltaLatitude = latitudeTwo - latitudeOne;
  let deltaLongitudeDegrees = second.lon - first.lon;
  if (deltaLongitudeDegrees > 180) deltaLongitudeDegrees -= 360;
  if (deltaLongitudeDegrees < -180) deltaLongitudeDegrees += 360;
  const deltaLongitude = deltaLongitudeDegrees * Math.PI / 180;
  if (distanceType === "plane") {
    const x = deltaLongitude * Math.cos((latitudeOne + latitudeTwo) / 2);
    return Math.sqrt(deltaLatitude * deltaLatitude + x * x) * EARTH_RADIUS_METERS;
  }
  const haversine = Math.sin(deltaLatitude / 2) ** 2
    + Math.cos(latitudeOne) * Math.cos(latitudeTwo) * Math.sin(deltaLongitude / 2) ** 2;
  return 2 * EARTH_RADIUS_METERS * Math.asin(Math.sqrt(Math.min(1, haversine)));
}

function pointOnSegment(point: GeoPoint, start: GeoPoint, end: GeoPoint): boolean {
  const cross = (point.lon - start.lon) * (end.lat - start.lat) - (point.lat - start.lat) * (end.lon - start.lon);
  if (Math.abs(cross) > 1e-10) return false;
  return point.lon >= Math.min(start.lon, end.lon) - 1e-10
    && point.lon <= Math.max(start.lon, end.lon) + 1e-10
    && point.lat >= Math.min(start.lat, end.lat) - 1e-10
    && point.lat <= Math.max(start.lat, end.lat) + 1e-10;
}

export function pointInPolygon(point: GeoPoint, polygon: GeoPoint[]): boolean {
  if (polygon.length < 3) return false;
  const relativeLongitude = (longitude: number): number => {
    let delta = longitude - point.lon;
    if (delta > 180) delta -= 360;
    if (delta < -180) delta += 360;
    return delta;
  };
  const relativePoint = { lat: point.lat, lon: 0 };
  const relativePolygon = polygon.map((vertex) => ({ lat: vertex.lat, lon: relativeLongitude(vertex.lon) }));
  let inside = false;
  for (let current = 0, previous = relativePolygon.length - 1; current < relativePolygon.length; previous = current, current += 1) {
    const start = relativePolygon[previous]!;
    const end = relativePolygon[current]!;
    if (pointOnSegment(relativePoint, start, end)) return true;
    const crosses = (end.lat > relativePoint.lat) !== (start.lat > relativePoint.lat)
      && relativePoint.lon < (start.lon - end.lon) * (relativePoint.lat - end.lat) / (start.lat - end.lat) + end.lon;
    if (crosses) inside = !inside;
  }
  return inside;
}
