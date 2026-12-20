import { cellToBoundary, cellToLatLng, getNumCells, latLngToCell, polygonToCells } from "h3-js";
import type { GeoPoint } from "./geo.js";
import { matchesGeoShapeRelation, type GeoShapeGeometry } from "./geo-shape.js";

export interface MvtTileCoordinate {
  x: number;
  y: number;
}

export interface MvtTileBounds {
  west: number;
  south: number;
  east: number;
  north: number;
}

export type MvtGridAggregation = "geotile" | "geohex";
export type MvtGridType = "grid" | "point" | "centroid";

export interface MvtLayerFeature {
  geometry: GeoShapeGeometry;
  properties: Record<string, unknown>;
  id?: number;
}

export interface MvtLayer {
  name: string;
  features: MvtLayerFeature[];
  extent: number;
}

export interface MvtTile {
  zoom: number;
  x: number;
  y: number;
  extent: number;
  buffer: number;
}

type ProjectedPoint = { x: number; y: number };
type ProjectedGeometry =
  | { type: "Point"; coordinates: ProjectedPoint }
  | { type: "LineString"; coordinates: ProjectedPoint[] }
  | { type: "Polygon"; coordinates: ProjectedPoint[][] }
  | { type: "MultiPoint"; coordinates: ProjectedPoint[] }
  | { type: "MultiLineString"; coordinates: ProjectedPoint[][] }
  | { type: "MultiPolygon"; coordinates: ProjectedPoint[][][] }
  | { type: "GeometryCollection"; geometries: ProjectedGeometry[] };

const MAX_MERCATOR_LATITUDE = 85.0511287798066;
export function vectorTileBounds(zoom: number, x: number, y: number): MvtTileBounds {
  const count = 2 ** zoom;
  const longitude = (tileX: number): number => tileX / count * 360 - 180;
  const latitude = (tileY: number): number => {
    const n = Math.PI - 2 * Math.PI * tileY / count;
    return Math.atan(Math.sinh(n)) * 180 / Math.PI;
  };
  return {
    west: longitude(x),
    east: longitude(x + 1),
    north: latitude(y),
    south: latitude(y + 1),
  };
}

export function vectorTileQueryBounds(tile: MvtTile): MvtTileBounds[] {
  const worldTiles = 2 ** tile.zoom;
  const padding = tile.buffer / tile.extent;
  const left = tile.x - padding;
  const right = tile.x + 1 + padding;
  const top = tile.y - padding;
  const bottom = tile.y + 1 + padding;
  const latitude = (tileY: number): number => {
    const n = Math.PI - 2 * Math.PI * tileY / worldTiles;
    return Math.max(-MAX_MERCATOR_LATITUDE, Math.min(MAX_MERCATOR_LATITUDE, Math.atan(Math.sinh(n)) * 180 / Math.PI));
  };
  const north = latitude(top);
  const south = latitude(bottom);
  const width = right - left;
  const normalizedLeft = ((left % worldTiles) + worldTiles) % worldTiles;
  const normalizedRight = normalizedLeft + width;
  const segments: Array<[number, number]> = width >= worldTiles
    ? [[0, worldTiles]]
    : normalizedRight <= worldTiles
      ? [[normalizedLeft, normalizedRight]]
      : [[normalizedLeft, worldTiles], [0, normalizedRight - worldTiles]];
  const uniqueSegments = segments.filter(([west, east]) => east > west);
  return uniqueSegments.map(([westX, eastX]) => ({
    west: westX / worldTiles * 360 - 180,
    east: eastX / worldTiles * 360 - 180,
    north,
    south,
  }));
}

function mercatorY(latitude: number): number {
  const clamped = Math.max(-MAX_MERCATOR_LATITUDE, Math.min(MAX_MERCATOR_LATITUDE, latitude));
  const radians = clamped * Math.PI / 180;
  return (1 - Math.asinh(Math.tan(radians)) / Math.PI) / 2;
}

function projected(point: GeoPoint, tile: MvtTile): ProjectedPoint {
  const worldTiles = 2 ** tile.zoom;
  let worldX = ((point.lon + 180) / 360) * worldTiles;
  while (worldX - tile.x > worldTiles / 2) worldX -= worldTiles;
  while (worldX - tile.x < -worldTiles / 2) worldX += worldTiles;
  return {
    x: (worldX - tile.x) * tile.extent,
    y: (mercatorY(point.lat) * worldTiles - tile.y) * tile.extent,
  };
}

function projectGeometry(geometry: GeoShapeGeometry, tile: MvtTile): ProjectedGeometry {
  const point = (value: GeoPoint): ProjectedPoint => projected(value, tile);
  switch (geometry.type) {
    case "Point": return geometry.coordinates
      ? { type: "Point", coordinates: point(geometry.coordinates) }
      : { type: "GeometryCollection", geometries: [] };
    case "LineString": return { type: "LineString", coordinates: geometry.coordinates.map(point) };
    case "Polygon": return { type: "Polygon", coordinates: geometry.coordinates.map((ring) => ring.map(point)) };
    case "MultiPoint": return { type: "MultiPoint", coordinates: geometry.coordinates.map(point) };
    case "MultiLineString": return { type: "MultiLineString", coordinates: geometry.coordinates.map((line) => line.map(point)) };
    case "MultiPolygon": return { type: "MultiPolygon", coordinates: geometry.coordinates.map((polygon) => polygon.map((ring) => ring.map(point))) };
    case "GeometryCollection": return { type: "GeometryCollection", geometries: geometry.geometries.map((child) => projectGeometry(child, tile)) };
  }
}

function equalPoint(left: ProjectedPoint, right: ProjectedPoint): boolean {
  return Math.abs(left.x - right.x) < 1e-8 && Math.abs(left.y - right.y) < 1e-8;
}

function clipSegment(start: ProjectedPoint, end: ProjectedPoint, minX: number, minY: number, maxX: number, maxY: number): [ProjectedPoint, ProjectedPoint] | undefined {
  const dx = end.x - start.x;
  const dy = end.y - start.y;
  let lower = 0;
  let upper = 1;
  for (const [p, q] of [[-dx, start.x - minX], [dx, maxX - start.x], [-dy, start.y - minY], [dy, maxY - start.y]] as const) {
    if (Math.abs(p) < 1e-12) {
      if (q < 0) return undefined;
      continue;
    }
    const ratio = q / p;
    if (p < 0) lower = Math.max(lower, ratio);
    else upper = Math.min(upper, ratio);
    if (lower > upper) return undefined;
  }
  return [
    { x: start.x + lower * dx, y: start.y + lower * dy },
    { x: start.x + upper * dx, y: start.y + upper * dy },
  ];
}

function clipLine(line: ProjectedPoint[], bounds: [number, number, number, number]): ProjectedPoint[][] {
  const [minX, minY, maxX, maxY] = bounds;
  const paths: ProjectedPoint[][] = [];
  let current: ProjectedPoint[] = [];
  for (let index = 1; index < line.length; index += 1) {
    const clipped = clipSegment(line[index - 1]!, line[index]!, minX, minY, maxX, maxY);
    if (!clipped) {
      if (current.length >= 2) paths.push(current);
      current = [];
      continue;
    }
    const [start, end] = clipped;
    if (current.length === 0 || !equalPoint(current.at(-1)!, start)) {
      if (current.length >= 2) paths.push(current);
      current = [start];
    }
    if (!equalPoint(current.at(-1)!, end)) current.push(end);
  }
  if (current.length >= 2) paths.push(current);
  return paths;
}

function clipRing(ring: ProjectedPoint[], bounds: [number, number, number, number]): ProjectedPoint[] {
  const [minX, minY, maxX, maxY] = bounds;
  let output = ring.length > 1 && equalPoint(ring[0]!, ring.at(-1)!) ? ring.slice(0, -1) : [...ring];
  const clips: Array<(point: ProjectedPoint) => boolean> = [
    (point) => point.x >= minX,
    (point) => point.x <= maxX,
    (point) => point.y >= minY,
    (point) => point.y <= maxY,
  ];
  const intersections: Array<(start: ProjectedPoint, end: ProjectedPoint) => ProjectedPoint> = [
    (start, end) => ({ x: minX, y: start.y + (end.y - start.y) * (minX - start.x) / (end.x - start.x) }),
    (start, end) => ({ x: maxX, y: start.y + (end.y - start.y) * (maxX - start.x) / (end.x - start.x) }),
    (start, end) => ({ x: start.x + (end.x - start.x) * (minY - start.y) / (end.y - start.y), y: minY }),
    (start, end) => ({ x: start.x + (end.x - start.x) * (maxY - start.y) / (end.y - start.y), y: maxY }),
  ];
  for (let boundary = 0; boundary < clips.length; boundary += 1) {
    const input = output;
    output = [];
    if (input.length === 0) break;
    let start = input.at(-1)!;
    for (const end of input) {
      const startInside = clips[boundary]!(start);
      const endInside = clips[boundary]!(end);
      if (endInside) {
        if (!startInside) output.push(intersections[boundary]!(start, end));
        output.push(end);
      } else if (startInside) output.push(intersections[boundary]!(start, end));
      start = end;
    }
  }
  if (output.length < 3) return [];
  if (!equalPoint(output[0]!, output.at(-1)!)) output.push({ ...output[0]! });
  if (Math.abs(signedArea(output)) < 0.5) return [];
  return output;
}

function signedArea(ring: ProjectedPoint[]): number {
  let area = 0;
  for (let index = 0; index + 1 < ring.length; index += 1) {
    area += ring[index]!.x * ring[index + 1]!.y - ring[index + 1]!.x * ring[index]!.y;
  }
  return area / 2;
}

function clipPolygon(polygon: ProjectedPoint[][], bounds: [number, number, number, number]): ProjectedPoint[][] {
  const clipped = polygon.map((ring) => clipRing(ring, bounds));
  if (!clipped[0] || clipped[0].length < 4) return [];
  return clipped.filter((ring) => ring.length >= 4);
}

function clipProjectedGeometry(geometry: ProjectedGeometry, bounds: [number, number, number, number]): ProjectedGeometry[] {
  const [minX, minY, maxX, maxY] = bounds;
  const inside = (point: ProjectedPoint): boolean => point.x >= minX && point.x <= maxX && point.y >= minY && point.y <= maxY;
  switch (geometry.type) {
    case "Point": return inside(geometry.coordinates) ? [geometry] : [];
    case "MultiPoint": {
      const coordinates = geometry.coordinates.filter(inside);
      return coordinates.length ? [{ type: "MultiPoint", coordinates }] : [];
    }
    case "LineString": {
      const paths = clipLine(geometry.coordinates, bounds);
      return paths.map((coordinates) => ({ type: "LineString", coordinates }));
    }
    case "MultiLineString": {
      const paths = geometry.coordinates.flatMap((line) => clipLine(line, bounds));
      return paths.length ? [{ type: "MultiLineString", coordinates: paths }] : [];
    }
    case "Polygon": {
      const polygon = clipPolygon(geometry.coordinates, bounds);
      return polygon.length ? [{ type: "Polygon", coordinates: polygon }] : [];
    }
    case "MultiPolygon": {
      const polygons = geometry.coordinates.map((polygon) => clipPolygon(polygon, bounds)).filter((polygon) => polygon.length > 0);
      return polygons.length ? [{ type: "MultiPolygon", coordinates: polygons }] : [];
    }
    case "GeometryCollection": return geometry.geometries.flatMap((child) => clipProjectedGeometry(child, bounds));
  }
}

function unprojected(point: ProjectedPoint, tile: MvtTile): GeoPoint {
  const worldTiles = 2 ** tile.zoom;
  const worldX = tile.x + point.x / tile.extent;
  const worldY = tile.y + point.y / tile.extent;
  const longitude = worldX / worldTiles * 360 - 180;
  const n = Math.PI - 2 * Math.PI * worldY / worldTiles;
  const latitude = Math.atan(Math.sinh(n)) * 180 / Math.PI;
  return { lon: longitude, lat: latitude };
}

function unprojectGeometry(geometry: ProjectedGeometry, tile: MvtTile): GeoShapeGeometry {
  const point = (value: ProjectedPoint): GeoPoint => unprojected(value, tile);
  switch (geometry.type) {
    case "Point": return { type: "Point", coordinates: point(geometry.coordinates) };
    case "LineString": return { type: "LineString", coordinates: geometry.coordinates.map(point) };
    case "Polygon": return { type: "Polygon", coordinates: geometry.coordinates.map((ring) => ring.map(point)) };
    case "MultiPoint": return { type: "MultiPoint", coordinates: geometry.coordinates.map(point) };
    case "MultiLineString": return { type: "MultiLineString", coordinates: geometry.coordinates.map((line) => line.map(point)) };
    case "MultiPolygon": return { type: "MultiPolygon", coordinates: geometry.coordinates.map((polygon) => polygon.map((ring) => ring.map(point))) };
    case "GeometryCollection": return { type: "GeometryCollection", geometries: geometry.geometries.map((child) => unprojectGeometry(child, tile)) };
  }
}

export function clipGeometryToTile(geometry: GeoShapeGeometry, tile: MvtTile): GeoShapeGeometry[] {
  const projectedGeometry = projectGeometry(geometry, tile);
  const bounds: [number, number, number, number] = [-tile.buffer, -tile.buffer, tile.extent + tile.buffer, tile.extent + tile.buffer];
  return clipProjectedGeometry(projectedGeometry, bounds).map((clipped) => unprojectGeometry(clipped, tile));
}

export function geometryPoints(geometry: GeoShapeGeometry): GeoPoint[] {
  switch (geometry.type) {
    case "Point": return geometry.coordinates ? [geometry.coordinates] : [];
    case "LineString": return geometry.coordinates;
    case "Polygon": return geometry.coordinates.flat();
    case "MultiPoint": return geometry.coordinates;
    case "MultiLineString": return geometry.coordinates.flat();
    case "MultiPolygon": return geometry.coordinates.flat(2);
    case "GeometryCollection": return geometry.geometries.flatMap(geometryPoints);
  }
}

export function geometryBounds(geometries: GeoShapeGeometry[]): MvtTileBounds | undefined {
  const points = geometries.flatMap(geometryPoints);
  if (points.length === 0) return undefined;
  return {
    west: Math.min(...points.map((point) => point.lon)),
    east: Math.max(...points.map((point) => point.lon)),
    south: Math.min(...points.map((point) => point.lat)),
    north: Math.max(...points.map((point) => point.lat)),
  };
}

export function geometryLabelPosition(geometry: GeoShapeGeometry): GeoPoint | undefined {
  if (geometry.type === "Point") return geometry.coordinates ?? undefined;
  if (geometry.type === "MultiPoint") return geometry.coordinates[0];
  if (geometry.type === "GeometryCollection") return geometry.geometries.map(geometryLabelPosition).find((point) => point !== undefined);
  if (geometry.type === "MultiPolygon") {
    return geometry.coordinates.map((coordinates) => geometryLabelPosition({ type: "Polygon", coordinates }))
      .find((point) => point !== undefined);
  }
  const rings = geometry.type === "Polygon" ? geometry.coordinates : undefined;
  if (rings?.[0]) {
    const ring = rings[0];
    let areaTwice = 0;
    let longitude = 0;
    let latitude = 0;
    for (let index = 0; index + 1 < ring.length; index += 1) {
      const first = ring[index]!;
      const second = ring[index + 1]!;
      const cross = first.lon * second.lat - second.lon * first.lat;
      areaTwice += cross;
      longitude += (first.lon + second.lon) * cross;
      latitude += (first.lat + second.lat) * cross;
    }
    if (Math.abs(areaTwice) > 1e-12) {
      const center = { lon: longitude / (3 * areaTwice), lat: latitude / (3 * areaTwice) };
      if (matchesGeoShapeRelation(geometry, { type: "Point", coordinates: center }, "contains")) return center;
    }
    const latitudes = [...new Set(ring.map((point) => point.lat))].sort((left, right) => left - right);
    let best: { point: GeoPoint; width: number } | undefined;
    for (let index = 1; index < latitudes.length; index += 1) {
      const scanLatitude = (latitudes[index - 1]! + latitudes[index]!) / 2;
      const intersections: number[] = [];
      for (let edge = 0; edge < ring.length; edge += 1) {
        const start = ring[edge]!;
        const end = ring[(edge + 1) % ring.length]!;
        if ((start.lat > scanLatitude) === (end.lat > scanLatitude)) continue;
        intersections.push(start.lon + (scanLatitude - start.lat) * (end.lon - start.lon) / (end.lat - start.lat));
      }
      intersections.sort((left, right) => left - right);
      for (let position = 1; position < intersections.length; position += 1) {
        const width = intersections[position]! - intersections[position - 1]!;
        const point = { lon: (intersections[position]! + intersections[position - 1]!) / 2, lat: scanLatitude };
        if (width > (best?.width ?? 0) && matchesGeoShapeRelation(geometry, { type: "Point", coordinates: point }, "contains")) {
          best = { point, width };
        }
      }
    }
    if (best) return best.point;
  }
  const lines = geometry.type === "LineString" ? [geometry.coordinates]
    : geometry.type === "MultiLineString" ? geometry.coordinates
      : [];
  const segments = lines.flatMap((line) => line.slice(1).map((point, index) => [line[index]!, point] as const));
  const lengths = segments.map(([start, end]) => {
    let longitudeDelta = end.lon - start.lon;
    if (longitudeDelta > 180) longitudeDelta -= 360;
    if (longitudeDelta < -180) longitudeDelta += 360;
    return Math.hypot(longitudeDelta * Math.cos((start.lat + end.lat) * Math.PI / 360), end.lat - start.lat);
  });
  const totalLength = lengths.reduce((sum, length) => sum + length, 0);
  if (totalLength > 0) {
    let remaining = totalLength / 2;
    for (let index = 0; index < segments.length; index += 1) {
      const length = lengths[index]!;
      if (remaining <= length) {
        const [start, end] = segments[index]!;
        const ratio = remaining / length;
        let longitudeDelta = end.lon - start.lon;
        if (longitudeDelta > 180) longitudeDelta -= 360;
        if (longitudeDelta < -180) longitudeDelta += 360;
        return { lon: start.lon + longitudeDelta * ratio, lat: start.lat + (end.lat - start.lat) * ratio };
      }
      remaining -= length;
    }
  }
  return undefined;
}

export function geotileCell(point: GeoPoint, precision: number): { key: string; geometry: GeoShapeGeometry; center: GeoPoint } {
  const worldTiles = 2 ** precision;
  const x = Math.max(0, Math.min(worldTiles - 1, Math.floor(((point.lon + 180) / 360) * worldTiles)));
  const y = Math.max(0, Math.min(worldTiles - 1, Math.floor(mercatorY(point.lat) * worldTiles)));
  const northWest = vectorTileBounds(precision, x, y);
  const southEast = vectorTileBounds(precision, x + 1 < worldTiles ? x + 1 : x, y + 1 < worldTiles ? y + 1 : y);
  const east = x + 1 === worldTiles ? 180 : southEast.west;
  const south = y + 1 === worldTiles ? -MAX_MERCATOR_LATITUDE : southEast.north;
  const center = { lon: (northWest.west + east) / 2, lat: Math.atan(Math.sinh((Math.asinh(Math.tan(northWest.north * Math.PI / 180)) + Math.asinh(Math.tan(south * Math.PI / 180))) / 2)) * 180 / Math.PI };
  const ring: GeoPoint[] = [
    { lon: northWest.west, lat: northWest.north },
    { lon: east, lat: northWest.north },
    { lon: east, lat: south },
    { lon: northWest.west, lat: south },
    { lon: northWest.west, lat: northWest.north },
  ];
  return { key: `${precision}/${x}/${y}`, center, geometry: { type: "Polygon", coordinates: [ring] } };
}

export function geohexResolution(zoom: number, gridPrecision: number): number {
  const desiredLogCellCount = (zoom + gridPrecision) * Math.log(4);
  let closest = 0;
  let difference = Number.POSITIVE_INFINITY;
  for (let resolution = 0; resolution <= 15; resolution += 1) {
    const currentDifference = Math.abs(Math.log(getNumCells(resolution)) - desiredLogCellCount);
    if (currentDifference < difference) {
      closest = resolution;
      difference = currentDifference;
    }
  }
  return closest;
}

export function geohexCell(point: GeoPoint, resolution: number): { key: string; geometry: GeoShapeGeometry; center: GeoPoint } {
  const index = latLngToCell(point.lat, point.lon, resolution);
  const [centerLat, centerLon] = cellToLatLng(index);
  const coordinates = cellToBoundary(index, true).map(([longitude, latitude]) => ({ lon: longitude, lat: latitude }));
  if (coordinates.length > 0 && (coordinates[0]!.lon !== coordinates.at(-1)!.lon || coordinates[0]!.lat !== coordinates.at(-1)!.lat)) {
    coordinates.push({ ...coordinates[0]! });
  }
  return {
    key: index,
    center: { lat: centerLat, lon: centerLon },
    geometry: { type: "Polygon", coordinates: [coordinates] },
  };
}

function sampleProjectedPath(path: ProjectedPoint[], cellWidth: number, output: ProjectedPoint[]): void {
  for (let index = 1; index < path.length; index += 1) {
    const start = path[index - 1]!;
    const end = path[index]!;
    const steps = Math.max(1, Math.ceil(Math.max(Math.abs(end.x - start.x), Math.abs(end.y - start.y)) / cellWidth * 2));
    for (let step = 0; step <= steps; step += 1) {
      const ratio = step / steps;
      output.push({ x: start.x + (end.x - start.x) * ratio, y: start.y + (end.y - start.y) * ratio });
      if (output.length >= 20_000) return;
    }
  }
}

function polygonGridSamples(rings: ProjectedPoint[][], cellWidth: number, output: ProjectedPoint[]): void {
  for (const ring of rings) sampleProjectedPath(ring, cellWidth, output);
  const points = rings.flat();
  if (points.length === 0) return;
  const minY = Math.min(...points.map((point) => point.y));
  const maxY = Math.max(...points.map((point) => point.y));
  const firstRow = Math.ceil(minY / cellWidth - 0.5);
  const lastRow = Math.floor(maxY / cellWidth - 0.5);
  for (let row = firstRow; row <= lastRow; row += 1) {
    const scanY = (row + 0.5) * cellWidth;
    const crossings: number[] = [];
    for (const ring of rings) {
      for (let edge = 0; edge + 1 < ring.length; edge += 1) {
        const start = ring[edge]!;
        const end = ring[edge + 1]!;
        if ((start.y > scanY) === (end.y > scanY)) continue;
        crossings.push(start.x + (scanY - start.y) * (end.x - start.x) / (end.y - start.y));
      }
    }
    crossings.sort((left, right) => left - right);
    for (let pair = 1; pair < crossings.length; pair += 2) {
      const left = crossings[pair - 1]!;
      const right = crossings[pair]!;
      const firstColumn = Math.ceil(left / cellWidth - 0.5);
      const lastColumn = Math.floor(right / cellWidth - 0.5);
      for (let column = firstColumn; column <= lastColumn && output.length < 20_000; column += 1) {
        output.push({ x: (column + 0.5) * cellWidth, y: scanY });
      }
    }
    if (output.length >= 20_000) return;
  }
}

function geoJsonCoordinate(point: GeoPoint): [number, number] {
  const longitude = ((point.lon + 180) % 360 + 360) % 360 - 180;
  return [longitude, Math.max(-MAX_MERCATOR_LATITUDE, Math.min(MAX_MERCATOR_LATITUDE, point.lat))];
}

export function geometryGridSamplePoints(
  geometry: GeoShapeGeometry,
  tile: MvtTile,
  gridPrecision: number,
  gridAgg: MvtGridAggregation,
  h3Resolution: number,
): GeoPoint[] {
  const projectedGeometry = projectGeometry(geometry, tile);
  const cellWidth = tile.extent / 2 ** gridPrecision;
  const samples: ProjectedPoint[] = [];
  if (projectedGeometry.type === "Point") samples.push(projectedGeometry.coordinates);
  else if (projectedGeometry.type === "MultiPoint") samples.push(...projectedGeometry.coordinates);
  else if (projectedGeometry.type === "LineString") sampleProjectedPath(projectedGeometry.coordinates, cellWidth, samples);
  else if (projectedGeometry.type === "MultiLineString") {
    for (const line of projectedGeometry.coordinates) sampleProjectedPath(line, cellWidth, samples);
  } else if (projectedGeometry.type === "Polygon") polygonGridSamples(projectedGeometry.coordinates, cellWidth, samples);
  else if (projectedGeometry.type === "MultiPolygon") {
    for (const polygon of projectedGeometry.coordinates) polygonGridSamples(polygon, cellWidth, samples);
  } else {
    for (const child of projectedGeometry.geometries) {
      const childGeometry = unprojectGeometry(child, tile);
      samples.push(...geometryGridSamplePoints(childGeometry, tile, gridPrecision, gridAgg, h3Resolution).map((point) => projected(point, tile)));
    }
  }
  const geographicSamples = samples.map((point) => unprojected(point, tile));
  if (gridAgg !== "geohex" || projectedGeometry.type !== "Polygon" && projectedGeometry.type !== "MultiPolygon") return geographicSamples;
  const polygons = projectedGeometry.type === "Polygon" ? [projectedGeometry.coordinates] : projectedGeometry.coordinates;
  for (const polygon of polygons) {
    const geoJson = polygon.map((ring) => ring.map((point) => geoJsonCoordinate(unprojected(point, tile))));
    const polygonPoints = polygon.flat();
    const widthInCells = (Math.max(...polygonPoints.map((point) => point.x)) - Math.min(...polygonPoints.map((point) => point.x))) / cellWidth;
    const heightInCells = (Math.max(...polygonPoints.map((point) => point.y)) - Math.min(...polygonPoints.map((point) => point.y))) / cellWidth;
    if (widthInCells * heightInCells > 20_000) continue;
    try {
      const cells = polygonToCells(geoJson, h3Resolution, true);
      for (const cell of cells) {
        const [latitude, longitude] = cellToLatLng(cell);
        geographicSamples.push({ lat: latitude, lon: longitude });
        if (geographicSamples.length >= 20_000) break;
      }
    } catch {
      continue;
    }
    if (geographicSamples.length >= 20_000) break;
  }
  return geographicSamples;
}

class ProtobufWriter {
  readonly #bytes: number[] = [];

  varint(value: number | bigint): void {
    let remainder = typeof value === "bigint" ? value : BigInt(value);
    if (remainder < 0n) remainder = BigInt.asUintN(64, remainder);
    while (remainder > 0x7fn) {
      this.#bytes.push(Number((remainder & 0x7fn) | 0x80n));
      remainder >>= 7n;
    }
    this.#bytes.push(Number(remainder));
  }

  tag(field: number, wireType: number): void {
    this.varint(field * 8 + wireType);
  }

  integer(field: number, value: number | bigint): void {
    this.tag(field, 0);
    this.varint(value);
  }

  double(field: number, value: number): void {
    this.tag(field, 1);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleLE(value);
    this.raw(bytes);
  }

  bytesField(field: number, value: Uint8Array): void {
    this.tag(field, 2);
    this.varint(value.byteLength);
    this.raw(value);
  }

  string(field: number, value: string): void {
    this.bytesField(field, Buffer.from(value, "utf8"));
  }

  packed(field: number, values: number[]): void {
    const nested = new ProtobufWriter();
    for (const value of values) nested.varint(value);
    this.bytesField(field, nested.finish());
  }

  raw(bytes: Uint8Array): void {
    for (const byte of bytes) this.#bytes.push(byte);
  }

  finish(): Buffer {
    return Buffer.from(this.#bytes);
  }
}

function zigZag(value: number): number {
  return value >= 0 ? value * 2 : -value * 2 - 1;
}

function quantize(point: GeoPoint, tile: MvtTile): ProjectedPoint {
  const value = projected(point, tile);
  return { x: Math.round(value.x), y: Math.round(value.y) };
}

function geometryType(geometry: GeoShapeGeometry): 1 | 2 | 3 {
  if (geometry.type === "Point" || geometry.type === "MultiPoint") return 1;
  if (geometry.type === "LineString" || geometry.type === "MultiLineString") return 2;
  return 3;
}

function pointsForGeometry(geometry: GeoShapeGeometry, tile: MvtTile): number[] {
  const points = geometry.type === "Point" ? geometry.coordinates ? [geometry.coordinates] : []
    : geometry.type === "MultiPoint" ? geometry.coordinates
      : [];
  if (points.length === 0) return [];
  const commands: number[] = [];
  let cursorX = 0;
  let cursorY = 0;
  commands.push((points.length << 3) | 1);
  for (const point of points) {
    const value = quantize(point, tile);
    commands.push(zigZag(value.x - cursorX), zigZag(value.y - cursorY));
    cursorX = value.x;
    cursorY = value.y;
  }
  return commands;
}

function linePaths(geometry: GeoShapeGeometry): GeoPoint[][] {
  if (geometry.type === "LineString") return [geometry.coordinates];
  if (geometry.type === "MultiLineString") return geometry.coordinates;
  return [];
}

function polygonRings(geometry: GeoShapeGeometry): GeoPoint[][] {
  if (geometry.type === "Polygon") return geometry.coordinates;
  if (geometry.type === "MultiPolygon") return geometry.coordinates.flat();
  return [];
}

function lineCommands(geometry: GeoShapeGeometry, tile: MvtTile, polygon = false): number[] {
  const paths = polygon ? polygonRings(geometry) : linePaths(geometry);
  const exteriorRings = new Set((geometry.type === "Polygon" ? [geometry.coordinates]
    : geometry.type === "MultiPolygon" ? geometry.coordinates
      : []).map((rings) => rings[0]).filter((ring): ring is GeoPoint[] => ring !== undefined));
  const commands: number[] = [];
  let cursorX = 0;
  let cursorY = 0;
  for (let pathIndex = 0; pathIndex < paths.length; pathIndex += 1) {
    const rawPath = paths[pathIndex]!;
    const path = rawPath.length > 1 && rawPath[0]!.lon === rawPath.at(-1)!.lon && rawPath[0]!.lat === rawPath.at(-1)!.lat
      ? rawPath.slice(0, -1)
      : rawPath;
    if (path.length < (polygon ? 3 : 2)) continue;
    const quantized = path.map((point) => quantize(point, tile));
    if (polygon && new Set(quantized.map((point) => `${point.x}:${point.y}`)).size < 3) continue;
    const area = polygon ? signedArea([...quantized, quantized[0]!]) : 0;
    const isExterior = polygon && exteriorRings.has(rawPath);
    const isClockwise = area > 0;
    if (polygon && isClockwise !== isExterior) quantized.reverse();
    commands.push((1 << 3) | 1, zigZag(quantized[0]!.x - cursorX), zigZag(quantized[0]!.y - cursorY));
    cursorX = quantized[0]!.x;
    cursorY = quantized[0]!.y;
    const line = quantized.slice(1);
    if (line.length > 0) {
      commands.push((line.length << 3) | 2);
      for (const point of line) {
        commands.push(zigZag(point.x - cursorX), zigZag(point.y - cursorY));
        cursorX = point.x;
        cursorY = point.y;
      }
    }
    if (polygon) commands.push((1 << 3) | 7);
  }
  return commands;
}

function geometryCommands(geometry: GeoShapeGeometry, tile: MvtTile): number[] {
  if (geometry.type === "GeometryCollection") return geometry.geometries.flatMap((child) => geometryCommands(child, tile));
  if (geometry.type === "Point" || geometry.type === "MultiPoint") return pointsForGeometry(geometry, tile);
  if (geometry.type === "LineString" || geometry.type === "MultiLineString") return lineCommands(geometry, tile);
  return lineCommands(geometry, tile, true);
}

function valueMessage(value: unknown): Buffer | undefined {
  if (value === null || value === undefined) return undefined;
  const writer = new ProtobufWriter();
  if (typeof value === "string") writer.string(1, value);
  else if (typeof value === "boolean") writer.integer(7, value ? 1 : 0);
  else if (typeof value === "number" && Number.isFinite(value)) {
    if (Number.isInteger(value) && Math.abs(value) <= Number.MAX_SAFE_INTEGER) writer.integer(6, zigZag(value));
    else writer.double(3, value);
  } else return undefined;
  return writer.finish();
}

function featureMessage(feature: MvtLayerFeature, tile: MvtTile, keyIndexes: Map<string, number>, values: Array<{ key: string; value: unknown; bytes: Buffer }>, valueIndexes: Map<string, number>): Buffer | undefined {
  const writer = new ProtobufWriter();
  if (feature.id !== undefined && Number.isSafeInteger(feature.id) && feature.id >= 0) writer.integer(1, feature.id);
  const tags: number[] = [];
  for (const [key, rawValue] of Object.entries(feature.properties)) {
    const value = Array.isArray(rawValue) ? rawValue[0] : rawValue;
    const encodedValue = valueMessage(value);
    if (!encodedValue) continue;
    let keyIndex = keyIndexes.get(key);
    if (keyIndex === undefined) {
      keyIndex = keyIndexes.size;
      keyIndexes.set(key, keyIndex);
    }
    const valueKey = `${typeof value}:${JSON.stringify(value)}`;
    let valueIndex = valueIndexes.get(valueKey);
    if (valueIndex === undefined) {
      valueIndex = values.length;
      valueIndexes.set(valueKey, valueIndex);
      values.push({ key: valueKey, value, bytes: encodedValue });
    }
    tags.push(keyIndex, valueIndex);
  }
  if (tags.length > 0) writer.packed(2, tags);
  writer.integer(3, geometryType(feature.geometry));
  const geometry = geometryCommands(feature.geometry, tile);
  if (geometry.length > 0) writer.packed(4, geometry);
  return geometry.length > 0 ? writer.finish() : undefined;
}

function layerMessage(layer: MvtLayer, tile: MvtTile): Buffer {
  const writer = new ProtobufWriter();
  const keyIndexes = new Map<string, number>();
  const values: Array<{ key: string; value: unknown; bytes: Buffer }> = [];
  const valueIndexes = new Map<string, number>();
  const featureMessages = layer.features.flatMap((feature) => {
    const message = featureMessage(feature, tile, keyIndexes, values, valueIndexes);
    return message ? [message] : [];
  });
  writer.string(1, layer.name);
  for (const feature of featureMessages) writer.bytesField(2, feature);
  for (const key of keyIndexes.keys()) writer.string(3, key);
  for (const value of values) writer.bytesField(4, value.bytes);
  writer.integer(5, layer.extent);
  writer.integer(15, 2);
  return writer.finish();
}

export function encodeVectorTile(layers: MvtLayer[], tile: MvtTile): Buffer {
  const writer = new ProtobufWriter();
  for (const layer of layers) writer.bytesField(3, layerMessage(layer, tile));
  return writer.finish();
}

export function polygonFeature(bounds: MvtTileBounds): GeoShapeGeometry {
  const ring: GeoPoint[] = [
    { lon: bounds.west, lat: bounds.north },
    { lon: bounds.east, lat: bounds.north },
    { lon: bounds.east, lat: bounds.south },
    { lon: bounds.west, lat: bounds.south },
    { lon: bounds.west, lat: bounds.north },
  ];
  return { type: "Polygon", coordinates: [ring] };
}

export function geometryDiagonalSquared(geometry: GeoShapeGeometry, tile: MvtTile): number {
  const points = geometryPoints(geometry).map((point) => projected(point, tile));
  if (points.length === 0) return 0;
  const xs = points.map((point) => point.x);
  const ys = points.map((point) => point.y);
  return (Math.max(...xs) - Math.min(...xs)) ** 2 + (Math.max(...ys) - Math.min(...ys)) ** 2;
}

export function aggregateCellIndex(point: GeoPoint, gridAgg: MvtGridAggregation, precision: number): string {
  return gridAgg === "geohex" ? latLngToCell(point.lat, point.lon, precision) : geotileCell(point, precision).key;
}
