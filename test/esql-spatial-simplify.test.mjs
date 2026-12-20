import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL ST_SIMPLIFY simplifies geo and cartesian geometries", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-spatial-simplify-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const created = await request(baseUrl, "/spatial-simplify", "PUT", {
      mappings: { properties: {
        geo_line: { type: "geo_shape" },
        geo_polygon: { type: "geo_shape" },
        cartesian_line: { type: "shape" },
        geo_point: { type: "geo_point" },
        cartesian_point: { type: "point" },
        tolerance: { type: "double" },
        value: { type: "integer" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const indexed = await request(baseUrl, "/spatial-simplify/_doc/1?refresh=true", "PUT", {
      geo_line: { type: "LineString", coordinates: [[0, 0], [1, 0.1], [2, 0]] },
      geo_polygon: { type: "Polygon", coordinates: [[[0, 0], [1, 0.1], [2, 0], [2, 2], [0, 2], [0, 0]]] },
      cartesian_line: { type: "LineString", coordinates: [[0, 0], [1, 0.1], [2, 0]] },
      geo_point: [10, 20],
      cartesian_point: [10, 20],
      tolerance: 0.2,
      value: 1,
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const simplified = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL geo_result = ST_SIMPLIFY(geo_line, 0.2), polygon_result = ST_SIMPLIFY(geo_polygon, 0.2), cartesian_result = ST_SIMPLIFY(cartesian_line, 0.2), geo_point_result = ST_SIMPLIFY(geo_point, 0.2), cartesian_point_result = ST_SIMPLIFY(cartesian_point, 0.2), geo_point_shape = TO_GEOSHAPE(geo_point), cartesian_point_shape = TO_CARTESIANSHAPE(cartesian_point), geo_points = ST_NPOINTS(ST_SIMPLIFY(geo_point, 0.2)), cartesian_points = ST_NPOINTS(ST_SIMPLIFY(cartesian_point, 0.2)) | KEEP geo_result, polygon_result, cartesian_result, geo_point_result, cartesian_point_result, geo_point_shape, cartesian_point_shape, geo_points, cartesian_points",
    });
    assert.equal(simplified.status, 200, JSON.stringify(simplified.body));
    assert.deepEqual(simplified.body.columns.map(({ name, type }) => [name, type]), [
      ["geo_result", "geo_shape"], ["polygon_result", "geo_shape"], ["cartesian_result", "cartesian_shape"],
      ["geo_point_result", "geo_point"], ["cartesian_point_result", "cartesian_point"],
      ["geo_point_shape", "geo_shape"], ["cartesian_point_shape", "cartesian_shape"],
      ["geo_points", "integer"], ["cartesian_points", "integer"],
    ]);
    const [geoResult, polygonResult, cartesianResult, geoPointResult, cartesianPointResult, geoPointShape, cartesianPointShape, geoPointCount, cartesianPointCount] = simplified.body.values[0];
    assert.equal(geoResult.type, "LineString");
    assert.deepEqual(geoResult.coordinates[0], [0, 0]);
    assert.ok(Math.abs(geoResult.coordinates[1][0] - 2) < 1e-7);
    assert.deepEqual(geoResult.coordinates[1].slice(1), [0]);
    assert.equal(polygonResult.type, "Polygon");
    assert.equal(polygonResult.coordinates[0].length, 5);
    assert.deepEqual(polygonResult.coordinates[0][0], polygonResult.coordinates[0].at(-1));
    assert.deepEqual(cartesianResult, { type: "LineString", coordinates: [[0, 0], [2, 0]] });
    assert.equal(geoPointResult.type, "Point");
    assert.ok(Math.abs(geoPointResult.coordinates[0] - 10) < 1e-7);
    assert.ok(Math.abs(geoPointResult.coordinates[1] - 20) < 1e-7);
    assert.deepEqual(cartesianPointResult, { type: "Point", coordinates: [10, 20] });
    assert.deepEqual(geoPointShape, { type: "Point", coordinates: [10, 20] });
    assert.deepEqual(cartesianPointShape, { type: "Point", coordinates: [10, 20] });
    assert.equal(geoPointCount, 1);
    assert.equal(cartesianPointCount, 1);

    const constants = await request(baseUrl, "/_query", "POST", {
      query: 'ROW marker = 1 | EVAL geo_shape = TO_GEOSHAPE("POINT (10 20)"), cartesian_shape = TO_CARTESIANSHAPE("POINT (30 40)"), geo_point = TO_GEOPOINT("POINT (42.97109629958868 14.7552534006536)"), cartesian_point = TO_CARTESIANPOINT("POINT (4297.11 -1475.53)"), invalid_geo_point = TO_GEOPOINT("14.7552534006536,42.97109629958868"), invalid_cartesian_point = TO_CARTESIANPOINT("4297.11,-1475.53"), geo_simplified = ST_SIMPLIFY(TO_GEOSHAPE("LINESTRING (0 0, 1 0.1, 2.123456789 0)"), 0.2), cartesian_simplified = ST_SIMPLIFY(TO_CARTESIANSHAPE("LINESTRING (0 0, 1 0.1, 2.123456789 0)"), 0.2) | KEEP geo_shape, cartesian_shape, geo_point, cartesian_point, invalid_geo_point, invalid_cartesian_point, geo_simplified, cartesian_simplified',
    });
    assert.equal(constants.status, 200, JSON.stringify(constants.body));
    assert.deepEqual(constants.body.columns.map(({ name, type }) => [name, type]), [
      ["geo_shape", "geo_shape"], ["cartesian_shape", "cartesian_shape"], ["geo_point", "geo_point"],
      ["cartesian_point", "cartesian_point"], ["invalid_geo_point", "geo_point"], ["invalid_cartesian_point", "cartesian_point"],
      ["geo_simplified", "geo_shape"], ["cartesian_simplified", "cartesian_shape"],
    ]);
    const [geoShape, cartesianShape, geoPoint, cartesianPoint, invalidGeoPoint, invalidCartesianPoint, geoSimplified, cartesianSimplified] = constants.body.values[0];
    assert.deepEqual(geoShape, { type: "Point", coordinates: [10, 20] });
    assert.deepEqual(cartesianShape, { type: "Point", coordinates: [30, 40] });
    assert.deepEqual(geoPoint, { lat: 14.7552534006536, lon: 42.97109629958868 });
    assert.deepEqual(cartesianPoint, { x: 4297.11, y: -1475.53 });
    assert.equal(invalidGeoPoint, null);
    assert.equal(invalidCartesianPoint, null);
    assert.deepEqual(geoSimplified.coordinates, [[0, 0], [2.123456789, 0]]);
    assert.deepEqual(cartesianSimplified.coordinates, [[0, 0], [2.123456789, 0]]);

    const topology = await request(baseUrl, "/_query", "POST", {
      query: 'ROW marker = 1 | EVAL repaired = ST_SIMPLIFY(TO_GEOSHAPE("POLYGON ((0 0, 2 2, 0 2, 2 0, 0 0))"), 0), collapsed = ST_SIMPLIFY(TO_GEOSHAPE("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"), 10), simplified_multi = ST_SIMPLIFY(TO_GEOSHAPE("MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)), ((10 10, 20 10, 20 20, 10 20, 10 10)))"), 1.5), topology_preserving = ST_SIMPLIFYPRESERVETOPOLOGY(TO_GEOSHAPE("POLYGON ((0 0, 1 0.1, 2 0, 2 2, 0 2, 0 0))"), 0.2), empty_collection = TO_GEOSHAPE("GEOMETRYCOLLECTION EMPTY"), buffered = ST_BUFFER(TO_CARTESIANSHAPE("LINESTRING (0 0, 10 0, 10 10)"), 2, {"endcap": "flat", "join": "mitre"}), zero_buffer = ST_BUFFER(TO_CARTESIANPOINT("POINT (3 4)"), 0), inset = ST_BUFFER(TO_CARTESIANSHAPE("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))"), -1), rounded_point = ST_BUFFER(TO_GEOPOINT("POINT (0 0)"), 1, {"quad_segs": 2}) | EVAL collapsed_points = ST_NPOINTS(collapsed), collapsed_type = ST_GEOMETRYTYPE(collapsed), collapsed_dimension = ST_DIMENSION(collapsed), is_empty_collapsed = ST_ISEMPTY(collapsed), is_non_empty_repaired = NOT ST_ISEMPTY(repaired), is_empty_collection = ST_ISEMPTY(empty_collection) | KEEP repaired, collapsed, collapsed_points, collapsed_type, collapsed_dimension, simplified_multi, topology_preserving, is_empty_collapsed, is_non_empty_repaired, is_empty_collection, buffered, zero_buffer, inset, rounded_point',
    });
    assert.equal(topology.status, 200, JSON.stringify(topology.body));
    const [repaired, collapsed, collapsedPoints, collapsedType, collapsedDimension, simplifiedMulti, topologyPreserving, isEmptyCollapsed, isNonEmptyRepaired, isEmptyCollection, buffered, zeroBuffer, inset, roundedPoint] = topology.body.values[0];
    assert.deepEqual(repaired, {
      type: "Polygon",
      coordinates: [[[1, 1], [0, 2], [2, 2], [1, 1]]],
    });
    assert.deepEqual(collapsed, { type: "Polygon", coordinates: [[]] });
    assert.equal(collapsedPoints, 0);
    assert.equal(collapsedType, "ST_Polygon");
    assert.equal(collapsedDimension, 2);
    assert.deepEqual(simplifiedMulti, {
      type: "MultiPolygon",
      coordinates: [[[[10, 10], [20, 10], [20, 20], [10, 20], [10, 10]]]],
    });
    assert.deepEqual(topologyPreserving, {
      type: "Polygon",
      coordinates: [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]],
    });
    assert.equal(isEmptyCollapsed, true);
    assert.equal(isNonEmptyRepaired, true);
    assert.equal(isEmptyCollection, true);
    assert.deepEqual(buffered, {
      type: "Polygon",
      coordinates: [[[8, 2], [8, 10], [12, 10], [12, -2], [0, -2], [0, 2], [8, 2]]],
    });
    assert.deepEqual(zeroBuffer, { type: "Point", coordinates: [3, 4] });
    assert.deepEqual(inset, {
      type: "Polygon",
      coordinates: [[[1, 1], [1, 3], [3, 3], [3, 1], [1, 1]]],
    });
    assert.equal(roundedPoint.type, "Polygon");
    assert.equal(roundedPoint.coordinates[0].length, 9);

    const rowBufferDistance = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL buffered = ST_BUFFER(geo_line, tolerance)",
    });
    assert.equal(rowBufferDistance.status, 200, JSON.stringify(rowBufferDistance.body));
    assert.equal(rowBufferDistance.body.values[0][7].type, "Polygon");

    const nonNumericBufferDistance = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-simplify | EVAL buffered = ST_BUFFER(geo_line, "wide")',
    });
    assert.equal(nonNumericBufferDistance.status, 400, JSON.stringify(nonNumericBufferDistance.body));
    assert.match(nonNumericBufferDistance.body.error.reason, /ST_BUFFER distance must be numeric, found \[keyword\]/);

    const invalidBufferOption = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-simplify | EVAL buffered = ST_BUFFER(cartesian_line, 2, {"endcap": "flush"})',
    });
    assert.equal(invalidBufferOption.status, 400, JSON.stringify(invalidBufferOption.body));
    assert.match(invalidBufferOption.body.error.reason, /ST_BUFFER option \[endcap\] must be \[round\], \[flat\], or \[square\]/);

    const overlay = await request(baseUrl, "/_query", "POST", {
      query: 'ROW marker = 1 | EVAL union = ST_UNION(TO_GEOSHAPE("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))"), TO_GEOSHAPE("POLYGON ((2 2, 6 2, 6 6, 2 6, 2 2))")), intersection = ST_INTERSECTION(TO_GEOSHAPE("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))"), TO_GEOSHAPE("POLYGON ((2 2, 6 2, 6 6, 2 6, 2 2))")), difference = ST_DIFFERENCE(TO_GEOSHAPE("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))"), TO_GEOSHAPE("POLYGON ((2 2, 6 2, 6 6, 2 6, 2 2))")), symmetric = ST_SYMDIFFERENCE(TO_GEOSHAPE("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))"), TO_GEOSHAPE("POLYGON ((2 2, 6 2, 6 6, 2 6, 2 2))")) | KEEP union, intersection, difference, symmetric',
    });
    assert.equal(overlay.status, 200, JSON.stringify(overlay.body));
    const [union, intersection, difference, symmetric] = overlay.body.values[0];
    assert.deepEqual(union, {
      type: "Polygon",
      coordinates: [[[4, 2], [4, 0], [0, 0], [0, 4], [2, 4], [2, 6], [6, 6], [6, 2], [4, 2]]],
    });
    assert.deepEqual(intersection, {
      type: "Polygon",
      coordinates: [[[2, 4], [4, 4], [4, 2], [2, 2], [2, 4]]],
    });
    assert.deepEqual(difference, {
      type: "Polygon",
      coordinates: [[[4, 2], [4, 0], [0, 0], [0, 4], [2, 4], [2, 2], [4, 2]]],
    });
    assert.deepEqual(symmetric, {
      type: "MultiPolygon",
      coordinates: [
        [[[4, 2], [4, 0], [0, 0], [0, 4], [2, 4], [2, 2], [4, 2]]],
        [[[4, 2], [4, 4], [2, 4], [2, 6], [6, 6], [6, 2], [4, 2]]],
      ],
    });

    const emptyOverlay = await request(baseUrl, "/_query", "POST", {
      query: 'ROW marker = 1 | EVAL intersection = ST_INTERSECTION(TO_GEOSHAPE("LINESTRING (0 0, 1 0)"), TO_GEOSHAPE("LINESTRING (0 1, 1 1)")) | EVAL is_empty = ST_ISEMPTY(intersection), point_count = ST_NPOINTS(intersection) | KEEP intersection, is_empty, point_count',
    });
    assert.equal(emptyOverlay.status, 200, JSON.stringify(emptyOverlay.body));
    assert.deepEqual(emptyOverlay.body.values, [[{ type: "LineString", coordinates: [] }, true, 0]]);

    const emptyPointOverlay = await request(baseUrl, "/_query", "POST", {
      query: 'ROW marker = 1 | EVAL intersection = ST_INTERSECTION(TO_GEOPOINT("POINT (0 0)"), TO_GEOPOINT("POINT (1 1)")), union = ST_UNION(TO_GEOPOINT("POINT (3 4)"), TO_GEOPOINT("POINT (3 4)")), symmetric = ST_SYMDIFFERENCE(TO_GEOPOINT("POINT (5 6)"), TO_GEOPOINT("POINT (5 6)")) | EVAL is_empty = ST_ISEMPTY(intersection), point_count = ST_NPOINTS(intersection), symmetric_empty = ST_ISEMPTY(symmetric) | KEEP intersection, union, symmetric, is_empty, point_count, symmetric_empty',
    });
    assert.equal(emptyPointOverlay.status, 200, JSON.stringify(emptyPointOverlay.body));
    assert.deepEqual(emptyPointOverlay.body.values, [[
      { type: "Point", coordinates: [] },
      { type: "Point", coordinates: [3, 4] },
      { type: "Point", coordinates: [] },
      true,
      0,
      true,
    ]]);

    const mixedCoordinateSystems = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL combined = ST_UNION(geo_line, cartesian_line)",
    });
    assert.equal(mixedCoordinateSystems.status, 400, JSON.stringify(mixedCoordinateSystems.body));
    assert.match(mixedCoordinateSystems.body.error.reason, /ST_UNION requires both arguments to use the same coordinate system/);

    const trial = await request(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true", "POST", {});
    assert.equal(trial.status, 200, JSON.stringify(trial.body));
    const gridShapes = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL geohash_type = ST_GEOMETRYTYPE(TO_GEOSHAPE(ST_GEOHASH(geo_point, 3))), geotile_type = ST_GEOMETRYTYPE(TO_GEOSHAPE(ST_GEOTILE(geo_point, 3))), geohex_type = ST_GEOMETRYTYPE(TO_GEOSHAPE(ST_GEOHEX(geo_point, 3))) | KEEP geohash_type, geotile_type, geohex_type",
    });
    assert.equal(gridShapes.status, 200, JSON.stringify(gridShapes.body));
    assert.deepEqual(gridShapes.body.values, [["ST_Polygon", "ST_Polygon", "ST_Polygon"]]);

    const unsupportedConversion = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL point = TO_GEOPOINT(value)",
    });
    assert.equal(unsupportedConversion.status, 400, JSON.stringify(unsupportedConversion.body));
    assert.match(unsupportedConversion.body.error.reason, /TO_GEOPOINT does not support input type \[integer\]/);

    const constantTolerance = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(geo_line, tolerance)",
    });
    assert.equal(constantTolerance.status, 400, JSON.stringify(constantTolerance.body));
    assert.match(constantTolerance.body.error.reason, /tolerance must be constant/);

    const negativeTolerance = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(geo_line, -1)",
    });
    assert.equal(negativeTolerance.status, 400, JSON.stringify(negativeTolerance.body));
    assert.match(negativeTolerance.body.error.reason, /tolerance must not be negative/);

    const nonNumericTolerance = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(geo_line, "large")',
    });
    assert.equal(nonNumericTolerance.status, 400, JSON.stringify(nonNumericTolerance.body));
    assert.match(nonNumericTolerance.body.error.reason, /tolerance must be numeric/);

    const invalidArity = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(geo_line)",
    });
    assert.equal(invalidArity.status, 400, JSON.stringify(invalidArity.body));
    assert.match(invalidArity.body.error.reason, /requires a geometry and a tolerance/);

    const nonSpatialGeometry = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(value, 0.2)",
    });
    assert.equal(nonSpatialGeometry.status, 400, JSON.stringify(nonSpatialGeometry.body));
    assert.match(nonSpatialGeometry.body.error.reason, /requires a spatial geometry/);

    const nullTolerance = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-simplify | EVAL simplified = ST_SIMPLIFY(geo_line, null) | KEEP simplified",
    });
    assert.equal(nullTolerance.status, 200, JSON.stringify(nullTolerance.body));
    assert.deepEqual(nullTolerance.body.columns.map(({ name, type }) => [name, type]), [["simplified", "null"]]);
    assert.deepEqual(nullTolerance.body.values, [[null]]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
