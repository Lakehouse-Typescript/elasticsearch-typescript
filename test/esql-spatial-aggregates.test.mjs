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

function rowsByColumn(result) {
  return result.values.map((values) => Object.fromEntries(result.columns.map((column, position) => [column.name, values[position]])));
}

function assertSpatialValues(actual, expected, tolerance = 1e-6) {
  if (Array.isArray(expected)) {
    assert.ok(Array.isArray(actual), "spatial values should be arrays");
    assert.equal(actual.length, expected.length);
    for (let position = 0; position < expected.length; position += 1) {
      assertSpatialValues(actual[position], expected[position], tolerance);
    }
    return;
  }
  if (expected !== null && typeof expected === "object") {
    assert.ok(actual !== null && typeof actual === "object" && !Array.isArray(actual));
    assert.deepEqual(Object.keys(actual).sort(), Object.keys(expected).sort());
    for (const key of Object.keys(expected)) assertSpatialValues(actual[key], expected[key], tolerance);
    return;
  }
  if (typeof expected === "number") {
    assert.equal(typeof actual, "number");
    assert.ok(Math.abs(actual - expected) <= tolerance,
      `expected ${actual} to be within ${tolerance} of ${expected}`);
    return;
  }
  assert.equal(actual, expected);
}

test("ES|QL spatial aggregates compute centroids and extents with shape license checks", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-spatial-aggregates-"));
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
    const created = await request(baseUrl, "/spatial-events", "PUT", {
      mappings: { properties: {
        team: { type: "keyword" },
        location: { type: "geo_point" },
        area: { type: "geo_shape" },
        comparison_area: { type: "geo_shape" },
        contained_area: { type: "geo_shape" },
        outside_area: { type: "geo_shape" },
        comparison_point: { type: "geo_point" },
        boundary_point: { type: "geo_point" },
        outside_point: { type: "geo_point" },
        inspection_shape: { type: "geo_shape" },
        dateline_location: { type: "geo_point" },
        boundary_location: { type: "geo_point" },
        geo_target: { type: "geo_point" },
        cartesian_location: { type: "point" },
        cartesian_target: { type: "point" },
        cartesian_area: { type: "shape" },
        value: { type: "integer" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const square = (left, bottom, right, top) => ({
      type: "Polygon",
      coordinates: [[[left, bottom], [right, bottom], [right, top], [left, top], [left, bottom]]],
    });
    for (const [id, document] of [
      ["1", {
        team: "alpha",
        location: [-10, -10],
        area: square(0, 0, 2, 2),
        comparison_area: square(1, 1, 3, 3),
        contained_area: square(0.5, 0.5, 1.5, 1.5),
        outside_area: square(10, 10, 12, 12),
        comparison_point: [1, 1],
        boundary_point: [0, 1],
        outside_point: [10, 10],
        cartesian_location: [-10, -10],
        cartesian_area: square(0, 0, 2, 2),
        value: 1,
      }],
      ["2", { team: "alpha", location: [10, 10], area: square(2, 2, 4, 4), cartesian_location: { x: 10, y: 10 }, cartesian_area: "POLYGON ((2 2, 4 2, 4 4, 2 4, 2 2))", value: 3 }],
      ["3", { team: "beta", location: [20, 0], area: square(-2, -2, 0, 0), cartesian_location: "20,0", cartesian_area: square(-2, -2, 0, 0), value: 5 }],
      ["4", { dateline_location: [170, 0] }],
      ["5", { dateline_location: [-170, 10] }],
    ]) {
      const indexed = await request(baseUrl, `/spatial-events/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const invalidCartesianPoint = await request(baseUrl, "/spatial-events/_doc/6", "PUT", { cartesian_location: [1] });
    assert.equal(invalidCartesianPoint.status, 400, JSON.stringify(invalidCartesianPoint.body));
    assert.match(invalidCartesianPoint.body.error.reason, /cartesian_point/);
    const invalidCartesianShape = await request(baseUrl, "/spatial-events/_doc/7", "PUT", {
      cartesian_area: { type: "Circle", coordinates: [0, 0], radius: 1 },
    });
    assert.equal(invalidCartesianShape.status, 400, JSON.stringify(invalidCartesianShape.body));
    assert.match(invalidCartesianShape.body.error.reason, /cartesian_shape/);

    const boundaryPoint = await request(baseUrl, "/spatial-events/_doc/8?refresh=true", "PUT", {
      boundary_location: [180, 90],
    });
    assert.equal(boundaryPoint.status, 201, JSON.stringify(boundaryPoint.body));
    const boundary = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE boundary_location IS NOT NULL | STATS center = ST_CENTROID_AGG(boundary_location), extent = ST_EXTENT_AGG(boundary_location) | EVAL x = ST_X(center), y = ST_Y(center), min_x = ST_XMIN(extent), max_x = ST_XMAX(extent), min_y = ST_YMIN(extent), max_y = ST_YMAX(extent)',
    });
    assert.equal(boundary.status, 200, JSON.stringify(boundary.body));
    assertSpatialValues(boundary.body.values[0].slice(2), [180, 90, 180, 180, 90, 90]);

    const geometryCollection = await request(baseUrl, "/spatial-events/_doc/9?refresh=true", "PUT", {
      inspection_shape: {
        type: "GeometryCollection",
        geometries: [
          { type: "Point", coordinates: [0, 0] },
          { type: "LineString", coordinates: [[0, 0], [2, 1], [1, 2]] },
        ],
      },
    });
    assert.equal(geometryCollection.status, 201, JSON.stringify(geometryCollection.body));

    const shapeProperties = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE area IS NOT NULL | EVAL geometry_type = ST_GEOMETRYTYPE(area), dimension = ST_DIMENSION(area), point_count = ST_NPOINTS(area), envelope = ST_ENVELOPE(area) | SORT value | KEEP geometry_type, dimension, point_count, envelope',
    });
    assert.equal(shapeProperties.status, 200, JSON.stringify(shapeProperties.body));
    assert.deepEqual(shapeProperties.body.columns.map((column) => [column.name, column.type]), [
      ["geometry_type", "keyword"], ["dimension", "integer"], ["point_count", "integer"], ["envelope", "geo_shape"],
    ]);
    assertSpatialValues(shapeProperties.body.values.map(([type, dimension, pointCount, envelope]) => [type, dimension, pointCount, envelope.coordinates]), [
      ["ST_Polygon", 2, 5, [[0, 2], [2, 0]]],
      ["ST_Polygon", 2, 5, [[2, 4], [4, 2]]],
      ["ST_Polygon", 2, 5, [[-2, 0], [0, -2]]],
    ]);

    const collectionProperties = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE inspection_shape IS NOT NULL | EVAL geometry_type = ST_GEOMETRYTYPE(inspection_shape), dimension = ST_DIMENSION(inspection_shape), point_count = ST_NPOINTS(inspection_shape), envelope = ST_ENVELOPE(inspection_shape) | KEEP geometry_type, dimension, point_count, envelope',
    });
    assert.equal(collectionProperties.status, 200, JSON.stringify(collectionProperties.body));
    assertSpatialValues(collectionProperties.body.values[0], [
      "ST_GeometryCollection", 1, 4, { type: "Envelope", coordinates: [[0, 2], [2, 0]] },
    ]);

    const cartesianProperties = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE cartesian_area IS NOT NULL | EVAL geometry_type = ST_GEOMETRYTYPE(cartesian_area), dimension = ST_DIMENSION(cartesian_area), point_count = ST_NPOINTS(cartesian_area), envelope = ST_ENVELOPE(cartesian_area) | SORT value | KEEP geometry_type, dimension, point_count, envelope',
    });
    assert.equal(cartesianProperties.status, 200, JSON.stringify(cartesianProperties.body));
    assert.deepEqual(cartesianProperties.body.columns.map((column) => [column.name, column.type]), [
      ["geometry_type", "keyword"], ["dimension", "integer"], ["point_count", "integer"], ["envelope", "cartesian_shape"],
    ]);
    assertSpatialValues(cartesianProperties.body.values.map(([type, dimension, pointCount, envelope]) => [type, dimension, pointCount, envelope.coordinates]), [
      ["ST_Polygon", 2, 5, [[0, 2], [2, 0]]],
      ["ST_Polygon", 2, 5, [[2, 4], [4, 2]]],
      ["ST_Polygon", 2, 5, [[-2, 0], [0, -2]]],
    ]);

    const pointProperties = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE cartesian_location IS NOT NULL | EVAL geometry_type = ST_GEOMETRYTYPE(cartesian_location), dimension = ST_DIMENSION(cartesian_location), point_count = ST_NPOINTS(cartesian_location), envelope = ST_ENVELOPE(cartesian_location) | SORT value | KEEP geometry_type, dimension, point_count, envelope',
    });
    assert.equal(pointProperties.status, 200, JSON.stringify(pointProperties.body));
    assert.deepEqual(pointProperties.body.columns.map((column) => [column.name, column.type]), [
      ["geometry_type", "keyword"], ["dimension", "integer"], ["point_count", "integer"], ["envelope", "cartesian_shape"],
    ]);
    assertSpatialValues(pointProperties.body.values.map(([type, dimension, pointCount, envelope]) => [type, dimension, pointCount, envelope.coordinates]), [
      ["ST_Point", 0, 1, [[-10, -10], [-10, -10]]],
      ["ST_Point", 0, 1, [[10, 10], [10, 10]]],
      ["ST_Point", 0, 1, [[20, 0], [20, 0]]],
    ]);

    const relations = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE value == 1 | EVAL overlaps = ST_INTERSECTS(area, comparison_area), separate = ST_DISJOINT(area, comparison_area), contains_area = ST_CONTAINS(area, contained_area), within_area = ST_WITHIN(contained_area, area), contains_point = ST_CONTAINS(area, comparison_point), touches_boundary = ST_INTERSECTS(area, boundary_point), separate_area = ST_DISJOINT(area, outside_area), cartesian_separate = ST_DISJOINT(cartesian_area, cartesian_location), cartesian_within = ST_WITHIN(cartesian_location, cartesian_area) | KEEP overlaps, separate, contains_area, within_area, contains_point, touches_boundary, separate_area, cartesian_separate, cartesian_within',
    });
    assert.equal(relations.status, 200, JSON.stringify(relations.body));
    assert.deepEqual(relations.body.columns.map((column) => [column.name, column.type]), [
      ["overlaps", "boolean"], ["separate", "boolean"], ["contains_area", "boolean"], ["within_area", "boolean"],
      ["contains_point", "boolean"], ["touches_boundary", "boolean"], ["separate_area", "boolean"],
      ["cartesian_separate", "boolean"], ["cartesian_within", "boolean"],
    ]);
    assert.deepEqual(relations.body.values[0], [true, false, true, true, true, true, true, true, false]);

    const mismatchedRelation = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL intersects = ST_INTERSECTS(area, cartesian_area)",
    });
    assert.equal(mismatchedRelation.status, 400, JSON.stringify(mismatchedRelation.body));
    assert.match(mismatchedRelation.body.error.reason, /same coordinate system/);

    const invalidRelationArity = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL intersects = ST_INTERSECTS(area)",
    });
    assert.equal(invalidRelationArity.status, 400, JSON.stringify(invalidRelationArity.body));
    assert.match(invalidRelationArity.body.error.reason, /requires two geometry arguments/);

    const points = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | STATS center = ST_CENTROID_AGG(location), extent = ST_EXTENT_AGG(location) | EVAL x = ST_X(center), y = ST_Y(center), min_x = ST_XMIN(extent), max_x = ST_XMAX(extent), min_y = ST_YMIN(extent), max_y = ST_YMAX(extent)',
    });
    assert.equal(points.status, 200, JSON.stringify(points.body));
    assert.deepEqual(points.body.columns.map((column) => [column.name, column.type]), [
      ["center", "geo_point"], ["extent", "geo_shape"], ["x", "double"], ["y", "double"],
      ["min_x", "double"], ["max_x", "double"], ["min_y", "double"], ["max_y", "double"],
    ]);
    assertSpatialValues(points.body.values[0].slice(2), [20 / 3, 0, -10, 20, -10, 10]);

    const grouped = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE location IS NOT NULL | STATS center = ST_CENTROID_AGG(location), extent = ST_EXTENT_AGG(location) BY team | EVAL x = ST_X(center), min_x = ST_XMIN(extent) | SORT team',
    });
    assert.equal(grouped.status, 200, JSON.stringify(grouped.body));
    const groupedRows = rowsByColumn(grouped.body).map(({ team, x, min_x }) => [team, x, min_x]);
    assert.deepEqual(groupedRows.map(([team]) => team), ["alpha", "beta"]);
    assertSpatialValues(groupedRows.map(([, x, minX]) => [x, minX]), [
      [0, -10], [20, 20],
    ]);

    const inline = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE location IS NOT NULL | INLINE STATS center = ST_CENTROID_AGG(location) BY team | KEEP team, center | SORT team',
    });
    assert.equal(inline.status, 200, JSON.stringify(inline.body));
    assertSpatialValues(rowsByColumn(inline.body).map(({ team, center }) => [team, center]), [
      ["alpha", { lon: 0, lat: 0 }], ["alpha", { lon: 0, lat: 0 }], ["beta", { lon: 20, lat: 0 }],
    ]);

    const shapeBlocked = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | STATS center = ST_CENTROID_AGG(area)",
    });
    assert.equal(shapeBlocked.status, 403, JSON.stringify(shapeBlocked.body));
    assert.match(shapeBlocked.body.error.reason, /current license is non-compliant for \[ST_CENTROID_AGG\(area\)\]/);

    const cartesianShapeBlocked = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | STATS extent = ST_EXTENT_AGG(cartesian_area)",
    });
    assert.equal(cartesianShapeBlocked.status, 403, JSON.stringify(cartesianShapeBlocked.body));
    assert.match(cartesianShapeBlocked.body.error.reason, /current license is non-compliant for \[ST_EXTENT_AGG\(cartesian_area\)\]/);

    const trial = await request(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true", "POST", {});
    assert.equal(trial.status, 200, JSON.stringify(trial.body));
    const shapes = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | STATS center = ST_CENTROID_AGG(area), extent = ST_EXTENT_AGG(area) | EVAL x = ST_X(center), y = ST_Y(center), min_x = ST_XMIN(extent), max_x = ST_XMAX(extent), min_y = ST_YMIN(extent), max_y = ST_YMAX(extent)',
    });
    assert.equal(shapes.status, 200, JSON.stringify(shapes.body));
    assertSpatialValues(shapes.body.values[0][1].coordinates, [[-2, 4], [4, -2]]);
    assertSpatialValues(shapes.body.values[0].slice(2), [1, 1, -2, 4, -2, 4]);

    const cartesian = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | STATS center = ST_CENTROID_AGG(cartesian_location), point_extent = ST_EXTENT_AGG(cartesian_location), shape_center = ST_CENTROID_AGG(cartesian_area), shape_extent = ST_EXTENT_AGG(cartesian_area) | EVAL x = ST_X(center), y = ST_Y(center), point_min_x = ST_XMIN(point_extent), shape_x = ST_X(shape_center), min_x = ST_XMIN(shape_extent), max_x = ST_XMAX(shape_extent), min_y = ST_YMIN(shape_extent), max_y = ST_YMAX(shape_extent)',
    });
    assert.equal(cartesian.status, 200, JSON.stringify(cartesian.body));
    assert.deepEqual(cartesian.body.columns.map((column) => [column.name, column.type]), [
      ["center", "cartesian_point"], ["point_extent", "cartesian_shape"], ["shape_center", "cartesian_point"], ["shape_extent", "cartesian_shape"],
      ["x", "double"], ["y", "double"], ["point_min_x", "double"], ["shape_x", "double"], ["min_x", "double"],
      ["max_x", "double"], ["min_y", "double"], ["max_y", "double"],
    ]);
    assertSpatialValues(cartesian.body.values[0][1].coordinates, [[-10, 10], [20, -10]]);
    assertSpatialValues(cartesian.body.values[0][3].coordinates, [[-2, 4], [4, -2]]);
    assertSpatialValues(cartesian.body.values[0].slice(4), [20 / 3, 0, -10, 1, -2, 4, -2, 4]);

    const wrappedExtent = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | STATS extent = ST_EXTENT_AGG(dateline_location) | EVAL min_x = ST_XMIN(extent), max_x = ST_XMAX(extent), min_y = ST_YMIN(extent), max_y = ST_YMAX(extent)',
    });
    assert.equal(wrappedExtent.status, 200, JSON.stringify(wrappedExtent.body));
    assertSpatialValues(wrappedExtent.body.values[0][0].coordinates, [[170, 10], [-170, 0]]);
    assertSpatialValues(wrappedExtent.body.values[0].slice(1), [170, -170, 0, 10]);

    const distancePoints = await request(baseUrl, "/spatial-events/_doc/10?refresh=true", "PUT", {
      location: [[0, 0], [10, 0]],
      geo_target: [9, 0],
      cartesian_location: [[0, 0], [10, 0]],
      cartesian_target: [13, 4],
    });
    assert.equal(distancePoints.status, 201, JSON.stringify(distancePoints.body));
    const distances = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-events | WHERE geo_target IS NOT NULL | EVAL geo_distance = ST_DISTANCE(location, geo_target), cartesian_distance = ST_DISTANCE(cartesian_location, cartesian_target) | KEEP geo_distance, cartesian_distance',
    });
    assert.equal(distances.status, 200, JSON.stringify(distances.body));
    assert.deepEqual(distances.body.columns.map((column) => [column.name, column.type]), [
      ["geo_distance", "double"], ["cartesian_distance", "double"],
    ]);
    assertSpatialValues(distances.body.values[0], [111195.08, 5], 0.02);

    const mismatchedDistance = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL distance = ST_DISTANCE(location, cartesian_location)",
    });
    assert.equal(mismatchedDistance.status, 400, JSON.stringify(mismatchedDistance.body));
    assert.match(mismatchedDistance.body.error.reason, /same coordinate system/);

    const invalidDistanceArity = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL distance = ST_DISTANCE(location)",
    });
    assert.equal(invalidDistanceArity.status, 400, JSON.stringify(invalidDistanceArity.body));
    assert.match(invalidDistanceArity.body.error.reason, /requires two point arguments/);

    const invalid = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | STATS center = ST_CENTROID_AGG(value)",
    });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));

    const invalidSpatialType = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL dimension = ST_DIMENSION(value)",
    });
    assert.equal(invalidSpatialType.status, 400, JSON.stringify(invalidSpatialType.body));
    assert.match(invalidSpatialType.body.error.reason, /ST_DIMENSION requires a spatial geometry/);

    const invalidSpatialArity = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-events | EVAL dimension = ST_DIMENSION(value, value)",
    });
    assert.equal(invalidSpatialArity.status, 400, JSON.stringify(invalidSpatialArity.body));
    assert.match(invalidSpatialArity.body.error.reason, /ST_DIMENSION requires one geometry argument/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
