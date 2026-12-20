import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";
import { reduceAggregations, supportsAggregationShardReduction } from "../dist/core/query.js";
import { createInvertedIndex, indexDocument, removeDocument } from "../dist/core/inverted-index.js";
import { geoShapeFieldCandidates, geoShapeIsEmpty, geoShapeToGeoJson, geoShapeToWkt, matchesGeoShapeRelation, parseGeoShape } from "../dist/core/geo-shape.js";
import { listenElasticsearchServer } from "../dist/index.js";

function polygon(minLon, minLat, maxLon, maxLat) {
  return {
    type: "Polygon",
    coordinates: [[
      [minLon, minLat],
      [maxLon, minLat],
      [maxLon, maxLat],
      [minLon, maxLat],
      [minLon, minLat],
    ]],
  };
}

test("geo_shape WKT empty values retain their declared geometry types", () => {
  const emptyValues = [
    ["POINT EMPTY", "Point"],
    ["LINESTRING EMPTY", "LineString"],
    ["POLYGON EMPTY", "Polygon"],
    ["MULTIPOINT EMPTY", "MultiPoint"],
    ["MULTILINESTRING EMPTY", "MultiLineString"],
    ["MULTIPOLYGON EMPTY", "MultiPolygon"],
    ["GEOMETRYCOLLECTION EMPTY", "GeometryCollection"],
  ];
  for (const [wkt, type] of emptyValues) {
    const shape = parseGeoShape(wkt);
    assert.equal(shape.type, type, wkt);
    assert.equal(geoShapeIsEmpty(shape), true, wkt);
  }

  const multiline = parseGeoShape("MULTILINESTRING (EMPTY, (0 0, 1 1))");
  assert.equal(multiline.type, "MultiLineString");
  assert.equal(geoShapeIsEmpty(multiline), false);
  assert.equal(multiline.coordinates.length, 2);
  assert.deepEqual(multiline.coordinates[0], []);

  const multipolygon = parseGeoShape("MULTIPOLYGON (EMPTY, ((0 0, 1 0, 1 1, 0 0)))");
  assert.equal(multipolygon.type, "MultiPolygon");
  assert.equal(geoShapeIsEmpty(multipolygon), false);
  assert.equal(multipolygon.coordinates.length, 2);
  assert.deepEqual(multipolygon.coordinates[0], []);

  const collection = parseGeoShape("GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING EMPTY)");
  assert.deepEqual(collection, {
    type: "GeometryCollection",
    geometries: [
      { type: "Point", coordinates: null },
      { type: "LineString", coordinates: [] },
    ],
  });
  assert.equal(geoShapeToWkt(collection), "GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING EMPTY)");
  assert.deepEqual(geoShapeToGeoJson(parseGeoShape("POINT EMPTY")), { type: "Point", coordinates: [] });
});

test("Search fields return GeoJSON by default and WKT on request", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-field-formats-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-field-formats-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape" }, point: { type: "geo_point" } } },
    });
    await engine.indexDocument("places", "museum", { shape: "POINT (1 2)", point: [3, 4] });

    const defaultFormat = engine.search("places", { fields: ["shape", "point"], size: 1 }).hits.hits[0];
    assert.deepEqual(defaultFormat.fields.shape, [{ type: "Point", coordinates: [1, 2] }]);
    assert.deepEqual(defaultFormat.fields.point, [{ type: "Point", coordinates: [3, 4] }]);
    assert.equal(defaultFormat._source.shape, "POINT (1 2)");

    const wktFormat = engine.search("places", {
      fields: [{ field: "shape", format: "wkt" }, { field: "point", format: "wkt" }],
      size: 1,
    }).hits.hits[0];
    assert.deepEqual(wktFormat.fields.shape, ["POINT (1 2)"]);
    assert.deepEqual(wktFormat.fields.point, ["POINT (3 4)"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_bounds aggregates geo points and shapes with dateline-aware shard reduction", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-bounds-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-bounds-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          shape: { type: "geo_shape" },
          point: { type: "geo_point" },
          optional_point: { type: "geo_point" },
          empty_shape: { type: "geo_shape" },
          label: { type: "keyword" },
        },
      },
    });
    const metadata = engine.getIndex("places");
    const idsByShard = [0, 1, 2].map((shardId) => {
      let candidate = 0;
      return () => {
        while (shardForDocument(metadata, `place-${candidate}`) !== shardId) candidate += 1;
        const id = `place-${candidate}`;
        candidate += 1;
        return id;
      };
    });
    const documents = [
      [0, {
        shape: polygon(170, 0, 172, 10),
        point: { lat: 12, lon: 179 },
        empty_shape: "POLYGON EMPTY",
        label: "east",
      }],
      [1, {
        shape: { type: "LineString", coordinates: [[179, -2], [-179, 4]] },
        point: { lat: -5, lon: -179 },
        label: "west",
      }],
      [0, {
        shape: "POINT EMPTY",
        point: [175, 2],
        label: "middle",
      }],
    ];
    for (const [shardId, source] of documents) await engine.indexDocument("places", idsByShard[shardId](), source);

    const definitions = {
      shapes: { geo_bounds: { field: "shape" } },
      shapes_unwrapped: { geo_bounds: { field: "shape", wrap_longitude: false } },
      points: { geo_bounds: { field: "point" } },
      points_unwrapped: { geo_bounds: { field: "point", wrap_longitude: false } },
      missing: { geo_bounds: { field: "optional_point", missing: [6, 7] } },
      empty: { geo_bounds: { field: "empty_shape" } },
      unmapped: { geo_bounds: { field: "unmapped_shape" } },
    };
    assert.equal(supportsAggregationShardReduction(definitions), true);
    const local = engine.search("places", { size: 0, aggs: definitions }).aggregations;
    assert.deepEqual(local.shapes.bounds, {
      top_left: { lat: 10, lon: 170 },
      bottom_right: { lat: -2, lon: -179 },
    });
    assert.deepEqual(local.shapes_unwrapped.bounds, {
      top_left: { lat: 10, lon: -180 },
      bottom_right: { lat: -2, lon: 180 },
    });
    assert.deepEqual(local.points.bounds, {
      top_left: { lat: 12, lon: 175 },
      bottom_right: { lat: -5, lon: -179 },
    });
    assert.deepEqual(local.points_unwrapped.bounds, {
      top_left: { lat: 12, lon: -179 },
      bottom_right: { lat: -5, lon: 179 },
    });
    assert.deepEqual(local.missing.bounds, {
      top_left: { lat: 7, lon: 6 },
      bottom_right: { lat: 7, lon: 6 },
    });
    assert.equal(local.empty.bounds, null);
    assert.equal(local.unmapped.bounds, null);

    const shardResults = await Promise.all([0, 1].map((shardId) => engine.searchShard("places", shardId, { size: 0, aggs: definitions })));
    const reduced = reduceAggregations(definitions, shardResults.map((result) => result.aggregations));
    assert.deepEqual(reduced, local);

    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_bounds: { field: "label" } } },
    }), (error) => error.statusCode === 400 && /not supported for \[geo_bounds\]/u.test(error.message));
    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_bounds: { field: "point", wrap_longitude: "yes" } } },
    }), (error) => error.statusCode === 400 && /\[wrap_longitude\] must be a boolean/u.test(error.message));
    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_bounds: { field: "point" }, aggs: { count: { value_count: { field: "label" } } } } },
    }), (error) => error.statusCode === 400 && /cannot accept sub-aggregations/u.test(error.message));

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "geo-bounds-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/places/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ size: 0, aggs: definitions }),
    });
    assert.equal(response.status, 200);
    const responseBody = await response.json();
    assert.equal(responseBody._shards.total, 2);
    assert.deepEqual(responseBody.aggregations, local);
  } finally {
    if (server) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_centroid aggregates weighted geo points and shapes across shards", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-centroid-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-centroid-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_shards: 3, number_of_replicas: 0 },
      mappings: {
        properties: {
          shape: { type: "geo_shape" },
          point: { type: "geo_point" },
          optional_point: { type: "geo_point" },
          empty_shape: { type: "geo_shape" },
          label: { type: "keyword" },
        },
      },
    });
    const metadata = engine.getIndex("places");
    const idsByShard = [0, 1, 2].map((shardId) => {
      let candidate = 0;
      return () => {
        while (shardForDocument(metadata, `place-${candidate}`) !== shardId) candidate += 1;
        const id = `place-${candidate}`;
        candidate += 1;
        return id;
      };
    });
    const documents = [
      [0, { point: [[20, 10], [40, 20]], shape: polygon(0, 0, 2, 2), empty_shape: "POLYGON EMPTY", label: "east" }],
      [1, { point: { lat: 20, lon: 40 }, shape: polygon(10, 10, 14, 14), label: "west" }],
      [2, { shape: { type: "LineString", coordinates: [[100, 40], [102, 40]] }, label: "line" }],
    ];
    for (const [shardId, source] of documents) await engine.indexDocument("places", idsByShard[shardId](), source);

    const definitions = {
      points: { geo_centroid: { field: "point" } },
      shapes: { geo_centroid: { field: "shape" } },
      missing: { geo_centroid: { field: "optional_point", missing: [6, 7] } },
      scripted: {
        geo_centroid: {
          script: { source: "if (doc['point'].size() == 0) return null; return doc['point'].value;" },
          missing: [6, 7],
        },
      },
      scriptedValues: {
        geo_centroid: {
          field: "point",
          script: { source: "Map point = new HashMap(); point.put('lat', _value.getLat() + 1); point.put('lon', _value.getLon() + 2); return point;" },
          missing: [6, 7],
        },
      },
      empty: { geo_centroid: { field: "empty_shape" } },
      unmapped: { geo_centroid: { field: "unmapped_shape" } },
    };
    assert.equal(supportsAggregationShardReduction(definitions), true);
    const local = engine.search("places", { size: 0, aggs: definitions }).aggregations;
    assert.equal(local.points.count, 3);
    assert.ok(Math.abs(local.points.location.lat - 50 / 3) < 1e-6);
    assert.ok(Math.abs(local.points.location.lon - 100 / 3) < 1e-6);
    assert.equal(local.shapes.count, 2);
    assert.ok(Math.abs(local.shapes.location.lat - 9.8) < 1e-6);
    assert.ok(Math.abs(local.shapes.location.lon - 9.8) < 1e-6);
    assert.deepEqual(local.missing, { location: { lat: 7, lon: 6 }, count: 3 });
    assert.equal(local.scripted.count, 3);
    assert.ok(Math.abs(local.scripted.location.lat - 37 / 3) < 1e-6);
    assert.ok(Math.abs(local.scripted.location.lon - 22) < 1e-6);
    assert.equal(local.scriptedValues.count, 4);
    assert.ok(Math.abs(local.scriptedValues.location.lat - 15) < 1e-6);
    assert.ok(Math.abs(local.scriptedValues.location.lon - 28) < 1e-6);
    assert.deepEqual(local.empty, { count: 0 });
    assert.deepEqual(local.unmapped, { count: 0 });

    const shardResults = await Promise.all([0, 1, 2].map((shardId) => engine.searchShard("places", shardId, { size: 0, aggs: definitions })));
    const reduced = reduceAggregations(definitions, [2, 0, 1].map((shardId) => shardResults[shardId].aggregations));
    assert.deepEqual(reduced, local);

    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_centroid: { field: "label" } } },
    }), (error) => error.statusCode === 400 && /not supported for \[geo_centroid\]/u.test(error.message));
    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_centroid: { field: "point" }, aggs: { count: { value_count: { field: "label" } } } } },
    }), (error) => error.statusCode === 400 && /cannot accept sub-aggregations/u.test(error.message));
    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_centroid: { script: "return null;", value_type: "geo_point" } } },
    }), (error) => error.statusCode === 400 && /Unknown value type \[geo_point\]/u.test(error.message));
    assert.throws(() => engine.search("places", {
      size: 0,
      aggs: { invalid: { geo_centroid: { script: "return null;", value_type: "string" } } },
    }), (error) => error.statusCode === 400 && /does not support \[value_type\] \[string\]/u.test(error.message));

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "geo-centroid-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/places/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ size: 0, aggs: definitions }),
    });
    assert.equal(response.status, 200);
    const responseBody = await response.json();
    assert.equal(responseBody._shards.total, 3);
    assert.deepEqual(responseBody.aggregations, local);
  } finally {
    if (server) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape field index narrows candidates and tracks document mutations", () => {
  const index = createInvertedIndex();
  const mappings = { properties: { shape: { type: "geo_shape" } } };
  for (let latitude = 0; latitude < 16; latitude += 1) {
    for (let longitude = 0; longitude < 16; longitude += 1) {
      indexDocument(index, `${longitude}-${latitude}`, {
        shape: { type: "Point", coordinates: [longitude * 10, latitude * 10] },
      }, mappings);
    }
  }

  const query = parseGeoShape({ type: "Point", coordinates: [70, 70] });
  const field = index.geoShapeFields.get("shape");
  assert.ok(field);
  assert.deepEqual([...geoShapeFieldCandidates(field, query)], ["7-7"]);

  indexDocument(index, "0-0", { shape: { type: "Point", coordinates: [70, 70] } }, mappings);
  assert.deepEqual([...geoShapeFieldCandidates(field, query)].sort(), ["0-0", "7-7"]);

  removeDocument(index, "7-7");
  assert.deepEqual([...geoShapeFieldCandidates(field, query)], ["0-0"]);
});

test("geo_shape queries cover geo_point and indexed-shape inputs with malformed and mapping options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-query-forms-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-query-forms-test", undefined, join(dataPath, "config"));
    await engine.createIndex("locations", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          area: { type: "geo_shape", ignore_malformed: true },
          point: { type: "geo_point" },
        },
      },
    });
    await engine.indexDocument("locations", "malformed", {
      area: { type: "Polygon", coordinates: [[[0, 0], [1, 0], [1, 1], [0, 1]]] },
      point: [5, 5],
    });
    await engine.indexDocument("locations", "valid", { area: polygon(-1, -1, 1, 1), point: [0, 0] });
    await engine.indexDocument("locations", "with-z", {
      area: { type: "Point", coordinates: [3, 3, 8] },
      point: [3, 3],
    });

    const geoPointMatches = engine.search("locations", {
      query: { geo_shape: { point: { shape: polygon(-0.5, -0.5, 0.5, 0.5), relation: "intersects" } } },
      size: 10,
    });
    assert.deepEqual(geoPointMatches.hits.hits.map(({ _id }) => _id), ["valid"]);

    const validAreaMatches = engine.search("locations", {
      query: { geo_shape: { area: { shape: { type: "Point", coordinates: [0, 0] } } } },
      size: 10,
    });
    assert.deepEqual(validAreaMatches.hits.hits.map(({ _id }) => _id), ["valid"]);
    const zMatches = engine.search("locations", {
      query: { geo_shape: { area: { shape: { type: "Point", coordinates: [3, 3] } } } },
      size: 10,
    });
    assert.deepEqual(zMatches.hits.hits.map(({ _id }) => _id), ["with-z"]);

    await engine.createIndex("shape_catalog", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { region: { type: "geo_shape" } } },
    });
    await engine.indexDocument("shape_catalog", "central", { region: polygon(-0.5, -0.5, 0.5, 0.5) });
    const indexedShapeMatches = engine.search("locations", {
      query: { geo_shape: { point: { indexed_shape: { index: "shape_catalog", id: "central", path: "region" } } } },
      size: 10,
    });
    assert.deepEqual(indexedShapeMatches.hits.hits.map(({ _id }) => _id), ["valid"]);

    const ignoredUnmapped = engine.search("locations,shape_catalog", {
      query: { geo_shape: { missing: { shape: { type: "Point", coordinates: [0, 0] } }, ignore_unmapped: true } },
      size: 10,
    });
    assert.equal(ignoredUnmapped.hits.total.value, 0);

    await engine.createIndex("coerced", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { area: { type: "geo_shape", coerce: true } } },
    });
    await engine.indexDocument("coerced", "open-ring", {
      area: { type: "Polygon", coordinates: [[[0, 0], [2, 0], [2, 2], [0, 2]]] },
    });
    const coercedMatches = engine.search("coerced", {
      query: { geo_shape: { area: { shape: { type: "Point", coordinates: [1, 1] } } } },
      size: 10,
    });
    assert.deepEqual(coercedMatches.hits.hits.map(({ _id }) => _id), ["open-ring"]);

    await engine.createIndex("strict-z", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { area: { type: "geo_shape", ignore_z_value: false } } },
    });
    await assert.rejects(
      engine.indexDocument("strict-z", "three-dimensional", { area: { type: "Point", coordinates: [0, 0, 1] } }),
      /ignore_z_value/u,
    );
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape indexes concave polygons and polygon holes as triangles", () => {
  const index = createInvertedIndex();
  const mappings = { properties: { shape: { type: "geo_shape" } } };
  const concaveSource = {
    type: "Polygon",
    coordinates: [[[0, 0], [4, 0], [4, 1], [1, 1], [1, 4], [0, 4], [0, 0]]],
  };
  const holedSource = {
    type: "Polygon",
    coordinates: [
      [[10, 10], [20, 10], [20, 20], [10, 20], [10, 10]],
      [[14, 14], [16, 14], [16, 16], [14, 16], [14, 14]],
    ],
  };
  indexDocument(index, "concave", { shape: concaveSource }, mappings);
  indexDocument(index, "holed", { shape: holedSource }, mappings);

  const field = index.geoShapeFields.get("shape");
  assert.ok(field);
  const concave = field.documents.get("concave");
  const holed = field.documents.get("holed");
  assert.ok(concave);
  assert.ok(holed);
  assert.equal(concave.triangles.length, 4);
  assert.equal(holed.triangles.length, 8);

  const triangleArea = ({ vertices }) => {
    const [a, b, c] = vertices;
    return Math.abs(a.lon * (b.lat - c.lat) + b.lon * (c.lat - a.lat) + c.lon * (a.lat - b.lat)) / 2;
  };
  assert.equal(concave.triangles.reduce((area, triangle) => area + triangleArea(triangle), 0), 7);
  assert.equal(holed.triangles.reduce((area, triangle) => area + triangleArea(triangle), 0), 96);

  const notchQuery = parseGeoShape(polygon(2, 2, 3, 3));
  assert.deepEqual([...geoShapeFieldCandidates(field, notchQuery)], []);
  assert.deepEqual([...geoShapeFieldCandidates(field, parseGeoShape(polygon(0.2, 0.2, 0.8, 0.8)))], ["concave"]);
  assert.equal(matchesGeoShapeRelation(holed.shape, parseGeoShape(polygon(14.5, 14.5, 15.5, 15.5)), "intersects"), false);
});

test("geo_shape lines crossing the antimeridian split and search on both sides", async () => {
  const crossingLine = parseGeoShape({ type: "LineString", coordinates: [[179, -1], [-179, 1]] });
  assert.equal(crossingLine.type, "MultiLineString");
  assert.deepEqual(crossingLine.coordinates, [
    [{ lon: 179, lat: -1 }, { lon: 180, lat: 0 }],
    [{ lon: -180, lat: 0 }, { lon: -179, lat: 1 }],
  ]);
  assert.equal(parseGeoShape("LINESTRING (179 -1, -179 1)").type, "MultiLineString");

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-dateline-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-dateline-test", undefined, join(dataPath, "config"));
    await engine.createIndex("routes", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { path: { type: "geo_shape" } } },
    });
    await engine.indexDocument("routes", "crossing", {
      path: { type: "LineString", coordinates: [[179, -1], [-179, 1]] },
    });

    const searchIds = (shape, relation = "intersects") => engine.search("routes", {
      query: { geo_shape: { path: { shape, relation } } },
      size: 10,
    }).hits.hits.map(({ _id }) => _id);

    assert.deepEqual(searchIds(polygon(-1, -1, 1, 1)), []);
    assert.deepEqual(searchIds(polygon(179.5, -0.5, 180, 0.5)), ["crossing"]);
    assert.deepEqual(searchIds(polygon(-180, -0.5, -179.5, 0.5)), ["crossing"]);
    assert.deepEqual(searchIds(polygon(-1, -1, 1, 1), "disjoint"), ["crossing"]);
    assert.deepEqual(engine.search("routes", {
      query: { geo_distance: { distance: "50km", path: { lat: 0, lon: 179.9 } } },
      size: 10,
    }).hits.hits.map(({ _id }) => _id), ["crossing"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape polygon orientation controls dateline normalization", async () => {
  const coordinates = [[[170, -10], [-170, -10], [-170, 10], [170, 10], [170, -10]]];
  const geoJson = { type: "Polygon", coordinates };
  const normalizedGeoJson = parseGeoShape(geoJson);
  assert.equal(normalizedGeoJson.type, "MultiPolygon");
  assert.ok(normalizedGeoJson.coordinates.length > 1);
  assert.ok(normalizedGeoJson.coordinates.flat(2).every(({ lon }) => lon >= -180 && lon <= 180));
  assert.equal(parseGeoShape({ ...geoJson, orientation: "LEFT" }).type, "Polygon");
  assert.equal(parseGeoShape(geoJson, { orientation: "left" }).type, "MultiPolygon");
  assert.equal(parseGeoShape("POLYGON ((170 -10, -170 -10, -170 10, 170 10, 170 -10))").type, "MultiPolygon");
  assert.equal(parseGeoShape("POLYGON ((170 -10, -170 -10, -170 10, 170 10, 170 -10))", { orientation: "cw" }).type, "Polygon");

  const nearEast = parseGeoShape({ type: "Polygon", coordinates: [[[179, -1], [180, -1], [180, 1], [179, 1], [179, -1]]] });
  const nearWest = parseGeoShape({ type: "Polygon", coordinates: [[[-180, -1], [-179, -1], [-179, 1], [-180, 1], [-180, -1]]] });
  const central = parseGeoShape(polygon(-1, -1, 1, 1));
  assert.equal(matchesGeoShapeRelation(normalizedGeoJson, nearEast, "intersects"), true);
  assert.equal(matchesGeoShapeRelation(normalizedGeoJson, nearWest, "intersects"), true);
  assert.equal(matchesGeoShapeRelation(normalizedGeoJson, central, "intersects"), false);

  const halfWorldCoordinates = [[[90, -10], [90, 10], [-90, 10], [-90, -10], [90, -10]]];
  const halfWorldDefault = parseGeoShape({ type: "Polygon", coordinates: halfWorldCoordinates });
  const halfWorldDateline = parseGeoShape({ type: "Polygon", coordinates: halfWorldCoordinates, orientation: "LEFT" });
  assert.equal(halfWorldDefault.type, "Polygon");
  assert.equal(halfWorldDateline.type, "MultiPolygon");
  assert.equal(matchesGeoShapeRelation(halfWorldDefault, parseGeoShape({ type: "Point", coordinates: [0, 0] }), "intersects"), true);
  assert.equal(matchesGeoShapeRelation(halfWorldDefault, parseGeoShape({ type: "Point", coordinates: [170, 0] }), "intersects"), false);
  assert.equal(matchesGeoShapeRelation(halfWorldDateline, parseGeoShape({ type: "Point", coordinates: [0, 0] }), "intersects"), false);
  assert.equal(matchesGeoShapeRelation(halfWorldDateline, parseGeoShape({ type: "Point", coordinates: [170, 0] }), "intersects"), true);

  const datelineHole = parseGeoShape({
    type: "Polygon",
    coordinates: [
      [[170, -20], [-170, -20], [-170, 20], [170, 20], [170, -20]],
      [[175, -5], [175, 5], [-175, 5], [-175, -5], [175, -5]],
    ],
  });
  const pointShape = (longitude, latitude) => parseGeoShape({ type: "Point", coordinates: [longitude, latitude] });
  assert.equal(matchesGeoShapeRelation(datelineHole, pointShape(172, 0), "contains"), true);
  assert.equal(matchesGeoShapeRelation(datelineHole, pointShape(-172, 0), "contains"), true);
  assert.equal(matchesGeoShapeRelation(datelineHole, pointShape(179, 0), "contains"), false);
  assert.equal(matchesGeoShapeRelation(datelineHole, pointShape(-179, 0), "contains"), false);

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-orientation-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-orientation-test", undefined, join(dataPath, "config"));
    await engine.createIndex("regions", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape", orientation: "LEFT" } } },
    });
    await engine.indexDocument("regions", "wkt-left", {
      shape: "POLYGON ((170 -10, -170 -10, -170 10, 170 10, 170 -10))",
    });
    await engine.indexDocument("regions", "geojson-default", { shape: geoJson });

    const searchIds = (shape) => engine.search("regions", {
      query: { geo_shape: { shape: { shape, relation: "intersects" } } },
      size: 10,
    }).hits.hits.map(({ _id }) => _id).sort();

    assert.deepEqual(searchIds(polygon(-1, -1, 1, 1)), ["wkt-left"]);
    assert.deepEqual(searchIds(polygon(179, -1, 180, 1)), ["geojson-default"]);
    assert.deepEqual(searchIds(polygon(-180, -1, -179, 1)), ["geojson-default"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape searches preserve relation results as indexed shapes change", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-index-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-index-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape" } } },
    });
    await engine.indexDocument("places", "outer", { shape: polygon(0, 0, 10, 10) });
    await engine.indexDocument("places", "inner", { shape: polygon(2, 2, 3, 3) });
    await engine.indexDocument("places", "separate", { shape: polygon(20, 20, 21, 21) });

    const queryShape = polygon(1, 1, 4, 4);
    const searchIds = (relation) => engine.search("places", {
      query: { geo_shape: { shape: { shape: queryShape, relation } } },
      size: 10,
    }).hits.hits.map(({ _id }) => _id).sort();

    assert.deepEqual(searchIds("intersects"), ["inner", "outer"]);
    assert.deepEqual(searchIds("contains"), ["outer"]);
    assert.deepEqual(searchIds("within"), ["inner"]);
    assert.deepEqual(searchIds("disjoint"), ["separate"]);

    await engine.indexDocument("places", "separate", { shape: polygon(1.5, 1.5, 1.6, 1.6) });
    assert.deepEqual(searchIds("intersects"), ["inner", "outer", "separate"]);
    await engine.deleteDocument("places", "inner");
    assert.deepEqual(searchIds("intersects"), ["outer", "separate"]);

    await engine.close();
    engine = undefined;
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-index-test", undefined, join(dataPath, "config"));
    assert.deepEqual(searchIds("intersects"), ["outer", "separate"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape WITHIN rejects non-empty line query geometries during preflight", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-within-lines-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-within-lines-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape" } } },
    });
    await engine.indexDocument("places", "point", { shape: { type: "Point", coordinates: [0, 0] } });

    const searchWithin = (shape) => engine.search("places", {
      query: { geo_shape: { shape: { shape, relation: "within" } } },
      size: 10,
    });
    for (const shape of [
      { type: "LineString", coordinates: [[0, 0], [1, 1]] },
      { type: "MultiLineString", coordinates: [[[0, 0], [1, 1]], [[2, 2], [3, 3]]] },
      { type: "GeometryCollection", geometries: [
        { type: "Point", coordinates: [4, 4] },
        { type: "LineString", coordinates: [] },
      ] },
    ]) {
      assert.throws(searchWithin.bind(null, shape), (error) => {
        assert.equal(error.statusCode, 400);
        assert.equal(error.type, "query_shard_exception");
        assert.match(error.message, /Exception creating query on Field \[shape\] found an unsupported shape Line/);
        return true;
      });
    }

    assert.equal(searchWithin({ type: "LineString", coordinates: [] }).hits.total.value, 0);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape query strategies follow Elasticsearch 9.6 validation", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-strategy-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-strategy-test", undefined, join(dataPath, "config"));
    await engine.createIndex("places", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape" } } },
    });
    await engine.indexDocument("places", "point", { shape: { type: "Point", coordinates: [0, 0] } });

    const search = (relation, strategy) => engine.search("places", {
      query: { geo_shape: { shape: { shape: polygon(-1, -1, 1, 1), relation, strategy } } },
      size: 10,
    });
    assert.equal(search("intersects", "term").hits.total.value, 1);
    assert.equal(search("within", "recursive").hits.total.value, 1);
    assert.throws(() => search("within", "term"), (error) => {
      assert.match(error.message, /strategy \[term\] only supports relation \[intersects\] found relation \[within\]/);
      return true;
    });
    assert.throws(() => search("intersects", "unknown"), (error) => {
      assert.match(error.message, /Unknown strategy \[unknown\]/);
      return true;
    });
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo_shape queries require indexing or doc values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-query-capabilities-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-query-capabilities-test", undefined, join(dataPath, "config"));
    const query = {
      query: { geo_shape: { shape: { shape: { type: "Point", coordinates: [0, 0] } } } },
      size: 10,
    };
    for (const [name, mappingOptions] of [
      ["default", {}],
      ["no-index", { index: false }],
      ["no-doc-values", { doc_values: false }],
      ["neither", { index: false, doc_values: false }],
    ]) {
      await engine.createIndex(name, {
        settings: { number_of_replicas: 0 },
        mappings: { properties: { shape: { type: "geo_shape", ...mappingOptions } } },
      });
      await engine.indexDocument(name, "point", { shape: { type: "Point", coordinates: [0, 0] } });
      if (name === "neither") {
        assert.throws(() => engine.search(name, query), (error) => {
          assert.equal(error.statusCode, 400);
          assert.equal(error.type, "query_shard_exception");
          assert.match(error.message, /Cannot search on field \[shape\] since it is not indexed nor has doc values\./);
          return true;
        });
      } else {
        assert.equal(engine.search(name, query).hits.total.value, 1, name);
      }
    }
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("runtime geo_shape fields emit shapes for query and fetch paths", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-runtime-geo-shape-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "runtime-geo-shape-test", undefined, join(dataPath, "config"));
    await engine.createIndex("geometries", {
      settings: { number_of_replicas: 0 },
      mappings: {
        runtime: {
          mapped_shape: { type: "geo_shape", script: { source: "emit(_source.geometry);" } },
        },
        properties: { geometry: { type: "geo_shape" }, point: { type: "geo_point" } },
      },
    });
    await engine.indexDocument("geometries", "near", { geometry: polygon(0, 0, 2, 2), point: [0, 0] });
    await engine.indexDocument("geometries", "far", { geometry: polygon(10, 10, 12, 12), point: [10, 10] });
    const runtimeMappings = {
      runtime_shape: {
        type: "geo_shape",
        script: { source: "emit(_source.geometry);" },
      },
      shape_bounds: {
        type: "keyword",
        script: {
          source: `GeoBoundingBox bbox = doc["geometry"].getBoundingBox();
            emit("BBOX(" + bbox.topLeft().getLon() + "," + bbox.topLeft().getLat()
              + "," + bbox.bottomRight().getLon() + "," + bbox.bottomRight().getLat() + ")");`,
        },
      },
    };

    assert.equal(engine.search("geometries", {
      runtime_mappings: runtimeMappings,
      query: { exists: { field: "runtime_shape" } },
      size: 10,
    }).hits.total.value, 2);
    assert.equal(engine.search("geometries", {
      query: { exists: { field: "mapped_shape" } },
      size: 10,
    }).hits.total.value, 2);
    assert.equal(engine.search("geometries", {
      runtime_mappings: runtimeMappings,
      query: { geo_shape: { runtime_shape: { shape: polygon(-1, -1, 3, 3), relation: "intersects" } } },
      size: 10,
    }).hits.total.value, 1);
    assert.equal(engine.search("geometries", {
      runtime_mappings: runtimeMappings,
      query: { geo_distance: { distance: "200km", runtime_shape: { lat: 0, lon: 0 } } },
      size: 10,
    }).hits.total.value, 1);
    assert.equal(engine.search("geometries", {
      query: { geo_distance: { distance: "200km", point: { lat: 0, lon: 0 } } },
      size: 10,
    }).hits.total.value, 1);
    const result = engine.search("geometries", {
      runtime_mappings: runtimeMappings,
      query: { geo_bounding_box: { runtime_shape: { top_left: { lat: 3, lon: -1 }, bottom_right: { lat: -1, lon: 3 } } } },
      fields: ["runtime_shape"],
      size: 10,
    });
    assert.equal(result.hits.total.value, 1);
    assert.deepEqual(result.hits.hits[0].fields.runtime_shape, [polygon(0, 0, 2, 2)]);

    const boundsResult = engine.search("geometries", {
      runtime_mappings: runtimeMappings,
      query: { term: { shape_bounds: "BBOX(2,2,0,0)" } },
      fields: ["shape_bounds"],
      size: 10,
    });
    assert.equal(boundsResult.hits.total.value, 1);
    assert.deepEqual(boundsResult.hits.hits[0].fields.shape_bounds, ["BBOX(2,2,0,0)"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("geo bounding boxes search geo_shape fields with indexing or doc values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-geo-shape-bounding-box-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "geo-shape-bounding-box-test", undefined, join(dataPath, "config"));
    const query = {
      query: {
        geo_bounding_box: {
          shape: {
            top_left: { lat: 55, lon: 4 },
            bottom_right: { lat: 50, lon: 5 },
          },
        },
      },
      size: 10,
    };
    for (const [name, mappingOptions] of [
      ["default", {}],
      ["no-index", { index: false }],
      ["no-doc-values", { doc_values: false }],
      ["neither", { index: false, doc_values: false }],
    ]) {
      await engine.createIndex(name, {
        settings: { number_of_replicas: 0 },
        mappings: { properties: { shape: { type: "geo_shape", ...mappingOptions } } },
      });
      await engine.indexDocument(name, "point", { shape: { type: "Point", coordinates: [4.91235, 52.374081] } });
      if (name === "neither") {
        assert.throws(() => engine.search(name, query), (error) => {
          assert.equal(error.statusCode, 400);
          assert.equal(error.type, "query_shard_exception");
          assert.match(error.message, /Cannot search on field \[shape\] since it is not indexed nor has doc values\./);
          return true;
        });
      } else {
        assert.equal(engine.search(name, query).hits.total.value, 1, name);
      }
    }

    await engine.createIndex("dateline", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { shape: { type: "geo_shape" } } },
    });
    await engine.indexDocument("dateline", "crossing", {
      shape: { type: "LineString", coordinates: [[179, 0], [-179, 0]] },
    });
    assert.equal(engine.search("dateline", {
      query: { geo_bounding_box: { shape: { left: 179.5, right: -179.5, top: 1, bottom: -1 } } },
      size: 10,
    }).hits.total.value, 1);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("nested geo_shape queries evaluate each nested source", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-nested-geo-shape-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "nested-geo-shape-test", undefined, join(dataPath, "config"));
    await engine.createIndex("regions", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          regions: {
            type: "nested",
            properties: { shape: { type: "geo_shape" }, name: { type: "keyword" } },
          },
        },
      },
    });
    await engine.indexDocument("regions", "one", {
      regions: [
        { name: "near", shape: polygon(1, 1, 2, 2) },
        { name: "far", shape: polygon(20, 20, 21, 21) },
      ],
    });

    const result = engine.search("regions", {
      query: {
        nested: {
          path: "regions",
          query: { geo_shape: { "regions.shape": { shape: polygon(1.5, 1.5, 1.6, 1.6) } } },
          inner_hits: { size: 10 },
        },
      },
    });
    assert.equal(result.hits.total.value, 1);
    assert.deepEqual(result.hits.hits[0].inner_hits.regions.hits.hits.map(({ _source }) => _source.name), ["near"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
