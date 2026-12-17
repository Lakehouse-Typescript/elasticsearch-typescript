import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { createInvertedIndex, indexDocument, removeDocument } from "../dist/core/inverted-index.js";
import { geoShapeFieldCandidates, matchesGeoShapeRelation, parseGeoShape } from "../dist/core/geo-shape.js";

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
