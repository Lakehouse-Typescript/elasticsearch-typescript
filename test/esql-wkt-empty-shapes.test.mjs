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

test("ES|QL preserves geometry types for WKT EMPTY conversions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-wkt-empty-"));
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
    const emptyValues = [
      ["collection", "GEOMETRYCOLLECTION EMPTY", "ST_GeometryCollection"],
      ["line", "LINESTRING EMPTY", "ST_LineString"],
      ["multiline", "MULTILINESTRING EMPTY", "ST_MultiLineString"],
      ["multipoint", "MULTIPOINT EMPTY", "ST_MultiPoint"],
      ["multipolygon", "MULTIPOLYGON EMPTY", "ST_MultiPolygon"],
      ["point", "POINT EMPTY", "ST_Point"],
      ["polygon", "POLYGON EMPTY", "ST_Polygon"],
    ];
    const created = await request(baseUrl, "/empty-shapes", "PUT", {
      mappings: { properties: {
        name: { type: "keyword" },
        shape: { type: "geo_shape" },
        shape_text: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [name, wkt] of emptyValues) {
      const indexed = await request(baseUrl, `/empty-shapes/_doc/${name}?refresh=true`, "PUT", {
        name,
        shape: wkt,
        shape_text: wkt,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const mapped = await request(baseUrl, "/_query", "POST", {
      query: "FROM empty-shapes | EVAL parsed_shape = TO_GEOSHAPE(shape_text) | EVAL geometry_type = ST_GEOMETRYTYPE(parsed_shape), mapped_type = ST_GEOMETRYTYPE(shape), is_empty = ST_ISEMPTY(shape), point_count = ST_NPOINTS(shape) | SORT name | KEEP name, geometry_type, mapped_type, is_empty, point_count",
      drop_null_columns: false,
    });
    assert.equal(mapped.status, 200, JSON.stringify(mapped.body));
    assert.deepEqual(mapped.body.values.map(([, geometryType, mappedType, isEmpty, pointCount]) => [geometryType, mappedType, isEmpty, pointCount]),
      emptyValues.map(([, , geometryType]) => [geometryType, geometryType, true, 0]));

    const queryDsl = await request(baseUrl, "/empty-shapes/_search", "POST", {
      query: { geo_shape: { shape: { shape: "POINT EMPTY", relation: "intersects" } } },
      size: 10,
    });
    assert.equal(queryDsl.status, 200, JSON.stringify(queryDsl.body));
    assert.equal(queryDsl.body.hits.total.value, 0);

    const response = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: `ROW wkt = ["POINT EMPTY", "LINESTRING EMPTY", "POLYGON EMPTY", "MULTIPOINT EMPTY", "MULTILINESTRING EMPTY", "MULTIPOLYGON EMPTY", "GEOMETRYCOLLECTION EMPTY"]
          | MV_EXPAND wkt
          | EVAL shape = TO_GEOSHAPE(wkt)
          | EVAL geometry_type = ST_GEOMETRYTYPE(shape), is_empty = ST_ISEMPTY(shape), point_count = ST_NPOINTS(shape)
          | SORT wkt
          | KEEP wkt, geometry_type, is_empty, point_count`,
        drop_null_columns: false,
      }),
    });
    const result = await response.json();
    assert.equal(response.status, 200, JSON.stringify(result));
    assert.deepEqual(result.columns.map(({ name, type }) => [name, type]), [
      ["wkt", "keyword"],
      ["geometry_type", "keyword"],
      ["is_empty", "boolean"],
      ["point_count", "integer"],
    ]);
    assert.deepEqual(result.values, [
      ["GEOMETRYCOLLECTION EMPTY", "ST_GeometryCollection", true, 0],
      ["LINESTRING EMPTY", "ST_LineString", true, 0],
      ["MULTILINESTRING EMPTY", "ST_MultiLineString", true, 0],
      ["MULTIPOINT EMPTY", "ST_MultiPoint", true, 0],
      ["MULTIPOLYGON EMPTY", "ST_MultiPolygon", true, 0],
      ["POINT EMPTY", "ST_Point", true, 0],
      ["POLYGON EMPTY", "ST_Polygon", true, 0],
    ]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
