import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { tableFromIPC } from "arrow-typescript";
import { latLngToCell } from "h3-js";
import { encodeEsqlSpatialGridPoint } from "../dist/core/esql-spatial-grid.js";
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

test("ES|QL spatial grid functions encode points, tile shapes, and compare geo-grid cells", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-spatial-grids-"));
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
    const created = await request(baseUrl, "/spatial-grid-events", "PUT", {
      mappings: { properties: {
        sequence: { type: "integer" },
        location: { type: "geo_point" },
        area: { type: "geo_shape" },
        cartesian_location: { type: "point" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const documents = [
      {
        sequence: 1,
        location: [0, 0],
        area: { type: "Polygon", coordinates: [[[-2, -2], [2, -2], [2, 2], [-2, 2], [-2, -2]]] },
        cartesian_location: [2, 2],
      },
      {
        sequence: 2,
        location: [-73.9857, 40.7484],
        area: { type: "Polygon", coordinates: [[[-80, -80], [80, -80], [80, 80], [-80, 80], [-80, -80]]] },
        cartesian_location: [4, 4],
      },
    ];
    for (const document of documents) {
      const indexed = await request(baseUrl, `/spatial-grid-events/_doc/${document.sequence}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const blockedShapeGrid = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL cells = ST_GEOTILE(area, 3)",
    });
    assert.equal(blockedShapeGrid.status, 403, JSON.stringify(blockedShapeGrid.body));
    assert.match(blockedShapeGrid.body.error.reason, /current license is non-compliant/);

    const blockedPointGeohex = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL hex = ST_GEOHEX(location, 3)",
    });
    assert.equal(blockedPointGeohex.status, 403, JSON.stringify(blockedPointGeohex.body));
    assert.match(blockedPointGeohex.body.error.reason, /current license is non-compliant/);

    const pointGrids = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL hash = ST_GEOHASH(location, 5), tile = ST_GEOTILE(location, 3) | EVAL hash_text = TO_STRING(hash), tile_text = TO_STRING(tile), hash_hit = ST_INTERSECTS(location, hash), reverse_tile_hit = ST_INTERSECTS(tile, location) | KEEP hash, tile, hash_text, tile_text, hash_hit, reverse_tile_hit",
    });
    assert.equal(pointGrids.status, 200, JSON.stringify(pointGrids.body));
    assert.deepEqual(pointGrids.body.columns.map((column) => [column.name, column.type]), [
      ["hash", "geohash"], ["tile", "geotile"],
      ["hash_text", "keyword"], ["tile_text", "keyword"],
      ["hash_hit", "boolean"], ["reverse_tile_hit", "boolean"],
    ]);
    assert.deepEqual(pointGrids.body.values[0].slice(2), ["s0000", "3/4/4", true, true]);

    const arrowResponse = await fetch(`${baseUrl}/_query?format=arrow`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL tile = ST_GEOTILE(location, 29) | KEEP tile",
      }),
    });
    assert.equal(arrowResponse.status, 200);
    const arrowTable = tableFromIPC(new Uint8Array(await arrowResponse.arrayBuffer()));
    assert.equal(arrowTable.schema.fields[0]?.metadata?.["elastic:type"], "geotile");
    assert.equal(String(arrowTable.getChild("tile")?.get(0)), encodeEsqlSpatialGridPoint({ lon: 0, lat: 0 }, "geotile", 29).toString());

    const highPrecisionExpected = [
      encodeEsqlSpatialGridPoint({ lon: 0, lat: 0 }, "geotile", 29).toString(),
      encodeEsqlSpatialGridPoint({ lon: 0, lat: 0 }, "geohash", 12).toString(),
    ];
    const highPrecisionResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL tile = ST_GEOTILE(location, 29), hash = ST_GEOHASH(location, 12) | KEEP tile, hash",
      }),
    });
    const highPrecisionText = await highPrecisionResponse.text();
    assert.equal(highPrecisionResponse.status, 200, highPrecisionText);
    assert.ok(highPrecisionText.includes(`"values":[[${highPrecisionExpected[0]},${highPrecisionExpected[1]}]]`), highPrecisionText);

    const bounded = await request(baseUrl, "/_query", "POST", {
      query: 'FROM spatial-grid-events | WHERE sequence == 1 | EVAL tile = ST_GEOTILE(location, 3, {"type":"Envelope","coordinates":[[-90,45],[-45,0]]}) | KEEP tile',
    });
    assert.equal(bounded.status, 200, JSON.stringify(bounded.body));
    assert.deepEqual(bounded.body.values, [[null]]);

    const invalidPrecision = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | EVAL tile = ST_GEOTILE(location, 30)",
    });
    assert.equal(invalidPrecision.status, 400, JSON.stringify(invalidPrecision.body));
    assert.match(invalidPrecision.body.error.reason, /between 0 and 29/);

    const variablePrecision = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | EVAL tile = ST_GEOTILE(location, sequence)",
    });
    assert.equal(variablePrecision.status, 400, JSON.stringify(variablePrecision.body));
    assert.match(variablePrecision.body.error.reason, /precision must be constant/);

    const cartesianGrid = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | EVAL tile = ST_GEOTILE(cartesian_location, 3)",
    });
    assert.equal(cartesianGrid.status, 400, JSON.stringify(cartesianGrid.body));
    assert.match(cartesianGrid.body.error.reason, /geo_point or geo_shape/);

    const trial = await request(baseUrl, "/_license/start_trial?type=platinum&acknowledge=true", "POST", {});
    assert.equal(trial.status, 200, JSON.stringify(trial.body));
    const pointGeohexResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL hex = ST_GEOHEX(location, 3) | EVAL cell = TO_STRING(hex) | KEEP hex, cell",
      }),
    });
    const pointGeohexText = await pointGeohexResponse.text();
    assert.equal(pointGeohexResponse.status, 200, pointGeohexText);
    const geohexCell = latLngToCell(0, 0, 3);
    assert.ok(pointGeohexText.includes(`"values":[[${BigInt(`0x${geohexCell}`).toString()},"${geohexCell}"]]`), pointGeohexText);

    const minimumGeohex = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL hex = ST_GEOHEX(location, 0) | EVAL cell = TO_STRING(hex) | KEEP cell",
    });
    assert.equal(minimumGeohex.status, 200, JSON.stringify(minimumGeohex.body));
    assert.equal(minimumGeohex.body.values[0][0], latLngToCell(0, 0, 0));

    const shapeGrids = await request(baseUrl, "/_query", "POST", {
      query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL tiles = ST_GEOTILE(area, 3), hashes = ST_GEOHASH(area, 1), hexes = ST_GEOHEX(area, 2) | EVAL tile_text = TO_STRING(tiles), hash_text = TO_STRING(hashes), hex_text = TO_STRING(hexes) | KEEP tile_text, hash_text, hex_text",
    });
    assert.equal(shapeGrids.status, 200, JSON.stringify(shapeGrids.body));
    assert.deepEqual(shapeGrids.body.columns.map((column) => column.type), ["keyword", "keyword", "keyword"]);
    assert.deepEqual(shapeGrids.body.values[0][0], ["3/3/3", "3/3/4", "3/4/3", "3/4/4"]);
    assert.deepEqual(shapeGrids.body.values[0][1], ["7", "e", "k", "s"]);
    assert.equal(shapeGrids.body.values[0][2].length, 11);

    for (const format of ["csv", "txt"]) {
      const formatted = await fetch(`${baseUrl}/_query?format=${format}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          query: "FROM spatial-grid-events | WHERE sequence == 1 | EVAL hashes = ST_GEOHASH(area, 1) | KEEP hashes",
        }),
      });
      const formattedText = await formatted.text();
      assert.equal(formatted.status, 200, formattedText);
      assert.match(formattedText, /\[[0-9,]+\]/);
    }

    const cappedResponse = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "FROM spatial-grid-events | WHERE sequence == 2 | EVAL tiles = ST_GEOTILE(area, 8) | KEEP tiles",
      }),
    });
    const cappedBody = await cappedResponse.json();
    assert.equal(cappedResponse.status, 200, JSON.stringify(cappedBody));
    assert.equal(cappedBody.values[0][0].length, 10_000);
    assert.match(cappedResponse.headers.get("warning") ?? "", /ST_GEOTILE generated more than 10000 grid cells/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
