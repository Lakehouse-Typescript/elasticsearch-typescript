import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { encodeEsqlSpatialGridPoint, stringifyEsqlSpatialGrid } from "../dist/core/esql-spatial-grid.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function query(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL geo-grid conversions parse identifiers and preserve encoded values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-grid-conversions-"));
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
    const hashLong = encodeEsqlSpatialGridPoint({ lon: 0, lat: 0 }, "geohash", 4);
    const hashFromLong = stringifyEsqlSpatialGrid(hashLong, "geohash");
    const converted = await query(baseUrl, `ROW hash_text = "u3bu", tile_text = "4/8/5", hex_text = "841f059ffffffff",
      invalid_hash = "not-a-hash!", invalid_tile = "4/16/5", hash_values = ["u3bu", "u4pr"],
      hash_long = ${hashLong}, tile_long = 0, missing_value = NULL
      | EVAL hash = TO_GEOHASH(hash_text), hash_cast = hash_text::geohash,
        tile = TO_GEOTILE(tile_text), tile_cast = tile_text::geotile,
        hex = TO_GEOHEX(hex_text), hex_cast = hex_text::geohex,
        hex_from_long = TO_GEOHEX(TO_LONG(hex)), hex_cast_from_long = TO_LONG(hex)::geohex,
        invalid_hash_value = TO_GEOHASH(invalid_hash), invalid_tile_value = TO_GEOTILE(invalid_tile),
        hashes = TO_GEOHASH(hash_values), hash_from_long = TO_GEOHASH(hash_long),
        tile_from_long = TO_GEOTILE(tile_long), missing_hash = TO_GEOHASH(missing_value)
      | EVAL hash_string = TO_STRING(hash), hash_cast_string = TO_STRING(hash_cast),
        tile_string = TO_STRING(tile), tile_cast_string = TO_STRING(tile_cast),
        hex_string = TO_STRING(hex), hex_cast_string = TO_STRING(hex_cast),
        hex_long_string = TO_STRING(hex_from_long), hex_long_cast_string = TO_STRING(hex_cast_from_long),
        invalid_hash_string = TO_STRING(invalid_hash_value), invalid_tile_string = TO_STRING(invalid_tile_value),
        hash_list_strings = TO_STRING(hashes), hash_long_string = TO_STRING(hash_from_long),
        tile_long_string = TO_STRING(tile_from_long), missing_hash_string = TO_STRING(missing_hash)`);
    assert.equal(converted.status, 200, JSON.stringify(converted.body));

    const types = Object.fromEntries(converted.body.columns.map(({ name, type }) => [name, type]));
    for (const name of ["hash", "hash_cast", "invalid_hash_value", "hashes", "hash_from_long", "missing_hash"]) {
      assert.equal(types[name], "geohash", `${name} should have geohash type`);
    }
    for (const name of ["tile", "tile_cast", "invalid_tile_value", "tile_from_long"]) {
      assert.equal(types[name], "geotile", `${name} should have geotile type`);
    }
    for (const name of ["hex", "hex_cast", "hex_from_long", "hex_cast_from_long"]) {
      assert.equal(types[name], "geohex", `${name} should have geohex type`);
    }

    const row = Object.fromEntries(converted.body.columns.map(({ name }, index) => [name, converted.body.values[0][index]]));
    assert.equal(row.hash_string, "u3bu");
    assert.equal(row.hash_cast_string, "u3bu");
    assert.equal(row.tile_string, "4/8/5");
    assert.equal(row.tile_cast_string, "4/8/5");
    assert.equal(row.hex_string, "841f059ffffffff");
    assert.equal(row.hex_cast_string, "841f059ffffffff");
    assert.equal(row.hex_long_string, "841f059ffffffff");
    assert.equal(row.hex_long_cast_string, "841f059ffffffff");
    assert.equal(row.invalid_hash_string, null);
    assert.equal(row.invalid_tile_string, null);
    assert.deepEqual(row.hash_list_strings, ["u3bu", "u4pr"]);
    assert.equal(row.hash_long_string, hashFromLong);
    assert.equal(row.tile_long_string, "0/0/0");
    assert.equal(row.missing_hash_string, null);

    for (const invalidQuery of [
      "ROW value = TO_GEOHASH()",
      "ROW value = TO_GEOHEX(1, 2)",
      "ROW flag = true | EVAL value = TO_GEOTILE(flag)",
      "ROW flag = true | EVAL value = flag::geohex",
    ]) {
      const invalid = await query(baseUrl, invalidQuery);
      assert.equal(invalid.status, 400, `${invalidQuery}: ${JSON.stringify(invalid.body)}`);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
