import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { geohashLevelsForPrecision } from "../dist/core/geo.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function jsonRequest(baseUrl, path, { method = "GET", body } = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: body === undefined ? {} : { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : undefined };
}

test("geo completion precision converts distances to geohash levels", () => {
  assert.equal(geohashLevelsForPrecision(6), 6);
  assert.equal(geohashLevelsForPrecision("10km"), 5);
  assert.equal(geohashLevelsForPrecision("5m"), 10);
  assert.throws(() => geohashLevelsForPrecision("1cm"), /supported geohash precision range/u);
});

test("completion suggester category and geo contexts filter and boost suggestions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-completion-contexts-"));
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
    const created = await jsonRequest(baseUrl, "/context-suggestions", {
      method: "PUT",
      body: {
        mappings: {
          properties: {
            suggestion: {
              type: "completion",
              contexts: [
                { name: "kind", type: "category", path: "kind" },
                { name: "location", type: "geo", path: "location", precision: 6 },
              ],
            },
            kind: { type: "keyword" },
            location: { type: "geo_point" },
          },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const documents = [
      {
        suggestion: [{ input: "Cafe Luna", weight: 2, contexts: { kind: ["cafe"] } }],
        kind: "restaurant",
        location: { lat: 43.66248, lon: -79.38633 },
      },
      {
        suggestion: { input: "Cafe Bell", weight: 5, contexts: { kind: ["restaurant"] } },
        kind: "restaurant",
        location: { lat: 40.7128, lon: -74.006 },
      },
      {
        suggestion: "Cafe Books",
        kind: "bookshop",
        location: { lat: 43.66248, lon: -79.38633 },
      },
      {
        suggestion: { input: "Apricot Pie", weight: 3, contexts: { kind: ["cafe"] } },
        kind: "cafe",
        location: { lat: 43.66248, lon: -79.38633 },
      },
    ];
    for (let index = 0; index < documents.length; index += 1) {
      const indexed = await jsonRequest(baseUrl, `/context-suggestions/_doc/${index + 1}?refresh=true`, {
        method: "PUT",
        body: documents[index],
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const category = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: { suggest: { cafe: { prefix: "cafe", completion: { field: "suggestion", contexts: { kind: ["cafe"] } } } } },
    });
    assert.equal(category.status, 200, JSON.stringify(category.body));
    assert.deepEqual(category.body.suggest.cafe[0].options.map(({ text, _id, _score }) => ({ text, _id, _score })), [
      { text: "Cafe Luna", _id: "1", _score: 2 },
    ]);

    const fuzzy = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          fuzzy_cafe: {
            prefix: "cafe lna",
            completion: {
              field: "suggestion",
              fuzzy: { fuzziness: 1, transpositions: true },
              contexts: { kind: ["cafe"] },
            },
          },
        },
      },
    });
    assert.equal(fuzzy.status, 200, JSON.stringify(fuzzy.body));
    assert.deepEqual(fuzzy.body.suggest.fuzzy_cafe[0].options.map(({ text, _id }) => ({ text, _id })), [
      { text: "Cafe Luna", _id: "1" },
    ]);

    const regexp = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          cafe_regexp: {
            regex: "cafe.*",
            completion: {
              field: "suggestion",
              regex: { flags: "ALL", max_determinized_states: 100 },
              contexts: { kind: ["cafe"] },
            },
          },
        },
      },
    });
    assert.equal(regexp.status, 200, JSON.stringify(regexp.body));
    assert.deepEqual(regexp.body.suggest.cafe_regexp[0].options.map(({ text, _id }) => ({ text, _id })), [
      { text: "Cafe Luna", _id: "1" },
    ]);

    const intersected = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          cafe_intersection: {
            regex: "cafe.*&.*luna",
            completion: {
              field: "suggestion",
              regex: { flags: "INTERSECTION" },
              contexts: { kind: ["cafe"] },
            },
          },
        },
      },
    });
    assert.equal(intersected.status, 200, JSON.stringify(intersected.body));
    assert.deepEqual(intersected.body.suggest.cafe_intersection[0].options.map(({ _id }) => _id), ["1"]);

    const complemented = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          cafe_complement: {
            regex: ".+&~(a.*)",
            completion: {
              field: "suggestion",
              regex: { flags: "COMPLEMENT|INTERSECTION" },
              contexts: { kind: ["cafe"] },
            },
          },
        },
      },
    });
    assert.equal(complemented.status, 200, JSON.stringify(complemented.body));
    assert.deepEqual(complemented.body.suggest.cafe_complement[0].options.map(({ _id }) => _id), ["1"]);
    assert.ok(!complemented.body.suggest.cafe_complement[0].options.some(({ _id }) => _id === "4"));

    const quotedRegexp = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          quoted_cafe: {
            regex: String.fromCharCode(34) + "cafe luna" + String.fromCharCode(34),
            completion: {
              field: "suggestion",
              contexts: { kind: ["cafe"] },
            },
          },
        },
      },
    });
    assert.equal(quotedRegexp.status, 200, JSON.stringify(quotedRegexp.body));
    assert.deepEqual(quotedRegexp.body.suggest.quoted_cafe[0].options.map(({ _id }) => _id), ["1"]);

    const invalidRegexp = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          invalid_regexp: {
            regex: "cafe[",
            completion: { field: "suggestion" },
          },
        },
      },
    });
    assert.equal(invalidRegexp.status, 400);

    const conflictingQueries = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          conflict: {
            regex: "cafe.*",
            completion: { field: "suggestion", fuzzy: true },
          },
        },
      },
    });
    assert.equal(conflictingQueries.status, 400);

    const boosted = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          restaurant: {
            prefix: "cafe",
            completion: { field: "suggestion", contexts: { kind: [{ context: "restaurant", boost: 3 }] } },
          },
        },
      },
    });
    assert.equal(boosted.status, 200, JSON.stringify(boosted.body));
    assert.deepEqual(boosted.body.suggest.restaurant[0].options.map(({ _id, _score }) => ({ _id, _score })), [
      { _id: "2", _score: 15 },
      { _id: "1", _score: 6 },
    ]);

    const geo = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          near_toronto: {
            prefix: "cafe",
            completion: {
              field: "suggestion",
              contexts: { location: { context: [-79.38633, 43.66248], precision: 6, neighbours: false } },
            },
          },
        },
      },
    });
    assert.equal(geo.status, 200, JSON.stringify(geo.body));
    assert.deepEqual(geo.body.suggest.near_toronto[0].options.map(({ _id }) => _id), ["1", "3"]);

    const coarseGeo = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          broad_area: {
            prefix: "cafe",
            completion: {
              field: "suggestion",
              contexts: { location: { context: { lat: 43.66248, lon: -79.38633 }, precision: 1, neighbours: false } },
            },
          },
        },
      },
    });
    assert.equal(coarseGeo.status, 200, JSON.stringify(coarseGeo.body));
    assert.deepEqual(coarseGeo.body.suggest.broad_area[0].options.map(({ _id }) => _id).sort(), ["1", "2", "3"]);

    const disjunction = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          category_or_geo: {
            prefix: "cafe",
            completion: {
              field: "suggestion",
              contexts: {
                kind: ["cafe"],
                location: { context: { lat: 40.7128, lon: -74.006 }, precision: 6, neighbours: false },
              },
            },
          },
        },
      },
    });
    assert.equal(disjunction.status, 200, JSON.stringify(disjunction.body));
    assert.deepEqual(disjunction.body.suggest.category_or_geo[0].options.map(({ _id }) => _id), ["2", "1"]);

    const missingContext = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: { suggest: { missing: { prefix: "cafe", completion: { field: "suggestion" } } } },
    });
    assert.equal(missingContext.status, 400);

    const unknownContext = await jsonRequest(baseUrl, "/context-suggestions/_search", {
      method: "POST",
      body: { suggest: { unknown: { prefix: "cafe", completion: { field: "suggestion", contexts: { genre: ["cafe"] } } } } },
    });
    assert.equal(unknownContext.status, 400);

    const invalidMapping = await jsonRequest(baseUrl, "/invalid-contexts", {
      method: "PUT",
      body: {
        mappings: {
          properties: {
            suggestion: {
              type: "completion",
              contexts: [
                { name: "kind", type: "category" },
                { name: "kind", type: "geo" },
              ],
            },
          },
        },
      },
    });
    assert.equal(invalidMapping.status, 400);

    const invalidDocument = await jsonRequest(baseUrl, "/context-suggestions/_doc/missing-context?refresh=true", {
      method: "PUT",
      body: { suggestion: "Cafe Missing", location: { lat: 43.66248, lon: -79.38633 } },
    });
    assert.equal(invalidDocument.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
