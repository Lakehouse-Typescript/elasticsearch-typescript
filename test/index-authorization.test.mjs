import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

test("resolved indices require read privileges and restricted grants filter documents", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "index-authorization-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: true, elasticPassword: "test-password", httpTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const basic = (name, password) => `Basic ${Buffer.from(`${name}:${password}`).toString("base64")}`;
    const admin = basic("elastic", "test-password");
    async function request(path, method, body, authorization = admin) {
      const response = await fetch(base + path, {
        method, headers: { authorization, "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json() };
    }
    for (const [name, role] of [
      ["reader", { indices: [{ names: ["visible"], privileges: ["read"] }] }],
      ["restricted", { indices: [{ names: ["visible"], privileges: ["read"], query: '{"term":{"group":"a"}}' }] }],
      ["observer", { cluster: ["monitor"], indices: [] }],
    ]) {
      assert.equal((await request(`/_security/role/${name}`, "PUT", role)).status, 200);
      assert.equal((await request(`/_security/user/${name}`, "PUT", { password: "test-password", roles: [name] })).status, 200);
    }
    for (const index of ["visible", "private"]) {
      assert.equal((await request(`/${index}`, "PUT", {})).status, 200);
      assert.equal((await request(`/${index}/_doc/1?refresh=true`, "PUT", { group: "a" })).status, 201);
    }
    const reader = basic("reader", "test-password");
    assert.equal((await request("/visible/_search", "GET", undefined, reader)).status, 200);
    assert.equal((await request("/_all/_search", "GET", undefined, reader)).status, 403);
    assert.equal((await request("/visible,private/_search", "GET", undefined, reader)).status, 403);
    const restricted = await request("/visible/_search", "GET", undefined, basic("restricted", "test-password"));
    assert.equal(restricted.status, 200);
    assert.equal(restricted.body.hits.total.value, 1);
    assert.equal((await request("/_all/_search", "GET", undefined, basic("observer", "test-password"))).status, 403);
    assert.equal((await request("/_query", "POST", { query: "FROM private | LIMIT 1" }, reader)).status, 403);
    assert.equal((await request("/_fleet/_fleet_msearch", "POST", { searches: [{ header: {}, body: {} }] }, reader)).status, 403);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("document, field and alias restrictions apply across reads", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "index-read-policy-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: true, elasticPassword: "test-password", httpTls: false,
  });
  const basic = (name) => `Basic ${Buffer.from(`${name}:test-password`).toString("base64")}`;
  const request = async (path, method, body, user = "elastic") => {
    const response = await fetch(`http://127.0.0.1:${server.address().port}${path}`, {
      method, headers: { authorization: basic(user), "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: await response.json() };
  };
  try {
    assert.equal((await request("/records", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      aliases: { "red-view": { filter: { term: { tenant: "red" } } } },
      mappings: { properties: {
        tenant: { type: "keyword" }, name: { type: "keyword" },
        profile: { properties: { city: { type: "keyword" }, secret: { type: "keyword" } } },
      } },
    })).status, 200);
    for (const [id, tenant] of [["a", "red"], ["b", "blue"]]) {
      assert.equal((await request(`/records/_doc/${id}`, "PUT", {
        tenant, name: id, profile: { city: "Berlin", secret: `secret-${id}` },
      })).status, 201);
    }
    const roles = {
      limited: { cluster: ["manage_own_api_key"], indices: [{ names: ["records"], privileges: ["read"],
        query: { term: { tenant: "red" } },
        field_security: { grant: ["name", "profile.*"], except: ["profile.secret"] },
      }] },
      alias: { indices: [{ names: ["red-view"], privileges: ["read"] }] },
      union: { indices: [
        { names: ["records"], privileges: ["read"], query: { term: { tenant: "red" } }, field_security: { grant: ["name"] } },
        { names: ["records"], privileges: ["read"], query: { term: { tenant: "blue" } }, field_security: { grant: ["profile.city"] } },
      ] },
      invalid: { indices: [{ names: ["records"], privileges: ["read"], query: { unsupported: {} } }] },
    };
    for (const [name, role] of Object.entries(roles)) {
      assert.equal((await request(`/_security/role/${name}`, "PUT", role)).status, 200);
      assert.equal((await request(`/_security/user/${name}`, "PUT", { password: "test-password", roles: [name] })).status, 200);
    }
    const search = await request("/records/_search", "POST", {
      query: { match_all: {} }, aggs: { names: { terms: { field: "name" } }, secrets: { terms: { field: "profile.secret" } } },
    }, "limited");
    assert.equal(search.status, 200, JSON.stringify(search.body));
    assert.equal(search.body.hits.total.value, 1);
    assert.deepEqual(search.body.hits.hits[0]._source, { name: "a", profile: { city: "Berlin" } });
    assert.deepEqual(search.body.aggregations.secrets.buckets, []);
    assert.equal((await request("/records/_count", "POST", { query: { term: { "profile.secret": "secret-a" } } }, "limited")).body.count, 0);
    assert.equal((await request("/records/_count", "GET", undefined, "limited")).body.count, 1);
    assert.equal((await request("/records/_doc/b", "GET", undefined, "limited")).status, 404);
    assert.deepEqual((await request("/records/_doc/a", "GET", undefined, "limited")).body._source,
      { name: "a", profile: { city: "Berlin" } });
    const terms = await request("/records/_terms_enum", "POST", { field: "profile.secret" }, "limited");
    assert.equal(terms.status, 200);
    assert.deepEqual(terms.body.terms, []);
    assert.equal((await request("/red-view/_count", "GET", undefined, "alias")).body.count, 1);
    assert.equal((await request("/red-view/_doc/b", "GET", undefined, "alias")).status, 404);
    assert.equal((await request("/records/_search", "GET", undefined, "alias")).status, 403);
    const union = await request("/records/_search", "GET", undefined, "union");
    assert.equal(union.body.hits.total.value, 2);
    assert.deepEqual(union.body.hits.hits[0]._source, { name: "a", profile: { city: "Berlin" } });
    assert.equal((await request("/records/_search", "GET", undefined, "invalid")).status, 403);
    const esql = await request("/_query", "POST", { query: "FROM records | KEEP name" }, "limited");
    assert.equal(esql.status, 200, JSON.stringify(esql.body));
    assert.deepEqual(esql.body.values, [["a"]]);
    const sql = await request("/_sql", "POST", { query: 'SELECT name FROM "records"' }, "limited");
    assert.equal(sql.status, 200, JSON.stringify(sql.body));
    assert.deepEqual(sql.body.rows, [["a"]]);
    const mappings = await request("/records/_mapping", "GET", undefined, "limited");
    assert.equal(mappings.status, 200);
    assert.equal(mappings.body.records.mappings.properties.tenant, undefined);
    assert.equal(mappings.body.records.mappings.properties.profile.properties.secret, undefined);
    const star = await request("/_sql", "POST", { query: 'SELECT * FROM "records"' }, "limited");
    assert.equal(star.status, 200);
    assert.deepEqual(star.body.columns.map((column) => column.name).sort(), ["name", "profile.city"]);
    const key = await request("/_security/api_key", "POST", {
      name: "blue", role_descriptors: { blue: { indices: [{ names: ["records"], privileges: ["read"],
        query: { term: { tenant: "blue" } },
      }] } },
    }, "limited");
    assert.equal(key.status, 200, JSON.stringify(key.body));
    const keyCount = await fetch(`http://127.0.0.1:${server.address().port}/records/_count`, {
      headers: { authorization: `ApiKey ${key.body.encoded}` },
    });
    assert.equal(keyCount.status, 200);
    assert.equal((await keyCount.json()).count, 0);
    const pit = await request("/records/_pit?keep_alive=1m", "POST", undefined, "limited");
    assert.equal(pit.status, 200);
    const pitSearch = await request("/_search", "POST", { pit: { id: pit.body.id } }, "limited");
    assert.equal(pitSearch.body.hits.total.value, 1);
    assert.equal((await request("/_search", "POST", { pit: { id: pit.body.id } }, "union")).status, 403);
    const scroll = await request("/records/_search?scroll=1m", "POST", { size: 1 }, "limited");
    assert.equal(scroll.status, 200);
    assert.equal((await request("/_search/scroll", "POST", { scroll_id: scroll.body._scroll_id }, "union")).status, 403);
    assert.equal((await request("/_search/scroll", "DELETE", { scroll_id: scroll.body._scroll_id }, "union")).status, 403);
    assert.equal((await request("/_search/scroll", "DELETE", { scroll_id: scroll.body._scroll_id }, "limited")).status, 200);
    assert.equal((await request("/_pit", "DELETE", { id: pit.body.id }, "limited")).status, 200);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
