import assert from "node:assert/strict";
import { copyFile, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { geoIpData, geoIpOutputFields } from "../dist/core/geoip.js";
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
  return { status: response.status, warning: response.headers.get("warning"), body: await response.json() };
}

async function startServer(t, { cityDatabase = false } = {}) {
  const rootPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-ip-location-"));
  const configPath = join(rootPath, "config");
  if (cityDatabase) {
    const geoIpDirectory = join(configPath, "ingest-geoip");
    await mkdir(geoIpDirectory, { recursive: true });
    await copyFile(new URL("./fixtures/GeoIP2-City-Test.mmdb", import.meta.url), join(geoIpDirectory, "GeoLite2-City.mmdb"));
  }
  const server = await listenElasticsearchServer({
    dataPath: join(rootPath, "data"),
    configPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await close(server);
    await rm(rootPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const setting = await fetch(`${baseUrl}/_cluster/settings`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ transient: { "ingest.geoip.downloader.enabled": false } }),
  });
  assert.equal(setting.status, 200, await setting.text());
  return baseUrl;
}

test("ES|QL IP_LOCATION creates default typed columns and marks an unavailable database", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW ip = "203.0.113.10"
    | IP_LOCATION geo = ip
    | KEEP geo.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "geo.country_iso_code", type: "keyword" },
    { name: "geo.country_name", type: "keyword" },
    { name: "geo.continent_name", type: "keyword" },
    { name: "geo.region_iso_code", type: "keyword" },
    { name: "geo.region_name", type: "keyword" },
    { name: "geo.city_name", type: "keyword" },
    { name: "geo.location", type: "geo_point" },
  ]);
  assert.deepEqual(result.body.values, [[
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    "_ip_location_database_unavailable_GeoLite2-City.mmdb",
    null,
  ]]);
  assert.ok(result.warning);
  assert.match(result.warning, /IP_LOCATION.*GeoLite2-City\.mmdb.*not available/);
});

test("ES|QL IP_LOCATION looks up locations from a local MMDB database", async (t) => {
  const baseUrl = await startServer(t, { cityDatabase: true });
  const result = await query(baseUrl, `ROW ip = "81.2.69.160"
    | IP_LOCATION geo = ip
    | KEEP geo.*`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "geo.country_iso_code", type: "keyword" },
    { name: "geo.country_name", type: "keyword" },
    { name: "geo.continent_name", type: "keyword" },
    { name: "geo.region_iso_code", type: "keyword" },
    { name: "geo.region_name", type: "keyword" },
    { name: "geo.city_name", type: "keyword" },
    { name: "geo.location", type: "geo_point" },
  ]);
  assert.deepEqual(result.body.values, [[
    "GB",
    "United Kingdom",
    "Europe",
    "GB-ENG",
    "England",
    "London",
    { lat: 51.5142, lon: -0.0931 },
  ]]);
  assert.equal(result.warning, null);
});

test("ES|QL IP_LOCATION honors selected properties, database variants, and first_only", async (t) => {
  const baseUrl = await startServer(t);
  const selected = await query(baseUrl, `ROW ip = "203.0.113.10"
    | IP_LOCATION geo = ip WITH { database_file: "GeoLite2-Country.mmdb", properties: ["COUNTRY_NAME", "country_iso_code"] }
    | KEEP geo.*`);

  assert.equal(selected.status, 200, JSON.stringify(selected.body));
  assert.deepEqual(selected.body.columns, [
    { name: "geo.country_name", type: "keyword" },
    { name: "geo.country_iso_code", type: "keyword" },
  ]);

  const typedIp = await query(baseUrl, `ROW ip = TO_IP("203.0.113.10")
    | IP_LOCATION geo = ip WITH { properties: ["country_iso_code"] }
    | KEEP geo.country_iso_code`);
  assert.equal(typedIp.status, 200, JSON.stringify(typedIp.body));
  assert.deepEqual(typedIp.body.values, [["_ip_location_database_unavailable_GeoLite2-City.mmdb"]]);

  const firstOnly = await query(baseUrl, `ROW ips = ["203.0.113.10", "198.51.100.5"]
    | IP_LOCATION geo = ips WITH { properties: ["country_iso_code"] }
    | KEEP geo.country_iso_code`);
  assert.equal(firstOnly.status, 200, JSON.stringify(firstOnly.body));
  assert.deepEqual(firstOnly.body.values, [["_ip_location_database_unavailable_GeoLite2-City.mmdb"]]);
  assert.match(firstOnly.warning, /database.*not available/);

  const rejectMany = await query(baseUrl, `ROW ips = ["203.0.113.10", "198.51.100.5"]
    | IP_LOCATION geo = ips WITH { first_only: false, properties: ["country_iso_code"] }
    | KEEP geo.country_iso_code`);
  assert.equal(rejectMany.status, 200, JSON.stringify(rejectMany.body));
  assert.deepEqual(rejectMany.body.values, [[null]]);
  assert.match(rejectMany.warning, /This command doesn't support multi-value input/);
});

test("ES|QL IP_LOCATION returns nulls for null and unmatched inputs", async (t) => {
  const baseUrl = await startServer(t);
  const result = await query(baseUrl, `ROW missing = NULL
    | IP_LOCATION geo = missing WITH { properties: ["country_name"] }
    | KEEP geo.country_name`);

  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [{ name: "geo.country_name", type: "keyword" }]);
  assert.deepEqual(result.body.values, [[null]]);
  assert.equal(result.warning, null);
});

test("ES|QL IP_LOCATION validates input type, options, properties, and database names", async (t) => {
  const baseUrl = await startServer(t);
  const wrongType = await query(baseUrl, "ROW value = 42 | IP_LOCATION geo = value");
  assert.equal(wrongType.status, 400);
  assert.match(JSON.stringify(wrongType.body), /Input for IP_LOCATION must be of type \[string\] or \[ip\] but is \[long\]/);

  const invalidSyntax = await query(baseUrl, "ROW value = \"203.0.113.10\" | IP_LOCATION value");
  assert.equal(invalidSyntax.status, 400);
  assert.match(JSON.stringify(invalidSyntax.body), /IP_LOCATION requires \[prefix = expression\]/);

  const invalidOption = await query(baseUrl, "ROW ip = \"203.0.113.10\" | IP_LOCATION geo = ip WITH { unknown: true }");
  assert.equal(invalidOption.status, 400);
  assert.match(JSON.stringify(invalidOption.body), /expected one of \[database_file, first_only, properties\]/);

  const invalidProperty = await query(baseUrl, "ROW ip = \"203.0.113.10\" | IP_LOCATION geo = ip WITH { properties: [\"not_a_property\"] }");
  assert.equal(invalidProperty.status, 400);
  assert.match(JSON.stringify(invalidProperty.body), /illegal property value \[not_a_property\]/);

  const unknownDatabase = await query(baseUrl, "ROW ip = \"203.0.113.10\" | IP_LOCATION geo = ip WITH { database_file: \"unknown.mmdb\" }");
  assert.equal(unknownDatabase.status, 400);
  assert.match(JSON.stringify(unknownDatabase.body), /IP location database \[unknown\.mmdb\] is not recognized/);
});

test("GeoIP property conversion preserves Elasticsearch types and values", () => {
  assert.deepEqual(geoIpOutputFields("GeoLite2-City"), [
    { name: "country_iso_code", type: "keyword" },
    { name: "country_name", type: "keyword" },
    { name: "continent_name", type: "keyword" },
    { name: "region_iso_code", type: "keyword" },
    { name: "region_name", type: "keyword" },
    { name: "city_name", type: "keyword" },
    { name: "location", type: "geo_point" },
  ]);
  assert.deepEqual(geoIpOutputFields("ipinfo-plus", ["asn", "isp", "mobile"]), [
    { name: "asn", type: "long" },
    { name: "isp", type: "keyword" },
    { name: "mobile", type: "boolean" },
  ]);
  assert.deepEqual(geoIpData("ip_location", "GeoLite2-City", {
    country: { iso_code: "US", names: { en: "United States" } },
    continent: { code: "NA", names: { en: "North America" } },
    subdivisions: [{ iso_code: "CA", names: { en: "California" } }],
    city: { names: { en: "Los Angeles" } },
    location: { latitude: 34.05, longitude: -118.25 },
  }, "203.0.113.10", ["country_iso_code", "city_name", "location"]), {
    country_iso_code: "US",
    city_name: "Los Angeles",
    location: { lat: 34.05, lon: -118.25 },
  });
});
