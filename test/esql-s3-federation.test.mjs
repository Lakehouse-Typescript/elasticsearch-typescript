import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { createServer as createHttpServer } from "node:http";
import { gzipSync, zstdCompressSync } from "node:zlib";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { writeParquet } from "parquet-typescript";

import { listenElasticsearchServer } from "../dist/index.js";
import { readEsqlS3Dataset } from "../dist/core/esql-federation.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function startElasticsearch(dataPath, esqlExternalAllowedEndpointHosts, configPath) {
  return listenElasticsearchServer({
    dataPath,
    ...(configPath === undefined ? {} : { configPath }),
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
    esqlExternalAllowedEndpointHosts,
  });
}

async function putJson(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function query(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, body: await response.json() };
}

async function queryWithHeaders(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, headers: response.headers, body: await response.json() };
}

function awsEncode(value) {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function verifyS3Signature(url, headers, method = "GET") {
  const authorization = headers.authorization;
  if (typeof authorization !== "string") return false;
  const credential = /Credential=([^/]+)\/(\d{8})\/([^/]+)\/s3\/aws4_request/.exec(authorization);
  const signedHeaderMatch = /SignedHeaders=([^,]+)/.exec(authorization);
  const signatureMatch = /Signature=([0-9a-f]+)/.exec(authorization);
  if (!credential || !signedHeaderMatch || !signatureMatch || credential[1] !== "TESTACCESS") return false;
  const signedHeaders = signedHeaderMatch[1].split(";");
  const canonicalHeaders = signedHeaders.map((name) => `${name}:${name === "host" ? headers.host : String(headers[name])}\n`).join("");
  const canonicalQuery = [...url.searchParams.entries()]
    .map(([key, value]) => [awsEncode(key), awsEncode(value)])
    .sort(([leftKey, leftValue], [rightKey, rightValue]) => leftKey < rightKey ? -1 : leftKey > rightKey ? 1 : leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0)
    .map(([key, value]) => `${key}=${value}`)
    .join("&");
  const canonicalPath = url.pathname.split("/").map((segment) => awsEncode(decodeURIComponent(segment))).join("/") || "/";
  const payloadHash = String(headers["x-amz-content-sha256"]);
  const canonicalRequest = [method, canonicalPath, canonicalQuery, canonicalHeaders, signedHeaders.join(";"), payloadHash].join("\n");
  const dateTime = String(headers["x-amz-date"]);
  const scope = `${credential[2]}/${credential[3]}/s3/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", dateTime, scope, createHash("sha256").update(canonicalRequest).digest("hex")].join("\n");
  const hmac = (key, value) => createHmac("sha256", key).update(value).digest();
  const signingKey = hmac(hmac(hmac(hmac("AWS4test-secret-value", credential[2]), credential[3]), "s3"), "aws4_request");
  const expected = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  return expected === signatureMatch[1] && headers["x-amz-security-token"] === "test-session-token";
}

function openS3Mock(extraRecords = []) {
  const parquet = writeParquet([
    { name: "service", type: "string" },
    { name: "status", type: "int" },
  ], [
    { service: "api", status: 503 },
    { service: "web", status: 200 },
  ], { compression: "snappy" });
  const records = [
    ...extraRecords,
    { key: "logs/one.ndjson.gz", bytes: gzipSync('{"service":"api","status":503}\n{"service":"web","status":200}\n') },
    { key: "logs/two.ndjson.gz", bytes: gzipSync('{"service":"worker","status":201}\n') },
    { key: "logs/service.csv.gz", bytes: gzipSync("service,status\napi,503\nweb,200\n") },
    { key: "logs/service.tsv.zst", bytes: zstdCompressSync("service\tstatus\nworker\t201\n") },
    { key: "logs/service.parquet", bytes: parquet },
    { key: "logs/_metadata.ndjson.gz", bytes: gzipSync('{"service":"metadata","status":0}\n') },
    { key: "advanced/dates.csv", bytes: Buffer.from("event_time,event\n31/12/2024 23:59:59,year_end\n01/01/2025 00:00:00,new_year\n") },
    { key: "advanced/impossible-date.csv", bytes: Buffer.from("event_time,event\n2024-02-30T10:00:00Z,impossible\n2024-02-29T10:00:00Z,leap\n") },
    { key: "advanced/impossible-date.tsv", bytes: Buffer.from("event_time\tevent\n2024-02-30T10:00:00Z\timpossible\n") },
    { key: "advanced/date-controls.csv", bytes: Buffer.from("event_time,event\n2024-02-29T10:00:00Z,leap\n2024-06-01T24:00:00Z,end_of_day\n") },
    { key: "advanced/special-doubles.csv", bytes: Buffer.from("code,qty\nNaN,1\nInfinity,2\n-Infinity,3\n") },
    { key: "advanced/radix-values.csv", bytes: Buffer.from("id,code\n1,0x10\n2,0b11\n3,0o10\n") },
    { key: "advanced/radix-values.tsv", bytes: Buffer.from("id\tcode\n1\t0x10\n2\t0b11\n3\t0o10\n") },
    { key: "advanced/decimal-values.csv", bytes: Buffer.from("id,value\n1,+5\n2,.5\n3,1.\n4,1e3\n") },
    { key: "advanced/declared-double.csv", bytes: Buffer.from("id,value\n1,0x10\n2,1.5\n3,0b11\n4,0o10\n5,2.5\n6,10D\n7,٣\n") },
    { key: "advanced/late-fraction.csv", bytes: Buffer.from("id,value\n1,10\n2,20\n3,1.9\n") },
    { key: "advanced/metadata.csv", bytes: Buffer.from("id,name\n1,User03\n2,User06\n3,User07\n") },
    { key: "advanced/unknown-extension.data", bytes: Buffer.from("service,status\napi,204\n") },
    { key: "advanced/format-mismatch.tsv", bytes: Buffer.from("service\tstatus\nworker\t205\n") },
    { key: "advanced/tab-extension.tab", bytes: Buffer.from("service\tstatus\nworker\t206\n") },
    { key: "advanced/compressed.csv.gzip", bytes: gzipSync("service,status\napi,207\n") },
    { key: "advanced/parquet-alias.parq", bytes: parquet },
    { key: "advanced/raw-score.csv", bytes: Buffer.from("id,name,_score\n1,User03,7\n") },
    { key: "advanced/field-size.csv", bytes: Buffer.from("n,value\na,12345\n") },
    { key: "advanced/schema.csv", bytes: Buffer.from("left,right\none,1\n") },
    { key: "advanced/multi.csv", bytes: Buffer.from("name,tags\nrow,[red,blue]\n") },
    { key: "advanced/errors.csv", bytes: Buffer.from("status,service\n1,ok\n2,too,many\n3,after\n") },
    { key: "advanced/short-rows.csv", bytes: Buffer.from("// source note\nservice,status,detail\napi,200\nweb,201,ok\n") },
    { key: "advanced/short-rows-many.csv", bytes: Buffer.from(["service,status", ...Array.from({ length: 25 }, (_, index) => `row-${index + 1}`)].join("\n")) },
    { key: "advanced/short-rows-headerless.csv", bytes: Buffer.from("user03|1\nuser06\n") },
    { key: "advanced/conversions.csv", bytes: Buffer.from("status,service\n1,ok\nbad,invalid\n3,after\n") },
    { key: "advanced/core.csv", bytes: Buffer.from("# comment\npreamble text\n name ; status ; note \n User03 ; 1 ; ok \n User06 ; 2 ; NULL \n") },
    { key: "advanced/no-header.csv", bytes: Buffer.from("user03|1\nuser06|2\n") },
    { key: "advanced/escaped.csv", bytes: Buffer.from("name|status\nuser03\\|admin|1\nuser06|\\N\n") },
    { key: "advanced/plain-null-marker.csv", bytes: Buffer.from("id,note\n1,\\N\n2,plain\n") },
    { key: "advanced/escaped-quote.csv", bytes: Buffer.from('service,status\n"api,worker",1\n') },
    { key: "advanced/quoted.csv", bytes: Buffer.from('service,status\n"A\\"B",1\n') },
    { key: "advanced/literal-quotes.tsv", bytes: Buffer.from('service\tstatus\napi"x"\t1\nx"y"z\t2\n"starts\t3\n') },
    { key: "advanced/latin.csv", bytes: Buffer.from("v\ncaf\xe9\n", "latin1") },
    { key: "advanced/multiline.csv", bytes: Buffer.from('message,status\n"two\nlines",1\n') },
    { key: "advanced/empty.csv", bytes: Buffer.from("name,note\nuser03,\n") },
    { key: "advanced/samples/a.ndjson", bytes: Buffer.from('{"first":1}\n{"late":true}\n') },
    { key: "advanced/samples/b.ndjson", bytes: Buffer.from('{"second":2}\n') },
    { key: "advanced/partition/year=2024/month=3/data.ndjson", bytes: Buffer.from('{"service":"march"}\n') },
    { key: "advanced/partition/year=2024/month=4/data.ndjson", bytes: Buffer.from('{"service":"april"}\n') },
    { key: "advanced/reserved-partition/_index=alpha/data.csv", bytes: Buffer.from("service\napi\n") },
    { key: "advanced/reserved-partition/_index=beta/data.csv", bytes: Buffer.from("service\nweb\n") },
    { key: "advanced/reserved-template/alpha/2024/data.csv", bytes: Buffer.from("service\napi\n") },
    { key: "advanced/reserved-template/beta/2025/data.csv", bytes: Buffer.from("service\nweb\n") },
    { key: "advanced/partition-sampling/a=1/data.ndjson", bytes: Buffer.from('{"service":"alpha"}\n') },
    { key: "advanced/partition-sampling/b=2/data.ndjson", bytes: Buffer.from('{"service":"beta"}\n') },
    ...Array.from({ length: 999 }, (_, index) => ({
      key: `advanced/partition-sample-default/base=${String(index).padStart(4, "0")}/data.ndjson`,
      bytes: Buffer.from(`{\"n\":${index}}\n`),
    })),
    { key: "advanced/partition-sample-default/boundary=999/data.ndjson", bytes: Buffer.from('{"n":999}\n') },
    { key: "advanced/partition-sample-default/late=1000/data.ndjson", bytes: Buffer.from('{"n":1000}\n') },
    { key: "advanced/schemas/a.ndjson", bytes: Buffer.from('{"alpha":1,"shared":2}\n') },
    { key: "advanced/schemas/b.ndjson", bytes: Buffer.from('{"beta":true,"shared":3}\n') },
  ];
  let signedRequests = 0;
  let invalidSignatures = 0;
  let headRequests = 0;
  const server = createHttpServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    if (request.headers.authorization?.startsWith("AWS4-HMAC-SHA256 ")) {
      signedRequests += 1;
      if (!verifyS3Signature(url, request.headers, request.method)) invalidSignatures += 1;
    }
    if (url.pathname === "/logs-bucket" && url.searchParams.get("list-type") === "2") {
      const keys = records.filter((record) => record.key.startsWith(url.searchParams.get("prefix") ?? ""));
      response.writeHead(200, { "content-type": "application/xml" });
      response.end(`<ListBucketResult>${keys.map((record) => `<Contents><Key>${record.key}</Key><Size>${record.bytes.length}</Size><LastModified>2024-01-02T03:04:05.000Z</LastModified></Contents>`).join("")}<IsTruncated>false</IsTruncated></ListBucketResult>`);
      return;
    }
    const key = url.pathname.replace(/^\/logs-bucket\//, "");
    const record = records.find((entry) => entry.key === decodeURIComponent(key));
    if (!record) {
      response.writeHead(404, { "content-type": "application/xml" });
      response.end("<Error><Code>NoSuchKey</Code></Error>");
      return;
    }
    if (request.method === "HEAD") {
      headRequests += 1;
      response.writeHead(200, {
        "content-length": record.bytes.length,
        "last-modified": "Tue, 02 Jan 2024 03:04:05 GMT",
      });
      response.end();
      return;
    }
    response.writeHead(200, { "content-type": "application/octet-stream" });
    response.end(record.bytes);
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") return reject(new Error("S3 mock did not bind to a TCP port"));
      resolve({
        server,
        endpoint: `http://127.0.0.1:${address.port}`,
        port: address.port,
        getSignedRequests: () => signedRequests,
        getInvalidSignatures: () => invalidSignatures,
        getHeadRequests: () => headRequests,
      });
    });
  });
}

test("ES|QL reads compressed Parquet logical types, exact IDs and bounded rows from S3", async () => {
  const bytes = writeParquet([
    { name: "id", type: "long" },
    { name: "day", type: "date" },
    { name: "event", type: { type: "struct", fields: [
      { name: "at", type: "timestamptz" },
      { name: "precise", type: "timestamp_ns" },
    ] } },
    { name: "payload", type: "binary" },
    { name: "days", type: { type: "list", element: "date" } },
  ], [
    { id: 9007199254740993n, day: -1, event: { at: -1n, precise: -1000001n }, payload: Uint8Array.of(0, 255), days: [0, null, 1] },
    { id: 42n, day: null, event: { at: 1234567n, precise: 1234567890n }, payload: null, days: [] },
    { id: -9007199254740993n, day: 1, event: null, payload: null, days: null },
  ], { compression: "zstd", pageRowLimit: 1 });
  const s3 = await openS3Mock([{ key: "advanced/typed.parquet", bytes }]);
  try {
    const read = (limit, settings = {}) => readEsqlS3Dataset(
      "typed",
      { name: "typed", data_source: "s3", resource: "s3://logs-bucket/advanced/typed.parquet", settings },
      { name: "s3", type: "s3", settings: { endpoint: s3.endpoint, auth: "anonymous" } },
      [`127.0.0.1:${s3.port}`],
      limit,
    );
    const result = await read(2);
    assert.deepEqual(result.columns, [
      { name: "id", type: "long" },
      { name: "day", type: "date" },
      { name: "event.at", type: "date" },
      { name: "event.precise", type: "date" },
      { name: "payload", type: "keyword" },
      { name: "days", type: "date" },
    ]);
    assert.deepEqual(result.rows, [
      {
        id: 9007199254740993n, day: "1969-12-31T00:00:00.000Z",
        "event.at": "1969-12-31T23:59:59.999999Z", "event.precise": "1969-12-31T23:59:59.998999999Z",
        payload: "AP8=", days: ["1970-01-01T00:00:00.000Z", null, "1970-01-02T00:00:00.000Z"],
      },
      {
        id: 42, day: null, "event.at": "1970-01-01T00:00:01.234567Z",
        "event.precise": "1970-01-01T00:00:01.234567890Z", payload: null, days: [],
      },
    ]);
    await assert.rejects(read(1, { schema_max_fields: 5 }), /has \[6\] columns, exceeding \[schema_max_fields\] \[5\]/);
  } finally {
    await close(s3.server);
  }
});

test("ES|QL reads compressed NDJSON from an allowlisted S3 endpoint", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-"));
  const s3 = await openS3Mock();
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  await writeFile(join(configPath, "elasticsearch.yml"), `esql:\n  external:\n    allowed_endpoint_hosts:\n      - 127.0.0.1:${s3.port}\n`);
  let server = await startElasticsearch(dataPath, undefined, configPath);
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const dataSource = await putJson(baseUrl, "/_query/data_source/test_s3", {
      type: "s3",
      settings: {
        endpoint: s3.endpoint,
        auth: "static_credentials",
        access_key: "TESTACCESS",
        secret_key: "test-secret-value",
        session_token: "test-session-token",
      },
    });
    assert.equal(dataSource.status, 200, JSON.stringify(dataSource.body));
    const metadataDataset = await putJson(baseUrl, "/_query/dataset/file_metadata", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/advanced/metadata.csv",
      settings: { format: "csv" },
    });
    assert.equal(metadataDataset.status, 200, JSON.stringify(metadataDataset.body));
    const fileMetadata = await query(baseUrl,
      "FROM file_metadata METADATA _file.path, _file.name, _file.directory, _file.size, _file.modified, _file.record_ref "
      + "| SORT id | KEEP id, _file.path, _file.name, _file.directory, _file.size, _file.modified, _file.record_ref");
    assert.equal(fileMetadata.status, 200, JSON.stringify(fileMetadata.body));
    assert.deepEqual(fileMetadata.body.columns, [
      { name: "id", type: "integer" },
      { name: "_file.path", type: "keyword" },
      { name: "_file.name", type: "keyword" },
      { name: "_file.directory", type: "keyword" },
      { name: "_file.size", type: "long" },
      { name: "_file.modified", type: "datetime" },
      { name: "_file.record_ref", type: "long" },
    ]);
    assert.deepEqual(fileMetadata.body.values.map(([id]) => id), [1, 2, 3]);
    for (const [id, path, name, directory, size, modified, recordRef] of fileMetadata.body.values) {
      assert.equal(path, "s3://logs-bucket/advanced/metadata.csv");
      assert.equal(name, "metadata.csv");
      assert.equal(directory, "s3://logs-bucket/advanced");
      assert.equal(size, Buffer.byteLength("id,name\n1,User03\n2,User06\n3,User07\n"));
      assert.equal(new Date(modified).toISOString(), "2024-01-02T03:04:05.000Z");
      assert.equal(recordRef, id - 1);
    }
    assert.equal(s3.getHeadRequests(), 1);

    const standardMetadata = await query(baseUrl,
      "FROM file_metadata METADATA _index, _id, _version, _source, _ignored, _index_mode, _tsid, _size, _score "
      + "| SORT id | KEEP id, _index, _id, _version, _source, _ignored, _index_mode, _tsid, _size, _score");
    assert.equal(standardMetadata.status, 200, JSON.stringify(standardMetadata.body));
    assert.deepEqual(standardMetadata.body.columns, [
      { name: "id", type: "integer" },
      { name: "_index", type: "keyword" },
      { name: "_id", type: "keyword" },
      { name: "_version", type: "long" },
      { name: "_source", type: "_source" },
      { name: "_ignored", type: "keyword" },
      { name: "_index_mode", type: "keyword" },
      { name: "_tsid", type: "_tsid" },
      { name: "_size", type: "integer" },
      { name: "_score", type: "double" },
    ]);
    assert.deepEqual(standardMetadata.body.values, [
      [1, null, null, null, null, null, null, null, null, 0],
      [2, null, null, null, null, null, null, null, null, 0],
      [3, null, null, null, null, null, null, null, null, 0],
    ]);
    const runtimeScore = await query(baseUrl,
      'FROM file_metadata METADATA _score | WHERE MATCH(name, "User03") | KEEP id, _score');
    assert.equal(runtimeScore.status, 200, JSON.stringify(runtimeScore.body));
    assert.deepEqual(runtimeScore.body.values, [[1, 1]]);
    const boostedRuntimeScore = await query(baseUrl,
      'FROM file_metadata METADATA _score | WHERE MATCH(TO_TEXT(name), "User03", {"boost": 2.0}) | WHERE _score > 1.5 | KEEP id, _score');
    assert.equal(boostedRuntimeScore.status, 200, JSON.stringify(boostedRuntimeScore.body));
    assert.deepEqual(boostedRuntimeScore.body.values, [[1, 2]]);
    const phraseRuntimeScore = await query(baseUrl,
      'FROM file_metadata METADATA _score | WHERE MATCH_PHRASE(TO_TEXT(name), "user03") | KEEP id, _score');
    assert.equal(phraseRuntimeScore.status, 200, JSON.stringify(phraseRuntimeScore.body));
    assert.deepEqual(phraseRuntimeScore.body.values, [[1, 1]]);
    const orderedRuntimeScores = await query(baseUrl,
      'FROM file_metadata METADATA _score | WHERE MATCH(TO_TEXT(name), "User03") OR MATCH(TO_TEXT(name), "User06", {"boost": 2.0}) '
      + "| SORT _score DESC | LIMIT 10 | KEEP id, _score");
    assert.equal(orderedRuntimeScores.status, 200, JSON.stringify(orderedRuntimeScores.body));
    assert.deepEqual(orderedRuntimeScores.body.values, [[2, 2], [1, 1]]);
    const rawScoreDataset = await putJson(baseUrl, "/_query/dataset/raw_score_field", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/advanced/raw-score.csv",
      settings: { format: "csv" },
    });
    assert.equal(rawScoreDataset.status, 200, JSON.stringify(rawScoreDataset.body));
    const rawScoreColumn = await query(baseUrl,
      'FROM raw_score_field | WHERE MATCH(name, "User03") | KEEP _score');
    assert.equal(rawScoreColumn.status, 200, JSON.stringify(rawScoreColumn.body));
    assert.deepEqual(rawScoreColumn.body.values, [[7]]);

    const filteredRecordReferences = await query(baseUrl,
      "FROM file_metadata METADATA _file.record_ref | WHERE id > 1 | SORT id | KEEP id, _file.record_ref");
    assert.equal(filteredRecordReferences.status, 200, JSON.stringify(filteredRecordReferences.body));
    assert.deepEqual(filteredRecordReferences.body.values, [[2, 1], [3, 2]]);
    assert.equal(s3.getHeadRequests(), 1);

    const dataset = await putJson(baseUrl, "/_query/dataset/service_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/*.ndjson.gz",
      settings: { format: "ndjson" },
    });
    assert.equal(dataset.status, 200, JSON.stringify(dataset.body));

    const visibleSource = await fetch(`${baseUrl}/_query/data_source/test_s3`).then((response) => response.json());
    assert.equal(JSON.stringify(visibleSource).includes("test-secret-value"), false);
    assert.equal(JSON.stringify(visibleSource).includes("test-session-token"), false);
    assert.ok(JSON.stringify(visibleSource).includes("::es_redacted::"));
    const durableEvents = await readFile(join(dataPath, "translog", "events.jsonl"), "utf8");
    assert.equal(durableEvents.includes("test-secret-value"), false);
    assert.equal(durableEvents.includes("test-session-token"), false);

    const result = await query(baseUrl, "FROM service_logs | SORT status | KEEP service, status");
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.deepEqual(result.body.columns, [
      { name: "service", type: "keyword" },
      { name: "status", type: "integer" },
    ]);
    assert.deepEqual(result.body.values, [["web", 200], ["worker", 201], ["api", 503]]);
    const listedFileMetadata = await query(baseUrl,
      "FROM service_logs METADATA _file.name, _file.size, _file.modified | SORT _file.name | KEEP _file.name, _file.size, _file.modified");
    assert.equal(listedFileMetadata.status, 200, JSON.stringify(listedFileMetadata.body));
    assert.deepEqual(listedFileMetadata.body.values.map(([name, size]) => [name, size]), [
      ["one.ndjson.gz", gzipSync('{"service":"api","status":503}\n{"service":"web","status":200}\n').length],
      ["one.ndjson.gz", gzipSync('{"service":"api","status":503}\n{"service":"web","status":200}\n').length],
      ["two.ndjson.gz", gzipSync('{"service":"worker","status":201}\n').length],
    ]);
    for (const [, , modified] of listedFileMetadata.body.values) {
      assert.equal(new Date(modified).toISOString(), "2024-01-02T03:04:05.000Z");
    }
    assert.equal(s3.getHeadRequests(), 1);
    assert.ok(s3.getSignedRequests() >= 3);
    assert.equal(s3.getInvalidSignatures(), 0);

    const bracedDataset = await putJson(baseUrl, "/_query/dataset/braced_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/{one,two}.ndjson.gz",
      settings: { format: "ndjson" },
    });
    assert.equal(bracedDataset.status, 200, JSON.stringify(bracedDataset.body));
    const bracedResult = await query(baseUrl, "FROM braced_logs | KEEP service, status");
    assert.equal(bracedResult.status, 200, JSON.stringify(bracedResult.body));
    assert.deepEqual(bracedResult.body.values, [["api", 503], ["web", 200], ["worker", 201]]);

    const questionMarkDataset = await putJson(baseUrl, "/_query/dataset/question_mark_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/one.ndjson.g?",
      settings: { format: "ndjson" },
    });
    assert.equal(questionMarkDataset.status, 200, JSON.stringify(questionMarkDataset.body));
    const questionMarkResult = await query(baseUrl, "FROM question_mark_logs | KEEP service, status");
    assert.equal(questionMarkResult.status, 200, JSON.stringify(questionMarkResult.body));
    assert.deepEqual(questionMarkResult.body.values, [["api", 503], ["web", 200]]);

    const csvDataset = await putJson(baseUrl, "/_query/dataset/csv_service_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/*.csv.gz",
      settings: { format: "csv" },
    });
    assert.equal(csvDataset.status, 200, JSON.stringify(csvDataset.body));
    const csvResult = await query(baseUrl, "FROM csv_service_logs | KEEP service, status");
    assert.equal(csvResult.status, 200, JSON.stringify(csvResult.body));
    assert.deepEqual(csvResult.body.values, [["api", 503], ["web", 200]]);

    const tsvDataset = await putJson(baseUrl, "/_query/dataset/tsv_service_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/*.tsv.zst",
      settings: { format: "tsv" },
    });
    assert.equal(tsvDataset.status, 200, JSON.stringify(tsvDataset.body));
    const tsvResult = await query(baseUrl, "FROM tsv_service_logs | KEEP service, status");
    assert.equal(tsvResult.status, 200, JSON.stringify(tsvResult.body));
    assert.deepEqual(tsvResult.body.values, [["worker", 201]]);

    const parquetDataset = await putJson(baseUrl, "/_query/dataset/parquet_service_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/*.parquet",
      settings: { format: "parquet" },
    });
    assert.equal(parquetDataset.status, 200, JSON.stringify(parquetDataset.body));
    const parquetResult = await query(baseUrl, "FROM parquet_service_logs | SORT status | KEEP service, status");
    assert.equal(parquetResult.status, 200, JSON.stringify(parquetResult.body));
    assert.deepEqual(parquetResult.body.values, [["web", 200], ["api", 503]]);

    const reset = await fetch(`${baseUrl}/_encryption/_reset?accept_data_loss=true`, { method: "POST" });
    assert.equal(reset.status, 200, await reset.text());
    await close(server);
    server = await startElasticsearch(dataPath, undefined, configPath);
    const restartedAddress = server.address();
    assert.ok(restartedAddress && typeof restartedAddress !== "string");
    const restartedResult = await query(`http://127.0.0.1:${restartedAddress.port}`, "FROM service_logs | KEEP service, status");
    assert.equal(restartedResult.status, 200, JSON.stringify(restartedResult.body));
    assert.equal(restartedResult.body.values.length, 3);
  } finally {
    await close(server);
    await close(s3.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL rejects custom S3 endpoints without the node allowlist", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-deny-"));
  const s3 = await openS3Mock();
  const server = await startElasticsearch(dataPath, []);
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    assert.equal((await putJson(baseUrl, "/_query/data_source/test_s3", {
      type: "s3",
      settings: { endpoint: s3.endpoint, auth: "anonymous" },
    })).status, 200);
    assert.equal((await putJson(baseUrl, "/_query/dataset/service_logs", {
      data_source: "test_s3",
      resource: "s3://logs-bucket/logs/*.ndjson.gz",
      settings: { format: "ndjson" },
    })).status, 200);

    const result = await query(baseUrl, "FROM service_logs");
    assert.equal(result.status, 403, JSON.stringify(result.body));
    assert.match(result.body.error.reason, /not permitted/);
    assert.equal(s3.getSignedRequests(), 0);
  } finally {
    await close(server);
    await close(s3.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL applies 9.6 CSV date, field-size, and schema settings", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-settings-"));
  const s3 = await openS3Mock();
  const server = await startElasticsearch(dataPath, [`127.0.0.1:${s3.port}`]);
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const dataSource = await putJson(baseUrl, "/_query/data_source/advanced_s3", {
      type: "s3",
      settings: { endpoint: s3.endpoint, auth: "anonymous" },
    });
    assert.equal(dataSource.status, 200, JSON.stringify(dataSource.body));

    const dataset = (name, resource, settings, extra = {}) => putJson(baseUrl, `/_query/dataset/${name}`, {
      data_source: "advanced_s3",
      resource,
      settings,
      ...extra,
    });

    for (const settings of [
      { datetime_format: "yyyy-QQ-dd" },
      { datetime_format: "" },
      { max_field_size: -1 },
      { pad_short_rows: "yes" },
      { schema_max_fields: 0 },
      { schema_max_fields: 100_001 },
      { mode: "escaped", quote: "\"" },
    ]) {
      const invalid = await dataset(`invalid_${Object.keys(settings)[0]}_${Math.random().toString(36).slice(2)}`, "s3://logs-bucket/advanced/schema.csv", settings);
      assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
    }

    const escapedModeDataset = await dataset("escaped_mode_update", "s3://logs-bucket/advanced/schema.csv", { mode: "escaped" });
    assert.equal(escapedModeDataset.status, 200, JSON.stringify(escapedModeDataset.body));
    const escapedModeUpdate = await dataset("escaped_mode_update", "s3://logs-bucket/advanced/schema.csv", { mode: "escaped", quote: "\"" });
    assert.equal(escapedModeUpdate.status, 400, JSON.stringify(escapedModeUpdate.body));
    assert.match(escapedModeUpdate.body.error.reason, /quote.*escaped/);

    const dates = await dataset("custom_dates", "s3://logs-bucket/advanced/dates.csv", {
      datetime_format: "dd/MM/yyyy HH:mm:ss||strict_date_optional_time",
    });
    assert.equal(dates.status, 200, JSON.stringify(dates.body));
    const datesResult = await query(baseUrl, 'FROM custom_dates | WHERE event_time >= TO_DATETIME("2025-01-01T00:00:00Z") | KEEP event_time, event');
    assert.equal(datesResult.status, 200, JSON.stringify(datesResult.body));
    assert.deepEqual(datesResult.body.columns.map(({ type }) => type), ["date", "keyword"]);
    assert.deepEqual(datesResult.body.values, [["2025-01-01T00:00:00.000Z", "new_year"]]);

    const inferredImpossibleDate = await dataset("impossible_date_inferred", "s3://logs-bucket/advanced/impossible-date.csv", {});
    assert.equal(inferredImpossibleDate.status, 200, JSON.stringify(inferredImpossibleDate.body));
    const inferredImpossibleDateResult = await query(baseUrl, "FROM impossible_date_inferred | SORT event_time | KEEP event_time");
    assert.equal(inferredImpossibleDateResult.status, 200, JSON.stringify(inferredImpossibleDateResult.body));
    assert.deepEqual(inferredImpossibleDateResult.body.columns.map(({ type }) => type), ["keyword"]);
    assert.deepEqual(inferredImpossibleDateResult.body.values, [["2024-02-29T10:00:00Z"], ["2024-02-30T10:00:00Z"]]);

    const namedDateFormat = await dataset("impossible_date_named_format", "s3://logs-bucket/advanced/impossible-date.csv", {
      datetime_format: "strict_date_optional_time",
    });
    assert.equal(namedDateFormat.status, 200, JSON.stringify(namedDateFormat.body));
    const namedDateFormatResult = await query(baseUrl, "FROM impossible_date_named_format | SORT event_time | KEEP event_time");
    assert.equal(namedDateFormatResult.status, 200, JSON.stringify(namedDateFormatResult.body));
    assert.deepEqual(namedDateFormatResult.body.columns.map(({ type }) => type), ["keyword"]);
    assert.deepEqual(namedDateFormatResult.body.values, [["2024-02-29T10:00:00Z"], ["2024-02-30T10:00:00Z"]]);

    const inferredImpossibleTsv = await dataset("impossible_date_tsv", "s3://logs-bucket/advanced/impossible-date.tsv", {});
    assert.equal(inferredImpossibleTsv.status, 200, JSON.stringify(inferredImpossibleTsv.body));
    const inferredImpossibleTsvResult = await query(baseUrl, "FROM impossible_date_tsv | KEEP event_time");
    assert.equal(inferredImpossibleTsvResult.status, 200, JSON.stringify(inferredImpossibleTsvResult.body));
    assert.deepEqual(inferredImpossibleTsvResult.body.columns.map(({ type }) => type), ["keyword"]);
    assert.deepEqual(inferredImpossibleTsvResult.body.values, [["2024-02-30T10:00:00Z"]]);

    const dateMappings = { dynamic: false, properties: { event_time: { type: "date" }, event: { type: "keyword" } } };
    const declaredImpossibleDate = await dataset("impossible_date_declared", "s3://logs-bucket/advanced/impossible-date.csv", {}, {
      mappings: dateMappings,
    });
    assert.equal(declaredImpossibleDate.status, 200, JSON.stringify(declaredImpossibleDate.body));
    const declaredImpossibleDateResult = await query(baseUrl, "FROM impossible_date_declared | KEEP event, event_time");
    assert.equal(declaredImpossibleDateResult.status, 400, JSON.stringify(declaredImpossibleDateResult.body));
    assert.match(declaredImpossibleDateResult.body.error.reason, /could not be read as \[date\].*\[event_time\]/);

    const skippedImpossibleDate = await dataset("impossible_date_skip", "s3://logs-bucket/advanced/impossible-date.csv", {
      error_mode: "skip_row",
    }, { mappings: dateMappings });
    assert.equal(skippedImpossibleDate.status, 200, JSON.stringify(skippedImpossibleDate.body));
    const skippedImpossibleDateResult = await query(baseUrl, "FROM impossible_date_skip | KEEP event");
    assert.equal(skippedImpossibleDateResult.status, 200, JSON.stringify(skippedImpossibleDateResult.body));
    assert.deepEqual(skippedImpossibleDateResult.body.values, [["leap"]]);

    const nulledImpossibleDate = await dataset("impossible_date_null", "s3://logs-bucket/advanced/impossible-date.csv", {
      error_mode: "null_field",
    }, { mappings: dateMappings });
    assert.equal(nulledImpossibleDate.status, 200, JSON.stringify(nulledImpossibleDate.body));
    const nulledImpossibleDateResult = await query(baseUrl, "FROM impossible_date_null | SORT event | KEEP event, event_time");
    assert.equal(nulledImpossibleDateResult.status, 200, JSON.stringify(nulledImpossibleDateResult.body));
    assert.deepEqual(nulledImpossibleDateResult.body.values.map(([event]) => event), ["impossible", "leap"]);
    assert.equal(nulledImpossibleDateResult.body.values[0][1], null);
    assert.match(nulledImpossibleDateResult.body.values[1][1], /2024-02-29/);

    const dateControls = await dataset("date_controls", "s3://logs-bucket/advanced/date-controls.csv", {});
    assert.equal(dateControls.status, 200, JSON.stringify(dateControls.body));
    const dateControlsResult = await query(baseUrl, "FROM date_controls | KEEP event_time");
    assert.equal(dateControlsResult.status, 200, JSON.stringify(dateControlsResult.body));
    assert.deepEqual(dateControlsResult.body.columns.map(({ type }) => type), ["date"]);
    assert.equal(dateControlsResult.body.values.length, 2);

    const specialDoubles = await dataset("special_doubles", "s3://logs-bucket/advanced/special-doubles.csv", {});
    assert.equal(specialDoubles.status, 200, JSON.stringify(specialDoubles.body));
    const specialDoublesResult = await query(baseUrl, "FROM special_doubles | SORT qty | KEEP code");
    assert.equal(specialDoublesResult.status, 200, JSON.stringify(specialDoublesResult.body));
    assert.deepEqual(specialDoublesResult.body.columns.map(({ type }) => type), ["double"]);
    const renderedSpecialDoubles = await query(baseUrl,
      "FROM special_doubles | SORT qty | EVAL rendered = TO_STRING(code) | KEEP rendered");
    assert.equal(renderedSpecialDoubles.status, 200, JSON.stringify(renderedSpecialDoubles.body));
    assert.deepEqual(renderedSpecialDoubles.body.values, [["NaN"], ["Infinity"], ["-Infinity"]]);

    const lateFraction = await dataset("late_fraction", "s3://logs-bucket/advanced/late-fraction.csv", {
      schema_sample_size: 2,
    });
    assert.equal(lateFraction.status, 200, JSON.stringify(lateFraction.body));
    const lateFractionResult = await query(baseUrl, "FROM late_fraction | WHERE id == 3 | KEEP value");
    assert.equal(lateFractionResult.status, 400, JSON.stringify(lateFractionResult.body));
    assert.match(lateFractionResult.body.error.reason, /Value \[1\.9\].*could not be read as \[integer\]/);

    const sampledFraction = await dataset("sampled_fraction", "s3://logs-bucket/advanced/late-fraction.csv", {
      schema_sample_size: 3,
    });
    assert.equal(sampledFraction.status, 200, JSON.stringify(sampledFraction.body));
    const sampledFractionResult = await query(baseUrl, "FROM sampled_fraction | SORT id | KEEP value");
    assert.equal(sampledFractionResult.status, 200, JSON.stringify(sampledFractionResult.body));
    assert.deepEqual(sampledFractionResult.body.columns.map(({ type }) => type), ["double"]);
    assert.deepEqual(sampledFractionResult.body.values, [[10], [20], [1.9]]);

    const overLimit = await dataset("field_size_small", "s3://logs-bucket/advanced/field-size.csv", { max_field_size: 4 });
    assert.equal(overLimit.status, 200, JSON.stringify(overLimit.body));
    const overLimitResult = await query(baseUrl, "FROM field_size_small");
    assert.equal(overLimitResult.status, 400, JSON.stringify(overLimitResult.body));
    assert.match(overLimitResult.body.error.reason, /max_field_size/);
    for (const [name, limit] of [["field_size_exact", 5], ["field_size_unlimited", 0]]) {
      const exact = await dataset(name, "s3://logs-bucket/advanced/field-size.csv", { max_field_size: limit });
      assert.equal(exact.status, 200, JSON.stringify(exact.body));
      const exactResult = await query(baseUrl, `FROM ${name} | KEEP value`);
      assert.equal(exactResult.status, 200, JSON.stringify(exactResult.body));
      assert.deepEqual(exactResult.body.values, [[12345]]);
    }

    for (const [name, settings] of [
      ["schema_header_limit", { schema_max_fields: 1 }],
      ["schema_headerless_limit", { header_row: false, schema_max_fields: 1 }],
    ]) {
      const capped = await dataset(name, "s3://logs-bucket/advanced/schema.csv", settings);
      assert.equal(capped.status, 200, JSON.stringify(capped.body));
      const cappedResult = await query(baseUrl, `FROM ${name}`);
      assert.equal(cappedResult.status, 400, JSON.stringify(cappedResult.body));
      assert.match(cappedResult.body.error.reason, /schema_max_fields/);
    }
    const declaredLimit = await dataset("schema_declared_limit", "s3://logs-bucket/advanced/schema.csv", { schema_max_fields: 1 }, {
      mappings: { dynamic: false, properties: { left: { type: "keyword" }, right: { type: "keyword" } } },
    });
    assert.equal(declaredLimit.status, 400, JSON.stringify(declaredLimit.body));

    const union = await dataset("schema_union_limit", "s3://logs-bucket/advanced/schemas/*.ndjson", {
      format: "ndjson",
      schema_resolution: "union_by_name",
      schema_max_fields: 2,
    });
    assert.equal(union.status, 200, JSON.stringify(union.body));
    const unionResult = await query(baseUrl, "FROM schema_union_limit");
    assert.equal(unionResult.status, 400, JSON.stringify(unionResult.body));

    const nodeSettingDataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-node-setting-"));
    const configPath = join(nodeSettingDataPath, "config");
    await mkdir(configPath, { recursive: true });
    await writeFile(join(configPath, "elasticsearch.yml"), "esql:\n  external:\n    schema_max_fields: 1\n");
    const nodeSettingServer = await startElasticsearch(nodeSettingDataPath, [`127.0.0.1:${s3.port}`], configPath);
    try {
      const nodeAddress = nodeSettingServer.address();
      assert.ok(nodeAddress && typeof nodeAddress !== "string");
      const nodeUrl = `http://127.0.0.1:${nodeAddress.port}`;
      const nodeSource = await putJson(nodeUrl, "/_query/data_source/advanced_s3", {
        type: "s3",
        settings: { endpoint: s3.endpoint, auth: "anonymous" },
      });
      assert.equal(nodeSource.status, 200, JSON.stringify(nodeSource.body));
      const nodeSetting = await putJson(nodeUrl, "/_cluster/settings", {
        persistent: { "esql.external.schema_max_fields": 2 },
      });
      assert.equal(nodeSetting.status, 400, JSON.stringify(nodeSetting.body));
      const nodeDefault = await putJson(nodeUrl, "/_query/dataset/schema_node_limit", {
        data_source: "advanced_s3",
        resource: "s3://logs-bucket/advanced/schemas/a.ndjson",
        settings: { format: "ndjson" },
      });
      assert.equal(nodeDefault.status, 200, JSON.stringify(nodeDefault.body));
      const nodeDefaultResult = await query(nodeUrl, "FROM schema_node_limit");
      assert.equal(nodeDefaultResult.status, 400, JSON.stringify(nodeDefaultResult.body));
      const override = await putJson(nodeUrl, "/_query/dataset/schema_node_override", {
        data_source: "advanced_s3",
        resource: "s3://logs-bucket/advanced/schemas/a.ndjson",
        settings: { format: "ndjson", schema_max_fields: 2 },
      });
      assert.equal(override.status, 200, JSON.stringify(override.body));
      const overrideResult = await query(nodeUrl, "FROM schema_node_override | KEEP alpha, shared");
      assert.equal(overrideResult.status, 200, JSON.stringify(overrideResult.body));
    } finally {
      await close(nodeSettingServer);
      await rm(nodeSettingDataPath, { recursive: true, force: true });
    }
    const invalidNodeSettingDataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-invalid-node-setting-"));
    const invalidConfigPath = join(invalidNodeSettingDataPath, "config");
    await mkdir(invalidConfigPath, { recursive: true });
    await writeFile(join(invalidConfigPath, "elasticsearch.yml"), "esql:\n  external:\n    schema_max_fields: 100001\n");
    try {
      await assert.rejects(startElasticsearch(invalidNodeSettingDataPath, [], invalidConfigPath), /schema_max_fields/);
    } finally {
      await rm(invalidNodeSettingDataPath, { recursive: true, force: true });
    }

    const multi = await dataset("bracket_values", "s3://logs-bucket/advanced/multi.csv", { multi_value_syntax: "brackets" });
    assert.equal(multi.status, 200, JSON.stringify(multi.body));
    const aggregate = await query(baseUrl, "FROM bracket_values | STATS value_count = COUNT(tags), minimum = MIN(tags), maximum = MAX(tags)");
    assert.equal(aggregate.status, 200, JSON.stringify(aggregate.body));
    assert.deepEqual(aggregate.body.values, [[2, "blue", "red"]]);

    const malformed = await dataset("errors_skip_row", "s3://logs-bucket/advanced/errors.csv", {
      error_mode: "skip_row",
    });
    assert.equal(malformed.status, 200, JSON.stringify(malformed.body));
    const malformedResult = await query(baseUrl, "FROM errors_skip_row | KEEP status, service");
    assert.equal(malformedResult.status, 200, JSON.stringify(malformedResult.body));
    assert.deepEqual(malformedResult.body.values, [[1, "ok"], [3, "after"]]);

    const shortRowsDefault = await dataset("short_rows_default", "s3://logs-bucket/advanced/short-rows.csv", {});
    assert.equal(shortRowsDefault.status, 200, JSON.stringify(shortRowsDefault.body));
    const shortRowsDefaultResult = await query(baseUrl, "FROM short_rows_default");
    assert.equal(shortRowsDefaultResult.status, 400, JSON.stringify(shortRowsDefaultResult.body));
    assert.match(shortRowsDefaultResult.body.error.reason, /row \[3\].*\[2\] fields.*\[3\] fields/);

    for (const [name, errorMode] of [["short_rows_padded", undefined], ["short_rows_padded_skip", "skip_row"], ["short_rows_padded_null", "null_field"]]) {
      const settings = { pad_short_rows: true, ...(errorMode === undefined ? {} : { error_mode: errorMode }) };
      const padded = await dataset(name, "s3://logs-bucket/advanced/short-rows.csv", settings);
      assert.equal(padded.status, 200, JSON.stringify(padded.body));
      const paddedResult = await queryWithHeaders(baseUrl, `FROM ${name} | KEEP service, status, detail`);
      assert.equal(paddedResult.status, 200, JSON.stringify(paddedResult.body));
      assert.deepEqual(paddedResult.body.values, [["api", 200, null], ["web", 201, "ok"]]);
      assert.match(paddedResult.headers.get("warning") ?? "", /row \[3\].*header's \[3\] fields.*read as null/);
    }

    const paddedExtraFields = await dataset("short_rows_extra_fields", "s3://logs-bucket/advanced/errors.csv", {
      pad_short_rows: true,
      error_mode: "skip_row",
    });
    assert.equal(paddedExtraFields.status, 200, JSON.stringify(paddedExtraFields.body));
    const paddedExtraFieldsResult = await query(baseUrl, "FROM short_rows_extra_fields | KEEP status, service");
    assert.equal(paddedExtraFieldsResult.status, 200, JSON.stringify(paddedExtraFieldsResult.body));
    assert.deepEqual(paddedExtraFieldsResult.body.values, [[1, "ok"], [3, "after"]]);

    const headerlessPad = await dataset("short_rows_headerless", "s3://logs-bucket/advanced/short-rows-headerless.csv", {
      delimiter: "|",
      header_row: false,
      column_prefix: "field_",
      mode: "plain",
      pad_short_rows: true,
    });
    assert.equal(headerlessPad.status, 200, JSON.stringify(headerlessPad.body));
    const headerlessPadResult = await queryWithHeaders(baseUrl, "FROM short_rows_headerless | KEEP field_0, field_1");
    assert.equal(headerlessPadResult.status, 200, JSON.stringify(headerlessPadResult.body));
    assert.deepEqual(headerlessPadResult.body.values, [["user03", 1], ["user06", null]]);
    assert.equal(headerlessPadResult.headers.has("warning"), false);

    const paddedMany = await dataset("short_rows_many", "s3://logs-bucket/advanced/short-rows-many.csv", { pad_short_rows: true });
    assert.equal(paddedMany.status, 200, JSON.stringify(paddedMany.body));
    const paddedManyResult = await queryWithHeaders(baseUrl, "FROM short_rows_many");
    assert.equal(paddedManyResult.status, 200, JSON.stringify(paddedManyResult.body));
    const paddedManyWarnings = paddedManyResult.headers.get("warning") ?? "";
    assert.equal([...paddedManyWarnings.matchAll(/row \[/g)].length, 20);
    assert.match(paddedManyWarnings, /Further \[pad_short_rows\] warnings were suppressed after \[20\] padded rows/);

    const core = await dataset("csv_core_settings", "s3://logs-bucket/advanced/core.csv", {
      delimiter: ";",
      comment: "#",
      skip_rows: 1,
      null_value: "NULL",
      trim_spaces: true,
    });
    assert.equal(core.status, 200, JSON.stringify(core.body));
    const coreResult = await query(baseUrl, "FROM csv_core_settings | KEEP name, status, note");
    assert.equal(coreResult.status, 200, JSON.stringify(coreResult.body));
    assert.deepEqual(coreResult.body.values, [["User03", 1, "ok"], ["User06", 2, null]]);

    const noHeader = await dataset("csv_no_header", "s3://logs-bucket/advanced/no-header.csv", {
      delimiter: "|",
      header_row: false,
      column_prefix: "field_",
      mode: "plain",
    });
    assert.equal(noHeader.status, 200, JSON.stringify(noHeader.body));
    const noHeaderResult = await query(baseUrl, "FROM csv_no_header | KEEP field_0, field_1");
    assert.equal(noHeaderResult.status, 200, JSON.stringify(noHeaderResult.body));
    assert.deepEqual(noHeaderResult.body.values, [["user03", 1], ["user06", 2]]);

    const escaped = await dataset("csv_escaped", "s3://logs-bucket/advanced/escaped.csv", { delimiter: "|", mode: "escaped" });
    assert.equal(escaped.status, 200, JSON.stringify(escaped.body));
    const escapedResult = await query(baseUrl, "FROM csv_escaped | KEEP name, status");
    assert.equal(escapedResult.status, 200, JSON.stringify(escapedResult.body));
    assert.deepEqual(escapedResult.body.values, [["user03|admin", 1], ["user06", null]]);

    const legacyEscapedQuote = await readEsqlS3Dataset(
      "csv_escaped_quote_override",
      {
        name: "csv_escaped_quote_override",
        data_source: "advanced_s3",
        resource: "s3://logs-bucket/advanced/escaped-quote.csv",
        settings: { mode: "escaped", quote: '"' },
      },
      { name: "advanced_s3", type: "s3", settings: { endpoint: s3.endpoint, auth: "anonymous" } },
      [`127.0.0.1:${s3.port}`],
      10,
    );
    assert.deepEqual(legacyEscapedQuote.rows.map(({ service, status }) => [service, status]), [["api,worker", 1]]);
    assert.match(legacyEscapedQuote.warnings?.join(" ") ?? "", /turns off the \[escaped\] mode/);

    const plainNullMarker = await dataset("csv_plain_null_marker", "s3://logs-bucket/advanced/plain-null-marker.csv", { mode: "plain" });
    assert.equal(plainNullMarker.status, 200, JSON.stringify(plainNullMarker.body));
    const plainNullMarkerResult = await queryWithHeaders(baseUrl, "FROM csv_plain_null_marker | SORT id | KEEP note");
    assert.equal(plainNullMarkerResult.status, 200, JSON.stringify(plainNullMarkerResult.body));
    assert.deepEqual(plainNullMarkerResult.body.values, [["\\N"], ["plain"]]);
    assert.match(plainNullMarkerResult.headers.get("warning") ?? "", /is read as text; set \[mode\] to \[escaped\] to read it as null/);

    const quoted = await dataset("csv_quoted", "s3://logs-bucket/advanced/quoted.csv", {});
    assert.equal(quoted.status, 200, JSON.stringify(quoted.body));
    const quotedResult = await query(baseUrl, "FROM csv_quoted | KEEP service, status");
    assert.equal(quotedResult.status, 200, JSON.stringify(quotedResult.body));
    assert.deepEqual(quotedResult.body.values, [['A"B', 1]]);

    const literalQuotesTsv = await dataset("tsv_literal_quotes", "s3://logs-bucket/advanced/literal-quotes.tsv", {});
    assert.equal(literalQuotesTsv.status, 200, JSON.stringify(literalQuotesTsv.body));
    const literalQuotesResult = await query(baseUrl, "FROM tsv_literal_quotes | SORT status | KEEP service, status");
    assert.equal(literalQuotesResult.status, 200, JSON.stringify(literalQuotesResult.body));
    assert.deepEqual(literalQuotesResult.body.values, [["api\"x\"", 1], ["x\"y\"z", 2], ["\"starts", 3]]);

    const encoded = await dataset("csv_latin", "s3://logs-bucket/advanced/latin.csv", { encoding: "ISO-8859-1", max_field_size: 4 });
    assert.equal(encoded.status, 200, JSON.stringify(encoded.body));
    const encodedResult = await query(baseUrl, "FROM csv_latin | KEEP v");
    assert.equal(encodedResult.status, 200, JSON.stringify(encodedResult.body));
    assert.deepEqual(encodedResult.body.values, [["café"]]);

    const empty = await dataset("csv_empty", "s3://logs-bucket/advanced/empty.csv", { null_value: "" });
    assert.equal(empty.status, 200, JSON.stringify(empty.body));
    const emptyResult = await query(baseUrl, "FROM csv_empty | KEEP note");
    assert.equal(emptyResult.status, 200, JSON.stringify(emptyResult.body));
    assert.deepEqual(emptyResult.body.values, [[null]]);

    const defaultMultiline = await dataset("csv_multiline_default", "s3://logs-bucket/advanced/multiline.csv", {});
    assert.equal(defaultMultiline.status, 200, JSON.stringify(defaultMultiline.body));
    const rejectedMultiline = await query(baseUrl, "FROM csv_multiline_default | KEEP message");
    assert.equal(rejectedMultiline.status, 400, JSON.stringify(rejectedMultiline.body));
    const multiline = await dataset("csv_multiline_enabled", "s3://logs-bucket/advanced/multiline.csv", { multiline_fields: true });
    assert.equal(multiline.status, 200, JSON.stringify(multiline.body));
    const multilineResult = await query(baseUrl, "FROM csv_multiline_enabled | KEEP message");
    assert.equal(multilineResult.status, 200, JSON.stringify(multilineResult.body));
    assert.deepEqual(multilineResult.body.values, [["two\nlines"]]);

    const badDialect = await dataset("csv_bad_dialect", "s3://logs-bucket/advanced/schema.csv", { multi_value_syntax: "brackets", mode: "plain" });
    assert.equal(badDialect.status, 400, JSON.stringify(badDialect.body));

    const nullField = await dataset("errors_null_field", "s3://logs-bucket/advanced/conversions.csv", { error_mode: "null_field" }, {
      mappings: { dynamic: false, properties: { status: { type: "integer" }, service: { type: "keyword" } } },
    });
    assert.equal(nullField.status, 200, JSON.stringify(nullField.body));
    const nullFieldResult = await query(baseUrl, "FROM errors_null_field | KEEP status, service");
    assert.equal(nullFieldResult.status, 200, JSON.stringify(nullFieldResult.body));
    assert.deepEqual(nullFieldResult.body.values, [[1, "ok"], [null, "invalid"], [3, "after"]]);

    const firstFile = await dataset("schema_first_file", "s3://logs-bucket/advanced/schemas/*.ndjson", { format: "ndjson" });
    assert.equal(firstFile.status, 200, JSON.stringify(firstFile.body));
    const firstFileResult = await query(baseUrl, "FROM schema_first_file | KEEP alpha, shared");
    assert.equal(firstFileResult.status, 200, JSON.stringify(firstFileResult.body));
    assert.deepEqual(firstFileResult.body.values, [[1, 2], [null, 3]]);
    const unionAll = await dataset("schema_union_all", "s3://logs-bucket/advanced/schemas/*.ndjson", {
      format: "ndjson",
      schema_resolution: "union_by_name",
    });
    assert.equal(unionAll.status, 200, JSON.stringify(unionAll.body));
    const unionAllResult = await query(baseUrl, "FROM schema_union_all | KEEP alpha, shared, beta");
    assert.equal(unionAllResult.status, 200, JSON.stringify(unionAllResult.body));
    assert.deepEqual(unionAllResult.body.values, [[1, 2, null], [null, 3, true]]);

    const sampled = await dataset("schema_sampled", "s3://logs-bucket/advanced/samples/*.ndjson", {
      format: "ndjson",
      schema_resolution: "union_by_name",
      schema_sample_size: 1,
    });
    assert.equal(sampled.status, 200, JSON.stringify(sampled.body));
    const sampledResult = await query(baseUrl, "FROM schema_sampled | KEEP first, second");
    assert.equal(sampledResult.status, 200, JSON.stringify(sampledResult.body));
    assert.deepEqual(sampledResult.body.values, [[1, null], [null, null], [null, 2]]);

    const partitioned = await dataset("partitioned", "s3://logs-bucket/advanced/partition/year=*/month=*/*.ndjson", { format: "ndjson" });
    assert.equal(partitioned.status, 200, JSON.stringify(partitioned.body));
    const partitionResult = await query(baseUrl, "FROM partitioned | WHERE year == 2024 AND month == 4 | KEEP year, month, service");
    assert.equal(partitionResult.status, 200, JSON.stringify(partitionResult.body));
    assert.deepEqual(partitionResult.body.values, [[2024, 4, "april"]]);

    const reservedHivePartition = await dataset("reserved_hive_partition", "s3://logs-bucket/advanced/reserved-partition/*/*.csv", {
      format: "csv",
      partition_types: "_index:keyword",
    });
    assert.equal(reservedHivePartition.status, 200, JSON.stringify(reservedHivePartition.body));
    const reservedHiveResult = await queryWithHeaders(baseUrl,
      "FROM reserved_hive_partition METADATA _index, _name | SORT service | KEEP service, _index, _name, _partition._index");
    assert.equal(reservedHiveResult.status, 200, JSON.stringify(reservedHiveResult.body));
    assert.deepEqual(reservedHiveResult.body.values, [
      ["api", null, "reserved_hive_partition", "alpha"],
      ["web", null, "reserved_hive_partition", "beta"],
    ]);
    assert.match(reservedHiveResult.headers.get("warning") ?? "", /partition key \[_index\] is named \[_partition\._index\]/);

    const reservedTemplatePartition = await dataset("reserved_template_partition", "s3://logs-bucket/advanced/reserved-template/*/*/*.csv", {
      format: "csv",
      partition_detection: "template",
      partition_path: "{_index}/{year}",
      partition_spec: "identity(_index)",
      partition_types: "_index:keyword",
    });
    assert.equal(reservedTemplatePartition.status, 200, JSON.stringify(reservedTemplatePartition.body));
    const reservedTemplateResult = await queryWithHeaders(baseUrl,
      "FROM reserved_template_partition METADATA _index, _name | WHERE _partition._index == \"alpha\" | SORT service | KEEP service, _index, _name, _partition._index, year");
    assert.equal(reservedTemplateResult.status, 200, JSON.stringify(reservedTemplateResult.body));
    assert.deepEqual(reservedTemplateResult.body.values, [
      ["api", null, "reserved_template_partition", "alpha", 2024],
    ]);
    assert.match(reservedTemplateResult.headers.get("warning") ?? "", /partition key \[_index\] is named \[_partition\._index\]/);

    const allPartitionColumns = await dataset("partition_sample_all", "s3://logs-bucket/advanced/partition-sampling/*/*.ndjson", { format: "ndjson" });
    assert.equal(allPartitionColumns.status, 200, JSON.stringify(allPartitionColumns.body));
    const allPartitionColumnsResult = await query(baseUrl, "FROM partition_sample_all | SORT service | KEEP a, b, service");
    assert.equal(allPartitionColumnsResult.status, 200, JSON.stringify(allPartitionColumnsResult.body));
    assert.deepEqual(allPartitionColumnsResult.body.values, [[1, null, "alpha"], [null, 2, "beta"]]);

    const defaultPartitionSample = await dataset("partition_sample_default", "s3://logs-bucket/advanced/partition-sample-default/*/*.ndjson", { format: "ndjson" });
    assert.equal(defaultPartitionSample.status, 200, JSON.stringify(defaultPartitionSample.body));
    const defaultPartitionSampleResult = await query(baseUrl, "FROM partition_sample_default | KEEP base, boundary, n");
    assert.equal(defaultPartitionSampleResult.status, 200, JSON.stringify(defaultPartitionSampleResult.body));
    assert.deepEqual(defaultPartitionSampleResult.body.columns.map(({ name }) => name), ["base", "boundary", "n"]);
    assert.equal(defaultPartitionSampleResult.body.values.length, 1_001);
    assert.deepEqual(defaultPartitionSampleResult.body.values[0], [0, null, 0]);
    assert.deepEqual(defaultPartitionSampleResult.body.values[999], [null, 999, 999]);
    assert.deepEqual(defaultPartitionSampleResult.body.values[1_000], [null, null, 1_000]);

    const boundedPartitionColumns = await dataset("partition_sample_one", "s3://logs-bucket/advanced/partition-sampling/*/*.ndjson", {
      format: "ndjson",
      partition_sample_size: 1,
    });
    assert.equal(boundedPartitionColumns.status, 200, JSON.stringify(boundedPartitionColumns.body));
    const boundedPartitionColumnsResult = await query(baseUrl, "FROM partition_sample_one | SORT service | KEEP a, service");
    assert.equal(boundedPartitionColumnsResult.status, 200, JSON.stringify(boundedPartitionColumnsResult.body));
    assert.deepEqual(boundedPartitionColumnsResult.body.values, [[1, "alpha"], [null, "beta"]]);

    const stringPartitionSampleSize = await dataset("partition_sample_string", "s3://logs-bucket/advanced/partition-sampling/*/*.ndjson", {
      format: "ndjson",
      partition_sample_size: "2",
    });
    assert.equal(stringPartitionSampleSize.status, 200, JSON.stringify(stringPartitionSampleSize.body));
    const stringPartitionSampleSizeResult = await query(baseUrl, "FROM partition_sample_string | KEEP a, b");
    assert.equal(stringPartitionSampleSizeResult.status, 200, JSON.stringify(stringPartitionSampleSizeResult.body));
    assert.deepEqual(stringPartitionSampleSizeResult.body.values, [[1, null], [null, 2]]);

    for (const [name, value] of [["zero", 0], ["too_large", 10_000_001], ["not_integer", "many"]]) {
      const invalid = await dataset(`partition_sample_invalid_${name}`, "s3://logs-bucket/advanced/partition-sampling/*/*.ndjson", {
        format: "ndjson",
        partition_sample_size: value,
      });
      assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
      assert.match(invalid.body.error.reason, /partition_sample_size/);
    }
  } finally {
    await close(server);
    await close(s3.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL S3 CSV and TSV inference preserves radix-prefixed values as text", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-numeric-inference-"));
  const s3 = await openS3Mock();
  const server = await startElasticsearch(dataPath, [`127.0.0.1:${s3.port}`]);
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const dataSource = await putJson(baseUrl, "/_query/data_source/numeric_s3", {
      type: "s3",
      settings: { endpoint: s3.endpoint, auth: "anonymous" },
    });
    assert.equal(dataSource.status, 200, JSON.stringify(dataSource.body));

    for (const [name, resource, format] of [
      ["radix_csv", "s3://logs-bucket/advanced/radix-values.csv", "csv"],
      ["radix_tsv", "s3://logs-bucket/advanced/radix-values.tsv", "tsv"],
    ]) {
      const dataset = await putJson(baseUrl, `/_query/dataset/${name}`, {
        data_source: "numeric_s3",
        resource,
        settings: { format },
      });
      assert.equal(dataset.status, 200, JSON.stringify(dataset.body));
      const result = await query(baseUrl, `FROM ${name} | SORT id | KEEP code`);
      assert.equal(result.status, 200, JSON.stringify(result.body));
      assert.deepEqual(result.body.columns.map(({ type }) => type), ["keyword"]);
      assert.deepEqual(result.body.values, [["0x10"], ["0b11"], ["0o10"]]);
    }

    const decimalDataset = await putJson(baseUrl, "/_query/dataset/decimal_values", {
      data_source: "numeric_s3",
      resource: "s3://logs-bucket/advanced/decimal-values.csv",
      settings: { format: "csv" },
    });
    assert.equal(decimalDataset.status, 200, JSON.stringify(decimalDataset.body));
    const decimalResult = await query(baseUrl, "FROM decimal_values | SORT id | KEEP value");
    assert.equal(decimalResult.status, 200, JSON.stringify(decimalResult.body));
    assert.deepEqual(decimalResult.body.columns.map(({ type }) => type), ["double"]);
    assert.deepEqual(decimalResult.body.values, [[5], [0.5], [1], [1000]]);

    const mappings = { dynamic: false, properties: { id: { type: "integer" }, value: { type: "double" } } };
    for (const [name, errorMode] of [["declared_numeric_null", "null_field"], ["declared_numeric_skip", "skip_row"]]) {
      const dataset = await putJson(baseUrl, `/_query/dataset/${name}`, {
        data_source: "numeric_s3",
        resource: "s3://logs-bucket/advanced/declared-double.csv",
        settings: { format: "csv", error_mode: errorMode },
        mappings,
      });
      assert.equal(dataset.status, 200, JSON.stringify(dataset.body));
      const result = await query(baseUrl, `FROM ${name} | SORT id | KEEP id, value`);
      assert.equal(result.status, 200, JSON.stringify(result.body));
      assert.deepEqual(result.body.values, errorMode === "null_field"
        ? [[1, null], [2, 1.5], [3, null], [4, null], [5, 2.5], [6, null], [7, null]]
        : [[2, 1.5], [5, 2.5]]);
    }

    const failFastDataset = await putJson(baseUrl, "/_query/dataset/declared_numeric_fail_fast", {
      data_source: "numeric_s3",
      resource: "s3://logs-bucket/advanced/declared-double.csv",
      settings: { format: "csv" },
      mappings,
    });
    assert.equal(failFastDataset.status, 200, JSON.stringify(failFastDataset.body));
    const failFastResult = await query(baseUrl, "FROM declared_numeric_fail_fast | KEEP value");
    assert.equal(failFastResult.status, 400, JSON.stringify(failFastResult.body));
    assert.match(failFastResult.body.error.reason, /could not be read as \[double\].*\[value\]/);
  } finally {
    await close(server);
    await close(s3.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL S3 format inference follows registered extensions and explicit formats", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-s3-formats-"));
  const s3 = await openS3Mock();
  const server = await startElasticsearch(dataPath, [`127.0.0.1:${s3.port}`]);
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const dataSource = await putJson(baseUrl, "/_query/data_source/format_s3", {
      type: "s3",
      settings: { endpoint: s3.endpoint, auth: "anonymous" },
    });
    assert.equal(dataSource.status, 200, JSON.stringify(dataSource.body));

    const createDataset = (name, resource, settings = {}) => putJson(baseUrl, `/_query/dataset/${name}`, {
      data_source: "format_s3",
      resource,
      settings,
    });

    const unknownExtension = await createDataset("unknown_extension_csv", "s3://logs-bucket/advanced/unknown-extension.data", { format: "csv" });
    assert.equal(unknownExtension.status, 200, JSON.stringify(unknownExtension.body));
    const unknownExtensionResult = await query(baseUrl, "FROM unknown_extension_csv | KEEP service, status");
    assert.equal(unknownExtensionResult.status, 200, JSON.stringify(unknownExtensionResult.body));
    assert.deepEqual(unknownExtensionResult.body.values, [["api", 204]]);

    const mismatchedFormat = await createDataset("mismatched_format", "s3://logs-bucket/advanced/format-mismatch.tsv", { format: "csv" });
    assert.equal(mismatchedFormat.status, 200, JSON.stringify(mismatchedFormat.body));
    const mismatchedFormatResult = await query(baseUrl, "FROM mismatched_format");
    assert.equal(mismatchedFormatResult.status, 400, JSON.stringify(mismatchedFormatResult.body));
    assert.match(mismatchedFormatResult.body.error.reason, /format \[tsv\].*dataset format \[csv\]/);

    const tabWithoutFormat = await createDataset("tab_without_format", "s3://logs-bucket/advanced/tab-extension.tab");
    assert.equal(tabWithoutFormat.status, 200, JSON.stringify(tabWithoutFormat.body));
    const tabWithoutFormatResult = await query(baseUrl, "FROM tab_without_format");
    assert.equal(tabWithoutFormatResult.status, 400, JSON.stringify(tabWithoutFormatResult.body));
    assert.match(tabWithoutFormatResult.body.error.reason, /format.*must be set/u);

    const tabWithFormat = await createDataset("tab_with_format", "s3://logs-bucket/advanced/tab-extension.tab", { format: "tsv" });
    assert.equal(tabWithFormat.status, 200, JSON.stringify(tabWithFormat.body));
    const tabWithFormatResult = await query(baseUrl, "FROM tab_with_format | KEEP service, status");
    assert.equal(tabWithFormatResult.status, 200, JSON.stringify(tabWithFormatResult.body));
    assert.deepEqual(tabWithFormatResult.body.values, [["worker", 206]]);

    const gzipExtension = await createDataset("gzip_extension_csv", "s3://logs-bucket/advanced/compressed.csv.gzip");
    assert.equal(gzipExtension.status, 200, JSON.stringify(gzipExtension.body));
    const gzipExtensionResult = await query(baseUrl, "FROM gzip_extension_csv | KEEP service, status");
    assert.equal(gzipExtensionResult.status, 200, JSON.stringify(gzipExtensionResult.body));
    assert.deepEqual(gzipExtensionResult.body.values, [["api", 207]]);

    const parquetAlias = await createDataset("parquet_alias", "s3://logs-bucket/advanced/parquet-alias.parq");
    assert.equal(parquetAlias.status, 200, JSON.stringify(parquetAlias.body));
    const parquetAliasResult = await query(baseUrl, "FROM parquet_alias | KEEP service, status");
    assert.equal(parquetAliasResult.status, 200, JSON.stringify(parquetAliasResult.body));
    assert.deepEqual(parquetAliasResult.body.values, [["api", 503], ["web", 200]]);
  } finally {
    await close(server);
    await close(s3.server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
