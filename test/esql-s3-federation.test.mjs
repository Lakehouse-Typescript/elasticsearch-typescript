import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { createServer as createHttpServer } from "node:http";
import { gzipSync, zstdCompressSync } from "node:zlib";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { parquetWriteBuffer } from "hyparquet-writer";

import { listenElasticsearchServer } from "../dist/index.js";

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

function awsEncode(value) {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function verifyS3Signature(url, headers) {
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
  const canonicalRequest = ["GET", canonicalPath, canonicalQuery, canonicalHeaders, signedHeaders.join(";"), payloadHash].join("\n");
  const dateTime = String(headers["x-amz-date"]);
  const scope = `${credential[2]}/${credential[3]}/s3/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", dateTime, scope, createHash("sha256").update(canonicalRequest).digest("hex")].join("\n");
  const hmac = (key, value) => createHmac("sha256", key).update(value).digest();
  const signingKey = hmac(hmac(hmac(hmac("AWS4test-secret-value", credential[2]), credential[3]), "s3"), "aws4_request");
  const expected = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  return expected === signatureMatch[1] && headers["x-amz-security-token"] === "test-session-token";
}

function openS3Mock() {
  const parquet = Buffer.from(parquetWriteBuffer({
    columnData: [
      { name: "service", data: ["api", "web"], type: "STRING" },
      { name: "status", data: [503, 200], type: "INT32" },
    ],
  }));
  const records = [
    { key: "logs/one.ndjson.gz", bytes: gzipSync('{"service":"api","status":503}\n{"service":"web","status":200}\n') },
    { key: "logs/two.ndjson.gz", bytes: gzipSync('{"service":"worker","status":201}\n') },
    { key: "logs/service.csv.gz", bytes: gzipSync("service,status\napi,503\nweb,200\n") },
    { key: "logs/service.tsv.zst", bytes: zstdCompressSync("service\tstatus\nworker\t201\n") },
    { key: "logs/service.parquet", bytes: parquet },
    { key: "logs/_metadata.ndjson.gz", bytes: gzipSync('{"service":"metadata","status":0}\n') },
  ];
  let signedRequests = 0;
  let invalidSignatures = 0;
  const server = createHttpServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    if (request.headers.authorization?.startsWith("AWS4-HMAC-SHA256 ")) {
      signedRequests += 1;
      if (!verifyS3Signature(url, request.headers)) invalidSignatures += 1;
    }
    if (url.pathname === "/logs-bucket" && url.searchParams.get("list-type") === "2") {
      const keys = records.filter((record) => record.key.startsWith(url.searchParams.get("prefix") ?? ""));
      response.writeHead(200, { "content-type": "application/xml" });
      response.end(`<ListBucketResult>${keys.map((record) => `<Contents><Key>${record.key}</Key><Size>${record.bytes.length}</Size></Contents>`).join("")}<IsTruncated>false</IsTruncated></ListBucketResult>`);
      return;
    }
    const key = url.pathname.replace(/^\/logs-bucket\//, "");
    const record = records.find((entry) => entry.key === decodeURIComponent(key));
    if (!record) {
      response.writeHead(404, { "content-type": "application/xml" });
      response.end("<Error><Code>NoSuchKey</Code></Error>");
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
      });
    });
  });
}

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
