import assert from "node:assert/strict";
import { createPrivateKey, X509Certificate } from "node:crypto";
import { request as httpsRequest, Agent } from "node:https";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function basicAuthorization(username, password) {
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

function tlsJsonRequest(server, path, { method = "GET", authorization, body } = {}) {
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return new Promise((resolve, reject) => {
    const agent = new Agent({ rejectUnauthorized: false });
    const request = httpsRequest({
      host: "127.0.0.1",
      port: address.port,
      path,
      method,
      agent,
      headers: {
        ...(authorization ? { authorization } : {}),
        ...(body === undefined ? {} : { "content-type": "application/json" }),
      },
    }, (response) => {
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        agent.destroy();
        resolve({ status: response.statusCode, body: text ? JSON.parse(text) : undefined });
      });
    });
    request.on("error", reject);
    request.end(body === undefined ? undefined : JSON.stringify(body));
  });
}

test("Kibana and node enrollment return Elasticsearch 9.6 TLS payloads", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-enrollment-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  await writeFile(join(configPath, "elasticsearch.yml"), "xpack.security.enrollment.enabled: true\n");
  const options = {
    dataPath,
    configPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-elastic-password",
  };
  let server;
  try {
    server = await listenElasticsearchServer(options);
    const elastic = basicAuthorization("elastic", "test-elastic-password");

    const unauthenticated = await tlsJsonRequest(server, "/_security/enroll/kibana");
    assert.equal(unauthenticated.status, 401);

    const kibanaEnrollment = await tlsJsonRequest(server, "/_security/enroll/kibana", { authorization: elastic });
    assert.equal(kibanaEnrollment.status, 200);
    assert.match(kibanaEnrollment.body.token.name, /^enroll-process-token-\d+$/);
    assert.equal(new X509Certificate(Buffer.from(kibanaEnrollment.body.http_ca, "base64")).ca, true);

    const kibanaAuth = await tlsJsonRequest(server, "/_security/_authenticate", {
      authorization: `Bearer ${kibanaEnrollment.body.token.value}`,
    });
    assert.equal(kibanaAuth.status, 200);
    assert.equal(kibanaAuth.body.username, "elastic/kibana");

    const nodeEnrollment = await tlsJsonRequest(server, "/_security/enroll/node", { authorization: elastic });
    assert.equal(nodeEnrollment.status, 200);
    const httpCa = new X509Certificate(Buffer.from(nodeEnrollment.body.http_ca_cert, "base64"));
    const transportCa = new X509Certificate(Buffer.from(nodeEnrollment.body.transport_ca_cert, "base64"));
    const transportCertificate = new X509Certificate(Buffer.from(nodeEnrollment.body.transport_cert, "base64"));
    assert.equal(httpCa.ca, true);
    assert.equal(transportCa.ca, true);
    assert.equal(transportCertificate.ca, false);
    const httpCaKey = createPrivateKey({ key: Buffer.from(nodeEnrollment.body.http_ca_key, "base64"), format: "der", type: "pkcs8" });
    const transportKey = createPrivateKey({ key: Buffer.from(nodeEnrollment.body.transport_key, "base64"), format: "der", type: "pkcs8" });
    assert.equal(httpCa.checkPrivateKey(httpCaKey), true);
    assert.equal(transportCertificate.checkPrivateKey(transportKey), true);
    assert.ok(nodeEnrollment.body.nodes_addresses.some((address) => address.includes("127.0.0.1")));

    const roleRequest = await tlsJsonRequest(server, "/_security/role/enrollment-reader", {
      method: "PUT",
      authorization: elastic,
      body: { cluster: ["read_security"], indices: [] },
    });
    assert.equal(roleRequest.status, 200);

    const userRequest = await tlsJsonRequest(server, "/_security/user/enrollment-reader", {
      method: "PUT",
      authorization: elastic,
      body: { password: "test-reader-password", roles: ["enrollment-reader"] },
    });
    assert.equal(userRequest.status, 200);

    const restrictedAuthorization = basicAuthorization("enrollment-reader", "test-reader-password");
    const restricted = await tlsJsonRequest(server, "/_security/enroll/kibana", { authorization: restrictedAuthorization });
    assert.equal(restricted.status, 403);
    const restrictedNode = await tlsJsonRequest(server, "/_security/enroll/node", { authorization: restrictedAuthorization });
    assert.equal(restrictedNode.status, 403);

    const suppliedPemPaths = {
      httpTlsCertificate: join(dataPath, "security/http/http.crt"),
      httpTlsPrivateKey: join(dataPath, "security/http/http.key"),
      httpTlsEnrollmentCaCertificate: join(dataPath, "security/http/http-ca.crt"),
      httpTlsEnrollmentCaPrivateKey: join(dataPath, "security/http/http-ca.key"),
      transportTlsCertificate: join(dataPath, "security/transport/transport.crt"),
      transportTlsPrivateKey: join(dataPath, "security/transport/transport.key"),
      transportTlsCa: join(dataPath, "security/transport/transport-ca.crt"),
      transportTlsEnrollmentCaCertificate: join(dataPath, "security/transport/transport-ca.crt"),
    };
    await close(server);
    server = undefined;
    server = await listenElasticsearchServer({ ...options, ...suppliedPemPaths });
    const suppliedPemNodeEnrollment = await tlsJsonRequest(server, "/_security/enroll/node", { authorization: elastic });
    assert.equal(suppliedPemNodeEnrollment.status, 200);
    assert.equal(new X509Certificate(Buffer.from(suppliedPemNodeEnrollment.body.http_ca_cert, "base64")).ca, true);
  } finally {
    if (server) await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("enrollment mode is disabled unless configured", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-enrollment-disabled-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-elastic-password",
    httpTls: false,
  });
  try {
    const address = server.address();
    const response = await fetch(`http://127.0.0.1:${address.port}/_security/enroll/kibana`, {
      headers: { authorization: basicAuthorization("elastic", "test-elastic-password") },
    });
    assert.equal(response.status, 403);
    assert.match((await response.json()).error.reason, /Enrollment mode is not enabled/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
