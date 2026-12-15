import assert from "node:assert/strict";
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { writeTypeScriptSecureSettingsKeystore } from "../dist/core/secure-settings.js";

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function basicAuthorization(username, password) {
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

function certificateBase64(pem) {
  return Buffer.from(pem.match(/-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----/)?.[1]?.replace(/\s/g, "") ?? "", "base64").toString("base64");
}

async function jsonRequest(baseUrl, path, { method = "GET", body, authorization }) {
  return fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      ...(body === undefined ? {} : { "content-type": "application/json" }),
      ...(authorization === undefined ? {} : { authorization }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
}

test("delegate PKI validates certificate chains, applies mappings, and issues realm-aware tokens", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-pki-delegation-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  for (const name of ["root-ca.pem", "intermediate-ca.pem", "client-cert.pem", "server-only-cert.pem"]) {
    await copyFile(fileURLToPath(new URL(`./fixtures/pki/${name}`, import.meta.url)), join(configPath, name));
  }
  await writeFile(join(configPath, "elasticsearch.yml"), [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        pki:",
    "          delegated:",
    "            order: 0",
    "            delegation:",
    "              enabled: true",
    "            certificate_authorities:",
    "              - root-ca.pem",
    "",
  ].join("\n"));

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
  context.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const elastic = basicAuthorization("elastic", "test-elastic-password");

  const role = await jsonRequest(baseUrl, "/_security/role/pki-delegated-monitor", {
    method: "PUT",
    authorization: elastic,
    body: { cluster: ["monitor"], indices: [] },
  });
  assert.equal(role.status, 200);
  const roleMapping = await jsonRequest(baseUrl, "/_security/role_mapping/by_delegating_user", {
    method: "PUT",
    authorization: elastic,
    body: {
      enabled: true,
      metadata: {},
      roles: ["pki-delegated-monitor"],
      rules: { field: { "metadata.pki_delegated_by_user": "elastic" } },
    },
  });
  assert.equal(roleMapping.status, 200);

  const restrictedRole = await jsonRequest(baseUrl, "/_security/role/pki-without-delegation", {
    method: "PUT",
    authorization: elastic,
    body: { cluster: ["monitor"], indices: [] },
  });
  assert.equal(restrictedRole.status, 200);
  const restrictedUser = await jsonRequest(baseUrl, "/_security/user/pki-proxy", {
    method: "PUT",
    authorization: elastic,
    body: { password: "test-proxy-password", roles: ["pki-without-delegation"] },
  });
  assert.equal(restrictedUser.status, 200);

  const clientCertificate = await readFile(join(configPath, "client-cert.pem"), "utf8");
  const intermediateCertificate = await readFile(join(configPath, "intermediate-ca.pem"), "utf8");
  const chain = [certificateBase64(clientCertificate), certificateBase64(intermediateCertificate)];
  const restricted = await jsonRequest(baseUrl, "/_security/delegate_pki", {
    method: "POST",
    authorization: basicAuthorization("pki-proxy", "test-proxy-password"),
    body: { x509_certificate_chain: chain },
  });
  assert.equal(restricted.status, 403);

  const unordered = await jsonRequest(baseUrl, "/_security/delegate_pki", {
    method: "POST",
    authorization: elastic,
    body: { x509_certificate_chain: [...chain].reverse() },
  });
  assert.equal(unordered.status, 400);
  assert.match((await unordered.json()).error.reason, /ordered chain/);

  const serverOnlyCertificate = await readFile(join(configPath, "server-only-cert.pem"), "utf8");
  const wrongUsage = await jsonRequest(baseUrl, "/_security/delegate_pki", {
    method: "POST",
    authorization: elastic,
    body: {
      x509_certificate_chain: [certificateBase64(serverOnlyCertificate), chain[1]],
    },
  });
  assert.equal(wrongUsage.status, 401);

  const delegated = await jsonRequest(baseUrl, "/_security/delegate_pki", {
    method: "POST",
    authorization: elastic,
    body: { x509_certificate_chain: chain },
  });
  const delegatedText = await delegated.text();
  assert.equal(delegated.status, 200, delegatedText);
  const delegatedBody = JSON.parse(delegatedText);
  assert.equal(delegatedBody.type, "Bearer");
  assert.equal(delegatedBody.expires_in, 1200);
  assert.deepEqual(delegatedBody.authentication.roles, ["pki-delegated-monitor"]);
  assert.deepEqual(delegatedBody.authentication.authentication_realm, { name: "delegated", type: "pki" });
  assert.deepEqual(delegatedBody.authentication.lookup_realm, { name: "delegated", type: "pki" });
  assert.equal(delegatedBody.authentication.metadata.pki_dn, "O=TypeScript Test, OU=Search, CN=PKI Test User");
  assert.equal(delegatedBody.authentication.metadata.pki_delegated_by_user, "elastic");
  assert.equal(delegatedBody.authentication.metadata.pki_delegated_by_realm, "native");
  assert.match(delegatedBody.authentication.metadata.pki_cert_fingerprint, /^[a-f0-9]{64}$/);
  assert.match(delegatedBody.authentication.metadata.pki_public_key_fingerprint, /^[a-f0-9]{64}$/);

  const authenticated = await jsonRequest(baseUrl, "/_security/_authenticate", {
    authorization: `Bearer ${delegatedBody.access_token}`,
  });
  const authenticatedText = await authenticated.text();
  assert.equal(authenticated.status, 200, authenticatedText);
  const authenticatedBody = JSON.parse(authenticatedText);
  assert.equal(authenticatedBody.username, "PKI Test User");
  assert.equal(authenticatedBody.authentication_type, "token");
  assert.deepEqual(authenticatedBody.authentication_realm, { name: "delegated", type: "pki" });
  assert.deepEqual(authenticatedBody.lookup_realm, { name: "delegated", type: "pki" });
  assert.deepEqual(authenticatedBody.metadata, delegatedBody.authentication.metadata);
});

test("delegate PKI loads protected PKCS#12 truststores from secure settings", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-pki-pkcs12-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  for (const name of ["root-ca.p12", "intermediate-ca.pem", "client-cert.pem"]) {
    await copyFile(fileURLToPath(new URL(`./fixtures/pki/${name}`, import.meta.url)), join(configPath, name));
  }
  await writeFile(join(configPath, "elasticsearch.yml"), [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        pki:",
    "          pkcs12:",
    "            order: 0",
    "            delegation:",
    "              enabled: true",
    "            truststore:",
    "              path: root-ca.p12",
    "              type: PKCS12",
    "",
  ].join("\n"));
  await writeTypeScriptSecureSettingsKeystore(configPath, "test-keystore-password", {
    "xpack.security.authc.realms.pki.pkcs12.truststore.secure_password": "test-password",
  });

  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-elastic-password",
    secureSettingsPassword: "test-keystore-password",
    httpTls: false,
  });
  context.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const authorization = basicAuthorization("elastic", "test-elastic-password");
  const clientCertificate = await readFile(join(configPath, "client-cert.pem"), "utf8");
  const intermediateCertificate = await readFile(join(configPath, "intermediate-ca.pem"), "utf8");
  const delegated = await jsonRequest(baseUrl, "/_security/delegate_pki", {
    method: "POST",
    authorization,
    body: {
      x509_certificate_chain: [certificateBase64(clientCertificate), certificateBase64(intermediateCertificate)],
    },
  });
  const delegatedText = await delegated.text();
  assert.equal(delegated.status, 200, delegatedText);
  const response = JSON.parse(delegatedText);
  assert.deepEqual(response.authentication.authentication_realm, { name: "pkcs12", type: "pki" });
});
