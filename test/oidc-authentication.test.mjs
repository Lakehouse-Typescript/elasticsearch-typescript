import assert from "node:assert/strict";
import { createServer as createHttpServer } from "node:http";
import { generateKeyPairSync, sign } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { loadOidcRealms } from "../dist/core/oidc.js";
import { writeTypeScriptSecureSettingsKeystore } from "../dist/core/secure-settings.js";

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function basicAuthorization(username, password) {
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

async function jsonRequest(baseUrl, path, { method = "GET", body, authorization } = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      ...(body === undefined ? {} : { "content-type": "application/json" }),
      ...(authorization === undefined ? {} : { authorization }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : undefined };
}

function signedJwt(privateKey, claims, { algorithm = "RS256", keyId = "test-idp-key" } = {}) {
  const header = Buffer.from(JSON.stringify({ alg: algorithm, ...(keyId ? { kid: keyId } : {}), typ: "JWT" })).toString("base64url");
  const payload = Buffer.from(JSON.stringify(claims)).toString("base64url");
  const signingInput = `${header}.${payload}`;
  const signingAlgorithm = algorithm === "ES512" ? "sha512" : "RSA-SHA256";
  const signature = algorithm === "ES512"
    ? sign(signingAlgorithm, Buffer.from(signingInput), { key: privateKey, dsaEncoding: "ieee-p1363" })
    : sign(signingAlgorithm, Buffer.from(signingInput), privateKey);
  return `${signingInput}.${signature.toString("base64url")}`;
}

function oauthBasicAuthorization(clientId, clientSecret) {
  const formEncode = (value) => new URLSearchParams([["value", value]]).toString().slice("value=".length);
  return `Basic ${Buffer.from(`${formEncode(clientId)}:${formEncode(clientSecret)}`).toString("base64")}`;
}

test("OIDC prepare, authenticate, refresh, and logout match the 9.6 flow", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-oidc-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const publicJwk = { ...publicKey.export({ format: "jwk" }), kid: "test-idp-key", use: "sig", alg: "RS256" };
  const { privateKey: ecdsaPrivateKey, publicKey: ecdsaPublicKey } = generateKeyPairSync("ec", { namedCurve: "secp521r1" });
  const ecdsaPublicJwk = { ...ecdsaPublicKey.export({ format: "jwk" }), use: "sig", key_ops: ["verify"], alg: "ES512" };
  let issuer;
  let callbackNonce;
  let providerRequestCount = 0;
  const provider = createHttpServer(async (request, response) => {
    providerRequestCount += 1;
    if (request.url === "/jwks" && request.method === "GET") {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ keys: [publicJwk, ecdsaPublicJwk] }));
      return;
    }
    if (request.url === "/token" && request.method === "POST") {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const form = new URLSearchParams(Buffer.concat(chunks).toString("utf8"));
      assert.equal(form.get("grant_type"), "authorization_code");
      const code = form.get("code");
      const isEcdsaRealm = code === "ec-authorization-code-1";
      assert.equal(request.headers.authorization, isEcdsaRealm
        ? oauthBasicAuthorization("ec-client", "ec-client-secret")
        : oauthBasicAuthorization("typescript:client +test", "test:client secret%"));
      const now = Math.floor(Date.now() / 1000);
      const claims = {
        iss: issuer,
        aud: isEcdsaRealm ? "ec-client" : "typescript:client +test",
        sub: isEcdsaRealm ? "ec-user-1" : "oidc-user-1",
        nonce: callbackNonce,
        iat: now,
        exp: now + 300,
        groups: ["operations"],
        name: "OIDC Example User",
        email: "oidc-user@example.test",
      };
      if (code === "authorization-code-bad-azp") claims.azp = "another-client";
      const idToken = isEcdsaRealm
        ? signedJwt(ecdsaPrivateKey, claims, { algorithm: "ES512", keyId: "" })
        : signedJwt(privateKey, claims);
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ access_token: "provider-access-token", token_type: "Bearer", id_token: idToken }));
      return;
    }
    if (request.url === "/userinfo" && request.method === "GET") {
      assert.equal(request.headers.authorization, "Bearer provider-access-token");
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ sub: "oidc-user-1", department: "engineering" }));
      return;
    }
    response.writeHead(404, { "content-type": "application/json" });
    response.end(JSON.stringify({ error: "not_found" }));
  });
  provider.listen(0, "127.0.0.1");
  await once(provider, "listening");
  const providerAddress = provider.address();
  assert.ok(providerAddress && typeof providerAddress !== "string");
  issuer = `http://127.0.0.1:${providerAddress.port}`;

  const realmConfig = [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        oidc:",
    "          example:",
    "            order: 0",
    "            rp:",
    "              client_id: 'typescript:client +test'",
    "              redirect_uri: http://client.example.test/callback",
    "              response_type: code",
    "              requested_scopes: [openid, profile, email]",
    "              signature_algorithm: RS256",
    "              client_auth_method: client_secret_basic",
    "              post_logout_redirect_uri: http://client.example.test/logout",
    `            op:`,
    `              issuer: ${issuer}`,
    `              authorization_endpoint: ${issuer}/authorize`,
    `              token_endpoint: ${issuer}/token`,
    `              userinfo_endpoint: ${issuer}/userinfo`,
    `              endsession_endpoint: ${issuer}/logout`,
    `              jwkset_path: ${issuer}/jwks`,
    "          es512:",
    "            order: 1",
    "            rp:",
    "              client_id: ec-client",
    "              redirect_uri: http://client.example.test/ec-callback",
    "              response_type: code",
    "              signature_algorithm: ES512",
    "            op:",
    `              issuer: ${issuer}`,
    `              authorization_endpoint: ${issuer}/authorize`,
    `              token_endpoint: ${issuer}/token`,
    `              jwkset_path: ${issuer}/jwks`,
    "",
  ].join("\n");
  await writeFile(join(configPath, "elasticsearch.yml"), realmConfig);
  await writeTypeScriptSecureSettingsKeystore(configPath, "test-keystore-password", {
    "xpack.security.authc.realms.oidc.example.rp.client_secret": "test:client secret%",
    "xpack.security.authc.realms.oidc.es512.rp.client_secret": "ec-client-secret",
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
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const elastic = basicAuthorization("elastic", "test-elastic-password");
  try {
    const role = await jsonRequest(baseUrl, "/_security/role/oidc-reader", {
      method: "PUT",
      authorization: elastic,
      body: { cluster: ["monitor"], indices: [] },
    });
    assert.equal(role.status, 200);
    const roleMapping = await jsonRequest(baseUrl, "/_security/role_mapping/oidc-groups", {
      method: "PUT",
      authorization: elastic,
      body: {
        enabled: true,
        metadata: {},
        roles: ["oidc-reader"],
        rules: { field: { groups: "operations" } },
      },
    });
    assert.equal(roleMapping.status, 200);

    const prepared = await jsonRequest(baseUrl, "/_security/oidc/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", login_hint: "oidc-user@example.test" },
    });
    assert.equal(prepared.status, 200, JSON.stringify(prepared.body));
    const redirect = new URL(prepared.body.redirect);
    assert.equal(redirect.searchParams.get("response_type"), "code");
    assert.equal(redirect.searchParams.get("scope"), "openid profile email");
    assert.equal(redirect.searchParams.get("login_hint"), "oidc-user@example.test");
    assert.equal(redirect.searchParams.get("state"), prepared.body.state);
    assert.equal(redirect.searchParams.get("nonce"), prepared.body.nonce);

    callbackNonce = prepared.body.nonce;
    const callback = new URL("http://client.example.test/callback");
    callback.searchParams.set("code", "authorization-code-1");
    callback.searchParams.set("state", prepared.body.state);
    const callbackWithWrongIssuer = new URL(callback);
    callbackWithWrongIssuer.searchParams.set("iss", `${issuer}/wrong`);
    const providerRequestsBeforeWrongIssuer = providerRequestCount;
    const wrongIssuer = await jsonRequest(baseUrl, "/_security/oidc/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        redirect_uri: callbackWithWrongIssuer.toString(),
        state: prepared.body.state,
        nonce: prepared.body.nonce,
        realm: "example",
      },
    });
    assert.equal(wrongIssuer.status, 401);
    assert.equal(providerRequestCount, providerRequestsBeforeWrongIssuer);

    const authenticated = await jsonRequest(baseUrl, "/_security/oidc/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { redirect_uri: callback.toString(), state: prepared.body.state, nonce: prepared.body.nonce, realm: "example" },
    });
    assert.equal(authenticated.status, 200, JSON.stringify(authenticated.body));
    assert.equal(authenticated.body.username, "oidc-user-1");
    assert.equal(authenticated.body.expires_in, 1200);
    assert.deepEqual(authenticated.body.authentication.roles, ["oidc-reader"]);
    assert.deepEqual(authenticated.body.authentication.authentication_realm, { name: "example", type: "oidc" });
    assert.equal(authenticated.body.authentication.metadata["oidc(department)"], "engineering");

    const callbackWithWrongAuthorizedParty = new URL(callback);
    callbackWithWrongAuthorizedParty.searchParams.set("code", "authorization-code-bad-azp");
    const wrongAuthorizedParty = await jsonRequest(baseUrl, "/_security/oidc/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        redirect_uri: callbackWithWrongAuthorizedParty.toString(),
        state: prepared.body.state,
        nonce: prepared.body.nonce,
        realm: "example",
      },
    });
    assert.equal(wrongAuthorizedParty.status, 401);

    const rejectedNonce = await jsonRequest(baseUrl, "/_security/oidc/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { redirect_uri: callback.toString(), state: prepared.body.state, nonce: "wrong-nonce", realm: "example" },
    });
    assert.equal(rejectedNonce.status, 401);

    const authResponse = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${authenticated.body.access_token}`,
    });
    assert.equal(authResponse.status, 200);
    assert.equal(authResponse.body.username, "oidc-user-1");
    assert.deepEqual(authResponse.body.authentication_realm, { name: "example", type: "oidc" });

    const refreshed = await jsonRequest(baseUrl, "/_security/oauth2/token", {
      method: "POST",
      authorization: elastic,
      body: { grant_type: "refresh_token", refresh_token: authenticated.body.refresh_token },
    });
    assert.equal(refreshed.status, 200);
    assert.notEqual(refreshed.body.access_token, authenticated.body.access_token);
    assert.notEqual(refreshed.body.refresh_token, authenticated.body.refresh_token);

    const loggedOut = await jsonRequest(baseUrl, "/_security/oidc/logout", {
      method: "POST",
      authorization: elastic,
      body: { token: refreshed.body.access_token, refresh_token: refreshed.body.refresh_token },
    });
    assert.equal(loggedOut.status, 200);
    const logoutRedirect = new URL(loggedOut.body.redirect);
    assert.equal(logoutRedirect.origin, issuer);
    assert.equal(logoutRedirect.pathname, "/logout");
    assert.equal(logoutRedirect.searchParams.get("post_logout_redirect_uri"), "http://client.example.test/logout");

    const invalidated = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${refreshed.body.access_token}`,
    });
    assert.equal(invalidated.status, 401);

    const preparedEcdsa = await jsonRequest(baseUrl, "/_security/oidc/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "es512" },
    });
    assert.equal(preparedEcdsa.status, 200, JSON.stringify(preparedEcdsa.body));
    callbackNonce = preparedEcdsa.body.nonce;
    const ecdsaCallback = new URL("http://client.example.test/ec-callback");
    ecdsaCallback.searchParams.set("code", "ec-authorization-code-1");
    ecdsaCallback.searchParams.set("state", preparedEcdsa.body.state);
    const ecdsaAuthenticated = await jsonRequest(baseUrl, "/_security/oidc/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        redirect_uri: ecdsaCallback.toString(),
        state: preparedEcdsa.body.state,
        nonce: preparedEcdsa.body.nonce,
        realm: "es512",
      },
    });
    assert.equal(ecdsaAuthenticated.status, 200, JSON.stringify(ecdsaAuthenticated.body));
    assert.equal(ecdsaAuthenticated.body.username, "ec-user-1");
    assert.ok(providerRequestCount >= 3);
  } finally {
    await close(server);
    await close(provider);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("OIDC realms validate realm order and remote JWK URLs", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-oidc-config-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const secureSettings = new Map([
    ["xpack.security.authc.realms.oidc.example.rp.client_secret", Buffer.from("client-secret")],
  ]);
  const writeConfig = async (order, jwkSetPath) => writeFile(join(configPath, "elasticsearch.yml"), [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        oidc:",
    "          example:",
    `            order: ${order}`,
    "            rp:",
    "              client_id: client",
    "              redirect_uri: https://client.example.test/callback",
    "              response_type: code",
    "            op:",
    "              issuer: https://idp.example.test",
    "              authorization_endpoint: https://idp.example.test/authorize",
    "              token_endpoint: https://idp.example.test/token",
    `              jwkset_path: '${jwkSetPath}'`,
  ].join("\n"));
  try {
    await writeConfig("not-an-integer", "https://idp.example.test/jwks");
    await assert.rejects(loadOidcRealms(configPath, secureSettings), /32-bit integer/u);
    await writeConfig(-1, "https://idp.example.test/jwks");
    const negativeOrderRealms = await loadOidcRealms(configPath, secureSettings);
    assert.equal(negativeOrderRealms[0].order, -1);
    await writeConfig(2_147_483_648, "https://idp.example.test/jwks");
    await assert.rejects(loadOidcRealms(configPath, secureSettings), /32-bit integer/u);
    await writeConfig(0, "ftp://idp.example.test/jwks");
    await assert.rejects(loadOidcRealms(configPath, secureSettings), /HTTP or HTTPS URL/u);
    await writeConfig(7, "https://idp.example.test/jwks");
    const realms = await loadOidcRealms(configPath, secureSettings);
    assert.equal(realms.length, 1);
    assert.equal(realms[0].order, 7);
    assert.equal(realms[0].jwkSetPath, "https://idp.example.test/jwks");
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});
