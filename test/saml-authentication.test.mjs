import assert from "node:assert/strict";
import { createPublicKey, createSign } from "node:crypto";
import { once } from "node:events";
import { readFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { deflateRawSync, inflateRawSync } from "node:zlib";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import test from "node:test";

import { SignedXml } from "xml-crypto";
import { listenElasticsearchServer } from "../dist/index.js";
import { writeTypeScriptSecureSettingsKeystore } from "../dist/core/secure-settings.js";
import {
  authenticateSamlResponse,
  buildSamlLogoutRedirect,
  completeSamlLogout,
  invalidateSamlSession,
  loadSamlRealms,
  prepareSamlAuthentication,
  samlServiceProviderMetadata,
} from "../dist/core/saml.js";

const fixtures = join(process.cwd(), "test", "fixtures", "saml");
const idpEntityId = "https://idp.example.test/entity";
const spEntityId = "https://service.example.test";
const spAcs = "https://service.example.test/saml/acs";
const spLogout = "https://service.example.test/saml/logout";
const require = createRequire(import.meta.url);
const encryptXml = promisify(require("xml-encryption").encrypt);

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

function escapeXml(value) {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&apos;");
}

function signedXml(xml, privateKey, certificate, xpath) {
  const signer = new SignedXml({
    privateKey,
    publicCert: certificate,
    canonicalizationAlgorithm: "http://www.w3.org/2001/10/xml-exc-c14n#",
    signatureAlgorithm: "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256",
  });
  signer.addReference({
    xpath,
    digestAlgorithm: "http://www.w3.org/2001/04/xmlenc#sha256",
    transforms: [
      "http://www.w3.org/2000/09/xmldsig#enveloped-signature",
      "http://www.w3.org/2001/10/xml-exc-c14n#",
    ],
  });
  signer.computeSignature(xml, { location: { reference: xpath, action: "append" } });
  return signer.getSignedXml();
}

function authenticationResponse({
  requestId,
  assertionId,
  username = "user03",
  sessionIndex = "session-1",
  attributeStatementContent,
  includeNameId = true,
  authnStatementContent,
  subjectConfirmationContent,
}) {
  const now = new Date();
  const issueInstant = now.toISOString();
  const notBefore = new Date(now.getTime() - 60_000).toISOString();
  const notOnOrAfter = new Date(now.getTime() + 300_000).toISOString();
  return [
    `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_response-${assertionId}" Version="2.0" IssueInstant="${issueInstant}" Destination="${spAcs}" InResponseTo="${requestId}">`,
    `<saml:Issuer>${idpEntityId}</saml:Issuer>`,
    `<samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status>`,
    `<saml:Assertion ID="_${assertionId}" Version="2.0" IssueInstant="${issueInstant}">`,
    `<saml:Issuer>${idpEntityId}</saml:Issuer>`,
    `<saml:Subject>${includeNameId ? `<saml:NameID Format="urn:oasis:names:tc:SAML:2.0:nameid-format:persistent">${username}-nameid</saml:NameID>` : ""}`,
    `${subjectConfirmationContent ?? `<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="${requestId}" Recipient="${spAcs}" NotOnOrAfter="${notOnOrAfter}"/></saml:SubjectConfirmation>`}</saml:Subject>`,
    `<saml:Conditions NotBefore="${notBefore}" NotOnOrAfter="${notOnOrAfter}"><saml:AudienceRestriction><saml:Audience>${spEntityId}</saml:Audience></saml:AudienceRestriction></saml:Conditions>`,
    authnStatementContent ?? `<saml:AuthnStatement AuthnInstant="${issueInstant}" SessionIndex="${sessionIndex}"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>`,
    `<saml:AttributeStatement>`,
    attributeStatementContent ?? [
      `<saml:Attribute Name="uid"><saml:AttributeValue>${escapeXml(username)}</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="groups"><saml:AttributeValue>operations,staff</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="displayName"><saml:AttributeValue>User03 Example</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="mail"><saml:AttributeValue>user03@example.test</saml:AttributeValue></saml:Attribute>`,
    ].join(""),
    `</saml:AttributeStatement>`,
    `</saml:Assertion>`,
    `</samlp:Response>`,
  ].join("");
}

function logoutResponse({ requestId, id, destination = spLogout }) {
  const issueInstant = new Date().toISOString();
  return [
    `<samlp:LogoutResponse xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_${id}" Version="2.0" IssueInstant="${issueInstant}"${destination ? ` Destination="${destination}"` : ""} InResponseTo="${requestId}">`,
    `<saml:Issuer>${idpEntityId}</saml:Issuer>`,
    `<samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status>`,
    `</samlp:LogoutResponse>`,
  ].join("");
}

test("SAML prepare, signed response and assertion authentication, session logout, and metadata work", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-saml-"));
  const configPath = join(dataPath, "config");
  const metadataPath = join(configPath, "saml", "idp-metadata.xml");
  await mkdir(dirname(metadataPath), { recursive: true });
  const idpPrivateKey = await readFile(join(fixtures, "idp-key.pem"));
  const idpCertificate = await readFile(join(fixtures, "idp-cert.pem"), "utf8");
  const encryptionKeystoreSetting = "xpack.security.authc.realms.saml.example.encryption.keystore.secure_password";
  const encryptionSecureSettings = new Map([[encryptionKeystoreSetting, Buffer.from("changeit")]]);
  const encodedCertificate = idpCertificate.match(/-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----/u)[1]
    .replace(/\s+/gu, "");
  await writeFile(metadataPath, [
    `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" xmlns:ds="http://www.w3.org/2000/09/xmldsig#" entityID="${idpEntityId}">`,
    `<md:IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">`,
    `<md:KeyDescriptor use="signing"><ds:KeyInfo><ds:X509Data><ds:X509Certificate>${encodedCertificate}</ds:X509Certificate></ds:X509Data></ds:KeyInfo></md:KeyDescriptor>`,
    `<md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="https://idp.example.test/sso"/>`,
    `<md:SingleLogoutService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="https://idp.example.test/slo"/>`,
    `</md:IDPSSODescriptor></md:EntityDescriptor>`,
  ].join(""));
  await writeFile(join(configPath, "elasticsearch.yml"), [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        saml:",
    "          example:",
    "            order: 10",
    "            idp.metadata.path: saml/idp-metadata.xml",
    `            idp.entity_id: ${idpEntityId}`,
    `            sp.entity_id: ${spEntityId}`,
    `            sp.acs: ${spAcs}`,
    `            sp.logout: ${spLogout}`,
    "            req_authn_context_class_ref: urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport",
    "            exclude_roles: [saml-blocked]",
    "            encryption.keystore.path: saml/saml-signing.p12",
    "            encryption.keystore.alias: saml-signing",
    "            attributes.principal: uid",
    "            attributes.groups: groups",
    "            attributes.name: displayName",
    "            attributes.mail: mail",
    "            attribute_delimiters.groups: ','",
  ].join("\n"));
  await writeFile(join(configPath, "saml", "saml-signing.p12"), await readFile(join(fixtures, "saml-signing.p12")));
  await writeTypeScriptSecureSettingsKeystore(configPath, "test-keystore-password", {
    [encryptionKeystoreSetting]: "changeit",
  });
  const realms = await loadSamlRealms(configPath, encryptionSecureSettings);
  assert.equal(realms.length, 1);
  assert.equal(realms[0].metadata.entryPoint, "https://idp.example.test/sso");
  assert.equal(realms[0].metadata.logoutUrl, "https://idp.example.test/slo");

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
    const role = await jsonRequest(baseUrl, "/_security/role/saml-reader", {
      method: "PUT",
      authorization: elastic,
      body: { cluster: ["monitor"], indices: [] },
    });
    assert.equal(role.status, 200, JSON.stringify(role.body));
    const excludedRole = await jsonRequest(baseUrl, "/_security/role/saml-blocked", {
      method: "PUT",
      authorization: elastic,
      body: { cluster: ["monitor"], indices: [] },
    });
    assert.equal(excludedRole.status, 200, JSON.stringify(excludedRole.body));
    const roleMapping = await jsonRequest(baseUrl, "/_security/role_mapping/saml-groups", {
      method: "PUT",
      authorization: elastic,
      body: {
        enabled: true,
        metadata: {},
        roles: ["saml-reader", "saml-blocked"],
        rules: { field: { groups: "operations" } },
      },
    });
    assert.equal(roleMapping.status, 200, JSON.stringify(roleMapping.body));

    const metadata = await jsonRequest(baseUrl, "/_security/saml/metadata/example", { authorization: elastic });
    assert.equal(metadata.status, 200, JSON.stringify(metadata.body));
    assert.match(metadata.body.metadata, /EntityDescriptor/u);
    assert.match(metadata.body.metadata, new RegExp(spAcs.replaceAll(".", "\\."), "u"));

    const prepared = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", relay_state: "signin" },
    });
    assert.equal(prepared.status, 200, JSON.stringify(prepared.body));
    assert.equal(prepared.body.realm, "example");
    const authnRedirect = new URL(prepared.body.redirect);
    assert.equal(authnRedirect.origin, "https://idp.example.test");
    assert.equal(authnRedirect.pathname, "/sso");
    assert.equal(authnRedirect.searchParams.get("RelayState"), "signin");
    const authnRequest = inflateRawSync(Buffer.from(authnRedirect.searchParams.get("SAMLRequest"), "base64")).toString("utf8");
    assert.match(authnRequest, new RegExp(prepared.body.id.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&"), "u"));
    assert.match(authnRequest, new RegExp(spAcs.replaceAll(".", "\\."), "u"));

    const buildResponse = (
      requestId,
      assertionId,
      sessionIndex,
      signatureTarget = "//*[local-name(.)='Assertion']",
      attributeStatementContent,
      includeNameId = true,
      authnStatementContent,
      subjectConfirmationContent,
    ) => {
      const unsigned = authenticationResponse({ requestId, assertionId, sessionIndex, attributeStatementContent, includeNameId, authnStatementContent, subjectConfirmationContent });
      const signed = signedXml(unsigned, idpPrivateKey, idpCertificate, signatureTarget);
      return Buffer.from(signed, "utf8").toString("base64");
    };
    const unsignedResponse = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content: Buffer.from(authenticationResponse({ requestId: prepared.body.id, assertionId: "unsigned-assertion" })).toString("base64"), ids: [prepared.body.id], realm: "example" },
    });
    assert.equal(unsignedResponse.status, 401);

    const content = buildResponse(prepared.body.id, "assertion-1", "session-1");
    const wrongDestinationXml = Buffer.from(content, "base64").toString("utf8").replace(spAcs, "https://attacker.example.test/acs");
    const wrongDestination = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content: Buffer.from(wrongDestinationXml).toString("base64"), ids: [prepared.body.id], realm: "example" },
    });
    assert.equal(wrongDestination.status, 401);

    const wrongRequestId = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content: buildResponse(prepared.body.id, "wrong-id-assertion", "session-1"), ids: ["another-request"], realm: "example" },
    });
    assert.equal(wrongRequestId.status, 401);

    const authenticated = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content, ids: [prepared.body.id], realm: "example" },
    });
    assert.equal(authenticated.status, 200, JSON.stringify(authenticated.body));
    assert.equal(authenticated.body.username, "user03");
    assert.equal(authenticated.body.realm, "example");
    assert.equal(authenticated.body.in_response_to, prepared.body.id);
    assert.deepEqual(authenticated.body.authentication.roles, ["saml-reader"]);
    assert.deepEqual(authenticated.body.authentication.authentication_realm, { name: "example", type: "saml" });
    assert.deepEqual(authenticated.body.authentication.metadata["saml(groups)"], ["operations,staff"]);
    assert.equal(authenticated.body.authentication.metadata.saml_nameid, "user03-nameid");

    const metadataDisabledRealm = { ...realms[0], populateUserMetadata: false };
    const metadataDisabledRequest = await prepareSamlAuthentication(metadataDisabledRealm, configPath);
    const metadataDisabledUser = await authenticateSamlResponse(
      metadataDisabledRealm,
      configPath,
      buildResponse(metadataDisabledRequest.id, "metadata-disabled", "session-metadata-disabled"),
      [metadataDisabledRequest.id],
    );
    assert.deepEqual(metadataDisabledUser.metadata, {
      saml_nameid: "user03-nameid",
      saml_nameid_format: "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent",
    });

    const encryptedPrincipalRequest = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example" },
    });
    assert.equal(encryptedPrincipalRequest.status, 200, JSON.stringify(encryptedPrincipalRequest.body));
    const spCertificate = realms[0].encryption.certificate;
    const encryptionOptions = {
      rsa_pub: createPublicKey(spCertificate).export({ type: "spki", format: "pem" }),
      pem: spCertificate,
      encryptionAlgorithm: "http://www.w3.org/2001/04/xmlenc#aes256-cbc",
      keyEncryptionAlgorithm: "http://www.w3.org/2001/04/xmlenc#rsa-oaep-mgf1p",
      disallowEncryptionWithInsecureAlgorithm: true,
    };
    const encryptedPrincipal = await encryptXml(
      `<saml:Attribute xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" Name="uid"><saml:AttributeValue>user03</saml:AttributeValue></saml:Attribute>`,
      encryptionOptions,
    );
    const encryptedAttributes = [
      `<saml:EncryptedAttribute>${encryptedPrincipal}</saml:EncryptedAttribute>`,
      `<saml:Attribute Name="groups"><saml:AttributeValue>operations,staff</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="displayName"><saml:AttributeValue>User03 Example</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="mail"><saml:AttributeValue>user03@example.test</saml:AttributeValue></saml:Attribute>`,
    ].join("");
    const encryptedPrincipalResponse = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        content: buildResponse(encryptedPrincipalRequest.body.id, "encrypted-principal", "session-encrypted", undefined, encryptedAttributes),
        ids: [encryptedPrincipalRequest.body.id],
        realm: "example",
      },
    });
    assert.equal(encryptedPrincipalResponse.status, 200, JSON.stringify(encryptedPrincipalResponse.body));
    assert.equal(encryptedPrincipalResponse.body.username, "user03");

    const failedDecryptRequest = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example" },
    });
    assert.equal(failedDecryptRequest.status, 200, JSON.stringify(failedDecryptRequest.body));
    const encryptedGroups = await encryptXml(
      `<saml:Attribute xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" Name="groups"><saml:AttributeValue>operations,staff</saml:AttributeValue></saml:Attribute>`,
      encryptionOptions,
    );
    const partiallyEncryptedAttributes = [
      `<saml:Attribute Name="uid"><saml:AttributeValue>user03</saml:AttributeValue></saml:Attribute>`,
      `<saml:EncryptedAttribute>${encryptedGroups}</saml:EncryptedAttribute>`,
      `<saml:Attribute Name="displayName"><saml:AttributeValue>User03 Example</saml:AttributeValue></saml:Attribute>`,
      `<saml:Attribute Name="mail"><saml:AttributeValue>user03@example.test</saml:AttributeValue></saml:Attribute>`,
    ].join("");
    const cipherValues = [...encryptedGroups.matchAll(/<((?:[A-Za-z_][\w.-]*:)?CipherValue)>[^<]*<\/\1>/gu)];
    const encryptedContentCipherValue = cipherValues.at(-1);
    assert.ok(encryptedContentCipherValue, "encrypted attribute contains an encrypted content value");
    const corruptedGroups = encryptedGroups.slice(0, encryptedContentCipherValue.index)
      + encryptedContentCipherValue[0].replace(/>[^<]*</u, ">AA==<")
      + encryptedGroups.slice(encryptedContentCipherValue.index + encryptedContentCipherValue[0].length);
    const unreadableAttributeResponse = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        content: buildResponse(failedDecryptRequest.body.id, "failed-attribute-decrypt", "session-failed", undefined, partiallyEncryptedAttributes.replace(encryptedGroups, corruptedGroups)),
        ids: [failedDecryptRequest.body.id],
        realm: "example",
      },
    });
    assert.equal(unreadableAttributeResponse.status, 200, JSON.stringify(unreadableAttributeResponse.body));
    assert.equal(unreadableAttributeResponse.body.username, "user03");
    assert.equal(unreadableAttributeResponse.body.authentication.metadata["saml(groups)"], undefined);

    const expectedAuthnClassRef = "urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport";
    const expiredAuthnStatement = `<saml:AuthnStatement AuthnInstant="${new Date().toISOString()}" SessionIndex="session-expired" SessionNotOnOrAfter="${new Date(Date.now() - 5 * 60_000).toISOString()}"><saml:AuthnContext><saml:AuthnContextClassRef>${expectedAuthnClassRef}</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>`;
    const invalidAuthnStatements = [
      ["multiple-authn-statements", `<saml:AuthnStatement AuthnInstant="${new Date().toISOString()}"/><saml:AuthnStatement AuthnInstant="${new Date().toISOString()}"/>`],
      ["expired-authn-statement", expiredAuthnStatement],
      ["unexpected-authn-context", `<saml:AuthnStatement AuthnInstant="${new Date().toISOString()}"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:Password</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>`],
    ];
    for (const [assertionId, authnStatementContent] of invalidAuthnStatements) {
      const request = await jsonRequest(baseUrl, "/_security/saml/prepare", {
        method: "POST",
        authorization: elastic,
        body: { realm: "example" },
      });
      assert.equal(request.status, 200, JSON.stringify(request.body));
      const response = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
        method: "POST",
        authorization: elastic,
        body: {
          content: buildResponse(request.body.id, assertionId, "session-invalid-authn", undefined, undefined, true, authnStatementContent),
          ids: [request.body.id],
          realm: "example",
        },
      });
      assert.equal(response.status, 401, JSON.stringify(response.body));
    }
    const multipleConfirmationsRequest = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example" },
    });
    assert.equal(multipleConfirmationsRequest.status, 200, JSON.stringify(multipleConfirmationsRequest.body));
    const subjectConfirmation = `<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="${multipleConfirmationsRequest.body.id}" Recipient="${spAcs}" NotOnOrAfter="${new Date(Date.now() + 300_000).toISOString()}"/></saml:SubjectConfirmation>`;
    const multipleConfirmations = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        content: buildResponse(
          multipleConfirmationsRequest.body.id,
          "multiple-bearer-confirmations",
          "session-invalid-confirmations",
          undefined,
          undefined,
          true,
          undefined,
          `${subjectConfirmation}${subjectConfirmation}`,
        ),
        ids: [multipleConfirmationsRequest.body.id],
        realm: "example",
      },
    });
    assert.equal(multipleConfirmations.status, 401, JSON.stringify(multipleConfirmations.body));

    const noNameIdRequest = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example" },
    });
    assert.equal(noNameIdRequest.status, 200, JSON.stringify(noNameIdRequest.body));
    const noNameIdAuthentication = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: {
        content: buildResponse(noNameIdRequest.body.id, "no-nameid", "session-no-nameid", undefined, undefined, false),
        ids: [noNameIdRequest.body.id],
        realm: "example",
      },
    });
    assert.equal(noNameIdAuthentication.status, 200, JSON.stringify(noNameIdAuthentication.body));
    assert.equal(noNameIdAuthentication.body.username, "user03");
    assert.equal(noNameIdAuthentication.body.authentication.metadata.saml_nameid, undefined);
    const noNameIdLogout = await jsonRequest(baseUrl, "/_security/saml/logout", {
      method: "POST",
      authorization: elastic,
      body: { token: noNameIdAuthentication.body.access_token },
    });
    assert.equal(noNameIdLogout.status, 200, JSON.stringify(noNameIdLogout.body));
    assert.equal(noNameIdLogout.body.redirect, null);

    const replayedAssertion = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content, ids: [prepared.body.id], realm: "example" },
    });
    assert.equal(replayedAssertion.status, 401);

    const authenticateToken = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${authenticated.body.access_token}`,
    });
    assert.equal(authenticateToken.status, 200);
    assert.equal(authenticateToken.body.username, "user03");

    const idpSamlConfig = {
      callbackUrl: spAcs,
      issuer: idpEntityId,
      idpCert: idpCertificate,
      entryPoint: spLogout,
      logoutUrl: spLogout,
      privateKey: idpPrivateKey,
      publicCert: idpCertificate,
      signatureAlgorithm: "sha256",
      wantAuthnResponseSigned: false,
      wantAssertionsSigned: false,
    };
    const { SAML } = await import("@node-saml/node-saml");
    const unsignedIdpRequest = new SAML({ ...idpSamlConfig, privateKey: undefined, publicCert: undefined });
    const unsignedLogoutRequestUrl = new URL(await unsignedIdpRequest.getLogoutUrlAsync({
      issuer: idpEntityId,
      nameID: "user06-nameid",
      sessionIndex: "session-user06",
    }, "", {}));
    const unsignedLogout = await jsonRequest(baseUrl, "/_security/saml/invalidate", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", query_string: unsignedLogoutRequestUrl.search.slice(1) },
    });
    assert.equal(unsignedLogout.status, 401);

    const unsignedLogoutXml = inflateRawSync(Buffer.from(unsignedLogoutRequestUrl.searchParams.get("SAMLRequest"), "base64")).toString("utf8");
    const signedLogoutXml = signedXml(
      unsignedLogoutXml,
      idpPrivateKey,
      idpCertificate,
      "//*[local-name(.)='LogoutRequest']",
    );
    const signedXmlLogoutRequest = new URLSearchParams({
      SAMLRequest: deflateRawSync(Buffer.from(signedLogoutXml, "utf8")).toString("base64"),
    }).toString();
    const xmlSignedLogout = await jsonRequest(baseUrl, "/_security/saml/invalidate", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", query_string: signedXmlLogoutRequest },
    });
    assert.equal(xmlSignedLogout.status, 200, JSON.stringify(xmlSignedLogout.body));
    assert.equal(xmlSignedLogout.body.invalidated, 0);

    const idpRequest = new SAML(idpSamlConfig);
    const logoutRequestUrl = new URL(await idpRequest.getLogoutUrlAsync({
      issuer: idpEntityId,
      nameID: "user03-nameid",
      nameIDFormat: "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent",
      sessionIndex: "session-1",
    }, "", {}));
    const invalidated = await jsonRequest(baseUrl, "/_security/saml/invalidate", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", query_string: logoutRequestUrl.search.slice(1) },
    });
    assert.equal(invalidated.status, 200, JSON.stringify(invalidated.body));
    assert.equal(invalidated.body.realm, "example");
    assert.equal(invalidated.body.invalidated, 1);
    assert.match(invalidated.body.redirect, /SAMLResponse=/u);
    const invalidatedToken = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${authenticated.body.access_token}`,
    });
    assert.equal(invalidatedToken.status, 401);

    const preparedSecond = await jsonRequest(baseUrl, "/_security/saml/prepare", {
      method: "POST",
      authorization: elastic,
      body: { acs: spAcs },
    });
    assert.equal(preparedSecond.status, 200, JSON.stringify(preparedSecond.body));
    const secondContent = buildResponse(preparedSecond.body.id, "assertion-2", "session-2", "//*[local-name(.)='Response']");
    const secondAuthentication = await jsonRequest(baseUrl, "/_security/saml/authenticate", {
      method: "POST",
      authorization: elastic,
      body: { content: secondContent, ids: [preparedSecond.body.id], realm: "example" },
    });
    assert.equal(secondAuthentication.status, 200, JSON.stringify(secondAuthentication.body));

    const refreshed = await jsonRequest(baseUrl, "/_security/oauth2/token", {
      method: "POST",
      authorization: elastic,
      body: { grant_type: "refresh_token", refresh_token: secondAuthentication.body.refresh_token },
    });
    assert.equal(refreshed.status, 200, JSON.stringify(refreshed.body));
    const refreshedAuthentication = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${refreshed.body.access_token}`,
    });
    assert.equal(refreshedAuthentication.status, 200);

    const loggedOut = await jsonRequest(baseUrl, "/_security/saml/logout", {
      method: "POST",
      authorization: elastic,
      body: { token: refreshed.body.access_token, refresh_token: refreshed.body.refresh_token },
    });
    assert.equal(loggedOut.status, 200, JSON.stringify(loggedOut.body));
    const logoutRedirect = new URL(loggedOut.body.redirect);
    assert.equal(logoutRedirect.origin, "https://idp.example.test");
    assert.equal(logoutRedirect.pathname, "/slo");
    const spLogoutRequestXml = inflateRawSync(Buffer.from(logoutRedirect.searchParams.get("SAMLRequest"), "base64")).toString("utf8");
    const logoutRequestId = /<samlp:LogoutRequest[^>]*ID="([^"]+)"/u.exec(spLogoutRequestXml)?.[1];
    assert.ok(logoutRequestId);

    const unsignedPostLogout = await jsonRequest(baseUrl, "/_security/saml/complete_logout", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", ids: [logoutRequestId], content: Buffer.from(logoutResponse({ requestId: logoutRequestId, id: "logout-response-post-unsigned" })).toString("base64") },
    });
    assert.equal(unsignedPostLogout.status, 401);

    const malformedPostLogout = await jsonRequest(baseUrl, "/_security/saml/complete_logout", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", ids: [logoutRequestId], content: Buffer.from("<LogoutResponse").toString("base64") },
    });
    assert.equal(malformedPostLogout.status, 401);

    const noDestinationLogoutXml = signedXml(
      logoutResponse({ requestId: logoutRequestId, id: "logout-response-no-destination", destination: null }),
      idpPrivateKey,
      idpCertificate,
      "//*[local-name(.)='LogoutResponse']",
    );
    const noDestinationLogout = await jsonRequest(baseUrl, "/_security/saml/complete_logout", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", ids: [logoutRequestId], content: Buffer.from(noDestinationLogoutXml).toString("base64") },
    });
    assert.equal(noDestinationLogout.status, 401);

    const logoutXml = signedXml(
      logoutResponse({ requestId: logoutRequestId, id: "logout-response-post" }),
      idpPrivateKey,
      idpCertificate,
      "//*[local-name(.)='LogoutResponse']",
    );
    const completeLogout = await jsonRequest(baseUrl, "/_security/saml/complete_logout", {
      method: "POST",
      authorization: elastic,
      body: { realm: "example", ids: [logoutRequestId], content: Buffer.from(logoutXml).toString("base64") },
    });
    assert.equal(completeLogout.status, 200, JSON.stringify(completeLogout.body));
    assert.deepEqual(completeLogout.body, {});

    const redirectRequestId = "_logout-response-redirect";
    const unsignedIdpResponse = new SAML({ ...idpSamlConfig, privateKey: undefined, publicCert: undefined });
    const unsignedRedirectResponse = new URL(await unsignedIdpResponse.getLogoutResponseUrlAsync({ ID: redirectRequestId }, "", {}, true));
    await assert.rejects(
      completeSamlLogout(realms[0], configPath, {
        ids: [redirectRequestId],
        queryString: unsignedRedirectResponse.search.slice(1),
      }),
      /signature is required for HTTP-Redirect binding/u,
    );
    const signedRedirectResponse = new URL(await idpRequest.getLogoutResponseUrlAsync({ ID: redirectRequestId }, "", {}, true));
    await completeSamlLogout(realms[0], configPath, {
      ids: [redirectRequestId],
      queryString: signedRedirectResponse.search.slice(1),
    });

    const loggedOutToken = await jsonRequest(baseUrl, "/_security/_authenticate", {
      authorization: `Bearer ${refreshed.body.access_token}`,
    });
    assert.equal(loggedOutToken.status, 401);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("SAML configuration rejects invalid metadata and duplicate realm order", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-saml-config-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const config = (order, metadataPath = "missing-metadata.xml") => [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        saml:",
    "          example:",
    `            order: ${order}`,
    `            idp.metadata.path: ${metadataPath}`,
    `            idp.entity_id: ${idpEntityId}`,
    `            sp.entity_id: ${spEntityId}`,
    `            sp.acs: ${spAcs}`,
    "            attributes.principal: nameid",
  ].join("\n");
  try {
    await writeFile(join(configPath, "elasticsearch.yml"), config("not-an-integer"));
    await assert.rejects(loadSamlRealms(configPath), /32-bit integer/u);
    await writeFile(join(configPath, "elasticsearch.yml"), config(1, "ftp://idp.example.test/metadata.xml"));
    await assert.rejects(loadSamlRealms(configPath), /HTTPS or the file scheme/u);
    await writeFile(join(configPath, "elasticsearch.yml"), `${config(1)}\n            signing.saml_messages: AuthnRequest`);
    await assert.rejects(loadSamlRealms(configPath), /requires a signing key/u);
    await writeFile(join(configPath, "elasticsearch.yml"), `${config(1)}\n            signing.keystore.alias: saml-signing`);
    await assert.rejects(loadSamlRealms(configPath), /requires \[signing.keystore.path\]/u);
    await writeFile(join(configPath, "elasticsearch.yml"), `${config(1)}\n            private_attributes: [nameid]`);
    await assert.rejects(loadSamlRealms(configPath), /cannot be both private and configured/u);
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("SAML realms load JKS and PKCS#12 credentials and sign selected message types", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-saml-keystore-"));
  const configPath = join(dataPath, "config");
  const metadataPath = join(configPath, "saml", "idp-metadata.xml");
  await mkdir(dirname(metadataPath), { recursive: true });
  const idpCertificate = await readFile(join(fixtures, "idp-cert.pem"), "utf8");
  const idpPrivateKey = await readFile(join(fixtures, "idp-key.pem"));
  const encodedCertificate = idpCertificate.match(/-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----/u)[1]
    .replace(/\s+/gu, "");
  await writeFile(metadataPath, [
    `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" xmlns:ds="http://www.w3.org/2000/09/xmldsig#" entityID="${idpEntityId}">`,
    `<md:IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">`,
    `<md:KeyDescriptor use="signing"><ds:KeyInfo><ds:X509Data><ds:X509Certificate>${encodedCertificate}</ds:X509Certificate></ds:X509Data></ds:KeyInfo></md:KeyDescriptor>`,
    `<md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="https://idp.example.test/sso"/>`,
    `<md:SingleLogoutService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="https://idp.example.test/slo"/>`,
    `</md:IDPSSODescriptor></md:EntityDescriptor>`,
  ].join(""));
  const secureSettings = new Map([
    ["xpack.security.authc.realms.saml.example.signing.keystore.secure_password", Buffer.from("changeit")],
    ["xpack.security.authc.realms.saml.example.encryption.keystore.secure_password", Buffer.from("changeit")],
  ]);
  const realmConfig = (keystoreName) => [
    "xpack:",
    "  security:",
    "    authc:",
    "      realms:",
    "        saml:",
    "          example:",
    "            order: 1",
    "            idp.metadata.path: saml/idp-metadata.xml",
    `            idp.entity_id: ${idpEntityId}`,
    `            sp.entity_id: ${spEntityId}`,
    `            sp.acs: ${spAcs}`,
    `            sp.logout: ${spLogout}`,
    "            attributes.principal: uid",
    `            signing.keystore.path: saml/${keystoreName}`,
    "            signing.keystore.alias: saml-signing",
    "            signing.saml_messages: LogoutRequest,LogoutResponse",
    `            encryption.keystore.path: saml/${keystoreName}`,
    "            encryption.keystore.alias: saml-signing",
  ].join("\n");
  try {
    for (const keystoreName of ["saml-signing.p12", "saml-signing-twopass.p12", "saml-signing.jks", "saml-signing-keypass.jks"]) {
      await writeFile(join(configPath, "elasticsearch.yml"), realmConfig(keystoreName));
      await writeFile(join(configPath, "saml", keystoreName), await readFile(join(fixtures, keystoreName)));
      const configuredSecureSettings = new Map(secureSettings);
      if (["saml-signing-twopass.p12", "saml-signing-keypass.jks"].includes(keystoreName)) {
        configuredSecureSettings.set("xpack.security.authc.realms.saml.example.signing.keystore.secure_key_password", Buffer.from("keysecret"));
        configuredSecureSettings.set("xpack.security.authc.realms.saml.example.encryption.keystore.secure_key_password", Buffer.from("keysecret"));
      }
      const [realm] = await loadSamlRealms(configPath, configuredSecureSettings);
      assert.ok(realm?.signing);
      assert.ok(realm?.encryption);

      const prepared = await prepareSamlAuthentication(realm, configPath);
      const authnRedirect = new URL(prepared.redirect);
      assert.equal(authnRedirect.searchParams.has("SigAlg"), false);
      assert.equal(authnRedirect.searchParams.has("Signature"), false);

      const logoutRedirect = new URL(await buildSamlLogoutRedirect(realm, configPath, {
        realmName: "example",
        nameId: "user03-nameid",
        sessionIndex: "session-1",
      }));
      assert.equal(logoutRedirect.searchParams.has("SigAlg"), true);
      assert.equal(logoutRedirect.searchParams.has("Signature"), true);

      const serviceProviderMetadata = await samlServiceProviderMetadata(realm, configPath);
      assert.match(serviceProviderMetadata, /AuthnRequestsSigned="false"/u);
      assert.match(serviceProviderMetadata, /<KeyDescriptor use="signing"/u);
      assert.match(serviceProviderMetadata, /<KeyDescriptor use="encryption"/u);
      const { SAML } = await import("@node-saml/node-saml");
      const idp = new SAML({
        callbackUrl: spAcs,
        issuer: idpEntityId,
        idpCert: idpCertificate,
        entryPoint: spLogout,
        logoutUrl: spLogout,
        privateKey: idpPrivateKey,
        publicCert: idpCertificate,
        signatureAlgorithm: "sha256",
      });
      const idpLogoutRequest = new URL(await idp.getLogoutUrlAsync({
        issuer: idpEntityId,
        nameID: "user03-nameid",
        nameIDFormat: "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent",
        sessionIndex: "session-1",
      }, "", {}));
      const logoutResponse = await invalidateSamlSession(realm, configPath, idpLogoutRequest.search.slice(1), async () => 1);
      const logoutResponseRedirect = new URL(logoutResponse.redirect);
      assert.equal(logoutResponse.invalidated, 1);
      assert.equal(logoutResponseRedirect.searchParams.has("SigAlg"), true);
      assert.equal(logoutResponseRedirect.searchParams.has("Signature"), true);
      await assert.rejects(
        loadSamlRealms(configPath, new Map([["xpack.security.authc.realms.saml.example.signing.keystore.secure_password", Buffer.from("wrong")]])),
        /keystore could not be opened/u,
      );
      if (keystoreName === "saml-signing-twopass.p12") {
        const wrongKeyPassword = new Map(configuredSecureSettings);
        wrongKeyPassword.set("xpack.security.authc.realms.saml.example.signing.keystore.secure_key_password", Buffer.from("wrong"));
        await assert.rejects(loadSamlRealms(configPath, wrongKeyPassword), /keystore could not be opened/u);
      }
    }
  } finally {
    await rm(dataPath, { recursive: true, force: true });
  }
});
