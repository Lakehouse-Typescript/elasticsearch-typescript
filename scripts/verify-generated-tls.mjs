import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { webcrypto } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import "reflect-metadata";
import {
  BasicConstraintsExtension,
  cryptoProvider,
  ExtendedKeyUsage,
  ExtendedKeyUsageExtension,
  KeyUsageFlags,
  KeyUsagesExtension,
  Name,
  SubjectAlternativeNameExtension,
  X509CertificateGenerator,
} from "@peculiar/x509";
import { loadTlsMaterial } from "../dist/http/tls.js";

cryptoProvider.set(webcrypto);
const root = await mkdtemp(join(tmpdir(), "elasticsearch-ts-tls-"));
const packageJson = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
assert.equal(packageJson.bin?.["elasticsearch-ts"], "dist/cli.js", "the npm CLI path should use its normalized form");
const cliSource = await readFile(new URL("../dist/cli.js", import.meta.url), "utf8");
assert.ok(cliSource.startsWith("#!/usr/bin/env node\n"), "the npm CLI should have a Node.js shebang");

function privateKeyPem(key) {
  const body = Buffer.from(key).toString("base64").match(/.{1,64}/g).join("\n");
  return `-----BEGIN PRIVATE KEY-----\n${body}\n-----END PRIVATE KEY-----\n`;
}

async function writeLegacyCertificates(dataPath) {
  const directory = join(dataPath, "security", "http");
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const algorithm = { name: "ECDSA", namedCurve: "P-256" };
  const signingAlgorithm = { name: "ECDSA", hash: "SHA-256" };
  const now = new Date();
  const caKeys = await webcrypto.subtle.generateKey(algorithm, true, ["sign", "verify"]);
  const ca = await X509CertificateGenerator.createSelfSigned({
    serialNumber: "01",
    name: new Name([{ CN: ["Elasticsearch TypeScript HTTP CA"] }]),
    notBefore: new Date(now.getTime() - 60_000),
    notAfter: new Date(now.getTime() + 365 * 24 * 60 * 60 * 1000),
    keys: caKeys,
    signingAlgorithm,
    extensions: [
      new BasicConstraintsExtension(true, undefined, true),
      new KeyUsagesExtension(KeyUsageFlags.keyCertSign | KeyUsageFlags.cRLSign, true),
    ],
  });
  const nodeKeys = await webcrypto.subtle.generateKey(algorithm, true, ["sign", "verify"]);
  const node = await X509CertificateGenerator.create({
    serialNumber: "02",
    subject: new Name([{ CN: ["localhost"] }]),
    issuer: ca.subject,
    notBefore: new Date(now.getTime() - 60_000),
    notAfter: new Date(now.getTime() + 180 * 24 * 60 * 60 * 1000),
    publicKey: nodeKeys.publicKey,
    signingKey: caKeys.privateKey,
    signingAlgorithm,
    extensions: [
      new BasicConstraintsExtension(false, undefined, true),
      new KeyUsagesExtension(KeyUsageFlags.digitalSignature | KeyUsageFlags.keyEncipherment, true),
      new ExtendedKeyUsageExtension([ExtendedKeyUsage.serverAuth]),
      new SubjectAlternativeNameExtension([
        { type: "dns", value: "localhost" },
        { type: "ip", value: "127.0.0.1" },
        { type: "ip", value: "::1" },
      ]),
    ],
  });
  await Promise.all([
    writeFile(join(directory, "http-ca.key"), privateKeyPem(await webcrypto.subtle.exportKey("pkcs8", caKeys.privateKey)), { mode: 0o600 }),
    writeFile(join(directory, "http-ca.crt"), ca.toString("pem"), { mode: 0o644 }),
    writeFile(join(directory, "http.key"), privateKeyPem(await webcrypto.subtle.exportKey("pkcs8", nodeKeys.privateKey)), { mode: 0o600 }),
    writeFile(join(directory, "http.crt"), node.toString("pem"), { mode: 0o644 }),
  ]);
  return ca.toString("pem");
}

function verifyStrict(material, prefix, purpose, identity) {
  const result = spawnSync("openssl", [
    "verify",
    "-x509_strict",
    "-purpose", purpose,
    ...identity,
    "-CAfile", material.caPath,
    material.certPath,
  ], { encoding: "utf8" });
  if (result.error) throw result.error;
  assert.equal(result.status, 0, `${prefix} ${purpose} verification failed: ${result.stderr || result.stdout}`);
}

try {
  for (const { prefix, clientAuth } of [
    { prefix: "http", clientAuth: false },
    { prefix: "transport", clientAuth: true },
  ]) {
    const dataPath = join(root, prefix);
    const configuration = {
      dataPath,
      bindHost: "127.0.0.1",
      advertiseHost: "localhost",
      enabled: true,
      filePrefix: prefix,
      clientAuth,
    };
    const initialMaterials = await Promise.all(Array.from({ length: 3 }, () => loadTlsMaterial(configuration)));
    const material = initialMaterials[0];
    assert.ok(material);
    for (const concurrentMaterial of initialMaterials) {
      assert.equal(concurrentMaterial.ca, material.ca, `${prefix} concurrent CA generation should be serialized`);
      assert.equal(concurrentMaterial.cert, material.cert, `${prefix} concurrent certificate generation should be serialized`);
    }
    const reusedMaterial = await loadTlsMaterial(configuration);
    assert.equal(reusedMaterial.ca, material.ca, `${prefix} CA should be reused`);
    assert.equal(reusedMaterial.cert, material.cert, `${prefix} certificate should be reused`);

    const keyPath = join(dataPath, "security", prefix, `${prefix}.key`);
    assert.equal((await stat(keyPath)).mode & 0o777, 0o600, `${prefix} private key must be owner-only`);

    const purposes = ["sslserver", ...(clientAuth ? ["sslclient"] : [])];
    const identities = [
      ["-verify_hostname", "localhost"],
      ["-verify_ip", "127.0.0.1"],
      ["-verify_ip", "::1"],
    ];
    for (const purpose of purposes) {
      for (const identity of identities) verifyStrict(material, prefix, purpose, identity);
    }
  }

  const legacyDataPath = join(root, "legacy");
  const legacyCa = await writeLegacyCertificates(legacyDataPath);
  const legacyConfiguration = {
    dataPath: legacyDataPath,
    bindHost: "127.0.0.1",
    advertiseHost: "localhost",
    enabled: true,
  };
  const upgraded = await loadTlsMaterial(legacyConfiguration);
  assert.notEqual(upgraded.ca, legacyCa, "legacy CA without a subject key identifier should be replaced");
  verifyStrict(upgraded, "upgraded HTTP", "sslserver", ["-verify_hostname", "localhost"]);

  const changedHost = await loadTlsMaterial({ ...legacyConfiguration, advertiseHost: "search.example.test" });
  assert.equal(changedHost.ca, upgraded.ca, "refreshing a leaf certificate should preserve its trusted CA");
  assert.notEqual(changedHost.cert, upgraded.cert, "the leaf certificate should include the changed advertised host");
  verifyStrict(changedHost, "refreshed HTTP", "sslserver", ["-verify_hostname", "search.example.test"]);
} finally {
  await rm(root, { recursive: true, force: true });
}

console.info("Generated, upgraded, and refreshed TLS certificates pass strict verification.");
