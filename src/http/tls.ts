import { chmod, mkdir, mkdtemp, open, readFile, readdir, rename, rm, stat } from "node:fs/promises";
import { isIP } from "node:net";
import { dirname, join } from "node:path";
import { createPrivateKey, randomBytes, webcrypto, X509Certificate as NodeX509Certificate } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import "reflect-metadata";
import {
  AuthorityKeyIdentifierExtension,
  BasicConstraintsExtension,
  cryptoProvider,
  ExtendedKeyUsage,
  ExtendedKeyUsageExtension,
  KeyUsageFlags,
  KeyUsagesExtension,
  Name,
  SubjectAlternativeNameExtension,
  SubjectKeyIdentifierExtension,
  X509Certificate as GeneratedX509Certificate,
  X509CertificateGenerator,
} from "@peculiar/x509";

const certificateCrypto = webcrypto as unknown as Crypto;
cryptoProvider.set(certificateCrypto);

export interface TlsMaterial {
  enabled: boolean;
  key?: string;
  cert?: string;
  certPath?: string;
  ca?: string;
  caPath?: string;
  enrollmentCa?: string;
  enrollmentCaKey?: string;
}

export interface TlsCertificateInfo {
  path: string;
  format: "PEM";
  alias: null;
  subject_dn: string;
  serial_number: string;
  has_private_key: boolean;
  expiry: string;
  issuer: string;
}

export interface TlsConfiguration {
  dataPath: string;
  bindHost: string;
  advertiseHost: string;
  enabled: boolean;
  filePrefix?: string;
  clientAuth?: boolean;
  certificatePath?: string;
  privateKeyPath?: string;
  caPath?: string;
  enrollmentCaCertificatePath?: string;
  enrollmentCaPrivateKeyPath?: string;
}

interface StoredGeneratedMaterial extends TlsMaterial {
  key: string;
  cert: string;
  certPath: string;
  ca: string;
  caPath: string;
  caKey: string;
}

function generatedFiles(prefix: string): Record<"caKey" | "caCert" | "nodeKey" | "nodeCert", string> {
  return {
    caKey: `${prefix}-ca.key`,
    caCert: `${prefix}-ca.crt`,
    nodeKey: `${prefix}.key`,
    nodeCert: `${prefix}.crt`,
  };
}

function generatedPaths(directory: string, prefix: string): Record<keyof ReturnType<typeof generatedFiles>, string> {
  return Object.fromEntries(Object.entries(generatedFiles(prefix)).map(([key, filename]) => [key, join(directory, filename)])) as Record<keyof ReturnType<typeof generatedFiles>, string>;
}

async function readGeneratedMaterial(directory: string, prefix: string): Promise<StoredGeneratedMaterial | undefined> {
  const files = generatedFiles(prefix);
  const paths = generatedPaths(directory, prefix);
  const entries = await Promise.all(Object.entries(paths).map(async ([key, path]) => {
    try {
      return [key, await readFile(path, "utf8")] as const;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [key, undefined] as const;
      throw error;
    }
  }));
  const material = Object.fromEntries(entries) as Partial<Record<keyof ReturnType<typeof generatedFiles>, string>>;
  const present = Object.values(material).filter((value) => value !== undefined).length;
  if (present === 0) return undefined;
  const missing = Object.keys(files).filter((key) => material[key as keyof typeof files] === undefined);
  if (missing.length > 0) return undefined;
  await Promise.all([paths.caKey, paths.nodeKey].map((path) => chmod(path, 0o600)));
  const generated: StoredGeneratedMaterial = {
    enabled: true,
    key: material.nodeKey!,
    cert: material.nodeCert!,
    certPath: paths.nodeCert,
    ca: material.caCert!,
    caPath: paths.caCert,
    caKey: material.caKey!,
  };
  return generated;
}

function isStrictGeneratedCa(material: StoredGeneratedMaterial): boolean {
  if (!material.ca || !material.caKey) return false;
  try {
    const ca = new NodeX509Certificate(material.ca);
    const parsedCa = new GeneratedX509Certificate(material.ca);
    const caConstraints = parsedCa.getExtension(BasicConstraintsExtension);
    const caUsages = parsedCa.getExtension(KeyUsagesExtension);
    return ca.ca
      && Boolean(caConstraints?.ca)
      && Boolean(caUsages && (caUsages.usages & KeyUsageFlags.keyCertSign) !== 0)
      && Number.isFinite(Date.parse(ca.validTo))
      && Date.parse(ca.validTo) > Date.now() + 30 * 24 * 60 * 60 * 1000
      && ca.verify(ca.publicKey)
      && ca.checkPrivateKey(createPrivateKey(material.caKey))
      && parsedCa.getExtension(SubjectKeyIdentifierExtension) !== null;
  } catch {
    return false;
  }
}

function isStrictGeneratedLeaf(material: StoredGeneratedMaterial, hosts: string[], clientAuth: boolean): boolean {
  if (!material.cert || !material.key || !material.ca) return false;
  try {
    const leaf = new NodeX509Certificate(material.cert);
    const ca = new NodeX509Certificate(material.ca);
    const parsedLeaf = new GeneratedX509Certificate(material.cert);
    const parsedCa = new GeneratedX509Certificate(material.ca);
    const leafConstraints = parsedLeaf.getExtension(BasicConstraintsExtension);
    const leafUsages = parsedLeaf.getExtension(KeyUsagesExtension);
    const extendedUsages = parsedLeaf.getExtension(ExtendedKeyUsageExtension)?.usages ?? [];
    const leafKeyId = parsedLeaf.getExtension(SubjectKeyIdentifierExtension)?.keyId;
    const authorityKeyId = parsedLeaf.getExtension(AuthorityKeyIdentifierExtension)?.keyId;
    const caKeyId = parsedCa.getExtension(SubjectKeyIdentifierExtension)?.keyId;
    const namesMatch = certificateNames(hosts).altNames.every((name) => name.type === "ip"
      ? leaf.checkIP(name.value) !== undefined
      : leaf.checkHost(name.value, { subject: "never" }) !== undefined);
    return !leaf.ca
      && leafConstraints?.ca === false
      && Boolean(leafUsages && (leafUsages.usages & KeyUsageFlags.digitalSignature) !== 0)
      && extendedUsages.includes(ExtendedKeyUsage.serverAuth)
      && (!clientAuth || extendedUsages.includes(ExtendedKeyUsage.clientAuth))
      && leafKeyId !== undefined
      && authorityKeyId !== undefined
      && authorityKeyId === caKeyId
      && parsedLeaf.getExtension(SubjectAlternativeNameExtension) !== null
      && namesMatch
      && leaf.issuer === ca.subject
      && leaf.verify(ca.publicKey)
      && leaf.checkPrivateKey(createPrivateKey(material.key))
      && Number.isFinite(Date.parse(leaf.validFrom))
      && Date.parse(leaf.validFrom) <= Date.now() + 60_000
      && Number.isFinite(Date.parse(leaf.validTo))
      && Date.parse(leaf.validTo) > Date.now() + 7 * 24 * 60 * 60 * 1000;
  } catch {
    return false;
  }
}

function publicTlsMaterial(material: StoredGeneratedMaterial): TlsMaterial {
  return {
    enabled: true,
    key: material.key,
    cert: material.cert,
    certPath: material.certPath,
    ca: material.ca,
    caPath: material.caPath,
    enrollmentCa: material.ca,
    enrollmentCaKey: material.caKey,
  };
}

async function acquireGeneratedTlsLock(parent: string, prefix: string): Promise<() => Promise<void>> {
  const lockPath = join(parent, `.${prefix}-tls.lock`);
  const token = randomBytes(16).toString("hex");
  const deadline = Date.now() + 30_000;
  let lock: Awaited<ReturnType<typeof open>> | undefined;
  while (!lock) {
    try {
      lock = await open(lockPath, "wx", 0o600);
      await lock.writeFile(`${process.pid}\n${token}\n`, "utf8");
      await lock.sync();
    } catch (error) {
      if (lock) {
        await lock.close();
        lock = undefined;
        await rm(lockPath, { force: true });
        throw error;
      }
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      let stale = false;
      let observedContents: string | undefined;
      try {
        const [contents, details] = await Promise.all([readFile(lockPath, "utf8"), stat(lockPath)]);
        observedContents = contents;
        const age = Date.now() - details.mtimeMs;
        if (age > 5 * 60_000) stale = true;
        else {
          const pid = Number(contents.split("\n", 1)[0]);
          if (Number.isSafeInteger(pid) && pid > 0) {
            try {
              process.kill(pid, 0);
            } catch (processError) {
              stale = (processError as NodeJS.ErrnoException).code === "ESRCH";
            }
          } else if (age > 30_000) stale = true;
        }
      } catch (lockError) {
        if ((lockError as NodeJS.ErrnoException).code === "ENOENT") continue;
        throw lockError;
      }
      if (stale) {
        const currentContents = await readFile(lockPath, "utf8").catch((readError: unknown) => {
          if ((readError as NodeJS.ErrnoException).code === "ENOENT") return undefined;
          throw readError;
        });
        if (currentContents === observedContents) await rm(lockPath, { force: true });
        continue;
      }
      if (Date.now() >= deadline) throw new Error(`timed out waiting for TLS certificate generation lock [${lockPath}]`);
      await delay(25);
    }
  }
  return async () => {
    await lock!.close();
    try {
      const contents = await readFile(lockPath, "utf8");
      if (contents.split("\n")[1] === token) await rm(lockPath, { force: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  };
}

async function recoverGeneratedTlsDirectory(directory: string, parent: string, prefix: string): Promise<void> {
  const names = await readdir(parent);
  const backups = names.filter((name) => name.startsWith(`.${prefix}-tls-backup-`));
  try {
    await stat(directory);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    if (backups.length === 0) return;
    const candidates = await Promise.all(backups.map(async (name) => {
      const path = join(parent, name);
      return { path, modified: (await stat(path)).mtimeMs };
    }));
    candidates.sort((left, right) => right.modified - left.modified);
    await rename(candidates[0]!.path, directory);
  }
}

async function cleanGeneratedTlsArtifacts(parent: string, prefix: string): Promise<void> {
  const artifactPrefix = `.${prefix}-tls-`;
  const names = await readdir(parent);
  await Promise.all(names
    .filter((name) => name.startsWith(artifactPrefix))
    .map((name) => rm(join(parent, name), { recursive: true, force: true })));
}

function certificateNames(hosts: string[]): { commonName: string; altNames: Array<{ type: "dns" | "ip"; value: string }> } {
  const altNames = new Map<string, { type: "dns" | "ip"; value: string }>();
  const add = (host: string): void => {
    const normalized = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
    if (!normalized || normalized === "0.0.0.0" || normalized === "::") return;
    const addressType = isIP(normalized);
    if (addressType) altNames.set(`ip:${normalized}`, { type: "ip", value: normalized });
    else altNames.set(`dns:${normalized}`, { type: "dns", value: normalized });
  };
  add("localhost");
  add("127.0.0.1");
  add("::1");
  for (const host of hosts) add(host);
  const names = [...altNames.values()];
  const commonName = names.find((name) => name.type === "dns")?.value ?? "127.0.0.1";
  return { commonName, altNames: names };
}

function certificateSerialNumber(): string {
  const bytes = randomBytes(16);
  bytes[0] = bytes[0]! & 0x7f;
  if (bytes.every((byte) => byte === 0)) bytes[bytes.length - 1] = 1;
  return bytes.toString("hex");
}

function privateKeyPem(key: ArrayBuffer): string {
  const body = Buffer.from(key).toString("base64").match(/.{1,64}/g)?.join("\n") ?? "";
  return `-----BEGIN PRIVATE KEY-----\n${body}\n-----END PRIVATE KEY-----\n`;
}

async function writePrivateFile(path: string, contents: string): Promise<void> {
  const file = await open(path, "wx", 0o600);
  try {
    await file.writeFile(contents, "utf8");
    await file.sync();
  } finally {
    await file.close();
  }
}

async function writePublicFile(path: string, contents: string): Promise<void> {
  const file = await open(path, "wx", 0o644);
  try {
    await file.writeFile(contents, "utf8");
    await file.sync();
  } finally {
    await file.close();
  }
}

async function createGeneratedMaterial(directory: string, hosts: string[], prefix: string, clientAuth: boolean): Promise<TlsMaterial> {
  const parent = dirname(directory);
  await mkdir(parent, { recursive: true, mode: 0o700 });
  const releaseLock = await acquireGeneratedTlsLock(parent, prefix);
  try {
    await recoverGeneratedTlsDirectory(directory, parent, prefix);
    const existing = await readGeneratedMaterial(directory, prefix);
    if (existing && isStrictGeneratedCa(existing) && isStrictGeneratedLeaf(existing, hosts, clientAuth)) {
      await cleanGeneratedTlsArtifacts(parent, prefix);
      return publicTlsMaterial(existing);
    }

    const stagingDirectory = await mkdtemp(join(parent, `.${prefix}-tls-`));
    try {
      await chmod(stagingDirectory, 0o700);
      const paths = generatedPaths(stagingDirectory, prefix);
      const now = Date.now();
      const keyAlgorithm = { name: "ECDSA", namedCurve: "P-256" } as const;
      const signingAlgorithm = { name: "ECDSA", hash: "SHA-256" } as const;
      let caKeys: CryptoKeyPair;
      let ca: GeneratedX509Certificate;
      let caKeyPem: string;
      if (existing && isStrictGeneratedCa(existing)) {
        ca = new GeneratedX509Certificate(existing.ca!);
        const caPrivateDer = createPrivateKey(existing.caKey).export({ type: "pkcs8", format: "der" });
        const privateKey = await certificateCrypto.subtle.importKey(
          "pkcs8",
          new Uint8Array(caPrivateDer),
          keyAlgorithm,
          true,
          ["sign"],
        );
        const publicKey = await ca.publicKey.export(certificateCrypto);
        caKeys = { privateKey, publicKey };
        caKeyPem = existing.caKey;
      } else {
        caKeys = await certificateCrypto.subtle.generateKey(keyAlgorithm, true, ["sign", "verify"]);
        const caName = new Name([{ CN: [`Elasticsearch TypeScript ${prefix.toUpperCase()} CA`] }]);
        ca = await X509CertificateGenerator.createSelfSigned({
          serialNumber: certificateSerialNumber(),
          name: caName,
          notBefore: new Date(now - 60_000),
          notAfter: new Date(now + 10 * 365 * 24 * 60 * 60 * 1000),
          keys: caKeys,
          signingAlgorithm,
          extensions: [
            new BasicConstraintsExtension(true, undefined, true),
            new KeyUsagesExtension(KeyUsageFlags.keyCertSign | KeyUsageFlags.cRLSign, true),
            await SubjectKeyIdentifierExtension.create(caKeys.publicKey),
          ],
        });
        caKeyPem = privateKeyPem(await certificateCrypto.subtle.exportKey("pkcs8", caKeys.privateKey));
      }
      const names = certificateNames(hosts);
      const nodeKeys = await certificateCrypto.subtle.generateKey(keyAlgorithm, true, ["sign", "verify"]);
      const node = await X509CertificateGenerator.create({
        serialNumber: certificateSerialNumber(),
        subject: new Name([{ CN: [names.commonName] }]),
        issuer: ca.subject,
        notBefore: new Date(now - 60_000),
        notAfter: new Date(now + 365 * 24 * 60 * 60 * 1000),
        publicKey: nodeKeys.publicKey,
        signingKey: caKeys.privateKey,
        signingAlgorithm,
        extensions: [
          new BasicConstraintsExtension(false, undefined, true),
          new KeyUsagesExtension(KeyUsageFlags.digitalSignature, true),
          new ExtendedKeyUsageExtension([
            ExtendedKeyUsage.serverAuth,
            ...(clientAuth ? [ExtendedKeyUsage.clientAuth] : []),
          ]),
          new SubjectAlternativeNameExtension(names.altNames, false),
          await SubjectKeyIdentifierExtension.create(nodeKeys.publicKey),
          await AuthorityKeyIdentifierExtension.create(caKeys.publicKey),
        ],
      });
      const nodePrivateKey = await certificateCrypto.subtle.exportKey("pkcs8", nodeKeys.privateKey);
      const caPem = ca.toString("pem");
      const nodePem = node.toString("pem");
      const nodeKeyPem = privateKeyPem(nodePrivateKey);
      await writePrivateFile(paths.caKey, caKeyPem);
      await writePublicFile(paths.caCert, caPem);
      await writePrivateFile(paths.nodeKey, nodeKeyPem);
      await writePublicFile(paths.nodeCert, nodePem);

      let backupDirectory: string | undefined;
      try {
        await stat(directory);
        backupDirectory = join(parent, `.${prefix}-tls-backup-${Date.now()}-${randomBytes(8).toString("hex")}`);
        await rename(directory, backupDirectory);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      }
      try {
        await rename(stagingDirectory, directory);
      } catch (error) {
        if (backupDirectory) await rename(backupDirectory, directory);
        throw error;
      }
      await cleanGeneratedTlsArtifacts(parent, prefix);
      const pathsInDirectory = generatedPaths(directory, prefix);
      return {
        enabled: true,
        key: nodeKeyPem,
        cert: nodePem,
        certPath: pathsInDirectory.nodeCert,
        ca: caPem,
        caPath: pathsInDirectory.caCert,
        enrollmentCa: caPem,
        enrollmentCaKey: caKeyPem,
      };
    } catch (error) {
      await rm(stagingDirectory, { recursive: true, force: true });
      throw error;
    }
  } finally {
    await releaseLock();
  }
}

export async function loadTlsMaterial(configuration: TlsConfiguration): Promise<TlsMaterial> {
  const prefix = configuration.filePrefix ?? "http";
  const hasCertificate = configuration.certificatePath !== undefined;
  const hasPrivateKey = configuration.privateKeyPath !== undefined;
  const hasEnrollmentCaCertificate = configuration.enrollmentCaCertificatePath !== undefined;
  const hasEnrollmentCaPrivateKey = configuration.enrollmentCaPrivateKeyPath !== undefined;
  if (hasCertificate !== hasPrivateKey) {
    throw new Error("TLS requires both a certificate path and a private key path");
  }
  if (hasEnrollmentCaPrivateKey && !hasEnrollmentCaCertificate) {
    throw new Error("an enrollment CA private key path requires an enrollment CA certificate path");
  }
  if ((hasEnrollmentCaCertificate || hasEnrollmentCaPrivateKey) && !hasCertificate) {
    throw new Error("enrollment CA paths require an operator-provided certificate and private key");
  }
  if (configuration.caPath && !hasCertificate) {
    throw new Error("a TLS CA path requires an operator-provided certificate and private key");
  }
  if (!configuration.enabled) {
    if (hasCertificate || configuration.caPath) throw new Error("TLS certificate paths require TLS to be enabled");
    return { enabled: false };
  }
  if (hasCertificate && configuration.privateKeyPath) {
    const [cert, key, ca, enrollmentCa, enrollmentCaKey] = await Promise.all([
      readFile(configuration.certificatePath!, "utf8"),
      readFile(configuration.privateKeyPath, "utf8"),
      configuration.caPath ? readFile(configuration.caPath, "utf8") : Promise.resolve(undefined),
      configuration.enrollmentCaCertificatePath ? readFile(configuration.enrollmentCaCertificatePath, "utf8") : Promise.resolve(undefined),
      configuration.enrollmentCaPrivateKeyPath ? readFile(configuration.enrollmentCaPrivateKeyPath, "utf8") : Promise.resolve(undefined),
    ]);
    return {
      enabled: true,
      cert,
      certPath: configuration.certificatePath!,
      key,
      ...(ca ? { ca, caPath: configuration.caPath } : {}),
      ...(enrollmentCa ? { enrollmentCa } : {}),
      ...(enrollmentCaKey ? { enrollmentCaKey } : {}),
    };
  }
  return createGeneratedMaterial(
    join(configuration.dataPath, "security", prefix),
    [configuration.bindHost, configuration.advertiseHost],
    prefix,
    configuration.clientAuth ?? false,
  );
}

function certificateBlocks(pem: string): string[] {
  return pem.match(/-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/g) ?? [];
}

function certificateInfo(pem: string, path: string, hasPrivateKey: boolean): TlsCertificateInfo {
  const certificate = new NodeX509Certificate(pem);
  return {
    path,
    format: "PEM",
    alias: null,
    subject_dn: certificate.subject,
    serial_number: certificate.serialNumber.toLowerCase(),
    has_private_key: hasPrivateKey,
    expiry: new Date(Date.parse(certificate.validTo)).toISOString(),
    issuer: certificate.issuer,
  };
}

export function tlsCertificateInfo(material: TlsMaterial): TlsCertificateInfo[] {
  if (!material.enabled || !material.cert || !material.certPath) return [];
  const certificates = certificateBlocks(material.cert);
  const result = (certificates.length > 0 ? certificates : [material.cert])
    .map((certificate, index) => certificateInfo(certificate, material.certPath!, index === 0));
  if (!material.ca || !material.caPath) return result;
  const authorities = certificateBlocks(material.ca);
  result.push(...(authorities.length > 0 ? authorities : [material.ca])
    .map((certificate) => certificateInfo(certificate, material.caPath!, false)));
  return result;
}
