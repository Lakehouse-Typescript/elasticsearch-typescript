import { chmod, mkdir, mkdtemp, open, readFile, rename, rm } from "node:fs/promises";
import { isIP } from "node:net";
import { dirname, join } from "node:path";
import { X509Certificate } from "node:crypto";
import { generate } from "selfsigned";

export interface TlsMaterial {
  enabled: boolean;
  key?: string;
  cert?: string;
  certPath?: string;
  ca?: string;
  caPath?: string;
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

async function readGeneratedMaterial(directory: string, prefix: string): Promise<TlsMaterial | undefined> {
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
  if (missing.length > 0) {
    throw new Error(`TLS material in [${directory}] is incomplete; missing ${missing.map((key) => files[key as keyof typeof files]).join(", ")}`);
  }
  await Promise.all([paths.caKey, paths.nodeKey].map((path) => chmod(path, 0o600)));
  return {
    enabled: true,
    key: material.nodeKey!,
    cert: material.nodeCert!,
    certPath: paths.nodeCert,
    ca: material.caCert!,
    caPath: paths.caCert,
  };
}

function certificateNames(hosts: string[]): { commonName: string; altNames: Array<{ type: 2 | 7; value?: string; ip?: string }> } {
  const altNames = new Map<string, { type: 2 | 7; value?: string; ip?: string }>();
  const add = (host: string): void => {
    const normalized = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
    if (!normalized || normalized === "0.0.0.0" || normalized === "::") return;
    const addressType = isIP(normalized);
    if (addressType) altNames.set(`ip:${normalized}`, { type: 7, ip: normalized });
    else altNames.set(`dns:${normalized}`, { type: 2, value: normalized });
  };
  add("localhost");
  add("127.0.0.1");
  add("::1");
  for (const host of hosts) add(host);
  const names = [...altNames.values()];
  const commonName = names.find((name) => name.type === 2)?.value ?? "127.0.0.1";
  return { commonName, altNames: names };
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
  const existing = await readGeneratedMaterial(directory, prefix);
  if (existing) return existing;

  const stagingDirectory = await mkdtemp(join(parent, `.${prefix}-tls-`));
  try {
    await chmod(stagingDirectory, 0o700);
    const paths = generatedPaths(stagingDirectory, prefix);
    const now = Date.now();
    const ca = await generate([{ name: "commonName", value: `Elasticsearch TypeScript ${prefix.toUpperCase()} CA` }], {
      keyType: "ec",
      curve: "P-256",
      algorithm: "sha256",
      notBeforeDate: new Date(now - 60_000),
      notAfterDate: new Date(now + 10 * 365 * 24 * 60 * 60 * 1000),
      extensions: [
        { name: "basicConstraints", cA: true, critical: true },
        { name: "keyUsage", keyCertSign: true, cRLSign: true, critical: true },
      ],
    });
    const names = certificateNames(hosts);
    const node = await generate([{ name: "commonName", value: names.commonName }], {
      keyType: "ec",
      curve: "P-256",
      algorithm: "sha256",
      notBeforeDate: new Date(now - 60_000),
      notAfterDate: new Date(now + 365 * 24 * 60 * 60 * 1000),
      ca: { key: ca.private, cert: ca.cert },
      extensions: [
        { name: "basicConstraints", cA: false, critical: true },
        { name: "keyUsage", digitalSignature: true, keyEncipherment: true, critical: true },
        { name: "extKeyUsage", serverAuth: true, ...(clientAuth ? { clientAuth: true } : {}), critical: true },
        { name: "subjectAltName", altNames: names.altNames, critical: true },
      ],
    });
    await writePrivateFile(paths.caKey, ca.private);
    await writePublicFile(paths.caCert, ca.cert);
    await writePrivateFile(paths.nodeKey, node.private);
    await writePublicFile(paths.nodeCert, node.cert);
    try {
      await rename(stagingDirectory, directory);
    } catch (error) {
      if (!["EEXIST", "ENOTEMPTY"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
      await rm(stagingDirectory, { recursive: true, force: true });
      const concurrentMaterial = await readGeneratedMaterial(directory, prefix);
      if (!concurrentMaterial) throw error;
      return concurrentMaterial;
    }
    const pathsInDirectory = generatedPaths(directory, prefix);
    return {
      enabled: true,
      key: node.private,
      cert: node.cert,
      certPath: pathsInDirectory.nodeCert,
      ca: ca.cert,
      caPath: pathsInDirectory.caCert,
    };
  } catch (error) {
    await rm(stagingDirectory, { recursive: true, force: true });
    throw error;
  }
}

export async function loadTlsMaterial(configuration: TlsConfiguration): Promise<TlsMaterial> {
  const prefix = configuration.filePrefix ?? "http";
  const hasCertificate = configuration.certificatePath !== undefined;
  const hasPrivateKey = configuration.privateKeyPath !== undefined;
  if (hasCertificate !== hasPrivateKey) {
    throw new Error("TLS requires both a certificate path and a private key path");
  }
  if (configuration.caPath && !hasCertificate) {
    throw new Error("a TLS CA path requires an operator-provided certificate and private key");
  }
  if (!configuration.enabled) {
    if (hasCertificate || configuration.caPath) throw new Error("TLS certificate paths require TLS to be enabled");
    return { enabled: false };
  }
  if (hasCertificate && configuration.privateKeyPath) {
    const [cert, key, ca] = await Promise.all([
      readFile(configuration.certificatePath!, "utf8"),
      readFile(configuration.privateKeyPath, "utf8"),
      configuration.caPath ? readFile(configuration.caPath, "utf8") : Promise.resolve(undefined),
    ]);
    return {
      enabled: true,
      cert,
      certPath: configuration.certificatePath!,
      key,
      ...(ca ? { ca, caPath: configuration.caPath } : {}),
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
  const certificate = new X509Certificate(pem);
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
