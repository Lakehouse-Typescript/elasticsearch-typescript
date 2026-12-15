import { createHash, X509Certificate as NodeX509Certificate } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { CertBag, Certificate, CertificateChainValidationEngine, PFX } from "pkijs";
import { parse as parseYaml } from "yaml";

const DEFAULT_USERNAME_PATTERN = "CN=(.*?)(?:,|$)";
const PKI_REALM_SETTINGS_PREFIX = "xpack.security.authc.realms.pki.";

export interface PkiRealmDefinition {
  name: string;
  order: number;
  delegationEnabled: boolean;
  usernamePattern: RegExp;
  trustAnchors: Certificate[];
}

export type PkiDelegationAuthentication =
  | { status: "invalid_chain"; reason: "empty" | "unordered" | "malformed" }
  | { status: "rejected"; distinguishedName: string }
  | {
    status: "authenticated";
    username: string;
    distinguishedName: string;
    realm: { name: string; type: "pki" };
    certificateFingerprint: string;
    publicKeyFingerprint: string;
  };

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function flattenSettings(value: unknown, prefix = "", target = new Map<string, unknown>()): Map<string, unknown> {
  if (!isRecord(value)) return target;
  for (const [key, child] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (isRecord(child)) flattenSettings(child, path, target);
    else target.set(path, child);
  }
  return target;
}

function configuredBoolean(value: unknown, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  if (typeof value === "boolean") return value;
  if (typeof value === "string" && (value.toLowerCase() === "true" || value.toLowerCase() === "false")) {
    return value.toLowerCase() === "true";
  }
  throw new Error("PKI realm [delegation.enabled] must be a boolean");
}

function configuredOrder(value: unknown): number {
  if (value === undefined) return 2_147_483_647;
  const parsed = typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new Error("PKI realm [order] must be a non-negative integer");
  return parsed;
}

function pemCertificateDerValues(bytes: Buffer): Buffer[] | undefined {
  const content = bytes.toString("utf8");
  const matches = [...content.matchAll(/-----BEGIN CERTIFICATE-----\s*([A-Za-z0-9+/=\s]+?)\s*-----END CERTIFICATE-----/g)];
  if (matches.length === 0) return undefined;
  return matches.map((match) => Buffer.from(match[1]!.replace(/\s/g, ""), "base64"));
}

function passwordArrayBuffer(password: string): ArrayBuffer {
  const encoded = new TextEncoder().encode(password);
  return encoded.buffer.slice(encoded.byteOffset, encoded.byteOffset + encoded.byteLength) as ArrayBuffer;
}

async function loadPfxCertificates(bytes: Buffer, password: string): Promise<Certificate[]> {
  const pfx = PFX.fromBER(Uint8Array.from(bytes));
  const passwordBytes = passwordArrayBuffer(password);
  await pfx.parseInternalValues({ password: passwordBytes, checkIntegrity: true });
  const authenticatedSafe = pfx.parsedValue?.authenticatedSafe;
  if (!authenticatedSafe) throw new Error("PKCS#12 truststore does not contain an authenticated safe");
  await authenticatedSafe.parseInternalValues({
    safeContents: authenticatedSafe.safeContents.map(() => ({ password: passwordBytes })),
  });
  const parsed = authenticatedSafe.parsedValue as {
    safeContents?: Array<{ value?: { safeBags?: Array<{ bagValue?: unknown }> } }>;
  } | undefined;
  const certificates = (parsed?.safeContents ?? []).flatMap((content) => (content.value?.safeBags ?? []).flatMap((bag) => {
    const value = bag.bagValue;
    return value instanceof CertBag && value.parsedValue instanceof Certificate ? [value.parsedValue] : [];
  }));
  if (certificates.length === 0) throw new Error("PKCS#12 truststore does not contain certificates");
  return certificates;
}

async function loadCertificates(path: string, password = ""): Promise<Certificate[]> {
  const bytes = await readFile(path);
  const pemValues = pemCertificateDerValues(bytes);
  if (pemValues) {
    if (pemValues.length === 0 || pemValues.some((value) => value.length === 0)) {
      throw new Error(`PKI certificate authority file [${path}] contains no certificates`);
    }
    return pemValues.map((der) => Certificate.fromBER(Uint8Array.from(der)));
  }
  try {
    return [Certificate.fromBER(Uint8Array.from(bytes))];
  } catch {
    try {
      return await loadPfxCertificates(bytes, password);
    } catch (error) {
      throw new Error(`PKI truststore [${path}] could not be read as X.509 certificates or PKCS#12`, { cause: error });
    }
  }
}

export async function loadPkiRealms(
  configPath: string,
  secureSettings: ReadonlyMap<string, Buffer> = new Map(),
): Promise<PkiRealmDefinition[]> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (isRecord(error) && error.code === "ENOENT") return [];
    throw error;
  }

  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return [];
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const flattened = flattenSettings(parsed);
  const realmSettings = new Map<string, Map<string, unknown>>();
  for (const [key, value] of flattened) {
    if (!key.startsWith(PKI_REALM_SETTINGS_PREFIX)) continue;
    const suffix = key.slice(PKI_REALM_SETTINGS_PREFIX.length);
    const separator = suffix.indexOf(".");
    if (separator <= 0) continue;
    const name = suffix.slice(0, separator);
    const setting = suffix.slice(separator + 1);
    const settings = realmSettings.get(name) ?? new Map<string, unknown>();
    settings.set(setting, value);
    realmSettings.set(name, settings);
  }

  const realms: PkiRealmDefinition[] = [];
  for (const [name, settings] of realmSettings) {
    const order = configuredOrder(settings.get("order"));
    const realmEnabled = configuredBoolean(settings.get("enabled"), true);
    const delegationConfigured = configuredBoolean(settings.get("delegation.enabled"), false);
    const delegationEnabled = realmEnabled && delegationConfigured;
    const usernamePatternSource = settings.get("username_pattern") ?? DEFAULT_USERNAME_PATTERN;
    if (typeof usernamePatternSource !== "string") throw new Error(`PKI realm [${name}] [username_pattern] must be a string`);
    let usernamePattern: RegExp;
    try {
      usernamePattern = new RegExp(usernamePatternSource, "i");
    } catch (error) {
      throw new Error(`PKI realm [${name}] [username_pattern] is invalid`, { cause: error });
    }

    let trustAnchors: Certificate[] = [];
    if (delegationEnabled) {
      const configuredAuthorities = settings.get("certificate_authorities");
      let authorityPaths: string[] = [];
      if (configuredAuthorities !== undefined) {
        authorityPaths = typeof configuredAuthorities === "string"
          ? [configuredAuthorities]
          : Array.isArray(configuredAuthorities) && configuredAuthorities.every((entry) => typeof entry === "string")
            ? configuredAuthorities
            : [];
        if (authorityPaths.length === 0) {
          throw new Error(`PKI realm [${name}] [certificate_authorities] must contain certificate file paths`);
        }
      }
      const loaded = await Promise.all(authorityPaths.map(async (authorityPath) => {
        const path = resolve(configPath, authorityPath);
        return loadCertificates(path);
      }));
      trustAnchors = loaded.flat();
      const trustStorePath = settings.get("truststore.path");
      if (trustStorePath !== undefined) {
        if (typeof trustStorePath !== "string" || trustStorePath.length === 0) {
          throw new Error(`PKI realm [${name}] [truststore.path] must be a non-empty path`);
        }
        const securePassword = secureSettings.get(`${PKI_REALM_SETTINGS_PREFIX}${name}.truststore.secure_password`);
        const legacyPassword = settings.get("truststore.password");
        const password = securePassword?.toString("utf8")
          ?? (typeof legacyPassword === "string" ? legacyPassword : "");
        trustAnchors.push(...await loadCertificates(resolve(configPath, trustStorePath), password));
      }
      if (trustAnchors.length === 0) throw new Error(`PKI realm [${name}] contains no trusted certificates`);
    }
    realms.push({ name, order, delegationEnabled, usernamePattern, trustAnchors });
  }

  return realms.sort((left, right) => left.order - right.order || left.name.localeCompare(right.name));
}

function canonicalDistinguishedName(value: string): string {
  return value.split(/\r?\n/).map((entry) => entry.trim()).filter(Boolean).join(", ");
}

function sameDistinguishedName(left: string, right: string): boolean {
  return left.replace(/\r?\n/g, ", ").trim().toLowerCase() === right.replace(/\r?\n/g, ", ").trim().toLowerCase();
}

function certificateAllowsClientAuthentication(nativeCertificate: NodeX509Certificate, certificate: Certificate): boolean {
  const extendedKeyUsage = nativeCertificate.keyUsage;
  if (extendedKeyUsage !== undefined && extendedKeyUsage.length > 0
    && !extendedKeyUsage.includes("1.3.6.1.5.5.7.3.2")
    && !extendedKeyUsage.includes("2.5.29.37.0")) return false;

  const keyUsageExtension = certificate.extensions?.find((extension) => extension.extnID === "2.5.29.15");
  if (keyUsageExtension) {
    const parsedValue = keyUsageExtension.parsedValue as { valueBlock?: { valueHexView?: Uint8Array } } | undefined;
    const bits = parsedValue?.valueBlock?.valueHexView;
    if (!bits || ((bits[0] ?? 0) & 0x80) === 0) return false;
  }
  return true;
}

export async function authenticatePkiCertificateChain(
  certificateBytes: readonly Buffer[],
  realms: readonly PkiRealmDefinition[],
): Promise<PkiDelegationAuthentication> {
  if (certificateBytes.length === 0) return { status: "invalid_chain", reason: "empty" };

  let nativeCertificates: NodeX509Certificate[];
  let certificates: Certificate[];
  try {
    nativeCertificates = certificateBytes.map((bytes) => new NodeX509Certificate(bytes));
    certificates = certificateBytes.map((bytes) => Certificate.fromBER(Uint8Array.from(bytes)));
  } catch {
    return { status: "invalid_chain", reason: "malformed" };
  }

  for (let index = 0; index < nativeCertificates.length - 1; index += 1) {
    if (!sameDistinguishedName(nativeCertificates[index]!.issuer, nativeCertificates[index + 1]!.subject)) {
      return { status: "invalid_chain", reason: "unordered" };
    }
  }

  const leaf = nativeCertificates[0]!;
  const distinguishedName = canonicalDistinguishedName(leaf.subject);
  for (const realm of realms) {
    if (!realm.delegationEnabled) continue;
    let validation: Awaited<ReturnType<CertificateChainValidationEngine["verify"]>>;
    try {
      // PKI.js validates the last certificate in the supplied chain as the leaf.
      const validator = new CertificateChainValidationEngine({ certs: [...certificates].reverse(), trustedCerts: realm.trustAnchors });
      validation = await validator.verify({ passedWhenNotRevValues: true });
    } catch {
      continue;
    }
    if (!validation.result) continue;
    if (!certificateAllowsClientAuthentication(leaf, certificates[0]!)) continue;
    const match = realm.usernamePattern.exec(distinguishedName);
    const username = match?.[1];
    if (username === undefined || username.length === 0) continue;
    const publicKey = leaf.publicKey.export({ type: "spki", format: "der" });
    const fingerprint = (bytes: Uint8Array): string => createHash("sha256").update(bytes).digest("hex");
    return {
      status: "authenticated",
      username,
      distinguishedName,
      realm: { name: realm.name, type: "pki" },
      certificateFingerprint: fingerprint(leaf.raw),
      publicKeyFingerprint: fingerprint(publicKey),
    };
  }
  return { status: "rejected", distinguishedName };
}
