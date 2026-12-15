import { createPrivateKey, randomBytes, X509Certificate, type KeyObject } from "node:crypto";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { extname, resolve } from "node:path";
import { inflateRawSync } from "node:zlib";
import { DOMParser, XMLSerializer } from "@xmldom/xmldom";
import { SAML, ValidateInResponseTo, type CacheItem, type CacheProvider, type Profile, type SamlConfig } from "@node-saml/node-saml";
import { decryptXml } from "@node-saml/node-saml/lib/xml.js";
import { toPem as readJavaKeystore, type JksResult } from "jks-js";
import { CertBag, ContentInfo, PFX, PKCS8ShroudedKeyBag, PrivateKeyInfo } from "pkijs";
import { parse as parseYaml } from "yaml";

const SAML_METADATA_NAMESPACE = "urn:oasis:names:tc:SAML:2.0:metadata";
const SAML_PROTOCOL_NAMESPACE = "urn:oasis:names:tc:SAML:2.0:protocol";
const SAML_ASSERTION_NAMESPACE = "urn:oasis:names:tc:SAML:2.0:assertion";
const XML_ENCRYPTION_NAMESPACE = "http://www.w3.org/2001/04/xmlenc#";
const XML_SIGNATURE_NAMESPACE = "http://www.w3.org/2000/09/xmldsig#";
const SAML_SETTINGS_PREFIX = "xpack.security.authc.realms.saml.";
const REQUEST_ID_TTL_MS = 8 * 60 * 60 * 1000;
const MAX_METADATA_BYTES = 5 * 1024 * 1024;
const MAX_SAML_MESSAGE_BYTES = 10 * 1024 * 1024;
type XmlDocument = ReturnType<InstanceType<typeof DOMParser>["parseFromString"]>;
type XmlElement = NonNullable<XmlDocument["documentElement"]>;

interface SamlIdpMetadata {
  certificates: string[];
  entryPoint: string;
  logoutUrl?: string;
  xml: string;
  loadedAt: number;
}

interface SamlPrivateKeyMaterial {
  key: string;
  certificate: string;
}

export interface SamlSessionData {
  realmName: string;
  nameId?: string;
  nameIdFormat?: string;
  nameQualifier?: string;
  spNameQualifier?: string;
  sessionIndex?: string;
  inResponseTo?: string;
}

export interface SamlRealmDefinition {
  name: string;
  order: number;
  enabled: boolean;
  idpEntityId: string;
  metadataPath: string;
  spEntityId: string;
  spAcs: string;
  spLogout?: string;
  principalAttribute: string;
  groupsAttribute?: string;
  dnAttribute?: string;
  nameAttribute?: string;
  mailAttribute?: string;
  attributeDelimiterGroups?: string;
  attributePatterns: Map<string, RegExp>;
  privateAttributes: Set<string>;
  excludeRoles: string[];
  populateUserMetadata: boolean;
  allowedClockSkewMs: number;
  nameIdFormat?: string;
  nameIdAllowCreate: boolean;
  nameIdSpQualifier?: string;
  forceAuthn: boolean;
  requestedAuthnContext: string[];
  useSingleLogout: boolean;
  metadataRefreshMs: number;
  metadataMinimumRefreshMs: number;
  metadataFailOnError: boolean;
  metadataConnectTimeoutMs: number;
  metadataReadTimeoutMs: number;
  metadata?: SamlIdpMetadata;
  metadataRetryAt: number;
  metadataRefreshPromise?: Promise<SamlIdpMetadata>;
  signing?: SamlPrivateKeyMaterial;
  signingMessageTypes: string[];
  encryption?: SamlPrivateKeyMaterial;
  cacheProvider: SamlRealmCacheProvider;
}

export class SamlAuthenticationError extends Error {
  readonly statusCode: number;

  constructor(message: string, statusCode = 401, options?: ErrorOptions) {
    super(message, options);
    this.name = "SamlAuthenticationError";
    this.statusCode = statusCode;
  }
}

interface SamlAttributeValues {
  name: string;
  friendlyName?: string;
  values: string[];
}

export interface SamlAuthenticatedUser {
  username: string;
  full_name: string | null;
  email: string | null;
  metadata: Record<string, unknown>;
  groups: string[];
  dn?: string;
  samlSession: SamlSessionData;
  inResponseTo?: string;
}

export class SamlRealmCacheProvider implements CacheProvider {
  readonly #items = new Map<string, CacheItem & { expiresAt: number }>();

  seed(ids: readonly string[]): void {
    const expiresAt = Date.now() + REQUEST_ID_TTL_MS;
    const value = new Date().toISOString();
    for (const id of ids) this.#items.set(id, { value, createdAt: Date.now(), expiresAt });
    this.#prune();
  }

  async saveAsync(key: string, value: string): Promise<CacheItem | null> {
    const current = this.#get(key);
    if (current) return null;
    const item = { value, createdAt: Date.now(), expiresAt: Date.now() + REQUEST_ID_TTL_MS };
    this.#items.set(key, item);
    this.#prune();
    return { value: item.value, createdAt: item.createdAt };
  }

  async getAsync(key: string): Promise<string | null> {
    return this.#get(key)?.value ?? null;
  }

  async removeAsync(key: string | null): Promise<string | null> {
    if (key === null) return null;
    const item = this.#get(key);
    this.#items.delete(key);
    return item?.value ?? null;
  }

  async consumeAsync(key: string): Promise<string | null> {
    return this.removeAsync(key);
  }

  async saveIfAbsentAsync(key: string, value: string, expiresAtMs: number): Promise<boolean> {
    if (this.#get(key)) return false;
    if (this.#items.size >= 100_000) return false;
    this.#items.set(key, { value, createdAt: Date.now(), expiresAt: expiresAtMs });
    this.#prune();
    return true;
  }

  #get(key: string): (CacheItem & { expiresAt: number }) | undefined {
    const item = this.#items.get(key);
    if (item && item.expiresAt <= Date.now()) {
      this.#items.delete(key);
      return undefined;
    }
    return item;
  }

  #prune(): void {
    const now = Date.now();
    for (const [key, value] of this.#items) if (value.expiresAt <= now) this.#items.delete(key);
  }
}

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

function settingString(value: unknown, key: string, fallback?: string): string {
  if (value === undefined && fallback !== undefined) return fallback;
  if (typeof value !== "string" || value.trim().length === 0) throw new Error(`SAML setting [${key}] is required`);
  return value;
}

function settingBoolean(value: unknown, key: string, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  if (typeof value === "boolean") return value;
  if (typeof value === "string" && ["true", "false"].includes(value.toLowerCase())) return value.toLowerCase() === "true";
  throw new Error(`SAML setting [${key}] must be a boolean`);
}

function settingOrder(value: unknown, key: string): number {
  if (value === undefined) throw new Error(`SAML setting [${key}] is required`);
  const order = typeof value === "number" ? value
    : typeof value === "string" && /^[+-]?\d+$/u.test(value) ? Number(value)
      : Number.NaN;
  if (!Number.isInteger(order) || order < -2_147_483_648 || order > 2_147_483_647) {
    throw new Error(`SAML setting [${key}] must be a 32-bit integer`);
  }
  return order;
}

function settingDurationMs(value: unknown, key: string, fallbackMs: number): number {
  if (value === undefined) return fallbackMs;
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") throw new Error(`SAML setting [${key}] must be a duration`);
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)?$/u.exec(value.trim());
  if (!match) throw new Error(`SAML setting [${key}] must be a duration`);
  const amount = Number(match[1]);
  const multiplier = match[2] === "ms" ? 1 : match[2] === "m" ? 60_000 : match[2] === "h" ? 3_600_000 : match[2] === "d" ? 86_400_000 : 1_000;
  return amount * multiplier;
}

function settingStringList(value: unknown, key: string, fallback: string[] = []): string[] {
  if (value === undefined) return [...fallback];
  const values = typeof value === "string" ? value.split(",").map((entry) => entry.trim())
    : Array.isArray(value) && value.every((entry) => typeof entry === "string") ? value as string[]
      : undefined;
  if (!values || values.some((entry) => entry.length === 0)) throw new Error(`SAML setting [${key}] must be a list of strings`);
  return [...new Set(values)];
}

function settingUrl(value: unknown, key: string): string {
  const text = settingString(value, key);
  let url: URL;
  try {
    url = new URL(text);
  } catch (error) {
    throw new Error(`SAML setting [${key}] must be an absolute URL`, { cause: error });
  }
  if (!["https:", "http:"].includes(url.protocol) || url.username || url.password || url.hash) {
    throw new Error(`SAML setting [${key}] must be an HTTP or HTTPS URL without credentials or a fragment`);
  }
  return url.toString();
}

function parseXml(source: string, context: string): XmlDocument {
  if (source.length > MAX_METADATA_BYTES || /<!DOCTYPE\s/iu.test(source)) throw new Error(`${context} contains unsupported XML content`);
  const errors: string[] = [];
  let document: XmlDocument;
  try {
    document = new DOMParser({ onError: (level, message) => errors.push(`${level}: ${message}`) })
      .parseFromString(source, "application/xml");
  } catch (error) {
    throw new Error(`${context} is not valid XML`, { cause: error });
  }
  if (errors.length > 0 || !document.documentElement) throw new Error(`${context} is not valid XML${errors[0] ? `: ${errors[0]}` : ""}`);
  return document;
}

function descendants(element: XmlElement, namespace: string, localName: string): XmlElement[] {
  return Array.from(element.getElementsByTagNameNS(namespace, localName));
}

function certificatePemFromBase64(encoded: string): string {
  const compact = encoded.replace(/\s+/gu, "");
  if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u.test(compact)) {
    throw new Error("SAML metadata contains an invalid signing certificate");
  }
  const pem = `-----BEGIN CERTIFICATE-----\n${compact.match(/.{1,64}/gu)?.join("\n") ?? ""}\n-----END CERTIFICATE-----\n`;
  const certificate = new X509Certificate(pem);
  const now = Date.now();
  if (now < Date.parse(certificate.validFrom) || now > Date.parse(certificate.validTo)) {
    throw new Error("SAML metadata contains an expired or not-yet-valid signing certificate");
  }
  return pem;
}

function parseIdpMetadata(source: string, entityId: string, useSingleLogout: boolean): SamlIdpMetadata {
  const document = parseXml(source, "SAML IdP metadata");
  const root = document.documentElement!;
  const entities = [root, ...descendants(root, SAML_METADATA_NAMESPACE, "EntityDescriptor")];
  const descriptor = entities.find((candidate) => candidate.localName === "EntityDescriptor"
    && candidate.namespaceURI === SAML_METADATA_NAMESPACE && candidate.getAttribute("entityID") === entityId);
  if (!descriptor) throw new Error(`SAML metadata does not contain configured IdP entity [${entityId}]`);
  const idpDescriptor = descendants(descriptor, SAML_METADATA_NAMESPACE, "IDPSSODescriptor")
    .find((candidate) => candidate.getAttribute("protocolSupportEnumeration")?.split(/\s+/u).includes(SAML_PROTOCOL_NAMESPACE));
  if (!idpDescriptor) throw new Error(`SAML metadata for IdP [${entityId}] has no SAML 2.0 identity provider descriptor`);

  const endpoints = descendants(idpDescriptor, SAML_METADATA_NAMESPACE, "SingleSignOnService");
  const redirectEndpoint = endpoints.find((endpoint) => endpoint.getAttribute("Binding") === "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect");
  const entryPoint = redirectEndpoint?.getAttribute("Location");
  if (!entryPoint) throw new Error(`SAML metadata for IdP [${entityId}] has no HTTP-Redirect single sign-on service`);
  settingUrl(entryPoint, "idp.metadata.path SingleSignOnService Location");

  const certificates = descendants(idpDescriptor, SAML_METADATA_NAMESPACE, "KeyDescriptor")
    .filter((keyDescriptor) => !keyDescriptor.getAttribute("use") || keyDescriptor.getAttribute("use") === "signing")
    .flatMap((keyDescriptor) => descendants(keyDescriptor, XML_SIGNATURE_NAMESPACE, "X509Certificate"))
    .map((certificate) => certificatePemFromBase64(certificate.textContent ?? ""));
  if (certificates.length === 0) throw new Error(`SAML metadata for IdP [${entityId}] has no signing certificate`);

  const logoutUrl = useSingleLogout
    ? descendants(idpDescriptor, SAML_METADATA_NAMESPACE, "SingleLogoutService")
      .find((endpoint) => endpoint.getAttribute("Binding") === "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect")
      ?.getAttribute("Location") || undefined
    : undefined;
  if (logoutUrl) settingUrl(logoutUrl, "idp.metadata.path SingleLogoutService Location");
  return { certificates, entryPoint, ...(logoutUrl ? { logoutUrl } : {}), xml: source, loadedAt: Date.now() };
}

async function readMetadataSource(realm: Pick<SamlRealmDefinition, "metadataPath" | "metadataConnectTimeoutMs" | "metadataReadTimeoutMs">, configPath: string): Promise<string> {
  const rawPath = realm.metadataPath;
  if (/^[A-Za-z][A-Za-z0-9+.-]*:/u.test(rawPath)) {
    const url = new URL(rawPath);
    if (url.protocol === "file:") {
      if (url.hostname && url.hostname !== "localhost") throw new Error("SAML metadata file URL must refer to the local host");
      return await readLimitedFile(fileURLToPath(url), "SAML IdP metadata");
    }
    if (url.protocol !== "https:" || url.username || url.password || url.hash) {
      throw new Error("SAML [idp.metadata.path] URL must use HTTPS or the file scheme");
    }
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), realm.metadataConnectTimeoutMs + realm.metadataReadTimeoutMs);
    try {
      const response = await fetch(url, { signal: controller.signal, redirect: "follow" });
      if (!response.ok) throw new Error(`SAML metadata request returned HTTP ${response.status}`);
      if (new URL(response.url).protocol !== "https:") throw new Error("SAML metadata redirect must use HTTPS");
      const declaredLength = Number(response.headers.get("content-length"));
      if (Number.isFinite(declaredLength) && declaredLength > MAX_METADATA_BYTES) throw new Error("SAML IdP metadata exceeds the 5 MiB limit");
      const bytes = Buffer.from(await response.arrayBuffer());
      if (bytes.length > MAX_METADATA_BYTES) throw new Error("SAML IdP metadata exceeds the 5 MiB limit");
      return bytes.toString("utf8");
    } finally {
      clearTimeout(timeout);
    }
  }
  return await readLimitedFile(resolve(configPath, rawPath), "SAML IdP metadata");
}

async function readLimitedFile(path: string, label: string): Promise<string> {
  const bytes = await readFile(path);
  if (bytes.length > MAX_METADATA_BYTES) throw new Error(`${label} exceeds the 5 MiB limit`);
  return bytes.toString("utf8");
}

function stringToArrayBuffer(value: string): ArrayBuffer {
  const bytes = Buffer.from(value, "utf8");
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}

function bufferToArrayBuffer(value: Buffer): ArrayBuffer {
  return value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength) as ArrayBuffer;
}

function bytesToCertificatePem(value: ArrayBuffer): string {
  const bytes = Buffer.from(new Uint8Array(value));
  const certificate = new X509Certificate(bytes);
  const encoded = Buffer.from(certificate.raw).toString("base64");
  return `-----BEGIN CERTIFICATE-----\n${encoded.match(/.{1,64}/gu)?.join("\n") ?? ""}\n-----END CERTIFICATE-----\n`;
}

async function readPkcs12KeyPairs(bytes: Buffer, storePassword: string, keyPassword: string): Promise<JksResult> {
  const pfx = PFX.fromBER(bufferToArrayBuffer(bytes));
  await pfx.parseInternalValues({ password: stringToArrayBuffer(storePassword) });
  const authenticatedSafe = pfx.parsedValue?.authenticatedSafe;
  if (!authenticatedSafe) throw new Error("PKCS#12 keystore does not contain an authenticated safe");
  await authenticatedSafe.parseInternalValues({
    safeContents: authenticatedSafe.safeContents.map((content) => content.contentType === ContentInfo.ENCRYPTED_DATA
      ? { password: stringToArrayBuffer(keyPassword) }
      : {}),
  });
  const parsedSafeContents = authenticatedSafe.parsedValue?.safeContents as Array<{ value: { safeBags: Array<{
    bagId: string;
    bagValue: unknown;
    bagAttributes?: Array<{ type: string; values: Array<{ valueBlock?: { value?: unknown; valueHexView?: ArrayBuffer } }> }>;
  }> } }> | undefined;
  if (!parsedSafeContents) throw new Error("PKCS#12 keystore contents could not be read");

  const certificates: Array<{ alias?: string; localKeyId?: string; certificate: string }> = [];
  const privateKeys: Array<{ alias?: string; localKeyId?: string; key: string }> = [];
  for (const safeContents of parsedSafeContents) {
    for (const bag of safeContents.value.safeBags) {
      const attributes = bag.bagAttributes ?? [];
      const friendlyName = attributes.find((attribute) => attribute.type === "1.2.840.113549.1.9.20")?.values[0]?.valueBlock?.value;
      const localKeyIdValue = attributes.find((attribute) => attribute.type === "1.2.840.113549.1.9.21")?.values[0]?.valueBlock?.valueHexView;
      const alias = typeof friendlyName === "string" ? friendlyName : undefined;
      const localKeyId = localKeyIdValue ? Buffer.from(new Uint8Array(localKeyIdValue)).toString("hex") : undefined;
      if (bag.bagId === "1.2.840.113549.1.12.10.1.3") {
        const certBag = bag.bagValue as CertBag;
        const certValue = certBag.certValue as unknown as { valueBlock: { valueHexView: ArrayBuffer } };
        certificates.push({
          ...(alias ? { alias } : {}),
          ...(localKeyId ? { localKeyId } : {}),
          certificate: bytesToCertificatePem(certValue.valueBlock.valueHexView),
        });
        continue;
      }
      if (bag.bagId !== "1.2.840.113549.1.12.10.1.1" && bag.bagId !== "1.2.840.113549.1.12.10.1.2") continue;
      let privateKeyInfo: PrivateKeyInfo;
      if (bag.bagId === "1.2.840.113549.1.12.10.1.2") {
        const shroudedBag = bag.bagValue as PKCS8ShroudedKeyBag & {
          parseInternalValues(parameters: { password: ArrayBuffer }): Promise<void>;
          parsedValue?: PrivateKeyInfo;
        };
        await shroudedBag.parseInternalValues({ password: stringToArrayBuffer(keyPassword) });
        if (!shroudedBag.parsedValue) throw new Error("PKCS#12 private key could not be decrypted");
        privateKeyInfo = shroudedBag.parsedValue;
      } else {
        privateKeyInfo = bag.bagValue as PrivateKeyInfo;
      }
      const der = Buffer.from(new Uint8Array(privateKeyInfo.toSchema().toBER(false)));
      let privateKey: KeyObject;
      try {
        privateKey = createPrivateKey({ key: der, format: "der", type: "pkcs8" });
      } catch (error) {
        throw new Error("PKCS#12 keystore contains an invalid private key", { cause: error });
      }
      if (privateKey.asymmetricKeyType !== "rsa") throw new Error(`PKCS#12 keystore uses unsupported key algorithm [${privateKey.asymmetricKeyType}]`);
      const key = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
      privateKeys.push({ ...(alias ? { alias } : {}), ...(localKeyId ? { localKeyId } : {}), key });
    }
  }

  const result: JksResult = {};
  for (const [index, privateKey] of privateKeys.entries()) {
    const certificate = (privateKey.localKeyId
      ? certificates.find((candidate) => candidate.localKeyId === privateKey.localKeyId)
      : undefined) ?? (privateKey.alias ? certificates.find((candidate) => candidate.alias === privateKey.alias) : undefined);
    if (!certificate) throw new Error(`PKCS#12 key [${privateKey.alias ?? index}] has no matching certificate`);
    const name = privateKey.alias ?? certificate.alias ?? privateKey.localKeyId ?? `key-${index}`;
    result[name] = { key: privateKey.key, cert: certificate.certificate };
  }
  return result;
}

async function loadKeyMaterial(
  settings: ReadonlyMap<string, unknown>,
  secureSettings: ReadonlyMap<string, Buffer>,
  realmKey: string,
  prefix: "signing" | "encryption",
  configPath: string,
): Promise<SamlPrivateKeyMaterial | undefined> {
  const keyPath = settings.get(`${prefix}.key`);
  const certificatePath = settings.get(`${prefix}.certificate`);
  const keystorePath = settings.get(`${prefix}.keystore.path`);
  if (keystorePath === undefined) {
    const orphanedKeystoreSetting = [`${prefix}.keystore.type`, `${prefix}.keystore.alias`].find((key) => settings.has(key));
    if (orphanedKeystoreSetting) throw new Error(`SAML setting [${realmKey}${orphanedKeystoreSetting}] requires [${prefix}.keystore.path]`);
  }
  if (keystorePath !== undefined && (keyPath !== undefined || certificatePath !== undefined)) {
    throw new Error(`SAML [${prefix}.keystore.path] cannot be combined with [${prefix}.key] or [${prefix}.certificate]`);
  }
  if (keystorePath !== undefined) {
    if (typeof keystorePath !== "string" || keystorePath.trim().length === 0) {
      throw new Error(`SAML setting [${realmKey}${prefix}.keystore.path] must be a non-empty path`);
    }
    const keystoreBytes = await readFile(resolve(configPath, keystorePath));
    const configuredType = settings.get(`${prefix}.keystore.type`);
    const inferredType = [".p12", ".pfx", ".pkcs12"].includes(extname(keystorePath).toLowerCase()) ? "PKCS12" : "jks";
    const keystoreType = configuredType === undefined ? inferredType
      : typeof configuredType === "string" && ["jks", "pkcs12"].includes(configuredType.toLowerCase())
        ? configuredType.toLowerCase() === "jks" ? "jks" : "PKCS12"
        : undefined;
    if (!keystoreType) throw new Error(`SAML setting [${realmKey}${prefix}.keystore.type] must be [jks] or [PKCS12]`);
    const detectedType = keystoreBytes.length >= 4 && keystoreBytes.readUInt32BE(0) === 0xfeedfeed ? "jks" : "PKCS12";
    if (detectedType !== keystoreType) {
      throw new Error(`SAML ${prefix} keystore content does not match configured type [${keystoreType}]`);
    }
    const storePassword = secureSettings.get(`${realmKey}${prefix}.keystore.secure_password`)?.toString("utf8") ?? "";
    const keyPassword = secureSettings.get(`${realmKey}${prefix}.keystore.secure_key_password`)?.toString("utf8") ?? storePassword;
    let entries: JksResult;
    try {
      entries = keystoreType === "PKCS12"
        ? await readPkcs12KeyPairs(keystoreBytes, storePassword, keyPassword)
        : readJavaKeystore(keystoreBytes, storePassword, keyPassword);
    } catch (error) {
      throw new Error(`SAML ${prefix} keystore could not be opened`, { cause: error });
    }
    const aliasValue = settings.get(`${prefix}.keystore.alias`);
    if (aliasValue !== undefined && (typeof aliasValue !== "string" || aliasValue.trim().length === 0)) {
      throw new Error(`SAML setting [${realmKey}${prefix}.keystore.alias] must be a non-empty string`);
    }
    const candidates = Object.entries(entries).flatMap(([alias, entry]) => {
      if (aliasValue !== undefined && alias !== aliasValue) return [];
      if (!entry.cert || !entry.key) return [];
      return [{ alias, certificate: entry.cert, key: entry.key }];
    });
    if (candidates.length === 0) {
      const aliasReason = aliasValue === undefined ? "does not contain an RSA key pair" : `does not contain key alias [${aliasValue}]`;
      throw new Error(`SAML ${prefix} keystore ${aliasReason}`);
    }
    if (candidates.length > 1) {
      throw new Error(`SAML ${prefix} keystore contains multiple key pairs. Configure [${prefix}.keystore.alias] to select one`);
    }
    const { alias, certificate: certificatePem, key: keyPem } = candidates[0]!;
    const certificateMatch = /-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/u.exec(certificatePem);
    if (!certificateMatch) throw new Error(`SAML ${prefix} keystore alias [${alias}] has no PEM certificate`);
    let privateKey: KeyObject;
    try {
      privateKey = createPrivateKey(keyPem);
    } catch (error) {
      throw new Error(`SAML ${prefix} keystore alias [${alias}] has an invalid private key`, { cause: error });
    }
    if (privateKey.asymmetricKeyType !== "rsa") {
      throw new Error(`SAML ${prefix} keystore alias [${alias}] uses unsupported key algorithm [${privateKey.asymmetricKeyType}]`);
    }
    const certificate = new X509Certificate(certificateMatch[0]);
    if (!certificate.checkPrivateKey(privateKey)) throw new Error(`SAML ${prefix} keystore alias [${alias}] key does not match its certificate`);
    return { key: privateKey.export({ type: "pkcs8", format: "pem" }).toString(), certificate: certificateMatch[0] };
  }
  if (keyPath === undefined && certificatePath === undefined) return undefined;
  if (typeof keyPath !== "string" || keyPath.length === 0 || typeof certificatePath !== "string" || certificatePath.length === 0) {
    throw new Error(`SAML ${prefix} requires both [${prefix}.key] and [${prefix}.certificate]`);
  }
  const keyBytes = await readFile(resolve(configPath, keyPath));
  const certificateBytes = await readFile(resolve(configPath, certificatePath));
  const passphraseValue = secureSettings.get(`${realmKey}${prefix}.secure_key_passphrase`);
  let privateKey: KeyObject;
  try {
    privateKey = createPrivateKey({ key: keyBytes, ...(passphraseValue ? { passphrase: passphraseValue } : {}) });
  } catch (error) {
    throw new Error(`SAML ${prefix} private key could not be loaded`, { cause: error });
  }
  const keyPem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  const certificateText = certificateBytes.toString("utf8");
  const certificateMatch = /-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/u.exec(certificateText);
  if (!certificateMatch) throw new Error(`SAML ${prefix} certificate file does not contain a PEM certificate`);
  const certificate = new X509Certificate(certificateMatch[0]);
  if (!certificate.checkPrivateKey(privateKey)) throw new Error(`SAML ${prefix} private key does not match its certificate`);
  if (privateKey.asymmetricKeyType !== "rsa") {
    throw new Error(`SAML ${prefix} private key uses unsupported algorithm [${privateKey.asymmetricKeyType}]`);
  }
  return { key: keyPem, certificate: certificateMatch[0] };
}

async function readElasticsearchSettings(configPath: string): Promise<Map<string, unknown>> {
  let source: string;
  try {
    source = await readFile(resolve(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (isRecord(error) && error.code === "ENOENT") return new Map();
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return new Map();
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  return flattenSettings(parsed);
}

export async function loadSamlRealms(
  configPath: string,
  secureSettings: ReadonlyMap<string, Buffer> = new Map(),
): Promise<SamlRealmDefinition[]> {
  const flattened = await readElasticsearchSettings(configPath);
  const grouped = new Map<string, Map<string, unknown>>();
  for (const [key, value] of flattened) {
    if (!key.startsWith(SAML_SETTINGS_PREFIX)) continue;
    const suffix = key.slice(SAML_SETTINGS_PREFIX.length);
    const separator = suffix.indexOf(".");
    if (separator <= 0) continue;
    const realmName = suffix.slice(0, separator);
    const setting = suffix.slice(separator + 1);
    const settings = grouped.get(realmName) ?? new Map<string, unknown>();
    settings.set(setting, value);
    grouped.set(realmName, settings);
  }

  const realms: SamlRealmDefinition[] = [];
  for (const [name, settings] of grouped) {
    if (settings.get("type") !== undefined && settings.get("type") !== "saml") continue;
    if (!settingBoolean(settings.get("enabled"), `${SAML_SETTINGS_PREFIX}${name}.enabled`, true)) continue;
    const realmKey = `${SAML_SETTINGS_PREFIX}${name}.`;
    const required = (key: string, value: unknown, fallback?: string): string => settingString(value, `${realmKey}${key}`, fallback);
    const patterns = new Map<string, RegExp>();
    for (const property of ["principal", "groups", "dn", "name", "mail"]) {
      const source = settings.get(`attribute_patterns.${property}`);
      if (source === undefined) continue;
      if (typeof source !== "string") throw new Error(`SAML setting [${realmKey}attribute_patterns.${property}] must be a string`);
      try {
        patterns.set(property, new RegExp(source));
      } catch (error) {
        throw new Error(`SAML setting [${realmKey}attribute_patterns.${property}] is invalid`, { cause: error });
      }
    }
    const groupDelimiterValue = settings.get("attribute_delimiters.groups");
    if (groupDelimiterValue !== undefined && (typeof groupDelimiterValue !== "string" || groupDelimiterValue.length === 0)) {
      throw new Error(`SAML setting [${realmKey}attribute_delimiters.groups] must be a non-empty string`);
    }
    if (groupDelimiterValue !== undefined && patterns.has("groups")) {
      throw new Error(`SAML settings [${realmKey}attribute_delimiters.groups] and [${realmKey}attribute_patterns.groups] cannot both be set`);
    }
    const metadataPath = required("idp.metadata.path", settings.get("idp.metadata.path"));
    const metadataRefreshMs = settingDurationMs(settings.get("idp.metadata.http.refresh"), `${realmKey}idp.metadata.http.refresh`, 3_600_000);
    const metadataMinimumRefreshMs = settingDurationMs(settings.get("idp.metadata.http.minimum_refresh"), `${realmKey}idp.metadata.http.minimum_refresh`, 300_000);
    if (metadataMinimumRefreshMs > metadataRefreshMs) {
      throw new Error(`SAML setting [${realmKey}idp.metadata.http.minimum_refresh] cannot exceed [idp.metadata.http.refresh]`);
    }
    const useSingleLogout = settingBoolean(settings.get("idp.use_single_logout"), `${realmKey}idp.use_single_logout`, true);
    const signingMessageTypes = settingStringList(settings.get("signing.saml_messages"), `${realmKey}signing.saml_messages`, ["*"]);
    const supportedSigningMessageTypes = new Set(["*", "AuthnRequest", "LogoutRequest", "LogoutResponse"]);
    const unsupportedSigningMessageType = signingMessageTypes.find((messageType) => !supportedSigningMessageTypes.has(messageType));
    if (unsupportedSigningMessageType) {
      throw new Error(`SAML setting [${realmKey}signing.saml_messages] does not support message type [${unsupportedSigningMessageType}]`);
    }
    const privateAttributes = new Set(settingStringList(settings.get("private_attributes"), `${realmKey}private_attributes`));
    const excludeRoles = settingStringList(settings.get("exclude_roles"), `${realmKey}exclude_roles`);
    for (const attributeName of ["principal", "groups", "dn", "name", "mail"]) {
      const configuredAttribute = settings.get(`attributes.${attributeName}`);
      if (typeof configuredAttribute === "string" && privateAttributes.has(configuredAttribute)) {
        throw new Error(`SAML attribute [${configuredAttribute}] cannot be both private and configured as [attributes.${attributeName}]`);
      }
    }
    const realm: SamlRealmDefinition = {
      name,
      order: settingOrder(settings.get("order"), `${realmKey}order`),
      enabled: true,
      idpEntityId: required("idp.entity_id", settings.get("idp.entity_id")),
      metadataPath,
      spEntityId: required("sp.entity_id", settings.get("sp.entity_id")),
      spAcs: settingUrl(settings.get("sp.acs"), `${realmKey}sp.acs`),
      principalAttribute: required("attributes.principal", settings.get("attributes.principal")),
      attributePatterns: patterns,
      privateAttributes,
      excludeRoles,
      populateUserMetadata: settingBoolean(settings.get("populate_user_metadata"), `${realmKey}populate_user_metadata`, true),
      allowedClockSkewMs: settingDurationMs(settings.get("allowed_clock_skew"), `${realmKey}allowed_clock_skew`, 180_000),
      nameIdAllowCreate: settingBoolean(settings.get("nameid.allow_create"), `${realmKey}nameid.allow_create`, false),
      forceAuthn: settingBoolean(settings.get("force_authn"), `${realmKey}force_authn`, false),
      requestedAuthnContext: settingStringList(settings.get("req_authn_context_class_ref"), `${realmKey}req_authn_context_class_ref`),
      useSingleLogout,
      signingMessageTypes,
      metadataRefreshMs,
      metadataMinimumRefreshMs,
      metadataFailOnError: settingBoolean(settings.get("idp.metadata.http.fail_on_error"), `${realmKey}idp.metadata.http.fail_on_error`, false),
      metadataConnectTimeoutMs: settingDurationMs(settings.get("idp.metadata.http.connect_timeout"), `${realmKey}idp.metadata.http.connect_timeout`, 5_000),
      metadataReadTimeoutMs: settingDurationMs(settings.get("idp.metadata.http.read_timeout"), `${realmKey}idp.metadata.http.read_timeout`, 10_000),
      metadataRetryAt: 0,
      cacheProvider: new SamlRealmCacheProvider(),
      ...(settings.get("sp.logout") === undefined ? {} : { spLogout: settingUrl(settings.get("sp.logout"), `${realmKey}sp.logout`) }),
      ...(settings.get("attributes.groups") === undefined ? {} : { groupsAttribute: required("attributes.groups", settings.get("attributes.groups")) }),
      ...(settings.get("attributes.dn") === undefined ? {} : { dnAttribute: required("attributes.dn", settings.get("attributes.dn")) }),
      ...(settings.get("attributes.name") === undefined ? {} : { nameAttribute: required("attributes.name", settings.get("attributes.name")) }),
      ...(settings.get("attributes.mail") === undefined ? {} : { mailAttribute: required("attributes.mail", settings.get("attributes.mail")) }),
      ...(groupDelimiterValue === undefined ? {} : { attributeDelimiterGroups: groupDelimiterValue as string }),
      ...(settings.get("nameid_format") === undefined ? {} : { nameIdFormat: required("nameid_format", settings.get("nameid_format")) }),
      ...(settings.get("nameid.sp_qualifier") === undefined ? {} : { nameIdSpQualifier: required("nameid.sp_qualifier", settings.get("nameid.sp_qualifier")) }),
    };
    const entityId = realm.idpEntityId;
    if (entityId.length > 1024) throw new Error(`SAML setting [${realmKey}idp.entity_id] cannot exceed 1024 characters`);
    const signing = await loadKeyMaterial(settings, secureSettings, realmKey, "signing", configPath);
    const encryption = await loadKeyMaterial(settings, secureSettings, realmKey, "encryption", configPath);
    if (settings.has("signing.saml_messages") && !signing) {
      throw new Error(`SAML setting [${realmKey}signing.saml_messages] requires a signing key`);
    }
    if (signing) realm.signing = signing;
    if (encryption) realm.encryption = encryption;
    try {
      realm.metadata = parseIdpMetadata(await readMetadataSource(realm, configPath), realm.idpEntityId, realm.useSingleLogout);
      realm.metadataRetryAt = Date.now() + (metadataPath.startsWith("https:") ? metadataRefreshMs : 5_000);
    } catch (error) {
      const remoteMetadata = metadataPath.startsWith("https:");
      if (!remoteMetadata || realm.metadataFailOnError) throw error;
      realm.metadataRetryAt = Date.now() + metadataMinimumRefreshMs;
    }
    realms.push(realm);
  }
  const duplicateOrder = new Set<number>();
  for (const realm of realms) {
    if (duplicateOrder.has(realm.order)) throw new Error(`SAML realm order [${realm.order}] must be unique`);
    duplicateOrder.add(realm.order);
  }
  return realms.sort((left, right) => left.order - right.order || left.name.localeCompare(right.name));
}

async function ensureSamlMetadata(realm: SamlRealmDefinition, configPath: string): Promise<SamlIdpMetadata> {
  if (realm.metadata && Date.now() < realm.metadataRetryAt) return realm.metadata;
  if (!realm.metadata && Date.now() < realm.metadataRetryAt) {
    throw new SamlAuthenticationError(`SAML realm [${realm.name}] metadata is unavailable`, 503);
  }
  if (realm.metadataRefreshPromise) return await realm.metadataRefreshPromise;
  realm.metadataRefreshPromise = (async () => {
    try {
      const metadata = parseIdpMetadata(await readMetadataSource(realm, configPath), realm.idpEntityId, realm.useSingleLogout);
      realm.metadata = metadata;
      realm.metadataRetryAt = Date.now() + (realm.metadataPath.startsWith("https:") ? realm.metadataRefreshMs : 5_000);
      return metadata;
    } catch (error) {
      realm.metadataRetryAt = Date.now() + realm.metadataMinimumRefreshMs;
      if (realm.metadata) return realm.metadata;
      throw new SamlAuthenticationError(`SAML realm [${realm.name}] metadata is unavailable`, 503, { cause: error });
    } finally {
      delete realm.metadataRefreshPromise;
    }
  })();
  return await realm.metadataRefreshPromise;
}

function buildSamlConfig(
  realm: SamlRealmDefinition,
  metadata: SamlIdpMetadata,
  ids: readonly string[],
  generateUniqueId: () => string,
  inResponseTo: "ifPresent" | "always" | "never" = "ifPresent",
  messageType?: "AuthnRequest" | "LogoutRequest" | "LogoutResponse",
  includeSigningMaterial = false,
): SamlConfig {
  realm.cacheProvider.seed(ids);
  const signsMessage = realm.signing !== undefined && (includeSigningMaterial
    || (messageType !== undefined && (realm.signingMessageTypes.includes("*") || realm.signingMessageTypes.includes(messageType))));
  return {
    callbackUrl: realm.spAcs,
    issuer: realm.spEntityId,
    idpIssuer: realm.idpEntityId,
    idpCert: metadata.certificates,
    entryPoint: metadata.entryPoint,
    logoutUrl: metadata.logoutUrl ?? metadata.entryPoint,
    ...(realm.spLogout ? { logoutCallbackUrl: realm.spLogout } : {}),
    audience: realm.spEntityId,
    identifierFormat: realm.nameIdFormat ?? null,
    allowCreate: realm.nameIdAllowCreate,
    ...(realm.nameIdSpQualifier ? { spNameQualifier: realm.nameIdSpQualifier } : {}),
    acceptedClockSkewMs: realm.allowedClockSkewMs,
    forceAuthn: realm.forceAuthn,
    disableRequestedAuthnContext: realm.requestedAuthnContext.length === 0,
    authnContext: realm.requestedAuthnContext,
    wantAuthnResponseSigned: false,
    wantAssertionsSigned: false,
    validateInResponseTo: ValidateInResponseTo[inResponseTo],
    rejectReplayedAssertions: true,
    requestIdExpirationPeriodMs: REQUEST_ID_TTL_MS,
    cacheProvider: realm.cacheProvider,
    generateUniqueId,
    ...(signsMessage && realm.signing ? {
      privateKey: realm.signing.key,
      publicCert: realm.signing.certificate,
      signatureAlgorithm: "sha256" as const,
      digestAlgorithm: "http://www.w3.org/2001/04/xmlenc#sha256",
    } : {}),
    ...(realm.encryption ? { decryptionPvk: realm.encryption.key } : {}),
  };
}

export async function prepareSamlAuthentication(
  realm: SamlRealmDefinition,
  configPath: string,
  relayState?: string,
): Promise<{ id: string; redirect: string }> {
  const metadata = await ensureSamlMetadata(realm, configPath);
  let requestId: string | undefined;
  const saml = new SAML(buildSamlConfig(realm, metadata, [], () => {
    requestId = `_${randomBytes(20).toString("hex")}`;
    return requestId;
  }, "ifPresent", "AuthnRequest"));
  const redirect = await saml.getAuthorizeUrlAsync(relayState ?? "", {});
  if (!requestId) throw new SamlAuthenticationError(`SAML realm [${realm.name}] did not create an authentication request ID`, 500);
  return { id: requestId, redirect };
}

export function selectSamlRealms(
  realms: readonly SamlRealmDefinition[],
  selection: { realm?: unknown; acs?: unknown },
): SamlRealmDefinition[] {
  if (selection.realm !== undefined && selection.acs !== undefined) throw new Error("SAML realm selection must specify either [realm] or [acs]");
  if (selection.realm !== undefined) {
    if (typeof selection.realm !== "string" || selection.realm.length === 0) throw new Error("SAML [realm] must be a non-empty string");
    const match = realms.find((realm) => realm.name === selection.realm);
    if (match) return [match];
    throw new Error(`SAML realm [${selection.realm}] is not configured`);
  }
  if (selection.acs !== undefined) {
    if (typeof selection.acs !== "string" || selection.acs.length === 0) throw new Error("SAML [acs] must be a non-empty string");
    const matches = realms.filter((realm) => realm.spAcs === selection.acs);
    if (matches.length === 1) return matches;
    if (matches.length === 0) throw new Error(`SAML realm for ACS [${selection.acs}] is not configured`);
    throw new Error(`Multiple SAML realms are configured for ACS [${selection.acs}]`);
  }
  throw new Error("SAML realm selection requires [realm] or [acs]");
}

function decodeSamlBase64(content: string): Buffer {
  const compact = content.replace(/\s+/gu, "");
  if (compact.length === 0 || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==?|[A-Za-z0-9+/]{3}=?)?$/u.test(compact)) {
    throw new SamlAuthenticationError("SAML content must use standard base64 encoding");
  }
  const bytes = Buffer.from(compact, "base64");
  if (bytes.length === 0 || bytes.length > MAX_SAML_MESSAGE_BYTES || bytes.toString("base64").replace(/=+$/u, "") !== compact.replace(/=+$/u, "")) {
    throw new SamlAuthenticationError("SAML content is empty, malformed, or exceeds the 10 MiB limit");
  }
  return bytes;
}

function responseDestination(content: string): string | undefined {
  const xml = decodeSamlBase64(content).toString("utf8");
  const document = parseXml(xml, "SAML response");
  const root = document.documentElement!;
  if (root.localName !== "Response" || root.namespaceURI !== SAML_PROTOCOL_NAMESPACE) return undefined;
  return root.getAttribute("Destination") || undefined;
}

function samlAttributeValuesFromElement(attribute: XmlElement): SamlAttributeValues | undefined {
  const name = attribute.getAttribute("Name");
  if (!name) return undefined;
  const friendlyName = attribute.getAttribute("FriendlyName") || undefined;
  const values = descendants(attribute, SAML_ASSERTION_NAMESPACE, "AttributeValue").map((value) => value.textContent ?? "");
  return { name, ...(friendlyName ? { friendlyName } : {}), values };
}

async function attributesFromProfile(
  realm: SamlRealmDefinition,
  profile: Profile,
): Promise<SamlAttributeValues[]> {
  const assertionXml = profile.getAssertionXml?.();
  if (!assertionXml) throw new SamlAuthenticationError("SAML response does not contain a verified assertion");
  const document = parseXml(assertionXml, "Verified SAML assertion");
  const assertion = document.documentElement!;
  if (assertion.localName !== "Assertion" || assertion.namespaceURI !== SAML_ASSERTION_NAMESPACE) {
    throw new SamlAuthenticationError("SAML response does not contain a valid assertion");
  }
  const statements = descendants(assertion, SAML_ASSERTION_NAMESPACE, "AttributeStatement");
  const authnStatements = descendants(assertion, SAML_ASSERTION_NAMESPACE, "AuthnStatement");
  if (authnStatements.length !== 1) {
    throw new SamlAuthenticationError(`SAML assertion contains [${authnStatements.length}] authentication statements, while exactly one was expected`);
  }
  const authnStatement = authnStatements[0]!;
  const sessionNotOnOrAfter = authnStatement.getAttribute("SessionNotOnOrAfter");
  if (sessionNotOnOrAfter) {
    const sessionExpiry = Date.parse(sessionNotOnOrAfter);
    if (!Number.isFinite(sessionExpiry) || Date.now() - realm.allowedClockSkewMs >= sessionExpiry) {
      throw new SamlAuthenticationError("SAML assertion authentication statement has expired");
    }
  }
  if (realm.requestedAuthnContext.length > 0) {
    const authnContextClassRef = descendants(authnStatement, SAML_ASSERTION_NAMESPACE, "AuthnContextClassRef")[0]?.textContent?.trim();
    if (!authnContextClassRef || !realm.requestedAuthnContext.includes(authnContextClassRef)) {
      throw new SamlAuthenticationError("SAML assertion authentication context does not match the requested context");
    }
  }
  const confirmations = descendants(assertion, SAML_ASSERTION_NAMESPACE, "SubjectConfirmation");
  const bearerConfirmations = confirmations.filter((confirmation) => confirmation.getAttribute("Method") === "urn:oasis:names:tc:SAML:2.0:cm:bearer");
  if (bearerConfirmations.length !== 1) {
    throw new SamlAuthenticationError(`SAML assertion contains [${bearerConfirmations.length}] bearer subject confirmations, while exactly one was expected`);
  }
  const confirmationData = descendants(bearerConfirmations[0]!, SAML_ASSERTION_NAMESPACE, "SubjectConfirmationData");
  if (confirmationData.length !== 1) throw new SamlAuthenticationError("SAML bearer subject confirmation must contain exactly one subject confirmation data element");
  const recipientData = confirmationData[0]!;
  if (recipientData.getAttribute("Recipient") !== realm.spAcs) {
    throw new SamlAuthenticationError("SAML assertion bearer subject confirmation recipient does not match this realm's ACS URL");
  }
  const confirmationNotOnOrAfter = recipientData.getAttribute("NotOnOrAfter");
  if (confirmationNotOnOrAfter) {
    const confirmationExpiry = Date.parse(confirmationNotOnOrAfter);
    if (!Number.isFinite(confirmationExpiry) || Date.now() - realm.allowedClockSkewMs >= confirmationExpiry) {
      throw new SamlAuthenticationError("SAML assertion bearer subject confirmation has expired");
    }
  }
  const attributes: SamlAttributeValues[] = [];
  for (const statement of statements) {
    for (const attribute of descendants(statement, SAML_ASSERTION_NAMESPACE, "Attribute")) {
      const values = samlAttributeValuesFromElement(attribute);
      if (values) attributes.push(values);
    }
    for (const encryptedAttribute of descendants(statement, SAML_ASSERTION_NAMESPACE, "EncryptedAttribute")) {
      if (!realm.encryption?.key) continue;
      const encryptedData = descendants(encryptedAttribute, XML_ENCRYPTION_NAMESPACE, "EncryptedData");
      if (encryptedData.length !== 1) continue;
      try {
        const encryptedXml = new XMLSerializer().serializeToString(encryptedAttribute);
        const decryptedXml = await decryptXml(encryptedXml, realm.encryption.key);
        const decryptedDocument = parseXml(decryptedXml, "Decrypted SAML attribute");
        const attribute = decryptedDocument.documentElement!;
        if (attribute.localName !== "Attribute" || attribute.namespaceURI !== SAML_ASSERTION_NAMESPACE) continue;
        const values = samlAttributeValuesFromElement(attribute);
        if (values) attributes.push(values);
      } catch {
        continue;
      }
    }
  }
  return attributes;
}

function valuesForAttribute(attributes: readonly SamlAttributeValues[], name: string): string[] {
  return attributes.filter((attribute) => attribute.name === name || attribute.friendlyName === name).flatMap((attribute) => attribute.values);
}

function applyAttributePattern(values: readonly string[], pattern: RegExp | undefined): string[] {
  if (!pattern) return [...values];
  const output: string[] = [];
  for (const value of values) {
    pattern.lastIndex = 0;
    const match = pattern.exec(value);
    const captured = match?.[1];
    if (captured) output.push(captured);
  }
  return output;
}

function oneAttributeValue(
  attributes: readonly SamlAttributeValues[],
  attributeName: string | undefined,
  pattern: RegExp | undefined,
  property: string,
): string | undefined {
  if (!attributeName) return undefined;
  const values = applyAttributePattern(valuesForAttribute(attributes, attributeName), pattern);
  if (values.length > 1) throw new SamlAuthenticationError(`SAML attribute [${attributeName}] for [${property}] must contain a single value`);
  const value = values[0];
  return value && value.length > 0 ? value : undefined;
}

async function userFromSamlProfile(realm: SamlRealmDefinition, profile: Profile): Promise<SamlAuthenticatedUser> {
  const attributes = await attributesFromProfile(realm, profile);
  const nameId = typeof profile.nameID === "string" && profile.nameID.length > 0 ? profile.nameID : undefined;
  let principalValues: string[];
  if (realm.principalAttribute === "nameid") {
    principalValues = nameId ? [nameId] : [];
  } else if (realm.principalAttribute === "nameid:persistent") {
    principalValues = nameId && profile.nameIDFormat === "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent" ? [nameId] : [];
  } else {
    principalValues = applyAttributePattern(valuesForAttribute(attributes, realm.principalAttribute), realm.attributePatterns.get("principal"));
  }
  if (principalValues.length !== 1 || !principalValues[0]) {
    throw new SamlAuthenticationError(`SAML response does not contain a single principal value for [${realm.principalAttribute}]`);
  }

  let groups: string[] = [];
  if (realm.groupsAttribute) {
    const rawGroups = valuesForAttribute(attributes, realm.groupsAttribute);
    if (realm.attributeDelimiterGroups) {
      if (rawGroups.length > 1) throw new SamlAuthenticationError(`SAML group attribute [${realm.groupsAttribute}] must be single-valued when a delimiter is configured`);
      groups = rawGroups.flatMap((value) => value.split(realm.attributeDelimiterGroups!)).filter((value) => value.length > 0);
    } else {
      groups = applyAttributePattern(rawGroups, realm.attributePatterns.get("groups"));
    }
  }

  const dn = oneAttributeValue(attributes, realm.dnAttribute, realm.attributePatterns.get("dn"), "dn");
  const fullName = oneAttributeValue(attributes, realm.nameAttribute, realm.attributePatterns.get("name"), "name") ?? null;
  const email = oneAttributeValue(attributes, realm.mailAttribute, realm.attributePatterns.get("mail"), "mail") ?? null;
  const metadata: Record<string, unknown> = {};
  if (realm.populateUserMetadata) {
    for (const attribute of attributes) {
      if (realm.privateAttributes.has(attribute.name) || (attribute.friendlyName && realm.privateAttributes.has(attribute.friendlyName))) continue;
      metadata[`saml(${attribute.name})`] = attribute.values;
      if (attribute.friendlyName) metadata[`saml_${attribute.friendlyName}`] = attribute.values;
    }
  }
  if (nameId) {
    metadata.saml_nameid = nameId;
    if (profile.nameIDFormat) metadata.saml_nameid_format = profile.nameIDFormat;
  }
  const samlSession: SamlSessionData = {
    realmName: realm.name,
    ...(nameId ? {
      nameId,
      ...(profile.nameIDFormat ? { nameIdFormat: profile.nameIDFormat } : {}),
      ...(profile.nameQualifier ? { nameQualifier: profile.nameQualifier } : {}),
      ...(profile.spNameQualifier ? { spNameQualifier: profile.spNameQualifier } : {}),
    } : {}),
    ...(profile.sessionIndex ? { sessionIndex: profile.sessionIndex } : {}),
    ...(typeof profile.inResponseTo === "string" ? { inResponseTo: profile.inResponseTo } : {}),
  };
  return {
    username: principalValues[0],
    full_name: fullName,
    email,
    metadata,
    groups,
    ...(dn ? { dn } : {}),
    samlSession,
    ...(typeof profile.inResponseTo === "string" ? { inResponseTo: profile.inResponseTo } : {}),
  };
}

export async function authenticateSamlResponse(
  realm: SamlRealmDefinition,
  configPath: string,
  content: string,
  ids: readonly string[],
): Promise<SamlAuthenticatedUser> {
  const metadata = await ensureSamlMetadata(realm, configPath);
  const destination = responseDestination(content);
  if (destination && destination !== realm.spAcs) throw new SamlAuthenticationError(`SAML response destination [${destination}] does not match this realm's ACS URL`);
  const saml = new SAML(buildSamlConfig(realm, metadata, ids, () => `_${randomBytes(20).toString("hex")}`, "ifPresent"));
  try {
    const { profile, loggedOut } = await saml.validatePostResponseAsync({ SAMLResponse: content.replace(/\s+/gu, "") });
    if (loggedOut || !profile) throw new SamlAuthenticationError("SAML response did not contain an authentication assertion");
    if (typeof profile.issuer !== "string" || profile.issuer !== realm.idpEntityId) {
      throw new SamlAuthenticationError("SAML assertion issuer does not match the configured identity provider");
    }
    if (typeof profile.inResponseTo === "string" && !ids.includes(profile.inResponseTo)) {
      throw new SamlAuthenticationError("SAML assertion InResponseTo does not match any supplied request ID");
    }
    return await userFromSamlProfile(realm, profile);
  } catch (error) {
    if (error instanceof SamlAuthenticationError) throw error;
    throw new SamlAuthenticationError(error instanceof Error ? error.message : "SAML response could not be authenticated", 401, { cause: error });
  }
}

export async function buildSamlLogoutRedirect(
  realm: SamlRealmDefinition,
  configPath: string,
  session: SamlSessionData,
): Promise<string | undefined> {
  if (!session.nameId) return undefined;
  const metadata = await ensureSamlMetadata(realm, configPath);
  if (!realm.useSingleLogout || !realm.spLogout || !metadata.logoutUrl) return undefined;
  let requestId: string | undefined;
  const saml = new SAML(buildSamlConfig(realm, metadata, [], () => {
    requestId = `_${randomBytes(20).toString("hex")}`;
    return requestId;
  }, "ifPresent", "LogoutRequest"));
  const profile: Profile = {
    issuer: realm.idpEntityId,
    nameID: session.nameId,
    nameIDFormat: session.nameIdFormat ?? "urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified",
    ...(session.nameQualifier ? { nameQualifier: session.nameQualifier } : {}),
    ...(session.spNameQualifier ? { spNameQualifier: session.spNameQualifier } : {}),
    ...(session.sessionIndex ? { sessionIndex: session.sessionIndex } : {}),
  };
  return await saml.getLogoutUrlAsync(profile, "", {});
}

function rawQueryString(value: string): string {
  return value.startsWith("?") ? value.slice(1) : value;
}

function logoutResponseDetails(
  realm: SamlRealmDefinition,
  input: { content?: string; queryString?: string },
): { hasXmlSignature: boolean } {
  let xml: string;
  if (input.content !== undefined) {
    xml = decodeSamlBase64(input.content).toString("utf8");
  } else {
    const values = new URLSearchParams(rawQueryString(input.queryString ?? "")).getAll("SAMLResponse");
    if (values.length !== 1) throw new SamlAuthenticationError("SAML logout response query must contain exactly one [SAMLResponse]");
    const compressed = decodeSamlBase64(values[0]!);
    try {
      xml = inflateRawSync(compressed).toString("utf8");
    } catch (error) {
      throw new SamlAuthenticationError("SAML logout response query is not a valid DEFLATE message", 401, { cause: error });
    }
  }
  const document = parseXml(xml, "SAML logout response");
  const root = document.documentElement!;
  if (root.localName !== "LogoutResponse" || root.namespaceURI !== SAML_PROTOCOL_NAMESPACE) {
    throw new SamlAuthenticationError("SAML IdP response is not a LogoutResponse");
  }
  const destination = root.getAttribute("Destination") || undefined;
  if (realm.spLogout && destination !== realm.spLogout) {
    throw new SamlAuthenticationError(`SAML logout response destination [${destination}] does not match this realm's logout URL`);
  }
  const hasXmlSignature = Array.from(root.childNodes).some((node) => {
    if (node.nodeType !== 1) return false;
    const element = node as XmlElement;
    return element.namespaceURI === XML_SIGNATURE_NAMESPACE && element.localName === "Signature";
  });
  return { hasXmlSignature };
}

function logoutRequestDetails(
  realm: SamlRealmDefinition,
  queryString: string,
): { xml: string; hasXmlSignature: boolean } {
  const values = new URLSearchParams(rawQueryString(queryString)).getAll("SAMLRequest");
  if (values.length !== 1) throw new SamlAuthenticationError("SAML logout request query must contain exactly one [SAMLRequest]");
  let xml: string;
  try {
    xml = inflateRawSync(decodeSamlBase64(values[0]!)).toString("utf8");
  } catch (error) {
    throw new SamlAuthenticationError("SAML logout request query is not a valid DEFLATE message", 401, { cause: error });
  }
  const root = parseXml(xml, "SAML logout request").documentElement!;
  if (root.localName !== "LogoutRequest" || root.namespaceURI !== SAML_PROTOCOL_NAMESPACE) {
    throw new SamlAuthenticationError("SAML IdP message is not a LogoutRequest");
  }
  const destination = root.getAttribute("Destination") || undefined;
  if (!destination || !realm.spLogout || destination !== realm.spLogout) {
    throw new SamlAuthenticationError("SAML logout request destination does not match this realm's logout URL");
  }
  const hasXmlSignature = Array.from(root.childNodes).some((node) => {
    if (node.nodeType !== 1) return false;
    const element = node as XmlElement;
    return element.namespaceURI === XML_SIGNATURE_NAMESPACE && element.localName === "Signature";
  });
  return { xml, hasXmlSignature };
}

export async function invalidateSamlSession(
  realm: SamlRealmDefinition,
  configPath: string,
  queryString: string,
  invalidate: (session: SamlSessionData) => Promise<number>,
): Promise<{ invalidated: number; redirect: string }> {
  const metadata = await ensureSamlMetadata(realm, configPath);
  if (!realm.spLogout || !metadata.logoutUrl || !realm.useSingleLogout) {
    throw new SamlAuthenticationError(`SAML realm [${realm.name}] does not have Single Logout configured`, 400);
  }
  const logoutRequest = logoutRequestDetails(realm, queryString);
  const hasRedirectSignature = new URLSearchParams(rawQueryString(queryString)).has("Signature");
  if (!hasRedirectSignature && !logoutRequest.hasXmlSignature) {
    throw new SamlAuthenticationError("SAML logout request must contain a redirect or XML signature");
  }
  const saml = new SAML(buildSamlConfig(realm, metadata, [], () => `_${randomBytes(20).toString("hex")}`, "never", "LogoutResponse"));
  try {
    const postRequest = { SAMLRequest: Buffer.from(logoutRequest.xml, "utf8").toString("base64") };
    const result = hasRedirectSignature
      ? await saml.validateRedirectAsync(rawQueryString(queryString))
      : await saml.validatePostRequestAsync(postRequest);
    if (hasRedirectSignature && logoutRequest.hasXmlSignature) await saml.validatePostRequestAsync(postRequest);
    const { profile, loggedOut } = result;
    if (!profile || typeof profile.nameID !== "string" || profile.nameID.length === 0) {
      throw new SamlAuthenticationError("SAML logout request does not contain a valid NameID");
    }
    if (profile.issuer !== realm.idpEntityId) throw new SamlAuthenticationError("SAML logout request issuer does not match the configured identity provider");
    const session: SamlSessionData = {
      realmName: realm.name,
      nameId: profile.nameID,
      ...(profile.nameIDFormat ? { nameIdFormat: profile.nameIDFormat } : {}),
      ...(profile.nameQualifier ? { nameQualifier: profile.nameQualifier } : {}),
      ...(profile.spNameQualifier ? { spNameQualifier: profile.spNameQualifier } : {}),
      ...(profile.sessionIndex ? { sessionIndex: profile.sessionIndex } : {}),
    };
    const invalidated = await invalidate(session);
    const redirect = await saml.getLogoutResponseUrlAsync(profile, "", {}, true);
    return { invalidated, redirect };
  } catch (error) {
    if (error instanceof SamlAuthenticationError) throw error;
    throw new SamlAuthenticationError(error instanceof Error ? error.message : "SAML logout request could not be authenticated", 401, { cause: error });
  }
}

export async function completeSamlLogout(
  realm: SamlRealmDefinition,
  configPath: string,
  input: { ids: readonly string[]; content?: string; queryString?: string },
): Promise<void> {
  const metadata = await ensureSamlMetadata(realm, configPath);
  const samlConfig = buildSamlConfig(realm, metadata, input.ids, () => `_${randomBytes(20).toString("hex")}`, "always");
  try {
    const details = logoutResponseDetails(realm, input);
    if (input.content !== undefined) {
      if (!details.hasXmlSignature) throw new SamlAuthenticationError("SAML LogoutResponse is not signed, but a signature is required for HTTP-POST binding");
      samlConfig.wantAuthnResponseSigned = true;
    } else if (!new URLSearchParams(rawQueryString(input.queryString ?? "")).has("Signature")) {
      throw new SamlAuthenticationError("SAML logout response query is not signed, but a signature is required for HTTP-Redirect binding");
    }
    const saml = new SAML(samlConfig);
    const result = input.content !== undefined
      ? await saml.validatePostResponseAsync({ SAMLResponse: input.content.replace(/\s+/gu, "") })
      : await saml.validateRedirectAsync(rawQueryString(input.queryString ?? ""));
    if (!result.loggedOut || result.profile !== null) throw new SamlAuthenticationError("SAML IdP response is not a successful logout response");
  } catch (error) {
    if (error instanceof SamlAuthenticationError) throw error;
    throw new SamlAuthenticationError(error instanceof Error ? error.message : "SAML logout response could not be authenticated", 401, { cause: error });
  }
}

export async function samlServiceProviderMetadata(realm: SamlRealmDefinition, configPath: string): Promise<string> {
  const metadata = await ensureSamlMetadata(realm, configPath);
  const saml = new SAML(buildSamlConfig(realm, metadata, [], () => `_${randomBytes(20).toString("hex")}`, "ifPresent", undefined, true));
  let serviceProviderMetadata = saml.generateServiceProviderMetadata(realm.encryption?.certificate ?? null, realm.signing?.certificate ?? null);
  const signsAuthnRequest = realm.signingMessageTypes.includes("*") || realm.signingMessageTypes.includes("AuthnRequest");
  if (realm.signing && !signsAuthnRequest) {
    serviceProviderMetadata = serviceProviderMetadata.replace('AuthnRequestsSigned="true"', 'AuthnRequestsSigned="false"');
  }
  return serviceProviderMetadata;
}
