import { createDecipheriv, createPublicKey, createVerify, pbkdf2Sync, randomUUID } from "node:crypto";
import { badRequest } from "./errors.js";
import type { LicenseDefinition, LicenseState } from "./types.js";

const LICENSE_TYPES = new Set(["missing", "trial", "basic", "standard", "dev", "silver", "gold", "platinum", "enterprise"]);
const LICENSE_PUBLIC_KEY = createPublicKey({
  key: Buffer.from("MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAuNN9c95+ghKiFYiXb3j2I9g8lytA1i7GyHrQEXLUfO5M5W85ojsZQdYCQRSbssIDcQbGxs6QWriKuuFBMqI3bppRpYh1sQFvRY+cwCknq+aPWDpgStRXWTFUthNOrCUUvhEVixCMDF4yfQArKw5Y+FBCjiRdJ+HoV9riMcLWUBbtlVPsfkKoIPrcvLZVcozNECFYJ+Wik15Zl27CgQwfex/XYbZi2l19PQQ+w+N1ovO2aOMmrpo1gHGt+1NyQ8Pfh8De+wcxIWJU1OwdijXPaeYXgO3OOhrD8MwRqW/fh126ffS/pISKMMMTw3s68mCWcc7KNkiqATKCOH/WS0B1VwIDAQAB", "base64"),
  format: "der",
  type: "spki",
});
const MAX_LICENSE_EXPIRY = Number.MAX_SAFE_INTEGER;
const BASIC_LICENSE_UID = "00000000-0000-4000-8000-000000000001";

function createLicense(type: string, now: number, expiry: number, uid = randomUUID()): LicenseDefinition {
  return {
    uid,
    type,
    issue_date_in_millis: now,
    expiry_date_in_millis: expiry,
    start_date_in_millis: -1,
    max_nodes: 1_000,
    max_resource_units: null,
    issued_to: "elasticsearch-typescript",
    issuer: "elasticsearch",
  };
}

export function createInitialLicenseState(now = Date.now()): LicenseState {
  return {
    license: createLicense("basic", now, -1, BASIC_LICENSE_UID),
    trialStarted: false,
  };
}

export function licenseStatus(license: LicenseDefinition | null, now = Date.now()): "active" | "valid" | "invalid" | "expired" {
  if (!license) return "active";
  if (license.issue_date_in_millis > now) return "invalid";
  if (license.expiry_date_in_millis >= 0 && license.expiry_date_in_millis < now) return "expired";
  return "active";
}

export function licenseInformation(license: LicenseDefinition | null, now = Date.now()): Record<string, unknown> | undefined {
  if (!license) return undefined;
  const result: Record<string, unknown> = {
    status: licenseStatus(license, now),
    uid: license.uid,
    type: license.type,
    issue_date: new Date(license.issue_date_in_millis).toISOString(),
    issue_date_in_millis: license.issue_date_in_millis,
    max_nodes: license.max_nodes,
    max_resource_units: license.max_resource_units,
    issued_to: license.issued_to,
    issuer: license.issuer,
    start_date_in_millis: license.start_date_in_millis,
  };
  if (license.expiry_date_in_millis >= 0 && license.expiry_date_in_millis < MAX_LICENSE_EXPIRY) {
    result.expiry_date = new Date(license.expiry_date_in_millis).toISOString();
    result.expiry_date_in_millis = license.expiry_date_in_millis;
  }
  return result;
}

export function xpackLicenseInformation(license: LicenseDefinition | null, now = Date.now()): Record<string, unknown> {
  return {
    uid: license?.uid ?? "",
    type: license?.type ?? "missing",
    mode: license?.type ?? "missing",
    status: license ? licenseStatus(license, now) : "missing",
    expiry_date_in_millis: license?.expiry_date_in_millis ?? -1,
  };
}

export function licenseRank(type: string | undefined): number {
  return ({ missing: 0, basic: 1, standard: 2, dev: 3, silver: 4, gold: 4, trial: 5, platinum: 5, enterprise: 6 } as Record<string, number>)[type ?? "missing"] ?? 0;
}

export function basicLicense(now = Date.now()): LicenseDefinition {
  return createLicense("basic", now, -1);
}

export function trialLicense(now = Date.now(), type = "trial"): LicenseDefinition {
  return createLicense(type, now, now + 30 * 24 * 60 * 60 * 1_000);
}

function integer(value: unknown, field: string): number {
  const parsed = typeof value === "number" ? value : typeof value === "string" && /^-?\d+$/u.test(value) ? Number(value) : NaN;
  if (!Number.isSafeInteger(parsed)) throw badRequest(`license [${field}] must be an integer`);
  return parsed;
}

function licenseExpiry(value: unknown): number {
  if (typeof value === "number" && value >= MAX_LICENSE_EXPIRY) return MAX_LICENSE_EXPIRY;
  if (typeof value === "string" && /^\d+$/u.test(value) && BigInt(value) >= BigInt(MAX_LICENSE_EXPIRY)) return MAX_LICENSE_EXPIRY;
  return integer(value, "expiry_date_in_millis");
}

function optionalInteger(value: unknown, field: string): number | null {
  if (value === undefined || value === null || value === "null") return null;
  return integer(value, field);
}

function licenseSpecContent(license: LicenseDefinition, version: number): string {
  const spec: Record<string, unknown> = { uid: license.uid, type: license.type };
  if (version === 1) spec.subscription_type = license.subscription_type ?? license.type;
  spec.issue_date_in_millis = license.issue_date_in_millis;
  if (version === 1) spec.feature = license.feature ?? "";
  if (license.expiry_date_in_millis >= 0 && license.expiry_date_in_millis < MAX_LICENSE_EXPIRY) {
    spec.expiry_date_in_millis = license.expiry_date_in_millis;
  }
  if (version >= 5) {
    spec.max_nodes = license.max_nodes;
    spec.max_resource_units = license.max_resource_units;
  } else {
    spec.max_nodes = license.max_nodes ?? -1;
  }
  spec.issued_to = license.issued_to;
  spec.issuer = license.issuer;
  if (version >= 3) spec.start_date_in_millis = license.start_date_in_millis;
  return JSON.stringify(spec);
}

function readInt32(bytes: Buffer, offset: number): number {
  if (offset + 4 > bytes.length) throw badRequest("malformed signature for license");
  return bytes.readInt32BE(offset);
}

function takeChunk(bytes: Buffer, offset: number): { value: Buffer; offset: number } {
  const length = readInt32(bytes, offset);
  const start = offset + 4;
  if (length < 0 || start + length > bytes.length) throw badRequest("malformed signature for license");
  return { value: bytes.subarray(start, start + length), offset: start + length };
}

function verifySelfGeneratedSignature(license: LicenseDefinition, signature: Buffer, version: number): boolean {
  if (version < 4 || version > 5) return false;
  const encrypted = takeChunk(signature, 4);
  if (encrypted.offset !== signature.length) return false;
  const salt = Buffer.from("thisisthesaltweu", "ascii");
  const key = pbkdf2Sync("elasticsearch-license", salt, 10_000, 16, "sha512");
  try {
    const decipher = createDecipheriv("aes-128-ecb", key, null);
    decipher.setAutoPadding(true);
    const content = Buffer.concat([decipher.update(encrypted.value), decipher.final()]).toString("utf8");
    return content === licenseSpecContent(license, version);
  } catch {
    return false;
  }
}

function verifyLicenseSignature(license: LicenseDefinition): boolean {
  if (!license.signature || !/^[A-Za-z0-9+/]+={0,2}$/u.test(license.signature)) return false;
  const signature = Buffer.from(license.signature, "base64");
  if (signature.length < 8) return false;
  const rawVersion = readInt32(signature, 0);
  if (rawVersion < 0) return verifySelfGeneratedSignature(license, signature, -rawVersion);
  if (rawVersion === 0 || rawVersion > 5) return false;
  let offset = 4;
  const magic = takeChunk(signature, offset);
  offset = magic.offset;
  const fingerprint = takeChunk(signature, offset);
  offset = fingerprint.offset;
  const signedContent = takeChunk(signature, offset);
  if (signedContent.offset !== signature.length) return false;
  try {
    const verifier = createVerify("RSA-SHA512");
    verifier.update(licenseSpecContent(license, rawVersion), "utf8");
    verifier.end();
    return verifier.verify(LICENSE_PUBLIC_KEY, signedContent.value);
  } catch {
    return false;
  }
}

export function normalizeAndVerifyLicense(value: unknown): LicenseDefinition {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw badRequest("license must be an object");
  const input = value as Record<string, unknown>;
  if (typeof input.uid !== "string" || input.uid.length === 0) throw badRequest("license requires a non-empty [uid]");
  if (typeof input.type !== "string" || !LICENSE_TYPES.has(input.type) || input.type === "missing") {
    throw badRequest("license [type] is not recognized");
  }
  if (typeof input.issued_to !== "string" || typeof input.issuer !== "string") {
    throw badRequest("license requires string [issued_to] and [issuer] values");
  }
  if (typeof input.signature !== "string") throw badRequest("license requires a string [signature]");
  const license: LicenseDefinition = {
    uid: input.uid,
    type: input.type,
    issue_date_in_millis: integer(input.issue_date_in_millis, "issue_date_in_millis"),
    expiry_date_in_millis: input.expiry_date_in_millis === undefined ? -1 : licenseExpiry(input.expiry_date_in_millis),
    start_date_in_millis: input.start_date_in_millis === undefined ? -1 : integer(input.start_date_in_millis, "start_date_in_millis"),
    max_nodes: optionalInteger(input.max_nodes, "max_nodes"),
    max_resource_units: optionalInteger(input.max_resource_units, "max_resource_units"),
    issued_to: input.issued_to,
    issuer: input.issuer,
    signature: input.signature,
  };
  if (input.subscription_type !== undefined) {
    if (typeof input.subscription_type !== "string") throw badRequest("license [subscription_type] must be a string");
    license.subscription_type = input.subscription_type;
  }
  if (input.feature !== undefined) {
    if (typeof input.feature !== "string") throw badRequest("license [feature] must be a string");
    license.feature = input.feature;
  }
  const version = readInt32(Buffer.from(input.signature, "base64"), 0);
  license.version = Math.abs(version);
  if (!verifyLicenseSignature(license)) throw badRequest(`license [${license.uid}] has an invalid signature`);
  return license;
}
