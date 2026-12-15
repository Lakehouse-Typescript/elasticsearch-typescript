import { createHash, randomBytes, scrypt as scryptCallback, timingSafeEqual } from "node:crypto";
import type { SecurityApplicationPrivilegeDefinition, SecurityRoleDefinition } from "./types.js";

const PASSWORD_SCRYPT_N = 16_384;
const PASSWORD_SCRYPT_R = 8;
const PASSWORD_SCRYPT_P = 1;
const PASSWORD_KEY_LENGTH = 64;

function scrypt(password: string, salt: Buffer, length: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    scryptCallback(password, salt, length, {
      N: PASSWORD_SCRYPT_N,
      r: PASSWORD_SCRYPT_R,
      p: PASSWORD_SCRYPT_P,
      maxmem: 64 * 1024 * 1024,
    }, (error, derivedKey) => error ? reject(error) : resolve(derivedKey));
  });
}

export async function hashPassword(password: string): Promise<string> {
  const salt = randomBytes(16);
  const derivedKey = await scrypt(password, salt, PASSWORD_KEY_LENGTH);
  return `scrypt$${PASSWORD_SCRYPT_N}$${PASSWORD_SCRYPT_R}$${PASSWORD_SCRYPT_P}$${salt.toString("base64url")}$${derivedKey.toString("base64url")}`;
}

export async function verifyPassword(password: string, encoded: string): Promise<boolean> {
  const [algorithm, nValue, rValue, pValue, saltValue, keyValue, extra] = encoded.split("$");
  if (algorithm !== "scrypt" || extra !== undefined || !saltValue || !keyValue
    || Number(nValue) !== PASSWORD_SCRYPT_N || Number(rValue) !== PASSWORD_SCRYPT_R || Number(pValue) !== PASSWORD_SCRYPT_P) return false;
  const salt = Buffer.from(saltValue, "base64url");
  const expected = Buffer.from(keyValue, "base64url");
  if (salt.length !== 16 || expected.length !== PASSWORD_KEY_LENGTH) return false;
  const actual = await scrypt(password, salt, expected.length);
  return timingSafeEqual(actual, expected);
}

export function createApiKeySecret(): { id: string; secret: string; encoded: string } {
  const id = randomBytes(16).toString("base64url");
  const secret = randomBytes(32).toString("base64url");
  return { id, secret, encoded: Buffer.from(`${id}:${secret}`).toString("base64") };
}

export function hashApiKeySecret(secret: string): string {
  return createHash("sha256").update(secret).digest("hex");
}

export function verifyApiKeySecret(secret: string, expectedHash: string): boolean {
  const actual = Buffer.from(hashApiKeySecret(secret), "hex");
  const expected = Buffer.from(expectedHash, "hex");
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

export function isValidSecurityApplicationName(value: string): boolean {
  const match = /^([A-Za-z0-9]+)(?:[-_]([^\\/*?"<>|,\s]+))?$/.exec(value);
  return match !== null && /^[a-z][A-Za-z0-9]{2,}$/.test(match[1]!);
}

export function isValidSecurityApplicationPrivilegeName(value: string): boolean {
  return /^[a-z][A-Za-z0-9_.-]*$/.test(value);
}

export function normalizeSecurityApplicationPrivilege(
  application: string,
  name: string,
  value: unknown,
): SecurityApplicationPrivilegeDefinition | undefined {
  if (!isValidSecurityApplicationName(application) || !isValidSecurityApplicationPrivilegeName(name)) return undefined;
  const input = asRecord(value);
  if (!input || !Array.isArray(input.actions) || !input.actions.every((action) => typeof action === "string"
    && /^[\x20-\x7e]*[/*:][\x20-\x7e]*$/.test(action))) return undefined;
  if ((input.application !== undefined && input.application !== application)
    || (input.name !== undefined && input.name !== name)) return undefined;
  const metadata = input.metadata === undefined ? undefined : asRecord(input.metadata);
  if (input.metadata !== undefined && !metadata) return undefined;
  if (metadata && Object.keys(metadata).some((key) => key.startsWith("_"))) return undefined;
  return {
    application,
    name,
    actions: [...input.actions] as string[],
    ...(metadata === undefined ? {} : { metadata: structuredClone(metadata) }),
  };
}

export function normalizeSecurityRole(value: unknown): SecurityRoleDefinition | undefined {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
  const input = value as Record<string, unknown>;
  const cluster = input.cluster === undefined ? [] : input.cluster;
  const indices = input.indices === undefined ? [] : input.indices;
  if (!Array.isArray(cluster) || !cluster.every((privilege) => typeof privilege === "string")
    || !Array.isArray(indices)) return undefined;
  const normalizedIndices: SecurityRoleDefinition["indices"] = [];
  for (const rawPrivilege of indices) {
    if (rawPrivilege === null || typeof rawPrivilege !== "object" || Array.isArray(rawPrivilege)) return undefined;
    const privilege = rawPrivilege as Record<string, unknown>;
    if (!Array.isArray(privilege.names) || !privilege.names.every((name) => typeof name === "string")
      || !Array.isArray(privilege.privileges) || !privilege.privileges.every((name) => typeof name === "string")
      || privilege.field_security !== undefined && !asRecord(privilege.field_security)) return undefined;
    normalizedIndices.push({
      names: [...privilege.names] as string[],
      privileges: [...privilege.privileges] as string[],
      ...(privilege.field_security !== undefined && typeof privilege.field_security === "object" && privilege.field_security !== null && !Array.isArray(privilege.field_security)
        ? { field_security: structuredClone(privilege.field_security) as Record<string, unknown> }
        : {}),
      ...(privilege.query === undefined ? {} : { query: structuredClone(privilege.query) }),
    });
  }
  const applications = input.applications === undefined ? [] : input.applications;
  const runAs = input.run_as === undefined ? [] : input.run_as;
  const global = input.global;
  const remoteCluster = input.remote_cluster;
  const remoteIndices = input.remote_indices;
  const dataSource = input.data_source;
  if (!Array.isArray(applications) || !applications.every((application) => application !== null && typeof application === "object" && !Array.isArray(application))
    || !Array.isArray(runAs) || !runAs.every((name) => typeof name === "string")
    || (global !== undefined && asRecord(global) === undefined)
    || (remoteCluster !== undefined && (!Array.isArray(remoteCluster) || !remoteCluster.every((entry) => entry !== null && typeof entry === "object" && !Array.isArray(entry))))
    || (remoteIndices !== undefined && !Array.isArray(remoteIndices))
    || (dataSource !== undefined && (!Array.isArray(dataSource) || !dataSource.every((entry) => entry !== null && typeof entry === "object" && !Array.isArray(entry))))
    || (input.description !== undefined && typeof input.description !== "string")
    || (input.metadata !== undefined && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata)))) return undefined;
  const globalObject = asRecord(global);
  const applicationGlobal = asRecord(globalObject?.application);
  if (globalObject?.application !== undefined && !applicationGlobal) return undefined;
  const applicationManage = applicationGlobal?.manage === undefined ? undefined : asRecord(applicationGlobal.manage);
  if (applicationGlobal?.manage !== undefined && (!applicationManage || !Array.isArray(applicationManage.applications)
    || !applicationManage.applications.every((name) => typeof name === "string"))) return undefined;
  const profileGlobal = asRecord(globalObject?.profile);
  if (globalObject?.profile !== undefined && !profileGlobal) return undefined;
  const profileWrite = profileGlobal?.write === undefined ? undefined : asRecord(profileGlobal.write);
  if (profileGlobal?.write !== undefined && (!profileWrite || !Array.isArray(profileWrite.applications)
    || !profileWrite.applications.every((name) => typeof name === "string"))) return undefined;
  const normalizedRemoteIndices: Array<Record<string, unknown>> = [];
  for (const rawPrivilege of Array.isArray(remoteIndices) ? remoteIndices : []) {
    const privilege = asRecord(rawPrivilege);
    const clusters = typeof privilege?.clusters === "string" ? [privilege.clusters] : privilege?.clusters;
    const names = typeof privilege?.names === "string" ? [privilege.names] : privilege?.names;
    if (!privilege || !Array.isArray(clusters) || !clusters.every((name) => typeof name === "string")
      || !Array.isArray(names) || !names.every((name) => typeof name === "string")
      || !Array.isArray(privilege.privileges) || !privilege.privileges.every((name) => typeof name === "string")
      || (privilege.allow_restricted_indices !== undefined && typeof privilege.allow_restricted_indices !== "boolean")
      || (privilege.field_security !== undefined && !asRecord(privilege.field_security))) return undefined;
    normalizedRemoteIndices.push({
      clusters: [...clusters] as string[],
      names: [...names] as string[],
      privileges: [...privilege.privileges] as string[],
      ...(privilege.allow_restricted_indices === undefined ? {} : { allow_restricted_indices: privilege.allow_restricted_indices }),
      ...(privilege.field_security === undefined ? {} : { field_security: structuredClone(privilege.field_security) }),
      ...(privilege.query === undefined ? {} : { query: structuredClone(privilege.query) }),
    });
  }
  return {
    cluster: [...cluster] as string[],
    indices: normalizedIndices,
    ...(input.description === undefined ? {} : { description: input.description as string }),
    applications: structuredClone(applications) as Array<Record<string, unknown>>,
    ...(globalObject === undefined ? {} : { global: structuredClone(globalObject) }),
    ...(remoteCluster === undefined ? {} : { remote_cluster: structuredClone(remoteCluster) as Array<Record<string, unknown>> }),
    ...(remoteIndices === undefined ? {} : { remote_indices: normalizedRemoteIndices }),
    ...(dataSource === undefined ? {} : { data_source: structuredClone(dataSource) as Array<Record<string, unknown>> }),
    run_as: [...runAs] as string[],
    ...(input.metadata === undefined ? {} : { metadata: structuredClone(input.metadata) as Record<string, unknown> }),
  };
}
