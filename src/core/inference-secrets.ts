import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { badRequest } from "./errors.js";

const SECRET_KEY_PATTERN = /(?:api[_-]?key|api[_-]?token|access[_-]?token|client[_-]?secret|entra[_-]?id|service[_-]?account(?:[_-]?(?:json|key))?|secret|password|credential|authorization|private[_-]?key|access[_-]?key)/i;

export interface InferenceEncryptionKeyMaterial {
  key: Buffer;
  generationId?: string;
  pending?: { generationId: string; key: Buffer };
  legacyKey?: Buffer;
}

interface StoredInferenceEncryptionKeyMaterial {
  version: 1;
  active: { key: string; generationId?: string };
  pending?: { generationId: string; key: string };
}

export async function loadInferenceEncryptionKey(dataPath: string, configuredKey?: string): Promise<InferenceEncryptionKeyMaterial> {
  if (configuredKey !== undefined && configuredKey.length < 16) {
    throw new Error("inference encryption key must contain at least 16 characters");
  }
  const path = join(dataPath, "inference-secrets.key");
  await mkdir(dataPath, { recursive: true });
  try {
    let stored = await readStoredKeyMaterial(path);
    await chmod(path, 0o600);
    const legacyKey = configuredKey === undefined
      ? undefined
      : createHash("sha256").update(configuredKey, "utf8").digest();
    if (legacyKey && stored.generationId === undefined && stored.key.equals(legacyKey)) {
      stored = { key: randomBytes(32), generationId: randomUUID(), ...(stored.pending ? { pending: stored.pending } : {}) };
      await persistKeyMaterial(path, stored);
    } else if (stored.generationId === undefined) {
      stored = { ...stored, generationId: randomUUID() };
      await persistKeyMaterial(path, stored);
    }
    return { ...stored, ...(legacyKey ? { legacyKey } : {}) };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }

  const initial: InferenceEncryptionKeyMaterial = { key: randomBytes(32), generationId: randomUUID() };
  await persistKeyMaterial(path, initial);
  return {
    ...initial,
    ...(configuredKey === undefined ? {} : {
      legacyKey: createHash("sha256").update(configuredKey, "utf8").digest(),
    }),
  };
}

export async function stageInferenceEncryptionKey(dataPath: string, generationId: string, key: Buffer): Promise<void> {
  validateKeyMaterial(key);
  const path = join(dataPath, "inference-secrets.key");
  const current = await readStoredKeyMaterial(path);
  if (current.generationId === generationId) return;
  if (current.pending?.generationId === generationId) {
    if (!current.pending.key.equals(key)) throw new Error("inference encryption key generation already has different staged key material");
    return;
  }
  await persistKeyMaterial(path, { ...current, pending: { generationId, key } });
}

export async function commitInferenceEncryptionKey(dataPath: string, generationId: string): Promise<InferenceEncryptionKeyMaterial> {
  const path = join(dataPath, "inference-secrets.key");
  const current = await readStoredKeyMaterial(path);
  if (current.generationId === generationId) return current;
  if (current.pending?.generationId !== generationId) {
    throw new Error(`inference encryption key generation [${generationId}] was not staged`);
  }
  const next: InferenceEncryptionKeyMaterial = { key: current.pending.key, generationId };
  await persistKeyMaterial(path, next);
  return next;
}

export async function discardStagedInferenceEncryptionKey(dataPath: string, generationId: string): Promise<void> {
  const path = join(dataPath, "inference-secrets.key");
  const current = await readStoredKeyMaterial(path);
  if (current.pending?.generationId !== generationId) return;
  const next: InferenceEncryptionKeyMaterial = { key: current.key, ...(current.generationId ? { generationId: current.generationId } : {}) };
  await persistKeyMaterial(path, next);
}

export async function installInferenceEncryptionKey(
  dataPath: string,
  generationId: string | undefined,
  key: Buffer,
): Promise<InferenceEncryptionKeyMaterial> {
  validateKeyMaterial(key);
  const next: InferenceEncryptionKeyMaterial = { key, ...(generationId ? { generationId } : {}) };
  await persistKeyMaterial(join(dataPath, "inference-secrets.key"), next);
  return next;
}

async function readStoredKeyMaterial(path: string): Promise<InferenceEncryptionKeyMaterial> {
  const bytes = await readFile(path);
  if (bytes.length === 32) return { key: bytes };
  let value: unknown;
  try {
    value = JSON.parse(bytes.toString("utf8")) as unknown;
  } catch (error) {
    throw new Error(`invalid inference encryption key file [${path}]`, { cause: error });
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`invalid inference encryption key file [${path}]`);
  }
  const stored = value as Partial<StoredInferenceEncryptionKeyMaterial>;
  const active = stored.active;
  const pending = stored.pending;
  if (stored.version !== 1 || !active || typeof active.key !== "string"
    || (active.generationId !== undefined && typeof active.generationId !== "string")
    || (pending !== undefined && (typeof pending.generationId !== "string" || typeof pending.key !== "string"))) {
    throw new Error(`invalid inference encryption key file [${path}]`);
  }
  const activeKey = Buffer.from(active.key, "base64url");
  const pendingKey = pending ? Buffer.from(pending.key, "base64url") : undefined;
  if (activeKey.length !== 32 || pending && (!pendingKey || pendingKey.length !== 32)) {
    throw new Error(`invalid inference encryption key file [${path}]`);
  }
  return {
    key: activeKey,
    ...(active.generationId ? { generationId: active.generationId } : {}),
    ...(pending && pendingKey ? { pending: { generationId: pending.generationId, key: pendingKey } } : {}),
  };
}

async function persistKeyMaterial(path: string, material: InferenceEncryptionKeyMaterial): Promise<void> {
  validateKeyMaterial(material.key);
  if (material.pending) validateKeyMaterial(material.pending.key);
  const stored: StoredInferenceEncryptionKeyMaterial = {
    version: 1,
    active: {
      key: material.key.toString("base64url"),
      ...(material.generationId ? { generationId: material.generationId } : {}),
    },
    ...(material.pending ? {
      pending: { generationId: material.pending.generationId, key: material.pending.key.toString("base64url") },
    } : {}),
  };
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  const file = await open(temporaryPath, "wx", 0o600);
  try {
    await file.writeFile(`${JSON.stringify(stored)}\n`, "utf8");
    await file.sync();
  } finally {
    await file.close();
  }
  try {
    await rename(temporaryPath, path);
    await chmod(path, 0o600);
    const directory = await open(dirname(path), "r");
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } catch (error) {
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
}

function validateKeyMaterial(key: Buffer): void {
  if (!Buffer.isBuffer(key) || key.length !== 32) throw new Error("inference encryption key must contain 32 bytes");
}

export function deriveInferenceEncryptionKey(baseKey: Buffer, rotationId: string): Buffer {
  return createHmac("sha256", baseKey)
    .update("elasticsearch-typescript-inference-encryption-v1\0", "utf8")
    .update(rotationId, "utf8")
    .digest();
}

export function encryptInferenceSettings(settings: Record<string, unknown>, key: Buffer): string {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const ciphertext = Buffer.concat([cipher.update(JSON.stringify(settings), "utf8"), cipher.final()]);
  return [iv, cipher.getAuthTag(), ciphertext].map((value) => value.toString("base64url")).join(".");
}

export function decryptInferenceSettings(encrypted: string, key: Buffer): Record<string, unknown> {
  const [iv, authTag, ciphertext] = encrypted.split(".").map((part) => Buffer.from(part ?? "", "base64url"));
  if (!iv || !authTag || !ciphertext || iv.length !== 12 || authTag.length !== 16) {
    throw badRequest("inference endpoint has invalid encrypted service settings");
  }
  try {
    const decipher = createDecipheriv("aes-256-gcm", key, iv);
    decipher.setAuthTag(authTag);
    const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]).toString("utf8");
    const settings = JSON.parse(plaintext) as unknown;
    if (settings === null || typeof settings !== "object" || Array.isArray(settings)) {
      throw new Error("inference service settings are not an object");
    }
    return settings as Record<string, unknown>;
  } catch {
    throw new Error("unable to decrypt inference endpoint service settings; configure the same inference encryption key used when the endpoint was created");
  }
}

export function redactInferenceSettings(value: Record<string, unknown>): Record<string, unknown> {
  const redact = (item: unknown, key?: string): unknown => {
    if (key && SECRET_KEY_PATTERN.test(key)) {
      if (key.toLowerCase().replace(/[-_]/g, "") === "secretparameters") {
        const secretValues = item !== null && typeof item === "object" && !Array.isArray(item)
          ? Object.fromEntries(Object.keys(item).map((name) => [name, "[redacted]" ]))
          : "[redacted]";
        return secretValues;
      }
      return "[redacted]";
    }
    if (Array.isArray(item)) return item.map((entry) => redact(entry));
    if (item !== null && typeof item === "object") {
      return Object.fromEntries(Object.entries(item).map(([name, entry]) => [name, redact(entry, name)]));
    }
    return item;
  };
  return redact(value) as Record<string, unknown>;
}
