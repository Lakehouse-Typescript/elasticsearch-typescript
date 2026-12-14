import { createCipheriv, createDecipheriv, createHash, randomBytes } from "node:crypto";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { badRequest } from "./errors.js";

const SECRET_KEY_PATTERN = /(?:api[_-]?key|api[_-]?token|access[_-]?token|client[_-]?secret|entra[_-]?id|secret|password|credential|authorization|private[_-]?key|access[_-]?key)/i;

export async function loadInferenceEncryptionKey(dataPath: string, configuredKey?: string): Promise<Buffer> {
  if (configuredKey !== undefined) {
    if (configuredKey.length < 16) throw new Error("inference encryption key must contain at least 16 characters");
    return createHash("sha256").update(configuredKey, "utf8").digest();
  }

  const path = join(dataPath, "inference-secrets.key");
  await mkdir(dataPath, { recursive: true });
  try {
    const key = await readFile(path);
    if (key.length !== 32) throw new Error(`invalid inference encryption key file [${path}]`);
    await chmod(path, 0o600);
    return key;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }

  const key = randomBytes(32);
  try {
    await writeFile(path, key, { flag: "wx", mode: 0o600 });
    return key;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const existing = await readFile(path);
    if (existing.length !== 32) throw new Error(`invalid inference encryption key file [${path}]`);
    await chmod(path, 0o600);
    return existing;
  }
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
