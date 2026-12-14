import { createCipheriv, createDecipheriv, createHash, pbkdf2Sync, randomBytes } from "node:crypto";
import { chmod, mkdir, open, readFile, rename, stat, unlink } from "node:fs/promises";
import { join } from "node:path";

const ELASTIC_KEYSTORE_FILE = "elasticsearch.keystore";
const TYPESCRIPT_KEYSTORE_FILE = "elasticsearch-typescript.keystore";
const ELASTIC_KEYSTORE_CODEC = "elasticsearch.keystore";
const CODEC_MAGIC = 0x3fd76c17;
const FOOTER_MAGIC = 0xc02893e8;
const MIN_ELASTIC_FORMAT_VERSION = 3;
const CURRENT_ELASTIC_FORMAT_VERSION = 7;
const MAX_ELASTIC_FORMAT_VERSION = CURRENT_ELASTIC_FORMAT_VERSION;
const LEGACY_LUCENE_FORMAT_VERSION = 5;
const MAX_KEYSTORE_BYTES = 64 * 1024 * 1024;
const MAX_SETTING_COUNT = 100_000;
const SETTING_NAME = /^[A-Za-z0-9_.-]+$/;
const TYPESCRIPT_KEYSTORE_FORMAT = "elasticsearch-typescript-keystore";
const TYPESCRIPT_KEYSTORE_VERSION = 1;
const TYPESCRIPT_KDF_ITERATIONS = 210_000;

export interface SecureSettingsKeystore {
  path: string;
  format: "elasticsearch" | "typescript";
  settings: Map<string, Buffer>;
  digest: string;
  lastModifiedTime: string;
}

type ByteOrder = "be" | "le";

function invalidKeystore(reason: string): Error {
  return new Error("invalid secure settings keystore: " + reason);
}

function requireBytes(buffer: Buffer, offset: number, length: number, field: string): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > buffer.length) {
    throw invalidKeystore("truncated " + field);
  }
}

function readInt32(buffer: Buffer, offset: number, order: ByteOrder, field: string): number {
  requireBytes(buffer, offset, 4, field);
  return order === "be" ? buffer.readInt32BE(offset) : buffer.readInt32LE(offset);
}

function readVInt(buffer: Buffer, offset: number): { value: number; next: number } {
  let value = 0;
  let shift = 0;
  let cursor = offset;
  while (shift <= 28) {
    requireBytes(buffer, cursor, 1, "codec name length");
    const byte = buffer[cursor++]!;
    value |= (byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      if (value < 0 || value > 127) throw invalidKeystore("invalid codec name length");
      return { value, next: cursor };
    }
    shift += 7;
  }
  throw invalidKeystore("invalid codec name length");
}

function crc32(bytes: Buffer): number {
  let crc = 0xffffffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
    }
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function readLuceneByteArray(buffer: Buffer, offset: number, order: ByteOrder, field: string): { value: Buffer; next: number } {
  const length = readInt32(buffer, offset, order, field + " length");
  if (length < 0 || length > MAX_KEYSTORE_BYTES) throw invalidKeystore("invalid " + field + " length");
  const start = offset + 4;
  requireBytes(buffer, start, length, field);
  return { value: Buffer.from(buffer.subarray(start, start + length)), next: start + length };
}

function readJavaUtf(buffer: Buffer, offset: number): { value: string; next: number } {
  requireBytes(buffer, offset, 2, "setting name");
  const byteLength = buffer.readUInt16BE(offset);
  const start = offset + 2;
  requireBytes(buffer, start, byteLength, "setting name");
  const end = start + byteLength;
  let value = "";
  for (let cursor = start; cursor < end;) {
    const first = buffer[cursor++]!;
    if ((first & 0x80) === 0) {
      value += String.fromCharCode(first);
      continue;
    }
    if ((first & 0xe0) === 0xc0) {
      if (cursor >= end) throw invalidKeystore("invalid UTF-8 setting name");
      const second = buffer[cursor++]!;
      if ((second & 0xc0) !== 0x80) throw invalidKeystore("invalid UTF-8 setting name");
      value += String.fromCharCode(((first & 0x1f) << 6) | (second & 0x3f));
      continue;
    }
    if ((first & 0xf0) === 0xe0) {
      if (cursor + 1 >= end) throw invalidKeystore("invalid UTF-8 setting name");
      const second = buffer[cursor++]!;
      const third = buffer[cursor++]!;
      if ((second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80) {
        throw invalidKeystore("invalid UTF-8 setting name");
      }
      value += String.fromCharCode(((first & 0x0f) << 12) | ((second & 0x3f) << 6) | (third & 0x3f));
      continue;
    }
    throw invalidKeystore("invalid UTF-8 setting name");
  }
  return { value, next: end };
}

function parseEntries(plaintext: Buffer, formatVersion: number): Map<string, Buffer> {
  let cursor = 0;
  const count = readInt32(plaintext, cursor, "be", "setting count");
  cursor += 4;
  if (count < 0 || count > MAX_SETTING_COUNT) throw invalidKeystore("invalid setting count");
  const settings = new Map<string, Buffer>();
  for (let index = 0; index < count; index += 1) {
    const name = readJavaUtf(plaintext, cursor);
    cursor = name.next;
    if (formatVersion === 3) {
      const legacyType = readJavaUtf(plaintext, cursor);
      cursor = legacyType.next;
    }
    const size = readInt32(plaintext, cursor, "be", "setting value length");
    cursor += 4;
    if (size < 0 || size > MAX_KEYSTORE_BYTES) throw invalidKeystore("invalid setting value length");
    requireBytes(plaintext, cursor, size, "setting value");
    if (!SETTING_NAME.test(name.value)) throw invalidKeystore("invalid setting name");
    if (settings.has(name.value)) throw invalidKeystore("duplicate setting name");
    settings.set(name.value, Buffer.from(plaintext.subarray(cursor, cursor + size)));
    cursor += size;
  }
  if (cursor !== plaintext.length) throw invalidKeystore("unexpected data after settings");
  return settings;
}

function decryptElasticKeystore(bytes: Buffer, password: string): Map<string, Buffer> {
  if (bytes.length < 32 || bytes.length > MAX_KEYSTORE_BYTES) throw invalidKeystore("invalid file size");
  if (bytes.readUInt32BE(0) !== CODEC_MAGIC) throw invalidKeystore("codec header mismatch");
  const codecLength = readVInt(bytes, 4);
  requireBytes(bytes, codecLength.next, codecLength.value, "codec name");
  const codec = bytes.toString("utf8", codecLength.next, codecLength.next + codecLength.value);
  if (codec !== ELASTIC_KEYSTORE_CODEC) throw invalidKeystore("codec name mismatch");
  let cursor = codecLength.next + codecLength.value;
  const version = readInt32(bytes, cursor, "be", "format version");
  cursor += 4;
  if (version < MIN_ELASTIC_FORMAT_VERSION || version > MAX_ELASTIC_FORMAT_VERSION) {
    throw invalidKeystore("unsupported Elasticsearch keystore format version [" + version + "]");
  }
  requireBytes(bytes, cursor, 1, "password flag");
  const hasPasswordByte = bytes[cursor++]!;
  if (hasPasswordByte !== 0 && hasPasswordByte !== 1) throw invalidKeystore("invalid password flag");
  const order: ByteOrder = version < LEGACY_LUCENE_FORMAT_VERSION ? "be" : "le";
  const encryptedLength = readInt32(bytes, cursor, order, "encrypted data length");
  cursor += 4;
  if (encryptedLength < 0 || encryptedLength > MAX_KEYSTORE_BYTES) throw invalidKeystore("invalid encrypted data length");
  requireBytes(bytes, cursor, encryptedLength, "encrypted data");
  const encryptedEnd = cursor + encryptedLength;
  const footerOffset = bytes.length - 16;
  if (encryptedEnd !== footerOffset) throw invalidKeystore("unexpected data before codec footer");
  if (bytes.readUInt32BE(footerOffset) !== FOOTER_MAGIC || bytes.readUInt32BE(footerOffset + 4) !== 0) {
    throw invalidKeystore("codec footer mismatch");
  }
  const expectedChecksum = bytes.readBigUInt64BE(footerOffset + 8);
  const actualChecksum = BigInt(crc32(bytes.subarray(0, footerOffset + 8)));
  if (expectedChecksum !== actualChecksum) throw invalidKeystore("checksum mismatch");

  const data = bytes.subarray(cursor, encryptedEnd);
  const salt = readLuceneByteArray(data, 0, order, "salt");
  const iv = readLuceneByteArray(data, salt.next, order, "initialization vector");
  const encrypted = readLuceneByteArray(data, iv.next, order, "ciphertext");
  if (encrypted.next !== data.length) throw invalidKeystore("unexpected data after ciphertext");
  if (salt.value.length < 16 || iv.value.length !== 12 || encrypted.value.length < 16) {
    throw invalidKeystore("invalid encryption parameters");
  }
  const keyBytes = version >= 7 ? 32 : 16;
  const iterations = version >= 6 ? 210_000 : 10_000;
  const key = pbkdf2Sync(hasPasswordByte === 1 ? password : "", salt.value, iterations, keyBytes, "sha512");
  try {
    const algorithm = keyBytes === 32 ? "aes-256-gcm" : "aes-128-gcm";
    const decipher = createDecipheriv(algorithm, key, iv.value);
    decipher.setAAD(salt.value);
    decipher.setAuthTag(encrypted.value.subarray(encrypted.value.length - 16));
    const plaintext = Buffer.concat([
      decipher.update(encrypted.value.subarray(0, encrypted.value.length - 16)),
      decipher.final(),
    ]);
    return parseEntries(plaintext, version);
  } catch {
    throw new Error("provided keystore password was incorrect or the keystore contents are corrupted");
  }
}

function decodeBase64(value: unknown, field: string, allowEmpty = false): Buffer {
  if (typeof value !== "string" || (!allowEmpty && value.length === 0)
    || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw invalidKeystore("invalid " + field);
  }
  const decoded = Buffer.from(value, "base64");
  if (decoded.toString("base64") !== value) throw invalidKeystore("invalid " + field);
  return decoded;
}

function parseNativeKeystore(bytes: Buffer, password: string): Map<string, Buffer> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(bytes.toString("utf8"));
  } catch {
    throw invalidKeystore("invalid TypeScript keystore JSON");
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw invalidKeystore("TypeScript keystore must be an object");
  }
  const file = parsed as Record<string, unknown>;
  const unknownField = Object.keys(file).find((field) =>
    !["format", "version", "salt", "iv", "tag", "ciphertext"].includes(field));
  if (unknownField) throw invalidKeystore("unsupported TypeScript keystore field [" + unknownField + "]");
  if (file.format !== TYPESCRIPT_KEYSTORE_FORMAT || file.version !== TYPESCRIPT_KEYSTORE_VERSION) {
    throw invalidKeystore("unsupported TypeScript keystore format");
  }
  const salt = decodeBase64(file.salt, "salt");
  const iv = decodeBase64(file.iv, "initialization vector");
  const tag = decodeBase64(file.tag, "authentication tag");
  const ciphertext = decodeBase64(file.ciphertext, "ciphertext");
  if (salt.length !== 64 || iv.length !== 12 || tag.length !== 16 || password.length === 0) {
    throw invalidKeystore("invalid TypeScript keystore encryption parameters");
  }
  const key = pbkdf2Sync(password, salt, TYPESCRIPT_KDF_ITERATIONS, 32, "sha512");
  let plaintext: Buffer;
  try {
    const decipher = createDecipheriv("aes-256-gcm", key, iv);
    decipher.setAAD(Buffer.from(TYPESCRIPT_KEYSTORE_FORMAT + ":1"));
    decipher.setAuthTag(tag);
    plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  } catch {
    throw new Error("provided keystore password was incorrect or the keystore contents are corrupted");
  }
  let entries: unknown;
  try {
    entries = JSON.parse(plaintext.toString("utf8"));
  } catch {
    throw invalidKeystore("invalid TypeScript keystore entries");
  }
  if (!Array.isArray(entries) || entries.length > MAX_SETTING_COUNT) throw invalidKeystore("invalid TypeScript keystore entries");
  const settings = new Map<string, Buffer>();
  for (const item of entries) {
    if (!Array.isArray(item) || item.length !== 2 || typeof item[0] !== "string" || !SETTING_NAME.test(item[0])
      || settings.has(item[0])) {
      throw invalidKeystore("invalid TypeScript keystore setting");
    }
    settings.set(item[0], decodeBase64(item[1], "setting value", true));
  }
  return settings;
}

export async function readSecureSettingsKeystore(configPath: string, password: string): Promise<SecureSettingsKeystore> {
  const candidates: Array<{ path: string; format: SecureSettingsKeystore["format"] }> = [
    { path: join(configPath, ELASTIC_KEYSTORE_FILE), format: "elasticsearch" },
    { path: join(configPath, TYPESCRIPT_KEYSTORE_FILE), format: "typescript" },
  ];
  for (const candidate of candidates) {
    let fileInfo;
    try {
      fileInfo = await stat(candidate.path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
      throw error;
    }
    if (!fileInfo.isFile()) throw new Error("secure settings keystore path is not a regular file");
    if (fileInfo.size > MAX_KEYSTORE_BYTES) throw invalidKeystore("file exceeds the maximum supported size");
    const bytes = await readFile(candidate.path);
    if (bytes.length > MAX_KEYSTORE_BYTES) throw invalidKeystore("file exceeds the maximum supported size");
    const settings = candidate.format === "elasticsearch"
      ? decryptElasticKeystore(bytes, password)
      : parseNativeKeystore(bytes, password);
    return {
      path: candidate.path,
      format: candidate.format,
      settings,
      digest: createHash("sha256").update(bytes).digest("hex"),
      lastModifiedTime: fileInfo.mtime.toISOString(),
    };
  }
  throw new Error("secure settings keystore was not found in the configured directory");
}

export async function writeTypeScriptSecureSettingsKeystore(
  configPath: string,
  password: string,
  entries: Record<string, string | Uint8Array>,
): Promise<string> {
  if (!password) throw new Error("TypeScript secure settings keystore requires a non-empty password");
  const settings = new Map<string, Buffer>();
  for (const [name, value] of Object.entries(entries)) {
    if (!SETTING_NAME.test(name)) throw new Error("secure setting name [" + name + "] contains unsupported characters");
    if (typeof value !== "string" && !(value instanceof Uint8Array)) {
      throw new Error("secure setting values must be strings or byte arrays");
    }
    settings.set(name, Buffer.from(value));
  }
  if (!settings.has("keystore.seed")) settings.set("keystore.seed", Buffer.from(randomBytes(24).toString("base64url"), "utf8"));
  if (settings.size > MAX_SETTING_COUNT) throw new Error("secure settings keystore has too many settings");
  const serializedEntries = [...settings].map(([name, value]) => [name, value.toString("base64")]);
  const plaintext = Buffer.from(JSON.stringify(serializedEntries), "utf8");
  if (plaintext.length > MAX_KEYSTORE_BYTES) throw new Error("secure settings keystore exceeds the maximum supported size");

  const salt = randomBytes(64);
  const iv = randomBytes(12);
  const key = pbkdf2Sync(password, salt, TYPESCRIPT_KDF_ITERATIONS, 32, "sha512");
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(Buffer.from(TYPESCRIPT_KEYSTORE_FORMAT + ":1"));
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const file = {
    format: TYPESCRIPT_KEYSTORE_FORMAT,
    version: TYPESCRIPT_KEYSTORE_VERSION,
    salt: salt.toString("base64"),
    iv: iv.toString("base64"),
    tag: cipher.getAuthTag().toString("base64"),
    ciphertext: ciphertext.toString("base64"),
  };
  const targetPath = join(configPath, TYPESCRIPT_KEYSTORE_FILE);
  const temporaryPath = targetPath + ".tmp-" + randomBytes(8).toString("hex");
  await mkdir(configPath, { recursive: true });
  try {
    const handle = await open(temporaryPath, "wx", 0o600);
    try {
      await handle.writeFile(JSON.stringify(file) + "\n", "utf8");
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(temporaryPath, targetPath);
    await chmod(targetPath, 0o600);
  } catch (error) {
    await unlink(temporaryPath).catch(() => undefined);
    throw error;
  }
  return targetPath;
}
