import { createPrivateKey, X509Certificate } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";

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

export async function loadEnrollmentEnabled(configPath: string): Promise<boolean> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (isRecord(error) && error.code === "ENOENT") return false;
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return false;
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const value = flattenSettings(parsed).get("xpack.security.enrollment.enabled");
  if (value === undefined) return false;
  if (typeof value === "boolean") return value;
  if (typeof value === "string" && ["true", "false"].includes(value.toLowerCase())) return value.toLowerCase() === "true";
  throw new Error("[xpack.security.enrollment.enabled] must be a boolean");
}

export function parseCertificates(pem: string): X509Certificate[] {
  const blocks = pem.match(/-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/g);
  return (blocks?.length ? blocks : [pem]).map((certificate) => new X509Certificate(certificate));
}

export function certificateAuthorities(pem: string): X509Certificate[] {
  return parseCertificates(pem).filter((certificate) => certificate.ca);
}

export function certificateDerBase64(certificate: X509Certificate): string {
  return certificate.raw.toString("base64");
}

export function privateKeyDerBase64(pem: string): string {
  const key = createPrivateKey(pem);
  return key.export({ format: "der", type: "pkcs8" }).toString("base64");
}

export function privateKeyMatchesCertificate(pem: string, certificate: X509Certificate): boolean {
  return certificate.checkPrivateKey(createPrivateKey(pem));
}
