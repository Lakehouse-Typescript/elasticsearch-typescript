import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";
import type { TransportCompressionScheme } from "./transport-compression.js";

export type TransportCompressionMode = boolean | "indexing_data";

export interface TransportCompressionSettings {
  compress: TransportCompressionMode;
  compressionScheme: TransportCompressionScheme;
}

export const DEFAULT_TRANSPORT_COMPRESSION_SETTINGS: Readonly<TransportCompressionSettings> = Object.freeze({
  compress: "indexing_data",
  compressionScheme: "lz4",
});

type RecordValue = Record<string, unknown>;

function isRecord(value: unknown): value is RecordValue {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function configuredValue(root: RecordValue, transport: RecordValue, flatName: string, nestedName: string): unknown {
  if (Object.hasOwn(root, flatName)) return root[flatName];
  if (Object.hasOwn(transport, nestedName)) return transport[nestedName];
  return undefined;
}

function compressionMode(value: unknown): TransportCompressionMode {
  if (value === undefined || value === "indexing_data") return "indexing_data";
  if (value === true || value === "true") return true;
  if (value === false || value === "false") return false;
  throw new Error("[transport.compress] must be one of [true], [false], or [indexing_data]");
}

function compressionScheme(value: unknown): TransportCompressionScheme {
  if (value === undefined || value === "lz4") return "lz4";
  if (value === "deflate") return "deflate";
  throw new Error("[transport.compression_scheme] must be one of [deflate] or [lz4]");
}

export function parseTransportCompressionSettings(value: unknown): TransportCompressionSettings {
  if (value === null || value === undefined) return { ...DEFAULT_TRANSPORT_COMPRESSION_SETTINGS };
  if (!isRecord(value)) throw new Error("Elasticsearch configuration must contain a YAML object");
  if (value.transport !== undefined && !isRecord(value.transport)) {
    throw new Error("[transport] must be a YAML object");
  }
  const transport = isRecord(value.transport) ? value.transport : {};
  return {
    compress: compressionMode(configuredValue(value, transport, "transport.compress", "compress")),
    compressionScheme: compressionScheme(configuredValue(value, transport, "transport.compression_scheme", "compression_scheme")),
  };
}

export async function loadTransportCompressionSettings(configPath: string): Promise<TransportCompressionSettings> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") {
      return { ...DEFAULT_TRANSPORT_COMPRESSION_SETTINGS };
    }
    throw error;
  }
  return parseTransportCompressionSettings(parseYaml(source, { prettyErrors: true, uniqueKeys: true }));
}
