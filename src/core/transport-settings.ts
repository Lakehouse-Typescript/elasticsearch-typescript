import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";
import {
  DEFAULT_TRANSPORT_COMPRESSION_SETTINGS,
  parseTransportCompressionSettings,
  type TransportCompressionSettings,
} from "./transport-compression-settings.js";

export interface TransportSettings extends TransportCompressionSettings {
  pingScheduleMs: number;
}

export const DEFAULT_TRANSPORT_SETTINGS: Readonly<TransportSettings> = Object.freeze({
  ...DEFAULT_TRANSPORT_COMPRESSION_SETTINGS,
  pingScheduleMs: -1,
});

const MAX_SAFE_MILLISECONDS = BigInt(Number.MAX_SAFE_INTEGER);

export function parseTransportPingSchedule(value: unknown): number {
  if (value === -1 || value === "-1") return -1;
  if (typeof value !== "string") throw new Error("[transport.ping_schedule] must be a time value or [-1]");

  const match = /^(\d+)(nanos|micros|ms|s|m|h|d)$/.exec(value);
  if (!match) throw new Error("[transport.ping_schedule] must be a time value or [-1]");
  const amount = BigInt(match[1]!);
  const unit = match[2]!;
  let milliseconds: bigint;
  switch (unit) {
    case "nanos": milliseconds = (amount + 999_999n) / 1_000_000n; break;
    case "micros": milliseconds = (amount + 999n) / 1_000n; break;
    case "ms": milliseconds = amount; break;
    case "s": milliseconds = amount * 1_000n; break;
    case "m": milliseconds = amount * 60_000n; break;
    case "h": milliseconds = amount * 3_600_000n; break;
    case "d": milliseconds = amount * 86_400_000n; break;
  }
  if (milliseconds! > MAX_SAFE_MILLISECONDS) {
    throw new Error("[transport.ping_schedule] exceeds the maximum supported duration");
  }
  return Number(milliseconds!);
}

function record(value: unknown): Record<string, unknown> {
  if (value === null || value === undefined) return {};
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Elasticsearch configuration must contain a YAML object");
  }
  return value as Record<string, unknown>;
}

export function parseTransportSettings(value: unknown): TransportSettings {
  if (value === null || value === undefined) return { ...DEFAULT_TRANSPORT_SETTINGS };
  const root = record(value);
  const transport = root.transport === undefined ? {} : record(root.transport);
  const pingSchedule = Object.hasOwn(root, "transport.ping_schedule")
    ? root["transport.ping_schedule"]
    : transport.ping_schedule;
  return {
    ...parseTransportCompressionSettings(value),
    pingScheduleMs: pingSchedule === undefined
      ? DEFAULT_TRANSPORT_SETTINGS.pingScheduleMs
      : parseTransportPingSchedule(pingSchedule),
  };
}

export async function loadTransportSettings(configPath: string): Promise<TransportSettings> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") {
      return { ...DEFAULT_TRANSPORT_SETTINGS };
    }
    throw error;
  }
  return parseTransportSettings(parseYaml(source, { prettyErrors: true, uniqueKeys: true }));
}
