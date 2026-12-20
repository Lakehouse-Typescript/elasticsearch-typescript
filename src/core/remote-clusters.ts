import { isIP } from "node:net";
import { badRequest } from "./errors.js";
import type { TransportCompressionMode } from "./transport-compression-settings.js";
import {
  DEFAULT_TRANSPORT_SETTINGS,
  parseTransportPingSchedule,
  type TransportSettings,
} from "./transport-settings.js";
import type { ClusterSettings } from "./types.js";

const REMOTE_CLUSTER_SETTING_SUFFIXES = [
  "mode",
  "seeds",
  "node_connections",
  "skip_unavailable",
  "proxy_address",
  "proxy_socket_connections",
  "server_name",
  "transport.ping_schedule",
  "transport.compress",
  "transport.compression_scheme",
] as const;

type RemoteClusterSettingSuffix = typeof REMOTE_CLUSTER_SETTING_SUFFIXES[number];

export interface RemoteClusterConnectionConfig {
  alias: string;
  mode: "sniff" | "proxy";
  addresses: string[];
  connectionCount: number;
  skipUnavailable: boolean;
  transportCompression: TransportCompressionMode;
  compressionScheme: "deflate" | "lz4";
  pingScheduleMs: number;
  serverName?: string;
  nodeAttribute?: string;
}

function isBooleanSetting(value: unknown): value is boolean | "true" | "false" {
  return typeof value === "boolean" || value === "true" || value === "false";
}

function normalizeBoolean(value: boolean | "true" | "false"): boolean {
  return typeof value === "boolean" ? value : value === "true";
}

function isTransportAddress(value: unknown): value is string {
  if (typeof value !== "string") return false;
  const match = /^\[([^\]]+)\]:(\d+)$/.exec(value) ?? /^([^:\[\]]+):(\d+)$/.exec(value);
  if (!match) return false;
  const port = Number(match[2]);
  const host = match[1]!;
  const validHost = value.startsWith("[")
    ? isIP(host) === 6
    : /^(?:[a-z\d](?:[a-z\d-]{0,61}[a-z\d])?)(?:\.(?:[a-z\d](?:[a-z\d-]{0,61}[a-z\d])?))*$/i.test(host);
  return validHost && Number.isInteger(port) && port > 0 && port <= 65_535;
}

function isServerName(value: unknown): value is string {
  return typeof value === "string"
    && value.length <= 253
    && /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/i.test(value);
}

function remoteSetting(name: string): { alias: string; suffix: RemoteClusterSettingSuffix } | undefined {
  const prefix = "cluster.remote.";
  if (!name.startsWith(prefix)) return undefined;
  for (const suffix of REMOTE_CLUSTER_SETTING_SUFFIXES) {
    const suffixPath = `.${suffix}`;
    if (!name.endsWith(suffixPath)) continue;
    const alias = name.slice(prefix.length, -suffixPath.length);
    if (/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(alias)) return { alias, suffix };
  }
  return undefined;
}

export function normalizeRemoteClusterSetting(name: string, value: unknown): unknown | undefined {
  if (name === "cluster.remote.node.attr") {
    if (typeof value !== "string") throw badRequest(`invalid value for cluster setting [${name}]`);
    return value;
  }
  const setting = remoteSetting(name);
  if (!setting) return undefined;
  let valid = false;
  switch (setting.suffix) {
    case "mode":
      valid = value === "sniff" || value === "proxy";
      break;
    case "seeds":
      valid = Array.isArray(value) && value.every(isTransportAddress);
      break;
    case "node_connections":
    case "proxy_socket_connections":
      valid = (typeof value === "number" || (typeof value === "string" && /^\d+$/.test(value)))
        && Number.isSafeInteger(Number(value)) && Number(value) > 0;
      break;
    case "skip_unavailable":
      valid = isBooleanSetting(value);
      break;
    case "proxy_address":
      valid = isTransportAddress(value);
      break;
    case "server_name":
      valid = isServerName(value);
      break;
    case "transport.ping_schedule":
      try {
        parseTransportPingSchedule(value);
        valid = true;
      } catch {
        valid = false;
      }
      break;
    case "transport.compress":
      valid = isBooleanSetting(value) || value === "indexing_data";
      break;
    case "transport.compression_scheme":
      valid = value === "deflate" || value === "lz4";
      break;
  }
  if (!valid) throw badRequest(`invalid value for cluster setting [${name}]`);
  if (isBooleanSetting(value)) return normalizeBoolean(value);
  if (setting.suffix === "node_connections" || setting.suffix === "proxy_socket_connections") return Number(value);
  return structuredClone(value);
}

export function validateRemoteClusterSettings(settings: ClusterSettings): void {
  const effective = { ...settings.persistent, ...settings.transient };
  const clusters = new Map<string, Set<RemoteClusterSettingSuffix>>();
  for (const name of Object.keys(effective)) {
    const setting = remoteSetting(name);
    if (!setting) continue;
    const configured = clusters.get(setting.alias) ?? new Set<RemoteClusterSettingSuffix>();
    configured.add(setting.suffix);
    clusters.set(setting.alias, configured);
  }
  for (const [alias, configured] of clusters) {
    const mode = effective[`cluster.remote.${alias}.mode`] === "proxy" ? "proxy" : "sniff";
    const sniffOnly = ["seeds", "node_connections"] as const;
    const proxyOnly = ["proxy_address", "proxy_socket_connections", "server_name"] as const;
    const incompatible = mode === "proxy"
      ? sniffOnly.find((suffix) => configured.has(suffix))
      : proxyOnly.find((suffix) => configured.has(suffix));
    if (incompatible) {
      throw badRequest(`setting [cluster.remote.${alias}.${incompatible}] cannot be used with mode [${mode}]`);
    }
  }
}

export function configuredRemoteClusters(
  settings: ClusterSettings,
  transportDefaults: TransportSettings = DEFAULT_TRANSPORT_SETTINGS,
): RemoteClusterConnectionConfig[] {
  const effective = { ...settings.persistent, ...settings.transient };
  const nodeAttribute = typeof effective["cluster.remote.node.attr"] === "string"
    ? effective["cluster.remote.node.attr"] as string
    : undefined;
  const clusters = new Map<string, Record<string, unknown>>();
  for (const [name, value] of Object.entries(effective)) {
    const setting = remoteSetting(name);
    if (!setting) continue;
    const values = clusters.get(setting.alias) ?? {};
    values[setting.suffix] = value;
    clusters.set(setting.alias, values);
  }

  return [...clusters].flatMap(([alias, values]) => {
    const mode = values.mode === "proxy" ? "proxy" : "sniff";
    if (mode === "proxy" ? values.proxy_address === undefined : !Array.isArray(values.seeds) || values.seeds.length === 0) {
      return [];
    }
    const addresses = mode === "proxy"
      ? [values.proxy_address as string]
      : [...new Set(values.seeds as string[])];
    const connectionCount = mode === "proxy"
      ? Number(values.proxy_socket_connections ?? 18)
      : Number(values.node_connections ?? 3);
    return [{
      alias,
      mode,
      addresses,
      connectionCount,
      skipUnavailable: values.skip_unavailable !== false,
      transportCompression: values["transport.compress"] === undefined
        ? transportDefaults.compress
        : values["transport.compress"] as boolean | "indexing_data",
      compressionScheme: values["transport.compression_scheme"] === undefined
        ? transportDefaults.compressionScheme
        : values["transport.compression_scheme"] === "deflate" ? "deflate" : "lz4",
      pingScheduleMs: values["transport.ping_schedule"] === undefined
        ? transportDefaults.pingScheduleMs
        : parseTransportPingSchedule(values["transport.ping_schedule"]),
      ...(typeof values.server_name === "string" ? { serverName: values.server_name } : {}),
      ...(mode === "sniff" && nodeAttribute ? { nodeAttribute } : {}),
    } satisfies RemoteClusterConnectionConfig];
  });
}

export function remoteClusterInfo(
  settings: ClusterSettings,
  connectionCounts: ReadonlyMap<string, number> = new Map(),
): Record<string, Record<string, unknown>> {
  const effective = { ...settings.persistent, ...settings.transient };
  const clusters = new Map<string, Record<string, unknown>>();
  for (const [name, value] of Object.entries(effective)) {
    const setting = remoteSetting(name);
    if (!setting) continue;
    const values = clusters.get(setting.alias) ?? {};
    values[setting.suffix] = value;
    clusters.set(setting.alias, values);
  }

  return Object.fromEntries([...clusters].map(([alias, values]) => {
    const mode = values.mode === "proxy" ? "proxy" : "sniff";
    if (mode === "proxy" ? values.proxy_address === undefined : !Array.isArray(values.seeds) || values.seeds.length === 0) {
      return [alias, undefined];
    }
    const connectedCount = connectionCounts.get(alias) ?? 0;
    const info: Record<string, unknown> = {
      mode,
      connected: connectedCount > 0,
      initial_connect_timeout: effective["cluster.remote.initial_connect_timeout"] ?? "30s",
      skip_unavailable: values.skip_unavailable ?? true,
    };
    if (mode === "proxy") {
      if (values.proxy_address !== undefined) info.proxy_address = values.proxy_address;
      info.server_name = values.server_name ?? null;
      info.num_proxy_sockets_connected = connectedCount;
      info.max_proxy_socket_connections = values.proxy_socket_connections ?? 18;
    } else {
      info.seeds = values.seeds ?? [];
      info.num_nodes_connected = connectedCount;
      info.max_connections_per_cluster = values.node_connections ?? 3;
    }
    return [alias, info];
  }).filter((entry): entry is [string, Record<string, unknown>] => entry[1] !== undefined));
}
