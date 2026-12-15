#!/usr/bin/env node
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

function readOptions(args: string[]): {
  dataPath: string;
  configPath: string;
  host: string;
  port: number;
  httpAdvertiseHost?: string;
  clusterName: string;
  nodeName?: string;
  nodeRoles: string[];
  transportHost: string;
  transportAdvertiseHost?: string;
  transportPort: number;
  transportTls?: boolean;
  transportTlsCertificate?: string;
  transportTlsPrivateKey?: string;
  transportTlsCa?: string;
  transportTlsEnrollmentCaCertificate?: string;
  discoverySeedHosts: string[];
  pathRepo?: string[];
  securityEnabled: boolean;
  httpTls?: boolean;
  httpTlsCertificate?: string;
  httpTlsPrivateKey?: string;
  httpTlsCa?: string;
  httpTlsEnrollmentCaCertificate?: string;
  httpTlsEnrollmentCaPrivateKey?: string;
} {
  const options = {
    dataPath: "./data",
    configPath: process.env.ES_PATH_CONF ?? "./config",
    host: "127.0.0.1",
    port: 9200,
    httpAdvertiseHost: undefined as string | undefined,
    clusterName: "elasticsearch-ts",
    nodeName: undefined as string | undefined,
    nodeRoles: ["master", "data", "ingest"],
    transportHost: "127.0.0.1",
    transportAdvertiseHost: undefined as string | undefined,
    transportPort: 9300,
    transportTls: undefined as boolean | undefined,
    transportTlsCertificate: undefined as string | undefined,
    transportTlsPrivateKey: undefined as string | undefined,
    transportTlsCa: undefined as string | undefined,
    transportTlsEnrollmentCaCertificate: undefined as string | undefined,
    discoverySeedHosts: [] as string[],
    pathRepo: undefined as string[] | undefined,
    securityEnabled: true,
    httpTls: undefined as boolean | undefined,
    httpTlsCertificate: undefined as string | undefined,
    httpTlsPrivateKey: undefined as string | undefined,
    httpTlsCa: undefined as string | undefined,
    httpTlsEnrollmentCaCertificate: undefined as string | undefined,
    httpTlsEnrollmentCaPrivateKey: undefined as string | undefined,
  };
  for (let index = 0; index < args.length; index += 1) {
    const name = args[index];
    const value = args[index + 1];
    if (!name?.startsWith("--") || value === undefined) continue;
    if (name === "--data") options.dataPath = value;
    else if (name === "--config") options.configPath = value;
    else if (name === "--host") options.host = value;
    else if (name === "--port") options.port = Number(value);
    else if (name === "--http-advertise-host") options.httpAdvertiseHost = value;
    else if (name === "--cluster-name") options.clusterName = value;
    else if (name === "--node-name") options.nodeName = value;
    else if (name === "--node-roles") options.nodeRoles = value.split(",").map((role) => role.trim()).filter(Boolean);
    else if (name === "--transport-host") options.transportHost = value;
    else if (name === "--transport-advertise-host") options.transportAdvertiseHost = value;
    else if (name === "--transport-port") options.transportPort = Number(value);
    else if (name === "--transport-tls") {
      if (value !== "true" && value !== "false") throw new Error("--transport-tls must be true or false");
      options.transportTls = value === "true";
    } else if (name === "--transport-tls-certificate") options.transportTlsCertificate = value;
    else if (name === "--transport-tls-private-key") options.transportTlsPrivateKey = value;
    else if (name === "--transport-tls-ca") options.transportTlsCa = value;
    else if (name === "--transport-tls-enrollment-ca-certificate") options.transportTlsEnrollmentCaCertificate = value;
    else if (name === "--discovery-seed-hosts") options.discoverySeedHosts = value.split(",").map((address) => address.trim()).filter(Boolean);
    else if (name === "--path-repo") options.pathRepo = value.split(",").map((path) => path.trim()).filter(Boolean);
    else if (name === "--http-tls") {
      if (value !== "true" && value !== "false") throw new Error("--http-tls must be true or false");
      options.httpTls = value === "true";
    } else if (name === "--http-tls-certificate") options.httpTlsCertificate = value;
    else if (name === "--http-tls-private-key") options.httpTlsPrivateKey = value;
    else if (name === "--http-tls-ca") options.httpTlsCa = value;
    else if (name === "--http-tls-enrollment-ca-certificate") options.httpTlsEnrollmentCaCertificate = value;
    else if (name === "--http-tls-enrollment-ca-private-key") options.httpTlsEnrollmentCaPrivateKey = value;
    else if (name === "--security") {
      if (value !== "true" && value !== "false") throw new Error("--security must be true or false");
      options.securityEnabled = value === "true";
    }
    index += 1;
  }
  if (!Number.isInteger(options.port) || options.port < 0 || options.port > 65_535) {
    throw new Error("--port must be an integer between 0 and 65535");
  }
  if (!Number.isInteger(options.transportPort) || options.transportPort < 0 || options.transportPort > 65_535) {
    throw new Error("--transport-port must be an integer between 0 and 65535");
  }
  return {
    dataPath: options.dataPath,
    configPath: options.configPath,
    host: options.host,
    port: options.port,
    ...(options.httpAdvertiseHost ? { httpAdvertiseHost: options.httpAdvertiseHost } : {}),
    clusterName: options.clusterName,
    ...(options.nodeName ? { nodeName: options.nodeName } : {}),
    nodeRoles: options.nodeRoles,
    transportHost: options.transportHost,
    ...(options.transportAdvertiseHost ? { transportAdvertiseHost: options.transportAdvertiseHost } : {}),
    transportPort: options.transportPort,
    ...(options.transportTls !== undefined ? { transportTls: options.transportTls } : {}),
    ...(options.transportTlsCertificate ? { transportTlsCertificate: options.transportTlsCertificate } : {}),
    ...(options.transportTlsPrivateKey ? { transportTlsPrivateKey: options.transportTlsPrivateKey } : {}),
    ...(options.transportTlsCa ? { transportTlsCa: options.transportTlsCa } : {}),
    ...(options.transportTlsEnrollmentCaCertificate ? { transportTlsEnrollmentCaCertificate: options.transportTlsEnrollmentCaCertificate } : {}),
    discoverySeedHosts: options.discoverySeedHosts,
    ...(options.pathRepo ? { pathRepo: options.pathRepo } : {}),
    securityEnabled: options.securityEnabled,
    ...(options.httpTls !== undefined ? { httpTls: options.httpTls } : {}),
    ...(options.httpTlsCertificate ? { httpTlsCertificate: options.httpTlsCertificate } : {}),
    ...(options.httpTlsPrivateKey ? { httpTlsPrivateKey: options.httpTlsPrivateKey } : {}),
    ...(options.httpTlsCa ? { httpTlsCa: options.httpTlsCa } : {}),
    ...(options.httpTlsEnrollmentCaCertificate ? { httpTlsEnrollmentCaCertificate: options.httpTlsEnrollmentCaCertificate } : {}),
    ...(options.httpTlsEnrollmentCaPrivateKey ? { httpTlsEnrollmentCaPrivateKey: options.httpTlsEnrollmentCaPrivateKey } : {}),
  };
}

const usage = `Usage: elasticsearch-ts [options]

Options:
  --data <path>                                  Data directory (default: ./data)
  --config <path>                                Configuration directory (default: ES_PATH_CONF or ./config)
  --host <address>                               HTTP listen address (default: 127.0.0.1)
  --port <number>                                HTTP listen port (default: 9200)
  --http-advertise-host <address>                HTTP address advertised to clients
  --cluster-name <name>                          Cluster name (default: elasticsearch-ts)
  --node-name <name>                             Node name
  --node-roles <roles>                           Comma-separated node roles
  --transport-host <address>                     Transport listen address (default: 127.0.0.1)
  --transport-advertise-host <address>           Transport address advertised to nodes
  --transport-port <number>                      Transport listen port (default: 9300)
  --transport-tls <true|false>                   Enable or disable transport TLS
  --transport-tls-certificate <path>             Transport TLS certificate
  --transport-tls-private-key <path>             Transport TLS private key
  --transport-tls-ca <path>                      Transport TLS CA certificate
  --transport-tls-enrollment-ca-certificate <path> Transport enrollment CA certificate
  --discovery-seed-hosts <addresses>             Comma-separated transport seed hosts
  --path-repo <paths>                            Comma-separated snapshot repository paths
  --security <true|false>                        Enable or disable security (default: true)
  --http-tls <true|false>                        Enable or disable HTTP TLS
  --http-tls-certificate <path>                  HTTP TLS certificate
  --http-tls-private-key <path>                  HTTP TLS private key
  --http-tls-ca <path>                           HTTP TLS CA certificate
  --http-tls-enrollment-ca-certificate <path>    HTTP enrollment CA certificate
  --http-tls-enrollment-ca-private-key <path>    HTTP enrollment CA private key
  -h, --help                                     Show this help and exit
  -v, --version                                  Show the installed version and exit`;

const args = process.argv.slice(2);
if (args.includes("--help") || args.includes("-h")) {
  console.log(usage);
  process.exit(0);
}
if (args.includes("--version") || args.includes("-v")) {
  const packageJson = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8")) as { version: string };
  console.log(packageJson.version);
  process.exit(0);
}

const options = readOptions(args);
const { listenElasticsearchServer } = await import("./http/server.js");
const server = await listenElasticsearchServer(options);
const address = server.address();
const port = typeof address === "object" && address ? address.port : options.port;
const tlsEnabled = options.httpTls ?? (options.securityEnabled || Boolean(options.httpTlsCertificate || options.httpTlsPrivateKey));
const scheme = tlsEnabled ? "https" : "http";
const transportTlsEnabled = options.transportTls ?? (options.securityEnabled || Boolean(options.transportTlsCertificate || options.transportTlsPrivateKey || options.transportTlsCa));
console.info(`Elasticsearch TypeScript server listening on ${scheme}://${options.host}:${port}`);
if (tlsEnabled && !options.httpTlsCertificate) {
  console.info(`HTTP CA certificate: ${resolve(options.dataPath, "security", "http", "http-ca.crt")}`);
}
if (transportTlsEnabled && !options.transportTlsCertificate) {
  console.info(`Transport CA certificate: ${resolve(options.dataPath, "security", "transport", "transport-ca.crt")}`);
}

let closing = false;
const close = (): void => {
  if (closing) return;
  closing = true;
  server.close((error) => {
    if (error) {
      console.error(error);
      process.exitCode = 1;
    }
  });
};
process.once("SIGINT", close);
process.once("SIGTERM", close);
