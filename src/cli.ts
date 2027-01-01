#!/usr/bin/env node
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "elasticsearch-ts" || invokedName === "elasticsearch-typescript"
  ? invokedName
  : "elasticsearch";

/** A command-line mistake: reported as a one-line message rather than a stack trace. */
class UsageError extends Error {}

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
  const booleanValue = (name: string, value: string): boolean => {
    if (value !== "true" && value !== "false") throw new UsageError(`${name} must be true or false`);
    return value === "true";
  };
  const portValue = (name: string, value: string): number => {
    const port = /^\d+$/.test(value) ? Number(value) : Number.NaN;
    if (!Number.isInteger(port) || port > 65_535) throw new UsageError(`${name} must be an integer between 0 and 65535`);
    return port;
  };
  const listValue = (value: string): string[] => value.split(",").map((entry) => entry.trim()).filter(Boolean);
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    if (!argument.startsWith("--")) throw new UsageError(`unexpected argument [${argument}]`);
    const separator = argument.indexOf("=");
    const name = separator === -1 ? argument : argument.slice(0, separator);
    const readValue = (): string => {
      if (separator !== -1) return argument.slice(separator + 1);
      const value = args[++index];
      if (value === undefined || value.startsWith("--")) throw new UsageError(`${name} requires a value`);
      return value;
    };
    if (name === "--data") options.dataPath = readValue();
    else if (name === "--config") options.configPath = readValue();
    else if (name === "--host") options.host = readValue();
    else if (name === "--port") options.port = portValue(name, readValue());
    else if (name === "--http-advertise-host") options.httpAdvertiseHost = readValue();
    else if (name === "--cluster-name") options.clusterName = readValue();
    else if (name === "--node-name") options.nodeName = readValue();
    else if (name === "--node-roles") options.nodeRoles = listValue(readValue());
    else if (name === "--transport-host") options.transportHost = readValue();
    else if (name === "--transport-advertise-host") options.transportAdvertiseHost = readValue();
    else if (name === "--transport-port") options.transportPort = portValue(name, readValue());
    else if (name === "--transport-tls") options.transportTls = booleanValue(name, readValue());
    else if (name === "--transport-tls-certificate") options.transportTlsCertificate = readValue();
    else if (name === "--transport-tls-private-key") options.transportTlsPrivateKey = readValue();
    else if (name === "--transport-tls-ca") options.transportTlsCa = readValue();
    else if (name === "--transport-tls-enrollment-ca-certificate") options.transportTlsEnrollmentCaCertificate = readValue();
    else if (name === "--discovery-seed-hosts") options.discoverySeedHosts = listValue(readValue());
    else if (name === "--path-repo") options.pathRepo = listValue(readValue());
    else if (name === "--http-tls") options.httpTls = booleanValue(name, readValue());
    else if (name === "--http-tls-certificate") options.httpTlsCertificate = readValue();
    else if (name === "--http-tls-private-key") options.httpTlsPrivateKey = readValue();
    else if (name === "--http-tls-ca") options.httpTlsCa = readValue();
    else if (name === "--http-tls-enrollment-ca-certificate") options.httpTlsEnrollmentCaCertificate = readValue();
    else if (name === "--http-tls-enrollment-ca-private-key") options.httpTlsEnrollmentCaPrivateKey = readValue();
    else if (name === "--security") options.securityEnabled = booleanValue(name, readValue());
    else throw new UsageError(`unknown option [${name}]`);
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

const usage = `Usage: ${cliName} [options]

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
  -v, --version                                  Print the installed version and exit

Example:
  ${cliName} --data ./search-data --port 9201`;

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

let options: ReturnType<typeof readOptions>;
try {
  options = readOptions(args);
} catch (error) {
  if (!(error instanceof UsageError)) throw error;
  console.error(`${cliName}: ${error.message}\nRun ${cliName} --help to list the available options.`);
  process.exit(2);
}
const { listenElasticsearchServer } = await import("./http/server.js");
let server: Awaited<ReturnType<typeof listenElasticsearchServer>>;
try {
  server = await listenElasticsearchServer(options);
} catch (error) {
  console.error(`${cliName}: failed to start: ${error instanceof Error ? error.message : String(error)}`);
  process.exit(1);
}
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
