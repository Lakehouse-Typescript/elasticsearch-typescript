import { createHash, randomUUID } from "node:crypto";
import { gunzipSync } from "node:zlib";
import { mkdir, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { open as openMaxmind } from "maxmind";
import { safeHttpRequest } from "./safe-http.js";
import type { GeoIpDatabaseConfigurationRecord } from "./types.js";
import type { GeoIpDatabaseService } from "./geoip.js";

const DEFAULT_ENDPOINT = "https://geoip.elastic.co/v1/database";
const DEFAULT_DATABASES = ["GeoLite2-City.mmdb", "GeoLite2-Country.mmdb", "GeoLite2-ASN.mmdb"];
const MAX_DOWNLOAD_BYTES = 512 * 1024 * 1024;
const DATABASE_VALIDITY_MILLIS = 30 * 86_400_000;
const GEOIP_ENABLED_SETTING = "ingest.geoip.downloader.enabled";
const GEOIP_EAGER_SETTING = "ingest.geoip.downloader.eager.download";
const GEOIP_POLL_SETTING = "ingest.geoip.downloader.poll.interval";

export interface GeoIpDownloaderStats {
  successful_downloads: number;
  failed_downloads: number;
  total_download_time: number;
  databases_count: number;
  skipped_updates: number;
  expired_databases: number;
}

interface OverviewDatabase {
  name: string;
  url: string;
  md5_hash: string;
}

interface DownloadSettings {
  enabled: boolean;
  eager: boolean;
  pollIntervalMillis: number;
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function databaseFileName(name: string): string {
  const normalized = name.endsWith(".mmdb") ? name : `${name}.mmdb`;
  if (!/^[A-Za-z0-9_-]+\.mmdb$/u.test(normalized)) throw new Error(`invalid GeoIP database name [${name}]`);
  return normalized;
}

function tarOctal(buffer: Buffer, start: number, end: number): number {
  const raw = buffer.toString("ascii", start, end).replace(/\0.*$/u, "").trim();
  if (!raw) return 0;
  if (!/^[0-7]+$/u.test(raw)) throw new Error("invalid GeoIP database tar entry size");
  const size = Number.parseInt(raw, 8);
  if (!Number.isSafeInteger(size) || size < 0) throw new Error("invalid GeoIP database tar entry size");
  return size;
}

function extractMmdbFromTgz(archive: Buffer): Buffer {
  const tar = gunzipSync(archive, { maxOutputLength: MAX_DOWNLOAD_BYTES });
  let offset = 0;
  while (offset + 512 <= tar.length) {
    const header = tar.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const shortName = header.toString("utf8", 0, 100).replace(/\0.*$/u, "");
    const prefix = header.toString("utf8", 345, 500).replace(/\0.*$/u, "");
    const path = prefix ? `${prefix}/${shortName}` : shortName;
    const size = tarOctal(header, 124, 136);
    const type = header[156];
    const dataStart = offset + 512;
    const dataEnd = dataStart + size;
    if (dataEnd > tar.length) throw new Error("truncated GeoIP database tar archive");
    if ((type === 0 || type === 48) && path.split("/").at(-1)?.endsWith(".mmdb")) {
      return Buffer.from(tar.subarray(dataStart, dataEnd));
    }
    offset = dataStart + Math.ceil(size / 512) * 512;
  }
  throw new Error("GeoIP database archive did not contain an MMDB file");
}

function boolSetting(value: unknown, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  return value === true || value === "true";
}

function millisecondSetting(value: unknown, fallback: number): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0) return value;
  if (typeof value !== "string") return fallback;
  const match = /^(\d+)(ms|s|m|h|d)$/u.exec(value);
  if (!match) return fallback;
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  const duration = Number(match[1]) * unit;
  return Number.isSafeInteger(duration) && duration > 0 ? duration : fallback;
}

async function responseBytes(response: Response): Promise<Buffer> {
  const contentLength = Number(response.headers.get("content-length"));
  if (Number.isFinite(contentLength) && contentLength > MAX_DOWNLOAD_BYTES) {
    await response.body?.cancel();
    throw new Error(`GeoIP download exceeds the ${MAX_DOWNLOAD_BYTES} byte limit`);
  }
  if (!response.body) return Buffer.alloc(0);
  const reader = response.body.getReader();
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      const chunk = Buffer.from(value);
      total += chunk.length;
      if (total > MAX_DOWNLOAD_BYTES) throw new Error(`GeoIP download exceeds the ${MAX_DOWNLOAD_BYTES} byte limit`);
      chunks.push(chunk);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks, total);
}

function basicAuthorization(username: string, password: Buffer): string {
  return `Basic ${Buffer.from(`${username}:${password.toString("utf8")}`, "utf8").toString("base64")}`;
}

export class GeoIpDatabaseDownloader {
  readonly #directory: string;
  readonly #databases: GeoIpDatabaseService;
  readonly #endpoint: string;
  readonly #requestedFiles = new Set<string>();
  readonly #manualRequests = new Set<string>();
  readonly #filesInTemp = new Set<string>();
  readonly #secureSettings = new Map<string, Buffer>();
  #configurations: GeoIpDatabaseConfigurationRecord[] = [];
  #pipelines: Record<string, { processors: Array<Record<string, unknown>>; on_failure?: Array<Record<string, unknown>> }> = {};
  #pipelineFiles = new Set<string>();
  #creationFiles = new Set<string>();
  #settings: DownloadSettings = { enabled: true, eager: false, pollIntervalMillis: 3 * 86_400_000 };
  #settingsRevision = 0;
  #timer: NodeJS.Timeout | undefined;
  #running: Promise<void> | undefined;
  #runAgain = false;
  #started = false;
  #closed = false;
  #stats: GeoIpDownloaderStats = {
    successful_downloads: 0,
    failed_downloads: 0,
    total_download_time: 0,
    databases_count: 0,
    skipped_updates: 0,
    expired_databases: 0,
  };

  constructor(directory: string, databases: GeoIpDatabaseService, endpoint = process.env.ELASTICSEARCH_TS_GEOIP_DOWNLOADER_ENDPOINT ?? DEFAULT_ENDPOINT) {
    this.#directory = directory;
    this.#databases = databases;
    this.#endpoint = endpoint;
  }

  setSettings(settings: Record<string, unknown>): void {
    const wasEnabled = this.#settings.enabled;
    const revision = ++this.#settingsRevision;
    this.#settings = {
      enabled: boolSetting(settings[GEOIP_ENABLED_SETTING], true),
      eager: boolSetting(settings[GEOIP_EAGER_SETTING], false),
      pollIntervalMillis: millisecondSetting(settings[GEOIP_POLL_SETTING], 3 * 86_400_000),
    };
    this.#reconcile();
    if (!this.#settings.enabled && wasEnabled) {
      void (async () => {
        await this.#running;
        if (this.#settings.enabled || this.#settingsRevision !== revision) return;
        await this.#clearDownloadedFiles();
      })();
    }
    if (this.#started && this.#settings.enabled) {
      if (this.#settings.eager) for (const fileName of DEFAULT_DATABASES) this.#requestedFiles.add(fileName);
      for (const fileName of this.#creationFiles) this.#requestedFiles.add(fileName);
      for (const fileName of this.#manualRequests) this.#requestedFiles.add(fileName);
      if (this.#configurations.length > 0 || this.#requestedFiles.size > 0) this.#requestRun();
    }
  }

  setConfigurations(configurations: GeoIpDatabaseConfigurationRecord[]): void {
    this.#configurations = configurations.map((configuration) => structuredClone(configuration));
    this.#reconcile();
    if (this.#started && this.#settings.enabled) this.#requestRun();
  }

  setPipelines(pipelines: Record<string, { processors: Array<Record<string, unknown>>; on_failure?: Array<Record<string, unknown>> }>): void {
    this.#pipelines = structuredClone(pipelines);
    const pipelineFiles = new Set<string>();
    const creationFiles = new Set<string>();
    for (const pipeline of Object.values(this.#pipelines)) {
      for (const processor of this.#geoIpProcessors([...pipeline.processors, ...(pipeline.on_failure ?? [])])) {
        const fileName = databaseFileName(typeof processor.database_file === "string" ? processor.database_file : "GeoLite2-City.mmdb");
        pipelineFiles.add(fileName);
        if (boolSetting(processor.download_database_on_pipeline_creation, true)) {
          creationFiles.add(fileName);
        }
      }
    }
    this.#pipelineFiles = pipelineFiles;
    this.#creationFiles = creationFiles;
    for (const fileName of this.#manualRequests) if (!pipelineFiles.has(fileName)) this.#manualRequests.delete(fileName);
    for (const fileName of creationFiles) {
      if (!this.#databases.databaseType(fileName) && !this.#isConfiguredFile(fileName)) this.#requestedFiles.add(fileName);
    }
    this.#reconcile();
    if (this.#started && this.#settings.enabled && this.#requestedFiles.size > 0) this.#requestRun();
  }

  setSecureSettings(settings: ReadonlyMap<string, Buffer>): void {
    for (const value of this.#secureSettings.values()) value.fill(0);
    this.#secureSettings.clear();
    for (const [name, value] of settings) this.#secureSettings.set(name, Buffer.from(value));
    if (this.#started && this.#settings.enabled && this.#configurations.length > 0) this.#requestRun();
  }

  requestDatabase(fileName: string): void {
    if (this.#closed || !this.#settings.enabled) return;
    try {
      const normalized = databaseFileName(fileName);
      if (this.#databases.databaseType(normalized)) return;
      if (!this.#isConfiguredFile(normalized)) {
        this.#manualRequests.add(normalized);
        this.#requestedFiles.add(normalized);
      }
      this.#reconcile();
      this.#requestRun();
    } catch {
      // Invalid processor database names are rejected by the processor before they reach the downloader.
    }
  }

  start(): void {
    if (this.#closed || this.#started) return;
    this.#started = true;
    if (!this.#settings.enabled) return;
    if (this.#settings.eager) for (const fileName of DEFAULT_DATABASES) this.#requestedFiles.add(fileName);
    for (const fileName of this.#creationFiles) {
      if (!this.#databases.databaseType(fileName) && !this.#isConfiguredFile(fileName)) this.#requestedFiles.add(fileName);
    }
    this.#reconcile();
    if (this.#configurations.length > 0 || this.#requestedFiles.size > 0) this.#requestRun();
  }

  stats(): GeoIpDownloaderStats {
    return { ...this.#stats, databases_count: this.#databases.downloadedDatabaseFiles().length };
  }

  filesInTemp(): string[] {
    return [...this.#filesInTemp].sort((left, right) => left.localeCompare(right));
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#timer) clearInterval(this.#timer);
    this.#timer = undefined;
    for (const secret of this.#secureSettings.values()) secret.fill(0);
    this.#secureSettings.clear();
    await this.#running;
  }

  #geoIpProcessors(processors: Array<Record<string, unknown>>): Array<Record<string, unknown>> {
    return processors.flatMap((processor) => {
      const type = Object.keys(processor).find((name) => name === "geoip" || name === "ip_location");
      const config = type ? objectRecord(processor[type]) : undefined;
      const failure = Array.isArray(processor.on_failure)
        ? this.#geoIpProcessors(processor.on_failure.flatMap((entry) => objectRecord(entry) ? [objectRecord(entry)!] : []))
        : [];
      return [...(config ? [config] : []), ...failure];
    });
  }

  #hasConsumers(): boolean {
    return Object.values(this.#pipelines).some((pipeline) => {
      return this.#geoIpProcessors([...pipeline.processors, ...(pipeline.on_failure ?? [])]).length > 0;
    });
  }

  #reconcile(): void {
    if (this.#closed || !this.#started || !this.#settings.enabled) {
      if (this.#timer) clearInterval(this.#timer);
      this.#timer = undefined;
      return;
    }
    const shouldPoll = this.#settings.eager || this.#hasConsumers() || this.#configurations.length > 0
      || this.#databases.downloadedDatabaseFiles().length > 0;
    if (!shouldPoll) {
      if (this.#timer) clearInterval(this.#timer);
      this.#timer = undefined;
      return;
    }
    if (this.#timer) clearInterval(this.#timer);
    this.#timer = setInterval(() => {
      if (this.#settings.eager) for (const fileName of DEFAULT_DATABASES) this.#requestedFiles.add(fileName);
      for (const fileName of this.#creationFiles) {
        if (!this.#isConfiguredFile(fileName)) this.#requestedFiles.add(fileName);
      }
      if (this.#hasConsumers()) for (const fileName of this.#manualRequests) this.#requestedFiles.add(fileName);
      this.#requestRun();
    }, this.#settings.pollIntervalMillis);
    this.#timer.unref();
    if (this.#settings.eager) for (const fileName of DEFAULT_DATABASES) this.#requestedFiles.add(fileName);
  }

  #requestRun(): void {
    if (this.#closed || !this.#started || !this.#settings.enabled) return;
    if (this.#running) {
      this.#runAgain = true;
      return;
    }
    this.#running = this.#run().catch(() => {
      this.#stats.failed_downloads += 1;
    }).finally(() => {
      this.#running = undefined;
      if (this.#runAgain && !this.#closed) {
        this.#runAgain = false;
        this.#requestRun();
      }
    });
  }

  async #run(): Promise<void> {
    await mkdir(this.#directory, { recursive: true });
    await this.#expireDatabases();
    const pending = [...this.#requestedFiles];
    this.#requestedFiles.clear();
    if (pending.length > 0) await this.#downloadElasticDatabases(pending);
    for (const configuration of this.#configurations) await this.#downloadConfiguredDatabase(configuration);
  }

  #isConfiguredFile(fileName: string): boolean {
    return this.#configurations.some((configuration) => {
      const provider = configuration.provider;
      return ("maxmind" in provider || "ipinfo" in provider) && `${configuration.name}.mmdb` === fileName;
    });
  }

  async #downloadElasticDatabases(requestedFiles: string[]): Promise<void> {
    try {
      const endpoint = new URL(this.#endpoint);
      endpoint.searchParams.set("elastic_geoip_service_tos", "agree");
      const response = await this.#request(endpoint);
      const overview: unknown = JSON.parse(response.toString("utf8"));
      if (!Array.isArray(overview)) throw new Error("GeoIP database overview must be a JSON array");
      const wanted = new Set(requestedFiles);
      const found = new Set<string>();
      for (const entry of overview) {
        const database = objectRecord(entry);
        if (!database || typeof database.name !== "string" || !database.name.endsWith(".tgz")) continue;
        const fileName = databaseFileName(database.name.replace(/\.tgz$/u, ""));
        if (!wanted.has(fileName)) continue;
        found.add(fileName);
        if (typeof database.url !== "string" || typeof database.md5_hash !== "string" || !/^[a-f\d]{32}$/iu.test(database.md5_hash)) {
          throw new Error(`invalid GeoIP overview entry for [${fileName}]`);
        }
        const base = new URL("./", this.#endpoint);
        const url = /^https?:\/\//iu.test(database.url) ? new URL(database.url) : new URL(database.url, base);
        await this.#downloadAndInstall(fileName, url, database.md5_hash, "md5", true);
      }
      for (const fileName of wanted) {
        if (!found.has(fileName) && !this.#isConfiguredFile(fileName)) this.#stats.failed_downloads += 1;
      }
    } catch {
      this.#stats.failed_downloads += 1;
    }
  }

  async #downloadConfiguredDatabase(configuration: GeoIpDatabaseConfigurationRecord): Promise<void> {
    const provider = configuration.provider;
    if ("maxmind" in provider) {
      const licenseKey = this.#secureSettings.get("ingest.geoip.downloader.maxmind.license_key");
      if (!licenseKey || licenseKey.length === 0) return;
      const name = configuration.name;
      const fileName = databaseFileName(name);
      const base = process.env.ELASTICSEARCH_TS_MAXMIND_ENDPOINT ?? "https://download.maxmind.com/geoip/databases";
      const endpoint = new URL(`${encodeURIComponent(name)}/download`, base.endsWith("/") ? base : `${base}/`);
      const checksumUrl = new URL(endpoint);
      checksumUrl.searchParams.set("suffix", "tar.gz.sha256");
      try {
        const auth = basicAuthorization(provider.maxmind.account_id, licenseKey);
        const checksumText = (await this.#request(checksumUrl, auth)).toString("utf8").trim();
        const checksum = /^(?<hash>[a-f\d]{64})\s{2}.+$/iu.exec(checksumText)?.groups?.hash;
        if (!checksum) throw new Error(`invalid MaxMind checksum response for [${name}]`);
        const downloadUrl = new URL(endpoint);
        downloadUrl.searchParams.set("suffix", "tar.gz");
        await this.#downloadAndInstall(fileName, downloadUrl, checksum, "sha256", true, auth);
      } catch {
        this.#stats.failed_downloads += 1;
      }
      return;
    }
    if ("ipinfo" in provider) {
      const token = this.#secureSettings.get("ingest.ip_location.downloader.ipinfo.token");
      if (!token || token.length === 0) return;
      const name = configuration.name;
      const fileName = databaseFileName(name);
      const freeNames = new Set(["asn", "country", "country_asn"]);
      const remoteName = freeNames.has(name) ? `free/${name}` : name;
      const base = process.env.ELASTICSEARCH_TS_IPINFO_ENDPOINT ?? "https://ipinfo.io/data";
      const auth = basicAuthorization(token.toString("utf8"), Buffer.alloc(0));
      try {
        const checksumUrl = new URL(`${remoteName}.mmdb/checksums`, base.endsWith("/") ? base : `${base}/`);
        const checksumBody: unknown = JSON.parse((await this.#request(checksumUrl, auth)).toString("utf8"));
        const checksum = objectRecord(objectRecord(checksumBody)?.checksums)?.md5;
        if (typeof checksum !== "string" || !/^[a-f\d]{32}$/iu.test(checksum)) {
          throw new Error(`invalid IPinfo checksum response for [${name}]`);
        }
        const downloadUrl = new URL(`${remoteName}.mmdb`, base.endsWith("/") ? base : `${base}/`);
        await this.#downloadAndInstall(fileName, downloadUrl, checksum, "md5", false, auth);
      } catch {
        this.#stats.failed_downloads += 1;
      }
    }
  }

  async #downloadAndInstall(
    fileName: string,
    url: URL,
    expectedChecksum: string,
    algorithm: "md5" | "sha256",
    compressed: boolean,
    authorization?: string,
  ): Promise<void> {
    const target = join(this.#directory, fileName);
    const started = Date.now();
    this.#filesInTemp.add(fileName);
    try {
      const bytes = await this.#request(url, authorization);
      const checksum = createHash(algorithm).update(bytes).digest("hex");
      if (checksum.toLowerCase() !== expectedChecksum.toLowerCase()) throw new Error(`checksum mismatch for [${fileName}]`);
      if (await this.#isCurrent(target, checksum, algorithm)) {
        await this.#writeChecksum(target, checksum, algorithm);
        this.#stats.skipped_updates += 1;
        return;
      }
      const database = compressed ? extractMmdbFromTgz(bytes) : bytes;
      const temporary = join(this.#directory, `.${fileName}.${randomUUID()}.tmp`);
      try {
        await writeFile(temporary, database, { mode: 0o600, flag: "wx" });
        await openMaxmind(temporary);
        await rename(temporary, target);
      } finally {
        await rm(temporary, { force: true }).catch(() => undefined);
      }
      await this.#writeChecksum(target, checksum, algorithm);
      await this.#databases.reloadDownloadedDatabase(fileName);
      this.#stats.successful_downloads += 1;
      this.#stats.total_download_time += Date.now() - started;
      this.#stats.databases_count = this.#databases.downloadedDatabaseFiles().length;
    } catch {
      this.#stats.failed_downloads += 1;
    } finally {
      this.#filesInTemp.delete(fileName);
    }
  }

  async #isCurrent(path: string, checksum: string, algorithm: "md5" | "sha256"): Promise<boolean> {
    try {
      const [current, signature] = await Promise.all([readFile(path), readFile(`${path}.checksum`, "utf8")]);
      const recordedChecksum = signature.trim().split(":").slice(0, 2).join(":");
      return current.length > 0 && recordedChecksum === `${algorithm}:${checksum.toLowerCase()}`;
    } catch {
      return false;
    }
  }

  async #writeChecksum(path: string, checksum: string, algorithm: "md5" | "sha256"): Promise<void> {
    const checksumPath = `${path}.checksum`;
    const temporary = `${checksumPath}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporary, `${algorithm}:${checksum.toLowerCase()}:${Date.now()}\n`, { mode: 0o600, flag: "wx" });
      await rename(temporary, checksumPath);
    } finally {
      await rm(temporary, { force: true }).catch(() => undefined);
    }
  }

  async #expireDatabases(): Promise<void> {
    let files: string[];
    try {
      files = await readdir(this.#directory);
    } catch {
      return;
    }
    let expired = 0;
    for (const fileName of files.filter((name) => name.endsWith(".mmdb"))) {
      const path = join(this.#directory, fileName);
      let lastCheck: number;
      try {
        const signature = (await readFile(`${path}.checksum`, "utf8")).trim();
        const timestamp = Number(signature.split(":")[2]);
        lastCheck = Number.isSafeInteger(timestamp) && timestamp >= 0 ? timestamp : (await stat(path)).mtimeMs;
      } catch {
        try {
          lastCheck = (await stat(path)).mtimeMs;
        } catch {
          continue;
        }
      }
      if (Date.now() - lastCheck <= DATABASE_VALIDITY_MILLIS) continue;
      await rm(path, { force: true }).catch(() => undefined);
      await rm(`${path}.checksum`, { force: true }).catch(() => undefined);
      await this.#databases.removeDownloadedDatabase(fileName);
      expired += 1;
    }
    this.#stats.expired_databases = expired;
    this.#stats.databases_count = this.#databases.downloadedDatabaseFiles().length;
  }

  async #clearDownloadedFiles(): Promise<void> {
    let files: string[];
    try {
      files = await readdir(this.#directory);
    } catch {
      return;
    }
    for (const fileName of files.filter((name) => name.endsWith(".mmdb"))) {
      await rm(join(this.#directory, fileName), { force: true }).catch(() => undefined);
      await rm(join(this.#directory, `${fileName}.checksum`), { force: true }).catch(() => undefined);
      await this.#databases.removeDownloadedDatabase(fileName);
    }
    this.#stats.databases_count = 0;
  }

  async #request(url: URL, authorization?: string): Promise<Buffer> {
    let current = new URL(url);
    let currentAuthorization = authorization;
    for (let redirect = 0; redirect <= 4; redirect += 1) {
      const response = await safeHttpRequest(current, {
        ...(currentAuthorization ? { headers: { authorization: currentAuthorization } } : {}),
        signal: AbortSignal.timeout(120_000),
      });
      if (response.status >= 300 && response.status < 400) {
        const location = response.headers.get("location");
        await response.body?.cancel();
        if (!location || redirect === 4) throw new Error(`too many redirects while downloading [${url}]`);
        const next = new URL(location, current);
        if (current.protocol === "https:" && next.protocol !== "https:") {
          throw new Error(`refusing insecure redirect while downloading [${url}]`);
        }
        if (next.origin !== url.origin) currentAuthorization = undefined;
        current = next;
        continue;
      }
      if (!response.ok) {
        await response.body?.cancel();
        throw new Error(`GeoIP endpoint returned HTTP ${response.status}`);
      }
      return responseBytes(response);
    }
    throw new Error(`too many redirects while downloading [${url}]`);
  }
}
