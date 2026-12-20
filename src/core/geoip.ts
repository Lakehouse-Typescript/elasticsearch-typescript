import { watch, type FSWatcher } from "node:fs";
import { mkdir, readdir } from "node:fs/promises";
import { basename, join } from "node:path";
import { performance } from "node:perf_hooks";
import { open as openMaxmind, validate as isValidIpAddress, type Reader, type Response } from "maxmind";

const CITY_DEFAULTS = ["country_iso_code", "country_name", "continent_name", "region_iso_code", "region_name", "city_name", "location"];
const COUNTRY_DEFAULTS = ["continent_name", "country_name", "country_iso_code"];
const CITY_PROPERTIES = [
  "ip", "country_in_european_union", "country_iso_code", "continent_code", "country_name", "continent_name",
  "region_iso_code", "region_name", "city_name", "timezone", "location", "postal_code", "accuracy_radius",
  "registered_country_in_european_union", "registered_country_iso_code", "registered_country_name",
];
const COUNTRY_PROPERTIES = [
  "ip", "continent_code", "continent_name", "country_name", "country_in_european_union", "country_iso_code",
  "registered_country_in_european_union", "registered_country_iso_code", "registered_country_name",
];
const ASN_PROPERTIES = ["ip", "asn", "organization_name", "network"];
const ANONYMOUS_PROPERTIES = ["ip", "hosting_provider", "tor_exit_node", "anonymous_vpn", "anonymous", "public_proxy", "residential_proxy"];
const ISP_PROPERTIES = ["ip", "asn", "organization_name", "network", "isp", "isp_organization_name", "mobile_country_code", "mobile_network_code"];
const ENTERPRISE_PROPERTIES = [
  ...new Set([
    ...CITY_PROPERTIES,
    "country_confidence", "city_confidence", "asn", "organization_name", "network", "hosting_provider", "tor_exit_node",
    "anonymous_vpn", "anonymous", "public_proxy", "residential_proxy", "domain", "isp", "isp_organization_name",
    "mobile_country_code", "mobile_network_code", "user_type", "connection_type", "postal_confidence",
  ]),
];
const IPINFO_PRIVACY_PROPERTIES = ["hosting", "proxy", "relay", "tor", "vpn", "service"];
const IPINFO_PLUS_PROPERTIES = [
  "ip", "city_name", "region_name", "region_iso_code", "country_name", "country_iso_code", "continent_name", "continent_code",
  "location", "timezone", "postal_code", "dma_code", "geoname_id", "accuracy_radius", "asn", "organization_name", "domain",
  "type", "isp", "mobile_country_code", "mobile_network_code", "asn_changed_date", "geo_changed_date", "anonymous", "anycast",
  "hosting", "mobile", "satellite", "proxy", "relay", "tor", "vpn", "service", "network",
];

export interface GeoIpLookup {
  databaseType: string;
  record: Record<string, unknown> | null;
}

export interface GeoIpCacheStats {
  count: number;
  hits: number;
  misses: number;
  evictions: number;
  hits_time_in_millis: number;
  misses_time_in_millis: number;
}

function recordObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function nested(value: unknown, ...path: string[]): unknown {
  let current = value;
  for (const part of path) current = recordObject(current)?.[part];
  return current;
}

function databaseKind(databaseType: string): string {
  const name = databaseType.toLowerCase();
  if (name.startsWith("ipinfo")) {
    if (name.includes("privacy")) return "ipinfo_privacy";
    if (name.includes("plus") || name.includes("standard_location") || name.includes("location")) return "ipinfo_plus";
    if (name.includes("country")) return "ipinfo_country";
    if (name.includes("asn")) return "ipinfo_asn";
    return "ipinfo_unknown";
  }
  if (name.includes("anonymous")) return "anonymous_ip";
  if (name.includes("connection")) return "connection_type";
  if (name.includes("domain")) return "domain";
  if (name.includes("isp")) return "isp";
  if (name.includes("enterprise")) return "enterprise";
  if (name.includes("asn")) return "asn";
  if (name.includes("country")) return "country";
  if (name.includes("city")) return "city";
  return "unknown";
}

function supportedProperties(kind: string): string[] {
  if (kind === "city") return CITY_PROPERTIES;
  if (kind === "country") return COUNTRY_PROPERTIES;
  if (kind === "asn") return ASN_PROPERTIES;
  if (kind === "anonymous_ip") return ANONYMOUS_PROPERTIES;
  if (kind === "connection_type") return ["ip", "connection_type"];
  if (kind === "domain") return ["ip", "domain"];
  if (kind === "isp") return ISP_PROPERTIES;
  if (kind === "enterprise") return ENTERPRISE_PROPERTIES;
  if (kind === "ipinfo_asn") return ["ip", "asn", "organization_name", "network", "domain", "country_iso_code", "type"];
  if (kind === "ipinfo_country") return ["ip", "continent_code", "continent_name", "country_name", "country_iso_code"];
  if (kind === "ipinfo_privacy") return IPINFO_PRIVACY_PROPERTIES;
  if (kind === "ipinfo_plus") return IPINFO_PLUS_PROPERTIES;
  return [];
}

function defaultProperties(kind: string): string[] {
  if (kind === "city" || kind === "enterprise" || kind === "ipinfo_plus") return CITY_DEFAULTS;
  if (kind === "country" || kind === "ipinfo_country") return COUNTRY_DEFAULTS;
  if (kind === "asn" || kind === "ipinfo_asn") return ASN_PROPERTIES;
  if (kind === "anonymous_ip") return ["hosting_provider", "tor_exit_node", "anonymous_vpn", "anonymous", "public_proxy", "residential_proxy"];
  if (kind === "connection_type") return ["connection_type"];
  if (kind === "domain") return ["domain"];
  if (kind === "isp") return ISP_PROPERTIES;
  if (kind === "ipinfo_privacy") return IPINFO_PRIVACY_PROPERTIES;
  return [];
}

export type GeoIpOutputFieldType = "keyword" | "integer" | "long" | "boolean" | "geo_point";

const booleanProperties = new Set([
  "country_in_european_union", "registered_country_in_european_union", "hosting_provider", "tor_exit_node",
  "anonymous_vpn", "anonymous", "public_proxy", "residential_proxy", "hosting", "tor", "proxy", "relay",
  "vpn", "anycast", "mobile", "satellite",
]);
const integerProperties = new Set(["country_confidence", "city_confidence", "postal_confidence", "accuracy_radius"]);
const databasePropertyOrder = [
  "ip", "country_confidence", "country_in_european_union", "country_iso_code", "country_name", "continent_code",
  "continent_name", "region_iso_code", "region_name", "city_confidence", "city_name", "timezone", "location", "asn",
  "organization_name", "network", "hosting_provider", "tor_exit_node", "anonymous_vpn", "anonymous", "public_proxy",
  "residential_proxy", "domain", "isp", "isp_organization_name", "mobile_country_code", "mobile_network_code",
  "connection_type", "user_type", "type", "postal_code", "postal_confidence", "accuracy_radius", "hosting", "tor",
  "proxy", "relay", "vpn", "service", "registered_country_in_european_union", "registered_country_iso_code",
  "registered_country_name", "anycast", "mobile", "satellite", "dma_code", "geoname_id", "asn_changed_date", "geo_changed_date",
];

export function geoIpOutputFields(databaseType: string, requestedProperties?: string[]): Array<{
  name: string;
  type: GeoIpOutputFieldType;
}> {
  const kind = databaseKind(databaseType);
  if (kind === "unknown" || kind === "ipinfo_unknown") throw new Error(`unsupported database type [${databaseType}]`);
  const allowed = supportedProperties(kind);
  const properties = requestedProperties ?? defaultProperties(kind);
  const fields = new Map<string, GeoIpOutputFieldType>();
  for (const requested of properties) {
    const property = requested.toLowerCase();
    if (!allowed.includes(property)) {
      const validProperties = databasePropertyOrder.filter((candidate) => allowed.includes(candidate));
      throw new Error(`illegal property value [${requested}]. valid values are [${validProperties.map((candidate) => candidate.toUpperCase()).join(", ")}]`);
    }
    const type: GeoIpOutputFieldType = property === "location"
      ? "geo_point"
      : property === "asn"
        ? "long"
        : integerProperties.has(property)
          ? "integer"
          : booleanProperties.has(property)
            ? "boolean"
            : "keyword";
    fields.set(property, type);
  }
  return [...fields].map(([name, type]) => ({ name, type }));
}

function maxmindPropertyValues(record: Record<string, unknown>, ip: string): Record<string, unknown> {
  const traits = recordObject(record.traits) ?? {};
  const country = recordObject(record.country) ?? {};
  const continent = recordObject(record.continent) ?? {};
  const registeredCountry = recordObject(record.registered_country) ?? {};
  const city = recordObject(record.city) ?? {};
  const subdivisions = Array.isArray(record.subdivisions) ? recordObject(record.subdivisions[0]) ?? {} : {};
  const location = recordObject(record.location) ?? {};
  const postal = recordObject(record.postal) ?? {};
  const countryCode = country.iso_code;
  const subdivisionCode = subdivisions.iso_code;
  const locationValue = typeof location.latitude === "number" && typeof location.longitude === "number"
    ? { lat: location.latitude, lon: location.longitude }
    : undefined;
  const organization = traits.autonomous_system_organization ?? traits.organization;
  return {
    ip: traits.ip_address ?? ip,
    country_in_european_union: country.is_in_european_union,
    country_iso_code: countryCode,
    continent_code: continent.code,
    country_name: nested(country.names, "en"),
    continent_name: nested(continent.names, "en"),
    region_iso_code: typeof countryCode === "string" && typeof subdivisionCode === "string" ? `${countryCode}-${subdivisionCode}` : undefined,
    region_name: nested(subdivisions.names, "en"),
    city_name: nested(city.names, "en"),
    timezone: location.time_zone,
    location: locationValue,
    postal_code: postal.code,
    accuracy_radius: location.accuracy_radius,
    registered_country_in_european_union: registeredCountry.is_in_european_union,
    registered_country_iso_code: registeredCountry.iso_code,
    registered_country_name: nested(registeredCountry.names, "en"),
    country_confidence: country.confidence,
    city_confidence: city.confidence,
    asn: traits.autonomous_system_number,
    organization_name: organization,
    hosting_provider: traits.is_hosting_provider,
    tor_exit_node: traits.is_tor_exit_node,
    anonymous_vpn: traits.is_anonymous_vpn,
    anonymous: traits.is_anonymous ?? traits.is_anonymous_proxy,
    public_proxy: traits.is_public_proxy,
    residential_proxy: traits.is_residential_proxy,
    domain: traits.domain,
    isp: traits.isp,
    isp_organization_name: traits.organization,
    mobile_country_code: traits.mobile_country_code,
    mobile_network_code: traits.mobile_network_code,
    user_type: traits.user_type,
    connection_type: traits.connection_type,
    postal_confidence: postal.confidence,
  };
}

function ipinfoPropertyValues(record: Record<string, unknown>, ip: string): Record<string, unknown> {
  const asn = recordObject(record.asn) ?? {};
  const privacy = recordObject(record.privacy) ?? {};
  const locationText = typeof record.loc === "string" ? record.loc.split(",").map(Number) : [];
  const location = locationText.length === 2 && locationText.every(Number.isFinite)
    ? { lat: locationText[0], lon: locationText[1] }
    : undefined;
  return {
    ip: record.ip ?? ip,
    city_name: record.city,
    region_name: record.region,
    region_iso_code: record.region_code,
    country_name: record.country_name,
    country_iso_code: record.country,
    continent_name: record.continent,
    continent_code: record.continent_code,
    location,
    timezone: record.timezone,
    postal_code: record.postal,
    dma_code: record.dma_code,
    geoname_id: record.geoname_id,
    accuracy_radius: record.accuracy_radius,
    asn: asn.asn ?? record.asn,
    organization_name: asn.name ?? record.org,
    domain: asn.domain ?? record.domain,
    type: asn.type ?? record.type,
    isp: record.isp,
    mobile_country_code: record.mobile_country_code,
    mobile_network_code: record.mobile_network_code,
    asn_changed_date: record.asn_changed_date,
    geo_changed_date: record.geo_changed_date,
    anonymous: privacy.anonymous,
    anycast: privacy.anycast,
    hosting: privacy.hosting,
    mobile: privacy.mobile,
    satellite: privacy.satellite,
    proxy: privacy.proxy,
    relay: privacy.relay,
    tor: privacy.tor,
    vpn: privacy.vpn,
    service: privacy.service,
    network: asn.route ?? record.network,
  };
}

export function geoIpData(
  processorType: "geoip" | "ip_location",
  databaseType: string,
  record: Record<string, unknown>,
  ip: string,
  requestedProperties?: string[],
): Record<string, unknown> {
  const kind = databaseKind(databaseType);
  if (kind === "unknown" || kind === "ipinfo_unknown") throw new Error(`unsupported database type [${databaseType}]`);
  if (processorType === "geoip" && kind.startsWith("ipinfo_")) throw new Error(`unsupported database type [${databaseType}] for processor [geoip]`);
  const allowed = supportedProperties(kind);
  const properties = requestedProperties ?? defaultProperties(kind);
  const unsupported = properties.find((property) => !allowed.includes(property));
  if (unsupported !== undefined) throw new Error(`property [${unsupported}] is not supported for database type [${databaseType}]`);
  const values = kind.startsWith("ipinfo_") ? ipinfoPropertyValues(record, ip) : maxmindPropertyValues(record, ip);
  return Object.fromEntries(properties.flatMap((property) => {
    const value = values[property];
    return value === undefined || value === null ? [] : [[property, value]];
  }));
}

export class GeoIpDatabaseService {
  readonly #directory: string;
  readonly #downloadDirectory: string;
  readonly #configReaders = new Map<string, Reader<Response>>();
  readonly #downloadedReaders = new Map<string, Reader<Response>>();
  readonly #abortControllers = new Map<string, AbortController>();
  readonly #loadErrors = new Map<string, string>();
  readonly #cache = new Map<string, Record<string, unknown> | null>();
  readonly #refreshTimers = new Map<string, NodeJS.Timeout>();
  readonly #cacheLimit = 1_000;
  readonly #cacheTotals = { hits: 0, misses: 0, evictions: 0, hitsTime: 0, missesTime: 0 };
  readonly #directoryWatchers: FSWatcher[] = [];

  private constructor(directory: string, downloadDirectory: string) {
    this.#directory = directory;
    this.#downloadDirectory = downloadDirectory;
  }

  static async open(directory: string, downloadDirectory = directory): Promise<GeoIpDatabaseService> {
    const service = new GeoIpDatabaseService(directory, downloadDirectory);
    const directories: Array<{ path: string; source: "config" | "downloaded" }> = [
      { path: directory, source: "config" },
      ...(downloadDirectory === directory ? [] : [{ path: downloadDirectory, source: "downloaded" as const }]),
    ];
    for (const item of directories) {
      try {
        await mkdir(item.path, { recursive: true });
        await service.#reloadAll(item.path, item.source);
        service.#directoryWatchers.push(watch(item.path, (_event, filename) => {
          if (filename === null) {
            void service.#reloadAll(item.path, item.source);
            return;
          }
          service.#scheduleRefresh(filename.toString(), item.path, item.source);
        }));
      } catch {
        service.#directoryWatchers.pop()?.close();
      }
    }
    return service;
  }

  lookup(databaseFile: string, ip: string): GeoIpLookup | undefined {
    const configReader = this.#configReaders.get(databaseFile);
    const reader = configReader ?? this.#downloadedReaders.get(databaseFile);
    if (!reader) return undefined;
    if (!isValidIpAddress(ip)) throw new Error(`invalid IP address [${ip}]`);
    const key = `${configReader ? "config" : "downloaded"}\u0000${databaseFile}\u0000${ip}`;
    const start = performance.now();
    if (this.#cache.has(key)) {
      this.#cacheTotals.hits += 1;
      this.#cacheTotals.hitsTime += performance.now() - start;
      const record = this.#cache.get(key) ?? null;
      this.#cache.delete(key);
      this.#cache.set(key, record);
      return { databaseType: reader.metadata.databaseType, record };
    }
    this.#cacheTotals.misses += 1;
    const record = reader.get(ip) as unknown as Record<string, unknown> | null;
    this.#cacheTotals.missesTime += performance.now() - start;
    if (this.#cache.size >= this.#cacheLimit) {
      const oldest = this.#cache.keys().next().value;
      if (oldest !== undefined) {
        this.#cache.delete(oldest);
        this.#cacheTotals.evictions += 1;
      }
    }
    this.#cache.set(key, record);
    return { databaseType: reader.metadata.databaseType, record };
  }

  databaseFiles(): string[] {
    return [...this.#configReaders.keys()].sort((left, right) => left.localeCompare(right));
  }

  downloadedDatabaseFiles(): string[] {
    return [...this.#downloadedReaders.keys()].sort((left, right) => left.localeCompare(right));
  }

  databaseType(databaseFile: string): string | undefined {
    return (this.#configReaders.get(databaseFile) ?? this.#downloadedReaders.get(databaseFile))?.metadata.databaseType;
  }

  databaseDetails(): Array<{ fileName: string; databaseType: string; buildDateMillis: number }> {
    return [...this.#configReaders].map(([fileName, reader]) => ({
      fileName,
      databaseType: reader.metadata.databaseType,
      buildDateMillis: reader.metadata.buildEpoch?.getTime() ?? -1,
    }));
  }

  cacheStats(): GeoIpCacheStats {
    return {
      count: this.#cache.size,
      hits: this.#cacheTotals.hits,
      misses: this.#cacheTotals.misses,
      evictions: this.#cacheTotals.evictions,
      hits_time_in_millis: Math.round(this.#cacheTotals.hitsTime),
      misses_time_in_millis: Math.round(this.#cacheTotals.missesTime),
    };
  }

  loadErrors(): Record<string, string> {
    return Object.fromEntries(this.#loadErrors);
  }

  async close(): Promise<void> {
    for (const watcher of this.#directoryWatchers) watcher.close();
    for (const timer of this.#refreshTimers.values()) clearTimeout(timer);
    for (const controller of this.#abortControllers.values()) controller.abort();
    this.#refreshTimers.clear();
    this.#abortControllers.clear();
    this.#configReaders.clear();
    this.#downloadedReaders.clear();
    this.#cache.clear();
  }

  async reloadDownloadedDatabase(fileName: string): Promise<void> {
    await this.#refresh(fileName, this.#downloadDirectory, "downloaded");
  }

  async removeDownloadedDatabase(fileName: string): Promise<void> {
    this.#remove(fileName, "downloaded");
  }

  #readerMap(source: "config" | "downloaded"): Map<string, Reader<Response>> {
    return source === "config" ? this.#configReaders : this.#downloadedReaders;
  }

  #sourceKey(fileName: string, source: "config" | "downloaded"): string {
    return `${source}\u0000${fileName}`;
  }

  #scheduleRefresh(fileName: string, directory: string, source: "config" | "downloaded"): void {
    if (!fileName.endsWith(".mmdb") || basename(fileName) !== fileName) return;
    const sourceKey = this.#sourceKey(fileName, source);
    const existing = this.#refreshTimers.get(sourceKey);
    if (existing) clearTimeout(existing);
    const timer = setTimeout(() => {
      this.#refreshTimers.delete(sourceKey);
      void this.#refresh(fileName, directory, source);
    }, 200);
    timer.unref();
    this.#refreshTimers.set(sourceKey, timer);
  }

  async #reloadAll(directory: string, source: "config" | "downloaded"): Promise<void> {
    let files: string[];
    try {
      files = await readdir(directory);
    } catch {
      return;
    }
    const databaseFiles = files.filter((file) => file.endsWith(".mmdb") && basename(file) === file);
    await Promise.all(databaseFiles.map((file) => this.#refresh(file, directory, source)));
    for (const file of this.#readerMap(source).keys()) {
      if (!databaseFiles.includes(file)) this.#remove(file, source);
    }
  }

  async #refresh(fileName: string, directory: string, source: "config" | "downloaded"): Promise<void> {
    if (basename(fileName) !== fileName || !fileName.endsWith(".mmdb")) return;
    const path = join(directory, fileName);
    const sourceKey = this.#sourceKey(fileName, source);
    try {
      const controller = new AbortController();
      const reader = await openMaxmind(path, {
        cache: { max: this.#cacheLimit },
        watchForUpdates: true,
        watchForUpdatesNonPersistent: true,
        signal: controller.signal,
        watchForUpdatesHook: () => this.#clearFileCache(sourceKey),
        watchForUpdatesErrorHook: (error) => this.#loadErrors.set(sourceKey, error.message),
      });
      this.#abortControllers.get(sourceKey)?.abort();
      this.#abortControllers.set(sourceKey, controller);
      this.#readerMap(source).set(fileName, reader as Reader<Response>);
      this.#loadErrors.delete(sourceKey);
      this.#clearFileCache(sourceKey);
    } catch (error) {
      this.#loadErrors.set(sourceKey, error instanceof Error ? error.message : String(error));
      try {
        const currentFiles = await readdir(directory);
        if (!currentFiles.includes(fileName)) this.#remove(fileName, source);
      } catch {
        this.#remove(fileName, source);
      }
    }
  }

  #remove(fileName: string, source: "config" | "downloaded"): void {
    const sourceKey = this.#sourceKey(fileName, source);
    this.#abortControllers.get(sourceKey)?.abort();
    this.#abortControllers.delete(sourceKey);
    this.#readerMap(source).delete(fileName);
    this.#loadErrors.delete(sourceKey);
    this.#clearFileCache(sourceKey);
  }

  #clearFileCache(sourceKey: string): void {
    const prefix = `${sourceKey}\u0000`;
    for (const key of this.#cache.keys()) if (key.startsWith(prefix)) this.#cache.delete(key);
  }
}
