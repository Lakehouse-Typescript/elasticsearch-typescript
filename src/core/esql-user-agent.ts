import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";
import {
  esqlUserAgentDefaultDeviceTypeRegexes,
  esqlUserAgentDefaultRegexes,
} from "./esql-user-agent-default-rules.js";

export const esqlUserAgentDefaultParserName = "_default_";

export const esqlUserAgentOutputFieldDefinitions = [
  { name: "name", type: "keyword" },
  { name: "version", type: "keyword" },
  { name: "os.name", type: "keyword" },
  { name: "os.version", type: "keyword" },
  { name: "os.full", type: "keyword" },
  { name: "device.name", type: "keyword" },
  { name: "device.type", type: "keyword" },
] as const;

export type EsqlUserAgentFieldName = (typeof esqlUserAgentOutputFieldDefinitions)[number]["name"];
export type EsqlUserAgentDetails = Record<EsqlUserAgentFieldName, string | null>;

interface UserAgentSubpattern {
  regex: RegExp;
  nameReplacement: string | null;
  versionReplacements: [string | null, string | null, string | null, string | null];
}

interface DeviceTypeSubpattern {
  regex: RegExp;
  replacement: string | null;
}

interface UserAgentParserConfiguration {
  userAgentPatterns: UserAgentSubpattern[];
  osPatterns: UserAgentSubpattern[];
  devicePatterns: UserAgentSubpattern[];
  deviceTypePatterns: Record<"os_parsers" | "browser_parsers" | "device_parsers" | "agent_string_parsers", DeviceTypeSubpattern[]>;
}

export interface EsqlUserAgentParser {
  parseUserAgentInfo(agentString: string, extractDeviceType: boolean): EsqlUserAgentDetails;
}

interface RegexMatch {
  name: string;
  version: string | null;
}

const deviceTypeKeys = ["os_parsers", "browser_parsers", "device_parsers", "agent_string_parsers"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseYamlRecord(source: string, name: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = parseYaml(source);
  } catch (error) {
    throw new Error(`invalid YAML in user-agent regex file [${name}]`, { cause: error });
  }
  if (!isRecord(value)) throw new Error(`user-agent regex file [${name}] must contain a YAML object`);
  return value;
}

function stringValue(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function regexRules(config: Record<string, unknown>, key: string, nameKey: string, versionKeys: Array<string | null>): UserAgentSubpattern[] {
  const rawRules = config[key];
  if (rawRules === undefined) return [];
  if (!Array.isArray(rawRules)) throw new Error(`user-agent regex section [${key}] must be an array`);

  return rawRules.map((rawRule, index) => {
    if (!isRecord(rawRule)) throw new Error(`user-agent regex [${key}][${index}] must be an object`);
    const regex = stringValue(rawRule.regex);
    if (regex === null) throw new Error(`user-agent regex [${key}][${index}] requires a string [regex]`);
    let compiled: RegExp;
    try {
      compiled = new RegExp(regex, rawRule.regex_flag === "i" ? "i" : "");
    } catch (error) {
      throw new Error(`invalid regular expression in [${key}][${index}]`, { cause: error });
    }
    const replacements = versionKeys.map((versionKey) => versionKey === null ? null : stringValue(rawRule[versionKey])) as [
      string | null,
      string | null,
      string | null,
      string | null,
    ];
    return {
      regex: compiled,
      nameReplacement: stringValue(rawRule[nameKey]),
      versionReplacements: replacements,
    };
  });
}

function deviceTypeRules(config: Record<string, unknown>): UserAgentParserConfiguration["deviceTypePatterns"] {
  const result = Object.create(null) as UserAgentParserConfiguration["deviceTypePatterns"];
  for (const key of deviceTypeKeys) {
    const rawRules = config[key];
    if (!Array.isArray(rawRules)) throw new Error(`device-type regex section [${key}] must be an array`);
    result[key] = rawRules.map((rawRule, index) => {
      if (!isRecord(rawRule)) throw new Error(`device-type regex [${key}][${index}] must be an object`);
      const regex = stringValue(rawRule.regex);
      if (regex === null) throw new Error(`device-type regex [${key}][${index}] requires a string [regex]`);
      try {
        return { regex: new RegExp(regex), replacement: stringValue(rawRule.replacement) };
      } catch (error) {
        throw new Error(`invalid regular expression in device-type section [${key}][${index}]`, { cause: error });
      }
    });
  }
  return result;
}

function compileUserAgentParser(regexYaml: string, deviceTypeYaml: string, parserName: string): EsqlUserAgentParser {
  const regexConfig = parseYamlRecord(regexYaml, parserName);
  const deviceTypeConfig = parseYamlRecord(deviceTypeYaml, "device_type_regexes.yml");
  const configuration: UserAgentParserConfiguration = {
    userAgentPatterns: regexRules(regexConfig, "user_agent_parsers", "family_replacement", [
      "v1_replacement", "v2_replacement", "v3_replacement", "v4_replacement",
    ]),
    osPatterns: regexRules(regexConfig, "os_parsers", "os_replacement", [
      "os_v1_replacement", "os_v2_replacement", "os_v3_replacement", "os_v4_replacement",
    ]),
    devicePatterns: regexRules(regexConfig, "device_parsers", "device_replacement", [null, null, null, null]),
    deviceTypePatterns: deviceTypeRules(deviceTypeConfig),
  };
  if (configuration.userAgentPatterns.length + configuration.osPatterns.length + configuration.devicePatterns.length === 0) {
    throw new Error(`user-agent regex file [${parserName}] must define at least one parser`);
  }

  return {
    parseUserAgentInfo(agentString, extractDeviceType) {
      const userAgent = findMatch(configuration.userAgentPatterns, agentString);
      const os = findMatch(configuration.osPatterns, agentString);
      const device = findMatch(configuration.devicePatterns, agentString);
      const parsed = userAgent !== null || os !== null || device !== null;
      const details: EsqlUserAgentDetails = {
        name: userAgent?.name ?? null,
        version: userAgent?.version ?? null,
        "os.name": os?.name ?? null,
        "os.version": os?.version ?? null,
        "os.full": os?.version === null || os === null ? null : `${os.name} ${os.version}`,
        "device.name": device?.name ?? null,
        "device.type": extractDeviceType && parsed
          ? findDeviceType(configuration.deviceTypePatterns, agentString, userAgent, os, device)
          : null,
      };
      return details;
    },
  };
}

function replacementValue(template: string | null, match: RegExpExecArray, defaultGroup: number): string | null {
  if (template !== null) return template;
  return match.length > defaultGroup ? match[defaultGroup] ?? null : null;
}

function nameReplacementValue(template: string | null, match: RegExpExecArray): string | null {
  if (template === null) return match.length > 1 ? match[1] ?? null : null;
  if (template.includes("$1") && match.length > 1 && match[1] !== undefined && match[1] !== null) {
    return template.replace("$1", () => match[1]!);
  }
  return template;
}

function versionToString(major: string | null, minor: string | null, patch: string | null, build: string | null): string | null {
  if (major === null || major.length === 0) return null;
  let version = major;
  if (minor !== null && minor.length > 0) {
    version += `.${minor}`;
    if (patch !== null && patch.length > 0) {
      version += `.${patch}`;
      if (build !== null && build.length > 0) version += `.${build}`;
    }
  }
  return version;
}

function findMatch(patterns: UserAgentSubpattern[], input: string): RegexMatch | null {
  for (const pattern of patterns) {
    const match = pattern.regex.exec(input);
    if (match === null) continue;
    const name = nameReplacementValue(pattern.nameReplacement, match);
    if (name === null) continue;
    const major = replacementValue(pattern.versionReplacements[0], match, 2);
    const minor = replacementValue(pattern.versionReplacements[1], match, 3);
    const patch = replacementValue(pattern.versionReplacements[2], match, 4);
    const build = replacementValue(pattern.versionReplacements[3], match, 5);
    return { name, version: versionToString(major, minor, patch, build) };
  }
  return null;
}

function findDeviceTypeMatch(patterns: DeviceTypeSubpattern[], input: string): string | null {
  for (const pattern of patterns) {
    const match = pattern.regex.exec(input);
    if (match === null) continue;
    const replacement = pattern.replacement;
    if (replacement === null) continue;
    if (replacement.includes("$1") && match.length > 1 && match[1] !== undefined && match[1] !== null) {
      return replacement.replace("$1", () => match[1]!);
    }
    return replacement;
  }
  return null;
}

function findDeviceType(
  patterns: UserAgentParserConfiguration["deviceTypePatterns"],
  input: string,
  userAgent: RegexMatch | null,
  os: RegexMatch | null,
  device: RegexMatch | null,
): string {
  const direct = findDeviceTypeMatch(patterns.agent_string_parsers, input);
  if (direct !== null) return direct;

  const found = [
    os === null ? null : findDeviceTypeMatch(patterns.os_parsers, os.name),
    userAgent === null ? null : findDeviceTypeMatch(patterns.browser_parsers, userAgent.name),
    device === null ? null : findDeviceTypeMatch(patterns.device_parsers, device.name),
  ].filter((value): value is string => value !== null);
  if (found.includes("Robot")) return "Robot";
  if (found.includes("Tablet")) return "Tablet";
  if (found.includes("Phone")) return "Phone";
  if (found.includes("Desktop")) return "Desktop";
  return "Other";
}

const defaultEsqlUserAgentParser = compileUserAgentParser(
  esqlUserAgentDefaultRegexes,
  esqlUserAgentDefaultDeviceTypeRegexes,
  esqlUserAgentDefaultParserName,
);

export async function loadEsqlUserAgentParsers(configPath: string): Promise<ReadonlyMap<string, EsqlUserAgentParser>> {
  const parsers = new Map<string, EsqlUserAgentParser>([[esqlUserAgentDefaultParserName, defaultEsqlUserAgentParser]]);
  for (const directoryName of ["user-agent", "ingest-user-agent"]) {
    const directory = join(configPath, directoryName);
    let entries;
    try {
      entries = await readdir(directory, { withFileTypes: true });
    } catch (error) {
      if (isRecord(error) && error.code === "ENOENT") continue;
      throw error;
    }
    for (const entry of entries) {
      if (!entry.isFile() || !entry.name.endsWith(".yml")) continue;
      const source = await readFile(join(directory, entry.name), "utf8");
      try {
        parsers.set(entry.name, compileUserAgentParser(source, esqlUserAgentDefaultDeviceTypeRegexes, entry.name));
      } catch (error) {
        throw new Error(`unable to load user-agent regex file [${entry.name}] from [${directory}]`, { cause: error });
      }
    }
  }
  return parsers;
}

export function esqlUserAgentOutputFields(properties: string[], extractDeviceType: boolean): Array<{
  name: EsqlUserAgentFieldName;
  type: "keyword";
}> {
  const fields = new Map<EsqlUserAgentFieldName, "keyword">();
  for (const property of properties) {
    if (property === "name") fields.set("name", "keyword");
    else if (property === "version") fields.set("version", "keyword");
    else if (property === "os") {
      fields.set("os.name", "keyword");
      fields.set("os.version", "keyword");
      fields.set("os.full", "keyword");
    } else if (property === "device") {
      fields.set("device.name", "keyword");
      if (extractDeviceType) fields.set("device.type", "keyword");
    }
  }
  return [...fields].map(([name, type]) => ({ name, type }));
}
