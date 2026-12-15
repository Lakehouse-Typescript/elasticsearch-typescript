import { badRequest } from "./errors.js";
import { compileSafeRegex } from "./safe-regex.js";

export interface GrokCapture {
  name: string;
  group?: string;
  type?: string;
  skip?: boolean;
  append?: boolean;
}

export interface CompiledGrokPattern {
  expression: RegExp;
  captures: GrokCapture[];
}

export const GROK_PATTERNS: Record<string, string> = {
  WORD: "[A-Za-z0-9_]+",
  NOTSPACE: "\\S+",
  SPACE: "\\s+",
  DATA: "[\\s\\S]*?",
  GREEDYDATA: "[\\s\\S]*",
  INT: "[+-]?[0-9]+",
  BASE10NUM: "[+-]?(?:(?:[0-9]+(?:\\.[0-9]*)?)|(?:\\.[0-9]+))(?:[eE][+-]?[0-9]+)?",
  NUMBER: "%{BASE10NUM}",
  POSINT: "[0-9]+",
  POSFLOAT: "(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)",
  NEGINT: "-[0-9]+",
  NONNEGINT: "[0-9]+",
  BASE16NUM: "[+-]?(?:0[xX])?[0-9A-Fa-f]+",
  BASE16FLOAT: "[+-]?(?:0[xX])?(?:[0-9A-Fa-f]+(?:\\.[0-9A-Fa-f]*)?|\\.[0-9A-Fa-f]+)",
  LOGLEVEL: "(?:TRACE|DEBUG|INFO|WARN(?:ING)?|ERROR|FATAL)",
  USERNAME: "[A-Za-z0-9._-]+",
  USER: "%{USERNAME}",
  HOSTNAME: "[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?",
  IPV4: "(?:(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])",
  IPV6: "(?:[0-9A-Fa-f]{1,4}:){1,7}[0-9A-Fa-f]{0,4}",
  IP: "(?:%{IPV4}|%{IPV6})",
  IPORHOST: "(?:%{IP}|%{HOSTNAME})",
  HOSTPORT: "%{IPORHOST}:%{POSINT}",
  MAC: "(?:[A-Fa-f0-9]{2}[:-]){5}[A-Fa-f0-9]{2}",
  UUID: "[A-Fa-f0-9]{8}-(?:[A-Fa-f0-9]{4}-){3}[A-Fa-f0-9]{12}",
  EMAILLOCALPART: "[A-Za-z][A-Za-z0-9_.+-]*",
  EMAILADDRESS: "%{EMAILLOCALPART}@%{HOSTNAME}",
  MONTH: "(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)",
  MONTHNUM: "(?:0?[1-9]|1[0-2])",
  MONTHDAY: "(?:0?[1-9]|[12][0-9]|3[01])",
  DAY: "(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)(?:day)?",
  YEAR: "[0-9]{4}",
  HOUR: "(?:2[0-3]|[01]?[0-9])",
  MINUTE: "[0-5]?[0-9]",
  SECOND: "(?:[0-5]?[0-9](?:\\.[0-9]+)?)",
  TIME: "%{HOUR}:%{MINUTE}(?::%{SECOND})?",
  DATE_US: "%{MONTHNUM}[/-]%{MONTHDAY}[/-]%{YEAR}",
  DATE_EU: "%{MONTHDAY}[./-]%{MONTHNUM}[./-]%{YEAR}",
  DATE: "(?:%{DATE_US}|%{DATE_EU})",
  TIMESTAMP_ISO8601: "[0-9]{4}-[0-9]{2}-[0-9]{2}[T ](?:2[0-3]|[01][0-9]):[0-5][0-9]:[0-5][0-9](?:\\.[0-9]+)?(?:Z|[+-][0-9]{2}:?[0-9]{2})?",
  HTTPDATE: "%{MONTHDAY}/%{MONTH}/%{YEAR}:%{TIME} [+-][0-9]{4}",
  DATESTAMP: "%{DATE}[- ]%{TIME}",
  SYSLOGTIMESTAMP: "%{MONTH} +%{MONTHDAY} %{TIME}",
  HTTPVER: "[0-9]+\\.[0-9]+",
  URIPROTO: "[A-Za-z][A-Za-z0-9+.-]*",
  URIPATH: "(?:/[A-Za-z0-9._~!$&'()*+,;=:@%-]*)*",
  URIPARAM: "\\?[A-Za-z0-9._~!$&'()*+,;=:@%/?-]*",
  URIPATHPARAM: "%{URIPATH}(?:%{URIPARAM})?",
  URI: "%{URIPROTO}://[^\\s]+",
  URIHOST: "%{IPORHOST}(?::%{POSINT})?",
  PATH: "(?:/[A-Za-z0-9._~!$&'()*+,;=:@%-]*)+",
  QS: "(?:\"(?:[^\"\\\\]|\\\\.)*\"|'(?:[^'\\\\]|\\\\.)*')",
  QUOTEDSTRING: "(?:\"(?:[^\"\\\\]|\\\\.)*\"|'(?:[^'\\\\]|\\\\.)*')",
  SYSLOGBASE: "%{SYSLOGTIMESTAMP:timestamp} (?:<%{NONNEGINT:facility}.%{NONNEGINT:priority}>)?%{IPORHOST:logsource} %{WORD:program}(?:\\[%{POSINT:pid}\\])?:",
  COMMONAPACHELOG: "%{IPORHOST:clientip} %{USER:ident} %{USER:auth} \\[%{HTTPDATE:timestamp}\\] \"%{WORD:verb} %{URIPATHPARAM:request} HTTP/%{HTTPVER:httpversion}\" %{INT:response} (?:%{INT:bytes}|-)",
  COMBINEDAPACHELOG: "%{COMMONAPACHELOG} \"%{DATA:referrer}\" \"%{DATA:agent}\"",
};

export function compileGrokPattern(
  pattern: string,
  options: { patternDefinitions?: Record<string, string>; anchored?: boolean; indices?: boolean; errorLabel?: string } = {},
): CompiledGrokPattern {
  const captures: GrokCapture[] = [];
  const definitions = Object.fromEntries(
    [...Object.entries(GROK_PATTERNS), ...Object.entries(options.patternDefinitions ?? {})]
      .map(([name, definition]) => [name.toUpperCase(), definition]),
  );
  const label = options.errorLabel ? `${options.errorLabel} GROK` : "Grok";
  let expansionWork = 0;
  const expand = (text: string, stack: string[] = []): string => {
    expansionWork += text.length + 1;
    if (stack.length > 32 || expansionWork > 65_536) throw badRequest(`${label} pattern expansion exceeds the limit`);
    const marker = /%\{([A-Za-z0-9_]+)(?::([A-Za-z0-9_.$@-]+))?(?::([A-Za-z0-9_-]+))?\}/g;
    let source = "";
    let position = 0;
    for (let match = marker.exec(text); match; match = marker.exec(text)) {
      source += text.slice(position, match.index);
      const name = match[1]!.toUpperCase();
      const definition = Object.hasOwn(definitions, name) ? definitions[name] : undefined;
      if (definition === undefined) throw badRequest(`${label} pattern [${match[1]}] is not supported`);
      if (stack.includes(name)) throw badRequest(`${label} pattern [${name}] contains a recursive definition`);
      const expanded = expand(definition, [...stack, name]);
      const field = match[2];
      const type = match[3]?.toLowerCase();
      if (field) {
        if (captures.length >= 256) throw badRequest(`${label} pattern has too many captures`);
        const group = `grok_${captures.length}`;
        captures.push({ name: field, group, ...(type ? { type } : {}) });
        source += `(?<${group}>${expanded})`;
      } else {
        source += `(?:${expanded})`;
      }
      position = match.index + match[0].length;
    }
    source += text.slice(position);
    if (source.includes("%{")) throw badRequest(`${label} pattern contains an invalid expression`);
    return source;
  };

  const body = expand(pattern);
  return {
    expression: compileSafeRegex(options.anchored === false ? body : `^(?:${body})$`, options.indices ? "du" : "u", `${label} pattern`),
    captures,
  };
}

export function extractGrokFields(
  patterns: string[],
  text: string,
  patternDefinitions: Record<string, string> = {},
): Record<string, unknown> | undefined {
  for (const pattern of patterns) {
    const compiled = compileGrokPattern(pattern, { patternDefinitions, anchored: false });
    const match = compiled.expression.exec(text);
    if (!match) continue;
    const fields: Record<string, unknown> = {};
    for (const capture of compiled.captures) {
      const value = capture.group ? match.groups?.[capture.group] : undefined;
      if (value === undefined) continue;
      if (!capture.type || capture.type === "string") {
        fields[capture.name] = value;
      } else if (["int", "integer", "long", "short", "byte", "unsigned_long", "float", "double"].includes(capture.type)) {
        const number = Number(value);
        if (!Number.isFinite(number)) throw badRequest(`captured value [${value}] cannot be converted to [${capture.type}]`);
        if (["int", "integer", "long", "short", "byte", "unsigned_long"].includes(capture.type) && !Number.isInteger(number)) {
          throw badRequest(`captured value [${value}] cannot be converted to [${capture.type}]`);
        }
        fields[capture.name] = number;
      } else if (capture.type === "boolean") {
        if (value !== "true" && value !== "false") throw badRequest(`captured value [${value}] cannot be converted to [boolean]`);
        fields[capture.name] = value === "true";
      } else {
        throw badRequest(`Grok capture type [${capture.type}] is not supported`);
      }
    }
    return fields;
  }
  return undefined;
}

export function matchGrokPattern(
  pattern: string,
  text: string,
  patternDefinitions: Record<string, string> = {},
): { fields: Record<string, Array<{ match: string; offset: number; length: number }>> } | undefined {
  const compiled = compileGrokPattern(pattern, { patternDefinitions, anchored: false, indices: true });
  const match = compiled.expression.exec(text);
  if (!match) return undefined;
  const fields: Record<string, Array<{ match: string; offset: number; length: number }>> = {};
  for (const capture of compiled.captures) {
    const value = capture.group ? match.groups?.[capture.group] : undefined;
    const span = capture.group ? match.indices?.groups?.[capture.group] : undefined;
    if (value === undefined || !span) continue;
    (fields[capture.name] ??= []).push({ match: value, offset: span[0], length: span[1] - span[0] });
  }
  return { fields };
}
