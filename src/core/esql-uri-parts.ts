import { isIP } from "node:net";

export const esqlUriPartFields = [
  { name: "domain", type: "keyword" },
  { name: "fragment", type: "keyword" },
  { name: "path", type: "keyword" },
  { name: "extension", type: "keyword" },
  { name: "port", type: "integer" },
  { name: "query", type: "keyword" },
  { name: "scheme", type: "keyword" },
  { name: "user_info", type: "keyword" },
  { name: "username", type: "keyword" },
  { name: "password", type: "keyword" },
] as const;

export type EsqlUriParts = Record<(typeof esqlUriPartFields)[number]["name"], string | number | null>;

function decodeUriComponent(value: string): string {
  if (/%(?![\da-f]{2})/i.test(value)) return value;
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function validDomain(value: string): boolean {
  if (value.startsWith("[") && value.endsWith("]")) return isIP(value.slice(1, -1)) === 6;
  if (isIP(value) !== 0) return true;
  return /^[a-z\d](?:[a-z\d.-]*[a-z\d])?\.?$/i.test(value) && !value.includes("..")
    && !/^\d+(?:\.\d+){3}$/.test(value);
}

function parseAuthority(authority: string): {
  domain: string | null;
  port: number | null;
  userInfo: string | null;
} {
  const userInfoSeparator = authority.lastIndexOf("@");
  const rawUserInfo = userInfoSeparator < 0 ? null : authority.slice(0, userInfoSeparator);
  const hostAndPort = userInfoSeparator < 0 ? authority : authority.slice(userInfoSeparator + 1);
  let rawDomain = hostAndPort;
  let port: number | null = null;

  if (hostAndPort.startsWith("[")) {
    const closingBracket = hostAndPort.indexOf("]");
    if (closingBracket < 0) return { domain: null, port: null, userInfo: rawUserInfo === null ? null : decodeUriComponent(rawUserInfo) };
    rawDomain = hostAndPort.slice(0, closingBracket + 1);
    const suffix = hostAndPort.slice(closingBracket + 1);
    if (suffix) {
      if (!suffix.startsWith(":")) return { domain: null, port: null, userInfo: rawUserInfo === null ? null : decodeUriComponent(rawUserInfo) };
      const portText = suffix.slice(1);
      if (portText) {
        if (!/^\d+$/.test(portText)) return { domain: null, port: null, userInfo: rawUserInfo === null ? null : decodeUriComponent(rawUserInfo) };
        const parsedPort = Number(portText);
        if (!Number.isSafeInteger(parsedPort) || parsedPort > 2_147_483_647) {
          return { domain: null, port: null, userInfo: rawUserInfo === null ? null : decodeUriComponent(rawUserInfo) };
        }
        port = parsedPort;
      }
    }
    if (isIP(rawDomain.slice(1, -1)) !== 6) rawDomain = "";
  } else {
    const firstColon = hostAndPort.indexOf(":");
    const lastColon = hostAndPort.lastIndexOf(":");
    if (firstColon >= 0) {
      if (firstColon !== lastColon) rawDomain = "";
      else {
        rawDomain = hostAndPort.slice(0, lastColon);
        const portText = hostAndPort.slice(lastColon + 1);
        if (portText) {
          if (!/^\d+$/.test(portText)) rawDomain = "";
          else {
            const parsedPort = Number(portText);
            if (!Number.isSafeInteger(parsedPort) || parsedPort > 2_147_483_647) rawDomain = "";
            else port = parsedPort;
          }
        }
      }
    }
  }

  return {
    domain: rawDomain && validDomain(rawDomain) ? rawDomain : null,
    port,
    userInfo: rawUserInfo === null ? null : decodeUriComponent(rawUserInfo),
  };
}

function invalidUri(value: string): never {
  throw new TypeError(`unable to parse URI [${value}]`);
}

export function parseEsqlUriParts(value: string): EsqlUriParts {
  if (typeof value !== "string") invalidUri(String(value));
  if (/[\u0000-\u001f\u007f<>"{}|\\^`]/.test(value)) invalidUri(value);

  const fragmentPosition = value.indexOf("#");
  const beforeFragment = fragmentPosition < 0 ? value : value.slice(0, fragmentPosition);
  const rawFragment = fragmentPosition < 0 ? null : value.slice(fragmentPosition + 1);
  const queryPosition = beforeFragment.indexOf("?");
  const beforeQuery = queryPosition < 0 ? beforeFragment : beforeFragment.slice(0, queryPosition);
  const rawQuery = queryPosition < 0 ? null : beforeFragment.slice(queryPosition + 1);
  const schemeMatch = beforeQuery.match(/^([a-z][a-z\d+.-]*):/i);
  const scheme = schemeMatch?.[1] ?? null;
  let remainder = schemeMatch ? beforeQuery.slice(schemeMatch[0].length) : beforeQuery;
  const hasAuthority = remainder.startsWith("//");
  let authority: string | null = null;
  let path: string | null;
  let domain: string | null = null;
  let port: number | null = null;
  let userInfo: string | null = null;

  if (value.includes(" ")) {
    const authorityValue = hasAuthority ? remainder.slice(2).split(/[/?#]/, 1)[0] ?? "" : "";
    if (!scheme || !hasAuthority || /\s/.test(authorityValue)) invalidUri(value);
  }

  if (hasAuthority) {
    remainder = remainder.slice(2);
    const authorityEnd = remainder.search(/[/?#]/);
    authority = authorityEnd < 0 ? remainder : remainder.slice(0, authorityEnd);
    remainder = authorityEnd < 0 ? "" : remainder.slice(authorityEnd);
    const parsedAuthority = parseAuthority(authority);
    domain = parsedAuthority.domain;
    port = parsedAuthority.port;
    userInfo = parsedAuthority.userInfo;
    path = decodeUriComponent(remainder);
  } else if (scheme && !remainder.startsWith("/")) {
    path = null;
  } else {
    path = decodeUriComponent(remainder);
  }

  const result: EsqlUriParts = {
    domain,
    fragment: rawFragment === null ? null : decodeUriComponent(rawFragment),
    path,
    extension: null,
    port,
    query: rawQuery === null ? null : decodeUriComponent(rawQuery),
    scheme,
    user_info: userInfo,
    username: null,
    password: null,
  };

  if (path !== null) {
    const lastSegmentStart = path.lastIndexOf("/");
    if (lastSegmentStart >= 0) {
      const lastSegment = path.slice(lastSegmentStart);
      const extensionStart = lastSegment.lastIndexOf(".");
      if (extensionStart >= 0) result.extension = lastSegment.slice(extensionStart + 1);
    }
  }

  if (userInfo !== null) {
    const passwordSeparator = userInfo.indexOf(":");
    if (passwordSeparator >= 0) {
      result.username = userInfo.slice(0, passwordSeparator);
      result.password = userInfo.slice(passwordSeparator + 1);
    }
  }

  return result;
}
