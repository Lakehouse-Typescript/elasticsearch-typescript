import { domainToUnicode } from "node:url";
import { apacheHttpClientPublicSuffixList } from "./esql-public-suffix-list.js";

export const esqlRegisteredDomainFields = [
  { name: "domain", type: "keyword" },
  { name: "registered_domain", type: "keyword" },
  { name: "top_level_domain", type: "keyword" },
  { name: "subdomain", type: "keyword" },
] as const;

export type EsqlRegisteredDomain = Record<(typeof esqlRegisteredDomainFields)[number]["name"], string | null>;

type PublicSuffixSection = "ICANN" | "PRIVATE";

const publicSuffixRules = new Map<string, PublicSuffixSection>();
const publicSuffixExceptions = new Map<string, PublicSuffixSection>();
let currentSection: PublicSuffixSection = "ICANN";

for (const line of apacheHttpClientPublicSuffixList.split(/\r?\n/)) {
  if (line === "#ICANN" || line === "#PRIVATE") {
    currentSection = line.slice(1) as PublicSuffixSection;
    continue;
  }
  if (!line) continue;

  if (line.startsWith("!")) publicSuffixExceptions.set(line.slice(1), currentSection);
  else publicSuffixRules.set(line, currentSection);
}

function asciiLowerCase(value: string): string {
  return value.replace(/[A-Z]/g, (character) => character.toLowerCase());
}

function unicodeDomain(value: string): string {
  return domainToUnicode(value) || value;
}

function getDomainRoot(domain: string): string | null {
  if (domain.startsWith(".")) return null;

  let current: string | null = asciiLowerCase(domain);
  let previous: string | null = null;
  while (current !== null) {
    const unicodeCurrent = unicodeDomain(current);
    if (publicSuffixExceptions.has(unicodeCurrent)) return current;

    const ruleSection = publicSuffixRules.get(unicodeCurrent);
    if (ruleSection) return ruleSection === "PRIVATE" ? current : previous;

    const firstDot: number = current.indexOf(".");
    const suffix: string | null = firstDot < 0 ? null : current.slice(firstDot + 1);
    if (suffix !== null) {
      const wildcardSection = publicSuffixRules.get(`*.${unicodeDomain(suffix)}`);
      if (wildcardSection) return wildcardSection === "PRIVATE" ? current : previous;
    }

    previous = current;
    current = suffix;
  }

  return previous;
}

function domainMatchesPublicSuffix(domain: string): boolean {
  const candidate = domain.startsWith(".") ? domain.slice(1) : domain;
  return getDomainRoot(candidate) === null;
}

export function parseEsqlRegisteredDomain(value: string): EsqlRegisteredDomain | null {
  if (typeof value !== "string" || value.trim() === "") return null;

  const registeredDomain = getDomainRoot(value);
  if (registeredDomain === null) {
    return domainMatchesPublicSuffix(value)
      ? { domain: value, registered_domain: null, top_level_domain: value, subdomain: null }
      : null;
  }

  const topLevelDomainStart = registeredDomain.indexOf(".") + 1;
  if (topLevelDomainStart <= 0 || topLevelDomainStart >= registeredDomain.length) return null;

  const subdomainStart = value.lastIndexOf(`.${registeredDomain}`);
  return {
    domain: value,
    registered_domain: registeredDomain,
    top_level_domain: registeredDomain.slice(topLevelDomainStart),
    subdomain: subdomainStart > 0 ? value.slice(0, subdomainStart) : null,
  };
}
