import { badRequest } from "./errors.js";
import type { DocumentSource } from "./types.js";

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function lookup(name: string, contexts: unknown[]): unknown {
  if (name === ".") return contexts.at(-1);
  const segments = name.split(".");
  for (let contextIndex = contexts.length - 1; contextIndex >= 0; contextIndex -= 1) {
    let value: unknown = contexts[contextIndex];
    let found = true;
    for (const segment of segments) {
      if (value === null || typeof value !== "object" || !(segment in value)) {
        found = false;
        break;
      }
      value = (value as Record<string, unknown>)[segment];
    }
    if (found) return value;
  }
  return undefined;
}

function stringValue(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  if (typeof value === "object") return JSON.stringify(value) ?? "";
  return String(value);
}

function escapeHtml(value: string): string {
  return value.replace(/[&<>"'`=\/]/g, (character) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
    "`": "&#x60;",
    "=": "&#x3D;",
    "/": "&#x2F;",
  })[character]!);
}

function sectionName(content: string): string {
  return content.trim().split(/\s+/, 1)[0] ?? "";
}

function findSectionEnd(template: string, name: string, start: number): { content: string; end: number } {
  const tags = /{{{([\s\S]*?)}}}|{{([\s\S]*?)}}/g;
  tags.lastIndex = start;
  let depth = 1;
  let contentEnd = start;
  for (let match = tags.exec(template); match; match = tags.exec(template)) {
    const tag = (match[1] ?? match[2] ?? "").trim();
    const marker = tag[0];
    const inner = tag.slice(1).trim();
    if ((marker === "#" || marker === "^") && sectionName(inner) === name) depth += 1;
    if (marker === "/" && sectionName(inner) === name) {
      depth -= 1;
      if (depth === 0) {
        contentEnd = match.index;
        return { content: template.slice(start, contentEnd), end: tags.lastIndex };
      }
    }
  }
  throw badRequest(`search template section [${name}] has no matching closing tag`);
}

function renderString(template: string, contexts: unknown[], escapeVariables = true): string {
  const tags = /{{{([\s\S]*?)}}}|{{([\s\S]*?)}}/g;
  let output = "";
  let cursor = 0;
  for (let match = tags.exec(template); match; match = tags.exec(template)) {
    output += template.slice(cursor, match.index);
    cursor = tags.lastIndex;
    const triple = match[1] !== undefined;
    const tag = (match[1] ?? match[2] ?? "").trim();
    if (!tag) continue;
    const marker = tag[0];
    const name = tag.slice(1).trim();
    if (marker === "!") continue;
    if (marker === "/") throw badRequest(`search template has an unexpected closing tag [${name}]`);
    if (marker === "#" || marker === "^") {
      const helperName = sectionName(name);
      const section = findSectionEnd(template, helperName, cursor);
      const value = lookup(helperName, contexts);
      if (helperName.toLowerCase() === "tojson") {
        const variable = section.content.trim();
        const jsonValue = lookup(variable, contexts);
        output += jsonValue === undefined ? "" : JSON.stringify(jsonValue);
      } else if (helperName === "url") {
        output += encodeURIComponent(renderString(section.content, contexts, false));
      } else if (helperName === "join") {
        const variable = section.content.trim();
        const items = lookup(variable, contexts);
        const delimiter = /delimiter\s*=\s*(['"])(.*?)\1/.exec(name)?.[2] ?? ",";
        output += Array.isArray(items) ? items.map(stringValue).join(delimiter) : stringValue(items);
      } else {
        const truthy = value !== false && value !== null && value !== undefined && !(Array.isArray(value) && value.length === 0);
        if (marker === "^") {
          if (!truthy) output += renderString(section.content, contexts, escapeVariables);
        } else if (truthy && Array.isArray(value)) {
          for (const entry of value) output += renderString(section.content, [...contexts, entry], escapeVariables);
        } else if (truthy && typeof value === "object") {
          output += renderString(section.content, [...contexts, value], escapeVariables);
        } else if (truthy) {
          output += renderString(section.content, contexts, escapeVariables);
        }
      }
      tags.lastIndex = section.end;
      cursor = section.end;
      continue;
    }
    const unescaped = triple || marker === "&";
    const value = lookup(marker === "&" ? name : tag, contexts);
    const text = stringValue(value);
    output += unescaped || !escapeVariables ? text : escapeHtml(text);
  }
  output += template.slice(cursor);
  return output;
}

export function renderSearchTemplateSource(source: unknown, params: Record<string, unknown> = {}): DocumentSource {
  if (source === undefined || source === null) throw badRequest("search template requires source or a stored template id");
  const template = typeof source === "string" ? source : JSON.stringify(source);
  const contexts = [{ ...params, params }];
  const rendered = renderString(template, contexts);
  let parsed: unknown;
  try { parsed = JSON.parse(rendered) as unknown; }
  catch { throw badRequest("rendered search template must produce valid JSON"); }
  const result = objectValue(parsed);
  if (!result) throw badRequest("rendered search template must produce a JSON object");
  return result;
}

export function renderSearchTemplateText(
  source: unknown,
  params: Record<string, unknown> = {},
  escapeVariables = true,
): string {
  if (source === undefined || source === null) throw badRequest("search template requires source or a stored template id");
  const template = typeof source === "string" ? source : JSON.stringify(source);
  return renderString(template, [{ ...params, params }], escapeVariables);
}
