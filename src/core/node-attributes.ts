import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parse as parseYaml } from "yaml";

export type NodeAttributes = Record<string, string>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function attributeValue(value: unknown, name: string): string {
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  throw new Error(`[node.attr.${name}] must be a string, number, or boolean`);
}

export function parseNodeAttributes(value: unknown): NodeAttributes {
  if (value === null || value === undefined) return {};
  if (!isRecord(value)) throw new Error("Elasticsearch configuration must contain a YAML object");

  const attributes: NodeAttributes = {};
  const flatPrefix = "node.attr.";
  for (const [key, entry] of Object.entries(value)) {
    if (!key.startsWith(flatPrefix)) continue;
    const name = key.slice(flatPrefix.length);
    if (!name) throw new Error("[node.attr] attribute names must be non-empty");
    attributes[name] = attributeValue(entry, name);
  }

  if (value.node !== undefined && !isRecord(value.node)) throw new Error("[node] must be a YAML object");
  const node = isRecord(value.node) ? value.node : {};
  if (node.attr !== undefined && !isRecord(node.attr)) throw new Error("[node.attr] must be a YAML object");
  for (const [name, entry] of Object.entries(isRecord(node.attr) ? node.attr : {})) {
    if (!name) throw new Error("[node.attr] attribute names must be non-empty");
    attributes[name] = attributeValue(entry, name);
  }
  return attributes;
}

export async function loadNodeAttributes(configPath: string): Promise<NodeAttributes> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return {};
    throw error;
  }
  return parseNodeAttributes(parseYaml(source, { prettyErrors: true, uniqueKeys: true }));
}
