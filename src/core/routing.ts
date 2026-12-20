import { badRequest } from "./errors.js";
import type { IndexMetadata } from "./types.js";

function setting(metadata: IndexMetadata, name: string): unknown {
  const settings = metadata.settings;
  const flat = settings[`index.${name}`] ?? settings[name];
  const nestedIndex = settings.index;
  const nested = nestedIndex !== null && typeof nestedIndex === "object" && !Array.isArray(nestedIndex)
    ? (nestedIndex as Record<string, unknown>)[name]
    : undefined;
  return flat ?? nested;
}

function positiveInteger(value: unknown, defaultValue: number, settingName: string, maximum: number): number {
  const parsed = value === undefined ? defaultValue : Number(value);
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > maximum) {
    throw badRequest(`index setting [index.${settingName}] must be an integer between [1] and [${maximum}]`);
  }
  return parsed;
}

export function primaryShardCount(metadata: IndexMetadata): number {
  const shardCount = positiveInteger(setting(metadata, "number_of_shards"), 1, "number_of_shards", 1_024);
  if (setting(metadata, "mode") === "lookup" && shardCount !== 1) {
    throw badRequest(`index with [lookup] mode must have [index.number_of_shards] set to 1 or unset; provided ${shardCount}`);
  }
  return shardCount;
}

function routingShardCount(metadata: IndexMetadata, shardCount: number): number {
  const routingCount = positiveInteger(setting(metadata, "number_of_routing_shards"), shardCount, "number_of_routing_shards", 1_024);
  if (routingCount < shardCount || routingCount % shardCount !== 0) {
    throw badRequest(`index setting [index.number_of_routing_shards] must be a multiple of [index.number_of_shards]`);
  }
  return routingCount;
}

function routingPartitionSize(metadata: IndexMetadata, shardCount: number): number {
  const partitionSize = positiveInteger(setting(metadata, "routing_partition_size"), 1, "routing_partition_size", shardCount);
  if (partitionSize >= shardCount && partitionSize !== 1) {
    throw badRequest("index setting [index.routing_partition_size] must be less than [index.number_of_shards]");
  }
  return partitionSize;
}

export function routingRequired(metadata: IndexMetadata): boolean {
  const value = metadata.mappings._routing;
  return value !== null && typeof value === "object" && !Array.isArray(value)
    && (value as Record<string, unknown>).required === true;
}

export function murmur3Hash(value: string): number {
  const bytes = new Uint8Array(value.length * 2);
  for (let index = 0; index < value.length; index += 1) {
    const codeUnit = value.charCodeAt(index);
    bytes[index * 2] = codeUnit & 0xff;
    bytes[index * 2 + 1] = codeUnit >>> 8;
  }

  let hash = 0;
  let offset = 0;
  while (offset + 4 <= bytes.length) {
    let block = (bytes[offset]!
      | (bytes[offset + 1]! << 8)
      | (bytes[offset + 2]! << 16)
      | (bytes[offset + 3]! << 24));
    block = Math.imul(block, 0xcc9e2d51);
    block = (block << 15) | (block >>> 17);
    block = Math.imul(block, 0x1b873593);
    hash ^= block;
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
    offset += 4;
  }

  let tail = 0;
  const remaining = bytes.length - offset;
  if (remaining >= 3) tail ^= bytes[offset + 2]! << 16;
  if (remaining >= 2) tail ^= bytes[offset + 1]! << 8;
  if (remaining >= 1) {
    tail ^= bytes[offset]!;
    tail = Math.imul(tail, 0xcc9e2d51);
    tail = (tail << 15) | (tail >>> 17);
    tail = Math.imul(tail, 0x1b873593);
    hash ^= tail;
  }

  hash ^= bytes.length;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function floorMod(value: number, divisor: number): number {
  return ((value % divisor) + divisor) % divisor;
}

function shardForHash(metadata: IndexMetadata, hash: number, shardCount: number): number {
  const routingCount = routingShardCount(metadata, shardCount);
  return Math.floor(floorMod(hash, routingCount) / (routingCount / shardCount));
}

export function shardForDocument(metadata: IndexMetadata, id: string, routing?: string): number {
  if (routingRequired(metadata) && routing === undefined) {
    throw badRequest(`routing is required for index [${metadata.name}]`);
  }
  const shardCount = primaryShardCount(metadata);
  const partitionSize = routingPartitionSize(metadata, shardCount);
  if (partitionSize > 1) {
    if (routing === undefined) throw badRequest(`routing is required for index [${metadata.name}]`);
    return shardForHash(metadata, murmur3Hash(routing) + floorMod(murmur3Hash(id), partitionSize), shardCount);
  }
  return shardForHash(metadata, murmur3Hash(routing ?? id), shardCount);
}

export function shardsForRouting(metadata: IndexMetadata, routing?: string): number[] {
  const shardCount = primaryShardCount(metadata);
  if (routing === undefined) return Array.from({ length: shardCount }, (_, shard) => shard);
  const partitionSize = routingPartitionSize(metadata, shardCount);
  const base = murmur3Hash(routing);
  return [...new Set(Array.from({ length: partitionSize }, (_, offset) => shardForHash(metadata, base + offset, shardCount)))];
}
