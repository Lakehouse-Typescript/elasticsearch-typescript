import type { HnswVectorFieldIndex, HnswVectorNode, InvertedIndex } from "./types.js";

export interface VectorScore {
  rawSimilarity: number;
  score: number;
}

export function numericVector(value: unknown, elementType = "float"): number[] | undefined {
  if (Array.isArray(value)) {
    return value.length > 0 && value.every((entry) => typeof entry === "number" && Number.isFinite(entry))
      ? value as number[]
      : undefined;
  }
  if (typeof value !== "string") return undefined;
  const encoded = value.startsWith("0x") ? Buffer.from(value.slice(2), "hex") : Buffer.from(value, "base64");
  if (encoded.length === 0) return undefined;
  if (elementType === "byte" || elementType === "bit") return [...encoded].map((entry) => entry > 127 ? entry - 256 : entry);
  if (encoded.length % 4 !== 0) return undefined;
  const vector = Array.from({ length: encoded.length / 4 }, (_, index) => encoded.readFloatBE(index * 4));
  return vector.every(Number.isFinite) ? vector : undefined;
}

export function vectorSimilarity(
  query: number[],
  vector: number[],
  similarity: string,
  elementType = "float",
  dimensions = query.length,
): VectorScore | undefined {
  if (query.length !== vector.length) return undefined;
  let dot = 0;
  let queryMagnitudeSquared = 0;
  let vectorMagnitudeSquared = 0;
  let distanceSquared = 0;
  for (let index = 0; index < query.length; index += 1) {
    const left = query[index]!;
    const right = vector[index]!;
    dot += left * right;
    queryMagnitudeSquared += left * left;
    vectorMagnitudeSquared += right * right;
    const difference = left - right;
    distanceSquared += difference * difference;
  }
  if (elementType === "bit") {
    if (similarity !== "l2_norm") return undefined;
    let hammingDistance = 0;
    for (let index = 0; index < query.length; index += 1) {
      let bits = (query[index]! ^ vector[index]!) & 0xff;
      while (bits !== 0) {
        hammingDistance += bits & 1;
        bits >>>= 1;
      }
    }
    const bitCount = dimensions || query.length * 8;
    return { rawSimilarity: hammingDistance, score: (bitCount - hammingDistance) / bitCount };
  }
  if (similarity === "l2_norm") {
    const distance = Math.sqrt(distanceSquared);
    return { rawSimilarity: distance, score: 1 / (1 + distanceSquared) };
  }
  if (similarity === "max_inner_product") {
    return { rawSimilarity: dot, score: dot < 0 ? 1 / (1 - dot) : dot + 1 };
  }
  if (similarity === "dot_product") {
    return {
      rawSimilarity: dot,
      score: elementType === "byte" ? 0.5 + dot / (32768 * dimensions) : (1 + dot) / 2,
    };
  }
  const magnitude = Math.sqrt(queryMagnitudeSquared * vectorMagnitudeSquared);
  if (magnitude === 0) return undefined;
  const cosine = dot / magnitude;
  return { rawSimilarity: cosine, score: (1 + cosine) / 2 };
}

export function isHnswIndexType(indexType: string): boolean {
  return ["hnsw", "int8_hnsw", "int4_hnsw", "bbq_hnsw"].includes(indexType);
}

function createFieldIndex(
  similarity: string,
  elementType: string,
  dimensions: number,
  maxConnections: number,
  efConstruction: number,
): HnswVectorFieldIndex {
  return {
    similarity,
    elementType,
    dimensions,
    maxConnections,
    efConstruction,
    maxLevel: -1,
    nextNodeKey: 0,
    nodes: new Map(),
    activeNodeByDocument: new Map(),
  };
}

function scoreVectors(query: number[], vector: number[], index: HnswVectorFieldIndex): number {
  return vectorSimilarity(query, vector, index.similarity, index.elementType, index.dimensions)?.score ?? Number.NEGATIVE_INFINITY;
}

function nodeFor(index: HnswVectorFieldIndex, key: string): HnswVectorNode | undefined {
  return index.nodes.get(key);
}

interface ScoredNode {
  key: string;
  score: number;
}

function sortScoredNodes(left: ScoredNode, right: ScoredNode): number {
  return right.score - left.score || left.key.localeCompare(right.key);
}

function searchLayer(
  index: HnswVectorFieldIndex,
  query: number[],
  entryPoint: string,
  ef: number,
  layer: number,
): ScoredNode[] {
  const entry = nodeFor(index, entryPoint);
  if (!entry || ef < 1) return [];
  const initial = { key: entryPoint, score: scoreVectors(query, entry.vector, index) };
  const candidates = [initial];
  const results = [initial];
  const visited = new Set([entryPoint]);
  while (candidates.length > 0) {
    candidates.sort(sortScoredNodes);
    const candidate = candidates.shift()!;
    const worst = results.at(-1)!;
    if (results.length >= ef && candidate.score < worst.score) break;
    const current = nodeFor(index, candidate.key);
    if (!current) continue;
    for (const neighborKey of current.neighbors.get(layer) ?? []) {
      if (visited.has(neighborKey)) continue;
      visited.add(neighborKey);
      const neighbor = nodeFor(index, neighborKey);
      if (!neighbor) continue;
      const scored = { key: neighborKey, score: scoreVectors(query, neighbor.vector, index) };
      if (results.length < ef || sortScoredNodes(scored, results.at(-1)!) < 0) {
        candidates.push(scored);
        candidates.sort(sortScoredNodes);
        results.push(scored);
        results.sort(sortScoredNodes);
        if (results.length > ef) results.pop();
      }
    }
  }
  return results;
}

function greedyAtLayer(index: HnswVectorFieldIndex, query: number[], entryPoint: string, layer: number): string {
  let currentKey = entryPoint;
  let current = nodeFor(index, currentKey);
  if (!current) return entryPoint;
  let currentScore = scoreVectors(query, current.vector, index);
  let changed = true;
  while (changed) {
    changed = false;
    for (const neighborKey of current.neighbors.get(layer) ?? []) {
      const neighbor = nodeFor(index, neighborKey);
      if (!neighbor) continue;
      const neighborScore = scoreVectors(query, neighbor.vector, index);
      if (neighborScore > currentScore || neighborScore === currentScore && neighborKey < currentKey) {
        currentKey = neighborKey;
        current = neighbor;
        currentScore = neighborScore;
        changed = true;
      }
    }
  }
  return currentKey;
}

function selectDiverse(
  index: HnswVectorFieldIndex,
  target: number[],
  candidates: string[],
  maximum: number,
): string[] {
  const ranked = [...new Set(candidates)].flatMap((key) => {
    const node = nodeFor(index, key);
    return node ? [{ key, score: scoreVectors(target, node.vector, index) }] : [];
  }).sort(sortScoredNodes);
  const selected: string[] = [];
  for (const candidate of ranked) {
    const node = nodeFor(index, candidate.key)!;
    const redundant = selected.some((key) => {
      const selectedNode = nodeFor(index, key);
      return selectedNode !== undefined && scoreVectors(node.vector, selectedNode.vector, index) > candidate.score;
    });
    if (!redundant) selected.push(candidate.key);
    if (selected.length >= maximum) return selected;
  }
  for (const candidate of ranked) {
    if (!selected.includes(candidate.key)) selected.push(candidate.key);
    if (selected.length >= maximum) break;
  }
  return selected;
}

function pruneConnections(index: HnswVectorFieldIndex, nodeKey: string, layer: number): void {
  const node = nodeFor(index, nodeKey);
  if (!node) return;
  const existing = [...(node.neighbors.get(layer) ?? [])].filter((key) => nodeFor(index, key) !== undefined);
  const limit = layer === 0 ? index.maxConnections * 2 : index.maxConnections;
  node.neighbors.set(layer, new Set(selectDiverse(index, node.vector, existing, limit)));
}

function deterministicLevel(seed: string, maximum: number): number {
  let hash = 2166136261;
  for (let index = 0; index < seed.length; index += 1) {
    hash ^= seed.charCodeAt(index);
    hash = Math.imul(hash, 16777619);
  }
  const random = ((hash >>> 0) + 1) / 4294967297;
  return Math.min(16, Math.floor(-Math.log(random) / Math.log(maximum)));
}

function insertNode(index: HnswVectorFieldIndex, documentId: string, vector: number[]): void {
  const key = String(index.nextNodeKey++);
  const level = deterministicLevel(`${documentId}\u0000${key}`, index.maxConnections);
  const node: HnswVectorNode = { key, documentId, vector: [...vector], level, neighbors: new Map() };
  index.nodes.set(key, node);
  if (index.entryPoint === undefined) {
    index.entryPoint = key;
    index.maxLevel = level;
    index.activeNodeByDocument.set(documentId, key);
    return;
  }
  let entryPoint = index.entryPoint;
  for (let layer = index.maxLevel; layer > level; layer -= 1) entryPoint = greedyAtLayer(index, node.vector, entryPoint, layer);
  for (let layer = Math.min(level, index.maxLevel); layer >= 0; layer -= 1) {
    const candidates = searchLayer(index, node.vector, entryPoint, index.efConstruction, layer);
    const maximum = layer === 0 ? index.maxConnections * 2 : index.maxConnections;
    const selected = selectDiverse(index, node.vector, candidates.map(({ key: candidateKey }) => candidateKey), maximum);
    node.neighbors.set(layer, new Set(selected));
    for (const neighborKey of selected) {
      const neighbor = nodeFor(index, neighborKey);
      if (!neighbor) continue;
      const neighbors = neighbor.neighbors.get(layer) ?? new Set<string>();
      neighbors.add(key);
      neighbor.neighbors.set(layer, neighbors);
      pruneConnections(index, neighborKey, layer);
    }
    if (candidates.length > 0) entryPoint = candidates[0]!.key;
  }
  if (level > index.maxLevel) {
    index.entryPoint = key;
    index.maxLevel = level;
  }
  index.activeNodeByDocument.set(documentId, key);
}

function compactFieldIndex(index: HnswVectorFieldIndex): void {
  const active = [...index.activeNodeByDocument.entries()]
    .flatMap(([documentId, key]) => {
      const node = index.nodes.get(key);
      return node ? [{ documentId, vector: node.vector }] : [];
    })
    .sort((left, right) => left.documentId.localeCompare(right.documentId));
  index.nodes.clear();
  index.activeNodeByDocument.clear();
  index.maxLevel = -1;
  index.nextNodeKey = 0;
  delete index.entryPoint;
  for (const entry of active) insertNode(index, entry.documentId, entry.vector);
}

function addVector(
  invertedIndex: InvertedIndex,
  field: string,
  documentId: string,
  vector: number[],
  similarity: string,
  elementType: string,
  dimensions: number,
  maxConnections: number,
  efConstruction: number,
): void {
  const normalizedConnections = Math.max(2, Math.min(100, Math.floor(maxConnections) || 16));
  const normalizedConstruction = Math.max(normalizedConnections, Math.min(10_000, Math.floor(efConstruction) || 100));
  let fieldIndex = invertedIndex.vectorFields.get(field);
  const configMatches = fieldIndex !== undefined
    && fieldIndex.similarity === similarity
    && fieldIndex.elementType === elementType
    && fieldIndex.dimensions === dimensions
    && fieldIndex.maxConnections === normalizedConnections
    && fieldIndex.efConstruction === normalizedConstruction;
  if (!fieldIndex || !configMatches) {
    const previous = fieldIndex;
    fieldIndex = createFieldIndex(similarity, elementType, dimensions, normalizedConnections, normalizedConstruction);
    invertedIndex.vectorFields.set(field, fieldIndex);
    if (previous) {
      const active = [...previous.activeNodeByDocument.entries()].flatMap(([activeId, key]) => {
        const node = previous.nodes.get(key);
        return node && activeId !== documentId ? [{ documentId: activeId, vector: node.vector }] : [];
      }).sort((left, right) => left.documentId.localeCompare(right.documentId));
      for (const entry of active) insertNode(fieldIndex, entry.documentId, entry.vector);
    }
  }
  if (vector.length !== (elementType === "bit" ? dimensions / 8 : dimensions)) return;
  insertNode(fieldIndex, documentId, vector);
  const staleCount = fieldIndex.nodes.size - fieldIndex.activeNodeByDocument.size;
  if (staleCount > Math.max(1_000, fieldIndex.activeNodeByDocument.size)) compactFieldIndex(fieldIndex);
}

export function removeVectorDocument(index: InvertedIndex, documentId: string): void {
  for (const fieldIndex of index.vectorFields.values()) {
    fieldIndex.activeNodeByDocument.delete(documentId);
    const staleCount = fieldIndex.nodes.size - fieldIndex.activeNodeByDocument.size;
    if (staleCount > Math.max(1_000, fieldIndex.activeNodeByDocument.size)) compactFieldIndex(fieldIndex);
  }
}

function mappingOptions(mapping: Record<string, unknown>, key: string): Record<string, unknown> {
  const value = mapping[key];
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function fieldValue(source: Record<string, unknown>, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (Array.isArray(current)) {
      current = current.flatMap((entry) => {
        const object = entry !== null && typeof entry === "object" && !Array.isArray(entry) ? entry as Record<string, unknown> : undefined;
        return object && segment in object ? [object[segment]] : [];
      });
      continue;
    }
    const object = current !== null && typeof current === "object" && !Array.isArray(current) ? current as Record<string, unknown> : undefined;
    if (!object || !(segment in object)) return undefined;
    current = object[segment];
  }
  return current;
}

export function indexDenseVectorFields(
  index: InvertedIndex,
  documentId: string,
  source: Record<string, unknown>,
  mappings?: Record<string, unknown>,
): void {
  if (!mappings) return;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawField] of Object.entries(mappingOptions(mapping, "properties"))) {
      if (rawField === null || typeof rawField !== "object" || Array.isArray(rawField)) continue;
      const fieldMapping = rawField as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "dense_vector") {
        if (fieldMapping.index === false) continue;
        const indexOptions = mappingOptions(fieldMapping, "index_options");
        const indexType = String(indexOptions.type ?? "hnsw");
        if (!isHnswIndexType(indexType)) continue;
        const elementType = String(fieldMapping.element_type ?? "float");
        const vector = numericVector(fieldValue(source, path), elementType);
        if (!vector) continue;
        const dimensions = Number(fieldMapping.dims ?? (elementType === "bit" ? vector.length * 8 : vector.length));
        if (!Number.isInteger(dimensions) || dimensions <= 0) continue;
        addVector(
          index,
          path,
          documentId,
          vector,
          String(fieldMapping.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine")),
          elementType,
          dimensions,
          Number(indexOptions.m ?? 16),
          Number(indexOptions.ef_construction ?? 100),
        );
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

export function searchHnswVectorField(
  index: HnswVectorFieldIndex,
  query: number[],
  maximum: number,
  eligibleDocumentIds?: ReadonlySet<string>,
): Array<{ documentId: string; vector: number[]; score: number }> {
  if (maximum <= 0 || index.entryPoint === undefined || index.activeNodeByDocument.size === 0) return [];
  const expectedLength = index.elementType === "bit" ? index.dimensions / 8 : index.dimensions;
  if (query.length !== expectedLength) return [];
  let entryPoint = index.entryPoint;
  for (let layer = index.maxLevel; layer > 0; layer -= 1) entryPoint = greedyAtLayer(index, query, entryPoint, layer);
  const totalNodes = index.nodes.size;
  let ef = Math.min(totalNodes, Math.max(maximum, index.maxConnections * 2, 1));
  let candidates: ScoredNode[] = [];
  while (true) {
    candidates = searchLayer(index, query, entryPoint, ef, 0);
    const eligibleCount = candidates.filter(({ key }) => {
      const node = index.nodes.get(key);
      return node !== undefined
        && index.activeNodeByDocument.get(node.documentId) === key
        && (eligibleDocumentIds === undefined || eligibleDocumentIds.has(node.documentId));
    }).length;
    if (eligibleCount >= maximum || ef >= totalNodes) break;
    ef = Math.min(totalNodes, Math.max(ef + 1, ef * 2));
  }
  return candidates.flatMap(({ key, score }) => {
    const node = index.nodes.get(key);
    if (!node || index.activeNodeByDocument.get(node.documentId) !== key) return [];
    if (eligibleDocumentIds !== undefined && !eligibleDocumentIds.has(node.documentId)) return [];
    return [{ documentId: node.documentId, vector: node.vector, score }];
  }).slice(0, maximum);
}
