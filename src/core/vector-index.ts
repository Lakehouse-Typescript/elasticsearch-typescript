import { gunzipSync, gzipSync } from "node:zlib";
import type {
  DiskBbqQuantizedVector,
  DiskBbqVectorCluster,
  DiskBbqVectorCentroid,
  DiskBbqVectorFieldIndex,
  HnswVectorFieldIndex,
  HnswVectorNode,
  InvertedIndex,
  QuantizedHnswVector,
  ScalarQuantizedFlatVector,
  ScalarQuantizedFlatVectorFieldIndex,
  VectorIndexSegment,
} from "./types.js";

export interface VectorScore {
  rawSimilarity: number;
  score: number;
}

export type VectorDocumentEligibility = ReadonlySet<string> | ((documentId: string) => boolean);

const MIN_DISK_BBQ_CENTROID_GRAPH_SIZE = 10_000;

function vectorDocumentIsEligible(eligible: VectorDocumentEligibility | undefined, documentId: string): boolean {
  if (eligible === undefined) return true;
  return typeof eligible === "function" ? eligible(documentId) : eligible.has(documentId);
}

export interface VectorSegmentMergePolicy {
  type: "tiered" | "time_based";
  mergesEnabled: boolean;
  segmentsPerTier: number;
  maxMergeAtOnce: number;
  maxMergedSegmentBytes: number;
  floorSegmentBytes: number;
  mergeFactor: number;
  deletesPctAllowed: number;
  maxMergeAtOnceExplicit: number;
  expungeDeletesAllowedPct: number;
}

export type DiskBbqMergeStrategy = "FULL_REBUILD" | "CONCATENATION" | "INSERTION";

export interface DiskBbqMergeCentroidSeed {
  centroid: number[];
  documentCount: number;
}

export interface DiskBbqMergeSegmentProfile {
  vectorCount: number;
  centroids: DiskBbqMergeCentroidSeed[];
}

export type DiskBbqMergeTrainingProfiles = Record<string, DiskBbqMergeSegmentProfile[]>;

export interface VectorIndexSegmentBuildOptions {
  diskBbqMergeProfiles?: DiskBbqMergeTrainingProfiles;
}

export interface DiskBbqSearchBudgets {
  maximumRescoreOversample: number;
  shardMergeBudget: number;
  leafCollectorBudgets: number[];
}

export class SharedMinCompetitiveScore {
  private constructor(
    private readonly state: { value: number },
    readonly canPublish: boolean,
  ) {}

  static create(): SharedMinCompetitiveScore {
    return new SharedMinCompetitiveScore({ value: Number.NEGATIVE_INFINITY }, true);
  }

  get(): number {
    return this.state.value;
  }

  publish(score: number): void {
    if (this.canPublish && Number.isFinite(score) && score > this.state.value) {
      this.state.value = score;
    }
  }

  readOnly(): SharedMinCompetitiveScore {
    return this.canPublish ? new SharedMinCompetitiveScore(this.state, false) : this;
  }
}

interface DiskBbqSearchCandidate {
  documentId: string;
  score: number;
  rawSimilarity: number;
}

function compareDiskBbqSearchCandidates(left: DiskBbqSearchCandidate, right: DiskBbqSearchCandidate): number {
  return right.score - left.score || left.documentId.localeCompare(right.documentId);
}

class DiskBbqCandidateHeap {
  readonly #candidates: DiskBbqSearchCandidate[] = [];
  readonly #positions = new Map<string, number>();

  constructor(private readonly maximum: number) {}

  get size(): number {
    return this.#candidates.length;
  }

  get minimumCompetitiveScore(): number {
    return this.#candidates.length < this.maximum
      ? Number.NEGATIVE_INFINITY
      : this.#candidates[0]!.score;
  }

  add(candidate: DiskBbqSearchCandidate): void {
    const existingPosition = this.#positions.get(candidate.documentId);
    if (existingPosition !== undefined) {
      if (candidate.score <= this.#candidates[existingPosition]!.score) return;
      this.#candidates[existingPosition] = candidate;
      this.#siftDown(existingPosition);
      return;
    }
    if (this.#candidates.length < this.maximum) {
      this.#positions.set(candidate.documentId, this.#candidates.length);
      this.#candidates.push(candidate);
      this.#siftUp(this.#candidates.length - 1);
      return;
    }
    if (compareDiskBbqSearchCandidates(candidate, this.#candidates[0]!) >= 0) return;
    this.#positions.delete(this.#candidates[0]!.documentId);
    this.#candidates[0] = candidate;
    this.#positions.set(candidate.documentId, 0);
    this.#siftDown(0);
  }

  sorted(): DiskBbqSearchCandidate[] {
    return [...this.#candidates].sort(compareDiskBbqSearchCandidates);
  }

  #swap(left: number, right: number): void {
    [this.#candidates[left], this.#candidates[right]] = [this.#candidates[right]!, this.#candidates[left]!];
    this.#positions.set(this.#candidates[left]!.documentId, left);
    this.#positions.set(this.#candidates[right]!.documentId, right);
  }

  #siftUp(position: number): void {
    while (position > 0) {
      const parent = Math.floor((position - 1) / 2);
      if (compareDiskBbqSearchCandidates(this.#candidates[position]!, this.#candidates[parent]!) <= 0) break;
      this.#swap(position, parent);
      position = parent;
    }
  }

  #siftDown(position: number): void {
    while (true) {
      const left = position * 2 + 1;
      const right = left + 1;
      let worst = position;
      if (left < this.#candidates.length
        && compareDiskBbqSearchCandidates(this.#candidates[left]!, this.#candidates[worst]!) > 0) worst = left;
      if (right < this.#candidates.length
        && compareDiskBbqSearchCandidates(this.#candidates[right]!, this.#candidates[worst]!) > 0) worst = right;
      if (worst === position) break;
      this.#swap(position, worst);
      position = worst;
    }
  }
}

export function diskBbqShardMergeBudget(resultK: number, maxSegmentOversample: number): number {
  if (!Number.isSafeInteger(resultK) || resultK < 1) throw new RangeError("result k must be a positive integer");
  if (!Number.isFinite(maxSegmentOversample)) throw new RangeError("segment oversample must be finite");
  const oversample = Math.fround(Math.max(1, Math.fround(maxSegmentOversample)));
  return Math.ceil(Math.fround(resultK * oversample));
}

export function diskBbqLeafCollectorBudget(resultK: number, segmentOversample: number): number {
  return 2 * diskBbqShardMergeBudget(resultK, segmentOversample);
}

export function diskBbqSearchBudgets(
  resultK: number,
  segmentRescoreOversamples: number[],
  queryRescoreOversample?: number,
): DiskBbqSearchBudgets {
  if (queryRescoreOversample !== undefined && !Number.isFinite(queryRescoreOversample)) {
    throw new RangeError("query rescore oversample must be finite");
  }
  const effectiveOversamples = segmentRescoreOversamples.map((segmentOversample) => {
    if (!Number.isFinite(segmentOversample)) throw new RangeError("segment oversample must be finite");
    return queryRescoreOversample ?? segmentOversample;
  });
  const maximumRescoreOversample = effectiveOversamples.reduce((maximum, value) => Math.max(maximum, value), 0);
  return {
    maximumRescoreOversample,
    shardMergeBudget: diskBbqShardMergeBudget(resultK, maximumRescoreOversample),
    leafCollectorBudgets: effectiveOversamples.map((oversample) => diskBbqLeafCollectorBudget(resultK, oversample)),
  };
}

export function selectDiskBbqMergeStrategy(
  segmentVectorCounts: number[],
  segmentCentroidCounts: number[],
  vectorsPerCluster: number,
): DiskBbqMergeStrategy {
  if (segmentVectorCounts.length !== segmentCentroidCounts.length) {
    throw new RangeError("vector counts and centroid counts must have equal lengths");
  }
  if (!Number.isSafeInteger(vectorsPerCluster) || vectorsPerCluster <= 0) {
    throw new RangeError("vectors per cluster must be a positive integer");
  }

  let totalVectors = 0;
  let maximumSegmentSize = 0;
  let dominantCentroidCount = 0;
  let totalCentroids = 0;
  for (let position = 0; position < segmentVectorCounts.length; position += 1) {
    const vectorCount = segmentVectorCounts[position]!;
    const centroidCount = segmentCentroidCounts[position]!;
    if (!Number.isSafeInteger(vectorCount) || vectorCount < 0
      || !Number.isSafeInteger(centroidCount) || centroidCount < 0) {
      throw new RangeError("segment vector and centroid counts must be non-negative integers");
    }
    totalVectors += vectorCount;
    totalCentroids += centroidCount;
    if (vectorCount > maximumSegmentSize) {
      maximumSegmentSize = vectorCount;
      dominantCentroidCount = centroidCount;
    }
  }

  if (totalVectors < vectorsPerCluster * 4) return "FULL_REBUILD";
  if (totalVectors > 0 && Math.fround(maximumSegmentSize / totalVectors) >= Math.fround(0.8) && dominantCentroidCount >= 32) {
    return "INSERTION";
  }
  if (totalCentroids >= 32) return "CONCATENATION";
  return "FULL_REBUILD";
}

function float32Add(left: number, right: number): number {
  return Math.fround(left + right);
}

function float32Multiply(left: number, right: number): number {
  return Math.fround(left * right);
}

function float32MultiplyAdd(accumulator: number, left: number, right: number): number {
  // Rounding after the combined operation models fused accumulation on float32 inputs.
  return Math.fround(left * right + accumulator);
}

export function numericVector(value: unknown, elementType = "float", dimensions?: number): number[] | undefined {
  if (Array.isArray(value)) {
    if (value.length === 0 || !value.every((entry) => typeof entry === "number" && Number.isFinite(entry))) return undefined;
    const vector = elementType === "float" || elementType === "bfloat16"
      ? value.map((entry) => Math.fround(entry as number))
      : value as number[];
    return vector.every(Number.isFinite) ? vector : undefined;
  }
  if (typeof value !== "string") return undefined;
  const encoded = value.startsWith("0x") ? Buffer.from(value.slice(2), "hex") : Buffer.from(value, "base64");
  if (encoded.length === 0) return undefined;
  if (elementType === "byte" || elementType === "bit") return [...encoded].map((entry) => entry > 127 ? entry - 256 : entry);
  if (elementType === "float" || elementType === "bfloat16") {
    const expectedDimensions = dimensions !== undefined && Number.isSafeInteger(dimensions) && dimensions > 0
      ? dimensions
      : undefined;
    const isFloat32 = expectedDimensions === undefined
      ? encoded.length % 4 === 0
      : encoded.length === expectedDimensions * 4;
    const isBfloat16 = expectedDimensions !== undefined && encoded.length === expectedDimensions * 2;
    if (!isFloat32 && !isBfloat16) return undefined;
    const vector = isBfloat16
      ? Array.from({ length: encoded.length / 2 }, (_, index) => bfloat16ToFloat(encoded.readUInt16BE(index * 2)))
      : Array.from({ length: encoded.length / 4 }, (_, index) => encoded.readFloatBE(index * 4));
    return vector.every(Number.isFinite) ? vector : undefined;
  }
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
  const floatElement = elementType === "float" || elementType === "bfloat16";
  for (let index = 0; index < query.length; index += 1) {
    const left = floatElement ? Math.fround(query[index]!) : query[index]!;
    const right = floatElement ? Math.fround(vector[index]!) : vector[index]!;
    if (floatElement) {
      dot = float32MultiplyAdd(dot, left, right);
      queryMagnitudeSquared = float32MultiplyAdd(queryMagnitudeSquared, left, left);
      vectorMagnitudeSquared = float32MultiplyAdd(vectorMagnitudeSquared, right, right);
      const difference = Math.fround(left - right);
      distanceSquared = float32MultiplyAdd(distanceSquared, difference, difference);
    } else {
      dot += left * right;
      queryMagnitudeSquared += left * left;
      vectorMagnitudeSquared += right * right;
      const difference = left - right;
      distanceSquared += difference * difference;
    }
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
    return { rawSimilarity: hammingDistance, score: Math.fround((bitCount - hammingDistance) / bitCount) };
  }
  if (similarity === "l2_norm") {
    const distance = Math.fround(Math.sqrt(distanceSquared));
    return { rawSimilarity: distance, score: Math.fround(1 / (1 + distanceSquared)) };
  }
  if (similarity === "max_inner_product") {
    return { rawSimilarity: dot, score: Math.fround(dot < 0 ? 1 / (1 - dot) : dot + 1) };
  }
  if (similarity === "dot_product") {
    return {
      rawSimilarity: dot,
      score: Math.fround(elementType === "byte" ? 0.5 + dot / (32768 * dimensions) : (1 + dot) / 2),
    };
  }
  const magnitude = Math.sqrt(queryMagnitudeSquared * vectorMagnitudeSquared);
  if (magnitude === 0) return undefined;
  const cosine = Math.fround(dot / magnitude);
  return { rawSimilarity: cosine, score: Math.fround((1 + cosine) / 2) };
}

export function isHnswIndexType(indexType: string): boolean {
  return ["hnsw", "int8_hnsw", "int4_hnsw", "bbq_hnsw"].includes(indexType);
}

function quantizationBits(indexType: string, elementType: string): number {
  if (elementType !== "float") return 0;
  if (indexType === "int8_hnsw") return 8;
  if (indexType === "int4_hnsw") return 4;
  if (indexType === "bbq_hnsw") return 1;
  return 0;
}

function quantizeVector(vector: number[], bits: number): QuantizedHnswVector {
  const levels = (1 << bits) - 1;
  let minimum = Number.POSITIVE_INFINITY;
  let maximum = Number.NEGATIVE_INFINITY;
  for (const value of vector) {
    minimum = Math.min(minimum, value);
    maximum = Math.max(maximum, value);
  }
  const step = maximum === minimum ? 0 : (maximum - minimum) / levels;
  const values = new Uint8Array(Math.ceil(vector.length * bits / 8));
  for (let dimension = 0; dimension < vector.length; dimension += 1) {
    const quantized = step === 0 ? 0 : Math.max(0, Math.min(levels, Math.round((vector[dimension]! - minimum) / step)));
    const bitOffset = dimension * bits;
    const byteOffset = bitOffset >>> 3;
    const shift = bitOffset & 7;
    values[byteOffset] = values[byteOffset]! | (quantized << shift);
    if (shift + bits > 8) values[byteOffset + 1] = values[byteOffset + 1]! | (quantized >>> (8 - shift));
  }
  return { bits, dimensions: vector.length, minimum, step, values };
}

function quantizedValue(vector: QuantizedHnswVector, dimension: number): number {
  const bitOffset = dimension * vector.bits;
  const byteOffset = bitOffset >>> 3;
  const shift = bitOffset & 7;
  let quantized = vector.values[byteOffset]! >>> shift;
  if (shift + vector.bits > 8) quantized |= vector.values[byteOffset + 1]! << (8 - shift);
  quantized &= (1 << vector.bits) - 1;
  return vector.minimum + quantized * vector.step;
}

function vectorValues(vector: number[] | QuantizedHnswVector): number[] {
  if (Array.isArray(vector)) return vector;
  return Array.from({ length: vector.dimensions }, (_, dimension) => quantizedValue(vector, dimension));
}

function vectorLength(vector: number[] | QuantizedHnswVector): number {
  return Array.isArray(vector) ? vector.length : vector.dimensions;
}

function vectorValue(vector: number[] | QuantizedHnswVector, dimension: number): number {
  return Array.isArray(vector) ? vector[dimension]! : quantizedValue(vector, dimension);
}

function copyStoredVector(vector: number[] | QuantizedHnswVector): number[] | QuantizedHnswVector {
  return Array.isArray(vector)
    ? [...vector]
    : { ...vector, values: new Uint8Array(vector.values) };
}

function createFieldIndex(
  similarity: string,
  elementType: string,
  dimensions: number,
  indexType: string,
  maxConnections: number,
  efConstruction: number,
): HnswVectorFieldIndex {
  return {
    similarity,
    elementType,
    dimensions,
    indexType,
    quantizationBits: quantizationBits(indexType, elementType),
    maxConnections,
    efConstruction,
    maxLevel: -1,
    nextNodeKey: 0,
    nodes: new Map(),
    activeNodeByDocument: new Map(),
  };
}

function scoreVectors(
  query: number[] | QuantizedHnswVector,
  vector: number[] | QuantizedHnswVector,
  index: HnswVectorFieldIndex,
): number {
  if (vectorLength(query) !== vectorLength(vector)) return Number.NEGATIVE_INFINITY;
  let dot = 0;
  let queryMagnitudeSquared = 0;
  let vectorMagnitudeSquared = 0;
  let distanceSquared = 0;
  const floatElement = index.elementType === "float" || index.elementType === "bfloat16";
  for (let dimension = 0; dimension < vectorLength(query); dimension += 1) {
    const left = floatElement ? Math.fround(vectorValue(query, dimension)) : vectorValue(query, dimension);
    const right = floatElement ? Math.fround(vectorValue(vector, dimension)) : vectorValue(vector, dimension);
    if (floatElement) {
      dot = float32MultiplyAdd(dot, left, right);
      queryMagnitudeSquared = float32MultiplyAdd(queryMagnitudeSquared, left, left);
      vectorMagnitudeSquared = float32MultiplyAdd(vectorMagnitudeSquared, right, right);
      const difference = Math.fround(left - right);
      distanceSquared = float32MultiplyAdd(distanceSquared, difference, difference);
    } else {
      dot += left * right;
      queryMagnitudeSquared += left * left;
      vectorMagnitudeSquared += right * right;
      const difference = left - right;
      distanceSquared += difference * difference;
    }
  }
  if (index.elementType === "bit") {
    if (index.similarity !== "l2_norm") return Number.NEGATIVE_INFINITY;
    let hammingDistance = 0;
    for (let dimension = 0; dimension < vectorLength(query); dimension += 1) {
      let bits = (vectorValue(query, dimension) ^ vectorValue(vector, dimension)) & 0xff;
      while (bits !== 0) {
        hammingDistance += bits & 1;
        bits >>>= 1;
      }
    }
    const bitCount = index.dimensions || vectorLength(query) * 8;
    return Math.fround((bitCount - hammingDistance) / bitCount);
  }
  if (index.similarity === "l2_norm") return Math.fround(1 / (1 + distanceSquared));
  if (index.similarity === "max_inner_product") return Math.fround(dot < 0 ? 1 / (1 - dot) : dot + 1);
  if (index.similarity === "dot_product") {
    return Math.fround(index.elementType === "byte" ? 0.5 + dot / (32768 * index.dimensions) : (1 + dot) / 2);
  }
  const magnitude = Math.sqrt(queryMagnitudeSquared * vectorMagnitudeSquared);
  return magnitude === 0 ? Number.NEGATIVE_INFINITY : Math.fround((1 + dot / magnitude) / 2);
}

function rawSimilarityVectors(
  query: number[] | QuantizedHnswVector,
  vector: number[] | QuantizedHnswVector,
  index: HnswVectorFieldIndex,
): number {
  if (vectorLength(query) !== vectorLength(vector)) return Number.NEGATIVE_INFINITY;
  let dot = 0;
  let queryMagnitudeSquared = 0;
  let vectorMagnitudeSquared = 0;
  let distanceSquared = 0;
  const floatElement = index.elementType === "float" || index.elementType === "bfloat16";
  for (let dimension = 0; dimension < vectorLength(query); dimension += 1) {
    const left = floatElement ? Math.fround(vectorValue(query, dimension)) : vectorValue(query, dimension);
    const right = floatElement ? Math.fround(vectorValue(vector, dimension)) : vectorValue(vector, dimension);
    if (floatElement) {
      dot = float32MultiplyAdd(dot, left, right);
      queryMagnitudeSquared = float32MultiplyAdd(queryMagnitudeSquared, left, left);
      vectorMagnitudeSquared = float32MultiplyAdd(vectorMagnitudeSquared, right, right);
      const difference = Math.fround(left - right);
      distanceSquared = float32MultiplyAdd(distanceSquared, difference, difference);
    } else {
      dot += left * right;
      queryMagnitudeSquared += left * left;
      vectorMagnitudeSquared += right * right;
      const difference = left - right;
      distanceSquared += difference * difference;
    }
  }
  if (index.elementType === "bit") {
    if (index.similarity !== "l2_norm") return Number.NEGATIVE_INFINITY;
    let hammingDistance = 0;
    for (let dimension = 0; dimension < vectorLength(query); dimension += 1) {
      let bits = (vectorValue(query, dimension) ^ vectorValue(vector, dimension)) & 0xff;
      while (bits !== 0) {
        hammingDistance += bits & 1;
        bits >>>= 1;
      }
    }
    return hammingDistance;
  }
  if (index.similarity === "l2_norm") return Math.fround(Math.sqrt(distanceSquared));
  if (index.similarity === "max_inner_product" || index.similarity === "dot_product") return dot;
  const magnitude = Math.sqrt(queryMagnitudeSquared * vectorMagnitudeSquared);
  return magnitude === 0 ? Number.NEGATIVE_INFINITY : Math.fround(dot / magnitude);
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

function pushScoredNode<T>(
  heap: T[],
  value: T,
  compare: (left: T, right: T) => number,
): void {
  heap.push(value);
  let child = heap.length - 1;
  while (child > 0) {
    const parent = (child - 1) >>> 1;
    const parentValue = heap[parent]!;
    if (compare(value, parentValue) >= 0) break;
    heap[child] = parentValue;
    child = parent;
  }
  heap[child] = value;
}

function popScoredNode<T>(
  heap: T[],
  compare: (left: T, right: T) => number,
): T | undefined {
  if (heap.length === 0) return undefined;
  const first = heap[0]!;
  const last = heap.pop()!;
  if (heap.length === 0) return first;
  let parent = 0;
  while (true) {
    const left = parent * 2 + 1;
    if (left >= heap.length) break;
    const right = left + 1;
    const bestChild = right < heap.length && compare(heap[right]!, heap[left]!) < 0 ? right : left;
    const childValue = heap[bestChild]!;
    if (compare(last, childValue) <= 0) break;
    heap[parent] = childValue;
    parent = bestChild;
  }
  heap[parent] = last;
  return first;
}

function searchLayer(
  index: HnswVectorFieldIndex,
  query: number[] | QuantizedHnswVector,
  entryPoint: string,
  ef: number,
  layer: number,
): ScoredNode[] {
  const entry = nodeFor(index, entryPoint);
  if (!entry || ef < 1) return [];
  const initial = { key: entryPoint, score: scoreVectors(query, entry.vector, index) };
  const candidates = [initial];
  const results = [initial];
  const worstFirst = (left: ScoredNode, right: ScoredNode): number => sortScoredNodes(right, left);
  const visited = new Set([entryPoint]);
  while (candidates.length > 0) {
    const candidate = popScoredNode(candidates, sortScoredNodes)!;
    if (results.length >= ef && candidate.score < results[0]!.score) break;
    const current = nodeFor(index, candidate.key);
    if (!current) continue;
    for (const neighborKey of current.neighbors.get(layer) ?? []) {
      if (visited.has(neighborKey)) continue;
      visited.add(neighborKey);
      const neighbor = nodeFor(index, neighborKey);
      if (!neighbor) continue;
      const scored = { key: neighborKey, score: scoreVectors(query, neighbor.vector, index) };
      if (results.length < ef || sortScoredNodes(scored, results[0]!) < 0) {
        pushScoredNode(candidates, scored, sortScoredNodes);
        if (results.length < ef) {
          pushScoredNode(results, scored, worstFirst);
        } else {
          popScoredNode(results, worstFirst);
          pushScoredNode(results, scored, worstFirst);
        }
      }
    }
  }
  return results.sort(sortScoredNodes);
}

function greedyAtLayer(
  index: HnswVectorFieldIndex,
  query: number[] | QuantizedHnswVector,
  entryPoint: string,
  layer: number,
): string {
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
  target: number[] | QuantizedHnswVector,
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

function insertNode(index: HnswVectorFieldIndex, documentId: string, vector: number[] | QuantizedHnswVector): void {
  const key = String(index.nextNodeKey++);
  const level = deterministicLevel(`${documentId}\u0000${key}`, index.maxConnections);
  const storedVector = Array.isArray(vector)
    ? index.quantizationBits === 0 ? [...vector] : quantizeVector(vector, index.quantizationBits)
    : vector.bits === index.quantizationBits && index.quantizationBits !== 0
      ? copyStoredVector(vector)
      : index.quantizationBits === 0
        ? vectorValues(vector)
        : quantizeVector(vectorValues(vector), index.quantizationBits);
  const node: HnswVectorNode = { key, documentId, vector: storedVector, level, neighbors: new Map() };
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
  indexType: string,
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
    && fieldIndex.indexType === indexType
    && fieldIndex.maxConnections === normalizedConnections
    && fieldIndex.efConstruction === normalizedConstruction;
  if (!fieldIndex || !configMatches) {
    const previous = fieldIndex;
    fieldIndex = createFieldIndex(similarity, elementType, dimensions, indexType, normalizedConnections, normalizedConstruction);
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
  index.vectorDocumentSequenceNumbers.delete(documentId);
  const owner = index.vectorSegmentOwners.get(documentId);
  if (owner) {
    owner.liveDocumentCount = Math.max(0, owner.liveDocumentCount - 1);
    index.vectorSegmentOwners.delete(documentId);
  }
  for (const fieldIndex of index.vectorFields.values()) {
    fieldIndex.activeNodeByDocument.delete(documentId);
    const staleCount = fieldIndex.nodes.size - fieldIndex.activeNodeByDocument.size;
    if (staleCount > Math.max(1_000, fieldIndex.activeNodeByDocument.size)) compactFieldIndex(fieldIndex);
  }
  for (const [field, fieldIndex] of index.diskBbqFields) {
    removeDiskBbqVectorFromField(fieldIndex, documentId);
    if (fieldIndex.clusters.size === 0) index.diskBbqFields.delete(field);
  }
}

const OSQ_MINIMUM_MSE_GRID: ReadonlyArray<readonly [number, number]> = [
  [-0.798, 0.798],
  [-1.493, 1.493],
  [-2.051, 2.051],
  [-2.514, 2.514],
  [-2.916, 2.916],
  [-3.278, 3.278],
  [-3.611, 3.611],
];

function normalizeVector(vector: number[]): number[] {
  const magnitude = Math.fround(Math.sqrt(vectorSquaredMagnitude(vector)));
  return magnitude === 0 ? [...vector] : vector.map((value) => Math.fround(Math.fround(value) / magnitude));
}

function prepareDiskBbqVector(vector: number[], similarity: string): number[] {
  return similarity === "cosine" ? normalizeVector(vector) : [...vector];
}

function packQuantizedLevels(levels: number[], bits: number): Uint8Array {
  if (bits === 7) return Uint8Array.from(levels);
  const packed = new Uint8Array(Math.ceil(levels.length * bits / 8));
  for (let dimension = 0; dimension < levels.length; dimension += 1) {
    const value = levels[dimension]!;
    const bitOffset = dimension * bits;
    for (let bit = 0; bit < bits; bit += 1) {
      if ((value & (1 << bit)) === 0) continue;
      const offset = bitOffset + bit;
      packed[offset >>> 3] = packed[offset >>> 3]! | (1 << (offset & 7));
    }
  }
  return packed;
}

function unpackQuantizedLevel(vector: Pick<DiskBbqQuantizedVector, "bits" | "values">, dimension: number): number {
  if (vector.bits === 7) return vector.values[dimension]!;
  const bitOffset = dimension * vector.bits;
  let value = 0;
  for (let bit = 0; bit < vector.bits; bit += 1) {
    const offset = bitOffset + bit;
    if ((vector.values[offset >>> 3]! & (1 << (offset & 7))) !== 0) value |= 1 << bit;
  }
  return value;
}

function quantizeOsq(
  vector: number[],
  centroid: number[],
  bits: number,
  similarity: string,
  clusterId: number,
  centroidId: number,
): DiskBbqQuantizedVector {
  const centered = vector.map((value, dimension) => Math.fround(Math.fround(value) - Math.fround(centroid[dimension]!)));
  let mean = 0;
  let variance = 0;
  let normSquared = 0;
  let minimum = Number.POSITIVE_INFINITY;
  let maximum = Number.NEGATIVE_INFINITY;
  let centroidDot = 0;
  for (let dimension = 0; dimension < vector.length; dimension += 1) {
    const value = centered[dimension]!;
    if (similarity !== "l2_norm") {
      centroidDot = float32MultiplyAdd(centroidDot, Math.fround(vector[dimension]!), Math.fround(centroid[dimension]!));
    }
    minimum = Math.min(minimum, value);
    maximum = Math.max(maximum, value);
    normSquared = float32MultiplyAdd(normSquared, value, value);
    const delta = value - mean;
    mean += delta / (dimension + 1);
    variance += delta * (value - mean);
  }
  variance /= Math.max(1, vector.length);
  const grid = OSQ_MINIMUM_MSE_GRID[bits - 1];
  const points = 1 << bits;
  const interval: [number, number] = [
    Math.max(minimum, Math.min(maximum, grid![0] * Math.sqrt(variance) + mean)),
    Math.max(minimum, Math.min(maximum, grid![1] * Math.sqrt(variance) + mean)),
  ];
  const clamp = (value: number, lower: number, upper: number): number => Math.max(lower, Math.min(upper, value));
  const loss = (lower: number, upper: number): number => {
    const step = (upper - lower) / (points - 1);
    if (step === 0) return 0;
    let parallelError = 0;
    let totalError = 0;
    for (const value of centered) {
      const dequantized = lower + step * Math.round((clamp(value, lower, upper) - lower) / step);
      const error = value - dequantized;
      parallelError += value * error;
      totalError += error * error;
    }
    return 0.9 * parallelError * parallelError / normSquared + 0.1 * totalError;
  };
  let currentLoss = loss(interval[0], interval[1]);
  const scale = 0.9 / normSquared;
  if (Number.isFinite(scale) && interval[1] > interval[0]) {
    for (let iteration = 0; iteration < 5; iteration += 1) {
      const stepInverse = (points - 1) / (interval[1] - interval[0]);
      let daa = 0;
      let dab = 0;
      let dbb = 0;
      let dax = 0;
      let dbx = 0;
      for (const value of centered) {
        const code = Math.round((clamp(value, interval[0], interval[1]) - interval[0]) * stepInverse);
        const fraction = code / (points - 1);
        daa += (1 - fraction) * (1 - fraction);
        dab += (1 - fraction) * fraction;
        dbb += fraction * fraction;
        dax += value * (1 - fraction);
        dbx += value * fraction;
      }
      const m0 = scale * dax * dax + 0.1 * daa;
      const m1 = scale * dax * dbx + 0.1 * dab;
      const m2 = scale * dbx * dbx + 0.1 * dbb;
      const determinant = m0 * m2 - m1 * m1;
      if (determinant === 0) break;
      const optimizedLower = (m2 * dax - m1 * dbx) / determinant;
      const optimizedUpper = (m0 * dbx - m1 * dax) / determinant;
      if (!Number.isFinite(optimizedLower) || !Number.isFinite(optimizedUpper)) break;
      if (Math.abs(interval[0] - optimizedLower) < 1e-8 && Math.abs(interval[1] - optimizedUpper) < 1e-8) break;
      if (optimizedUpper < optimizedLower) break;
      const optimizedLoss = loss(optimizedLower, optimizedUpper);
      if (optimizedLoss > currentLoss) break;
      interval[0] = optimizedLower;
      interval[1] = optimizedUpper;
      currentLoss = optimizedLoss;
    }
  }
  const levels = centered.map((value) => {
    if (interval[1] === interval[0]) return 0;
    const step = (interval[1] - interval[0]) / (points - 1);
    return Math.max(0, Math.min(points - 1, Math.round((clamp(value, interval[0], interval[1]) - interval[0]) / step)));
  });
  let quantizedComponentSum = 0;
  for (const level of levels) quantizedComponentSum += level;
  return {
    bits,
    dimensions: vector.length,
    clusterId,
    centroidId,
    values: packQuantizedLevels(levels, bits),
    lowerInterval: interval[0],
    upperInterval: interval[1],
    additionalCorrection: similarity === "l2_norm" ? normSquared : centroidDot,
    quantizedComponentSum,
  };
}

function quantizedDiskBbqValues(vector: DiskBbqQuantizedVector, centroid: number[]): number[] {
  const levels = (1 << vector.bits) - 1;
  const step = (vector.upperInterval - vector.lowerInterval) / levels;
  return Array.from({ length: vector.dimensions }, (_, dimension) => (
    unpackQuantizedLevel(vector, dimension) * step + vector.lowerInterval + centroid[dimension]!
  ));
}

function diskBbqRepresentation(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  clusterId: number,
): DiskBbqQuantizedVector | undefined {
  return fieldIndex.vectors.get(documentId)?.find((vector) => vector.clusterId === clusterId);
}

function setDiskBbqRepresentation(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  vector: DiskBbqQuantizedVector,
): void {
  const representations = fieldIndex.vectors.get(documentId) ?? [];
  const existing = representations.findIndex((entry) => entry.clusterId === vector.clusterId);
  if (existing === -1) representations.push(vector);
  else representations[existing] = vector;
  fieldIndex.vectors.set(documentId, representations);
}

function updateDiskBbqCentroidGraph(
  fieldIndex: DiskBbqVectorFieldIndex,
  cluster: DiskBbqVectorCluster,
  refreshTopology = false,
): void {
  const documentId = String(cluster.id);
  const graph = fieldIndex.centroidGraph;
  if (graph.activeNodeByDocument.size === 0) {
    if (fieldIndex.clusters.size < MIN_DISK_BBQ_CENTROID_GRAPH_SIZE) return;
    for (const candidate of fieldIndex.clusters.values()) insertNode(graph, String(candidate.id), candidate.centroid);
    const staleCount = graph.nodes.size - graph.activeNodeByDocument.size;
    if (staleCount > Math.max(1_000, graph.activeNodeByDocument.size)) compactFieldIndex(graph);
    return;
  }
  const activeKey = graph.activeNodeByDocument.get(documentId);
  const activeNode = activeKey === undefined ? undefined : graph.nodes.get(activeKey);
  if (activeNode && !refreshTopology) {
    activeNode.vector = [...cluster.centroid];
    return;
  }
  insertNode(graph, documentId, cluster.centroid);
  const staleCount = graph.nodes.size - graph.activeNodeByDocument.size;
  if (staleCount > Math.max(1_000, graph.activeNodeByDocument.size)) compactFieldIndex(graph);
}

function removeDiskBbqCentroidFromGraph(
  fieldIndex: DiskBbqVectorFieldIndex,
  clusterId: number,
): void {
  const graph = fieldIndex.centroidGraph;
  graph.activeNodeByDocument.delete(String(clusterId));
  const staleCount = graph.nodes.size - graph.activeNodeByDocument.size;
  if (staleCount > Math.max(1_000, graph.activeNodeByDocument.size)) compactFieldIndex(graph);
}

function removeDiskBbqRepresentation(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  clusterId: number,
): DiskBbqQuantizedVector | undefined {
  const representations = fieldIndex.vectors.get(documentId);
  const position = representations?.findIndex((vector) => vector.clusterId === clusterId) ?? -1;
  if (!representations || position < 0) return undefined;
  const [vector] = representations.splice(position, 1);
  if (representations.length === 0) fieldIndex.vectors.delete(documentId);

  const cluster = fieldIndex.clusters.get(clusterId);
  const centroid = cluster?.quantizationCentroids.get(vector!.centroidId);
  if (cluster) {
    cluster.documentIds.delete(documentId);
    cluster.overspillDocumentIds.delete(documentId);
  }
  if (centroid) {
    centroid.documentIds.delete(documentId);
    centroid.trainingVectors.delete(documentId);
    if (centroid.documentIds.size === 0) cluster!.quantizationCentroids.delete(centroid.id);
  }
  return vector;
}

function removeDiskBbqClusterIfUnused(
  fieldIndex: DiskBbqVectorFieldIndex,
  cluster: DiskBbqVectorCluster | undefined,
): void {
  if (!cluster || cluster.documentIds.size > 0 || cluster.overspillDocumentIds.size > 0) return;
  fieldIndex.clusters.delete(cluster.id);
  removeDiskBbqCentroidFromGraph(fieldIndex, cluster.id);
}

function refreshDiskBbqClusterCentroid(
  fieldIndex: DiskBbqVectorFieldIndex,
  cluster: DiskBbqVectorCluster,
): void {
  if (cluster.documentIds.size > 0) {
    cluster.centroid = cluster.sums.map((sum) => Math.fround(sum / cluster.documentIds.size));
  } else if (cluster.overspillDocumentIds.size > 0) {
    const vectors = [...cluster.overspillDocumentIds].flatMap((documentId) => {
      const encoded = diskBbqRepresentation(fieldIndex, documentId, cluster.id);
      const centroid = encoded && cluster.quantizationCentroids.get(encoded.centroidId);
      return encoded && centroid ? [quantizedDiskBbqValues(encoded, centroid.values)] : [];
    });
    if (vectors.length > 0) cluster.centroid = meanVector(vectors, fieldIndex.dimensions);
  }
  updateDiskBbqCentroidGraph(fieldIndex, cluster);
}

function removeDiskBbqVectorFromField(fieldIndex: DiskBbqVectorFieldIndex, documentId: string): void {
  const clusterId = fieldIndex.clusterByDocument.get(documentId);
  const cluster = clusterId === undefined ? undefined : fieldIndex.clusters.get(clusterId);
  const vector = clusterId === undefined ? undefined : diskBbqRepresentation(fieldIndex, documentId, clusterId);
  fieldIndex.clusterByDocument.delete(documentId);
  const centroid = cluster && vector ? cluster.quantizationCentroids.get(vector.centroidId) : undefined;
  const decoded = centroid && vector ? quantizedDiskBbqValues(vector, centroid.values) : [];
  if (clusterId !== undefined) removeDiskBbqRepresentation(fieldIndex, documentId, clusterId);
  if (cluster && vector) {
    for (let dimension = 0; dimension < fieldIndex.dimensions; dimension += 1) {
      const value = Math.fround(decoded[dimension] ?? 0);
      cluster.sums[dimension] = float32Add(cluster.sums[dimension]!, -value);
      cluster.squaredSums[dimension] = float32Add(cluster.squaredSums[dimension]!, -float32Multiply(value, value));
    }
  }
  const overspillClusterId = fieldIndex.overspillClusterByDocument.get(documentId);
  fieldIndex.overspillClusterByDocument.delete(documentId);
  const overspillCluster = overspillClusterId === undefined ? undefined : fieldIndex.clusters.get(overspillClusterId);
  if (overspillClusterId !== undefined) removeDiskBbqRepresentation(fieldIndex, documentId, overspillClusterId);
  if (overspillCluster && overspillClusterId !== clusterId
    && (overspillCluster.documentIds.size > 0 || overspillCluster.overspillDocumentIds.size > 0)) {
    refreshDiskBbqClusterCentroid(fieldIndex, overspillCluster);
  }
  if (overspillCluster && overspillClusterId !== clusterId) removeDiskBbqClusterIfUnused(fieldIndex, overspillCluster);
  if (cluster) refreshDiskBbqClusterCentroid(fieldIndex, cluster);
  removeDiskBbqClusterIfUnused(fieldIndex, cluster);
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

type DiskBbqConfiguration = Omit<DiskBbqVectorFieldIndex,
  "nextClusterId" | "quantizationGroupSize" | "centroidGraph" | "clusters" | "vectors"
  | "clusterByDocument" | "overspillClusterByDocument">;

function createDiskBbqFieldIndex(configuration: DiskBbqConfiguration): DiskBbqVectorFieldIndex {
  return {
    ...configuration,
    nextClusterId: 0,
    quantizationGroupSize: 64,
    centroidGraph: createFieldIndex("l2_norm", "float", configuration.dimensions, "hnsw", 8, 150),
    clusters: new Map(),
    vectors: new Map(),
    clusterByDocument: new Map(),
    overspillClusterByDocument: new Map(),
  };
}

function meanVector(vectors: Iterable<number[]>, dimensions: number): number[] {
  const sums = new Array<number>(dimensions).fill(0);
  let count = 0;
  for (const vector of vectors) {
    count += 1;
    for (let dimension = 0; dimension < dimensions; dimension += 1) {
      sums[dimension] = float32Add(sums[dimension]!, Math.fround(vector[dimension]!));
    }
  }
  return sums.map((sum) => Math.fround(sum / Math.max(1, count)));
}

function createDiskBbqQuantizationCentroid(
  cluster: DiskBbqVectorCluster,
  values: number[],
): DiskBbqVectorCentroid {
  const dotProduct = vectorSquaredMagnitude(values);
  const centroid: DiskBbqVectorCentroid = {
    id: cluster.nextQuantizationCentroidId++,
    values: [...values],
    dotProduct,
    sealed: false,
    documentIds: new Set(),
    trainingVectors: new Map(),
  };
  cluster.quantizationCentroids.set(centroid.id, centroid);
  return centroid;
}

function reencodeDiskBbqQuantizationCentroid(
  fieldIndex: DiskBbqVectorFieldIndex,
  cluster: DiskBbqVectorCluster,
  centroid: DiskBbqVectorCentroid,
): void {
  if (centroid.trainingVectors.size === 0) return;
  centroid.values = meanVector(centroid.trainingVectors.values(), fieldIndex.dimensions);
  centroid.dotProduct = vectorSquaredMagnitude(centroid.values);
  for (const [documentId, vector] of centroid.trainingVectors) {
    setDiskBbqRepresentation(fieldIndex, documentId, quantizeOsq(
      vector,
      centroid.values,
      fieldIndex.bits,
      fieldIndex.similarity,
      cluster.id,
      centroid.id,
    ));
  }
  centroid.trainingVectors.clear();
  centroid.sealed = true;
}

function vectorDistanceSquared(left: number[], right: number[]): number {
  let distance = 0;
  for (let dimension = 0; dimension < left.length; dimension += 1) {
    const difference = Math.fround(Math.fround(left[dimension]!) - Math.fround(right[dimension]!));
    distance = float32MultiplyAdd(distance, difference, difference);
  }
  return distance;
}

function selectNearestDiskBbqCandidates<T>(
  candidates: T[],
  maximum: number,
  compare: (left: T, right: T) => number,
): T[] {
  const requestedCount = Math.trunc(maximum);
  const count = Math.min(candidates.length, Math.max(0, requestedCount || 0));
  if (count === 0) return [];
  if (count === candidates.length) return candidates.sort(compare);

  const medianIndex = (left: number, middle: number, right: number): number => {
    const leftMiddle = compare(candidates[left]!, candidates[middle]!);
    const middleRight = compare(candidates[middle]!, candidates[right]!);
    const leftRight = compare(candidates[left]!, candidates[right]!);
    if (leftMiddle < 0) {
      if (middleRight < 0) return middle;
      return leftRight < 0 ? right : left;
    }
    if (leftRight < 0) return left;
    return middleRight < 0 ? right : middle;
  };
  const partition = (left: number, right: number, pivotIndex: number): number => {
    const pivot = candidates[pivotIndex]!;
    [candidates[pivotIndex], candidates[right]] = [candidates[right]!, candidates[pivotIndex]!];
    let next = left;
    for (let position = left; position < right; position += 1) {
      if (compare(candidates[position]!, pivot) < 0) {
        [candidates[next], candidates[position]] = [candidates[position]!, candidates[next]!];
        next += 1;
      }
    }
    [candidates[next], candidates[right]] = [candidates[right]!, candidates[next]!];
    return next;
  };

  const target = count - 1;
  let left = 0;
  let right = candidates.length - 1;
  while (left < right) {
    const middle = left + Math.floor((right - left) / 2);
    const selected = partition(left, right, medianIndex(left, middle, right));
    if (selected === target) break;
    if (selected < target) left = selected + 1;
    else right = selected - 1;
  }
  return candidates.slice(0, count).sort(compare);
}

function nearestDiskBbqClusters(
  fieldIndex: DiskBbqVectorFieldIndex,
  query: number[],
  maximum: number,
  eligibleClusterIds?: ReadonlySet<string>,
): DiskBbqVectorCluster[] {
  if (maximum <= 0) return [];
  const graph = fieldIndex.centroidGraph;
  if (graph.activeNodeByDocument.size < MIN_DISK_BBQ_CENTROID_GRAPH_SIZE) {
    const candidates = [...fieldIndex.clusters.values()]
      .filter((cluster) => eligibleClusterIds === undefined || eligibleClusterIds.has(String(cluster.id)))
      .map((cluster) => ({ cluster, distance: vectorDistanceSquared(query, cluster.centroid) }));
    return selectNearestDiskBbqCandidates(
      candidates,
      maximum,
      (left, right) => left.distance - right.distance || left.cluster.id - right.cluster.id,
    )
      .map(({ cluster }) => cluster);
  }
  return searchHnswVectorField(
    graph,
    query,
    Math.min(graph.activeNodeByDocument.size, maximum * 2),
    eligibleClusterIds,
  ).slice(0, maximum).flatMap(({ documentId }) => {
    const cluster = fieldIndex.clusters.get(Number(documentId));
    return cluster ? [cluster] : [];
  });
}

function clusterDispersion(cluster: DiskBbqVectorCluster): number {
  const count = cluster.documentIds.size;
  if (count < 2) return 0;
  let dispersion = 0;
  for (let dimension = 0; dimension < cluster.sums.length; dimension += 1) {
    const meanSquare = Math.fround(float32Multiply(cluster.sums[dimension]!, cluster.sums[dimension]!) / count);
    dispersion = float32Add(dispersion, float32Add(cluster.squaredSums[dimension]!, -meanSquare));
  }
  return Math.max(0, dispersion);
}

function rebuildDiskBbqCluster(
  fieldIndex: DiskBbqVectorFieldIndex,
  entries: Array<{ documentId: string; vector: number[] }>,
  centroidOverride?: number[],
): void {
  if (entries.length === 0) return;
  const centroidValues = centroidOverride
    ? [...centroidOverride]
    : meanVector(entries.map(({ vector }) => vector), fieldIndex.dimensions);
  const cluster: DiskBbqVectorCluster = {
    id: fieldIndex.nextClusterId++,
    centroid: [...centroidValues],
    sums: new Array<number>(fieldIndex.dimensions).fill(0),
    squaredSums: new Array<number>(fieldIndex.dimensions).fill(0),
    documentIds: new Set(),
    overspillDocumentIds: new Set(),
    nextQuantizationCentroidId: 0,
    quantizationCentroids: new Map(),
  };
  fieldIndex.clusters.set(cluster.id, cluster);
  updateDiskBbqCentroidGraph(fieldIndex, cluster);
  const quantizationCentroid = createDiskBbqQuantizationCentroid(cluster, centroidValues);
  quantizationCentroid.sealed = true;
  for (const { documentId, vector } of entries) {
    cluster.documentIds.add(documentId);
    quantizationCentroid.documentIds.add(documentId);
    for (let dimension = 0; dimension < fieldIndex.dimensions; dimension += 1) {
      const value = Math.fround(vector[dimension]!);
      cluster.sums[dimension] = float32Add(cluster.sums[dimension]!, value);
      cluster.squaredSums[dimension] = float32MultiplyAdd(cluster.squaredSums[dimension]!, value, value);
    }
    setDiskBbqRepresentation(fieldIndex, documentId, quantizeOsq(
      vector,
      quantizationCentroid.values,
      fieldIndex.bits,
      fieldIndex.similarity,
      cluster.id,
      quantizationCentroid.id,
    ));
    fieldIndex.clusterByDocument.set(documentId, cluster.id);
  }
}

interface DiskBbqTrainingVector {
  documentId: string;
  vector: number[];
}

function javaRandom(seed: bigint): {
  nextDouble: () => number;
  nextFloat: () => number;
  nextInt: (bound: number) => number;
} {
  const multiplier = 0x5deece66dn;
  const addend = 0xbn;
  const mask = (1n << 48n) - 1n;
  let state = (seed ^ multiplier) & mask;
  const next = (bits: number): number => {
    state = (state * multiplier + addend) & mask;
    return Number(state >> BigInt(48 - bits));
  };
  return {
    nextDouble: () => (next(26) * 2 ** 27 + next(27)) / 2 ** 53,
    nextFloat: () => next(24) / 2 ** 24,
    nextInt: (bound) => {
      if (!Number.isSafeInteger(bound) || bound <= 0) throw new RangeError("random bound must be positive");
      if ((bound & (bound - 1)) === 0) return Math.floor(bound * next(31) / 2 ** 31);
      while (true) {
        const bits = next(31);
        const value = bits % bound;
        if (bits - value + (bound - 1) < 2 ** 31) return value;
      }
    },
  };
}

function initialDiskBbqTrainingCentroids(entries: DiskBbqTrainingVector[], count: number): number[][] {
  const random = javaRandom(42n);
  const centroids: number[][] = [];
  for (let position = 0; position < entries.length; position += 1) {
    if (position < count) {
      centroids.push([...entries[position]!.vector]);
    } else if (random.nextDouble() < count / position) {
      centroids[random.nextInt(count)] = [...entries[position]!.vector];
    }
  }
  return centroids;
}

interface DiskBbqQuantileEstimator {
  min: number;
  max: number;
  precision: number;
  estimate: number;
  step: number;
  sign: number;
  random: ReturnType<typeof javaRandom>;
}

function createDiskBbqQuantileEstimator(maximum: number): DiskBbqQuantileEstimator {
  return { min: 0, max: maximum, precision: 0.0001, estimate: -1, step: 0, sign: 1, random: javaRandom(42n) };
}

function updateDiskBbqQuantileEstimate(estimator: DiskBbqQuantileEstimator, value: number): void {
  const bounded = Math.min(estimator.max, Math.max(estimator.min, value));
  const range = (estimator.max - estimator.min) * estimator.precision;
  const quantized = range === 0 ? 0 : Math.round((bounded - estimator.min) / range);
  if (estimator.estimate === -1) {
    estimator.estimate = quantized;
    return;
  }
  const random = estimator.random.nextFloat();
  if (quantized > estimator.estimate && random > 0.5) {
    estimator.step += estimator.sign > 0 ? 1 : -1;
    estimator.estimate += estimator.step > 0 ? estimator.step : 1;
    if (estimator.estimate > quantized) {
      estimator.step += quantized - estimator.estimate;
      estimator.estimate = quantized;
    }
    if (estimator.sign < 0 && estimator.step > 1) estimator.step = 1;
    estimator.sign = 1;
  } else if (quantized < estimator.estimate && random > 0.5) {
    estimator.step += estimator.sign < 0 ? 1 : -1;
    estimator.estimate -= estimator.step > 0 ? estimator.step : 1;
    if (estimator.estimate < quantized) {
      estimator.step += estimator.estimate - quantized;
      estimator.estimate = quantized;
    }
    if (estimator.sign > 0 && estimator.step > 1) estimator.step = 1;
    estimator.sign = -1;
  }
}

function diskBbqQuantileEstimate(estimator: DiskBbqQuantileEstimator): number {
  return estimator.estimate * ((estimator.max - estimator.min) * estimator.precision) + estimator.min;
}

const diskBbqFloatScratch = new Float32Array(1);
const diskBbqBitsScratch = new Uint32Array(diskBbqFloatScratch.buffer);

function diskBbqFloat32FromBits(bits: number): number {
  diskBbqBitsScratch[0] = bits >>> 0;
  return diskBbqFloatScratch[0]!;
}

function diskBbqFloat32Bits(value: number): number {
  diskBbqFloatScratch[0] = value;
  return diskBbqBitsScratch[0]!;
}

export function bfloat16ToFloat(bits: number): number {
  return diskBbqFloat32FromBits((bits & 0xffff) << 16);
}

export function floatToBfloat16Bits(value: number): number {
  const bits = diskBbqFloat32Bits(value);
  const roundingBias = 0x7fff + ((bits >>> 16) & 1);
  return ((bits + roundingBias) >>> 16) & 0xffff;
}

export function roundBfloat16Vector(vector: number[]): number[] {
  return vector.map((value) => bfloat16ToFloat(floatToBfloat16Bits(value)));
}

export function storedDenseVector(value: unknown, elementType = "float", dimensions?: number): number[] | undefined {
  const vector = numericVector(value, elementType, dimensions);
  if (!vector) return undefined;
  return elementType === "bfloat16" ? roundBfloat16Vector(vector) : vector;
}

export function vectorSquaredMagnitude(vector: number[]): number {
  let magnitudeSquared = 0;
  for (const value of vector) {
    const floatValue = Math.fround(value);
    magnitudeSquared = float32MultiplyAdd(magnitudeSquared, floatValue, floatValue);
  }
  return magnitudeSquared;
}

export function isUnitVector(vector: number[], elementType = "float"): boolean {
  const tolerance = elementType === "bfloat16" ? 0.02 : 1e-3;
  return Math.abs(vectorSquaredMagnitude(vector) - 1) < tolerance;
}

function diskBbqLog2Nqt(value: number): number {
  const bits = diskBbqFloat32Bits(value);
  const exponent = ((bits >>> 23) & 0xff) - 126;
  const mantissaBits = (bits & 0x007fffff) | (126 << 23);
  const mantissa = diskBbqFloat32FromBits(mantissaBits);
  return Math.fround(2 * (mantissa - 1) + exponent);
}

function diskBbqPow2Nqt(exponent: number): number {
  const power = Math.max(-30, Math.min(30, Math.floor(Math.fround(exponent + 1))));
  const mantissa = Math.fround(Math.fround(Math.fround(exponent - power) * 0.5) + 1);
  const powerOfTwo = diskBbqFloat32FromBits((power + 127) << 23);
  return Math.fround(Math.max(Math.fround(mantissa * powerOfTwo), 0));
}

function log2SumExpDifferences(values: number[], costs: number[], temperature: number): number {
  let maximum = Number.NEGATIVE_INFINITY;
  const scaledDifferences = new Array<number>(costs.length);
  for (let index = 0; index < costs.length; index += 1) {
    const scaled = Math.fround(Math.fround(values[index]! - costs[index]!) / temperature);
    scaledDifferences[index] = scaled;
    maximum = Math.max(maximum, scaled);
  }
  if (!Number.isFinite(maximum)) return maximum;
  let sum = 0;
  for (let index = 0; index < costs.length; index += 1) {
    sum = Math.fround(sum + diskBbqPow2Nqt(Math.fround(scaledDifferences[index]! - maximum)));
  }
  return Math.fround(maximum + diskBbqLog2Nqt(sum));
}

function diskBbqSinkhornAssignments(distances: number[][], temperature: number): number[][] {
  const rows = distances.length;
  const columns = distances[0]!.length;
  const rowSums = new Array<number>(rows).fill(0);
  const columnSums = new Array<number>(columns).fill(0);
  const rowTarget = Math.fround(-temperature * diskBbqLog2Nqt(rows));
  const columnTarget = Math.fround(-temperature * diskBbqLog2Nqt(columns));
  for (let iteration = 0; iteration < 2; iteration += 1) {
    for (let row = 0; row < rows; row += 1) {
      rowSums[row] = Math.fround(Math.fround(-temperature * log2SumExpDifferences(columnSums, distances[row]!, temperature)) + rowTarget);
    }
    for (let column = 0; column < columns; column += 1) {
      const costs = distances.map((row) => row[column]!);
      columnSums[column] = Math.fround(Math.fround(-temperature * log2SumExpDifferences(rowSums, costs, temperature)) + columnTarget);
    }
  }
  return distances.map((row, rowIndex) => row.map((cost, columnIndex) => (
    diskBbqPow2Nqt(Math.fround(Math.fround(rowSums[rowIndex]! + columnSums[columnIndex]! - cost) / temperature))
  )));
}

function sampleDiskBbqTrainingBatch(
  entries: DiskBbqTrainingVector[],
  count: number,
  seed: number,
): DiskBbqTrainingVector[] {
  if (count >= entries.length) return entries;
  const selected = Array.from({ length: count }, (_, index) => index);
  const random = javaRandom(BigInt(seed));
  for (let position = count; position < entries.length; position += 1) {
    const candidate = random.nextInt(position + 1);
    if (candidate < count) selected[candidate] = position;
  }
  selected.sort((left, right) => left - right);
  return selected.map((position) => entries[position]!);
}

function trainDiskBbqCentroids(
  entries: DiskBbqTrainingVector[],
  initialCentroids: number[][],
): DiskBbqTrainingVector[][] {
  const centroids = initialCentroids.map((centroid) => [...centroid]);
  const count = centroids.length;
  if (count <= 1) return [entries];
  const sampleSize = Math.min(count * 64, entries.length);
  const batchSize = Math.min(count * 2, entries.length);
  const cumulativeClusterWeights = new Array<number>(count).fill(0);
  let previousCentroids = centroids.map((centroid) => [...centroid]);
  let temperatureScale = 0.01;
  let sampleSeed = 0;
  let quantileEstimator: DiskBbqQuantileEstimator | undefined;

  for (let epoch = 0; epoch < 2; epoch += 1) {
    for (let batch = 0; batch < sampleSize; batch += batchSize) {
      const vectors = sampleDiskBbqTrainingBatch(entries, batchSize, sampleSeed++);
      const distances = vectors.map(({ vector }) => centroids.map((centroid) => vectorDistanceSquared(vector, centroid)));
      if (!quantileEstimator) {
        let maximumDistance = 0;
        for (const row of distances) for (const distance of row) maximumDistance = Math.max(maximumDistance, distance);
        quantileEstimator = createDiskBbqQuantileEstimator(maximumDistance);
      }
      for (const row of distances) for (const distance of row) updateDiskBbqQuantileEstimate(quantileEstimator, distance);
      const temperature = Math.max(temperatureScale * diskBbqQuantileEstimate(quantileEstimator), 1e-5);
      const assignments = diskBbqSinkhornAssignments(distances, temperature);
      const batchWeights = new Array<number>(count).fill(0);
      const batchSums = centroids.map((centroid) => new Array<number>(centroid.length).fill(0));
      for (let row = 0; row < vectors.length; row += 1) {
        const vector = vectors[row]!.vector;
        for (let centroid = 0; centroid < count; centroid += 1) {
          const weight = assignments[row]![centroid]!;
          if (weight <= 1e-7) continue;
          batchWeights[centroid] = float32Add(batchWeights[centroid]!, weight);
          for (let dimension = 0; dimension < vector.length; dimension += 1) {
            batchSums[centroid]![dimension] = float32MultiplyAdd(
              batchSums[centroid]![dimension]!,
              weight,
              Math.fround(vector[dimension]!),
            );
          }
        }
      }
      for (let centroid = 0; centroid < count; centroid += 1) {
        const batchWeight = batchWeights[centroid]!;
        if (batchWeight <= 0) continue;
        const scaledBatchWeight = float32Multiply(batchWeight, count);
        cumulativeClusterWeights[centroid] = float32Add(cumulativeClusterWeights[centroid]!, scaledBatchWeight);
        const learningRate = Math.fround(scaledBatchWeight / cumulativeClusterWeights[centroid]!);
        const normalizedLearningRate = Math.fround(learningRate / batchWeight);
        for (let dimension = 0; dimension < centroids[centroid]!.length; dimension += 1) {
          const current = centroids[centroid]![dimension]!;
          const oldWeight = Math.fround(1 - learningRate);
          centroids[centroid]![dimension] = float32Add(
            float32Multiply(normalizedLearningRate, batchSums[centroid]![dimension]!),
            float32Multiply(oldWeight, current),
          );
        }
      }
    }
    temperatureScale = float32Multiply(temperatureScale, 0.8);
    for (let centroid = 0; centroid < count; centroid += 1) {
      cumulativeClusterWeights[centroid] = float32Multiply(cumulativeClusterWeights[centroid]!, 0.9);
    }
    let differenceSquared = 0;
    let previousNormSquared = 0;
    for (let centroid = 0; centroid < count; centroid += 1) {
      for (let dimension = 0; dimension < centroids[centroid]!.length; dimension += 1) {
        const current = centroids[centroid]![dimension]!;
        const previous = previousCentroids[centroid]![dimension]!;
        const difference = Math.fround(current - previous);
        differenceSquared = float32MultiplyAdd(differenceSquared, difference, difference);
        previousNormSquared = float32MultiplyAdd(previousNormSquared, previous, previous);
      }
    }
    const convergenceThreshold = entries[0]!.vector.length < 100 ? 1e-3 : 1e-2;
    if (Math.sqrt(differenceSquared / previousNormSquared) < convergenceThreshold) break;
    previousCentroids = centroids.map((centroid) => [...centroid]);
  }

  const groups = centroids.map((): DiskBbqTrainingVector[] => []);
  for (const entry of entries) {
    let selected = 0;
    let selectedDistance = vectorDistanceSquared(entry.vector, centroids[0]!);
    for (let centroid = 1; centroid < count; centroid += 1) {
      const distance = vectorDistanceSquared(entry.vector, centroids[centroid]!);
      if (distance < selectedDistance) {
        selected = centroid;
        selectedDistance = distance;
      }
    }
    groups[selected]!.push(entry);
  }
  return groups.filter((group) => group.length > 0);
}

function nearestDiskBbqTrainingCentroids(centroids: number[][], position: number, maximum: number): number[] {
  const nearest: Array<{ index: number; distance: number }> = [];
  const compare = (left: { index: number; distance: number }, right: { index: number; distance: number }): number => (
    left.distance < right.distance ? -1 : left.distance > right.distance ? 1 : left.index - right.index
  );
  const swap = (left: number, right: number): void => {
    [nearest[left], nearest[right]] = [nearest[right]!, nearest[left]!];
  };
  const siftDown = (start: number): void => {
    let parent = start;
    while (true) {
      const left = parent * 2 + 1;
      const right = left + 1;
      let worst = parent;
      if (left < nearest.length && compare(nearest[left]!, nearest[worst]!) > 0) worst = left;
      if (right < nearest.length && compare(nearest[right]!, nearest[worst]!) > 0) worst = right;
      if (worst === parent) return;
      swap(parent, worst);
      parent = worst;
    }
  };
  for (let index = 0; index < centroids.length; index += 1) {
    if (index === position) continue;
    const candidate = { index, distance: vectorDistanceSquared(centroids[position]!, centroids[index]!) };
    if (nearest.length < maximum) {
      nearest.push(candidate);
      let child = nearest.length - 1;
      while (child > 0) {
        const parent = Math.floor((child - 1) / 2);
        if (compare(nearest[child]!, nearest[parent]!) <= 0) break;
        swap(child, parent);
        child = parent;
      }
    } else if (compare(candidate, nearest[0]!) < 0) {
      nearest[0] = candidate;
      siftDown(0);
    }
  }
  return nearest.sort(compare).map(({ index }) => index);
}

function diskBbqTrainingNeighborhoods(centroids: number[][]): number[][] | undefined {
  if (centroids.length <= 128) return undefined;
  if (centroids.length < 10_000) {
    return centroids.map((_, position) => nearestDiskBbqTrainingCentroids(centroids, position, 128));
  }
  const graph = createFieldIndex("l2_norm", "float", centroids[0]!.length, "hnsw", 8, 150);
  centroids.forEach((centroid, index) => insertNode(graph, String(index), centroid));
  return centroids.map((centroid, position) => searchHnswVectorField(graph, centroid, 256)
    .filter(({ documentId }) => documentId !== String(position))
    .slice(0, 128)
    .map(({ documentId }) => Number(documentId)));
}

interface DiskBbqTrainedCluster {
  entries: DiskBbqTrainingVector[];
  centroid: number[];
}

function refineDiskBbqTrainingVectors(
  entries: DiskBbqTrainingVector[],
  initialGroups: DiskBbqTrainingVector[][],
): DiskBbqTrainedCluster[] {
  const count = initialGroups.length;
  if (count <= 1) return initialGroups.map((group) => ({
    entries: group,
    centroid: meanVector(group.map(({ vector }) => vector), entries[0]!.vector.length),
  }));
  const centroids = initialGroups.map((group) => meanVector(group.map(({ vector }) => vector), entries[0]!.vector.length));
  const assignmentByDocument = new Map<string, number>();
  const cumulativeClusterWeights = initialGroups.map((group, cluster) => {
    for (const entry of group) assignmentByDocument.set(entry.documentId, cluster);
    return group.length;
  });
  const neighborhoods = diskBbqTrainingNeighborhoods(centroids);
  const sampleSize = Math.min(count * 32, entries.length);
  const batchSize = Math.min(count * 2, entries.length);
  const learningRateShift = Math.fround(3 * sampleSize / count);
  let sampleSeed = 0;
  let quantileEstimator: DiskBbqQuantileEstimator | undefined;

  for (let epoch = 0; epoch < 2; epoch += 1) {
    for (let batch = 0; batch < sampleSize; batch += batchSize) {
      const vectors = sampleDiskBbqTrainingBatch(entries, batchSize, sampleSeed++);
      const candidateClusters = vectors.map(({ documentId }) => {
        const primary = assignmentByDocument.get(documentId) ?? 0;
        return neighborhoods ? [primary, ...neighborhoods[primary]!] : centroids.map((_, index) => index);
      });
      const distances = vectors.map(({ vector }, row) => candidateClusters[row]!
        .map((cluster) => vectorDistanceSquared(vector, centroids[cluster]!)));
      if (!quantileEstimator) {
        let maximumDistance = 0;
        for (const row of distances) for (const distance of row) maximumDistance = Math.max(maximumDistance, distance);
        quantileEstimator = createDiskBbqQuantileEstimator(maximumDistance);
      }
      for (const row of distances) for (const distance of row) updateDiskBbqQuantileEstimate(quantileEstimator, distance);
      const regularizationWeight = Math.fround(diskBbqQuantileEstimate(quantileEstimator) * count / entries.length);
      const localAssignments = distances.map((row, position) => {
        let selected = 0;
        let selectedScore = Number.POSITIVE_INFINITY;
        for (let candidate = 0; candidate < row.length; candidate += 1) {
          const cluster = candidateClusters[position]![candidate]!;
          const score = float32Add(row[candidate]!, float32Multiply(regularizationWeight, cumulativeClusterWeights[cluster]!));
          if (score < selectedScore) {
            selected = cluster;
            selectedScore = score;
          }
        }
        return selected;
      });
      for (let position = 0; position < vectors.length; position += 1) {
        const vector = vectors[position]!.vector;
        const cluster = localAssignments[position]!;
        cumulativeClusterWeights[cluster] = float32Add(cumulativeClusterWeights[cluster]!, 1);
        const learningRate = Math.fround(1 / float32Add(cumulativeClusterWeights[cluster]!, learningRateShift));
        for (let dimension = 0; dimension < vector.length; dimension += 1) {
          const oldWeight = Math.fround(1 - learningRate);
          centroids[cluster]![dimension] = float32Add(
            float32Multiply(learningRate, Math.fround(vector[dimension]!)),
            float32Multiply(oldWeight, centroids[cluster]![dimension]!),
          );
        }
      }
    }
    for (let cluster = 0; cluster < count; cluster += 1) {
      cumulativeClusterWeights[cluster] = float32Multiply(cumulativeClusterWeights[cluster]!, 0.9);
    }
  }

  const groups = centroids.map((): DiskBbqTrainingVector[] => []);
  const changedClusters = new Set<number>();
  for (const entry of entries) {
    const primary = assignmentByDocument.get(entry.documentId) ?? 0;
    const candidates = neighborhoods ? [primary, ...neighborhoods[primary]!] : centroids.map((_, index) => index);
    let selected = candidates[0]!;
    let selectedDistance = vectorDistanceSquared(entry.vector, centroids[selected]!);
    for (let position = 1; position < candidates.length; position += 1) {
      const candidate = candidates[position]!;
      const distance = vectorDistanceSquared(entry.vector, centroids[candidate]!);
      if (distance < selectedDistance) {
        selected = candidate;
        selectedDistance = distance;
      }
    }
    groups[selected]!.push(entry);
    if (selected !== primary) {
      changedClusters.add(primary);
      changedClusters.add(selected);
    }
  }
  return groups.flatMap((group, cluster) => group.length === 0 ? [] : [{
    entries: group,
    centroid: changedClusters.has(cluster)
      ? meanVector(group.map(({ vector }) => vector), entries[0]!.vector.length)
      : centroids[cluster]!,
  }]);
}

function splitDiskBbqTrainingVectors(entries: DiskBbqTrainingVector[], targetSize: number): DiskBbqTrainingVector[][] {
  if (entries.length <= targetSize) return [entries];
  const count = Math.max(2, Math.min(128, Math.floor((entries.length + targetSize / 2) / targetSize)));
  const groups = trainDiskBbqCentroids(entries, initialDiskBbqTrainingCentroids(entries, count));
  if (groups.length <= 1) return groups;
  return groups.flatMap((group) => splitDiskBbqTrainingVectors(group, targetSize));
}

function reduceDiskBbqMergeCentroids(
  priors: DiskBbqMergeCentroidSeed[],
  targetCount: number,
): DiskBbqMergeCentroidSeed[] {
  const count = Math.min(targetCount, priors.length);
  if (count >= priors.length) return priors.map((prior) => ({
    centroid: [...prior.centroid],
    documentCount: prior.documentCount,
  }));

  const random = javaRandom(42n);
  const totalPriorDocuments = priors.reduce((sum, prior) => sum + prior.documentCount, 0);
  const selectByWeight = (weights: number[], totalWeight: number): number => {
    if (totalWeight <= 0) return random.nextInt(priors.length);
    const selectedWeight = random.nextDouble() * totalWeight;
    let cumulative = 0;
    for (let position = 0; position < weights.length; position += 1) {
      cumulative += weights[position]!;
      if (cumulative >= selectedWeight) return position;
    }
    return weights.length - 1;
  };

  const firstWeights = priors.map((prior) => prior.documentCount);
  const seeds = [priors[selectByWeight(firstWeights, totalPriorDocuments)]!.centroid.slice()];
  const minimumDistances = new Array<number>(priors.length).fill(Number.POSITIVE_INFINITY);
  const weights = new Array<number>(priors.length).fill(0);
  while (seeds.length < count) {
    const lastSeed = seeds.at(-1)!;
    let totalWeight = 0;
    for (let position = 0; position < priors.length; position += 1) {
      const distance = vectorDistanceSquared(priors[position]!.centroid, lastSeed);
      minimumDistances[position] = Math.min(minimumDistances[position]!, distance);
      weights[position] = priors[position]!.documentCount * minimumDistances[position]!;
      totalWeight += weights[position]!;
    }
    const selected = selectByWeight(weights, totalWeight);
    seeds.push(priors[selected]!.centroid.slice());
  }

  const distances = priors.map(({ centroid }) => new Float32Array(count));
  const nearest = new Array<number>(priors.length).fill(0);
  const nearestDistance = new Array<number>(priors.length).fill(Number.POSITIVE_INFINITY);
  const secondDistance = new Array<number>(priors.length).fill(Number.POSITIVE_INFINITY);
  for (let position = 0; position < priors.length; position += 1) {
    for (let seed = 0; seed < count; seed += 1) {
      const distance = vectorDistanceSquared(priors[position]!.centroid, seeds[seed]!);
      distances[position]![seed] = distance;
      if (distance < nearestDistance[position]!) {
        secondDistance[position] = nearestDistance[position]!;
        nearestDistance[position] = distance;
        nearest[position] = seed;
      } else if (distance < secondDistance[position]!) {
        secondDistance[position] = distance;
      }
    }
  }

  const processingOrder = Array.from({ length: priors.length }, (_, position) => position)
    .sort((left, right) => (secondDistance[right]! - nearestDistance[right]!)
      - (secondDistance[left]! - nearestDistance[left]!) || left - right);
  const capacityPerSeed = Math.ceil(totalPriorDocuments / count);
  const maximumCapacity = capacityPerSeed + Math.floor(capacityPerSeed * 0.25);
  const remainingCapacity = new Array<number>(count).fill(maximumCapacity);
  const totalSizes = new Array<number>(count).fill(0);
  const sums = seeds.map(() => new Array<number>(seeds[0]!.length).fill(0));

  for (const position of processingOrder) {
    let selected = nearest[position]!;
    let bestDistance = Number.POSITIVE_INFINITY;
    for (let seed = 0; seed < count; seed += 1) {
      if (remainingCapacity[seed]! <= 0) continue;
      const distance = distances[position]![seed]!;
      if (distance < bestDistance) {
        selected = seed;
        bestDistance = distance;
      }
    }
    const documentCount = priors[position]!.documentCount;
    totalSizes[selected] = totalSizes[selected]! + documentCount;
    remainingCapacity[selected] = Math.max(0, remainingCapacity[selected]! - documentCount);
    for (let dimension = 0; dimension < seeds[selected]!.length; dimension += 1) {
      sums[selected]![dimension] = float32MultiplyAdd(
        sums[selected]![dimension]!,
        documentCount,
        priors[position]!.centroid[dimension]!,
      );
    }
  }

  return seeds.flatMap((_, position) => {
    const documentCount = totalSizes[position]!;
    if (documentCount <= 0) return [];
    return [{
      centroid: sums[position]!.map((sum) => Math.fround(sum / documentCount)),
      documentCount,
    }];
  });
}

function supplementDiskBbqMergeCentroids(
  priors: DiskBbqMergeCentroidSeed[],
  entries: DiskBbqTrainingVector[],
  targetCount: number,
  usePriorMass: boolean,
): DiskBbqMergeCentroidSeed[] {
  const result = priors.map((prior) => ({ centroid: [...prior.centroid], documentCount: prior.documentCount }));
  if (result.length === 0) return result;
  const needed = targetCount - result.length;
  if (needed <= 0 || entries.length === 0) return result;

  const random = javaRandom(42n);
  const minimumSampleSize = Math.min(4_096, entries.length);
  const sampleSize = Math.max(minimumSampleSize, Math.min(entries.length, needed * 64));
  const samplePositions = Array.from({ length: sampleSize }, (_, position) => position);
  for (let position = sampleSize; position < entries.length; position += 1) {
    const candidate = random.nextInt(position + 1);
    if (candidate < sampleSize) samplePositions[candidate] = position;
  }
  const sample = samplePositions.map((position) => entries[position]!);
  const minimumDistances = new Array<number>(sampleSize).fill(Number.POSITIVE_INFINITY);
  const nearestPriorIds = new Array<number>(sampleSize).fill(-1);
  for (let position = 0; position < sampleSize; position += 1) {
    for (let prior = 0; prior < result.length; prior += 1) {
      const distance = vectorDistanceSquared(sample[position]!.vector, result[prior]!.centroid);
      if (distance < minimumDistances[position]!) {
        minimumDistances[position] = distance;
        nearestPriorIds[position] = prior;
      }
    }
  }

  for (let iteration = 0; iteration < needed; iteration += 1) {
    const weights = new Array<number>(sampleSize);
    let totalWeight = 0;
    for (let position = 0; position < sampleSize; position += 1) {
      const prior = nearestPriorIds[position]!;
      const weight = usePriorMass && prior >= 0
        ? result[prior]!.documentCount * minimumDistances[position]!
        : minimumDistances[position]!;
      weights[position] = weight;
      totalWeight += weight;
    }

    let selected = 0;
    if (totalWeight <= 0) {
      selected = random.nextInt(sampleSize);
    } else {
      const selectedWeight = random.nextDouble() * totalWeight;
      let cumulative = 0;
      selected = sampleSize - 1;
      for (let position = 0; position < sampleSize; position += 1) {
        cumulative += weights[position]!;
        if (cumulative >= selectedWeight) {
          selected = position;
          break;
        }
      }
    }

    const centroid = [...sample[selected]!.vector];
    result.push({ centroid, documentCount: 0 });
    for (let position = 0; position < sampleSize; position += 1) {
      const distance = vectorDistanceSquared(sample[position]!.vector, centroid);
      if (distance < minimumDistances[position]!) {
        minimumDistances[position] = distance;
        nearestPriorIds[position] = -1;
      }
    }
  }
  return result;
}

function assignDiskBbqMergeEntries(
  entries: DiskBbqTrainingVector[],
  centroids: number[][],
  targetSize: number,
): DiskBbqTrainedCluster[] | undefined {
  const groups = centroids.map((): DiskBbqTrainingVector[] => []);
  for (const entry of entries) {
    let selected = 0;
    let selectedDistance = vectorDistanceSquared(entry.vector, centroids[0]!);
    for (let centroid = 1; centroid < centroids.length; centroid += 1) {
      const distance = vectorDistanceSquared(entry.vector, centroids[centroid]!);
      if (distance < selectedDistance) {
        selected = centroid;
        selectedDistance = distance;
      }
    }
    groups[selected]!.push(entry);
  }

  const nonEmptyGroups = groups.filter((group) => group.length > 0);
  if (nonEmptyGroups.length === 0 || (groups.length - nonEmptyGroups.length) / groups.length > 0.1) return undefined;
  const mean = entries.length / groups.length;
  const variance = groups.length > 1
    ? groups.reduce((sum, group) => sum + (group.length - mean) ** 2, 0) / (groups.length - 1)
    : 0;
  const largest = Math.max(...groups.map((group) => group.length));
  const standardDeviation = Math.sqrt(variance);
  if (standardDeviation > 0 && (largest - mean) / standardDeviation > 3) return undefined;

  return nonEmptyGroups.flatMap((group) => {
    if (group.length <= targetSize) {
      return [{ entries: group, centroid: meanVector(group.map(({ vector }) => vector), entries[0]!.vector.length) }];
    }
    return refineDiskBbqTrainingVectors(group, splitDiskBbqTrainingVectors(group, targetSize));
  });
}

function trainDiskBbqVectorFieldFromMergeSeeds(
  entries: DiskBbqTrainingVector[],
  profiles: DiskBbqMergeSegmentProfile[],
  targetSize: number,
): DiskBbqTrainedCluster[] | undefined {
  const centroidCounts = profiles.map((profile) => profile.centroids.length);
  const strategy = selectDiskBbqMergeStrategy(
    profiles.map((profile) => profile.vectorCount),
    centroidCounts,
    targetSize,
  );
  if (strategy === "FULL_REBUILD") return undefined;

  let seedProfiles = profiles;
  if (strategy === "INSERTION") {
    let dominantPosition = 0;
    for (let position = 1; position < profiles.length; position += 1) {
      if (profiles[position]!.vectorCount > profiles[dominantPosition]!.vectorCount) dominantPosition = position;
    }
    seedProfiles = [profiles[dominantPosition]!];
  }
  const priors = seedProfiles.flatMap((profile) => profile.centroids
    .filter((seed) => seed.documentCount > 0 && seed.centroid.length === entries[0]!.vector.length)
    .map((seed) => ({ centroid: [...seed.centroid], documentCount: seed.documentCount })));
  const priorCount = priors.length;
  const totalPriorDocuments = priors.reduce((sum, prior) => sum + prior.documentCount, 0);
  const zeroCount = priors.filter((prior) => prior.documentCount === 0).length;
  const coveredVectorCount = seedProfiles
    .filter((profile) => profile.centroids.length > 0)
    .reduce((sum, profile) => sum + profile.vectorCount, 0);
  if (priorCount < 2 || totalPriorDocuments === 0 || zeroCount / Math.max(1, priorCount) > 0.5) return undefined;

  let targetCount = Math.max(2, Math.min(128, Math.floor((entries.length + targetSize / 2) / targetSize)));
  if (strategy === "CONCATENATION" && coveredVectorCount > 0) {
    const meanClusterSize = totalPriorDocuments / priorCount;
    if (meanClusterSize > 0 && meanClusterSize < targetSize) {
      const countFromPrior = Math.round(priorCount * entries.length / coveredVectorCount);
      targetCount = Math.max(targetCount, Math.max(2, Math.min(128, countFromPrior)));
    }
  }
  if (priorCount < Math.max(2, Math.floor(targetCount / 4))) return undefined;

  const seeds = priorCount > targetCount
    ? reduceDiskBbqMergeCentroids(priors, targetCount)
    : supplementDiskBbqMergeCentroids(priors, entries, targetCount, strategy === "CONCATENATION");
  if (seeds.length < 2) return undefined;
  return assignDiskBbqMergeEntries(entries, seeds.map(({ centroid }) => centroid), targetSize);
}

export function trainDiskBbqVectorFields(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
  mergeProfiles?: DiskBbqMergeTrainingProfiles,
): void {
  if (index.diskBbqFields.size === 0) return;
  const storedDocuments = [...documents].filter((document) =>
    index.vectorDocumentSequenceNumbers.get(document.id) === (document.seqNo ?? -1));
  const trainedFields = new Map<string, DiskBbqVectorFieldIndex>();
  for (const [field, current] of index.diskBbqFields) {
    const entries = storedDocuments.flatMap(({ id, source }) => {
      const vector = storedDenseVector(fieldValue(source, field), current.elementType, current.dimensions);
      if (!vector || vector.length !== current.dimensions) return [];
      return [{ documentId: id, vector: prepareDiskBbqVector(vector, current.similarity) }];
    }).sort((left, right) => left.documentId.localeCompare(right.documentId));
    if (entries.length === 0) continue;
    const trained = createDiskBbqFieldIndex({
      similarity: current.similarity,
      elementType: current.elementType,
      dimensions: current.dimensions,
      indexType: current.indexType,
      bits: current.bits,
      clusterSize: current.clusterSize,
      defaultVisitPercentage: current.defaultVisitPercentage,
      rescoreOversample: current.rescoreOversample,
    });
    const mergeGroups = mergeProfiles?.[field]
      ? trainDiskBbqVectorFieldFromMergeSeeds(entries, mergeProfiles[field]!, trained.clusterSize)
      : undefined;
    const groups = mergeGroups ?? refineDiskBbqTrainingVectors(entries, splitDiskBbqTrainingVectors(entries, trained.clusterSize));
    for (const group of groups) {
      rebuildDiskBbqCluster(trained, group.entries, group.centroid);
    }
    const neighborCache = new Map<number, DiskBbqVectorCluster[]>();
    if (trained.clusters.size > 1) {
      const clusterIds = new Set([...trained.clusters.keys()].map(String));
      for (const cluster of trained.clusters.values()) {
        const neighbors = new Set(clusterIds);
        neighbors.delete(String(cluster.id));
        neighborCache.set(cluster.id, nearestDiskBbqClusters(
          trained,
          cluster.centroid,
          Math.min(128, trained.clusters.size - 1),
          neighbors,
        ));
      }
    }
    for (const entry of entries) assignDiskBbqOverspill(trained, entry.documentId, entry.vector, neighborCache);
    trainedFields.set(field, trained);
  }
  index.diskBbqFields = trainedFields;
}

function splitDiskBbqCluster(fieldIndex: DiskBbqVectorFieldIndex, source: DiskBbqVectorCluster): boolean {
  const entries = [...source.documentIds].sort((left, right) => left.localeCompare(right)).flatMap((documentId) => {
    const encoded = diskBbqRepresentation(fieldIndex, documentId, source.id);
    const centroid = encoded && source.quantizationCentroids.get(encoded.centroidId);
    return encoded && centroid ? [{ documentId, vector: quantizedDiskBbqValues(encoded, centroid.values) }] : [];
  });
  if (entries.length < 2) return false;
  const incomingOverspill = [...source.overspillDocumentIds].sort((left, right) => left.localeCompare(right)).flatMap((documentId) => {
    const encoded = diskBbqRepresentation(fieldIndex, documentId, source.id);
    const centroid = encoded && source.quantizationCentroids.get(encoded.centroidId);
    return encoded && centroid ? [{ documentId, vector: quantizedDiskBbqValues(encoded, centroid.values) }] : [];
  });

  const firstSeed = entries[0]!.vector;
  const secondSeed = entries.slice(1).reduce((farthest, entry) => {
    const distance = vectorDistanceSquared(entry.vector, firstSeed);
    const farthestDistance = vectorDistanceSquared(farthest.vector, firstSeed);
    return distance > farthestDistance ? entry : farthest;
  }, entries[1]!);
  let centers: [number[], number[]] = [[...firstSeed], [...secondSeed.vector]];
  let groups: [Array<{ documentId: string; vector: number[] }>, Array<{ documentId: string; vector: number[] }>] = [[], []];

  for (let iteration = 0; iteration < 2; iteration += 1) {
    groups = [[], []];
    for (const entry of entries) {
      const firstDistance = vectorDistanceSquared(entry.vector, centers[0]);
      const secondDistance = vectorDistanceSquared(entry.vector, centers[1]);
      const group = firstDistance === secondDistance
        ? groups[0].length <= groups[1].length ? 0 : 1
        : firstDistance < secondDistance ? 0 : 1;
      groups[group].push(entry);
    }
    if (groups[0].length === 0 || groups[1].length === 0) {
      groups = [[], []];
      entries.forEach((entry, position) => groups[position < Math.ceil(entries.length / 2) ? 0 : 1].push(entry));
    }
    centers = [
      meanVector(groups[0].map(({ vector }) => vector), fieldIndex.dimensions),
      meanVector(groups[1].map(({ vector }) => vector), fieldIndex.dimensions),
    ];
  }

  for (const { documentId } of incomingOverspill) {
    removeDiskBbqRepresentation(fieldIndex, documentId, source.id);
    fieldIndex.overspillClusterByDocument.delete(documentId);
  }
  for (const { documentId } of entries) {
    removeDiskBbqRepresentation(fieldIndex, documentId, source.id);
    fieldIndex.clusterByDocument.delete(documentId);
  }
  fieldIndex.clusters.delete(source.id);
  removeDiskBbqCentroidFromGraph(fieldIndex, source.id);
  rebuildDiskBbqCluster(fieldIndex, groups[0]);
  rebuildDiskBbqCluster(fieldIndex, groups[1]);
  for (const entry of [...entries, ...incomingOverspill].sort((left, right) => left.documentId.localeCompare(right.documentId))) {
    assignDiskBbqOverspill(fieldIndex, entry.documentId, entry.vector);
  }
  return true;
}

function diskBbqSoarScore(vector: number[], primary: number[], candidate: number[]): number {
  let primaryDistanceSquared = 0;
  let candidateDistanceSquared = 0;
  let residualProjection = 0;
  for (let dimension = 0; dimension < vector.length; dimension += 1) {
    const value = Math.fround(vector[dimension]!);
    const residual = Math.fround(value - Math.fround(primary[dimension]!));
    const candidateResidual = Math.fround(value - Math.fround(candidate[dimension]!));
    primaryDistanceSquared = float32MultiplyAdd(primaryDistanceSquared, residual, residual);
    candidateDistanceSquared = float32MultiplyAdd(candidateDistanceSquared, candidateResidual, candidateResidual);
    residualProjection = float32MultiplyAdd(residualProjection, residual, candidateResidual);
  }
  if (primaryDistanceSquared <= 1e-16) return Number.POSITIVE_INFINITY;
  return float32Add(candidateDistanceSquared, Math.fround(residualProjection * residualProjection / primaryDistanceSquared));
}

function addDiskBbqOverspillRepresentation(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  vector: number[],
  cluster: DiskBbqVectorCluster,
): void {
  let quantizationCentroid = [...cluster.quantizationCentroids.values()].at(-1);
  if (!quantizationCentroid || quantizationCentroid.sealed) {
    quantizationCentroid = createDiskBbqQuantizationCentroid(cluster, cluster.centroid);
  }
  const encoded = quantizeOsq(
    vector,
    quantizationCentroid.values,
    fieldIndex.bits,
    fieldIndex.similarity,
    cluster.id,
    quantizationCentroid.id,
  );
  cluster.overspillDocumentIds.add(documentId);
  quantizationCentroid.documentIds.add(documentId);
  quantizationCentroid.trainingVectors.set(documentId, vector);
  fieldIndex.overspillClusterByDocument.set(documentId, cluster.id);
  setDiskBbqRepresentation(fieldIndex, documentId, encoded);
  if (quantizationCentroid.documentIds.size >= fieldIndex.quantizationGroupSize) {
    reencodeDiskBbqQuantizationCentroid(fieldIndex, cluster, quantizationCentroid);
  }
}

function assignDiskBbqOverspill(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  vector: number[],
  neighborCache?: ReadonlyMap<number, DiskBbqVectorCluster[]>,
): void {
  const previousClusterId = fieldIndex.overspillClusterByDocument.get(documentId);
  if (previousClusterId !== undefined) {
    const previousCluster = fieldIndex.clusters.get(previousClusterId);
    removeDiskBbqRepresentation(fieldIndex, documentId, previousClusterId);
    fieldIndex.overspillClusterByDocument.delete(documentId);
    if (previousCluster && (previousCluster.documentIds.size > 0 || previousCluster.overspillDocumentIds.size > 0)) {
      refreshDiskBbqClusterCentroid(fieldIndex, previousCluster);
    }
    removeDiskBbqClusterIfUnused(fieldIndex, previousCluster);
  }

  const primaryClusterId = fieldIndex.clusterByDocument.get(documentId);
  const primary = primaryClusterId === undefined ? undefined : fieldIndex.clusters.get(primaryClusterId);
  if (!primary || fieldIndex.clusters.size < 2) return;
  let neighbors = neighborCache?.get(primary.id);
  if (!neighbors) {
    const neighborIds = new Set([...fieldIndex.clusters.keys()]
      .filter((clusterId) => clusterId !== primary.id)
      .map(String));
    neighbors = nearestDiskBbqClusters(
      fieldIndex,
      primary.centroid,
      Math.min(128, fieldIndex.clusters.size - 1),
      neighborIds,
    );
  }
  let selected: DiskBbqVectorCluster | undefined;
  let bestScore = Number.POSITIVE_INFINITY;
  for (const cluster of neighbors) {
    const score = diskBbqSoarScore(vector, primary.centroid, cluster.centroid);
    if (score < bestScore || score === bestScore && cluster.id < (selected?.id ?? Number.POSITIVE_INFINITY)) {
      selected = cluster;
      bestScore = score;
    }
  }
  if (selected && Number.isFinite(bestScore)) addDiskBbqOverspillRepresentation(fieldIndex, documentId, vector, selected);
}

function addDiskBbqVectorToField(
  fieldIndex: DiskBbqVectorFieldIndex,
  documentId: string,
  vector: number[],
): void {
  if (vector.length !== fieldIndex.dimensions) return;
  removeDiskBbqVectorFromField(fieldIndex, documentId);
  const prepared = prepareDiskBbqVector(vector, fieldIndex.similarity);
  let availableClusters = [...fieldIndex.clusters.values()]
    .filter((cluster) => cluster.documentIds.size < fieldIndex.clusterSize);
  if (availableClusters.length === 0) {
    const splitTarget = [...fieldIndex.clusters.values()]
      .sort((left, right) => clusterDispersion(right) - clusterDispersion(left) || left.id - right.id)[0];
    if (splitTarget && splitDiskBbqCluster(fieldIndex, splitTarget)) {
      availableClusters = [...fieldIndex.clusters.values()]
        .filter((cluster) => cluster.documentIds.size < fieldIndex.clusterSize);
    }
  }
  const availableClusterIds = new Set(availableClusters.map((cluster) => String(cluster.id)));
  const candidates = nearestDiskBbqClusters(
    fieldIndex,
    prepared,
    Math.min(128, availableClusters.length),
    availableClusterIds,
  );
  let selected: DiskBbqVectorCluster | undefined;
  let bestScore = Number.NEGATIVE_INFINITY;
  for (const cluster of candidates) {
    const score = vectorSimilarity(prepared, cluster.centroid, fieldIndex.similarity, fieldIndex.elementType, fieldIndex.dimensions)?.score
      ?? Number.NEGATIVE_INFINITY;
    if (selected === undefined || score > bestScore) {
      selected = cluster;
      bestScore = score;
    }
  }
  if (!selected) {
    const id = fieldIndex.nextClusterId++;
    selected = {
      id,
      centroid: [...prepared],
      sums: new Array<number>(fieldIndex.dimensions).fill(0),
      squaredSums: new Array<number>(fieldIndex.dimensions).fill(0),
      documentIds: new Set(),
      overspillDocumentIds: new Set(),
      nextQuantizationCentroidId: 0,
      quantizationCentroids: new Map(),
    };
    fieldIndex.clusters.set(id, selected);
    updateDiskBbqCentroidGraph(fieldIndex, selected);
  }
  let quantizationCentroid = [...selected.quantizationCentroids.values()].at(-1);
  if (!quantizationCentroid || quantizationCentroid.sealed) {
    quantizationCentroid = createDiskBbqQuantizationCentroid(selected, selected.centroid);
  }
  const encoded = quantizeOsq(
    prepared,
    quantizationCentroid.values,
    fieldIndex.bits,
    fieldIndex.similarity,
    selected.id,
    quantizationCentroid.id,
  );
  quantizationCentroid.documentIds.add(documentId);
  quantizationCentroid.trainingVectors.set(documentId, prepared);
  selected.documentIds.add(documentId);
  setDiskBbqRepresentation(fieldIndex, documentId, encoded);
  fieldIndex.clusterByDocument.set(documentId, selected.id);
  for (let dimension = 0; dimension < fieldIndex.dimensions; dimension += 1) {
    const value = Math.fround(prepared[dimension]!);
    selected.sums[dimension] = float32Add(selected.sums[dimension]!, value);
    selected.squaredSums[dimension] = float32MultiplyAdd(selected.squaredSums[dimension]!, value, value);
  }
  const count = selected.documentIds.size;
  selected.centroid = selected.sums.map((sum) => Math.fround(sum / count));
  updateDiskBbqCentroidGraph(
    fieldIndex,
    selected,
    count % fieldIndex.quantizationGroupSize === 0 || count === fieldIndex.clusterSize,
  );
  if (quantizationCentroid.documentIds.size >= fieldIndex.quantizationGroupSize) {
    reencodeDiskBbqQuantizationCentroid(fieldIndex, selected, quantizationCentroid);
  }
  assignDiskBbqOverspill(fieldIndex, documentId, prepared);
}

function addDiskBbqVector(
  invertedIndex: InvertedIndex,
  field: string,
  documentId: string,
  vector: number[],
  configuration: DiskBbqConfiguration,
): void {
  let fieldIndex = invertedIndex.diskBbqFields.get(field);
  const matches = fieldIndex !== undefined
    && fieldIndex.similarity === configuration.similarity
    && fieldIndex.elementType === configuration.elementType
    && fieldIndex.dimensions === configuration.dimensions
    && fieldIndex.indexType === configuration.indexType
    && fieldIndex.bits === configuration.bits
    && fieldIndex.clusterSize === configuration.clusterSize
    && fieldIndex.defaultVisitPercentage === configuration.defaultVisitPercentage
    && fieldIndex.rescoreOversample === configuration.rescoreOversample;
  if (!fieldIndex || !matches) {
    const previous = fieldIndex;
    fieldIndex = createDiskBbqFieldIndex(configuration);
    invertedIndex.diskBbqFields.set(field, fieldIndex);
    if (previous) {
      const active = [...previous.vectors.entries()]
        .filter(([activeId]) => activeId !== documentId)
        .flatMap(([activeId]) => {
          const clusterId = previous.clusterByDocument.get(activeId);
          const cluster = clusterId === undefined ? undefined : previous.clusters.get(clusterId);
          const encoded = clusterId === undefined ? undefined : diskBbqRepresentation(previous, activeId, clusterId);
          const centroid = encoded ? cluster?.quantizationCentroids.get(encoded.centroidId) : undefined;
          return centroid && encoded ? [{ id: activeId, vector: quantizedDiskBbqValues(encoded, centroid.values) }] : [];
        })
        .sort((left, right) => left.id.localeCompare(right.id));
      for (const entry of active) addDiskBbqVectorToField(fieldIndex, entry.id, entry.vector);
    }
  }
  addDiskBbqVectorToField(fieldIndex, documentId, vector);
}

function queryQuantizationBits(documentBits: number): number {
  return documentBits === 1 || documentBits === 2 ? 4 : documentBits;
}

function diskBbqQuantizedScore(
  query: Pick<DiskBbqQuantizedVector, "bits" | "dimensions" | "values" | "lowerInterval" | "upperInterval" | "additionalCorrection" | "quantizedComponentSum">,
  document: Pick<DiskBbqQuantizedVector, "bits" | "dimensions" | "values" | "lowerInterval" | "upperInterval" | "additionalCorrection" | "quantizedComponentSum">,
  centroid: Pick<DiskBbqVectorCentroid, "dotProduct">,
  similarity: string,
): VectorScore {
  let quantizedDotProduct = 0;
  for (let dimension = 0; dimension < document.dimensions; dimension += 1) {
    quantizedDotProduct += unpackQuantizedLevel(query, dimension) * unpackQuantizedLevel(document, dimension);
  }
  const dimensionCount = document.dimensions;
  const queryScale = 1 / ((1 << query.bits) - 1);
  const documentScale = 1 / ((1 << document.bits) - 1);
  const queryLower = query.lowerInterval;
  const documentLower = document.lowerInterval;
  const queryWidth = (query.upperInterval - queryLower) * queryScale;
  const documentWidth = (document.upperInterval - documentLower) * documentScale;
  let rawSimilarity = documentLower * queryLower * dimensionCount
    + queryLower * documentWidth * document.quantizedComponentSum
    + documentLower * queryWidth * query.quantizedComponentSum
    + documentWidth * queryWidth * quantizedDotProduct;
  if (similarity === "l2_norm") {
    const distanceSquared = Math.max(
      query.additionalCorrection + document.additionalCorrection - 2 * rawSimilarity,
      0,
    );
    return { rawSimilarity: Math.sqrt(distanceSquared), score: 1 / (1 + distanceSquared) };
  }
  rawSimilarity += query.additionalCorrection + document.additionalCorrection - centroid.dotProduct;
  if (similarity === "max_inner_product") {
    return {
      rawSimilarity,
      score: rawSimilarity < 0 ? 1 / (1 - rawSimilarity) : rawSimilarity + 1,
    };
  }
  const bounded = Math.max(-1, Math.min(1, rawSimilarity));
  return { rawSimilarity: bounded, score: (1 + bounded) / 2 };
}

export function searchScalarQuantizedFlatVectorField(
  index: ScalarQuantizedFlatVectorFieldIndex,
  query: number[],
  eligibleDocumentIds?: VectorDocumentEligibility,
): Array<{ documentId: string; score: number; rawSimilarity: number }> {
  if (query.length !== index.dimensions || index.vectors.size === 0) return [];
  const quantizedQuery = quantizeOsq(
    prepareDiskBbqVector(query, index.similarity),
    index.centroid,
    index.quantizationBits,
    index.similarity,
    0,
    0,
  );
  const candidates = [...index.vectors].flatMap(([documentId, vector]) => {
    if (!vectorDocumentIsEligible(eligibleDocumentIds, documentId)) return [];
    const result = diskBbqQuantizedScore(
      quantizedQuery,
      vector,
      { dotProduct: index.centroidDotProduct },
      index.similarity,
    );
    return [{ documentId, score: result.score, rawSimilarity: result.rawSimilarity }];
  });
  candidates.sort((left, right) => right.score - left.score || left.documentId.localeCompare(right.documentId));
  return candidates;
}

function dynamicVisitRatio(vectorCount: number, k: number, numCandidates: number): number {
  const ratioSignal = numCandidates / Math.max(1, k) - 1;
  const logScale = (value: number, maximum: number): number => Math.max(0, Math.min(1, Math.log1p(value) / maximum));
  const dynamic = 0.003 + (0.04 - 0.003) * (
    0.85 * logScale(ratioSignal, Math.log1p(10))
    + 0.15 * logScale(k, Math.log1p(10_000))
  );
  const segmentBoost = vectorCount > 0
    ? Math.max(1, (500_000 / vectorCount) ** 0.3 * (k / 10) ** 0.1)
    : 1;
  const segmentCap = vectorCount > 0 ? Math.min(1, 0.045 * (1_000_000 / vectorCount) ** 0.35) : 1;
  return Math.min(1, dynamic * segmentBoost, segmentCap);
}

export function indexDenseVectorFields(
  index: InvertedIndex,
  documentId: string,
  source: Record<string, unknown>,
  mappings?: Record<string, unknown>,
  sequenceNumber = -1,
  deferDiskBbqTraining = false,
): boolean {
  if (!mappings) return false;
  let indexed = false;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawField] of Object.entries(mappingOptions(mapping, "properties"))) {
      if (rawField === null || typeof rawField !== "object" || Array.isArray(rawField)) continue;
      const fieldMapping = rawField as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "dense_vector") {
        if (fieldMapping.index === false) continue;
        const indexOptions = mappingOptions(fieldMapping, "index_options");
        const indexType = String(indexOptions.type ?? "hnsw");
        const elementType = String(fieldMapping.element_type ?? "float");
        const configuredDimensions = Number(fieldMapping.dims);
        const knownDimensions = Number.isSafeInteger(configuredDimensions) && configuredDimensions > 0
          ? configuredDimensions
          : undefined;
        const vector = storedDenseVector(fieldValue(source, path), elementType, knownDimensions);
        if (!vector) continue;
        const dimensions = Number(fieldMapping.dims ?? (elementType === "bit" ? vector.length * 8 : vector.length));
        if (!Number.isInteger(dimensions) || dimensions <= 0) continue;
        if (indexType === "bbq_disk") {
          const bits = Number(indexOptions.bits ?? 1);
          const rescoreOptions = mappingOptions(indexOptions, "rescore_vector");
          const defaultRescoreOversample = bits === 1 ? 3 : bits === 2 ? 1.5 : 0;
          const configuration: DiskBbqConfiguration = {
            similarity: String(fieldMapping.similarity ?? "cosine"),
            elementType,
            dimensions,
            indexType,
            bits,
            clusterSize: Number(indexOptions.cluster_size ?? 384),
            defaultVisitPercentage: Number(indexOptions.default_visit_percentage ?? 0),
            rescoreOversample: Number(rescoreOptions.oversample ?? defaultRescoreOversample),
          };
          if (deferDiskBbqTraining) {
            if (!index.diskBbqFields.has(path)) index.diskBbqFields.set(path, createDiskBbqFieldIndex(configuration));
            indexed = true;
          } else {
            addDiskBbqVector(index, path, documentId, vector, configuration);
            indexed ||= index.diskBbqFields.get(path)?.vectors.has(documentId) === true;
          }
          continue;
        }
        if (indexType === "int8_flat" || indexType === "int4_flat") {
          indexed = true;
          continue;
        }
        if (!isHnswIndexType(indexType)) continue;
        addVector(
          index,
          path,
          documentId,
          vector,
          String(fieldMapping.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine")),
          elementType,
          dimensions,
          indexType,
          Number(indexOptions.m ?? 16),
          Number(indexOptions.ef_construction ?? 100),
        );
        indexed ||= index.vectorFields.get(path)?.activeNodeByDocument.has(documentId) === true;
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
  if (indexed) index.vectorDocumentSequenceNumbers.set(documentId, sequenceNumber);
  return indexed;
}

export type VectorSegmentDocument = {
  id: string;
  source: Record<string, unknown>;
  seqNo?: number;
};

function trainScalarQuantizedFlatVectorFields(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
): void {
  const storedDocuments = [...documents].filter((document) =>
    index.vectorDocumentSequenceNumbers.get(document.id) === (document.seqNo ?? -1));
  const trainedFields = new Map<string, ScalarQuantizedFlatVectorFieldIndex>();
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawMapping] of Object.entries(mappingOptions(current, "properties"))) {
      if (rawMapping === null || typeof rawMapping !== "object" || Array.isArray(rawMapping)) continue;
      const mapping = rawMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (mapping.type === "dense_vector") {
        if (mapping.index === false) continue;
        const indexOptions = mappingOptions(mapping, "index_options");
        const indexType = String(indexOptions.type ?? "hnsw");
        if (indexType !== "int8_flat" && indexType !== "int4_flat") continue;
        const elementType = String(mapping.element_type ?? "float");
        const configuredDimensions = Number(mapping.dims);
        const knownDimensions = Number.isSafeInteger(configuredDimensions) && configuredDimensions > 0
          ? configuredDimensions
          : undefined;
        const similarity = String(mapping.similarity ?? "cosine");
        const entries = storedDocuments.flatMap((document) => {
          const vector = storedDenseVector(fieldValue(document.source, path), elementType, knownDimensions);
          if (!vector || (knownDimensions !== undefined && vector.length !== knownDimensions)) return [];
          return [{ documentId: document.id, vector: prepareDiskBbqVector(vector, similarity) }];
        }).sort((left, right) => left.documentId.localeCompare(right.documentId));
        if (entries.length === 0) continue;
        const dimensions = knownDimensions ?? entries[0]!.vector.length;
        const compatibleEntries = entries.filter(({ vector }) => vector.length === dimensions);
        if (compatibleEntries.length === 0) continue;
        const centroid = meanVector(compatibleEntries.map(({ vector }) => vector), dimensions);
        if (similarity === "cosine") {
          const normalizedCentroid = normalizeVector(centroid);
          centroid.splice(0, centroid.length, ...normalizedCentroid);
        }
        const quantizationBits = indexType === "int8_flat" ? 7 : 4;
        const vectors = new Map<string, ScalarQuantizedFlatVector>();
        for (const { documentId, vector } of compatibleEntries) {
          const quantized = quantizeOsq(vector, centroid, quantizationBits, similarity, 0, 0);
          vectors.set(documentId, {
            bits: quantized.bits,
            dimensions: quantized.dimensions,
            values: quantized.values,
            lowerInterval: quantized.lowerInterval,
            upperInterval: quantized.upperInterval,
            additionalCorrection: quantized.additionalCorrection,
            quantizedComponentSum: quantized.quantizedComponentSum,
          });
        }
        trainedFields.set(path, {
          similarity,
          elementType,
          dimensions,
          indexType,
          quantizationBits,
          centroid,
          centroidDotProduct: vectorSquaredMagnitude(centroid),
          vectors,
        });
        continue;
      }
      if (Object.keys(mappingOptions(mapping, "properties")).length > 0) visit(mapping, path);
    }
  };
  visit(mappings);
  index.scalarQuantizedFlatFields = trainedFields;
}

function emptyVectorIndex(): InvertedIndex {
  return {
    fields: new Map(),
    geoShapeFields: new Map(),
    vectorFields: new Map(),
    diskBbqFields: new Map(),
    scalarQuantizedFlatFields: new Map(),
    vectorSegments: [],
    vectorDocumentSequenceNumbers: new Map(),
    vectorSegmentOwners: new Map(),
    unmappedFields: new Set(),
  };
}

export function buildVectorIndexSegment(
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
  options: VectorIndexSegmentBuildOptions = {},
): VectorIndexSegment | undefined {
  const orderedDocuments = [...documents].sort((left, right) => left.id.localeCompare(right.id));
  const segmentIndex = emptyVectorIndex();
  for (const document of orderedDocuments) {
    indexDenseVectorFields(segmentIndex, document.id, document.source, mappings, document.seqNo ?? -1, true);
  }
  if (segmentIndex.vectorDocumentSequenceNumbers.size === 0) return undefined;
  trainDiskBbqVectorFields(segmentIndex, orderedDocuments, options.diskBbqMergeProfiles);
  trainScalarQuantizedFlatVectorFields(segmentIndex, orderedDocuments, mappings);
  const segment: VectorIndexSegment = {
    documentSequenceNumbers: segmentIndex.vectorDocumentSequenceNumbers,
    vectorFields: segmentIndex.vectorFields,
    diskBbqFields: segmentIndex.diskBbqFields,
    scalarQuantizedFlatFields: segmentIndex.scalarQuantizedFlatFields,
    liveDocumentCount: segmentIndex.vectorDocumentSequenceNumbers.size,
  };
  segment.estimatedBytes = estimateVectorSegmentBytes(segment);
  return segment;
}

function liveDocumentsForSegment(
  segment: VectorIndexSegment,
  documents: ReadonlyMap<string, VectorSegmentDocument>,
): VectorSegmentDocument[] {
  return [...segment.documentSequenceNumbers].flatMap(([id, sequenceNumber]) => {
    const document = documents.get(id);
    return document && (document.seqNo ?? -1) === sequenceNumber ? [document] : [];
  });
}

export function vectorMergeTrainingProfiles(
  segments: readonly VectorIndexSegment[],
  documents: Iterable<VectorSegmentDocument>,
): DiskBbqMergeTrainingProfiles {
  const documentsById = new Map([...documents].map((document) => [document.id, document]));
  const profiles: DiskBbqMergeTrainingProfiles = {};
  for (const segment of segments) {
    const liveDocumentIds = new Set([...segment.documentSequenceNumbers].flatMap(([documentId, sequenceNumber]) => {
      const document = documentsById.get(documentId);
      return document && (document.seqNo ?? -1) === sequenceNumber ? [documentId] : [];
    }));
    if (liveDocumentIds.size === 0) continue;
    for (const [field, fieldIndex] of segment.diskBbqFields) {
      const vectorCount = [...fieldIndex.vectors.keys()].filter((documentId) => liveDocumentIds.has(documentId)).length;
      if (vectorCount === 0) continue;
      const centroids = [...fieldIndex.clusters.values()].flatMap((cluster) => {
        let documentCount = 0;
        for (const documentId of cluster.documentIds) {
          if (liveDocumentIds.has(documentId)) documentCount += 1;
        }
        return documentCount > 0
          ? [{ centroid: [...cluster.centroid], documentCount }]
          : [];
      });
      (profiles[field] ??= []).push({ vectorCount, centroids });
    }
  }
  return profiles;
}

export function sealVectorSegment(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
): boolean {
  if (index.vectorDocumentSequenceNumbers.size === 0) return false;
  const liveDocuments = new Map([...documents].map((document) => [document.id, document]));
  const segmentDocuments = [...index.vectorDocumentSequenceNumbers].flatMap(([id, sequenceNumber]) => {
    const document = liveDocuments.get(id);
    return document && (document.seqNo ?? -1) === sequenceNumber ? [document] : [];
  });
  if (segmentDocuments.length === 0) {
    index.vectorDocumentSequenceNumbers.clear();
    index.vectorFields = new Map();
    index.diskBbqFields = new Map();
    index.scalarQuantizedFlatFields = new Map();
    return false;
  }
  trainDiskBbqVectorFields(index, segmentDocuments);
  trainScalarQuantizedFlatVectorFields(index, segmentDocuments, mappings);
  const segment: VectorIndexSegment = {
    documentSequenceNumbers: index.vectorDocumentSequenceNumbers,
    vectorFields: index.vectorFields,
    diskBbqFields: index.diskBbqFields,
    scalarQuantizedFlatFields: index.scalarQuantizedFlatFields,
    liveDocumentCount: segmentDocuments.length,
  };
  segment.estimatedBytes = estimateVectorSegmentBytes(segment);
  index.vectorSegments.push(segment);
  for (const document of segmentDocuments) {
    if (segment.documentSequenceNumbers.get(document.id) === (document.seqNo ?? -1)) {
      index.vectorSegmentOwners.set(document.id, segment);
    }
  }
  index.vectorFields = new Map();
  index.diskBbqFields = new Map();
  index.scalarQuantizedFlatFields = new Map();
  index.vectorDocumentSequenceNumbers = new Map();
  return true;
}

export function vectorSegmentDescriptors(index: InvertedIndex): Array<Array<[string, number]>> {
  const segments = index.vectorSegments.map((segment) => [...segment.documentSequenceNumbers]
    .sort(([left], [right]) => left.localeCompare(right)));
  if (index.vectorDocumentSequenceNumbers.size > 0) {
    segments.push([...index.vectorDocumentSequenceNumbers].sort(([left], [right]) => left.localeCompare(right)));
  }
  return segments;
}

export function restoreVectorSegments(
  index: InvertedIndex,
  descriptors: Array<Array<[string, number]>>,
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
): void {
  const documentMap = new Map([...documents].map((document) => [document.id, document]));
  const seen = new Set<string>();
  const segments: VectorIndexSegment[] = [];
  for (const descriptor of descriptors) {
    const segmentDocuments = descriptor.flatMap(([id, sequenceNumber]) => {
      const document = documentMap.get(id);
      if (!document || (document.seqNo ?? -1) !== sequenceNumber || seen.has(id)) return [];
      seen.add(id);
      return [document];
    });
    const segment = buildVectorIndexSegment(segmentDocuments, mappings);
    segments.push(segment ?? {
      documentSequenceNumbers: new Map(descriptor),
      vectorFields: new Map(),
      diskBbqFields: new Map(),
      scalarQuantizedFlatFields: new Map(),
      liveDocumentCount: 0,
      estimatedBytes: Math.max(1, descriptor.length * 32),
    });
  }
  const unassigned = [...documentMap.values()].filter((document) => !seen.has(document.id));
  const remaining = buildVectorIndexSegment(unassigned, mappings);
  if (remaining) segments.push(remaining);
  index.vectorFields = new Map();
  index.diskBbqFields = new Map();
  index.scalarQuantizedFlatFields = new Map();
  index.vectorDocumentSequenceNumbers = new Map();
  index.vectorSegmentOwners.clear();
  replaceVectorSegmentList(index, segments);
}

export function replaceVectorSegmentList(index: InvertedIndex, vectorSegments: VectorIndexSegment[]): void {
  const previousSegments = new Set(index.vectorSegments);
  for (const segment of vectorSegments) {
    if (previousSegments.has(segment)) continue;
    if (segment.liveDocumentCount === 0) continue;
    for (const [documentId] of segment.documentSequenceNumbers) {
      index.vectorSegmentOwners.set(documentId, segment);
    }
  }
  index.vectorSegments = vectorSegments;
}

export function mergeVectorSegments(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
  maxNumSegments: number,
  onlyExpungeDeletes = false,
  maxMergeAtOnceExplicit = 30,
  expungeDeletesAllowedPct = 10,
): boolean {
  if (!Number.isSafeInteger(maxNumSegments) || maxNumSegments < -1 || maxNumSegments === 0) {
    throw new RangeError("max_num_segments must be [-1] or a positive integer");
  }
  const storedDocuments = [...documents];
  sealVectorSegment(index, storedDocuments, mappings);
  const documentMap = new Map(storedDocuments.map((document) => [document.id, document]));
  if (!Number.isSafeInteger(maxMergeAtOnceExplicit) || maxMergeAtOnceExplicit < 2) {
    throw new RangeError("max_merge_at_once_explicit must be an integer greater than or equal to 2");
  }
  if (!Number.isFinite(expungeDeletesAllowedPct) || expungeDeletesAllowedPct < 0 || expungeDeletesAllowedPct > 100) {
    throw new RangeError("expunge_deletes_allowed must be between 0 and 100");
  }
  const groups = index.vectorSegments.map((segment) => liveDocumentsForSegment(segment, documentMap));
  const hasStaleDocuments = groups.some((live, position) => live.length !== index.vectorSegments[position]!.documentSequenceNumbers.size);
  if (onlyExpungeDeletes) {
    let changed = false;
    const segments: VectorIndexSegment[] = [];
    for (let position = 0; position < index.vectorSegments.length; position += 1) {
      const segment = index.vectorSegments[position]!;
      const liveDocuments = groups[position]!;
      const segmentDocuments = segment.documentSequenceNumbers.size;
      if (liveDocuments.length === 0) {
        changed = true;
        continue;
      }
      const deletedPercent = segmentDocuments === 0 ? 0 : 100 * (segmentDocuments - liveDocuments.length) / segmentDocuments;
      if (deletedPercent > expungeDeletesAllowedPct) {
        const rebuilt = buildVectorIndexSegment(liveDocuments, mappings, {
          diskBbqMergeProfiles: vectorMergeTrainingProfiles([segment], liveDocuments),
        });
        if (rebuilt) segments.push(rebuilt);
        changed = true;
      } else {
        segments.push(segment);
      }
    }
    if (changed) replaceVectorSegmentList(index, segments);
    return changed;
  }
  const targetSegments = maxNumSegments === -1
    ? Math.max(1, Math.ceil(index.vectorSegments.length / 2))
    : maxNumSegments;
  if (!onlyExpungeDeletes && index.vectorSegments.length <= targetSegments && !hasStaleDocuments) return false;
  let currentGroups = groups.flatMap((group, position) => group.length > 0
    ? [{ documents: group, sourceSegments: [index.vectorSegments[position]!] }]
    : []);
  let mergedSegments: VectorIndexSegment[] = [];
  while (currentGroups.length > targetSegments) {
    const outputCount = Math.max(targetSegments, Math.ceil(currentGroups.length / maxMergeAtOnceExplicit));
    const nextGroups: Array<{ documents: VectorSegmentDocument[]; sourceSegments: VectorIndexSegment[] }> = [];
    const nextSegments: VectorIndexSegment[] = [];
    for (let groupIndex = 0; groupIndex < outputCount; groupIndex += 1) {
      const start = Math.floor(groupIndex * currentGroups.length / outputCount);
      const end = Math.floor((groupIndex + 1) * currentGroups.length / outputCount);
      const sourceGroups = currentGroups.slice(start, Math.max(start + 1, end));
      const segmentDocuments = sourceGroups.flatMap((group) => group.documents);
      const sourceSegments = sourceGroups.flatMap((group) => group.sourceSegments);
      const segment = buildVectorIndexSegment(segmentDocuments, mappings, {
        diskBbqMergeProfiles: vectorMergeTrainingProfiles(sourceSegments, segmentDocuments),
      });
      if (segment) {
        nextGroups.push({ documents: segmentDocuments, sourceSegments: [segment] });
        nextSegments.push(segment);
      }
    }
    if (nextGroups.length >= currentGroups.length) break;
    currentGroups = nextGroups;
    mergedSegments = nextSegments;
  }
  replaceVectorSegmentList(index, mergedSegments.length > 0
    ? mergedSegments
    : currentGroups.flatMap((group) => {
      const segment = buildVectorIndexSegment(group.documents, mappings, {
        diskBbqMergeProfiles: vectorMergeTrainingProfiles(group.sourceSegments, group.documents),
      });
      return segment ? [segment] : [];
    }));
  return true;
}

function estimateVectorSegmentBytes(segment: VectorIndexSegment): number {
  if (segment.estimatedBytes !== undefined) return segment.estimatedBytes;
  let bytes = segment.documentSequenceNumbers.size * 32;
  for (const field of segment.vectorFields.values()) {
    for (const node of field.nodes.values()) {
      bytes += (Array.isArray(node.vector) ? node.vector.length * 8 : node.vector.values.byteLength) + 32;
      for (const neighbors of node.neighbors.values()) bytes += neighbors.size * 8 + 16;
    }
  }
  for (const field of segment.diskBbqFields.values()) {
    for (const vectors of field.vectors.values()) {
      for (const vector of vectors) bytes += vector.values.byteLength + 48;
    }
    for (const cluster of field.clusters.values()) {
      bytes += cluster.centroid.length * 8 + cluster.documentIds.size * 16 + cluster.overspillDocumentIds.size * 16;
      for (const centroid of cluster.quantizationCentroids.values()) {
        bytes += centroid.values.length * 8 + centroid.documentIds.size * 16;
      }
    }
  }
  for (const field of segment.scalarQuantizedFlatFields.values()) {
    bytes += field.centroid.length * 4;
    for (const vector of field.vectors.values()) bytes += vector.values.byteLength + 16;
  }
  return Math.max(1, bytes);
}

interface AutomaticMergeSegment {
  position: number;
  documentCount: number;
  liveDocumentCount: number;
  bytes: number;
  deletedDocuments: number;
}

export interface VectorSegmentMergePlan {
  changed: boolean;
  mergePositions: number[];
  vectorSegmentOrder: Array<number | null>;
}

export function shouldMergeVectorSegments(
  vectorSegments: VectorIndexSegment[],
  policy: VectorSegmentMergePolicy,
): boolean {
  if (!policy.mergesEnabled || vectorSegments.length === 0) return false;
  const segmentCount = vectorSegments.length;
  const countTrigger = policy.type === "tiered"
    ? segmentCount > policy.segmentsPerTier
    : segmentCount >= policy.mergeFactor;
  if (countTrigger) return true;

  let totalDocuments = 0;
  let deletedDocuments = 0;
  for (const segment of vectorSegments) {
    const documentCount = segment.documentSequenceNumbers.size;
    const liveDocumentCount = Math.max(0, Math.min(documentCount, segment.liveDocumentCount));
    totalDocuments += documentCount;
    deletedDocuments += documentCount - liveDocumentCount;
  }
  return totalDocuments > 0 && deletedDocuments / totalDocuments * 100 > policy.deletesPctAllowed;
}

export function vectorMergeSourceDocumentsAreCurrent(
  expectedSequenceNumbers: ReadonlyArray<readonly [string, number]>,
  documents: ReadonlyMap<string, { seqNo: number }>,
): boolean {
  return expectedSequenceNumbers.every(([documentId, sequenceNumber]) =>
    documents.get(documentId)?.seqNo === sequenceNumber);
}

function allowedTieredSegmentCount(sizes: number[], policy: VectorSegmentMergePolicy): number {
  if (sizes.length === 0) return 0;
  const sortedSizes = [...sizes].sort((left, right) => right - left);
  const floor = policy.floorSegmentBytes;
  const maximum = policy.maxMergedSegmentBytes;
  let totalBytes = sortedSizes.reduce((sum, size) => sum + size, 0);
  let levelSize = Math.max(floor, sortedSizes.at(-1) ?? floor);
  let allowed = 0;
  while (true) {
    const countAtLevel = totalBytes / levelSize;
    if (countAtLevel < policy.segmentsPerTier || levelSize >= maximum) {
      allowed += Math.ceil(countAtLevel);
      break;
    }
    allowed += policy.segmentsPerTier;
    totalBytes = Math.max(0, totalBytes - policy.segmentsPerTier * levelSize);
    levelSize = Math.min(maximum, levelSize * policy.segmentsPerTier);
  }
  return Math.max(allowed, policy.segmentsPerTier);
}

function timeBasedMergeCandidates(
  entries: AutomaticMergeSegment[],
  policy: VectorSegmentMergePolicy,
  stalePressure: boolean,
): AutomaticMergeSegment[] {
  const minimumCount = stalePressure ? 1 : policy.mergeFactor;
  if (entries.length < minimumCount) return [];
  const starts = stalePressure
    ? entries.flatMap((entry, position) => entry.deletedDocuments > 0 ? [position] : [])
    : [0];
  for (const start of starts) {
    const selected: AutomaticMergeSegment[] = [];
    let bytes = 0;
    for (const entry of entries.slice(start, start + policy.maxMergeAtOnce)) {
      if (entry.bytes + bytes > policy.maxMergedSegmentBytes) break;
      selected.push(entry);
      bytes += entry.bytes;
    }
    if (selected.length >= (stalePressure ? 1 : 2)) return selected;
  }
  return [];
}

export function planVectorSegmentMerge(
  vectorSegments: VectorIndexSegment[],
  policy: VectorSegmentMergePolicy,
): VectorSegmentMergePlan {
  const unchanged = vectorSegments.map((_, position) => position);
  if (!policy.mergesEnabled || vectorSegments.length === 0) {
    return { changed: false, mergePositions: [], vectorSegmentOrder: unchanged };
  }
  const entries: AutomaticMergeSegment[] = vectorSegments.map((segment, position) => {
    const documentCount = segment.documentSequenceNumbers.size;
    const liveDocumentCount = Math.max(0, Math.min(documentCount, segment.liveDocumentCount));
    return {
      position,
      documentCount,
      liveDocumentCount,
      bytes: estimateVectorSegmentBytes(segment),
      deletedDocuments: Math.max(0, documentCount - liveDocumentCount),
    };
  });
  const liveEntries = entries.filter((entry) => entry.liveDocumentCount > 0);
  const droppedEmptySegments = liveEntries.length !== entries.length;
  if (liveEntries.length === 0) {
    return { changed: droppedEmptySegments, mergePositions: [], vectorSegmentOrder: [] };
  }
  const totalDocuments = entries.reduce((sum, entry) => sum + entry.documentCount, 0);
  const deletedDocuments = entries.reduce((sum, entry) => sum + entry.deletedDocuments, 0);
  const stalePressure = totalDocuments > 0 && deletedDocuments / totalDocuments * 100 > policy.deletesPctAllowed;
  const sizes = liveEntries.map((entry) => Math.max(1, entry.bytes * entry.liveDocumentCount / entry.documentCount));
  const allowedSegments = policy.type === "tiered"
    ? allowedTieredSegmentCount(sizes, policy)
    : Number.POSITIVE_INFINITY;
  const overBudget = policy.type === "tiered"
    ? liveEntries.length > allowedSegments
    : liveEntries.length >= policy.mergeFactor;
  if (!overBudget && !stalePressure) {
    return {
      changed: droppedEmptySegments,
      mergePositions: [],
      vectorSegmentOrder: liveEntries.map((entry) => entry.position),
    };
  }

  let selected: AutomaticMergeSegment[];
  if (policy.type === "time_based") {
    selected = timeBasedMergeCandidates(liveEntries, policy, stalePressure);
  } else {
    const eligible = liveEntries.filter((entry) => entry.bytes <= policy.maxMergedSegmentBytes || entry.deletedDocuments > 0);
    const ordered = [...eligible].sort((left, right) => {
      if (stalePressure && left.deletedDocuments !== right.deletedDocuments) {
        return right.deletedDocuments - left.deletedDocuments;
      }
      const leftAdjusted = left.bytes * left.liveDocumentCount / left.documentCount;
      const rightAdjusted = right.bytes * right.liveDocumentCount / right.documentCount;
      return leftAdjusted - rightAdjusted || left.position - right.position;
    });
    const requiredCount = overBudget
      ? Math.max(2, Math.min(policy.maxMergeAtOnce, liveEntries.length - allowedSegments + 1))
      : 1;
    selected = [];
    let totalBytes = 0;
    for (const entry of ordered) {
      if (selected.length >= requiredCount || selected.length >= policy.maxMergeAtOnce) break;
      const adjustedBytes = Math.max(1, entry.bytes * entry.liveDocumentCount / entry.documentCount);
      if (totalBytes + adjustedBytes > policy.maxMergedSegmentBytes) continue;
      selected.push(entry);
      totalBytes += adjustedBytes;
    }
  }

  const minimumSelected = overBudget ? 2 : 1;
  if (selected.length < minimumSelected) {
    return {
      changed: droppedEmptySegments,
      mergePositions: [],
      vectorSegmentOrder: liveEntries.map((entry) => entry.position),
    };
  }
  const selectedPositions = new Set(selected.map((entry) => entry.position));
  const firstSelected = Math.min(...selectedPositions);
  const vectorSegmentOrder = entries.flatMap((entry) => {
    if (entry.liveDocumentCount === 0) return [];
    if (selectedPositions.has(entry.position)) return entry.position === firstSelected ? [null] : [];
    return [entry.position];
  });
  return {
    changed: true,
    mergePositions: selected.map((entry) => entry.position),
    vectorSegmentOrder,
  };
}

export function maybeMergeVectorSegments(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
  mappings: Record<string, unknown>,
  policy: VectorSegmentMergePolicy,
): boolean {
  const documentMap = new Map([...documents].map((document) => [document.id, document]));
  const plan = planVectorSegmentMerge(index.vectorSegments, policy);
  if (!plan.changed) return false;
  const selectedDocuments = new Map<string, VectorSegmentDocument>();
  for (const position of plan.mergePositions) {
    const segment = index.vectorSegments[position]!;
    for (const [id, sequenceNumber] of segment.documentSequenceNumbers) {
      const document = documentMap.get(id);
      if (document && (document.seqNo ?? -1) === sequenceNumber) selectedDocuments.set(id, document);
    }
  }
  const merged = plan.mergePositions.length > 0
    ? buildVectorIndexSegment(selectedDocuments.values(), mappings, {
      diskBbqMergeProfiles: vectorMergeTrainingProfiles(
        plan.mergePositions.map((position) => index.vectorSegments[position]!),
        selectedDocuments.values(),
      ),
    })
    : undefined;
  replaceVectorSegmentList(index, plan.vectorSegmentOrder.flatMap((position) => position === null
    ? merged ? [merged] : []
    : [index.vectorSegments[position]!]));
  return true;
}

export function searchHnswVectorField(
  index: HnswVectorFieldIndex,
  query: number[],
  maximum: number,
  eligibleDocumentIds?: VectorDocumentEligibility,
  includeRawSimilarity = false,
): Array<{ documentId: string; score: number; rawSimilarity: number }> {
  if (maximum <= 0 || index.entryPoint === undefined || index.activeNodeByDocument.size === 0) return [];
  const expectedLength = index.elementType === "bit" ? index.dimensions / 8 : index.dimensions;
  if (query.length !== expectedLength) return [];
  const totalNodes = index.nodes.size;
  if (maximum >= totalNodes) {
    const candidates = [...index.activeNodeByDocument.entries()].flatMap(([documentId, key]) => {
      const node = index.nodes.get(key);
      if (!node || index.activeNodeByDocument.get(node.documentId) !== key
        || !vectorDocumentIsEligible(eligibleDocumentIds, documentId)) return [];
      const score = scoreVectors(query, node.vector, index);
      if (!Number.isFinite(score)) return [];
      return [{
        key,
        documentId,
        score,
        rawSimilarity: includeRawSimilarity ? rawSimilarityVectors(query, node.vector, index) : Number.NaN,
      }];
    }).sort(sortScoredNodes);
    return candidates.slice(0, maximum).map(({ documentId, score, rawSimilarity }) => ({ documentId, score, rawSimilarity }));
  }
  let entryPoint = index.entryPoint;
  for (let layer = index.maxLevel; layer > 0; layer -= 1) entryPoint = greedyAtLayer(index, query, entryPoint, layer);
  let ef = Math.min(totalNodes, Math.max(maximum, index.maxConnections * 2, 1));
  let candidates: ScoredNode[] = [];
  while (true) {
    candidates = searchLayer(index, query, entryPoint, ef, 0);
    const eligibleCount = candidates.filter(({ key }) => {
      const node = index.nodes.get(key);
      return node !== undefined
        && index.activeNodeByDocument.get(node.documentId) === key
        && vectorDocumentIsEligible(eligibleDocumentIds, node.documentId);
    }).length;
    if (eligibleCount >= maximum || ef >= totalNodes) break;
    ef = Math.min(totalNodes, Math.max(ef + 1, ef * 2));
  }
  return candidates.flatMap(({ key, score }) => {
    const node = index.nodes.get(key);
    if (!node || !Number.isFinite(score) || index.activeNodeByDocument.get(node.documentId) !== key) return [];
    if (!vectorDocumentIsEligible(eligibleDocumentIds, node.documentId)) return [];
    return [{
      documentId: node.documentId,
      score,
      rawSimilarity: includeRawSimilarity ? rawSimilarityVectors(query, node.vector, index) : Number.NaN,
    }];
  }).slice(0, maximum);
}

export function searchDiskBbqVectorField(
  index: DiskBbqVectorFieldIndex,
  query: number[],
  maximum: number,
  k: number,
  visitPercentage = 0,
  eligibleDocumentIds?: VectorDocumentEligibility,
  numCandidates = maximum,
  minimumCompetitiveScore: number | SharedMinCompetitiveScore = Number.NEGATIVE_INFINITY,
): Array<{ documentId: string; score: number; rawSimilarity: number }> {
  if (maximum <= 0 || index.clusters.size === 0 || query.length !== index.dimensions) return [];
  const vectorCount = index.vectors.size;
  const ratio = visitPercentage > 0
    ? Math.min(1, visitPercentage / 100)
    : dynamicVisitRatio(vectorCount, k, numCandidates);
  const targetClusters = Math.max(1, Math.min(index.clusters.size, Math.ceil(index.clusters.size * ratio)));
  const rankedClusters = nearestDiskBbqClusters(index, prepareDiskBbqVector(query, index.similarity), targetClusters);
  const candidates = new DiskBbqCandidateHeap(maximum);
  const sharedScore = minimumCompetitiveScore instanceof SharedMinCompetitiveScore ? minimumCompetitiveScore : undefined;
  const fixedMinimumCompetitiveScore = typeof minimumCompetitiveScore === "number"
    ? minimumCompetitiveScore
    : Number.NEGATIVE_INFINITY;
  for (let position = 0; position < rankedClusters.length; position += 1) {
    const cluster = rankedClusters[position]!;
    const queryByCentroid = new Map<number, DiskBbqQuantizedVector>();
    const documentIds = new Set([...cluster.documentIds, ...cluster.overspillDocumentIds]);
    for (const documentId of documentIds) {
      if (!vectorDocumentIsEligible(eligibleDocumentIds, documentId)) continue;
      const document = diskBbqRepresentation(index, documentId, cluster.id);
      if (!document) continue;
      const centroid = cluster.quantizationCentroids.get(document.centroidId);
      if (!centroid) continue;
      let quantizedQuery = queryByCentroid.get(centroid.id);
      if (!quantizedQuery) {
        quantizedQuery = quantizeOsq(
          prepareDiskBbqVector(query, index.similarity),
          centroid.values,
          queryQuantizationBits(index.bits),
          index.similarity,
          cluster.id,
          centroid.id,
        );
        queryByCentroid.set(centroid.id, quantizedQuery);
      }
      const result = diskBbqQuantizedScore(quantizedQuery, document, centroid, index.similarity);
      const currentMinimumCompetitiveScore = Math.max(
        fixedMinimumCompetitiveScore,
        sharedScore?.get() ?? Number.NEGATIVE_INFINITY,
        candidates.minimumCompetitiveScore,
      );
      if (result.score < currentMinimumCompetitiveScore) continue;
      candidates.add({ documentId, score: result.score, rawSimilarity: result.rawSimilarity });
      if (sharedScore?.canPublish && candidates.size === maximum) {
        sharedScore.publish(candidates.minimumCompetitiveScore);
      }
    }
  }
  return candidates.sorted();
}

export function serializeDiskBbqVectorFields(index: InvertedIndex): string | undefined {
  const segments = [
    ...index.vectorSegments.map((segment) => [...segment.diskBbqFields.entries()]),
    ...(index.vectorDocumentSequenceNumbers.size > 0
      ? [[...index.diskBbqFields.entries()]]
      : []),
  ];
  if (segments.every((segment) => segment.length === 0)) return undefined;
  const payload = JSON.stringify({ schemaVersion: 2, segments }, (_key, value: unknown) => {
    if (value instanceof Map) return { $diskBbqType: "map", entries: [...value.entries()] };
    if (value instanceof Set) return { $diskBbqType: "set", values: [...value.values()] };
    if (value instanceof Uint8Array) {
      return { $diskBbqType: "uint8", base64: Buffer.from(value).toString("base64") };
    }
    return value;
  });
  return gzipSync(Buffer.from(payload, "utf8")).toString("base64");
}

function restoredDiskBbqFieldMatches(
  restored: DiskBbqVectorFieldIndex,
  current: DiskBbqVectorFieldIndex,
): boolean {
  if (restored.similarity !== current.similarity
    || restored.elementType !== current.elementType
    || restored.dimensions !== current.dimensions
    || restored.indexType !== current.indexType
    || restored.bits !== current.bits
    || restored.clusterSize !== current.clusterSize
    || restored.defaultVisitPercentage !== current.defaultVisitPercentage
    || restored.rescoreOversample !== current.rescoreOversample
    || !(restored.vectors instanceof Map)
    || !(restored.clusters instanceof Map)
    || !(restored.clusterByDocument instanceof Map)
    || !(restored.overspillClusterByDocument instanceof Map)
    || restored.vectors.size !== current.vectors.size) return false;
  for (const documentId of current.vectors.keys()) {
    const representations = restored.vectors.get(documentId);
    if (!Array.isArray(representations) || representations.length < 1 || representations.length > 2) return false;
    for (const vector of representations) {
      const cluster = restored.clusters.get(vector.clusterId);
      const centroid = cluster?.quantizationCentroids.get(vector.centroidId);
      if (!(vector.values instanceof Uint8Array) || !cluster || !centroid
        || vector.dimensions !== restored.dimensions
        || vector.values.length !== (vector.bits === 7 ? vector.dimensions : Math.ceil(vector.dimensions * vector.bits / 8))) return false;
    }
  }
  for (const [documentId, clusterId] of restored.clusterByDocument) {
    if (!diskBbqRepresentation(restored, documentId, clusterId)
      || !restored.clusters.get(clusterId)?.documentIds.has(documentId)) return false;
  }
  for (const [documentId, clusterId] of restored.overspillClusterByDocument) {
    if (!diskBbqRepresentation(restored, documentId, clusterId)
      || !restored.clusters.get(clusterId)?.overspillDocumentIds.has(documentId)) return false;
  }
  const graph = restored.centroidGraph;
  if (!(graph?.nodes instanceof Map) || !(graph.activeNodeByDocument instanceof Map)) return false;
  const omittedCentroidGraph = restored.clusters.size < MIN_DISK_BBQ_CENTROID_GRAPH_SIZE
    && graph.activeNodeByDocument.size === 0;
  if (!omittedCentroidGraph && graph.activeNodeByDocument.size !== restored.clusters.size) return false;
  if (!omittedCentroidGraph) {
    for (const clusterId of restored.clusters.keys()) {
      const activeKey = graph.activeNodeByDocument.get(String(clusterId));
      if (activeKey === undefined || !graph.nodes.has(activeKey)) return false;
    }
  }
  return true;
}

export function restoreDiskBbqVectorFields(index: InvertedIndex, serialized: string | undefined): boolean {
  if (!serialized) return index.diskBbqFields.size === 0
    && index.vectorSegments.every((segment) => segment.diskBbqFields.size === 0);
  try {
    const restored = JSON.parse(gunzipSync(Buffer.from(serialized, "base64")).toString("utf8"), (_key, value: unknown) => {
      if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
      const tagged = value as { $diskBbqType?: string; entries?: Array<[unknown, unknown]>; values?: unknown[]; base64?: string };
      if (tagged.$diskBbqType === "map" && Array.isArray(tagged.entries)) return new Map(tagged.entries);
      if (tagged.$diskBbqType === "set" && Array.isArray(tagged.values)) return new Set(tagged.values);
      if (tagged.$diskBbqType === "uint8" && typeof tagged.base64 === "string") {
        return Uint8Array.from(Buffer.from(tagged.base64, "base64"));
      }
      return value;
    }) as unknown;
    if (!Array.isArray(restored)) {
      if (restored === null || typeof restored !== "object") return false;
      const payload = restored as { schemaVersion?: unknown; segments?: unknown };
      if (payload.schemaVersion !== 2 || !Array.isArray(payload.segments)) return false;
      const currentSegments = [
        ...index.vectorSegments.map((segment) => segment.diskBbqFields),
        ...(index.vectorDocumentSequenceNumbers.size > 0 ? [index.diskBbqFields] : []),
      ];
      if (payload.segments.length !== currentSegments.length) return false;
      const restoredSegments: Map<string, DiskBbqVectorFieldIndex>[] = [];
      let restoredAny = false;
      for (let position = 0; position < currentSegments.length; position += 1) {
        const entries = payload.segments[position];
        const currentFields = currentSegments[position]!;
        if (!Array.isArray(entries)) {
          restoredSegments.push(currentFields);
          continue;
        }
        const restoredFields = new Map(entries as Array<[string, DiskBbqVectorFieldIndex]>);
        const mergedFields = new Map(currentFields);
        for (const [field, current] of currentFields) {
          const saved = restoredFields.get(field);
          if (saved && restoredDiskBbqFieldMatches(saved, current)) {
            mergedFields.set(field, saved);
            restoredAny = true;
          }
        }
        restoredSegments.push(mergedFields);
      }
      for (let position = 0; position < index.vectorSegments.length; position += 1) {
        index.vectorSegments[position]!.diskBbqFields = restoredSegments[position]!;
        delete index.vectorSegments[position]!.estimatedBytes;
        index.vectorSegments[position]!.estimatedBytes = estimateVectorSegmentBytes(index.vectorSegments[position]!);
      }
      if (index.vectorDocumentSequenceNumbers.size > 0) index.diskBbqFields = restoredSegments.at(-1)!;
      return restoredAny || currentSegments.every((segment) => segment.size === 0);
    }
    const restoredFields = new Map(restored as Array<[string, DiskBbqVectorFieldIndex]>);
    if (restoredFields.size !== index.diskBbqFields.size) return false;
    for (const [field, current] of index.diskBbqFields) {
      const saved = restoredFields.get(field);
      if (!saved || !restoredDiskBbqFieldMatches(saved, current)) return false;
    }
    index.diskBbqFields = restoredFields;
    return true;
  } catch {
    return false;
  }
}

export function serializeTrainedDiskBbqVectorFields(
  index: InvertedIndex,
  documents: Iterable<VectorSegmentDocument>,
): string | undefined {
  trainDiskBbqVectorFields(index, documents);
  return serializeDiskBbqVectorFields(index);
}
