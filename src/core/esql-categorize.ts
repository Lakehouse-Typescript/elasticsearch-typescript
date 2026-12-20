import { readFileSync } from "node:fs";
import { esqlCategorizationTokens } from "./analysis.js";

export interface EsqlCategorizeOptions {
  analyzer?: string;
  outputFormat: "regex" | "tokens";
  similarityThreshold: number;
}

interface WeightedToken {
  id: number;
  weight: number;
}

interface TokenCategory {
  id: number;
  baseTokens: WeightedToken[];
  baseWeight: number;
  baseLength: number;
  maxLength: number;
  commonBegin: number;
  commonEnd: number;
  commonTokens: Array<{ id: number; weight: number }>;
  commonWeight: number;
  originalUniqueWeight: number;
  matches: number;
}

let partOfSpeechDictionary: Map<string, string> | undefined;

function loadDictionary(): Map<string, string> {
  if (partOfSpeechDictionary) return partOfSpeechDictionary;
  const dictionary = new Map<string, string>();
  const content = readFileSync(new URL("../../resources/elasticsearch-ml-en.dict", import.meta.url), "utf8");
  for (const line of content.split(/\r?\n/u)) {
    if (!line) continue;
    const separator = line.indexOf("@");
    if (separator > 0 && separator + 1 < line.length) {
      dictionary.set(line.slice(0, separator).toLocaleLowerCase("en-US"), line[separator + 1]!);
    }
  }
  partOfSpeechDictionary = dictionary;
  return dictionary;
}

function tokenWeight(token: string, dictionary: Map<string, string>, previousDictionaryWords: number): {
  weight: number;
  consecutiveDictionaryWords: number;
} {
  if (token.length < 2) return { weight: 1, consecutiveDictionaryWords: 0 };
  const partOfSpeech = dictionary.get(token.toLocaleLowerCase("en-US"));
  if (partOfSpeech === undefined) return { weight: 1, consecutiveDictionaryWords: 0 };
  const extra = ["V", "t", "i"].includes(partOfSpeech) ? 5 : 2;
  const consecutiveDictionaryWords = previousDictionaryWords + 1;
  const adjacencyBoost = consecutiveDictionaryWords >= 3 ? 6 : 1;
  return { weight: 1 + extra * adjacencyBoost, consecutiveDictionaryWords };
}

function minReweightedTokenWeight(weight: number): number {
  return weight <= 6 ? weight : 1 + Math.floor((weight - 1) / 6);
}

function maxReweightedTokenWeight(weight: number): number {
  return weight <= 2 || weight > 6 ? weight : 1 + (weight - 1) * 6;
}

function minimumMatchingWeight(weight: number, threshold: number): number {
  if (weight === 0) return 0;
  const product = Math.fround(Math.fround(weight) * threshold);
  return Math.floor(Math.fround(product + Math.fround(0.000001))) + 1;
}

function maximumMatchingWeight(weight: number, threshold: number): number {
  if (weight === 0) return 0;
  const quotient = Math.fround(Math.fround(weight) / threshold);
  return Math.ceil(Math.fround(quotient - Math.fround(0.000001))) - 1;
}

function uniqueWeightedTokens(tokens: WeightedToken[]): Array<{ id: number; weight: number }> {
  const weights = new Map<number, number>();
  for (const token of tokens) weights.set(token.id, (weights.get(token.id) ?? 0) + token.weight);
  return [...weights].map(([id, weight]) => ({ id, weight })).sort((left, right) => left.id - right.id);
}

function weightedEditDistance(left: WeightedToken[], right: WeightedToken[]): number {
  if (left.length === 0) return right.reduce((sum, token) => sum + token.weight, 0);
  if (right.length === 0) return left.reduce((sum, token) => sum + token.weight, 0);
  let previous = new Array<number>(right.length + 1).fill(0);
  let current = new Array<number>(right.length + 1).fill(0);
  for (let position = 0; position < right.length; position += 1) {
    current[position + 1] = current[position]! + right[position]!.weight;
  }
  for (const leftToken of left) {
    [previous, current] = [current, previous];
    current[0] = previous[0]! + leftToken.weight;
    for (let position = 0; position < right.length; position += 1) {
      const rightToken = right[position]!;
      const deletion = previous[position + 1]! + leftToken.weight;
      const insertion = current[position]! + rightToken.weight;
      const substitution = previous[position]! + (leftToken.id === rightToken.id ? 0 : Math.max(leftToken.weight, rightToken.weight));
      current[position + 1] = Math.min(deletion, insertion, substitution);
    }
  }
  return current[right.length]!;
}

function similarity(left: WeightedToken[], leftWeight: number, right: WeightedToken[], rightWeight: number): number {
  const maximum = Math.max(leftWeight, rightWeight);
  if (maximum === 0) return 1;
  const distanceRatio = Math.fround(Math.fround(weightedEditDistance(left, right)) / Math.fround(maximum));
  return Math.fround(1 - distanceRatio);
}

function maxMatchingStringLength(category: TokenCategory): number {
  const extendedLength = Math.min(
    Math.floor(category.maxLength * 11 / 10),
    Math.trunc(Math.fround(category.baseLength * Math.max(Math.fround(category.commonTokens.length / 1.5), 2))),
  );
  return Math.max(category.maxLength, extendedLength);
}

function missingCommonWeight(category: TokenCategory, tokens: Array<{ id: number; weight: number }>): number {
  let presentWeight = 0;
  let commonIndex = 0;
  let tokenIndex = 0;
  while (commonIndex < category.commonTokens.length && tokenIndex < tokens.length) {
    const common = category.commonTokens[commonIndex]!;
    const token = tokens[tokenIndex]!;
    if (common.id < token.id) {
      commonIndex += 1;
      continue;
    }
    if (common.id === token.id) {
      presentWeight += common.weight;
      commonIndex += 1;
    }
    tokenIndex += 1;
  }
  return category.commonWeight - presentWeight;
}

function hasAllCommonTokens(category: TokenCategory, tokens: Array<{ id: number; weight: number }>): boolean {
  let tokenIndex = 0;
  for (const common of category.commonTokens) {
    while (tokenIndex < tokens.length && tokens[tokenIndex]!.id < common.id) tokenIndex += 1;
    if (tokenIndex >= tokens.length || tokens[tokenIndex]!.id !== common.id) return false;
    tokenIndex += 1;
  }
  return true;
}

function hasCommonTokensInOrder(category: TokenCategory, tokens: WeightedToken[]): boolean {
  let tokenIndex = 0;
  const commonIds = new Set(category.commonTokens.map((token) => token.id));
  for (let index = category.commonBegin; index < category.commonEnd; index += 1) {
    const baseToken = category.baseTokens[index]!;
    if (!commonIds.has(baseToken.id)) continue;
    while (tokenIndex < tokens.length && tokens[tokenIndex]!.id !== baseToken.id) tokenIndex += 1;
    if (tokenIndex >= tokens.length) return false;
    tokenIndex += 1;
  }
  return true;
}

function matchesSearch(category: TokenCategory, weight: number, length: number, unique: Array<{ id: number; weight: number }>, tokens: WeightedToken[]): boolean {
  return (category.baseWeight === 0) === (weight === 0)
    && maxMatchingStringLength(category) >= length
    && hasAllCommonTokens(category, unique)
    && hasCommonTokensInOrder(category, tokens);
}

function updateOrderedCommonTokens(category: TokenCategory, newTokens: WeightedToken[]): void {
  const commonIds = new Set(category.commonTokens.map((token) => token.id));
  while (category.commonEnd > category.commonBegin && !commonIds.has(category.baseTokens[category.commonEnd - 1]!.id)) {
    category.commonEnd -= 1;
  }
  while (category.commonBegin < category.commonEnd && !commonIds.has(category.baseTokens[category.commonBegin]!.id)) {
    category.commonBegin += 1;
  }

  let bestBegin = category.commonEnd;
  let bestEnd = category.commonEnd;
  let bestWeight = 0;
  for (let tryBegin = category.commonBegin; tryBegin < category.commonEnd; tryBegin += 1) {
    let newIndex = 0;
    let tryWeight = 0;
    for (let commonIndex = tryBegin; commonIndex < category.commonEnd; commonIndex += 1) {
      const baseToken = category.baseTokens[commonIndex]!;
      if (!commonIds.has(baseToken.id)) continue;
      while (newIndex < newTokens.length && newTokens[newIndex]!.id !== baseToken.id) newIndex += 1;
      if (newIndex >= newTokens.length) {
        if (tryWeight > bestWeight) {
          bestWeight = tryWeight;
          bestBegin = tryBegin;
          bestEnd = commonIndex;
        }
        break;
      }
      tryWeight += baseToken.weight;
    }
    if (newIndex < newTokens.length) {
      if (tryWeight > bestWeight) {
        bestWeight = tryWeight;
        bestBegin = tryBegin;
        bestEnd = category.commonEnd;
      }
      break;
    }
  }
  category.commonBegin = bestBegin;
  category.commonEnd = bestEnd;
}

function escapeRegexToken(token: string): string {
  const metacharacters = new Set(["\\", "|", "(", ")", "[", "]", "{", "}", "^", "$", ".", "+", "*", "?"]);
  return [...token].map((character) => metacharacters.has(character) ? `\\${character}` : character).join("");
}

function categoryKeyTokens(category: TokenCategory, tokenText: (id: number) => string): Array<{ index: number; text: string }> {
  const commonIds = new Set(category.commonTokens.map((token) => token.id));
  const selected: Array<{ index: number; text: string }> = [];
  let remainingBytes = 10_001;
  for (const [index, token] of category.baseTokens.entries()) {
    if (!commonIds.has(token.id)) continue;
    remainingBytes -= 1;
    const text = tokenText(token.id);
    const byteLength = Buffer.byteLength(text, "utf8");
    if (byteLength > remainingBytes) break;
    remainingBytes -= byteLength;
    selected.push({ index, text });
  }
  return selected;
}

export class EsqlCategorizer {
  private readonly dictionary = loadDictionary();
  private readonly tokenIds = new Map<string, number>();
  private readonly categoriesById: TokenCategory[] = [];
  private readonly categoriesByFrequency: TokenCategory[] = [];
  private readonly threshold: number;
  private readonly upperThreshold: number;

  constructor(readonly options: EsqlCategorizeOptions) {
    this.threshold = Math.fround(options.similarityThreshold / 100);
    this.upperThreshold = Math.fround(Math.fround(1 + this.threshold) / 2);
  }

  validateAnalyzer(settings: Record<string, unknown> = {}): void {
    if (this.options.analyzer !== undefined) esqlCategorizationTokens("", this.options.analyzer, settings);
  }

  categorize(value: unknown, settings: Record<string, unknown> = {}): number | null {
    if (typeof value !== "string") return null;
    const tokens = esqlCategorizationTokens(value, this.options.analyzer, settings);
    if (tokens.length === 0) return null;

    let consecutiveDictionaryWords = 0;
    const weightedTokens = tokens.map((token) => {
      let id = this.tokenIds.get(token);
      if (id === undefined) {
        id = this.tokenIds.size;
        this.tokenIds.set(token, id);
        this.tokenTexts[id] = token;
      }
      const weighted = tokenWeight(token, this.dictionary, consecutiveDictionaryWords);
      consecutiveDictionaryWords = weighted.consecutiveDictionaryWords;
      return { id, weight: weighted.weight };
    });
    const uniqueTokens = uniqueWeightedTokens(weightedTokens);
    const totalWeight = weightedTokens.reduce((sum, token) => sum + token.weight, 0);
    const minReweightedTotalWeight = weightedTokens.reduce((sum, token) => sum + minReweightedTokenWeight(token.weight), 0);
    const maxReweightedTotalWeight = weightedTokens.reduce((sum, token) => sum + maxReweightedTokenWeight(token.weight), 0);
    return this.findOrCreateCategory(
      weightedTokens,
      uniqueTokens,
      totalWeight,
      minReweightedTotalWeight,
      maxReweightedTotalWeight,
      value.length,
    ).id;
  }

  label(categoryId: number | null): string | null {
    if (categoryId === null) return null;
    const category = this.categoriesById[categoryId];
    if (!category) return null;
    const keyTokens = categoryKeyTokens(category, (id) => this.tokenText(id));
    if (this.options.outputFormat === "tokens") return keyTokens.map((token) => token.text).join(" ");
    if (keyTokens.length === 0 || category.commonBegin === category.commonEnd) return ".*";
    const pattern = keyTokens
      .filter((token) => token.index >= category.commonBegin && token.index < category.commonEnd)
      .map((token) => escapeRegexToken(token.text))
      .join(".+?");
    return `.*?${pattern}.*?`;
  }

  private readonly tokenTexts: string[] = [];

  private tokenText(id: number): string {
    return this.tokenTexts[id] ?? "";
  }

  private findOrCreateCategory(
    tokens: WeightedToken[],
    uniqueTokens: Array<{ id: number; weight: number }>,
    workWeight: number,
    minReweightedTotalWeight: number,
    maxReweightedTotalWeight: number,
    inputLength: number,
  ): TokenCategory {
    let minWeight = minimumMatchingWeight(minReweightedTotalWeight, this.threshold);
    let maxWeight = maximumMatchingWeight(maxReweightedTotalWeight, this.threshold);
    let bestIndex = -1;
    let bestSimilarity = this.threshold;

    for (let index = 0; index < this.categoriesByFrequency.length; index += 1) {
      const category = this.categoriesByFrequency[index]!;
      const strongSearchMatch = matchesSearch(category, workWeight, inputLength, uniqueTokens, tokens);
      if (!strongSearchMatch) {
        if (category.baseWeight < minWeight || category.baseWeight > maxWeight) continue;
        const missingWeight = missingCommonWeight(category, uniqueTokens);
        if (missingWeight > 0) {
          const commonRatio = Math.fround(Math.fround(category.commonWeight - missingWeight) / Math.fround(category.originalUniqueWeight));
          if (commonRatio < this.threshold) continue;
        }
      }

      const candidateSimilarity = similarity(tokens, workWeight, category.baseTokens, category.baseWeight);
      if (strongSearchMatch || candidateSimilarity > this.upperThreshold) {
        return this.addCategoryMatch(category, tokens, uniqueTokens, inputLength);
      }
      if (candidateSimilarity > bestSimilarity) {
        bestIndex = index;
        bestSimilarity = candidateSimilarity;
        minWeight = minimumMatchingWeight(minReweightedTotalWeight, candidateSimilarity);
        maxWeight = maximumMatchingWeight(maxReweightedTotalWeight, candidateSimilarity);
      }
    }

    if (bestIndex >= 0) {
      return this.addCategoryMatch(this.categoriesByFrequency[bestIndex]!, tokens, uniqueTokens, inputLength);
    }
    const commonWeight = uniqueTokens.reduce((sum, token) => sum + token.weight, 0);
    const category: TokenCategory = {
      id: this.categoriesById.length,
      baseTokens: tokens,
      baseWeight: workWeight,
      baseLength: inputLength,
      maxLength: inputLength,
      commonBegin: 0,
      commonEnd: tokens.length,
      commonTokens: uniqueTokens,
      commonWeight,
      originalUniqueWeight: commonWeight,
      matches: 1,
    };
    this.categoriesById.push(category);
    this.categoriesByFrequency.push(category);
    return category;
  }

  private addCategoryMatch(
    category: TokenCategory,
    tokens: WeightedToken[],
    uniqueTokens: Array<{ id: number; weight: number }>,
    inputLength: number,
  ): TokenCategory {
    const weights = new Map(uniqueTokens.map((token) => [token.id, token.weight]));
    category.commonTokens = category.commonTokens.filter((token) => weights.has(token.id));
    category.commonWeight = category.commonTokens.reduce((sum, token) => sum + token.weight, 0);
    updateOrderedCommonTokens(category, tokens);
    category.maxLength = Math.max(category.maxLength, inputLength);
    category.matches += 1;

    const currentIndex = this.categoriesByFrequency.indexOf(category);
    let targetIndex = currentIndex;
    while (targetIndex > 0 && category.matches > this.categoriesByFrequency[targetIndex - 1]!.matches) targetIndex -= 1;
    if (targetIndex !== currentIndex) {
      this.categoriesByFrequency.splice(currentIndex, 1);
      this.categoriesByFrequency.splice(targetIndex, 0, category);
    }
    return category;
  }
}
