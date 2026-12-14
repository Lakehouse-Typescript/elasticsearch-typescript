import type { DocumentSource, SearchIndexState, SearchHit, SearchRequest, SearchResult, StoredDocument, StoredScriptDefinition } from "./types.js";
import { badRequest } from "./errors.js";
import { indexedTokenVariants, queryTokenVariants, type SynonymAnalysisContext } from "./analysis.js";
import { executePainlessScript, validatePainlessScript, type PainlessExecutionContext } from "./painless.js";
import { safePathSegments, setSafePathValue } from "./safe-path.js";
import { runSuggesters } from "./suggest.js";
import { geoDistanceMeters, parseDistanceMeters, parseGeoPoints, pointInPolygon, type GeoPoint } from "./geo.js";
import { geoShapeFromPoints, matchesGeoShapeRelation, parseGeoShape, type GeoShapeGeometry, type GeoShapeRelation } from "./geo-shape.js";
import { isHnswIndexType, numericVector, searchHnswVectorField, vectorSimilarity, type VectorScore } from "./vector-index.js";
import {
  averageFieldLength,
  documentFrequency,
  fieldLength,
  postingsForTerm,
  termFrequency,
  tokenize,
} from "./inverted-index.js";

export { vectorSimilarity, type VectorScore } from "./vector-index.js";

interface MatchResult {
  matched: boolean;
  score: number;
}

interface Candidate {
  index: string;
  shardId: number;
  document: StoredDocument;
  runtimeSource?: DocumentSource;
  score: number;
  sortValues: unknown[];
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function fieldValue(source: DocumentSource, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (Array.isArray(current)) return current.flatMap((entry) => {
      const child = asObject(entry);
      return child && Object.hasOwn(child, segment) ? [child[segment]] : [];
    });
    const object = asObject(current);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    current = object[segment];
  }
  return current;
}

function sourceFieldNames(value: unknown, prefix = ""): string[] {
  const object = asObject(value);
  if (object) return Object.entries(object).flatMap(([key, child]) => sourceFieldNames(child, prefix ? `${prefix}.${key}` : key));
  if (Array.isArray(value)) {
    const objects = value.filter((entry) => asObject(entry));
    return objects.length > 0 ? objects.flatMap((entry) => sourceFieldNames(entry, prefix)) : prefix ? [prefix] : [];
  }
  return prefix ? [prefix] : [];
}

function flatten(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flatten) : [value];
}

function tokens(value: unknown): string[] {
  return tokenize(value);
}

function valuesEqual(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left === "number" && typeof right === "number") return left === right;
  return String(left) === String(right);
}

function compareValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  if (typeof left === "number" && typeof right === "number") return left - right;
  const leftDate = Date.parse(String(left));
  const rightDate = Date.parse(String(right));
  if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate - rightDate;
  return String(left).localeCompare(String(right));
}

function compareMappedValues(left: unknown, right: unknown, mapping: Record<string, unknown> | undefined): number {
  if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(String(mapping?.type))) {
    const leftNumber = Number(left);
    const rightNumber = Number(right);
    if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) return leftNumber - rightNumber;
  }
  return compareValues(left, right);
}

function termScore(field: string, term: string, document: StoredDocument, allDocuments: StoredDocument[], invertedIndex?: SearchIndexState["invertedIndex"]): number {
  const indexedField = invertedIndex?.fields.get(field);
  const indexedDocument = indexedField?.documents.get(document.id);
  const documentTokens = indexedField ? [] : flatten(fieldValue(document.source, field)).flatMap(tokens);
  const frequency = indexedField ? termFrequency(invertedIndex, field, term, document.id) : documentTokens.filter((token) => token === term).length;
  if (frequency === 0) return 0;
  const docFrequency = indexedField
    ? documentFrequency(invertedIndex, field, term) ?? 0
    : allDocuments.reduce((count, candidate) => count + (flatten(fieldValue(candidate.source, field)).flatMap(tokens).includes(term) ? 1 : 0), 0);
  const documentCount = indexedField?.documents.size ?? allDocuments.length;
  const averageLength = indexedField
    ? averageFieldLength(invertedIndex, field) ?? 1
    : allDocuments.length === 0
      ? 1
      : allDocuments.reduce((sum, candidate) => sum + flatten(fieldValue(candidate.source, field)).flatMap(tokens).length, 0) / allDocuments.length;
  const length = indexedDocument?.length ?? documentTokens.length;
  const inverseDocumentFrequency = Math.log(1 + (documentCount - docFrequency + 0.5) / (docFrequency + 0.5));
  const k1 = 1.2;
  const b = 0.75;
  const normalization = k1 * (1 - b + b * length / Math.max(averageLength, 1));
  return inverseDocumentFrequency * (frequency * (k1 + 1)) / (frequency + normalization);
}

function phraseMatches(actual: string[], query: string[], slop = 0): boolean {
  if (query.length === 0) return false;
  for (let start = 0; start < actual.length; start += 1) {
    if (actual[start] !== query[0]) continue;
    let position = start;
    let distance = 0;
    let matched = true;
    for (const term of query.slice(1)) {
      let next = position + 1;
      while (next < actual.length && actual[next] !== term && next - position - 1 <= slop) next += 1;
      if (next >= actual.length || actual[next] !== term) {
        matched = false;
        break;
      }
      distance += next - position - 1;
      if (distance > slop) {
        matched = false;
        break;
      }
      position = next;
    }
    if (matched) return true;
  }
  return false;
}

function phrasePrefixMatches(actual: string[], query: string[], slop = 0): boolean {
  if (query.length === 0) return false;
  const prefix = query.at(-1)!;
  if (query.length === 1) return actual.some((term) => term.startsWith(prefix));
  for (let start = 0; start < actual.length; start += 1) {
    if (actual[start] !== query[0]) continue;
    let position = start;
    let distance = 0;
    let matched = true;
    for (const term of query.slice(1, -1)) {
      let next = position + 1;
      while (next < actual.length && actual[next] !== term && next - position - 1 <= slop) next += 1;
      if (next >= actual.length || actual[next] !== term) {
        matched = false;
        break;
      }
      distance += next - position - 1;
      position = next;
    }
    if (!matched) continue;
    for (let next = position + 1; next < actual.length && next - position - 1 <= slop; next += 1) {
      if (actual[next]?.startsWith(prefix) && distance + next - position - 1 <= slop) return true;
    }
  }
  return false;
}

function minimumFromSpecifier(count: number, specifier: string): number | undefined {
  if (/^-?\d+$/.test(specifier)) {
    const parsed = Number(specifier);
    return parsed < 0 ? count + parsed : parsed;
  }
  const percentage = /^(-?\d+)%$/.exec(specifier);
  if (!percentage) return undefined;
  const value = Number(percentage[1]);
  const amount = Math.floor(count * Math.abs(value) / 100);
  return value < 0 ? count - amount : amount;
}

function minimumShouldMatch(count: number, value: unknown, fallback: number, minimum = 0): number {
  if (count <= 0) return 0;
  if (value === undefined || value === null) return Math.max(minimum, fallback);
  const text = String(value).trim();
  let resolved: number | undefined;
  if (text.includes("<")) {
    const conditions = text.split(/\s+/).map((condition) => {
      const match = /^(\d+)<(.+)$/.exec(condition);
      return match ? { threshold: Number(match[1]), specifier: match[2]! } : undefined;
    });
    if (conditions.some((condition) => !condition)
      || conditions.some((condition, index) => condition!.threshold <= 0
        || (index > 0 && condition!.threshold <= conditions[index - 1]!.threshold))) {
      throw badRequest(`invalid minimum_should_match value [${text}]`);
    }
    const parsedConditions = conditions as Array<{ threshold: number; specifier: string }>;
    for (let index = 0; index < parsedConditions.length; index += 1) {
      const condition = parsedConditions[index]!;
      const next = parsedConditions[index + 1];
      if (count <= condition.threshold) {
        resolved = count;
        break;
      }
      if (!next || count <= next.threshold) {
        resolved = minimumFromSpecifier(count, condition.specifier);
        break;
      }
    }
  } else {
    resolved = minimumFromSpecifier(count, text);
  }
  if (resolved === undefined || !Number.isFinite(resolved)) {
    throw badRequest(`invalid minimum_should_match value [${text}]`);
  }
  return Math.max(minimum, Math.min(count, Math.floor(resolved)));
}

function editDistance(left: string, right: string, maximum: number): number {
  if (Math.abs(left.length - right.length) > maximum) return maximum + 1;
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let leftIndex = 1; leftIndex <= left.length; leftIndex += 1) {
    const current = [leftIndex];
    let rowMinimum = current[0]!;
    for (let rightIndex = 1; rightIndex <= right.length; rightIndex += 1) {
      const cost = left[leftIndex - 1] === right[rightIndex - 1] ? 0 : 1;
      const distance = Math.min(
        current[rightIndex - 1]! + 1,
        previous[rightIndex]! + 1,
        previous[rightIndex - 1]! + cost,
      );
      current[rightIndex] = distance;
      rowMinimum = Math.min(rowMinimum, distance);
    }
    if (rowMinimum > maximum) return maximum + 1;
    previous = current;
  }
  return previous[right.length]!;
}

function fuzzyDistance(value: unknown, term: string): number {
  if (typeof value === "number" && Number.isFinite(Number(term))) return String(value) === term ? 0 : 3;
  const option = String(value ?? "AUTO").toUpperCase();
  if (option === "AUTO") return term.length <= 2 ? 0 : term.length <= 5 ? 1 : 2;
  const parsed = Number(option);
  return Number.isFinite(parsed) ? Math.max(0, Math.min(2, Math.floor(parsed))) : 2;
}

function queryFieldEntries(value: unknown): Array<{ field: string; boost: number }> {
  const options = asObject(value) ?? {};
  const fields = Array.isArray(options.fields) ? options.fields.map(String) : [];
  return fields.map((entry) => {
    const match = /^(.*?)(?:\^(\d+(?:\.\d+)?))?$/.exec(entry)!;
    return { field: match[1]!, boost: Number(match[2] ?? 1) };
  });
}

function globMatches(pattern: string, value: string, caseInsensitive = false): boolean {
  if (pattern.length > 512) throw badRequest("wildcard patterns must not exceed [512] characters");
  if (caseInsensitive) {
    pattern = pattern.toLocaleLowerCase();
    value = value.toLocaleLowerCase();
  }
  const patternCharacters = Array.from(pattern);
  const valueCharacters = Array.from(value);
  if (patternCharacters.length * valueCharacters.length > 10_000_000) {
    throw badRequest("wildcard pattern and field value exceed the matching complexity limit");
  }
  let patternIndex = 0;
  let valueIndex = 0;
  let lastStar = -1;
  let starValueIndex = 0;
  while (valueIndex < valueCharacters.length) {
    if (patternIndex < patternCharacters.length
      && (patternCharacters[patternIndex] === "?" || patternCharacters[patternIndex] === valueCharacters[valueIndex])) {
      patternIndex += 1;
      valueIndex += 1;
    } else if (patternCharacters[patternIndex] === "*") {
      lastStar = patternIndex;
      patternIndex += 1;
      starValueIndex = valueIndex;
    } else if (lastStar >= 0) {
      patternIndex = lastStar + 1;
      valueIndex = ++starValueIndex;
    } else return false;
  }
  while (patternCharacters[patternIndex] === "*") patternIndex += 1;
  return patternIndex === patternCharacters.length;
}

function assertSafeRegexPattern(pattern: string): void {
  if (pattern.length > 512) throw badRequest("regexp query patterns must not exceed [512] characters");
  let structure = "";
  let escaped = false;
  let inCharacterClass = false;
  for (const character of pattern) {
    if (escaped) {
      structure += "x";
      escaped = false;
    } else if (character === "\\") {
      structure += "x";
      escaped = true;
    } else if (inCharacterClass) {
      if (character === "]") inCharacterClass = false;
      structure += "x";
    } else if (character === "[") {
      inCharacterClass = true;
      structure += "x";
    } else {
      structure += character;
    }
  }
  const unboundedQuantifiers = structure.match(/\*|\+|\{\d*,\s*\}/g) ?? [];
  const repeatedAnyCharacter = structure.match(/\.\*|\.\+/g) ?? [];
  if (repeatedAnyCharacter.length > 1 || unboundedQuantifiers.length > 4
    || /\([^)]*(?:\*|\+|\{\d*,\s*\})[^)]*\)(?:\*|\+|\{)/.test(structure)
    || /\([^)]*\|[^)]*\)(?:\*|\+|\{)/.test(structure)) {
    throw badRequest("regexp query pattern has excessive backtracking complexity");
  }
}

function fieldsMatching(source: DocumentSource, pattern: string): string[] {
  return sourceFieldNames(source).filter((field) => globMatches(pattern, field));
}

function parseQueryString(query: unknown, options: Record<string, unknown>): unknown {
  const text = String(query ?? "").trim();
  if (!text || text === "*:*" || text === "*") return { match_all: {} };
  const defaultOperator = String(options.default_operator ?? "OR").toUpperCase() === "AND" ? "AND" : "OR";
  const configuredFields = Array.isArray(options.fields) ? options.fields.map(String) : [];
  const defaultField = String(options.default_field ?? (configuredFields.length ? "" : "*"));
  let pendingField: string | undefined;
  let pendingNegation = false;
  let connector = defaultOperator;
  let explicitOr = false;
  const groups: Array<{ positive: unknown[]; negative: unknown[] }> = [{ positive: [], negative: [] }];
  const tokensInQuery = text.match(/"(?:\\.|[^"\\])*"|&&|\|\||\(|\)|\S+/g) ?? [];
  const fieldsForTerm = (field: string | undefined): string[] => field
    ? [field]
    : configuredFields.length > 0 ? configuredFields : [defaultField || "*"];
  const buildClause = (field: string | undefined, rawTerm: string): unknown => {
    let term = rawTerm;
    const phrase = term.startsWith('"') && term.endsWith('"');
    if (phrase) term = term.slice(1, -1).replaceAll('\\"', '"').replaceAll("\\\\", "\\");
    else term = term.replaceAll("\\\\", "");
    if (!term) return { match_none: {} };
    const fuzzy = !phrase ? /^(.*)~(\d*)$/.exec(term) : undefined;
    if (fuzzy) term = fuzzy[1]!;
    const analyzer = typeof options.analyzer === "string" ? { analyzer: options.analyzer } : {};
    const explicitFields = fieldsForTerm(field);
    const wildcard = !phrase && /[*?]/.test(term);
    if (wildcard) {
      const queries = explicitFields.map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        const value = term.endsWith("*") && !term.slice(0, -1).includes("*") && !term.includes("?")
          ? { prefix: { [target]: { value: term.slice(0, -1), boost } } }
          : { wildcard: { [target]: { value: term, boost } } };
        return value;
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    if (fuzzy) {
      const fuzzyValue = { value: term, fuzziness: fuzzy[2] ? Number(fuzzy[2]) : "AUTO" };
      const queries = explicitFields.map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        return { fuzzy: { [target]: { ...fuzzyValue, boost } } };
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    if (explicitFields.some((entry) => entry.includes("^")) || explicitFields.length > 1 || explicitFields[0] === "*") {
      return { multi_match: { query: term, fields: explicitFields, type: phrase ? "phrase" : "best_fields", ...analyzer } };
    }
    const target = queryFieldEntries({ fields: explicitFields })[0]?.field ?? explicitFields[0]!;
    const analyzedQuery = Object.keys(analyzer).length > 0 ? { query: term, ...analyzer } : term;
    return phrase ? { match_phrase: { [target]: analyzedQuery } } : { match: { [target]: analyzedQuery } };
  };
  for (const rawToken of tokensInQuery) {
    if (rawToken === "(" || rawToken === ")") continue;
    if (rawToken === "AND" || rawToken === "&&") {
      connector = "AND";
      explicitOr = false;
      continue;
    }
    if (rawToken === "OR" || rawToken === "||") {
      connector = "OR";
      explicitOr = true;
      continue;
    }
    if (rawToken === "NOT") {
      pendingNegation = true;
      continue;
    }
    let token = rawToken;
    let forceAnd = false;
    if (token.startsWith("+")) {
      forceAnd = true;
      token = token.slice(1);
    } else if (token.startsWith("-")) {
      pendingNegation = true;
      token = token.slice(1);
    }
    const colon = token.indexOf(":");
    let field = pendingField;
    if (colon > 0) {
      field = token.slice(0, colon);
      token = token.slice(colon + 1);
    }
    if (field && !token) {
      pendingField = field;
      continue;
    }
    pendingField = undefined;
    const clause = buildClause(field, token);
    let group = groups.at(-1)!;
    if (pendingNegation) {
      if (explicitOr && (group.positive.length > 0 || group.negative.length > 0)) {
        groups.push({ positive: [], negative: [] });
        group = groups.at(-1)!;
      }
      group.negative.push(clause);
    }
    else {
      if (group.positive.length > 0 && (forceAnd ? false : connector === "OR")) groups.push({ positive: [], negative: [] });
      groups.at(-1)!.positive.push(clause);
    }
    pendingNegation = false;
    explicitOr = false;
    connector = defaultOperator;
  }
  const builtGroups = groups.filter((group) => group.positive.length > 0 || group.negative.length > 0).map((group) => {
    const positive = group.positive.length === 0 ? [{ match_all: {} }] : group.positive;
    if (positive.length === 1 && group.negative.length === 0) return positive[0];
    return {
      bool: {
        must: positive,
        ...(group.negative.length ? { must_not: group.negative } : {}),
      },
    };
  });
  if (builtGroups.length === 0) return { match_none: {} };
  if (builtGroups.length === 1 && options.minimum_should_match === undefined) return builtGroups[0];
  return {
    bool: {
      should: builtGroups,
      minimum_should_match: options.minimum_should_match ?? 1,
    },
  };
}

interface VectorCandidate extends Candidate {
  rawSimilarity: number;
  similarity: string;
}

function analysisContext(
  index: SearchIndexState,
  mappings = index.metadata.mappings,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
): SynonymAnalysisContext {
  return {
    mappings,
    settings: index.metadata.settings,
    indexName: index.metadata.name,
    ...(index.synonymSets ? { synonymSets: index.synonymSets } : {}),
    ...(storedScripts ? { storedScripts } : {}),
    ...(resolveGeoShape ? { resolveGeoShape } : {}),
  };
}

function resolvedAnalysisContext(context: SynonymAnalysisContext, mappings?: Record<string, unknown>): SynonymAnalysisContext {
  const resolvedMappings = context.mappings ?? mappings;
  return { ...context, ...(resolvedMappings ? { mappings: resolvedMappings } : {}) };
}

function uniqueTokenPaths(paths: string[][]): string[][] {
  const seen = new Set<string>();
  return paths.filter((path) => {
    const key = JSON.stringify(path);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

function analyzedDocumentTokens(source: DocumentSource, field: string, context: SynonymAnalysisContext): string[] {
  return flatten(fieldValue(source, field)).flatMap((value) =>
    indexedTokenVariants(String(value ?? ""), field, context).flat());
}

function fieldMapping(mappings: Record<string, unknown> | undefined, path: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  const runtimeMapping = asObject(asObject(mappings.runtime)?.[path]);
  if (runtimeMapping) return runtimeMapping;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    const child = Object.hasOwn(properties, segment) ? asObject(properties[segment])
      : Object.hasOwn(fields, segment) ? asObject(fields[segment]) : undefined;
    if (!child) return undefined;
    mapping = child;
  }
  return mapping;
}

function sourceFieldPath(mappings: Record<string, unknown> | undefined, path: string): string {
  if (!mappings || Object.hasOwn(asObject(mappings.runtime) ?? {}, path)) return path;
  let mapping: Record<string, unknown> = mappings;
  const sourceSegments: string[] = [];
  let usedMultiField = false;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    if (Object.hasOwn(properties, segment)) {
      const child = asObject(properties[segment]);
      if (!child) return path;
      sourceSegments.push(segment);
      mapping = child;
    } else if (Object.hasOwn(fields, segment)) {
      const child = asObject(fields[segment]);
      if (!child) return path;
      usedMultiField = true;
      mapping = child;
    } else {
      return path;
    }
  }
  return usedMultiField ? sourceSegments.join(".") : path;
}

function mappedDateFields(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  const properties = asObject(mappings?.properties) ?? {};
  const mappedProperties = Object.entries(properties).flatMap(([field, raw]) => {
    const mapping = asObject(raw);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${field}` : field;
    return [
      ...(mapping.type === "date" || mapping.type === "date_nanos" ? [path] : []),
      ...mappedDateFields(mapping, path),
    ];
  });
  if (prefix) return mappedProperties;
  const runtime = asObject(mappings?.runtime) ?? {};
  return [...mappedProperties, ...Object.entries(runtime).flatMap(([field, raw]) => {
    const mapping = asObject(raw);
    return mapping?.type === "date" || mapping?.type === "date_nanos" ? [field] : [];
  })];
}

interface PainlessScriptInput {
  source: string;
  params: Record<string, unknown>;
}

function painlessScriptInput(raw: unknown, context: SynonymAnalysisContext): PainlessScriptInput {
  const script = typeof raw === "string" ? { source: raw } : asObject(raw);
  if (!script) throw badRequest("Painless script must be a source string or script object");
  const stored = typeof script.id === "string" ? context.storedScripts?.get(script.id) : undefined;
  if (typeof script.id === "string" && !stored) throw badRequest(`stored script [${script.id}] not found`);
  const language = typeof script.lang === "string" ? script.lang : stored?.lang ?? "painless";
  if (language !== "painless" || stored && stored.lang !== "painless") throw badRequest(`script language [${language}] is not available in Query DSL`);
  const source = typeof script.source === "string" ? script.source : typeof stored?.source === "string" ? stored.source : undefined;
  if (!source) throw badRequest("Painless script requires a source or stored script ID");
  return { source, params: asObject(script.params) ?? {} };
}

function runQueryScript(
  raw: unknown,
  scriptContext: PainlessExecutionContext | "terms_set",
  document: StoredDocument,
  context: SynonymAnalysisContext,
  score = 1,
  extraParams: Record<string, unknown> = {},
): unknown {
  const script = painlessScriptInput(raw, context);
  return executePainlessScript(script.source, {
    context: scriptContext,
    params: { ...script.params, ...extraParams },
    document: document.source,
    source: document.source,
    dateFields: mappedDateFields(context.mappings),
    score,
  });
}

function runtimeScriptContext(type: unknown): PainlessExecutionContext {
  if (type === "boolean") return "boolean_field";
  if (type === "date" || type === "date_nanos") return "date_field";
  if (["double", "float", "half_float", "scaled_float"].includes(String(type))) return "double_field";
  if (["long", "integer", "short", "byte"].includes(String(type))) return "long_field";
  if (["keyword", "constant_keyword", "wildcard"].includes(String(type))) return "keyword_field";
  if (type === "ip") return "ip_field";
  if (type === "geo_point") return "geo_point_field";
  if (type === "composite") return "composite_field";
  throw badRequest(`runtime field type [${String(type)}] is not supported`);
}

function setRuntimeFieldValue(source: DocumentSource, path: string, value: unknown): void {
  setSafePathValue(source, path, value, { emptyPathMessage: "runtime field name must not be empty" });
}

function runtimeMappingsForIndex(
  mappings: Record<string, unknown>,
  runtimeMappings: Record<string, unknown>,
): Record<string, unknown> {
  const result = structuredClone(mappings);
  const existingRuntime = asObject(result.runtime) ?? {};
  result.runtime = { ...existingRuntime, ...structuredClone(runtimeMappings) };
  return result;
}

function runtimeSourceForDocument(
  document: StoredDocument,
  runtimeMappings: Record<string, unknown>,
  mappings: Record<string, unknown>,
  context: SynonymAnalysisContext,
): DocumentSource {
  const source = structuredClone(document.source);
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    if (definition.script === undefined) continue;
    const scriptContext = runtimeScriptContext(definition.type);
    const result = runQueryScript(
      definition.script,
      scriptContext,
      { ...document, source },
      { ...context, mappings },
    );
    if (result === undefined || result === null || Array.isArray(result) && result.length === 0) continue;
    setRuntimeFieldValue(source, name, result);
  }
  return source;
}

function vectorOptions(index: SearchIndexState, rawOptions: unknown, allowUnindexed: boolean): {
  field: string;
  queryVector: number[];
  similarity: string;
  mapping: Record<string, unknown>;
} {
  const options = asObject(rawOptions) ?? {};
  const field = String(options.field ?? "");
  if (!field) throw badRequest("kNN search requires a vector field");
  if (options.query_vector_builder !== undefined) throw badRequest("query_vector_builder requires an inference service");
  const mapping = fieldMapping(index.metadata.mappings, field);
  if (!mapping || mapping.type !== "dense_vector") throw badRequest(`field [${field}] is not mapped as [dense_vector]`);
  if (!allowUnindexed && mapping.index === false) throw badRequest(`field [${field}] is not indexed for kNN search`);
  const queryVector = numericVector(options.query_vector, String(mapping.element_type ?? "float"));
  if (!queryVector) throw badRequest("query_vector must be a non-empty vector array or encoded vector string");
  if (["byte", "bit"].includes(String(mapping.element_type))
    && !queryVector.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) {
    throw badRequest(`query_vector for [${mapping.element_type}] fields must contain integers between [-128] and [127]`);
  }
  const dimensions = Number(mapping.dims);
  const vectorLength = mapping.element_type === "bit" ? dimensions / 8 : dimensions;
  if (Number.isFinite(dimensions) && dimensions > 0 && queryVector.length !== vectorLength) {
    throw badRequest(`query_vector has [${queryVector.length}] dimensions but field [${field}] has [${dimensions}]`);
  }
  const similarity = String(options.similarity_function ?? mapping.similarity ?? (mapping.element_type === "bit" ? "l2_norm" : "cosine"));
  if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) {
    throw badRequest(`unsupported dense_vector similarity [${similarity}]`);
  }
  if (mapping.element_type === "bit" && similarity !== "l2_norm") throw badRequest("bit vectors only support [l2_norm] similarity");
  const queryMagnitude = Math.sqrt(queryVector.reduce((sum, value) => sum + value * value, 0));
  if (similarity === "cosine" && queryMagnitude === 0) throw badRequest("query_vector cannot be a zero vector with [cosine] similarity");
  if (similarity === "dot_product" && mapping.element_type !== "byte") {
    if (Math.abs(queryMagnitude - 1) > 0.001) throw badRequest("query_vector must have unit length for [dot_product] similarity");
  }
  return { field, queryVector, similarity, mapping };
}

function passesSimilarityThreshold(rawSimilarity: number, similarity: string, threshold: unknown): boolean {
  if (threshold === undefined || threshold === null) return true;
  const value = Number(threshold);
  if (!Number.isFinite(value)) return true;
  return similarity === "l2_norm" ? rawSimilarity <= value : rawSimilarity >= value;
}

function vectorSearchCandidates(
  indices: SearchIndexState[],
  rawOptions: unknown,
  defaultK: number,
  allowUnindexed = false,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
): VectorCandidate[] {
  const options = asObject(rawOptions) ?? {};
  const normalizedDefaultK = Number.isFinite(defaultK) ? Math.max(1, Math.floor(defaultK)) : 10;
  const requestedK = Number(options.k ?? normalizedDefaultK);
  if (!Number.isSafeInteger(requestedK) || requestedK < 1 || requestedK > 10_000) {
    throw badRequest("k must be a positive integer no greater than [10000]");
  }
  const k = requestedK;
  const requestedNumCandidates = options.num_candidates === undefined
    ? Math.min(10_000, Math.max(k, Math.ceil(k * 1.5)))
    : Number(options.num_candidates);
  if (!Number.isSafeInteger(requestedNumCandidates) || requestedNumCandidates < k || requestedNumCandidates > 10_000) {
    throw badRequest(`num_candidates must be an integer between [${k}] and [10000]`);
  }
  const candidates: VectorCandidate[] = [];
  for (const index of indices) {
    const configuration = vectorOptions(index, options, allowUnindexed);
    const filters = toClauses(options.filter);
    const documents = filters.length === 0 ? undefined : [...index.documents.values()];
    const filterContext = documents === undefined ? undefined : analysisContext(index, index.metadata.mappings, storedScripts);
    const eligibleDocuments = documents === undefined ? undefined : documents.filter((document) => filters.every((filter) => matchClause(
      filter,
      document,
      documents,
      index.invertedIndex,
      index.metadata.mappings,
      filterContext!,
    ).matched));
    const eligibleIds = eligibleDocuments === undefined ? undefined : new Set(eligibleDocuments.map((document) => document.id));
    const documentById = index.documents;
    const indexOptions = asObject(configuration.mapping.index_options) ?? {};
    const indexType = String(indexOptions.type ?? "hnsw");
    const fieldIndex = index.invertedIndex.vectorFields.get(configuration.field);
    const useHnsw = !allowUnindexed
      && configuration.mapping.index !== false
      && isHnswIndexType(indexType)
      && fieldIndex !== undefined
      && fieldIndex.similarity === configuration.similarity;
    const vectorCandidates = useHnsw
      ? searchHnswVectorField(fieldIndex, configuration.queryVector, requestedNumCandidates, eligibleIds)
        .flatMap(({ documentId, vector }) => {
          const document = documentById.get(documentId);
          return document ? [{ document, vector }] : [];
        })
      : (eligibleDocuments ?? [...index.documents.values()]).flatMap((document) => {
        const vector = numericVector(fieldValue(document.source, configuration.field), String(configuration.mapping.element_type ?? "float"));
        return vector ? [{ document, vector }] : [];
      });
    const shardCandidates: VectorCandidate[] = [];
    for (const { document, vector } of vectorCandidates) {
      if (!vector) continue;
      const result = vectorSimilarity(
        configuration.queryVector,
        vector,
        configuration.similarity,
        String(configuration.mapping.element_type ?? "float"),
        Number(configuration.mapping.dims ?? configuration.queryVector.length),
      );
      if (!result) continue;
      if (!passesSimilarityThreshold(result.rawSimilarity, configuration.similarity, options.similarity)) continue;
      shardCandidates.push({
        index: index.metadata.name,
        shardId: index.shardId,
        document,
        score: result.score,
        rawSimilarity: result.rawSimilarity,
        similarity: configuration.similarity,
        sortValues: [],
      });
    }
    shardCandidates.sort((left, right) => right.score - left.score || left.document.id.localeCompare(right.document.id));
    candidates.push(...shardCandidates.slice(0, k));
  }
  candidates.sort((left, right) => right.score - left.score
    || left.index.localeCompare(right.index)
    || left.shardId - right.shardId
    || left.document.id.localeCompare(right.document.id));
  return candidates.slice(0, k);
}

function parseQueryGeoPoints(value: unknown, validationMethod: unknown): GeoPoint[] {
  const method = String(validationMethod ?? "strict").toLowerCase();
  if (!["strict", "coerce", "ignore_malformed"].includes(method)) throw badRequest(`unsupported geo validation method [${method}]`);
  try {
    return parseGeoPoints(value, {
      coerce: method === "coerce" || method === "ignore_malformed",
      ignoreMalformed: method === "ignore_malformed",
    });
  } catch (error) {
    throw badRequest(error instanceof Error ? error.message : String(error));
  }
}

function requireGeoPointMapping(
  mappings: Record<string, unknown> | undefined,
  field: string,
  ignoreUnmapped: boolean,
): Record<string, unknown> | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mappings && (!mapping || mapping.type !== "geo_point")) {
    if (ignoreUnmapped) return undefined;
    throw badRequest(`field [${field}] is not mapped as [geo_point]`);
  }
  return mapping;
}

function documentGeoPoints(document: StoredDocument, field: string, mapping?: Record<string, unknown>): GeoPoint[] {
  const sourceValue = fieldValue(document.source, field);
  const value = (sourceValue === null || sourceValue === undefined) && mapping?.null_value !== undefined
    ? mapping.null_value
    : sourceValue;
  if (value === undefined || value === null) return [];
  try {
    const ignoreMalformed = mapping?.ignore_malformed === true;
    return parseGeoPoints(value, {
      coerce: ignoreMalformed,
      ignoreMalformed,
      ignoreZ: mapping?.ignore_z_value !== false,
    });
  } catch {
    return [];
  }
}

function requireGeoShapeMapping(
  mappings: Record<string, unknown> | undefined,
  field: string,
  ignoreUnmapped: boolean,
): Record<string, unknown> | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mappings && (!mapping || !["geo_point", "geo_shape"].includes(String(mapping.type)))) {
    if (ignoreUnmapped) return undefined;
    throw badRequest(`field [${field}] is not mapped as [geo_shape] or [geo_point]`);
  }
  return mapping;
}

function documentGeoShape(
  document: StoredDocument,
  field: string,
  mapping?: Record<string, unknown>,
): GeoShapeGeometry | undefined {
  const sourceValue = fieldValue(document.source, field);
  const value = (sourceValue === null || sourceValue === undefined) && mapping?.null_value !== undefined
    ? mapping.null_value
    : sourceValue;
  if (value === undefined || value === null) return undefined;
  if (mapping?.type === "geo_point") {
    return geoShapeFromPoints(parseGeoPoints(value, {
      coerce: mapping.ignore_malformed === true,
      ignoreMalformed: mapping.ignore_malformed === true,
      ignoreZ: mapping.ignore_z_value !== false,
    }));
  }
  if (mapping === undefined) {
    try { return geoShapeFromPoints(parseGeoPoints(value)); } catch { /* Try the geo_shape formats below. */ }
  }
  return parseGeoShape(value, {
    coerce: mapping?.coerce === true,
    ignoreZ: mapping?.ignore_z_value !== false,
  });
}

function geoShapeClause(
  body: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const optionNames = ["relation", "ignore_unmapped", "ignore_z_value", "boost", "_name", "strategy"];
  const fields = geoFieldEntries(options, optionNames);
  if (fields.length === 0) throw badRequest("geo_shape query requires a geo_shape or geo_point field");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawValue] of fields) {
    const mapping = requireGeoShapeMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const fieldOptions = asObject(rawValue) ?? {};
    const relationValue = String(fieldOptions.relation ?? options.relation ?? "intersects").toLowerCase();
    if (!["intersects", "contains", "within", "disjoint"].includes(relationValue)) {
      throw badRequest(`unsupported geo_shape relation [${relationValue}]`);
    }
    const relation = relationValue as GeoShapeRelation;
    let queryShape: GeoShapeGeometry;
    if (fieldOptions.indexed_shape !== undefined) {
      const reference = asObject(fieldOptions.indexed_shape);
      if (!reference || typeof reference.id !== "string" || reference.id.length === 0) {
        throw badRequest("geo_shape [indexed_shape] requires a document [id]");
      }
      if (reference.index !== undefined && typeof reference.index !== "string") throw badRequest("geo_shape [indexed_shape] [index] must be a string");
      if (reference.path !== undefined && typeof reference.path !== "string") throw badRequest("geo_shape [indexed_shape] [path] must be a string");
      if (reference.routing !== undefined && typeof reference.routing !== "string") throw badRequest("geo_shape [indexed_shape] [routing] must be a string");
      if (!context.resolveGeoShape) throw badRequest("geo_shape [indexed_shape] requires a searchable index context");
      queryShape = context.resolveGeoShape({
        index: (reference.index as string | undefined) ?? "shapes",
        id: reference.id,
        path: (reference.path as string | undefined) ?? "shape",
        ...(reference.routing ? { routing: reference.routing } : {}),
      });
    } else {
      const shapeValue = fieldOptions.shape ?? ("type" in fieldOptions && "coordinates" in fieldOptions ? fieldOptions : rawValue);
      try {
        queryShape = parseGeoShape(shapeValue, { ignoreZ: fieldOptions.ignore_z_value !== false });
      } catch (error) {
        throw badRequest(error instanceof Error ? error.message : String(error));
      }
    }
    let indexedShape: GeoShapeGeometry | undefined;
    try {
      indexedShape = documentGeoShape(document, field, mapping);
    } catch (error) {
      throw badRequest(`field [${field}] contains an invalid geo_shape: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (indexedShape && matchesGeoShapeRelation(indexedShape, queryShape, relation)) {
      return { matched: true, score: Number(fieldOptions.boost ?? options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function geoFieldEntries(options: Record<string, unknown>, optionNames: string[]): Array<[string, unknown]> {
  return Object.entries(options).filter(([field]) => !optionNames.includes(field));
}

function geoDistanceClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  let radius: number;
  try { radius = parseDistanceMeters(options.distance); }
  catch (error) { throw badRequest(error instanceof Error ? error.message : String(error)); }
  const distanceType = String(options.distance_type ?? "arc").toLowerCase();
  if (distanceType !== "arc" && distanceType !== "plane") throw badRequest(`unsupported geo distance type [${distanceType}]`);
  const fields = geoFieldEntries(options, ["distance", "distance_type", "validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_distance query requires a geo_point field and origin");
  const ignoreUnmapped = options.ignore_unmapped === true;
  const origins = fields.flatMap(([, value]) => parseQueryGeoPoints(value, options.validation_method));
  if (origins.length === 0) return { matched: false, score: 0 };
  for (const [field] of fields) {
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const points = documentGeoPoints(document, field, mapping);
    if (points.some((point) => origins.some((origin) => geoDistanceMeters(point, origin, distanceType) <= radius))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

interface GeoBoundingBox {
  top: number;
  bottom: number;
  left: number;
  right: number;
}

function geoBoundingBox(value: unknown, validationMethod: unknown): GeoBoundingBox {
  const options = asObject(value) ?? {};
  if (typeof options.wkt === "string") {
    const match = /^BBOX\s*\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)$/i.exec(options.wkt);
    if (!match) throw badRequest("geo_bounding_box wkt must use BBOX(left, right, top, bottom)");
    return { left: Number(match[1]), right: Number(match[2]), top: Number(match[3]), bottom: Number(match[4]) };
  }
  if (["top", "bottom", "left", "right"].every((key) => Number.isFinite(Number(options[key])))) {
    return { top: Number(options.top), bottom: Number(options.bottom), left: Number(options.left), right: Number(options.right) };
  }
  const topLeft = options.top_left;
  const bottomRight = options.bottom_right;
  const topRight = options.top_right;
  const bottomLeft = options.bottom_left;
  if (topLeft !== undefined && bottomRight !== undefined) {
    const [top, bottom] = [parseQueryGeoPoints(topLeft, validationMethod)[0], parseQueryGeoPoints(bottomRight, validationMethod)[0]];
    if (!top || !bottom) throw badRequest("geo_bounding_box requires valid top_left and bottom_right points");
    return { top: top.lat, bottom: bottom.lat, left: top.lon, right: bottom.lon };
  }
  if (topRight !== undefined && bottomLeft !== undefined) {
    const [top, bottom] = [parseQueryGeoPoints(topRight, validationMethod)[0], parseQueryGeoPoints(bottomLeft, validationMethod)[0]];
    if (!top || !bottom) throw badRequest("geo_bounding_box requires valid top_right and bottom_left points");
    return { top: top.lat, bottom: bottom.lat, left: bottom.lon, right: top.lon };
  }
  throw badRequest("geo_bounding_box requires two opposite corners or top, bottom, left, and right");
}

function pointWithinBox(point: GeoPoint, box: GeoBoundingBox): boolean {
  if (point.lat > box.top || point.lat < box.bottom) return false;
  return box.left <= box.right
    ? point.lon >= box.left && point.lon <= box.right
    : point.lon >= box.left || point.lon <= box.right;
}

function geoBoundingBoxClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  const fields = geoFieldEntries(options, ["type", "validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_bounding_box query requires a geo_point field");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawBox] of fields) {
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const box = geoBoundingBox(rawBox, options.validation_method);
    if (documentGeoPoints(document, field, mapping).some((point) => pointWithinBox(point, box))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function geoPolygonClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  const fields = geoFieldEntries(options, ["validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_polygon query requires a geo_point field and polygon points");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawPolygon] of fields) {
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const polygonOptions = asObject(rawPolygon) ?? {};
    const polygon = parseQueryGeoPoints(polygonOptions.points, options.validation_method);
    if (polygon.length < 3) throw badRequest("geo_polygon requires at least three points");
    if (documentGeoPoints(document, field, mapping).some((point) => pointInPolygon(point, polygon))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function nestedSource(path: string, value: Record<string, unknown>): DocumentSource {
  const source: DocumentSource = {};
  setSafePathValue(source, path, value, { cloneValue: structuredClone });
  return source;
}

function nestedDocuments(documents: StoredDocument[], path: string): StoredDocument[] {
  return documents.flatMap((parent) => flatten(fieldValue(parent.source, path)).flatMap((value) => {
    const object = asObject(value);
    return object ? [{ ...parent, source: nestedSource(path, object) }] : [];
  }));
}

function nestedClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings?: Record<string, unknown>,
  context?: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const path = String(options.path ?? "");
  if (!path || options.query === undefined) throw badRequest("nested query requires path and query");
  const mapping = fieldMapping(mappings, path);
  if (mappings && (!mapping || mapping.type !== "nested")) {
    if (options.ignore_unmapped === true) return { matched: false, score: 0 };
    throw badRequest(`nested query path [${path}] is not mapped as [nested]`);
  }
  const scoreMode = String(options.score_mode ?? "avg");
  if (!["none", "avg", "sum", "max", "min"].includes(scoreMode)) throw badRequest(`unsupported nested score_mode [${scoreMode}]`);
  const nested = nestedDocuments(allDocuments, path);
  const matchingScores = flatten(fieldValue(document.source, path)).flatMap((value) => {
    const object = asObject(value);
    if (!object) return [];
    const child: StoredDocument = { ...document, source: nestedSource(path, object) };
    const result = matchClause(options.query, child, nested, undefined, mappings, context);
    return result.matched ? [result.score] : [];
  });
  if (matchingScores.length === 0) return { matched: false, score: 0 };
  let score = 1;
  if (scoreMode === "avg") score = matchingScores.reduce((sum, value) => sum + value, 0) / matchingScores.length;
  else if (scoreMode === "sum") score = matchingScores.reduce((sum, value) => sum + value, 0);
  else if (scoreMode === "max") score = Math.max(...matchingScores);
  else if (scoreMode === "min") score = Math.min(...matchingScores);
  return { matched: true, score: score * Number(options.boost ?? 1) };
}

function matchClause(
  query: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex?: SearchIndexState["invertedIndex"],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): MatchResult {
  const object = asObject(query);
  if (!object) return { matched: true, score: 1 };
  const clauses = Object.entries(object);
  if (clauses.length === 0) return { matched: true, score: 1 };

  for (const [name, body] of clauses) {
    if (name === "match_all") return { matched: true, score: Number(asObject(body)?.boost ?? 1) };
    if (name === "match_none") return { matched: false, score: 0 };
    if (name === "script") {
      const options = asObject(body) ?? {};
      const result = runQueryScript(options.script, "filter", document, context);
      if (typeof result !== "boolean") throw badRequest(`script query must return a boolean, found [${typeof result}]`);
      return { matched: result, score: result ? Number(options.boost ?? 1) : 0 };
    }
    if (name === "script_score") {
      const options = asObject(body) ?? {};
      const innerQuery = options.query;
      if (innerQuery === undefined) throw badRequest("script_score query requires a [query]");
      const inner = matchClause(innerQuery, document, allDocuments, invertedIndex, mappings, context);
      if (!inner.matched) return { matched: false, score: 0 };
      const score = runQueryScript(options.script, "score", document, context, inner.score);
      const boostedScore = Number(score) * Number(options.boost ?? 1);
      if (options.min_score !== undefined && boostedScore < Number(options.min_score)) return { matched: false, score: 0 };
      return { matched: true, score: boostedScore };
    }
    if (name === "__query_rules") {
      const options = asObject(body) ?? {};
      const matchesDocument = (raw: unknown): boolean => {
        const target = asObject(raw);
        return target !== undefined
          && target._id === document.id
          && (target._index === undefined || target._index === context.indexName);
      };
      if (toClauses(options.excluded_docs).some(matchesDocument)) return { matched: false, score: 0 };
      const pinnedPosition = toClauses(options.pinned_docs).findIndex(matchesDocument);
      if (pinnedPosition >= 0) return { matched: true, score: 1_000_000_000_000_000 - pinnedPosition * 1_000_000_000 };
      const organic = matchClause(options.organic, document, allDocuments, invertedIndex, mappings, context);
      return { matched: organic.matched, score: organic.score * Number(options.boost ?? 1) };
    }
    if (name === "knn" || name === "dense_vector") {
      const options = asObject(body) ?? {};
      const field = String(options.field ?? "");
      const mapping = fieldMapping(mappings, field);
      const queryVector = numericVector(options.query_vector, String(mapping?.element_type ?? "float"));
      if (!field || !queryVector || (mappings && (!mapping || mapping.type !== "dense_vector"))) return { matched: false, score: 0 };
      if (["byte", "bit"].includes(String(mapping?.element_type))
        && !queryVector.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) return { matched: false, score: 0 };
      if (name === "knn" && mapping?.index === false) return { matched: false, score: 0 };
      const dimensions = Number(mapping?.dims);
      const vectorLength = mapping?.element_type === "bit" ? dimensions / 8 : dimensions;
      if (Number.isFinite(dimensions) && dimensions > 0 && queryVector.length !== vectorLength) return { matched: false, score: 0 };
      const similarity = String(options.similarity_function ?? mapping?.similarity ?? (mapping?.element_type === "bit" ? "l2_norm" : "cosine"));
      if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) return { matched: false, score: 0 };
      if (mapping?.element_type === "bit" && similarity !== "l2_norm") return { matched: false, score: 0 };
      const queryMagnitude = Math.sqrt(queryVector.reduce((sum, value) => sum + value * value, 0));
      if (similarity === "cosine" && queryMagnitude === 0) return { matched: false, score: 0 };
      if (similarity === "dot_product" && mapping?.element_type !== "byte") {
        if (Math.abs(queryMagnitude - 1) > 0.001) return { matched: false, score: 0 };
      }
      const vector = numericVector(fieldValue(document.source, field), String(mapping?.element_type ?? "float"));
      if (!vector) return { matched: false, score: 0 };
      const result = vectorSimilarity(queryVector, vector, similarity, String(mapping?.element_type ?? "float"), Number(mapping?.dims ?? queryVector.length));
      if (!result) return { matched: false, score: 0 };
      if (name === "knn") {
        const filters = toClauses(options.filter);
        if (filters.some((filter) => !matchClause(filter, document, allDocuments, invertedIndex, mappings, context).matched)) return { matched: false, score: 0 };
        if (!passesSimilarityThreshold(result.rawSimilarity, similarity, options.similarity)) return { matched: false, score: 0 };
      }
      return { matched: true, score: result.score * Number(options.boost ?? 1) };
    }
    if (name === "geo_distance") return geoDistanceClause(body, document, mappings);
    if (name === "geo_bounding_box") return geoBoundingBoxClause(body, document, mappings);
    if (name === "geo_polygon") return geoPolygonClause(body, document, mappings);
    if (name === "geo_shape") return geoShapeClause(body, document, mappings, context);
    if (name === "term" || name === "terms") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      let score = 0;
      for (const [field, expected] of Object.entries(fields)) {
        const options = asObject(expected);
        const wanted = options && "value" in options ? options.value : expected;
        const mapping = fieldMapping(mappings, field);
        const sourceField = sourceFieldPath(mappings, field);
        const actualValues = flatten(fieldValue(document.source, sourceField));
        const wantedValues = name === "terms" && Array.isArray(wanted) ? wanted : [wanted];
        const caseInsensitive = options?.case_insensitive === true;
        const matched = mapping?.type === "text"
          ? (() => {
            const indexedTerms = invertedIndex?.fields.get(field)?.documents.get(document.id)?.terms;
            const actualTerms = indexedTerms ? [...indexedTerms.keys()] : analyzedDocumentTokens(document.source, sourceField, context);
            return actualTerms.some((actual) => wantedValues.some((value) => caseInsensitive
              ? actual.toLocaleLowerCase() === String(value ?? "").toLocaleLowerCase()
              : actual === String(value ?? "")));
          })()
          : actualValues.some((actual) => wantedValues.some((value) => caseInsensitive && typeof actual === "string" && typeof value === "string"
            ? actual.toLowerCase() === value.toLowerCase()
            : valuesEqual(actual, value)));
        if (!matched) return { matched: false, score: 0 };
        score += Number(options?.boost ?? 1);
      }
      return { matched: true, score };
    }
    if (name === "terms_set") {
      const fields = asObject(body);
      const entries = Object.entries(fields ?? {});
      if (entries.length !== 1) throw badRequest("terms_set requires exactly one field");
      const [field, rawOptions] = entries[0]!;
      const options = asObject(rawOptions);
      const terms = options?.terms;
      if (!Array.isArray(terms) || terms.length === 0) throw badRequest("terms_set requires a non-empty [terms] array");
      const uniqueTerms = [...new Map(terms.map((term) => [JSON.stringify(term), term])).values()];
      const selectors = ["minimum_should_match", "minimum_should_match_field", "minimum_should_match_script"]
        .filter((key) => options?.[key] !== undefined);
      if (selectors.length !== 1) throw badRequest("terms_set requires exactly one minimum_should_match selector");
      let requiredMatches: number;
      if (selectors[0] === "minimum_should_match") {
        requiredMatches = minimumShouldMatch(uniqueTerms.length, options!.minimum_should_match, 1, 1);
      } else if (selectors[0] === "minimum_should_match_field") {
        const configuredField = String(options!.minimum_should_match_field);
        const configuredValue = fieldValue(document.source, configuredField);
        if (configuredValue === undefined || configuredValue === null || !Number.isFinite(Number(configuredValue))) {
          return { matched: false, score: 0 };
        }
        requiredMatches = Math.max(0, Math.min(uniqueTerms.length, Math.floor(Number(configuredValue))));
      } else {
        const minimum = runQueryScript(
          options!.minimum_should_match_script,
          "terms_set",
          document,
          context,
          1,
          { num_terms: uniqueTerms.length },
        );
        const configuredValue = Number(minimum);
        if (!Number.isSafeInteger(configuredValue)) throw badRequest("terms_set minimum_should_match_script must return an integer");
        requiredMatches = Math.max(0, Math.floor(configuredValue));
      }
      const actualValues = flatten(fieldValue(document.source, field));
      const matches = uniqueTerms.filter((term) => actualValues.some((actual) => valuesEqual(actual, term))).length;
      return { matched: matches >= requiredMatches, score: matches * Number(options?.boost ?? 1) };
    }
    if (name === "match" || name === "match_phrase" || name === "match_bool_prefix" || name === "match_phrase_prefix") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      let totalScore = 0;
      let anyMatch = false;
      for (const [field, rawQuery] of Object.entries(fields)) {
        const options = asObject(rawQuery);
        const queryText = options && "query" in options ? options.query : rawQuery;
        const queryPaths = queryTokenVariants(queryText, field, options ?? {}, resolvedAnalysisContext(context, mappings));
        const actualTokens = analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings));
        if (queryPaths.every((path) => path.length === 0)) {
          if (options?.zero_terms_query === "all") {
            anyMatch = true;
            totalScore += Number(options.boost ?? 1);
          }
          continue;
        }
        const operator = String(options?.operator ?? "or").toLowerCase();
        const prefixMode = name === "match_bool_prefix" || name === "match_phrase_prefix";
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          if (queryTokens.length === 0) continue;
          const matchedTokens = queryTokens.filter((token) => actualTokens.includes(token));
          const minimum = minimumShouldMatch(queryTokens.length, options?.minimum_should_match, operator === "and" ? queryTokens.length : 1, 1);
          const prefix = queryTokens.at(-1)!;
          const prefixMatches = prefixMode ? actualTokens.filter((token) => token.startsWith(prefix)) : [];
          const prefixCount = prefixMatches.length > 0 ? 1 : 0;
          const matched = name === "match_phrase"
            ? phraseMatches(actualTokens, queryTokens, Number(options?.slop ?? 0))
            : name === "match_phrase_prefix"
              ? phrasePrefixMatches(actualTokens, queryTokens, Number(options?.slop ?? 0))
            : name === "match_bool_prefix"
              ? matchedTokens.filter((token) => token !== prefix).length + prefixCount >= minimum
              : matchedTokens.length >= minimum;
          if (!matched) continue;
          anyMatch = true;
          const queryTerms = prefixMode ? queryTokens.slice(0, -1) : queryTokens;
          const exactScore = queryTerms.reduce((sum, term) => sum + termScore(field, term, document, allDocuments, invertedIndex), 0);
          const prefixScore = prefixMode
            ? Math.max(0, ...prefixMatches.map((term) => termScore(field, term, document, allDocuments, invertedIndex)))
            : 0;
          bestScore = Math.max(bestScore, exactScore + prefixScore);
        }
        if (bestScore > 0) totalScore += bestScore * Number(options?.boost ?? 1);
      }
      return { matched: anyMatch, score: totalScore || (anyMatch ? 1 : 0) };
    }
    if (name === "combined_fields") {
      const options = asObject(body) ?? {};
      if (typeof options.query !== "string" || !Array.isArray(options.fields) || options.fields.length === 0) {
        throw badRequest("combined_fields requires a [query] string and a non-empty [fields] array");
      }
      const invalidBoost = options.fields.map(String).find((field) => {
        const match = /\^(\d+(?:\.\d+)?)$/.exec(field);
        return match && Number(match[1]) < 1;
      });
      if (invalidBoost) throw badRequest("combined_fields field boosts must be greater than or equal to [1.0]");
      return matchClause({ multi_match: { ...options, type: "cross_fields" } }, document, allDocuments, invertedIndex, mappings, context);
    }
    if (name === "multi_match") {
      const options = asObject(body) ?? {};
      const rawQueryTokens = tokens(options.query);
      const type = String(options.type ?? "best_fields");
      const operator = String(options.operator ?? "or").toLowerCase();
      const fields = queryFieldEntries(body);
      const requestedFields = fields.length > 0
        ? fields
        : (options.default_field ? [{ field: String(options.default_field), boost: 1 }] : sourceFieldNames(document.source).map((field) => ({ field, boost: 1 })));
      const expandedFields = requestedFields.flatMap(({ field, boost }) => {
        return sourceFieldNames(document.source).filter((candidate) => globMatches(field, candidate)).map((candidate) => ({ field: candidate, boost }));
      });
      if (rawQueryTokens.length === 0) return { matched: options.zero_terms_query === "all", score: options.zero_terms_query === "all" ? 1 : 0 };
      if (type === "cross_fields") {
        const fieldTokens = expandedFields.map(({ field }) => analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings)));
        const queryPaths = uniqueTokenPaths(expandedFields.flatMap(({ field }) => queryTokenVariants(options.query, field, options, resolvedAnalysisContext(context, mappings))));
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          const fallbackMinimum = operator === "and" ? queryTokens.length : 1;
          const minimum = minimumShouldMatch(queryTokens.length, options.minimum_should_match, fallbackMinimum, 1);
          const matchedTerms = queryTokens.filter((term) => fieldTokens.some((values) => values.includes(term)));
          if (matchedTerms.length < minimum) continue;
          const score = matchedTerms.reduce((sum, term) => sum + expandedFields.reduce((fieldScore, entry, position) =>
            fieldScore + (fieldTokens[position]?.includes(term) ? termScore(entry.field, term, document, allDocuments, invertedIndex) * entry.boost : 0), 0), 0);
          bestScore = Math.max(bestScore, score);
        }
        return { matched: bestScore > 0, score: bestScore * Number(options.boost ?? 1) || (bestScore > 0 ? 1 : 0) };
      }
      const fieldResults = expandedFields.map(({ field, boost }) => {
        const actualTokens = analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings));
        const queryPaths = queryTokenVariants(options.query, field, options, resolvedAnalysisContext(context, mappings));
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          const matchedTokens = queryTokens.filter((term) => actualTokens.includes(term));
          const fallbackMinimum = operator === "and" ? queryTokens.length : 1;
          const minimum = minimumShouldMatch(queryTokens.length, options.minimum_should_match, fallbackMinimum, 1);
          let matched = false;
          let matchedCount = matchedTokens.length;
          if (type === "phrase") matched = phraseMatches(actualTokens, queryTokens, Number(options.slop ?? 0));
          else if (type === "phrase_prefix") matched = phrasePrefixMatches(actualTokens, queryTokens, Number(options.slop ?? 0));
          else if (type === "bool_prefix") {
            const prefix = queryTokens.at(-1)!;
            const exactCount = matchedTokens.filter((term) => term !== prefix).length;
            const prefixMatch = actualTokens.some((term) => term.startsWith(prefix));
            matchedCount = exactCount + Number(prefixMatch);
            matched = matchedCount >= minimum;
          } else matched = matchedCount >= minimum;
          if (!matched) continue;
          const score = matchedTokens.reduce((sum, term) => sum + termScore(field, term, document, allDocuments, invertedIndex), 0) * boost;
          bestScore = Math.max(bestScore, score || 1);
        }
        return { matched: bestScore > 0, score: bestScore };
      }).filter((result) => result.matched);
      if (fieldResults.length === 0) return { matched: false, score: 0 };
      const scores = fieldResults.map((result) => result.score);
      const best = Math.max(...scores);
      const score = type === "most_fields" ? scores.reduce((sum, value) => sum + value, 0) : best + Number(options.tie_breaker ?? 0) * (scores.reduce((sum, value) => sum + value, 0) - best);
      return { matched: true, score: score * Number(options.boost ?? 1) || 1 };
    }
    if (name === "fuzzy") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      let bestScore = 0;
      for (const [field, rawValue] of Object.entries(fields)) {
        const options = asObject(rawValue);
        const termValue = options && "value" in options ? options.value : rawValue;
        const queryTerm = tokens(termValue)[0] ?? String(termValue ?? "").toLowerCase();
        const distanceLimit = fuzzyDistance(options?.fuzziness, queryTerm);
        const prefixLength = Math.max(0, Math.floor(Number(options?.prefix_length ?? 0)));
        const values = fieldsMatching(document.source, field).flatMap((target) => flatten(fieldValue(document.source, target)));
        const matchedTerms = values.flatMap(tokens).filter((term) =>
          term.slice(0, prefixLength) === queryTerm.slice(0, prefixLength) && editDistance(term, queryTerm, distanceLimit) <= distanceLimit
        );
        for (const term of matchedTerms) bestScore = Math.max(bestScore, termScore(field, term, document, allDocuments, invertedIndex));
        if (distanceLimit === 0 && values.some((value) => valuesEqual(value, termValue))) bestScore = Math.max(bestScore, Number(options?.boost ?? 1));
      }
      return { matched: bestScore > 0, score: bestScore || 0 };
    }
    if (name === "regexp") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, rawValue] of Object.entries(fields)) {
        const options = asObject(rawValue);
        const pattern = String(options && "value" in options ? options.value : rawValue);
        const flags = options?.case_insensitive === true ? "iu" : "u";
        assertSafeRegexPattern(pattern);
        let expression: RegExp;
        try { expression = new RegExp(`^(?:${pattern})$`, flags); }
        catch { return { matched: false, score: 0 }; }
        const values = fieldsMatching(document.source, field).flatMap((target) => flatten(fieldValue(document.source, target)));
        if (values.some((value) => expression.test(String(value ?? "")))) {
          return { matched: true, score: Number(options?.boost ?? 1) };
        }
      }
      return { matched: false, score: 0 };
    }
    if (name === "query_string" || name === "simple_query_string") {
      const options = asObject(body) ?? {};
      const parsed = parseQueryString(options.query, options);
      return matchClause(parsed, document, allDocuments, invertedIndex, mappings, context);
    }
    if (name === "range") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, bounds] of Object.entries(fields)) {
        const options = asObject(bounds);
        if (!options) return { matched: false, score: 0 };
        const actual = fieldValue(document.source, sourceFieldPath(mappings, field));
        if (actual === undefined || actual === null) return { matched: false, score: 0 };
        const mapping = fieldMapping(mappings, field);
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        for (const [bound, accepts] of checks) {
          if (Object.hasOwn(options, bound) && !accepts(compareMappedValues(actual, options[bound], mapping))) return { matched: false, score: 0 };
        }
      }
      return { matched: true, score: 1 };
    }
    if (name === "exists") {
      const field = String(asObject(body)?.field ?? "");
      const value = fieldValue(document.source, field);
      return { matched: value !== undefined && value !== null, score: 1 };
    }
    if (name === "prefix" || name === "wildcard") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, rawPattern] of Object.entries(fields)) {
        const options = asObject(rawPattern);
        const pattern = String(options && "value" in options ? options.value : rawPattern);
        const values = fieldsMatching(document.source, field).flatMap((target) => flatten(fieldValue(document.source, target))).map((value) => String(value ?? ""));
        if (name === "prefix") {
          if (!values.some((value) => options?.case_insensitive === true
            ? value.toLowerCase().startsWith(pattern.toLowerCase())
            : value.startsWith(pattern))) return { matched: false, score: 0 };
        } else {
          if (!values.some((value) => globMatches(pattern, value, options?.case_insensitive === true))) return { matched: false, score: 0 };
        }
      }
      return { matched: true, score: 1 };
    }
    if (name === "ids") {
      const ids = asObject(body)?.values;
      return { matched: Array.isArray(ids) && ids.includes(document.id), score: 1 };
    }
    if (name === "dis_max") {
      const options = asObject(body) ?? {};
      const queries = toClauses(options.queries);
      const results = queries.map((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context)).filter((result) => result.matched);
      if (results.length === 0) return { matched: false, score: 0 };
      const tieBreaker = Number(options.tie_breaker ?? 0);
      if (!Number.isFinite(tieBreaker) || tieBreaker < 0 || tieBreaker > 1) throw badRequest("dis_max tie_breaker must be between 0 and 1");
      const scores = results.map((result) => result.score);
      const best = Math.max(...scores);
      const total = scores.reduce((sum, score) => sum + score, 0);
      return { matched: true, score: (best + tieBreaker * (total - best)) * Number(options.boost ?? 1) };
    }
    if (name === "boosting") {
      const options = asObject(body) ?? {};
      const positive = matchClause(options.positive, document, allDocuments, invertedIndex, mappings, context);
      if (!positive.matched) return { matched: false, score: 0 };
      const negativeBoost = Number(options.negative_boost);
      if (!Number.isFinite(negativeBoost) || negativeBoost < 0 || negativeBoost > 1) throw badRequest("boosting negative_boost must be between 0 and 1");
      const negative = matchClause(options.negative, document, allDocuments, invertedIndex, mappings, context);
      const score = positive.score * (negative.matched ? negativeBoost : 1) * Number(options.boost ?? 1);
      return { matched: true, score };
    }
    if (name === "nested") return nestedClause(body, document, allDocuments, mappings, context);
    if (name === "bool") {
      const bool = asObject(body) ?? {};
      const must = toClauses(bool.must);
      const filter = toClauses(bool.filter);
      const should = toClauses(bool.should);
      const mustNot = toClauses(bool.must_not);
      let score = 0;
      for (const clause of [...must, ...filter]) {
        const result = matchClause(clause, document, allDocuments, invertedIndex, mappings, context);
        if (!result.matched) return { matched: false, score: 0 };
        if (must.includes(clause)) score += result.score;
      }
      if (mustNot.some((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context).matched)) return { matched: false, score: 0 };
      const shouldMatches = should.map((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context)).filter((result) => result.matched);
      const defaultMinimum = must.length + filter.length > 0 ? 0 : should.length > 0 ? 1 : 0;
      const minimum = minimumShouldMatch(should.length, bool.minimum_should_match, defaultMinimum,
        must.length + filter.length === 0 && should.length > 0 ? 1 : 0);
      if (shouldMatches.length < minimum) return { matched: false, score: 0 };
      score += shouldMatches.reduce((sum, result) => sum + result.score, 0);
      return { matched: true, score: score || 1 };
    }
    if (name === "constant_score") {
      const constant = asObject(body) ?? {};
      const result = matchClause(constant.filter, document, allDocuments, invertedIndex, mappings, context);
      return { matched: result.matched, score: Number(constant.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function toClauses(value: unknown): unknown[] {
  if (value === undefined || value === null) return [];
  return Array.isArray(value) ? value : [value];
}

function intersect(left: Set<string>, right: Set<string>): Set<string> {
  const result = new Set<string>();
  for (const id of left) if (right.has(id)) result.add(id);
  return result;
}

function union(sets: Set<string>[]): Set<string> {
  const result = new Set<string>();
  for (const set of sets) for (const id of set) result.add(id);
  return result;
}

function valueCandidates(index: SearchIndexState, field: string, expected: unknown): Set<string> {
  const result = new Set<string>();
  for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
    let actual: unknown;
    try { actual = JSON.parse(encoded) as unknown; } catch { continue; }
    if (valuesEqual(actual, expected)) for (const id of ids) result.add(id);
  }
  return result;
}

function candidateIds(query: unknown, index: SearchIndexState, defaultK = 10): Set<string> | undefined {
  const object = asObject(query);
  if (!object) return undefined;
  const [name, body] = Object.entries(object)[0] ?? [];
  if (name === "match_all") return new Set(index.documents.keys());
  if (name === "match_none") return new Set();
  if (name === "knn") return new Set(vectorSearchCandidates([index], body, defaultK).map((candidate) => candidate.document.id));
  if (name === "ids") {
    const values = asObject(body)?.values;
    return Array.isArray(values) ? new Set(values.map(String).filter((id) => index.documents.has(id))) : new Set();
  }
  if (name === "term" || name === "terms") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, expected] of Object.entries(fields)) {
      const options = asObject(expected);
      if (options?.case_insensitive === true) return undefined;
      const wanted = options && "value" in options ? options.value : expected;
      const values = name === "terms" && Array.isArray(wanted) ? wanted : [wanted];
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (sourceFieldPath(index.metadata.mappings, field) !== field && mapping?.type !== "text") return undefined;
      const current = union(values.map((value) => mapping?.type === "text"
        ? new Set(postingsForTerm(index.invertedIndex, field, String(value ?? "")) ?? [])
        : valueCandidates(index, field, value)));
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "terms_set") {
    const fields = asObject(body);
    const entries = Object.entries(fields ?? {});
    if (entries.length !== 1) return undefined;
    const [field, rawOptions] = entries[0]!;
    const options = asObject(rawOptions);
    const terms = options?.terms;
    if (!Array.isArray(terms) || options?.minimum_should_match_field !== undefined
      || options?.minimum_should_match_script !== undefined) return undefined;
    if (minimumShouldMatch(terms.length, options?.minimum_should_match, 1, 1) === 0) return undefined;
    return union(terms.map((term) => valueCandidates(index, field, term)));
  }
  if (name === "match_phrase") return undefined;
  if (name === "match") {
    const fields = asObject(body);
    if (!fields) return undefined;
    const fieldResults: Set<string>[] = [];
    for (const [field, rawQuery] of Object.entries(fields)) {
      const options = asObject(rawQuery);
      const queryText = options && "query" in options ? options.query : rawQuery;
      const queryPaths = queryTokenVariants(queryText, field, options ?? {}, analysisContext(index));
      const andMode = String(options?.operator ?? "or").toLowerCase() === "and";
      const alternatives = queryPaths.map((queryTokens) => {
        const postings = queryTokens.map((term) => new Set(postingsForTerm(index.invertedIndex, field, term) ?? []));
        if (postings.length === 0) return new Set<string>();
        return andMode ? postings.slice(1).reduce(intersect, postings[0]!) : union(postings);
      });
      fieldResults.push(union(alternatives));
    }
    return union(fieldResults);
  }
  if (name === "exists") {
    const field = String(asObject(body)?.field ?? "");
    return new Set(index.invertedIndex.fields.get(field)?.documents.keys() ?? []);
  }
  if (name === "prefix" || name === "wildcard") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, rawPattern] of Object.entries(fields)) {
      const options = asObject(rawPattern);
      if (options?.case_insensitive === true) return undefined;
      const pattern = String(options && "value" in options ? options.value : rawPattern);
      const matches: Set<string>[] = [];
      for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
        let value: unknown;
        try { value = JSON.parse(encoded) as unknown; } catch { continue; }
        const text = String(value ?? "");
        const matched = name === "prefix"
          ? text.startsWith(pattern)
          : globMatches(pattern, text);
        if (matched) matches.push(new Set(ids));
      }
      const current = union(matches);
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "range") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, rawBounds] of Object.entries(fields)) {
      const bounds = asObject(rawBounds);
      if (!bounds) return undefined;
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (sourceFieldPath(index.metadata.mappings, field) !== field) return undefined;
      const matches: Set<string>[] = [];
      for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
        let value: unknown;
        try { value = JSON.parse(encoded) as unknown; } catch { continue; }
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        if (value !== undefined && value !== null && checks.every(([bound, accepts]) => !Object.hasOwn(bounds, bound) || accepts(compareMappedValues(value, bounds[bound], mapping)))) {
          matches.push(new Set(ids));
        }
      }
      const current = union(matches);
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "bool") {
    const bool = asObject(body) ?? {};
    const must = toClauses(bool.must);
    const filter = toClauses(bool.filter);
    const should = toClauses(bool.should);
    const mustNot = toClauses(bool.must_not);
    const required = [...must, ...filter];
    const minimum = minimumShouldMatch(should.length, bool.minimum_should_match,
      required.length === 0 && should.length > 0 ? 1 : 0,
      required.length === 0 && should.length > 0 ? 1 : 0);
    let result: Set<string> | undefined;
    for (const clause of required) {
      const current = candidateIds(clause, index, defaultK);
      if (current === undefined) return undefined;
      result = result === undefined ? current : intersect(result, current);
    }
    if (minimum > 0 && should.length > 0) {
      const shouldSets = should.map((clause) => candidateIds(clause, index, defaultK));
      if (shouldSets.some((set) => set === undefined)) return undefined;
      const current = union(shouldSets as Set<string>[]);
      result = result === undefined ? current : intersect(result, current);
    }
    if (result === undefined) result = new Set(index.documents.keys());
    for (const clause of mustNot) {
      const excluded = candidateIds(clause, index, defaultK);
      if (excluded) for (const id of excluded) result.delete(id);
    }
    return result;
  }
  if (name === "constant_score") return candidateIds(asObject(body)?.filter, index, defaultK);
  return undefined;
}

function candidateDocuments(query: unknown, index: SearchIndexState, defaultK = 10): StoredDocument[] {
  const ids = candidateIds(query, index, defaultK);
  if (!ids) return [...index.documents.values()];
  return [...ids].flatMap((id) => {
    const document = index.documents.get(id);
    return document ? [document] : [];
  });
}

function vectorFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  if (!mappings) return [];
  const properties = asObject(mappings.properties) ?? {};
  return Object.entries(properties).flatMap(([field, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${field}` : field;
    return mapping.type === "dense_vector" ? [path] : vectorFieldNames(mapping, path);
  });
}

function removeField(source: DocumentSource, path: string): void {
  const segments = path.split(".");
  let current: Record<string, unknown> = source;
  for (const segment of segments.slice(0, -1)) {
    const child = asObject(current[segment]);
    if (!child) return;
    current = child;
  }
  delete current[segments.at(-1)!];
}

export function shouldExcludeVectorSource(settings: Record<string, unknown>): boolean {
  const flat = settings["index.mapping.exclude_source_vectors"];
  const index = asObject(settings.index);
  const mapping = asObject(index?.mapping);
  const configured = flat ?? mapping?.exclude_source_vectors;
  return configured === undefined || configured === true || configured === "true";
}

function requestedFields(value: unknown): Array<{ field: string; format?: string }> {
  const entries = Array.isArray(value) ? value : value === undefined ? [] : [value];
  return entries.flatMap((entry) => {
    if (typeof entry === "string") return [{ field: entry }];
    const object = asObject(entry);
    return object?.field === undefined ? [] : [{ field: String(object.field), ...(object.format === undefined ? {} : { format: String(object.format) }) }];
  });
}

function vectorBinaryValue(vector: number[], elementType: string): string {
  if (elementType === "byte" || elementType === "bit") return Buffer.from(vector.map((value) => value & 0xff)).toString("base64");
  const bytes = Buffer.alloc(vector.length * 4);
  vector.forEach((value, index) => bytes.writeFloatBE(value, index * 4));
  return bytes.toString("base64");
}

function fieldsForHit(
  source: DocumentSource,
  fieldsSelector: unknown,
  docValueSelector: unknown,
  mappings?: Record<string, unknown>,
): Record<string, unknown[]> | undefined {
  const selectors = [...requestedFields(fieldsSelector), ...requestedFields(docValueSelector)];
  if (selectors.length === 0) return undefined;
  const available = sourceFieldNames(source);
  const result: Record<string, unknown[]> = {};
  for (const selector of selectors) {
    const matchedFields = available.filter((field) => globMatches(selector.field, field));
    for (const field of matchedFields) {
      const value = fieldValue(source, field);
      if (value === undefined) continue;
      const mapping = fieldMapping(mappings, field);
      if (mapping?.type === "dense_vector") {
        const vector = numericVector(value, String(mapping.element_type ?? "float"));
        if (!vector) continue;
        result[field] = [selector.format === "binary" ? vectorBinaryValue(vector, String(mapping.element_type ?? "float")) : structuredClone(vector)];
      } else {
        result[field] = flatten(value).filter((entry) => entry !== undefined && entry !== null).map((entry) => structuredClone(entry));
      }
    }
  }
  return Object.keys(result).length > 0 ? result : undefined;
}

export function sourceForHit(
  source: DocumentSource,
  selector: SearchRequest["_source"],
  mappings?: Record<string, unknown>,
  excludeVectorsByDefault = true,
): DocumentSource | undefined {
  if (selector === false) return undefined;
  let includes: string[] = [];
  let excludes: string[] = [];
  if (typeof selector === "string") includes = [selector];
  else if (Array.isArray(selector)) includes = selector;
  else if (selector !== null && typeof selector === "object") {
    includes = selector.includes ?? [];
    excludes = selector.excludes ?? [];
  }
  let result: DocumentSource = includes.length === 0 ? structuredClone(source) : {};
  for (const path of includes) {
    const value = fieldValue(source, path);
    if (value === undefined) continue;
    setSafePathValue(result, path, value, { cloneValue: structuredClone });
  }
  for (const path of excludes) {
    const segments = path.split(".");
    let target: Record<string, unknown> = result;
    for (const segment of segments.slice(0, -1)) {
      const child = asObject(target[segment]);
      if (!child) break;
      target = child;
    }
    delete target[segments.at(-1)!];
  }
  const selectorObject = asObject(selector);
  const excludeVectors = selectorObject?.exclude_vectors === undefined
    ? excludeVectorsByDefault
    : selectorObject.exclude_vectors === true;
  if (excludeVectors) for (const field of vectorFieldNames(mappings)) removeField(result, field);
  return result;
}

function highlightTerms(query: unknown, field?: string, terms = new Set<string>()): Set<string> {
  const object = asObject(query);
  if (!object) return terms;
  for (const [name, body] of Object.entries(object)) {
    if (["match", "match_phrase", "match_phrase_prefix", "match_bool_prefix", "term", "terms", "terms_set", "fuzzy"].includes(name)) {
      const fields = asObject(body) ?? {};
      for (const [queryField, rawValue] of Object.entries(fields)) {
        if (field && field !== queryField) continue;
        const options = asObject(rawValue);
        const value = options && "query" in options ? options.query : options && "terms" in options
          ? options.terms : options && "value" in options ? options.value : rawValue;
        for (const term of flatten(Array.isArray(value) ? value : [value]).flatMap(tokens)) terms.add(term);
      }
    } else if (name === "multi_match" || name === "combined_fields") {
      const options = asObject(body) ?? {};
      const fields = queryFieldEntries(body);
      const fieldMatches = !field || fields.length === 0 || fields.some(({ field: pattern }) => {
        return globMatches(pattern, field);
      });
      if (fieldMatches) for (const term of tokens(options.query)) terms.add(term);
    } else if (name === "bool") {
      const bool = asObject(body) ?? {};
      for (const key of ["must", "filter", "should"]) {
        for (const clause of toClauses(bool[key])) highlightTerms(clause, field, terms);
      }
    } else if (name === "constant_score") {
      highlightTerms(asObject(body)?.filter, field, terms);
    } else if (name === "dis_max") {
      for (const clause of toClauses(asObject(body)?.queries)) highlightTerms(clause, field, terms);
    } else if (name === "boosting") {
      highlightTerms(asObject(body)?.positive, field, terms);
    } else if (name === "nested") {
      highlightTerms(asObject(body)?.query, field, terms);
    } else if (name === "query_string" || name === "simple_query_string") {
      const options = asObject(body) ?? {};
      highlightTerms(parseQueryString(options.query, options), field, terms);
    }
  }
  return terms;
}

function htmlEncode(value: string): string {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&#x27;");
}

function highlightForHit(source: DocumentSource, query: unknown, rawHighlight: unknown): Record<string, string[]> | undefined {
  const highlight = asObject(rawHighlight);
  if (!highlight) return undefined;
  const fields = asObject(highlight?.fields);
  if (!fields) return undefined;
  const globalPreTags = Array.isArray(highlight.pre_tags) ? highlight.pre_tags.map(String) : ["<em>"];
  const globalPostTags = Array.isArray(highlight.post_tags) ? highlight.post_tags.map(String) : ["</em>"];
  const result: Record<string, string[]> = {};
  for (const [field, rawOptions] of Object.entries(fields)) {
    const fieldOptions = asObject(rawOptions) ?? {};
    const highlightQuery = fieldOptions.highlight_query ?? highlight.highlight_query ?? query;
    const terms = [...highlightTerms(highlightQuery, field)].sort((left, right) => right.length - left.length);
    if (terms.length === 0 && highlight.require_field_match !== false) continue;
    const fallbackTerms = terms.length ? terms : [...highlightTerms(highlightQuery)].sort((left, right) => right.length - left.length);
    if (fallbackTerms.length === 0) continue;
    const expression = new RegExp(`(?<![\\p{L}\\p{N}_])(?:${fallbackTerms.map((term) => term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})(?![\\p{L}\\p{N}_])`, "giu");
    const preTag = (Array.isArray(fieldOptions.pre_tags) ? fieldOptions.pre_tags.map(String) : globalPreTags)[0] ?? "<em>";
    const postTag = (Array.isArray(fieldOptions.post_tags) ? fieldOptions.post_tags.map(String) : globalPostTags)[0] ?? "</em>";
    const fragmentSize = Math.max(0, Math.floor(Number(fieldOptions.fragment_size ?? highlight.fragment_size ?? 100)));
    const fragmentCount = Math.max(0, Math.floor(Number(fieldOptions.number_of_fragments ?? highlight.number_of_fragments ?? 5)));
    const fragments: string[] = [];
    for (const rawValue of flatten(fieldValue(source, field))) {
      if (typeof rawValue !== "string") continue;
      const text = fieldOptions.encoder === "html" || highlight.encoder === "html" ? htmlEncode(rawValue) : rawValue;
      expression.lastIndex = 0;
      const matches = [...text.matchAll(expression)];
      if (matches.length === 0) {
        const noMatchSize = Number(fieldOptions.no_match_size ?? highlight.no_match_size ?? 0);
        if (noMatchSize > 0 && fragmentCount > 0) fragments.push(text.slice(0, noMatchSize));
        continue;
      }
      if (fragmentSize === 0 || fragmentCount === 0) {
        fragments.push(text.replace(expression, (match) => `${preTag}${match}${postTag}`));
      } else {
        for (const match of matches) {
          if (fragments.length >= fragmentCount) break;
          const start = Math.max(0, match.index! - Math.floor(fragmentSize / 2));
          const end = Math.min(text.length, start + fragmentSize);
          const snippet = text.slice(start, end).replace(expression, (matched) => `${preTag}${matched}${postTag}`);
          fragments.push(`${start > 0 ? "…" : ""}${snippet}${end < text.length ? "…" : ""}`);
        }
      }
      if (fragments.length >= fragmentCount && fragmentCount > 0) break;
    }
    if (fragments.length > 0) result[field] = fragments.slice(0, fragmentCount || undefined);
  }
  return Object.keys(result).length ? result : undefined;
}

function normalizeSort(sort: unknown): Array<{ field: string; order: "asc" | "desc" }> {
  const entries = Array.isArray(sort) ? sort : sort === undefined ? [] : [sort];
  return entries.flatMap((entry) => {
    const object = asObject(entry);
    if (!object) return [];
    return Object.entries(object).map(([field, order]) => {
      const options = asObject(order);
      return { field, order: String(options?.order ?? order).toLowerCase() === "asc" ? "asc" as const : "desc" as const };
    });
  });
}

function uniqueValues(values: unknown[]): unknown[] {
  const seen = new Set<string>();
  return values.filter((value) => {
    const key = JSON.stringify(value);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

type AggregationFieldValueResolver = (document: StoredDocument, field: string) => unknown;

function valuesForField(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue: AggregationFieldValueResolver = (document, name) => fieldValue(document.source, name),
): unknown[] {
  return documents.flatMap((document) => flatten(resolveFieldValue(document, field)));
}

function numericValues(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue?: AggregationFieldValueResolver,
): number[] {
  return valuesForField(documents, field, resolveFieldValue).map(Number).filter(Number.isFinite);
}

function statsFor(values: number[]): Record<string, number | null> {
  if (values.length === 0) return { count: 0, min: null, max: null, avg: null, sum: 0 };
  const sum = values.reduce((total, value) => total + value, 0);
  return { count: values.length, min: Math.min(...values), max: Math.max(...values), avg: sum / values.length, sum };
}

function dateBucket(epoch: number, interval: string, calendar: boolean): number {
  if (!calendar || /^\d+(?:ms|s|m|h|d|w)$/.test(interval)) {
    const match = interval.match(/^(\d+)(ms|s|m|h|d|w)$/);
    const unit = match?.[2];
    const amount = Number(match?.[1] ?? 1);
    const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
    const width = (widths[unit ?? "d"] ?? widths.d!) * amount;
    return Math.floor(epoch / width) * width;
  }
  const date = new Date(epoch);
  if (["month", "1M", "M"].includes(interval)) {
    date.setUTCDate(1);
    date.setUTCHours(0, 0, 0, 0);
  } else if (["year", "1y", "y"].includes(interval)) {
    date.setUTCMonth(0, 1);
    date.setUTCHours(0, 0, 0, 0);
  } else {
    date.setUTCHours(0, 0, 0, 0);
  }
  return date.getTime();
}

function runAggregations(
  definitions: Record<string, unknown>,
  documents: StoredDocument[],
  allDocuments: StoredDocument[] = documents,
  context: SynonymAnalysisContext = {},
  resolveFieldValue: AggregationFieldValueResolver = (document, field) => fieldValue(document.source, field),
): Record<string, unknown> {
  const results: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    const options = asObject(rawOptions) ?? {};
    const field = String(options.field ?? "");
    const children = asObject(definition.aggs ?? definition.aggregations);
    const withChildren = (base: Record<string, unknown>, bucketDocs: StoredDocument[]): Record<string, unknown> => ({
      ...base,
      ...(children ? runAggregations(children, bucketDocs, allDocuments, context, resolveFieldValue) : {}),
    });

    if (type === "terms") {
      const buckets = new Map<string, { key: unknown; documents: StoredDocument[] }>();
      for (const document of documents) {
        for (const value of uniqueValues(flatten(resolveFieldValue(document, field)))) {
          if (value === undefined || value === null) continue;
          const key = JSON.stringify(value);
          const bucket = buckets.get(key) ?? { key: value, documents: [] };
          bucket.documents.push(document);
          buckets.set(key, bucket);
        }
      }
      const minimum = Number(options.min_doc_count ?? 1);
      const orderObject = asObject(options.order) ?? { _count: "desc" };
      const [orderField, orderValue] = Object.entries(orderObject)[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      const aggregateForSort = Boolean(children) && orderField !== "_key" && orderField !== "_count";
      const ordered = [...buckets.values()]
        .filter((bucket) => bucket.documents.length >= minimum)
        .map((bucket) => ({
          ...bucket,
          childAggregations: aggregateForSort ? runAggregations(children!, bucket.documents, allDocuments, context, resolveFieldValue) : undefined,
        }))
        .sort((left, right) => {
          if (orderField === "_key") return compareValues(left.key, right.key) * direction;
          if (orderField === "_count") return (left.documents.length - right.documents.length) * direction;
          const leftAggregation = asObject(left.childAggregations?.[orderField]);
          const rightAggregation = asObject(right.childAggregations?.[orderField]);
          if (leftAggregation && rightAggregation && "value" in leftAggregation && "value" in rightAggregation) {
            return compareValues(leftAggregation.value, rightAggregation.value) * direction;
          }
          return compareValues(left.key, right.key);
        });
      const size = Math.max(0, Math.floor(Number(options.size ?? 10)));
      const selected = ordered.slice(0, size);
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: ordered.slice(size).reduce((sum, bucket) => sum + bucket.documents.length, 0),
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
          ...(bucket.childAggregations ?? (children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue) : {})),
        })),
      };
      continue;
    }

    if (type === "value_count") {
      results[name] = { value: valuesForField(documents, field, resolveFieldValue).filter((value) => value !== undefined && value !== null).length };
      continue;
    }
    if (["sum", "avg", "min", "max", "stats", "extended_stats"].includes(type ?? "")) {
      const values = numericValues(documents, field, resolveFieldValue);
      const stats = statsFor(values);
      if (type === "stats") results[name] = stats;
      else if (type === "sum") results[name] = { value: stats.sum };
      else if (type === "avg") results[name] = { value: stats.avg };
      else if (type === "min") results[name] = { value: stats.min };
      else if (type === "max") results[name] = { value: stats.max };
      else {
        const variance = values.length ? values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / values.length : null;
        const standardDeviation = variance === null ? null : Math.sqrt(variance);
        results[name] = {
          ...stats,
          sum_of_squares: values.reduce((sum, value) => sum + value * value, 0),
          variance,
          variance_population: variance,
          variance_sampling: values.length > 1 ? values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / (values.length - 1) : null,
          std_deviation: standardDeviation,
          std_deviation_population: standardDeviation,
          std_deviation_sampling: values.length > 1 ? Math.sqrt(values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / (values.length - 1)) : null,
          std_deviation_bounds: standardDeviation === null ? null : {
            upper: Number(stats.avg) + 2 * standardDeviation,
            lower: Number(stats.avg) - 2 * standardDeviation,
          },
        };
      }
      continue;
    }
    if (type === "cardinality") {
      results[name] = { value: uniqueValues(valuesForField(documents, field, resolveFieldValue).filter((value) => value !== undefined && value !== null)).length };
      continue;
    }
    if (type === "percentiles") {
      const values = numericValues(documents, field, resolveFieldValue).sort((left, right) => left - right);
      const percents = Array.isArray(options.percents) ? options.percents.map(Number) : [1, 5, 25, 50, 75, 95, 99];
      const percentileValues = Object.fromEntries(percents.map((percent) => {
        if (values.length === 0) return [String(percent), null];
        const position = Math.max(0, Math.min(values.length - 1, (percent / 100) * (values.length - 1)));
        const lower = Math.floor(position);
        const upper = Math.ceil(position);
        return [String(percent), values[lower]! + (values[upper]! - values[lower]!) * (position - lower)];
      }));
      results[name] = { values: percentileValues };
      continue;
    }
    if (type === "range") {
      const ranges = Array.isArray(options.ranges) ? options.ranges.map(asObject).filter((item): item is Record<string, unknown> => item !== undefined) : [];
      const buckets = ranges.map((range) => {
        const selected = documents.filter((document) => flatten(resolveFieldValue(document, field)).some((value) => {
          if (value === undefined || value === null) return false;
          const above = range.from === undefined || compareValues(value, range.from) >= 0;
          const below = range.to === undefined || compareValues(value, range.to) < 0;
          return above && below;
        }));
        return withChildren({
          key: range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`,
          ...(range.from === undefined ? {} : { from: range.from }),
          ...(range.to === undefined ? {} : { to: range.to }),
          doc_count: selected.length,
        }, selected);
      });
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(buckets.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets };
      continue;
    }
    if (type === "date_range") {
      const ranges = Array.isArray(options.ranges) ? options.ranges.map(asObject).filter((item): item is Record<string, unknown> => item !== undefined) : [];
      const buckets = ranges.map((range) => {
        const bound = (value: unknown): number | undefined => {
          if (value === undefined) return undefined;
          if (typeof value === "number") return value;
          if (typeof value === "string" && /^-?\d+(?:\.\d+)?$/.test(value)) return Number(value);
          const epoch = Date.parse(String(value));
          if (!Number.isFinite(epoch)) throw badRequest(`date_range aggregation has an invalid date bound [${String(value)}]`);
          return epoch;
        };
        const from = bound(range.from);
        const to = bound(range.to);
        const selected = documents.filter((document) => flatten(resolveFieldValue(document, field)).some((value) => {
          if (value === undefined || value === null) return false;
          const epoch = typeof value === "number" ? value : Date.parse(String(value));
          return Number.isFinite(epoch) && (from === undefined || epoch >= from) && (to === undefined || epoch < to);
        }));
        return withChildren({
          key: range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`,
          ...(from === undefined ? {} : { from }),
          ...(typeof range.from === "string" && from !== undefined ? { from_as_string: range.from } : {}),
          ...(to === undefined ? {} : { to }),
          ...(typeof range.to === "string" && to !== undefined ? { to_as_string: range.to } : {}),
          doc_count: selected.length,
        }, selected);
      });
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(buckets.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets };
      continue;
    }
    if (type === "composite") {
      const sources = Array.isArray(options.sources) ? options.sources.map(asObject).filter((source): source is Record<string, unknown> => source !== undefined) : [];
      const sourceDefinitions = sources.flatMap((source) => {
        const [sourceName, rawSource] = Object.entries(source)[0] ?? [];
        const sourceObject = asObject(rawSource);
        const [sourceType, rawSourceOptions] = Object.entries(sourceObject ?? {})[0] ?? [];
        const sourceOptions = asObject(rawSourceOptions);
        return sourceName && sourceType && sourceOptions ? [{ name: sourceName, type: sourceType, options: sourceOptions }] : [];
      });
      const bucketDocuments = new Map<string, { key: Record<string, unknown>; documents: StoredDocument[] }>();
      for (const document of documents) {
        let combinations: Array<Record<string, unknown>> = [{}];
        for (const source of sourceDefinitions) {
          const values = flatten(resolveFieldValue(document, String(source.options.field ?? "")));
          let keys: unknown[];
          if (source.type === "terms") {
            keys = uniqueValues(values.filter((value) => value !== undefined && value !== null));
            if (source.options.missing_bucket === true && keys.length === 0) keys = [null];
          } else if (source.type === "histogram") {
            const interval = Number(source.options.interval);
            const offset = Number(source.options.offset ?? 0);
            keys = Number.isFinite(interval) && interval > 0
              ? uniqueValues(values.map(Number).filter(Number.isFinite).map((value) => Math.floor((value - offset) / interval) * interval + offset))
              : [];
          } else if (source.type === "date_histogram") {
            const interval = String(source.options.fixed_interval ?? source.options.calendar_interval ?? "1d");
            const calendar = source.options.fixed_interval === undefined;
            keys = uniqueValues(values.flatMap((value) => {
              const epoch = typeof value === "number" ? value : Date.parse(String(value));
              return Number.isFinite(epoch) ? [dateBucket(epoch, interval, calendar)] : [];
            }));
          } else if (source.type === "range") {
            const ranges = Array.isArray(source.options.ranges) ? source.options.ranges.map(asObject).filter((range): range is Record<string, unknown> => range !== undefined) : [];
            keys = ranges.flatMap((range) => values.some((value) => value !== undefined && value !== null
              && (range.from === undefined || compareValues(value, range.from) >= 0)
              && (range.to === undefined || compareValues(value, range.to) < 0))
              ? [range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`]
              : []);
          } else {
            throw badRequest(`composite aggregation source [${source.type}] is not supported`);
          }
          combinations = combinations.flatMap((combination) => keys.map((key) => ({ ...combination, [source.name]: key })));
          if (combinations.length === 0) break;
        }
        for (const key of combinations) {
          const encoded = JSON.stringify(key);
          const bucket = bucketDocuments.get(encoded) ?? { key, documents: [] };
          if (!bucket.documents.includes(document)) bucket.documents.push(document);
          bucketDocuments.set(encoded, bucket);
        }
      }
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const comparison = compareValues(left[source.name], right[source.name]);
          if (comparison !== 0) return String(source.options.order ?? "asc") === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const ordered = [...bucketDocuments.values()].sort((left, right) => compareKeys(left.key, right.key));
      const after = asObject(options.after);
      const remaining = after ? ordered.filter((bucket) => compareKeys(bucket.key, after) > 0) : ordered;
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 0) throw badRequest("composite aggregation [size] must be a non-negative integer");
      const size = rawSize;
      const selected = remaining.slice(0, size);
      results[name] = {
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
      ...(children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue) : {}),
        })),
        ...(selected.length > 0 && remaining.length > selected.length ? { after_key: selected.at(-1)!.key } : {}),
      };
      continue;
    }
    if (type === "histogram") {
      const interval = Number(options.interval);
      if (!Number.isFinite(interval) || interval <= 0) {
        results[name] = { buckets: [] };
        continue;
      }
      const offset = Number(options.offset ?? 0);
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        for (const value of numericValues([document], field, resolveFieldValue)) {
          const key = Math.floor((value - offset) / interval) * interval + offset;
          const bucket = buckets.get(key) ?? [];
          if (!bucket.includes(document)) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      const minKey = buckets.size ? Math.min(...buckets.keys()) : undefined;
      const maxKey = buckets.size ? Math.max(...buckets.keys()) : undefined;
      if (options.min_doc_count === 0 && minKey !== undefined && maxKey !== undefined) {
        for (let key = minKey; key <= maxKey; key += interval) if (!buckets.has(key)) buckets.set(key, []);
      }
      results[name] = {
        buckets: [...buckets.entries()].sort(([left], [right]) => left - right).map(([key, bucketDocs]) => withChildren({ key, doc_count: bucketDocs.length }, bucketDocs)),
      };
      continue;
    }
    if (type === "date_histogram") {
      const fixed = options.fixed_interval;
      const calendarInterval = options.calendar_interval;
      const interval = String(fixed ?? calendarInterval ?? "1d");
      const calendar = fixed === undefined;
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        for (const value of flatten(resolveFieldValue(document, field))) {
          const epoch = typeof value === "number" ? value : Date.parse(String(value));
          if (!Number.isFinite(epoch)) continue;
          const key = dateBucket(epoch, interval, calendar);
          const bucket = buckets.get(key) ?? [];
          if (!bucket.includes(document)) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      results[name] = {
        buckets: [...buckets.entries()].sort(([left], [right]) => left - right).map(([key, bucketDocs]) => withChildren({ key, key_as_string: new Date(key).toISOString(), doc_count: bucketDocs.length }, bucketDocs)),
      };
      continue;
    }
    if (type === "filter") {
      const selected = documents.filter((document) => matchesQuery(document.source, document.id, rawOptions, documents, undefined, context));
      results[name] = withChildren({ doc_count: selected.length }, selected);
      continue;
    }
    if (type === "filters") {
      const filters = asObject(options.filters) ?? {};
      const buckets = Object.fromEntries(Object.entries(filters).map(([key, filter]) => {
        const selected = documents.filter((document) => matchesQuery(document.source, document.id, filter, documents, undefined, context));
        return [key, withChildren({ doc_count: selected.length }, selected)];
      }));
      if (options.other_bucket === true) {
        const matched = new Set(Object.values(filters).flatMap((filter) => documents.filter((document) => matchesQuery(document.source, document.id, filter, documents, undefined, context))));
        const other = documents.filter((document) => !matched.has(document));
        buckets[String(options.other_bucket_key ?? "_other_")] = withChildren({ doc_count: other.length }, other);
      }
      results[name] = { buckets };
      continue;
    }
    if (type === "global") {
      results[name] = withChildren({ doc_count: allDocuments.length }, allDocuments);
      continue;
    }
    if (type === "missing") {
      const selected = documents.filter((document) => valuesForField([document], field, resolveFieldValue).every((value) => value === undefined || value === null));
      results[name] = withChildren({ doc_count: selected.length }, selected);
      continue;
    }
    if (type === "top_hits") {
      const size = Math.max(0, Math.min(100, Math.floor(Number(options.size ?? 3))));
      results[name] = {
        hits: {
          total: { value: documents.length, relation: "eq" },
          max_score: null,
          hits: documents.slice(0, size).map((document) => ({ _id: document.id, _score: null, _source: structuredClone(document.source) })),
        },
      };
      continue;
    }
  }
  return results;
}

function sortValue(
  field: string,
  candidate: Candidate,
  shardDocOrder?: Map<string, number>,
  mappings?: Record<string, unknown>,
): unknown {
  if (field === "_score") return candidate.score;
  if (field === "_id") return candidate.document.id;
  if (field === "_doc") return candidate.document.seqNo;
  if (field === "_shard_doc") return shardDocOrder?.get(`${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`) ?? -1;
  return fieldValue(candidate.runtimeSource ?? candidate.document.source, sourceFieldPath(mappings, field));
}

function compareSortValues(left: unknown[], right: unknown[], sorting: Array<{ field: string; order: string }>): number {
  for (let position = 0; position < sorting.length; position += 1) {
    const direction = sorting[position]?.order === "asc" ? 1 : -1;
    const difference = compareValues(left[position], right[position]);
    if (difference !== 0) return difference * direction;
  }
  return 0;
}

export function compareSearchSortValues(left: unknown[], right: unknown[], sort: unknown): number {
  const sorting = normalizeSort(sort);
  if (sorting.length === 0) sorting.push({ field: "_score", order: "desc" });
  return compareSortValues(left, right, sorting);
}

function searchIndexSetting(settings: Record<string, unknown>, name: string): unknown {
  if (Object.hasOwn(settings, name)) return settings[name];
  let value: unknown = settings;
  for (const segment of name.split(".")) {
    const object = asObject(value);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    value = object[segment];
  }
  return value;
}

export function searchIndices(
  indices: SearchIndexState[],
  request: SearchRequest,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
): SearchResult {
  const startedAt = performance.now();
  const indicesByName = new Map(indices.map((index) => [index.metadata.name, index]));
  const fromValue = Number(request.from ?? 0);
  const sizeValue = Number(request.size ?? 10);
  if (!Number.isSafeInteger(fromValue) || fromValue < 0) throw badRequest("[from] must be a non-negative integer");
  if (!Number.isSafeInteger(sizeValue) || sizeValue < 0) throw badRequest("[size] must be a non-negative integer");
  const from = fromValue;
  const size = sizeValue;
  const resultWindow = indices.reduce((minimum, index) => {
    const configured = searchIndexSetting(index.metadata.settings, "index.max_result_window");
    if (configured === undefined) return minimum;
    const parsed = Number(configured);
    if (!Number.isSafeInteger(parsed) || parsed < 1) {
      throw badRequest(`index setting [index.max_result_window] on [${index.metadata.name}] must be a positive integer`);
    }
    return Math.min(minimum, parsed);
  }, 10_000);
  if (from + size > resultWindow) {
    throw badRequest(`result window is too large, from + size must be less than or equal to [${resultWindow}] but was [${from + size}]`);
  }
  const knnSearches = request.knn === undefined ? [] : Array.isArray(request.knn) ? request.knn : [request.knn];
  const query = request.query ?? (knnSearches.length > 0 ? { match_none: {} } : { match_all: {} });
  const queryObject = asObject(query);
  const directKnn = queryObject?.knn;
  const runtimeMappings = request.runtime_mappings === undefined ? {} : asObject(request.runtime_mappings);
  if (!runtimeMappings) throw badRequest("runtime_mappings must be an object");
  const hasRuntimeMappings = Object.keys(runtimeMappings).length > 0;
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    runtimeScriptContext(definition.type);
    if (definition.script === undefined) throw badRequest(`runtime mapping [${name}] requires a script`);
    validatePainlessScript(painlessScriptInput(definition.script, { ...(storedScripts ? { storedScripts } : {}) }).source);
  }
  const runtimeDocumentsByIndex = new Map<string, StoredDocument[]>();
  const runtimeMappingsByIndex = new Map<string, Record<string, unknown>>();
  const allDocuments: StoredDocument[] = [];
  const aggregationMappingsByDocument = new WeakMap<object, Record<string, unknown>>();
  const hasAggregations = request.aggs !== undefined || request.aggregations !== undefined;
  const pureKnnRequest = !hasRuntimeMappings
    && !hasAggregations
    && request.pit === undefined
    && (knnSearches.length > 0 && request.knn !== undefined && request.query === undefined
      || knnSearches.length === 0 && directKnn !== undefined && Object.keys(queryObject ?? {}).length === 1);
  for (const index of indices) {
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const mappings = hasRuntimeMappings ? runtimeMappingsForIndex(index.metadata.mappings, runtimeMappings) : index.metadata.mappings;
    runtimeMappingsByIndex.set(key, mappings);
    if (pureKnnRequest) continue;
    const scriptContext = analysisContext(index, mappings, storedScripts, resolveGeoShape);
    const documents = [...index.documents.values()].map((document) => {
      aggregationMappingsByDocument.set(document, index.metadata.mappings);
      const prepared = {
        ...document,
        source: hasRuntimeMappings ? runtimeSourceForDocument(document, runtimeMappings, mappings, scriptContext) : document.source,
      };
      aggregationMappingsByDocument.set(prepared, mappings);
      return prepared;
    });
    runtimeDocumentsByIndex.set(key, documents);
    allDocuments.push(...documents);
  }
  const candidatesByKey = new Map<string, Candidate>();
  const defaultK = Number(request.size ?? 10);
  for (const index of indices) {
    if (pureKnnRequest) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
    const originalDocuments = index.documents;
    const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
    const candidates = hasRuntimeMappings
      ? documents
      : candidateDocuments(query, index, defaultK).map((document) => documents.find((candidate) => candidate.id === document.id) ?? document);
    for (const document of candidates) {
      const result = matchClause(query, document, documents, index.invertedIndex, mappings, analysisContext(index, mappings, storedScripts, resolveGeoShape));
      if (result.matched) {
        const original = originalDocuments.get(document.id) ?? document;
        const candidate = {
          index: index.metadata.name,
          shardId: index.shardId,
          document: original,
          ...(hasRuntimeMappings ? { runtimeSource: document.source } : {}),
          score: result.score,
          sortValues: [],
        };
        candidatesByKey.set(`${candidate.index}\u0000${candidate.shardId}\u0000${document.id}`, candidate);
      }
    }
  }
  for (const rawKnn of knnSearches) {
    const options = asObject(rawKnn) ?? {};
    const boost = Number(options.boost ?? 1);
    for (const candidate of vectorSearchCandidates(indices, rawKnn, defaultK, false, storedScripts)) {
      const key = `${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`;
      const existing = candidatesByKey.get(key);
      if (existing) existing.score += candidate.score * boost;
      else candidatesByKey.set(key, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        score: candidate.score * boost,
        sortValues: [],
      });
    }
  }
  if (pureKnnRequest && knnSearches.length === 0 && directKnn !== undefined) {
    const options = asObject(directKnn) ?? {};
    const boost = Number(options.boost ?? 1);
    for (const candidate of vectorSearchCandidates(indices, directKnn, defaultK, false, storedScripts)) {
      const key = `${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`;
      candidatesByKey.set(key, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        score: candidate.score * boost,
        sortValues: [],
      });
    }
  }
  const candidates = [...candidatesByKey.values()];
  const aggregationCandidates = [...candidates];
  if (knnSearches.length === 0 && directKnn !== undefined && Object.keys(asObject(query) ?? {}).length === 1) {
    const knnOptions = asObject(directKnn) ?? {};
    const requestedK = Number(knnOptions.k ?? defaultK);
    const limit = Number.isFinite(requestedK) ? Math.max(0, Math.floor(requestedK)) : 10;
    candidates.sort((left, right) => right.score - left.score
      || left.index.localeCompare(right.index)
      || left.shardId - right.shardId
      || left.document.id.localeCompare(right.document.id));
    candidates.splice(limit);
  }

  const sorting = normalizeSort(request.sort);
  if (sorting.length === 0) sorting.push(request.pit === undefined ? { field: "_score", order: "desc" } : { field: "_shard_doc", order: "asc" });
  else if (request.pit !== undefined && !sorting.some(({ field }) => field === "_shard_doc")) sorting.push({ field: "_shard_doc", order: "asc" });
  const shardDocOrder = new Map<string, number>();
  if (sorting.some(({ field }) => field === "_shard_doc")) {
    let nextShardDoc = 0;
    for (const index of indices) {
      for (const document of index.documents.values()) shardDocOrder.set(`${index.metadata.name}\u0000${index.shardId}\u0000${document.id}`, nextShardDoc++);
    }
  }
  for (const candidate of candidates) {
    const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`)
      ?? indicesByName.get(candidate.index)?.metadata.mappings;
    candidate.sortValues = sorting.map(({ field }) => sortValue(field, candidate, shardDocOrder, mappings));
  }
  candidates.sort((left, right) => {
    return compareSortValues(left.sortValues, right.sortValues, sorting)
      || left.index.localeCompare(right.index)
      || left.shardId - right.shardId
      || left.document.id.localeCompare(right.document.id);
  });

  if (request.search_after !== undefined && !Array.isArray(request.search_after)) throw badRequest("search_after must be an array of sort values");
  if (request.search_after !== undefined && from > 0) throw badRequest("from must be [0] when using search_after");
  if (Array.isArray(request.search_after) && request.search_after.length !== sorting.length) {
    throw badRequest(`search_after requires [${sorting.length}] sort values`);
  }
  const limit = request.track_total_hits === false
    ? 10_000
    : typeof request.track_total_hits === "number" ? Math.max(0, request.track_total_hits) : Number.POSITIVE_INFINITY;
  const exactTotal = candidates.length;
  const totalValue = Math.min(exactTotal, limit);
  const pageCandidates = Array.isArray(request.search_after)
    ? candidates.filter((candidate) => compareSortValues(candidate.sortValues, request.search_after!, sorting) > 0)
    : candidates;
  const selected = pageCandidates.slice(from, from + size);
  const hits: SearchHit[] = selected.map((candidate) => {
    const index = indicesByName.get(candidate.index);
    const source = sourceForHit(
      candidate.document.source,
      request._source,
      index?.metadata.mappings,
      index ? shouldExcludeVectorSource(index.metadata.settings) : true,
    );
    const hit: SearchHit = {
      _index: candidate.index,
      _id: candidate.document.id,
      _score: candidate.score,
      _version: candidate.document.version,
      _seq_no: candidate.document.seqNo,
      _primary_term: candidate.document.primaryTerm,
      sort: candidate.sortValues,
    };
    if (source !== undefined) hit._source = source;
    const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
    const searchSource = candidate.runtimeSource ?? candidate.document.source;
    const fields = fieldsForHit(searchSource, request.fields, request.docvalue_fields, mappings);
    if (fields) hit.fields = fields;
    const highlight = highlightForHit(searchSource, query, request.highlight);
    if (highlight) hit.highlight = highlight;
    return hit;
  });
  const scored = selected.map((candidate) => candidate.score);
  const maxScore = scored.length ? Math.max(...scored) : null;
  const result: SearchResult = {
    took: Math.max(0, Math.floor(performance.now() - startedAt)),
    timed_out: false,
    _shards: { total: indices.length, successful: indices.length, skipped: 0, failed: 0 },
    hits: {
      total: { value: totalValue, relation: exactTotal > totalValue ? "gte" : "eq" },
      max_score: maxScore,
      hits,
    },
  };
  if (request.suggest !== undefined) result.suggest = runSuggesters(indices, request.suggest, request._source);
  const aggregationDefinitions = request.aggs ?? request.aggregations;
  if (aggregationDefinitions) {
    const aggregationDocuments = aggregationCandidates.map((candidate) => {
      const document = candidate.runtimeSource
        ? { ...candidate.document, source: candidate.runtimeSource }
        : candidate.document;
      const index = indicesByName.get(candidate.index);
      const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
      if (mappings) aggregationMappingsByDocument.set(document, mappings);
      return document;
    });
    const resolveAggregationFieldValue: AggregationFieldValueResolver = (document, field) =>
      fieldValue(document.source, sourceFieldPath(aggregationMappingsByDocument.get(document), field));
    result.aggregations = runAggregations(aggregationDefinitions, aggregationDocuments, allDocuments, {
      ...(resolveGeoShape ? { resolveGeoShape } : {}),
    }, resolveAggregationFieldValue);
  }
  return result;
}

export function matchesQuery(
  source: DocumentSource,
  id: string,
  query: unknown,
  documents: StoredDocument[],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): boolean {
  return matchClause(query, { id, source, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" }, documents, undefined, mappings, context).matched;
}

export function aggregateDocuments(definitions: Record<string, unknown>, documents: StoredDocument[]): Record<string, unknown> {
  return runAggregations(definitions, documents);
}
