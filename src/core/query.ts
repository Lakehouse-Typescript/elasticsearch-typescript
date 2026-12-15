import type { DocumentSource, MlTrainedModelRecord, NestedSearchHitIdentity, SearchIndexState, SearchHit, SearchInnerHits, SearchRequest, SearchResult, StoredDocument, StoredScriptDefinition } from "./types.js";
import { ApiError, badRequest, notFound } from "./errors.js";
import { inferMlTrainedModel } from "./ml-trained-model.js";
import { formatJavaDate } from "./esql.js";
import { intervalsQueryScore } from "./intervals.js";
import { evaluateParentJoinQuery, parentJoinChildrenForAggregation } from "./parent-join.js";
import { indexedTokenVariants, queryTokenVariants, type SearchIndexAnalysisContext, type SynonymAnalysisContext } from "./analysis.js";
import { executePainlessScript, validatePainlessScript, type PainlessExecutionContext } from "./painless.js";
import { safePathSegments, setSafePathValue } from "./safe-path.js";
import { runSuggesters } from "./suggest.js";
import { renderSearchTemplateSource } from "./templates.js";
import { geoDistanceMeters, parseDistanceMeters, parseGeoPoints, pointInPolygon, type GeoPoint } from "./geo.js";
import { geoShapeFromPoints, matchesGeoShapeRelation, parseGeoShape, type GeoShapeGeometry, type GeoShapeRelation } from "./geo-shape.js";
import { isHnswIndexType, numericVector, searchHnswVectorField, vectorSimilarity, type VectorScore } from "./vector-index.js";
import { compileSafeRegex } from "./safe-regex.js";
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
  inner_hits?: Record<string, SearchInnerHits>;
}

interface Candidate {
  index: string;
  shardId: number;
  document: StoredDocument;
  runtimeSource?: DocumentSource;
  score: number;
  sortValues: unknown[];
  inner_hits?: Record<string, SearchInnerHits>;
}

interface InnerHitCandidate {
  index: string;
  shardId: number;
  document: StoredDocument;
  querySource: DocumentSource;
  source: DocumentSource;
  score: number;
  nested?: NestedSearchHitIdentity;
  inner_hits?: Record<string, SearchInnerHits>;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function mergeInnerHits(...sources: Array<Record<string, SearchInnerHits> | undefined>): Record<string, SearchInnerHits> | undefined {
  const merged: Record<string, SearchInnerHits> = {};
  for (const source of sources) {
    for (const [name, result] of Object.entries(source ?? {})) {
      if (Object.hasOwn(merged, name)) throw badRequest(`inner_hit definition with the name [${name}] is defined more than once`);
      merged[name] = result;
    }
  }
  return Object.keys(merged).length > 0 ? merged : undefined;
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

function minimumNumber(values: Iterable<number>): number {
  let minimum = Infinity;
  for (const value of values) if (value < minimum) minimum = value;
  return minimum;
}

function maximumNumber(values: Iterable<number>): number {
  let maximum = -Infinity;
  for (const value of values) if (value > maximum) maximum = value;
  return maximum;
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

function compareMappedValues(left: unknown, right: unknown, mapping: Record<string, unknown> | undefined, now = Date.now()): number {
  if (mapping?.type === "date" || mapping?.type === "date_nanos") {
    return parseDateMathOrigin(left, now) - parseDateMathOrigin(right, now);
  }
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
    } else {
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
  now = Date.now(),
): SynonymAnalysisContext {
  return {
    now,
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

function fieldMapping(
  mappings: Record<string, unknown> | undefined,
  path: string,
  aliases = new Set<string>(),
): Record<string, unknown> | undefined {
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
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return undefined;
    aliases.add(path);
    return fieldMapping(mappings, mapping.path, aliases);
  }
  return mapping;
}

function sourceFieldPath(mappings: Record<string, unknown> | undefined, path: string, aliases = new Set<string>()): string {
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
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return path;
    aliases.add(path);
    return sourceFieldPath(mappings, mapping.path, aliases);
  }
  return usedMultiField ? sourceSegments.join(".") : path;
}

function mappedFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  if (!mappings) return [];
  const propertyNames = Object.entries(asObject(mappings.properties) ?? {}).flatMap(([name, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${name}` : name;
    const isObject = mapping.type === "object" || mapping.type === "nested"
      || mapping.type === undefined && asObject(mapping.properties) !== undefined;
    return [
      ...(isObject ? [] : [path]),
      ...mappedFieldNames(mapping, path),
    ];
  });
  const multiFieldNames = Object.entries(asObject(mappings.fields) ?? {}).flatMap(([name, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${name}` : name;
    return [path, ...mappedFieldNames(mapping, path)];
  });
  const runtimeNames = prefix ? [] : Object.keys(asObject(mappings.runtime) ?? {});
  return [...propertyNames, ...multiFieldNames, ...runtimeNames];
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
  now = Date.now(),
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
    const filterContext = documents === undefined ? undefined : analysisContext(index, index.metadata.mappings, storedScripts, undefined, now);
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
    for (const candidate of shardCandidates.slice(0, k)) candidates.push(candidate);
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

function applyDateMath(timestamp: number, expression: string): number {
  if (!expression) return timestamp;
  const parsed = /^((?:[+-]\d+(?:ms|s|m|h|d|w|M|y))*)(?:\/(ms|s|m|h|d|w|M|y))?$/.exec(expression);
  if (!parsed) throw badRequest(`invalid date math expression [${expression}]`);
  let current = timestamp;
  const operations = parsed[1] ?? "";
  const operationPattern = /([+-])(\d+)(ms|s|m|h|d|w|M|y)/g;
  let consumed = "";
  for (const match of operations.matchAll(operationPattern)) {
    consumed += match[0];
    const amount = Number(match[2]) * (match[1] === "-" ? -1 : 1);
    const unit = match[3];
    const date = new Date(current);
    if (unit === "M" || unit === "y") {
      const day = date.getUTCDate();
      date.setUTCDate(1);
      if (unit === "M") date.setUTCMonth(date.getUTCMonth() + amount);
      else date.setUTCFullYear(date.getUTCFullYear() + amount);
      const finalDay = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
      date.setUTCDate(Math.min(day, finalDay));
    }
    else {
      const factors: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
      current += amount * factors[unit!]!;
      continue;
    }
    current = date.getTime();
  }
  if (consumed !== operations) throw badRequest(`invalid date math expression [${expression}]`);
  const rounding = parsed[2];
  if (!rounding) return current;
  const date = new Date(current);
  if (rounding === "ms") return current;
  if (rounding === "s") date.setUTCMilliseconds(0);
  else if (rounding === "m") date.setUTCSeconds(0, 0);
  else if (rounding === "h") date.setUTCMinutes(0, 0, 0);
  else if (rounding === "d") date.setUTCHours(0, 0, 0, 0);
  else if (rounding === "w") {
    date.setUTCHours(0, 0, 0, 0);
    date.setUTCDate(date.getUTCDate() - (date.getUTCDay() + 6) % 7);
  } else if (rounding === "M") {
    date.setUTCDate(1);
    date.setUTCHours(0, 0, 0, 0);
  } else if (rounding === "y") {
    date.setUTCMonth(0, 1);
    date.setUTCHours(0, 0, 0, 0);
  }
  return date.getTime();
}

function parseDateMathOrigin(value: unknown, now = Date.now()): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.trim().length === 0) throw badRequest("distance_feature [origin] must be a date value");
  const text = value.trim();
  const separator = text.indexOf("||");
  const base = separator >= 0 ? text.slice(0, separator) : text;
  const expression = separator >= 0 ? text.slice(separator + 2) : "";
  let timestamp: number;
  if (base === "now") timestamp = now;
  else if (base.startsWith("now")) timestamp = applyDateMath(now, base.slice(3));
  else if (/^-?\d{10,}$/.test(base)) timestamp = Number(base);
  else timestamp = Date.parse(base);
  if (!Number.isFinite(timestamp)) throw badRequest(`distance_feature [origin] contains an invalid date [${text}]`);
  return applyDateMath(timestamp, expression);
}

function parseDateFeaturePivot(value: unknown): number {
  const text = String(value ?? "").trim();
  const match = /^(\d+(?:\.\d+)?)(nanos|ns|micros|us|ms|s|m|h|d|w)$/.exec(text);
  if (!match) throw badRequest(`distance_feature [pivot] [${text}] must be a positive time unit`);
  const factors: Record<string, number> = {
    nanos: 0.000001,
    ns: 0.000001,
    micros: 0.001,
    us: 0.001,
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
    w: 604_800_000,
  };
  const milliseconds = Number(match[1]) * factors[match[2]!]!;
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) throw badRequest("distance_feature [pivot] must be greater than zero");
  return milliseconds;
}

function dateFeatureValueNanos(value: unknown): bigint | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? BigInt(Math.trunc(value)) * 1_000_000n : undefined;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestampMillis = dateFeatureValueMillis(value);
  if (timestampMillis === undefined) return undefined;
  const fraction = /[T ]\d{2}:\d{2}:\d{2}\.(\d+)/.exec(value)?.[1];
  if (!fraction) return BigInt(timestampMillis) * 1_000_000n;
  const fractionNanos = BigInt((fraction + "000000000").slice(0, 9));
  const fractionMillis = Number((fraction + "000").slice(0, 3));
  return BigInt(timestampMillis - fractionMillis) * 1_000_000n + fractionNanos;
}

function parseDateFeatureOriginNanos(value: unknown, now: number): bigint {
  if (typeof value === "number" && Number.isFinite(value)) return BigInt(Math.trunc(value)) * 1_000_000n;
  if (typeof value !== "string") throw badRequest("distance_feature [origin] must be a date value");
  if (!value.includes("||") && !value.startsWith("now")) {
    const timestamp = dateFeatureValueNanos(value);
    if (timestamp !== undefined) return timestamp;
  }
  const timestampMillis = parseDateMathOrigin(value, now);
  const base = value.split("||", 1)[0]!;
  const fraction = /[T ]\d{2}:\d{2}:\d{2}\.(\d+)/.exec(base)?.[1];
  if (!fraction) return BigInt(Math.trunc(timestampMillis)) * 1_000_000n;
  const fractionNanos = BigInt((fraction + "000000000").slice(0, 9));
  const fractionMillis = BigInt(Number((fraction + "000").slice(0, 3)));
  const residualNanos = fractionNanos - fractionMillis * 1_000_000n;
  return BigInt(Math.trunc(timestampMillis)) * 1_000_000n + residualNanos;
}

function dateFeatureValueMillis(value: unknown): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestamp = /^-?\d{10,}$/.test(value) ? Number(value) : Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function distanceFeatureClause(
  body: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const field = String(options.field ?? "");
  if (!field) throw badRequest("distance_feature query requires a [field]");
  if (options.origin === undefined) throw badRequest("distance_feature query requires an [origin]");
  if (options.pivot === undefined) throw badRequest("distance_feature query requires a [pivot]");
  const mapping = fieldMapping(mappings, field);
  const type = String(mapping?.type ?? "");
  if (!mapping || !["date", "date_nanos", "geo_point"].includes(type)) {
    throw badRequest(`field [${field}] must be mapped as [date], [date_nanos], or [geo_point] for a [distance_feature] query`);
  }
  if (mapping?.index === false) throw badRequest(`field [${field}] must be indexed for a [distance_feature] query`);
  if (mapping?.doc_values === false) throw badRequest(`field [${field}] must have doc values for a [distance_feature] query`);
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("distance_feature [boost] must be a non-negative number");
  let pivot: number;
  let origin: number | bigint | GeoPoint;
  try {
    if (type === "geo_point") {
      pivot = parseDistanceMeters(options.pivot);
      if (!Number.isFinite(pivot)) throw new Error("distance_feature [pivot] must be a finite distance");
      const points = parseGeoPoints(options.origin, { ignoreZ: mapping.ignore_z_value !== false });
      if (points.length !== 1) throw new Error("origin must contain exactly one geopoint");
      origin = points[0]!;
    } else if (type === "date_nanos") {
      pivot = parseDateFeaturePivot(options.pivot) * 1_000_000;
      origin = parseDateFeatureOriginNanos(options.origin, context.now ?? Date.now());
    } else {
      pivot = parseDateFeaturePivot(options.pivot);
      origin = parseDateMathOrigin(options.origin, context.now ?? Date.now());
    }
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw badRequest(error instanceof Error ? error.message : String(error));
  }
  if (pivot <= 0) throw badRequest("distance_feature [pivot] must be greater than zero");

  const sourceField = sourceFieldPath(mappings, field);
  const rawValue = fieldValue(document.source, sourceField);
  const value = (rawValue === null && mapping.null_value !== undefined) ? mapping.null_value : rawValue;
  let distance: number | undefined;
  if (type === "geo_point") {
    if (value !== undefined && value !== null) {
      try {
        const points = parseGeoPoints(value, {
          coerce: mapping.ignore_malformed === true,
          ignoreMalformed: mapping.ignore_malformed === true,
          ignoreZ: mapping.ignore_z_value !== false,
        });
        if (points.length > 0) distance = Math.min(...points.map((point) => geoDistanceMeters(origin as GeoPoint, point)));
      } catch {
        distance = undefined;
      }
    }
  } else if (type === "date_nanos") {
    const timestamps = flatten(value).map(dateFeatureValueNanos).filter((timestamp): timestamp is bigint => timestamp !== undefined);
    if (timestamps.length > 0) {
      const originNanos = origin as bigint;
      distance = Math.min(...timestamps.map((timestamp) => Number(timestamp >= originNanos ? timestamp - originNanos : originNanos - timestamp)));
    }
  } else {
    const timestamps = flatten(value).map(dateFeatureValueMillis).filter((timestamp): timestamp is number => timestamp !== undefined);
    if (timestamps.length > 0) distance = Math.min(...timestamps.map((timestamp) => Math.abs((origin as number) - timestamp)));
  }
  if (distance === undefined) return { matched: false, score: 0 };
  return { matched: true, score: boost * pivot / (pivot + distance) };
}

interface RankFeatureTarget {
  mapping: Record<string, unknown>;
  path: string;
  feature?: string;
}

function rankFeatureTarget(mappings: Record<string, unknown> | undefined, path: string): RankFeatureTarget | undefined {
  const mapping = fieldMapping(mappings, path);
  if (mapping?.type === "rank_feature") return { mapping, path };
  const segments = path.split(".");
  for (let prefixLength = segments.length - 1; prefixLength > 0; prefixLength -= 1) {
    const parentPath = segments.slice(0, prefixLength).join(".");
    const parentMapping = fieldMapping(mappings, parentPath);
    if (parentMapping?.type === "rank_features") {
      return { mapping: parentMapping, path: parentPath, feature: segments.slice(prefixLength).join(".") };
    }
  }
  return undefined;
}

function quantizeRankFeatureValue(value: number): number {
  if (!Number.isFinite(value) || value <= 0) return value;
  const exponent = Math.floor(Math.log2(value));
  const quantum = 2 ** (exponent - 8);
  if (quantum === 0 || !Number.isFinite(quantum)) return value;
  const quantized = Math.round(value / quantum) * quantum;
  return quantized > 0 && Number.isFinite(quantized) ? quantized : value;
}

function rankFeatureValue(
  document: StoredDocument,
  target: RankFeatureTarget,
  mappings: Record<string, unknown> | undefined,
): number | undefined {
  const sourcePath = sourceFieldPath(mappings, target.path);
  const value = fieldValue(document.source, sourcePath);
  const featureValue = target.feature === undefined ? value : asObject(value)?.[target.feature];
  return typeof featureValue === "number" && Number.isFinite(featureValue) && featureValue > 0
    ? quantizeRankFeatureValue(featureValue)
    : undefined;
}

const rankFeaturePivotCache = new WeakMap<StoredDocument[], Map<string, number>>();

function defaultRankFeaturePivot(
  allDocuments: StoredDocument[],
  target: RankFeatureTarget,
  mappings: Record<string, unknown> | undefined,
): number {
  let pivots = rankFeaturePivotCache.get(allDocuments);
  if (!pivots) {
    pivots = new Map<string, number>();
    rankFeaturePivotCache.set(allDocuments, pivots);
  }
  const cacheKey = `${target.path}.${target.feature ?? ""}`;
  const cached = pivots.get(cacheKey);
  if (cached !== undefined) return cached;
  let logTotal = 0;
  let count = 0;
  for (const document of allDocuments) {
    const value = rankFeatureValue(document, target, mappings);
    if (value === undefined) continue;
    logTotal += Math.log(value);
    count += 1;
  }
  const pivot = count === 0 ? 1 : quantizeRankFeatureValue(Math.exp(logTotal / count));
  pivots.set(cacheKey, pivot);
  return pivot;
}

function rankFeatureClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
): MatchResult {
  const options = asObject(body) ?? {};
  if (typeof options.field !== "string" || options.field.length === 0) throw badRequest("rank_feature query requires a [field]");
  const target = rankFeatureTarget(mappings, options.field);
  if (!target) throw badRequest(`field [${options.field}] must be mapped as [rank_feature] or [rank_features] for a [rank_feature] query`);
  const functionNames = ["saturation", "log", "sigmoid", "linear"]
    .filter((name) => Object.hasOwn(options, name));
  if (functionNames.length > 1) throw badRequest("rank_feature query accepts only one scoring function");
  if (functionNames.some((name) => !asObject(options[name]))) throw badRequest("rank_feature scoring functions must be objects");
  const allowed = new Set(["field", "boost", "_name", ...functionNames]);
  const unknown = Object.keys(options).find((name) => !allowed.has(name));
  if (unknown) throw badRequest(`rank_feature query does not support [${unknown}]`);
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("rank_feature [boost] must be a non-negative number");

  const value = rankFeatureValue(document, target, mappings);
  if (value === undefined) return { matched: false, score: 0 };
  const positiveScoreImpact = target.mapping.positive_score_impact !== false;
  const functionName = functionNames[0] ?? "saturation";
  const functionOptions = asObject(options[functionName]) ?? {};
  let featureScore: number;
  if (functionName === "linear") {
    if (Object.keys(functionOptions).length > 0) throw badRequest("rank_feature [linear] does not accept parameters");
    featureScore = positiveScoreImpact ? value : quantizeRankFeatureValue(1 / value);
  } else if (functionName === "log") {
    if (!positiveScoreImpact) throw badRequest("rank_feature [log] only supports fields with positive score impact");
    const scalingFactor = Number(functionOptions.scaling_factor);
    if (!Number.isFinite(scalingFactor) || scalingFactor <= 0) {
      throw badRequest("rank_feature [log] requires a positive [scaling_factor]");
    }
    if (Object.keys(functionOptions).some((name) => name !== "scaling_factor")) throw badRequest("rank_feature [log] only accepts [scaling_factor]");
    featureScore = Math.log(scalingFactor + value);
  } else {
    const isSigmoid = functionName === "sigmoid";
    const pivotValue = functionOptions.pivot;
    const pivot = pivotValue === undefined && !isSigmoid
      ? defaultRankFeaturePivot(allDocuments, target, mappings)
      : Number(pivotValue);
    if (!Number.isFinite(pivot) || pivot <= 0) throw badRequest(`rank_feature [${functionName}] requires a positive [pivot]`);
    let exponent = 1;
    if (isSigmoid) {
      exponent = Number(functionOptions.exponent);
      if (!Number.isFinite(exponent) || exponent <= 0) throw badRequest("rank_feature [sigmoid] requires a positive [exponent]");
      if (Object.keys(functionOptions).some((name) => name !== "pivot" && name !== "exponent")) {
        throw badRequest("rank_feature [sigmoid] only accepts [pivot] and [exponent]");
      }
    } else if (Object.keys(functionOptions).some((name) => name !== "pivot")) {
      throw badRequest("rank_feature [saturation] only accepts [pivot]");
    }
    const logRatio = exponent * (Math.log(value) - Math.log(pivot));
    const positiveScore = logRatio >= 0
      ? 1 / (1 + Math.exp(-logRatio))
      : Math.exp(logRatio) / (1 + Math.exp(logRatio));
    featureScore = positiveScoreImpact ? positiveScore : 1 - positiveScore;
  }
  const score = featureScore * boost;
  if (!Number.isFinite(score)) throw badRequest("rank_feature query produced a non-finite score");
  return { matched: true, score };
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

interface NestedCandidate {
  querySource: DocumentSource;
  source: DocumentSource;
  identity: NestedSearchHitIdentity;
}

function appendNestedIdentity(
  identity: NestedSearchHitIdentity | undefined,
  field: string,
  offset: number,
): NestedSearchHitIdentity {
  if (!identity) return { field, offset };
  return {
    ...identity,
    _nested: appendNestedIdentity(identity._nested, field, offset),
  };
}

function nestedCandidates(
  document: StoredDocument,
  path: string,
  mappings?: Record<string, unknown>,
): NestedCandidate[] {
  let candidates: Array<{ value: Record<string, unknown>; identity?: NestedSearchHitIdentity }> = [{ value: document.source }];
  const prefix: string[] = [];
  for (const segment of path.split(".")) {
    prefix.push(segment);
    const isNestedPath = fieldMapping(mappings, prefix.join("."))?.type === "nested";
    const next: typeof candidates = [];
    for (const candidate of candidates) {
      const raw = candidate.value[segment];
      const values = Array.isArray(raw)
        ? raw.map((value, offset) => ({ value, offset }))
        : [{ value: raw, offset: 0 }];
      for (const { value, offset } of values) {
        const object = asObject(value);
        if (!object) continue;
        next.push({
          value: object,
          ...(isNestedPath
            ? { identity: appendNestedIdentity(candidate.identity, segment, offset) }
            : candidate.identity ? { identity: candidate.identity } : {}),
        });
      }
    }
    candidates = next;
    if (candidates.length === 0) return [];
  }
  return candidates.map(({ value, identity }) => ({
    querySource: nestedSource(path, value),
    source: structuredClone(value),
    identity: identity ?? { field: path.split(".").at(-1)!, offset: 0 },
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
  const matchingCandidates: InnerHitCandidate[] = [];
  for (const nestedCandidate of nestedCandidates(document, path, mappings)) {
    const child: StoredDocument = { ...document, source: nestedCandidate.querySource };
    const result = matchClause(options.query, child, nested, undefined, mappings, context);
    if (!result.matched) continue;
    matchingCandidates.push({
      index: context?.indexName ?? "",
      shardId: Number(document.shardId ?? 0),
      document,
      querySource: nestedCandidate.querySource,
      source: nestedCandidate.source,
      score: result.score,
      nested: nestedCandidate.identity,
      ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
    });
  }
  if (matchingCandidates.length === 0) return { matched: false, score: 0 };
  const matchingScores = matchingCandidates.map(({ score }) => score);
  let score = 1;
  if (scoreMode === "avg") score = matchingScores.reduce((sum, value) => sum + value, 0) / matchingScores.length;
  else if (scoreMode === "sum") score = matchingScores.reduce((sum, value) => sum + value, 0);
  else if (scoreMode === "max") score = Math.max(...matchingScores);
  else if (scoreMode === "min") score = Math.min(...matchingScores);
  else if (scoreMode === "none") score = 0;
  const innerHits = options.inner_hits === undefined
    ? undefined
    : renderInnerHits(path, options.inner_hits, matchingCandidates, options.query, mappings, context?.settings);
  return {
    matched: true,
    score: score * Number(options.boost ?? 1),
    ...(innerHits ? { inner_hits: { [innerHits.name]: innerHits.result } } : {}),
  };
}

interface MoreLikeThisInput {
  text?: string;
  source?: DocumentSource;
  sourceMappings?: Record<string, unknown>;
  sourceAnalysisContext?: SynonymAnalysisContext;
  id?: string;
  index?: string;
  routing?: string;
  fields?: unknown;
  perFieldAnalyzer?: Record<string, unknown>;
}

interface MoreLikeThisTerm {
  field: string;
  term: string;
  selectionScore: number;
  fieldBoost: number;
}

interface CompiledMoreLikeThis {
  terms: MoreLikeThisTerm[];
  inputDocuments: Set<string>;
  minimumShouldMatch: number;
  boost: number;
  boostTerms: number;
  bestTermScore: number;
  include: boolean;
}

const moreLikeThisCache = new WeakMap<StoredDocument[], WeakMap<object, CompiledMoreLikeThis>>();

function mappedMoreLikeThisFields(mappings: Record<string, unknown> | undefined): string[] {
  const fields: string[] = [];
  const visitField = (raw: unknown, path: string): void => {
    const mapping = asObject(raw);
    if (!mapping) return;
    if (["text", "keyword"].includes(String(mapping.type))) fields.push(path);
    for (const [name, child] of Object.entries(asObject(mapping.fields) ?? {})) visitField(child, `${path}.${name}`);
    for (const [name, child] of Object.entries(asObject(mapping.properties) ?? {})) visitField(child, `${path}.${name}`);
  };
  for (const [name, child] of Object.entries(asObject(mappings?.properties) ?? {})) visitField(child, name);
  for (const [name, child] of Object.entries(asObject(mappings?.runtime) ?? {})) visitField(child, name);
  return [...new Set(fields)];
}

function moreLikeThisFields(
  rawFields: unknown,
  options: Record<string, unknown>,
  documents: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): Array<{ field: string; boost: number }> {
  let configuredFields = rawFields;
  if (configuredFields === undefined) {
    const defaultField = searchIndexSetting(context.settings ?? {}, "index.query.default_field");
    configuredFields = defaultField === undefined ? ["*"] : Array.isArray(defaultField) ? defaultField : [defaultField];
  }
  if (!Array.isArray(configuredFields) || configuredFields.length === 0
    || configuredFields.some((field) => typeof field !== "string")) {
    throw badRequest("more_like_this [fields] must be a non-empty array of strings");
  }
  const failOnUnsupportedField = options.fail_on_unsupported_field !== false;
  const entries = (configuredFields as string[]).map((field) => ({ field, boost: 1 }));
  const mappedFields = mappedMoreLikeThisFields(mappings);
  const availableFields = mappedFields.length > 0
    ? mappedFields
    : [...new Set(documents.flatMap((candidate) => sourceFieldNames(candidate.source)))];
  const result = new Map<string, number>();
  for (const entry of entries) {
    const wildcard = /[*?]/.test(entry.field);
    const matches = wildcard ? availableFields.filter((field) => globMatches(entry.field, field)) : [entry.field];
    if (matches.length === 0) {
      if (failOnUnsupportedField && !wildcard) throw badRequest(`more_like_this field [${entry.field}] is not mapped as [text] or [keyword]`);
      continue;
    }
    for (const field of matches) {
      const mapping = fieldMapping(mappings, field);
      const supported = mapping === undefined
        || (["text", "keyword"].includes(String(mapping.type)) && mapping.index !== false);
      if (!supported) {
        if (failOnUnsupportedField && !wildcard) {
          throw badRequest(`more_like_this field [${field}] must be indexed and mapped as [text] or [keyword]`);
        }
        continue;
      }
      result.set(field, (result.get(field) ?? 0) + entry.boost);
    }
  }
  if (result.size === 0 && failOnUnsupportedField && entries.some(({ field }) => !/[*?]/.test(field))) {
    throw badRequest("more_like_this requires at least one indexed [text] or [keyword] field");
  }
  return [...result].map(([field, boost]) => ({ field, boost }));
}

function moreLikeThisInputs(
  rawInputs: unknown,
  parameter: "like" | "unlike",
  allDocuments: StoredDocument[],
  context: SynonymAnalysisContext,
): MoreLikeThisInput[] {
  if (rawInputs === undefined) {
    if (parameter === "like") throw badRequest("more_like_this query requires [like]");
    return [];
  }
  const inputs = Array.isArray(rawInputs) ? rawInputs : [rawInputs];
  if (inputs.length === 0) {
    if (parameter === "like") throw badRequest("more_like_this [like] must not be empty");
    return [];
  }
  return inputs.map((rawInput) => {
    if (typeof rawInput === "string") return { text: rawInput };
    const input = asObject(rawInput);
    if (!input) throw badRequest(`more_like_this [${parameter}] entries must be strings or document objects`);
    const allowed = new Set(["_index", "_id", "doc", "fields", "per_field_analyzer", "routing", "version", "version_type"]);
    const unknown = Object.keys(input).find((name) => !allowed.has(name));
    if (unknown) throw badRequest(`more_like_this [${parameter}] document does not support [${unknown}]`);
    if (input._index !== undefined && typeof input._index !== "string") {
      throw badRequest(`more_like_this [${parameter}] document [_index] must be a string`);
    }
    if (input.routing !== undefined && typeof input.routing !== "string") {
      throw badRequest(`more_like_this [${parameter}] document [routing] must be a string`);
    }
    const fields = input.fields;
    if (input.version !== undefined && (!Number.isSafeInteger(input.version) || typeof input.version !== "number")) {
      throw badRequest(`more_like_this [${parameter}] document [version] must be an integer`);
    }
    if (input.version_type !== undefined
      && (typeof input.version_type !== "string" || !["internal", "external", "external_gte", "force"].includes(input.version_type))) {
      throw badRequest(`more_like_this [${parameter}] document [version_type] must be [internal], [external], [external_gte], or [force]`);
    }
    const perFieldAnalyzer = asObject(input.per_field_analyzer);
    if (input.per_field_analyzer !== undefined && !perFieldAnalyzer) {
      throw badRequest(`more_like_this [${parameter}] [per_field_analyzer] must be an object`);
    }
    if (perFieldAnalyzer && Object.values(perFieldAnalyzer).some((value) => typeof value !== "string")) {
      throw badRequest(`more_like_this [${parameter}] [per_field_analyzer] values must be strings`);
    }
    if (input.doc !== undefined) {
      if (input._id !== undefined) throw badRequest(`more_like_this [${parameter}] document must include either [doc] or [_id]`);
      const source = asObject(input.doc);
      if (!source) throw badRequest(`more_like_this [${parameter}] [doc] must be an object`);
      return {
        source,
        ...(fields === undefined ? {} : { fields }),
        ...(perFieldAnalyzer ? { perFieldAnalyzer } : {}),
      };
    }
    if (input._id !== undefined) {
      if (typeof input._id !== "string" || input._id.length === 0) {
        throw badRequest(`more_like_this [${parameter}] document [_id] must be a non-empty string`);
      }
      const indexName = typeof input._index === "string" ? input._index : context.indexName;
      const documents = indexName === undefined
        ? allDocuments
        : context.documentsByIndex?.get(indexName) ?? (indexName === context.indexName ? allDocuments : undefined);
      const document = documents?.find((candidate) => candidate.id === input._id
        && (candidate.routing ?? candidate.id) === (typeof input.routing === "string" ? input.routing : input._id)
        && (typeof input.version !== "number" || input.version < 0 || candidate.version === input.version));
      const sourceContext = indexName === undefined ? undefined : context.indexAnalysisContextsByName?.get(indexName);
      return {
        ...(document ? { source: document.source } : {}),
        ...(sourceContext && indexName !== undefined
          ? { sourceMappings: sourceContext.mappings, sourceAnalysisContext: { ...context, ...sourceContext, indexName } }
          : {}),
        id: input._id,
        ...(indexName === undefined ? {} : { index: indexName }),
        ...(typeof input.routing === "string" ? { routing: input.routing } : {}),
        ...(fields === undefined ? {} : { fields }),
        ...(perFieldAnalyzer ? { perFieldAnalyzer } : {}),
      };
    }
    throw badRequest(`more_like_this [${parameter}] document must include [doc] or [_id]`);
  });
}

function moreLikeThisTextValues(input: MoreLikeThisInput, field: string, mappings: Record<string, unknown> | undefined): string[] {
  if (input.text !== undefined) return [input.text];
  if (!input.source) return [];
  const sourceMappings = input.sourceMappings ?? mappings;
  return flatten(fieldValue(input.source, sourceFieldPath(sourceMappings, field)))
    .filter((value) => value !== null && value !== undefined)
    .map((value) => String(value));
}

function moreLikeThisTokens(
  text: string,
  field: string,
  input: MoreLikeThisInput,
  options: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): string[] {
  const sourceMappings = input.sourceMappings ?? mappings;
  const sourceContext = input.sourceAnalysisContext ?? context;
  const mapping = fieldMapping(sourceMappings, field);
  const mappedAnalyzer = input.source
    ? mapping?.analyzer ?? mapping?.normalizer
    : mapping?.search_analyzer ?? mapping?.analyzer ?? mapping?.normalizer;
  const analyzer = input.perFieldAnalyzer?.[field]
    ?? (input.text !== undefined ? options.analyzer : undefined)
    ?? mappedAnalyzer
    ?? options.analyzer
    ?? (mapping?.type === "keyword" ? "keyword" : "standard");
  if (analyzer !== undefined && typeof analyzer !== "string") throw badRequest("more_like_this [analyzer] must be a string");
  const tokenOptions = analyzer === undefined ? {} : { analyzer };
  return queryTokenVariants(text, field, tokenOptions, resolvedAnalysisContext(sourceContext, sourceMappings))[0] ?? [];
}

function addMoreLikeThisTerms(
  inputs: MoreLikeThisInput[],
  fieldOptions: unknown,
  options: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  documents: StoredDocument[],
  context: SynonymAnalysisContext,
  counts: Map<string, Map<string, number>>,
): void {
  for (const input of inputs) {
    const inputFields = Array.isArray(input.fields) && input.fields.length === 0 ? undefined : input.fields;
    const fields = moreLikeThisFields(inputFields ?? fieldOptions, options, documents, mappings, context);
    for (const { field } of fields) {
      const terms = counts.get(field) ?? new Map<string, number>();
      for (const text of moreLikeThisTextValues(input, field, mappings)) {
        for (const term of moreLikeThisTokens(text, field, input, options, mappings, context)) {
          terms.set(term, (terms.get(term) ?? 0) + 1);
        }
      }
      counts.set(field, terms);
    }
  }
}

function moreLikeThisDocumentFrequency(
  field: string,
  term: string,
  documents: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
): number {
  const indexedFrequency = documentFrequency(invertedIndex, field, term);
  if (indexedFrequency !== undefined) return indexedFrequency;
  return documents.reduce((count, candidate) => count + Number(
    analyzedDocumentTokens(candidate.source, field, resolvedAnalysisContext(context)).includes(term),
  ), 0);
}

function moreLikeThisFieldDocumentCount(
  field: string,
  documents: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
): number {
  const indexedDocuments = invertedIndex?.fields.get(field)?.documents;
  if (indexedDocuments) return indexedDocuments.size;
  return documents.reduce((count, candidate) => count + Number(
    analyzedDocumentTokens(candidate.source, field, resolvedAnalysisContext(context)).length > 0,
  ), 0);
}

function compileMoreLikeThis(
  body: unknown,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): CompiledMoreLikeThis {
  const options = asObject(body) ?? {};
  let queryCache = moreLikeThisCache.get(allDocuments);
  if (!queryCache) {
    queryCache = new WeakMap<object, CompiledMoreLikeThis>();
    moreLikeThisCache.set(allDocuments, queryCache);
  }
  const cached = queryCache.get(options);
  if (cached) return cached;
  const allowed = new Set([
    "fields", "like", "unlike", "max_query_terms", "min_term_freq", "min_doc_freq", "max_doc_freq",
    "min_word_length", "max_word_length", "stop_words", "analyzer", "minimum_should_match",
    "fail_on_unsupported_field", "boost_terms", "include", "boost", "_name",
  ]);
  const unknown = Object.keys(options).find((name) => !allowed.has(name));
  if (unknown) throw badRequest(`more_like_this query does not support [${unknown}]`);
  const nonNegativeInteger = (name: string, fallback: number): number => {
    const value = Number(options[name] ?? fallback);
    if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`more_like_this [${name}] must be a non-negative integer`);
    return value;
  };
  const maxQueryTerms = Number(options.max_query_terms ?? 25);
  if (!Number.isSafeInteger(maxQueryTerms) || maxQueryTerms < 1 || maxQueryTerms > 10_000) {
    throw badRequest("more_like_this [max_query_terms] must be an integer between [1] and [10000]");
  }
  const minTermFreq = nonNegativeInteger("min_term_freq", 2);
  const minDocFreq = nonNegativeInteger("min_doc_freq", 5);
  const maxDocFreq = nonNegativeInteger("max_doc_freq", 2_147_483_647);
  const minWordLength = nonNegativeInteger("min_word_length", 0);
  const maxWordLength = nonNegativeInteger("max_word_length", 0);
  const boost = Number(options.boost ?? 1);
  const boostTerms = Number(options.boost_terms ?? 0);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("more_like_this [boost] must be a non-negative number");
  if (!Number.isFinite(boostTerms) || boostTerms < 0) throw badRequest("more_like_this [boost_terms] must be a non-negative number");
  if (options.analyzer !== undefined && typeof options.analyzer !== "string") throw badRequest("more_like_this [analyzer] must be a string");
  if (options.include !== undefined && typeof options.include !== "boolean") throw badRequest("more_like_this [include] must be a boolean");
  if (options.fail_on_unsupported_field !== undefined && typeof options.fail_on_unsupported_field !== "boolean") {
    throw badRequest("more_like_this [fail_on_unsupported_field] must be a boolean");
  }
  if (options.stop_words !== undefined && (!Array.isArray(options.stop_words) || options.stop_words.some((word) => typeof word !== "string"))) {
    throw badRequest("more_like_this [stop_words] must be an array of strings");
  }
  const likeInputs = moreLikeThisInputs(options.like, "like", allDocuments, context);
  const unlikeInputs = moreLikeThisInputs(options.unlike, "unlike", allDocuments, context);
  const defaultFields = options.fields === undefined
    ? searchIndexSetting(context.settings ?? {}, "index.query.default_field")
    : undefined;
  const defaultFieldList = defaultFields === undefined ? ["*"] : Array.isArray(defaultFields) ? defaultFields.map(String) : [String(defaultFields)];
  const hasFreeTextWithoutFields = [...likeInputs, ...unlikeInputs].some((input) => input.text !== undefined && input.fields === undefined);
  if (hasFreeTextWithoutFields && defaultFieldList.length === 1 && defaultFieldList[0] === "*") {
    throw badRequest("more_like_this cannot infer a field for free text when [index.query.default_field] is [*]; set [fields] or configure a default field");
  }
  const inputDocuments = new Set(likeInputs.flatMap((input) => input.id === undefined ? [] : [input.id]));
  const excludedTerms = new Set<string>();
  const unlikeCounts = new Map<string, Map<string, number>>();
  addMoreLikeThisTerms(unlikeInputs, options.fields, options, mappings, allDocuments, context, unlikeCounts);
  for (const [field, terms] of unlikeCounts) for (const term of terms.keys()) excludedTerms.add(`${field}\u0000${term}`);

  const termCounts = new Map<string, Map<string, number>>();
  addMoreLikeThisTerms(likeInputs, options.fields, options, mappings, allDocuments, context, termCounts);
  const stopWords = new Set((options.stop_words as string[] | undefined) ?? []);
  const selectedTerms: MoreLikeThisTerm[] = [];
  for (const [field, terms] of termCounts) {
    const fieldBoost = moreLikeThisFields(options.fields, options, allDocuments, mappings, context).find((entry) => entry.field === field)?.boost ?? 1;
    const documentCount = Math.max(1, moreLikeThisFieldDocumentCount(field, allDocuments, invertedIndex, context));
    for (const [term, frequency] of terms) {
      if (frequency < minTermFreq || stopWords.has(term)
        || term.length < minWordLength || (maxWordLength > 0 && term.length > maxWordLength)
        || excludedTerms.has(`${field}\u0000${term}`)) continue;
      const docFreq = moreLikeThisDocumentFrequency(field, term, allDocuments, invertedIndex, context);
      if (docFreq === 0 || docFreq < minDocFreq || docFreq > maxDocFreq) continue;
      const inverseDocumentFrequency = Math.log(1 + (documentCount - docFreq + 0.5) / (docFreq + 0.5));
      selectedTerms.push({ field, term, selectionScore: frequency * inverseDocumentFrequency, fieldBoost });
    }
  }
  selectedTerms.sort((left, right) => right.selectionScore - left.selectionScore
    || left.field.localeCompare(right.field)
    || left.term.localeCompare(right.term));
  const terms = selectedTerms.slice(0, maxQueryTerms);
  const minimumShouldMatch = terms.length === 0
    ? 0
    : minimumShouldMatchFromMlt(terms.length, options.minimum_should_match);
  const compiled: CompiledMoreLikeThis = {
    terms,
    inputDocuments,
    minimumShouldMatch,
    boost,
    boostTerms,
    bestTermScore: terms[0]?.selectionScore ?? 1,
    include: options.include === true,
  };
  queryCache.set(options, compiled);
  return compiled;
}

function minimumShouldMatchFromMlt(count: number, configured: unknown): number {
  return minimumShouldMatch(count, configured ?? "30%", 1, 1);
}

function moreLikeThisClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const compiled = compileMoreLikeThis(body, allDocuments, invertedIndex, mappings, context);
  if (!compiled.include && compiled.inputDocuments.has(document.id)) return { matched: false, score: 0 };
  if (compiled.terms.length === 0) return { matched: false, score: 0 };
  let matchingTerms = 0;
  let score = 0;
  for (const selected of compiled.terms) {
    const indexedTerms = invertedIndex?.fields.get(selected.field)?.documents.get(document.id)?.terms;
    const actualTerms = indexedTerms ? [...indexedTerms.keys()] : analyzedDocumentTokens(document.source, selected.field, resolvedAnalysisContext(context, mappings));
    if (!actualTerms.includes(selected.term)) continue;
    matchingTerms += 1;
    const scoreBoost = compiled.boostTerms === 0
      ? 1
      : compiled.boostTerms * selected.selectionScore / compiled.bestTermScore;
    score += termScore(selected.field, selected.term, document, allDocuments, invertedIndex) * selected.fieldBoost * scoreBoost;
  }
  if (matchingTerms < compiled.minimumShouldMatch) return { matched: false, score: 0 };
  return { matched: true, score: score * compiled.boost };
}

const functionScoreNames = ["weight", "script_score", "random_score", "field_value_factor", "gauss", "exp", "linear"] as const;
type FunctionScoreName = typeof functionScoreNames[number];

interface FunctionScoreEntry {
  name: FunctionScoreName;
  definition: unknown;
  filter: unknown;
  weight: number;
}

const functionScoreTopLevelNames = new Set([
  "query", "functions", "score_mode", "boost_mode", "max_boost", "min_score", "boost", "_name", ...functionScoreNames,
]);

function javaStringHash(value: string): number {
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
  return hash;
}

function javaLongHash(value: number): number {
  const integer = BigInt(Math.trunc(value));
  return Number(BigInt.asIntN(32, integer ^ (integer >> 32n)));
}

function mixScoreHash(value: number): number {
  let hash = value | 0;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function scoreTimeValue(value: unknown, defaultMilliseconds: number): number {
  if (typeof value === "number" && Number.isFinite(value)) return value * defaultMilliseconds;
  const text = String(value ?? "").trim();
  const match = /^(-?\d+(?:\.\d+)?)(nanos?|micros?|us|μs|ms|s|sec|seconds?|m|min|minutes?|h|hours?|d|days?|w|weeks?)?$/i.exec(text);
  if (!match) throw badRequest(`invalid time value [${text}]`);
  const amount = Number(match[1]);
  const unit = (match[2] ?? "").toLowerCase();
  const multiplier = unit.startsWith("nano") ? 0.000001
    : unit.startsWith("micro") || unit === "us" || unit === "μs" ? 0.001
      : unit === "ms" ? 1
        : unit === "s" || unit.startsWith("sec") ? 1_000
          : unit === "m" || unit.startsWith("min") ? 60_000
            : unit === "h" || unit.startsWith("hour") ? 3_600_000
              : unit === "w" || unit.startsWith("week") ? 604_800_000
                : unit === "d" || unit.startsWith("day") ? 86_400_000
                  : defaultMilliseconds;
  return amount * multiplier;
}

function scoreDateValue(value: unknown, now: number): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestamp = /^-?\d+(?:\.\d+)?$/.test(value) ? Number(value) : parseDateMathOrigin(value, now);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function functionScoreEntries(options: Record<string, unknown>): FunctionScoreEntry[] {
  if (options.functions !== undefined) {
    if (!Array.isArray(options.functions)) throw badRequest("function_score [functions] must be an array");
    const directFunction = functionScoreNames.find((name) => name !== "weight" && Object.hasOwn(options, name));
    if (directFunction || options.weight !== undefined) throw badRequest("function_score cannot combine [functions] with a top-level score function");
    return options.functions.map((rawFunction) => {
      const definition = asObject(rawFunction);
      if (!definition) throw badRequest("function_score function entries must be objects");
      if (definition.filter !== undefined && !asObject(definition.filter)) throw badRequest("function_score function [filter] must be a query object");
      const allowed = new Set(["filter", "weight", "_name", ...functionScoreNames]);
      const unsupported = Object.keys(definition).find((name) => !allowed.has(name));
      if (unsupported) throw badRequest(`function_score function entry does not support [${unsupported}]`);
      const names = functionScoreNames.filter((name) => name !== "weight" && Object.hasOwn(definition, name));
      if (names.length > 1) throw badRequest("function_score function entry must contain only one score function");
      if (names.length === 0 && definition.weight === undefined) throw badRequest("function_score function entry is missing a score function");
      const weight = Number(definition.weight ?? 1);
      if (!Number.isFinite(weight) || weight < 0) throw badRequest("function_score [weight] must be a non-negative number");
      return {
        name: names[0] ?? "weight",
        definition: names.length === 0 ? 1 : definition[names[0]!],
        filter: definition.filter ?? { match_all: {} },
        weight,
      };
    });
  }

  const names = functionScoreNames.filter((name) => name !== "weight" && Object.hasOwn(options, name));
  if (names.length > 1 || names.length > 0 && options.weight !== undefined) {
    throw badRequest("function_score must contain only one top-level score function");
  }
  if (names.length === 0 && options.weight === undefined) return [];
  const weight = Number(names.length === 0 ? options.weight : asObject(options[names[0]!])?.weight ?? 1);
  if (!Number.isFinite(weight) || weight < 0) throw badRequest("function_score [weight] must be a non-negative number");
  return [{
    name: names[0] ?? "weight",
    definition: names.length === 0 ? 1 : options[names[0]!],
    filter: { match_all: {} },
    weight,
  }];
}

function functionScoreValue(
  entry: FunctionScoreEntry,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  queryScore: number,
): number {
  if (entry.name === "weight") return Number(entry.definition);
  const options = asObject(entry.definition) ?? {};
  if (entry.name === "script_score") {
    const unsupported = Object.keys(options).find((name) => name !== "script");
    if (unsupported) throw badRequest(`function_score script_score does not support [${unsupported}]`);
    if (options.script === undefined) throw badRequest("function_score [script_score] requires a [script]");
    return Number(runQueryScript(options.script, "score", document, context, queryScore));
  }
  if (entry.name === "field_value_factor") {
    const fieldOptions = asObject(entry.definition) ?? {};
    const unsupported = Object.keys(fieldOptions).find((name) => !["field", "factor", "modifier", "missing"].includes(name));
    if (unsupported) throw badRequest(`field_value_factor does not support [${unsupported}]`);
    if (typeof fieldOptions.field !== "string" || fieldOptions.field.length === 0) throw badRequest("field_value_factor requires a [field]");
    const field = fieldOptions.field;
    const mapping = fieldMapping(mappings, field);
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
    if (mapping && !numericTypes.has(String(mapping.type))) throw badRequest(`field_value_factor field [${field}] must be numeric`);
    if (!mapping && fieldOptions.missing === undefined) throw badRequest(`field_value_factor field [${field}] is not mapped and no [missing] value was provided`);
    const values = flatten(fieldValue(document.source, sourceFieldPath(mappings, field)))
      .filter((value) => value !== undefined && value !== null)
      .map(Number)
      .filter(Number.isFinite)
      .sort((left, right) => left - right);
    const rawValue = values[0] ?? (fieldOptions.missing === undefined ? undefined : Number(fieldOptions.missing));
    if (rawValue === undefined || !Number.isFinite(rawValue)) throw badRequest(`field_value_factor field [${field}] has no value`);
    const value = rawValue * Number(fieldOptions.factor ?? 1);
    const modifiers: Record<string, (input: number) => number> = {
      none: (input) => input,
      log: (input) => Math.log10(input),
      log1p: (input) => Math.log10(input + 1),
      log2p: (input) => Math.log10(input + 2),
      ln: (input) => Math.log(input),
      ln1p: (input) => Math.log1p(input),
      ln2p: (input) => Math.log1p(input + 1),
      square: (input) => input ** 2,
      sqrt: (input) => Math.sqrt(input),
      reciprocal: (input) => 1 / input,
    };
    const modifier = String(fieldOptions.modifier ?? "none").toLowerCase();
    const applyModifier = modifiers[modifier];
    if (!applyModifier) throw badRequest(`field_value_factor modifier [${modifier}] is not supported`);
    const score = applyModifier(value);
    if (!Number.isFinite(score) || score < 0) throw badRequest(`field_value_factor produced an invalid score [${score}]`);
    return score;
  }
  if (entry.name === "random_score") {
    const randomOptions = asObject(entry.definition) ?? {};
    const unsupported = Object.keys(randomOptions).find((name) => !["seed", "field"].includes(name));
    if (unsupported) throw badRequest(`random_score does not support [${unsupported}]`);
    if (randomOptions.field !== undefined && (typeof randomOptions.field !== "string" || randomOptions.field.length === 0)) {
      throw badRequest("random_score [field] must be a non-empty string");
    }
    const hasSeed = randomOptions.seed !== undefined;
    if (hasSeed && !(typeof randomOptions.seed === "string" || typeof randomOptions.seed === "number" && Number.isSafeInteger(randomOptions.seed))) {
      throw badRequest("random_score [seed] must be an integer or string");
    }
    const seed = hasSeed
      ? typeof randomOptions.seed === "string" ? javaStringHash(randomOptions.seed) : Number(randomOptions.seed) | 0
      : javaLongHash(context.now ?? Date.now());
    const indexSalt = (javaStringHash(context.indexName ?? "") << 10) | Number(document.shardId ?? 0);
    let valueHash: number;
    if (!hasSeed) {
      const documentPosition = allDocuments.findIndex((candidate) => candidate.id === document.id);
      valueHash = documentPosition >= 0 ? documentPosition : javaStringHash(document.id);
    } else {
      const field = String(randomOptions.field ?? "_seq_no");
      if (field === "_seq_no") valueHash = document.seqNo;
      else {
        const mapping = fieldMapping(mappings, field);
        if (mappings && !mapping) throw badRequest(`random_score field [${field}] is not mapped`);
        const values = flatten(fieldValue(document.source, sourceFieldPath(mappings, field))).filter((value) => value !== undefined && value !== null);
        valueHash = values.length === 0 ? 0 : typeof values[0] === "number" ? Number(values[0]) | 0 : javaStringHash(String(values[0]));
      }
    }
    return (mixScoreHash(valueHash ^ mixScoreHash(seed ^ indexSalt)) >>> 8) / 0x01000000;
  }
  if (entry.name === "gauss" || entry.name === "exp" || entry.name === "linear") {
    const decayOptions = asObject(entry.definition) ?? {};
    const fields = Object.entries(decayOptions).filter(([name]) => name !== "multi_value_mode");
    if (fields.length !== 1) throw badRequest(`${entry.name} requires exactly one mapped field`);
    const [field, rawParameters] = fields[0]!;
    const parameters = asObject(rawParameters);
    if (!parameters) throw badRequest(`${entry.name} field [${field}] parameters must be an object`);
    const unsupported = Object.keys(parameters).find((name) => !["origin", "scale", "offset", "decay"].includes(name));
    if (unsupported) throw badRequest(`${entry.name} does not support parameter [${unsupported}]`);
    const mapping = fieldMapping(mappings, field);
    if (!mapping) throw badRequest(`${entry.name} field [${field}] is not mapped`);
    const mappingType = String(mapping.type);
    const dateField = mappingType === "date" || mappingType === "date_nanos";
    const geoField = mappingType === "geo_point";
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
    if (!dateField && !geoField && !numericTypes.has(mappingType)) throw badRequest(`${entry.name} field [${field}] must be numeric, a date, or a geo point`);
    let scale: number;
    try {
      scale = dateField ? scoreTimeValue(parameters.scale, 86_400_000)
        : geoField ? parseDistanceMeters(parameters.scale)
          : Number(parameters.scale);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} scale is invalid`);
    }
    if (!Number.isFinite(scale) || scale <= 0) throw badRequest(`${entry.name} scale must be greater than zero`);
    const decay = Number(parameters.decay ?? 0.5);
    if (!Number.isFinite(decay) || decay <= 0 || decay >= 1) throw badRequest(`${entry.name} decay must be in the range (0, 1)`);
    const now = context.now ?? Date.now();
    let origin: number | GeoPoint | undefined;
    try {
      origin = geoField
        ? parameters.origin === undefined ? { lat: 0, lon: 0 } : parseGeoPoints(parameters.origin)[0]
        : dateField ? parameters.origin === undefined ? now : scoreDateValue(parameters.origin, now)
          : parameters.origin === undefined ? undefined : Number(parameters.origin);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} origin is invalid`);
    }
    if (origin === undefined || origin === null || typeof origin === "number" && !Number.isFinite(origin)) {
      throw badRequest(`${entry.name} requires a valid [origin]`);
    }
    if (!geoField && typeof origin !== "number") throw badRequest(`${entry.name} requires a numeric or date [origin]`);
    let offset: number;
    try {
      offset = dateField ? scoreTimeValue(parameters.offset ?? "0d", 86_400_000)
        : geoField ? parseDistanceMeters(parameters.offset ?? "0m")
          : Number(parameters.offset ?? 0);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} offset is invalid`);
    }
    if (!Number.isFinite(offset) || offset < 0) throw badRequest(`${entry.name} offset must be non-negative`);
    const rawValue = fieldValue(document.source, sourceFieldPath(mappings, field));
    const distances = geoField
      ? parseGeoPoints(rawValue).flatMap((point) => origin && typeof origin === "object" ? [geoDistanceMeters(origin as GeoPoint, point)] : [])
      : flatten(rawValue).flatMap((value) => {
        const number = dateField ? scoreDateValue(value, now) : typeof value === "number" ? value : Number(value);
        return number !== undefined && Number.isFinite(number) ? [Math.abs(number - Number(origin))] : [];
      });
    if (distances.length === 0) return 0;
    const multiValueMode = String(decayOptions.multi_value_mode ?? "min");
    if (!["min", "max", "avg", "sum"].includes(multiValueMode)) throw badRequest(`unsupported multi_value_mode [${multiValueMode}]`);
    const adjusted = distances.map((distance) => Math.max(0, distance - offset));
    const distance = multiValueMode === "min" ? Math.min(...adjusted)
      : multiValueMode === "max" ? Math.max(...adjusted)
        : multiValueMode === "sum" ? adjusted.reduce((sum, value) => sum + value, 0)
          : adjusted.reduce((sum, value) => sum + value, 0) / adjusted.length;
    const score = entry.name === "gauss" ? Math.exp(Math.log(decay) * (distance / scale) ** 2)
      : entry.name === "exp" ? Math.exp(Math.log(decay) * distance / scale)
        : Math.max(0, 1 - distance * (1 - decay) / scale);
    if (!Number.isFinite(score) || score < 0) throw badRequest(`${entry.name} produced an invalid score [${score}]`);
    return score;
  }
  throw badRequest(`function_score function [${entry.name}] is not supported`);
}

function functionScoreClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const unsupported = Object.keys(options).find((name) => !functionScoreTopLevelNames.has(name));
  if (unsupported) throw badRequest(`function_score does not support [${unsupported}]`);
  const scoreMode = String(options.score_mode ?? "multiply");
  const boostMode = String(options.boost_mode ?? "multiply");
  if (!["multiply", "sum", "avg", "first", "max", "min"].includes(scoreMode)) throw badRequest(`function_score score_mode [${scoreMode}] is not supported`);
  if (!["multiply", "replace", "sum", "avg", "max", "min"].includes(boostMode)) throw badRequest(`function_score boost_mode [${boostMode}] is not supported`);
  const maxBoost = Number(options.max_boost ?? Number.MAX_VALUE);
  if (!Number.isFinite(maxBoost) || maxBoost < 0) throw badRequest("function_score [max_boost] must be a non-negative number");
  const minScore = options.min_score === undefined ? undefined : Number(options.min_score);
  if (minScore !== undefined && !Number.isFinite(minScore)) throw badRequest("function_score [min_score] must be a finite number");
  const entries = functionScoreEntries(options);
  const query = options.query ?? { match_all: {} };
  if (!asObject(query)) throw badRequest("function_score [query] must be a query object");
  const queryResult = matchClause(query, document, allDocuments, invertedIndex, mappings, context);
  if (!queryResult.matched) return { matched: false, score: 0 };
  const matches: Array<{ score: number; weight: number }> = [];
  for (const entry of entries) {
    if (!matchClause(entry.filter, document, allDocuments, invertedIndex, mappings, context).matched) continue;
    const score = functionScoreValue(entry, document, allDocuments, mappings, context, queryResult.score) * entry.weight;
    if (!Number.isFinite(score) || score < 0) throw badRequest(`function_score function [${entry.name}] returned an invalid score [${score}]`);
    matches.push({ score, weight: entry.weight });
  }
  let functionScore = 1;
  if (matches.length > 0) {
    const scores = matches.map(({ score }) => score);
    if (scoreMode === "multiply") functionScore = scores.reduce((total, score) => total * score, 1);
    else if (scoreMode === "sum") functionScore = scores.reduce((total, score) => total + score, 0);
    else if (scoreMode === "avg") {
      const weight = matches.reduce((total, entry) => total + entry.weight, 0);
      if (weight !== 0) functionScore = scores.reduce((total, score) => total + score, 0) / weight;
    } else if (scoreMode === "first") functionScore = scores[0]!;
    else if (scoreMode === "max") functionScore = Math.max(...scores);
    else if (scoreMode === "min") functionScore = Math.min(...scores);
  }
  const cappedScore = Math.min(functionScore, maxBoost);
  const combinedScore = boostMode === "multiply" ? queryResult.score * cappedScore
    : boostMode === "replace" ? cappedScore
      : boostMode === "sum" ? queryResult.score + cappedScore
        : boostMode === "avg" ? (queryResult.score + cappedScore) / 2
          : boostMode === "max" ? Math.max(queryResult.score, cappedScore)
            : Math.min(queryResult.score, cappedScore);
  if (!Number.isFinite(combinedScore) || combinedScore < 0) throw badRequest(`function_score returned an invalid score [${combinedScore}]`);
  if (minScore !== undefined && combinedScore < minScore) return { matched: false, score: 0 };
  return {
    matched: true,
    score: combinedScore * Number(options.boost ?? 1),
    ...(queryResult.inner_hits ? { inner_hits: queryResult.inner_hits } : {}),
  };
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
      return { matched: true, score: boostedScore, ...(inner.inner_hits ? { inner_hits: inner.inner_hits } : {}) };
    }
    if (name === "function_score") return functionScoreClause(body, document, allDocuments, invertedIndex, mappings, context);
    if (name === "has_child" || name === "has_parent" || name === "parent_id") {
      return evaluateParentJoinQuery(
        name,
        body,
        document,
        allDocuments,
        mappings,
        (innerQuery, relatedDocument) => matchClause(innerQuery, relatedDocument, allDocuments, invertedIndex, mappings, context),
        (defaultName, definition, matches) => renderInnerHits(defaultName, definition, matches.map(({ document: related, score, inner_hits }) => ({
          index: context.indexName ?? "",
          shardId: Number(related.shardId ?? 0),
          document: related,
          querySource: related.source,
          source: related.source,
          score,
          ...(inner_hits ? { inner_hits } : {}),
        })), asObject(body)?.query, mappings, context.settings).result,
      );
    }
    if (name === "intervals") {
      const score = intervalsQueryScore(
        body,
        document,
        mappings,
        context,
        (field, term) => termScore(field, term, document, allDocuments, invertedIndex),
        (rawScript, interval) => {
          const script = typeof rawScript === "string" ? { source: rawScript } : asObject(rawScript);
          if (!script) throw badRequest("interval filter [script] must be a Painless script");
          const stored = typeof script.id === "string" ? context.storedScripts?.get(script.id) : undefined;
          const source = typeof script.source === "string" ? script.source : typeof stored?.source === "string" ? stored.source : undefined;
          if (!source) throw badRequest("interval filter [script] requires a source or stored script ID");
          const rewritten = source.replace(/(?<![\w.])interval\.(start|end|gaps)\b/g, "params.interval.$1");
          const result = runQueryScript({ ...script, source: rewritten }, "filter", document, context, 1, { interval });
          if (typeof result !== "boolean") throw badRequest(`interval filter [script] must return a boolean, found [${typeof result}]`);
          return result;
        },
      );
      return score === undefined ? { matched: false, score: 0 } : { matched: true, score };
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
      return {
        matched: organic.matched,
        score: organic.score * Number(options.boost ?? 1),
        ...(organic.inner_hits ? { inner_hits: organic.inner_hits } : {}),
      };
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
    if (name === "distance_feature") return distanceFeatureClause(body, document, mappings, context);
    if (name === "rank_feature") {
      const indexDocuments = context.indexName ? context.documentsByIndex?.get(context.indexName) : undefined;
      return rankFeatureClause(body, document, indexDocuments ?? allDocuments, mappings);
    }
    if (name === "more_like_this") return moreLikeThisClause(body, document, allDocuments, invertedIndex, mappings, context);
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
        if (name === "term" && mapping?.type === "rank_features") {
          if (typeof wanted !== "string") return { matched: false, score: 0 };
          const features = asObject(fieldValue(document.source, sourceField));
          const featureValue = features?.[wanted];
          if (typeof featureValue !== "number" || !Number.isFinite(featureValue) || featureValue <= 0) {
            return { matched: false, score: 0 };
          }
          score += quantizeRankFeatureValue(featureValue) * Number(options?.boost ?? 1);
          continue;
        }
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
          const matchedTokens = queryTokens.filter((token) => {
            const distance = name === "match" && options?.fuzziness !== undefined ? fuzzyDistance(options.fuzziness, token) : 0;
            if (distance === 0) return actualTokens.includes(token);
            const prefixLength = Math.max(0, Math.floor(Number(options?.prefix_length ?? 0)));
            return actualTokens.some((actual) => actual.slice(0, prefixLength) === token.slice(0, prefixLength)
              && editDistance(actual, token, distance) <= distance);
          });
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
        const expression = compileSafeRegex(`^(?:${pattern})$`, flags, "regexp query");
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
          if (Object.hasOwn(options, bound) && !accepts(compareMappedValues(actual, options[bound], mapping, context.now))) return { matched: false, score: 0 };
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
      const innerHits = mergeInnerHits(...results.map((result) => result.inner_hits));
      return {
        matched: true,
        score: (best + tieBreaker * (total - best)) * Number(options.boost ?? 1),
        ...(innerHits ? { inner_hits: innerHits } : {}),
      };
    }
    if (name === "boosting") {
      const options = asObject(body) ?? {};
      const positive = matchClause(options.positive, document, allDocuments, invertedIndex, mappings, context);
      if (!positive.matched) return { matched: false, score: 0 };
      const negativeBoost = Number(options.negative_boost);
      if (!Number.isFinite(negativeBoost) || negativeBoost < 0 || negativeBoost > 1) throw badRequest("boosting negative_boost must be between 0 and 1");
      const negative = matchClause(options.negative, document, allDocuments, invertedIndex, mappings, context);
      const score = positive.score * (negative.matched ? negativeBoost : 1) * Number(options.boost ?? 1);
      return { matched: true, score, ...(positive.inner_hits ? { inner_hits: positive.inner_hits } : {}) };
    }
    if (name === "nested") return nestedClause(body, document, allDocuments, mappings, context);
    if (name === "bool") {
      const bool = asObject(body) ?? {};
      const must = toClauses(bool.must);
      const filter = toClauses(bool.filter);
      const should = toClauses(bool.should);
      const mustNot = toClauses(bool.must_not);
      let score = 0;
      const innerHitSets: Array<Record<string, SearchInnerHits> | undefined> = [];
      for (const clause of [...must, ...filter]) {
        const result = matchClause(clause, document, allDocuments, invertedIndex, mappings, context);
        if (!result.matched) return { matched: false, score: 0 };
        if (must.includes(clause)) score += result.score;
        innerHitSets.push(result.inner_hits);
      }
      if (mustNot.some((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context).matched)) return { matched: false, score: 0 };
      const shouldMatches = should.map((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context)).filter((result) => result.matched);
      innerHitSets.push(...shouldMatches.map((result) => result.inner_hits));
      const defaultMinimum = must.length + filter.length > 0 ? 0 : should.length > 0 ? 1 : 0;
      const minimum = minimumShouldMatch(should.length, bool.minimum_should_match, defaultMinimum,
        must.length + filter.length === 0 && should.length > 0 ? 1 : 0);
      if (shouldMatches.length < minimum) return { matched: false, score: 0 };
      score += shouldMatches.reduce((sum, result) => sum + result.score, 0);
      const innerHits = mergeInnerHits(...innerHitSets);
      return { matched: true, score: score || 1, ...(innerHits ? { inner_hits: innerHits } : {}) };
    }
    if (name === "constant_score") {
      const constant = asObject(body) ?? {};
      const result = matchClause(constant.filter, document, allDocuments, invertedIndex, mappings, context);
      return {
        matched: result.matched,
        score: Number(constant.boost ?? 1),
        ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
      };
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
      if (options?.fuzziness !== undefined) return undefined;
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
      if (Object.values(bounds).some((value) => typeof value === "string" && (value.startsWith("now") || value.includes("||")))) return undefined;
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
    // Candidate sets may be supersets, so exclusions are evaluated per document.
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

function formattedDateFieldValue(value: unknown, format: string): unknown {
  let timestamp: number;
  if (value instanceof Date) timestamp = value.getTime();
  else if (typeof value === "number") timestamp = value;
  else if (typeof value === "string") {
    timestamp = /^-?\d+(?:\.\d+)?$/.test(value) ? Number(value) : Date.parse(value);
  } else return value;
  if (!Number.isFinite(timestamp)) return value;
  return formatJavaDate(new Date(timestamp), format, "Search API");
}

function fieldsForHit(
  source: DocumentSource,
  fieldsSelector: unknown,
  docValueSelector: unknown,
  mappings?: Record<string, unknown>,
): Record<string, unknown[]> | undefined {
  const selectors = [...requestedFields(fieldsSelector), ...requestedFields(docValueSelector)];
  if (selectors.length === 0) return undefined;
  const available = new Set([...sourceFieldNames(source), ...mappedFieldNames(mappings)]);
  const result: Record<string, unknown[]> = {};
  for (const selector of selectors) {
    const matchedFields = [...available].filter((field) => globMatches(selector.field, field));
    for (const field of matchedFields) {
      const value = fieldValue(source, sourceFieldPath(mappings, field));
      if (value === undefined) continue;
      const mapping = fieldMapping(mappings, field);
      if (mapping?.type === "dense_vector") {
        const vector = numericVector(value, String(mapping.element_type ?? "float"));
        if (!vector) continue;
        result[field] = [selector.format === "binary" ? vectorBinaryValue(vector, String(mapping.element_type ?? "float")) : structuredClone(vector)];
      } else {
        const values = flatten(value).filter((entry) => entry !== undefined && entry !== null);
        result[field] = values.map((entry) => mapping && (mapping.type === "date" || mapping.type === "date_nanos") && selector.format
          ? formattedDateFieldValue(entry, selector.format)
          : structuredClone(entry));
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

function renderInnerHits(
  defaultName: string,
  rawDefinition: unknown,
  candidates: InnerHitCandidate[],
  query: unknown,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
): { name: string; result: SearchInnerHits } {
  const definition = asObject(rawDefinition);
  if (!definition) throw badRequest("[inner_hits] must be an object");
  const supported = new Set([
    "name", "ignore_unmapped", "from", "size", "sort", "_source", "fields", "docvalue_fields",
    "highlight", "version", "seq_no_primary_term", "track_scores",
  ]);
  const unsupported = Object.keys(definition).find((key) => !supported.has(key));
  if (unsupported) throw badRequest(`[inner_hits] does not support [${unsupported}] yet`);
  if (definition.name !== undefined && (typeof definition.name !== "string" || definition.name.length === 0)) {
    throw badRequest("[inner_hits] [name] must be a non-empty string");
  }
  for (const key of ["ignore_unmapped", "version", "seq_no_primary_term", "track_scores"] as const) {
    if (definition[key] !== undefined && typeof definition[key] !== "boolean") {
      throw badRequest(`[inner_hits] [${key}] must be a boolean`);
    }
  }
  const from = definition.from === undefined ? 0 : Number(definition.from);
  const size = definition.size === undefined ? 3 : Number(definition.size);
  if (!Number.isSafeInteger(from) || from < 0) throw badRequest("[inner_hits] [from] must be a non-negative integer");
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest("[inner_hits] [size] must be a non-negative integer");
  const configuredWindow = settings ? searchIndexSetting(settings, "index.max_inner_result_window") : undefined;
  const maxWindow = configuredWindow === undefined ? 100 : Number(configuredWindow);
  if (!Number.isSafeInteger(maxWindow) || maxWindow < 1) {
    throw badRequest("index setting [index.max_inner_result_window] must be a positive integer");
  }
  if (from + size > maxWindow) {
    throw badRequest(`[inner_hits] from + size must be less than or equal to [${maxWindow}] but was [${from + size}]`);
  }
  if (definition.sort !== undefined
    && typeof definition.sort !== "string"
    && !Array.isArray(definition.sort)
    && !asObject(definition.sort)) {
    throw badRequest("[inner_hits] [sort] must be a string, object, or array");
  }
  const sorting = normalizeSort(definition.sort);
  if (sorting.length === 0) sorting.push({ field: "_score", order: "desc" });
  const sorted = candidates.map((candidate, ordinal) => {
    const searchCandidate: Candidate = {
      index: candidate.index,
      shardId: candidate.shardId,
      document: candidate.document,
      runtimeSource: candidate.querySource,
      score: candidate.score,
      sortValues: sorting.map((entry) => sortValue(entry, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        runtimeSource: candidate.querySource,
        score: candidate.score,
        sortValues: [],
      }, undefined, mappings)),
    };
    return { candidate, searchCandidate, ordinal };
  });
  sorted.sort((left, right) => compareSortValues(left.searchCandidate.sortValues, right.searchCandidate.sortValues, sorting)
    || left.ordinal - right.ordinal);
  const selected = sorted.slice(from, from + size);
  const hits: SearchHit[] = selected.map(({ candidate, searchCandidate }) => {
    const hit: SearchHit = {
      _index: candidate.index,
      _id: candidate.document.id,
      _score: candidate.score,
    };
    if (candidate.nested) hit._nested = candidate.nested;
    else if (candidate.document.routing !== undefined) hit._routing = candidate.document.routing;
    const source = sourceForHit(candidate.source, definition._source === undefined ? true : definition._source as SearchRequest["_source"], mappings);
    if (source !== undefined) hit._source = source;
    const fields = fieldsForHit(candidate.querySource, definition.fields, definition.docvalue_fields, mappings);
    if (fields) hit.fields = fields;
    const highlight = highlightForHit(candidate.querySource, query, definition.highlight);
    if (highlight) hit.highlight = highlight;
    if (definition.version === true) hit._version = candidate.document.version;
    if (definition.seq_no_primary_term === true) {
      hit._seq_no = candidate.document.seqNo;
      hit._primary_term = candidate.document.primaryTerm;
    }
    if (definition.sort !== undefined) hit.sort = searchCandidate.sortValues;
    if (candidate.inner_hits) hit.inner_hits = candidate.inner_hits;
    return hit;
  });
  return {
    name: String(definition.name ?? defaultName),
    result: {
      hits: {
        total: { value: candidates.length, relation: "eq" },
        max_score: candidates.length > 0 ? maximumNumber(candidates.map(({ score }) => score)) : null,
        hits,
      },
    },
  };
}

interface SearchSortField {
  field: string;
  order: "asc" | "desc";
  missing?: unknown;
  mode?: string;
}

function normalizeSort(sort: unknown): SearchSortField[] {
  const entries = Array.isArray(sort) ? sort : sort === undefined ? [] : [sort];
  return entries.flatMap((entry) => {
    if (typeof entry === "string") return [{ field: entry, order: entry === "_score" ? "desc" as const : "asc" as const }];
    const object = asObject(entry);
    if (!object) return [];
    return Object.entries(object).map(([field, order]) => {
      const options = asObject(order);
      const requestedOrder = options?.order ?? (typeof order === "string" ? order : undefined);
      const fallbackOrder = field === "_score" ? "desc" : "asc";
      const normalizedOrder = requestedOrder === undefined ? fallbackOrder : String(requestedOrder).toLowerCase();
      return {
        field,
        order: normalizedOrder === "asc" ? "asc" as const : "desc" as const,
        ...(options && Object.hasOwn(options, "missing") ? { missing: options.missing } : {}),
        ...(typeof options?.mode === "string" ? { mode: options.mode } : {}),
      };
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

interface NestedAggregationDocumentScope {
  root: StoredDocument;
  path: string;
  identity: NestedSearchHitIdentity;
  source: DocumentSource;
  ancestors: Map<string, StoredDocument>;
  mappings?: Record<string, unknown>;
}

interface AggregationExecutionScope {
  nestedScopes: WeakMap<StoredDocument, NestedAggregationDocumentScope>;
  nestedDocumentsByRoot: WeakMap<StoredDocument, Map<string, StoredDocument>>;
  mappingsByDocument?: WeakMap<object, Record<string, unknown>>;
  indexByDocument?: WeakMap<StoredDocument, string>;
}

function nestedIdentitySegments(identity: NestedSearchHitIdentity | undefined): Array<[string, number]> {
  if (!identity) return [];
  return [[identity.field, identity.offset], ...nestedIdentitySegments(identity._nested)];
}

function nestedIdentityKey(identity: NestedSearchHitIdentity): string {
  return nestedIdentitySegments(identity).map((segment) => JSON.stringify(segment)).join("\u0001");
}

function nestedIdentityHasPrefix(identity: NestedSearchHitIdentity, prefix: NestedSearchHitIdentity): boolean {
  const identitySegments = nestedIdentitySegments(identity);
  const prefixSegments = nestedIdentitySegments(prefix);
  return prefixSegments.length <= identitySegments.length
    && prefixSegments.every(([field, offset], position) => {
      const segment = identitySegments[position];
      return segment !== undefined && segment[0] === field && segment[1] === offset;
    });
}

function nestedAggregationDocument(
  root: StoredDocument,
  path: string,
  candidate: NestedCandidate,
  executionScope: AggregationExecutionScope,
  mappings?: Record<string, unknown>,
): StoredDocument {
  let rootCache = executionScope.nestedDocumentsByRoot.get(root);
  if (!rootCache) {
    rootCache = new Map();
    executionScope.nestedDocumentsByRoot.set(root, rootCache);
  }
  const cacheKey = `${path}\u0000${nestedIdentityKey(candidate.identity)}`;
  const cached = rootCache.get(cacheKey);
  if (cached) return cached;

  const document: StoredDocument = { ...root, source: candidate.querySource };
  rootCache.set(cacheKey, document);
  const scope: NestedAggregationDocumentScope = {
    root,
    path,
    identity: candidate.identity,
    source: candidate.source,
    ancestors: new Map(),
    ...(mappings ? { mappings } : {}),
  };
  executionScope.nestedScopes.set(document, scope);
  if (mappings) executionScope.mappingsByDocument?.set(document, mappings);

  const pathSegments = path.split(".");
  const prefix: string[] = [];
  for (const segment of pathSegments.slice(0, -1)) {
    prefix.push(segment);
    const ancestorPath = prefix.join(".");
    if (fieldMapping(mappings, ancestorPath)?.type !== "nested") continue;
    const ancestorCandidate = nestedCandidates(root, ancestorPath, mappings)
      .find((entry) => nestedIdentityHasPrefix(candidate.identity, entry.identity));
    if (!ancestorCandidate) continue;
    const ancestorDocument = nestedAggregationDocument(root, ancestorPath, ancestorCandidate, executionScope, mappings);
    scope.ancestors.set(ancestorPath, ancestorDocument);
  }
  return document;
}

function aggregationMappingsForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
): Record<string, unknown> | undefined {
  const direct = executionScope.mappingsByDocument?.get(document);
  if (direct) return direct;
  const nestedScope = executionScope.nestedScopes.get(document);
  return nestedScope?.mappings ?? (nestedScope ? executionScope.mappingsByDocument?.get(nestedScope.root) : undefined);
}

function aggregationIndexForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
): string | undefined {
  const direct = executionScope.indexByDocument?.get(document);
  if (direct) return direct;
  const nestedScope = executionScope.nestedScopes.get(document);
  return nestedScope ? executionScope.indexByDocument?.get(nestedScope.root) : undefined;
}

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
  return { count: values.length, min: minimumNumber(values), max: maximumNumber(values), avg: sum / values.length, sum };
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
  includeShardAggregationState = false,
  aggregationScope?: AggregationExecutionScope,
  currentNestedPath: string | null = null,
): Record<string, unknown> {
  const executionScope = aggregationScope ?? {
    nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
    nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
  };
  const results: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    const options = asObject(rawOptions) ?? {};
    const field = String(options.field ?? "");
    const children = asObject(definition.aggs ?? definition.aggregations);
    const withChildren = (
      base: Record<string, unknown>,
      bucketDocs: StoredDocument[],
      childNestedPath: string | null = currentNestedPath,
    ): Record<string, unknown> => ({
      ...base,
      ...(children ? runAggregations(children, bucketDocs, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, childNestedPath) : {}),
    });

    if (type === "nested") {
      const path = typeof options.path === "string" ? options.path : "";
      if (!path) throw badRequest(`[nested] aggregation [${name}] requires a [path]`);
      const unsupported = Object.keys(options).find((key) => key !== "path");
      if (unsupported) throw badRequest(`[nested] aggregation does not support [${unsupported}]`);
      if (currentNestedPath !== null && !path.startsWith(`${currentNestedPath}.`)) {
        throw badRequest(`[nested] aggregation path [${path}] must be below the current nested path [${currentNestedPath}]`);
      }
      const nestedDocumentsForAggregation = new Set<StoredDocument>();
      for (const document of documents) {
        const currentScope = executionScope.nestedScopes.get(document);
        const root = currentScope?.root ?? document;
        const mappings = aggregationMappingsForDocument(root, executionScope);
        if (fieldMapping(mappings, path)?.type !== "nested") continue;
        const candidates = nestedCandidates(root, path, mappings);
        for (const candidate of candidates) {
          if (currentScope && !nestedIdentityHasPrefix(candidate.identity, currentScope.identity)) continue;
          nestedDocumentsForAggregation.add(nestedAggregationDocument(root, path, candidate, executionScope, mappings));
        }
      }
      results[name] = withChildren({ doc_count: nestedDocumentsForAggregation.size }, [...nestedDocumentsForAggregation], path);
      continue;
    }

    if (type === "reverse_nested") {
      const unsupported = Object.keys(options).find((key) => key !== "path");
      if (unsupported) throw badRequest(`[reverse_nested] aggregation does not support [${unsupported}]`);
      if (currentNestedPath === null) throw badRequest(`[reverse_nested] aggregation [${name}] must be defined inside a [nested] aggregation`);
      if (options.path !== undefined && typeof options.path !== "string") {
        throw badRequest(`[reverse_nested] aggregation [${name}] [path] must be a string`);
      }
      const targetPath = options.path === undefined ? null : options.path;
      if (targetPath === "") throw badRequest(`[reverse_nested] aggregation [${name}] [path] must be a non-empty string`);
      if (targetPath !== null && !currentNestedPath.startsWith(`${targetPath}.`)) {
        throw badRequest(`[reverse_nested] path [${targetPath}] must be an ancestor nested path of [${currentNestedPath}]`);
      }
      if (targetPath !== null) {
        const nestedMappings = allDocuments.map((document) => aggregationMappingsForDocument(document, executionScope))
          .filter((mappings): mappings is Record<string, unknown> => fieldMapping(mappings, currentNestedPath)?.type === "nested");
        if (nestedMappings.some((mappings) => fieldMapping(mappings, targetPath)?.type !== "nested")) {
          throw badRequest(`[reverse_nested] path [${targetPath}] is not a nested ancestor of [${currentNestedPath}]`);
        }
      }
      const parentDocuments = new Set<StoredDocument>();
      for (const document of documents) {
        const nestedScope = executionScope.nestedScopes.get(document);
        if (!nestedScope) continue;
        const parent = targetPath === null ? nestedScope.root : nestedScope.ancestors.get(targetPath);
        if (parent) parentDocuments.add(parent);
      }
      results[name] = withChildren({ doc_count: parentDocuments.size }, [...parentDocuments], targetPath);
      continue;
    }

    if (type === "children") {
      const unsupported = Object.keys(options).find((key) => key !== "type");
      if (unsupported) throw badRequest(`[children] aggregation does not support [${unsupported}]`);
      const childType = typeof options.type === "string" ? options.type : "";
      if (!childType) throw badRequest(`[children] aggregation [${name}] requires a [type]`);
      const childDocuments = new Set<StoredDocument>();
      for (const parent of documents) {
        const mappings = aggregationMappingsForDocument(parent, executionScope);
        const childrenForParent = parentJoinChildrenForAggregation(
          childType,
          [parent],
          allDocuments,
          mappings,
          (left, right) => {
            const leftIndex = aggregationIndexForDocument(left, executionScope);
            const rightIndex = aggregationIndexForDocument(right, executionScope);
            return leftIndex === undefined || rightIndex === undefined || leftIndex === rightIndex;
          },
        );
        childrenForParent.forEach((child) => childDocuments.add(child));
      }
      results[name] = withChildren({ doc_count: childDocuments.size }, [...childDocuments]);
      continue;
    }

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
      const minimum = includeShardAggregationState ? 0 : Number(options.min_doc_count ?? 1);
      const orderObject = asObject(options.order) ?? { _count: "desc" };
      const [orderField, orderValue] = Object.entries(orderObject)[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      const aggregateForSort = Boolean(children) && orderField !== "_key" && orderField !== "_count";
      const ordered = [...buckets.values()]
        .filter((bucket) => bucket.documents.length >= minimum)
        .map((bucket) => ({
          ...bucket,
          childAggregations: aggregateForSort ? runAggregations(children!, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath) : undefined,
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
      const selected = includeShardAggregationState ? ordered : ordered.slice(0, size);
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: includeShardAggregationState ? 0 : ordered.slice(size).reduce((sum, bucket) => sum + bucket.documents.length, 0),
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
          ...(bucket.childAggregations ?? (children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath) : {})),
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
      else if (type === "avg") results[name] = {
        value: stats.avg,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { sum: stats.sum, count: values.length } } : {}),
      };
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
          ...(includeShardAggregationState ? {
            __internal_shard_aggregation_state: {
              sum: stats.sum,
              count: values.length,
              sum_of_squares: values.reduce((sum, value) => sum + value * value, 0),
              squared_deviation_sum: values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0),
            },
          } : {}),
        };
      }
      continue;
    }
    if (type === "cardinality") {
      const values = uniqueValues(valuesForField(documents, field, resolveFieldValue).filter((value) => value !== undefined && value !== null));
      results[name] = {
        value: values.length,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { values } } : {}),
      };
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
      results[name] = {
        values: percentileValues,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { values } } : {}),
      };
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
      const selected = includeShardAggregationState ? remaining : remaining.slice(0, size);
      results[name] = {
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
      ...(children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath) : {}),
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
      const minKey = buckets.size ? minimumNumber(buckets.keys()) : undefined;
      const maxKey = buckets.size ? maximumNumber(buckets.keys()) : undefined;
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
      const selected = documents.filter((document) => matchesStoredQuery(document, rawOptions, documents, undefined, context));
      results[name] = withChildren({ doc_count: selected.length }, selected);
      continue;
    }
    if (type === "filters") {
      const filters = asObject(options.filters) ?? {};
      const buckets = Object.fromEntries(Object.entries(filters).map(([key, filter]) => {
        const selected = documents.filter((document) => matchesStoredQuery(document, filter, documents, undefined, context));
        return [key, withChildren({ doc_count: selected.length }, selected)];
      }));
      if (options.other_bucket === true) {
        const matched = new Set(Object.values(filters).flatMap((filter) => documents.filter((document) => matchesStoredQuery(document, filter, documents, undefined, context))));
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
          hits: documents.slice(0, size).map((document) => {
            const nestedScope = executionScope.nestedScopes.get(document);
            const mappings = aggregationMappingsForDocument(document, executionScope);
            const hit: Record<string, unknown> = { _id: document.id, _score: null };
            const indexName = aggregationIndexForDocument(document, executionScope);
            if (indexName) hit._index = indexName;
            if (nestedScope) hit._nested = nestedScope.identity;
            const source = sourceForHit(
              nestedScope?.source ?? document.source,
              options._source === undefined ? true : options._source as SearchRequest["_source"],
              mappings,
            );
            if (source !== undefined) hit._source = source;
            if (options.version === true) hit._version = document.version;
            if (options.seq_no_primary_term === true) {
              hit._seq_no = document.seqNo;
              hit._primary_term = document.primaryTerm;
            }
            return hit;
          }),
        },
      };
      continue;
    }
  }
  return results;
}

const internalShardAggregationStateKey = "__internal_shard_aggregation_state";

function aggregationDefinition(
  rawDefinition: unknown,
): { type: string; options: Record<string, unknown>; children?: Record<string, unknown> } | undefined {
  const definition = asObject(rawDefinition);
  if (!definition) return undefined;
  const types = Object.entries(definition).filter(([key]) => !["aggs", "aggregations", "meta"].includes(key));
  if (types.length !== 1) return undefined;
  const [type, rawOptions] = types[0]!;
  const children = asObject(definition.aggs ?? definition.aggregations);
  return { type, options: asObject(rawOptions) ?? {}, ...(children ? { children } : {}) };
}

export function supportsAggregationShardReduction(definitions: Record<string, unknown>): boolean {
  const supportedTypes = new Set([
    "terms", "value_count", "sum", "avg", "min", "max", "stats", "extended_stats", "cardinality",
    "percentiles", "range", "date_range", "composite", "histogram", "date_histogram", "filter", "filters",
    "global", "missing", "top_hits", "nested", "reverse_nested", "children",
  ]);
  for (const rawDefinition of Object.values(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed || !supportedTypes.has(parsed.type)) return false;
    if (parsed.children && !supportsAggregationShardReduction(parsed.children)) return false;
    if (parsed.type === "composite") {
      const sources = Array.isArray(parsed.options.sources) ? parsed.options.sources : [];
      for (const rawSource of sources) {
        const source = asObject(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition ?? {})[0] ?? [];
        if (!sourceName || !["terms", "histogram", "date_histogram", "range"].includes(String(sourceType))
          || !asObject(rawSourceOptions)) return false;
      }
    }
    if (parsed.type === "nested" && (typeof parsed.options.path !== "string" || parsed.options.path.length === 0)) return false;
    if (parsed.type === "reverse_nested" && parsed.options.path !== undefined && typeof parsed.options.path !== "string") return false;
    if (parsed.type === "children" && (typeof parsed.options.type !== "string" || parsed.options.type.length === 0)) return false;
  }
  return true;
}

function aggregationRows(partialAggregations: Record<string, unknown>[], name: string): Record<string, unknown>[] {
  return partialAggregations.flatMap((aggregation) => {
    const value = asObject(aggregation[name]);
    return value ? [value] : [];
  });
}

function finiteNumber(value: unknown, fallback = 0): number {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function aggregationBucketRows(value: unknown): Record<string, unknown>[] {
  const buckets = asObject(value)?.buckets;
  if (Array.isArray(buckets)) return buckets.map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined);
  const keyed = asObject(buckets);
  return keyed ? Object.values(keyed).map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined) : [];
}

function mergeAggregationBucketRows(
  bucketLists: Record<string, unknown>[][],
  children: Record<string, unknown> | undefined,
  bucketKey: (bucket: Record<string, unknown>) => string,
): Record<string, unknown>[] {
  const grouped = new Map<string, Record<string, unknown>[]>();
  for (const buckets of bucketLists) {
    for (const bucket of buckets) {
      const key = bucketKey(bucket);
      const rows = grouped.get(key) ?? [];
      rows.push(bucket);
      grouped.set(key, rows);
    }
  }
  return [...grouped.values()].map((rows) => ({
    ...rows[0],
    doc_count: rows.reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0),
    ...(children ? reduceAggregations(children, rows) : {}),
  }));
}

function mergeAggregationBucketRowsByPosition(
  bucketLists: Record<string, unknown>[][],
  children: Record<string, unknown> | undefined,
): Record<string, unknown>[] {
  const count = Math.max(0, ...bucketLists.map((buckets) => buckets.length));
  return Array.from({ length: count }, (_, position) => bucketLists
    .flatMap((buckets) => buckets[position] ? [buckets[position]!] : []))
    .filter((rows) => rows.length > 0)
    .map((rows) => ({
      ...rows[0],
      doc_count: rows.reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0),
      ...(children ? reduceAggregations(children, rows) : {}),
    }));
}

function percentileValues(values: number[], percents: number[]): Record<string, number | null> {
  return Object.fromEntries(percents.map((percent) => {
    if (values.length === 0) return [String(percent), null];
    const position = Math.max(0, Math.min(values.length - 1, (percent / 100) * (values.length - 1)));
    const lower = Math.floor(position);
    const upper = Math.ceil(position);
    return [String(percent), values[lower]! + (values[upper]! - values[lower]!) * (position - lower)];
  }));
}

export function reduceAggregations(
  definitions: Record<string, unknown>,
  shardAggregations: Array<Record<string, unknown> | undefined>,
): Record<string, unknown> {
  const results: Record<string, unknown> = {};
  const availableAggregations = shardAggregations.filter((aggregation): aggregation is Record<string, unknown> => aggregation !== undefined);
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed) continue;
    const { type, options, children } = parsed;
    const partials = aggregationRows(availableAggregations, name);

    if (type === "value_count") {
      results[name] = { value: partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0) };
      continue;
    }
    if (type === "sum") {
      results[name] = { value: partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0) };
      continue;
    }
    if (type === "avg") {
      const states = partials.map((partial) => asObject(partial[internalShardAggregationStateKey]) ?? {});
      const count = states.reduce((sum, state) => sum + finiteNumber(state.count), 0);
      const total = states.reduce((sum, state) => sum + finiteNumber(state.sum), 0);
      results[name] = { value: count === 0 ? null : total / count };
      continue;
    }
    if (type === "min" || type === "max") {
      const values = partials.flatMap((partial) => partial.value === null || partial.value === undefined ? [] : [Number(partial.value)])
        .filter(Number.isFinite);
      results[name] = { value: values.length === 0 ? null : type === "min" ? minimumNumber(values) : maximumNumber(values) };
      continue;
    }
    if (type === "stats") {
      const count = partials.reduce((sum, partial) => sum + finiteNumber(partial.count), 0);
      const total = partials.reduce((sum, partial) => sum + finiteNumber(partial.sum), 0);
      const minima = partials.flatMap((partial) => partial.min === null || partial.min === undefined ? [] : [Number(partial.min)])
        .filter(Number.isFinite);
      const maxima = partials.flatMap((partial) => partial.max === null || partial.max === undefined ? [] : [Number(partial.max)])
        .filter(Number.isFinite);
      results[name] = {
        count,
        min: minima.length === 0 ? null : minimumNumber(minima),
        max: maxima.length === 0 ? null : maximumNumber(maxima),
        avg: count === 0 ? null : total / count,
        sum: total,
      };
      continue;
    }
    if (type === "extended_stats") {
      const states = partials.map((partial) => ({
        partial,
        state: asObject(partial[internalShardAggregationStateKey]) ?? {},
      }));
      const count = states.reduce((sum, entry) => sum + finiteNumber(entry.state.count, finiteNumber(entry.partial.count)), 0);
      const total = states.reduce((sum, entry) => sum + finiteNumber(entry.state.sum, finiteNumber(entry.partial.sum)), 0);
      const sumOfSquares = states.reduce((sum, entry) => sum + finiteNumber(entry.state.sum_of_squares, finiteNumber(entry.partial.sum_of_squares)), 0);
      const average = count === 0 ? null : total / count;
      const squaredDeviationSum = average === null ? 0 : states.reduce((sum, entry) => {
        const shardCount = finiteNumber(entry.state.count, finiteNumber(entry.partial.count));
        if (shardCount === 0) return sum;
        const shardSum = finiteNumber(entry.state.sum, finiteNumber(entry.partial.sum));
        const shardAverage = shardSum / shardCount;
        const shardDeviation = finiteNumber(entry.state.squared_deviation_sum);
        return sum + shardDeviation + shardCount * (shardAverage - average) ** 2;
      }, 0);
      const variance = count === 0 ? null : Math.max(0, squaredDeviationSum / count);
      const samplingVariance = count > 1 ? Math.max(0, squaredDeviationSum / (count - 1)) : null;
      const standardDeviation = variance === null ? null : Math.sqrt(variance);
      const minima = states.flatMap(({ partial }) => partial.min === null || partial.min === undefined ? [] : [Number(partial.min)])
        .filter(Number.isFinite);
      const maxima = states.flatMap(({ partial }) => partial.max === null || partial.max === undefined ? [] : [Number(partial.max)])
        .filter(Number.isFinite);
      results[name] = {
        count,
        min: minima.length === 0 ? null : minimumNumber(minima),
        max: maxima.length === 0 ? null : maximumNumber(maxima),
        avg: average,
        sum: total,
        sum_of_squares: sumOfSquares,
        variance,
        variance_population: variance,
        variance_sampling: samplingVariance,
        std_deviation: standardDeviation,
        std_deviation_population: standardDeviation,
        std_deviation_sampling: samplingVariance === null ? null : Math.sqrt(samplingVariance),
        std_deviation_bounds: standardDeviation === null || average === null ? null : {
          upper: average + 2 * standardDeviation,
          lower: average - 2 * standardDeviation,
        },
      };
      continue;
    }
    if (type === "cardinality") {
      const values = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return Array.isArray(state?.values) ? state.values : [];
      });
      results[name] = { value: uniqueValues(values).length };
      continue;
    }
    if (type === "percentiles") {
      const values = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return Array.isArray(state?.values) ? state.values.map(Number).filter(Number.isFinite) : [];
      }).sort((left, right) => left - right);
      const percents = Array.isArray(options.percents) ? options.percents.map(Number) : [1, 5, 25, 50, 75, 95, 99];
      results[name] = { values: percentileValues(values, percents) };
      continue;
    }
    if (type === "terms") {
      const buckets = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => JSON.stringify(bucket.key) ?? String(bucket.key));
      const minimum = Number(options.min_doc_count ?? 1);
      const eligible = buckets.filter((bucket) => finiteNumber(bucket.doc_count) >= minimum);
      const orderObject = asObject(options.order) ?? { _count: "desc" };
      const [orderField, orderValue] = Object.entries(orderObject)[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      eligible.sort((left, right) => {
        if (orderField === "_key") return compareValues(left.key, right.key) * direction;
        if (orderField === "_count") return (finiteNumber(left.doc_count) - finiteNumber(right.doc_count)) * direction
          || compareValues(left.key, right.key);
        const leftMetric = asObject(left[orderField]);
        const rightMetric = asObject(right[orderField]);
        if (leftMetric && rightMetric && "value" in leftMetric && "value" in rightMetric) {
          return compareValues(leftMetric.value, rightMetric.value) * direction || compareValues(left.key, right.key);
        }
        return compareValues(left.key, right.key);
      });
      const size = Math.max(0, Math.floor(Number(options.size ?? 10)));
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: eligible.slice(size).reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0),
        buckets: eligible.slice(0, size),
      };
      continue;
    }
    if (type === "range" || type === "date_range") {
      const bucketLists = partials.map(aggregationBucketRows);
      const rows = options.keyed === true
        ? mergeAggregationBucketRows(bucketLists, children, (bucket) => String(bucket.key))
        : mergeAggregationBucketRowsByPosition(bucketLists, children);
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(rows.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets: rows };
      continue;
    }
    if (type === "filters") {
      const bucketsByShard = partials.map((partial) => asObject(partial.buckets) ?? {});
      const bucketNames = [...new Set(bucketsByShard.flatMap((buckets) => Object.keys(buckets)))];
      const buckets = Object.fromEntries(bucketNames.map((bucketName) => {
        const rows = bucketsByShard.flatMap((partialBuckets) => {
          const row = asObject(partialBuckets[bucketName]);
          return row ? [row] : [];
        });
        return [bucketName, {
          doc_count: rows.reduce((sum, row) => sum + finiteNumber(row.doc_count), 0),
          ...(children ? reduceAggregations(children, rows) : {}),
        }];
      }));
      results[name] = { buckets };
      continue;
    }
    if (type === "filter" || type === "global" || type === "missing"
      || type === "nested" || type === "reverse_nested" || type === "children") {
      results[name] = {
        doc_count: partials.reduce((sum, partial) => sum + finiteNumber(partial.doc_count), 0),
        ...(children ? reduceAggregations(children, partials) : {}),
      };
      continue;
    }
    if (type === "histogram" || type === "date_histogram") {
      const rows = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => String(bucket.key));
      if (type === "histogram" && options.min_doc_count === 0 && rows.length > 0) {
        const interval = Number(options.interval);
        if (Number.isFinite(interval) && interval > 0) {
          const offset = Number(options.offset ?? 0);
          const byKey = new Map(rows.map((row) => [Number(row.key), row]));
          const minKey = minimumNumber(byKey.keys());
          const maxKey = maximumNumber(byKey.keys());
          for (let key = minKey; key <= maxKey; key += interval) {
            if (!byKey.has(key)) {
              byKey.set(key, {
                key: Math.floor((key - offset) / interval) * interval + offset,
                doc_count: 0,
                ...(children ? reduceAggregations(children, []) : {}),
              });
            }
          }
          rows.splice(0, rows.length, ...[...byKey.values()].sort((left, right) => Number(left.key) - Number(right.key)));
        }
      }
      results[name] = { buckets: rows };
      continue;
    }
    if (type === "composite") {
      const sourceDefinitions = (Array.isArray(options.sources) ? options.sources : []).flatMap((rawSource) => {
        const source = asObject(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition ?? {})[0] ?? [];
        const sourceOptions = asObject(rawSourceOptions);
        return sourceName && sourceType && sourceOptions ? [{ name: sourceName, options: sourceOptions }] : [];
      });
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const comparison = compareValues(left[source.name], right[source.name]);
          if (comparison !== 0) return String(source.options.order ?? "asc") === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const rows = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => JSON.stringify(bucket.key) ?? String(bucket.key));
      const after = asObject(options.after);
      const remaining = rows.filter((bucket) => !after || compareKeys(asObject(bucket.key) ?? {}, after) > 0)
        .sort((left, right) => compareKeys(asObject(left.key) ?? {}, asObject(right.key) ?? {}));
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 0) throw badRequest("composite aggregation [size] must be a non-negative integer");
      const selected = remaining.slice(0, rawSize);
      results[name] = {
        buckets: selected,
        ...(selected.length > 0 && remaining.length > selected.length ? { after_key: selected.at(-1)!.key } : {}),
      };
      continue;
    }
    if (type === "top_hits") {
      const hitResults = partials.map((partial) => asObject(partial.hits) ?? {});
      const total = hitResults.reduce((sum, hits) => sum + finiteNumber(asObject(hits.total)?.value), 0);
      const allHits = hitResults.flatMap((hits) => Array.isArray(hits.hits) ? hits.hits : []);
      const size = Math.max(0, Math.min(100, Math.floor(Number(options.size ?? 3))));
      const scores = hitResults.flatMap((hits) => typeof hits.max_score === "number" ? [hits.max_score] : []);
      results[name] = {
        hits: {
          total: { value: total, relation: "eq" },
          max_score: scores.length > 0 ? maximumNumber(scores) : null,
          hits: allHits.slice(0, size),
        },
      };
    }
  }
  return results;
}

function sortValue(
  sorting: SearchSortField,
  candidate: Candidate,
  shardDocOrder?: Map<string, number>,
  mappings?: Record<string, unknown>,
): unknown {
  const { field } = sorting;
  if (field === "_score") return candidate.score;
  if (field === "_id") return candidate.document.id;
  if (field === "_doc") return candidate.document.seqNo;
  if (field === "_shard_doc") return shardDocOrder?.get(`${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`) ?? -1;
  const value = fieldValue(candidate.runtimeSource ?? candidate.document.source, sourceFieldPath(mappings, field));
  const values = flatten(value).filter((entry) => entry !== null && entry !== undefined);
  if (values.length === 0) {
    return sorting.missing === undefined || sorting.missing === "_first" || sorting.missing === "_last"
      ? null : sorting.missing;
  }
  const mode = sorting.mode ?? (sorting.order === "asc" ? "min" : "max");
  if (["sum", "avg", "median"].includes(mode)) {
    const numbers = values.map(Number).filter(Number.isFinite).sort((a, b) => a - b);
    if (numbers.length === 0) return null;
    if (mode === "median") {
      const middle = Math.floor(numbers.length / 2);
      return numbers.length % 2 ? numbers[middle] : (numbers[middle - 1]! + numbers[middle]!) / 2;
    }
    const sum = numbers.reduce((total, number) => total + number, 0);
    return mode === "avg" ? sum / numbers.length : sum;
  }
  return values.reduce((best, entry) => (mode === "max" ? compareValues(entry, best) > 0 : compareValues(entry, best) < 0) ? entry : best);
}

function compareSortValues(left: unknown[], right: unknown[], sorting: SearchSortField[]): number {
  for (let position = 0; position < sorting.length; position += 1) {
    const leftMissing = left[position] === undefined || left[position] === null;
    const rightMissing = right[position] === undefined || right[position] === null;
    if (leftMissing !== rightMissing) {
      return (leftMissing ? -1 : 1) * (sorting[position]?.missing === "_first" ? 1 : -1);
    }
    if (leftMissing) continue;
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

type QueryRescoreScoreMode = "avg" | "max" | "min" | "multiply" | "total";

interface QueryRescoreDefinition {
  type: "query";
  windowSize: number;
  query: unknown;
  queryWeight: number;
  rescoreQueryWeight: number;
  scoreMode: QueryRescoreScoreMode;
}

interface ScriptRescoreDefinition {
  type: "script";
  windowSize: number;
  script: unknown;
}

interface LearningToRankQueryFeature {
  featureName: string;
  query: unknown;
  defaultScore: number;
}

interface LearningToRankRescoreDefinition {
  type: "learning_to_rank";
  windowSize: number;
  model: MlTrainedModelRecord;
  params: Record<string, unknown>;
  queryFeatures: LearningToRankQueryFeature[];
}

type RescoreDefinition = QueryRescoreDefinition | ScriptRescoreDefinition | LearningToRankRescoreDefinition;

function ltrModelFeatureNames(model: MlTrainedModelRecord): string[] {
  const definition = asObject(model.config.definition);
  const trainedModel = asObject(definition?.trained_model);
  const modelDefinition = asObject(trainedModel?.tree) ?? asObject(trainedModel?.ensemble);
  return Array.isArray(modelDefinition?.feature_names)
    ? modelDefinition.feature_names.filter((name): name is string => typeof name === "string")
    : [];
}

function resolveLearningToRankModel(
  modelId: string,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): MlTrainedModelRecord {
  const model = trainedModels?.get(modelId)
    ?? [...(trainedModels?.values() ?? [])].find((candidate) => candidate.aliases.includes(modelId));
  if (!model) throw notFound("resource_not_found_exception", `trained model [${modelId}] not found`);
  if (model.deployment?.state !== "started") {
    throw badRequest(`trained model [${model.model_id}] must be deployed before it can be used for learning-to-rank rescore`);
  }
  if (model.config.model_type !== "tree_ensemble") {
    throw badRequest(`trained model deployment runtime [${String(model.config.model_type ?? "unknown")}] is not available in this TypeScript server`);
  }
  const modelDefinition = asObject(asObject(model.config.definition)?.trained_model);
  const tree = asObject(modelDefinition?.tree) ?? asObject(modelDefinition?.ensemble);
  const targetType = tree?.target_type ?? modelDefinition?.target_type ?? "regression";
  if (targetType !== "regression") {
    throw badRequest(`learning-to-rank rescore requires a regression model but [${model.model_id}] has target type [${String(targetType)}]`);
  }
  const inferenceConfig = asObject(model.config.inference_config);
  const learningToRankConfig = asObject(inferenceConfig?.learning_to_rank);
  if (!learningToRankConfig) {
    throw badRequest(`trained model [${model.model_id}] must use [learning_to_rank] inference config for rescore`);
  }
  return model;
}

function mergeLtrDefaults(defaults: Record<string, unknown>, params: Record<string, unknown>): Record<string, unknown> {
  const merged: Record<string, unknown> = { ...defaults };
  for (const [key, value] of Object.entries(params)) {
    const defaultValue = asObject(defaults[key]);
    const paramValue = asObject(value);
    merged[key] = defaultValue && paramValue ? mergeLtrDefaults(defaultValue, paramValue) : value;
  }
  return merged;
}

function templateParameterValue(params: Record<string, unknown>, name: string): unknown {
  let value: unknown = params;
  for (const segment of name.split(".")) {
    const object = asObject(value);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    value = object[segment];
  }
  return value;
}

function hasMissingLtrTemplateParameter(source: string, params: Record<string, unknown>): boolean {
  const tags = /{{{([\s\S]*?)}}}|{{([\s\S]*?)}}/g;
  let sectionDepth = 0;
  for (let match = tags.exec(source); match; match = tags.exec(source)) {
    const tag = (match[1] ?? match[2] ?? "").trim();
    if (!tag || tag[0] === "!") continue;
    if (tag[0] === "#" || tag[0] === "^") {
      const sectionName = tag.slice(1).trim().split(/\s+/, 1)[0] ?? "";
      if (sectionName.toLowerCase() === "tojson") {
        const closing = new RegExp(`{{\\s*\\/\\s*${sectionName}\\s*}}`, "i");
        const sectionEnd = closing.exec(source.slice(tags.lastIndex));
        if (sectionEnd) {
          const variable = source.slice(tags.lastIndex, tags.lastIndex + sectionEnd.index).trim();
          if (variable && templateParameterValue(params, variable) === undefined) return true;
        }
      }
      sectionDepth += 1;
      continue;
    }
    if (tag[0] === "/") {
      sectionDepth = Math.max(0, sectionDepth - 1);
      continue;
    }
    if (sectionDepth > 0 || tag[0] === ">" || tag[0] === "&") continue;
    if (templateParameterValue(params, tag) === undefined) return true;
  }
  return false;
}

function normalizeLearningToRankDefinition(
  definition: Record<string, unknown>,
  windowSize: number,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): LearningToRankRescoreDefinition {
  const rawRescorer = asObject(definition.learning_to_rank);
  if (!rawRescorer) throw badRequest("learning-to-rank rescorer requires a [learning_to_rank] object");
  const unknownRescorerField = Object.keys(rawRescorer).find((key) => !["model_id", "params"].includes(key));
  if (unknownRescorerField) throw badRequest(`learning-to-rank rescorer has unknown field [${unknownRescorerField}]`);
  if (typeof rawRescorer.model_id !== "string" || rawRescorer.model_id.length === 0) {
    throw badRequest("learning-to-rank rescorer requires a non-empty [model_id]");
  }
  const params = rawRescorer.params === undefined ? {} : asObject(rawRescorer.params);
  if (!params) throw badRequest("learning-to-rank rescorer [params] must be an object");
  const model = resolveLearningToRankModel(rawRescorer.model_id, trainedModels);
  const inferenceConfig = asObject(model.config.inference_config)!;
  const ltrConfig = asObject(inferenceConfig.learning_to_rank)!;
  const rawDefaults = ltrConfig.default_params === undefined ? {} : asObject(ltrConfig.default_params);
  if (!rawDefaults) throw badRequest("learning-to-rank [default_params] must be an object");
  const mergedParams = mergeLtrDefaults(rawDefaults, params);
  const rawFeatures = ltrConfig.feature_extractors === undefined ? [] : ltrConfig.feature_extractors;
  if (!Array.isArray(rawFeatures)) throw badRequest("learning-to-rank [feature_extractors] must be an array");
  const seenFeatureNames = new Set<string>();
  const queryFeatures = rawFeatures.map((rawFeature) => {
    const feature = asObject(rawFeature);
    if (!feature || Object.keys(feature).length !== 1 || !Object.hasOwn(feature, "query_extractor")) {
      throw badRequest("learning-to-rank feature extractors must contain a [query_extractor]");
    }
    const extractor = asObject(feature.query_extractor);
    if (!extractor) throw badRequest("learning-to-rank [query_extractor] must be an object");
    const unknownExtractorField = Object.keys(extractor).find((key) => !["feature_name", "query", "default_score"].includes(key));
    if (unknownExtractorField) throw badRequest(`learning-to-rank query extractor has unknown field [${unknownExtractorField}]`);
    if (typeof extractor.feature_name !== "string" || extractor.feature_name.length === 0) {
      throw badRequest("learning-to-rank query extractor requires a non-empty [feature_name]");
    }
    if (seenFeatureNames.has(extractor.feature_name)) {
      throw badRequest("learning-to-rank [feature_extractors] contains duplicate [feature_name] values");
    }
    seenFeatureNames.add(extractor.feature_name);
    if (!asObject(extractor.query)) throw badRequest(`learning-to-rank query extractor [${extractor.feature_name}] requires a [query] object`);
    const defaultScore = extractor.default_score === undefined ? 0 : extractor.default_score;
    if (typeof defaultScore !== "number" || !Number.isFinite(defaultScore) || defaultScore < 0) {
      throw badRequest(`learning-to-rank query extractor [${extractor.feature_name}] [default_score] must be a non-negative number`);
    }
    const source = JSON.stringify(extractor.query);
    const query = source.includes("{{") && hasMissingLtrTemplateParameter(source, mergedParams)
      ? defaultScore > 0 ? { match_all: { boost: defaultScore } } : { match_none: {} }
      : source.includes("{{") ? renderSearchTemplateSource(extractor.query, mergedParams) : extractor.query;
    return { featureName: extractor.feature_name, query, defaultScore };
  });
  return { type: "learning_to_rank", windowSize, model, params: mergedParams, queryFeatures };
}

function normalizeRescoreDefinitions(
  value: unknown,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): RescoreDefinition[] {
  if (value === undefined) return [];
  const entries = Array.isArray(value) ? value : [value];
  return entries.map((rawDefinition) => {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest("rescore definition must be an object");
    const rescorerTypes = Object.keys(definition).filter((key) => ["query", "script", "learning_to_rank"].includes(key));
    if (rescorerTypes.length === 0) throw badRequest("rescore definition requires a [query], [script], or [learning_to_rank] rescorer");
    if (rescorerTypes.length > 1) throw badRequest("a rescore definition can contain only one rescorer type");
    const unknownDefinitionField = Object.keys(definition).find((key) => !["window_size", ...rescorerTypes].includes(key));
    if (unknownDefinitionField) throw badRequest(`rescore definition has unknown field [${unknownDefinitionField}]`);
    const rescorerType = rescorerTypes[0]!;
    if (rescorerType === "learning_to_rank" && !Object.hasOwn(definition, "window_size")) {
      throw badRequest("learning-to-rank rescorer requires [window_size]");
    }
    const windowSize = Object.hasOwn(definition, "window_size") ? definition.window_size : 10;
    if (typeof windowSize !== "number" || !Number.isSafeInteger(windowSize) || windowSize < 1) {
      throw badRequest("rescore [window_size] must be a positive integer");
    }
    if (rescorerType === "learning_to_rank") {
      return normalizeLearningToRankDefinition(definition, windowSize, trainedModels);
    }
    if (rescorerType === "script") {
      const scriptDefinition = asObject(definition.script);
      if (!scriptDefinition) throw badRequest("script rescorer requires a [script] object");
      const unknownScriptField = Object.keys(scriptDefinition).find((key) => key !== "script");
      if (unknownScriptField) throw badRequest(`script rescorer has unknown field [${unknownScriptField}]`);
      if (!Object.hasOwn(scriptDefinition, "script") || scriptDefinition.script === undefined) {
        throw badRequest("script rescorer requires a [script] definition");
      }
      const script = painlessScriptInput(scriptDefinition.script, { ...(storedScripts ? { storedScripts } : {}) });
      validatePainlessScript(script.source);
      return { type: "script", windowSize, script: scriptDefinition.script };
    }
    const queryDefinition = asObject(definition.query);
    if (!queryDefinition) throw badRequest("rescore definition requires a [query] object");
    const unknownQueryField = Object.keys(queryDefinition).find((key) => ![
      "rescore_query",
      "query_weight",
      "rescore_query_weight",
      "score_mode",
    ].includes(key));
    if (unknownQueryField) throw badRequest(`rescore [query] has unknown field [${unknownQueryField}]`);
    if (!Object.hasOwn(queryDefinition, "rescore_query") || queryDefinition.rescore_query === undefined) {
      throw badRequest("rescore [query] requires a [rescore_query]");
    }
    if (!asObject(queryDefinition.rescore_query)) throw badRequest("rescore [rescore_query] must be an object");
    const queryWeight = Object.hasOwn(queryDefinition, "query_weight") ? queryDefinition.query_weight : 1;
    const rescoreQueryWeight = Object.hasOwn(queryDefinition, "rescore_query_weight") ? queryDefinition.rescore_query_weight : 1;
    if (typeof queryWeight !== "number" || !Number.isFinite(queryWeight)) {
      throw badRequest("rescore [query_weight] must be a finite number");
    }
    if (typeof rescoreQueryWeight !== "number" || !Number.isFinite(rescoreQueryWeight)) {
      throw badRequest("rescore [rescore_query_weight] must be a finite number");
    }
    const scoreMode = Object.hasOwn(queryDefinition, "score_mode") ? queryDefinition.score_mode : "total";
    if (typeof scoreMode !== "string" || !["avg", "max", "min", "multiply", "total"].includes(scoreMode)) {
      throw badRequest("rescore [score_mode] must be one of [avg, max, min, multiply, total]");
    }
    return {
      type: "query",
      windowSize,
      query: queryDefinition.rescore_query,
      queryWeight,
      rescoreQueryWeight,
      scoreMode: scoreMode as QueryRescoreScoreMode,
    };
  });
}

function isRescoreSortCompatible(sort: unknown): boolean {
  if (sort === undefined || Array.isArray(sort) && sort.length === 0) return true;
  const entries = Array.isArray(sort) ? sort : [sort];
  if (entries.length !== 1) return false;
  const entry = entries[0];
  if (typeof entry === "string") return entry === "_score";
  const object = asObject(entry);
  if (!object || Object.keys(object).length !== 1 || !Object.hasOwn(object, "_score")) return false;
  const order = asObject(object._score)?.order ?? object._score ?? "desc";
  return String(order).toLowerCase() === "desc";
}

function rescoreWindowLimit(index: SearchIndexState): number {
  const maxRescoreWindow = searchIndexSetting(index.metadata.settings, "index.max_rescore_window");
  const settingName = maxRescoreWindow === undefined ? "index.max_result_window" : "index.max_rescore_window";
  const configured = maxRescoreWindow ?? searchIndexSetting(index.metadata.settings, "index.max_result_window") ?? 10_000;
  const parsed = Number(configured);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw badRequest(`index setting [${settingName}] on [${index.metadata.name}] must be a positive integer`);
  }
  return parsed;
}

function rescoreScore(mode: QueryRescoreScoreMode, originalScore: number, rescoreScoreValue: number): number {
  switch (mode) {
    case "avg": return (originalScore + rescoreScoreValue) / 2;
    case "max": return Math.max(originalScore, rescoreScoreValue);
    case "min": return Math.min(originalScore, rescoreScoreValue);
    case "multiply": return originalScore * rescoreScoreValue;
    case "total": return originalScore + rescoreScoreValue;
  }
}

export function moreLikeThisReferenceIndices(value: unknown): Set<string> {
  const indices = new Set<string>();
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    if (Object.hasOwn(object, "more_like_this")) {
      const options = asObject(object.more_like_this);
      for (const name of ["like", "unlike"]) {
        const inputs = options?.[name];
        for (const input of Array.isArray(inputs) ? inputs : [inputs]) {
          const item = asObject(input);
          if (typeof item?._index === "string") indices.add(item._index);
        }
      }
      return;
    }
    Object.values(object).forEach(visit);
  };
  visit(value);
  return indices;
}

export function searchIndices(
  indices: SearchIndexState[],
  request: SearchRequest,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
  includeShardAggregationState = false,
  rankFeatureDocumentsByIndex?: ReadonlyMap<string, StoredDocument[]>,
  indexAnalysisContextsByName?: ReadonlyMap<string, SearchIndexAnalysisContext>,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): SearchResult {
  const startedAt = performance.now();
  const searchNow = Date.now();
  const indicesByName = new Map(indices.map((index) => [index.metadata.name, index]));
  const indicesByShardKey = new Map(indices.map((index) => [`${index.metadata.name}\u0000${index.shardId}`, index]));
  const rescores = normalizeRescoreDefinitions(request.rescore, storedScripts, trainedModels);
  if (rescores.length > 0) {
    if (request.scroll !== undefined) throw badRequest("using [rescore] is not allowed in a scroll context");
    if (!isRescoreSortCompatible(request.sort)) {
      throw badRequest("rescore requires sorting by [_score] in descending order");
    }
    const checkedIndices = new Set<string>();
    for (const index of indices) {
      if (checkedIndices.has(index.metadata.name)) continue;
      checkedIndices.add(index.metadata.name);
      const maximumWindow = rescoreWindowLimit(index);
      for (const rescore of rescores) {
        if (rescore.windowSize > maximumWindow) {
          throw badRequest(`rescore window [${rescore.windowSize}] exceeds [index.max_rescore_window] [${maximumWindow}] on [${index.metadata.name}]`);
        }
      }
    }
  }
  const fromValue = Number(request.from ?? 0);
  const sizeValue = Number(request.size ?? 10);
  if (!Number.isSafeInteger(fromValue) || fromValue < 0) throw badRequest("[from] must be a non-negative integer");
  if (!Number.isSafeInteger(sizeValue) || sizeValue < 0) throw badRequest("[size] must be a non-negative integer");
  const from = fromValue;
  const size = sizeValue;
  for (let position = 0; position < rescores.length; position += 1) {
    const rescore = rescores[position]!;
    if (rescore.type !== "learning_to_rank") continue;
    const pageWindow = from + size;
    if (rescore.windowSize < pageWindow) {
      throw badRequest(`rescorer [window_size] is too small and should be at least the value of [from + size: ${pageWindow}] but was [${rescore.windowSize}]`);
    }
    for (const nextRescore of rescores.slice(position + 1)) {
      if (rescore.windowSize < nextRescore.windowSize) {
        throw badRequest(`unable to add a rescorer with [window_size: ${nextRescore.windowSize}] because a rescorer of type [learning_to_rank] with a smaller [window_size: ${rescore.windowSize}] has been added before`);
      }
    }
  }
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
  const aggregationIndexByDocument = new WeakMap<StoredDocument, string>();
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
    const scriptContext = analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow);
    const documents = [...index.documents.values()].map((document) => {
      aggregationMappingsByDocument.set(document, index.metadata.mappings);
      aggregationIndexByDocument.set(document, index.metadata.name);
      const prepared = {
        ...document,
        source: hasRuntimeMappings ? runtimeSourceForDocument(document, runtimeMappings, mappings, scriptContext) : document.source,
      };
      aggregationMappingsByDocument.set(prepared, mappings);
      aggregationIndexByDocument.set(prepared, index.metadata.name);
      return prepared;
    });
    runtimeDocumentsByIndex.set(key, documents);
    for (const document of documents) allDocuments.push(document);
  }
  const indexRankFeatureDocuments = new Map(rankFeatureDocumentsByIndex ?? []);
  const suppliedRankFeatureIndices = new Set(rankFeatureDocumentsByIndex?.keys() ?? []);
  for (const index of indices) {
    if (suppliedRankFeatureIndices.has(index.metadata.name)) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
    const existing = indexRankFeatureDocuments.get(index.metadata.name);
    if (existing) for (const document of documents) existing.push(document);
    else indexRankFeatureDocuments.set(index.metadata.name, [...documents]);
  }
  const candidatesByKey = new Map<string, Candidate>();
  const defaultK = Number(request.size ?? 10);
  for (const index of indices) {
    if (pureKnnRequest) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
    const originalDocuments = index.documents;
    const documentsById = new Map(documents.map((document) => [document.id, document]));
    const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
    const candidates = hasRuntimeMappings
      ? documents
      : candidateDocuments(query, index, defaultK).map((document) => documentsById.get(document.id) ?? document);
    for (const document of candidates) {
      const matchContext = {
        ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow),
        documentsByIndex: indexRankFeatureDocuments,
        ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
      };
      const result = matchClause(query, document, documents, index.invertedIndex, mappings, matchContext);
      if (result.matched) {
        const original = originalDocuments.get(document.id) ?? document;
        const candidate = {
          index: index.metadata.name,
          shardId: index.shardId,
          document: original,
          ...(hasRuntimeMappings ? { runtimeSource: document.source } : {}),
          score: result.score,
          sortValues: [],
          ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
        };
        candidatesByKey.set(`${candidate.index}\u0000${candidate.shardId}\u0000${document.id}`, candidate);
      }
    }
  }
  for (const rawKnn of knnSearches) {
    const options = asObject(rawKnn) ?? {};
    const boost = Number(options.boost ?? 1);
    for (const candidate of vectorSearchCandidates(indices, rawKnn, defaultK, false, storedScripts, searchNow)) {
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
    for (const candidate of vectorSearchCandidates(indices, directKnn, defaultK, false, storedScripts, searchNow)) {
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
  let candidates = [...candidatesByKey.values()];
  const aggregationCandidates = request.aggs !== undefined || request.aggregations !== undefined ? [...candidates] : [];
  if (request.post_filter !== undefined) {
    const matchingCandidates = candidates.filter((candidate) => {
      const key = `${candidate.index}\u0000${candidate.shardId}`;
      const index = indicesByShardKey.get(key);
      if (!index) return false;
      const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
      const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
      const document = candidate.runtimeSource
        ? { ...candidate.document, source: candidate.runtimeSource }
        : candidate.document;
      const context = {
        ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow),
        documentsByIndex: indexRankFeatureDocuments,
        ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
      };
      return matchClause(request.post_filter, document, documents, index.invertedIndex, mappings, context).matched;
    });
    candidates = matchingCandidates;
  }
  for (const rescore of rescores) {
    const candidatesByShard = new Map<string, Candidate[]>();
    for (const candidate of candidates) {
      const key = `${candidate.index}\u0000${candidate.shardId}`;
      const shardCandidates = candidatesByShard.get(key);
      if (shardCandidates) shardCandidates.push(candidate);
      else candidatesByShard.set(key, [candidate]);
    }
    const ltrRetainedCandidates = rescore.type === "learning_to_rank" ? new Set<Candidate>() : undefined;
    for (const [key, shardCandidates] of candidatesByShard) {
      const index = indicesByShardKey.get(key);
      if (!index) continue;
      const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
      const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
      const context = {
        ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow),
        documentsByIndex: indexRankFeatureDocuments,
        ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
      };
      shardCandidates.sort((left, right) => right.score - left.score
        || left.document.seqNo - right.document.seqNo
        || left.document.id.localeCompare(right.document.id));
      if (rescore.type === "learning_to_rank") {
        const featureNames = ltrModelFeatureNames(rescore.model);
        const defaultFieldMap = asObject(rescore.model.config.default_field_map) ?? {};
        const fieldMapEntries = Object.entries(defaultFieldMap).filter((entry): entry is [string, string] => typeof entry[1] === "string");
        const queryFeatureNames = new Set(rescore.queryFeatures.map((feature) => feature.featureName));
        const windowCandidates = shardCandidates.slice(0, rescore.windowSize);
        for (const candidate of windowCandidates) {
          const document = candidate.runtimeSource
            ? { ...candidate.document, source: candidate.runtimeSource }
            : candidate.document;
          const featureValues: Record<string, unknown> = {};
          for (const feature of rescore.queryFeatures) {
            const result = matchClause(feature.query, document, documents, index.invertedIndex, mappings, context);
            if (result.matched) setSafePathValue(featureValues, feature.featureName, result.score);
          }
          for (const featureName of featureNames) {
            if (queryFeatureNames.has(featureName)) continue;
            const sourceField = fieldMapEntries.find(([, target]) => target === featureName)?.[0] ?? featureName;
            if (!fieldMapping(mappings, sourceField)) continue;
            const rawValue = fieldValue(document.source, sourceFieldPath(mappings, sourceField));
            const value = Array.isArray(rawValue) ? rawValue[0] : rawValue;
            if (value !== undefined && value !== null) {
              setSafePathValue(featureValues, featureName, value);
              if (sourceField !== featureName) setSafePathValue(featureValues, sourceField, value);
            }
          }
          try {
            const inference = inferMlTrainedModel(rescore.model, [featureValues], { regression: { field_map: {} } });
            const score = inference.inference_results[0]?.predicted_value;
            if (typeof score === "number" && Number.isFinite(score)) candidate.score = score;
          } catch {
            // Elasticsearch keeps the first-pass score when an individual model inference fails.
          }
          ltrRetainedCandidates!.add(candidate);
        }
        continue;
      }
      for (let position = 0; position < shardCandidates.length; position += 1) {
        const candidate = shardCandidates[position]!;
        const document = candidate.runtimeSource
          ? { ...candidate.document, source: candidate.runtimeSource }
          : candidate.document;
        if (rescore.type === "script") {
          if (position >= rescore.windowSize) continue;
          const score = runQueryScript(rescore.script, "score", document, context, candidate.score);
          if (typeof score !== "number" || score < 0 || Number.isNaN(score)) {
            throw badRequest(`script rescorer returned an invalid score [${String(score)}] for document [${candidate.document.id}]. Score must be non-negative`);
          }
          candidate.score = score;
          continue;
        }
        const weightedQueryScore = candidate.score * rescore.queryWeight;
        if (position >= rescore.windowSize) {
          candidate.score = weightedQueryScore;
          continue;
        }
        const result = matchClause(rescore.query, document, documents, index.invertedIndex, mappings, context);
        const weightedRescoreScore = result.score * rescore.rescoreQueryWeight;
        candidate.score = result.matched
          ? rescoreScore(rescore.scoreMode, weightedQueryScore, weightedRescoreScore)
          : weightedQueryScore;
      }
    }
    if (ltrRetainedCandidates) candidates = candidates.filter((candidate) => ltrRetainedCandidates.has(candidate));
  }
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
    candidate.sortValues = sorting.map((entry) => sortValue(entry, candidate, shardDocOrder, mappings));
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
    if (candidate.inner_hits) hit.inner_hits = candidate.inner_hits;
    return hit;
  });
  const scored = selected.map((candidate) => candidate.score);
  const maxScore = scored.length ? maximumNumber(scored) : null;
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
  if (request.suggest !== undefined) {
    const collateEvaluator = (source: unknown, suggestion: string, params: Record<string, unknown>): boolean => {
      const collateQuery = renderSearchTemplateSource(source, params);
      for (const index of indices) {
        const key = `${index.metadata.name}\u0000${index.shardId}`;
        const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
        const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
        const context = {
          ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow),
          documentsByIndex: indexRankFeatureDocuments,
          ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
        };
        if (documents.some((document) => matchClause(
          collateQuery,
          document,
          allDocuments.length > 0 ? allDocuments : documents,
          index.invertedIndex,
          mappings,
          context,
        ).matched)) return true;
      }
      return false;
    };
    result.suggest = runSuggesters(indices, request.suggest, request._source, collateEvaluator);
  }
  const aggregationDefinitions = request.aggs ?? request.aggregations;
  if (aggregationDefinitions) {
    const aggregationDocuments = aggregationCandidates.map((candidate) => {
      const document = candidate.runtimeSource
        ? { ...candidate.document, source: candidate.runtimeSource }
        : candidate.document;
      const index = indicesByName.get(candidate.index);
      const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
      if (mappings) aggregationMappingsByDocument.set(document, mappings);
      aggregationIndexByDocument.set(document, candidate.index);
      return document;
    });
    const resolveAggregationFieldValue: AggregationFieldValueResolver = (document, field) =>
      fieldValue(document.source, sourceFieldPath(aggregationMappingsByDocument.get(document), field));
    result.aggregations = runAggregations(aggregationDefinitions, aggregationDocuments, allDocuments, {
      now: searchNow,
      ...(resolveGeoShape ? { resolveGeoShape } : {}),
    }, resolveAggregationFieldValue, includeShardAggregationState, {
      nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
      nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
      mappingsByDocument: aggregationMappingsByDocument,
      indexByDocument: aggregationIndexByDocument,
    });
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
  const currentDocument = documents.find((document) => document.id === id && document.source === source)
    ?? { id, source, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" };
  return matchesStoredQuery(currentDocument, query, documents, mappings, context);
}

export function matchesStoredQuery(
  document: StoredDocument,
  query: unknown,
  documents: StoredDocument[],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): boolean {
  return matchClause(query, document, documents, undefined, mappings, context).matched;
}

export function aggregateDocuments(definitions: Record<string, unknown>, documents: StoredDocument[]): Record<string, unknown> {
  return runAggregations(definitions, documents);
}
