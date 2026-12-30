import { isIP } from "node:net";
import { normalizeKeywordValue } from "./analysis.js";
import { dateFieldFormats, isPlainUtcDate } from "./date-query.js";
import { ApiError } from "./errors.js";
import { parseIngestDateValue } from "./ingest-processors.js";
import { attachExactIntegerTokens, fieldNumberTokens, filterJsonNumberTokens } from "./json-number-tokens.js";
import type { DocumentSource, StoredDocument } from "./types.js";

type JsonObject = Record<string, unknown>;

/*
 * Elasticsearch does not search `_source`. It searches the values that the mapping makes of it: dots in field names
 * open objects, `copy_to` adds values, `null_value` replaces nulls, numbers are coerced, and values that a field
 * ignores are left out. This module computes that view of a document. It never changes the document itself.
 */

const malformed = Symbol("malformed");
const tooLong = Symbol("too-long");
type Converted = unknown;

interface FieldNode {
  type: string;
  path: string;
  /** Present for objects only. */
  children?: Map<string, FieldNode>;
  nested: boolean;
  enabled: boolean;
  subobjects: boolean;
  copyTo: string[];
  nullValue: unknown;
  ignoreMalformed: boolean;
  convert?: (value: unknown, validate: boolean) => Converted;
  /** Multi-fields that can reject or ignore a value of their parent. */
  fields: FieldNode[];
  /** Multi-fields read the parent's raw value, so the view must keep it. */
  keepRaw: boolean;
}

export interface IndexedSource {
  source: DocumentSource;
  /** Fields whose value was ignored: malformed, or longer than `ignore_above`. */
  ignored: string[];
  /** Fields that the mapping does not have. */
  unmapped: string[];
}

function asObject(value: unknown): JsonObject | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : undefined;
}

function assign(target: JsonObject, key: string, value: unknown): void {
  if (key === "__proto__") Object.defineProperty(target, key, { configurable: true, enumerable: true, value, writable: true });
  else target[key] = value;
}

/** Joins two values of one field: objects are merged and everything else becomes a list. */
function mergeValues(left: unknown, right: unknown): unknown {
  if (left === undefined || left === null) return right;
  if (right === undefined || right === null) return left;
  const leftObject = asObject(left);
  const rightObject = asObject(right);
  if (!leftObject || !rightObject) return [left, right].flat();
  const merged = { ...leftObject };
  for (const [key, value] of Object.entries(rightObject)) {
    assign(merged, key, Object.hasOwn(merged, key) ? mergeValues(merged[key], value) : value);
  }
  return merged;
}

function invalidFieldName(name: string): ApiError {
  return new ApiError(400, "document_parsing_exception", name.trim() === ""
    ? `field name cannot be an empty string or contain only whitespace: [${name}]`
    : `field name starting or ending with a [.] makes object resolution ambiguous: [${name}]`);
}

/** Turns `{"a.b": 1}` into `{"a": {"b": 1}}`. Returns the object itself when no name has a dot. */
export function expandDottedKeys(object: JsonObject, rejectInvalid = false): JsonObject {
  const keys = Object.keys(object);
  if (!keys.some((key) => key.includes(".") || rejectInvalid && key.trim() === "")) return object;
  const result: JsonObject = {};
  for (const key of keys) {
    const segments = key.split(".");
    const valid = segments.every((segment) => segment.trim() !== "");
    if (!valid && rejectInvalid) throw invalidFieldName(key);
    let value = object[key];
    if (valid) for (const segment of segments.slice(1).reverse()) {
      const wrapped: JsonObject = {};
      assign(wrapped, segment, value);
      value = wrapped;
    }
    const name = valid ? segments[0]! : key;
    assign(result, name, Object.hasOwn(result, name) ? mergeValues(result[name], value) : value);
  }
  return result;
}

const integerRanges: Record<string, [number, number]> = {
  byte: [-128, 127],
  short: [-32_768, 32_767],
  integer: [-2_147_483_648, 2_147_483_647],
  // The nearest numbers to the limits of a 64-bit integer lie just outside it.
  long: [-(2 ** 63), 2 ** 63],
  unsigned_long: [0, 2 ** 64],
};
const largestFloats: Record<string, number> = { half_float: 65_504, float: 3.402_823_466_385_288_6e38 };
const numericTypes = new Set([...Object.keys(integerRanges), "half_float", "float", "double", "scaled_float"]);
const textTypes = new Set(["text", "match_only_text", "keyword", "wildcard", "version"]);
const nullValueTypes = new Set([...numericTypes, "keyword", "wildcard", "boolean", "date", "date_nanos", "ip"]);
const objectTypes = new Set(["object", "nested", "passthrough"]);

export function isObjectMapping(mapping: JsonObject): boolean {
  return mapping.type === undefined || objectTypes.has(String(mapping.type));
}

function convertNumber(type: string, coerce: boolean, scalingFactor: number): NonNullable<FieldNode["convert"]> {
  const range = integerRanges[type];
  const largest = largestFloats[type] ?? Number.MAX_VALUE;
  return (value) => {
    let number: number;
    if (typeof value === "number") number = value;
    else if (typeof value === "string" && coerce) {
      if (value === "") return null;
      number = value.trim() === "" ? Number.NaN : Number(value);
    } else return malformed;
    if (!Number.isFinite(number)) return malformed;
    if (range) {
      const integer = Math.trunc(number) + 0;
      if (integer < range[0] || integer > range[1] || !coerce && integer !== number) return malformed;
      // A string keeps the digits that a number would lose.
      return typeof value === "string" && !Number.isSafeInteger(integer) && /^\s*[+-]?\d+\s*$/.test(value) ? value.trim() : integer;
    }
    if (Math.abs(number) > largest) return malformed;
    return type === "scaled_float" && scalingFactor > 0 ? Math.round(number * scalingFactor) / scalingFactor : number;
  };
}

function convertText(ignoreAbove: number, normalize?: (value: string) => string): NonNullable<FieldNode["convert"]> {
  return (value) => {
    if (typeof value === "object") return malformed;
    // The digits of an integer beyond 2^53 are only known to the document's number tokens.
    const text = typeof value === "string" || typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)
      ? value : String(value);
    if (typeof text !== "string") return text;
    return text.length > ignoreAbove ? tooLong : normalize ? normalize(text) : text;
  };
}

function convertBoolean(value: unknown): Converted {
  if (typeof value === "boolean") return value;
  if (value === "true" || value === "1" || value === 1) return true;
  return value === "false" || value === "" || value === "0" || value === 0 ? false : malformed;
}

function booleanOption(value: unknown, fallback: boolean): boolean {
  return value === undefined ? fallback : value === true || value === "true";
}

function mappingSetting(settings: JsonObject | undefined, name: string): unknown {
  if (!settings) return undefined;
  return settings[`index.mapping.${name}`] ?? settings[`mapping.${name}`]
    ?? asObject(asObject(settings.index)?.mapping)?.[name] ?? asObject(settings.mapping)?.[name];
}

interface MappingDefaults {
  ignoreMalformed: boolean;
  coerce: boolean;
  settings: JsonObject;
}

function compileField(mapping: JsonObject, path: string, defaults: MappingDefaults): FieldNode {
  const type = String(mapping.type ?? "object");
  const node: FieldNode = {
    type,
    path,
    nested: type === "nested",
    enabled: booleanOption(mapping.enabled, true),
    subobjects: booleanOption(mapping.subobjects, true),
    copyTo: [mapping.copy_to ?? []].flat().map(String),
    nullValue: undefined,
    ignoreMalformed: false,
    fields: [],
    keepRaw: false,
  };
  if (isObjectMapping(mapping)) {
    node.children = new Map(Object.entries(asObject(mapping.properties) ?? {}).flatMap(([name, value]) => {
      const child = asObject(value);
      return child && child.type !== "alias" ? [[name, compileField(child, path ? `${path}.${name}` : name, defaults)] as const] : [];
    }));
    return node;
  }
  node.ignoreMalformed = booleanOption(mapping.ignore_malformed, defaults.ignoreMalformed);
  if (numericTypes.has(type)) {
    node.convert = convertNumber(type, booleanOption(mapping.coerce, defaults.coerce), Number(mapping.scaling_factor));
  } else if (textTypes.has(type)) {
    const limit = Number(mapping.ignore_above ?? Number.POSITIVE_INFINITY);
    const normalizer = type === "keyword" && typeof mapping.normalizer === "string" ? mapping.normalizer : undefined;
    node.convert = convertText(limit >= 0 ? limit : Number.POSITIVE_INFINITY,
      normalizer === undefined ? undefined : (value) => normalizeKeywordValue(value, normalizer, defaults.settings));
    node.ignoreMalformed = false;
  } else if (type === "boolean") {
    node.convert = convertBoolean;
  } else if (type === "ip") {
    node.convert = (value) => typeof value === "string" && isIP(value) !== 0 ? value : malformed;
  } else if (type === "date" || type === "date_nanos") {
    const formats = dateFieldFormats(mapping.format);
    const iso = formats.includes("ISO8601");
    const lenient = node.ignoreMalformed;
    // A stored date was valid when it was indexed, so only a write or a lenient field needs to parse it.
    node.convert = (value, validate) => !validate && !lenient || iso && isPlainUtcDate(value)
      || (typeof value === "number" || typeof value === "string") && parseIngestDateValue(value, formats, "UTC", "en", true) !== undefined
      ? value : malformed;
  }
  if (nullValueTypes.has(type) && mapping.null_value !== undefined && mapping.null_value !== null) {
    const converted = node.convert?.(mapping.null_value, false);
    node.nullValue = converted === malformed || converted === tooLong ? undefined : converted ?? mapping.null_value;
  }
  const fields = Object.entries(asObject(mapping.fields) ?? {});
  node.keepRaw = fields.length > 0;
  node.fields = fields.flatMap(([name, value]) => {
    const field = asObject(value);
    const compiled = field && compileField(field, `${path}.${name}`, defaults);
    return compiled?.convert ? [compiled] : [];
  });
  return node;
}

const compiledMappings = new WeakMap<JsonObject, WeakMap<JsonObject, FieldNode>>();
/** Callers often pass a copy of a mapping. Equal mappings share a node, so that cached views stay valid. */
const sharedNodes = new Map<string, FieldNode>();
const maximumSharedNodes = 256;
const noSettings: JsonObject = {};

function compiledMapping(mappings: JsonObject, settings: JsonObject = noSettings): FieldNode {
  let bySettings = compiledMappings.get(mappings);
  if (!bySettings) compiledMappings.set(mappings, bySettings = new WeakMap());
  let node = bySettings.get(settings);
  if (node) return node;
  const defaults: MappingDefaults = {
    ignoreMalformed: booleanOption(mappingSetting(settings, "ignore_malformed"), false),
    coerce: booleanOption(mappingSetting(settings, "coerce"), true),
    settings,
  };
  const definition = JSON.stringify(mappings);
  const key = JSON.stringify([
    defaults.ignoreMalformed, defaults.coerce, definition,
    // Settings define the normalizers.
    definition.includes('"normalizer"') ? settings : null,
  ]);
  node = sharedNodes.get(key);
  if (node) sharedNodes.delete(key);
  else node = compileField({ ...mappings, type: "object" }, "", defaults);
  sharedNodes.set(key, node);
  if (sharedNodes.size > maximumSharedNodes) sharedNodes.delete(sharedNodes.keys().next().value!);
  bySettings.set(settings, node);
  return node;
}

interface WalkState {
  source?: DocumentSource;
  nestedNumbers?: Map<FieldNode, NumberCursor>;
  validate: boolean;
  ignored: Set<string>;
  unmapped: Set<string>;
}

/** The document that `copy_to` writes to: a nested object for its own fields, and the root for all others. */
interface CopyScope {
  prefix: string;
  copies: Array<{ target: string; value: unknown }>;
}

/** Links each rebuilt object to the part of the document that it stands for. */
const originals = new WeakMap<object, object>();

function rejected(node: FieldNode, state: WalkState): void {
  if (state.validate && !node.ignoreMalformed) {
    throw new ApiError(400, "document_parsing_exception", `failed to parse field [${node.path}] of type [${node.type}]`);
  }
  state.ignored.add(node.path);
}

interface NumberCursor {
  tokens: readonly string[];
  index: number;
}

function convertLeaf(node: FieldNode, value: unknown, state: WalkState, cursor?: NumberCursor): unknown {
  if (value === undefined || !node.convert) return value;
  if (Array.isArray(value)) {
    let result: unknown[] | undefined;
    for (let index = 0; index < value.length; index += 1) {
      const converted = convertLeaf(node, value[index], state, cursor);
      if (converted !== value[index]) result ??= value.slice(0, index);
      if (converted !== undefined) result?.push(converted);
    }
    return result ?? value;
  }
  if (value === null) return node.nullValue ?? null;
  for (const field of node.fields) {
    const converted = field.convert!(value, state.validate);
    if (converted === malformed) rejected(field, state);
    else if (converted === tooLong) state.ignored.add(field.path);
  }
  const token = typeof value === "number" && cursor ? cursor.tokens[cursor.index++] : undefined;
  const converted = node.convert(value, state.validate);
  if ((node.type === "long" || node.type === "unsigned_long") && converted !== malformed &&
      (typeof converted === "string" || typeof converted === "number" && !Number.isSafeInteger(converted))) {
    // JSON numbers at the upper limit round to the first out-of-range integer.
    const exact = token && Number(token) === value && /^-?\d+$/u.test(token) ? BigInt(token) : BigInt(converted);
    const bounded = node.type === "long" ? BigInt.asIntN(64, exact) : BigInt.asUintN(64, exact);
    if (bounded !== exact) {
      rejected(node, state);
      return node.keepRaw ? value : undefined;
    }
  }
  if (converted === null) return node.nullValue;
  if (converted !== malformed && converted !== tooLong) return converted;
  if (converted === malformed) rejected(node, state);
  else state.ignored.add(node.path);
  return node.keepRaw ? value : undefined;
}

function applyCopies(object: JsonObject, node: FieldNode, scope: CopyScope, state: WalkState): JsonObject {
  let result = object;
  for (const { target, value } of scope.copies) {
    const segments = target.slice(scope.prefix.length).split(".");
    let field: FieldNode | undefined = node;
    for (const segment of segments) field = field?.children?.get(segment);
    if (!field || field.children || !field.enabled) continue;
    let copied = convertLeaf(field, value, state);
    if (copied === undefined || copied === null) continue;
    for (const segment of segments.reverse()) {
      const wrapped: JsonObject = {};
      assign(wrapped, segment, copied);
      copied = wrapped;
    }
    result = mergeValues(result, copied) as JsonObject;
  }
  return result;
}

function walkObjects(value: unknown, node: FieldNode, scope: CopyScope, state: WalkState): unknown {
  if (Array.isArray(value)) {
    let result: unknown[] | undefined;
    for (let index = 0; index < value.length; index += 1) {
      const converted = walkObjects(value[index], node, scope, state);
      if (converted !== value[index]) result ??= value.slice(0, index);
      if (converted !== undefined) result?.push(converted);
    }
    return result ?? value;
  }
  if (value === null || value === undefined) return value;
  const object = asObject(value);
  if (!object) {
    rejected(node, state);
    return undefined;
  }
  if (!node.nested) return walkObject(object, node, scope, state);
  const nestedScope: CopyScope = { prefix: `${node.path}.`, copies: [] };
  const walked = walkObject(object, node, nestedScope, state);
  if (nestedScope.copies.length === 0) return walked;
  const own = nestedScope.copies.filter(({ target }) => target.startsWith(nestedScope.prefix));
  scope.copies.push(...nestedScope.copies.filter((copy) => !own.includes(copy)));
  const result = applyCopies(walked, node, { ...nestedScope, copies: own }, state);
  if (result !== object) originals.set(result, object);
  return result;
}

// Cloning for indexing keeps number tokens on the root. Objects in an array
// share one ordered list of tokens for each mapped field path.
function numberCursor(object: JsonObject, key: string, field: FieldNode, state: WalkState): NumberCursor | undefined {
  if (field.type !== "long" && field.type !== "unsigned_long") return undefined;
  if (state.source && state.source !== object) {
    const tokens = fieldNumberTokens(state.source, field.path);
    if (tokens) {
      const cursors = state.nestedNumbers ??= new Map();
      let cursor = cursors.get(field);
      if (!cursor) cursors.set(field, cursor = { tokens, index: 0 });
      return cursor;
    }
  }
  const tokens = fieldNumberTokens(object, key);
  return tokens ? { tokens, index: 0 } : undefined;
}

function walkObject(object: JsonObject, node: FieldNode, scope: CopyScope, state: WalkState): JsonObject {
  const source = node.subobjects ? expandDottedKeys(object) : object;
  let result: JsonObject | undefined = source === object ? undefined : source;
  for (const key of Object.keys(source)) {
    const value = source[key];
    const child = node.children!.get(key);
    let converted: unknown;
    if (child?.enabled) {
      if (child.copyTo.length > 0) for (const target of child.copyTo) scope.copies.push({ target, value });
      converted = child.children ? walkObjects(value, child, scope, state)
        : convertLeaf(child, value, state, numberCursor(object, key, child, state));
    } else if (!child && value !== null && value !== undefined) {
      state.unmapped.add(node.path ? `${node.path}.${key}` : key);
    }
    if (converted === value) continue;
    result ??= { ...source };
    if (converted === undefined) delete result[key];
    else assign(result, key, converted);
  }
  if (!result) return object;
  originals.set(result, object);
  return result;
}

interface CachedSource extends IndexedSource {
  node: FieldNode;
}

const noFields: string[] = [];
const cachedSources = new WeakMap<DocumentSource, CachedSource>();

function indexedEntry(
  source: DocumentSource,
  mappings: JsonObject,
  settings: JsonObject | undefined,
  validate: boolean,
): CachedSource {
  const node = compiledMapping(mappings, settings);
  const cached = cachedSources.get(source);
  if (cached?.node === node && !validate) return cached;
  const state: WalkState = { source, validate, ignored: new Set(), unmapped: new Set() };
  const scope: CopyScope = { prefix: "", copies: [] };
  let view = walkObject(source, node, scope, state);
  if (scope.copies.length > 0) view = applyCopies(view, node, scope, state);
  const ignored = [...state.ignored].sort();
  if (ignored.length > 0) {
    if (view === source) view = { ...source };
    // Not enumerable: queries can read it like a field, but it is not part of the document.
    Object.defineProperty(view, "_ignored", { value: ignored, configurable: true });
  }
  if (view !== source) originals.set(view, source);
  const unmapped = state.unmapped.size > 0 ? [...state.unmapped] : noFields;
  const entry: CachedSource = { source: view, ignored, unmapped, node };
  cachedSources.set(source, entry);
  return entry;
}

/** The document that a search view stands for, or the object itself when it is no view. */
export function originalSource<T extends object>(source: T): T {
  return (originals.get(source) ?? source) as T;
}

/** Marks `view` as another view of the document that `source` stands for. */
export function setOriginalSource(view: object, source: object): void {
  originals.set(view, originalSource(source));
  const ignored = ignoredFields(source);
  if (ignored.length > 0 && view !== source) Object.defineProperty(view, "_ignored", { value: ignored, configurable: true });
}

/** The values of a document as its mapping indexes them. Returns `source` itself when they are the same. */
export function indexedSource(
  source: DocumentSource,
  mappings: JsonObject | undefined,
  settings?: JsonObject,
): IndexedSource {
  if (!mappings || originals.has(source)) return { source, ignored: ignoredFields(source), unmapped: noFields };
  return indexedEntry(source, mappings, settings, false);
}

/** Fails with a 400 error when the mapping cannot index a value of the document. */
export function validateIndexedSource(source: DocumentSource, mappings: JsonObject, settings?: JsonObject): void {
  indexedEntry(source, mappings, settings, true);
}

const searchView = Symbol("search view");

interface CachedView {
  node: FieldNode;
  source: DocumentSource;
  view: StoredDocument;
}

function documentView(
  document: StoredDocument & { [searchView]?: CachedView },
  mappings: JsonObject,
  settings: JsonObject | undefined,
  node: FieldNode,
): StoredDocument {
  // Searches ask for the view of every document, so it is kept on the document, where reading it costs next to nothing.
  const cached = document[searchView];
  if (cached !== undefined && cached.node === node && cached.source === document.source) return cached.view;
  if (originals.has(document.source)) return document;
  attachExactIntegerTokens(document.source, document.sourceNumberTokens);
  const { source } = indexedEntry(document.source, mappings, settings, false);
  let view = document;
  if (source !== document.source) {
    // Doc values read from disk may predate the current mapping, so the view does without them.
    const { docValues: _docValues, sourceNumberTokens, ...rest } = document;
    const tokens = filterJsonNumberTokens(source, sourceNumberTokens);
    view = { ...rest, source, ...(tokens ? { sourceNumberTokens: tokens } : {}) };
  }
  // Not enumerable, so that copies of the document start without it.
  Object.defineProperty(document, searchView, { value: { node, source: document.source, view }, configurable: true });
  return view;
}

/** The document to search: a copy that holds the indexed values, or `document` itself when they are the same. */
export function indexedDocument(
  document: StoredDocument,
  mappings: JsonObject | undefined,
  settings?: JsonObject,
): StoredDocument {
  return mappings ? documentView(document, mappings, settings, compiledMapping(mappings, settings)) : document;
}

/** Like `indexedDocument`, for a caller that reads many documents of a shard one by one. */
export function indexedDocumentReader(
  mappings: JsonObject | undefined,
  settings?: JsonObject,
): (document: StoredDocument) => StoredDocument {
  if (!mappings) return (document) => document;
  const node = compiledMapping(mappings, settings);
  return (document) => documentView(document, mappings, settings, node);
}

/** Like `indexedDocument`, for all documents of a shard. */
export function indexedDocuments(
  documents: Iterable<StoredDocument>,
  mappings: JsonObject | undefined,
  settings?: JsonObject,
): StoredDocument[] {
  const views = [...documents];
  if (!mappings) return views;
  const node = compiledMapping(mappings, settings);
  for (let index = 0; index < views.length; index += 1) views[index] = documentView(views[index]!, mappings, settings, node);
  return views;
}

const cachedDocumentLists = new WeakMap<StoredDocument[], { node: FieldNode; length: number; views: StoredDocument[] }>();

/** Like `indexedDocuments`, for a list that callers pass again for every document that they test. */
export function indexedDocumentList(
  documents: StoredDocument[],
  mappings: JsonObject | undefined,
  settings?: JsonObject,
): StoredDocument[] {
  if (!mappings) return documents;
  const node = compiledMapping(mappings, settings);
  const cached = cachedDocumentLists.get(documents);
  if (cached?.node === node && cached.length === documents.length) return cached.views;
  const converted = indexedDocuments(documents, mappings, settings);
  const views = converted.some((view, index) => view !== documents[index]) ? converted : documents;
  cachedDocumentLists.set(documents, { node, length: documents.length, views });
  return views;
}

/** The fields of a search view whose values were ignored. */
export function ignoredFields(source: object): string[] {
  const ignored = Object.getOwnPropertyDescriptor(source, "_ignored");
  return ignored && !ignored.enumerable ? ignored.value as string[] : [];
}

const compiledFields = new WeakMap<JsonObject, WeakMap<JsonObject, FieldNode>>();
const lenientState: WalkState = { validate: false, ignored: new Set(), unmapped: new Set() };

/** Converts one value for a multi-field, whose parent keeps the raw value in the view. */
export function indexedFieldValue(value: unknown, mapping: JsonObject, settings: JsonObject = noSettings): unknown {
  let bySettings = compiledFields.get(mapping);
  if (!bySettings) compiledFields.set(mapping, bySettings = new WeakMap());
  let node = bySettings.get(settings);
  if (!node) {
    node = compileField({ ...mapping, fields: undefined }, "", { ignoreMalformed: true, coerce: true, settings });
    bySettings.set(settings, node);
  }
  if (node.children) return value;
  const converted = convertLeaf(node, value, lenientState);
  lenientState.ignored.clear();
  return converted;
}
