import type { IncomingMessage, ServerResponse } from "node:http";
import { analyzedTokens } from "../core/analysis.js";
import type { QueryDocumentSnapshot } from "../core/engine.js";
import { badRequest } from "../core/errors.js";
import { eqlDurationMilliseconds } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readJson } from "./request-body.js";
import { sendJson } from "./response.js";
import type { HttpContext } from "./server-context.js";
type GraphDocument = Pick<QueryDocumentSnapshot, "_index" | "_id" | "_source">;

export async function dispatchGraphExploreRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (!parts[0] || parts[1] !== "_graph" || parts[2] !== "explore" || parts.length !== 3 || !["GET", "POST"].includes(method))
        return false;
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const vertexDefinitions = Array.isArray(body.vertices) ? body.vertices.map(asObject) : [];
    if (vertexDefinitions.length === 0 || vertexDefinitions.some((definition) => typeof definition?.field !== "string")) {
        throw badRequest("graph exploration requires at least one vertex definition with a [field]");
    }
    if (body.controls !== undefined && !asObject(body.controls))
        throw badRequest("[controls] must be an object");
    const controls = asObject(body.controls) ?? {};
    if (controls.use_significance !== undefined && typeof controls.use_significance !== "boolean") {
        throw badRequest("[controls.use_significance] must be a boolean");
    }
    const rawSampleSize = Number(controls.sample_size ?? 100);
    if (!Number.isSafeInteger(rawSampleSize) || rawSampleSize < 1)
        throw badRequest("[controls.sample_size] must be a positive integer");
    const sampleSize = Math.min(10_000, rawSampleSize);
    const useSignificance = typeof controls.use_significance === "boolean" ? controls.use_significance : true;
    const diversity = asObject(controls.sample_diversity);
    if (controls.sample_diversity !== undefined && (!diversity || typeof diversity.field !== "string")) {
        throw badRequest("[controls.sample_diversity] requires a [field]");
    }
    const maxDocsPerValue = diversity === undefined ? undefined : Number(diversity.max_docs_per_value);
    if (maxDocsPerValue !== undefined && (!Number.isSafeInteger(maxDocsPerValue) || maxDocsPerValue < 1)) {
        throw badRequest("[controls.sample_diversity.max_docs_per_value] must be a positive integer");
    }
    const timeoutValue = controls.timeout ?? url.searchParams.get("timeout");
    const timeout = timeoutValue === null || timeoutValue === undefined ? 30_000 : eqlDurationMilliseconds(timeoutValue, 30_000);
    const startedAt = Date.now();
    const index = parts[0];
    const routing = url.searchParams.get("routing") ?? undefined;
    let timedOut = false;
    const checkTimeout = () => {
        if (Date.now() - startedAt >= timeout)
            timedOut = true;
        return timedOut;
    };
    const mappingsByIndex = new Map();
    for (const [name, value] of Object.entries(context.engine.getMappings(index))) {
        const mapping = asObject(asObject(value)?.mappings);
        if (mapping)
            mappingsByIndex.set(name, mapping);
    }
    const settingsByIndex = new Map();
    for (const [name, value] of Object.entries(context.engine.getSettings(index))) {
        const settings = asObject(asObject(value)?.settings);
        const indexSettings = asObject(settings?.index);
        if (indexSettings)
            settingsByIndex.set(name, indexSettings);
    }
    const fieldConfiguration = (indexName: string, field: string) => {
        let mapping = mappingsByIndex.get(indexName);
        if (!mapping)
            return { sourceField: field };
        const sourceSegments = [];
        for (const segment of field.split(".").filter(Boolean)) {
            const property = asObject(asObject(mapping.properties)?.[segment]);
            if (property) {
                sourceSegments.push(segment);
                mapping = property;
                continue;
            }
            const multiField = asObject(asObject(mapping.fields)?.[segment]);
            if (multiField) {
                mapping = multiField;
                continue;
            }
            return { sourceField: field };
        }
        return { sourceField: sourceSegments.join("."), mapping };
    };
    const documentKey = (doc: Pick<QueryDocumentSnapshot, "_index" | "_id" | "_source">) => `${doc._index}\u0000${doc._id}`;
    const valuesAt = (source: Record<string, unknown>, field: string, indexName: string) => {
        const configuration = fieldConfiguration(indexName, field);
        let current = [source];
        for (const segment of configuration.sourceField.split(".").filter(Boolean)) {
            current = current.flatMap((value) => {
                if (Array.isArray(value))
                    return value;
                const object = asObject(value);
                return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
            });
        }
        const rawValues = current.flatMap((value) => Array.isArray(value) ? value : [value])
            .filter((value) => typeof value === "string" || typeof value === "number" || typeof value === "boolean");
        if (configuration.mapping?.type !== "text" && configuration.mapping?.type !== "match_only_text"
            && configuration.mapping?.type !== "search_as_you_type")
            return rawValues.map(String);
        const analyzer = String(configuration.mapping.analyzer ?? "standard");
        const settings = settingsByIndex.get(indexName) ?? {};
        return rawValues.flatMap((value) => analyzedTokens(String(value), analyzer, [], settings).map((token) => token.token));
    };
    const queryHits = (query: unknown, requestedSize = sampleSize, applyDiversity = true) => {
        if (checkTimeout())
            return [];
        const searchSize = maxDocsPerValue !== undefined && applyDiversity
            ? Math.min(10_000, requestedSize * maxDocsPerValue)
            : requestedSize;
        const result = context.engine.search(index, {
            query: asObject(query) ?? { match_all: {} },
            size: searchSize,
            ...(routing === undefined ? {} : { routing }),
        });
        const hits = result.hits.hits.flatMap((hit) => hit._source === undefined ? [] : [{ _index: hit._index, _id: hit._id, _source: hit._source }]);
        if (checkTimeout())
            return hits.slice(0, requestedSize);
        if (maxDocsPerValue === undefined || !applyDiversity || typeof diversity?.field !== "string")
            return hits.slice(0, requestedSize);
        const counts = new Map();
        const selected = [];
        for (const hit of hits) {
            const keyValue = valuesAt(hit._source, diversity.field, hit._index)[0];
            const key = keyValue === undefined ? `missing:${documentKey(hit)}` : `${hit._index}\u0000${keyValue}`;
            const count = counts.get(key) ?? 0;
            if (count >= maxDocsPerValue)
                continue;
            counts.set(key, count + 1);
            selected.push(hit);
            if (selected.length >= requestedSize)
                break;
        }
        return selected;
    };
    const seedDocs = queryHits(body.query);
    const allDocs = useSignificance ? queryHits({ match_all: {} }, 10_000, false) : seedDocs;
    const vertexIndices = new Map<string, number>();
    const vertexDocs = new Map<number, Map<string, GraphDocument>>();
    const vertices: Array<{field: string; term: string; weight: number; depth: number}> = [];
    const connections = new Map<string, {source: number; target: number; weight: number; doc_count: number}>();
    const countsFor = (field: string, docs: GraphDocument[]) => {
        const counts = new Map<string, {count: number; docs: Map<string, GraphDocument>}>();
        for (const doc of docs) {
            if (checkTimeout())
                break;
            for (const term of new Set(valuesAt(doc._source, field, doc._index))) {
                const entry = counts.get(term) ?? { count: 0, docs: new Map() };
                entry.count += 1;
                entry.docs.set(documentKey(doc), doc);
                counts.set(term, entry);
            }
        }
        return counts;
    };
    const candidatesFor = (definition: Record<string,unknown>, docs: GraphDocument[]) => {
        const field = String(definition.field ?? "");
        const minCountValue = Number(definition.min_doc_count ?? 3);
        const sizeValue = Number(definition.size ?? 5);
        if (!Number.isSafeInteger(minCountValue) || minCountValue < 0)
            throw badRequest(`[${field}.min_doc_count] must be a non-negative integer`);
        if (!Number.isSafeInteger(sizeValue) || sizeValue < 0)
            throw badRequest(`[${field}.size] must be a non-negative integer`);
        const shardMinCount = Number(definition.shard_min_doc_count ?? 2);
        if (!Number.isSafeInteger(shardMinCount) || shardMinCount < 0)
            throw badRequest(`[${field}.shard_min_doc_count] must be a non-negative integer`);
        if (definition.exclude !== undefined && (!Array.isArray(definition.exclude) || definition.exclude.some((term) => typeof term !== "string"))) {
            throw badRequest(`[${field}.exclude] must be an array of strings`);
        }
        if (definition.include !== undefined && (!Array.isArray(definition.include) || definition.include.some((entry: unknown) => {
            const include = asObject(entry);
            return !include || typeof include.term !== "string" || include.boost !== undefined && !Number.isFinite(Number(include.boost));
        })))
            throw badRequest(`[${field}.include] must contain terms with finite boosts`);
        const excluded = new Set(Array.isArray(definition.exclude) ? definition.exclude : []);
        const includes = Array.isArray(definition.include) ? definition.include.map(asObject).filter((entry) => entry !== undefined) : [];
        const counts = countsFor(field, docs);
        const candidates = includes.length > 0
            ? includes.flatMap((entry) => {
                const count = counts.get(String(entry.term));
                if (!count)
                    return [];
                const boost = Number(entry.boost ?? 1);
                if (!Number.isFinite(boost))
                    throw badRequest(`[${field}.include.boost] must be a finite number`);
                return [{ term: String(entry.term), ...count, boost }];
            })
            : [...counts].map(([term, count]) => ({ term, ...count, boost: 1 }));
        return candidates
            .filter((entry) => entry.count >= minCountValue && !excluded.has(entry.term))
            .sort((left, right) => right.count - left.count || left.term.localeCompare(right.term))
            .slice(0, Math.min(10_000, sizeValue));
    };
    const addVertex = (field: string, term: string, weight: number, depth: number, docs: Iterable<readonly [string, GraphDocument]>) => {
        const key = `${field}\u0000${term}`;
        let indexValue = vertexIndices.get(key);
        if (indexValue === undefined) {
            indexValue = vertices.length;
            vertexIndices.set(key, indexValue);
            vertices.push({ field, term, weight, depth });
            vertexDocs.set(indexValue, new Map(docs));
        }
        else {
            const current = vertices[indexValue]!;
            current.weight = Math.max(current.weight, weight);
            current.depth = Math.min(current.depth, depth);
            const currentDocs = vertexDocs.get(indexValue)!;
            for (const [docKey, doc] of docs)
                currentDocs.set(docKey, doc);
        }
        return indexValue;
    };
    const globalTermCounts = new Map<string, Map<string, number>>();
    const globalTermCount = (field: string, term: string) => {
        let counts = globalTermCounts.get(field);
        if (!counts) {
            counts = new Map();
            for (const doc of allDocs) {
                if (checkTimeout())
                    break;
                for (const value of new Set(valuesAt(doc._source, field, doc._index)))
                    counts.set(value, (counts.get(value) ?? 0) + 1);
            }
            globalTermCounts.set(field, counts);
        }
        return counts.get(term) ?? 0;
    };
    const vertexWeight = (field: string, term: string, count: number, scopeSize: number, boost = 1) => {
        if (!useSignificance)
            return count * boost;
        const globalCount = globalTermCount(field, term);
        return count * boost * Math.log1p(((count + 1) * (allDocs.length + 1)) / ((globalCount + 1) * (scopeSize + 1)));
    };
    const addDefinitions = (definitions: (Record<string,unknown>|undefined)[], docs: GraphDocument[], depth: number) => {
        const indices = [];
        for (const definition of definitions) {
            if (checkTimeout())
                break;
            if (!definition || typeof definition.field !== "string")
                continue;
            const field = definition.field;
            for (const entry of candidatesFor(definition, docs)) {
                if (checkTimeout())
                    break;
                indices.push(addVertex(field, entry.term, vertexWeight(field, entry.term, entry.count, docs.length, entry.boost), depth, entry.docs));
            }
        }
        return [...new Set(indices)];
    };
    const rootVertices = addDefinitions(vertexDefinitions, seedDocs, 0);
    const processHop = (sourceIndices: number[], hopValue: unknown, depth: number) => {
        const hop = asObject(hopValue);
        if (!hop || !Array.isArray(hop.vertices))
            throw badRequest("each graph [connections] hop requires a [vertices] array");
        const nextIndices = new Set<number>();
        let allowedDocs: Set<string> | undefined;
        if (hop.query !== undefined)
            allowedDocs = new Set(queryHits(hop.query).map(documentKey));
        for (const sourceIndex of sourceIndices) {
            if (checkTimeout())
                break;
            const source = vertices[sourceIndex];
            if (!source)
                continue;
            const sourceDocs = [...(vertexDocs.get(sourceIndex)?.values() ?? [])]
                .filter((doc) => allowedDocs === undefined || allowedDocs.has(documentKey(doc)));
            const targetDefinitions = hop.vertices.map(asObject);
            for (const definition of targetDefinitions) {
                if (checkTimeout())
                    break;
                if (!definition || typeof definition.field !== "string" || definition.field.length === 0) {
                    throw badRequest("each graph hop vertex requires a [field]");
                }
                const targetField = definition.field;
                for (const entry of candidatesFor(definition, sourceDocs)) {
                    if (checkTimeout())
                        break;
                    const weight = vertexWeight(targetField, entry.term, entry.count, sourceDocs.length, entry.boost);
                    const targetIndex = addVertex(targetField, entry.term, weight, depth, entry.docs);
                    nextIndices.add(targetIndex);
                    const edgeKey = `${sourceIndex}\u0000${targetIndex}`;
                    const prior = connections.get(edgeKey);
                    connections.set(edgeKey, {
                        source: sourceIndex,
                        target: targetIndex,
                        weight: Math.max(prior?.weight ?? 0, weight),
                        doc_count: Math.max(prior?.doc_count ?? 0, entry.count),
                    });
                }
            }
        }
        if (!checkTimeout() && hop.connections && nextIndices.size > 0)
            processHop([...nextIndices], hop.connections, depth + 1);
    };
    if (body.connections !== undefined)
        processHop(rootVertices, body.connections, 1);
    const took = Math.max(0, Date.now() - startedAt);
    sendJson(response, 200, {
        took,
        timed_out: timedOut || took > timeout,
        failures: [],
        vertices,
        connections: [...connections.values()],
    });
    return true;
}
