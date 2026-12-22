import type { IncomingMessage, ServerResponse } from "node:http";
import { ElasticsearchEngine } from "../core/engine.js";
import { badRequest, notFound } from "../core/errors.js";
import { SNAPSHOT_FEATURE_STATES } from "../core/feature-states.js";
import { ilmDurationMilliseconds } from "../core/ilm.js";
import { rollupAggregations, rollupFieldCapabilities } from "../core/rollup.js";
import type { DataTransformRecord, RollupJobRecord } from "../core/types.js";
import { sendCatTable, wildcardMatch } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readJson } from "./request-body.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson } from "./response.js";
import { parseSearchRequest } from "./search-request.js";
import type { HttpContext } from "./server-context.js";
function dataTransformSummary(transform: DataTransformRecord) {
    return {
        id: transform.id,
        version: transform.version,
        create_time: transform.create_time,
        create_time_string: new Date(transform.create_time).toISOString(),
        ...transform.config,
    };
}

function dataTransformStats(transform: DataTransformRecord, context: HttpContext) {
    const checkpoint = transform.last_checkpoint;
    const progress = {
        docs_indexed: checkpoint.docs_indexed,
        docs_processed: checkpoint.docs_processed,
        docs_remaining: 0,
        percent_complete: 100,
        total_docs: checkpoint.total_docs,
    };
    return {
        id: transform.id,
        state: transform.state,
        reason: transform.reason,
        node: {
            id: context.cluster.localNode.id,
            name: context.cluster.localNode.name,
            ephemeral_id: context.cluster.localNode.id,
            transport_address: context.cluster.localNode.transportAddress,
            attributes: context.cluster.localNode.attributes ?? {},
        },
        stats: {
            ...transform.stats,
            delete_time_in_ms: 0,
        },
        checkpointing: {
            last: {
                checkpoint: checkpoint.checkpoint,
                timestamp_millis: checkpoint.timestamp_millis,
                timestamp: new Date(checkpoint.timestamp_millis).toISOString(),
                checkpoint_progress: progress,
                time_upper_bound_millis: checkpoint.timestamp_millis,
                time_upper_bound: new Date(checkpoint.timestamp_millis).toISOString(),
            },
            ...(transform.state === "started" || transform.state === "indexing"
                ? { next: { checkpoint: transform.checkpoint + 1 } }
                : {}),
            changes_last_detected_at: checkpoint.timestamp_millis,
            changes_last_detected_at_string: new Date(checkpoint.timestamp_millis).toISOString(),
            operations_behind: 0,
        },
        health: { status: transform.state === "failed" ? "red" : "green", issues: [] },
    };
}

export async function dispatchDataTransformRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] === "_cat" && parts[1] === "transforms" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const transforms = context.engine.getDataTransforms(parts[2] ?? "_all");
        const rows = transforms.map((transform) => ({
            id: transform.id,
            state: transform.state,
            checkpoint: String(transform.checkpoint),
            documents_processed: String(transform.stats.documents_processed),
            documents_indexed: String(transform.stats.documents_indexed),
            documents_deleted: String(transform.stats.documents_deleted),
            pages_processed: String(transform.stats.pages_processed),
            search_time: String(transform.stats.search_time_in_ms),
            index_time: String(transform.stats.index_time_in_ms),
            frequency: transform.config.frequency ?? "-",
            source_index: Array.isArray(transform.config.source.index) ? transform.config.source.index.join(",") : transform.config.source.index,
            dest_index: transform.config.dest.index,
            reason: transform.reason ?? "-",
        }));
        sendCatTable(response, url, rows, [
            "id", "state", "checkpoint", "documents_processed", "documents_indexed", "documents_deleted", "pages_processed",
            "search_time", "index_time", "frequency", "source_index", "dest_index", "reason",
        ], {
            i: "id", s: "state", c: "checkpoint", dp: "documents_processed", di: "documents_indexed", dd: "documents_deleted",
            pp: "pages_processed", st: "search_time", it: "index_time", f: "frequency", si: "source_index", d: "dest_index", r: "reason",
        });
        return true;
    }
    if (parts[0] !== "_transform")
        return false;
    const [, second, third] = parts;
    if (second === "_preview" && (method === "POST" || method === "GET") && parts.length === 2) {
        const body = await readJson(request, context.maxRequestBytes);
        if (Object.keys(asObject(body) ?? {}).length === 0) {
            const transformId = url.searchParams.get("transform_id");
            if (!transformId)
                throw badRequest("transform preview requires a configuration body");
            const transform = context.engine.getDataTransform(transformId);
            sendJson(response, 200, context.engine.previewDataTransform(transform.config));
            return true;
        }
        sendJson(response, 200, context.engine.previewDataTransform(body));
        return true;
    }
    if (second === "_node_stats" && method === "GET" && parts.length === 2) {
        const transforms = context.engine.getDataTransforms();
        const peekTransform = transforms.find((transform) => transform.state === "started" || transform.state === "indexing");
        const scheduler = {
            registered_transform_count: transforms.filter((transform) => transform.state === "started" || transform.state === "indexing").length,
            ...(peekTransform ? { peek_transform: peekTransform.id } : {}),
        };
        const nodeStats = Object.fromEntries(context.cluster.nodes().map((node) => [node.id, { id: node.id, scheduler }]));
        sendJson(response, 200, { total: { scheduler }, nodes: nodeStats });
        return true;
    }
    if (second === "set_upgrade_mode" && method === "POST" && parts.length === 2) {
        const enabled = queryBooleanParameter(url, "enabled", false);
        await context.engine.setTransformUpgradeMode(enabled);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (second === "_upgrade" && method === "POST" && parts.length === 2) {
        const transforms = context.engine.getDataTransforms();
        sendJson(response, 200, {
            needs_update: 0,
            no_action: transforms.length,
            updated: 0,
        });
        return true;
    }
    if (!second) {
        if (method === "GET" && parts.length === 1) {
            const from = Math.max(0, Number(url.searchParams.get("from") ?? 0) || 0);
            const size = Math.max(0, Math.min(10_000, Number(url.searchParams.get("size") ?? 100) || 0));
            const matches = context.engine.getDataTransforms();
            const transforms = matches.slice(from, from + size);
            sendJson(response, 200, { count: matches.length, transforms: transforms.map(dataTransformSummary) });
            return true;
        }
        return false;
    }
    if (second.startsWith("_") || second === "set_upgrade_mode")
        return false;
    if (third === "_preview" && (method === "GET" || method === "POST") && parts.length === 3) {
        const transform = context.engine.getDataTransform(second);
        sendJson(response, 200, context.engine.previewDataTransform(transform.config));
        return true;
    }
    if (third === "_stats" && method === "GET" && parts.length === 3) {
        const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
        const transforms = context.engine.getDataTransforms(second);
        if (transforms.length === 0 && !allowNoMatch)
            throw notFound("resource_not_found_exception", `transform [${second}] not found`);
        const from = Math.max(0, Number(url.searchParams.get("from") ?? 0) || 0);
        const size = Math.max(0, Math.min(10_000, Number(url.searchParams.get("size") ?? 100) || 0));
        const selected = transforms.slice(from, from + size);
        sendJson(response, 200, { count: transforms.length, transforms: selected.map((transform) => dataTransformStats(transform, context)) });
        return true;
    }
    if (third === "_start" && method === "POST" && parts.length === 3) {
        const transforms = context.engine.getDataTransforms(second);
        if (transforms.length === 0)
            throw notFound("resource_not_found_exception", `transform [${second}] not found`);
        for (const transform of transforms) {
            await context.engine.startDataTransform(transform.id, url.searchParams.get("initial_delay") ?? undefined);
        }
        sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
        return true;
    }
    if (third === "_stop" && method === "POST" && parts.length === 3) {
        const transforms = context.engine.getDataTransforms(second);
        const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
        if (transforms.length === 0 && !allowNoMatch)
            throw notFound("resource_not_found_exception", `transform [${second}] not found`);
        for (const transform of transforms)
            await context.engine.stopDataTransform(transform.id);
        sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
        return true;
    }
    if (third === "_reset" && method === "POST" && parts.length === 3) {
        const transforms = context.engine.getDataTransforms(second);
        if (transforms.length === 0)
            throw notFound("resource_not_found_exception", `transform [${second}] not found`);
        const force = queryBooleanParameter(url, "force", false);
        for (const transform of transforms)
            await context.engine.resetDataTransform(transform.id, force);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (third === "_schedule_now" && method === "POST" && parts.length === 3) {
        const transforms = context.engine.getDataTransforms(second);
        if (transforms.length === 0)
            throw notFound("resource_not_found_exception", `transform [${second}] not found`);
        for (const transform of transforms)
            await context.engine.scheduleDataTransformNow(transform.id);
        sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
        return true;
    }
    if (third === "_update" && method === "POST" && parts.length === 3) {
        await context.engine.updateDataTransform(second, await readJson(request, context.maxRequestBytes));
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (second && parts.length === 2) {
        if (method === "GET") {
            const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
            const transforms = context.engine.getDataTransforms(second);
            if (transforms.length === 0 && !allowNoMatch)
                throw notFound("resource_not_found_exception", `transform [${second}] not found`);
            const from = Math.max(0, Number(url.searchParams.get("from") ?? 0) || 0);
            const size = Math.max(0, Math.min(10_000, Number(url.searchParams.get("size") ?? 100) || 0));
            const selected = transforms.slice(from, from + size);
            sendJson(response, 200, { count: transforms.length, transforms: selected.map(dataTransformSummary) });
            return true;
        }
        if (method === "PUT") {
            await context.engine.putDataTransform(second, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (method === "DELETE") {
            const transforms = context.engine.getDataTransforms(second);
            if (transforms.length === 0)
                throw notFound("resource_not_found_exception", `transform [${second}] not found`);
            const options = {
                force: queryBooleanParameter(url, "force", false),
                deleteDestination: queryBooleanParameter(url, "delete_dest_index", false),
            };
            for (const transform of transforms)
                await context.engine.deleteDataTransform(transform.id, options);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    return false;
}

function rollupJobResponse(job: RollupJobRecord, nodeId: string) {
    return {
        job_id: job.id,
        config: job.config,
        status: {
            job_state: job.state.toUpperCase(),
            current_position: null,
            ...(job.reason ? { reason: job.reason } : {}),
        },
        stats: job.stats,
        ...(job.state === "started" || job.state === "indexing" ? { node_id: nodeId } : {}),
    };
}

function mergeMigrationDefinition(base: Record<string,unknown>, overlay: Record<string,unknown>|ArrayLike<unknown>) {
    const result = structuredClone(base);
    for (const [name, value] of Object.entries(overlay)) {
        const previous = asObject(result[name]);
        const next = asObject(value);
        result[name] = previous && next ? mergeMigrationDefinition(previous, next) : structuredClone(value);
    }
    return result;
}

function migrationReindexStatus(index: string|undefined, context: HttpContext) {
    const stream = context.engine.getDataStreams(index)[0];
    if (!stream)
        throw badRequest("migration reindex supports data streams");
    return context.migrationReindexStatuses.get(stream.name) ?? {
        start_time_millis: 0,
        complete: true,
        total_indices_in_data_stream: stream.indices.length,
        total_indices_requiring_upgrade: 0,
        successes: 0,
        in_progress: [],
        pending: 0,
        errors: [],
    };
}

export async function dispatchMigrationRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [first, second, third, fourth] = parts;
    if (first === "_create_from" && second && third && parts.length === 3 && ["POST", "PUT"].includes(method)) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const settingsOverride = asObject(body.settings_override) ?? {};
        const mappingsOverride = asObject(body.mappings_override) ?? {};
        if (body.settings_override !== undefined && !asObject(body.settings_override)) {
            throw badRequest("create-from [settings_override] must be an object");
        }
        if (body.mappings_override !== undefined && !asObject(body.mappings_override)) {
            throw badRequest("create-from [mappings_override] must be an object");
        }
        if (body.remove_index_blocks !== undefined && typeof body.remove_index_blocks !== "boolean") {
            throw badRequest("create-from [remove_index_blocks] must be a boolean");
        }
        const stream = context.engine.getDataStreams(second, { allowNoMatch: true })[0];
        const sourceIndices = context.engine.listIndices(second).map((index) => index.name);
        const sourceName = stream?.indices.at(-1) ?? (sourceIndices.length === 1 ? sourceIndices[0] : undefined);
        if (!sourceName)
            throw badRequest("create-from requires one source index or data stream");
        const source = context.engine.getIndex(sourceName);
        const settings = mergeMigrationDefinition(source.settings, settingsOverride);
        if (body.remove_index_blocks !== false) {
            for (const name of Object.keys(settings)) {
                if (name.startsWith("index.blocks.") || name.startsWith("blocks."))
                    delete settings[name];
            }
            const indexSettings = asObject(settings.index);
            if (indexSettings?.blocks !== undefined)
                delete indexSettings.blocks;
            if (indexSettings && Object.keys(indexSettings).length === 0)
                delete settings.index;
            const blocks = asObject(settings.blocks);
            if (blocks)
                delete settings.blocks;
        }
        const mappings = mergeMigrationDefinition(source.mappings, mappingsOverride);
        const created = await context.engine.createIndex(third, { settings, mappings });
        sendJson(response, 200, { acknowledged: true, shards_acknowledged: true, index: created.name });
        return true;
    }
    if (first === "_migration" && second === "deprecations" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, {
            cluster_settings: [],
            node_settings: [],
            index_settings: {},
            ml_settings: [],
        });
        return true;
    }
    if (first && second === "_migration" && third === "deprecations" && parts.length === 3 && method === "GET") {
        context.engine.listIndices(first);
        sendJson(response, 200, {
            cluster_settings: [],
            node_settings: [],
            index_settings: {},
            ml_settings: [],
        });
        return true;
    }
    if (first === "_migration" && second === "system_features" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, {
            features: SNAPSHOT_FEATURE_STATES.map(({ name }) => ({
                feature_name: name,
                minimum_index_version: "8000000",
                migration_status: "NO_MIGRATION_NEEDED",
                indices: [],
            })),
        });
        return true;
    }
    if (first === "_migration" && second === "system_features" && parts.length === 2 && method === "POST") {
        sendJson(response, 200, { accepted: true, features: [] });
        return true;
    }
    if (first === "_migration" && second === "reindex" && parts.length === 2 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const source = asObject(body.source);
        if (body.mode !== "upgrade")
            throw badRequest("migration reindex [mode] must be [upgrade]");
        if (typeof source?.index !== "string")
            throw badRequest("migration reindex requires [source.index]");
        const stream = context.engine.getDataStreams(source.index)[0];
        if (!stream)
            throw badRequest("migration reindex supports data streams");
        const status = {
            start_time_millis: Date.now(),
            complete: true,
            total_indices_in_data_stream: stream.indices.length,
            total_indices_requiring_upgrade: 0,
            successes: 0,
            in_progress: [],
            pending: 0,
            errors: [],
        };
        context.migrationReindexStatuses.set(stream.name, status);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (first === "_migration" && second === "reindex" && third && fourth === "_status"
        && parts.length === 4 && method === "GET") {
        sendJson(response, 200, migrationReindexStatus(third, context));
        return true;
    }
    if (first === "_migration" && second === "reindex" && third && fourth === "_cancel"
        && parts.length === 4 && method === "POST") {
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    return false;
}

const BEHAVIORAL_ANALYTICS_STREAM_PREFIX = "behavioral_analytics-events-";

const BEHAVIORAL_ANALYTICS_TEMPLATE_NAME = ".behavioral_analytics-events";

const BEHAVIORAL_ANALYTICS_EVENT_TYPES = new Set(["page_view", "search", "search_click"]);

function behavioralAnalyticsStreamName(collectionName: string) {
    if (!/^[a-z0-9][a-z0-9._-]*$/.test(collectionName)
        || collectionName.length + BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length > 255) {
        throw badRequest(`invalid behavioral analytics collection name [${collectionName}]`);
    }
    return `${BEHAVIORAL_ANALYTICS_STREAM_PREFIX}${collectionName}`;
}

async function ensureBehavioralAnalyticsTemplate(context: HttpContext) {
    const current = context.engine.getIndexTemplates().find(({ name }) => name === BEHAVIORAL_ANALYTICS_TEMPLATE_NAME);
    const matches = current?.index_template.index_patterns.some((pattern) => wildcardMatch(pattern, `${BEHAVIORAL_ANALYTICS_STREAM_PREFIX}collection`)) ?? false;
    if (current && current.index_template.data_stream !== undefined && matches)
        return;
    await context.engine.putIndexTemplate(BEHAVIORAL_ANALYTICS_TEMPLATE_NAME, {
        index_patterns: [`${BEHAVIORAL_ANALYTICS_STREAM_PREFIX}*`],
        priority: 2_147_483_647,
        data_stream: {},
        template: {
            mappings: {
                properties: {
                    "@timestamp": { type: "date" },
                    data_stream: {
                        properties: {
                            type: { type: "keyword" },
                            dataset: { type: "keyword" },
                            namespace: { type: "keyword" },
                        },
                    },
                    event: { properties: { action: { type: "keyword" } } },
                },
            },
        },
    });
}

export async function dispatchBehavioralAnalyticsRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_application" || parts[1] !== "analytics")
        return false;
    if (parts.length === 2 && method === "GET") {
        const responseBody = Object.fromEntries(context.engine.getDataStreams()
            .filter((stream) => stream.name.startsWith(BEHAVIORAL_ANALYTICS_STREAM_PREFIX))
            .map((stream) => [stream.name.slice(BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length), {
                event_data_stream: { name: stream.name },
            }]));
        sendJson(response, 200, responseBody);
        return true;
    }
    if (parts.length === 3 && parts[2] && method === "GET") {
        const collectionName = parts[2];
        const patterns = collectionName.split(",").map((pattern) => pattern.trim()).filter(Boolean);
        if (patterns.length === 0 || patterns.some((pattern) => pattern.length > 255 - BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length
            || !/^[a-z0-9*?._-]+$/.test(pattern))) {
            throw badRequest("invalid behavioral analytics collection selector");
        }
        const collections = context.engine.getDataStreams()
            .filter((stream) => stream.name.startsWith(BEHAVIORAL_ANALYTICS_STREAM_PREFIX))
            .filter((stream) => patterns.some((pattern) => wildcardMatch(pattern, stream.name.slice(BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length))));
        if (collections.length === 0 && patterns.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
            throw notFound("resource_not_found_exception", `behavioral analytics collection [${collectionName}] not found`);
        }
        sendJson(response, 200, Object.fromEntries(collections.map((stream) => [
            stream.name.slice(BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length),
            { event_data_stream: { name: stream.name } },
        ])));
        return true;
    }
    if (parts.length === 3 && parts[2] && method === "PUT") {
        const collectionName = parts[2];
        const streamName = behavioralAnalyticsStreamName(collectionName);
        await ensureBehavioralAnalyticsTemplate(context);
        if (!context.engine.getDataStreams().some((stream) => stream.name === streamName)) {
            try {
                await context.engine.createDataStream(streamName);
            }
            catch (error) {
                if (!context.engine.getDataStreams().some((stream) => stream.name === streamName))
                    throw error;
            }
        }
        sendJson(response, 200, { acknowledged: true, name: collectionName });
        return true;
    }
    if (parts.length === 3 && parts[2] && method === "DELETE") {
        const collectionName = parts[2];
        const streamName = behavioralAnalyticsStreamName(collectionName);
        if (!context.engine.getDataStreams().some((stream) => stream.name === streamName)) {
            throw notFound("resource_not_found_exception", `behavioral analytics collection [${collectionName}] not found`);
        }
        await context.engine.deleteDataStream(streamName);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (parts.length === 5 && parts[2] && parts[3] === "event" && parts[4] && method === "POST") {
        const collectionName = parts[2];
        const streamName = behavioralAnalyticsStreamName(collectionName);
        const eventType = parts[4];
        if (!BEHAVIORAL_ANALYTICS_EVENT_TYPES.has(eventType)) {
            throw badRequest(`unknown behavioral analytics event type [${eventType}]`);
        }
        if (!context.engine.getDataStreams().some((stream) => stream.name === streamName)) {
            throw notFound("resource_not_found_exception", `behavioral analytics collection [${collectionName}] not found`);
        }
        const payload = asObject(await readJson(request, context.maxRequestBytes));
        if (!payload)
            throw badRequest("behavioral analytics event payload must be an object");
        const search = asObject(payload.search);
        if ((eventType === "search" || eventType === "search_click")
            && (typeof search?.query !== "string" || search.query.length === 0)) {
            throw badRequest(`behavioral analytics [${eventType}] event requires [search.query]`);
        }
        if ((eventType === "page_view" || eventType === "search_click")
            && !asObject(payload.document) && !asObject(payload.page)) {
            throw badRequest(`behavioral analytics [${eventType}] event requires [document] or [page]`);
        }
        const timestamp = payload["@timestamp"];
        if (timestamp !== undefined && !(typeof timestamp === "number" && Number.isFinite(timestamp))
            && !(typeof timestamp === "string" && Number.isFinite(Date.parse(timestamp)))) {
            throw badRequest("behavioral analytics [@timestamp] must be a valid date or epoch-millisecond value");
        }
        const debug = queryBooleanParameter(url, "debug", false);
        const eventDocument = {
            ...payload,
            "@timestamp": timestamp ?? Date.now(),
            data_stream: { type: "behavioral_analytics", dataset: "events", namespace: collectionName },
            event: { ...(asObject(payload.event) ?? {}), action: eventType },
        };
        const indexed = await context.engine.indexDocument(streamName, undefined, eventDocument);
        sendJson(response, 200, {
            accepted: true,
            ...(debug ? { event: { collection_name: collectionName, event_type: eventType, id: indexed._id, data_stream: streamName } } : {}),
        });
        return true;
    }
    throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
}

function rollupCapabilitiesResponse(jobs: RollupJobRecord[]) {
    const response: Record<string, { rollup_jobs: unknown[] }> = {};
    for (const job of jobs) {
        const entry = response[job.config.index_pattern] ?? { rollup_jobs: [] };
        entry.rollup_jobs.push({
            job_id: job.id,
            rollup_index: job.config.rollup_index,
            index_pattern: job.config.index_pattern,
            fields: rollupFieldCapabilities(job.config),
        });
        response[job.config.index_pattern] = entry;
    }
    return response;
}

function rollupIndexCapabilitiesResponse(jobs: RollupJobRecord[]) {
    const response: Record<string, { rollup_jobs: Array<Record<string, unknown>> }> = {};
    for (const job of jobs) {
        const entry = response[job.config.rollup_index] ?? { rollup_jobs: [] };
        entry.rollup_jobs.push({
            job_id: job.id,
            rollup_index: job.config.rollup_index,
            index_pattern: job.config.index_pattern,
            fields: rollupFieldCapabilities(job.config),
        });
        response[job.config.rollup_index] = entry;
    }
    return response;
}

function readAllRollupSearchDocuments(engine: ElasticsearchEngine, indices: string|undefined, query: unknown) {
    let page = engine.search(indices, { query, size: 10_000, scroll: "1m", _source: true });
    const scrollId = page._scroll_id;
    const documents = [];
    try {
        while (true) {
            for (const hit of page.hits.hits)
                if (hit._source)
                    documents.push(hit._source);
            if (!scrollId || page.hits.hits.length === 0)
                break;
            page = engine.scroll(scrollId, "1m");
        }
    }
    finally {
        if (scrollId)
            engine.clearScroll(scrollId);
    }
    return documents;
}

export async function dispatchRollupRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [first, second, third, fourth] = parts;
    if (first === "_rollup" && second === "job") {
        if ((parts.length === 2 || parts.length === 3) && (method === "GET" || method === "HEAD")) {
            const jobs = context.engine.getRollupJobs(third ?? "_all");
            sendJson(response, 200, { jobs: jobs.map((job) => rollupJobResponse(job, context.cluster.localNode.id)) });
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            await context.engine.putRollupJob(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            await context.engine.deleteRollupJob(third);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_start" && method === "POST") {
            await context.engine.startRollupJob(third);
            sendJson(response, 200, { started: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_stop" && method === "POST") {
            const waitForCompletion = queryBooleanParameter(url, "wait_for_completion", false);
            if (url.searchParams.has("timeout") && ilmDurationMilliseconds(url.searchParams.get("timeout")) === undefined) {
                throw badRequest("invalid rollup stop [timeout]");
            }
            await context.engine.stopRollupJob(third);
            sendJson(response, 200, { stopped: waitForCompletion });
            return true;
        }
        return false;
    }
    if (first === "_rollup" && second === "data" && (parts.length === 2 || parts.length === 3) && method === "GET") {
        sendJson(response, 200, rollupCapabilitiesResponse(context.engine.getRollupCapabilities(third ?? "_all")));
        return true;
    }
    if (first && second === "_rollup" && third === "data" && parts.length === 3 && method === "GET") {
        sendJson(response, 200, rollupIndexCapabilitiesResponse(context.engine.getRollupIndexCapabilities(first)));
        return true;
    }
    if (first && second === "_rollup_search" && parts.length === 2 && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const rawBody = method === "GET" && !hasBody ? {} : await readJson(request, context.maxRequestBytes);
        const searchRequest = parseSearchRequest(rawBody, url);
        if (searchRequest.size !== undefined && searchRequest.size !== 0) {
            throw badRequest("rollup search only supports [size: 0]");
        }
        for (const unsupported of ["highlight", "suggest", "post_filter", "profile", "explain"]) {
            if (Object.hasOwn(searchRequest, unsupported))
                throw badRequest("rollup search does not support [" + unsupported + "]");
        }
        if (first === "_all" || first.split(",").includes("_all"))
            throw badRequest("rollup search requires an explicit index or index pattern");
        const targetIndices = context.engine.listIndices(first).map((index) => index.name);
        if (targetIndices.length === 0)
            throw notFound("index_not_found_exception", "no indices match [" + first + "]");
        const rollupJobs = context.engine.getRollupIndexCapabilities(first);
        const rollupIndices = [...new Set(rollupJobs.map((job) => job.config.rollup_index))]
            .filter((index) => targetIndices.includes(index));
        if (rollupIndices.length > 1)
            throw badRequest("rollup search can target at most one rollup index");
        const rawIndices = targetIndices.filter((index) => !rollupIndices.includes(index));
        const query = searchRequest.query ?? { match_all: {} };
        const documents = [
            ...(rollupIndices.length > 0 ? readAllRollupSearchDocuments(context.engine, rollupIndices.join(","), query) : []),
            ...(rawIndices.length > 0 ? readAllRollupSearchDocuments(context.engine, rawIndices.join(","), query) : []),
        ];
        const aggregations = searchRequest.aggs ?? searchRequest.aggregations;
        const responseBody = {
            took: 0,
            timed_out: false,
            _shards: {
                total: context.engine.shardCount(first),
                successful: context.engine.shardCount(first),
                skipped: 0,
                failed: 0,
            },
            hits: {
                total: url.searchParams.get("rest_total_hits_as_int") === "true" ? 0 : { value: 0, relation: "eq" },
                max_score: null,
                hits: [],
            },
            ...(aggregations ? { aggregations: rollupAggregations(aggregations, documents) } : {}),
        };
        sendJson(response, 200, responseBody);
        return true;
    }
    return false;
}
