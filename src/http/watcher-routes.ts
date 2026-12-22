import type { IncomingMessage, ServerResponse } from "node:http";
import { badRequest } from "../core/errors.js";
import type { WatcherRecord } from "../core/types.js";
import {
  executeWatcher,
  matchesWatcherQuery,
  watcherQueryRecord,
  watcherRecordResponse,
} from "../core/watcher-runtime.js";
import { createWatcherRecord } from "../core/watcher.js";
import { optionalQueryInteger, watchExecutionBoolean } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readJson } from "./request-body.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson } from "./response.js";
import type { HttpContext, HttpPrincipal } from "./server-context.js";
export async function dispatchWatcherRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[], principal: HttpPrincipal | undefined) {
    if (parts[0] !== "_watcher")
        return false;
    const [, resource, id, operation, actionId] = parts;
    if (resource === "settings" && parts.length === 2) {
        if (method === "GET") {
            sendJson(response, 200, context.engine.getWatcherSettings());
            return true;
        }
        if (method === "PUT") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("Watcher settings must be an object");
            const current = context.engine.getWatcherSettings();
            const index = { ...current.index };
            const submitted = asObject(body.index) ?? body;
            for (const [rawKey, value] of Object.entries(submitted)) {
                const key = rawKey.startsWith("index.") ? rawKey.slice("index.".length) : rawKey;
                const allowed = key === "auto_expand_replicas" || key === "number_of_replicas"
                    || key.startsWith("routing.allocation.exclude.")
                    || key.startsWith("routing.allocation.include.")
                    || key.startsWith("routing.allocation.require.");
                if (!allowed || key === "routing.allocation.include._tier_preference") {
                    throw badRequest(`Watcher index setting [index.${key}] cannot be updated`);
                }
                if (key === "number_of_replicas" && (!Number.isInteger(value) || Number(value) < 0)) {
                    throw badRequest("[index.number_of_replicas] must be a non-negative integer");
                }
                if (typeof value !== "string" && key !== "number_of_replicas") {
                    throw badRequest(`[index.${key}] must be a string`);
                }
                index[key] = value;
            }
            await context.engine.setWatcherSettings({ index });
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    if (resource === "_start" && parts.length === 2 && method === "POST") {
        await context.engine.setWatcherServiceState("started");
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (resource === "_stop" && parts.length === 2 && method === "POST") {
        await context.engine.setWatcherServiceState("stopped");
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if ((resource === "stats" && (parts.length === 2 || parts.length === 3)) && method === "GET") {
        const pathMetric = parts.length === 3 ? id : undefined;
        const requestedMetric = pathMetric ?? url.searchParams.get("metric") ?? "";
        const allowedMetrics = new Set(["_all", "all", "queued_watches", "current_watches", "pending_watches"]);
        const metrics = requestedMetric.split(",").map((entry) => entry.trim()).filter(Boolean);
        const unknownMetric = metrics.find((entry) => !allowedMetrics.has(entry));
        if (unknownMetric)
            throw badRequest(`unknown Watcher metric [${unknownMetric}]`);
        const includeAll = metrics.some((entry) => entry === "_all" || entry === "all");
        const nodes = context.cluster.nodes();
        const watches = context.engine.getWatchers();
        const stats = nodes.map((node) => ({
            node_id: node.id,
            watch_count: watches.length,
            watcher_state: context.engine.getWatcherServiceState(),
            execution_thread_pool: { size: 1_000, max_size: 1, queue_size: 0 },
            ...(includeAll || metrics.includes("current_watches") ? { current_watches: [] } : {}),
            ...(includeAll || metrics.includes("queued_watches") || metrics.includes("pending_watches") ? { queued_watches: [] } : {}),
        }));
        sendJson(response, 200, {
            _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
            cluster_name: context.cluster.clusterName,
            manually_stopped: context.engine.getWatcherServiceState() === "stopped",
            stats,
        });
        return true;
    }
    if (resource === "_query" && id === "watches" && parts.length === 3 && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const query = body.query ?? { match_all: {} };
        const matches = context.engine.getWatchers().filter((watcher) => matchesWatcherQuery(watcher, query));
        const sortValue = body.sort ?? [{ _id: "asc" }];
        const sortDefinitions = (Array.isArray(sortValue) ? sortValue : [sortValue]).flatMap((entry) => {
            const sort = asObject(entry);
            if (!sort)
                return [];
            return Object.entries(sort).map(([field, rawOrder]) => {
                const orderValue = asObject(rawOrder)?.order ?? rawOrder;
                return { field, direction: String(orderValue).toLowerCase() === "desc" ? -1 : 1 };
            });
        });
        if (sortDefinitions.length === 0)
            throw badRequest("[sort] must contain at least one sort field");
        const valueForSort = (watcher: WatcherRecord, field: string) => field === "_id"
            ? watcher.id
            : field === "_seq_no" ? watcher.seq_no
                : field === "_primary_term" ? watcher.primary_term
                    : nestedWatcherMetadataValue(watcher, field);
        matches.sort((left, right) => {
            for (const { field, direction } of sortDefinitions) {
                const a = valueForSort(left, field);
                const b = valueForSort(right, field);
                const order = typeof a === "number" && typeof b === "number" ? a - b : String(a ?? "").localeCompare(String(b ?? ""));
                if (order !== 0)
                    return order * direction;
            }
            return left.id.localeCompare(right.id);
        });
        const fromValue = Number(body.from ?? 0);
        const sizeValue = Number(body.size ?? 10);
        if (!Number.isInteger(fromValue) || fromValue < 0)
            throw badRequest("[from] must be a non-negative integer");
        if (!Number.isInteger(sizeValue) || sizeValue < 0)
            throw badRequest("[size] must be a non-negative integer");
        let from = fromValue;
        if (Array.isArray(body.search_after)) {
            const cursor = body.search_after;
            const after = matches.findIndex((watcher) => {
                for (let index = 0; index < sortDefinitions.length; index += 1) {
                    const order = sortDefinitions[index]!;
                    const a = valueForSort(watcher, order.field);
                    const b = cursor[index];
                    const compared = typeof a === "number" && typeof b === "number" ? a - b : String(a ?? "").localeCompare(String(b ?? ""));
                    if (compared !== 0)
                        return compared * order.direction > 0;
                }
                return false;
            });
            from = after < 0 ? matches.length : after;
        }
        const watches = matches.slice(from, from + Math.min(sizeValue, 10_000)).map(watcherQueryRecord);
        sendJson(response, 200, { count: matches.length, watches });
        return true;
    }
    if (resource === "watch" && id === "_execute" && parts.length === 3 && ["POST", "PUT"].includes(method)) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const definition = asObject(body.watch);
        if (!definition)
            throw badRequest("inline watch execution requires [watch]");
        const watchId = typeof body.watch_id === "string" ? body.watch_id : "_inline";
        if (watchExecutionBoolean(body.record_execution, url, "record_execution", false)) {
            throw badRequest("[record_execution] cannot be enabled for an inline watch");
        }
        const stored = createWatcherRecord(watchId, definition);
        const run = await executeWatcher(context.engine, stored, watcherExecutionOptions(context, principal, body, url, false));
        sendJson(response, 200, { _id: run.id, watch_record: run.watch_record });
        return true;
    }
    if (resource === "watch" && id && parts.length === 4 && operation === "_execute" && ["POST", "PUT"].includes(method)) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const current = context.engine.getWatcher(id);
        const inlineOverride = asObject(body.watch);
        if (inlineOverride && watchExecutionBoolean(body.record_execution, url, "record_execution", false)) {
            throw badRequest("[record_execution] cannot be enabled when [watch] is provided");
        }
        const stored = inlineOverride ? createWatcherRecord(id, inlineOverride) : current;
        const recordExecution = watchExecutionBoolean(body.record_execution, url, "record_execution", false);
        const run = await executeWatcher(context.engine, stored, watcherExecutionOptions(context, principal, body, url, recordExecution));
        sendJson(response, 200, { _id: run.id, watch_record: run.watch_record });
        return true;
    }
    if (resource === "watch" && id && parts.length === 4 && ["_ack", "_activate", "_deactivate"].includes(operation ?? "")
        && ["POST", "PUT"].includes(method)) {
        if (operation === "_ack") {
            const watcher = await context.engine.acknowledgeWatcher(id, actionId);
            sendJson(response, 200, { status: watcher.status });
            return true;
        }
        const watcher = await context.engine.setWatcherActivation(id, operation === "_activate");
        sendJson(response, 200, { status: watcher.status });
        return true;
    }
    if (resource === "watch" && id && parts.length === 5 && operation === "_ack" && actionId && ["POST", "PUT"].includes(method)) {
        const watcher = await context.engine.acknowledgeWatcher(id, actionId);
        sendJson(response, 200, { status: watcher.status });
        return true;
    }
    if (resource === "watch" && id && parts.length === 3) {
        if (method === "GET") {
            sendJson(response, 200, watcherRecordResponse(context.engine.getWatcher(id)));
            return true;
        }
        if (method === "PUT" || method === "POST") {
            const definition = await readJson(request, context.maxRequestBytes);
            const active = url.searchParams.has("active") ? queryBooleanParameter(url, "active", true) : undefined;
            const ifSeqNo = optionalQueryInteger(url, "if_seq_no");
            const ifPrimaryTerm = optionalQueryInteger(url, "if_primary_term");
            const version = optionalQueryInteger(url, "version");
            const saved = await context.engine.putWatcher(id, definition, {
                ...(active === undefined ? {} : { active }),
                ...(ifSeqNo === undefined ? {} : { ifSeqNo }),
                ...(ifPrimaryTerm === undefined ? {} : { ifPrimaryTerm }),
                ...(version === undefined ? {} : { version }),
            });
            sendJson(response, 200, {
                created: saved.created,
                _id: id,
                _version: saved.watch.version,
                _seq_no: saved.watch.seq_no,
                _primary_term: saved.watch.primary_term,
            });
            return true;
        }
        if (method === "DELETE") {
            const deleted = await context.engine.deleteWatcher(id);
            sendJson(response, 200, { found: deleted.found, _id: deleted.id, _version: deleted.version });
            return true;
        }
    }
    return false;
}

function nestedWatcherMetadataValue(watcher: WatcherRecord, field: string) {
    const metadata = asObject(watcher.watch.metadata) ?? {};
    return field.split(".").reduce<unknown>((value, key) => asObject(value)?.[key], metadata);
}

function watcherExecutionOptions(context: HttpContext, principal: HttpPrincipal | undefined, body: Record<string,unknown>, url: URL, recordExecution: boolean) {
    const rawActionModes = body.action_modes === undefined ? undefined : asObject(body.action_modes);
    if (body.action_modes !== undefined && !rawActionModes)
        throw badRequest("[action_modes] must be an object");
    const allowedActionModes = new Set(["simulate", "force_simulate", "execute", "force_execute", "skip"]);
    for (const [actionId, mode] of Object.entries(rawActionModes ?? {})) {
        if (typeof mode !== "string" || !allowedActionModes.has(mode))
            throw badRequest(`unsupported action mode for [${actionId}]`);
    }
    const actionModes = rawActionModes as Record<string, string> | undefined;
    const alternativeInput = asObject(body.alternative_input);
    const triggerData = asObject(body.trigger_data);
    const ignoreCondition = watchExecutionBoolean(body.ignore_condition, url, "ignore_condition", false);
    return {
        ...(actionModes ? { actionModes } : {}),
        ...(alternativeInput ? { alternativeInput } : {}),
        ignoreCondition,
        recordExecution,
        ...(body.simulated_actions === undefined ? {} : { simulatedActions: body.simulated_actions }),
        ...(triggerData ? { triggerData } : {}),
        ...(principal ? { user: principal.username } : {}),
        nodeId: context.cluster.localNode.id,
    };
}
