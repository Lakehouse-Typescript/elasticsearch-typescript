import { randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { ApiError, badRequest, conflict, notFound } from "../core/errors.js";
import type { ConnectorRecord, ConnectorSyncJobRecord } from "../core/types.js";
import { wildcardMatch } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readJson } from "./request-body.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson } from "./response.js";
import type { HttpContext } from "./server-context.js";
export async function dispatchConnectorRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_connector")
        return false;
    const now = () => new Date().toISOString();
    const readObjectBody = async () => {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("connector request body must be an object");
        return body;
    };
    const pageValue = (name: string, fallback: number) => {
        const value = url.searchParams.get(name);
        if (value === null)
            return fallback;
        const parsed = Number(value);
        if (!Number.isSafeInteger(parsed) || parsed < 0)
            throw badRequest(`[${name}] must be a non-negative integer`);
        return parsed;
    };
    const csv = (name: string) => (url.searchParams.get(name) ?? "")
        .split(",").map((item) => item.trim()).filter(Boolean);
    const matchesAny = (filters: string[], value: string) => filters.length === 0
        || filters.some((filter: string) => wildcardMatch(filter, value));
    const schedule = () => Object.fromEntries(["full", "incremental", "access_control"].map((key) => [key, {
            enabled: false,
            interval: "0 0 0 * * ?",
        }]));
    const defaultFiltering = () => {
        const rules = { advanced_snippet: { value: {} }, rules: [] };
        return {
            active: structuredClone(rules),
            draft: structuredClone(rules),
            validation: { errors: [], state: "valid" },
        };
    };
    const createConnector = (id: string, body: Record<string, unknown>): ConnectorRecord => {
        const isNative = body.is_native === true;
        const connector: ConnectorRecord = {
            id,
            configuration: {},
            custom_scheduling: {},
            deleted: false,
            features: {
                document_level_security: { enabled: false },
                incremental_sync: { enabled: false },
                native_connector_api_keys: { enabled: false },
                sync_rules: { advanced: { enabled: false }, basic: { enabled: false } },
            },
            filtering: [defaultFiltering()],
            index_name: null,
            is_native: isNative,
            last_deleted_document_count: 0,
            last_indexed_document_count: 0,
            name: "",
            pipeline: { extract_binary_content: false, name: "", reduce_whitespace: false, run_ml_inference: false },
            scheduling: schedule(),
            status: isNative ? "needs_configuration" : "created",
            sync_cursor: {},
            sync_now: false,
        };
        for (const field of ["description", "index_name", "language", "name", "service_type"]) {
            if (Object.hasOwn(body, field))
                connector[field] = body[field];
        }
        if (Object.hasOwn(body, "is_native"))
            connector.is_native = isNative;
        return connector;
    };
    const checkIndexName = (connector: ConnectorRecord) => {
        if (typeof connector.index_name !== "string" || !connector.index_name)
            return;
        const duplicate = context.engine.getConnectors(true).find((candidate) => candidate.id !== connector.id
            && candidate.deleted !== true && candidate.index_name === connector.index_name);
        if (duplicate)
            throw conflict("resource_already_exists_exception", `index name [${connector.index_name}] is used by another connector`);
    };
    const saveConnector = async (id: string, body: Record<string, unknown>) => {
        for (const field of ["description", "index_name", "language", "name", "service_type"]) {
            if (!Object.hasOwn(body, field))
                continue;
            const nullable = field === "description" || field === "index_name";
            if (body[field] === null && nullable)
                continue;
            if (typeof body[field] !== "string")
                throw badRequest(`[${field}] must be a string${nullable ? " or null" : ""}`);
        }
        let existing;
        try {
            existing = context.engine.getConnector(id, true);
        }
        catch (error) {
            if (!(error instanceof ApiError) || error.statusCode !== 404)
                throw error;
        }
        const connector = existing ?? createConnector(id, body);
        for (const field of ["description", "index_name", "language", "name", "service_type"]) {
            if (Object.hasOwn(body, field))
                connector[field] = body[field];
        }
        if (Object.hasOwn(body, "is_native")) {
            if (typeof body.is_native !== "boolean")
                throw badRequest("[is_native] must be a boolean");
            connector.is_native = body.is_native;
            if (!existing)
                connector.status = body.is_native ? "needs_configuration" : "created";
        }
        checkIndexName(connector);
        const saved = await context.engine.saveConnector(connector);
        return { id, result: saved.created ? "created" : "updated" };
    };
    const cleanJob = (job: ConnectorSyncJobRecord) => {
        const { connector_id: _connectorId, ...responseJob } = job;
        return responseJob;
    };
    if (parts.length === 1) {
        if (method === "GET") {
            const from = pageValue("from", 0);
            const size = pageValue("size", 100);
            const includeDeleted = queryBooleanParameter(url, "include_deleted", false);
            const indexNames = csv("index_name");
            const connectorNames = csv("connector_name");
            const serviceTypes = csv("service_type");
            const query = url.searchParams.get("query");
            const filtered = context.engine.getConnectors(includeDeleted).filter((connector) => {
                const indexName = typeof connector.index_name === "string" ? connector.index_name : "";
                const name = typeof connector.name === "string" ? connector.name : "";
                const description = typeof connector.description === "string" ? connector.description : "";
                const serviceType = typeof connector.service_type === "string" ? connector.service_type : "";
                return matchesAny(indexNames, indexName) && matchesAny(connectorNames, name) && matchesAny(serviceTypes, serviceType)
                    && (!query || [indexName, name, description].some((value) => wildcardMatch(query, value)));
            });
            sendJson(response, 200, { count: filtered.length, results: filtered.slice(from, from + size) });
            return true;
        }
        if (method === "POST" || method === "PUT") {
            const body = await readObjectBody();
            const id = typeof body.id === "string" && body.id.length > 0 ? body.id : randomUUID();
            sendJson(response, 200, await saveConnector(id, body));
            return true;
        }
        return false;
    }
    if (parts[1] === "_sync_job") {
        if (parts.length === 2 && method === "GET") {
            const from = pageValue("from", 0);
            const size = pageValue("size", 100);
            const status = url.searchParams.get("status");
            const connectorId = url.searchParams.get("connector_id");
            const jobTypes = csv("job_type");
            const allowedStatuses = new Set(["canceling", "canceled", "completed", "error", "in_progress", "pending", "suspended"]);
            if (status && !allowedStatuses.has(status))
                throw badRequest(`[status] must be a connector sync job status`);
            const jobs = context.engine.getConnectorSyncJobs().filter((job) => (!status || job.status === status)
                && (!connectorId || job.connector_id === connectorId)
                && matchesAny(jobTypes, String(job.job_type ?? "")));
            sendJson(response, 200, { count: jobs.length, results: jobs.slice(from, from + size).map(cleanJob) });
            return true;
        }
        if (parts.length === 2 && method === "POST") {
            const body = await readObjectBody();
            if (typeof body.id !== "string" || body.id.length === 0)
                throw badRequest("[id] is required");
            const connector = context.engine.getConnector(body.id);
            const jobType = body.job_type ?? "full";
            const triggerMethod = body.trigger_method ?? "on_demand";
            if (!["full", "incremental", "access_control"].includes(String(jobType)))
                throw badRequest("[job_type] must be full, incremental, or access_control");
            if (!["on_demand", "scheduled"].includes(String(triggerMethod)))
                throw badRequest("[trigger_method] must be on_demand or scheduled");
            const filteringList = Array.isArray(connector.filtering) ? connector.filtering : [];
            const defaultJob = {
                id: randomUUID(),
                connector_id: connector.id,
                connector: {
                    id: connector.id,
                    configuration: structuredClone(asObject(connector.configuration) ?? {}),
                    filtering: structuredClone(asObject(filteringList[0])?.active ?? {}),
                    index_name: connector.index_name ?? "",
                    language: connector.language ?? "",
                    pipeline: structuredClone(asObject(connector.pipeline) ?? {}),
                    service_type: connector.service_type ?? "",
                    sync_cursor: structuredClone(asObject(connector.sync_cursor) ?? {}),
                },
                created_at: now(),
                deleted_document_count: 0,
                error: null,
                indexed_document_count: 0,
                indexed_document_volume: 0,
                job_type: jobType,
                metadata: {},
                status: "pending",
                total_document_count: 0,
                trigger_method: triggerMethod,
            };
            const saved = await context.engine.saveConnectorSyncJob(defaultJob);
            sendJson(response, 200, { id: saved.id });
            return true;
        }
        if (parts.length === 3 && method === "GET") {
            sendJson(response, 200, cleanJob(context.engine.getConnectorSyncJob(parts[2]!)));
            return true;
        }
        if (parts.length === 3 && method === "DELETE") {
            if (!await context.engine.removeConnectorSyncJob(parts[2]!)) {
                throw notFound("resource_not_found_exception", `connector sync job [${parts[2]}] not found`);
            }
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && method === "PUT") {
            const id = parts[2]!;
            const action = parts[3];
            if (action === "_cancel") {
                await context.engine.updateConnectorSyncJobRecord(id, (job) => ({
                    ...job,
                    status: "canceling",
                    cancelation_requested_at: now(),
                }));
                sendJson(response, 200, { result: "updated" });
                return true;
            }
            if (action === "_check_in") {
                await context.engine.updateConnectorSyncJobRecord(id, (job) => ({ ...job, last_seen: now() }));
                sendJson(response, 200, {});
                return true;
            }
            if (action === "_claim") {
                const body = await readObjectBody();
                if (typeof body.worker_hostname !== "string" || body.worker_hostname.length === 0)
                    throw badRequest("[worker_hostname] is required");
                const job = await context.engine.updateConnectorSyncJobRecord(id, (current) => {
                    if (current.status !== "pending")
                        throw conflict("version_conflict_engine_exception", `connector sync job [${id}] is not pending`);
                    const connector = asObject(current.connector) ?? {};
                    return {
                        ...current,
                        ...(body.sync_cursor === undefined ? {} : { connector: { ...connector, sync_cursor: body.sync_cursor } }),
                        last_seen: now(),
                        started_at: now(),
                        status: "in_progress",
                        worker_hostname: body.worker_hostname,
                    };
                });
                sendJson(response, 200, {});
                return true;
            }
            if (action === "_error") {
                const body = await readObjectBody();
                if (typeof body.error !== "string")
                    throw badRequest("[error] is required");
                await context.engine.updateConnectorSyncJobRecord(id, (current) => ({
                    ...current,
                    completed_at: now(),
                    error: body.error,
                    status: "error",
                }));
                sendJson(response, 200, {});
                return true;
            }
            if (action === "_stats") {
                const body = await readObjectBody();
                for (const field of ["deleted_document_count", "indexed_document_count", "indexed_document_volume"]) {
                    if (typeof body[field] !== "number" || !Number.isFinite(body[field]))
                        throw badRequest(`[${field}] must be a number`);
                }
                if (body.total_document_count !== undefined && (typeof body.total_document_count !== "number" || !Number.isFinite(body.total_document_count))) {
                    throw badRequest("[total_document_count] must be a number");
                }
                if (body.metadata !== undefined && !asObject(body.metadata))
                    throw badRequest("[metadata] must be an object");
                if (body.last_seen !== undefined && typeof body.last_seen !== "string" && typeof body.last_seen !== "number") {
                    throw badRequest("[last_seen] must be a string or number");
                }
                const allowed = ["deleted_document_count", "indexed_document_count", "indexed_document_volume", "metadata", "total_document_count"];
                await context.engine.updateConnectorSyncJobRecord(id, (current) => {
                    const lastSeen = typeof body.last_seen === "string" || typeof body.last_seen === "number" ? body.last_seen : now();
                    const updated = { ...current, last_seen: lastSeen };
                    for (const field of allowed)
                        if (Object.hasOwn(body, field))
                            (updated as Record<string, unknown>)[field] = body[field];
                    return updated;
                });
                sendJson(response, 200, {});
                return true;
            }
        }
        return false;
    }
    if (parts.length === 2) {
        const id = parts[1]!;
        if (method === "GET") {
            sendJson(response, 200, context.engine.getConnector(id, queryBooleanParameter(url, "include_deleted", false)));
            return true;
        }
        if (method === "PUT") {
            const body = await readObjectBody();
            sendJson(response, 200, await saveConnector(id, body));
            return true;
        }
        if (method === "DELETE") {
            const hardDelete = queryBooleanParameter(url, "hard", false);
            const deleteSyncJobs = queryBooleanParameter(url, "delete_sync_jobs", false);
            await context.engine.removeConnector(id, hardDelete, deleteSyncJobs);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        return false;
    }
    if (parts.length >= 3 && method === "PUT") {
        const id = parts[1]!;
        const action = parts[2];
        const subAction = parts[3];
        const body = await readObjectBody();
        if (action === "_filtering" && subAction === "_activate" && parts.length === 4) {
            await context.engine.updateConnectorRecord(id, (connector) => ({
                ...connector,
                filtering: (Array.isArray(connector.filtering) ? connector.filtering : []).map((entry) => {
                    const filter = asObject(entry) ?? {};
                    return { ...filter, active: structuredClone(filter.draft ?? {}), validation: { errors: [], state: "valid" } };
                }),
            }));
            sendJson(response, 200, { result: "updated" });
            return true;
        }
        if (action === "_filtering" && subAction === "_validation" && parts.length === 4) {
            const validation = asObject(body.validation);
            if (!validation)
                throw badRequest("[validation] must be an object");
            await context.engine.updateConnectorRecord(id, (connector) => ({
                ...connector,
                filtering: (Array.isArray(connector.filtering) ? connector.filtering : []).map((entry) => {
                    const filter = asObject(entry) ?? {};
                    return { ...filter, validation: structuredClone(validation) };
                }),
            }));
            sendJson(response, 200, { result: "updated" });
            return true;
        }
        await context.engine.updateConnectorRecord(id, (connector) => {
            switch (action) {
                case "_api_key_id":
                    for (const field of ["api_key_id", "api_key_secret_id"])
                        if (Object.hasOwn(body, field))
                            connector[field] = body[field];
                    break;
                case "_check_in":
                    connector.last_seen = now();
                    break;
                case "_configuration": {
                    if (asObject(body.configuration)) {
                        connector.configuration = structuredClone(body.configuration);
                        connector.status = "configured";
                    }
                    else if (asObject(body.values)) {
                        const configuration = { ...(asObject(connector.configuration) ?? {}) };
                        for (const [key, value] of Object.entries(asObject(body.values)!)) {
                            const current = asObject(configuration[key]);
                            configuration[key] = current ? { ...current, value } : { value };
                        }
                        connector.configuration = configuration;
                    }
                    else {
                        throw badRequest("[configuration] or [values] is required");
                    }
                    break;
                }
                case "_error":
                    if (body.error !== null && typeof body.error !== "string")
                        throw badRequest("[error] must be a string or null");
                    connector.error = body.error;
                    connector.status = body.error === null ? "connected" : "error";
                    break;
                case "_features":
                    if (!asObject(body.features))
                        throw badRequest("[features] must be an object");
                    connector.features = structuredClone(body.features);
                    break;
                case "_filtering": {
                    if (!Array.isArray(body.filtering))
                        throw badRequest("[filtering] must be an array");
                    const previous = Array.isArray(connector.filtering) ? connector.filtering : [];
                    connector.filtering = body.filtering.map((entry) => {
                        const incoming = asObject(entry) ?? {};
                        const old = previous.map(asObject).find((candidate) => candidate?.domain === incoming.domain) ?? {};
                        const draft = incoming.draft ?? incoming.active ?? {};
                        return { ...old, ...incoming, draft: structuredClone(draft), validation: { errors: [], state: "edited" } };
                    });
                    break;
                }
                case "_index_name":
                    if (body.index_name !== null && typeof body.index_name !== "string")
                        throw badRequest("[index_name] must be a string or null");
                    if (body.index_name === "")
                        throw badRequest("[index_name] must be a non-empty string or null");
                    connector.index_name = body.index_name;
                    checkIndexName(connector);
                    break;
                case "_name":
                    if (typeof body.name === "string")
                        connector.name = body.name;
                    if (typeof body.description === "string" || body.description === null)
                        connector.description = body.description;
                    break;
                case "_native":
                    if (typeof body.is_native !== "boolean")
                        throw badRequest("[is_native] must be a boolean");
                    connector.is_native = body.is_native;
                    break;
                case "_pipeline":
                    if (!asObject(body.pipeline))
                        throw badRequest("[pipeline] must be an object");
                    connector.pipeline = structuredClone(body.pipeline);
                    break;
                case "_scheduling":
                    if (!asObject(body.scheduling))
                        throw badRequest("[scheduling] must be an object");
                    connector.scheduling = structuredClone(body.scheduling);
                    break;
                case "_service_type":
                    if (typeof body.service_type !== "string")
                        throw badRequest("[service_type] is required");
                    connector.service_type = body.service_type;
                    break;
                case "_status":
                    if (!["created", "needs_configuration", "configured", "connected", "error"].includes(String(body.status))) {
                        throw badRequest("[status] must be a connector status");
                    }
                    connector.status = body.status;
                    break;
                default:
                    throw notFound("resource_not_found_exception", `connector action [${action}] not found`);
            }
            return connector;
        });
        sendJson(response, 200, { result: "updated" });
        return true;
    }
    return false;
}
