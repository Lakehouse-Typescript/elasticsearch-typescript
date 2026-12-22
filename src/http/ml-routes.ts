import type { IncomingMessage, ServerResponse } from "node:http";
import { badRequest, notFound } from "../core/errors.js";
import { ilmDurationMilliseconds } from "../core/ilm.js";
import {
  deriveMlAnomalyInfluencers,
  estimateMlAnomalyModelMemory,
  mlDatafeedAggregationRecords,
  sortMlAnomalyRecords,
} from "../core/ml-anomaly.js";
import { mlTrainedModelResponse } from "../core/ml-trained-model.js";
import type {
  MlAnomalyJobRecord,
  MlAnomalyModelSnapshot,
  MlDatafeedRecord,
  MlDataFrameAnalyticsJobRecord,
  MlTrainedModelRecord,
} from "../core/types.js";
import { ELASTICSEARCH_VERSION_INFO, wildcardMatch } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readJson } from "./request-body.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson } from "./response.js";
import type { HttpContext } from "./server-context.js";
function mlByteSize(bytes: number) {
    if (bytes < 1024)
        return `${bytes}b`;
    const units = ["kb", "mb", "gb", "tb"];
    let value = bytes;
    let unit = -1;
    do {
        value /= 1024;
        unit += 1;
    } while (value >= 1024 && unit < units.length - 1);
    return `${Number(value.toFixed(1))}${units[unit]}`;
}

function mlDuration(url: URL, name: string) {
    const value = url.searchParams.get(name);
    if (value === null || value === "0" || value === "-1")
        return;
    if (!/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(value)) {
        throw badRequest(`[${name}] must be a valid duration`);
    }
}

const ML_CATEGORIZATION_STOPWORDS = [
    "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday",
    "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun",
    "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December",
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec", "GMT", "UTC",
];

export async function dispatchMachineLearningRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [, second, third, fourth] = parts;
    if (parts[0] !== "_ml")
        return false;
    if (second === "_delete_expired_data" && (parts.length === 2 || parts.length === 3) && method === "DELETE") {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) : {};
        if (!body)
            throw badRequest("expired ML data cleanup request body must be an object");
        const option = (name: string) => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
        const requestsPerSecond = option("requests_per_second");
        if (requestsPerSecond !== undefined && requestsPerSecond !== null) {
            const parsed = typeof requestsPerSecond === "number" ? requestsPerSecond
                : typeof requestsPerSecond === "string" && requestsPerSecond.trim() !== "" ? Number(requestsPerSecond) : Number.NaN;
            if (!Number.isFinite(parsed) || parsed < -1)
                throw badRequest("[requests_per_second] must be a finite number greater than or equal to [-1]");
        }
        const timeout = option("timeout") ?? "8h";
        if (typeof timeout !== "string" || (timeout !== "0" && timeout !== "-1" && !/^\d+(?:\.\d+)?(?:ms|s|m|h|d|w)$/.test(timeout))) {
            throw badRequest("[timeout] must be a valid duration");
        }
        await context.engine.deleteExpiredMlData(third ?? "_all");
        sendJson(response, 200, { deleted: true });
        return true;
    }
    if (second === "info" && parts.length === 2 && method === "GET") {
        const mlNodes = context.cluster.nodes().filter((node) => node.roles.includes("ml"));
        const processors = mlNodes.map((node) => node.metrics?.availableProcessors ?? 0);
        const mlMemoryBytes = mlNodes.reduce((sum, node) => sum + Math.floor((node.metrics?.memoryTotalBytes ?? 0) * 0.3), 0);
        const platform = mlNodes.length > 0
            && mlNodes.every((node) => node.metrics?.osType === "Linux" && node.metrics.cpuArchitecture === "x64")
            ? "linux-x86_64"
            : "platform_agnostic";
        sendJson(response, 200, {
            defaults: {
                anomaly_detectors: {
                    categorization_analyzer: {
                        char_filter: ["first_line_with_letters"],
                        tokenizer: "ml_standard",
                        filter: [
                            { type: "stop", stopwords: ML_CATEGORIZATION_STOPWORDS },
                            { type: "limit", max_token_count: "100" },
                        ],
                    },
                    categorization_examples_limit: 4,
                    model_memory_limit: "1gb",
                    model_snapshot_retention_days: 10,
                    daily_model_snapshot_retention_after_days: 1,
                },
                datafeeds: { scroll_size: 1_000 },
                model_platform_variant: platform,
            },
            limits: {
                max_single_ml_node_processors: Math.max(0, ...processors),
                total_ml_processors: processors.reduce((sum, value) => sum + value, 0),
                total_ml_memory: mlByteSize(mlMemoryBytes),
            },
            upgrade_mode: context.engine.getMlUpgradeMode(),
            native_code: { build_hash: "typescript-node", version: ELASTICSEARCH_VERSION_INFO.number },
        });
        return true;
    }
    if (second === "memory" && method === "GET"
        && ((parts.length === 3 && third === "_stats") || (parts.length === 4 && fourth === "_stats"))) {
        mlDuration(url, "master_timeout");
        mlDuration(url, "timeout");
        const selector = parts.length === 4 ? third : "*";
        const nodes = context.cluster.nodes(selector).filter((node) => node.roles.includes("ml"));
        const memoryNodes = Object.fromEntries(nodes.map((node) => {
            const metrics = node.metrics;
            const totalBytes = Math.max(0, Math.floor(metrics?.memoryTotalBytes ?? 0));
            const heapMaxBytes = Math.max(0, Math.floor(metrics?.heapMaxBytes ?? 0));
            const mlLimitBytes = Math.floor(totalBytes * 0.3);
            return [node.id, {
                    attributes: node.attributes ?? {},
                    jvm: {
                        heap_max: mlByteSize(heapMaxBytes),
                        heap_max_in_bytes: heapMaxBytes,
                        java_inference: "0b",
                        java_inference_in_bytes: 0,
                        java_inference_max: "0b",
                        java_inference_max_in_bytes: 0,
                    },
                    mem: {
                        adjusted_total: mlByteSize(totalBytes),
                        adjusted_total_in_bytes: totalBytes,
                        total: mlByteSize(totalBytes),
                        total_in_bytes: totalBytes,
                        ml: {
                            anomaly_detectors: "0b",
                            anomaly_detectors_in_bytes: 0,
                            data_frame_analytics: "0b",
                            data_frame_analytics_in_bytes: 0,
                            max: mlByteSize(mlLimitBytes),
                            max_in_bytes: mlLimitBytes,
                            native_code_overhead: "0b",
                            native_code_overhead_in_bytes: 0,
                            native_inference: "0b",
                            native_inference_in_bytes: 0,
                        },
                    },
                    name: node.name,
                    roles: node.roles,
                    transport_address: node.transportAddress,
                    ephemeral_id: node.id,
                }];
        }));
        sendJson(response, 200, {
            _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
            cluster_name: context.cluster.clusterName,
            nodes: memoryNodes,
        });
        return true;
    }
    if (second === "set_upgrade_mode" && parts.length === 2 && method === "POST") {
        const enabled = queryBooleanParameter(url, "enabled", false);
        mlDuration(url, "master_timeout");
        mlDuration(url, "timeout");
        await context.engine.setMlUpgradeMode(enabled);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
    const getMlJobs = (selector?: string) => context.engine.getMlAnomalyJobs(selector ?? "_all");
    const getMlFeeds = (selector?: string) => context.engine.getMlDatafeeds(selector ?? "_all");
    const mlJobResponse = (job: MlAnomalyJobRecord) => ({
        ...job.config,
        job_id: job.id,
        job_type: "anomaly_detector",
        job_version: ELASTICSEARCH_VERSION_INFO.number,
        create_time: job.create_time,
        state: job.state,
        is_open: job.state === "opened",
        ...(job.opened_time === undefined ? {} : { opened_time: job.opened_time }),
    });
    const mlDatafeedResponse = (datafeed: MlDatafeedRecord) => ({
        ...datafeed.config,
        datafeed_id: datafeed.id,
        create_time: datafeed.create_time,
        state: datafeed.state,
        ...(datafeed.state === "started" ? { node: context.cluster.localNode.id } : {}),
        buckets_count: datafeed.buckets_count,
        search_count: datafeed.search_count,
    });
    const mlDatafeedStatsResponse = (datafeed: MlDatafeedRecord) => {
        if (datafeed.state !== "started")
            return { datafeed_id: datafeed.id, state: datafeed.state };
        const totalSearchTime = datafeed.total_search_time_ms ?? 0;
        const searchCount = datafeed.search_count;
        const averageSearchTime = searchCount === 0 ? 0 : totalSearchTime / searchCount;
        const rawFrequency = datafeed.config.frequency;
        const frequencyMatch = typeof rawFrequency === "string" ? /^(\d+)(ms|s|m|h|d)$/.exec(rawFrequency) : undefined;
        const frequencyUnit = frequencyMatch
            ? ({ ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 } as Record<string, number>)[frequencyMatch[2]!] ?? 60_000
            : 60_000;
        const frequencyMs = typeof rawFrequency === "number" ? rawFrequency
            : frequencyMatch ? Number(frequencyMatch[1]) * frequencyUnit : frequencyUnit;
        const searchStart = datafeed.last_search_interval_start ?? 0;
        const searchEnd = datafeed.last_search_interval_end ?? 0;
        return {
            assignment_explanation: "",
            datafeed_id: datafeed.id,
            node: {
                name: context.cluster.localNode.name,
                ephemeral_id: context.cluster.localNode.id,
                id: context.cluster.localNode.id,
                transport_address: context.cluster.localNode.transportAddress,
                attributes: context.cluster.localNode.attributes ?? {},
            },
            state: datafeed.state,
            timing_stats: {
                bucket_count: datafeed.buckets_count,
                exponential_average_search_time_per_hour_ms: frequencyMs <= 0 ? 0 : averageSearchTime * 3_600_000 / frequencyMs,
                exponential_average_calculation_context: {},
                job_id: String(datafeed.config.job_id),
                search_count: searchCount,
                total_search_time_ms: totalSearchTime,
                average_search_time_per_bucket_ms: datafeed.buckets_count === 0 ? 0 : totalSearchTime / datafeed.buckets_count,
            },
            running_state: {
                real_time_configured: datafeed.end_time === undefined,
                real_time_running: datafeed.last_search_end_time !== undefined && datafeed.end_time === undefined,
                search_interval: {
                    start: searchStart === 0 ? "0" : new Date(searchStart).toISOString(),
                    start_ms: searchStart,
                    end: searchEnd === 0 ? "0" : new Date(searchEnd).toISOString(),
                    end_ms: searchEnd,
                },
            },
        };
    };
    const mlJobStatsResponse = (job: MlAnomalyJobRecord) => {
        const data = job.dataStats ?? {
            processed_record_count: 0,
            processed_field_count: 0,
            input_bytes: 0,
            input_field_count: 0,
            input_record_count: 0,
            invalid_date_count: 0,
            missing_field_count: 0,
            out_of_order_timestamp_count: 0,
            empty_bucket_count: 0,
            sparse_bucket_count: 0,
            bucket_count: 0,
        };
        const modelBytes = Buffer.byteLength(JSON.stringify(job.modelState ?? {}), "utf8");
        return {
            job_id: job.id,
            state: job.state,
            data,
            model: { bytes: modelBytes, memory_status: "ok" },
            forecasts: {
                total: (job.forecasts ?? []).filter((forecast) => forecast.expires_at === undefined || forecast.expires_at > Date.now()).length,
            },
        };
    };
    const noMlMatch = (resource: string, selector: string) => {
        throw notFound("resource_not_found_exception", `no ${resource} configurations match [${selector}]`);
    };
    const previewDatafeed = (config: Record<string,unknown>, jobConfig: Record<string,unknown>|undefined) => {
        const rawIndices = config.indices;
        const indices = typeof rawIndices === "string" ? [rawIndices]
            : Array.isArray(rawIndices) ? rawIndices.filter((value) => typeof value === "string")
                : [];
        if (indices.length === 0)
            throw badRequest("datafeed preview requires [indices]");
        const analysisConfig = asObject(jobConfig?.analysis_config) ?? {};
        const dataDescription = asObject(jobConfig?.data_description) ?? {};
        const timeField = typeof dataDescription.time_field === "string" ? dataDescription.time_field : "time";
        const timeFormat = typeof dataDescription.time_format === "string" ? dataDescription.time_format : "epoch";
        const previewTimestamp = (value: string|null) => {
            if (value === null || value === "")
                return undefined;
            const numeric = Number(value);
            if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(value))
                return numeric;
            const parsed = Date.parse(value);
            if (!Number.isFinite(parsed))
                throw badRequest("datafeed preview time must be an epoch-millisecond or ISO 8601 value");
            return parsed;
        };
        const toInputTime = (timestamp: number) => timeFormat === "epoch_ms"
            ? timestamp
            : timeFormat === "epoch" ? timestamp / 1_000 : new Date(timestamp).toISOString();
        const range: Record<string, unknown> = {};
        const start = previewTimestamp(url.searchParams.get("start"));
        const end = previewTimestamp(url.searchParams.get("end"));
        if (start !== undefined)
            range.gte = toInputTime(start);
        if (end !== undefined)
            range.lt = toInputTime(end);
        if (start !== undefined && end !== undefined && end <= start) {
            throw badRequest("datafeed preview [end] must be later than [start]");
        }
        const filters = [config.query ?? { match_all: {} }];
        if (Object.keys(range).length > 0)
            filters.push({ range: { [timeField]: range } });
        const query = { bool: { filter: filters } };
        const rawSize = config.scroll_size ?? 1_000;
        const size = Number(rawSize);
        if (!Number.isSafeInteger(size) || size < 1 || size > 10_000) {
            throw badRequest("datafeed preview [scroll_size] must be an integer between [1] and [10000]");
        }
        const runtimeMappings = asObject(config.runtime_mappings);
        const common = runtimeMappings ? { runtime_mappings: runtimeMappings } : {};
        const aggregationDefinitions = config.aggregations === undefined ? undefined : asObject(config.aggregations);
        if (config.aggregations !== undefined && !aggregationDefinitions) {
            throw badRequest("datafeed preview [aggregations] must be an object");
        }
        if (aggregationDefinitions) {
            const result = context.engine.search(indices.join(","), {
                query,
                size: 0,
                _source: false,
                aggs: aggregationDefinitions,
                ...common,
            });
            const summaryCountField = typeof analysisConfig.summary_count_field_name === "string"
                ? analysisConfig.summary_count_field_name : undefined;
            return sortMlAnomalyRecords(mlDatafeedAggregationRecords(aggregationDefinitions, result.aggregations, timeField, timeFormat, summaryCountField), timeField, timeFormat).slice(0, size);
        }
        const result = context.engine.search(indices.join(","), {
            query,
            size,
            _source: true,
            sort: [{ [timeField]: { order: "asc" } }],
            ...common,
        });
        return result.hits.hits.flatMap((hit) => hit._source ? [hit._source] : []);
    };
    if (second === "calendars") {
        const pageNumber = (value: unknown, name: string, fallback: number) => {
            const parsed = value === undefined || value === null ? fallback : Number(value);
            if (!Number.isSafeInteger(parsed) || parsed < 0)
                throw badRequest(`calendar [${name}] must be a non-negative integer`);
            return parsed;
        };
        const queryTime = (value: string | null, name: string) => {
            if (value === null || value.length === 0)
                return undefined;
            const numeric = Number(value);
            if (/^-?\d+(?:\.\d+)?$/.test(value) && Number.isFinite(numeric))
                return numeric;
            const parsed = Date.parse(value);
            if (!Number.isFinite(parsed))
                throw badRequest(`calendar event query [${name}] must be an epoch-millisecond or ISO 8601 value`);
            return parsed;
        };
        if (parts.length === 2 && (method === "GET" || method === "POST")
            || parts.length === 3 && third && (method === "GET" || method === "POST")) {
            const body = method === "POST" ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
            const selector = third ?? url.searchParams.get("calendar_id") ?? "_all";
            const page = asObject(body.page) ?? {};
            const hasPage = Object.keys(page).length > 0 || url.searchParams.has("from") || url.searchParams.has("size");
            if (selector !== "_all" && selector !== "*" && hasPage) {
                throw badRequest("calendar pagination is supported only when no calendar ID is specified");
            }
            const calendars = context.engine.getMlCalendars(selector);
            const from = pageNumber(page.from ?? url.searchParams.get("from"), "from", 0);
            const size = pageNumber(page.size ?? url.searchParams.get("size"), "size", 10_000);
            sendJson(response, 200, { count: calendars.length, calendars: calendars.slice(from, from + size) });
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            const calendar = await context.engine.putMlCalendar(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, calendar);
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            await context.engine.deleteMlCalendar(third);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "events" && method === "GET") {
            const selector = third;
            const jobId = url.searchParams.get("job_id");
            if (jobId && selector !== "_all" && selector !== "*") {
                throw badRequest("calendar [job_id] filtering requires [calendar_id] to be [_all] or [*]");
            }
            const start = queryTime(url.searchParams.get("start"), "start");
            const end = queryTime(url.searchParams.get("end"), "end");
            if (start !== undefined && end !== undefined && end <= start)
                throw badRequest("calendar event query [end] must be later than [start]");
            let events = context.engine.getMlCalendarEvents(selector).filter((event) => (start === undefined || Number(event.start_time) > start)
                && (end === undefined || Number(event.start_time) < end));
            if (jobId) {
                const calendars = context.engine.getMlCalendars(selector);
                const matchingCalendars = new Set(calendars.filter((calendar) => calendar.job_ids.some((entry) => entry === jobId || wildcardMatch(entry, jobId))).map((calendar) => calendar.calendar_id));
                events = events.filter((event) => matchingCalendars.has(event.calendar_id));
            }
            const from = pageNumber(url.searchParams.get("from"), "from", 0);
            const size = pageNumber(url.searchParams.get("size"), "size", 100);
            sendJson(response, 200, { count: events.length, events: events.slice(from, from + size) });
            return true;
        }
        if (parts.length === 4 && third && fourth === "events" && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const events = await context.engine.addMlCalendarEvents(third, body.events);
            sendJson(response, 200, { events });
            return true;
        }
        if (parts.length === 5 && third && fourth === "events" && parts[4] && method === "DELETE") {
            await context.engine.deleteMlCalendarEvent(third, parts[4]);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 5 && third && fourth === "jobs" && parts[4] && ["PUT", "DELETE"].includes(method)) {
            const calendar = await context.engine.updateMlCalendarJobs(third, parts[4], method === "PUT");
            sendJson(response, 200, calendar);
            return true;
        }
    }
    if (second === "data_frame") {
        const analyticsResponse = (job: MlDataFrameAnalyticsJobRecord) => ({
            ...job.config,
            id: job.id,
            job_type: "analytics",
            create_time: job.create_time,
            state: job.state,
            progress: job.progress,
            ...(job.reason === undefined ? {} : { reason: job.reason }),
        });
        const analyticsStatsResponse = (job: MlDataFrameAnalyticsJobRecord) => ({
            job_id: job.id,
            state: job.state,
            progress: job.progress,
            data_counts: {
                processed_doc_count: Number(job.stats.documents_processed ?? 0),
                processed_field_count: Number(job.stats.feature_count ?? 0),
            },
            model_size_stats: {
                model_bytes: Number(job.stats.model_bytes ?? 0),
                model_bytes_memory_limit: asObject(job.config.limits)?.model_memory_limit ?? "1gb",
                memory_status: "ok",
            },
            timing_stats: {
                processing_time_ms: Number(job.stats.processing_time_ms ?? 0),
            },
            ...(job.reason === undefined ? {} : { assignment_explanation: job.reason }),
        });
        const readOptionalBody = async () => {
            const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
            if (!hasBody)
                return {};
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("data frame analytics request body must be an object");
            return body;
        };
        if (third === "_evaluate" && parts.length === 3 && method === "POST") {
            const body = await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, context.engine.evaluateMlDataFrameAnalytics(body));
            return true;
        }
        if (third === "analytics" && parts.length === 3 && method === "GET") {
            const selector = url.searchParams.get("id") ?? "_all";
            const jobs = context.engine.getMlDataFrameAnalytics(selector);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("data frame analytics job", selector);
            sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsResponse(job)) });
            return true;
        }
        if (third === "analytics" && parts.length === 4 && fourth === "_stats" && method === "GET") {
            const jobs = context.engine.getMlDataFrameAnalytics(url.searchParams.get("id") ?? "_all");
            sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsStatsResponse(job)) });
            return true;
        }
        if (third === "analytics" && parts.length === 4 && fourth && method === "GET") {
            const jobs = context.engine.getMlDataFrameAnalytics(fourth);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("data frame analytics job", fourth);
            sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsResponse(job)) });
            return true;
        }
        if (third === "analytics" && parts.length === 4 && fourth && method === "PUT") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("data frame analytics configuration must be an object");
            if (body.id !== undefined && body.id !== fourth)
                throw badRequest("data frame analytics body [id] must match the path ID");
            const job = await context.engine.putMlDataFrameAnalyticsJob(fourth, body);
            sendJson(response, 200, { acknowledged: true, id: job.id });
            return true;
        }
        if (third === "analytics" && parts.length === 4 && fourth && method === "DELETE") {
            const jobs = context.engine.getMlDataFrameAnalytics(fourth);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("data frame analytics job", fourth);
            const force = queryBooleanParameter(url, "force", false);
            const deleteDestination = queryBooleanParameter(url, "delete_dest_index", false);
            for (const job of jobs)
                await context.engine.deleteMlDataFrameAnalyticsJob(job.id, { force, deleteDestination });
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_stats" && method === "GET") {
            const jobs = context.engine.getMlDataFrameAnalytics(fourth);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("data frame analytics job", fourth);
            sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsStatsResponse(job)) });
            return true;
        }
        if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_start" && method === "POST") {
            const body = await readOptionalBody();
            if (body.id !== undefined && body.id !== fourth)
                throw badRequest("data frame analytics body [id] must match the path ID");
            if (body.timeout !== undefined && (typeof body.timeout !== "string" || !/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(body.timeout))) {
                throw badRequest("data frame analytics start [timeout] must be a valid duration");
            }
            url.searchParams.has("timeout") && mlDuration(url, "timeout");
            await context.engine.startMlDataFrameAnalyticsJob(fourth);
            sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
            return true;
        }
        if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_stop" && method === "POST") {
            const body = await readOptionalBody();
            if (body.timeout !== undefined && (typeof body.timeout !== "string" || !/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(body.timeout))) {
                throw badRequest("data frame analytics stop [timeout] must be a valid duration");
            }
            const jobs = context.engine.getMlDataFrameAnalytics(fourth);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("data frame analytics job", fourth);
            for (const job of jobs)
                await context.engine.stopMlDataFrameAnalyticsJob(job.id);
            sendJson(response, 200, { acknowledged: true, stopped: true });
            return true;
        }
        if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_update" && method === "POST") {
            const job = await context.engine.updateMlDataFrameAnalyticsJob(fourth, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true, id: job.id });
            return true;
        }
        if (third === "analytics" && parts.length >= 4 && parts.length <= 5
            && (fourth === "_preview" || parts[4] === "_preview") && (method === "GET" || method === "POST")) {
            const jobId = fourth === "_preview" ? undefined : fourth;
            const body = await readOptionalBody();
            const config = asObject(body.config) ?? (jobId ? context.engine.getMlDataFrameAnalyticsJob(jobId).config : undefined);
            if (!config)
                throw badRequest("data frame analytics preview requires a [config] or job ID");
            const rawLimit = body.row_limit ?? url.searchParams.get("row_limit") ?? 100;
            const limit = Number(rawLimit);
            if (!Number.isSafeInteger(limit) || limit < 0)
                throw badRequest("data frame analytics [row_limit] must be a non-negative integer");
            sendJson(response, 200, context.engine.previewMlDataFrameAnalytics(config, limit));
            return true;
        }
        if (third === "analytics" && parts.length >= 4 && parts.length <= 5
            && (fourth === "_explain" || parts[4] === "_explain") && (method === "GET" || method === "POST")) {
            const jobId = fourth === "_explain" ? undefined : fourth;
            const body = await readOptionalBody();
            const config = asObject(body.config) ?? (jobId ? context.engine.getMlDataFrameAnalyticsJob(jobId).config : undefined);
            if (!config)
                throw badRequest("data frame analytics explain requires a [config] or job ID");
            sendJson(response, 200, context.engine.explainMlDataFrameAnalytics(config));
            return true;
        }
    }
    if (second === "filters") {
        const pagination = () => {
            const parse = (name: string, fallback: number) => {
                const raw = url.searchParams.get(name);
                const value = raw === null ? fallback : Number(raw);
                if (!Number.isSafeInteger(value) || value < 0)
                    throw badRequest(`ML filter [${name}] must be a non-negative integer`);
                return value;
            };
            return { from: parse("from", 0), size: parse("size", 100) };
        };
        const readFilters = (selector: string|undefined) => {
            const matching = context.engine.getMlFilters(selector);
            const { from, size } = pagination();
            sendJson(response, 200, { count: matching.length, filters: matching.slice(from, from + size) });
        };
        if (parts.length === 2 && method === "GET") {
            readFilters(url.searchParams.get("filter_id") ?? "_all");
            return true;
        }
        if (parts.length === 3 && third && method === "GET") {
            readFilters(third);
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            const filter = await context.engine.putMlFilter(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, filter);
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            await context.engine.deleteMlFilter(third);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_update" && method === "POST") {
            const filter = await context.engine.updateMlFilter(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, filter);
            return true;
        }
    }
    if (second === "datafeeds"
        && ((parts.length === 3 && third === "_preview") || (parts.length === 4 && third && fourth === "_preview"))
        && (method === "GET" || method === "POST")) {
        const existingDatafeedId = parts.length === 4 ? third : undefined;
        const body = method === "POST" && !existingDatafeedId
            ? asObject(await readJson(request, context.maxRequestBytes)) ?? {}
            : {};
        const config = existingDatafeedId
            ? context.engine.getMlDatafeed(existingDatafeedId).config
            : asObject(body.datafeed_config);
        if (!config)
            throw badRequest("datafeed preview requires [datafeed_id] or [datafeed_config]");
        let jobConfig = asObject(body.job_config);
        const jobId = typeof config.job_id === "string" ? config.job_id : undefined;
        if (!jobConfig && jobId) {
            try {
                jobConfig = context.engine.getMlAnomalyJob(jobId).config;
            }
            catch {
                throw badRequest("datafeed preview requires a valid [job_config] or existing [job_id]");
            }
        }
        sendJson(response, 200, previewDatafeed(config, jobConfig));
        return true;
    }
    if (second === "trained_models") {
        const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
        const readOptionalBody = async () => {
            const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
            if (!hasBody)
                return {};
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("trained model request body must be an object");
            return body;
        };
        const parsePageNumber = (name: string, fallback: number) => {
            const raw = url.searchParams.get(name);
            const value = raw === null ? fallback : Number(raw);
            if (!Number.isSafeInteger(value) || value < 0)
                throw badRequest(`trained model [${name}] must be a non-negative integer`);
            return value;
        };
        const include = new Set((url.searchParams.get("include") ?? "").split(",").map((value) => value.trim()).filter(Boolean));
        const modelResponseOptions = {
            includeDefinition: include.has("definition"),
            decompressDefinition: queryBooleanParameter(url, "decompress_definition", true),
            includeDefinitionStatus: include.has("definition_status"),
            excludeGenerated: queryBooleanParameter(url, "exclude_generated", false),
        };
        const modelResponse = (model: MlTrainedModelRecord) => mlTrainedModelResponse(model, modelResponseOptions);
        const modelStats = (model: MlTrainedModelRecord) => {
            const deployment = model.deployment;
            const allocations = deployment?.state === "started" ? deployment.number_of_allocations : 0;
            const allocationState = deployment?.state === "started" ? "started" : "stopped";
            const node = { id: context.cluster.localNode.id, name: context.cluster.localNode.name };
            return {
                model_id: model.model_id,
                inference_stats: { ...model.stats },
                ingest: {},
                ...(deployment ? {
                    deployment_stats: {
                        model_id: model.model_id,
                        deployment_id: deployment.deployment_id,
                        state: deployment.state,
                        start_time: deployment.start_time,
                        cache_size: deployment.cache_size,
                        allocation_status: { state: allocationState, allocation_count: allocations, target_allocation_count: allocations },
                        adaptive_allocations: deployment.adaptive_allocations ?? { enabled: false, min_number_of_allocations: 0, max_number_of_allocations: 0 },
                        inference_count: model.stats.inference_count,
                        error_count: model.stats.error_count,
                        timeout_count: model.stats.timeout_count,
                        nodes: deployment.state === "started" ? [{
                                node,
                                inference_count: model.stats.inference_count,
                                error_count: model.stats.error_count,
                                inference_cache_hit_count: model.stats.cache_hit_count,
                                inference_cache_miss_count: model.stats.cache_miss_count,
                            }] : [],
                        task_parameters: {
                            model_id: model.model_id,
                            deployment_id: deployment.deployment_id,
                            model_bytes: Number(model.config.model_size_bytes ?? 0),
                            cache_size: deployment.cache_size,
                            number_of_allocations: deployment.number_of_allocations,
                            threads_per_allocation: deployment.threads_per_allocation,
                            queue_capacity: deployment.queue_capacity,
                            priority: deployment.priority,
                        },
                    },
                } : {}),
            };
        };
        const assignmentResponse = (model: MlTrainedModelRecord) => {
            const deployment = model.deployment;
            if (!deployment)
                throw badRequest(`trained model [${model.model_id}] has no deployment`);
            const isStarted = deployment.state === "started";
            const allocationCount = isStarted ? deployment.number_of_allocations : 0;
            const modelBytes = Number(model.config.model_size_bytes ?? 0);
            return {
                assignment: {
                    assignment_state: isStarted ? "started" : "failed",
                    adaptive_allocations: deployment.adaptive_allocations ?? { enabled: false, min_number_of_allocations: 0, max_number_of_allocations: 0 },
                    max_assigned_allocations: allocationCount,
                    reason: "",
                    routing_table: {
                        [context.cluster.localNode.id]: {
                            reason: "",
                            routing_state: isStarted ? "started" : "stopped",
                            current_allocations: allocationCount,
                            target_allocations: allocationCount,
                        },
                    },
                    start_time: new Date(deployment.start_time).toISOString(),
                    task_parameters: {
                        model_bytes: modelBytes,
                        model_id: model.model_id,
                        deployment_id: deployment.deployment_id,
                        cache_size: deployment.cache_size,
                        number_of_allocations: deployment.number_of_allocations,
                        priority: deployment.priority,
                        per_deployment_memory_bytes: modelBytes,
                        per_allocation_memory_bytes: modelBytes,
                        queue_capacity: deployment.queue_capacity,
                        threads_per_allocation: deployment.threads_per_allocation,
                    },
                },
            };
        };
        if (third === "_stats" && parts.length === 3 && method === "GET"
            || third && parts.length === 4 && fourth === "_stats" && method === "GET") {
            const selector = third === "_stats" ? url.searchParams.get("model_id") ?? "_all" : third;
            const models = context.engine.getMlTrainedModelStats(selector);
            if (models.length === 0 && !allowNoMatch)
                throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
            sendJson(response, 200, { count: models.length, trained_model_stats: models.map(modelStats) });
            return true;
        }
        if (parts.length === 2 && method === "GET" || parts.length === 3 && third && method === "GET") {
            const selector = third ?? url.searchParams.get("model_id") ?? "_all";
            let models = context.engine.getMlTrainedModels(selector);
            const requestedTags = (url.searchParams.get("tags") ?? "").split(",").map((tag) => tag.trim()).filter(Boolean);
            if (requestedTags.length > 0)
                models = models.filter((model) => {
                    const tags = Array.isArray(model.config.tags) ? model.config.tags : [];
                    return requestedTags.every((tag) => tags.includes(tag));
                });
            if (models.length === 0 && !allowNoMatch)
                throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
            const from = parsePageNumber("from", 0);
            const size = parsePageNumber("size", 100);
            const selected = models.slice(from, from + size);
            sendJson(response, 200, { count: models.length, trained_model_configs: selected.map(modelResponse) });
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            await context.engine.putMlTrainedModel(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { model_id: third, acknowledged: true, previously_exists: false });
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            await context.engine.deleteMlTrainedModel(third);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_infer" && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body || !Array.isArray(body.docs))
                throw badRequest("trained model inference requires [docs]");
            const timeout = url.searchParams.get("timeout");
            if (timeout !== null && timeout !== "0" && timeout !== "-1" && !/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(timeout)) {
                throw badRequest("trained model inference [timeout] must be a valid duration");
            }
            sendJson(response, 200, await context.engine.inferMlTrainedModel(third, body.docs, body.inference_config));
            return true;
        }
        if (parts.length === 5 && third && fourth === "definition" && method === "PUT") {
            const part = Number(parts[4]);
            if (!Number.isSafeInteger(part) || part < 0)
                throw badRequest("trained model definition [part] must be a non-negative integer");
            await context.engine.putMlTrainedModelDefinitionPart(third, part, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "vocabulary" && method === "PUT") {
            await context.engine.putMlTrainedModelVocabulary(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 5 && third && fourth === "model_aliases" && method === "PUT") {
            await context.engine.putMlTrainedModelAlias(third, parts[4]!, queryBooleanParameter(url, "reassign", false));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 5 && third && fourth === "model_aliases" && method === "DELETE") {
            await context.engine.deleteMlTrainedModelAlias(third, parts[4]!);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 5 && third && fourth === "deployment" && parts[4] === "_start" && method === "POST") {
            const body = await readOptionalBody();
            if (body.id !== undefined && body.id !== third)
                throw badRequest("trained model deployment body [id] must match the path ID");
            const options = { ...body };
            for (const key of ["deployment_id", "number_of_allocations", "threads_per_allocation", "queue_capacity", "cache_size", "priority"]) {
                const value = url.searchParams.get(key);
                if (value !== null)
                    options[key] = ["number_of_allocations", "threads_per_allocation", "queue_capacity"].includes(key) ? Number(value) : value;
            }
            if (url.searchParams.has("timeout"))
                mlDuration(url, "timeout");
            const waitFor = url.searchParams.get("wait_for") ?? "started";
            if (!["started", "starting", "fully_allocated"].includes(waitFor))
                throw badRequest("trained model deployment [wait_for] must be [started], [starting], or [fully_allocated]");
            const model = await context.engine.startMlTrainedModelDeployment(third, options);
            sendJson(response, 200, assignmentResponse(model));
            return true;
        }
        if (parts.length === 5 && third && fourth === "deployment" && parts[4] === "_stop" && method === "POST") {
            const body = await readOptionalBody();
            if (body.id !== undefined && body.id !== third)
                throw badRequest("trained model deployment body [id] must match the path ID");
            const allow = body.allow_no_match === undefined ? allowNoMatch : body.allow_no_match === true;
            const stopped = await context.engine.stopMlTrainedModelDeployment(third, {
                allowNoMatch: allow,
                force: body.force === undefined ? queryBooleanParameter(url, "force", false) : body.force === true,
            });
            sendJson(response, 200, { stopped: stopped !== undefined });
            return true;
        }
        if (parts.length === 5 && third && fourth === "deployment" && parts[4] === "_update" && method === "POST") {
            const body = await readOptionalBody();
            const options = { ...body };
            const numberOfAllocations = url.searchParams.get("number_of_allocations");
            if (numberOfAllocations !== null)
                options.number_of_allocations = Number(numberOfAllocations);
            const model = await context.engine.updateMlTrainedModelDeployment(third, options);
            sendJson(response, 200, assignmentResponse(model));
            return true;
        }
        if (parts.length === 6 && third && fourth === "deployment" && parts[4] === "cache" && parts[5] === "_clear" && method === "POST") {
            const model = context.engine.getMlTrainedModel(third);
            if (model.deployment?.state !== "started")
                throw notFound("resource_not_found_exception", `trained model deployment [${model.model_id}] is not started`);
            await context.engine.clearMlTrainedModelInferenceCache(third);
            sendJson(response, 200, { cleared: true });
            return true;
        }
    }
    if (second === "anomaly_detectors") {
        const mlModelSnapshotResponse = (snapshot: MlAnomalyModelSnapshot) => {
            const { modelState: _modelState, dataStats: _dataStats, results: _results, ...metadata } = snapshot;
            return metadata;
        };
        if (third && parts[3] === "model_snapshots") {
            const snapshotId = parts[4];
            const action = parts[5];
            const isUpgradeStats = parts.length === 7 && action === "_upgrade" && parts[6] === "_stats" && method === "GET";
            if (isUpgradeStats) {
                const jobs = getMlJobs(third);
                if (jobs.length === 0 && !queryBooleanParameter(url, "allow_no_match", true))
                    noMlMatch("anomaly detection job", third);
                const snapshots = jobs.flatMap((job) => context.engine.getMlAnomalyModelSnapshots(job.id, snapshotId ?? "_all"));
                const upgrades = snapshots.map((snapshot) => ({
                    job_id: snapshot.job_id,
                    snapshot_id: snapshot.snapshot_id,
                    state: "stopped",
                    node: {
                        [context.cluster.localNode.id]: {
                            name: context.cluster.localNode.name,
                            ephemeral_id: context.cluster.localNode.id,
                            id: context.cluster.localNode.id,
                            transport_address: context.cluster.localNode.transportAddress,
                            external_id: context.cluster.localNode.id,
                            attributes: context.cluster.localNode.attributes ?? {},
                            roles: context.cluster.localNode.roles,
                            version: ELASTICSEARCH_VERSION_INFO.number,
                            min_index_version: 0,
                            max_index_version: 0,
                        },
                    },
                    assignment_explanation: "",
                }));
                sendJson(response, 200, { count: upgrades.length, model_snapshot_upgrades: upgrades });
                return true;
            }
            if (parts.length === 5 && snapshotId && method === "DELETE") {
                await context.engine.deleteMlAnomalyModelSnapshot(third, snapshotId);
                sendJson(response, 200, { acknowledged: true });
                return true;
            }
            if (parts.length === 6 && snapshotId && action === "_update" && method === "POST") {
                const snapshot = await context.engine.updateMlAnomalyModelSnapshot(third, snapshotId, await readJson(request, context.maxRequestBytes));
                sendJson(response, 200, { acknowledged: true, model: mlModelSnapshotResponse(snapshot) });
                return true;
            }
            if (parts.length === 6 && snapshotId && action === "_revert" && method === "POST") {
                const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
                const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
                const rawDelete = body.delete_intervening_results ?? url.searchParams.get("delete_intervening_results");
                const deleteInterveningResults = rawDelete === undefined || rawDelete === null ? false
                    : typeof rawDelete === "boolean" ? rawDelete
                        : rawDelete === "true" ? true : rawDelete === "false" ? false
                            : (() => { throw badRequest("[delete_intervening_results] must be a boolean"); })();
                const snapshot = await context.engine.revertMlAnomalyModelSnapshot(third, snapshotId, deleteInterveningResults);
                sendJson(response, 200, { model: mlModelSnapshotResponse(snapshot) });
                return true;
            }
            if (parts.length === 6 && snapshotId && action === "_upgrade" && method === "POST") {
                queryBooleanParameter(url, "wait_for_completion", false);
                mlDuration(url, "timeout");
                await context.engine.upgradeMlAnomalyModelSnapshot(third, snapshotId);
                sendJson(response, 200, { node: context.cluster.localNode.id, completed: true });
                return true;
            }
            if ((parts.length === 4 || parts.length === 5) && ["GET", "POST"].includes(method)) {
                const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
                const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
                const option = (name: string) => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
                const jobs = getMlJobs(third);
                if (jobs.length === 0 && !allowNoMatch)
                    noMlMatch("anomaly detection job", third);
                let snapshots = jobs.flatMap((job) => context.engine.getMlAnomalyModelSnapshots(job.id, snapshotId ?? "_all"));
                const queryTime = (name: string) => {
                    const value = option(name);
                    if (value === undefined || value === null || value === "" || String(value) === "-1")
                        return undefined;
                    const numeric = Number(value);
                    if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value)))
                        return numeric;
                    const parsed = Date.parse(String(value));
                    if (!Number.isFinite(parsed))
                        throw badRequest(`model snapshot [${name}] must be an epoch-millisecond or ISO 8601 value`);
                    return parsed;
                };
                const start = queryTime("start");
                const end = queryTime("end");
                snapshots = snapshots.filter((snapshot) => (start === undefined || snapshot.timestamp > start)
                    && (end === undefined || snapshot.timestamp < end));
                const rawSort = option("sort");
                const sort = typeof rawSort === "string" && rawSort.length > 0 ? rawSort : "timestamp";
                const rawDesc = option("desc");
                const desc = rawDesc === true || rawDesc === "true";
                if (rawDesc !== undefined && rawDesc !== true && rawDesc !== false && rawDesc !== "true" && rawDesc !== "false") {
                    throw badRequest("model snapshot [desc] must be a boolean");
                }
                snapshots.sort((left, right) => {
                    const leftValue = (left as unknown as Record<string, unknown>)[sort];
                    const rightValue = (right as unknown as Record<string, unknown>)[sort];
                    const order = typeof leftValue === "number" && typeof rightValue === "number"
                        ? leftValue - rightValue
                        : String(leftValue ?? "").localeCompare(String(rightValue ?? ""));
                    return desc ? -order : order;
                });
                const page = asObject(body.page) ?? {};
                const pageNumber = (name: string, fallback: number) => {
                    const raw = page[name] ?? body[name] ?? url.searchParams.get(name) ?? fallback;
                    const value = Number(raw);
                    if (!Number.isSafeInteger(value) || value < 0)
                        throw badRequest(`model snapshot page [${name}] must be a non-negative integer`);
                    return value;
                };
                const from = pageNumber("from", 0);
                const size = pageNumber("size", hasBody ? 10_000 : 100);
                sendJson(response, 200, {
                    count: snapshots.length,
                    model_snapshots: snapshots.slice(from, from + size).map(mlModelSnapshotResponse),
                });
                return true;
            }
        }
        if (parts.length === 3 && third === "_estimate_model_memory" && method === "POST") {
            const body = await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, { model_memory_estimate: estimateMlAnomalyModelMemory(body) });
            return true;
        }
        if (third && parts.length === 4 && fourth === "_forecast" && method === "POST") {
            const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
            const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
            const option = (name: string) => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
            const duration = ilmDurationMilliseconds(option("duration") ?? "1d");
            const rawExpiresIn = option("expires_in") ?? "14d";
            const expiresIn = rawExpiresIn === 0 || rawExpiresIn === "0" ? 0 : ilmDurationMilliseconds(rawExpiresIn);
            if (duration === undefined || duration <= 0)
                throw badRequest("forecast [duration] must be a positive duration");
            if (expiresIn === undefined || expiresIn < 0)
                throw badRequest("forecast [expires_in] must be a non-negative duration");
            const rawMaxMemory = String(option("max_model_memory") ?? "20mb").toLowerCase();
            const memoryMatch = /^(\d+(?:\.\d+)?)(b|kb|mb|gb)$/.exec(rawMaxMemory);
            if (!memoryMatch)
                throw badRequest("forecast [max_model_memory] must be a byte size between [1mb] and [500mb]");
            const memoryUnit = { b: 1, kb: 1_024, mb: 1_048_576, gb: 1_073_741_824 }[memoryMatch[2]!]!;
            const maxMemoryBytes = Number(memoryMatch[1]) * memoryUnit;
            if (!Number.isFinite(maxMemoryBytes) || maxMemoryBytes < 1_048_576 || maxMemoryBytes > 500 * 1_048_576) {
                throw badRequest("forecast [max_model_memory] must be between [1mb] and [500mb]");
            }
            const forecast = await context.engine.createMlAnomalyForecast(third, {
                durationMs: duration,
                expiresInMs: expiresIn,
                maxModelMemory: rawMaxMemory,
            });
            sendJson(response, 200, { acknowledged: true, forecast_id: forecast.forecast_id });
            return true;
        }
        if (third && fourth === "_forecast" && (parts.length === 4 || parts.length === 5) && method === "DELETE") {
            const forecastSelector = parts[4] ?? "_all";
            mlDuration(url, "timeout");
            const allowNoForecasts = queryBooleanParameter(url, "allow_no_forecasts", true);
            await context.engine.deleteMlAnomalyForecasts(third, forecastSelector, allowNoForecasts);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 2 && method === "GET") {
            const jobs = getMlJobs();
            sendJson(response, 200, { count: jobs.length, jobs: jobs.map(mlJobResponse) });
            return true;
        }
        if (parts.length === 3 && third === "_stats" && method === "GET") {
            const jobs = getMlJobs();
            sendJson(response, 200, {
                count: jobs.length,
                jobs: jobs.map(mlJobStatsResponse),
            });
            return true;
        }
        if (parts.length === 3 && third && method === "GET") {
            const jobs = getMlJobs(third);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("anomaly detection job", third);
            sendJson(response, 200, { count: jobs.length, jobs: jobs.map(mlJobResponse) });
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            const config = await readJson(request, context.maxRequestBytes);
            const job = await context.engine.putMlAnomalyJob(third, config);
            sendJson(response, 200, mlJobResponse(job));
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            const jobs = getMlJobs(third);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("anomaly detection job", third);
            const force = queryBooleanParameter(url, "force", false);
            for (const job of jobs)
                await context.engine.deleteMlAnomalyJob(job.id, force);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_stats" && method === "GET") {
            const jobs = getMlJobs(third);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("anomaly detection job", third);
            sendJson(response, 200, { count: jobs.length, jobs: jobs.map(mlJobStatsResponse) });
            return true;
        }
        if (parts.length === 4 && third && ["_open", "_close"].includes(fourth ?? "") && method === "POST") {
            const jobs = getMlJobs(third);
            if (jobs.length === 0 && !allowNoMatch)
                noMlMatch("anomaly detection job", third);
            const state = fourth === "_open" ? "opened" : "closed";
            for (const job of jobs)
                await context.engine.setMlAnomalyJobState(job.id, state);
            sendJson(response, 200, state === "opened"
                ? { opened: true, node: context.cluster.localNode.id, assignment_explanation: "" }
                : { closed: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_update" && method === "POST") {
            const config = await readJson(request, context.maxRequestBytes);
            const job = await context.engine.updateMlAnomalyJob(third, config);
            sendJson(response, 200, { acknowledged: true, job_id: job.id });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_data" && method === "POST") {
            const input = await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, await context.engine.postMlAnomalyData(third, input));
            return true;
        }
        if (parts.length === 4 && third && fourth === "_flush" && method === "POST") {
            await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, context.engine.flushMlAnomalyJob(third));
            return true;
        }
        if (parts.length === 4 && third && fourth === "_reset" && method === "POST") {
            await readJson(request, context.maxRequestBytes);
            await context.engine.resetMlAnomalyJob(third);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    if (second === "anomaly_detectors" && third && fourth === "results"
        && (method === "GET" || method === "POST")) {
        const resultType = parts[4];
        const categoryIdPath = resultType === "categories" && parts.length === 6 ? parts[5] : undefined;
        const timestampPath = resultType === "buckets" && parts.length === 6 ? parts[5] : undefined;
        if (parts.length !== 5 && parts.length !== 6)
            return false;
        if (!["records", "buckets", "categories", "influencers", "overall_buckets"].includes(resultType ?? ""))
            return false;
        if (parts.length === 6 && resultType !== "buckets" && resultType !== "categories")
            return false;
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
        const page = asObject(body.page) ?? {};
        const option = (name: string) => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
        const timeOption = (name: string) => {
            const value = option(name);
            if (value === undefined || value === null || value === "" || String(value) === "-1")
                return undefined;
            if (typeof value === "number" && Number.isFinite(value))
                return value;
            const numeric = Number(value);
            if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value)))
                return numeric;
            const parsed = Date.parse(String(value));
            if (!Number.isFinite(parsed))
                throw badRequest("ML result time filter [" + name + "] is invalid");
            return parsed;
        };
        const booleanOption = (name: string, fallback: boolean) => {
            const value = option(name);
            if (value === undefined)
                return fallback;
            if (typeof value === "boolean")
                return value;
            if (value === "true")
                return true;
            if (value === "false")
                return false;
            throw badRequest("ML result option [" + name + "] must be a boolean");
        };
        const numberOption = (name: string, fallback: number) => {
            const value = option(name);
            if (value === undefined)
                return fallback;
            const parsed = Number(value);
            if (!Number.isFinite(parsed) || parsed < 0)
                throw badRequest("ML result option [" + name + "] must be a non-negative number");
            return parsed;
        };
        const pageValue = (name: string, fallback: number) => {
            const raw = page[name] ?? body[name] ?? url.searchParams.get(name) ?? fallback;
            const parsed = Number(raw);
            if (!Number.isSafeInteger(parsed) || parsed < 0)
                throw badRequest("ML result page [" + name + "] must be a non-negative integer");
            return parsed;
        };
        if (resultType === "categories") {
            const job = context.engine.getMlAnomalyJob(third);
            const categoryId = categoryIdPath === undefined ? undefined : Number(categoryIdPath);
            if (categoryId !== undefined && (!Number.isSafeInteger(categoryId) || categoryId < 0)) {
                throw badRequest("ML category path [category_id] must be a non-negative integer");
            }
            const partitionValue = option("partition_field_value");
            const categories = (job.categories ?? []).filter((category) => (categoryId === undefined || Number(category.category_id) === categoryId)
                && (partitionValue === undefined || category.partition_field_value === String(partitionValue)));
            const from = pageValue("from", 0);
            const size = pageValue("size", hasBody ? 10_000 : 100);
            sendJson(response, 200, { categories: categories.slice(from, from + size), count: categories.length });
            return true;
        }
        const start = timeOption("start");
        const end = timeOption("end");
        const pathTimestamp = timestampPath === undefined ? undefined : (() => {
            const numeric = Number(timestampPath);
            if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(timestampPath))
                return numeric;
            const parsed = Date.parse(timestampPath);
            if (!Number.isFinite(parsed))
                throw badRequest("ML result timestamp path is invalid");
            return parsed;
        })();
        const startTime = pathTimestamp ?? start;
        const endTime = pathTimestamp ?? end;
        const desc = booleanOption("desc", false);
        const excludeInterim = booleanOption("exclude_interim", false);
        const from = pageValue("from", 0);
        const size = pageValue("size", 100);
        const defaultSort = resultType === "records" ? "record_score"
            : resultType === "influencers" ? "influencer_score" : "timestamp";
        const sort = String(option("sort") ?? defaultSort);
        const compare = (left: Record<string, unknown>, right: Record<string, unknown>) => {
            const leftValue = (left as unknown as Record<string, unknown>)[sort];
            const rightValue = (right as unknown as Record<string, unknown>)[sort];
            const difference = typeof leftValue === "number" && typeof rightValue === "number"
                ? leftValue - rightValue
                : String(leftValue ?? "").localeCompare(String(rightValue ?? ""));
            return desc ? -difference : difference;
        };
        if (resultType === "influencers") {
            const job = context.engine.getMlAnomalyJob(third);
            const minimumScore = numberOption("influencer_score", 0);
            const fieldName = option("influencer_field_name");
            const fieldValue = option("influencer_field_value");
            const influencers = deriveMlAnomalyInfluencers(job.results?.records ?? []).filter((influencer) => Number(influencer.influencer_score ?? 0) >= minimumScore
                && (startTime === undefined || Number(influencer.timestamp) > startTime)
                && (endTime === undefined || Number(influencer.timestamp) < endTime)
                && (!excludeInterim || influencer.is_interim !== true)
                && (fieldName === undefined || influencer.influencer_field_name === fieldName)
                && (fieldValue === undefined || influencer.influencer_field_value === String(fieldValue)));
            influencers.sort(compare);
            sendJson(response, 200, { count: influencers.length, influencers: influencers.slice(from, from + size) });
            return true;
        }
        if (resultType === "overall_buckets") {
            const jobs = context.engine.getMlAnomalyJobs(third);
            if (jobs.length === 0 && !booleanOption("allow_no_match", true))
                noMlMatch("anomaly detection job", third);
            const jobSpanMilliseconds = (job: MlAnomalyJobRecord) => {
                const analysisConfig = asObject(job.config.analysis_config);
                const configured = ilmDurationMilliseconds(analysisConfig?.bucket_span);
                if (configured !== undefined && Number.isFinite(configured) && configured > 0)
                    return configured;
                return Math.max(0, ...(job.results?.buckets ?? []).map((bucket) => Number(bucket.bucket_span) * 1_000));
            };
            const jobSpans = jobs.map(jobSpanMilliseconds).filter((span) => Number.isFinite(span) && span > 0);
            const defaultBucketSpan = jobSpans.length > 0 ? Math.max(...jobSpans) : 300_000;
            const requestedBucketSpan = option("bucket_span");
            const bucketSpanMilliseconds = requestedBucketSpan === undefined
                ? defaultBucketSpan
                : ilmDurationMilliseconds(requestedBucketSpan);
            if (bucketSpanMilliseconds === undefined || !Number.isFinite(bucketSpanMilliseconds) || bucketSpanMilliseconds <= 0) {
                throw badRequest("ML result [bucket_span] must be a positive duration");
            }
            if (bucketSpanMilliseconds < defaultBucketSpan) {
                throw badRequest("ML result [bucket_span] must be greater than or equal to the largest job bucket span");
            }
            const rawTopN = option("top_n");
            const topN = rawTopN === undefined ? 1 : Number(rawTopN);
            if (!Number.isSafeInteger(topN) || topN < 1)
                throw badRequest("ML result [top_n] must be a positive integer");
            const groupedBuckets = new Map();
            for (const job of jobs) {
                for (const bucket of job.results?.buckets ?? []) {
                    const timestamp = Number(bucket.timestamp);
                    if (!Number.isFinite(timestamp))
                        continue;
                    const overallTimestamp = Math.floor(timestamp / bucketSpanMilliseconds) * bucketSpanMilliseconds;
                    const group = groupedBuckets.get(overallTimestamp) ?? { scores: new Map(), isInterim: false };
                    const score = Number(bucket.anomaly_score ?? 0);
                    group.scores.set(job.id, Math.max(group.scores.get(job.id) ?? 0, Number.isFinite(score) ? score : 0));
                    group.isInterim ||= bucket.is_interim === true;
                    groupedBuckets.set(overallTimestamp, group);
                }
            }
            const minimumScore = numberOption("overall_score", 0);
            const overallBuckets = [...groupedBuckets].map(([timestamp, group]) => {
                const jobScores = [...group.scores].map(([job_id, max_anomaly_score]) => ({ job_id, max_anomaly_score }));
                const topScores = jobScores.map((entry) => entry.max_anomaly_score).sort((left, right) => right - left).slice(0, topN);
                const overallScore = topScores.length === 0 ? 0 : topScores.reduce((sum, score) => sum + score, 0) / topScores.length;
                return {
                    bucket_span: bucketSpanMilliseconds / 1_000,
                    is_interim: group.isInterim,
                    jobs: jobScores.sort((left, right) => left.job_id.localeCompare(right.job_id)),
                    overall_score: overallScore,
                    result_type: "overall_bucket",
                    timestamp,
                    timestamp_string: new Date(timestamp).toISOString(),
                };
            }).filter((bucket) => bucket.overall_score >= minimumScore
                && (startTime === undefined || bucket.timestamp > startTime)
                && (endTime === undefined || bucket.timestamp < endTime)
                && (!excludeInterim || bucket.is_interim !== true));
            overallBuckets.sort(compare);
            sendJson(response, 200, { count: overallBuckets.length, overall_buckets: overallBuckets.slice(from, from + size) });
            return true;
        }
        const job = context.engine.getMlAnomalyJob(third);
        if (resultType === "records") {
            const minimumScore = numberOption("record_score", 0);
            const filtered = (job.results?.records ?? []).filter((record) => Number(record.record_score ?? record.anomaly_score ?? 0) >= minimumScore
                && (startTime === undefined || Number(record.timestamp) >= startTime)
                && (endTime === undefined || Number(record.timestamp) <= endTime)
                && (!excludeInterim || record.is_interim !== true));
            filtered.sort(compare);
            sendJson(response, 200, {
                count: filtered.length,
                records: filtered.slice(from, from + size).map(({ ml_influencer_values: _internal, ...record }) => record),
            });
            return true;
        }
        const minimumScore = numberOption("anomaly_score", 0);
        const expand = booleanOption("expand", false);
        const filtered = (job.results?.buckets ?? []).filter((bucket) => Number(bucket.anomaly_score ?? 0) >= minimumScore
            && (startTime === undefined || Number(bucket.timestamp) >= startTime)
            && (endTime === undefined || Number(bucket.timestamp) <= endTime)
            && (!excludeInterim || bucket.is_interim !== true));
        filtered.sort(compare);
        const buckets = filtered.slice(from, from + size).map((bucket) => {
            if (expand)
                return {
                    ...bucket,
                    ...(Array.isArray(bucket.records) ? {
                        records: bucket.records.map(({ ml_influencer_values: _internal, ...record }) => record),
                    } : {}),
                };
            const { records: _records, ...summary } = bucket;
            return summary;
        });
        sendJson(response, 200, { count: filtered.length, buckets });
        return true;
    }
    if (second === "datafeeds") {
        if (parts.length === 2 && method === "GET") {
            const datafeeds = getMlFeeds();
            sendJson(response, 200, { count: datafeeds.length, datafeeds: datafeeds.map(mlDatafeedResponse) });
            return true;
        }
        if (parts.length === 3 && third === "_stats" && method === "GET") {
            const datafeeds = getMlFeeds();
            sendJson(response, 200, { count: datafeeds.length, datafeeds: datafeeds.map(mlDatafeedStatsResponse) });
            return true;
        }
        if (parts.length === 3 && third && method === "GET") {
            const datafeeds = getMlFeeds(third);
            if (datafeeds.length === 0 && !allowNoMatch)
                noMlMatch("datafeed", third);
            sendJson(response, 200, { count: datafeeds.length, datafeeds: datafeeds.map(mlDatafeedResponse) });
            return true;
        }
        if (parts.length === 3 && third && method === "PUT") {
            const config = await readJson(request, context.maxRequestBytes);
            await context.engine.putMlDatafeed(third, config);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 3 && third && method === "DELETE") {
            const datafeeds = getMlFeeds(third);
            if (datafeeds.length === 0 && !allowNoMatch)
                noMlMatch("datafeed", third);
            for (const datafeed of datafeeds)
                await context.engine.deleteMlDatafeed(datafeed.id);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_stats" && method === "GET") {
            const datafeeds = getMlFeeds(third);
            if (datafeeds.length === 0 && !allowNoMatch)
                noMlMatch("datafeed", third);
            sendJson(response, 200, { count: datafeeds.length, datafeeds: datafeeds.map(mlDatafeedStatsResponse) });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_start" && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const parseDatafeedTime = (value: unknown, name: string) => {
                if (value === undefined || value === null || value === "")
                    return undefined;
                if (typeof value === "number" && Number.isFinite(value))
                    return value;
                const numeric = Number(value);
                if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value)))
                    return numeric;
                const parsed = Date.parse(String(value));
                if (Number.isFinite(parsed))
                    return parsed;
                throw badRequest("datafeed start option [" + name + "] must be an epoch-millisecond or ISO 8601 value");
            };
            const start = parseDatafeedTime(body.start ?? url.searchParams.get("start") ?? undefined, "start");
            const end = parseDatafeedTime(body.end ?? url.searchParams.get("end") ?? undefined, "end");
            if (start !== undefined && end !== undefined && end <= start) {
                throw badRequest("datafeed start option [end] must be later than [start]");
            }
            const datafeed = await context.engine.setMlDatafeedState(third, "started", false, {
                ...(start === undefined ? {} : { startTime: start }),
                ...(end === undefined ? {} : { endTime: end }),
            });
            sendJson(response, 200, { node: context.cluster.localNode.id, started: datafeed.state === "started" });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_stop" && method === "POST") {
            const closeJob = queryBooleanParameter(url, "close_job", false);
            await context.engine.setMlDatafeedState(third, "stopped", closeJob);
            sendJson(response, 200, { stopped: true });
            return true;
        }
        if (parts.length === 4 && third && fourth === "_update" && method === "POST") {
            const config = await readJson(request, context.maxRequestBytes);
            await context.engine.updateMlDatafeed(third, config);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    return false;
}
