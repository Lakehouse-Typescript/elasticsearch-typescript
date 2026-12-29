import { randomBytes, randomUUID } from "node:crypto";
import { indexedSource } from "../core/indexed-source.js";
import {
  type Server as HttpServer,
  type IncomingMessage,
  type OutgoingHttpHeaders,
  type RequestOptions,
  type ServerResponse,
  createServer as createHttpServer,
  request as httpRequest,
} from "node:http";
import {
  type Server as HttpsServer,
  createServer as createHttpsServer,
  request as httpsRequest,
} from "node:https";
import { resolve } from "node:path";
import { createSecureContext } from "node:tls";
import { stringify as stringifyYaml } from "yaml";
import { searchMaxBuckets } from "../core/aggregation-budget.js";
import { allocationAwarenessDecisions } from "../core/allocation-awareness.js";
import {
  allocationAllowRebalanceDecision,
  allocationClusterRebalanceDecision,
  allocationEnableDecision,
  allocationMaxRetryDecision,
  allocationRebalanceDecision,
  allocationShardLimitDecision,
  resetAllocationFailures,
} from "../core/allocation-controls.js";
import { delayedAllocationState, formatNodeLeftAllocationDelay } from "../core/allocation-delay.js";
import {
  allocationDiskDecision,
  diskNodeInfo,
  diskRerouteIntervalMilliseconds,
  diskWatermarkBlockChanges,
} from "../core/allocation-disk.js";
import { allocationFilterDecisions } from "../core/allocation-filters.js";
import { allocationRecoveryLimits, recoveryLimitAllows } from "../core/allocation-recovery.js";
import { allocationSameShardHostDecision } from "../core/allocation-same-shard.js";
import { allocationTierDecisions } from "../core/allocation-tiers.js";
import {
  type ShardAllocationPlan,
  type ShardCopyAllocation,
  allocationActivityConditions,
  assignmentsFromPlan,
  planShardAllocations,
} from "../core/allocation.js";
import { analyzedTokens } from "../core/analysis.js";
import { autoscalingCapacityResponse } from "../core/autoscaling.js";
import { CcrFollowerService } from "../core/ccr-follower.js";
import { CcrRestoreSourceService } from "../core/ccr-restore-source.js";
import {
  CCR_CLEAR_RESTORE_SESSION_ACTION,
  CCR_RESTORE_FILE_CHUNK_ACTION,
  CCR_RESTORE_SESSION_ACTION,
  decodeCcrClearRestoreSessionRequest,
  decodeCcrRestoreFileChunkRequest,
  decodeCcrRestoreSessionRequest,
  encodeCcrRestoreFileChunkResponsePayload,
  encodeCcrRestoreSessionResponsePayload,
} from "../core/ccr-restore-transport.js";
import {
  CCR_RETENTION_LEASE_ADD_ACTION,
  CCR_RETENTION_LEASE_REMOVE_ACTION,
  CCR_RETENTION_LEASE_RENEW_ACTION,
  ccrRetentionLeaseId,
  decodeCcrRetentionLeaseActionRequest,
} from "../core/ccr-retention-transport.js";
import {
  decodeIndicesStatsIndexRequestPayload,
  encodeLeaderShardStatsResponsePayload,
  INDICES_STATS_ACTION,
} from "../core/ccr-stats-transport.js";
import {
  CCR_SHARD_CHANGES_ACTION,
  decodeCcrShardChangesRequestPayload,
  encodeCcrShardChangesResponsePayload,
} from "../core/ccr-transport.js";
import { loadClusterFaultDetectionSettings } from "../core/cluster-fault-detection.js";
import { type ClusterNodeInfo, type ClusterNodeMetrics, ClusterMembership } from "../core/cluster.js";
import {
  dataStreamLifecycleResponse,
  dataStreamRolloverConditionsForExplain,
  failureStoreLifecycleResponse,
  globalRetentionResponse,
  parseDataStreamRolloverConditions,
} from "../core/data-stream-lifecycle.js";
import { normalizeDownsampleConfiguration } from "../core/downsampling.js";
import { withElasticInferenceRequestHeaders } from "../core/elastic-inference.js";
import {
  type AliasAction,
  type DataStreamModifyAction,
  type DocumentResult,
  type IndexTransform,
  type QueryDocumentSnapshot,
  type ShardRecoveryDescriptor,
  type ShardRecoveryPage,
  type WriteOptions,
  DEFAULT_SEMANTIC_TEXT_INFERENCE_ID,
  ElasticsearchEngine,
} from "../core/engine.js";
import { loadEnrollmentEnabled } from "../core/enrollment.js";
import {
  decodeEqlSearchRequestPayload,
  decodeEqlSearchResponse,
  encodeEqlSearchRequestPayload,
  encodeEqlSearchResponsePayload,
  EQL_SEARCH_ACTION,
} from "../core/eql-transport.js";
import {
  type EqlSearchOptions,
  eqlIndexOptions,
  executeEql,
  isEqlSequenceQuery,
  prepareEqlSearchRequest,
  validateEqlQuery,
} from "../core/eql.js";
import { ApiError, badRequest, conflict, notFound } from "../core/errors.js";
import type { ShardFailure } from "../error-definitions.js";
import {
  loadEsqlExternalAllowedEndpointHosts,
  loadEsqlExternalSchemaMaxFields,
  readEsqlS3Dataset,
  validateAllowedEndpointHosts,
  validateEsqlExternalSchemaMaxFields,
} from "../core/esql-federation.js";
import {
  type EsqlExecutionOptions,
  attachEsqlFederationSourceContext,
  esqlColumnsForMappings,
  executeEsql,
} from "../core/esql.js";
import { SNAPSHOT_FEATURE_STATES } from "../core/feature-states.js";
import {
  type FieldCapabilitiesRequest,
  decodeFieldCapabilitiesRequestPayload,
  encodeFieldCapabilitiesResponsePayload,
  FIELD_CAPABILITIES_ACTION,
} from "../core/field-caps-transport.js";
import { GROK_PATTERNS, matchGrokPattern } from "../core/grok.js";
import { captureNodeHotThreads } from "../core/hot-threads.js";
import { formatIlmDuration, ilmDurationMilliseconds } from "../core/ilm.js";
import { resolveDateMathIndexExpression } from "../core/index-date-math.js";
import {
  type FieldGrant,
  type IndexReadPolicy,
  parseFieldGrant,
  projectMappings,
} from "../core/index-read-policy.js";
import {
  type JsonNumberTokens,
  attachJsonNumberTokens,
  exactIntegerValues,
  fieldNumberTokens,
  filterJsonNumberTokens,
  isJsonNumberTokens,
  jsonNumberTokensAtPath,
  jsonNumberTokensFor,
  parseJsonWithNumberTokens,
  withExactQueryIntegers,
} from "../core/json-number-tokens.js";
import { loadNodeAttributes } from "../core/node-attributes.js";
import { loadOidcRealms } from "../core/oidc.js";
import {
  executePainlessScript,
  executePainlessUpdateScript,
  PAINLESS_EXECUTE_API_CONTEXTS,
  scriptContextResponse,
  scriptLanguageResponse,
  validatePainlessScript,
} from "../core/painless.js";
import { cloneJsonData } from "../core/clone-json.js";
import { loadPkiRealms } from "../core/pki.js";
import {
  compareSearchSortValues,
  shardSortKeys,
  finalizeHistogramAggregations,
  moreLikeThisReferenceIndices,
  painlessDocValuesForDocument,
  reduceAggregations,
  scoreQuery,
  supportsAggregationShardReduction,
  termsLookupReferenceIndices,
} from "../core/query.js";
import { combineRankEvaluationScores, evaluateRankMetric } from "../core/rank-eval.js";
import { RemoteClusterConnections } from "../core/remote-cluster-connections.js";
import { configuredRemoteClusters, remoteClusterInfo } from "../core/remote-clusters.js";
import {
  decodeResolveIndexRequestPayload,
  encodeResolveIndexResponsePayload,
  RemoteResolveIndexActionError,
  RESOLVE_INDEX_ACTION,
} from "../core/resolve-index-transport.js";
import { type ResolveIndexOptions, INDEX_MODES, resolveLocalIndices } from "../core/resolve-index.js";
import { primaryShardCount, shardForDocument, shardsForRouting } from "../core/routing.js";
import { ownValue, safePathSegments, setSafePathValue } from "../core/safe-path.js";
import { loadSamlRealms } from "../core/saml.js";
import {
  decodeRemoteSearchClearScrollRequestPayload,
  decodeRemoteSearchQueryRequestPayload,
  decodeRemoteSearchScrollRequestPayload,
  encodeRemoteSearchClearScrollResponsePayload,
  encodeRemoteSearchResponsePayload,
  SEARCH_ACTION,
  SEARCH_CLEAR_SCROLL_ACTION,
  SEARCH_SCROLL_ACTION,
} from "../core/search-transport.js";
import { readSecureSettingsKeystore } from "../core/secure-settings.js";
import { validateDocumentSecurityQuery } from "../core/security-query.js";
import { getShardWriteTarget, ShardWriteBatchFlushError } from "../core/shard-storage.js";
import { nextSlmExecution } from "../core/slm.js";
import { SnapshotRepositoryService } from "../core/snapshots.js";
import {
  type SqlMetadataQuery,
  compileSqlQuery,
  parseSqlMetadataQuery,
  parseSqlQuery,
  sqlLikeExpression,
  sqlPlanAggregates,
} from "../core/sql.js";
import {
  structureFieldValues,
  structureMessages,
  structureRecords,
  structureText,
} from "../core/text-structure.js";
import { loadTransportSettings } from "../core/transport-settings.js";
import type {
  EnrichPolicyDefinition,
  EsqlResourceKind,
  IndexMetadata,
  SearchApplicationDefinition,
  SearchHit,
  SearchRequest,
  SearchResult,
  SemanticTextInferenceField,
  ShardAllocationAssignment,
  ShardPrimaryTermUpdate,
} from "../core/types.js";
import { executeWatcher, redactWatcherSecrets } from "../core/watcher-runtime.js";
import { nextWatcherExecution } from "../core/watcher.js";
import {
  dispatchBehavioralAnalyticsRequest,
  dispatchDataTransformRequest,
  dispatchMigrationRequest,
  dispatchRollupRequest,
} from "./analytics-routes.js";
import { dispatchConnectorRequest } from "./connector-routes.js";
import {
  esqlAsyncStatus,
  esqlBooleanOption,
  esqlResponseFormat,
  esqlResultWithoutWarnings,
  parseEsqlResourceDefinition,
  prepareEsqlResult,
  sendEsqlResult,
  setEsqlWarningHeaders,
} from "./esql-http.js";
import { dispatchGraphExploreRequest } from "./graph-routes.js";
import {
  decodePath,
  ELASTICSEARCH_VERSION_INFO,
  eqlDurationMilliseconds,
  formatCatBytes,
  formatCatText,
  globMatch,
  INTERNAL_AUTH_HEADER,
  isStartedShardCopy,
  mappingFieldEntries,
  optionalQueryInteger,
  sendCatTable,
  wildcardMatch,
} from "./http-utils.js";
import { resolveIndexQueryOptions, resolveRequestIndexOptions } from "./index-options.js";
import {
  dispatchInferenceRequest,
  executeEsqlCompletion,
  executeEsqlDenseVector,
  executeEsqlEmbedding,
  executeEsqlRerank,
  executeEsqlTextEmbedding,
  executeSemanticEmbeddingInference,
  executeSemanticTextInference,
} from "./inference.js";
import { asObject } from "./json-object.js";
import { dispatchMachineLearningRequest } from "./ml-routes.js";
import { dispatchMvtRequest } from "./mvt.js";
import { dispatchOtlpRequest } from "./otlp.js";
import { dispatchPrometheusRequest, readPrometheusPoints } from "./prometheus.js";
import { readBody, readJson } from "./request-body.js";
import {
  normalizeDocumentSourceSelector,
  queryBooleanParameter,
  sourceSelectorFromUrl,
} from "./request-parameters.js";
import { sendBinary, sendJson, sendText, setResponseFormatting, stringifyJsonWithBigInts } from "./response.js";
import { assertSearchBody, parseSearchRequest } from "./search-request.js";
import { typedAggregations, typedSuggestions } from "./typed-keys.js";
import {
  authenticateRequest,
  authorizeGeoShapeReferences,
  authorizeRequest,
  dispatchSecurityRequest,
  geoShapeReferenceIndices,
  principalHasClusterPrivilege,
  principalHasIndexPrivilege,
  principalHasRemoteIndexPrivilege,
  roleGrantsIndex,
  securityException,
} from "./security-http.js";
import type { HttpContext, HttpPrincipal, ShardSearchTarget } from "./server-context.js";
import type {
  BulkTask,
  ByQueryTask,
  ByQueryTaskOptions,
  EnrichTask,
  EqlAsyncSearch,
  EsqlAsyncQuery,
  InboundEqlTransportTask,
  ReindexTask,
  ShardRecoveryStatus,
  SqlAsyncSearch,
  SqlColumn,
  SqlCursor,
  SqlDistributedCursor,
  SqlShardCursor,
  TaskProgress,
  TrackedTaskOptions,
} from "./server-state.js";
import {
  resolveSqlColumns,
  sqlHasComputedSort,
  sqlRowsFromResult,
  sqlSearchFields,
  validateSqlTimeZone,
} from "./sql-runtime.js";
import {
  decodeTextStructureBody,
  textStructureDuration,
  textStructureOptions,
  textStructureSampleLimit,
  textStructureSourceValue,
} from "./text-structure-request.js";
import { loadTlsMaterial, tlsCertificateInfo } from "./tls.js";
import { dispatchWatcherRequest } from "./watcher-routes.js";

type RemoteSearchTarget = { alias: string; indices: string[] };

type TrackedTask = { id: number; taskId: string; node: ClusterNodeInfo; action: string; description: string; startTime: number; cancellable: boolean; cancelled: boolean; isRunning: () => boolean; completion?: Promise<void>; cancel?: () => unknown; status?: () => unknown; response?: () => unknown; error?: () => unknown; persistentResult?: boolean; parentTaskId?: string };


export interface ElasticsearchServerOptions {
  dataPath?: string;
  configPath?: string;
  inferenceEncryptionKey?: string;
  esqlExternalAllowedEndpointHosts?: string[];
  esqlExternalSchemaMaxFields?: number;
  host?: string;
  port?: number;
  httpAdvertiseHost?: string;
  clusterName?: string;
  nodeName?: string;
  nodeRoles?: string[];
  transportHost?: string;
  transportAdvertiseHost?: string;
  transportPort?: number;
  transportTls?: boolean;
  transportTlsCertificate?: string;
  transportTlsPrivateKey?: string;
  transportTlsCa?: string;
  discoverySeedHosts?: string[];
  pathRepo?: string[];
  maxRequestBytes?: number;
  securityEnabled?: boolean;
  elasticPassword?: string;
  secureSettingsPassword?: string;
  httpTls?: boolean;
  httpTlsCertificate?: string;
  httpTlsPrivateKey?: string;
  httpTlsCa?: string;
  httpTlsEnrollmentCaCertificate?: string;
  httpTlsEnrollmentCaPrivateKey?: string;
  transportTlsEnrollmentCaCertificate?: string;
}


export type ElasticsearchHttpServer = HttpServer | HttpsServer;

const XPACK_FEATURE_NAMES = [
    "aggregate_metric", "analytics", "archive", "ccr", "columnar", "data_streams", "data_tiers", "enrich",
    "enterprise_search", "eql", "esql", "graph", "gpu_vector_indexing", "ilm", "logstash", "logsdb",
    "logsdb_columnar", "ml", "monitoring", "rollup", "runtime_fields", "searchable_snapshots", "security",
    "slm", "spatial", "sql", "transform", "universal_profiling", "voting_only", "watcher",
];

const XPACK_IMPLEMENTED_FEATURES = new Set([
    "data_streams", "data_tiers", "enrich", "eql", "esql", "graph", "ilm", "monitoring", "searchable_snapshots",
    "security", "slm", "spatial", "sql", "transform", "voting_only", "watcher",
]);

const STREAM_TYPES = ["logs", "logs.otel", "logs.ecs"];

function internalSemanticTextReindexPayload(context: HttpContext, request: IncomingMessage, value: unknown): {
    source: unknown; semanticTextInferenceFields?: Record<string, SemanticTextInferenceField>; sourceNumberTokens?: JsonNumberTokens
} {
    const expectedToken = context.engine.getSecurityInternalToken();
    if (!expectedToken || request.headers[INTERNAL_AUTH_HEADER] !== expectedToken) {
        const sourceNumberTokens = jsonNumberTokensFor(value);
        return { source: value, ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }) };
    }
    const envelope = asObject(asObject(value)?.[INTERNAL_SEMANTIC_TEXT_REINDEX_FIELD]);
    if (!envelope) {
        const sourceNumberTokens = jsonNumberTokensFor(value);
        return { source: value, ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }) };
    }
    const source = envelope.source;
    const rawSemanticTextInferenceFields = envelope.semanticTextInferenceFields;
    const semanticTextInferenceFields = asObject(rawSemanticTextInferenceFields);
    const sourceNumberTokens = envelope.sourceNumberTokens;
    if (!asObject(source)
        || rawSemanticTextInferenceFields !== undefined && semanticTextInferenceFields === undefined
        || sourceNumberTokens !== undefined && !isJsonNumberTokens(sourceNumberTokens)) {
        throw badRequest("internal semantic_text reindex write is malformed");
    }
    return {
        source,
        ...(semanticTextInferenceFields === undefined ? {} : { semanticTextInferenceFields: semanticTextInferenceFields as Record<string, SemanticTextInferenceField> }),
        ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens: sourceNumberTokens }),
    };
}

function resolvePainlessUpdateScript(engine: ElasticsearchEngine, value: unknown) {
    if (typeof value === "string")
        return { source: value, params: {} as Record<string, unknown> };
    const script = asObject(value);
    if (!script)
        throw badRequest("update script must be a string or an object");
    const lang = script.lang ?? "painless";
    if (lang !== "painless")
        throw badRequest(`script language [${String(lang)}] is not available for document updates`);
    const params = script.params === undefined ? {} : asObject(script.params);
    if (!params)
        throw badRequest("update script [params] must be an object");
    let source = script.source;
    if (source === undefined && script.id !== undefined) {
        if (typeof script.id !== "string" || script.id.length === 0)
            throw badRequest("update script [id] must be a non-empty string");
        const stored = engine.getStoredScriptDefinition(script.id);
        if (!stored)
            throw notFound("resource_not_found_exception", `stored script [${script.id}] not found`);
        if (stored.lang !== "painless")
            throw badRequest(`stored script [${script.id}] is not a Painless script`);
        source = stored.source;
    }
    if (typeof source !== "string" || source.length === 0)
        throw badRequest("update script requires [source] or [id]");
    return { source, params };
}

async function resolveClusterResponse(context: HttpContext, expression: string|undefined, url: URL) {
    const indexOptions = ["allow_no_indices", "expand_wildcards", "ignore_throttled", "ignore_unavailable"];
    const timeoutMs = url.searchParams.has("timeout")
        ? eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000)
        : 30_000;
    if (expression === undefined) {
        const unsupported = indexOptions.find((name) => url.searchParams.has(name));
        if (unsupported)
            throw badRequest(`[${unsupported}] requires an index expression`);
        const entries = await Promise.all(context.remoteClusters.remoteClusterAliases().map(async (alias) => [alias, await context.remoteClusters.resolveCluster(alias, undefined, timeoutMs)]));
        return Object.fromEntries(entries);
    }
    const allowNoIndices = queryBooleanParameter(url, "allow_no_indices", true);
    const ignoreUnavailable = queryBooleanParameter(url, "ignore_unavailable", false);
    queryBooleanParameter(url, "ignore_throttled", false);
    const expandWildcards = (url.searchParams.get("expand_wildcards") ?? "open").split(",").map((item) => item.trim());
    const supportedWildcards = new Set(["all", "open", "closed", "hidden", "none"]);
    if (expandWildcards.length === 0 || expandWildcards.some((item) => !supportedWildcards.has(item))
        || (expandWildcards.includes("all") && expandWildcards.length > 1)
        || (expandWildcards.includes("none") && expandWildcards.length > 1)) {
        throw badRequest("[expand_wildcards] must contain supported values [all], [open], [closed], [hidden], or [none]");
    }
    const localExpressions: string[] = [];
    const remoteErrors = new Map();
    const remoteSelections = new Map();
    const includedRemoteAliases = new Set();
    const configuredRemoteAliases = context.remoteClusters.remoteClusterAliases();
    let localClusterExcluded = false;
    const selectRemote = (alias: unknown, pattern: string, excluded: boolean) => {
        const expressions = remoteSelections.get(alias) ?? [];
        expressions.push(excluded ? `-${pattern}` : pattern);
        remoteSelections.set(alias, expressions);
        includedRemoteAliases.add(alias);
    };
    for (const rawExpression of expression.split(",").map((item: string) => item.trim()).filter(Boolean)) {
        const clusterExcluded = rawExpression.startsWith("-");
        const item = clusterExcluded ? rawExpression.slice(1) : rawExpression;
        const separator = item.indexOf(":");
        if (separator < 0) {
            localExpressions.push(clusterExcluded ? `-${item || "*"}` : item || "*");
            localClusterExcluded = false;
            continue;
        }
        const clusterPattern = item.slice(0, separator);
        const rawIndexPattern = item.slice(separator + 1) || "*";
        if (!clusterPattern)
            throw badRequest("remote cluster alias cannot be empty in an index expression");
        const indexExcluded = rawIndexPattern.startsWith("-");
        if (clusterExcluded && indexExcluded) {
            throw badRequest("cannot apply exclusions to both the cluster and index expression");
        }
        const indexPattern = clusterExcluded ? rawIndexPattern : indexExcluded ? rawIndexPattern.slice(1) : rawIndexPattern;
        if (!indexPattern)
            throw badRequest("index expression cannot be empty after an exclusion prefix");
        if (clusterPattern === "_local") {
            if (clusterExcluded && indexPattern === "*")
                localClusterExcluded = true;
            else {
                localClusterExcluded = false;
                localExpressions.push(clusterExcluded || indexExcluded ? `-${indexPattern}` : indexPattern);
            }
            continue;
        }
        const aliases = clusterPattern === "*" || clusterPattern === "_all"
            ? configuredRemoteAliases
            : configuredRemoteAliases.filter((alias) => wildcardMatch(clusterPattern, alias));
        if (clusterExcluded && indexPattern === "*") {
            const notPreviouslyIncluded = aliases.find((alias) => !includedRemoteAliases.has(alias));
            if (notPreviouslyIncluded) {
                throw badRequest(`cannot exclude remote cluster [${notPreviouslyIncluded}] because it has not been included`);
            }
            for (const alias of aliases) {
                remoteSelections.delete(alias);
                remoteErrors.delete(alias);
            }
            continue;
        }
        const excludeIndex = clusterExcluded || indexExcluded;
        if (aliases.length === 0 && !clusterExcluded && !clusterPattern.includes("*") && !clusterPattern.includes("?")) {
            remoteErrors.set(clusterPattern, {
                connected: false,
                skip_unavailable: false,
                error: `remote cluster [${clusterPattern}] is not configured`,
            });
        }
        for (const alias of aliases)
            selectRemote(alias, indexPattern, excludeIndex);
    }
    const result = Object.fromEntries(remoteErrors);
    const remoteEntries = await Promise.all([...remoteSelections].map(async ([alias, selection]) => {
        const details = await context.remoteClusters.resolveCluster(alias, selection, timeoutMs, {
            allowNoIndices,
            ignoreUnavailable,
        });
        return [alias, details];
    }));
    for (const [alias, details] of remoteEntries)
        result[alias] = details;
    if (localClusterExcluded || localExpressions.length === 0)
        return result;
    const targets = new Map<string, { open: boolean; hidden: boolean }>();
    for (const metadata of context.engine.listIndices()) {
        const hidden = metadata.settings["index.hidden"] === true || metadata.settings.hidden === true
            || metadata.settings["index.hidden"] === "true";
        targets.set(metadata.name, { open: metadata.state === "open", hidden });
        for (const alias of Object.keys(metadata.aliases))
            targets.set(alias, { open: metadata.state === "open", hidden });
    }
    for (const stream of context.engine.getDataStreams()) {
        targets.set(stream.name, { open: true, hidden: stream.hidden });
        for (const alias of Object.keys(stream.aliases ?? {}))
            targets.set(alias, { open: true, hidden: stream.hidden });
    }
    const hasWildcard = (pattern: string|string[]) => pattern.includes("*") || pattern.includes("?");
    const expandAll = expandWildcards.includes("all");
    const expandClosed = expandAll || expandWildcards.includes("closed");
    const expandHidden = expandAll || expandWildcards.includes("hidden");
    const expandOpen = expandAll || expandWildcards.includes("open") || expandHidden;
    const matchesPattern = (pattern: string, name: string, target: { open: boolean; hidden: boolean }) => {
        const wildcard = hasWildcard(pattern);
        if (wildcard && target.hidden && !expandHidden)
            return false;
        if (wildcard && target.open && !expandOpen)
            return false;
        if (wildcard && !target.open && !expandClosed)
            return false;
        if (!wildcard && !target.open && !expandClosed)
            return false;
        return wildcardMatch(pattern, name);
    };
    const positivePatterns = localExpressions.filter((pattern) => !pattern.startsWith("-"));
    const matchesExpressionList = (name: string, target: { open: boolean; hidden: boolean }, patterns: string[]) => {
        let selected = false;
        for (const expressionPattern of patterns) {
            const excluded = expressionPattern.startsWith("-");
            const pattern = excluded ? expressionPattern.slice(1) : expressionPattern;
            if (matchesPattern(pattern, name, target))
                selected = !excluded;
        }
        return selected;
    };
    const matches = [...targets].filter(([name, target]) => matchesExpressionList(name, target, localExpressions));
    const unavailableConcrete = positivePatterns.filter((pattern) => !hasWildcard(pattern)
        && (!targets.has(pattern) || !targets.get(pattern)!.open && !expandClosed));
    const unmatchedWildcards = positivePatterns.filter((pattern) => hasWildcard(pattern)
        && ![...targets].some(([name, target]) => matchesPattern(pattern, name, target)));
    let error;
    if (!ignoreUnavailable && unavailableConcrete.length > 0)
        error = `no such index [${unavailableConcrete.join(",")}]`;
    else if ((!allowNoIndices && unmatchedWildcards.length > 0) || (!allowNoIndices && matches.length === 0)) {
        error = `no such index [${positivePatterns.join(",")}]`;
    }
    result["(local)"] = {
        connected: true,
        skip_unavailable: false,
        ...(error ? { error } : {
            matching_indices: matches.length > 0,
            version: { ...ELASTICSEARCH_VERSION_INFO },
        }),
    };
    return result;
}

async function resolveIndexResponse(context: HttpContext, expression: string, url: URL) {
    const options = resolveIndexQueryOptions(url);
    const localExpressions = [];
    const remoteSelections = new Map();
    const includedRemoteAliases = new Set();
    const configuredRemoteAliases = context.remoteClusters.remoteClusterAliases();
    let localClusterExcluded = false;
    const selectRemote = (alias: unknown, pattern: string, excluded: boolean) => {
        const selected = remoteSelections.get(alias) ?? [];
        selected.push(excluded ? `-${pattern}` : pattern);
        remoteSelections.set(alias, selected);
        includedRemoteAliases.add(alias);
    };
    for (const rawExpression of expression.split(",").map((item: string) => item.trim()).filter(Boolean)) {
        const clusterExcluded = rawExpression.startsWith("-");
        const item = clusterExcluded ? rawExpression.slice(1) : rawExpression;
        const separator = item.indexOf(":");
        if (separator < 0) {
            localExpressions.push(rawExpression);
            if (!clusterExcluded)
                localClusterExcluded = false;
            continue;
        }
        const clusterPattern = item.slice(0, separator);
        const rawIndexPattern = item.slice(separator + 1) || "*";
        if (!clusterPattern)
            throw badRequest("remote cluster alias cannot be empty in an index expression");
        const indexExcluded = rawIndexPattern.startsWith("-");
        if (clusterExcluded && indexExcluded) {
            throw badRequest("cannot apply exclusions to both the cluster and index expression");
        }
        const indexPattern = indexExcluded ? rawIndexPattern.slice(1) : rawIndexPattern;
        if (!indexPattern)
            throw badRequest("index expression cannot be empty after an exclusion prefix");
        if (clusterPattern === "_local") {
            if (clusterExcluded && indexPattern === "*") {
                localClusterExcluded = true;
                localExpressions.length = 0;
            }
            else {
                localClusterExcluded = false;
                localExpressions.push(clusterExcluded || indexExcluded ? `-${indexPattern}` : indexPattern);
            }
            continue;
        }
        const aliases = clusterPattern === "*" || clusterPattern === "_all"
            ? configuredRemoteAliases
            : configuredRemoteAliases.filter((alias) => wildcardMatch(clusterPattern, alias));
        if (clusterExcluded && indexPattern === "*") {
            const notPreviouslyIncluded = aliases.find((alias) => !includedRemoteAliases.has(alias));
            if (notPreviouslyIncluded) {
                throw badRequest(`cannot exclude remote cluster [${notPreviouslyIncluded}] because it has not been included`);
            }
            for (const alias of aliases)
                remoteSelections.delete(alias);
            continue;
        }
        if (aliases.length === 0 && !clusterExcluded && !clusterPattern.includes("*") && !clusterPattern.includes("?")) {
            throw notFound("remote_cluster_not_found_exception", `remote cluster [${clusterPattern}] is not configured`);
        }
        for (const alias of aliases)
            selectRemote(alias, indexPattern, clusterExcluded || indexExcluded);
    }
    const resolved = localClusterExcluded || localExpressions.length === 0
        ? { indices: [], aliases: [], data_streams: [] }
        : resolveLocalIndices(context.engine, localExpressions, options);
    const resolveRemote = async (alias: string, names: string[]) => {
        const wireOptions = { ...options, modes: [] };
        try {
            return await context.remoteClusters.resolveIndex(alias, names, wireOptions);
        }
        catch (error) {
            if (!(error instanceof RemoteResolveIndexActionError))
                throw error;
            const lenientOptions = { ...wireOptions, allowNoIndices: true, ignoreUnavailable: true };
            const response = await context.remoteClusters.resolveIndex(alias, names, lenientOptions);
            for (const rawName of names) {
                const excluded = rawName.startsWith("-");
                const name = excluded ? rawName.slice(1) : rawName;
                const wildcard = name === "_all" || name.includes("*") || name.includes("?");
                const singleExpression = await context.remoteClusters.resolveIndex(alias, [name], lenientOptions);
                const matched = singleExpression.indices.length > 0
                    || singleExpression.aliases.length > 0
                    || singleExpression.data_streams.length > 0;
                if (wildcard && !matched && !options.allowNoIndices) {
                    throw notFound("index_not_found_exception", `wildcard expression [${name}] did not match any indices`);
                }
                if (!excluded && !wildcard && !matched && !options.ignoreUnavailable) {
                    throw notFound("index_not_found_exception", `no such index [${name}]`);
                }
            }
            return response;
        }
    };
    const remoteEntries = await Promise.all([...remoteSelections].map(async ([alias, names]) => {
        const response = await resolveRemote(alias, names);
        const modeFilter = new Set(options.modes);
        const acceptedIndices = response.indices.filter((index) => modeFilter.size === 0
            || index.mode !== undefined && modeFilter.has(index.mode));
        const acceptedNames = new Set(acceptedIndices.map((index) => index.name));
        return {
            indices: acceptedIndices.map((index) => ({
                ...index,
                name: `${alias}:${index.name}`,
            })),
            aliases: response.aliases.flatMap((entry) => {
                const indices = modeFilter.size === 0 ? entry.indices : entry.indices.filter((name) => acceptedNames.has(name));
                return indices.length === 0 ? [] : [{ name: `${alias}:${entry.name}`, indices }];
            }),
            data_streams: response.data_streams.flatMap((stream) => {
                const backing_indices = modeFilter.size === 0
                    ? stream.backing_indices
                    : stream.backing_indices.filter((name) => acceptedNames.has(name));
                return backing_indices.length === 0 ? [] : [{
                        ...stream,
                        name: `${alias}:${stream.name}`,
                        backing_indices,
                    }];
            }),
        };
    }));
    for (const remote of remoteEntries) {
        resolved.indices.push(...remote.indices);
        resolved.aliases.push(...remote.aliases);
        resolved.data_streams.push(...remote.data_streams);
    }
    resolved.indices.sort((left, right) => left.name.localeCompare(right.name));
    resolved.aliases.sort((left, right) => left.name.localeCompare(right.name));
    resolved.data_streams.sort((left, right) => left.name.localeCompare(right.name));
    return resolved;
}

function resolveFieldUsageIndexNames(context: HttpContext, expression: string, url: URL) {
    const allowNoIndices = queryBooleanParameter(url, "allow_no_indices", true);
    const ignoreUnavailable = queryBooleanParameter(url, "ignore_unavailable", false);
    const expandWildcards = (url.searchParams.get("expand_wildcards") ?? "open").split(",").map((value) => value.trim()).filter(Boolean);
    const allowedWildcards = new Set(["all", "open", "closed", "hidden", "none"]);
    if (expandWildcards.length === 0 || expandWildcards.some((value) => !allowedWildcards.has(value))
        || expandWildcards.includes("all") && expandWildcards.length > 1
        || expandWildcards.includes("none") && expandWildcards.length > 1
        || expandWildcards.includes("hidden") && !expandWildcards.some((value) => ["all", "open", "closed"].includes(value))) {
        throw badRequest("[expand_wildcards] must contain [all], [open], [closed], [hidden], or [none]");
    }
    const expressions = expression.split(",").map((value: string) => value.trim()).filter(Boolean);
    if (expressions.length === 0)
        throw badRequest("an index expression is required");
    const targets = new Map();
    for (const metadata of context.engine.listIndices()) {
        const hidden = metadata.settings["index.hidden"] === true || metadata.settings["index.hidden"] === "true"
            || metadata.settings.hidden === true || metadata.settings.hidden === "true";
        targets.set(metadata.name, { indices: [metadata.name], open: metadata.state === "open", hidden });
        for (const [alias, rawOptions] of Object.entries(metadata.aliases)) {
            const options = asObject(rawOptions);
            targets.set(alias, { indices: [metadata.name], open: metadata.state === "open", hidden: options?.is_hidden === true });
        }
    }
    for (const stream of context.engine.getDataStreams()) {
        targets.set(stream.name, { indices: [...stream.indices], open: true, hidden: stream.hidden });
        for (const [alias, rawOptions] of Object.entries(stream.aliases ?? {})) {
            const options = asObject(rawOptions);
            targets.set(alias, { indices: [...stream.indices], open: true, hidden: options?.is_hidden === true });
        }
    }
    const hasWildcard = (pattern: string|string[]) => pattern === "_all" || pattern.includes("*") || pattern.includes("?");
    const wildcardPattern = (pattern: string) => pattern === "_all" ? "*" : pattern;
    const includePatterns = expressions.filter((value: string) => !value.startsWith("-")).map(wildcardPattern);
    const excludePatterns = expressions.filter((value: string) => value.startsWith("-")).map((value) => wildcardPattern(value.slice(1)));
    const includes = includePatterns.length > 0 ? includePatterns : ["*"];
    const expandAll = expandWildcards.includes("all");
    const expandOpen = expandAll || expandWildcards.includes("open");
    const expandClosed = expandAll || expandWildcards.includes("closed");
    const expandHidden = expandAll || expandWildcards.includes("hidden");
    const matching = (pattern: string) => {
        const wildcard = hasWildcard(pattern);
        if (wildcard && expandWildcards.includes("none")) {
            throw badRequest("wildcard expressions are not accepted when [expand_wildcards] is [none]");
        }
        return [...targets.entries()].filter(([name, target]) => wildcardMatch(pattern, name)
            && (!wildcard || !target.hidden || expandHidden)
            && (target.open ? expandOpen || !wildcard : expandClosed || !wildcard));
    };
    const selected = new Set();
    for (const pattern of includes) {
        const matches = matching(pattern);
        if (hasWildcard(pattern) && matches.length === 0 && !allowNoIndices) {
            throw notFound("index_not_found_exception", `wildcard expression [${pattern}] did not match any indices`);
        }
        if (!hasWildcard(pattern) && matches.length === 0) {
            if (!ignoreUnavailable)
                throw notFound("index_not_found_exception", `no such index [${pattern}]`);
            continue;
        }
        for (const [name, target] of matches) {
            if (!target.open) {
                if (ignoreUnavailable)
                    continue;
                throw new ApiError(400, "index_closed_exception", `index [${name}] is closed`);
            }
            for (const index of target.indices)
                selected.add(index);
        }
    }
    for (const pattern of excludePatterns) {
        for (const [, target] of matching(pattern))
            for (const index of target.indices)
                selected.delete(index);
    }
    if (selected.size === 0 && !allowNoIndices) {
        throw notFound("index_not_found_exception", `no indices matched [${expression}]`);
    }
    return [...selected].sort();
}

function settingsView(value: Record<string,unknown>) {
    const flattened: Record<string, unknown> = {};
    const visit = (object: Record<string,unknown>|ArrayLike<unknown>, prefix = "") => {
        for (const [key, entry] of Object.entries(object)) {
            const path = prefix ? `${prefix}.${key}` : key;
            const nested = asObject(entry);
            if (nested)
                visit(nested, path);
            else
                flattened[path] = entry;
        }
    };
    visit(value);
    const index = {};
    for (const [key, entry] of Object.entries(flattened)) {
        const path = key.startsWith("index.") ? key.slice(6) : key.startsWith("index") ? key.slice(5).replace(/^\./, "") : key;
        if (safePathSegments(path, { allowEmpty: true }).length > 0)
            setSafePathValue(index, path, entry);
    }
    return { index };
}

function indexSettingValue(settings: Record<string,unknown>, name: string) {
    if (settings[name] !== undefined)
        return settings[name];
    const path = name.startsWith("index.") ? name.slice(6) : name;
    let current: unknown = settings;
    for (const segment of path.split(".")) {
        if (current === null || typeof current !== "object" || Array.isArray(current))
            return undefined;
        current = (current as Record<string, unknown>)[segment];
    }
    return current;
}

const FORWARDED_HEADER = "x-elasticsearch-typescript-forwarded";

const PRIMARY_FORWARDED_HEADER = "x-elasticsearch-typescript-primary-forwarded";

const LOCAL_SHARD_REQUEST_HEADER = "x-elasticsearch-typescript-local-shard-request";

const INTERNAL_SEMANTIC_TEXT_REINDEX_FIELD = "_elasticsearch_typescript_internal_semantic_text_reindex";

function principalIdentity(principal: HttpPrincipal) {
    if (principal.apiKey)
        return JSON.stringify(["api_key", principal.apiKey.id]);
    const realm = principal.lookupRealm ?? principal.authenticationRealm;
    return JSON.stringify([realm?.type ?? "native", realm?.name ?? "native", principal.username]);
}

function authorizeResolvedIndexRead(context: HttpContext, principal: HttpPrincipal, selector: string|undefined, indices: IndexMetadata[], privilege: string) {
    const selectors = (selector ?? "*").split(",").map((part: string) => part.trim() === "_all" ? "*" : part.trim()).filter(Boolean);
    const streams = context.engine.getDataStreams("*", { allowNoMatch: true });
    const policies = new Map<string, IndexReadPolicy>();
    for (const index of indices) {
        const matches = (name: string) => selectors.some((pattern: string) => wildcardMatch(pattern, name));
        const aliases = Object.entries(index.aliases).filter(([name]) => matches(name));
        const streamNames = streams.filter((stream) => stream.indices.includes(index.name))
            .flatMap((stream) => [stream.name, ...Object.keys(stream.aliases ?? {})]).filter(matches);
        const failureStreams = streams.filter((stream) => stream.failureStore?.indices.includes(index.name));
        const matchingFailureStreams = failureStreams.filter((stream) => matches(index.name)
            || matches(`${stream.name}::failures`)
            || Object.keys(stream.aliases ?? {}).some((alias) => matches(`${alias}::failures`)));
        const failureStreamNames = matchingFailureStreams.flatMap((stream) => [
            stream.name,
            `${stream.name}::failures`,
            ...Object.keys(stream.aliases ?? {}).flatMap((alias) => [alias, `${alias}::failures`]),
        ]);
        const requiredPrivilege = failureStreams.length > 0 && privilege === "read" ? "read_failure_store" : privilege;
        const names: Array<{ name: string; filter?: unknown }> = [
            ...(matches(index.name) ? [{ name: index.name }] : []),
            ...aliases.map(([name, options]) => ({ name, filter: asObject(options)?.filter })),
            ...streamNames.map((name) => ({ name })),
            ...failureStreamNames.map((name) => ({ name })),
        ];
        const policy: IndexReadPolicy = { documentFilters: [], fieldGrants: [] };
        const groups = [principal.roleDefinitions, ...(principal.limitedBy === undefined ? [] : [principal.limitedBy])];
        for (const roles of groups) {
            const filters: unknown[] = [];
            const grants: FieldGrant[] = [];
            let unrestrictedDocuments = false;
            let unrestrictedFields = false;
            let matched = false;
            for (const role of roles) {
                for (const entry of role.indices) {
                    for (const candidate of names) {
                        if (!roleGrantsIndex({ ...role, indices: [entry] }, candidate.name, requiredPrivilege))
                            continue;
                        matched = true;
                        try {
                            const query = entry.query === undefined ? undefined : validateDocumentSecurityQuery(entry.query);
                            const alias = candidate.filter === undefined ? undefined : validateDocumentSecurityQuery(candidate.filter);
                            if (query === undefined && alias === undefined)
                                unrestrictedDocuments = true;
                            else
                                filters.push(query === undefined ? alias : alias === undefined ? query : { bool: { filter: [query, alias] } });
                            const grant = parseFieldGrant(entry.field_security);
                            if (grant === undefined)
                                unrestrictedFields = true;
                            else
                                grants.push(grant);
                        }
                        catch {
                            throw securityException(`invalid read restrictions for index [${index.name}]`, 403);
                        }
                    }
                }
            }
            if (!matched)
                throw securityException(`action requires index privilege [${privilege}] for index [${index.name}]`, 403);
            if (!unrestrictedDocuments)
                policy.documentFilters.push(filters);
            if (!unrestrictedFields)
                policy.fieldGrants.push(grants);
        }
        if (policy.documentFilters.length || policy.fieldGrants.length)
            policies.set(index.name, policy);
    }
    return policies;
}

function forwardRequest(node: ClusterNodeInfo, request: IncomingMessage, response: ServerResponse, path = request.url ?? "/", toPrimary = false) {
    const headers: OutgoingHttpHeaders = { ...request.headers };
    delete headers.host;
    delete headers.connection;
    headers[FORWARDED_HEADER] = "1";
    if (toPrimary)
        headers[PRIMARY_FORWARDED_HEADER] = "1";
    const upstream = requestNode(node, {
        host: node.httpHost,
        port: node.httpPort,
        method: request.method,
        path,
        headers,
        timeout: 30_000,
    }, (upstreamResponse) => {
        response.writeHead(upstreamResponse.statusCode ?? 502, upstreamResponse.headers);
        upstreamResponse.pipe(response);
    });
    upstream.on("timeout", () => upstream.destroy(new Error("leader request timed out")));
    upstream.on("error", (error) => {
        if (response.headersSent) {
            response.destroy(error);
            return;
        }
        sendJson(response, 502, {
            error: { type: "cluster_forwarding_exception", reason: error.message },
            status: 502,
        });
    });
    request.on("aborted", () => upstream.destroy());
    request.pipe(upstream);
}

function requestNode(node: ClusterNodeInfo, options: RequestOptions, callback: (response: IncomingMessage) => void) {
    if (node.httpTls === true) {
        return httpsRequest({
            ...options,
            ...(node.httpCa ? { ca: node.httpCa } : {}),
        }, callback);
    }
    return httpRequest(options, callback);
}

function hotThreadsDuration(value: string|null, fallback: number, name: string) {
    if (value === null)
        return fallback;
    if (value === "-1")
        return -1;
    if (value === "0")
        return 0;
    const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/.exec(value);
    if (!match)
        throw badRequest(`hot threads [${name}] duration [${value}] is invalid`);
    const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 }[match[2]!]!;
    const milliseconds = Number(match[1]) * unit;
    if (!Number.isFinite(milliseconds) || milliseconds < 0)
        throw badRequest(`hot threads [${name}] duration [${value}] is invalid`);
    return milliseconds;
}

function hotThreadsCount(value: string|null, fallback: number, name: string) {
    if (value === null)
        return fallback;
    if (!/^\d+$/.test(value))
        throw badRequest(`hot threads [${name}] must be a positive integer`);
    const count = Number(value);
    if (!Number.isSafeInteger(count) || count < 1)
        throw badRequest(`hot threads [${name}] must be a positive integer`);
    return count;
}

function hotThreadsOptions(url: URL) {
    const type = url.searchParams.get("type") ?? "cpu";
    const supportedTypes = new Set(["cpu", "wait", "block", "gpu", "mem"]);
    if (!supportedTypes.has(type))
        throw badRequest(`hot threads [type] must be one of [cpu, wait, block, gpu, mem]`);
    if (type !== "cpu" && type !== "mem")
        throw badRequest(`hot threads [type=${type}] is unavailable for Node.js profiling`);
    const sort = url.searchParams.get("sort") ?? "total";
    if (sort !== "total" && sort !== "cpu")
        throw badRequest(`hot threads [sort] must be [total] or [cpu]`);
    const ignoreIdleValue = url.searchParams.get("ignore_idle_threads");
    if (ignoreIdleValue !== null && ignoreIdleValue !== "true" && ignoreIdleValue !== "false") {
        throw badRequest(`hot threads [ignore_idle_threads] must be a boolean`);
    }
    const intervalMilliseconds = Math.max(0, hotThreadsDuration(url.searchParams.get("interval"), 500, "interval"));
    const snapshots = hotThreadsCount(url.searchParams.get("snapshots"), 10, "snapshots");
    const threads = hotThreadsCount(url.searchParams.get("threads"), 3, "threads");
    const sampleDurationMilliseconds = intervalMilliseconds + Math.max(0, snapshots - 1) * 10;
    if (!Number.isSafeInteger(sampleDurationMilliseconds) || sampleDurationMilliseconds > 2_147_483_647) {
        throw badRequest("hot threads sampling duration exceeds the Node.js timer limit");
    }
    const timeoutMilliseconds = hotThreadsDuration(url.searchParams.get("timeout"), 30_000, "timeout");
    if (timeoutMilliseconds === 0 && sampleDurationMilliseconds > 0
        || timeoutMilliseconds > 0 && sampleDurationMilliseconds > timeoutMilliseconds) {
        throw new ApiError(408, "timeout_exception", `hot threads sampling exceeded [${timeoutMilliseconds}ms] timeout`);
    }
    return {
        options: {
            type: type as "cpu" | "mem",
            intervalMilliseconds,
            sampleDurationMilliseconds,
            snapshots,
            threads,
            sort: sort as "total" | "cpu",
            ignoreIdleThreads: ignoreIdleValue !== "false",
        },
        timeoutMilliseconds,
    };
}

function requestNodeHotThreads(node: ClusterNodeInfo, path: string, internalToken: string|undefined, timeoutMilliseconds: number) {
    return new Promise((resolve, reject) => {
        let settled = false;
        const fail = (error: Error) => {
            if (settled)
                return;
            settled = true;
            reject(error);
        };
        const upstream = requestNode(node, {
            host: node.httpHost,
            port: node.httpPort,
            method: "GET",
            path,
            headers: {
                [FORWARDED_HEADER]: "1",
                ...(internalToken ? { [INTERNAL_AUTH_HEADER]: internalToken } : {}),
            },
            timeout: timeoutMilliseconds < 0 ? 0 : timeoutMilliseconds,
        }, (upstreamResponse) => {
            const chunks: Buffer[] = [];
            let bytes = 0;
            upstreamResponse.on("data", (chunk) => {
                const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                bytes += buffer.length;
                if (bytes > 4 * 1024 * 1024) {
                    fail(new Error("hot threads response exceeded 4 MiB"));
                    upstreamResponse.destroy();
                    return;
                }
                chunks.push(buffer);
            });
            upstreamResponse.on("end", () => {
                if (settled)
                    return;
                const body = Buffer.concat(chunks).toString("utf8");
                if ((upstreamResponse.statusCode ?? 500) >= 400) {
                    fail(new Error(body || `remote hot threads request returned ${upstreamResponse.statusCode}`));
                    return;
                }
                settled = true;
                resolve(body);
            });
            upstreamResponse.on("aborted", () => fail(new Error("remote hot threads response was interrupted")));
            upstreamResponse.on("error", fail);
        });
        upstream.on("timeout", () => upstream.destroy(new Error("remote hot threads request timed out")));
        upstream.on("error", fail);
        upstream.end();
    });
}

class NodeRequestError extends Error {
    statusCode;
    constructor(message: string|undefined, statusCode: number) {
        super(message);
        this.statusCode = statusCode;
        this.name = "NodeRequestError";
    }
}

function requestNodeJson<T extends object = Record<string, unknown>>(node: ClusterNodeInfo, path: string, internalToken: string|undefined, timeoutMilliseconds: number, method = "GET", body?: unknown, maxResponseBytes = 4 * 1024 * 1024, signal?: AbortSignal) {
    return new Promise<T>((resolve, reject) => {
        if (signal?.aborted) {
            const error = new Error("remote node request was aborted");
            error.name = "AbortError";
            reject(error);
            return;
        }
        const encodedBody = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
        let settled = false;
        let abortListener: (() => void) | undefined;
        let upstream;
        const removeAbortListener = () => {
            if (abortListener)
                signal?.removeEventListener("abort", abortListener);
        };
        const fail = (error: Error) => {
            if (settled)
                return;
            settled = true;
            removeAbortListener();
            reject(error);
        };
        const upstreamRequest = requestNode(node, {
            host: node.httpHost,
            port: node.httpPort,
            method,
            path,
            headers: {
                [FORWARDED_HEADER]: "1",
                ...(internalToken ? { [INTERNAL_AUTH_HEADER]: internalToken } : {}),
                ...(encodedBody ? {
                    "content-type": "application/json",
                    "content-length": String(encodedBody.length),
                } : {}),
            },
            timeout: timeoutMilliseconds <= 0 ? 0 : timeoutMilliseconds,
        }, (upstreamResponse) => {
            const chunks: Buffer[] = [];
            let bytes = 0;
            upstreamResponse.on("data", (chunk) => {
                const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                bytes += buffer.length;
                if (bytes > maxResponseBytes) {
                    fail(new Error(`remote node response exceeded ${maxResponseBytes} bytes`));
                    upstreamResponse.destroy();
                    return;
                }
                chunks.push(buffer);
            });
            upstreamResponse.on("end", () => {
                if (settled)
                    return;
                const body = Buffer.concat(chunks).toString("utf8");
                if ((upstreamResponse.statusCode ?? 500) >= 400) {
                    fail(new NodeRequestError(body || `remote node request returned ${upstreamResponse.statusCode}`, upstreamResponse.statusCode ?? 500));
                    return;
                }
                try {
                    // Only integers of 16 digits or more can exceed what a number represents exactly.
                    const value = asObject(/[:,[]-?\d{16}/.test(body) ? parseJsonWithNumberTokens(body) : JSON.parse(body));
                    if (!value)
                        throw new Error("remote node usage response must be an object");
                    settled = true;
                    removeAbortListener();
                    resolve(value as T);
                }
                catch (error) {
                    fail(error instanceof Error ? error : new Error(String(error)));
                }
            });
            upstreamResponse.on("aborted", () => fail(new Error("remote node usage response was interrupted")));
            upstreamResponse.on("error", fail);
        });
        upstream = upstreamRequest;
        if (signal) {
            abortListener = () => {
                const error = new Error("remote node request was aborted");
                error.name = "AbortError";
                fail(error);
                upstreamRequest.destroy(error);
            };
            signal.addEventListener("abort", abortListener, { once: true });
            if (signal.aborted)
                abortListener();
        }
        upstreamRequest.on("timeout", () => upstreamRequest.destroy(new Error("remote node usage request timed out")));
        upstreamRequest.on("error", fail);
        upstreamRequest.end(encodedBody);
    });
}

function danglingIndexApiRecord(metadata: IndexMetadata, nodeId: string) {
    const creationDate = Date.parse(metadata.createdAt);
    return {
        index_name: metadata.name,
        index_uuid: metadata.uuid ?? metadata.name,
        creation_date_millis: Number.isFinite(creationDate) ? creationDate : 0,
        node_ids: [nodeId],
    };
}

async function collectDanglingIndexRecords(context: HttpContext, timeoutMilliseconds: number, localOnly: boolean, includeQuery: string) {
    const nodes = localOnly
        ? [context.cluster.localNode]
        : [...context.cluster.nodes("*")];
    if (!nodes.some((node) => node.id === context.cluster.localNode.id))
        nodes.push(context.cluster.localNode);
    const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
    let perNode;
    try {
        perNode = await Promise.all(nodes.map(async (node) => {
            if (node.id === context.cluster.localNode.id) {
                return (await context.engine.listDanglingIndexMetadata())
                    .map((metadata) => danglingIndexApiRecord(metadata, node.id));
            }
            const body = await requestNodeJson(node, `/_dangling?local=true${includeQuery}`, internalToken, timeoutMilliseconds);
            const values = Array.isArray(body.dangling_indices) ? body.dangling_indices : [];
            return values.flatMap((raw: unknown) => {
                const value = asObject(raw);
                if (!value || typeof value.index_name !== "string" || typeof value.index_uuid !== "string"
                    || typeof value.creation_date_millis !== "number" || !Number.isFinite(value.creation_date_millis))
                    return [];
                return [{
                        index_name: value.index_name,
                        index_uuid: value.index_uuid,
                        creation_date_millis: value.creation_date_millis,
                        node_ids: [node.id],
                    }];
            });
        }));
    }
    catch (error) {
        throw new ApiError(503, "remote_transport_exception", error instanceof Error ? error.message : String(error));
    }
    const records = new Map();
    for (const record of perNode.flat()) {
        const existing = records.get(record.index_uuid);
        if (existing)
            existing.node_ids = [...new Set([...existing.node_ids, ...record.node_ids])].sort();
        else
            records.set(record.index_uuid, record);
    }
    return [...records.values()].sort((left, right) => left.index_name.localeCompare(right.index_name) || left.index_uuid.localeCompare(right.index_uuid));
}

function nodeUsageResponse(context: HttpContext, includeRestActions: boolean, includeAggregations: boolean) {
    return {
        since: context.nodeUsage.since,
        timestamp: Date.now(),
        ...(includeRestActions ? { rest_actions: Object.fromEntries([...context.nodeUsage.restActions.entries()].sort(([left], [right]) => left.localeCompare(right))) } : {}),
        ...(includeAggregations ? { aggregations: context.engine.getAggregationUsageStats() } : {}),
    };
}

function nodesApiTimeoutMilliseconds(url: URL) {
    const value = url.searchParams.get("timeout");
    if (value === null)
        return 30_000;
    if (value === "-1")
        return -1;
    if (value === "0")
        return 0;
    const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(value);
    if (!match)
        throw badRequest(`nodes API [timeout] value [${value}] is invalid`);
    const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2]!]!;
    const milliseconds = Number(match[1]) * unit;
    if (!Number.isFinite(milliseconds) || milliseconds < 0 || milliseconds > 2_147_483_647) {
        throw badRequest(`nodes API [timeout] value [${value}] is invalid`);
    }
    return milliseconds;
}

async function reloadSecureSettingsOnLocalNode(context: HttpContext, password: string) {
    const node = context.cluster.localNode;
    try {
        const keystore = await readSecureSettingsKeystore(context.configPath, password);
        for (const value of context.secureSettings.values())
            value.fill(0);
        context.secureSettings.clear();
        for (const [name, value] of keystore.settings) {
            context.secureSettings.set(name, Buffer.from(value));
            value.fill(0);
        }
        context.engine.reloadGeoIpSecureSettings(context.secureSettings);
        return {
            name: node.name,
            secure_setting_names: [...context.secureSettings.keys()].sort(),
            keystore_path: keystore.path,
            keystore_digest: keystore.digest,
            keystore_last_modified_time: keystore.lastModifiedTime,
        };
    }
    catch (error) {
        return {
            name: node.name,
            reload_exception: {
                type: "exception",
                reason: error instanceof Error ? error.message : String(error),
            },
        };
    }
}

function requestPrimaryDocumentWrite(node: ClusterNodeInfo, method: string, path: string, body: unknown, maxResponseBytes: number, internalToken: string|undefined) {
    return new Promise((resolve, reject) => {
        const encodedBody = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
        const headers: OutgoingHttpHeaders = {
            [FORWARDED_HEADER]: "1",
            [PRIMARY_FORWARDED_HEADER]: "1",
            ...(internalToken ? { [INTERNAL_AUTH_HEADER]: internalToken } : {}),
        };
        if (encodedBody) {
            headers["content-type"] = "application/json";
            headers["content-length"] = String(encodedBody.length);
        }
        const upstream = requestNode(node, {
            host: node.httpHost,
            port: node.httpPort,
            method,
            path,
            headers,
            timeout: 30_000,
        }, (upstreamResponse) => {
            const chunks: Buffer[] = [];
            let bytes = 0;
            upstreamResponse.on("data", (chunk) => {
                const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                bytes += buffer.length;
                if (bytes > maxResponseBytes) {
                    upstreamResponse.destroy(new Error("primary response exceeded the configured request size"));
                    return;
                }
                chunks.push(buffer);
            });
            upstreamResponse.on("end", () => {
                const content = Buffer.concat(chunks).toString("utf8");
                let result = {};
                if (content.length > 0) {
                    try {
                        result = JSON.parse(content);
                    }
                    catch {
                        reject(new ApiError(upstreamResponse.statusCode ?? 502, "remote_transport_exception", content));
                        return;
                    }
                }
                if ((upstreamResponse.statusCode ?? 500) >= 400) {
                    const envelope = asObject(result);
                    const error = asObject(envelope?.error);
                    reject(new ApiError(upstreamResponse.statusCode ?? 500, typeof error?.type === "string" ? error.type : "remote_transport_exception", typeof error?.reason === "string" ? error.reason : "primary write failed with status [" + (upstreamResponse.statusCode ?? 500) + "]"));
                    return;
                }
                resolve(result);
            });
            upstreamResponse.on("error", (error) => reject(new ApiError(503, "remote_transport_exception", error.message)));
        });
        upstream.on("timeout", () => upstream.destroy(new Error("primary write request timed out")));
        upstream.on("error", (error) => reject(new ApiError(503, "remote_transport_exception", error.message)));
        if (encodedBody)
            upstream.end(encodedBody);
        else
            upstream.end();
    });
}

function isNodeLocalRequest(request: IncomingMessage) {
    const url = new URL(request.url ?? "/", "http://localhost");
    const pathname = url.pathname;
    return pathname === "/_ssl/certificates"
        || pathname === "/_nodes/_local"
        || pathname.startsWith("/_nodes/_local/")
        || (pathname.startsWith("/_dangling") && url.searchParams.get("local") === "true" && request.headers[FORWARDED_HEADER] === "1")
        || ((pathname === "/_cluster/state" || pathname.startsWith("/_cluster/state/")) && url.searchParams.get("local") === "true");
}

function indexResponse(metadata: IndexMetadata, flatSettings: boolean) {
    return {
        [metadata.name]: {
            aliases: metadata.aliases,
            mappings: metadata.mappings,
            settings: renderIndexSettings(metadata, flatSettings),
        },
    };
}

function writeResponse<T extends { _index: string; _id: string }>(context: HttpContext, result: T, refresh: string|null, routing: string|undefined) {
    return {
        ...result,
        _shards: "failure_store" in result && result.failure_store === "used"
            ? context.engine.writeShardStats(result._index, context.cluster.dataNodeCount)
            : writeShardStatsForDocument(context, result._index, result._id, routing),
        ...(refresh === "wait_for" || refresh === "true" ? { forced_refresh: true } : {}),
    };
}

async function refreshAfterWrite(context: HttpContext, indexName: string|undefined, refresh: string|null) {
    if (refresh === "wait_for" || refresh === "true")
        await context.engine.refresh(indexName);
}

function writeShardStatsForDocument(context: HttpContext, indexName: string, id: string, routing: string|undefined) {
    if (context.cluster.nodeCount === 1) {
        return context.engine.writeShardStats(indexName, 1);
    }
    const metadata = context.engine.getIndex(indexName);
    const shardId = shardForDocument(metadata, id, routing);
    const activeDataNodeIds = new Set(context.cluster.nodes()
        .filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_")))
        .map((node) => node.id));
    const activeCopies = context.engine.getShardAllocationAssignments().filter((assignment) => assignment.index === metadata.name
        && assignment.shard === shardId
        && assignment.state === "STARTED"
        && assignment.nodeId !== undefined
        && activeDataNodeIds.has(assignment.nodeId)).length;
    return context.engine.writeShardStats(metadata.name, activeCopies);
}

function parseIndexDefinition(value: unknown) {
    const body = asObject(value) ?? {};
    const definition: Record<string, unknown> = {};
    if (asObject(body.settings))
        definition.settings = body.settings;
    if (asObject(body.mappings))
        definition.mappings = body.mappings;
    if (asObject(body.aliases))
        definition.aliases = body.aliases;
    return definition;
}

function makeInfo(engine: ElasticsearchEngine, cluster: ClusterMembership) {
    return {
        name: "elasticsearch-typescript",
        cluster_name: engine.clusterName,
        cluster_uuid: cluster.clusterUuid ?? "_na_",
        version: {
            ...ELASTICSEARCH_VERSION_INFO,
            build_type: "tar",
            build_hash: "typescript-source",
            build_date: new Date(0).toISOString(),
            build_snapshot: false,
            lucene_version: "10.5.1",
        },
        tagline: "You Know, for Search",
    };
}

function nodeInfoResponse(node: ClusterNodeInfo) {
    return {
        name: node.name,
        transport_address: node.transportAddress,
        host: node.host,
        ip: node.ip,
        version: "9.6.0",
        build_flavor: "default",
        build_type: "tar",
        build_hash: "typescript-source",
        build_date: new Date(0).toISOString(),
        build_snapshot: false,
        lucene_version: "10.5.1",
        roles: node.roles,
        attributes: node.attributes ?? {},
    };
}

function nodeIndexStats(context: HttpContext, nodeId: string|undefined, indexMetrics: Set<string>, level: string) {
    const indices = context.engine.listIndices();
    const plan = shardAllocationPlan(context.engine, context.cluster, indices);
    const perIndex = new Map<string, { metadata: IndexMetadata; docs: number; storeBytes: number; primaryDocs: number; primaryStoreBytes: number; shards: Record<string, Array<Record<string, unknown>>> }>();
    for (const metadata of indices) {
        perIndex.set(metadata.name, {
            metadata,
            docs: 0,
            storeBytes: 0,
            primaryDocs: 0,
            primaryStoreBytes: 0,
            shards: {},
        });
    }
    for (const [indexName, shards] of plan) {
        const indexStats = perIndex.get(indexName);
        if (!indexStats)
            continue;
        for (const [shardId, copies] of shards) {
            const stats = context.engine.shardStats(indexName, shardId);
            for (const copy of copies) {
                if (copy.node?.id !== nodeId)
                    continue;
                indexStats.docs += stats.documentCount;
                indexStats.storeBytes += stats.storeBytes;
                if (copy.primary) {
                    indexStats.primaryDocs += stats.documentCount;
                    indexStats.primaryStoreBytes += stats.storeBytes;
                }
                (indexStats.shards[String(shardId)] ??= []).push({
                    routing: { state: copy.state, primary: copy.primary, node: copy.node!.id },
                    docs: { count: stats.documentCount, deleted: 0 },
                    store: { size_in_bytes: stats.storeBytes },
                });
            }
        }
    }
    const sum = (key: "docs" | "storeBytes" | "primaryDocs" | "primaryStoreBytes") => [...perIndex.values()].reduce((total, index) => total + index[key], 0);
    const result: Record<string, unknown> = {};
    if (indexMetrics.has("_all") || indexMetrics.has("docs"))
        result.docs = { count: sum("docs"), deleted: 0 };
    if (indexMetrics.has("_all") || indexMetrics.has("store")) {
        result.store = { size_in_bytes: sum("storeBytes"), total_data_set_size_in_bytes: sum("storeBytes") };
    }
    if (indexMetrics.has("_all") || indexMetrics.has("mappings")) {
        result.mappings = { total: indices.reduce((total, index) => total + countMappingFields(index.mappings), 0) };
    }
    if (level !== "node") {
        result.indices = Object.fromEntries([...perIndex.values()].map(({ metadata, docs, storeBytes, primaryDocs, primaryStoreBytes, shards }) => {
            const indexResult: Record<string, unknown> = { uuid: metadata.createdAt };
            if (indexMetrics.has("_all") || indexMetrics.has("docs")) {
                indexResult.primaries = { docs: { count: primaryDocs, deleted: 0 } };
                indexResult.total = { docs: { count: docs, deleted: 0 } };
            }
            if (indexMetrics.has("_all") || indexMetrics.has("store")) {
                const primarySummary = asObject(indexResult.primaries) ?? {};
                const totalSummary = asObject(indexResult.total) ?? {};
                primarySummary.store = { size_in_bytes: primaryStoreBytes };
                totalSummary.store = { size_in_bytes: storeBytes };
                indexResult.primaries = primarySummary;
                indexResult.total = totalSummary;
            }
            if (level === "shards")
                indexResult.shards = shards;
            return [metadata.name, indexResult];
        }));
    }
    return result;
}

function nodeStatsResponse(context: HttpContext, node: ClusterNodeInfo, requestedMetrics: Set<string>, indexMetrics: Set<string>, level: string, now: number) {
    const metrics = node.metrics;
    const includeAll = requestedMetrics.has("_all");
    const includes = (metric: string) => includeAll || requestedMetrics.has(metric);
    const result: Record<string, unknown> = {
        timestamp: now,
        name: node.name,
        transport_address: node.transportAddress,
        host: node.host,
        ip: node.ip,
        roles: node.roles,
        attributes: node.attributes ?? {},
    };
    if (includes("indices"))
        result.indices = nodeIndexStats(context, node.id, indexMetrics, level);
    if (includes("os")) {
        const total = metrics?.memoryTotalBytes ?? 0;
        const free = metrics?.memoryFreeBytes ?? 0;
        const used = Math.max(0, total - free);
        result.os = {
            timestamp: now,
            cpu: {
                percent: metrics?.cpuPercent ?? 0,
                load_average: {
                    "1m": metrics?.loadAverage[0] ?? 0,
                    "5m": metrics?.loadAverage[1] ?? 0,
                    "15m": metrics?.loadAverage[2] ?? 0,
                },
            },
            mem: {
                total_in_bytes: total,
                free_in_bytes: free,
                used_in_bytes: used,
                free_percent: total === 0 ? 0 : Math.round(free / total * 100),
                used_percent: total === 0 ? 0 : Math.round(used / total * 100),
            },
        };
    }
    if (includes("process")) {
        result.process = {
            timestamp: now,
            cpu: { percent: metrics?.cpuPercent ?? 0, total_in_millis: metrics?.cpuTotalMillis ?? 0 },
            mem: { resident_in_bytes: metrics?.residentBytes ?? 0 },
        };
    }
    if (includes("jvm")) {
        const heapMax = metrics?.heapMaxBytes ?? 0;
        const heapUsed = metrics?.heapUsedBytes ?? 0;
        result.jvm = {
            timestamp: now,
            uptime_in_millis: metrics?.uptimeMillis ?? 0,
            version: metrics?.v8Version ?? process.versions.v8,
            vm_name: "V8",
            vm_vendor: "Node.js",
            mem: {
                heap_used_in_bytes: heapUsed,
                heap_used_percent: heapMax === 0 ? 0 : Math.round(heapUsed / heapMax * 100),
                heap_committed_in_bytes: metrics?.heapCommittedBytes ?? 0,
                heap_max_in_bytes: heapMax,
                non_heap_used_in_bytes: 0,
                non_heap_committed_in_bytes: 0,
            },
        };
    }
    if (includes("fs") && metrics) {
        result.fs = {
            timestamp: now,
            data: [{
                    path: metrics.dataPath,
                    mount: metrics.dataPath,
                    type: "filesystem",
                    total_in_bytes: metrics.fsTotalBytes,
                    free_in_bytes: metrics.fsFreeBytes,
                    available_in_bytes: metrics.fsAvailableBytes,
                    total: `${metrics.fsTotalBytes}b`,
                    free: `${metrics.fsFreeBytes}b`,
                    available: `${metrics.fsAvailableBytes}b`,
                }],
            total: {
                total_in_bytes: metrics.fsTotalBytes,
                free_in_bytes: metrics.fsFreeBytes,
                available_in_bytes: metrics.fsAvailableBytes,
                total: `${metrics.fsTotalBytes}b`,
                free: `${metrics.fsFreeBytes}b`,
                available: `${metrics.fsAvailableBytes}b`,
            },
        };
    }
    return result;
}

function clusterStatsResponse(context: HttpContext, nodes: ClusterNodeInfo[], now: number, includeRemotes: boolean) {
    const selectedNodeIds = new Set(nodes.map((node) => node.id));
    const indices = context.engine.listIndices();
    const dataNodes = eligibleDataNodes(context.engine, context.cluster);
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices, dataNodes);
    let shardTotal = 0;
    let shardPrimaries = 0;
    let documentCount = 0;
    let storeBytes = 0;
    let indexCount = 0;
    let mappingCount = 0;
    for (const metadata of indices) {
        const shards = allocationPlan.get(metadata.name);
        if (!shards)
            continue;
        let indexShardCount = 0;
        let indexPrimaryCount = 0;
        for (const [shardId, copies] of shards) {
            const stats = context.engine.shardStats(metadata.name, shardId);
            for (const copy of copies) {
                if (!copy.node || !selectedNodeIds.has(copy.node.id))
                    continue;
                indexShardCount += 1;
                shardTotal += 1;
                storeBytes += stats.storeBytes;
                if (copy.primary) {
                    indexPrimaryCount += 1;
                    shardPrimaries += 1;
                    documentCount += stats.documentCount;
                }
            }
        }
        if (indexShardCount > 0) {
            indexCount += 1;
            mappingCount += countMappingFields(metadata.mappings);
        }
    }
    const metrics = nodes.flatMap((node) => node.metrics === undefined ? [] : [node.metrics]);
    const sumMetric = (selector: (metric: ClusterNodeMetrics) => number) => metrics.reduce((sum, metric) => sum + selector(metric), 0);
    const memoryTotal = sumMetric((metric) => metric.memoryTotalBytes);
    const memoryFree = sumMetric((metric) => metric.memoryFreeBytes);
    const heapUsed = sumMetric((metric) => metric.heapUsedBytes);
    const heapMax = sumMetric((metric) => metric.heapMaxBytes);
    const cpuPercent = metrics.length === 0 ? -1 : Math.round(sumMetric((metric) => metric.cpuPercent) / metrics.length);
    const fsTotal = sumMetric((metric) => metric.fsTotalBytes);
    const fsFree = sumMetric((metric) => metric.fsFreeBytes);
    const fsAvailable = sumMetric((metric) => metric.fsAvailableBytes);
    const processors = sumMetric((metric) => metric.availableProcessors);
    const rolesCount = (role: string) => nodes.filter((node) => node.roles.includes(role)).length;
    const dataNodeCount = nodes.filter((node) => node.roles.some((role: string) => role === "data" || role.startsWith("data_"))).length;
    const operatingSystems = new Map();
    const prettyOperatingSystems = new Map();
    const architectures = new Map();
    const runtimes = new Map();
    for (const metric of metrics) {
        operatingSystems.set(metric.osType, (operatingSystems.get(metric.osType) ?? 0) + 1);
        const pretty = `${metric.osType} ${metric.osRelease}`;
        prettyOperatingSystems.set(pretty, (prettyOperatingSystems.get(pretty) ?? 0) + 1);
        architectures.set(metric.cpuArchitecture, (architectures.get(metric.cpuArchitecture) ?? 0) + 1);
        const versions = runtimes.get(metric.v8Version) ?? [];
        versions.push(metric);
        runtimes.set(metric.v8Version, versions);
    }
    const allZeroCounters = { total: 0, queries: {}, rescorers: {}, sections: {}, retrievers: {}, extended: {} };
    const zeroSegments = {
        count: 0,
        doc_values_memory_in_bytes: 0,
        file_sizes: {},
        fixed_bit_set_memory_in_bytes: 0,
        index_writer_memory_in_bytes: 0,
        max_unsafe_auto_id_timestamp: -1,
        memory_in_bytes: 0,
        norms_memory_in_bytes: 0,
        points_memory_in_bytes: 0,
        stored_fields_memory_in_bytes: 0,
        terms_memory_in_bytes: 0,
        term_vectors_memory_in_bytes: 0,
        version_map_memory_in_bytes: 0,
    };
    const nodesSection = {
        count: {
            total: nodes.length,
            coordinating_only: nodes.filter((node) => !node.roles.some((role: string) => role === "data" || role.startsWith("data_"))
                && !node.roles.includes("master") && !node.roles.includes("ingest")).length,
            data: dataNodeCount,
            data_cold: rolesCount("data_cold"),
            data_content: rolesCount("data_content"),
            data_frozen: rolesCount("data_frozen"),
            data_hot: rolesCount("data_hot"),
            data_warm: rolesCount("data_warm"),
            index: dataNodeCount,
            ingest: rolesCount("ingest"),
            master: rolesCount("master"),
            ml: rolesCount("ml"),
            remote_cluster_client: rolesCount("remote_cluster_client"),
            search: rolesCount("search"),
            transform: rolesCount("transform"),
            voting_only: rolesCount("voting_only"),
        },
        discovery_types: { typescript_tcp: nodes.length },
        fs: {
            total_in_bytes: fsTotal,
            free_in_bytes: fsFree,
            available_in_bytes: fsAvailable,
            total: `${fsTotal}b`,
            free: `${fsFree}b`,
            available: `${fsAvailable}b`,
        },
        indexing_pressure: { memory: { limit_in_bytes: 0, current: {}, total: {} } },
        ingest: { number_of_pipelines: Object.keys(context.engine.getIngestPipelines()).length, processor_stats: {} },
        jvm: {
            max_uptime_in_millis: Math.max(0, ...metrics.map((metric) => metric.uptimeMillis)),
            mem: { heap_max_in_bytes: heapMax, heap_used_in_bytes: heapUsed },
            threads: nodes.length,
            versions: [...runtimes.entries()].map(([version, versionMetrics]) => ({
                bundled_jdk: false,
                count: versionMetrics.length,
                using_bundled_jdk: false,
                version,
                vm_name: "V8",
                vm_vendor: "Node.js",
                vm_version: version,
            })),
        },
        network_types: { http_types: ["node:http"], transport_types: ["node:net"] },
        os: {
            allocated_processors: processors,
            available_processors: processors,
            architectures: [...architectures.entries()].map(([arch, count]) => ({ arch, count })),
            mem: {
                free_in_bytes: memoryFree,
                free_percent: memoryTotal === 0 ? 0 : Math.round(memoryFree / memoryTotal * 100),
                total_in_bytes: memoryTotal,
                used_in_bytes: Math.max(0, memoryTotal - memoryFree),
                used_percent: memoryTotal === 0 ? 0 : Math.round((memoryTotal - memoryFree) / memoryTotal * 100),
            },
            names: [...operatingSystems.entries()].map(([name, count]) => ({ count, name })),
            pretty_names: [...prettyOperatingSystems.entries()].map(([pretty_name, count]) => ({ count, pretty_name })),
        },
        packaging_types: nodes.length ? [{ count: nodes.length, flavor: "default", type: "tar" }] : [],
        plugins: [],
        process: { cpu: { percent: cpuPercent }, open_file_descriptors: { avg: -1, max: -1, min: -1 } },
        versions: ["9.6.0"],
    };
    const response = {
        _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
        cluster_name: context.engine.clusterName,
        cluster_uuid: context.cluster.clusterUuid ?? "_na_",
        indices: {
            completion: { size_in_bytes: 0 },
            count: indexCount,
            docs: { count: documentCount, total_size_in_bytes: storeBytes },
            fielddata: { memory_size_in_bytes: 0, global_ordinals: { build_time_in_millis: 0 } },
            query_cache: { cache_count: 0, cache_size: 0, evictions: 0, hit_count: 0, memory_size_in_bytes: 0, miss_count: 0, total_count: 0 },
            search: allZeroCounters,
            segments: zeroSegments,
            shards: {
                index: indexCount,
                primaries: shardPrimaries,
                replication: shardPrimaries === 0 ? 0 : shardTotal / shardPrimaries - 1,
                total: shardTotal,
            },
            store: { size_in_bytes: storeBytes, reserved_in_bytes: 0 },
            mappings: { total: mappingCount },
            dense_vector: { value_count: 0 },
            sparse_vector: { value_count: 0 },
        },
        nodes: nodesSection,
        repositories: {},
        snapshots: {
            current_counts: { snapshots: 0, shard_snapshots: 0, snapshot_deletions: 0, concurrent_operations: 0, cleanups: 0 },
            repositories: {},
        },
        status: context.engine.health(undefined, dataNodes.length).status,
        timestamp: now,
        ccs: {
            ...(includeRemotes ? { clusters: {} } : {}),
            _search: {
                total: 0, success: 0, skipped: 0, took: 0, remotes_per_search_max: 0, remotes_per_search_avg: 0,
                failure_reasons: {}, features: {}, clients: {}, clusters: {},
            },
        },
    };
    return response;
}

function eligibleDataNodes(engine: ElasticsearchEngine, cluster: ClusterMembership) {
    return cluster.nodes().filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_"))
        && node.logPosition === engine.committedEventLogPosition
        && node.logHash === engine.committedEventLogHash);
}

function clusterDataNodes(cluster: ClusterMembership) {
    return cluster.nodes().filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_")));
}

function effectiveClusterSettings(engine: ElasticsearchEngine) {
    const settings = engine.getClusterSettings();
    return { ...settings.persistent, ...settings.transient };
}

function clusterAllocationSettingsKey(engine: ElasticsearchEngine) {
    return JSON.stringify(Object.fromEntries(Object.entries(effectiveClusterSettings(engine))
        .filter(([name]) => name.startsWith("cluster.routing.allocation.") || name.startsWith("cluster.routing.rebalance."))));
}

function shardAllocationPlan(engine: ElasticsearchEngine, cluster: ClusterMembership, indices = engine.viewIndices(), nodes = eligibleDataNodes(engine, cluster), assignments = engine.getShardAllocationAssignments(), awarenessNodes = clusterDataNodes(cluster), rebalance = true, diskRelocationAllowed = true) {
    const shardSizes = new Map();
    for (const metadata of indices) {
        if (metadata.state === "closed")
            continue;
        for (let shard = 0; shard < primaryShardCount(metadata); shard += 1) {
            shardSizes.set(`${metadata.name}\u0000${shard}`, engine.shardStats(metadata.name, shard).storeBytes);
        }
    }
    return planShardAllocations(indices, nodes, assignments, effectiveClusterSettings(engine), awarenessNodes, rebalance, shardSizes, diskRelocationAllowed);
}

function allocationAssignmentKey(assignment: ShardAllocationAssignment) {
    return `${assignment.index}\u0000${assignment.shard}\u0000${assignment.copy}`;
}

function sameAllocationAssignment(left: ShardAllocationAssignment, right: ShardAllocationAssignment) {
    return left.index === right.index
        && left.shard === right.shard
        && left.copy === right.copy
        && left.primary === right.primary
        && left.state === right.state
        && left.nodeId === right.nodeId
        && left.allocationId === right.allocationId
        && left.unassignedReason === right.unassignedReason
        && left.unassignedAt === right.unassignedAt
        && left.unassignedFromNodeId === right.unassignedFromNodeId
        && left.failedAttempts === right.failedAttempts
        && JSON.stringify(left.failedNodeIds ?? []) === JSON.stringify(right.failedNodeIds ?? [])
        && left.failureDetails === right.failureDetails
        && left.lastAllocationStatus === right.lastAllocationStatus
        && left.lastAllocatedNodeId === right.lastAllocatedNodeId;
}

function shardRecoveryKey(status: ShardRecoveryStatus) {
    return `${status.index}\u0000${status.shard}\u0000${status.copy}\u0000${status.target.id}`;
}

function recoveryNode(node: ClusterNodeInfo) {
    return { id: node.id, name: node.name, host: node.host, transportAddress: node.transportAddress };
}

function saveShardRecoveryStatus(context: HttpContext, status: ShardRecoveryStatus) {
    context.shardRecoveries.set(shardRecoveryKey(status), status);
}

function setShardRecoveryStage(context: HttpContext, status: ShardRecoveryStatus, stage: ShardRecoveryStatus["stage"], update: Partial<ShardRecoveryStatus> = {}) {
    const next = { ...status, ...update, stage };
    saveShardRecoveryStatus(context, next);
    return next;
}

async function recoverShardCopy(context: HttpContext, assignment: ShardAllocationAssignment, current: ShardAllocationAssignment[], eligibleNodes: ClusterNodeInfo[]) {
    if (assignment.state !== "STARTED" || !assignment.nodeId)
        return;
    const targetNode = context.cluster.nodeById(assignment.nodeId);
    if (!targetNode)
        throw new ApiError(503, "shard_recovery_exception", `target node [${assignment.nodeId}] is no longer available`);
    const recoveryPageBytes = Math.max(1, Math.min(2 * 1024 * 1024, Math.floor((context.maxRequestBytes - 1024) * 0.7)));
    const sourceNodes = current
        .filter((candidate) => candidate.index === assignment.index
        && candidate.shard === assignment.shard
        && candidate.state === "STARTED"
        && candidate.nodeId !== undefined
        && candidate.nodeId !== assignment.nodeId)
        .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy)
        .flatMap((candidate) => {
        const node = candidate.nodeId === undefined ? undefined : context.cluster.nodeById(candidate.nodeId);
        return node && eligibleNodes.some((eligible) => eligible.id === node.id) ? [node] : [];
    });
    const uniqueSources = [...new Map(sourceNodes.map((node) => [node.id, node])).values()];
    const sources = uniqueSources.map((node) => ({ node, allowUnassigned: false }));
    if (!sources.some(({ node }) => node.id === context.cluster.localNode.id)) {
        sources.push({ node: context.cluster.localNode, allowUnassigned: true });
    }
    const baseStatus: ShardRecoveryStatus = {
        index: assignment.index,
        shard: assignment.shard,
        copy: assignment.copy,
        recoveryId: randomUUID(),
        type: sources.length === 1 && sources[0]!.allowUnassigned ? "LOCAL_SHARDS" : "PEER",
        stage: "INIT",
        primary: assignment.primary,
        startTimeInMillis: Date.now(),
        source: recoveryNode(sources[0]!.node),
        target: recoveryNode(targetNode),
        totalBytes: 0,
        recoveredBytes: 0,
        totalDocuments: 0,
        recoveredDocuments: 0,
        translogOperations: 0,
    };
    let lastError: unknown;
    for (let sourcePosition = 0; sourcePosition < sources.length; sourcePosition += 1) {
        const source = sources[sourcePosition]!;
        let status = setShardRecoveryStage(context, {
            ...baseStatus,
            recoveryId: randomUUID(),
            type: source.allowUnassigned ? "LOCAL_SHARDS" : "PEER",
            source: recoveryNode(source.node),
            totalBytes: 0,
            recoveredBytes: 0,
            totalDocuments: 0,
            recoveredDocuments: 0,
            translogOperations: 0,
        }, "INIT");
        let descriptor;
        let targetStarted = false;
        let targetCompleted = false;
        const internalToken = context.engine.getSecurityInternalToken();
        try {
            if (source.node.id === targetNode.id) {
                if (!source.allowUnassigned)
                    throw new Error("source and target nodes are the same");
                const initialized = await context.engine.initializeLocalShardCopy(assignment.index, assignment.shard);
                setShardRecoveryStage(context, status, "DONE", {
                    totalBytes: initialized.totalBytes,
                    recoveredBytes: initialized.totalBytes,
                    totalDocuments: initialized.documentCount,
                    recoveredDocuments: initialized.documentCount,
                    stopTimeInMillis: Date.now(),
                });
                return;
            }
            const beginBody = {
                index: assignment.index,
                shard: assignment.shard,
                targetNodeId: targetNode.id,
                allowUnassignedSource: source.allowUnassigned,
            };
            const beginResult = source.node.id === context.cluster.localNode.id
                ? await context.engine.beginShardRecovery(assignment.index, assignment.shard, source.node.id, targetNode.id, source.allowUnassigned)
                : await requestNodeJson<ShardRecoveryDescriptor>(source.node, "/_internal/shard_recovery/source/begin", internalToken, 30_000, "POST", beginBody);
            descriptor = beginResult;
            status = setShardRecoveryStage(context, status, "INDEX", {
                recoveryId: descriptor.recoveryId,
                type: descriptor.type,
                totalBytes: descriptor.totalBytes,
                totalDocuments: descriptor.documentCount,
            });
            if (targetNode.id === context.cluster.localNode.id) {
                await context.engine.beginShardRecoveryTarget(descriptor);
            }
            else {
                await requestNodeJson(targetNode, "/_internal/shard_recovery/target/begin", internalToken, 30_000, "POST", descriptor);
            }
            targetStarted = true;
            let offset = 0;
            while (offset < descriptor.totalBytes) {
                const pagePath = `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}/page?offset=${offset}&max_bytes=${recoveryPageBytes}`;
                const page = source.node.id === context.cluster.localNode.id
                    ? context.engine.getShardRecoveryPage(descriptor.recoveryId, offset, recoveryPageBytes)
                    : await requestNodeJson<ShardRecoveryPage>(source.node, pagePath, internalToken, 30_000, "GET", undefined, 3 * 1024 * 1024);
                if (typeof page.chunkBase64 !== "string" || page.offset !== offset || page.nextOffset <= offset
                    || page.nextOffset > descriptor.totalBytes || page.byteLength !== page.nextOffset - offset
                    || page.done !== (page.nextOffset === descriptor.totalBytes)) {
                    throw new Error("source returned an invalid shard recovery page");
                }
                const targetPagePath = `/_internal/shard_recovery/target/${encodeURIComponent(descriptor.recoveryId)}/page`;
                const targetBody = { offset, chunkBase64: page.chunkBase64 };
                if (targetNode.id === context.cluster.localNode.id) {
                    await context.engine.appendShardRecoveryPage(descriptor.recoveryId, offset, page.chunkBase64);
                }
                else {
                    await requestNodeJson(targetNode, targetPagePath, internalToken, 30_000, "POST", targetBody);
                }
                offset = page.nextOffset;
                status = setShardRecoveryStage(context, status, "INDEX", {
                    recoveredBytes: Math.min(descriptor.totalBytes, status.recoveredBytes + page.byteLength),
                });
            }
            status = setShardRecoveryStage(context, status, "TRANSLOG");
            status = setShardRecoveryStage(context, status, "FINALIZE");
            const completePath = `/_internal/shard_recovery/target/${encodeURIComponent(descriptor.recoveryId)}/complete`;
            const completion = targetNode.id === context.cluster.localNode.id
                ? await context.engine.completeShardRecovery(descriptor.recoveryId)
                : await requestNodeJson<{ recoveredBytes: number; recoveredDocuments: number; translogOperations: number }>(targetNode, completePath, internalToken, 30_000, "POST");
            targetCompleted = true;
            status = setShardRecoveryStage(context, status, "DONE", {
                recoveredBytes: Math.min(descriptor.totalBytes, completion.recoveredBytes),
                recoveredDocuments: completion.recoveredDocuments,
                translogOperations: completion.translogOperations,
                stopTimeInMillis: Date.now(),
            });
            if (source.node.id === context.cluster.localNode.id)
                context.engine.abortShardRecovery(descriptor.recoveryId);
            else
                void requestNodeJson(source.node, `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
            return;
        }
        catch (error) {
            lastError = error;
            if (descriptor) {
                if (source.node.id === context.cluster.localNode.id)
                    context.engine.abortShardRecovery(descriptor.recoveryId);
                else
                    void requestNodeJson(source.node, `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
                if (targetStarted && !targetCompleted) {
                    if (targetNode.id === context.cluster.localNode.id)
                        context.engine.abortShardRecovery(descriptor.recoveryId);
                    else
                        void requestNodeJson(targetNode, `/_internal/shard_recovery/target/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
                }
            }
            if (sourcePosition + 1 < sources.length)
                continue;
            setShardRecoveryStage(context, status, "FAILURE", {
                stopTimeInMillis: Date.now(),
                failureReason: error instanceof Error ? error.message : String(error),
            });
        }
    }
    throw new ApiError(503, "shard_recovery_exception", lastError instanceof Error ? lastError.message : String(lastError ?? "shard recovery failed"));
}

async function recoverDesiredShardCopies(context: HttpContext, current: ShardAllocationAssignment[], desired: ShardAllocationAssignment[], eligibleNodes: ClusterNodeInfo[]) {
    const recoveryCurrent: ShardAllocationAssignment[] = current.map((assignment) => ({ ...assignment }));
    const currentByKey = new Map(recoveryCurrent.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
    const originalByKey = new Map(current.map((assignment) => [allocationAssignmentKey(assignment), { ...assignment }]));
    const eligibleNodeIds = new Set(eligibleNodes.map((node) => node.id));
    const recoveryLimits = allocationRecoveryLimits(effectiveClusterSettings(context.engine));
    const activeInitialPrimaryRecoveries = new Map();
    const activeIncomingRecoveries = new Map();
    const activeOutgoingRecoveries = new Map();
    const increment = (counts: Map<string, number>, nodeId: string, amount: number) => {
        const next = (counts.get(nodeId) ?? 0) + amount;
        if (next > 0)
            counts.set(nodeId, next);
        else
            counts.delete(nodeId);
    };
    for (const recovery of context.shardRecoveries.values()) {
        if (recovery.stage === "DONE" || recovery.stage === "FAILURE")
            continue;
        if (recovery.type === "LOCAL_SHARDS" && recovery.primary) {
            increment(activeInitialPrimaryRecoveries, recovery.target.id, 1);
        }
        else if (recovery.type === "PEER") {
            increment(activeIncomingRecoveries, recovery.target.id, 1);
            increment(activeOutgoingRecoveries, recovery.source.id, 1);
        }
    }
    const recoveryCandidates = new Map<string, ShardAllocationAssignment>();
    const completedRecoveryKeys = new Set();
    const recoveryFailures = new Map<string, unknown>();
    const pending: ShardAllocationAssignment[] = [];
    const recoverySourceNodeId = (assignment: ShardAllocationAssignment) => recoveryCurrent
        .filter((candidate) => candidate.index === assignment.index
        && candidate.shard === assignment.shard
        && candidate.state === "STARTED"
        && candidate.nodeId !== undefined
        && candidate.nodeId !== assignment.nodeId
        && eligibleNodeIds.has(candidate.nodeId))
        .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy)[0]?.nodeId;
    for (const assignment of desired) {
        if (assignment.state !== "STARTED" || !assignment.nodeId)
            continue;
        const key = allocationAssignmentKey(assignment);
        const previous = currentByKey.get(key);
        if (previous?.state === "STARTED" && previous.nodeId === assignment.nodeId)
            continue;
        const shardCopyAlreadyOnTarget = current.some((candidate) => candidate.index === assignment.index
            && candidate.shard === assignment.shard
            && candidate.state === "STARTED"
            && candidate.nodeId === assignment.nodeId);
        if (shardCopyAlreadyOnTarget) {
            completedRecoveryKeys.add(key);
            continue;
        }
        recoveryCandidates.set(key, assignment);
        pending.push(assignment);
    }
    const running = new Set<Promise<void>>();
    let recoveryFailure: unknown;
    while (pending.length > 0 || running.size > 0) {
        if (recoveryFailure === undefined) {
            for (let position = 0; position < pending.length;) {
                const assignment = pending[position]!;
                const targetNodeId = assignment.nodeId!;
                const sourceNodeId = recoverySourceNodeId(assignment);
                if (!assignment.primary && !sourceNodeId) {
                    position += 1;
                    continue;
                }
                const initialPrimary = assignment.primary && sourceNodeId === undefined;
                const canRecover = initialPrimary
                    ? recoveryLimitAllows(recoveryLimits.initialPrimaries, activeInitialPrimaryRecoveries.get(targetNodeId) ?? 0)
                    : sourceNodeId !== undefined
                        && recoveryLimitAllows(recoveryLimits.incoming, activeIncomingRecoveries.get(targetNodeId) ?? 0)
                        && recoveryLimitAllows(recoveryLimits.outgoing, activeOutgoingRecoveries.get(sourceNodeId) ?? 0);
                if (!canRecover) {
                    position += 1;
                    continue;
                }
                pending.splice(position, 1);
                const key = allocationAssignmentKey(assignment);
                if (initialPrimary)
                    increment(activeInitialPrimaryRecoveries, targetNodeId, 1);
                else {
                    increment(activeIncomingRecoveries, targetNodeId, 1);
                    increment(activeOutgoingRecoveries, sourceNodeId!, 1);
                }
                let task: Promise<void>;
                task = recoverShardCopy(context, assignment, recoveryCurrent, eligibleNodes)
                    .then(() => {
                    const existing = currentByKey.get(key);
                    if (existing) {
                        existing.state = "STARTED";
                        existing.nodeId = targetNodeId;
                        if (assignment.allocationId === undefined)
                            delete existing.allocationId;
                        else
                            existing.allocationId = assignment.allocationId;
                        delete existing.unassignedReason;
                        delete existing.unassignedAt;
                        delete existing.unassignedFromNodeId;
                        delete existing.failedAttempts;
                        delete existing.failedNodeIds;
                        delete existing.failureDetails;
                        delete existing.lastAllocationStatus;
                        delete existing.lastAllocatedNodeId;
                    }
                    else {
                        const recovered = { ...assignment };
                        recoveryCurrent.push(recovered);
                        currentByKey.set(key, recovered);
                    }
                    completedRecoveryKeys.add(key);
                })
                    .catch((error) => {
                    recoveryFailure ??= error;
                    recoveryFailures.set(key, error);
                })
                    .finally(() => {
                    if (initialPrimary)
                        increment(activeInitialPrimaryRecoveries, targetNodeId, -1);
                    else {
                        increment(activeIncomingRecoveries, targetNodeId, -1);
                        increment(activeOutgoingRecoveries, sourceNodeId!, -1);
                    }
                    running.delete(task);
                });
                running.add(task);
            }
        }
        if (running.size > 0)
            await Promise.race(running);
        else if (pending.length > 0)
            break;
    }
    return desired.map((assignment): ShardAllocationAssignment => {
        const key = allocationAssignmentKey(assignment);
        if (!recoveryCandidates.has(key))
            return { ...assignment };
        if (completedRecoveryKeys.has(key)) {
            const started = { ...assignment };
            delete started.failedAttempts;
            delete started.failedNodeIds;
            delete started.failureDetails;
            delete started.lastAllocationStatus;
            delete started.lastAllocatedNodeId;
            if (started.unassignedReason === "MANUAL_ALLOCATION" || started.unassignedReason === "ALLOCATION_FAILED") {
                delete started.unassignedReason;
            }
            return started;
        }
        const previous = originalByKey.get(key);
        if (recoveryFailures.has(key)) {
            const failure = recoveryFailures.get(key);
            const failedNodeId = assignment.nodeId;
            const unassigned: ShardAllocationAssignment = { ...assignment, state: "UNASSIGNED" };
            delete unassigned.nodeId;
            delete unassigned.allocationId;
            unassigned.unassignedReason = "ALLOCATION_FAILED";
            unassigned.unassignedAt = Date.now();
            unassigned.failedAttempts = (assignment.failedAttempts ?? previous?.failedAttempts ?? 0) + 1;
            unassigned.failedNodeIds = [...new Set([...(assignment.failedNodeIds ?? previous?.failedNodeIds ?? []), ...(failedNodeId ? [failedNodeId] : [])])];
            unassigned.failureDetails = `failed shard on node [${failedNodeId ?? "_na_"}]: ${failure instanceof Error ? failure.message : String(failure)}`;
            unassigned.lastAllocationStatus = "no_attempt";
            if (failedNodeId === undefined)
                delete unassigned.lastAllocatedNodeId;
            else
                unassigned.lastAllocatedNodeId = failedNodeId;
            delete unassigned.unassignedFromNodeId;
            return unassigned;
        }
        if (previous?.state === "STARTED" && previous.nodeId !== undefined && eligibleNodeIds.has(previous.nodeId)) {
            return previous;
        }
        const unassigned: ShardAllocationAssignment = { ...assignment, state: "UNASSIGNED" };
        delete unassigned.nodeId;
        delete unassigned.allocationId;
        unassigned.unassignedReason = previous?.unassignedReason
            ?? assignment.unassignedReason
            ?? (assignment.primary ? "INDEX_CREATED" : "REPLICA_ADDED");
        if (unassigned.unassignedReason === "NODE_LEFT") {
            unassigned.unassignedAt = assignment.unassignedAt ?? previous?.unassignedAt ?? Date.now();
            const unassignedFromNodeId = assignment.unassignedFromNodeId
                ?? (previous?.state === "STARTED" ? previous.nodeId : previous?.unassignedFromNodeId);
            if (unassignedFromNodeId === undefined)
                delete unassigned.unassignedFromNodeId;
            else
                unassigned.unassignedFromNodeId = unassignedFromNodeId;
        }
        else {
            delete unassigned.unassignedAt;
            delete unassigned.unassignedFromNodeId;
        }
        return unassigned;
    });
}

async function reconcileClusterShardAllocations(context: HttpContext) {
    if (context.allocationSyncPromise)
        return context.allocationSyncPromise;
    const reconciliation = reconcileClusterShardAllocationsOnce(context);
    context.allocationSyncPromise = reconciliation;
    try {
        await reconciliation;
    }
    finally {
        if (context.allocationSyncPromise === reconciliation)
            delete context.allocationSyncPromise;
    }
}

function hasReadyDelayedReplicaAllocation(assignments: ShardAllocationAssignment[], metadataByName: Map<string, IndexMetadata>, now: number|undefined) {
    return assignments.some((assignment: ShardAllocationAssignment) => {
        if (assignment.state !== "UNASSIGNED" || assignment.primary || assignment.unassignedReason !== "NODE_LEFT")
            return false;
        const metadata = metadataByName.get(assignment.index);
        return metadata !== undefined && !delayedAllocationState(metadata, assignment, now).delayed;
    });
}

async function reconcileClusterShardAllocationsOnce(context: HttpContext) {
    const { engine, cluster } = context;
    const coordinatorId = cluster.masterNodeId;
    if (!coordinatorId || coordinatorId !== cluster.localNode.id)
        return;
    await reconcileDiskWatermarkBlocks(engine, cluster);
    const nodes = eligibleDataNodes(engine, cluster);
    const currentNodeIds = new Set(cluster.nodes().map((node) => node.id));
    const newNodeJoined = context.allocationNodeIds !== undefined
        && [...currentNodeIds].some((nodeId) => !context.allocationNodeIds.has(nodeId));
    context.allocationNodeIds = currentNodeIds;
    let current = engine.getShardAllocationAssignments();
    if (newNodeJoined && current.some((assignment) => (assignment.failedAttempts ?? 0) > 0)) {
        current = current.map(resetAllocationFailures);
        await engine.updateShardAllocationAssignments(current);
    }
    const clusterSettings = effectiveClusterSettings(engine);
    const dataNodes = clusterDataNodes(cluster);
    const nodeById = new Map(dataNodes.map((node) => [node.id, node]));
    const metadataByName = new Map(engine.viewIndices().map((metadata) => [metadata.name, metadata]));
    const diskPressure = current.some((assignment) => {
        if (assignment.state !== "STARTED" || !assignment.nodeId)
            return false;
        const node = nodeById.get(assignment.nodeId);
        const metadata = metadataByName.get(assignment.index);
        return node !== undefined && metadata !== undefined
            && allocationDiskDecision(metadata, node, clusterSettings, "remain", 0, assignment.primary).decision === "NO";
    });
    const diskRelocationAllowed = !diskPressure
        || Date.now() - (context.lastDiskRerouteAt ?? 0) >= diskRerouteIntervalMilliseconds(clusterSettings);
    const delayedAllocationReady = hasReadyDelayedReplicaAllocation(current, metadataByName, Date.now());
    const syncKey = `${coordinatorId}:${engine.allocationGeneration}:${clusterAllocationSettingsKey(engine)}:${allocationDiskMetricsKey(nodes)}:${diskRelocationAllowed}:${delayedAllocationReady}:${nodes.map((node) => node.id).sort().join(",")}`;
    if (context.allocationSyncKey === syncKey)
        return;
    const currentByKey = new Map(current.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
    const eligibleNodeIds = new Set(nodes.map((node) => node.id));
    const desired = assignmentsFromPlan(shardAllocationPlan(engine, cluster, engine.viewIndices(), nodes, current, dataNodes, true, diskRelocationAllowed));
    const desiredByKey = new Map(desired.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
    const primaryTerms = [];
    for (const assignment of desired) {
        if (!assignment.primary || assignment.state !== "STARTED" || !assignment.nodeId)
            continue;
        const previous = currentByKey.get(allocationAssignmentKey(assignment));
        if (!previous || previous.nodeId === assignment.nodeId)
            continue;
        const primaryWasLost = previous.state === "UNASSIGNED"
            ? previous.unassignedReason === "NODE_LEFT"
            : previous.state === "STARTED" && previous.nodeId !== undefined && !eligibleNodeIds.has(previous.nodeId);
        if (primaryWasLost) {
            primaryTerms.push({
                index: assignment.index,
                shard: assignment.shard,
                primaryTerm: engine.getShardPrimaryTerm(assignment.index, assignment.shard) + 1,
            });
        }
    }
    const assignmentsChanged = current.length !== desired.length
        || desired.some((assignment) => {
            const previous = currentByKey.get(allocationAssignmentKey(assignment));
            return !previous || !sameAllocationAssignment(previous, assignment);
        })
        || current.some((assignment) => !desiredByKey.has(allocationAssignmentKey(assignment)));
    if (assignmentsChanged || primaryTerms.length > 0) {
        const recoveredAssignments = await recoverDesiredShardCopies(context, current, desired, nodes);
        const recoveredByKey = new Map(recoveredAssignments.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
        const recoveredPrimaryTerms = primaryTerms.filter((update) => {
            const primaryKey = `${update.index}\u0000${update.shard}\u0000${0}`;
            const primary = recoveredByKey.get(primaryKey);
            return primary?.primary === true && primary.state === "STARTED" && primary.nodeId !== undefined;
        });
        const recoveredAssignmentsChanged = current.length !== recoveredAssignments.length
            || recoveredAssignments.some((assignment) => {
                const previous = currentByKey.get(allocationAssignmentKey(assignment));
                return !previous || !sameAllocationAssignment(previous, assignment);
            })
            || current.some((assignment) => !recoveredByKey.has(allocationAssignmentKey(assignment)));
        if (recoveredAssignmentsChanged || recoveredPrimaryTerms.length > 0) {
            await engine.updateShardAllocationAssignments(recoveredAssignments, recoveredPrimaryTerms);
        }
        const retryableFailedAllocation = recoveredAssignments.some((assignment) => {
            if (assignment.unassignedReason !== "ALLOCATION_FAILED" || (assignment.failedAttempts ?? 0) <= 0)
                return false;
            const metadata = metadataByName.get(assignment.index);
            return metadata !== undefined && allocationMaxRetryDecision(metadata, assignment).decision === "YES";
        });
        if (retryableFailedAllocation)
            return;
    }
    if (diskPressure && diskRelocationAllowed)
        context.lastDiskRerouteAt = Date.now();
    const reconciledNodes = eligibleDataNodes(engine, cluster);
    const reconciledAssignments = engine.getShardAllocationAssignments();
    const readyDelayedAllocation = hasReadyDelayedReplicaAllocation(reconciledAssignments, metadataByName, Date.now());
    context.allocationSyncKey = `${coordinatorId}:${engine.allocationGeneration}:${clusterAllocationSettingsKey(engine)}:${allocationDiskMetricsKey(reconciledNodes)}:${diskRelocationAllowed}:${readyDelayedAllocation}:${reconciledNodes
        .map((node) => node.id).sort().join(",")}`;
}

function allocationDiskMetricsKey(nodes: ClusterNodeInfo[]) {
    return JSON.stringify(nodes.map((node) => [
        node.id,
        node.metrics?.dataPath,
        node.metrics?.fsTotalBytes,
        node.metrics?.fsAvailableBytes,
    ]).sort(([left], [right]) => String(left).localeCompare(String(right))));
}

async function reconcileDiskWatermarkBlocks(engine: ElasticsearchEngine, cluster: ClusterMembership) {
    const changes = diskWatermarkBlockChanges(engine.viewIndices(), engine.getShardAllocationAssignments(), clusterDataNodes(cluster), effectiveClusterSettings(engine));
    if (changes.set.length > 0) {
        await engine.putSettings(changes.set.join(","), { "index.blocks.read_only_allow_delete": true });
    }
    if (changes.clear.length > 0) {
        await engine.putSettings(changes.clear.join(","), { "index.blocks.read_only_allow_delete": false });
    }
}

function rerouteCommands(context: HttpContext, value: unknown, retryFailed = false) {
    const body = asObject(value) ?? {};
    const unknownField = Object.keys(body).find((field) => field !== "commands");
    if (unknownField)
        throw badRequest(`unknown reroute request field [${unknownField}]`);
    if (body.commands !== undefined && !Array.isArray(body.commands))
        throw badRequest("reroute [commands] must be an array");
    const commands = (body.commands ?? []);
    const indices = context.engine.listIndices();
    const nodes = eligibleDataNodes(context.engine, context.cluster);
    const awarenessNodes = clusterDataNodes(context.cluster);
    const currentAssignments = context.engine.getShardAllocationAssignments();
    const allocationAssignments = retryFailed ? currentAssignments.map(resetAllocationFailures) : currentAssignments;
    const plan = commands.length === 0
        ? planShardAllocations(indices, nodes, allocationAssignments, effectiveClusterSettings(context.engine), awarenessNodes)
        : shardAllocationPlan(context.engine, context.cluster, indices, nodes, allocationAssignments, awarenessNodes, false);
    const assignments = assignmentsFromPlan(plan);
    const emptyPrimaries = [];
    const primaryTerms = [];
    const explanations = [];
    const allowedFields: Record<string, string[]> = {
        cancel: ["index", "shard", "node", "allow_primary"],
        move: ["index", "shard", "from_node", "to_node"],
        allocate_replica: ["index", "shard", "node"],
        allocate_stale_primary: ["index", "shard", "node", "accept_data_loss"],
        allocate_empty_primary: ["index", "shard", "node", "accept_data_loss"],
    };
    const requiredString = (action: Record<string,unknown>, field: string, command: string|undefined) => {
        const value = action[field];
        if (typeof value !== "string" || value.length === 0)
            throw badRequest(`reroute [${command}] requires a non-empty [${field}]`);
        return value;
    };
    const selectNode = (selector: string, command: string|undefined) => {
        const node = nodes.find((candidate) => candidate.id === selector || candidate.name === selector);
        if (!node)
            throw badRequest(`reroute [${command}] node [${selector}] is not an eligible data node`);
        return node;
    };
    for (const rawCommand of commands) {
        const command = asObject(rawCommand);
        if (!command)
            throw badRequest("each reroute command must be an object");
        const commandNames = Object.keys(command);
        if (commandNames.length !== 1 || !allowedFields[commandNames[0]!]) {
            throw badRequest("each reroute command must contain exactly one supported action");
        }
        const name = commandNames[0]!;
        const action = asObject(command[name]);
        if (!action)
            throw badRequest(`reroute [${name}] action must be an object`);
        const unknownActionField = Object.keys(action).find((field) => !allowedFields[name]!.includes(field));
        if (unknownActionField)
            throw badRequest(`unknown reroute [${name}] field [${unknownActionField}]`);
        const index = requiredString(action, "index", name);
        const metadata = context.engine.getIndex(index);
        if (metadata.state === "closed")
            throw badRequest(`cannot reroute shards for closed index [${index}]`);
        const shard = Number(action.shard);
        if (!Number.isSafeInteger(shard) || shard < 0 || shard >= context.engine.shardCount(index)) {
            throw badRequest(`reroute [${name}] has an invalid shard for index [${index}]`);
        }
        const copies = assignments.filter((assignment) => assignment.index === index && assignment.shard === shard);
        const currentCopies = copies.map((assignment) => {
            const node = assignment.nodeId ? context.cluster.nodeById(assignment.nodeId) : undefined;
            return { state: assignment.state, ...(node ? { node } : {}) };
        });
        const usedNode = (nodeId: string|undefined, exceptCopy: number) => copies.some((assignment) => assignment.copy !== exceptCopy && assignment.state === "STARTED" && assignment.nodeId === nodeId);
        let selectedNode: ClusterNodeInfo | undefined;
        let currentNodeForAllocation: ClusterNodeInfo | undefined;
        let selectedCopyPrimary = false;
        let fromNode: string | undefined;
        let toNode: string | undefined;
        let allowPrimary = false;
        if (name === "move") {
            fromNode = requiredString(action, "from_node", name);
            toNode = requiredString(action, "to_node", name);
            const source = context.cluster.nodes().find((node) => node.id === fromNode || node.name === fromNode);
            if (!source)
                throw badRequest(`reroute [move] source node [${fromNode}] was not found`);
            selectedNode = selectNode(toNode, name);
            if (usedNode(selectedNode.id, -1))
                throw badRequest(`reroute [move] target node [${toNode}] already holds a copy of [${index}][${shard}]`);
            const moving = copies.find((assignment) => assignment.state === "STARTED" && assignment.nodeId === source.id);
            if (!moving)
                throw badRequest(`reroute [move] found no started shard copy on node [${fromNode}]`);
            currentNodeForAllocation = source;
            selectedCopyPrimary = moving.primary;
            moving.nodeId = selectedNode.id;
            moving.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
        }
        else if (name === "cancel") {
            const nodeName = requiredString(action, "node", name);
            selectedNode = selectNode(nodeName, name);
            if (action.allow_primary !== undefined && typeof action.allow_primary !== "boolean") {
                throw badRequest("reroute [cancel] [allow_primary] must be a boolean");
            }
            allowPrimary = action.allow_primary === true;
            const cancelling = copies.find((assignment) => assignment.state === "STARTED" && assignment.nodeId === selectedNode!.id);
            if (!cancelling)
                throw badRequest(`reroute [cancel] found no started shard copy on node [${nodeName}]`);
            if (cancelling.primary && !allowPrimary)
                throw badRequest("reroute [cancel] requires [allow_primary] to cancel a primary shard");
            cancelling.state = "UNASSIGNED";
            delete cancelling.nodeId;
            delete cancelling.allocationId;
            cancelling.unassignedReason = "REROUTE_CANCELLED";
        }
        else if (name === "allocate_replica") {
            const nodeName = requiredString(action, "node", name);
            selectedNode = selectNode(nodeName, name);
            const replica = copies.find((assignment) => !assignment.primary && assignment.state === "UNASSIGNED");
            if (!replica)
                throw badRequest(`reroute [allocate_replica] found no unassigned replica for [${index}][${shard}]`);
            if (usedNode(selectedNode.id, replica.copy))
                throw badRequest(`reroute [allocate_replica] node [${nodeName}] already holds a copy of [${index}][${shard}]`);
            replica.state = "STARTED";
            selectedCopyPrimary = false;
            replica.nodeId = selectedNode.id;
            replica.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
            delete replica.unassignedReason;
        }
        else {
            const nodeName = requiredString(action, "node", name);
            selectedNode = selectNode(nodeName, name);
            if (action.accept_data_loss !== true)
                throw badRequest(`reroute [${name}] requires [accept_data_loss] to be true`);
            const primary = copies.find((assignment) => assignment.primary);
            if (!primary || primary.state !== "UNASSIGNED") {
                throw badRequest(`reroute [${name}] requires an unassigned primary for [${index}][${shard}]`);
            }
            if (usedNode(selectedNode.id, primary.copy))
                throw badRequest(`reroute [${name}] node [${nodeName}] already holds a copy of [${index}][${shard}]`);
            primary.state = "STARTED";
            selectedCopyPrimary = true;
            primary.nodeId = selectedNode.id;
            primary.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
            delete primary.unassignedReason;
            primaryTerms.push({ index, shard, primaryTerm: context.engine.getShardPrimaryTerm(index, shard) + 1 });
            if (name === "allocate_empty_primary")
                emptyPrimaries.push({ index, shard });
        }
        if (name !== "cancel" && selectedNode) {
            const clusterSettings = effectiveClusterSettings(context.engine);
            const rejectedFilter = allocationFilterDecisions(metadata, selectedNode, clusterSettings)
                .find((decision) => decision.decision === "NO");
            if (rejectedFilter) {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy allocation filter [${rejectedFilter.setting}]`);
            }
            const rejectedTier = allocationTierDecisions(metadata, selectedNode, awarenessNodes)
                .find((decision) => decision.decision === "NO");
            if (rejectedTier) {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy index data tier preference`);
            }
            const rejectedSameHost = name === "allocate_empty_primary"
                ? undefined
                : allocationSameShardHostDecision(metadata, selectedNode, currentCopies, effectiveClusterSettings(context.engine));
            if (rejectedSameHost?.decision === "NO") {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy same-shard host allocation setting`);
            }
            const rejectedShardLimit = allocationShardLimitDecision(metadata, selectedNode, context.engine.getShardAllocationAssignments(), clusterSettings);
            if (rejectedShardLimit.decision === "NO") {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy shard allocation limit [${rejectedShardLimit.setting}]`);
            }
            const rejectedDisk = allocationDiskDecision(metadata, selectedNode, clusterSettings, "allocate", context.engine.shardStats(index, shard).storeBytes, selectedCopyPrimary, name === "allocate_empty_primary" ? "INDEX_CREATED" : undefined);
            if (rejectedDisk.decision === "NO") {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy disk watermark [${rejectedDisk.setting}]`);
            }
            const rejectedAwareness = allocationAwarenessDecisions(metadata, selectedNode, currentCopies, awarenessNodes, clusterSettings, currentNodeForAllocation)
                .find((decision) => decision.decision === "NO");
            if (rejectedAwareness) {
                throw badRequest(`reroute [${name}] node [${selectedNode.name}] does not satisfy awareness for [${rejectedAwareness.attribute}]`);
            }
        }
        const parameters = {
            allow_primary: allowPrimary,
            index,
            node: selectedNode?.name ?? "_na_",
            shard,
            ...(fromNode ? { from_node: fromNode } : {}),
            ...(toNode ? { to_node: toNode } : {}),
        };
        explanations.push({
            command: name,
            decisions: [
                ...(name === "cancel" || !selectedNode ? [] : [
                    ...allocationFilterDecisions(metadata, selectedNode, effectiveClusterSettings(context.engine)),
                    ...allocationTierDecisions(metadata, selectedNode, awarenessNodes),
                    allocationEnableDecision(metadata, true, undefined, effectiveClusterSettings(context.engine), true),
                    allocationShardLimitDecision(metadata, selectedNode, context.engine.getShardAllocationAssignments(), effectiveClusterSettings(context.engine)),
                    allocationDiskDecision(metadata, selectedNode, effectiveClusterSettings(context.engine), "allocate", context.engine.shardStats(index, shard).storeBytes, selectedCopyPrimary, name === "allocate_empty_primary" ? "INDEX_CREATED" : undefined),
                    ...(name === "allocate_empty_primary" ? [] : [
                        allocationSameShardHostDecision(metadata, selectedNode, currentCopies, effectiveClusterSettings(context.engine)),
                    ]),
                    ...allocationAwarenessDecisions(metadata, selectedNode, currentCopies, awarenessNodes, effectiveClusterSettings(context.engine), currentNodeForAllocation),
                ]),
                { decider: "same_shard", decision: "YES", explanation: "the command preserves one shard copy per node" },
            ],
            parameters,
        });
    }
    return { assignments, emptyPrimaries, primaryTerms, explanations };
}

function allocationDiskClusterInfo(context: HttpContext, indices: IndexMetadata[], allocations: ShardAllocationPlan) {
    const nodes = clusterDataNodes(context.cluster);
    const nodeDetails = Object.fromEntries(nodes.flatMap((node) => {
        const details = diskNodeInfo(node);
        return details ? [[node.id, details]] : [];
    }));
    const shardSizes: Record<string, number> = {};
    const shardPaths: Record<string, string> = {};
    for (const metadata of indices) {
        const shards = allocations.get(metadata.name);
        if (!shards)
            continue;
        for (const [shard, copies] of shards) {
            const size = context.engine.shardStats(metadata.name, shard).storeBytes;
            for (const copy of copies) {
                const copyLabel = copy.primary ? "p" : `r${copy.copy}`;
                const key = `${metadata.name}[${shard}][${copyLabel}]`;
                shardSizes[key] = size;
                const path = copy.node?.metrics?.dataPath;
                if (path)
                    shardPaths[key] = path;
            }
        }
    }
    return {
        nodes: nodeDetails,
        shard_sizes: shardSizes,
        shard_paths: shardPaths,
        reserved_sizes: [],
    };
}

function allocationExplainResponse(context: HttpContext, bodyValue: unknown, url: URL) {
    const body = asObject(bodyValue) ?? {};
    const selectorNames = ["index", "shard", "primary", "current_node"];
    const unknownBodyField = Object.keys(body).find((field) => !selectorNames.includes(field));
    if (unknownBodyField)
        throw badRequest(`unknown allocation explain request field [${unknownBodyField}]`);
    for (const name of selectorNames) {
        if (body[name] !== undefined && url.searchParams.has(name)) {
            throw badRequest(`allocation explain parameter [${name}] cannot be provided in both the request body and query string`);
        }
    }
    const indexValue = body.index ?? url.searchParams.get("index") ?? undefined;
    if (indexValue !== undefined && (typeof indexValue !== "string" || indexValue.length === 0)) {
        throw badRequest("allocation explain [index] must be a non-empty string");
    }
    const rawShard = body.shard ?? url.searchParams.get("shard") ?? undefined;
    const shard = rawShard === undefined ? undefined : Number(rawShard);
    if (shard !== undefined && (!Number.isSafeInteger(shard) || shard < 0)) {
        throw badRequest("allocation explain [shard] must be a non-negative integer");
    }
    const rawPrimary = body.primary ?? url.searchParams.get("primary") ?? undefined;
    let primary: boolean | undefined;
    if (rawPrimary !== undefined) {
        if (typeof rawPrimary === "boolean")
            primary = rawPrimary;
        else if (rawPrimary === "true")
            primary = true;
        else if (rawPrimary === "false")
            primary = false;
        else
            throw badRequest("allocation explain [primary] must be a boolean");
    }
    const currentNodeValue = body.current_node ?? url.searchParams.get("current_node") ?? undefined;
    if (currentNodeValue !== undefined && (typeof currentNodeValue !== "string" || currentNodeValue.length === 0)) {
        throw badRequest("allocation explain [current_node] must be a non-empty string");
    }
    const includeYesDecisions = booleanParameter(url, "include_yes_decisions", false);
    const includeDiskInfo = booleanParameter(url, "include_disk_info", false);
    const indices = context.engine.listIndices(indexValue);
    if (indexValue && indices.length === 0)
        throw notFound("index_not_found_exception", `no such index [${indexValue}]`);
    const nodes = eligibleDataNodes(context.engine, context.cluster);
    const awarenessNodes = clusterDataNodes(context.cluster);
    const allocations = shardAllocationPlan(context.engine, context.cluster, indices, nodes);
    let candidates = [...allocations.entries()].flatMap(([indexName, shards]) => [...shards.entries()].flatMap(([shardId, copies]) => copies.map((copy) => ({ indexName, shardId, copy }))));
    if (shard !== undefined)
        candidates = candidates.filter((candidate) => candidate.shardId === shard);
    if (primary !== undefined)
        candidates = candidates.filter((candidate) => candidate.copy.primary === primary);
    if (currentNodeValue !== undefined) {
        candidates = candidates.filter((candidate) => candidate.copy.node
            && (candidate.copy.node.name === currentNodeValue || candidate.copy.node.id === currentNodeValue));
    }
    const hasSelector = indexValue !== undefined || shard !== undefined || primary !== undefined || currentNodeValue !== undefined;
    const selected = hasSelector
        ? candidates.find((candidate) => candidate.copy.state === "UNASSIGNED")
            ?? candidates.find((candidate) => candidate.copy.primary)
            ?? candidates[0]
        : candidates.find((candidate) => candidate.copy.state === "UNASSIGNED");
    if (!selected) {
        if (!hasSelector)
            throw notFound("resource_not_found_exception", "unable to find any unassigned shards to explain");
        if (indexValue && shard !== undefined) {
            throw notFound("resource_not_found_exception", `no shard [${shard}] found for index [${indexValue}]`);
        }
        throw notFound("resource_not_found_exception", "no shard allocation matched the requested selectors");
    }
    const { indexName, shardId, copy } = selected;
    if (copy.state === "UNASSIGNED") {
        const reason = copy.unassignedReason ?? "NODE_LEFT";
        const metadata = context.engine.getIndex(indexName);
        const delayState = delayedAllocationState(metadata, { ...copy, unassignedReason: reason });
        const unassignedAt = copy.unassignedAt === undefined ? metadata.createdAt : new Date(copy.unassignedAt).toISOString();
        const shardCopies = allocations.get(indexName)?.get(shardId) ?? [];
        const clusterSettings = effectiveClusterSettings(context.engine);
        const currentAssignments = context.engine.getShardAllocationAssignments();
        const shardSizeBytes = context.engine.shardStats(indexName, shardId).storeBytes;
        const maxRetryDecision = allocationMaxRetryDecision(metadata, copy);
        const nodeAllocationDecisions = nodes.map((candidate, position) => {
            const filterDecisions = allocationFilterDecisions(metadata, candidate, clusterSettings);
            const tierDecisions = allocationTierDecisions(metadata, candidate, awarenessNodes);
            const enableDecision = allocationEnableDecision(metadata, copy.primary, reason, clusterSettings);
            const shardLimitDecision = allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings);
            const diskDecision = allocationDiskDecision(metadata, candidate, clusterSettings, "allocate", shardSizeBytes, copy.primary, reason);
            const awarenessDecisions = allocationAwarenessDecisions(metadata, candidate, shardCopies, awarenessNodes, clusterSettings);
            const sameHostDecision = allocationSameShardHostDecision(metadata, candidate, shardCopies, clusterSettings);
            const hasOtherCopy = shardCopies.some((other) => other !== copy
                && other.state === "STARTED" && other.node?.id === candidate.id);
            const decisions = [
                ...filterDecisions,
                ...tierDecisions,
                enableDecision,
                maxRetryDecision,
                shardLimitDecision,
                diskDecision,
                ...awarenessDecisions,
                {
                    decider: "same_shard",
                    decision: hasOtherCopy ? "NO" : "YES",
                    explanation: hasOtherCopy
                        ? "a copy of this shard is already allocated to this node"
                        : "this node does not already hold a copy of this shard",
                },
                sameHostDecision,
            ];
            const accepted = decisions.every((decision) => decision.decision === "YES");
            return {
                node_id: candidate.id,
                node_name: candidate.name,
                transport_address: candidate.transportAddress,
                roles: candidate.roles,
                node_attributes: candidate.attributes ?? {},
                node_decision: accepted ? "yes" : "no",
                weight_ranking: position + 1,
                deciders: decisions.filter((decision) => includeYesDecisions || decision.decision !== "YES"),
            };
        });
        const hasEligibleNode = nodeAllocationDecisions.some((decision) => decision.node_decision === "yes");
        const hasNodePassingFilters = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings)
            .every((decision) => decision.decision === "YES"));
        const blockedByFilter = !hasNodePassingFilters;
        const hasNodePassingTier = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings)
            .every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes)
                .every((decision) => decision.decision === "YES"));
        const blockedByTier = hasNodePassingFilters && !hasNodePassingTier;
        const hasNodePassingEnable = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES");
        const blockedByAllocationEnable = hasNodePassingTier && !hasNodePassingEnable;
        const hasNodePassingShardLimit = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES"
            && allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings).decision === "YES");
        const blockedByShardLimit = hasNodePassingEnable && !hasNodePassingShardLimit;
        const hasNodePassingDisk = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES"
            && allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings).decision === "YES"
            && allocationDiskDecision(metadata, candidate, clusterSettings, "allocate", shardSizeBytes, copy.primary, reason).decision === "YES");
        const blockedByDisk = hasNodePassingShardLimit && !hasNodePassingDisk;
        const hasNodePassingAwareness = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES"
            && allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings).decision === "YES"
            && allocationDiskDecision(metadata, candidate, clusterSettings, "allocate", shardSizeBytes, copy.primary, reason).decision === "YES"
            && allocationAwarenessDecisions(metadata, candidate, shardCopies, awarenessNodes, clusterSettings)
                .every((decision) => decision.decision === "YES"));
        const blockedByAwareness = hasNodePassingDisk && !hasNodePassingAwareness;
        const hasNodePassingSameShard = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES"
            && allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings).decision === "YES"
            && allocationDiskDecision(metadata, candidate, clusterSettings, "allocate", shardSizeBytes, copy.primary, reason).decision === "YES"
            && allocationAwarenessDecisions(metadata, candidate, shardCopies, awarenessNodes, clusterSettings)
                .every((decision) => decision.decision === "YES")
            && !shardCopies.some((other) => other !== copy && other.state === "STARTED" && other.node?.id === candidate.id));
        const hasNodePassingSameHost = nodes.some((candidate) => allocationFilterDecisions(metadata, candidate, clusterSettings).every((decision) => decision.decision === "YES")
            && allocationTierDecisions(metadata, candidate, awarenessNodes).every((decision) => decision.decision === "YES")
            && allocationEnableDecision(metadata, copy.primary, reason, clusterSettings).decision === "YES"
            && allocationShardLimitDecision(metadata, candidate, currentAssignments, clusterSettings).decision === "YES"
            && allocationDiskDecision(metadata, candidate, clusterSettings, "allocate", shardSizeBytes, copy.primary, reason).decision === "YES"
            && allocationAwarenessDecisions(metadata, candidate, shardCopies, awarenessNodes, clusterSettings)
                .every((decision) => decision.decision === "YES")
            && !shardCopies.some((other) => other !== copy && other.state === "STARTED" && other.node?.id === candidate.id)
            && allocationSameShardHostDecision(metadata, candidate, shardCopies, clusterSettings).decision === "YES");
        const blockedBySameHost = hasNodePassingSameShard && !hasNodePassingSameHost;
        return {
            index: indexName,
            shard: shardId,
            primary: copy.primary,
            current_state: "unassigned",
            unassigned_info: {
                reason,
                at: unassignedAt,
                ...(copy.failedAttempts ? { failed_attempts: copy.failedAttempts } : {}),
                ...(copy.failedNodeIds?.length ? { failed_nodes: copy.failedNodeIds } : {}),
                ...(copy.lastAllocatedNodeId ? { last_node: copy.lastAllocatedNodeId } : {}),
                last_allocation_status: copy.lastAllocationStatus ?? (delayState.delayed ? "no_attempt" : "no"),
                ...(copy.failureDetails !== undefined ? { details: copy.failureDetails } : delayState.delayed
                    ? { details: `node_left[${copy.unassignedFromNodeId ?? "_na_"}]` }
                    : {}),
                delayed: delayState.delayed,
            },
            can_allocate: delayState.delayed
                ? "allocation_delayed"
                : maxRetryDecision.decision === "NO" ? "no" : hasEligibleNode ? "yes" : "no",
            allocate_explanation: nodes.length === 0
                ? "This shard is unassigned because no eligible data nodes are available."
                : delayState.delayed
                    ? `A copy of this shard was on a node that left the cluster. Allocation is delayed for [${formatNodeLeftAllocationDelay(delayState.configuredDelay)}] while that node may return.`
                    : maxRetryDecision.decision === "NO"
                        ? `This shard is unassigned because it has exceeded the maximum number of retries. ${maxRetryDecision.explanation}. Run [POST /_cluster/reroute?retry_failed=true] after resolving the cause to retry allocation.`
                        : blockedByFilter
                            ? "This shard is unassigned because no data node satisfies all allocation filters."
                            : blockedByTier
                                ? "This shard is unassigned because no data node belongs to a preferred tier."
                                : blockedByAllocationEnable
                                    ? "This shard is unassigned because shard allocation is disabled by the cluster or index allocation setting."
                                    : blockedByShardLimit
                                        ? "This shard is unassigned because every eligible data node has reached a shard-per-node limit."
                                        : blockedByDisk
                                            ? "This shard is unassigned because no data node has enough free disk space for the configured watermarks."
                                            : blockedByAwareness
                                                ? "This shard is unassigned because no data node satisfies shard allocation awareness."
                                                : blockedBySameHost
                                                    ? "This shard is unassigned because every eligible data node shares a host with another copy of the shard."
                                                    : "This shard copy cannot be assigned because every data node already holds a copy of this shard.",
            ...(delayState.delayed ? {
                configured_delay: formatNodeLeftAllocationDelay(delayState.configuredDelay),
                configured_delay_in_millis: delayState.configuredDelay,
                remaining_delay: formatNodeLeftAllocationDelay(delayState.remainingDelay),
                remaining_delay_in_millis: delayState.remainingDelay,
            } : {}),
            node_allocation_decisions: nodeAllocationDecisions,
            ...(includeDiskInfo ? { cluster_info: allocationDiskClusterInfo(context, indices, allocations) } : {}),
        };
    }
    const node = copy.node;
    if (!node) throw new Error("started shard copy has no node");
    const metadata = context.engine.getIndex(indexName);
    const clusterSettings = effectiveClusterSettings(context.engine);
    const clusterIndices = context.engine.listIndices();
    const clusterAllocations = indexValue === undefined
        ? allocations
        : shardAllocationPlan(context.engine, context.cluster, clusterIndices);
    const canRebalanceClusterDecisions = [
        allocationClusterRebalanceDecision(clusterIndices, clusterSettings),
        allocationAllowRebalanceDecision(clusterSettings, allocationActivityConditions(clusterAllocations)),
    ];
    const canRebalanceCluster = canRebalanceClusterDecisions.every((decision) => decision.decision === "YES");
    const rebalanceDecision = allocationRebalanceDecision(metadata, copy.primary, clusterSettings);
    const shardCopies = allocations.get(indexName)?.get(shardId) ?? [];
    const currentAssignments = context.engine.getShardAllocationAssignments();
    const shardSizeBytes = context.engine.shardStats(indexName, shardId).storeBytes;
    const remainDecisions = [
        ...allocationFilterDecisions(metadata, node, clusterSettings),
        ...allocationTierDecisions(metadata, node, awarenessNodes),
        allocationShardLimitDecision(metadata, node, currentAssignments, clusterSettings, "remain"),
        allocationDiskDecision(metadata, node, clusterSettings, "remain", shardSizeBytes, copy.primary),
        ...allocationAwarenessDecisions(metadata, node, shardCopies, awarenessNodes, clusterSettings, node),
    ];
    const canRemain = remainDecisions.every((decision) => decision.decision === "YES");
    return {
        index: indexName,
        shard: shardId,
        primary: copy.primary,
        current_state: copy.state.toLowerCase(),
        current_node: {
            id: node.id,
            name: node.name,
            transport_address: node.transportAddress,
            roles: node.roles,
            attributes: node.attributes ?? {},
        },
        can_remain_on_current_node: canRemain ? "yes" : "no",
        ...(includeYesDecisions || !canRemain ? {
            can_remain_decisions: [
                ...remainDecisions.filter((decision) => includeYesDecisions || decision.decision === "NO"),
                ...(includeYesDecisions ? [{
                        decider: "same_shard",
                        decision: "YES",
                        explanation: "this node currently holds this shard copy",
                    }] : []),
            ],
        } : {}),
        can_rebalance_cluster: canRebalanceCluster ? "yes" : "no",
        ...((includeYesDecisions || !canRebalanceCluster) ? {
            can_rebalance_cluster_decisions: canRebalanceClusterDecisions
                .filter((decision) => includeYesDecisions || decision.decision === "NO"),
        } : {}),
        can_rebalance_to_other_node: canRemain ? "no" : "yes",
        rebalance_explanation: canRemain
            ? !canRebalanceCluster
                ? canRebalanceClusterDecisions.find((decision) => decision.decision === "NO")?.explanation
                    ?? "Cluster settings currently defer shard rebalancing."
                : rebalanceDecision.decision === "NO"
                    ? rebalanceDecision.explanation
                    : "The current allocation plan keeps this shard copy on its assigned node."
            : remainDecisions.find((decision) => decision.decision === "NO")?.explanation
                ?? "This shard copy should move because its current node does not satisfy an allocation condition.",
        ...(includeDiskInfo ? { cluster_info: allocationDiskClusterInfo(context, indices, allocations) } : {}),
    };
}

function localShardCopies(engine: ElasticsearchEngine, cluster: ClusterMembership) {
    const localNodeId = cluster.localNode.id;
    const allocations = shardAllocationPlan(engine, cluster);
    const copies = [];
    for (const [index, shards] of allocations) {
        for (const [shardId, shardCopies] of shards) {
            if (shardCopies.some((copy) => copy.node?.id === localNodeId))
                copies.push({ index, shardId });
        }
    }
    return copies;
}

async function reconcileLocalShardCopiesForRequest(context: HttpContext) {
    const nodes = eligibleDataNodes(context.engine, context.cluster);
    const syncKey = `${context.engine.allocationGeneration}:${nodes.map((node) => node.id).sort().join(",")}`;
    if (context.localShardSyncKey === syncKey)
        return;
    if (context.localShardSyncPromise) {
        await context.localShardSyncPromise;
        return reconcileLocalShardCopiesForRequest(context);
    }
    const reconciliation = context.engine.reconcileLocalShardCopies(localShardCopies(context.engine, context.cluster));
    context.localShardSyncPromise = reconciliation;
    try {
        await reconciliation;
        context.localShardSyncKey = syncKey;
    }
    finally {
        if (context.localShardSyncPromise === reconciliation)
            delete context.localShardSyncPromise;
    }
}

function primaryNodeForDocumentWrite(context: HttpContext, indexName: string, id: string, routing: string|undefined, existingDocument = false, cachedPlans?: Map<string, Map<number, ShardCopyAllocation[]>>) {
    const writeShard = context.engine.documentWriteShard(indexName, id, routing, existingDocument);
    if (!writeShard)
        return undefined;
    let plan = cachedPlans?.get(writeShard.index);
    if (!plan) {
        const metadata = context.engine.getIndex(writeShard.index);
        plan = shardAllocationPlan(context.engine, context.cluster, [metadata]).get(writeShard.index);
        if (plan)
            cachedPlans?.set(writeShard.index, plan);
    }
    const copies = plan?.get(writeShard.shardId) ?? [];
    return copies.find((copy) => copy.primary)?.node;
}

async function ensureWriteIndex(engine: ElasticsearchEngine, indexName: string) {
    if (engine.hasWriteTarget(indexName))
        return;
    try {
        await engine.createIndex(indexName);
    }
    catch (error) {
        if (!engine.hasWriteTarget(indexName))
            throw error;
    }
}

interface DocumentWrite {
    index: string;
    id: string;
    routing: string | undefined;
    /** A `noop` write counts as processed without touching the index. */
    operation: "index" | "create" | "update" | "delete" | "noop";
    /** The document source, or the `_update` body. */
    body?: unknown;
    options: Pick<WriteOptions, "ifSeqNo" | "ifPrimaryTerm" | "pipeline" | "version" | "versionType">;
    semanticTextInferenceFields?: Record<string, SemanticTextInferenceField>;
    sourceNumberTokens?: JsonNumberTokens;
}

type DocumentWriteOutcome = { result: Record<string, unknown> } | { error: unknown };

/** The limits keep one batch short, because it holds the engine's write lock until it commits. */
const LOCAL_WRITE_BATCH_DOCUMENTS = 500;
const LOCAL_WRITE_BATCH_MILLISECONDS = 100;

async function forwardDocumentWrite(context: HttpContext, write: DocumentWrite) {
    if (write.operation === "noop")
        return { result: "noop" };
    const parameters = new URLSearchParams(Object.entries(conditionalQueryParameters(write.options))
        .map(([name, value]) => [name, String(value)]));
    if (write.options.pipeline !== undefined)
        parameters.set("pipeline", write.options.pipeline);
    const [method, path] = {
        index: ["PUT", "_doc"],
        create: ["PUT", "_create"],
        update: ["POST", "_update"],
        delete: ["DELETE", "_doc"],
    }[write.operation] as [string, string];
    return writeDocumentOnPrimary(context, write.index, write.id, write.routing, method, path, write.body, parameters, write.semanticTextInferenceFields, write.sourceNumberTokens);
}

async function applyDocumentWrite(context: HttpContext, write: DocumentWrite, plans: Map<string, Map<number, ShardCopyAllocation[]>>) {
    if (write.operation === "noop")
        return { result: "noop" };
    const { engine } = context;
    const { index, id, routing, options } = write;
    if (!primaryNodeForDocumentWrite(context, index, id, routing, false, plans))
        throw new ApiError(503, "unavailable_shards_exception", `no primary shard is available for [${index}][${id}]`);
    if (write.operation === "delete")
        return engine.deleteDocument(index, id, routing, options);
    if (write.operation === "update") {
        const body = asObject(write.body) ?? {};
        if (body.script === undefined)
            return engine.updateDocument(index, id, body.doc ?? {}, routing, options);
        const script = resolvePainlessUpdateScript(engine, body.script);
        return engine.updateDocumentWithScript(index, id, script.source, script.params, routing, options);
    }
    return engine.indexDocument(index, id, write.body, {
        ...options,
        opType: write.operation,
        ...(routing === undefined ? {} : { routing }),
        ...(write.semanticTextInferenceFields === undefined ? {} : { semanticTextInferenceFields: write.semanticTextInferenceFields }),
        ...(write.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: write.sourceNumberTokens }),
    });
}

/**
 * Writes one or more of the next `count` documents and returns an outcome for each, in order.
 *
 * A single-node cluster applies the writes itself and commits them together, as `_bulk` does.
 * Otherwise only the first write is sent, to the node that holds its primary shard. A batch ends
 * early after a write for which `stopAfter` returns true, or once `isCancelled` returns true.
 * `writeAt` runs once per attempted write, and an error it throws is not an outcome but propagates.
 */
async function writeDocuments(context: HttpContext, count: number, writeAt: (offset: number) => DocumentWrite, stopAfter: (error: unknown) => boolean, isCancelled: () => boolean): Promise<DocumentWriteOutcome[]> {
    const settle = async (operation: () => Promise<unknown>): Promise<DocumentWriteOutcome> => {
        try {
            return { result: await operation() as Record<string, unknown> };
        }
        catch (error) {
            return { error };
        }
    };
    const { cluster, engine } = context;
    if (cluster.nodeCount !== 1 || cluster.masterNodeId !== cluster.localNode.id) {
        const write = writeAt(0);
        return [await settle(() => forwardDocumentWrite(context, write))];
    }
    const prepared = await settle(async () => ({ prepared: await reconcileClusterShardAllocations(context) }));
    if ("error" in prepared)
        return [prepared];
    const outcomes: DocumentWriteOutcome[] = [];
    const plans = new Map<string, Map<number, ShardCopyAllocation[]>>();
    const { allocationGeneration } = engine;
    try {
        await engine.withShardWriteBatch(async () => {
            const startedAt = performance.now();
            while (outcomes.length < Math.min(count, LOCAL_WRITE_BATCH_DOCUMENTS)) {
                if (outcomes.length > 0) {
                    if (outcomes.length % 32 === 0)
                        await new Promise((resolve) => setImmediate(resolve));
                    if (isCancelled() || engine.allocationGeneration !== allocationGeneration
                        || performance.now() - startedAt >= LOCAL_WRITE_BATCH_MILLISECONDS)
                        break;
                }
                const write = writeAt(outcomes.length);
                const outcome = await settle(() => applyDocumentWrite(context, write, plans));
                outcomes.push(outcome);
                if ("error" in outcome && stopAfter(outcome.error))
                    break;
            }
        });
    }
    catch (error) {
        if (!(error instanceof ShardWriteBatchFlushError))
            throw error;
        // The batch did not reach disk everywhere, so its writes to the affected shards have failed.
        const causes = new Map(error.failures.map((failure) => [`${failure.indexUuid}:${failure.shardId}`, failure.cause]));
        return outcomes.map((outcome) => {
            const target = "result" in outcome ? getShardWriteTarget(outcome.result) : undefined;
            if (!target)
                return outcome;
            const key = `${target.indexUuid}:${target.shardId}`;
            return causes.size === 0 || causes.has(key) ? { error: causes.get(key) ?? error.cause } : outcome;
        });
    }
    return outcomes;
}

async function writeDocumentOnPrimary(context: HttpContext, indexName: string, id: string, routing: string|undefined, method: string, operation: string, body: unknown, queryParameters = new URLSearchParams(), semanticTextInferenceFields?: Record<string, SemanticTextInferenceField>, sourceNumberTokens?: JsonNumberTokens) {
    await reconcileClusterShardAllocations(context);
    if (routing !== undefined)
        queryParameters.set("routing", routing);
    const query = queryParameters.size > 0 ? `?${queryParameters}` : "";
    const node = primaryNodeForDocumentWrite(context, indexName, id, routing);
    if (!node)
        throw new ApiError(503, "unavailable_shards_exception", `no primary shard is available for [${indexName}][${id}]`);
    const numberTokens = sourceNumberTokens ?? jsonNumberTokensFor(body);
    const requestBody = semanticTextInferenceFields === undefined && numberTokens === undefined ? body : {
        [INTERNAL_SEMANTIC_TEXT_REINDEX_FIELD]: {
            source: body,
            ...(semanticTextInferenceFields === undefined ? {} : { semanticTextInferenceFields }),
            ...(numberTokens === undefined ? {} : { sourceNumberTokens: numberTokens }),
        },
    };
    return requestPrimaryDocumentWrite(node, method, `/${encodeURIComponent(indexName)}/${operation}/${encodeURIComponent(id)}${query}`, requestBody, context.maxRequestBytes, context.engine.getSecurityInternalToken());
}

async function ensureTaskResultsIndex(context: HttpContext) {
    if (context.engine.hasWriteTarget(".tasks"))
        return;
    try {
        await context.engine.createIndex(".tasks", {
            settings: {
                "index.hidden": true,
                "index.number_of_shards": 1,
                "index.number_of_replicas": 0,
            },
            mappings: {
                properties: {
                    completed: { type: "boolean" },
                    task: { enabled: false },
                    response: { enabled: false },
                    error: { enabled: false },
                },
            },
        });
    }
    catch (error) {
        if (!context.engine.hasWriteTarget(".tasks"))
            throw error;
    }
}

async function persistAsyncTaskResult(context: HttpContext, task: TrackedTask) {
    const responseBody = task.response?.();
    const errorBody = task.error?.();
    const record = {
        completed: true,
        task: { ...taskInfo(task, Date.now(), true), cancellable: false },
        ...(responseBody === undefined ? {} : { response: responseBody }),
        ...(errorBody === undefined ? {} : { error: errorBody }),
    };
    await ensureTaskResultsIndex(context);
    await writeDocumentOnPrimary(context, ".tasks", task.taskId, undefined, "PUT", "_doc", record);
}

function readPersistedAsyncTaskResult(context: HttpContext, taskId: string) {
    try {
        const source = context.engine.getDocument(".tasks", taskId)._source;
        if (source.completed !== true || !asObject(source.task))
            return undefined;
        return source;
    }
    catch (error) {
        if (error instanceof ApiError && error.statusCode === 404)
            return undefined;
        throw error;
    }
}

async function forwardDocumentWriteToPrimary(context: HttpContext, request: IncomingMessage, response: ServerResponse) {
    if (request.headers[PRIMARY_FORWARDED_HEADER] === "1"
        || context.cluster.masterNodeId !== context.cluster.localNode.id)
        return false;
    const method = request.method ?? "GET";
    const url = new URL(request.url ?? "/", "http://localhost");
    const parts = decodePath(url.pathname);
    const [indexName, operation, id] = parts;
    if (!indexName || indexName.startsWith("_"))
        return false;
    let documentId = id;
    let rewrittenPath;
    if ((method === "PUT" || method === "POST") && (operation === "_doc" || operation === "_create")) {
        if (parts.length > 3 || (operation === "_create" && !documentId))
            return false;
        if (!documentId) {
            documentId = randomUUID();
            rewrittenPath = `/${encodeURIComponent(indexName)}/${operation}/${encodeURIComponent(documentId)}${url.search}`;
        }
    }
    else if ((method === "DELETE" && operation === "_doc") || (method === "POST" && operation === "_update")) {
        if (!documentId || parts.length !== 3)
            return false;
    }
    else
        return false;
    if (!documentId)
        return false;
    if ((method === "PUT" || method === "POST") && (operation === "_doc" || operation === "_create")) {
        await ensureWriteIndex(context.engine, indexName);
    }
    else if (method === "POST" && operation === "_update") {
        await ensureWriteIndex(context.engine, indexName);
    }
    await reconcileClusterShardAllocations(context);
    const primary = primaryNodeForDocumentWrite(context, indexName, documentId, url.searchParams.get("routing") ?? undefined, false);
    if (!primary || primary.id === context.cluster.localNode.id)
        return false;
    forwardRequest(primary, request, response, rewrittenPath, true);
    return true;
}

function requestNodeFlush(node: ClusterNodeInfo, path: string, internalToken: string|undefined) {
    return new Promise<{total: number; successful: number; failed: number}>((resolve, reject) => {
        const upstream = requestNode(node, {
            host: node.httpHost,
            port: node.httpPort,
            method: "POST",
            path,
            headers: {
                [FORWARDED_HEADER]: "1",
                [LOCAL_SHARD_REQUEST_HEADER]: "1",
                ...(internalToken ? { [INTERNAL_AUTH_HEADER]: internalToken } : {}),
            },
            timeout: 30_000,
        }, (response) => {
            const chunks: Buffer[] = [];
            let bytes = 0;
            response.on("data", (chunk) => {
                const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                bytes += buffer.length;
                if (bytes > 1024 * 1024) {
                    response.destroy(new Error("flush response exceeded 1 MiB"));
                    return;
                }
                chunks.push(buffer);
            });
            response.on("end", () => {
                if ((response.statusCode ?? 500) < 200 || (response.statusCode ?? 500) >= 300) {
                    let type = "remote_transport_exception";
                    let reason = `flush failed on data node [${node.id}] with status [${response.statusCode ?? 500}]`;
                    try {
                        const body = asObject(JSON.parse(Buffer.concat(chunks).toString("utf8")));
                        const remoteError = asObject(body?.error);
                        if (typeof remoteError?.type === "string")
                            type = remoteError.type;
                        if (typeof remoteError?.reason === "string")
                            reason = remoteError.reason;
                    }
                    catch {
                        // The status and node identity still provide a useful error when the response is not JSON.
                    }
                    reject(new ApiError(response.statusCode ?? 502, type, reason));
                    return;
                }
                try {
                    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
                    if (!body._shards
                        || !Number.isSafeInteger(body._shards.total)
                        || !Number.isSafeInteger(body._shards.successful)
                        || !Number.isSafeInteger(body._shards.failed)) {
                        throw new Error("flush response did not include shard counts");
                    }
                    resolve(body._shards);
                }
                catch (error) {
                    reject(error);
                }
            });
            response.on("aborted", () => reject(new Error(`flush response ended early on data node [${node.id}]`)));
            response.on("error", reject);
        });
        upstream.on("timeout", () => upstream.destroy(new Error(`flush timed out on data node [${node.id}]`)));
        upstream.on("error", reject);
        upstream.end();
    });
}

async function flushAllocatedShardCopies(context: HttpContext, indexPattern: string | undefined, force: boolean|undefined, allowNoIndices: boolean|undefined, localOnly = false) {
    try {
        context.engine.listIndices(indexPattern);
    }
    catch (error) {
        if (allowNoIndices && error instanceof ApiError && error.statusCode === 404) {
            return { total: 0, successful: 0, failed: 0 };
        }
        throw error;
    }
    await reconcileLocalShardCopiesForRequest(context);
    if (localOnly)
        return context.engine.flush(indexPattern, force, allowNoIndices);
    const nodes = eligibleDataNodes(context.engine, context.cluster);
    if (nodes.length === 0)
        return context.engine.flush(indexPattern, force, allowNoIndices);
    const prefix = indexPattern === undefined ? "" : `${encodeURIComponent(indexPattern)}/`;
    const query = new URLSearchParams({ force: String(force), allow_no_indices: String(allowNoIndices) });
    const path = `/${prefix}_flush?${query.toString()}`;
    const requestedIndices = context.engine.listIndices(indexPattern);
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, requestedIndices, nodes);
    const expectedPerNode = new Map(nodes.map((node) => [node.id, 0]));
    for (const shards of allocationPlan.values()) {
        for (const copies of shards.values()) {
            for (const copy of copies) {
                if (copy.node)
                    expectedPerNode.set(copy.node.id, (expectedPerNode.get(copy.node.id) ?? 0) + 1);
            }
        }
    }
    const results = await Promise.allSettled(nodes.map(async (node) => {
        if (node.id === context.cluster.localNode.id)
            return context.engine.flush(indexPattern, force, allowNoIndices);
        return requestNodeFlush(node, path, context.engine.getSecurityInternalToken());
    }));
    const totals = { total: 0, successful: 0, failed: 0 };
    for (let position = 0; position < results.length; position += 1) {
        const result = results[position]!;
        if (result.status === "fulfilled") {
            totals.total += result.value.total;
            totals.successful += result.value.successful;
            totals.failed += result.value.failed;
        }
        else {
            if (result.reason instanceof ApiError)
                throw result.reason;
            const failedCopies = expectedPerNode.get(nodes[position]!.id) ?? 0;
            totals.total += failedCopies;
            totals.failed += failedCopies;
        }
    }
    return totals;
}

function searchShardsResponse(engine: ElasticsearchEngine, cluster: ClusterMembership, patterns: string|undefined, routing: string|undefined) {
    const response = engine.searchShards(patterns, routing);
    const rawGroups = Array.isArray(response.shards) ? response.shards : [];
    const allocations = shardAllocationPlan(engine, cluster);
    const usedNodes = new Map();
    const shards = rawGroups.map((group) => {
        const target = group[0];
        if (!target)
            return [];
        const indexName = String(target.index ?? "");
        const shardId = Number(target.shard);
        const copies = allocations.get(indexName)?.get(shardId) ?? [];
        return copies.filter((copy) => copy.node !== undefined).map((copy) => {
            const node = copy.node!;
            usedNodes.set(node.id, node);
            return {
                ...target,
                node: node.id,
                relocating_node: null,
                primary: copy.primary,
                shard: shardId,
                state: copy.state,
                allocation_id: { id: copy.allocationId },
                relocation_failure_info: { failed_attempts: 0 },
            };
        });
    });
    const nodes = Object.fromEntries([...usedNodes.values()].map((node) => [node.id, {
            ...nodeInfoResponse(node),
            ephemeral_id: node.id,
            external_id: node.name,
            attributes: node.attributes ?? {},
        }]));
    return { nodes, shards, indices: response.indices ?? {} };
}

function flatClusterSettings(settings: Record<string,unknown>) {
    const nested = settingsView(settings);
    const flattened: Record<string, unknown> = {};
    const visit = (value: Record<string,unknown>|ArrayLike<unknown>, prefix = "") => {
        for (const [key, entry] of Object.entries(value)) {
            const path = prefix ? `${prefix}.${key}` : key;
            const child = asObject(entry);
            if (child)
                visit(child, path);
            else
                flattened[path] = typeof entry === "string" ? entry : JSON.stringify(entry);
        }
    };
    visit(nested);
    return flattened;
}

function nestedClusterSettings(settings: Record<string,unknown>) {
    const stringify = (value: Record<string,unknown>|ArrayLike<unknown>): Record<string, unknown> => Object.fromEntries(Object.entries(value).map(([key, entry]) => {
        const child = asObject(entry);
        return [key, child ? stringify(child) : typeof entry === "string" ? entry : JSON.stringify(entry)];
    }));
    return stringify(settingsView(settings));
}

function formatClusterSettings(settings: Record<string,unknown>|ArrayLike<unknown>, flat: boolean) {
    const flattened = Object.fromEntries(Object.entries(settings).map(([name, value]) => [
        name,
        typeof value === "string" ? value : JSON.stringify(value),
    ]));
    if (flat)
        return flattened;
    const nested = {};
    for (const [name, value] of Object.entries(flattened)) {
        if (safePathSegments(name, { allowEmpty: true }).length > 0)
            setSafePathValue(nested, name, value);
    }
    return nested;
}

function flattenIndexSettings(value: unknown, prefix = ""): Record<string, unknown> {
    const object = asObject(value);
    if (!object || Object.keys(object).length === 0)
        return prefix ? { [prefix]: value } : {};
    return Object.fromEntries(Object.entries(object).flatMap(([name, entry]) => {
        const path = prefix ? `${prefix}.${name}` : name;
        safePathSegments(path);
        const child = asObject(entry);
        return child ? Object.entries(flattenIndexSettings(child, path)) : [[path, entry]];
    }));
}

function nestIndexSettings(settings: Record<string, unknown>) {
    const nested: Record<string, unknown> = {};
    for (const [name, value] of Object.entries(settings)) {
        if (safePathSegments(name, { allowEmpty: true }).length > 0)
            setSafePathValue(nested, name, value);
    }
    return nested;
}

/**
 * Renders index settings the way Elasticsearch does: every name under `index.`, every value a
 * string, and the settings that the server assigns when it creates the index.
 */
function renderIndexSettings(metadata: IndexMetadata, flat: boolean, matches: (name: string) => boolean = () => true) {
    const explicit: Record<string, unknown> = {};
    const shorthand: Record<string, unknown> = {};
    for (const [name, value] of Object.entries(flattenIndexSettings(metadata.settings))) {
        if (name.startsWith("index."))
            explicit[name] = value;
        else
            shorthand[`index.${name}`] = value;
    }
    const text = (value: unknown): unknown => Array.isArray(value) ? value.map(text)
        : value === null || typeof value === "string" ? value : typeof value === "object" ? value : String(value);
    const settings = Object.fromEntries(Object.entries({
        ...shorthand,
        ...explicit,
        "index.creation_date": Date.parse(metadata.createdAt),
        "index.provided_name": metadata.name,
        "index.uuid": metadata.uuid ?? metadata.createdAt,
    }).filter(([name]) => matches(name)).map(([name, value]) => [name, text(value)]));
    return flat ? settings : nestIndexSettings(settings);
}

function indexSettingsResponse(engine: ElasticsearchEngine, indexPattern: string|undefined, settingPattern: string|undefined, flat: boolean) {
    const patterns = settingPattern?.split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
    const matches = (name: string) => !patterns?.length || patterns.some((pattern) => globMatch(pattern, name));
    return Object.fromEntries(Object.keys(engine.getSettings(indexPattern))
        .map((index) => [index, { settings: renderIndexSettings(engine.getIndex(index), flat, matches) }]));
}

function clusterStateResponse(engine: ElasticsearchEngine, cluster: ClusterMembership, metrics: Set<string>, indexPattern: string|undefined, flatSettings: boolean, allocationAssignments = engine.getShardAllocationAssignments(), primaryTermUpdates: ShardPrimaryTermUpdate[] = []) {
    const allMetrics = metrics.has("_all");
    const includes = (metric: string) => allMetrics || metrics.has(metric);
    const primaryTerms = new Map(primaryTermUpdates.map((update) => [`${update.index}\u0000${update.shard}`, update.primaryTerm]));
    const nodes = cluster.nodes();
    const inSyncDataNodes = eligibleDataNodes(engine, cluster);
    const allocations = shardAllocationPlan(engine, cluster, engine.listIndices(), inSyncDataNodes, allocationAssignments);
    const indices = engine.listIndices(indexPattern);
    const result: Record<string, unknown> = {
        cluster_name: engine.clusterName,
        cluster_uuid: cluster.clusterUuid ?? "_na_",
    };
    if (includes("version")) {
        result.version = engine.committedEventLogPosition;
        result.state_uuid = engine.committedEventLogHash;
    }
    if (includes("master_node"))
        result.master_node = cluster.masterNodeId ?? null;
    if (includes("blocks"))
        result.blocks = { global: [], indices: {} };
    if (includes("nodes")) {
        result.nodes = Object.fromEntries(nodes.map((node) => [node.id, {
                ...nodeInfoResponse(node),
                ephemeral_id: node.id,
                external_id: node.name,
                transport_address: node.transportAddress,
            }]));
    }
    if (includes("metadata")) {
        const indexMetadata = Object.fromEntries(indices.map((metadata) => {
            const shardCount = engine.shardCount(metadata.name);
            const indexSettings = {
                ...metadata.settings,
                "index.creation_date": String(Date.parse(metadata.createdAt)),
                "index.provided_name": metadata.name,
                "index.uuid": metadata.uuid ?? metadata.createdAt,
            };
            const inSyncAllocations = Array.from({ length: shardCount }, (_, shardId) => {
                const shardCopies = allocations.get(metadata.name)?.get(shardId) ?? [];
                return [String(shardId), shardCopies.filter((copy) => copy.node && copy.allocationId).map((copy) => copy.allocationId)];
            });
            return [metadata.name, {
                    state: metadata.state === "closed" ? "close" : "open",
                    settings: flatSettings ? flatClusterSettings(indexSettings) : nestedClusterSettings(indexSettings),
                    mappings: metadata.mappings,
                    aliases: metadata.aliases,
                    primary_terms: Array.from({ length: shardCount }, (_, shardId) => primaryTerms.get(`${metadata.name}\u0000${shardId}`) ?? engine.getShardPrimaryTerm(metadata.name, shardId)),
                    in_sync_allocations: Object.fromEntries(inSyncAllocations),
                }];
        }));
        result.metadata = {
            cluster_uuid: cluster.clusterUuid ?? "_na_",
            cluster_uuid_committed: cluster.clusterUuid !== undefined,
            cluster_coordination: {
                term: cluster.term,
                last_committed_config: cluster.committedVoterIds,
                last_accepted_config: cluster.voterIds,
                voting_config_exclusions: cluster.votingConfigExclusions,
            },
            persistent_settings: formatClusterSettings(engine.getClusterSettings().persistent, flatSettings),
            transient_settings: formatClusterSettings(engine.getClusterSettings().transient, flatSettings),
            indices: indexMetadata,
        };
    }
    const routingNodes: Record<string, Array<Record<string, unknown>>> = Object.fromEntries(nodes.map((node) => [node.id, []]));
    const unassigned: Array<Record<string, unknown>> = [];
    const routingIndices: Record<string, unknown> = {};
    for (const metadata of indices) {
        const shardCount = engine.shardCount(metadata.name);
        const shards: Record<string, unknown> = {};
        for (let shard = 0; shard < shardCount; shard += 1) {
            const copies = allocations.get(metadata.name)?.get(shard) ?? [];
            shards[String(shard)] = copies.map((allocation) => {
                const node = allocation.node;
                const delayState = node ? undefined : delayedAllocationState(metadata, allocation);
                const copy = {
                    state: allocation.state,
                    primary: allocation.primary,
                    node: node?.id ?? null,
                    relocating_node: null,
                    shard,
                    index: metadata.name,
                    ...(node ? { allocation_id: { id: allocation.allocationId } } : {
                        unassigned_info: {
                            reason: allocation.unassignedReason ?? "NODE_LEFT",
                            at: allocation.unassignedAt === undefined
                                ? metadata.createdAt
                                : new Date(allocation.unassignedAt).toISOString(),
                            ...(allocation.failedAttempts ? { failed_attempts: allocation.failedAttempts } : {}),
                            ...(allocation.failedNodeIds?.length ? { failed_nodes: allocation.failedNodeIds } : {}),
                            ...(allocation.lastAllocatedNodeId ? { last_node: allocation.lastAllocatedNodeId } : {}),
                            last_allocation_status: allocation.lastAllocationStatus ?? (delayState?.delayed ? "no_attempt" : "no"),
                            ...(allocation.failureDetails !== undefined ? { details: allocation.failureDetails } : delayState?.delayed
                                ? { details: `node_left[${allocation.unassignedFromNodeId ?? "_na_"}]` }
                                : {}),
                            delayed: delayState?.delayed ?? false,
                        },
                    }),
                };
                if (node)
                    routingNodes[node.id]?.push(copy);
                else
                    unassigned.push(copy);
                return copy;
            });
        }
        routingIndices[metadata.name] = { shards };
    }
    if (includes("routing_table"))
        result.routing_table = { indices: routingIndices };
    if (includes("routing_nodes"))
        result.routing_nodes = { nodes: routingNodes, unassigned };
    if (includes("customs"))
        result.customs = {};
    return result;
}

function clusterInfoResponse(context: HttpContext, targetValue: string) {
    const targets = new Set(targetValue.split(",").map((target: string) => target.trim()).filter(Boolean));
    const supportedTargets = new Set(["_all", "http", "ingest", "thread_pool", "script"]);
    const unknownTarget = [...targets].find((target) => !supportedTargets.has(target));
    if (targets.size === 0 || unknownTarget) {
        throw badRequest(`unknown cluster info target [${unknownTarget ?? targetValue}]`);
    }
    const includes = (name: string) => targets.has("_all") || targets.has(name);
    const result: Record<string, unknown> = { cluster_name: context.engine.clusterName };
    if (includes("http")) {
        result.http = {
            current_open: context.httpConnections.currentOpen,
            total_opened: context.httpConnections.totalOpened,
            clients: [],
            routes: {},
        };
    }
    if (includes("ingest")) {
        result.ingest = context.engine.getIngestStatistics();
    }
    if (includes("thread_pool"))
        result.thread_pool = {};
    if (includes("script")) {
        result.script = {
            cache_evictions: 0,
            compilations: 0,
            compilations_history: {},
            compilation_limit_triggered: 0,
            contexts: [],
        };
    }
    return result;
}

function compactNodeRoles(node: ClusterNodeInfo) {
    const roles = new Map([
        ["master", "m"],
        ["data", "d"],
        ["data_content", "s"],
        ["data_hot", "h"],
        ["data_warm", "w"],
        ["data_cold", "c"],
        ["data_frozen", "f"],
        ["search", "s"],
        ["ingest", "i"],
        ["ml", "l"],
        ["remote_cluster_client", "r"],
        ["transform", "t"],
        ["voting_only", "v"],
    ]);
    const compact = node.roles.map((role: string) => roles.get(role)).filter((role) => role !== undefined).sort().join("");
    return compact || "-";
}

const defaultCatNodeColumns = ["ip", "heap.percent", "ram.percent", "cpu", "load_1m", "load_5m", "load_15m", "node.role", "master", "name"];

const catNodeColumnAliases: Record<string, string> = {
    hp: "heap.percent",
    heapPercent: "heap.percent",
    rp: "ram.percent",
    ramPercent: "ram.percent",
    l: "load_1m",
    m: "master",
    n: "name",
    nodeId: "id",
    po: "port",
    r: "node.role",
    role: "node.role",
    v: "version",
};

function catNodeColumns(url: URL) {
    const available = [
        "ip", "heap.percent", "ram.percent", "cpu", "load_1m", "load_5m", "load_15m",
        "node.role", "master", "name", "id", "port", "version", "build", "host", "transport_address",
    ];
    const requested = url.searchParams.get("h");
    if (!requested)
        return defaultCatNodeColumns;
    const columns = requested.split(",").map((raw) => {
        const name = raw.trim();
        const canonical = catNodeColumnAliases[name] ?? name;
        const matches = /[*?]/.test(canonical) ? available.filter((column) => globMatch(canonical, column)) : [canonical];
        if (matches.length === 0 || matches.some((column) => !available.includes(column))) {
            throw badRequest(`unknown column [${name}]`);
        }
        return matches;
    }).flat();
    return [...new Set(columns)];
}

function catNodeRow(node: ClusterNodeInfo, masterNodeId: string|undefined, fullId: boolean) {
    const metrics = node.metrics;
    return {
        ip: node.ip,
        "heap.percent": metrics ? String(metrics.heapPercent) : null,
        "ram.percent": metrics ? String(metrics.ramPercent) : null,
        cpu: metrics ? String(metrics.cpuPercent) : null,
        load_1m: metrics ? metrics.loadAverage[0].toFixed(2) : null,
        load_5m: metrics ? metrics.loadAverage[1].toFixed(2) : null,
        load_15m: metrics ? metrics.loadAverage[2].toFixed(2) : null,
        "node.role": compactNodeRoles(node),
        master: node.id === masterNodeId ? "*" : "-",
        name: node.name,
        id: fullId ? node.id : node.id.slice(0, 7),
        port: String(node.port),
        version: "9.6.0",
        build: "typescript-source",
        host: node.host,
        transport_address: node.transportAddress,
    };
}

function countObjectLeaves(value: unknown): number {
    const object = asObject(value);
    if (!object)
        return value === undefined || value === null ? 0 : 1;
    return Object.values(object).reduce<number>((total, entry) => total + countObjectLeaves(entry), 0);
}

function countMappingFields(value: unknown): number {
    const mappings = asObject(value);
    const properties = asObject(mappings?.properties);
    if (!properties)
        return 0;
    return Object.values(properties).reduce<number>((total, raw) => {
        const field = asObject(raw) ?? {};
        const nested = asObject(field.properties);
        const multiFields = asObject(field.fields);
        return total + (nested ? countMappingFields({ properties: nested }) : 1)
            + (multiFields ? Object.keys(multiFields).length : 0);
    }, 0);
}

function sqlResponseFormat(request: IncomingMessage, url: URL, body: Record<string,unknown>) {
    const accepted = String(request.headers.accept ?? "").toLowerCase();
    const format = String(url.searchParams.get("format") ?? body.format ?? (accepted.includes("text/csv") ? "csv" : accepted.includes("text/tab-separated-values") ? "tsv"
        : accepted.includes("smile") ? "smile" : accepted.includes("cbor") ? "cbor"
            : accepted.includes("yaml") ? "yaml" : "json")).toLowerCase();
    if (!["csv", "json", "tsv", "txt", "yaml", "cbor", "smile"].includes(format)) {
        throw badRequest(`unsupported SQL response format [${format}]`);
    }
    return format;
}

const DEFAULT_SQL_PAGE_TIMEOUT = "45s";

const DEFAULT_SQL_PAGE_TIMEOUT_MILLISECONDS = 45_000;

function sqlDurationMilliseconds(value: unknown, defaultMilliseconds: number) {
    if (value === undefined || value === null)
        return defaultMilliseconds;
    if (String(value) === "-1")
        return Number.MAX_SAFE_INTEGER;
    if (String(value) === "0")
        return 0;
    if (typeof value === "number" && Number.isFinite(value))
        return Math.max(0, value);
    const match = /^(\d+)(ms|s|m|h|d)$/.exec(String(value));
    if (!match)
        throw badRequest(`invalid SQL duration [${String(value)}]`);
    const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2]!]!;
    return Number(match[1]) * unit;
}

async function clearSqlShardScrolls(context: HttpContext, shards: SqlShardCursor[]) {
    const internalToken = context.engine.getSecurityInternalToken();
    const maxResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    await Promise.all(shards.map(async (shard) => {
        if (!shard.scrollId)
            return;
        try {
            if (shard.node.id === context.cluster.localNode.id) {
                context.engine.releaseScroll(shard.scrollId);
            }
            else {
                await requestNodeJson(shard.node, "/_internal/search/shard-scroll/clear", internalToken, 30_000, "POST", { scroll_id: shard.scrollId }, 1024);
            }
        }
        catch { }
    }));
}

async function clearSqlCursor(context: HttpContext, id: string, cursor: SqlCursor | undefined) {
    if (!cursor)
        return;
    if (cursor?.distributed)
        await clearSqlShardScrolls(context, cursor.distributed.shards);
    else
        context.engine.releaseScroll(id);
}

async function pruneSqlAsyncSearches(context: HttpContext, now = Date.now()) {
    for (const [id, search] of context.sqlAsyncSearches) {
        if (search.isRunning)
            continue;
        if (search.expiresAt > now)
            continue;
        context.sqlAsyncSearches.delete(id);
        if (search.cursor) {
            const cursor = context.sqlCursors.get(search.cursor);
            context.sqlCursors.delete(search.cursor);
            await clearSqlCursor(context, search.cursor, cursor);
        }
    }
}

async function pruneSqlCursors(context: HttpContext, now = Date.now()) {
    for (const [id, cursor] of context.sqlCursors) {
        if (cursor.expiresAt === undefined || cursor.expiresAt > now)
            continue;
        context.sqlCursors.delete(id);
        await clearSqlCursor(context, id, cursor);
    }
}

function sqlTextValue(value: unknown) {
    if (value === null || value === undefined)
        return "";
    if (typeof value === "object")
        return JSON.stringify(value);
    return String(value);
}

function sendSqlResult(response: ServerResponse, columns: SqlColumn[], rows: unknown[][], format: string, columnar: boolean, cursor: string | undefined, header = true, asyncState?: Pick<SqlAsyncSearch, "isRunning" | "isPartial"> & {id?: string} | undefined) {
    if (["json", "yaml", "cbor", "smile"].includes(format)) {
        const output = {
            columns: columns.map(({ name, type }) => ({ name, type })),
            rows: columnar ? columns.map((_, position) => rows.map((row) => row[position] ?? null)) : rows,
            ...(cursor ? { cursor } : {}),
            ...(asyncState ? {
                ...(asyncState.id === undefined ? {} : { id: asyncState.id }),
                is_running: asyncState.isRunning,
                is_partial: asyncState.isPartial,
            } : {}),
        };
        if (format === "cbor" || format === "smile")
            sendBinary(response, 200, output, format);
        else
            sendText(response, 200, format === "yaml" ? stringifyYaml(output) : stringifyJsonWithBigInts(output), format === "yaml" ? "application/yaml; charset=utf-8" : "application/json; charset=utf-8");
        return;
    }
    if (cursor)
        response.setHeader("Cursor", cursor);
    if (asyncState) {
        if (asyncState.id !== undefined)
            response.setHeader("Async-ID", asyncState.id);
        response.setHeader("Async-partial", String(asyncState.isPartial));
        response.setHeader("Async-running", String(asyncState.isRunning));
    }
    if (format === "csv" || format === "tsv") {
        const separator = format === "csv" ? "," : "\t";
        const encode = (value: unknown) => {
            const text = sqlTextValue(value);
            return format === "csv" && /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
        };
        const lines = [
            ...(header ? [columns.map((column) => encode(column.name)).join(separator)] : []),
            ...rows.map((row) => row.map(encode).join(separator)),
        ];
        sendText(response, 200, lines.join("\n") + (lines.length ? "\n" : ""), format === "csv" ? "text/csv; charset=utf-8" : "text/tab-separated-values; charset=utf-8");
        return;
    }
    const textRows = [
        ...(header ? [columns.map((column) => column.name)] : []),
        ...rows.map((row) => row.map(sqlTextValue)),
    ];
    const widths = columns.map((column, position) => Math.max(column.name.length, ...rows.map((row) => sqlTextValue(row[position]).length)));
    const border = `+${widths.map((width: number) => "-".repeat(width + 2)).join("+")}+`;
    const lines = [
        border,
        ...(header ? [textRows[0]!.map((cell: string, position) => ` ${cell.padEnd(widths[position]!)} `).join("|")].map((line) => `|${line}|`) : []),
        ...(header ? [border] : []),
        ...rows.map((row) => `|${row.map((cell, position) => ` ${sqlTextValue(cell).padEnd(widths[position]!)} `).join("|")}|`),
        border,
    ];
    sendText(response, 200, lines.join("\n") + "\n");
}

const SQL_METADATA_FUNCTIONS = [
    ...["AVG", "COUNT", "KURTOSIS", "MAD", "MAX", "MIN", "PERCENTILE", "PERCENTILE_RANK", "SKEWNESS", "STDDEV_POP", "STDDEV_SAMP", "SUM", "SUM_OF_SQUARES", "VAR_POP", "VAR_SAMP"]
        .map((name) => ({ name, type: "AGGREGATE" })),
    ...["CASE", "COALESCE", "GREATEST", "IFNULL", "IIF", "ISNULL", "LEAST", "NULLIF", "NVL"]
        .map((name) => ({ name, type: "CONDITIONAL" })),
    ...[
        "ABS", "ACOS", "ASCII", "ASIN", "ATAN", "ATAN2", "BIT_LENGTH", "CBRT", "CEIL", "CEILING", "CHAR",
        "CHAR_LENGTH", "CONCAT", "COS", "COSH", "COT", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
        "CURDATE", "CURTIME", "DATE_ADD", "DATE_DIFF", "DATE_FORMAT", "DATE_PART", "DATE_PARSE", "DATE_TRUNC",
        "DATEADD", "DATEDIFF", "DATETIME_FORMAT", "DATETIME_PARSE", "DATETRUNC", "DATEPART", "DAY", "DAY_NAME",
        "DAY_OF_MONTH", "DAY_OF_WEEK", "DAY_OF_YEAR", "DAYNAME", "DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "DEGREES",
        "DOM", "DOW", "DOY", "E", "EXP", "EXPM1", "FLOOR", "HOUR", "HOUR_OF_DAY", "IDOW",
        "INSERT", "ISO_DAY_OF_WEEK", "ISO_WEEK_OF_YEAR", "ISODAYOFWEEK", "ISODOW", "ISOWEEK", "ISOWEEKOFYEAR",
        "IWOY", "IW", "LCASE", "LEFT", "LENGTH", "LOCATE", "LOG", "LOG10", "LOWER", "LTRIM", "MINUTE",
        "MINUTE_OF_DAY", "MINUTE_OF_HOUR", "MOD", "MONTH", "MONTH_NAME", "MONTH_OF_YEAR", "MONTHNAME", "NOW",
        "NVL", "OCTET_LENGTH", "PI", "POSITION", "POWER", "QUARTER", "RADIANS", "RAND", "RANDOM", "REPEAT",
        "REPLACE", "RIGHT", "ROUND", "RTRIM", "SECOND", "SECOND_OF_MINUTE", "SIGN", "SIGNUM", "SIN", "SINH",
        "SPACE", "SQRT", "STARTS_WITH", "SUBSTR", "SUBSTRING", "TAN", "TIME_PARSE", "TIMESTAMP_ADD", "TIMESTAMP_DIFF",
        "TIMESTAMPADD", "TIMESTAMPDIFF", "TODAY", "TRIM", "TRUNC", "TRUNCATE", "UCASE", "UPPER", "WEEK",
        "WEEKDAY", "WEEK_OF_YEAR", "YEAR",
    ].map((name) => ({ name, type: "SCALAR" })),
].filter((entry, position, entries) => entries.findIndex((candidate) => candidate.name === entry.name) === position);

function sqlMetadataColumns(names: string[]): SqlColumn[] {
    return names.map((name) => ({
        name,
        type: "keyword",
        projection: { kind: "field", name, field: name },
    }));
}

function sqlMetadataSetting(settings: Record<string, unknown>, name: string) {
    if (settings[`index.${name}`] !== undefined)
        return settings[`index.${name}`];
    const nested = asObject(settings.index);
    return nested?.[name];
}

function sqlMetadataSettingEnabled(settings: Record<string,unknown>, name: string) {
    const value = sqlMetadataSetting(settings, name);
    return value === true || value === "true";
}

function sqlMetadataSelectors(query: SqlMetadataQuery) {
    return query.kind !== "show_tables" && query.kind !== "show_columns" || query.table === undefined
        ? ["*"]
        : query.table.split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
}

function sqlMetadataTableNameMatches(query: SqlMetadataQuery, name: string) {
    if (query.kind !== "show_tables" && query.kind !== "show_columns")
        return false;
    if (query.tableLike !== undefined)
        return sqlLikeExpression(query.tableLike).test(name);
    let selected = false;
    for (const expression of sqlMetadataSelectors(query)) {
        const excluded = expression.startsWith("-");
        const pattern = excluded ? expression.slice(1) : expression;
        if (wildcardMatch(pattern === "_all" ? "*" : pattern, name))
            selected = !excluded;
    }
    return selected;
}

function sqlMetadataCatalogs(context: HttpContext, query: SqlMetadataQuery) {
    const local = context.engine.clusterName;
    const catalogs = [local, ...context.remoteClusters.remoteClusterAliases()];
    if (query.kind !== "show_tables" && query.kind !== "show_columns")
        return [local];
    if (query.catalogLike !== undefined) {
        const pattern = sqlLikeExpression(query.catalogLike);
        return catalogs.filter((catalog) => pattern.test(catalog));
    }
    if (query.catalog === undefined)
        return [local];
    const pattern = query.catalog;
        return catalogs.filter((catalog) => wildcardMatch(pattern, catalog));
}

function sqlLocalMetadataTables(context: HttpContext, query: SqlMetadataQuery, principal: HttpPrincipal | undefined) {
    const selectors = query.kind === "show_tables" || query.kind === "show_columns"
        ? query.tableLike === undefined ? sqlMetadataSelectors(query) : ["*"]
        : ["*"];
    const resolved = resolveLocalIndices(context.engine, selectors, {
        allowNoIndices: true,
        ignoreUnavailable: true,
        expandOpen: true,
        expandClosed: false,
        expandHidden: false,
        preserveAliases: true,
        preserveDataStreams: true,
    });
    const indices = new Map(context.engine.listIndices().map((metadata) => [metadata.name, metadata]));
    const streams = new Map(context.engine.getDataStreams().map((stream) => [stream.name, stream]));
    const backingIndices = new Set([...streams.values()].flatMap((stream) => stream.indices));
    const canView = (name: string) => !context.securityEnabled || !principal || principal.authenticationType === "internal"
        || principalHasIndexPrivilege(principal, name, "view_index_metadata");
    const requested = (name: string) => sqlMetadataTableNameMatches(query, name);
    const explicitlySelectsHidden = (name: string) => (query.kind === "show_tables" || query.kind === "show_columns")
        && query.tableLike === undefined
        && sqlMetadataSelectors(query).some((expression: string) => !expression.startsWith("-")
            && (expression === name || expression.startsWith(".") && wildcardMatch(expression, name)));
    const tables = [];
    for (const resolvedIndex of resolved.indices) {
        const metadata = indices.get(resolvedIndex.name);
        if (!metadata || !requested(metadata.name) || !canView(metadata.name))
            continue;
        if (sqlMetadataSettingEnabled(metadata.settings, "hidden") && !explicitlySelectsHidden(metadata.name))
            continue;
        if (backingIndices.has(metadata.name) && !explicitlySelectsHidden(metadata.name))
            continue;
        if (!queryIsIncludeFrozen(query) && sqlMetadataSettingEnabled(metadata.settings, "frozen"))
            continue;
        tables.push({ catalog: context.engine.clusterName, name: metadata.name, type: "TABLE", kind: "INDEX", localSelector: metadata.name });
    }
    for (const alias of resolved.aliases) {
        if (!requested(alias.name) || !canView(alias.name))
            continue;
        const sources = alias.indices.flatMap((name) => {
            const metadata = indices.get(name);
            return metadata && (queryIsIncludeFrozen(query) || !sqlMetadataSettingEnabled(metadata.settings, "frozen")) ? [metadata] : [];
        });
        if (sources.length === 0)
            continue;
        tables.push({ catalog: context.engine.clusterName, name: alias.name, type: "VIEW", kind: "ALIAS", localSelector: alias.name });
    }
    for (const resolvedStream of resolved.data_streams) {
        if (!requested(resolvedStream.name) || !canView(resolvedStream.name))
            continue;
        const stream = streams.get(resolvedStream.name);
        if (!stream || stream.indices.length === 0)
            continue;
        if (!queryIsIncludeFrozen(query) && stream.indices.every((name) => {
            const metadata = indices.get(name);
            return metadata === undefined || sqlMetadataSettingEnabled(metadata.settings, "frozen");
        }))
            continue;
        tables.push({ catalog: context.engine.clusterName, name: stream.name, type: "TABLE", kind: "DATA_STREAM", localSelector: stream.name });
    }
    return tables.sort((left, right) => left.name.localeCompare(right.name) || left.kind.localeCompare(right.kind));
}

function queryIsIncludeFrozen(query: SqlMetadataQuery) {
    return query.kind === "show_tables" || query.kind === "show_columns" ? query.includeFrozen : false;
}

function sqlRemoteMetadataVisible(context: HttpContext, principal: HttpPrincipal | undefined, cluster: string, name: string) {
    return !context.securityEnabled || !principal || principal.authenticationType === "internal"
        || principalHasIndexPrivilege(principal, `${cluster}:${name}`, "view_index_metadata");
}

async function sqlRemoteMetadataTables(context: HttpContext, cluster: string, query: SqlMetadataQuery, principal: HttpPrincipal | undefined) {
    const clusterState = await context.remoteClusters.resolveCluster(cluster, undefined, 30_000);
    if (clusterState.connected !== true) {
        if (clusterState.skip_unavailable === true)
            return [];
        const reason = typeof clusterState.error === "string" ? clusterState.error : `remote cluster [${cluster}] is not connected`;
        throw new ApiError(502, "remote_cluster_not_connected_exception", reason);
    }
    const metadata = await context.remoteClusters.readIndexMetadataMatches(cluster, ["*"]);
    const tables = [];
    for (const index of metadata) {
        const hiddenIndex = sqlMetadataSettingEnabled(index.settings, "hidden");
        const frozenIndex = sqlMetadataSettingEnabled(index.settings, "frozen");
        const selectorIsExplicit = query.kind === "show_tables" || query.kind === "show_columns"
            ? query.tableLike === undefined && sqlMetadataSelectors(query).some((pattern: string) => !pattern.startsWith("-")
                && (pattern === index.name || pattern.startsWith(".") && wildcardMatch(pattern, index.name)))
            : false;
        if (index.state === "open" && (!frozenIndex || queryIsIncludeFrozen(query))
            && (!hiddenIndex || selectorIsExplicit)
            && sqlMetadataTableNameMatches(query, index.name)
            && sqlRemoteMetadataVisible(context, principal, cluster, index.name)) {
            tables.push({
                catalog: cluster,
                name: index.name,
                type: "TABLE",
                kind: "INDEX",
                remoteSources: [{ cluster, metadata: index }],
            });
        }
        for (const [alias, rawOptions] of Object.entries(index.aliases)) {
            const aliasOptions = asObject(rawOptions);
            const hiddenAlias = aliasOptions?.is_hidden === true || aliasOptions?.is_hidden === "true";
            const aliasIsExplicit = query.kind === "show_tables" || query.kind === "show_columns"
                ? query.tableLike === undefined && sqlMetadataSelectors(query).some((pattern: string) => !pattern.startsWith("-")
                    && (pattern === alias || pattern.startsWith(".") && wildcardMatch(pattern, alias)))
                : false;
            if (index.state !== "open" || frozenIndex && !queryIsIncludeFrozen(query)
                || hiddenAlias && !aliasIsExplicit
                || !sqlMetadataTableNameMatches(query, alias)
                || !sqlRemoteMetadataVisible(context, principal, cluster, alias))
                continue;
            tables.push({
                catalog: cluster,
                name: alias,
                type: "VIEW",
                kind: "ALIAS",
                remoteSources: [{ cluster, metadata: index }],
            });
        }
    }
    return tables.sort((left, right) => left.name.localeCompare(right.name) || left.kind.localeCompare(right.kind));
}

function sqlDisplayType(mappingType: string) {
    const type = mappingType === "date" || mappingType === "date_nanos" ? "datetime"
        : ["constant_keyword", "wildcard"].includes(mappingType) ? "keyword"
            : mappingType;
    const displayTypes: Record<string, string> = {
        boolean: "BOOLEAN",
        byte: "TINYINT",
        short: "SMALLINT",
        integer: "INTEGER",
        long: "BIGINT",
        unsigned_long: "BIGINT",
        double: "DOUBLE",
        scaled_float: "DOUBLE",
        float: "REAL",
        half_float: "FLOAT",
        keyword: "VARCHAR",
        text: "VARCHAR",
        match_only_text: "VARCHAR",
        ip: "VARCHAR",
        version: "VARCHAR",
        binary: "VARBINARY",
        datetime: "TIMESTAMP",
        object: "STRUCT",
        nested: "STRUCT",
        geo_point: "GEO_POINT",
        geo_shape: "GEO_SHAPE",
        shape: "SHAPE",
    };
    return displayTypes[type] ?? "OTHER";
}

function sqlMetadataMappingType(mappingType: string) {
    if (mappingType === "date" || mappingType === "date_nanos")
        return "datetime";
    if (["constant_keyword", "wildcard"].includes(mappingType))
        return "keyword";
    const supported = new Set([
        "boolean", "byte", "short", "integer", "long", "unsigned_long", "double", "scaled_float", "float", "half_float",
        "keyword", "text", "match_only_text", "ip", "version", "binary", "object", "nested", "geo_point", "geo_shape", "shape",
    ]);
    return supported.has(mappingType) ? mappingType : "unsupported";
}

function sqlMetadataFieldRows(mappings: Record<string,unknown>) {
    const fields = mappingFieldEntries(mappings);
    return fields.map(({ name, mapping }) => {
        const mappingType = String(mapping.type ?? (mapping.properties !== undefined ? "object" : "keyword"));
        return [name, sqlDisplayType(mappingType), sqlMetadataMappingType(mappingType)] as const;
    });
}

function sqlRemoteProjectedMappings(context: HttpContext, principal: HttpPrincipal | undefined, cluster: string, selector: string, metadata: IndexMetadata) {
    if (!context.securityEnabled || !principal || principal.authenticationType === "internal")
        return metadata.mappings;
    const name = `${cluster}:${metadata.name}`;
    const aliases = Object.fromEntries(Object.entries(metadata.aliases).map(([alias, options]) => [`${cluster}:${alias}`, options]));
    const index = { ...metadata, name, aliases };
    const policies = authorizeResolvedIndexRead(context, principal, `${cluster}:${selector}`, [index], "view_index_metadata");
    return projectMappings(metadata.mappings, policies.get(name));
}

async function sqlMetadataResult(context: HttpContext, query: SqlMetadataQuery, principal: HttpPrincipal | undefined) {
    if (query.kind === "show_catalogs") {
        const catalogs = [
            { name: context.engine.clusterName, type: "local" },
            ...context.remoteClusters.remoteClusterAliases().map((name) => ({ name, type: "remote" })),
        ].sort((left, right) => left.name.localeCompare(right.name));
        return { columns: sqlMetadataColumns(["name", "type"]), rows: catalogs.map(({ name, type }) => [name, type]) };
    }
    if (query.kind === "show_functions") {
        const pattern = query.like === undefined ? undefined : sqlLikeExpression(query.like);
        const functions = SQL_METADATA_FUNCTIONS.filter((entry) => !pattern || pattern.test(entry.name));
        return { columns: sqlMetadataColumns(["name", "type"]), rows: functions.map(({ name, type }) => [name, type]) };
    }
    const catalogs = sqlMetadataCatalogs(context, query);
    const tables = [];
    for (const catalog of catalogs) {
        if (catalog === context.engine.clusterName)
            tables.push(...sqlLocalMetadataTables(context, query, principal));
        else
            tables.push(...await sqlRemoteMetadataTables(context, catalog, query, principal));
    }
    if (query.kind === "show_tables") {
        return {
            columns: sqlMetadataColumns(["catalog", "name", "type", "kind"]),
            rows: tables.sort((left, right) => left.catalog.localeCompare(right.catalog) || left.name.localeCompare(right.name))
                .map(({ catalog, name, type, kind }) => [catalog, name, type, kind]),
        };
    }
    if (tables.length === 0 && query.tableLike === undefined && query.table !== undefined
        && !query.table.includes("*") && !query.table.includes("?") && !query.table.includes(",")) {
        throw notFound("index_not_found_exception", `no such table [${query.table}]`);
    }
    const fields = new Map<string, { type: string; mapping: string }>();
    for (const table of tables) {
        if ("localSelector" in table && table.localSelector !== undefined) {
            for (const raw of Object.values(context.engine.getMappings(table.localSelector))) {
                const mappings = asObject(asObject(raw)?.mappings) ?? {};
                for (const [name, type, mapping] of sqlMetadataFieldRows(mappings)) {
                    const existing = fields.get(name);
                    if (!existing)
                        fields.set(name, { type, mapping });
                    else if (existing.type !== type || existing.mapping !== mapping)
                        fields.set(name, { type: "OTHER", mapping: "unsupported" });
                }
            }
        }
        for (const source of ("remoteSources" in table ? table.remoteSources : [])) {
            const mappings = sqlRemoteProjectedMappings(context, principal, source.cluster, table.name, source.metadata);
            for (const [name, type, mapping] of sqlMetadataFieldRows(mappings)) {
                const existing = fields.get(name);
                if (!existing)
                    fields.set(name, { type, mapping });
                else if (existing.type !== type || existing.mapping !== mapping)
                    fields.set(name, { type: "OTHER", mapping: "unsupported" });
            }
        }
    }
    const entries = [...fields].sort(([left], [right]) => left.localeCompare(right));
    return {
        columns: sqlMetadataColumns(["column", "type", "mapping"]),
        rows: entries.map(([name, value]) => [name, value.type, value.mapping]),
    };
}

function sqlAsyncStatus(search: SqlAsyncSearch) {
    const result: Record<string, unknown> = {
        id: search.id,
        is_running: search.isRunning,
        is_partial: search.isPartial,
        start_time_in_millis: search.startTime,
        expiration_time_in_millis: search.expiresAt,
    };
    if (search.completionTime !== undefined)
        result.completion_time_in_millis = search.completionTime;
    if (!search.isRunning)
        result.completion_status = search.errorStatusCode ?? 200;
    if (search.error)
        result.error = search.error;
    return result;
}

function assertSqlSearchAccess(context: HttpContext, principal: HttpPrincipal | undefined, ownerUsername: string|undefined, allowCancelTask = false) {
    if (!context.securityEnabled || principal?.authenticationType === "internal")
        return;
    if (ownerUsername !== undefined && principal && principalIdentity(principal) === ownerUsername)
        return;
    if (allowCancelTask && principal && principalHasClusterPrivilege(principal, "cancel_task"))
        return;
    throw securityException("user is not authorized to access this saved search", 403);
}

function assertEqlSearchAccess(context: HttpContext, principal: HttpPrincipal | undefined, ownerUsername: string|undefined, id: string, allowCancelTask = false) {
    if (!context.securityEnabled || principal?.authenticationType === "internal")
        return;
    if (ownerUsername !== undefined && principal && principalIdentity(principal) === ownerUsername)
        return;
    if (allowCancelTask && principal && principalHasClusterPrivilege(principal, "cancel_task"))
        return;
    throw notFound("resource_not_found_exception", `EQL search [${id}] not found`);
}

async function waitForSqlAsyncSearch(search: SqlAsyncSearch, timeoutMilliseconds: number|undefined) {
    if (!search.isRunning || timeoutMilliseconds === undefined || timeoutMilliseconds <= 0)
        return;
    if (timeoutMilliseconds >= Number.MAX_SAFE_INTEGER) {
        await search.completion;
        return;
    }
    let timeout;
    try {
        await Promise.race([
            search.completion,
            new Promise((resolve) => { timeout = setTimeout(resolve, timeoutMilliseconds); }),
        ]);
    }
    finally {
        if (timeout)
            clearTimeout(timeout);
    }
}

async function openSqlDistributedCursor(context: HttpContext, patterns: string|undefined, request: SearchRequest, pageTimeout: string, offset: number, allowPartial: boolean) {
    const indices = context.engine.resolveAuthorizedIndices(patterns);
    if (context.engine.hasRestrictedIndexReads(patterns))
        return undefined;
    if (indices.length === 0)
        return undefined;
    for (const metadata of indices)
        context.engine.assertIndexMetadataReadable(metadata.name);
    await reconcileLocalShardCopiesForRequest(context);
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
    const targets = indices.flatMap((metadata) => {
        const shards = request.routing === undefined
            ? Array.from({ length: primaryShardCount(metadata) }, (_, shard) => shard)
            : [...new Set(request.routing.split(",").flatMap((routing: string|undefined) => shardsForRouting(metadata, routing)))].sort((left, right) => left - right);
        const allocations = allocationPlan.get(metadata.name);
        return shards.map((shard) => ({ index: metadata.name, shard, copies: allocations?.get(shard) ?? [] }));
    });
    const shardRequest = {
        ...request,
        from: 0,
        size: Math.max(1, Number(request.size ?? 10)),
        scroll: String(pageTimeout ?? DEFAULT_SQL_PAGE_TIMEOUT),
        track_total_hits: true,
        allow_partial_search_results: allowPartial,
    };
    const localNodeId = context.cluster.localNode.id;
    const internalToken = context.engine.getSecurityInternalToken();
    const maxResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    const outcomes = new Array<Awaited<ReturnType<typeof runTarget>>>(targets.length);
    const fatalErrors: unknown[] = [];
    let nextTarget = 0;
    const runTarget = async (target: ShardSearchTarget): Promise<SqlShardCursor | {failure: true}> => {
        const copies = target.copies
            .filter(isStartedShardCopy)
            .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
        for (const copy of copies) {
            const node = copy.node;
            try {
                const result = node.id === localNodeId
                    ? await context.engine.searchShard(target.index, target.shard, shardRequest)
                    : await requestNodeJson<SearchResult>(node, `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`, internalToken, 30_000, "POST", { request: shardRequest }, maxResponseBytes);
                const total = Number(result.hits?.total?.value);
                if (!Array.isArray(result.hits?.hits) || !Number.isSafeInteger(total) || total < 0) {
                    throw new ApiError(503, "search_phase_execution_exception", "shard search returned an invalid hit page");
                }
                if (result.hits.hits.length < total && !result._scroll_id) {
                    throw new ApiError(503, "search_context_missing_exception", "shard search did not return a scroll context");
                }
                return {
                    index: target.index,
                    shard: target.shard,
                    node,
                    primary: copy.primary,
                    ...(result._scroll_id === undefined ? {} : { scrollId: result._scroll_id }),
                    total,
                    fetched: result.hits.hits.length,
                    hits: [...result.hits.hits],
                    position: 0,
                    active: result._scroll_id !== undefined && result.hits.hits.length < total,
                };
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode < 500)
                    throw error;
                if (error instanceof NodeRequestError && error.statusCode < 500)
                    throw apiErrorFromNodeRequest(error);
            }
        }
        return { failure: true };
    };
    const worker = async () => {
        while (true) {
            const position = nextTarget++;
            if (position >= targets.length)
                return;
            try {
                outcomes[position] = await runTarget(targets[position]!);
            }
            catch (error) {
                fatalErrors.push(error);
            }
        }
    };
    await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));
    const shards = outcomes.filter((outcome): outcome is SqlShardCursor => !("failure" in outcome));
    const failedShards = outcomes.filter((outcome) => outcome !== undefined && "failure" in outcome).length;
    if (fatalErrors.length > 0 || failedShards > 0 && (!allowPartial || shards.length === 0)) {
        await clearSqlShardScrolls(context, shards);
        if (fatalErrors.length > 0)
            throw fatalErrors[0];
        throw new ApiError(503, "search_phase_execution_exception", shards.length === 0
            ? "all shards failed"
            : "one or more shards failed and partial search results are disabled");
    }
    return {
        shards,
        offsetRemaining: offset,
        totalHits: shards.reduce((sum, shard) => sum + shard.total, 0),
        totalShards: targets.length,
        failedShards,
        allowPartial,
        pageTimeout,
        sort: request.sort,
    };
}

async function fetchSqlShardScrollPage(context: HttpContext, cursor: SqlDistributedCursor, shard: SqlShardCursor) {
    if (!shard.active || !shard.scrollId)
        return;
    const maxResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    try {
        const page = shard.node.id === context.cluster.localNode.id
            ? context.engine.scroll(shard.scrollId, cursor.pageTimeout)
            : await requestNodeJson<SearchResult>(shard.node, "/_internal/search/shard-scroll", context.engine.getSecurityInternalToken(), 30_000, "POST", { scroll_id: shard.scrollId, keep_alive: cursor.pageTimeout }, maxResponseBytes);
        if (!Array.isArray(page.hits?.hits))
            throw new ApiError(503, "search_phase_execution_exception", "shard scroll returned an invalid hit page");
        if (typeof page._scroll_id === "string")
            shard.scrollId = page._scroll_id;
        shard.hits = [...page.hits.hits];
        shard.position = 0;
        shard.fetched += shard.hits.length;
        shard.active = shard.hits.length > 0 && shard.fetched < shard.total;
    }
    catch (error) {
        if (!cursor.allowPartial) {
            throw new ApiError(503, "search_phase_execution_exception", error instanceof Error ? error.message : String(error));
        }
        cursor.failedShards += 1;
        shard.active = false;
        shard.hits = [];
        shard.position = 0;
    }
}

async function nextSqlDistributedHit(context: HttpContext, cursor: SqlDistributedCursor) {
    const refill = cursor.shards.filter((shard) => shard.active && shard.position >= shard.hits.length);
    await Promise.all(refill.map((shard) => fetchSqlShardScrollPage(context, cursor, shard)));
    let selected;
    for (const shard of cursor.shards) {
        if (shard.position >= shard.hits.length)
            continue;
        if (!selected) {
            selected = shard;
            continue;
        }
        const candidate = shard.hits[shard.position]!;
        const current = selected.hits[selected.position]!;
        const comparison = compareSearchSortValues(candidate.sort ?? [], current.sort ?? [], cursor.sort)
            || shard.index.localeCompare(selected.index)
            || shard.shard - selected.shard
            || candidate._id.localeCompare(current._id);
        if (comparison < 0)
            selected = shard;
    }
    if (!selected)
        return undefined;
    return selected.hits[selected.position++];
}

function sqlDistributedPageResult(cursor: SqlDistributedCursor, hits: SearchHit[]): SearchResult {
    const scores = hits.flatMap((hit) => typeof hit._score === "number" ? [hit._score] : []);
    return {
        took: 0,
        timed_out: false,
        _shards: {
            total: cursor.totalShards,
            successful: cursor.totalShards - cursor.failedShards,
            skipped: 0,
            failed: cursor.failedShards,
        },
        hits: {
            total: { value: cursor.totalHits, relation: cursor.failedShards > 0 ? "gte" : "eq" },
            max_score: scores.length > 0 ? Math.max(...scores) : null,
            hits,
        },
    };
}

async function readSqlDistributedPage(context: HttpContext, cursorContext: SqlCursor) {
    const distributed = cursorContext.distributed;
    if (!distributed) throw new Error("SQL cursor has no distributed state");
    const hits = [];
    try {
        while (hits.length < cursorContext.fetchSize
            && cursorContext.rowsReturned + hits.length < cursorContext.maxRows) {
            const hit = await nextSqlDistributedHit(context, distributed);
            if (!hit)
                break;
            if (distributed.offsetRemaining > 0) {
                distributed.offsetRemaining -= 1;
                continue;
            }
            hits.push(hit);
        }
        const rows = sqlRowsFromResult(sqlDistributedPageResult(distributed, hits), cursorContext.plan, cursorContext.columns, cursorContext.fieldMultiValueLeniency, cursorContext.evaluationContext);
        cursorContext.rowsReturned += rows.length;
        const hasMore = distributed.shards.some((shard) => shard.position < shard.hits.length || shard.active);
        const finished = cursorContext.rowsReturned >= cursorContext.maxRows || !hasMore;
        if (finished)
            await clearSqlShardScrolls(context, distributed.shards);
        return { rows, finished, isPartial: distributed.failedShards > 0 };
    }
    catch (error) {
        await clearSqlShardScrolls(context, distributed.shards);
        throw error;
    }
}

async function collectSqlDistributedHits(context: HttpContext, cursor: SqlDistributedCursor) {
    const hits = [];
    try {
        while (true) {
            const hit = await nextSqlDistributedHit(context, cursor);
            if (!hit)
                return hits;
            hits.push(hit);
        }
    }
    finally {
        await clearSqlShardScrolls(context, cursor.shards);
    }
}

function sqlColumnsAndRequest(engine: ElasticsearchEngine, body: Record<string,unknown>, queryString: string, fetchSize: number|undefined) {
    const parameters = body.params ?? [];
    if (!Array.isArray(parameters))
        throw badRequest("SQL [params] must be an array");
    const plan = parseSqlQuery(queryString, parameters);
    const columns = resolveSqlColumns(engine, plan);
    const request = compileSqlQuery(plan, fetchSize);
    const fields = sqlSearchFields(columns, plan.dateFields);
    if (fields.length > 0)
        request.fields = fields;
    if (body.filter !== undefined) {
        const filter = asObject(body.filter);
        if (!filter)
            throw badRequest("SQL [filter] must be a query object");
        request.query = { bool: { filter: [request.query, filter] } };
    }
    if (body.runtime_mappings !== undefined) {
        const runtimeMappings = asObject(body.runtime_mappings);
        if (!runtimeMappings)
            throw badRequest("SQL [runtime_mappings] must be an object");
        request.runtime_mappings = runtimeMappings;
    }
    return { plan, columns, request };
}

async function handleSqlQuery(context: HttpContext, request: IncomingMessage, response: ServerResponse, url: URL, principal: HttpPrincipal | undefined) {
    const queryNow = Date.now();
    await pruneSqlAsyncSearches(context);
    await pruneSqlCursors(context);
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const pageTimeoutValue = body.page_timeout ?? DEFAULT_SQL_PAGE_TIMEOUT;
    const pageTimeout = String(pageTimeoutValue);
    const pageTimeoutMilliseconds = sqlDurationMilliseconds(pageTimeoutValue, DEFAULT_SQL_PAGE_TIMEOUT_MILLISECONDS);
    const format = sqlResponseFormat(request, url, body);
    const columnar = body.columnar ?? false;
    if (typeof columnar !== "boolean")
        throw badRequest("SQL [columnar] must be a boolean");
    if (columnar && !["json", "yaml", "cbor", "smile"].includes(format))
        throw badRequest("SQL columnar results require JSON, YAML, CBOR, or SMILE format");
    const header = url.searchParams.get("header") !== "false";
    const cursorId = body.cursor;
    if (cursorId !== undefined) {
        if (typeof cursorId !== "string" || cursorId.length === 0)
            throw badRequest("SQL [cursor] must be a non-empty string");
        const cursorContext = context.sqlCursors.get(cursorId);
        if (!cursorContext) {
            context.engine.clearScroll(cursorId);
            throw notFound("search_context_missing_exception", `No SQL cursor found for id [${cursorId}]`);
        }
        assertSqlSearchAccess(context, principal, cursorContext.ownerUsername);
        if (cursorContext.remainingRows) {
            const rows = cursorContext.remainingRows.splice(0, cursorContext.fetchSize);
            cursorContext.rowsReturned += rows.length;
            cursorContext.expiresAt = Date.now() + pageTimeoutMilliseconds;
            const finished = cursorContext.remainingRows.length === 0;
            if (finished) {
                context.sqlCursors.delete(cursorId);
                context.engine.clearScroll(cursorId);
            }
            sendSqlResult(response, cursorContext.columns, rows, format, columnar, finished ? undefined : cursorId, header);
            return;
        }
        if (cursorContext.distributed) {
            cursorContext.distributed.pageTimeout = pageTimeout;
            cursorContext.expiresAt = Date.now() + pageTimeoutMilliseconds;
            let page;
            try {
                page = await readSqlDistributedPage(context, cursorContext);
            }
            catch (error) {
                context.sqlCursors.delete(cursorId);
                throw error;
            }
            if (page.finished)
                context.sqlCursors.delete(cursorId);
            sendSqlResult(response, cursorContext.columns, page.rows, format, columnar, page.finished ? undefined : cursorId, header);
            return;
        }
        cursorContext.expiresAt = Date.now() + pageTimeoutMilliseconds;
        const rawPage = context.engine.scroll(cursorId, pageTimeout);
        const remaining = cursorContext.maxRows - cursorContext.rowsReturned;
        const hits = rawPage.hits.hits.slice(0, Math.max(0, remaining));
        const page = { ...rawPage, hits: { ...rawPage.hits, hits } };
        const rows = sqlRowsFromResult(page, cursorContext.plan, cursorContext.columns, cursorContext.fieldMultiValueLeniency, cursorContext.evaluationContext);
        cursorContext.rowsReturned += rows.length;
        const finished = rows.length === 0
            || rawPage.hits.hits.length < cursorContext.fetchSize
            || cursorContext.rowsReturned >= cursorContext.maxRows
            || cursorContext.plan.offset + cursorContext.rowsReturned >= rawPage.hits.total.value;
        if (finished) {
            context.sqlCursors.delete(cursorId);
            context.engine.clearScroll(cursorId);
        }
        sendSqlResult(response, cursorContext.columns, rows, format, columnar, finished ? undefined : cursorId, header);
        return;
    }
    const queryString = body.query ?? url.searchParams.get("query");
    if (typeof queryString !== "string" || queryString.length === 0)
        throw badRequest("SQL request requires a [query]");
    const metadataQuery = parseSqlMetadataQuery(queryString);
    if (metadataQuery) {
        const result = await sqlMetadataResult(context, metadataQuery, principal);
        sendSqlResult(response, result.columns, result.rows, format, columnar, undefined, header);
        return;
    }
    const evaluationContext = {
        queryNow,
        timeZone: validateSqlTimeZone(body.time_zone ?? body.timezone ?? url.searchParams.get("time_zone") ?? url.searchParams.get("timezone")),
    };
    const fetchSize = body.fetch_size === undefined ? 1_000 : Number(body.fetch_size);
    if (!Number.isSafeInteger(fetchSize) || fetchSize < 1 || fetchSize > 10_000) {
        throw badRequest("SQL [fetch_size] must be an integer between 1 and 10000");
    }
    const { plan, columns, request: searchBody } = sqlColumnsAndRequest(context.engine, body, queryString, fetchSize);
    const fieldMultiValueLeniency = body.field_multi_value_leniency ?? false;
    if (typeof fieldMultiValueLeniency !== "boolean")
        throw badRequest("SQL [field_multi_value_leniency] must be a boolean");
    const allowPartial = body.allow_partial_search_results ?? false;
    if (typeof allowPartial !== "boolean")
        throw badRequest("SQL [allow_partial_search_results] must be a boolean");
    searchBody.allow_partial_search_results = allowPartial;
    const keepOnCompletion = body.keep_on_completion ?? false;
    if (typeof keepOnCompletion !== "boolean")
        throw badRequest("SQL [keep_on_completion] must be a boolean");
    const waitValue = body.wait_for_completion_timeout ?? url.searchParams.get("wait_for_completion_timeout") ?? undefined;
    const waitMilliseconds = waitValue === undefined ? undefined : sqlDurationMilliseconds(waitValue, 0);
    const isAggregate = plan.groupBy.length > 0 || plan.distinct || sqlPlanAggregates(plan).length > 0;
    const computedSort = !isAggregate && sqlHasComputedSort(plan, columns);
    if (!isAggregate)
        searchBody.scroll = pageTimeout;
    if (computedSort) {
        searchBody.from = 0;
        searchBody.size = fetchSize;
    }
    const executeSearch = async () => {
        if (isAggregate) {
            const result = await executeSearchWithShardFallback(context, plan.index, searchBody);
            return {
                rows: sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency, evaluationContext),
                isPartial: result._shards.failed > 0,
            };
        }
        if (plan.limit === 0)
            return { rows: [], isPartial: false };
        const distributed = await openSqlDistributedCursor(context, plan.index, searchBody, pageTimeout, plan.offset, allowPartial);
        if (distributed) {
            if (computedSort) {
                const hits = await collectSqlDistributedHits(context, distributed);
                const result = sqlDistributedPageResult(distributed, hits);
                const allRows = sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency, evaluationContext);
                const rows = allRows.slice(0, fetchSize);
                const remainingRows = allRows.slice(fetchSize);
                let cursor;
                if (remainingRows.length > 0) {
                    cursor = randomUUID();
                    context.sqlCursors.set(cursor, {
                        columns,
                        plan,
                        ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
                        fetchSize,
                        rowsReturned: rows.length,
                        maxRows: allRows.length,
                        fieldMultiValueLeniency,
                        evaluationContext,
                        remainingRows,
                        expiresAt: Date.now() + pageTimeoutMilliseconds,
                    });
                }
                return { rows, ...(cursor ? { cursor } : {}), isPartial: distributed.failedShards > 0 };
            }
            const cursorContext = {
                columns,
                plan,
                ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
                fetchSize,
                rowsReturned: 0,
                maxRows: plan.limit ?? Number.POSITIVE_INFINITY,
                fieldMultiValueLeniency,
                evaluationContext,
                distributed,
                expiresAt: Date.now() + pageTimeoutMilliseconds,
            };
            const page = await readSqlDistributedPage(context, cursorContext);
            let cursor;
            if (!page.finished) {
                cursor = randomUUID();
                context.sqlCursors.set(cursor, cursorContext);
            }
            return { rows: page.rows, ...(cursor ? { cursor } : {}), isPartial: distributed.failedShards > 0 };
        }
        const initialResult = context.engine.search(plan.index, searchBody);
        let scrollId = initialResult._scroll_id;
        let retainScroll = false;
        try {
            let result = initialResult;
            if (computedSort && initialResult._scroll_id) {
                const hits = [...initialResult.hits.hits];
                let activeScrollId = initialResult._scroll_id;
                while (hits.length < initialResult.hits.total.value) {
                    const nextPage = context.engine.scroll(activeScrollId, pageTimeout);
                    hits.push(...nextPage.hits.hits);
                    activeScrollId = nextPage._scroll_id ?? activeScrollId;
                    scrollId = activeScrollId;
                    if (nextPage.hits.hits.length === 0)
                        break;
                }
                result = { ...initialResult, hits: { ...initialResult.hits, hits } };
            }
            const allRows = sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency, evaluationContext);
            let rows = allRows;
            const rowLimit = plan.limit ?? Number.POSITIVE_INFINITY;
            let hasNextPage;
            let cursor;
            if (computedSort) {
                rows = allRows.slice(0, fetchSize);
                const remainingRows = allRows.slice(fetchSize);
                hasNextPage = remainingRows.length > 0;
                if (hasNextPage) {
                    cursor = randomUUID();
                    context.sqlCursors.set(cursor, {
                        columns,
                        plan,
                        ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
                        fetchSize,
                        rowsReturned: rows.length,
                        maxRows: allRows.length,
                        fieldMultiValueLeniency,
                        evaluationContext,
                        remainingRows,
                        expiresAt: Date.now() + pageTimeoutMilliseconds,
                    });
                }
            }
            else {
                hasNextPage = !isAggregate && result._scroll_id !== undefined
                    && rows.length >= fetchSize
                    && result.hits.total.value > plan.offset + rows.length
                    && rows.length < rowLimit;
            }
            if (!computedSort && hasNextPage) {
                context.sqlCursors.set(result._scroll_id!, {
                    columns,
                    plan,
                    ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
                    fetchSize,
                    rowsReturned: rows.length,
                    maxRows: rowLimit,
                    fieldMultiValueLeniency,
                    evaluationContext,
                    expiresAt: Date.now() + pageTimeoutMilliseconds,
                });
                cursor = result._scroll_id;
                retainScroll = true;
            }
            return { rows, ...(cursor ? { cursor } : {}), isPartial: false };
        }
        finally {
            if (scrollId && !retainScroll)
                context.engine.clearScroll(scrollId);
        }
    };
    if (waitMilliseconds === undefined) {
        const result = await executeSearch();
        sendSqlResult(response, columns, result.rows, format, columnar, result.cursor, header);
        return;
    }
    let complete = () => { };
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const startTime = Date.now();
    const keepAlive = sqlDurationMilliseconds(body.keep_alive ?? url.searchParams.get("keep_alive"), 5 * 24 * 60 * 60 * 1_000);
    const asyncSearch: SqlAsyncSearch = {
        id: randomUUID(),
        ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
        columns,
        rows: [],
        columnar,
        isRunning: true,
        isPartial: true,
        isStopped: false,
        startTime,
        expiresAt: eqlExpirationTime(startTime, keepAlive),
        keepAlive,
        completion,
        complete,
    };
    context.sqlAsyncSearches.set(asyncSearch.id, asyncSearch);
    setImmediate(async () => {
        if (asyncSearch.isStopped)
            return;
        try {
            const result = await executeSearch();
            if (asyncSearch.isStopped) {
                if (result.cursor) {
                    const cursorContext = context.sqlCursors.get(result.cursor);
                    context.sqlCursors.delete(result.cursor);
                    await clearSqlCursor(context, result.cursor, cursorContext);
                }
                return;
            }
            asyncSearch.rows = result.rows;
            if (result.cursor)
                asyncSearch.cursor = result.cursor;
            asyncSearch.isPartial = result.isPartial;
        }
        catch (error) {
            asyncSearch.error = error instanceof ApiError
                ? { type: error.type, reason: error.message }
                : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
            asyncSearch.errorStatusCode = error instanceof ApiError ? error.statusCode : 500;
            asyncSearch.isPartial = false;
        }
        finally {
            if (asyncSearch.isRunning) {
                asyncSearch.isRunning = false;
                asyncSearch.completionTime = Date.now();
                asyncSearch.expiresAt = asyncSearch.completionTime + asyncSearch.keepAlive;
                asyncSearch.complete();
            }
        }
    });
    await waitForSqlAsyncSearch(asyncSearch, waitMilliseconds);
    if (!asyncSearch.isRunning && !keepOnCompletion)
        context.sqlAsyncSearches.delete(asyncSearch.id);
    if (asyncSearch.error && !asyncSearch.isRunning && !keepOnCompletion) {
        sendJson(response, asyncSearch.errorStatusCode ?? 500, {
            error: asyncSearch.error,
            status: asyncSearch.errorStatusCode ?? 500,
        });
        return;
    }
    if (!asyncSearch.isRunning && !keepOnCompletion) {
        sendSqlResult(response, columns, asyncSearch.rows, format, columnar, asyncSearch.cursor, header, asyncSearch.isPartial ? { isRunning: false, isPartial: true } : undefined);
        return;
    }
    sendSqlResult(response, columns, asyncSearch.rows, format, columnar, asyncSearch.cursor, header, {
        id: asyncSearch.id,
        isRunning: asyncSearch.isRunning,
        isPartial: asyncSearch.isPartial,
    });
}

function pruneEsqlAsyncQueries(context: HttpContext, now = Date.now()) {
    for (const [id, query] of context.esqlAsyncQueries) {
        if (query.expiresAt > now)
            continue;
        if (query.isRunning) {
            query.isStopped = true;
            query.isRunning = false;
            query.error = { type: "task_cancelled_exception", reason: "ES|QL query expired before completion" };
            query.completionTime = now;
            query.complete();
        }
        context.esqlAsyncQueries.delete(id);
    }
}

function enrichStringList(value: unknown, field: string) {
    const values = typeof value === "string" ? [value] : value;
    if (!Array.isArray(values) || values.length === 0 || values.some((entry) => typeof entry !== "string" || entry.trim().length === 0)) {
        throw badRequest(`enrich policy [${field}] must be a non-empty string or array of strings`);
    }
    return values.map((entry) => entry.trim());
}

function parseEnrichPolicyConfig(value: unknown) {
    const body = asObject(value);
    if (!body)
        throw badRequest("enrich policy requires an object body");
    const policyTypes = ["match", "range", "geo_match"].filter((type) => body[type] !== undefined);
    if (policyTypes.length !== 1)
        throw badRequest("enrich policy body must define exactly one of [match], [range], or [geo_match]");
    const type = policyTypes[0]!;
    const config = asObject(body[type]);
    if (!config)
        throw badRequest(`enrich policy [${type}] definition must be an object`);
    if (typeof config.match_field !== "string" || config.match_field.trim().length === 0) {
        throw badRequest(`enrich policy [${type}] requires [match_field]`);
    }
    if (config.query !== undefined && !asObject(config.query))
        throw badRequest(`enrich policy [${type}] [query] must be an object`);
    return {
        type: type as EnrichPolicyDefinition["type"],
        config: {
            indices: enrichStringList(config.indices, "indices"),
            match_field: config.match_field.trim(),
            enrich_fields: enrichStringList(config.enrich_fields, "enrich_fields"),
            ...(config.query === undefined ? {} : { query: config.query }),
        },
    };
}

function enrichPolicySummary(policy: EnrichPolicyDefinition) {
    return {
        config: {
            [policy.type]: {
                name: policy.name,
                ...policy.config,
                elasticsearch_version: "9.6.0",
            },
        },
    };
}

function pruneEnrichTasks(context: HttpContext, now = Date.now()) {
    for (const [id, task] of context.enrichTasks) {
        if (task.completionTime !== undefined && now - task.completionTime > 15 * 60 * 1_000)
            context.enrichTasks.delete(id);
    }
}

async function dispatchEnrichRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_enrich")
        return false;
    const [, resource, name, action] = parts;
    if (parts.length === 2 && resource === "_stats" && method === "GET") {
        pruneEnrichTasks(context);
        const executingPolicies = [...context.enrichTasks.values()]
            .filter((task) => task.phase === "SCHEDULED" || task.phase === "RUNNING")
            .map((task) => ({
            name: task.name,
            task: {
                action: "cluster:admin/xpack/enrich/execute",
                cancellable: false,
                description: `executing enrich policy [${task.name}]`,
                headers: {},
                id: Number.parseInt(task.id.replaceAll("-", "").slice(0, 12), 16),
                node: context.cluster.localNode.id,
                running_time: `${Math.max(0, Date.now() - task.startTime)}ms`,
                type: "transport",
            },
        }));
        sendJson(response, 200, context.engine.enrichStats(executingPolicies));
        return true;
    }
    if (resource === "policy" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, { policies: context.engine.listEnrichPolicies().map(enrichPolicySummary) });
        return true;
    }
    if (resource === "policy" && name && parts.length === 3) {
        if (method === "GET") {
            const policies = context.engine.listEnrichPolicies(name);
            if (!name.includes(",") && !name.includes("*") && !name.includes("?"))
                context.engine.getEnrichPolicy(name);
            sendJson(response, 200, { policies: policies.map(enrichPolicySummary) });
            return true;
        }
        if (method === "PUT") {
            const policy = parseEnrichPolicyConfig(await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, await context.engine.putEnrichPolicy(name, policy.type, policy.config));
            return true;
        }
        if (method === "DELETE") {
            sendJson(response, 200, await context.engine.deleteEnrichPolicy(name));
            return true;
        }
    }
    if (resource === "policy" && name && action === "_execute" && parts.length === 4 && method === "PUT") {
        const waitForCompletion = esqlBooleanOption("wait_for_completion", {}, url, true);
        if (waitForCompletion) {
            sendJson(response, 200, await context.engine.executeEnrichPolicy(name));
            return true;
        }
        pruneEnrichTasks(context);
        const id = randomUUID();
        let complete = () => { };
        const completion = new Promise<void>((resolve) => { complete = resolve; });
        const task: EnrichTask = { id, name, phase: "SCHEDULED", startTime: Date.now(), completion, complete };
        context.enrichTasks.set(id, task);
        setImmediate(() => {
            task.phase = "RUNNING";
            void context.engine.executeEnrichPolicy(name).then(() => {
                task.phase = "COMPLETE";
            }).catch((error) => {
                task.phase = "FAILED";
                task.error = error instanceof ApiError
                    ? { type: error.type, reason: error.message }
                    : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
            }).finally(() => {
                task.completionTime = Date.now();
                task.complete();
            });
        });
        sendJson(response, 200, { status: { phase: "SCHEDULED" }, task: `${context.cluster.localNode.id}:${id}` });
        return true;
    }
    throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
}

function eqlTimeValueString(milliseconds: number) {
    if (milliseconds < 0)
        return String(milliseconds);
    if (milliseconds === 0)
        return "0s";
    const units: Array<[number, string]> = [
        [86_400_000, "d"],
        [3_600_000, "h"],
        [60_000, "m"],
        [1_000, "s"],
        [1, "ms"],
    ];
    const [factor, suffix] = units.find(([unit]) => milliseconds >= unit)!;
    const value = milliseconds / factor;
    const truncated = Math.trunc(value * 10) / 10;
    return `${truncated}${suffix}`;
}

function eqlKeepAliveMilliseconds(value: unknown, defaultValue: number) {
    const milliseconds = eqlDurationMilliseconds(value, defaultValue);
    if (milliseconds < 60_000) {
        throw new ApiError(400, "action_request_validation_exception", `Validation Failed: 1: [keep_alive] must be greater than 1 minute, got:${eqlTimeValueString(milliseconds)};`);
    }
    return milliseconds;
}

function eqlExpirationTime(now: number, keepAlive: number) {
    return keepAlive < 0 ? Number.MAX_SAFE_INTEGER : now + keepAlive;
}

function eqlBooleanOption(name: string, body: Record<string,unknown>, url: URL, defaultValue: boolean) {
    const value = body[name] ?? url.searchParams.get(name) ?? undefined;
    if (value === undefined)
        return defaultValue;
    if (typeof value === "boolean")
        return value;
    if (value === "true")
        return true;
    if (value === "false")
        return false;
    throw badRequest(`EQL [${name}] must be a boolean`);
}

function eqlIntegerOption(name: string, body: Record<string,unknown>, defaultValue: number, minimum: number) {
    const value = body[name] === undefined ? defaultValue : body[name];
    if (typeof value !== "number" || !Number.isInteger(value) || value < minimum || value > 2_147_483_647) {
        throw badRequest(`EQL [${name}] must be an integer between ${minimum} and 2147483647`);
    }
    return value;
}

function pruneEqlAsyncSearches(context: HttpContext, now = Date.now()) {
    for (const [id, search] of context.eqlAsyncSearches) {
        if (search.expiresAt !== Number.MAX_SAFE_INTEGER && search.expiresAt <= now) {
            search.deleted = true;
            cancelEqlSearch(search);
            context.eqlAsyncSearches.delete(id);
            if (search.retainResult)
                void deletePersistedEqlAsyncResult(context, id, search).catch(() => undefined);
        }
    }
}

const EQL_ASYNC_RESULTS_INDEX = ".async-search";

async function ensureEqlAsyncResultsIndex(context: HttpContext) {
    if (context.engine.hasWriteTarget(EQL_ASYNC_RESULTS_INDEX))
        return;
    try {
        await context.engine.createIndex(EQL_ASYNC_RESULTS_INDEX, {
            settings: {
                "index.hidden": true,
                "index.number_of_shards": 1,
                "index.number_of_replicas": 1,
            },
            mappings: {
                properties: {
                    kind: { type: "keyword" },
                    owner_username: { type: "keyword" },
                    owner_node_id: { type: "keyword" },
                    document_id: { type: "keyword" },
                    public_id: { type: "keyword" },
                    task_numeric_id: { type: "long" },
                    completed: { type: "boolean" },
                    is_partial: { type: "boolean" },
                    is_running: { type: "boolean" },
                    start_time_in_millis: { type: "long" },
                    expiration_time_in_millis: { type: "long" },
                    keep_alive_millis: { type: "long" },
                    completion_time_in_millis: { type: "long" },
                    completion_status: { type: "integer" },
                    indices: { enabled: false },
                    result: { enabled: false },
                    error: { enabled: false },
                },
            },
        });
    }
    catch (error) {
        if (!context.engine.hasWriteTarget(EQL_ASYNC_RESULTS_INDEX))
            throw error;
    }
}

async function readPersistedEqlAsyncRecord(context: HttpContext, id: string) {
    try {
        const executionId = decodeEqlAsyncExecutionId(id);
        if (!executionId && !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu.test(id)) {
            throw badRequest(`invalid id: [${id}]`);
        }
        const documentId = executionId?.documentId ?? id;
        const document = await getDocumentFromAssignedShardCopies(context, EQL_ASYNC_RESULTS_INDEX, documentId, undefined, false, undefined, true);
        const source = asObject(document._source);
        if (!source || source.kind !== "eql" || (source.public_id !== undefined && source.public_id !== id))
            return undefined;
        return source;
    }
    catch (error) {
        if (error instanceof ApiError && error.statusCode === 404)
            return undefined;
        throw error;
    }
}

function eqlAsyncDocumentId(id: string, record: Record<string,unknown>) {
    if (typeof record?.document_id === "string")
        return record.document_id;
    return decodeEqlAsyncExecutionId(id)?.documentId ?? id;
}

async function requestEqlAsyncTaskOnOwner(context: HttpContext, id: string|number|boolean, record: Record<string,unknown>, action: string, requestBody: Record<string, unknown> = {}) {
    const executionId = decodeEqlAsyncExecutionId(id);
    const ownerNodeId = typeof record.owner_node_id === "string" ? record.owner_node_id : executionId?.nodeId;
    const ownerNode = ownerNodeId ? context.cluster.nodeById(ownerNodeId) : undefined;
    if (!ownerNode || ownerNode.id === context.cluster.localNode.id) {
        throw notFound("resource_not_found_exception", `EQL search [${id}] not found`);
    }
    const waitMilliseconds = typeof requestBody.wait_for_completion_timeout_millis === "number"
        ? requestBody.wait_for_completion_timeout_millis
        : 0;
    const timeoutMilliseconds = action === "get"
        ? waitMilliseconds < 0 ? 0 : Math.max(30_000, waitMilliseconds + 30_000)
        : 30_000;
    try {
        return await requestNodeJson(ownerNode, `/_internal/eql/search/${encodeURIComponent(id)}`, context.engine.getSecurityInternalToken(), timeoutMilliseconds, "POST", { action, ...requestBody }, Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024));
    }
    catch (error) {
        if (error instanceof NodeRequestError)
            throw apiErrorFromNodeRequest(error);
        throw error;
    }
}

function eqlAsyncStatusFromPersistedResult(id: string, result: Record<string,unknown>) {
    return {
        id,
        is_partial: result.is_partial === true,
        is_running: result.is_running === true,
        start_time_in_millis: result.start_time_in_millis,
        expiration_time_in_millis: result.expiration_time_in_millis,
        ...(result.completion_status === undefined ? {} : { completion_status: result.completion_status }),
    };
}

function eqlAsyncResponseFromPersistedResult(id: string, result: Record<string,unknown>) {
    return {
        ...(asObject(result.result) ?? emptyEqlResult()),
        ...eqlAsyncStatusFromPersistedResult(id, result),
        ...(asObject(result.error) === undefined ? {} : { error: result.error }),
    };
}

function persistEqlAsyncResult(context: HttpContext, search: EqlAsyncSearch) {
    const persistence = search.persistence.then(async () => {
        if (search.deleted)
            return;
        await ensureEqlAsyncResultsIndex(context);
        const previous = await readPersistedEqlAsyncRecord(context, search.id);
        const previousExpiration = Number(previous?.expiration_time_in_millis);
        if (Number.isFinite(previousExpiration))
            search.expiresAt = Math.max(search.expiresAt, previousExpiration);
        const record = {
            kind: "eql",
            owner_node_id: search.ownerNodeId,
            document_id: search.documentId,
            public_id: search.id,
            task_numeric_id: search.taskNumericId,
            ...(search.ownerUsername === undefined ? {} : { owner_username: search.ownerUsername }),
            completed: !search.isRunning,
            is_partial: search.isRunning,
            is_running: search.isRunning,
            start_time_in_millis: search.startTime,
            expiration_time_in_millis: search.expiresAt,
            keep_alive_millis: search.keepAlive,
            ...(search.completionTime === undefined ? {} : { completion_time_in_millis: search.completionTime }),
            ...(search.completionStatus === undefined ? {} : { completion_status: search.completionStatus }),
            indices: search.indices,
            ...(search.result === undefined ? {} : { result: search.result }),
            ...(search.error === undefined ? {} : { error: search.error }),
        };
        await writeDocumentOnPrimary(context, EQL_ASYNC_RESULTS_INDEX, search.documentId, undefined, "PUT", "_doc", record);
    });
    search.persistence = persistence.catch(() => undefined);
    return persistence;
}

async function deletePersistedEqlAsyncResult(context: HttpContext, id: string, search?: EqlAsyncSearch | undefined) {
    if (search) {
        search.deleted = true;
        await search.persistence;
    }
    const existing = await readPersistedEqlAsyncRecord(context, id);
    if (!existing)
        return;
    if (!search && existing.completed !== true) {
        try {
            await requestEqlAsyncTaskOnOwner(context, id, existing, "delete");
        }
        catch (error) {
            if (!(error instanceof ApiError && error.statusCode === 404))
                throw error;
        }
    }
    try {
        await writeDocumentOnPrimary(context, EQL_ASYNC_RESULTS_INDEX, eqlAsyncDocumentId(id, existing), undefined, "DELETE", "_doc", undefined);
    }
    catch (error) {
        if (!(error instanceof ApiError && error.statusCode === 404))
            throw error;
    }
}

function writeAsyncExecutionString(value: string) {
    const bytes = Buffer.from(value, "utf8");
    let length = bytes.length;
    const prefix = [];
    while ((length & ~0x7f) !== 0) {
        prefix.push((length & 0x7f) | 0x80);
        length >>>= 7;
    }
    prefix.push(length);
    return Buffer.concat([Buffer.from(prefix), bytes]);
}

function encodeEqlAsyncExecutionId(documentId: string, nodeId: string, taskNumericId: number) {
    const bytes = Buffer.concat([
        writeAsyncExecutionString(documentId),
        writeAsyncExecutionString(`${nodeId}:${taskNumericId}`),
    ]);
    return bytes.toString("base64").replaceAll("+", "-").replaceAll("/", "_");
}

function decodeEqlAsyncExecutionId(id: string | number | boolean) {
    if (typeof id !== "string") return undefined;
    if (!/^[A-Za-z0-9_-]+={0,2}$/u.test(id))
        return undefined;
    try {
        const bytes = Buffer.from(id, "base64url");
        let offset = 0;
        const readVInt = () => {
            let value = 0;
            let shift = 0;
            for (let count = 0; count < 5; count += 1) {
                if (offset >= bytes.length)
                    throw new Error("truncated variable integer");
                const byte = bytes[offset++]!;
                value |= (byte & 0x7f) << shift;
                if ((byte & 0x80) === 0)
                    return value;
                shift += 7;
            }
            throw new Error("variable integer is too large");
        };
        const readString = () => {
            const length = readVInt();
            if (length <= 0 || offset + length > bytes.length)
                throw new Error("invalid string length");
            const value = bytes.subarray(offset, offset + length).toString("utf8");
            offset += length;
            return value;
        };
        const documentId = readString();
        const taskId = readString();
        if (offset !== bytes.length)
            return undefined;
        const separator = taskId.lastIndexOf(":");
        if (separator <= 0)
            return undefined;
        const nodeId = taskId.slice(0, separator);
        const taskNumericId = Number(taskId.slice(separator + 1));
        if (!Number.isSafeInteger(taskNumericId) || taskNumericId < 0)
            return undefined;
        if (encodeEqlAsyncExecutionId(documentId, nodeId, taskNumericId) !== id)
            return undefined;
        return { documentId, nodeId, taskNumericId };
    }
    catch {
        return undefined;
    }
}

function taskNumericId(id: string) {
    const asyncId = decodeEqlAsyncExecutionId(id);
    if (asyncId)
        return asyncId.taskNumericId;
    return Number.parseInt(id.replaceAll("-", "").slice(0, 12), 16);
}

function cancelEsqlQuery(query: EsqlAsyncQuery) {
    if (!query.isRunning)
        return false;
    query.isStopped = true;
    query.isRunning = false;
    query.error = { type: "task_cancelled_exception", reason: "ES|QL query was cancelled" };
    query.completionTime = Date.now();
    query.expiresAt = query.completionTime + query.keepAlive;
    query.complete();
    return true;
}

function cancelEqlSearch(search: EqlAsyncSearch) {
    if (!search.isRunning)
        return false;
    search.isStopped = true;
    search.abortController.abort();
    search.isRunning = false;
    search.error = { type: "task_cancelled_exception", reason: "EQL search was cancelled" };
    search.completionStatus = 400;
    search.completionTime = Date.now();
    search.expiresAt = eqlExpirationTime(search.completionTime, search.keepAlive);
    search.complete();
    return true;
}

function cancelInboundEqlTransportTask(task: InboundEqlTransportTask) {
    if (!task.isRunning)
        return false;
    task.abortController.abort();
    return true;
}

function pruneReindexTasks(context: HttpContext, now = Date.now()) {
    for (const [id, task] of context.reindexTasks) {
        if (!task.running && task.expiresAt <= now)
            context.reindexTasks.delete(id);
    }
}

function pruneByQueryTasks(context: HttpContext, now = Date.now()) {
    for (const [id, task] of context.byQueryTasks) {
        if (!task.running && task.expiresAt <= now)
            context.byQueryTasks.delete(id);
    }
}

function pruneKnnEvalTasks(context: HttpContext, now = Date.now()) {
    for (const [id, task] of context.knnEvalTasks) {
        if (task.expiresAt <= now)
            context.knnEvalTasks.delete(id);
    }
}

function reindexTaskProgress(): TaskProgress {
    return {
        batches: 0,
        created: 0,
        deleted: 0,
        noops: 0,
        requests_per_second: -1,
        retries: { bulk: 0, search: 0 },
        throttled_millis: 0,
        throttled_until_millis: 0,
        total: 0,
        updated: 0,
        version_conflicts: 0,
        failures: [],
    };
}

function reindexRequestsPerSecond(url: URL) {
    const raw = url.searchParams.get("requests_per_second");
    if (raw === null)
        return -1;
    const value = Number(raw);
    if (!Number.isFinite(value) || value !== -1 && value <= 0) {
        throw badRequest("[requests_per_second] must be [-1] or a positive finite number");
    }
    return value;
}

function signalReindexTaskThrottleWaiters(task: ReindexTask) {
    for (const wake of task.throttleWaiters)
        wake();
}

async function waitForReindexThrottle(task: ReindexTask, batchStartedAt: number, batchSize: number) {
    while (!task.cancelled) {
        const requestsPerSecond = task.progress.requests_per_second;
        if (requestsPerSecond === -1)
            break;
        const targetDuration = batchSize * 1_000 / requestsPerSecond;
        const remaining = targetDuration - (performance.now() - batchStartedAt);
        if (remaining <= 0)
            break;
        task.progress.throttled_until_millis = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(Date.now() + remaining));
        const sleepStartedAt = performance.now();
        await new Promise<void>((resolve) => {
            let timer: ReturnType<typeof setTimeout> | undefined;
            const wake = () => {
                if (timer !== undefined)
                    clearTimeout(timer);
                task.throttleWaiters.delete(wake);
                resolve();
            };
            task.throttleWaiters.add(wake);
            timer = setTimeout(wake, Math.min(remaining, 2_147_483_647));
        });
        task.progress.throttled_millis += Math.floor(Math.max(0, performance.now() - sleepStartedAt));
    }
    task.progress.throttled_until_millis = 0;
}

function signalByQueryTaskThrottleWaiters(task: ByQueryTask) {
    for (const wake of task.throttleWaiters)
        wake();
    for (const child of task.children ?? [])
        signalByQueryTaskThrottleWaiters(child);
}

function cancelByQueryTask(task: ByQueryTask) {
    if (!task.running)
        return false;
    task.cancelled = true;
    for (const child of task.children ?? [])
        child.cancelled = true;
    signalByQueryTaskThrottleWaiters(task);
    return true;
}

function rethrottleByQueryTask(task: ByQueryTask, requestsPerSecond: number) {
    task.progress.requests_per_second = requestsPerSecond;
    const children = task.children ?? [];
    for (const child of children) {
        child.progress.requests_per_second = requestsPerSecond === -1 ? -1 : requestsPerSecond / children.length;
    }
    if (task.parent)
        refreshByQueryTaskAggregate(task.parent);
    else if (task.children)
        refreshByQueryTaskAggregate(task);
    signalByQueryTaskThrottleWaiters(task);
}

async function waitForByQueryThrottle(task: ByQueryTask, batchStartedAt: number, batchSize: number) {
    while (!task.cancelled) {
        const requestsPerSecond = task.progress.requests_per_second;
        if (requestsPerSecond === -1)
            break;
        const targetDuration = batchSize * 1_000 / requestsPerSecond;
        const remaining = targetDuration - (performance.now() - batchStartedAt);
        if (remaining <= 0)
            break;
        task.progress.throttled_until_millis = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(Date.now() + remaining));
        if (task.parent)
            refreshByQueryTaskAggregate(task.parent);
        const sleepStartedAt = performance.now();
        await new Promise<void>((resolve) => {
            let timer: ReturnType<typeof setTimeout> | undefined;
            const wake = () => {
                if (timer !== undefined)
                    clearTimeout(timer);
                task.throttleWaiters.delete(wake);
                resolve();
            };
            task.throttleWaiters.add(wake);
            timer = setTimeout(wake, Math.min(remaining, 2_147_483_647));
        });
        task.progress.throttled_millis += Math.floor(Math.max(0, performance.now() - sleepStartedAt));
    }
    task.progress.throttled_until_millis = 0;
}

function createByQueryTask(context: HttpContext, options: ByQueryTaskOptions): ByQueryTask {
    let complete: () => void = () => {};
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const id = randomUUID();
    const numericId = taskNumericId(id);
    const taskId = `${context.cluster.localNode.id}:${numericId}`;
    const progress = reindexTaskProgress();
    progress.requests_per_second = options.requestsPerSecond;
    progress.total = options.documents.length;
    if (options.sliceId !== undefined)
        progress.slice_id = options.sliceId;
    return {
        id,
        taskId,
        operation: options.operation,
        indexPattern: options.indexPattern,
        description: `${options.operation} by query on [${options.indexPattern}]`,
        documents: options.documents,
        partial: options.partial ?? {},
        ...(options.script === undefined ? {} : { script: options.script }),
        ...(options.pipeline === undefined ? {} : { pipeline: options.pipeline }),
        ...(options.parentTaskId === undefined ? {} : { parentTaskId: options.parentTaskId }),
        ...(options.parent === undefined ? {} : { parent: options.parent }),
        ...(options.sliceId === undefined ? {} : { sliceId: options.sliceId }),
        conflicts: options.conflicts,
        maxDocs: options.maxDocs,
        scrollSize: options.scrollSize,
        startTime: Date.now(),
        running: true,
        cancelled: false,
        processed: 0,
        progress,
        throttleWaiters: new Set<() => void>(),
        completion,
        complete,
        expiresAt: Number.MAX_SAFE_INTEGER,
        retainResult: options.retainResult,
        resultPersisted: false,
    };
}

function byQuerySliceFieldValue(document: QueryDocumentSnapshot, field: string | undefined) {
    if (!field || field === "_id")
        return document._id;
    let value: unknown = document._source;
    for (const segment of field.split(".")) {
        const object = asObject(value);
        if (!object || !Object.hasOwn(object, segment))
            return document._id;
        value = object[segment];
        if (Array.isArray(value))
            value = value[0];
    }
    if (value === undefined || value === null)
        return document._id;
    if (typeof value === "string")
        return value;
    return JSON.stringify(value) ?? String(value);
}

function byQuerySliceId(document: QueryDocumentSnapshot, max: number, field?: string|undefined) {
    const value = byQuerySliceFieldValue(document, field);
    let hash = 0;
    for (let index = 0; index < value.length; index += 1)
        hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
    return ((hash % max) + max) % max;
}

function byQuerySliceCount(context: HttpContext, indexPattern: string|undefined, url: URL) {
    const raw = url.searchParams.get("slices");
    if (raw === null)
        return 1;
    if (raw === "auto") {
        const shardCounts = context.engine.listIndices(indexPattern).map(primaryShardCount);
        return Math.max(1, Math.min(1_024, shardCounts.length === 0 ? 1 : Math.min(...shardCounts)));
    }
    const slices = Number(raw);
    if (!Number.isSafeInteger(slices) || slices < 1 || slices > 1_024) {
        throw badRequest("[slices] must be [auto] or a positive integer less than or equal to [1024]");
    }
    return slices;
}

function manualByQuerySlice(value: unknown) {
    if (value === undefined)
        return undefined;
    const slice = asObject(value);
    if (!slice)
        throw badRequest("[slice] must be an object");
    const id = typeof slice.id === "number" ? slice.id : typeof slice.id === "string" ? Number(slice.id) : Number.NaN;
    const max = typeof slice.max === "number" ? slice.max : typeof slice.max === "string" ? Number(slice.max) : Number.NaN;
    if (!Number.isSafeInteger(max) || max < 1 || !Number.isSafeInteger(id) || id < 0 || id >= max) {
        throw badRequest("[slice] requires an integer [id] from zero to less than a positive integer [max]");
    }
    if (slice.field !== undefined && (typeof slice.field !== "string" || !slice.field)) {
        throw badRequest("[slice.field] must be a non-empty string");
    }
    return { id, max, ...(typeof slice.field === "string" ? { field: slice.field } : {}) };
}

function createByQuerySliceTasks(context: HttpContext, task: ByQueryTask, sliceCount: number) {
    const partitions: QueryDocumentSnapshot[][] = Array.from({ length: sliceCount }, () => []);
    for (const document of task.documents)
        partitions[byQuerySliceId(document, sliceCount)]!.push(document);
    const requestsPerSecond = task.progress.requests_per_second;
    const baseMaxDocs = Math.floor(task.maxDocs / sliceCount);
    const remainder = task.maxDocs % sliceCount;
    task.children = partitions.map((documents, sliceId) => {
        const child = createByQueryTask(context, {
            operation: task.operation,
            indexPattern: task.indexPattern,
            documents,
            partial: task.partial,
            ...(task.script === undefined ? {} : { script: task.script }),
            ...(task.pipeline === undefined ? {} : { pipeline: task.pipeline }),
            parentTaskId: task.taskId,
            parent: task,
            sliceId,
            conflicts: task.conflicts,
            maxDocs: baseMaxDocs + (sliceId < remainder ? 1 : 0),
            scrollSize: task.scrollSize,
            requestsPerSecond: requestsPerSecond === -1 ? -1 : requestsPerSecond / sliceCount,
            retainResult: false,
        });
        child.progress.slice_id = sliceId;
        context.byQueryTasks.set(child.id, child);
        return child;
    });
    task.documents = [];
    refreshByQueryTaskAggregate(task);
}

function refreshByQueryTaskAggregate(task: ByQueryTask) {
    if (!task.children)
        return;
    const children = task.children;
    task.processed = children.reduce((total, child) => total + child.processed, 0);
    task.progress.total = children.reduce((total, child) => total + child.progress.total, 0);
    task.progress.updated = children.reduce((total, child) => total + child.progress.updated, 0);
    task.progress.deleted = children.reduce((total, child) => total + child.progress.deleted, 0);
    task.progress.noops = children.reduce((total, child) => total + child.progress.noops, 0);
    task.progress.batches = children.reduce((total, child) => total + child.progress.batches, 0);
    task.progress.version_conflicts = children.reduce((total, child) => total + child.progress.version_conflicts, 0);
    task.progress.retries = {
        bulk: children.reduce((total, child) => total + child.progress.retries.bulk, 0),
        search: children.reduce((total, child) => total + child.progress.retries.search, 0),
    };
    task.progress.throttled_millis = children.reduce((total, child) => total + child.progress.throttled_millis, 0);
    task.progress.throttled_until_millis = Math.max(0, ...children.map((child) => child.progress.throttled_until_millis));
    task.progress.failures = children.flatMap((child) => child.progress.failures);
    task.progress.slices = children.map((child) => ({ slice_id: child.sliceId, ...child.progress }));
}

function byQueryDocumentWrite(task: ByQueryTask, document: QueryDocumentSnapshot): DocumentWrite {
    const target = {
        index: document._index,
        id: document._id,
        routing: document._routing,
        options: {
            ifSeqNo: document._seq_no,
            ifPrimaryTerm: document._primary_term,
            ...(task.pipeline === undefined ? {} : { pipeline: task.pipeline }),
        },
    };
    if (task.operation === "delete")
        return { ...target, operation: "delete" };
    if (task.script)
        return { ...target, operation: "update", body: { script: { source: task.script.source, params: task.script.params } } };
    const partialTokens = jsonNumberTokensFor(task.partial);
    return {
        ...target,
        operation: "update",
        body: { doc: task.partial },
        ...(partialTokens === undefined ? {} : {
            sourceNumberTokens: Object.fromEntries(Object.entries(partialTokens).map(([path, tokens]) => [`doc.${path}`, tokens])),
        }),
    };
}

async function runByQueryTask(context: HttpContext, task: ByQueryTask) {
    const startedAt = performance.now();
    try {
        if (task.children) {
            await Promise.all(task.children.map((child) => runByQueryTask(context, child)));
            refreshByQueryTaskAggregate(task);
            const childError = task.children.find((child) => child.error)?.error;
            if (childError)
                task.error = childError;
        }
        else {
            let batchStartedAt = performance.now();
            let batchSize = 0;
            const stopsTask = (error: unknown) => bulkError(error).status !== 409 || task.conflicts === "abort";
            let position = 0;
            let stopped = false;
            while (!stopped && position < task.documents.length && !task.cancelled && task.processed < task.maxDocs) {
                const start = position;
                const limit = Math.min(task.documents.length - start, task.scrollSize - batchSize, task.maxDocs - task.processed);
                const outcomes = await writeDocuments(context, limit, (offset) => byQueryDocumentWrite(task, task.documents[start + offset]!), stopsTask, () => task.cancelled);
                for (const [offset, outcome] of outcomes.entries()) {
                    if ("error" in outcome) {
                        const document = task.documents[start + offset]!;
                        const failure = bulkError(outcome.error);
                        if (failure.status === 409)
                            task.progress.version_conflicts += 1;
                        if (failure.status === 409 && task.conflicts === "proceed")
                            continue;
                        task.progress.failures.push({
                            _index: document._index,
                            _id: document._id,
                            status: failure.status,
                            cause: { type: failure.type, reason: failure.reason },
                        });
                        stopped ||= stopsTask(outcome.error);
                        continue;
                    }
                    if (task.operation === "delete" || outcome.result.result === "deleted")
                        task.progress.deleted += 1;
                    else if (outcome.result.result === "noop")
                        task.progress.noops += 1;
                    else
                        task.progress.updated += 1;
                    task.processed += 1;
                }
                position += outcomes.length;
                batchSize += outcomes.length;
                if (task.parent)
                    refreshByQueryTaskAggregate(task.parent);
                if (stopped || task.cancelled || batchSize >= task.scrollSize
                    || position >= task.documents.length || task.processed >= task.maxDocs) {
                    task.progress.batches += 1;
                    await waitForByQueryThrottle(task, batchStartedAt, batchSize);
                    if (task.parent)
                        refreshByQueryTaskAggregate(task.parent);
                    batchStartedAt = performance.now();
                    batchSize = 0;
                }
            }
        }
        if (task.parent)
            refreshByQueryTaskAggregate(task.parent);
        if (task.cancelled)
            task.progress.cancelled = "Task cancelled";
        task.result = {
            took: Math.max(0, Math.floor(performance.now() - startedAt)),
            timed_out: false,
            total: task.processed,
            updated: task.progress.updated,
            deleted: task.progress.deleted,
            batches: task.progress.batches,
            version_conflicts: task.progress.version_conflicts,
            noops: task.progress.noops,
            retries: task.progress.retries,
            throttled_millis: task.progress.throttled_millis,
            throttled_until_millis: 0,
            requests_per_second: task.progress.requests_per_second,
            failures: task.progress.failures,
            ...(task.sliceId === undefined ? {} : { slice_id: task.sliceId }),
            ...(task.children ? { slices: task.progress.slices ?? [] } : {}),
            ...(task.progress.cancelled === undefined ? {} : { cancelled: task.progress.cancelled }),
        };
    }
    catch (error) {
        task.error = error instanceof ApiError
            ? { type: error.type, reason: error.message }
            : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
    }
    finally {
        task.documents = [];
        task.expiresAt = task.retainResult ? Date.now() + 24 * 60 * 60 * 1_000 : Date.now();
        if (task.retainResult) {
            const snapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
            if (snapshot) {
                try {
                    await persistAsyncTaskResult(context, snapshot);
                    task.resultPersisted = true;
                }
                catch (error) {
                    task.error ??= error instanceof ApiError
                        ? { type: error.type, reason: error.message }
                        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
                }
            }
        }
        task.running = false;
        task.complete();
        if (!task.retainResult)
            context.byQueryTasks.delete(task.id);
    }
}

const REINDEX_FIELDS = new Set(["source", "dest", "script", "max_docs", "size", "conflicts"]);
const REINDEX_SOURCE_FIELDS = new Set(["index", "query", "_source", "size", "slice"]);
const REINDEX_DESTINATION_FIELDS = new Set(["index", "op_type", "pipeline", "routing", "version_type"]);

/** Rejects options that reindex cannot honour, so that it never copies something other than what was asked for. */
function parseReindexRequest(body: Record<string, unknown>, url: URL) {
    const source = asObject(body.source) ?? {};
    const destination = asObject(body.dest) ?? {};
    for (const [scope, fields, supported] of [
        ["reindex", body, REINDEX_FIELDS],
        ["reindex source", source, REINDEX_SOURCE_FIELDS],
        ["reindex dest", destination, REINDEX_DESTINATION_FIELDS],
    ] as const) {
        const unsupported = Object.keys(fields).find((field) => !supported.has(field));
        if (unsupported !== undefined)
            throw badRequest(`[${scope}] does not support [${unsupported}]`);
    }
    const conflicts = body.conflicts ?? "abort";
    if (conflicts !== "abort" && conflicts !== "proceed")
        throw badRequest("[conflicts] must be [abort] or [proceed]");
    const versionType = destination.version_type ?? "internal";
    if (versionType !== "internal" && versionType !== "external" && versionType !== "external_gte")
        throw badRequest("[version_type] must be [internal], [external], or [external_gte]");
    const routing = destination.routing ?? "keep";
    if (typeof routing !== "string" || routing !== "keep" && routing !== "discard" && !routing.startsWith("="))
        throw badRequest("[routing] must be [keep], [discard], or [=<routing value>]");
    const rawMaxDocs = url.searchParams.get("max_docs") ?? body.max_docs ?? body.size;
    const maxDocs = rawMaxDocs === undefined ? Number.MAX_SAFE_INTEGER : Number(rawMaxDocs);
    if (rawMaxDocs === null || rawMaxDocs === "" || !Number.isSafeInteger(maxDocs) || maxDocs < 1)
        throw badRequest("[max_docs] must be a positive integer");
    return { source, destination, conflicts, routing, versionType: versionType === "internal" ? undefined : versionType, maxDocs } as const;
}

interface ReindexTaskOptions {
    sourceIndex: string;
    destinationIndex: string;
    documents: QueryDocumentSnapshot[];
    opType: "index" | "create";
    versionType: "external" | "external_gte" | undefined;
    routing: string;
    conflicts: "abort" | "proceed";
    pipeline: string | undefined;
    script: { source: string; params: Record<string, unknown> } | undefined;
    requestsPerSecond: number;
    retainResult: boolean;
}

function createReindexTask(context: HttpContext, options: ReindexTaskOptions): ReindexTask {
    let complete: () => void = () => {};
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const id = randomUUID();
    const numericId = taskNumericId(id);
    const taskId = `${context.cluster.localNode.id}:${numericId}`;
    return {
        id,
        taskId,
        sourceIndex: options.sourceIndex,
        destinationIndex: options.destinationIndex,
        description: `reindex from [${options.sourceIndex}] to [${options.destinationIndex}]`,
        opType: options.opType,
        ...(options.versionType === undefined ? {} : { versionType: options.versionType }),
        routing: options.routing,
        conflicts: options.conflicts,
        ...(options.pipeline === undefined ? {} : { pipeline: options.pipeline }),
        ...(options.script === undefined ? {} : { script: options.script }),
        documents: options.documents,
        startTime: Date.now(),
        running: true,
        cancelled: false,
        progress: { ...reindexTaskProgress(), requests_per_second: options.requestsPerSecond },
        throttleWaiters: new Set<() => void>(),
        completion,
        complete,
        expiresAt: Number.MAX_SAFE_INTEGER,
        retainResult: options.retainResult,
        resultPersisted: false,
    };
}

const REINDEX_BATCH_DOCUMENTS = 1_000;

function reindexDocumentWrite(task: ReindexTask, document: QueryDocumentSnapshot): DocumentWrite {
    const target = {
        index: task.destinationIndex,
        id: document._id,
        routing: task.routing === "keep" ? document._routing
            : task.routing === "discard" ? undefined : task.routing.slice(1),
        options: {
            ...(task.pipeline === undefined ? {} : { pipeline: task.pipeline }),
            ...(task.versionType === undefined ? {} : { version: document._version, versionType: task.versionType }),
        },
    };
    if (!task.script) {
        return {
            ...target,
            operation: task.opType,
            body: document._source,
            ...(document.semanticTextInferenceFields === undefined ? {} : { semanticTextInferenceFields: document.semanticTextInferenceFields }),
            ...(document.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: document.sourceNumberTokens }),
        };
    }
    const { source, op } = executePainlessUpdateScript(task.script.source, {
        document: cloneJsonData(document._source),
        params: task.script.params,
        index: document._index,
        id: document._id,
        version: document._version,
        ...(document._routing === undefined ? {} : { routing: document._routing }),
    });
    if (op === "noop" || op === "delete")
        return { ...target, operation: op };
    // The script may have changed the embedded text, so stored embeddings are left behind here.
    const sourceNumberTokens = filterJsonNumberTokens(source, document.sourceNumberTokens);
    return {
        ...target,
        operation: op === "create" ? "create" : task.opType,
        body: source,
        ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }),
    };
}

async function runReindexTask(context: HttpContext, task: ReindexTask) {
    const startedAt = performance.now();
    try {
        let batchStartedAt = performance.now();
        let batchSize = 0;
        const stopsTask = (error: unknown) => task.conflicts === "abort" && bulkError(error).status === 409;
        let position = 0;
        let stopped = false;
        while (!stopped && position < task.documents.length && !task.cancelled) {
            const start = position;
            const limit = Math.min(task.documents.length - start, REINDEX_BATCH_DOCUMENTS - batchSize);
            const outcomes = await writeDocuments(context, limit, (offset) => reindexDocumentWrite(task, task.documents[start + offset]!), stopsTask, () => task.cancelled);
            for (const [offset, outcome] of outcomes.entries()) {
                task.progress.total += 1;
                if ("error" in outcome) {
                    const failure = bulkError(outcome.error);
                    if (failure.status === 409)
                        task.progress.version_conflicts += 1;
                    if (failure.status === 409 && task.conflicts === "proceed")
                        continue;
                    task.progress.failures.push({
                        _index: task.destinationIndex,
                        _id: task.documents[start + offset]!._id,
                        status: failure.status,
                        cause: { type: failure.type, reason: failure.reason },
                    });
                    stopped ||= stopsTask(outcome.error);
                }
                else if (outcome.result.result === "deleted" || outcome.result.result === "not_found")
                    task.progress.deleted += 1;
                else if (outcome.result.result === "created")
                    task.progress.created += 1;
                else if (outcome.result.result === "noop")
                    task.progress.noops += 1;
                else
                    task.progress.updated += 1;
            }
            position += outcomes.length;
            batchSize += outcomes.length;
            task.progress.batches = Math.ceil(task.progress.total / REINDEX_BATCH_DOCUMENTS);
            if (batchSize >= REINDEX_BATCH_DOCUMENTS || position >= task.documents.length) {
                await waitForReindexThrottle(task, batchStartedAt, batchSize);
                batchStartedAt = performance.now();
                batchSize = 0;
            }
        }
        if (task.cancelled)
            task.progress.cancelled = "Task cancelled";
        task.result = {
            took: Math.max(0, Math.floor(performance.now() - startedAt)),
            timed_out: false,
            total: task.progress.total,
            updated: task.progress.updated,
            created: task.progress.created,
            deleted: task.progress.deleted,
            batches: task.progress.batches,
            version_conflicts: task.progress.version_conflicts,
            noops: task.progress.noops,
            retries: task.progress.retries,
            throttled_millis: task.progress.throttled_millis,
            requests_per_second: task.progress.requests_per_second,
            failures: task.progress.failures,
        };
    }
    catch (error) {
        if (error instanceof ApiError)
            task.errorStatus = error.statusCode;
        task.error = error instanceof ApiError
            ? { type: error.type, reason: error.message }
            : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
    }
    finally {
        task.documents = [];
        task.expiresAt = task.retainResult ? Date.now() + 24 * 60 * 60 * 1_000 : Date.now();
        if (task.retainResult) {
            const snapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
            if (snapshot) {
                try {
                    await persistAsyncTaskResult(context, snapshot);
                    task.resultPersisted = true;
                }
                catch (error) {
                    task.error ??= error instanceof ApiError
                        ? { type: error.type, reason: error.message }
                        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
                }
            }
        }
        task.running = false;
        task.complete();
        if (!task.retainResult)
            context.reindexTasks.delete(task.id);
    }
}

function reindexTaskResponse(task: BulkTask, now = Date.now(), human = false) {
    const elapsed = Math.max(0, now - task.startTime);
    return {
        completed: !task.running,
        id: task.taskId,
        description: task.description,
        start_time_in_millis: task.startTime,
        ...(human ? { start_time: new Date(task.startTime).toISOString(), running_time: `${elapsed}ms` } : {}),
        running_time_in_nanos: elapsed * 1_000_000,
        cancelled: task.cancelled,
        status: task.progress,
        ...(task.error === undefined ? {} : { error: task.error }),
        ...(!task.running && task.result !== undefined ? { response: task.result } : {}),
    };
}

function reindexTaskResponseFromStoredResult(taskId: string, record: Record<string, unknown>, now = Date.now(), human = false) {
    const task = asObject(record.task);
    if (!task || task.action !== "indices:data/write/reindex")
        return undefined;
    const startTime = typeof task.start_time_in_millis === "number" ? task.start_time_in_millis : now;
    const elapsed = Math.max(0, now - startTime);
    return {
        completed: true,
        id: taskId,
        description: String(task.description ?? ""),
        start_time_in_millis: startTime,
        ...(human ? { start_time: new Date(startTime).toISOString(), running_time: `${elapsed}ms` } : {}),
        running_time_in_nanos: elapsed * 1_000_000,
        cancelled: task.cancelled === true,
        ...(task.status === undefined ? {} : { status: task.status }),
        ...(record.error === undefined ? {} : { error: record.error }),
        ...(record.response === undefined ? {} : { response: record.response }),
    };
}

function reindexRethrottleResponse(context: HttpContext, task: ReindexTask, groupBy: string) {
    const now = Date.now();
    const snapshot = trackedTasks(context, now, true).find((candidate) => candidate.taskId === task.taskId);
    if (!snapshot)
        throw notFound("task_not_found_exception", `reindex task [${task.taskId}] was not found`);
    const taskResponse = { ...taskInfo(snapshot, now, true), status: task.progress };
    if (groupBy === "none")
        return { tasks: [taskResponse], task_failures: [] };
    if (groupBy === "parents") {
        return { tasks: { [task.taskId]: { ...taskResponse, children: [] } }, task_failures: [] };
    }
    const node = context.cluster.localNode;
    return {
        nodes: {
            [node.id]: {
                name: node.name,
                transport_address: node.transportAddress,
                host: node.host,
                ip: node.ip,
                roles: node.roles,
                attributes: node.attributes ?? {},
                tasks: { [task.taskId]: taskResponse },
            },
        },
        task_failures: [],
        node_failures: [],
    };
}

function byQueryRethrottleResponse(context: HttpContext, task: ByQueryTask, groupBy: string) {
    const now = Date.now();
    const root = task.parent ?? task;
    const snapshots = trackedTasks(context, now, true).filter((candidate) => candidate.taskId === root.taskId || candidate.parentTaskId === root.taskId);
    if (!snapshots.some((candidate) => candidate.taskId === task.taskId)) {
        throw notFound("task_not_found_exception", `by-query task [${task.taskId}] was not found`);
    }
    const response = taskListResponse(snapshots, groupBy, now, true);
    return {
        ...response,
        task_failures: [],
        ...(groupBy === "nodes" ? { node_failures: [] } : {}),
    };
}

function trackedTasks(context: HttpContext, now = Date.now(), includeCompleted = false) {
    pruneEnrichTasks(context, now);
    pruneEqlAsyncSearches(context, now);
    pruneEsqlAsyncQueries(context, now);
    pruneReindexTasks(context, now);
    pruneByQueryTasks(context, now);
    pruneKnnEvalTasks(context, now);
    const node = context.cluster.localNode;
    const tasks: TrackedTask[] = [];
    const add = (id: string, action: string, description: string, startTime: number, isRunning: () => boolean, options: TrackedTaskOptions = {}) => {
        const numericId = taskNumericId(id);
        if (!Number.isSafeInteger(numericId))
            return;
        tasks.push({
            id: numericId,
            taskId: `${node.id}:${numericId}`,
            node,
            action,
            description,
            startTime,
            cancellable: options.cancellable ?? false,
            cancelled: options.cancelled ?? false,
            ...(options.completion ? { completion: options.completion } : {}),
            isRunning,
            ...(options.cancel ? { cancel: options.cancel } : {}),
            ...(options.status ? { status: options.status } : {}),
            ...(options.response ? { response: options.response } : {}),
            ...(options.error ? { error: options.error } : {}),
            ...(options.persistentResult === undefined ? {} : { persistentResult: options.persistentResult }),
            ...(options.parentTaskId === undefined ? {} : { parentTaskId: options.parentTaskId }),
        });
    };
    for (const task of context.enrichTasks.values()) {
        const isRunning = task.phase === "SCHEDULED" || task.phase === "RUNNING";
        if (isRunning || includeCompleted) {
            add(task.id, "cluster:admin/xpack/enrich/execute", `executing enrich policy [${task.name}]`, task.startTime, () => task.phase === "SCHEDULED" || task.phase === "RUNNING", { completion: task.completion });
        }
    }
    for (const query of context.esqlAsyncQueries.values()) {
        if (query.isRunning || includeCompleted) {
            add(query.id, "indices:data/read/esql", `executing ES|QL query [${query.query}]`, query.startTime, () => query.isRunning, {
                cancellable: query.isRunning,
                cancelled: query.error?.type === "task_cancelled_exception",
                completion: query.completion,
                ...(query.isRunning ? { cancel: () => cancelEsqlQuery(query) } : {}),
            });
        }
    }
    for (const search of context.eqlAsyncSearches.values()) {
        if (search.isRunning || includeCompleted) {
            add(search.id, "indices:data/read/eql", `executing EQL query [${search.options.query}]`, search.startTime, () => search.isRunning, {
                cancellable: search.isRunning,
                cancelled: search.error?.type === "task_cancelled_exception",
                completion: search.completion,
                ...(search.isRunning ? { cancel: () => cancelEqlSearch(search) } : {}),
            });
        }
    }
    for (const task of context.inboundEqlTransportTasks.values()) {
        if (task.isRunning || includeCompleted) {
            add(task.id, "indices:data/read/eql", `executing EQL query [${task.query}]`, task.startTime, () => task.isRunning, {
                cancellable: task.isRunning,
                cancelled: task.abortController.signal.aborted,
                completion: task.completion,
                ...(task.parentTaskId === undefined ? {} : { parentTaskId: task.parentTaskId }),
                ...(task.isRunning ? { cancel: () => cancelInboundEqlTransportTask(task) } : {}),
            });
        }
    }
    for (const task of context.reindexTasks.values()) {
        if (task.running || includeCompleted) {
            add(task.id, "indices:data/write/reindex", task.description, task.startTime, () => task.running, {
                cancellable: task.running,
                cancelled: task.cancelled,
                completion: task.completion,
                status: () => task.progress,
                response: () => task.result,
                error: () => task.error,
                persistentResult: task.retainResult && task.resultPersisted,
                ...(task.running ? { cancel: () => {
                        if (!task.running)
                            return false;
                        task.cancelled = true;
                        signalReindexTaskThrottleWaiters(task);
                        return true;
                    } } : {}),
            });
        }
    }
    for (const task of context.byQueryTasks.values()) {
        if (task.running || includeCompleted) {
            add(task.id, `indices:data/write/${task.operation}/byquery`, task.description, task.startTime, () => task.running, {
                cancellable: task.running,
                cancelled: task.cancelled,
                completion: task.completion,
                status: () => task.progress,
                response: () => task.result,
                error: () => task.error,
                persistentResult: task.retainResult && task.resultPersisted,
                ...(task.parentTaskId === undefined ? {} : { parentTaskId: task.parentTaskId }),
                ...(task.running ? { cancel: () => cancelByQueryTask(task) } : {}),
            });
        }
    }
    if (includeCompleted) {
        for (const task of context.knnEvalTasks.values()) {
            add(task.id, "indices:data/read/search", task.description, task.startTime, () => false);
        }
    }
    return tasks;
}

function taskInfo(task: TrackedTask, now = Date.now(), detailed = true) {
    const elapsed = Math.max(0, now - task.startTime);
    return {
        node: task.node.id,
        id: task.id,
        type: "transport",
        action: task.action,
        ...(detailed ? { description: task.description } : {}),
        start_time_in_millis: task.startTime,
        running_time: `${elapsed}ms`,
        running_time_in_nanos: elapsed * 1_000_000,
        cancellable: task.cancellable,
        cancelled: task.cancelled,
        ...(task.parentTaskId === undefined ? {} : { parent_task_id: task.parentTaskId }),
        headers: {},
        ...(detailed && task.status ? { status: task.status() } : {}),
    };
}

function taskListResponse(tasks: TrackedTask[], groupBy: string, now = Date.now(), detailed = false) {
    if (groupBy === "none")
        return { tasks: tasks.map((task) => taskInfo(task, now, detailed)) };
    if (groupBy === "parents") {
        const grouped: Record<string, ReturnType<typeof taskInfo> & { children: Array<ReturnType<typeof taskInfo>> }> = {};
        for (const task of tasks) {
            if (task.parentTaskId !== undefined)
                continue;
            grouped[task.taskId] = { ...taskInfo(task, now, detailed), children: [] };
        }
        for (const task of tasks) {
            if (task.parentTaskId === undefined)
                continue;
            const parent = grouped[task.parentTaskId];
            if (parent)
                parent.children.push(taskInfo(task, now, detailed));
            else
                grouped[task.taskId] = { ...taskInfo(task, now, detailed), children: [] };
        }
        return { tasks: grouped };
    }
    const nodes: Record<string, { name: string; transport_address: string; host: string; ip: string; roles: string[]; attributes: Record<string, string>; tasks: Record<string, ReturnType<typeof taskInfo>> }> = {};
    for (const task of tasks) {
        const group = nodes[task.node.id] ??= {
            name: task.node.name,
            transport_address: task.node.transportAddress,
            host: task.node.host,
            ip: task.node.ip,
            roles: task.node.roles,
            attributes: task.node.attributes ?? {},
            tasks: {},
        };
        group.tasks[task.taskId] = taskInfo(task, now, detailed);
    }
    return { nodes };
}

async function waitForTasks(tasks: TrackedTask[], timeoutMilliseconds: number|undefined) {
    const completions = tasks.filter((task) => task.isRunning() && task.completion).map((task) => task.completion);
    if (completions.length === 0 || timeoutMilliseconds === undefined || timeoutMilliseconds === 0)
        return;
    const completion = Promise.all(completions).then(() => undefined);
    if (timeoutMilliseconds < 0) {
        await completion;
        return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([completion, new Promise((resolve) => { timer = setTimeout(resolve, timeoutMilliseconds); })]);
    if (timer !== undefined)
        clearTimeout(timer);
}

function emptyEqlResult() {
    return {
        took: 0,
        is_partial: false,
        is_running: false,
        timed_out: false,
        hits: { total: { value: 0, relation: "eq" }, events: [] },
    };
}

function eqlAsyncStatus(search: EqlAsyncSearch) {
    return {
        id: search.id,
        is_partial: search.isRunning,
        is_running: search.isRunning,
        start_time_in_millis: search.startTime,
        expiration_time_in_millis: search.expiresAt,
        ...(search.completionStatus === undefined ? {} : { completion_status: search.completionStatus }),
    };
}

function eqlAsyncResponse(search: EqlAsyncSearch) {
    return {
        ...(search.result ?? emptyEqlResult()),
        ...eqlAsyncStatus(search),
        ...(search.error === undefined ? {} : { error: search.error }),
    };
}

async function dispatchEqlRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[], principal: HttpPrincipal | undefined) {
    pruneEqlAsyncSearches(context);
    if (parts[0] === "_eql") {
        if (parts[1] === "search" && parts[2] === "status" && parts[3] && parts.length === 4 && method === "GET") {
            const search = context.eqlAsyncSearches.get(parts[3]);
            if (search && !(search.retainResult && !search.isRunning)) {
                assertEqlSearchAccess(context, principal, search.ownerUsername, parts[3]);
                sendJson(response, 200, eqlAsyncStatus(search));
                return true;
            }
            if (search)
                await search.persistence;
            const persisted = await readPersistedEqlAsyncRecord(context, parts[3]);
            if (!persisted) {
                context.eqlAsyncSearches.delete(parts[3]);
                throw notFound("resource_not_found_exception", `EQL search [${parts[3]}] not found`);
            }
            const expiresAt = Number(persisted.expiration_time_in_millis);
            if (expiresAt !== Number.MAX_SAFE_INTEGER && expiresAt <= Date.now()) {
                await deletePersistedEqlAsyncResult(context, parts[3]);
                throw notFound("resource_not_found_exception", `EQL search [${parts[3]}] not found`);
            }
            assertEqlSearchAccess(context, principal, typeof persisted.owner_username === "string" ? persisted.owner_username : undefined, parts[3]);
            if (persisted.completed !== true) {
                sendJson(response, 200, await requestEqlAsyncTaskOnOwner(context, parts[3], persisted, "status"));
            }
            else {
                sendJson(response, 200, eqlAsyncStatusFromPersistedResult(parts[3], persisted));
            }
            return true;
        }
        if (parts[1] === "search" && parts[2] && parts.length === 3) {
            const search = context.eqlAsyncSearches.get(parts[2]);
            if (method === "DELETE") {
                if (search) {
                    assertEqlSearchAccess(context, principal, search.ownerUsername, parts[2], true);
                    search.deleted = true;
                    cancelEqlSearch(search);
                    context.eqlAsyncSearches.delete(parts[2]);
                    await deletePersistedEqlAsyncResult(context, parts[2], search);
                }
                else {
                    const persisted = await readPersistedEqlAsyncRecord(context, parts[2]);
                    if (!persisted)
                        throw notFound("resource_not_found_exception", `EQL search [${parts[2]}] not found`);
                    const expiresAt = Number(persisted.expiration_time_in_millis);
                    if (expiresAt !== Number.MAX_SAFE_INTEGER && expiresAt <= Date.now()) {
                        await deletePersistedEqlAsyncResult(context, parts[2]);
                        throw notFound("resource_not_found_exception", `EQL search [${parts[2]}] not found`);
                    }
                    assertEqlSearchAccess(context, principal, typeof persisted.owner_username === "string" ? persisted.owner_username : undefined, parts[2], true);
                    await deletePersistedEqlAsyncResult(context, parts[2]);
                }
                sendJson(response, 200, { acknowledged: true });
                return true;
            }
            if (method === "GET") {
                if (!search || (search.retainResult && !search.isRunning)) {
                    if (search)
                        await search.persistence;
                    const persisted = await readPersistedEqlAsyncRecord(context, parts[2]);
                    if (!persisted) {
                        context.eqlAsyncSearches.delete(parts[2]);
                        throw notFound("resource_not_found_exception", `EQL search [${parts[2]}] not found`);
                    }
                    const expiresAt = Number(persisted.expiration_time_in_millis);
                    if (expiresAt !== Number.MAX_SAFE_INTEGER && expiresAt <= Date.now()) {
                        await deletePersistedEqlAsyncResult(context, parts[2]);
                        throw notFound("resource_not_found_exception", `EQL search [${parts[2]}] not found`);
                    }
                    assertEqlSearchAccess(context, principal, typeof persisted.owner_username === "string" ? persisted.owner_username : undefined, parts[2]);
                    const keepAlive = typeof persisted.keep_alive_millis === "number"
                        ? persisted.keep_alive_millis
                        : 5 * 24 * 60 * 60 * 1_000;
                    const nextKeepAlive = url.searchParams.has("keep_alive")
                        ? eqlDurationMilliseconds(url.searchParams.get("keep_alive"), keepAlive)
                        : keepAlive;
                    const waitMilliseconds = eqlDurationMilliseconds(url.searchParams.get("wait_for_completion_timeout"), -1);
                    const updated = {
                        ...persisted,
                        keep_alive_millis: nextKeepAlive,
                        expiration_time_in_millis: eqlExpirationTime(Date.now(), nextKeepAlive),
                    };
                    if (search) {
                        search.keepAlive = nextKeepAlive;
                        search.expiresAt = Number(updated.expiration_time_in_millis);
                    }
                    await writeDocumentOnPrimary(context, EQL_ASYNC_RESULTS_INDEX, eqlAsyncDocumentId(parts[2], persisted), undefined, "PUT", "_doc", updated);
                    if (persisted.completed !== true) {
                        const routed = await requestEqlAsyncTaskOnOwner(context, parts[2], updated, "get", {
                            wait_for_completion_timeout_millis: waitMilliseconds,
                            keep_alive_millis: nextKeepAlive,
                        });
                        sendJson(response, 200, routed);
                    }
                    else {
                        sendJson(response, 200, eqlAsyncResponseFromPersistedResult(parts[2], updated));
                    }
                    return true;
                }
                assertEqlSearchAccess(context, principal, search.ownerUsername, parts[2]);
                const keepAliveValue = url.searchParams.get("keep_alive");
                if (keepAliveValue !== null)
                    search.keepAlive = eqlDurationMilliseconds(keepAliveValue, search.keepAlive);
                search.expiresAt = eqlExpirationTime(Date.now(), search.keepAlive);
                const waitMilliseconds = eqlDurationMilliseconds(url.searchParams.get("wait_for_completion_timeout"), -1);
                if (waitMilliseconds < 0)
                    await search.completion;
                else if (waitMilliseconds > 0 && search.isRunning) {
                    let timer: ReturnType<typeof setTimeout> | undefined;
                    await Promise.race([
                        search.completion,
                        new Promise((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
                    ]);
                    if (timer !== undefined)
                        clearTimeout(timer);
                }
                if (!search.isRunning && search.retainResult)
                    await persistEqlAsyncResult(context, search);
                sendJson(response, 200, eqlAsyncResponse(search));
                return true;
            }
        }
        throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
    }
    if (parts.length !== 3 || parts[1] !== "_eql" || parts[2] !== "search" || !["GET", "POST"].includes(method))
        return false;
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const query = body.query ?? url.searchParams.get("query");
    if (typeof query !== "string" || query.trim().length === 0)
        throw badRequest("EQL request requires a non-empty [query]");
    validateEqlQuery(query);
    const size = eqlIntegerOption("size", body, 10, 0);
    const fetchSize = eqlIntegerOption("fetch_size", body, 1_000, 2);
    const maxSamplesPerKey = eqlIntegerOption("max_samples_per_key", body, 1, 1);
    if (body.filter !== undefined && !asObject(body.filter) && !Array.isArray(body.filter))
        throw badRequest("EQL [filter] must be a query object or an array of query objects");
    if (body.fields !== undefined && !Array.isArray(body.fields) && !asObject(body.fields) && typeof body.fields !== "string") {
        throw badRequest("EQL [fields] must be a field name or an array of fields");
    }
    const runtimeMappings = body.runtime_mappings === undefined ? undefined : asObject(body.runtime_mappings);
    if (body.runtime_mappings !== undefined && !runtimeMappings)
        throw badRequest("EQL [runtime_mappings] must be an object");
    const caseSensitive = eqlBooleanOption("case_sensitive", body, url, false);
    const keepOnCompletion = eqlBooleanOption("keep_on_completion", body, url, false);
    const ccsMinimizeRoundtrips = eqlBooleanOption("ccs_minimize_roundtrips", body, url, true);
    const allowNoIndices = eqlBooleanOption("allow_no_indices", body, url, true);
    const indexOptions = resolveRequestIndexOptions(url, false, { ignoreUnavailable: true });
    indexOptions.allowNoIndices = allowNoIndices;
    const allowPartialSearchResults = eqlBooleanOption("allow_partial_search_results", body, url, true);
    const allowPartialSequenceResults = eqlBooleanOption("allow_partial_sequence_results", body, url, false);
    const resultPosition = body.result_position ?? "tail";
    if (resultPosition !== "head" && resultPosition !== "tail")
        throw badRequest("EQL [result_position] must be [head] or [tail]");
    const keepAlive = eqlKeepAliveMilliseconds(body.keep_alive ?? url.searchParams.get("keep_alive"), 5 * 24 * 60 * 60 * 1_000);
    const waitMilliseconds = eqlDurationMilliseconds(body.wait_for_completion_timeout ?? url.searchParams.get("wait_for_completion_timeout"), -1);
    const options: EqlSearchOptions = {
        query,
        size,
        fetch_size: fetchSize,
        max_samples_per_key: maxSamplesPerKey,
        case_sensitive: caseSensitive,
        result_position: resultPosition,
        allow_no_indices: allowNoIndices,
        index_options: indexOptions,
        allow_partial_search_results: allowPartialSearchResults,
        allow_partial_sequence_results: allowPartialSequenceResults,
        ccs_minimize_roundtrips: ccsMinimizeRoundtrips,
        ...(typeof body.event_category_field === "string" ? { event_category_field: body.event_category_field } : {}),
        ...(typeof body.timestamp_field === "string" ? { timestamp_field: body.timestamp_field } : {}),
        ...(typeof body.tiebreaker_field === "string" ? { tiebreaker_field: body.tiebreaker_field } : {}),
        ...(body.filter === undefined ? {} : { filter: body.filter }),
        ...(body.fields === undefined ? {} : { fields: body.fields }),
        ...(runtimeMappings === undefined ? {} : { runtime_mappings: runtimeMappings }),
    };
    const startTime = Date.now();
    let complete = () => { };
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const documentId = randomUUID();
    const ownerNodeId = context.cluster.localNode.id;
    const numericTaskId = taskNumericId(documentId);
    const search: EqlAsyncSearch = {
        id: encodeEqlAsyncExecutionId(documentId, ownerNodeId, numericTaskId),
        documentId,
        ownerNodeId,
        taskNumericId: numericTaskId,
        ...(principal ? { ownerUsername: principalIdentity(principal) } : {}),
        indices: parts[0]!,
        options,
        abortController: new AbortController(),
        isRunning: true,
        isStopped: false,
        startTime,
        expiresAt: eqlExpirationTime(startTime, keepAlive),
        keepAlive,
        completion,
        complete,
        retainResult: keepOnCompletion,
        persistence: Promise.resolve(),
        deleted: false,
    };
    context.eqlAsyncSearches.set(search.id, search);
    setImmediate(async () => {
        if (search.isStopped)
            return;
        try {
            const result = await executeEqlWithShardFanOut(context, search.indices, search.options, search.abortController.signal, waitMilliseconds < 0);
            if (!search.isStopped) {
                search.result = result;
                search.completionStatus = 200;
            }
        }
        catch (error) {
            if (!search.isStopped) {
                search.error = error instanceof ApiError
                    ? { type: error.type, reason: error.message }
                    : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
                search.completionStatus = error instanceof ApiError ? error.statusCode : 500;
            }
        }
        finally {
            if (!search.isStopped) {
                search.isRunning = false;
                search.completionTime = Date.now();
                search.expiresAt = eqlExpirationTime(search.completionTime, search.keepAlive);
            }
            if (search.retainResult && !search.deleted) {
                try {
                    await persistEqlAsyncResult(context, search);
                }
                catch (error) {
                    search.error = error instanceof ApiError
                        ? { type: error.type, reason: error.message }
                        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
                    search.completionStatus = error instanceof ApiError ? error.statusCode : 500;
                    delete search.result;
                }
            }
            search.complete();
        }
    });
    let timedOut = waitMilliseconds === 0;
    if (waitMilliseconds < 0) {
        await completion;
    }
    else if (waitMilliseconds > 0) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        await Promise.race([
            completion,
            new Promise((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
        ]);
        if (timer !== undefined)
            clearTimeout(timer);
        timedOut = search.isRunning || (search.completionTime !== undefined && search.completionTime - startTime > waitMilliseconds);
    }
    if (search.error && (!search.isRunning || timedOut)) {
        context.eqlAsyncSearches.delete(search.id);
        if (search.retainResult)
            await deletePersistedEqlAsyncResult(context, search.id, search);
        sendJson(response, search.completionStatus ?? 500, { error: search.error, status: search.completionStatus ?? 500 });
        return true;
    }
    if (!search.isRunning && !keepOnCompletion && !timedOut) {
        context.eqlAsyncSearches.delete(search.id);
        sendJson(response, 200, search.result ?? emptyEqlResult());
        return true;
    }
    search.retainResult = true;
    await persistEqlAsyncResult(context, search);
    sendJson(response, 200, eqlAsyncResponse(search));
    return true;
}

function remoteEsqlSourceTarget(context: HttpContext, source: string) {
    for (const alias of context.remoteClusters.remoteClusterAliases()) {
        const prefix = `${alias}:`;
        if (!source.startsWith(prefix))
            continue;
        const pattern = source.slice(prefix.length);
        if (pattern.length > 0)
            return { alias, pattern };
    }
    return undefined;
}

async function readRemoteEsqlDataset(context: HttpContext, principal: HttpPrincipal | undefined, alias: string, pattern: string, maxRows: number, metadataFields: string[]) {
    const cluster = await context.remoteClusters.resolveCluster(alias, undefined, 30_000);
    if (cluster.connected !== true) {
        if (cluster.skip_unavailable === true)
            return { columns: [], rows: [], metadataFields };
        throw new ApiError(502, "remote_cluster_not_connected_exception", typeof cluster.error === "string" ? cluster.error : `remote cluster [${alias}] is not connected`);
    }
    const resolved = await context.remoteClusters.resolveIndex(alias, [pattern], {
        allowNoIndices: true,
        ignoreUnavailable: true,
        expandOpen: true,
        expandClosed: true,
        expandHidden: true,
    });
    const indexNames = new Set([
        ...resolved.indices.map(({ name }) => name),
        ...resolved.aliases.flatMap(({ indices }) => indices),
        ...resolved.data_streams.flatMap(({ backing_indices }) => backing_indices),
    ]);
    const indices = indexNames.size === 0
        ? []
        : await context.remoteClusters.readIndexMetadataMatches(alias, [...indexNames]);
    if (indices.length === 0)
        throw notFound("index_not_found_exception", `no such index [${alias}:${pattern}]`);
    const closedIndex = indices.find((index) => index.state === "closed");
    if (closedIndex)
        throw new ApiError(400, "index_closed_exception", `index [${alias}:${closedIndex.name}] is closed`);
    if (context.securityEnabled && principal && principal.authenticationType !== "internal") {
        const aliasesByIndex = new Map();
        for (const resolvedAlias of resolved.aliases) {
            for (const name of resolvedAlias.indices) {
                const aliases = aliasesByIndex.get(name) ?? [];
                aliases.push(resolvedAlias.name);
                aliasesByIndex.set(name, aliases);
            }
        }
        for (const index of indices) {
            const resolvedIndex = resolved.indices.find((entry) => entry.name === index.name);
            const dataStreamNames = resolved.data_streams
                .filter((stream) => stream.backing_indices.includes(index.name))
                .map((stream) => stream.name);
            const privilegeNames = [
                index.name,
                ...Object.keys(index.aliases),
                ...(resolvedIndex?.aliases ?? []),
                ...(aliasesByIndex.get(index.name) ?? []),
                ...dataStreamNames,
            ];
            if (!privilegeNames.some((name) => principalHasRemoteIndexPrivilege(principal, alias, name, "read"))) {
                throw securityException("action requires remote index privilege [read] for the requested remote indices", 403);
            }
        }
    }
    const columnTypes = new Map();
    for (const index of indices) {
        for (const column of esqlColumnsForMappings(index.mappings)) {
            if (!columnTypes.has(column.name))
                columnTypes.set(column.name, column.type);
        }
    }
    const rows = [];
    for (const index of indices) {
        const hits = await context.remoteClusters.readIndexDocuments(alias, index.name, Math.max(1, maxRows - rows.length));
        if (rows.length + hits.length > maxRows) {
            throw badRequest(`ES|QL source [${alias}:${pattern}] exceeds the maximum row count [${maxRows}]`);
        }
        const indexModeValue = index.settings["index.mode"]
            ?? asObject(index.settings.index)?.mode;
        const indexMode = typeof indexModeValue === "string" ? indexModeValue : "standard";
        for (const hit of hits) {
            const row = structuredClone(hit.source);
            const remoteIndexName = `${alias}:${hit.index}`;
            if (metadataFields.includes("_id"))
                row._id = hit.id;
            if (metadataFields.includes("_index"))
                row._index = remoteIndexName;
            if (metadataFields.includes("_score"))
                row._score = hit.score;
            if (metadataFields.includes("_version"))
                row._version = hit.version;
            if (metadataFields.includes("_source"))
                row._source = structuredClone(hit.source);
            if (metadataFields.includes("_ignored"))
                row._ignored = [];
            if (metadataFields.includes("_index_mode"))
                row._index_mode = indexMode;
            if (metadataFields.includes("_tsid"))
                row._tsid = null;
            if (metadataFields.includes("_size"))
                row._size = null;
            if (metadataFields.includes("_class"))
                row._class = "index";
            if (metadataFields.includes("_name"))
                row._name = remoteIndexName;
            for (const field of metadataFields) {
                if (field.startsWith("_file."))
                    row[field] = null;
            }
            attachEsqlFederationSourceContext(row, remoteIndexName, hit.id, {
                mappings: index.mappings,
                settings: index.settings,
            });
            rows.push(row);
        }
    }
    return {
        columns: [...columnTypes].map(([name, type]) => ({ name, type })),
        rows,
        metadataFields,
    };
}

async function submitEsqlQuery(context: HttpContext, request: IncomingMessage, response: ServerResponse, url: URL, asynchronous: boolean, principal: HttpPrincipal | undefined) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const queryText = body.query ?? url.searchParams.get("query");
    if (typeof queryText !== "string" || queryText.trim().length === 0)
        throw badRequest("ES|QL request requires a non-empty [query]");
    if (body.params !== undefined && !Array.isArray(body.params) && !asObject(body.params)) {
        throw badRequest("ES|QL [params] must be an array or object");
    }
    if (body.filter !== undefined && !asObject(body.filter))
        throw badRequest("ES|QL [filter] must be an object");
    const settings = body.settings === undefined ? undefined : asObject(body.settings);
    if (body.settings !== undefined && !settings)
        throw badRequest("ES|QL [settings] must be an object");
    if (body.time_zone !== undefined && typeof body.time_zone !== "string")
        throw badRequest("ES|QL [time_zone] must be a string");
    if (settings?.time_zone !== undefined && typeof settings.time_zone !== "string")
        throw badRequest("ES|QL [settings.time_zone] must be a string");
    if (typeof body.time_zone === "string" && typeof settings?.time_zone === "string" && body.time_zone !== settings.time_zone) {
        throw badRequest("ES|QL [time_zone] and [settings.time_zone] must have the same value");
    }
    const timeZone = typeof body.time_zone === "string" ? body.time_zone
        : typeof settings?.time_zone === "string" ? settings.time_zone
            : url.searchParams.get("time_zone") ?? undefined;
    const { format, delimiter, header } = esqlResponseFormat(request, url, body);
    const columnar = esqlBooleanOption("columnar", body, url, false);
    const dropNullColumns = esqlBooleanOption("drop_null_columns", body, url, false);
    const profile = esqlBooleanOption("profile", body, url, false);
    const allowPartialResults = esqlBooleanOption("allow_partial_results", body, url, true);
    const includeExecutionMetadata = esqlBooleanOption("include_execution_metadata", body, url, false);
    if (columnar && !["json", "yaml", "cbor", "smile"].includes(format))
        throw badRequest("ES|QL columnar results require JSON, YAML, CBOR, or SMILE format");
    const options: EsqlExecutionOptions = {
        ...(body.params === undefined ? {} : { params: body.params }),
        ...(body.filter === undefined ? {} : { filter: body.filter }),
        profile,
        includeExecutionMetadata,
        ...(timeZone === undefined ? {} : { timeZone }),
        ...(typeof body.include_frozen === "boolean" ? { includeFrozen: body.include_frozen } : {}),
        allowPartialResults,
        rerankEnabled: context.engine.getEffectiveClusterSetting("esql.command.rerank.enabled") !== false,
        rerankLimit: Number(context.engine.getEffectiveClusterSetting("esql.command.rerank.limit") ?? 1_000),
        executeRerank: (inferenceId: string, query: string, input: string[], timeoutMs: number) => executeEsqlRerank(context.engine, inferenceId, query, input, timeoutMs),
        completionEnabled: context.engine.getEffectiveClusterSetting("esql.command.completion.enabled") !== false,
        completionLimit: Number(context.engine.getEffectiveClusterSetting("esql.command.completion.limit") ?? 100),
        executeCompletion: (inferenceId: string, input: string, timeoutMs: number) => executeEsqlCompletion(context.engine, inferenceId, input, timeoutMs),
        executeTextEmbedding: (inferenceId: string, input: string, timeoutMs: number) => executeEsqlTextEmbedding(context.engine, inferenceId, input, timeoutMs),
        executeEmbedding: (inferenceId, inputType, input, timeoutMs) => executeEsqlEmbedding(context.engine, inferenceId, inputType, input, timeoutMs),
        executeDenseVector: (inferenceId, inputType, inputs, timeoutMs) => executeEsqlDenseVector(context.engine, inferenceId, inputType, inputs, timeoutMs),
        resolveInferenceSimilarity: (inferenceId: string) => {
            const endpoint = context.engine.getInferenceEndpoints().find((candidate) => candidate.inference_id === inferenceId);
            for (const settings of [endpoint?.service_settings, endpoint?.task_settings]) {
                const similarity = settings?.similarity;
                if (typeof similarity === "string" && similarity.length > 0)
                    return similarity.toLocaleLowerCase("en-US");
            }
            return undefined;
        },
        executeSemanticTextInference: async (inferenceId: string, input: string, timeoutMs: number) => {
            const vector = (await executeSemanticTextInference(context.engine, inferenceId, [input], "search", timeoutMs))[0];
            if (!vector) throw badRequest("semantic text inference returned no vectors");
            return vector;
        },
        semanticTextDefaultInferenceId: DEFAULT_SEMANTIC_TEXT_INFERENCE_ID,
        maxFillNullFields: Number(context.engine.getEffectiveClusterSetting("esql.query.max_fillnull_fields") ?? 1_000),
        maxBranchCountPerMerge: Number(context.engine.getEffectiveClusterSetting("esql.query.max_branch_count_per_merge") ?? 8),
        metricsInfoMaxTimeRange: context.engine.getEffectiveClusterSetting("esql.query.metrics_info_max_time_range") ?? "1d",
        buildInfo: {
            version: ELASTICSEARCH_VERSION_INFO.number,
            date: new Date(0).toISOString(),
            hash: "typescript-source",
        },
        loadPrometheusPoints: (indexSelector: string, filter: unknown) => readPrometheusPoints(context.engine, indexSelector, filter),
        loadDataset: async (name, maxRows, partitionPredicate, metadataFields = []) => {
            const resources = context.engine.getEsqlDatasetForExecution(name);
            if (resources) {
                return readEsqlS3Dataset(name, resources.dataset, resources.dataSource, context.esqlExternalAllowedEndpointHosts, maxRows, context.engine.getEffectiveClusterSetting("esql.external.managed_identity.enabled") === true, partitionPredicate, context.esqlExternalSchemaMaxFields, metadataFields);
            }
            const remoteSource = remoteEsqlSourceTarget(context, name);
            if (!remoteSource)
                return undefined;
            return readRemoteEsqlDataset(context, principal, remoteSource.alias, remoteSource.pattern, maxRows, metadataFields);
        },
    };
    if (!asynchronous) {
        const result = prepareEsqlResult(await executeEsql(context.engine, queryText, options), columnar, dropNullColumns);
        sendEsqlResult(response, result, format, delimiter, header);
        return;
    }
    if (body.keep_on_completion !== undefined && typeof body.keep_on_completion !== "boolean") {
        throw badRequest("ES|QL [keep_on_completion] must be a boolean");
    }
    const startTime = Date.now();
    const keepAlive = sqlDurationMilliseconds(body.keep_alive, 5 * 24 * 60 * 60 * 1_000);
    const keepOnCompletion = body.keep_on_completion ?? false;
    let complete = () => { };
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const state: EsqlAsyncQuery = {
        id: randomUUID(),
        ...(principal ? { ownerUsername: principalIdentity(principal) } : {}),
        query: queryText,
        isRunning: true,
        isStopped: false,
        keepOnCompletion,
        columnar,
        dropNullColumns,
        keepAlive,
        startTime,
        expiresAt: eqlExpirationTime(startTime, keepAlive),
        completion,
        complete,
    };
    context.esqlAsyncQueries.set(state.id, state);
    setImmediate(async () => {
        if (state.isStopped)
            return;
        try {
            state.result = await executeEsql(context.engine, queryText, options);
        }
        catch (error) {
            state.error = error instanceof ApiError
                ? { type: error.type, reason: error.message }
                : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
            state.errorStatusCode = error instanceof ApiError ? error.statusCode : 500;
        }
        finally {
            if (state.isRunning) {
                state.isRunning = false;
                state.completionTime = Date.now();
                state.expiresAt = state.completionTime + keepAlive;
                state.complete();
            }
        }
    });
    const waitMilliseconds = sqlDurationMilliseconds(body.wait_for_completion_timeout ?? url.searchParams.get("wait_for_completion_timeout"), 1_000);
    if (waitMilliseconds > 0) {
        await Promise.race([completion, new Promise((resolve) => { setTimeout(resolve, waitMilliseconds); })]);
    }
    if (!state.isRunning && !keepOnCompletion)
        context.esqlAsyncQueries.delete(state.id);
    if (state.result)
        setEsqlWarningHeaders(response, state.result.warnings);
    if (!state.isRunning && !keepOnCompletion) {
        if (state.error) {
            sendJson(response, state.errorStatusCode ?? 500, { error: state.error, status: state.errorStatusCode ?? 500 });
            return;
        }
        if (!state.result)
            throw new ApiError(500, "internal_server_error", "ES|QL query completed without a result");
        sendEsqlResult(response, prepareEsqlResult(state.result, columnar, dropNullColumns), format, delimiter);
        return;
    }
    response.setHeader("X-Elasticsearch-Async-Id", state.id);
    response.setHeader("X-Elasticsearch-Async-Is-Running", String(state.isRunning));
    if (state.isRunning && !["json", "yaml"].includes(format))
        sendText(response, 200, "", format === "csv" ? `text/csv; charset=utf-8; header=${header ? "present" : "absent"}` : format === "tsv" ? "text/tab-separated-values; charset=utf-8" : format === "md" ? "text/markdown; charset=utf-8" : format === "arrow" ? "application/vnd.apache.arrow.stream" : "text/plain; charset=utf-8");
    else if (!state.isRunning && state.result && !state.error)
        sendEsqlResult(response, prepareEsqlResult(state.result, columnar, dropNullColumns), format, delimiter, header);
    else
        sendJson(response, 200, esqlAsyncStatus(state));
}

async function dispatchEsqlRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[], principal: HttpPrincipal | undefined) {
    if (parts[0] !== "_query")
        return false;
    const [, operation, id, action] = parts;
    pruneEsqlAsyncQueries(context);
    if (parts.length === 1 && method === "POST") {
        await submitEsqlQuery(context, request, response, url, false, principal);
        return true;
    }
    if (operation === "async" && parts.length === 2 && method === "POST") {
        await submitEsqlQuery(context, request, response, url, true, principal);
        return true;
    }
    if (operation === "async" && id && parts.length === 3 && (method === "GET" || method === "DELETE")) {
        const query = context.esqlAsyncQueries.get(id);
        if (query)
            assertSqlSearchAccess(context, principal, query.ownerUsername);
        if (method === "DELETE") {
            if (query?.isRunning) {
                query.isStopped = true;
                query.isRunning = false;
                query.completionTime = Date.now();
                query.complete();
            }
            sendJson(response, 200, { acknowledged: context.esqlAsyncQueries.delete(id) });
            return true;
        }
        if (!query)
            throw notFound("resource_not_found_exception", `No ES|QL query found for id [${id}]`);
        const keepAlive = url.searchParams.get("keep_alive");
        if (keepAlive !== null)
            query.expiresAt = Date.now() + sqlDurationMilliseconds(keepAlive, 5 * 24 * 60 * 60 * 1_000);
        const { format, delimiter, header } = esqlResponseFormat(request, url, {});
        if (query.result)
            setEsqlWarningHeaders(response, query.result.warnings);
        if (query.result && !query.error) {
            const result = prepareEsqlResult(query.result, format === "arrow" ? false : query.columnar, query.dropNullColumns);
            response.setHeader("X-Elasticsearch-Async-Id", query.id);
            response.setHeader("X-Elasticsearch-Async-Is-Running", String(query.isRunning));
            if (["csv", "tsv", "txt", "md", "arrow"].includes(format))
                sendEsqlResult(response, result, format, delimiter, header);
            else
                sendJson(response, 200, { ...esqlAsyncStatus(query), ...esqlResultWithoutWarnings(result) });
        }
        else
            sendJson(response, 200, esqlAsyncStatus(query));
        return true;
    }
    if (operation === "async" && id && action === "stop" && parts.length === 4 && method === "POST") {
        const query = context.esqlAsyncQueries.get(id);
        if (query)
            assertSqlSearchAccess(context, principal, query.ownerUsername, true);
        const acknowledged = query?.isRunning ?? false;
        if (query && query.isRunning) {
            query.isStopped = true;
            query.isRunning = false;
            query.error = { type: "task_cancelled_exception", reason: "ES|QL query was stopped" };
            query.completionTime = Date.now();
            query.expiresAt = query.completionTime + query.keepAlive;
            query.complete();
        }
        sendJson(response, 200, { acknowledged });
        return true;
    }
    if (operation === "data_source" || operation === "dataset" || operation === "view") {
        const kind: EsqlResourceKind = operation;
        const collectionKey = kind === "data_source" ? "data_sources" : `${kind}s`;
        if (parts.length === 2 && method === "GET") {
            sendJson(response, 200, { [collectionKey]: context.engine.listEsqlResources(kind) });
            return true;
        }
        if (id && parts.length === 3) {
            if (method === "GET") {
                const patterns = id.split(",").map((pattern) => pattern.trim()).filter(Boolean);
                const resources = patterns.some((pattern) => pattern.includes("*") || pattern.includes("?"))
                    ? context.engine.listEsqlResources(kind, id)
                    : patterns.map((name) => context.engine.getEsqlResource(kind, name));
                sendJson(response, 200, { [collectionKey]: resources });
                return true;
            }
            if (method === "PUT") {
                const definition = parseEsqlResourceDefinition(kind, id, await readJson(request, context.maxRequestBytes));
                sendJson(response, 200, await context.engine.putEsqlResource(kind, id, definition));
                return true;
            }
            if (method === "DELETE") {
                await context.engine.deleteEsqlResources(kind, id);
                sendJson(response, 200, { acknowledged: true });
                return true;
            }
        }
    }
    if (operation === "queries" && parts.length === 2 && method === "GET") {
        const queries = [...context.esqlAsyncQueries.values()].filter((query) => query.isRunning).map((query) => ({
            id: query.id,
            query: query.query,
            status: "running",
            start_time_in_millis: query.startTime,
        }));
        sendJson(response, 200, { queries });
        return true;
    }
    if (operation === "queries" && id && parts.length === 3 && method === "GET") {
        const query = context.esqlAsyncQueries.get(id);
        if (!query)
            throw notFound("resource_not_found_exception", `No ES|QL query found for id [${id}]`);
        sendJson(response, 200, {
            id: query.id,
            query: query.query,
            status: query.isRunning ? "running" : query.error ? (query.isStopped ? "stopped" : "failed") : "completed",
            is_running: query.isRunning,
            start_time_in_millis: query.startTime,
            ...(query.completionTime === undefined ? {} : { completion_time_in_millis: query.completionTime }),
            ...(query.error ? { error: query.error } : {}),
        });
        return true;
    }
    return false;
}

function parseRankEvaluationMetric(value: unknown) {
    const metric = asObject(value);
    if (!metric)
        throw badRequest("rank evaluation requires a metric object");
    const entries = Object.entries(metric);
    if (entries.length !== 1)
        throw badRequest("rank evaluation metric must define exactly one metric");
    const [rawName, rawOptions] = entries[0]!;
    const supported = ["precision", "recall", "mean_reciprocal_rank", "dcg", "expected_reciprocal_rank"];
    if (!supported.includes(rawName))
        throw badRequest(`unknown rank evaluation metric [${rawName}]`);
    const name = rawName as import("../core/rank-eval.js").RankEvaluationMetricName;
    const options = asObject(rawOptions);
    if (!options)
        throw badRequest(`rank evaluation metric [${name}] must be an object`);
    const allowedOptions: Record<string, string[]> = {
        precision: ["k", "relevant_rating_threshold", "ignore_unlabeled"],
        recall: ["k", "relevant_rating_threshold"],
        mean_reciprocal_rank: ["k", "relevant_rating_threshold"],
        dcg: ["k", "normalize", "unknown_doc_rating"],
        expected_reciprocal_rank: ["k", "maximum_relevance", "unknown_doc_rating"],
    };
    for (const option of Object.keys(options)) {
        if (!allowedOptions[name]!.includes(option))
            throw badRequest(`unknown option [${option}] for rank evaluation metric [${name}]`);
    }
    const integerOption = (key: string, fallback: number, minimum: number) => {
        const option = options[key];
        if (option === undefined)
            return fallback;
        if (typeof option !== "number" || !Number.isInteger(option))
            throw badRequest(`rank evaluation metric [${name}] option [${key}] must be an integer`);
        if (option < minimum)
            throw badRequest(`rank evaluation metric [${name}] option [${key}] must be at least [${minimum}]`);
        if (option > 2147483647)
            throw badRequest(`rank evaluation metric [${name}] option [${key}] must fit a signed 32-bit integer`);
        return option;
    };
    const parsed: { k: number; relevant_rating_threshold?: number; ignore_unlabeled?: boolean; normalize?: boolean; maximum_relevance?: number; unknown_doc_rating?: number } = {
        k: integerOption("k", 10, 1),
    };
    if (["precision", "recall", "mean_reciprocal_rank"].includes(name)) {
        parsed.relevant_rating_threshold = integerOption("relevant_rating_threshold", 1, 0);
    }
    if (name === "precision") {
        const ignoreUnlabeled = options.ignore_unlabeled;
        if (ignoreUnlabeled !== undefined && typeof ignoreUnlabeled !== "boolean") {
            throw badRequest("rank evaluation metric [precision] option [ignore_unlabeled] must be a boolean");
        }
        parsed.ignore_unlabeled = ignoreUnlabeled ?? false;
    }
    if (name === "dcg") {
        const normalize = options.normalize;
        if (normalize !== undefined && typeof normalize !== "boolean")
            throw badRequest("rank evaluation metric [dcg] option [normalize] must be a boolean");
        parsed.normalize = normalize ?? false;
    }
    if (name === "expected_reciprocal_rank") {
        if (options.maximum_relevance === undefined)
            throw badRequest("rank evaluation metric [expected_reciprocal_rank] requires [maximum_relevance]");
        parsed.maximum_relevance = integerOption("maximum_relevance", 1, 0);
    }
    if (options.unknown_doc_rating !== undefined) {
        if (!["dcg", "expected_reciprocal_rank"].includes(name)) {
            throw badRequest(`rank evaluation metric [${name}] does not support [unknown_doc_rating]`);
        }
        parsed.unknown_doc_rating = integerOption("unknown_doc_rating", 0, -2147483648);
    }
    return { name, options: parsed };
}

function parseTermVectorOptions(bodyValue: unknown, url: URL) {
    const body = asObject(bodyValue) ?? {};
    const booleanOption = (name: string) => {
        if (typeof body[name] === "boolean")
            return body[name];
        const queryValue = url.searchParams.get(name);
        if (queryValue === "true")
            return true;
        if (queryValue === "false")
            return false;
        return undefined;
    };
    const fields = body.fields ?? url.searchParams.get("fields") ?? undefined;
    const routing = body.routing ?? url.searchParams.get("routing") ?? undefined;
    const options: Record<string, unknown> = {
        ...(typeof fields === "string" || Array.isArray(fields) ? { fields: fields } : {}),
        ...(typeof routing === "string" || Array.isArray(routing) ? { routing: routing } : {}),
        ...(asObject(body.per_field_analyzer) ? { per_field_analyzer: asObject(body.per_field_analyzer) } : {}),
        ...(asObject(body.filter) ? { filter: asObject(body.filter) } : {}),
    };
    for (const name of ["offsets", "positions", "payloads", "term_statistics", "field_statistics"]) {
        const value = booleanOption(name);
        if (value !== undefined)
            options[name] = value;
    }
    return options;
}

function parseTemplateRequestFromUrl(url: URL) {
    const request: Record<string, unknown> = {};
    for (const name of ["id", "file"]) {
        const value = url.searchParams.get(name);
        if (value !== null)
            request[name] = value;
    }
    for (const name of ["params", "source"]) {
        const value = url.searchParams.get(name);
        if (value === null)
            continue;
        try {
            request[name] = JSON.parse(value);
        }
        catch {
            if (name === "source")
                request.source = value;
            else
                throw badRequest("template params must contain valid JSON");
        }
    }
    return request;
}

async function handleAsyncSearchSubmit(context: HttpContext, request: IncomingMessage, response: ServerResponse, patterns: string|undefined, url: URL, principal: HttpPrincipal | undefined) {
    const body = await readJson(request, context.maxRequestBytes);
    const searchRequest = parseSearchRequest(body, url);
    authorizeGeoShapeReferences(context, principal, searchRequest);
    const result = await context.engine.submitAsyncSearch(patterns, searchRequest, {
        waitForCompletionTimeout: url.searchParams.get("wait_for_completion_timeout") ?? undefined,
        keepAlive: url.searchParams.get("keep_alive") ?? undefined,
        keepOnCompletion: url.searchParams.get("keep_on_completion") === "true",
    });
    sendJson(response, 200, presentAsyncSearch(result, searchRequest, url));
}

function presentAsyncSearch(result: Record<string, unknown>, request: SearchRequest | undefined, url: URL) {
    const searchResponse = asObject(result.response);
    const hits = asObject(searchResponse?.hits);
    if (!searchResponse || !Array.isArray(hits?.hits))
        return redactWatcherHistoryPayload(result);
    return redactWatcherHistoryPayload({ ...result, response: presentSearchResult(searchResponse as unknown as SearchResult, request, url) });
}

function bulkError(error: unknown) {
    if (error instanceof ApiError)
        return {
            type: error.type,
            reason: error.message,
            status: error.statusCode,
            ...(error.failureStore === undefined ? {} : { failure_store: error.failureStore }),
        };
    return { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error), status: 500 };
}

function bulkItem(action: string, value: unknown) {
    const result = asObject(value) ?? {};
    const status = result.result === "created" ? 201 : result.result === "not_found" ? 404 : 200;
    return { [action]: { ...result, status } };
}

const BULK_ACTIONS = new Set(["index", "create", "update", "delete"]);

/**
 * Parses every action line, and validates every update body, before the first item runs.
 * Elasticsearch rejects a malformed bulk request as a whole, so none of its items may be applied
 * when a later line turns out to be invalid. Document lines of index and create actions are
 * parsed per item instead, where a syntax error fails only that item.
 */
function parseBulkActionLines(lines: string[], defaultIndex: string|undefined): Map<number, Record<string, unknown>> {
    const actions = new Map<number, Record<string, unknown>>();
    let position = 0;
    while (position < lines.length) {
        const actionPosition = position++;
        let actionLine;
        try {
            actionLine = asObject(JSON.parse(lines[actionPosition]!));
        }
        catch {
            actionLine = undefined;
        }
        if (!actionLine)
            throw badRequest("bulk body must contain newline-delimited JSON action and document lines");
        const [action, rawMetadata] = Object.entries(actionLine)[0] ?? [];
        if (action === undefined || !BULK_ACTIONS.has(action)) {
            throw badRequest(`Malformed action/metadata line [${actionPosition + 1}], expected one of [create, delete, index, update] but found [${action ?? ""}]`);
        }
        const metadata = asObject(rawMetadata) ?? {};
        if (!String(metadata._index ?? defaultIndex ?? ""))
            throw badRequest("bulk action requires an index name");
        if (action !== "delete") {
            const sourcePosition = position++;
            if (sourcePosition >= lines.length)
                throw badRequest(`bulk [${action}] action is missing its document line`);
            if (action === "update") {
                try {
                    JSON.parse(lines[sourcePosition]!);
                }
                catch {
                    throw badRequest("bulk document line must contain valid JSON");
                }
            }
        }
        actions.set(actionPosition, actionLine);
    }
    return actions;
}

async function handleBulk(context: HttpContext, request: IncomingMessage, response: ServerResponse, defaultIndex: string|undefined, url: URL) {
    const bytes = await readBody(request, context.maxRequestBytes);
    const lines = bytes.toString("utf8").split("\n").filter((line) => line.trim().length > 0);
    const actionLines = parseBulkActionLines(lines, defaultIndex);
    const items: Array<Record<string, Record<string, unknown>>> = [];
    const vectorRefreshIndices = new Set<string>();
    let errors = false;
    let position = 0;
    let itemsSinceYield = 0;
    const startedAt = performance.now();
    const traceBulk = process.env.ELASTICSEARCH_TS_BULK_TIMING === "1";
    let processingFinishedAt: number | undefined;
    const durableItemPositions = new Map<number, NonNullable<ReturnType<typeof getShardWriteTarget>>>();
    const trackShardWrite = (result: object) => {
        const target = getShardWriteTarget(result);
        if (target) durableItemPositions.set(items.length - 1, target);
    };
    const markDurableItemFailures = (error: ShardWriteBatchFlushError) => {
        if (durableItemPositions.size === 0) return;
        const failures = new Map(error.failures.map((failure) => [`${failure.indexUuid}:${failure.shardId}`, failure.cause]));
        for (const [itemPosition, target] of durableItemPositions) {
            const key = `${target.indexUuid}:${target.shardId}`;
            if (failures.size > 0 && !failures.has(key)) continue;
            errors = true;
            const { status, ...details } = bulkError(failures.get(key) ?? error.cause);
            const item = items[itemPosition];
            const [action, result] = Object.entries(item ?? {})[0] ?? [];
            if (!action || !result) continue;
            items[itemPosition] = {
                [action]: {
                    _index: result._index,
                    ...(result._id === undefined ? {} : { _id: result._id }),
                    status,
                    error: details,
                },
            };
        }
    };
    const localAllocationPlans = new Map<string, Map<number, ShardCopyAllocation[]>>();
    const localNodeId = context.cluster.localNode.id;
    const preparedBulkIds = new Map<number, string>();
    let deferredBulkPreparation: { action: string; indexName: string; id?: string; operationStartPosition: number; operationEndPosition: number; needsWriteIndex: boolean } | undefined;
    let localAllocationGeneration = -1;
    let localAllocationRefreshAt = 0;
    try {
        while (position < lines.length && !response.destroyed && !request.aborted) {
            const batchUsesLocalEventLog = context.cluster.nodeCount === 1 && context.cluster.masterNodeId === localNodeId;
            try {
                await context.engine.withShardWriteBatch(async () => {
                while (position < lines.length) {
                    if (itemsSinceYield++ >= 32) {
                        itemsSinceYield = 0;
                        await new Promise((resolve) => setImmediate(resolve));
                    }
                    if (response.destroyed || request.aborted) break;
                    const operationStartPosition = position++;
                    const [action, rawMetadata] = Object.entries(actionLines.get(operationStartPosition)!)[0]!;
                    const metadata = asObject(rawMetadata) ?? {};
                    const indexName = String(metadata._index ?? defaultIndex ?? "");
                    let id = metadata._id === undefined ? undefined : String(metadata._id);
                    if (preparedBulkIds.has(operationStartPosition)) {
                        id = preparedBulkIds.get(operationStartPosition);
                        preparedBulkIds.delete(operationStartPosition);
                    }
                    if (!action || !indexName)
                        throw badRequest("bulk action requires an index name");
                    let source;
                    let sourceError: ApiError | undefined;
                    if (action !== "delete") {
                        try {
                            source = parseJsonWithNumberTokens(lines[position++]!);
                        }
                        catch (error) {
                            // Like Elasticsearch, a malformed document fails only its own item.
                            sourceError = new ApiError(400, "document_parsing_exception", `failed to parse: ${error instanceof Error ? error.message : String(error)}`);
                        }
                    }
                    try {
                        if (sourceError)
                            throw sourceError;
                        const updateBody = action === "update" ? asObject(source) ?? {} : undefined;
                        if (updateBody) {
                            attachJsonNumberTokens(updateBody.doc, jsonNumberTokensAtPath(jsonNumberTokensFor(source), "doc"));
                            attachJsonNumberTokens(updateBody.upsert, jsonNumberTokensAtPath(jsonNumberTokensFor(source), "upsert"));
                        }
                        if (context.engine.isDataStream(indexName) && action !== "create") {
                            throw badRequest(`data stream [${indexName}] requires bulk create actions`);
                        }
                        if ((action === "index" || action === "create") && !id)
                            id = randomUUID();
                        const needsWriteIndex = (action === "index" || action === "create")
                            || (action === "update" && (updateBody?.upsert !== undefined || updateBody?.doc_as_upsert === true));
                        const localOnly = context.cluster.nodeCount === 1 && context.cluster.masterNodeId === localNodeId;
                        const needsReconciliation = !localOnly || localAllocationGeneration !== context.engine.allocationGeneration
                            || performance.now() >= localAllocationRefreshAt;
                        if (batchUsesLocalEventLog && (needsReconciliation
                            || needsWriteIndex && !context.engine.hasWriteTarget(indexName))) {
                            deferredBulkPreparation = {
                                action,
                                indexName,
                                ...(id === undefined ? {} : { id }),
                                operationStartPosition,
                                operationEndPosition: position,
                                needsWriteIndex,
                            };
                            position = operationStartPosition;
                            break;
                        }
                        if (needsWriteIndex) {
                            await ensureWriteIndex(context.engine, indexName);
                        }
                        if (needsReconciliation) {
                            localAllocationPlans.clear();
                            localAllocationGeneration = -1;
                            await reconcileClusterShardAllocations(context);
                            if (localOnly) {
                                localAllocationGeneration = context.engine.allocationGeneration;
                                localAllocationRefreshAt = performance.now() + 1_000;
                            }
                        }
                        if ((action === "delete" || action === "update") && !id) {
                            throw badRequest(`bulk ${action} action requires an _id`);
                        }
                        const conditionalOptions = writeOptionsFromMetadata(metadata);
                        const routing = metadata.routing === undefined ? undefined : String(metadata.routing);
                        const canRoute = action === "index" || action === "create" || action === "delete" || action === "update";
                        const primary = canRoute && id
                            ? primaryNodeForDocumentWrite(context, indexName, id, routing, action === "delete" || (action === "update" && updateBody?.upsert === undefined && updateBody?.doc_as_upsert !== true), localOnly ? localAllocationPlans : undefined)
                            : undefined;
                        if (primary && primary.id !== context.cluster.localNodeId && id) {
                            const parameters = new URLSearchParams();
                            if (routing !== undefined)
                                parameters.set("routing", routing);
                            for (const [queryName, value] of Object.entries(conditionalQueryParameters(conditionalOptions)))
                                parameters.set(queryName, String(value));
                            const pipeline = metadata.pipeline ?? url.searchParams.get("pipeline");
                            if (pipeline !== undefined && pipeline !== null)
                                parameters.set("pipeline", String(pipeline));
                            const refresh = url.searchParams.get("refresh");
                            if (refresh !== null)
                                parameters.set("refresh", refresh);
                            const query = parameters.size > 0 ? `?${parameters}` : "";
                            const itemPath = action === "delete"
                                ? `/${encodeURIComponent(indexName)}/_doc/${encodeURIComponent(id)}${query}`
                                : action === "update"
                                    ? `/${encodeURIComponent(indexName)}/_update/${encodeURIComponent(id)}${query}`
                                    : `/${encodeURIComponent(indexName)}/${action === "create" ? "_create" : "_doc"}/${encodeURIComponent(id)}${query}`;
                            const itemMethod = action === "delete" ? "DELETE" : action === "update" ? "POST" : action === "create" ? "PUT" : "PUT";
                            const itemBody = action === "delete" ? undefined : action === "update" ? updateBody : source;
                            const itemNumberTokens = jsonNumberTokensFor(itemBody);
                            const forwardedBody = itemNumberTokens === undefined ? itemBody : {
                                [INTERNAL_SEMANTIC_TEXT_REINDEX_FIELD]: {
                                    source: itemBody,
                                    sourceNumberTokens: itemNumberTokens,
                                },
                            };
                            const result = await requestPrimaryDocumentWrite(primary, itemMethod, itemPath, forwardedBody, context.maxRequestBytes, context.engine.getSecurityInternalToken());
                            items.push(bulkItem(action, result));
                            continue;
                        }
                        if (action === "index" || action === "create") {
                            const pipeline = metadata.pipeline ?? url.searchParams.get("pipeline");
                            const result = await context.engine.indexDocument(indexName, id, source, {
                                ...conditionalOptions,
                                opType: action === "create" ? "create" : "index",
                                ...(metadata.routing === undefined ? {} : { routing: String(metadata.routing) }),
                                ...(pipeline === null || pipeline === undefined ? {} : { pipeline: String(pipeline) }),
                            });
                        items.push(bulkItem(action, writeResponse(context, result, url.searchParams.get("refresh"), routing)));
                        trackShardWrite(result);
                        vectorRefreshIndices.add(indexName);
                    }
                    else if (action === "delete") {
                        if (!id)
                            throw badRequest("bulk delete action requires an _id");
                        const result = await context.engine.deleteDocument(indexName, id, metadata.routing === undefined ? undefined : String(metadata.routing), conditionalOptions);
                        items.push(bulkItem("delete", {
                            ...result,
                            _shards: writeShardStatsForDocument(context, result._index, result._id, routing),
                        }));
                        trackShardWrite(result);
                        vectorRefreshIndices.add(indexName);
                    }
                    else if (action === "update") {
                        if (!id)
                            throw badRequest("bulk update action requires an _id");
                        const update = updateBody ?? {};
                        const partial = update.doc ?? update.upsert;
                        const pipeline = metadata.pipeline ?? url.searchParams.get("pipeline");
                        const ingestOptions = pipeline === null || pipeline === undefined ? {} : { pipeline: String(pipeline) };
                        let result;
                        if (update.script !== undefined) {
                            if (update.doc !== undefined)
                                throw badRequest("update request cannot specify both [script] and [doc]");
                            if (update.scripted_upsert !== undefined && typeof update.scripted_upsert !== "boolean") {
                                throw badRequest("[scripted_upsert] must be a boolean");
                            }
                            const script = resolvePainlessUpdateScript(context.engine, update.script);
                            result = await context.engine.updateDocumentWithScript(indexName, id, script.source, script.params, metadata.routing === undefined ? undefined : String(metadata.routing), { ...conditionalOptions, ...ingestOptions }, update.upsert === undefined ? undefined : {
                                source: update.upsert,
                                scripted: update.scripted_upsert === true,
                                ...(jsonNumberTokensAtPath(jsonNumberTokensFor(source), "upsert") === undefined
                                    ? {}
                                    : { sourceNumberTokens: jsonNumberTokensAtPath(jsonNumberTokensFor(source), "upsert")! }),
                            });
                        }
                        else if (!context.engine.hasIndex(indexName) || (() => {
                            try {
                                context.engine.getDocument(indexName, id, metadata.routing === undefined ? undefined : String(metadata.routing));
                                return false;
                            }
                            catch {
                                return true;
                            }
                        })()) {
                            if (update.doc_as_upsert !== true && update.upsert === undefined)
                                throw notFound("document_missing_exception", `document [${id}] not found`);
                            result = await context.engine.indexDocument(indexName, id, update.upsert ?? partial, {
                                ...conditionalOptions,
                                ...(metadata.routing === undefined ? {} : { routing: String(metadata.routing) }),
                                ...ingestOptions,
                            });
                        }
                        else {
                            result = await context.engine.updateDocument(indexName, id, partial, metadata.routing === undefined ? undefined : String(metadata.routing), { ...conditionalOptions, ...ingestOptions });
                        }
                        items.push(bulkItem("update", writeResponse(context, result, url.searchParams.get("refresh"), routing)));
                        trackShardWrite(result);
                        vectorRefreshIndices.add(indexName);
                    }
                    else {
                        throw badRequest(`unsupported bulk action [${action}]`);
                    }
                }
                catch (error) {
                    if (action === "delete" && error instanceof ApiError && error.type === "document_missing_exception") {
                        items.push(bulkItem("delete", {
                            _index: indexName,
                            ...(id ? { _id: id } : {}),
                            result: "not_found",
                        }));
                        continue;
                    }
                    errors = true;
                    const { status, ...details } = bulkError(error);
                    items.push({ [action]: { _index: indexName, ...(id ? { _id: id } : {}), status, error: details } });
                }
                }
                if (!response.destroyed && !request.aborted && !deferredBulkPreparation && (url.searchParams.get("refresh") === "wait_for" ||
                    url.searchParams.get("refresh") === "true")) {
                    for (const indexName of vectorRefreshIndices)
                        await context.engine.refresh(indexName);
                }
                if (traceBulk) processingFinishedAt = performance.now();
                });
            } catch (error) {
                if (!(error instanceof ShardWriteBatchFlushError)) throw error;
                markDurableItemFailures(error);
            } finally {
                durableItemPositions.clear();
            }

            const deferred = deferredBulkPreparation;
            if (!deferred) continue;
            deferredBulkPreparation = undefined;
            try {
                if (deferred.needsWriteIndex) {
                    await ensureWriteIndex(context.engine, deferred.indexName);
                }
                localAllocationPlans.clear();
                localAllocationGeneration = -1;
                await reconcileClusterShardAllocations(context);
                if (context.cluster.nodeCount === 1 && context.cluster.masterNodeId === localNodeId) {
                    localAllocationGeneration = context.engine.allocationGeneration;
                    localAllocationRefreshAt = performance.now() + 1_000;
                }
                if (deferred.id !== undefined) {
                    preparedBulkIds.set(deferred.operationStartPosition, deferred.id);
                }
            } catch (preparationError) {
                position = deferred.operationEndPosition;
                errors = true;
                const { status, ...details } = bulkError(preparationError);
                items.push({
                    [deferred.action]: {
                        _index: deferred.indexName,
                        ...(deferred.id === undefined ? {} : { _id: deferred.id }),
                        status,
                        error: details,
                    },
                });
            }
        }
    }
    finally {
        if (traceBulk) {
            const finishedAt = performance.now();
            console.error(JSON.stringify({
                event: "bulk_timing",
                items: items.length,
                totalMs: Math.round(finishedAt - startedAt),
                ...(processingFinishedAt === undefined ? {} : {
                    processingMs: Math.round(processingFinishedAt - startedAt),
                    flushMs: Math.round(finishedAt - processingFinishedAt),
                }),
            }));
        }
    }
    if (response.destroyed || request.aborted) return;
    sendJson(response, 200, { took: Math.max(0, Math.floor(performance.now() - startedAt)), errors, items });
}

async function handleMultiGet(context: HttpContext, request: IncomingMessage, response: ServerResponse, defaultIndex: string|undefined, url: URL) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const requested = Array.isArray(body.docs)
        ? body.docs.map((value) => asObject(value) ?? {})
        : Array.isArray(body.ids)
            ? body.ids.map((id) => ({ _id: id }))
            : [];
    const defaultRouting = url.searchParams.get("routing") ?? undefined;
    const defaultSourceSelector = sourceSelectorFromUrl(url);
    const docs = new Array(requested.length);
    let next = 0;
    const worker = async () => {
        while (true) {
            const position = next++;
            if (position >= requested.length)
                return;
            const item: Record<string, unknown> = requested[position]!;
            const index = String(item._index ?? defaultIndex ?? "");
            const id = String(item._id ?? "");
            if (!index || !id) {
                docs[position] = { _index: index, _id: id, found: false, error: { type: "illegal_argument_exception", reason: "_index and _id are required" } };
                continue;
            }
            try {
                const routing = item.routing === undefined ? defaultRouting : String(item.routing);
                const sourceSelector = Object.hasOwn(item, "_source")
                    ? normalizeDocumentSourceSelector(item._source)
                    : defaultSourceSelector;
                const result = await getDocumentFromAssignedShardCopies(context, index, id, routing, true, sourceSelector);
                docs[position] = {
                    _index: result._index,
                    _id: result._id,
                    _version: result._version,
                    _seq_no: result._seq_no,
                    _primary_term: result._primary_term,
                    ...(result._routing === undefined ? {} : { _routing: result._routing }),
                    found: true,
                    ...(sourceSelector === false ? {} : { _source: redactWatcherHistoryDocument(result._index, result._source) }),
                };
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode === 404)
                    docs[position] = { _index: index, _id: id, found: false };
                else if (error instanceof ApiError)
                    docs[position] = { _index: index, _id: id, error: error.toResponse().error };
                else
                    throw error;
            }
        }
    };
    if (requested.length > 0) {
        await reconcileClusterShardAllocations(context);
        await reconcileLocalShardCopiesForRequest(context);
        await Promise.all(Array.from({ length: Math.min(16, requested.length) }, () => worker()));
    }
    sendJson(response, 200, { docs });
}

async function handleMultiSearch(context: HttpContext, request: IncomingMessage, response: ServerResponse, defaultIndex: string|undefined, url: URL) {
    const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
    const lines = contents.split("\n").filter((line) => line.length > 0);
    if (lines.length % 2 !== 0)
        throw badRequest("multi-search body must contain alternating header and query lines");
    const responses = [];
    for (let index = 0; index < lines.length; index += 2) {
        try {
            const header = asObject(JSON.parse(lines[index]!)) ?? {};
            const body = parseJsonWithNumberTokens(lines[index + 1]!);
            const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
            assertSearchBody(body);
            const searchRequest = parseSearchRequest(body, url);
            if (header.routing !== undefined)
                searchRequest.routing = String(header.routing);
            responses.push(presentSearchResult(await executeSearchWithShardFallback(context, selectedIndex, searchRequest), searchRequest, url));
        }
        catch (error) {
            responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
        }
    }
    sendJson(response, 200, { responses });
}

function fleetCheckpointVector(url: URL, parameter: string) {
    const values = url.searchParams.getAll(parameter)
        .flatMap((value) => value.split(","))
        .map((value) => value.trim())
        .filter(Boolean);
    const checkpoints = values.map(Number);
    if (checkpoints.some((checkpoint) => !Number.isSafeInteger(checkpoint) || checkpoint < -1)) {
        throw badRequest(`[${parameter}] must contain checkpoint values of -1 or greater`);
    }
    return checkpoints;
}

async function waitForFleetSearchCheckpoints(context: HttpContext, index: string, checkpoints: number[], url: URL) {
    if (checkpoints.length === 0)
        return;
    const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
    const deadline = timeout < 0 ? Number.POSITIVE_INFINITY : Date.now() + timeout;
    while (true) {
        const current = context.engine.getGlobalCheckpoints(index);
        if (checkpoints.length !== current.length) {
            throw badRequest(`[wait_for_checkpoints] must contain one value for each of the [${current.length}] primary shards`);
        }
        if (current.every((checkpoint, shard) => checkpoint >= checkpoints[shard]!))
            return;
        if (Date.now() >= deadline) {
            throw new ApiError(408, "timeout_exception", `timed out waiting for requested checkpoints to become searchable for [${index}]`);
        }
        await new Promise((resolve) => setTimeout(resolve, Math.min(10, Math.max(1, deadline - Date.now()))));
    }
}

async function waitForFleetGlobalCheckpointAdvance(context: HttpContext, index: string, checkpoints: number[], waitForIndex: boolean, timeout: number) {
    const deadline = timeout < 0 ? Number.POSITIVE_INFINITY : Date.now() + timeout;
    while (true) {
        let current;
        try {
            current = context.engine.getGlobalCheckpoints(index);
        }
        catch (error) {
            if (!(waitForIndex && error instanceof ApiError && error.statusCode === 404))
                throw error;
        }
        if (current) {
            if (checkpoints.length === 0)
                return { checkpoints: current, timedOut: false };
            if (checkpoints.length !== current.length) {
                throw badRequest(`[checkpoints] must contain one value for each of the [${current.length}] primary shards`);
            }
            if (current.every((checkpoint, shard) => checkpoint > checkpoints[shard]!)) {
                return { checkpoints: current, timedOut: false };
            }
        }
        if (Date.now() >= deadline)
            return { checkpoints: current ?? [], timedOut: true };
        await new Promise((resolve) => setTimeout(resolve, Math.min(10, Math.max(1, deadline - Date.now()))));
    }
}

async function handleFleetMultiSearch(context: HttpContext, request: IncomingMessage, response: ServerResponse, defaultIndex: string|undefined, url: URL) {
    const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
    const lines = contents.split("\n").filter((line) => line.length > 0);
    if (lines.length % 2 !== 0)
        throw badRequest("multi-search body must contain alternating header and query lines");
    const checkpoints = fleetCheckpointVector(url, "wait_for_checkpoints");
    const responses = [];
    for (let line = 0; line < lines.length; line += 2) {
        try {
            const header = asObject(JSON.parse(lines[line]!)) ?? {};
            const body = parseJsonWithNumberTokens(lines[line + 1]!);
            const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
            if (checkpoints.length > 0) {
                if (!selectedIndex)
                    throw badRequest("[wait_for_checkpoints] requires a target index for each Fleet search");
                await waitForFleetSearchCheckpoints(context, selectedIndex, checkpoints, url);
            }
            const searchRequest = parseSearchRequest(body, url);
            if (header.routing !== undefined)
                searchRequest.routing = String(header.routing);
            responses.push(presentSearchResult(await executeSearchWithShardFallback(context, selectedIndex, searchRequest), searchRequest, url));
        }
        catch (error) {
            responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
        }
    }
    sendJson(response, 200, { responses });
}

async function dispatchFleetRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [first, second, third] = parts;
    if (first === "_fleet" && second === "_fleet_msearch" && parts.length === 2
        && (method === "GET" || method === "POST")) {
        await handleFleetMultiSearch(context, request, response, url.searchParams.get("index") ?? undefined, url);
        return true;
    }
    if (first && !first.startsWith("_") && second === "_fleet" && third === "_fleet_msearch"
        && parts.length === 3 && (method === "GET" || method === "POST")) {
        await handleFleetMultiSearch(context, request, response, first, url);
        return true;
    }
    if (first && !first.startsWith("_") && second === "_fleet" && third === "_fleet_search"
        && parts.length === 3 && (method === "GET" || method === "POST")) {
        const checkpoints = fleetCheckpointVector(url, "wait_for_checkpoints");
        if (checkpoints.length > 0)
            await waitForFleetSearchCheckpoints(context, first, checkpoints, url);
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = method === "GET" && !hasBody ? {} : await readJson(request, context.maxRequestBytes);
        const searchRequest = parseSearchRequest(body, url);
        sendJson(response, 200, presentSearchResult(await executeSearchWithShardFallback(context, first, searchRequest), searchRequest, url));
        return true;
    }
    if (first && !first.startsWith("_") && second === "_fleet" && third === "global_checkpoints"
        && parts.length === 3 && method === "GET") {
        const waitForAdvance = queryBooleanParameter(url, "wait_for_advance", false);
        const waitForIndex = queryBooleanParameter(url, "wait_for_index", false);
        if (waitForIndex && !waitForAdvance)
            throw badRequest("[wait_for_index] requires [wait_for_advance] to be true");
        const checkpoints = fleetCheckpointVector(url, "checkpoints");
        const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
        const result = waitForAdvance
            ? await waitForFleetGlobalCheckpointAdvance(context, first, checkpoints, waitForIndex, timeout)
            : { checkpoints: context.engine.getGlobalCheckpoints(first), timedOut: false };
        sendJson(response, 200, { global_checkpoints: result.checkpoints, timed_out: result.timedOut });
        return true;
    }
    return false;
}

async function handleMultiSearchTemplate(context: HttpContext, request: IncomingMessage, response: ServerResponse, defaultIndex: string|undefined, url: URL) {
    const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
    const lines = contents.split("\n").filter((line) => line.length > 0);
    if (lines.length % 2 !== 0)
        throw badRequest("multi-search template body must contain alternating header and template lines");
    const responses = [];
    for (let index = 0; index < lines.length; index += 2) {
        try {
            const header = asObject(JSON.parse(lines[index]!)) ?? {};
            const template = JSON.parse(lines[index + 1]!);
            const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
            const rendered = context.engine.renderSearchTemplate(template);
            const searchRequest = parseSearchRequest(rendered.template_output, url);
            if (header.routing !== undefined)
                searchRequest.routing = String(header.routing);
            responses.push(presentSearchResult(await executeSearchWithShardFallback(context, selectedIndex, searchRequest), searchRequest, url));
        }
        catch (error) {
            responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
        }
    }
    sendJson(response, 200, { responses });
}

function rankEvaluationTemplateSource(template: unknown): {id: string; lang?: string} | {source: unknown; lang?: string} {
    if (typeof template === "string")
        return { source: template };
    const script = asObject(template);
    if (!script)
        throw badRequest("rank evaluation template must be an object or string");
    const lang = script.lang === undefined ? undefined : String(script.lang);
    if (lang !== undefined && lang !== "mustache")
        throw badRequest("rank evaluation templates must use the [mustache] language");
    if (typeof script.id === "string")
        return { id: script.id, ...(lang === undefined ? {} : { lang }) };
    const source = script.source ?? script.inline;
    if (source === undefined)
        throw badRequest("rank evaluation template requires [source] or a stored template [id]");
    return { source, ...(lang === undefined ? {} : { lang }) };
}

function rankEvaluationFailure(error: unknown) {
    const failure = bulkError(error);
    const rootCause = { type: failure.type, reason: failure.reason };
    return {
        error: { root_cause: [rootCause], ...rootCause },
        status: failure.status,
    };
}

async function handleRankEvaluation(context: HttpContext, request: IncomingMessage, response: ServerResponse, indexPattern: string|undefined, url: URL, principal: HttpPrincipal | undefined) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const metric = parseRankEvaluationMetric(body.metric);
    if (!Array.isArray(body.requests) || body.requests.length === 0) {
        throw badRequest("rank evaluation requires at least one rated request");
    }
    if (body.max_concurrent_searches !== undefined
        && (typeof body.max_concurrent_searches !== "number" || !Number.isInteger(body.max_concurrent_searches) || body.max_concurrent_searches <= 0)) {
        throw badRequest("rank evaluation option [max_concurrent_searches] must be a positive integer");
    }
    const templates = new Map();
    if (body.templates !== undefined) {
        if (!Array.isArray(body.templates))
            throw badRequest("rank evaluation [templates] must be an array");
        for (const rawTemplate of body.templates) {
            const definition = asObject(rawTemplate);
            if (!definition || typeof definition.id !== "string" || definition.id.length === 0 || definition.template === undefined) {
                throw badRequest("each rank evaluation template requires [id] and [template]");
            }
            rankEvaluationTemplateSource(definition.template);
            templates.set(definition.id, definition.template);
        }
    }
    const ratedRequests = body.requests.map((rawRatedRequest, requestPosition) => {
        const ratedRequest = asObject(rawRatedRequest);
        if (!ratedRequest || typeof ratedRequest.id !== "string" || ratedRequest.id.length === 0) {
            throw badRequest(`rank evaluation request at position [${requestPosition}] requires a non-empty [id]`);
        }
        if (!Array.isArray(ratedRequest.ratings))
            throw badRequest(`rank evaluation request [${ratedRequest.id}] requires a [ratings] array`);
        const searchRequest = ratedRequest.request === undefined ? undefined : asObject(ratedRequest.request);
        if (ratedRequest.request !== undefined && !searchRequest)
            throw badRequest(`rank evaluation request [${ratedRequest.id}] field [request] must be an object`);
        const templateId = ratedRequest.template_id;
        if (templateId !== undefined && (typeof templateId !== "string" || templateId.length === 0)) {
            throw badRequest(`rank evaluation request [${ratedRequest.id}] field [template_id] must be a non-empty string`);
        }
        const params = ratedRequest.params === undefined ? undefined : asObject(ratedRequest.params);
        if (ratedRequest.params !== undefined && !params)
            throw badRequest(`rank evaluation request [${ratedRequest.id}] field [params] must be an object`);
        if (searchRequest && templateId !== undefined)
            throw badRequest(`rank evaluation request [${ratedRequest.id}] cannot contain both [request] and [template_id]`);
        if (!searchRequest && templateId === undefined)
            throw badRequest(`rank evaluation request [${ratedRequest.id}] requires [request] or [template_id]`);
        if (!searchRequest && (!params || Object.keys(params).length === 0)) {
            throw badRequest(`rank evaluation request [${ratedRequest.id}] requires non-empty [params] when using a template`);
        }
        if (searchRequest && params && Object.keys(params).length > 0) {
            throw badRequest(`rank evaluation request [${ratedRequest.id}] cannot use [params] without [template_id]`);
        }
        if (templateId !== undefined && !templates.has(templateId)) {
            throw badRequest(`rank evaluation template [${templateId}] not found`);
        }
        const summaryFields = ratedRequest.summary_fields ?? [];
        if (!Array.isArray(summaryFields) || summaryFields.some((field) => typeof field !== "string")) {
            throw badRequest(`rank evaluation request [${ratedRequest.id}] field [summary_fields] must be an array of strings`);
        }
        const ratingKeys = new Set();
        const ratings = ratedRequest.ratings.map((rawRating, ratingPosition) => {
            const rating = asObject(rawRating);
            if (!rating || typeof rating._index !== "string" || typeof rating._id !== "string"
                || typeof rating.rating !== "number" || !Number.isInteger(rating.rating)) {
                throw badRequest(`rank evaluation request [${ratedRequest.id}] rating at position [${ratingPosition}] requires string [_index], string [_id], and integer [rating]`);
            }
            if (rating.rating < -2147483648 || rating.rating > 2147483647)
                throw badRequest(`rank evaluation request [${ratedRequest.id}] ratings must fit a signed 32-bit integer`);
            const key = `${rating._index}\u0000${rating._id}`;
            if (ratingKeys.has(key))
                throw badRequest(`rank evaluation request [${ratedRequest.id}] contains a duplicate rated document [${rating._index}/${rating._id}]`);
            ratingKeys.add(key);
            return { _index: rating._index, _id: rating._id, rating: rating.rating };
        });
        return {
            id: ratedRequest.id,
            searchRequest,
            templateId: templateId,
            params: params ?? {},
            summaryFields: summaryFields,
            ratings,
        };
    });
    const details: Record<string, unknown> = {};
    const failures: Record<string, unknown> = {};
    const scores = [];
    for (const ratedRequest of ratedRequests) {
        try {
            let searchBody = ratedRequest.searchRequest;
            if (ratedRequest.templateId !== undefined) {
                const template = rankEvaluationTemplateSource(templates.get(ratedRequest.templateId));
                const rendered = "id" in template
                    ? context.engine.renderSearchTemplate({ id: template.id, params: ratedRequest.params })
                    : context.engine.renderSearchTemplate({ source: template.source, params: ratedRequest.params });
                searchBody = rendered.template_output;
            }
            const evaluatedBody = asObject(searchBody) ?? {};
            authorizeGeoShapeReferences(context, principal, evaluatedBody);
            if (evaluatedBody.suggest !== undefined)
                throw badRequest("Query in rated requests should not contain a suggest section.");
            if (evaluatedBody.aggs !== undefined || evaluatedBody.aggregations !== undefined) {
                throw badRequest("Query in rated requests should not contain aggregations.");
            }
            if (evaluatedBody.highlight !== undefined)
                throw badRequest("Query in rated requests should not contain a highlighter section.");
            if (evaluatedBody.explain === true)
                throw badRequest("Query in rated requests should not use explain.");
            if (evaluatedBody.profile === true)
                throw badRequest("Query in rated requests should not use profile.");
            const searchRequest = parseSearchRequest(evaluatedBody, url);
            searchRequest.size = metric.options.k;
            searchRequest._source = ratedRequest.summaryFields.length > 0 ? ratedRequest.summaryFields : false;
            const searchResult = context.engine.search(indexPattern, searchRequest);
            const evaluation = evaluateRankMetric(metric.name, metric.options, searchResult.hits.hits, ratedRequest.ratings);
            details[ratedRequest.id] = {
                metric_score: evaluation.metric_score,
                took: searchResult.took,
                unrated_docs: evaluation.unrated_docs,
                hits: evaluation.hits,
                metric_details: evaluation.metric_details,
            };
            scores.push(evaluation.metric_score);
        }
        catch (error) {
            failures[ratedRequest.id] = rankEvaluationFailure(error);
        }
    }
    sendJson(response, 200, {
        metric_score: combineRankEvaluationScores(scores),
        details,
        failures,
    });
}

function parseSearchApplicationDefinition(name: string, value: unknown) {
    const body = asObject(value);
    if (!body)
        throw badRequest("search application request body must be an object");
    const allowedFields = ["name", "indices", "analytics_collection_name", "updated_at_millis", "template"];
    const unknown = Object.keys(body).find((key) => !allowedFields.includes(key));
    if (unknown)
        throw badRequest("unknown search application field [" + unknown + "]");
    if (body.name !== undefined && body.name !== null && body.name !== name) {
        throw badRequest("search application name [" + String(body.name) + "] does not match the resource name [" + name + "]");
    }
    if (!Array.isArray(body.indices) || body.indices.some((index) => typeof index !== "string")) {
        throw badRequest("search application requires an [indices] array of strings");
    }
    if (body.analytics_collection_name !== undefined && body.analytics_collection_name !== null && typeof body.analytics_collection_name !== "string") {
        throw badRequest("search application [analytics_collection_name] must be a string or null");
    }
    if (body.updated_at_millis !== undefined && body.updated_at_millis !== null
        && (typeof body.updated_at_millis !== "number" || !Number.isSafeInteger(body.updated_at_millis))) {
        throw badRequest("search application [updated_at_millis] must be an integer");
    }
    let template = body.template;
    const rawTemplate = asObject(body.template);
    const script = asObject(rawTemplate?.script);
    if (rawTemplate && script && script.lang === undefined) {
        template = { ...rawTemplate, script: { ...script, lang: "mustache" } };
    }
    return {
        name,
        indices: body.indices,
        updated_at_millis: body.updated_at_millis === undefined || body.updated_at_millis === null ? Date.now() : body.updated_at_millis,
        ...(typeof body.analytics_collection_name === "string" ? { analytics_collection_name: body.analytics_collection_name } : {}),
        ...(body.template === undefined ? {} : { template: template ?? null }),
    };
}

function searchApplicationParams(value: unknown, url: URL) {
    const body = asObject(value) ?? {};
    const unknown = Object.keys(body).find((key) => key !== "name" && key !== "params");
    if (unknown)
        throw badRequest("unknown search application request field [" + unknown + "]");
    if (body.name !== undefined && typeof body.name !== "string")
        throw badRequest("search application request [name] must be a string");
    let params = body.params;
    if (params === undefined && url.searchParams.has("params")) {
        try {
            params = JSON.parse(url.searchParams.get("params") ?? "{}");
        }
        catch {
            throw badRequest("search application [params] must contain valid JSON");
        }
    }
    if (params === undefined)
        return {};
    const object = asObject(params);
    if (!object)
        throw badRequest("search application [params] must be an object");
    return object;
}

function searchApplicationQueryMatches(application: Pick<SearchApplicationDefinition, "name" | "updated_at_millis" | "analytics_collection_name">, query: string) {
    const valueMatches = (field: string|undefined, term: string) => {
        if (field === "updated_at_millis")
            return String(application.updated_at_millis) === term;
        const values = field === "analytics_collection_name"
            ? [application.analytics_collection_name ?? ""]
            : field === "name" || field === "_id"
                ? [application.name]
                : [application.name, application.analytics_collection_name ?? ""];
        const normalized = term.replace(/^"(.*)"$/, "$1");
        return values.some((value) => /[*?]/.test(normalized) ? globMatch(normalized, value) : value === normalized);
    };
    return query.split(/\s+OR\s+/i).some((clause: string) => clause.split(/\s+AND\s+/i).every((rawTerm: string) => {
        const term = rawTerm.trim().replace(/^\((.*)\)$/, "$1");
        if (!term)
            return true;
        const separator = term.indexOf(":");
        return separator < 0
            ? valueMatches(undefined, term)
            : valueMatches(term.slice(0, separator), term.slice(separator + 1));
    }));
}

function searchApplicationResponse(application: SearchApplicationDefinition) {
    return {
        name: application.name,
        indices: application.indices,
        ...(application.analytics_collection_name === undefined ? {} : { analytics_collection_name: application.analytics_collection_name }),
        updated_at_millis: application.updated_at_millis,
        template: application.template ?? null,
    };
}

function synonymRuleFromBody(value: unknown) {
    const rule = asObject(value);
    if (!rule)
        throw badRequest("synonym rule must be an object");
    const unknown = Object.keys(rule).find((key) => key !== "id" && key !== "synonyms");
    if (unknown)
        throw badRequest("unknown synonym rule field [" + unknown + "]");
    if (rule.id !== undefined && typeof rule.id !== "string")
        throw badRequest("synonym rule [id] must be a string");
    if (typeof rule.synonyms !== "string")
        throw badRequest("synonym rule requires a [synonyms] string");
    const id = typeof rule.id === "string" ? rule.id : randomUUID();
    if (!id)
        throw badRequest("synonym rule id must be specified");
    return { id, synonyms: rule.synonyms };
}

function synonymSetRulesFromBody(value: unknown) {
    const body = asObject(value);
    if (!body)
        throw badRequest("synonyms set request body must be an object");
    const unknown = Object.keys(body).find((key) => key !== "synonyms_set");
    if (unknown)
        throw badRequest("unknown synonyms set field [" + unknown + "]");
    if (body.synonyms_set === undefined)
        throw badRequest("synonyms set request requires [synonyms_set]");
    const rules = Array.isArray(body.synonyms_set) ? body.synonyms_set : [body.synonyms_set];
    return rules.map(synonymRuleFromBody);
}

function synonymRuleFromPathBody(ruleId: string, value: unknown) {
    const body = asObject(value);
    if (!body)
        throw badRequest("synonym rule request body must be an object");
    const unknown = Object.keys(body).find((key) => key !== "synonyms");
    if (unknown)
        throw badRequest("unknown synonym rule field [" + unknown + "]");
    if (typeof body.synonyms !== "string")
        throw badRequest("synonym rule requires a [synonyms] string");
    return { id: ruleId, synonyms: body.synonyms };
}

function parseAliasActions(body: unknown): AliasAction[] {
    const request = asObject(body);
    if (!request || !Array.isArray(request.actions))
        throw badRequest("alias update request requires an [actions] array");
    return request.actions.map((rawAction, position) => {
        const actionObject = asObject(rawAction);
        if (!actionObject)
            throw badRequest(`alias action [${position}] must be an object`);
        const entries = Object.entries(actionObject);
        if (entries.length !== 1 || !["add", "remove", "remove_index"].includes(entries[0]![0])) {
            throw badRequest(`alias action [${position}] must contain exactly one of [add], [remove], or [remove_index]`);
        }
        const [actionName, rawDefinition] = entries[0]!;
        const definition = asObject(rawDefinition);
        if (!definition)
            throw badRequest(`alias action [${position}] [${actionName}] must be an object`);
        const rawIndices = definition.indices ?? definition.index;
        const indices = typeof rawIndices === "string"
            ? rawIndices.split(",").map((value) => value.trim()).filter(Boolean)
            : Array.isArray(rawIndices) && rawIndices.every((value) => typeof value === "string")
                ? rawIndices.flatMap((value) => value.split(",").map((part) => part.trim()).filter(Boolean))
                : [];
        if (indices.length === 0)
            throw badRequest(`alias action [${position}] requires [index] or [indices]`);
        if (definition.must_exist !== undefined && typeof definition.must_exist !== "boolean") {
            throw badRequest(`alias action [${position}] [must_exist] must be a boolean`);
        }
        const mustExist = definition.must_exist === true;
        if (actionName === "remove_index")
            return { action: "remove_index", indices, mustExist };
        const rawAliases = definition.aliases ?? definition.alias;
        const aliases = typeof rawAliases === "string"
            ? rawAliases.split(",").map((value) => value.trim()).filter(Boolean)
            : Array.isArray(rawAliases) && rawAliases.every((value) => typeof value === "string")
                ? rawAliases.flatMap((value) => value.split(",").map((part) => part.trim()).filter(Boolean))
                : [];
        if (aliases.length === 0)
            throw badRequest(`alias action [${position}] requires [alias] or [aliases]`);
        const options = Object.fromEntries(Object.entries(definition).filter(([key]) => ![
            "index", "indices", "alias", "aliases", "must_exist",
        ].includes(key)));
        return { action: actionName as "add" | "remove", indices, aliases, options, mustExist };
    });
}

function parseDataStreamModifyActions(body: unknown): DataStreamModifyAction[] {
    const request = asObject(body);
    if (!request || !Array.isArray(request.actions))
        throw badRequest("data stream modify request requires an [actions] array");
    return request.actions.map((rawAction, position) => {
        const actionObject = asObject(rawAction);
        if (!actionObject)
            throw badRequest(`data stream modify action [${position}] must be an object`);
        const entries = Object.entries(actionObject);
        const allowed = ["add_backing_index", "remove_backing_index", "delete_backing_index"];
        if (entries.length !== 1 || !allowed.includes(entries[0]![0])) {
            throw badRequest(`data stream modify action [${position}] must contain exactly one supported backing index action`);
        }
        const [action, rawDefinition] = entries[0]!;
        const definition = asObject(rawDefinition);
        if (!definition)
            throw badRequest(`data stream modify action [${position}] [${action}] must be an object`);
        const unknown = Object.keys(definition).find((key) => key !== "data_stream" && key !== "index" && key !== "failure_store");
        if (unknown)
            throw badRequest(`unknown data stream modify field [${unknown}]`);
        if (definition.failure_store !== undefined && typeof definition.failure_store !== "boolean") {
            throw badRequest(`data stream modify action [${position}] [failure_store] must be a boolean`);
        }
        if (typeof definition.data_stream !== "string" || !definition.data_stream) {
            throw badRequest(`data stream modify action [${position}] requires [data_stream]`);
        }
        if (typeof definition.index !== "string" || !definition.index) {
            throw badRequest(`data stream modify action [${position}] requires [index]`);
        }
        return {
            action: action as DataStreamModifyAction["action"],
            dataStream: definition.data_stream,
            index: definition.index,
            ...(definition.failure_store === undefined ? {} : { failureStore: definition.failure_store }),
        };
    });
}

function synonymsPageNumber(url: URL, name: string, defaultValue: number) {
    const value = url.searchParams.get(name);
    if (value === null)
        return defaultValue;
    const number = Number(value);
    if (!Number.isSafeInteger(number) || number < 0)
        throw badRequest("synonyms [" + name + "] must be a non-negative integer");
    return number;
}

function booleanParameter(url: URL, name: string, defaultValue: boolean) {
    const value = url.searchParams.get(name);
    if (value === null)
        return defaultValue;
    if (value === "true")
        return true;
    if (value === "false")
        return false;
    throw badRequest("[" + name + "] must be a boolean");
}

function synonymsBooleanParameter(url: URL, name: string, defaultValue: boolean) {
    return booleanParameter(url, name, defaultValue);
}

function mappedField(mappings: Record<string,unknown>|undefined, fieldName: string) {
    if (!mappings)
        return undefined;
    let current = mappings;
    for (const segment of fieldName.split(".")) {
        const properties = asObject(current.properties) ?? {};
        const fields = asObject(current.fields) ?? {};
        const field = asObject(ownValue(properties, segment) ?? ownValue(fields, segment));
        if (!field)
            return undefined;
        current = field;
    }
    return current;
}

function nativeFieldCapabilitiesForRequest(engine: ElasticsearchEngine, request: FieldCapabilitiesRequest) {
    const resolved = resolveLocalIndices(engine, request.indices.length > 0 ? request.indices : ["*"], {
        allowNoIndices: true,
        ignoreUnavailable: false,
        expandOpen: true,
        expandClosed: false,
        expandHidden: false,
    });
    const requestedTypes = new Set(request.types);
    const fieldResponses = resolved.indices.map((resolvedIndex) => {
        const metadata = engine.getIndex(resolvedIndex.name);
        const rawMappings = asObject(asObject(engine.getMappings(resolvedIndex.name)[resolvedIndex.name])?.mappings) ?? {};
        const mappings = {
            ...rawMappings,
            runtime: { ...asObject(rawMappings.runtime), ...request.runtimeFields },
        };
        const fields = [];
        for (const entry of mappingFieldEntries(mappings)) {
            if (!request.fields.some((pattern) => wildcardMatch(pattern, entry.name)))
                continue;
            const type = String(entry.mapping.type ?? "object");
            if (requestedTypes.size > 0 && !requestedTypes.has(type))
                continue;
            const meta = Object.fromEntries(Object.entries(asObject(entry.mapping.meta) ?? {}).flatMap(([key, value]) => {
                if (typeof value === "string")
                    return [[key, value]];
                if (Array.isArray(value) && value.every((item) => typeof item === "string"))
                    return [[key, value.join(",")]];
                return [];
            }));
            const metricType = typeof entry.mapping.time_series_metric === "string"
                && ["gauge", "counter", "histogram", "position"].includes(entry.mapping.time_series_metric)
                ? entry.mapping.time_series_metric
                : undefined;
            fields.push({
                name: entry.name,
                type,
                metadataField: entry.mapping.metadata_field === true,
                searchable: entry.mapping.index !== false && type !== "object" && type !== "nested",
                aggregatable: type !== "object" && type !== "nested"
                    && (type !== "text" || entry.mapping.fielddata === true)
                    && entry.mapping.doc_values !== false,
                dimension: entry.mapping.time_series_dimension === true,
                ...(metricType === undefined ? {} : { metricType }),
                meta,
                inference: type === "semantic_text" || entry.mapping.inference === true,
                ...(typeof entry.mapping.analyzer === "string" ? { indexAnalyzer: entry.mapping.analyzer } : {}),
                ...(entry.mapping.index_local_analyzer === true ? { indexLocalAnalyzer: true } : {}),
            });
        }
        const mode = String(metadata.settings["index.mode"] ?? asObject(metadata.settings.index)?.mode ?? "standard");
        const indexMode = INDEX_MODES.find((candidate) => candidate === mode) ?? "standard";
        return {
            indexName: metadata.name,
            fields,
            canMatch: true,
            indexMode,
            numberOfShards: primaryShardCount(metadata),
            indexSettingsVersion: BigInt(Math.max(0, metadata.settingsVersion ?? 0)),
            mappingVersion: BigInt(Math.max(0, metadata.mappingVersion ?? 0)),
        };
    });
    return encodeFieldCapabilitiesResponsePayload(fieldResponses);
}

function snapshotStringList(value: unknown, name: string) {
    if (value === undefined)
        return undefined;
    if (typeof value === "string")
        return value.split(",").map((entry) => entry.trim()).filter(Boolean);
    if (Array.isArray(value) && value.every((entry) => typeof entry === "string")) {
        return value.flatMap((entry) => entry.split(",").map((part) => part.trim()).filter(Boolean));
    }
    throw badRequest(`snapshot [${name}] must be a comma-separated string or an array of strings`);
}

function snapshotBoolean(body: Record<string,unknown>, name: string, url: URL, defaultValue: boolean) {
    const value = body[name] ?? url.searchParams.get(name) ?? undefined;
    if (value === undefined)
        return defaultValue;
    if (value === true || value === "true")
        return true;
    if (value === false || value === "false")
        return false;
    throw badRequest(`snapshot [${name}] must be a boolean`);
}

function roundedSlmDate(value: Date, unit: string) {
    if (!unit)
        return value;
    const time = value.getTime();
    if (unit === "y")
        return new Date(Date.UTC(value.getUTCFullYear(), 0, 1));
    if (unit === "M")
        return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), 1));
    if (unit === "w") {
        const day = value.getUTCDay();
        return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate() - ((day + 6) % 7)));
    }
    if (unit === "d")
        return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate()));
    if (unit === "h" || unit === "H")
        return new Date(Math.floor(time / 3_600_000) * 3_600_000);
    if (unit === "m")
        return new Date(Math.floor(time / 60_000) * 60_000);
    if (unit === "s")
        return new Date(Math.floor(time / 1_000) * 1_000);
    return value;
}

function formatSlmDate(value: Date, pattern: string) {
    const parts: Record<string, string> = {
        yyyy: String(value.getUTCFullYear()).padStart(4, "0"),
        yy: String(value.getUTCFullYear() % 100).padStart(2, "0"),
        MM: String(value.getUTCMonth() + 1).padStart(2, "0"),
        dd: String(value.getUTCDate()).padStart(2, "0"),
        HH: String(value.getUTCHours()).padStart(2, "0"),
        mm: String(value.getUTCMinutes()).padStart(2, "0"),
        ss: String(value.getUTCSeconds()).padStart(2, "0"),
    };
    return pattern.replace(/yyyy|yy|MM|dd|HH|mm|ss/g, (token) => parts[token] ?? token);
}

function expandSlmSnapshotName(pattern: string, now = Date.now()) {
    const unwrapped = pattern.startsWith("<") && pattern.endsWith(">") ? pattern.slice(1, -1) : pattern;
    return unwrapped.replace(/\{now((?:[+-]\d+[yMwdhHms])*)(?:\/([yMwdhHms]))?(?:\{([^{}|]+)(?:\|[^{}]*)?\})?\}/g, (_match, offsetText: string, roundUnit, format) => {
        let date = new Date(now);
        for (const offset of offsetText.matchAll(/([+-])(\d+)([yMwdhHms])/g)) {
            const direction = offset[1] === "+" ? 1 : -1;
            const amount = Number(offset[2]) * direction;
            const unit = offset[3];
            if (unit === "y")
                date.setUTCFullYear(date.getUTCFullYear() + amount);
            else if (unit === "M")
                date.setUTCMonth(date.getUTCMonth() + amount);
            else if (unit === "w")
                date.setUTCDate(date.getUTCDate() + amount * 7);
            else if (unit === "d")
                date.setUTCDate(date.getUTCDate() + amount);
            else
                date = new Date(date.getTime() + amount * ({ h: 3_600_000, H: 3_600_000, m: 60_000, s: 1_000 }[unit ?? ""] ?? 0));
        }
        date = roundedSlmDate(date, roundUnit);
        return formatSlmDate(date, format ?? "yyyy.MM.dd");
    });
}

function newSlmSnapshotName(pattern: string, now = Date.now()) {
    const expanded = expandSlmSnapshotName(pattern, now).toLowerCase();
    const suffix = randomUUID().replaceAll("-", "");
    return `${expanded}-${suffix}`;
}

async function executeSlmPolicy(context: HttpContext, policyName: string, options: {now?: number; [key: string]: unknown} = {}) {
    const current = context.engine.getSlmPolicy(policyName);
    const now = options.now ?? Date.now();
    const snapshotName = newSlmSnapshotName(current.policy.name, now);
    const policy = await context.engine.beginSlmExecution(policyName, snapshotName, { ...options, now });
    if (!policy)
        return undefined;
    try {
        await context.snapshots.create(policy.policy.repository, snapshotName, {
            ...(policy.policy.config.indices ? { indices: policy.policy.config.indices } : {}),
            ignoreUnavailable: policy.policy.config.ignore_unavailable,
            includeGlobalState: policy.policy.config.include_global_state,
            ...(policy.policy.config.feature_states ? { featureStates: policy.policy.config.feature_states } : {}),
            metadata: { ...(policy.policy.config.metadata ?? {}), policy: policy.name },
        });
        await context.engine.completeSlmExecution(policyName, { snapshotName, success: true });
        return { snapshot_name: snapshotName };
    }
    catch (error) {
        await context.engine.completeSlmExecution(policyName, {
            snapshotName,
            success: false,
            cause: error instanceof Error ? error.message : String(error),
        });
        throw error;
    }
}

async function executeSlmRetention(context: HttpContext) {
    const started = Date.now();
    const configuredDuration = context.engine.getEffectiveClusterSetting("slm.retention_duration");
    const retentionDuration = ilmDurationMilliseconds(configuredDuration) ?? 3_600_000;
    const deadline = retentionDuration === -1 ? Number.POSITIVE_INFINITY : started + retentionDuration;
    const deletedByPolicy: Record<string, number> = {};
    const failuresByPolicy: Record<string, number> = {};
    let failed = false;
    let timedOut = false;
    for (const policy of context.engine.listSlmPolicies()) {
        if (Date.now() >= deadline) {
            timedOut = true;
            break;
        }
        const retention = policy.policy.retention;
        if (!retention)
            continue;
        try {
            const result = await context.snapshots.getSnapshots(policy.policy.repository);
            const owned = result.snapshots
                .filter((snapshot) => snapshot.metadata?.policy === policy.name)
                .sort((left, right) => right.start_time_in_millis - left.start_time_in_millis);
            const expireAfter = retention.expire_after === "0" ? 0 : ilmDurationMilliseconds(retention.expire_after);
            const expirationEnabled = expireAfter !== undefined && expireAfter !== -1;
            const cutoff = expirationEnabled ? Date.now() - expireAfter : undefined;
            const toDelete = owned.filter((snapshot, index) => index >= retention.min_count
                && (index >= retention.max_count || cutoff !== undefined && snapshot.start_time_in_millis < cutoff));
            for (const snapshot of toDelete) {
                if (Date.now() >= deadline) {
                    timedOut = true;
                    break;
                }
                try {
                    await context.snapshots.deleteSnapshots(policy.policy.repository, snapshot.snapshot);
                    deletedByPolicy[policy.name] = (deletedByPolicy[policy.name] ?? 0) + 1;
                }
                catch {
                    failed = true;
                    failuresByPolicy[policy.name] = (failuresByPolicy[policy.name] ?? 0) + 1;
                }
            }
        }
        catch {
            failed = true;
            failuresByPolicy[policy.name] = (failuresByPolicy[policy.name] ?? 0) + 1;
        }
        if (timedOut)
            break;
    }
    await context.engine.recordSlmRetention(deletedByPolicy, failuresByPolicy, Date.now() - started, failed, timedOut);
    return { acknowledged: false };
}

function searchableSnapshotIndex(metadata: IndexMetadata) {
    const settings = flattenIndexSettings(metadata.settings);
    return typeof settings["index.store.snapshot.repository_name"] === "string"
        && typeof settings["index.store.snapshot.snapshot_name"] === "string";
}

function sharedSnapshotCacheStats() {
    return {
        shared_cache: {
            reads: 0,
            bytes_read_in_bytes: 0,
            writes: 0,
            bytes_written_in_bytes: 0,
            evictions: 0,
            num_regions: 0,
            size_in_bytes: 0,
            region_size_in_bytes: 0,
        },
    };
}

async function dispatchSearchableSnapshotsRequest(context: HttpContext, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [first, second, third, fourth] = parts;
    if (first === "_searchable_snapshots") {
        if (second === "cache" && third === "stats" && parts.length === 3 && method === "GET") {
            sendJson(response, 200, { nodes: Object.fromEntries(context.cluster.nodes().map((node) => [node.id, sharedSnapshotCacheStats()])) });
            return true;
        }
        if (second && third === "cache" && fourth === "stats" && parts.length === 4 && method === "GET") {
            const selectors = second.split(",");
            const nodes = context.cluster.nodes().filter((node) => selectors.some((selector) => wildcardMatch(selector, node.id) || wildcardMatch(selector, node.name)));
            sendJson(response, 200, { nodes: Object.fromEntries(nodes.map((node) => [node.id, sharedSnapshotCacheStats()])) });
            return true;
        }
        if (second === "cache" && third === "clear" && parts.length === 3 && method === "POST") {
            sendJson(response, 200, {});
            return true;
        }
        if (second === "stats" && parts.length === 2 && method === "GET") {
            const level = url.searchParams.get("level") ?? "indices";
            if (!["cluster", "indices", "shards"].includes(level))
                throw badRequest("searchable snapshot stats [level] must be [cluster], [indices], or [shards]");
            const indices = context.engine.listIndices().filter(searchableSnapshotIndex);
            sendJson(response, 200, {
                stats: level === "cluster" ? {} : Object.fromEntries(indices.map((index) => [index.name, {}])),
                total: {},
            });
            return true;
        }
    }
    if (first && second === "_searchable_snapshots") {
        if (third === "cache" && fourth === "clear" && parts.length === 4 && method === "POST") {
            const allowNoIndices = queryBooleanParameter(url, "allow_no_indices", true);
            const ignoreUnavailable = queryBooleanParameter(url, "ignore_unavailable", false);
            try {
                const indices = context.engine.listIndices(first);
                if (!allowNoIndices && indices.length === 0)
                    throw notFound("index_not_found_exception", `no indices match [${first}]`);
            }
            catch (error) {
                const wildcard = /[*?]/.test(first) || first === "_all";
                if (!(error instanceof ApiError && error.statusCode === 404 && (ignoreUnavailable || wildcard && allowNoIndices)))
                    throw error;
            }
            sendJson(response, 200, {});
            return true;
        }
        if (third === "stats" && parts.length === 3 && method === "GET") {
            const level = url.searchParams.get("level") ?? "indices";
            if (!["cluster", "indices", "shards"].includes(level))
                throw badRequest("searchable snapshot stats [level] must be [cluster], [indices], or [shards]");
            const indices = context.engine.listIndices(first).filter(searchableSnapshotIndex);
            sendJson(response, 200, {
                stats: level === "cluster" ? {} : Object.fromEntries(indices.map((index) => [index.name, {}])),
                total: {},
            });
            return true;
        }
    }
    return false;
}

async function dispatchSnapshotRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_snapshot")
        return false;
    const repository = parts[1];
    const snapshot = parts[2];
    const operation = parts[3];
    if (parts.length === 1 && method === "GET") {
        sendJson(response, 200, context.snapshots.getRepositories());
        return true;
    }
    if (parts.length === 2 && repository) {
        if (repository === "_status" && method === "GET") {
            sendJson(response, 200, await context.snapshots.repositoryStatus());
            return true;
        }
        if (method === "GET") {
            sendJson(response, 200, context.snapshots.getRepositories(repository));
            return true;
        }
        if (method === "PUT" || method === "POST") {
            sendJson(response, 200, await context.snapshots.register(repository, await readJson(request, context.maxRequestBytes)));
            return true;
        }
        if (method === "DELETE") {
            sendJson(response, 200, await context.snapshots.deleteRepositories(repository));
            return true;
        }
    }
    if (parts.length === 3 && repository && snapshot) {
        if (snapshot === "_status" && method === "GET") {
            sendJson(response, 200, await context.snapshots.getStatus(repository));
            return true;
        }
        if (snapshot === "_verify" && method === "POST") {
            const node = context.cluster.localNode;
            sendJson(response, 200, await context.snapshots.verify(repository, {
                id: node.id,
                name: node.name,
                transportAddress: node.transportAddress,
            }));
            return true;
        }
        if (snapshot === "_analyze" && method === "POST") {
            sendJson(response, 200, await context.snapshots.analyze(repository));
            return true;
        }
        if (snapshot === "_cleanup" && method === "POST") {
            sendJson(response, 200, await context.snapshots.cleanup(repository));
            return true;
        }
        if (snapshot === "_verify_integrity" && method === "POST") {
            sendJson(response, 200, await context.snapshots.verifyIntegrity(repository));
            return true;
        }
        if (method === "GET") {
            sendJson(response, 200, await context.snapshots.getSnapshots(repository, snapshot));
            return true;
        }
        if (method === "POST" || method === "PUT") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const indices = snapshotStringList(body.indices ?? url.searchParams.get("indices") ?? undefined, "indices");
            const featureStates = snapshotStringList(body.feature_states, "feature_states");
            const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
            if (body.metadata !== undefined && !metadata)
                throw badRequest("snapshot [metadata] must be an object");
            const result = await context.snapshots.create(repository, snapshot, {
                ...(indices ? { indices } : {}),
                ignoreUnavailable: snapshotBoolean(body, "ignore_unavailable", url, false),
                includeGlobalState: snapshotBoolean(body, "include_global_state", url, true),
                ...(featureStates === undefined ? {} : { featureStates }),
                ...(metadata ? { metadata } : {}),
            });
            sendJson(response, 200, result);
            return true;
        }
        if (method === "DELETE") {
            sendJson(response, 200, await context.snapshots.deleteSnapshots(repository, snapshot));
            return true;
        }
    }
    if (parts.length === 4 && repository && snapshot && operation) {
        if (operation === "_mount" && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body || typeof body.index !== "string" || body.index.trim() === "") {
                throw badRequest("searchable snapshot mount requires an [index]");
            }
            const unknown = Object.keys(body).find((field) => !["index", "renamed_index", "index_settings", "ignore_index_settings"].includes(field));
            if (unknown)
                throw badRequest(`unknown searchable snapshot mount field [${unknown}]`);
            if (body.renamed_index !== undefined && (typeof body.renamed_index !== "string" || body.renamed_index.trim() === "")) {
                throw badRequest("searchable snapshot [renamed_index] must be a non-empty string");
            }
            const indexSettings = body.index_settings === undefined ? {} : asObject(body.index_settings);
            if (!indexSettings)
                throw badRequest("searchable snapshot [index_settings] must be an object");
            const ignoreIndexSettings = snapshotStringList(body.ignore_index_settings, "ignore_index_settings");
            const storage = url.searchParams.get("storage") ?? "full_copy";
            if (storage !== "full_copy" && storage !== "shared_cache")
                throw badRequest("searchable snapshot [storage] must be [full_copy] or [shared_cache]");
            queryBooleanParameter(url, "wait_for_completion", false);
            const targetName = typeof body.renamed_index === "string" ? body.renamed_index : body.index;
            try {
                context.engine.getIndex(targetName);
                throw conflict("resource_already_exists_exception", `index [${targetName}] already exists`);
            }
            catch (error) {
                if (!(error instanceof ApiError) || error.type !== "index_not_found_exception")
                    throw error;
            }
            const snapshotSettings = {
                ...indexSettings,
                "index.store.snapshot.repository_name": repository,
                "index.store.snapshot.snapshot_name": snapshot,
                "index.store.snapshot.index_name": body.index,
                "index.store.snapshot.storage": storage,
            };
            const ignoredSettings = new Set(ignoreIndexSettings ?? []);
            for (const setting of ["index.blocks.write", "index.blocks.read_only", "index.blocks.read", "index.blocks.metadata"]) {
                ignoredSettings.add(setting);
            }
            const escapedIndex = body.index.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
            const result = await context.snapshots.restore(repository, snapshot, {
                indices: [body.index],
                renamePattern: `^${escapedIndex}$`,
                renameReplacement: targetName,
                indexSettings: snapshotSettings,
                ignoreIndexSettings: [...ignoredSettings],
                includeAliases: true,
                includeGlobalState: false,
            });
            await context.engine.putSettings(targetName, {
                "index.blocks.write": true,
                "index.store.snapshot.repository_name": repository,
                "index.store.snapshot.snapshot_name": snapshot,
                "index.store.snapshot.index_name": body.index,
                "index.store.snapshot.storage": storage,
            });
            sendJson(response, 200, { snapshot: result.snapshot });
            return true;
        }
        if (operation === "_status" && method === "GET") {
            sendJson(response, 200, await context.snapshots.getStatus(repository, snapshot));
            return true;
        }
        if (operation === "_restore" && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const indices = snapshotStringList(body.indices, "indices");
            const featureStates = snapshotStringList(body.feature_states, "feature_states");
            const ignoreIndexSettings = snapshotStringList(body.ignore_index_settings, "ignore_index_settings");
            const indexSettings = body.index_settings === undefined ? undefined : asObject(body.index_settings);
            if (body.index_settings !== undefined && !indexSettings)
                throw badRequest("snapshot [index_settings] must be an object");
            for (const [name, value] of Object.entries(body)) {
                if (!["indices", "ignore_unavailable", "include_global_state", "include_aliases", "rename_pattern", "rename_replacement", "index_settings", "ignore_index_settings", "feature_states", "partial"].includes(name)) {
                    throw badRequest(`unknown snapshot restore field [${name}]`);
                }
                if (["rename_pattern", "rename_replacement"].includes(name) && typeof value !== "string") {
                    throw badRequest(`snapshot [${name}] must be a string`);
                }
                if (name === "partial" && typeof value !== "boolean")
                    throw badRequest("snapshot [partial] must be a boolean");
            }
            sendJson(response, 200, await context.snapshots.restore(repository, snapshot, {
                ...(indices ? { indices } : {}),
                ignoreUnavailable: snapshotBoolean(body, "ignore_unavailable", url, false),
                includeAliases: snapshotBoolean(body, "include_aliases", url, true),
                includeGlobalState: snapshotBoolean(body, "include_global_state", url, false),
                ...(featureStates === undefined ? {} : { featureStates }),
                ...(typeof body.rename_pattern === "string" ? { renamePattern: body.rename_pattern } : {}),
                ...(typeof body.rename_replacement === "string" ? { renameReplacement: body.rename_replacement } : {}),
                ...(indexSettings ? { indexSettings } : {}),
                ...(ignoreIndexSettings ? { ignoreIndexSettings } : {}),
            }));
            return true;
        }
    }
    if (parts.length === 5 && repository && snapshot && operation === "_clone" && parts[4] && method === "PUT") {
        sendJson(response, 200, await context.snapshots.clone(repository, snapshot, parts[4]));
        return true;
    }
    return false;
}

async function dispatchIndexTransform(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [sourceName, action, targetName] = parts;
    if (!sourceName || !targetName || parts.length !== 3
        || (action !== "_clone" && action !== "_shrink" && action !== "_split")
        || (method !== "PUT" && method !== "POST"))
        return false;
    const operation = action.slice(1);
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body)
        throw badRequest("index transform request body must be an object");
    const unknown = Object.keys(body).find((key) => key !== "settings" && key !== "aliases");
    if (unknown)
        throw badRequest(`unknown index transform field [${unknown}]`);
    const settings = body.settings === undefined ? {} : asObject(body.settings);
    const aliases = body.aliases === undefined ? {} : asObject(body.aliases);
    if (!settings)
        throw badRequest("index transform [settings] must be an object");
    if (!aliases)
        throw badRequest("index transform [aliases] must be an object");
    const sourceMetadata = context.engine.getIndex(sourceName);
    const sourceHealth = context.engine.health(sourceName, context.cluster.dataNodeCount);
    const pastTense = operation === "clone" ? "cloned" : operation === "shrink" ? "shrunk" : "split";
    if (sourceHealth.status !== "green") {
        throw new ApiError(400, "illegal_state_exception", `source index [${sourceName}] must have green health before it can be ${pastTense}`);
    }
    const targetSettingsForWait = flattenIndexSettings(sourceMetadata.settings);
    if (operation === "clone") {
        delete targetSettingsForWait["index.number_of_replicas"];
        delete targetSettingsForWait["index.auto_expand_replicas"];
    }
    for (const [name, value] of Object.entries(flattenIndexSettings(settings))) {
        if (value === null)
            delete targetSettingsForWait[name];
        else
            targetSettingsForWait[name] = value;
    }
    const replicas = Number(targetSettingsForWait["index.number_of_replicas"] ?? 1);
    if (!Number.isInteger(replicas) || replicas < 0)
        throw badRequest("target [index.number_of_replicas] must be a non-negative integer");
    const totalCopiesPerShard = 1 + replicas;
    const waitForActiveShards = url.searchParams.get("wait_for_active_shards") ?? "1";
    const requiredCopies = waitForActiveShards === "all" ? totalCopiesPerShard : Number(waitForActiveShards);
    if (!Number.isInteger(requiredCopies) || requiredCopies < 1 || requiredCopies > totalCopiesPerShard) {
        throw badRequest("[wait_for_active_shards] must be [all] or a positive integer up to the number of copies per shard");
    }
    if (operation === "shrink") {
        const allocations = shardAllocationPlan(context.engine, context.cluster, [sourceMetadata]).get(sourceName);
        let commonNodes: Set<string> | undefined;
        for (const copies of allocations?.values() ?? []) {
            const nodes = new Set(copies.flatMap((copy) => copy.node && copy.state === "STARTED" ? [copy.node.id] : []));
            commonNodes = commonNodes === undefined
                ? nodes
                : new Set([...commonNodes].filter((nodeId) => nodes.has(nodeId)));
        }
        if (!commonNodes || commonNodes.size === 0) {
            throw badRequest("a copy of every source shard must reside on the same node before shrinking");
        }
    }
    const target = await context.engine.transformIndex(operation as IndexTransform, sourceName, targetName, settings, aliases);
    const targetHealth = context.engine.health(target.name, context.cluster.dataNodeCount);
    const targetShardCount = context.engine.shardCount(target.name);
    const activeCopies = targetShardCount === 0 ? 0 : targetHealth.active_shards / targetShardCount;
    sendJson(response, 200, {
        acknowledged: true,
        shards_acknowledged: activeCopies >= requiredCopies,
        index: target.name,
    });
    return true;
}

async function dispatchHealthReportRequest(context: HttpContext, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_health_report" || method !== "GET" || parts.length > 2)
        return false;
    const available = new Set(["master_is_stable", "shards_availability", "disk", "ilm", "slm"]);
    const requested = (parts[1] ?? [...available].join(",")).split(",").map((name) => name.trim()).filter(Boolean);
    const unknown = requested.find((name) => !available.has(name));
    if (unknown)
        throw notFound("resource_not_found_exception", `health indicator [${unknown}] not found`);
    const verbose = queryBooleanParameter(url, "verbose", true);
    const size = Number(url.searchParams.get("size") ?? 1_000);
    if (!Number.isSafeInteger(size) || size < 0)
        throw badRequest("[size] must be a non-negative integer");
    void verbose;
    void size;
    if (url.searchParams.has("timeout"))
        eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
    const nodes = context.cluster.nodes();
    const master = context.cluster.masterNodeId ? context.cluster.nodeById(context.cluster.masterNodeId) : undefined;
    const assignments = context.engine.getShardAllocationAssignments();
    const countAssignments = (primary: boolean, state: string) => assignments.filter((entry) => entry.primary === primary && entry.state === state).length;
    const startedPrimaries = countAssignments(true, "STARTED");
    const startedReplicas = countAssignments(false, "STARTED");
    const unassignedPrimaries = countAssignments(true, "UNASSIGNED");
    const unassignedReplicas = countAssignments(false, "UNASSIGNED");
    const shardStatus = unassignedPrimaries > 0 ? "red" : unassignedReplicas > 0 ? "yellow" : "green";
    const indicators: Record<string, unknown> = {};
    if (requested.includes("master_is_stable")) {
        const status = !master ? "red" : context.cluster.hasQuorum ? "green" : "yellow";
        indicators.master_is_stable = {
            status,
            symptom: !master ? "The cluster does not have an elected coordinator." : context.cluster.hasQuorum ? "The cluster coordinator is stable." : "The cluster coordinator is operating without a voting majority.",
            ...(master ? { details: { current_master: { node_id: master.id, name: master.name }, recent_masters: [{ node_id: master.id, name: master.name }] } } : {}),
        };
    }
    if (requested.includes("shards_availability")) {
        indicators.shards_availability = {
            status: shardStatus,
            symptom: unassignedPrimaries > 0 ? "One or more primary shards are unassigned." : unassignedReplicas > 0 ? "One or more replica shards are unassigned." : "All assigned shards are available.",
            details: {
                creating_primaries: 0,
                creating_replicas: 0,
                initializing_primaries: 0,
                initializing_replicas: 0,
                restarting_primaries: 0,
                restarting_replicas: 0,
                started_primaries: startedPrimaries,
                started_replicas: startedReplicas,
                unassigned_primaries: unassignedPrimaries,
                unassigned_replicas: unassignedReplicas,
            },
        };
    }
    if (requested.includes("disk")) {
        indicators.disk = {
            status: "unknown",
            symptom: "Disk watermark metrics are not reported by the current node monitor.",
            details: {
                indices_with_readonly_block: context.engine.listIndices().filter((index) => index.settings["index.blocks.read_only_allow_delete"] === true).length,
                nodes_with_enough_disk_space: 0,
                nodes_over_high_watermark: 0,
                nodes_over_flood_stage_watermark: 0,
                nodes_with_unknown_disk_status: nodes.length,
            },
        };
    }
    if (requested.includes("ilm")) {
        const policies = context.engine.listIlmPolicies();
        indicators.ilm = {
            status: context.engine.getIlmOperationMode() === "RUNNING" ? "green" : "yellow",
            symptom: context.engine.getIlmOperationMode() === "RUNNING" ? "Index lifecycle management is running." : `Index lifecycle management is ${context.engine.getIlmOperationMode().toLowerCase()}.`,
            details: { ilm_status: context.engine.getIlmOperationMode(), policies: policies.length, stagnating_indices: 0 },
        };
    }
    if (requested.includes("slm")) {
        const policies = context.engine.getSlmPoliciesWithInfo();
        indicators.slm = {
            status: context.engine.getSlmOperationMode() === "RUNNING" ? "green" : context.engine.getSlmOperationMode() === "STOPPED" ? "yellow" : "yellow",
            symptom: context.engine.getSlmOperationMode() === "RUNNING" ? "Snapshot lifecycle management is running." : `Snapshot lifecycle management is ${context.engine.getSlmOperationMode().toLowerCase()}.`,
            details: { slm_status: context.engine.getSlmOperationMode(), policies: Object.keys(policies).length, unhealthy_policies: { count: 0 } },
        };
    }
    const selected = Object.fromEntries(requested.filter((name) => Object.hasOwn(indicators, name)).map((name) => [name, indicators[name]]));
    const statuses = Object.values(selected).map((indicator) => String(asObject(indicator)?.status ?? "unknown"));
    const status = statuses.includes("red") ? "red" : statuses.includes("yellow") ? "yellow" : statuses.includes("unknown") ? "unknown" : "green";
    sendJson(response, 200, { cluster_name: context.engine.clusterName, status, indicators: selected });
    return true;
}

async function dispatchLicenseRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_license")
        return false;
    if (parts.length === 1 && method === "GET") {
        if (url.searchParams.has("accept_enterprise") && !queryBooleanParameter(url, "accept_enterprise", true)) {
            throw badRequest("[accept_enterprise] may not be false");
        }
        queryBooleanParameter(url, "local", true);
        sendJson(response, 200, context.engine.getLicenseInformation());
        return true;
    }
    if (parts.length === 2 && method === "GET" && parts[1] === "basic_status") {
        sendJson(response, 200, context.engine.getBasicLicenseStatus());
        return true;
    }
    if (parts.length === 2 && method === "GET" && parts[1] === "trial_status") {
        sendJson(response, 200, context.engine.getTrialLicenseStatus());
        return true;
    }
    if (parts.length === 2 && method === "POST" && parts[1] === "start_basic") {
        sendJson(response, 200, await context.engine.startBasicLicense(queryBooleanParameter(url, "acknowledge", false)));
        return true;
    }
    if (parts.length === 2 && method === "POST" && parts[1] === "start_trial") {
        sendJson(response, 200, await context.engine.startTrialLicense(queryBooleanParameter(url, "acknowledge", false), url.searchParams.get("type") ?? "trial"));
        return true;
    }
    if (parts.length === 1 && (method === "PUT" || method === "POST")) {
        const body = await readJson(request, context.maxRequestBytes);
        sendJson(response, 200, await context.engine.updateLicense(body, queryBooleanParameter(url, "acknowledge", false)));
        return true;
    }
    if (parts.length === 1 && method === "DELETE") {
        sendJson(response, 200, await context.engine.deleteLicense());
        return true;
    }
    return false;
}

async function dispatchXpackRequest(context: HttpContext, response: ServerResponse, method: string, parts: string[]) {
    if (parts[0] !== "_xpack")
        return false;
    if (method !== "GET")
        return false;
    const featureStates = Object.fromEntries(XPACK_FEATURE_NAMES.map((name) => {
        const supported = XPACK_IMPLEMENTED_FEATURES.has(name);
        return [name, { available: supported, enabled: supported }];
    }));
    if (parts.length === 1) {
        sendJson(response, 200, {
            build: { hash: "typescript-source", date: new Date(0).toISOString() },
            features: featureStates,
            license: context.engine.getXPackLicenseInformation(),
            tagline: "You Know, for Search",
        });
        return true;
    }
    if (parts.length !== 2 || parts[1] !== "usage")
        return false;
    const feature = (name: string) => {
        const supported = XPACK_IMPLEMENTED_FEATURES.has(name);
        return { available: supported, enabled: supported };
    };
    const watches = context.engine.getWatchers();
    const activeWatches = watches.filter((watch) => watch.status.state.active).length;
    const nodes = context.cluster.nodes();
    const dataStreams = context.engine.getDataStreams();
    const zeroTierStats = (tier: string) => ({
        node_count: nodes.filter((node) => node.roles.includes(tier)).length,
        index_count: 0,
        total_shard_count: 0,
        primary_shard_count: 0,
        doc_count: 0,
        total_size_bytes: 0,
        primary_size_bytes: 0,
        primary_shard_size_avg_bytes: 0,
        primary_shard_size_median_bytes: 0,
        primary_shard_size_mad_bytes: 0,
    });
    const zeroTimeBuckets = Object.fromEntries(["lt_10ms", "lt_100ms", "lt_1s", "lt_10s", "lt_1m", "lt_10m", "lt_1h", "lt_10h", "lt_1d", "gt_1d"].map((key) => [key, 0]));
    const securityUsers = context.engine.getSecurityUsers();
    const securityRoles = context.engine.getSecurityRoles();
    const securityRoleMappings = Object.values(context.engine.getSecurityRoleMappings());
    const available = (name: string) => XPACK_IMPLEMENTED_FEATURES.has(name);
    const zeroBase = (name: string) => ({ available: available(name), enabled: available(name) });
    sendJson(response, 200, {
        aggregate_metric: zeroBase("aggregate_metric"),
        analytics: { ...zeroBase("analytics"), stats: {
                boxplot_usage: 0, cumulative_cardinality_usage: 0, string_stats_usage: 0, top_metrics_usage: 0,
                t_test_usage: 0, moving_percentiles_usage: 0, normalize_usage: 0, rate_usage: 0,
            } },
        archive: { ...zeroBase("archive"), indices_count: 0 },
        watcher: {
            ...feature("watcher"),
            execution: { actions: { _all: { total: 0, total_time_in_ms: 0 } } },
            watch: {
                input: { _all: { total: watches.length, active: activeWatches } },
                trigger: { _all: { total: watches.length, active: activeWatches } },
            },
            count: { total: watches.length, active: activeWatches },
        },
        ccr: { ...zeroBase("ccr"), auto_follow_patterns_count: 0, follower_indices_count: 0 },
        data_tiers: {
            ...zeroBase("data_tiers"),
            data_warm: zeroTierStats("data_warm"),
            data_cold: zeroTierStats("data_cold"),
            data_frozen: zeroTierStats("data_frozen"),
            data_content: zeroTierStats("data_content"),
            data_hot: zeroTierStats("data_hot"),
        },
        eql: { ...zeroBase("eql"), features: {}, queries: {} },
        esql: {
            ...zeroBase("esql"),
            features: {}, queries: {}, functions: {}, settings: {}, took: zeroTimeBuckets,
            resolved_settings: {}, view_settings: {}, view_resolved_settings: {},
        },
        graph: zeroBase("graph"),
        ilm: { policy_count: context.engine.listIlmPolicies().length, policy_stats: [] },
        logstash: zeroBase("logstash"),
        ml: {
            ...zeroBase("ml"),
            datafeeds: { _all: { count: 0 } },
            jobs: { _all: { count: 0, detectors: {}, created_by: {}, model_size: {}, forecasts: { total: 0, forecasted_jobs: 0 } } },
            node_count: nodes.length,
            data_frame_analytics_jobs: { _all: { count: 0 } },
            inference: {
                ingest_processors: { _all: {
                        num_docs_processed: { max: 0, sum: 0, min: 0 }, pipelines: { count: 0 },
                        num_failures: { max: 0, sum: 0, min: 0 }, time_ms: { max: 0, sum: 0, min: 0 },
                    } },
                trained_models: { _all: { count: 0 } },
            },
        },
        monitoring: { ...zeroBase("monitoring"), collection_enabled: false, enabled_exporters: {} },
        rollup: zeroBase("rollup"),
        spatial: zeroBase("spatial"),
        searchable_snapshots: { ...zeroBase("searchable_snapshots"), indices_count: 0 },
        security: {
            ...zeroBase("security"),
            api_key_service: { enabled: true },
            anonymous: { enabled: false },
            audit: { enabled: false },
            fips_140: { enabled: false },
            ipfilter: { http: false, transport: false },
            realms: { native: { size: securityUsers.length } },
            role_mapping: {
                native: {
                    enabled: securityRoleMappings.filter((mapping) => mapping.enabled).length,
                    size: securityRoleMappings.length,
                },
            },
            roles: {
                native: { dls: false, fls: false, size: Object.keys(securityRoles).length },
                dls: { bit_set_cache: { count: 0, memory_in_bytes: 0, hits: 0, misses: 0, evictions: 0, hits_time_in_millis: 0, misses_time_in_millis: 0 } },
                file: { dls: false, fls: false, size: 0 },
            },
            ssl: { http: { enabled: context.tlsCertificates.length > 0 }, transport: { enabled: false } },
            system_key: { enabled: true },
            token_service: { enabled: true },
            operator_privileges: { available: false, enabled: false },
        },
        slm: {
            ...zeroBase("slm"),
            policy_count: Object.keys(context.engine.getSlmPoliciesWithInfo()).length,
            policy_stats: context.engine.getSlmStats(),
        },
        sql: { ...zeroBase("sql"), features: {}, queries: {} },
        transform: zeroBase("transform"),
        voting_only: zeroBase("voting_only"),
        data_streams: {
            ...zeroBase("data_streams"),
            data_streams: dataStreams.length,
            indices_count: dataStreams.reduce((count, stream) => count + stream.indices.length, 0),
        },
    });
    return true;
}

async function dispatchStreamsRequest(context: HttpContext, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_streams")
        return false;
    if (url.searchParams.has("master_timeout"))
        eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
    if (url.searchParams.has("timeout"))
        eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
    if (parts.length === 2 && parts[1] === "status" && method === "GET") {
        sendJson(response, 200, Object.fromEntries(STREAM_TYPES.map((name) => [name, {
                enabled: context.engine.getEffectiveClusterSetting(`streams.${name}.enabled`) === true,
            }])));
        return true;
    }
    if (parts.length !== 3 || !STREAM_TYPES.includes(parts[1]!) || method !== "POST")
        return false;
    const name = parts[1];
    const setting = `streams.${name}.enabled`;
    const operation = parts[2];
    if (operation !== "_enable" && operation !== "_disable")
        return false;
    if (operation === "_enable" && context.engine.getEffectiveClusterSetting(setting) !== true) {
        const indexCollision = context.engine.listIndices().some((index) => index.name === name || index.name.startsWith(`${name}.`));
        const streamCollision = context.engine.getDataStreams().some((stream) => stream.name === name || stream.name.startsWith(`${name}.`));
        if (indexCollision || streamCollision) {
            throw conflict("illegal_state_exception", `cannot enable stream type [${name}] while matching indices or data streams exist`);
        }
    }
    await context.engine.updateClusterSettings({ persistent: { [setting]: operation === "_enable" } });
    sendJson(response, 200, { acknowledged: true });
    return true;
}

async function dispatchFeatureRequest(context: HttpContext, response: ServerResponse, method: string, parts: string[]) {
    if (parts[0] !== "_features")
        return false;
    if (parts.length === 1 && method === "GET") {
        sendJson(response, 200, { features: SNAPSHOT_FEATURE_STATES });
        return true;
    }
    if (parts.length === 2 && parts[1] === "_reset" && method === "POST") {
        await context.engine.resetSnapshotFeatureStates();
        sendJson(response, 200, {
            features: SNAPSHOT_FEATURE_STATES.map(({ name }) => ({ feature_name: name, status: "SUCCESS" })),
        });
        return true;
    }
    return false;
}

async function dispatchQueryRulesRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_query_rules")
        return false;
    const pageParameter = (name: string, defaultValue: number) => {
        const raw = url.searchParams.get(name);
        if (raw === null)
            return defaultValue;
        const value = Number(raw);
        if (!Number.isSafeInteger(value) || value < 0)
            throw badRequest(`query rulesets [${name}] must be a non-negative integer`);
        return value;
    };
    if (parts.length === 1 && method === "GET") {
        sendJson(response, 200, context.engine.listQueryRulesets(pageParameter("from", 0), pageParameter("size", 100)));
        return true;
    }
    if (parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.engine.getQueryRuleset(parts[1]!));
        return true;
    }
    if (parts.length === 2 && method === "PUT") {
        sendJson(response, 200, await context.engine.putQueryRuleset(parts[1]!, await readJson(request, context.maxRequestBytes)));
        return true;
    }
    if (parts.length === 2 && method === "DELETE") {
        sendJson(response, 200, await context.engine.deleteQueryRuleset(parts[1]!));
        return true;
    }
    if (parts.length === 3 && parts[2] === "_test" && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        sendJson(response, 200, context.engine.testQueryRuleset(parts[1]!, body?.match_criteria));
        return true;
    }
    if (parts.length === 4 && parts[2] === "_rule") {
        if (method === "GET") {
            sendJson(response, 200, context.engine.getQueryRule(parts[1]!, parts[3]!));
            return true;
        }
        if (method === "PUT") {
            sendJson(response, 200, await context.engine.putQueryRule(parts[1]!, parts[3]!, await readJson(request, context.maxRequestBytes)));
            return true;
        }
        if (method === "DELETE") {
            sendJson(response, 200, await context.engine.deleteQueryRule(parts[1]!, parts[3]!));
            return true;
        }
    }
    return false;
}

function redactWatcherHistoryDocument(indexName: string, source: unknown) {
    if (!source || !/^\.watcher-history(?:-|$)/.test(indexName))
        return source;
    return redactWatcherSecrets(source);
}

function redactWatcherHistorySearch(result: SearchResult) {
    for (const hit of result.hits.hits) {
        const source = redactWatcherHistoryDocument(hit._index, hit._source);
        if (source === undefined)
            delete hit._source;
        else
            hit._source = source as Record<string, unknown>;
    }
    return result;
}

/**
 * Shapes a search result for a REST response. Search keeps every hit's version, sequence number,
 * and sort values because scrolling, shard merging, and ES|QL rely on them; Elasticsearch returns
 * them only when the request asks for them through `version`, `seq_no_primary_term`, or a sort.
 * Likewise, a search sorted by fields alone reports no scores unless it sets `track_scores`.
 */
/** Totals are counted up to this number unless a search asks for more. */
const defaultTotalHitsLimit = 10_000;

/** Writes the total like Elasticsearch: left out, as an object with a relation, or as a plain number for old clients. */
function presentTotalHits(result: SearchResult, request: SearchRequest, url: URL) {
    const { total, ...hits } = result.hits;
    if (request.track_total_hits === false)
        return { ...result, hits };
    if (url.searchParams.get("rest_total_hits_as_int") === "true")
        return { ...result, hits: { total: total.value, ...hits } };
    return request.track_total_hits === undefined && request.scroll === undefined && total.value > defaultTotalHitsLimit
        ? { ...result, hits: { total: { value: defaultTotalHitsLimit, relation: "gte" }, ...hits } } : result;
}

function presentTypedKeys<Result extends { aggregations?: unknown; suggest?: unknown }>(result: Result, request: SearchRequest, url: URL): Result {
    if (!queryBooleanParameter(url, "typed_keys", false))
        return result;
    const aggregations = asObject(result.aggregations);
    const suggestions = asObject(result.suggest);
    return {
        ...result,
        ...(aggregations ? { aggregations: typedAggregations(aggregations, asObject(request.aggs ?? request.aggregations) ?? {}) } : {}),
        ...(suggestions ? { suggest: typedSuggestions(suggestions, asObject(request.suggest) ?? {}) } : {}),
    };
}

function presentSearchResult(searchResult: SearchResult, request: SearchRequest | undefined, url: URL) {
    redactWatcherHistorySearch(searchResult);
    if (!request)
        return searchResult;
    const result = presentTypedKeys(presentTotalHits(searchResult, request, url), request, url);
    const keepVersion = request.version === true;
    const keepSequence = request.seq_no_primary_term === true;
    const keepSort = request.sort !== undefined || request.pit !== undefined || request.search_after !== undefined;
    const sortFields = request.sort === undefined ? ["_score"] : searchSortFields(request.sort);
    const keepScores = request.track_scores === true || sortFields.includes("_score");
    const keepMaxScore = request.track_scores === true || sortFields[0] === "_score";
    if (keepVersion && keepSequence && keepSort && keepScores && keepMaxScore)
        return result;
    const hits = result.hits.hits.map((hit) => {
        const { _version, _seq_no, _primary_term, sort, ...rest } = hit;
        return {
            ...rest,
            ...(keepScores ? {} : { _score: null }),
            ...(keepVersion && _version !== undefined ? { _version } : {}),
            ...(keepSequence && _seq_no !== undefined ? { _seq_no } : {}),
            ...(keepSequence && _primary_term !== undefined ? { _primary_term } : {}),
            ...(keepSort && sort !== undefined ? { sort } : {}),
        };
    });
    return { ...result, hits: { ...result.hits, ...(keepMaxScore ? {} : { max_score: null }), hits } };
}

function searchSortFields(sort: unknown): string[] {
    return (Array.isArray(sort) ? sort : [sort]).flatMap((entry) => {
        if (typeof entry === "string")
            return [entry.split(":")[0]!];
        return Object.keys(asObject(entry) ?? {}).slice(0, 1);
    });
}

function redactWatcherHistoryPayload(value: unknown): unknown {
    if (Array.isArray(value))
        return value.map(redactWatcherHistoryPayload);
    const object = asObject(value);
    if (!object)
        return value;
    const result: Record<string, unknown> = Object.fromEntries(Object.entries(object).map(([key, child]) => [key, redactWatcherHistoryPayload(child)]));
    if (typeof object._index === "string" && /^\.watcher-history(?:-|$)/.test(object._index)
        && asObject(object._source)) {
        result._source = redactWatcherHistoryDocument(object._index, object._source);
    }
    attachJsonNumberTokens(result, jsonNumberTokensFor(object));
    return result;
}

function writeOptionsFromQuery(url: URL) {
    const versionType = (url.searchParams.get("version_type") ?? undefined) as WriteOptions["versionType"];
    if (versionType !== undefined && !["internal", "external", "external_gte", "force"].includes(versionType)) {
        throw badRequest("[version_type] must be [internal], [external], [external_gte], or [force]");
    }
    const ifSeqNo = optionalQueryInteger(url, "if_seq_no");
    const ifPrimaryTerm = optionalQueryInteger(url, "if_primary_term");
    const version = optionalQueryInteger(url, "version");
    const pipeline = url.searchParams.get("pipeline") ?? undefined;
    return {
        ...(ifSeqNo === undefined ? {} : { ifSeqNo }),
        ...(ifPrimaryTerm === undefined ? {} : { ifPrimaryTerm }),
        ...(version === undefined ? {} : { version }),
        ...(versionType === undefined ? {} : { versionType: versionType }),
        ...(pipeline === undefined ? {} : { pipeline }),
    };
}

function writeOptionsFromMetadata(metadata: Record<string,unknown>) {
    const integer = (field: string) => {
        const value = metadata[field];
        if (value === undefined)
            return undefined;
        const parsed = typeof value === "number" ? value : typeof value === "string" && /^-?\d+$/.test(value) ? Number(value) : Number.NaN;
        if (!Number.isSafeInteger(parsed))
            throw badRequest(`bulk [${field}] must be an integer`);
        return parsed;
    };
    const versionType = metadata.version_type as WriteOptions["versionType"];
    if (versionType !== undefined && (typeof versionType !== "string"
        || !["internal", "external", "external_gte", "force"].includes(versionType))) {
        throw badRequest("bulk [version_type] must be [internal], [external], [external_gte], or [force]");
    }
    const ifSeqNo = integer("if_seq_no");
    const ifPrimaryTerm = integer("if_primary_term");
    const version = integer("version");
    return {
        ...(ifSeqNo === undefined ? {} : { ifSeqNo }),
        ...(ifPrimaryTerm === undefined ? {} : { ifPrimaryTerm }),
        ...(version === undefined ? {} : { version }),
        ...(versionType === undefined ? {} : { versionType: versionType }),
    };
}

function conditionalQueryParameters(options: Record<string, unknown>) {
    return {
        ...(options.ifSeqNo === undefined ? {} : { if_seq_no: String(options.ifSeqNo) }),
        ...(options.ifPrimaryTerm === undefined ? {} : { if_primary_term: String(options.ifPrimaryTerm) }),
        ...(options.version === undefined ? {} : { version: String(options.version) }),
        ...(options.versionType === undefined ? {} : { version_type: options.versionType }),
    };
}

async function dispatchSlmRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, parts: string[]) {
    if (parts[0] !== "_slm")
        return false;
    const resource = parts[1];
    const policyId = parts[2];
    const operation = parts[3];
    if (resource === "policy" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.engine.getSlmPoliciesWithInfo());
        return true;
    }
    if (resource === "policy" && policyId && parts.length === 3) {
        if (method === "GET") {
            const policies = context.engine.getSlmPoliciesWithInfo(policyId);
            if (Object.keys(policies).length === 0 && !policyId.includes("*") && !policyId.includes("?")) {
                throw notFound("resource_not_found_exception", `snapshot lifecycle policy [${policyId}] not found`);
            }
            sendJson(response, 200, policies);
            return true;
        }
        if (method === "PUT") {
            await context.engine.putSlmPolicy(policyId, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (method === "DELETE") {
            await context.engine.deleteSlmPolicies(policyId);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    if (resource === "policy" && policyId && operation === "_execute" && parts.length === 4 && method === "PUT") {
        const result = await executeSlmPolicy(context, policyId);
        if (!result)
            throw new ApiError(409, "snapshot_in_progress_exception", `snapshot lifecycle policy [${policyId}] is already running`);
        sendJson(response, 200, result);
        return true;
    }
    if (resource === "_execute_retention" && parts.length === 2 && method === "POST") {
        sendJson(response, 200, await executeSlmRetention(context));
        return true;
    }
    if (resource === "stats" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.engine.getSlmStats());
        return true;
    }
    if (resource === "status" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, { operation_mode: context.engine.getSlmOperationMode() });
        return true;
    }
    if (resource === "start" && parts.length === 2 && method === "POST") {
        await context.engine.setSlmOperationMode("RUNNING");
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (resource === "stop" && parts.length === 2 && method === "POST") {
        await context.engine.setSlmOperationMode("STOPPED");
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    return false;
}

async function dispatchAutoscalingRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] !== "_autoscaling")
        return false;
    const [resource, name] = parts.slice(1);
    const licenseCheck = () => {
        if (!context.engine.isAutoscalingLicenseActive()) {
            throw new ApiError(403, "license_exception", "current license is non-compliant for [autoscaling]");
        }
    };
    const validateQuery = (allowed: string|string[]) => {
        const unknown = [...url.searchParams.keys()].find((key) => !allowed.includes(key));
        if (unknown)
            throw badRequest(`unknown query parameter [${unknown}]`);
        for (const key of allowed) {
            if (url.searchParams.has(key))
                eqlDurationMilliseconds(url.searchParams.get(key), 30_000);
        }
    };
    if (resource === "capacity" && parts.length === 2 && method === "GET") {
        validateQuery(["master_timeout"]);
        licenseCheck();
        const indexStats = context.engine.indexStats();
        const reactiveNodes = context.cluster.nodes();
        const shardSizes = new Map();
        for (const { metadata } of indexStats) {
            if (metadata.state === "closed")
                continue;
            for (let shard = 0; shard < primaryShardCount(metadata); shard += 1) {
                shardSizes.set(`${metadata.name}\u0000${shard}`, context.engine.shardStats(metadata.name, shard).storeBytes);
            }
        }
        sendJson(response, 200, autoscalingCapacityResponse(context.engine.listAutoscalingPolicies(), reactiveNodes, indexStats.map(({ metadata, storeBytes }) => ({ metadata, storeBytes })), {
            nodes: reactiveNodes,
            awarenessNodes: clusterDataNodes(context.cluster),
            assignments: context.engine.getShardAllocationAssignments(),
            shardSizes,
            clusterSettings: effectiveClusterSettings(context.engine),
            dataStreams: context.engine.getDataStreams(),
        }, {
            anomalyJobs: context.engine.getMlAnomalyJobs("_all"),
            analyticsJobs: context.engine.getMlDataFrameAnalytics("_all"),
            trainedModels: context.engine.getMlTrainedModels("_all"),
        }));
        return true;
    }
    if (resource === "policy" && name && parts.length === 3) {
        if (method === "GET") {
            validateQuery(["master_timeout"]);
            licenseCheck();
            sendJson(response, 200, context.engine.getAutoscalingPolicy(name));
            return true;
        }
        if (method === "PUT") {
            validateQuery(["master_timeout", "timeout"]);
            licenseCheck();
            const body = await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, await context.engine.putAutoscalingPolicy(name, body));
            return true;
        }
        if (method === "DELETE") {
            validateQuery(["master_timeout", "timeout"]);
            licenseCheck();
            sendJson(response, 200, await context.engine.deleteAutoscalingPolicies(name));
            return true;
        }
    }
    throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
}

async function dispatchIlmRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    const [first, second, third] = parts;
    if (first === "_ilm") {
        if (second === "policy" && parts.length === 2 && method === "GET") {
            sendJson(response, 200, context.engine.getIlmPoliciesWithUsage("_all"));
            return true;
        }
        if (second === "policy" && third && parts.length === 3) {
            if (method === "GET") {
                const policies = context.engine.getIlmPoliciesWithUsage(third);
                if (Object.keys(policies).length === 0 && !third.includes("*") && !third.includes("?")) {
                    throw notFound("resource_not_found_exception", `lifecycle policy [${third}] not found`);
                }
                sendJson(response, 200, policies);
                return true;
            }
            if (method === "PUT") {
                const body = asObject(await readJson(request, context.maxRequestBytes));
                if (!body || !Object.hasOwn(body, "policy"))
                    throw badRequest("lifecycle policy request requires a [policy] object");
                await context.engine.putIlmPolicy(third, body.policy);
                sendJson(response, 200, { acknowledged: true });
                return true;
            }
            if (method === "DELETE") {
                await context.engine.deleteIlmPolicies(third);
                sendJson(response, 200, { acknowledged: true });
                return true;
            }
        }
        if (second === "status" && parts.length === 2 && method === "GET") {
            sendJson(response, 200, { operation_mode: context.engine.getIlmOperationMode() });
            return true;
        }
        if (second === "start" && parts.length === 2 && method === "POST") {
            await context.engine.setIlmOperationMode("RUNNING");
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (second === "stop" && parts.length === 2 && method === "POST") {
            await context.engine.setIlmOperationMode("STOPPED");
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (second === "migrate_to_data_tiers" && parts.length === 2 && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            if (body.node_attribute !== undefined && typeof body.node_attribute !== "string") {
                throw badRequest("[node_attribute] must be a string");
            }
            if (body.legacy_template_to_delete !== undefined && typeof body.legacy_template_to_delete !== "string") {
                throw badRequest("[legacy_template_to_delete] must be a string");
            }
            const migration = await context.engine.migrateIlmToDataTiers({
                ...(typeof body.node_attribute === "string" ? { nodeAttribute: body.node_attribute } : {}),
                ...(typeof body.legacy_template_to_delete === "string" ? { legacyTemplateToDelete: body.legacy_template_to_delete } : {}),
                dryRun: queryBooleanParameter(url, "dry_run", false),
            });
            sendJson(response, 200, migration);
            return true;
        }
        if (second === "move" && third && parts.length === 3 && method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            const currentStep = asObject(body?.current_step);
            const nextStep = asObject(body?.next_step);
            if (!currentStep || !nextStep || typeof currentStep.phase !== "string" || typeof nextStep.phase !== "string") {
                throw badRequest("lifecycle move request requires [current_step.phase] and [next_step.phase]");
            }
            await context.engine.moveIlmIndex(third, currentStep, nextStep);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        return false;
    }
    if (second === "_ilm" && first && third && parts.length === 3) {
        if (third === "explain" && method === "GET") {
            const onlyErrors = queryBooleanParameter(url, "only_errors", false);
            const onlyManaged = queryBooleanParameter(url, "only_managed", false);
            sendJson(response, 200, context.engine.explainIlm(first, { onlyErrors, onlyManaged }));
            return true;
        }
        if (third === "remove" && method === "POST") {
            sendJson(response, 200, await context.engine.removeIlmPolicyFromIndices(first));
            return true;
        }
        if (third === "retry" && method === "POST") {
            await context.engine.retryIlmIndices(first);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    return false;
}

async function dispatchCcrRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[]) {
    if (parts[0] === "_ccr" && parts[1] === "stats" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.ccrFollowers.getStats());
        return true;
    }
    if (parts[0] && parts[1] === "_ccr" && parts[2] === "forget_follower" && parts.length === 3 && method === "POST") {
        const leaderIndex = parts[0];
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("cross-cluster replication forget_follower request must be an object");
        const requiredFields = ["follower_cluster", "follower_index", "follower_index_uuid", "leader_remote_cluster"];
        for (const field of requiredFields) {
            if (typeof body[field] !== "string" || body[field].length === 0) {
                throw badRequest(`cross-cluster replication forget_follower request requires [${field}]`);
            }
        }
        const unknownField = Object.keys(body).find((field) => !requiredFields.includes(field));
        if (unknownField)
            throw badRequest(`cross-cluster replication forget_follower request does not support [${unknownField}]`);
        const metadata = context.engine.getIndex(leaderIndex);
        const retentionLeaseId = ccrRetentionLeaseId({
            localClusterName: body.follower_cluster as string,
            followerIndex: body.follower_index as string,
            followerIndexUuid: body.follower_index_uuid as string,
            remoteClusterAlias: body.leader_remote_cluster as string,
            leaderIndex: metadata.name,
            leaderIndexUuid: metadata.uuid ?? metadata.name,
        });
        const shards = await context.engine.forgetCcrFollowerRetentionLeases(leaderIndex, retentionLeaseId);
        sendJson(response, 200, {
            _shards: {
                ...shards,
                failures: shards.failures.map(({ shard, reason }) => ({
                    index: leaderIndex,
                    node: context.cluster.localNode.name,
                    shard,
                    primary: true,
                    status: 404,
                    reason,
                })),
            },
        });
        return true;
    }
    if (parts[0] && parts[1] === "_ccr" && parts.length === 3) {
        const indexName = parts[0];
        const operation = parts[2];
        if (operation === "follow" && method === "PUT") {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("cross-cluster replication follow request must be an object");
            await context.ccrFollowers.createFollower(indexName, body);
            sendJson(response, 200, {
                follow_index_created: true,
                follow_index_shards_acked: true,
                index_following_started: true,
            });
            return true;
        }
        if (operation === "info" && method === "GET") {
            sendJson(response, 200, context.ccrFollowers.getFollowerInfo(indexName));
            return true;
        }
        if (operation === "stats" && method === "GET") {
            sendJson(response, 200, context.ccrFollowers.getStats(indexName));
            return true;
        }
        if (operation === "pause_follow" && method === "POST") {
            await context.ccrFollowers.pauseFollower(indexName);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (operation === "resume_follow" && method === "POST") {
            const body = await readJson(request, context.maxRequestBytes);
            await context.ccrFollowers.resumeFollower(indexName, body);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
        if (operation === "unfollow" && method === "POST") {
            await context.ccrFollowers.unfollow(indexName);
            sendJson(response, 200, { acknowledged: true });
            return true;
        }
    }
    if (parts[0] !== "_ccr" || parts[1] !== "auto_follow")
        return false;
    const name = parts[2];
    if (parts.length === 2 && method === "GET") {
        const patterns = context.engine.getCcrAutoFollowPatterns().map((pattern) => ({
            name: pattern.name,
            pattern: {
                ...pattern.config,
                active: pattern.active,
                followed_leader_indices: pattern.followed_leader_indices,
                failed_leader_indices: pattern.failed_leader_indices,
            },
        }));
        sendJson(response, 200, { patterns });
        return true;
    }
    if (!name)
        return false;
    if (parts.length === 3 && method === "GET") {
        const pattern = context.engine.getCcrAutoFollowPatterns(name)[0];
        if (!pattern) throw notFound("resource_not_found_exception", `auto-follow pattern [${name}] not found`);
        sendJson(response, 200, {
            patterns: [{
                    name: pattern.name,
                    pattern: {
                        ...pattern.config,
                        active: pattern.active,
                        followed_leader_indices: pattern.followed_leader_indices,
                        failed_leader_indices: pattern.failed_leader_indices,
                    },
                }],
        });
        return true;
    }
    if (parts.length === 3 && method === "PUT") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("cross-cluster replication auto-follow pattern must be an object");
        const remoteCluster = typeof body.remote_cluster === "string" ? body.remote_cluster : undefined;
        if (!remoteCluster || !configuredRemoteClusters(context.engine.getClusterSettings()).some((cluster) => cluster.alias === remoteCluster)) {
            throw badRequest(`remote cluster [${remoteCluster ?? ""}] must be configured before creating an auto-follow pattern`);
        }
        await context.engine.putCcrAutoFollowPattern(name, body);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (parts.length === 3 && method === "DELETE") {
        await context.engine.deleteCcrAutoFollowPattern(name);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (parts.length === 4 && method === "POST" && ["pause", "resume"].includes(parts[3]!)) {
        await context.engine.setCcrAutoFollowPatternActive(name, parts[3] === "resume");
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    return false;
}

function containsObjectKey(value: unknown, expected: string): boolean {
    if (Array.isArray(value))
        return value.some((entry) => containsObjectKey(entry, expected));
    const object = asObject(value);
    if (!object)
        return false;
    return Object.entries(object).some(([key, entry]) => key === expected || containsObjectKey(entry, expected));
}

function supportsShardSearch(request: SearchRequest) {
    const supported = new Set([
        "query", "routing", "from", "size", "sort", "_source", "highlight", "fields", "docvalue_fields",
        "track_total_hits", "allow_partial_search_results", "timeout", "knn", "aggs", "aggregations", "search_after", "retriever",
    ]);
    if (Object.keys(request).some((key) => !supported.has(key)))
        return false;
    const retriever = asObject(request.retriever);
    if (request.retriever !== undefined) {
        if (!retriever || Object.keys(retriever).length !== 1)
            return false;
        const [name] = Object.keys(retriever);
        if (name === undefined || !new Set(["standard", "knn", "rule", "rescorer"]).has(name))
            return false;
        const definition = asObject(retriever[name]);
        if (!definition)
            return false;
        if (name === "standard" && definition.search_after !== undefined)
            return false;
    }
    if (request.search_after !== undefined
        && (!Array.isArray(request.search_after) || Number(request.from ?? 0) !== 0))
        return false;
    const aggregationDefinitions = request.aggs ?? request.aggregations;
    if (aggregationDefinitions !== undefined) {
        const definitions = asObject(aggregationDefinitions);
        if (!definitions || !supportsAggregationShardReduction(definitions)
            || request.knn !== undefined || retriever?.knn !== undefined || containsObjectKey(request.query, "knn"))
            return false;
    }
    return !containsObjectKey(request.sort, "_shard_doc");
}

function sortForShardFanOut(request: SearchRequest) {
    if (request.sort !== undefined)
        return request.sort;
    const retriever = asObject(request.retriever);
    const standard = asObject(retriever?.standard);
    if (standard?.sort !== undefined)
        return standard.sort;
    const rule = asObject(retriever?.rule);
    const ruleChild = asObject(rule?.retriever);
    const ruleStandard = asObject(ruleChild?.standard);
    return ruleStandard?.sort;
}

function storedScriptsForAggregationDefinitions(engine: ElasticsearchEngine, definitions: Record<string,unknown>) {
    const ids = new Set<string>();
    const visit = (value: unknown) => {
        if (Array.isArray(value)) {
            value.forEach(visit);
            return;
        }
        const object = asObject(value);
        if (!object)
            return;
        for (const [key, child] of Object.entries(object)) {
            if (key === "script") {
                const script = asObject(child);
                if (typeof script?.id === "string")
                    ids.add(script.id);
            }
            visit(child);
        }
    };
    visit(definitions);
    const scripts = new Map();
    for (const id of ids) {
        const script = engine.getStoredScriptDefinition(id);
        if (script)
            scripts.set(id, script);
    }
    return scripts;
}

function searchIndexSetting(settings: Record<string, unknown>, name: string) {
    if (Object.hasOwn(settings, name))
        return settings[name];
    let value: unknown = settings;
    for (const segment of name.split(".")) {
        const object = asObject(value);
        if (!object || !Object.hasOwn(object, segment))
            return undefined;
        value = object[segment];
    }
    return value;
}

async function getDocumentFromAssignedShardCopies(context: HttpContext, indexName: string|undefined, id: string, routing: string|undefined, shardCopiesReady = false, sourceSelector?: SearchRequest["_source"], internalRead = false) {
    if (!indexName) throw badRequest("document index is required");
    if (!internalRead && context.engine.hasRestrictedIndexReads(indexName)) {
        return context.engine.getDocument(indexName, id, routing, sourceSelector);
    }
    if (!shardCopiesReady) {
        await reconcileClusterShardAllocations(context);
        await reconcileLocalShardCopiesForRequest(context);
    }
    const targets = context.engine.documentReadShards(indexName, id, routing);
    const indices = [...new Map(targets.map(({ index }) => [index, context.engine.getIndex(index)])).values()];
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
    const internalToken = context.engine.getSecurityInternalToken();
    const maxDocumentResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    let unavailable = false;
    let lastError: unknown;
    for (const target of targets) {
        const copies = allocationPlan.get(target.index)?.get(target.shardId)
            ?.filter(isStartedShardCopy)
            .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy) ?? [];
        let targetRead = false;
        for (const copy of copies) {
            const node = copy.node;
            try {
                let body;
                if (node.id === context.cluster.localNode.id) {
                    const document = await context.engine.getShardDocument(target.index, target.shardId, id, sourceSelector);
                    body = { found: document !== undefined, ...(document === undefined ? {} : { document }) };
                }
                else {
                    body = await requestNodeJson<{ found: boolean; document?: DocumentResult }>(node, `/_internal/document/shard/${encodeURIComponent(target.index)}/${target.shardId}`, internalToken, 30_000, "POST", { id, ...(sourceSelector === undefined ? {} : { source_selector: sourceSelector }) }, maxDocumentResponseBytes);
                }
                if (body.found !== true && body.found !== false)
                    throw new Error("shard document response is invalid");
                if (body.found === false) {
                    targetRead = true;
                    break;
                }
                const document = body.document;
                if (!document || typeof document !== "object" || Array.isArray(document)
                    || typeof document._index !== "string"
                    || typeof document._id !== "string"
                    || !asObject(document._source)) {
                    throw new Error("shard document response did not include a document");
                }
                targetRead = true;
                return document;
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode < 500)
                    throw error;
                if (error instanceof NodeRequestError && error.statusCode < 500)
                    throw apiErrorFromNodeRequest(error);
                lastError = error;
            }
        }
        if (!targetRead) {
            unavailable = true;
            if (copies.length === 0)
                lastError = new Error(`no started shard copy is available for [${target.index}][${target.shardId}]`);
        }
    }
    if (unavailable) {
        throw new ApiError(503, "unavailable_shards_exception", `no allocated shard copy could answer document [${id}]${lastError instanceof Error ? `: ${lastError.message}` : ""}`);
    }
    throw notFound("document_missing_exception", `document [${id}] not found`);
}

function apiErrorFromNodeRequest(error: NodeRequestError) {
    try {
        const response = asObject(JSON.parse(error.message));
        const details = asObject(response?.error);
        return new ApiError(error.statusCode, typeof details?.type === "string" ? details.type : "remote_exception", typeof details?.reason === "string" ? details.reason : error.message);
    }
    catch {
        return new ApiError(error.statusCode, "remote_exception", error.message);
    }
}

function shardSearchError(failures: readonly ShardFailure[], allFailed: boolean) {
    const error = new ApiError(503, "search_phase_execution_exception", allFailed
        ? "all shards failed"
        : "one or more shards failed and partial search results are disabled");
    error.failedShards = failures.map(({ shard, index, node, reason }) => ({ shard, index, ...(node === undefined ? {} : { node }), reason }));
    return error;
}

function searchFailureDetails(error: unknown) {
    if (error instanceof NodeRequestError) {
        try {
            const response = asObject(JSON.parse(error.message));
            const details = asObject(response?.error);
            return {
                status: error.statusCode,
                reason: {
                    type: typeof details?.type === "string" ? details.type : "transport_exception",
                    reason: typeof details?.reason === "string" ? details.reason : error.message,
                },
            };
        }
        catch {
            return { status: error.statusCode, reason: { type: "transport_exception", reason: error.message } };
        }
    }
    if (error instanceof ApiError)
        return { status: error.statusCode, reason: { type: error.type, reason: error.message } };
    if (error instanceof TypeError || error instanceof RangeError || error instanceof ReferenceError)
        return { status: 500, reason: { type: "exception", reason: error.message } };
    return {
        status: 503,
        reason: {
            type: "node_not_connected_exception",
            reason: error instanceof Error ? error.message : String(error),
        },
    };
}

async function searchWithShardFanOut(context: HttpContext, patterns: string|undefined, request: SearchRequest, indexOptions: ResolveIndexOptions = {}): Promise<SearchResult | undefined> {
    const remoteTarget = remoteSearchTarget(context, patterns);
    if (remoteTarget)
        return executeRemoteSearch(context, remoteTarget, request);
    const retriever = asObject(request.retriever);
    if (asObject(retriever?.diversify)) {
        const childRequest = context.engine.prepareDiversifyChildSearch(request);
        const candidates = await searchWithShardFanOut(context, patterns, childRequest, indexOptions);
        if (!candidates)
            return undefined;
        return context.engine.completeDiversifySearch(patterns, request, candidates, indexOptions);
    }
    if (!supportsShardSearch(request))
        return undefined;
    if (moreLikeThisReferenceIndices(request).size || termsLookupReferenceIndices(request).size || geoShapeReferenceIndices(request).length)
        return undefined;
    const indices = context.engine.resolveAuthorizedIndices(patterns, indexOptions);
    if (context.engine.hasRestrictedIndexReads(patterns, indexOptions))
        return undefined;
    await reconcileLocalShardCopiesForRequest(context);
    const startedAt = Date.now();
    if (indices.length === 0)
        return undefined;
    for (const metadata of indices)
        context.engine.assertIndexMetadataReadable(metadata.name);
    const fromValue = Number(request.from ?? 0);
    const sizeValue = Number(request.size ?? 10);
    const sort = sortForShardFanOut(request);
    if (!Number.isSafeInteger(fromValue) || fromValue < 0)
        throw badRequest("[from] must be a non-negative integer");
    if (!Number.isSafeInteger(sizeValue) || sizeValue < 0)
        throw badRequest("[size] must be a non-negative integer");
    const resultWindow = indices.reduce((minimum, metadata) => {
        const configured = searchIndexSetting(metadata.settings, "index.max_result_window");
        if (configured === undefined)
            return minimum;
        const parsed = Number(configured);
        if (!Number.isSafeInteger(parsed) || parsed < 1) {
            throw badRequest(`index setting [index.max_result_window] on [${metadata.name}] must be a positive integer`);
        }
        return Math.min(minimum, parsed);
    }, 10_000);
    if (fromValue + sizeValue > resultWindow) {
        throw badRequest(`result window is too large, from + size must be less than or equal to [${resultWindow}] but was [${fromValue + sizeValue}]`);
    }
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
    const targets: ShardSearchTarget[] = [];
    for (const metadata of indices) {
        const shardIds = request.routing === undefined
            ? Array.from({ length: primaryShardCount(metadata) }, (_, shard) => shard)
            : [...new Set(request.routing.split(",").flatMap((routing) => shardsForRouting(metadata, routing)))].sort((left, right) => left - right);
        const allocatedShards = allocationPlan.get(metadata.name);
        for (const shard of shardIds) {
            targets.push({ index: metadata.name, shard, copies: allocatedShards?.get(shard) ?? [] });
        }
    }
    const pageSize = request.search_after === undefined ? fromValue + sizeValue : sizeValue;
    const shardRequest = { ...request, from: 0, size: pageSize, track_total_hits: true };
    const internalToken = context.engine.getSecurityInternalToken();
    const maxSearchResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    let nextTarget = 0;
    const outcomes = new Array<Awaited<ReturnType<typeof runTarget>>>(targets.length);
    const runTarget = async (target: ShardSearchTarget): Promise<
        {index: string; shard: number; result: SearchResult} |
        {index: string; shard: number; node?: string; status: number; reason: {type: string; reason: string}}
    > => {
        const copies = target.copies
            .filter(isStartedShardCopy)
            .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
        let lastError: unknown = new Error("no started shard copy is available");
        let lastNode;
        for (const copy of copies) {
            const node = copy.node;
            lastNode = node.id;
            try {
                const result = node.id === context.cluster.localNode.id
                    ? await context.engine.searchShard(target.index, target.shard, shardRequest)
                    : await requestNodeJson<SearchResult>(node, `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`, internalToken, 30_000, "POST", { request: shardRequest }, maxSearchResponseBytes);
                // The coordinator needs the original integer sort keys before merging remote hits.
                if (node.id !== context.cluster.localNode.id) {
                    for (const hit of result.hits.hits) {
                        if (hit.sort) hit.sort = exactIntegerValues(hit.sort, fieldNumberTokens(hit, "sort"));
                    }
                }
                return { index: target.index, shard: target.shard, result };
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode < 500)
                    throw error;
                if (error instanceof NodeRequestError && error.statusCode < 500)
                    throw apiErrorFromNodeRequest(error);
                lastError = error;
            }
        }
        const details = searchFailureDetails(lastError);
        return {
            index: target.index,
            shard: target.shard,
            ...(lastNode === undefined ? {} : { node: lastNode }),
            status: details.status,
            reason: details.reason,
        };
    };
    const worker = async () => {
        while (true) {
            const position = nextTarget++;
            if (position >= targets.length)
                return;
            outcomes[position] = await runTarget(targets[position]!);
        }
    };
    await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));
    const successful = outcomes.filter((outcome) => "result" in outcome);
    const failures = outcomes.filter((outcome): outcome is {index: string; shard: number; node?: string; status: number; reason: {type: string; reason: string}} => "reason" in outcome);
    const allowPartial = request.allow_partial_search_results !== false;
    if (failures.length > 0 && (!allowPartial || successful.length === 0)) {
        throw shardSearchError(failures, successful.length === 0);
    }
    const sortKeys = shardSortKeys(sort, indices.map((index) => index.mappings));
    const merged = successful.flatMap(({ index, shard, result }) => result.hits.hits.map((hit) => ({ hit, index, shard, keys: sortKeys(hit.sort ?? []) })));
    merged.sort((left, right) => compareSearchSortValues(left.keys, right.keys, sort)
        || left.index.localeCompare(right.index)
        || left.shard - right.shard
        || left.hit._id.localeCompare(right.hit._id));
    const pageHits = (request.search_after === undefined
        ? merged.slice(fromValue, fromValue + sizeValue)
        : merged.slice(0, sizeValue)).map(({ hit }) => hit);
    const totalExact = successful.reduce((sum, { result }) => sum + result.hits.total.value, 0);
    const totalLimit = request.track_total_hits === false
        ? 10_000
        : typeof request.track_total_hits === "number" ? Math.max(0, request.track_total_hits) : Number.POSITIVE_INFINITY;
    const totalValue = Math.min(totalExact, totalLimit);
    const scores = pageHits.length === 0 ? []
        : successful.flatMap(({ result }) => typeof result.hits.max_score === "number" ? [result.hits.max_score] : []);
    const result: SearchResult = {
        took: Math.max(0, Date.now() - startedAt),
        timed_out: successful.some(({ result }) => result.timed_out),
        _shards: {
            total: targets.length,
            successful: successful.length,
            skipped: 0,
            failed: failures.length,
            ...(failures.length > 0 ? { failures: failures.map(({ index, shard, node, reason, status }) => ({
                    index,
                    shard,
                    ...(node === undefined ? {} : { node }),
                    reason,
                    status,
                })) } : {}),
        },
        hits: {
            total: {
                value: totalValue,
                relation: failures.length > 0 || totalExact > totalValue ? "gte" : "eq",
            },
            max_score: scores.length > 0 ? Math.max(...scores) : null,
            hits: pageHits,
        },
    };
    const aggregationDefinitions = request.aggs ?? request.aggregations;
    if (aggregationDefinitions !== undefined) {
        result.aggregations = reduceAggregations(aggregationDefinitions, successful.map(({ result: shardResult }) => shardResult.aggregations), { storedScripts: storedScriptsForAggregationDefinitions(context.engine, aggregationDefinitions) }, undefined, false, searchMaxBuckets(context.engine.getEffectiveClusterSetting("search.max_buckets")));
    }
    return result;
}

function eqlShardFailure(target: ShardSearchTarget, node: string | undefined, primary: boolean, error: unknown) {
    const details = searchFailureDetails(error);
    return {
        index: target.index,
        shard: target.shard,
        ...(node === undefined ? {} : { node }),
        primary,
        status: details.status,
        reason: details.reason,
    };
}

function throwIfEqlSearchCancelled(signal: AbortSignal) {
    if (signal?.aborted)
        throw new ApiError(400, "task_cancelled_exception", "EQL search was cancelled");
}

async function executeEqlWithShardFanOut(context: HttpContext, patterns: string, options: EqlSearchOptions, signal: AbortSignal, allowRemoteForwarding = false) {
    throwIfEqlSearchCancelled(signal);
    const remoteTarget = remoteEqlTarget(context, patterns);
    if (remoteTarget) {
        if (!allowRemoteForwarding) {
            throw badRequest("cross-cluster EQL currently supports synchronous searches only");
        }
        if (options.case_sensitive === true)
            throw badRequest("cross-cluster EQL does not support [case_sensitive] yet");
        const remoteStatus = await context.remoteClusters.resolveCluster(remoteTarget.alias, undefined, 30_000);
        if (remoteStatus.connected !== true) {
            throw new ApiError(502, "remote_cluster_not_connected_exception", typeof remoteStatus.error === "string" ? remoteStatus.error : `remote cluster [${remoteTarget.alias}] is not connected`);
        }
        const packet = await context.remoteClusters.request(remoteTarget.alias, EQL_SEARCH_ACTION, (transportVersion) => encodeEqlSearchRequestPayload(remoteTarget.indices, options, transportVersion));
        if ((packet.status & 0x02) !== 0) {
            throw new ApiError(502, "remote_transport_action_exception", `remote cluster [${remoteTarget.alias}] rejected the EQL transport action`);
        }
        throwIfEqlSearchCancelled(signal);
        return decodeEqlSearchResponse(packet, remoteTarget.alias);
    }
    const indexOptions = eqlIndexOptions(options);
    const searchRequest = prepareEqlSearchRequest(context.engine, patterns, options);
    if (moreLikeThisReferenceIndices(searchRequest).size || termsLookupReferenceIndices(searchRequest).size || geoShapeReferenceIndices(searchRequest).length) {
        throwIfEqlSearchCancelled(signal);
        return executeEql(context.engine, patterns, options);
    }
    const fetchStartedAt = Date.now();
    let indices;
    try {
        indices = context.engine.resolveAuthorizedIndices(patterns, indexOptions);
    }
    catch (error) {
        if (indexOptions.ignoreUnavailable === true && options.allow_no_indices !== false && error instanceof ApiError
            && error.statusCode === 404 && error.type === "index_not_found_exception") {
            return executeEql(context.engine, patterns, options, { hits: [], is_partial: false });
        }
        throw error;
    }
    if (context.engine.hasRestrictedIndexReads(patterns, indexOptions))
        return executeEql(context.engine, patterns, options);
    if (indices.length === 0)
        return executeEql(context.engine, patterns, options, { hits: [], is_partial: false });
    const closedIndex = indices.find((metadata) => metadata.state === "closed");
    if (closedIndex)
        throw new ApiError(400, "index_closed_exception", `index [${closedIndex.name}] is closed`);
    for (const metadata of indices)
        context.engine.assertIndexMetadataReadable(metadata.name);
    await reconcileLocalShardCopiesForRequest(context);
    throwIfEqlSearchCancelled(signal);
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
    const targets: ShardSearchTarget[] = [];
    for (const metadata of indices) {
        const allocatedShards = allocationPlan.get(metadata.name);
        for (let shard = 0; shard < primaryShardCount(metadata); shard += 1) {
            targets.push({ index: metadata.name, shard, copies: allocatedShards?.get(shard) ?? [] });
        }
    }
    const internalToken = context.engine.getSecurityInternalToken();
    const maxSearchResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
    const localNodeId = context.cluster.localNode.id;
    const initialOutcomes = new Array(targets.length);
    const activeScrolls: Array<{ node: ClusterNodeInfo; id: string }> = [];
    const clearScrolls = async () => {
        await Promise.all(activeScrolls.map(async ({ node, id }) => {
            try {
                if (node.id === localNodeId)
                    context.engine.clearScroll(id);
                else
                    await requestNodeJson(node, "/_internal/search/shard-scroll/clear", internalToken, 30_000, "POST", { scroll_id: id }, 1024);
            }
            catch { }
        }));
    };
    let nextTarget = 0;
    const fatalErrors: unknown[] = [];
    const runTarget = async (target: ShardSearchTarget) => {
        const copies = target.copies
            .filter(isStartedShardCopy)
            .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
        let lastError: unknown = new ApiError(503, "unavailable_shards_exception", "no started shard copy is available");
        let lastNode;
        let lastPrimary = true;
        for (const copy of copies) {
            throwIfEqlSearchCancelled(signal);
            const node = copy.node;
            lastNode = node.id;
            lastPrimary = copy.primary;
            try {
                const result = node.id === localNodeId
                    ? await context.engine.searchShard(target.index, target.shard, searchRequest)
                    : await requestNodeJson<SearchResult>(node, `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`, internalToken, 30_000, "POST", { request: searchRequest }, maxSearchResponseBytes, signal);
                const scrollId = result._scroll_id;
                if (scrollId !== undefined)
                    activeScrolls.push({ node, id: scrollId });
                throwIfEqlSearchCancelled(signal);
                if (result.hits.hits.length < result.hits.total.value && !scrollId) {
                    throw new ApiError(503, "search_context_missing_exception", "shard search did not return a scroll context");
                }
                return {
                    target,
                    node,
                    primary: copy.primary,
                    ...(scrollId === undefined ? {} : { scrollId }),
                    total: result.hits.total.value,
                    hits: [...result.hits.hits],
                    active: scrollId !== undefined && result.hits.hits.length < result.hits.total.value,
                };
            }
            catch (error) {
                if (signal?.aborted)
                    throwIfEqlSearchCancelled(signal);
                if (error instanceof ApiError && error.statusCode < 500)
                    throw error;
                if (error instanceof NodeRequestError && error.statusCode < 500)
                    throw apiErrorFromNodeRequest(error);
                lastError = error;
            }
        }
        return eqlShardFailure(target, lastNode, lastPrimary, lastError);
    };
    const worker = async () => {
        while (true) {
            if (signal?.aborted)
                return;
            const position = nextTarget++;
            if (position >= targets.length)
                return;
            try {
                initialOutcomes[position] = await runTarget(targets[position]!);
            }
            catch (error) {
                fatalErrors.push(error);
            }
        }
    };
    await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));
    if (signal?.aborted) {
        await clearScrolls();
        throwIfEqlSearchCancelled(signal);
    }
    if (fatalErrors.length > 0) {
        await clearScrolls();
        throw fatalErrors[0];
    }
    const pageStates = initialOutcomes.filter((outcome) => "target" in outcome);
    const failures = initialOutcomes.filter((outcome) => !("target" in outcome));
    const allowPartialSearch = options.allow_partial_search_results !== false;
    const sequenceQuery = isEqlSequenceQuery(options.query);
    const allowPartialSequences = options.allow_partial_sequence_results === true;
    try {
        if (failures.length > 0 && (!allowPartialSearch || pageStates.length === 0)) {
            throw shardSearchError(failures, pageStates.length === 0);
        }
        let totalHits = pageStates.reduce((sum, state) => sum + state.hits.length, 0);
        if (totalHits > 1_000_000)
            throw badRequest("EQL search exceeds the maximum event count [1000000]");
        const hasFailedInitialShard = failures.length > 0;
        const canReturnSequences = !sequenceQuery || allowPartialSequences || !hasFailedInitialShard;
        while (canReturnSequences && pageStates.some((state) => state.active)) {
            throwIfEqlSearchCancelled(signal);
            const activeStates = pageStates.filter((state) => state.active);
            await Promise.all(activeStates.map(async (state) => {
                let page;
                try {
                    page = state.node.id === localNodeId
                        ? context.engine.scroll(state.scrollId, "1m")
                        : await requestNodeJson<SearchResult>(state.node, "/_internal/search/shard-scroll", internalToken, 30_000, "POST", { scroll_id: state.scrollId, keep_alive: "1m" }, maxSearchResponseBytes, signal);
                }
                catch (error) {
                    if (signal?.aborted)
                        throwIfEqlSearchCancelled(signal);
                    state.active = false;
                    failures.push(eqlShardFailure(state.target, state.node.id, state.primary, error));
                    return;
                }
                state.hits.push(...page.hits.hits);
                totalHits += page.hits.hits.length;
                if (totalHits > 1_000_000)
                    throw badRequest("EQL search exceeds the maximum event count [1000000]");
                state.active = page.hits.hits.length > 0 && state.hits.length < state.total;
            }));
        }
        throwIfEqlSearchCancelled(signal);
        if (failures.length > 0 && !allowPartialSearch) {
            throw new ApiError(503, "search_phase_execution_exception", "one or more shards failed and partial search results are disabled");
        }
        const incompleteSequences = sequenceQuery && failures.length > 0 && !allowPartialSequences;
        const hits = incompleteSequences
            ? []
            : pageStates.flatMap((state) => state.hits);
        const shardData = {
            hits,
            is_partial: failures.length > 0,
            took: Math.max(0, Date.now() - fetchStartedAt),
            ...(failures.length > 0 ? { shard_failures: failures } : {}),
        };
        return executeEql(context.engine, patterns, options, shardData);
    }
    finally {
        await clearScrolls();
    }
}

function remoteEqlTarget(context: HttpContext, patterns: string) {
    const configuredAliases = new Set(context.remoteClusters.remoteClusterAliases());
    const selectors = patterns.split(",").map((value: string) => value.trim()).filter(Boolean);
    if (selectors.length === 0)
        return undefined;
    let alias;
    const indices = [];
    for (const selector of selectors) {
        if (selector.startsWith("-"))
            return undefined;
        const separator = selector.indexOf(":");
        if (separator <= 0)
            return undefined;
        const selectedAlias = selector.slice(0, separator);
        if (!configuredAliases.has(selectedAlias) || (alias !== undefined && alias !== selectedAlias))
            return undefined;
        alias = selectedAlias;
        const index = selector.slice(separator + 1) || "*";
        if (index.startsWith("-"))
            return undefined;
        indices.push(index);
    }
    return alias === undefined ? undefined : { alias, indices };
}

function remoteSearchTarget(context: HttpContext, patterns: string|undefined) {
    if (patterns === undefined || !patterns.includes(":"))
        return undefined;
    const configuredAliases = context.remoteClusters.remoteClusterAliases();
    const hasConfiguredRemoteSelector = patterns.split(",").some((selector: string) => {
        if (selector.startsWith("-") || selector.includes("::"))
            return false;
        const separator = selector.indexOf(":");
        if (separator <= 0)
            return false;
        const clusterPattern = selector.slice(0, separator);
        return configuredAliases.some((alias) => wildcardMatch(clusterPattern, alias));
    });
    if (!hasConfiguredRemoteSelector)
        return undefined;
    const target = remoteEqlTarget(context, patterns);
    if (target)
        return target;
    throw badRequest("cross-cluster Search currently requires index expressions from one configured remote cluster");
}

async function executeRemoteSearch(context: HttpContext, target: RemoteSearchTarget, request: SearchRequest): Promise<SearchResult> {
    const status = await context.remoteClusters.resolveCluster(target.alias, undefined, 30_000);
    if (status.connected !== true) {
        if (status.skip_unavailable === true) {
            return {
                took: 0,
                timed_out: false,
                _clusters: { total: 1, successful: 0, running: 0, partial: 0, skipped: 1 },
                _shards: { total: 0, successful: 0, skipped: 0, failed: 0 },
                hits: {
                    total: { value: 0, relation: "eq" },
                    max_score: null,
                    hits: [],
                },
            };
        }
        throw new ApiError(502, "remote_cluster_not_connected_exception", typeof status.error === "string" ? status.error : `remote cluster [${target.alias}] is not connected`);
    }
    const response = await context.remoteClusters.searchIndices(target.alias, target.indices, request);
    const aggregations = response.aggregations === undefined
        ? undefined
        : finalizeHistogramAggregations(request.aggs ?? request.aggregations, response.aggregations, searchMaxBuckets(context.engine.getEffectiveClusterSetting("search.max_buckets")));
    return {
        took: response.took,
        timed_out: response.timedOut,
        _clusters: { total: 1, successful: 1, running: 0, partial: 0, skipped: 0 },
        _shards: {
            total: response.totalShards,
            successful: response.successfulShards,
            skipped: response.skippedShards,
            failed: Math.max(0, response.totalShards - response.successfulShards - response.skippedShards),
        },
        hits: {
            total: {
                value: response.totalHits ?? response.hits.length,
                relation: response.totalHitsRelation ?? "gte",
            },
            max_score: response.maxScore ?? null,
            hits: response.hits.map((hit) => ({
                _index: `${target.alias}:${hit.index}`,
                _id: hit.id,
                _score: hit.score,
                _source: hit.source,
                ...(hit.sort === undefined ? {} : { sort: hit.sort }),
            })),
        },
        ...(aggregations === undefined ? {} : { aggregations }),
    };
}

async function executeSearchWithShardFallback(context: HttpContext, patterns: string|undefined, request: SearchRequest, indexOptions: ResolveIndexOptions = {}) {
    const remoteTarget = remoteSearchTarget(context, patterns);
    if (remoteTarget)
        return executeRemoteSearch(context, remoteTarget, request);
    request = await prepareSemanticTextSearch(context, patterns, request, {}, indexOptions);
    return await searchWithShardFanOut(context, patterns, request, indexOptions)
        ?? context.engine.search(patterns, request, indexOptions);
}

function semanticTextMapping(metadata: IndexMetadata, field: string) {
    let current = asObject(metadata.mappings) ?? {};
    for (const segment of field.split(".")) {
        const child = asObject(asObject(current.properties)?.[segment]);
        if (!child)
            return undefined;
        current = child;
    }
    return current.type === "semantic_text" ? current : undefined;
}

function semanticFieldMapping(metadata: IndexMetadata, field: string) {
    let current = asObject(metadata.mappings) ?? {};
    for (const segment of field.split(".")) {
        const child = asObject(asObject(current.properties)?.[segment]);
        if (!child)
            return undefined;
        current = child;
    }
    return current.type === "semantic" ? current : undefined;
}

function sparseVectorFieldMapping(metadata: IndexMetadata, field: string) {
    let current = asObject(metadata.mappings) ?? {};
    for (const segment of field.split(".")) {
        const child = asObject(asObject(current.properties)?.[segment]);
        if (!child)
            return undefined;
        current = child;
    }
    return current.type === "sparse_vector" ? current : undefined;
}

function rankFeaturesFieldMapping(metadata: IndexMetadata, field: string) {
    let current = asObject(metadata.mappings) ?? {};
    for (const segment of field.split(".")) {
        const child = asObject(asObject(current.properties)?.[segment]);
        if (!child)
            return undefined;
        current = child;
    }
    return current.type === "rank_features" ? current : undefined;
}

async function prepareSemanticTextSearch(context: HttpContext, patterns: string|undefined, request: SearchRequest, options: {rewriteSemanticTextMatch?: boolean} = {}, indexOptions: ResolveIndexOptions = {}) {
    const indices = context.engine.viewIndices(patterns ?? "*", indexOptions);
    const embeddingCache = new Map();
    const automaticPrefilterKnnQueries = new WeakSet();
    const queryClauses = (value: unknown) => Array.isArray(value)
        ? value
        : value === undefined ? [] : [value];
    const semanticKnnBodies = (value: unknown) => {
        const bodies: Array<Record<string, unknown>> = [];
        const seen = new WeakSet();
        const visit = (candidate: unknown) => {
            if (Array.isArray(candidate)) {
                candidate.forEach(visit);
                return;
            }
            const object = asObject(candidate);
            if (!object || seen.has(object))
                return;
            seen.add(object);
            const knn = asObject(object.knn);
            if (knn && automaticPrefilterKnnQueries.has(knn))
                bodies.push(knn);
            for (const [key, entry] of Object.entries(object)) {
                if (key !== "knn" || !knn || !automaticPrefilterKnnQueries.has(knn))
                    visit(entry);
            }
        };
        visit(value);
        return bodies;
    };
    const endpointForField = (field: string) => {
        const mappings = indices.flatMap((metadata) => {
            const mapping = semanticTextMapping(metadata, field) ?? semanticFieldMapping(metadata, field);
            if (!mapping)
                return [];
            const isSemanticText = mapping.type === "semantic_text";
            const indexDefault = isSemanticText
                ? searchIndexSetting(metadata.settings, "index.semantic_text.default_inference_id")
                : undefined;
            const inferenceId = mapping.search_inference_id ?? mapping.inference_id
                ?? indexDefault ?? (isSemanticText ? DEFAULT_SEMANTIC_TEXT_INFERENCE_ID : undefined);
            return [{ index: metadata.name, inferenceId, mappingType: String(mapping.type) }];
        });
        if (mappings.length === 0)
            return undefined;
        const unresolved = mappings.find(({ inferenceId }) => typeof inferenceId !== "string" || inferenceId.length === 0);
        if (unresolved) {
            throw badRequest(`semantic field [${field}] requires [inference_id], and semantic_text fields require [inference_id] or [index.semantic_text.default_inference_id]`);
        }
        const ids = new Set(mappings.map(({ inferenceId }) => String(inferenceId)));
        if (ids.size !== 1) {
            throw badRequest(`semantic field [${field}] must use a compatible inference endpoint across all selected indices`);
        }
        for (const mapping of mappings) {
            const inferenceEndpoint = context.engine.getInferenceEndpoint(String(mapping.inferenceId));
            const compatible = mapping.mappingType === "semantic"
                ? inferenceEndpoint.task_type === "embedding"
                : new Set(["embedding", "text_embedding", "sparse_embedding"]).has(inferenceEndpoint.task_type);
            if (!compatible) {
                const required = mapping.mappingType === "semantic" ? "embedding" : "embedding, text_embedding, or sparse_embedding";
                throw badRequest(`${mapping.mappingType} field [${field}] requires an [${required}] inference endpoint`);
            }
        }
        return String(mappings[0]!.inferenceId);
    };
    const embed = (inferenceId: string, text: string) => {
        return embedInput(inferenceId, text);
    };
    const embedInput = (inferenceId: string, input: unknown) => {
        const key = `${inferenceId}\u0000${JSON.stringify(input)}`;
        let pending = embeddingCache.get(key);
        if (!pending) {
            const endpoint = context.engine.getInferenceEndpoint(inferenceId);
            if (endpoint.task_type === "embedding") {
                const content = typeof input === "string"
                    ? { type: "text", format: "text", value: input }
                    : input;
                pending = executeSemanticEmbeddingInference(context.engine, inferenceId, [{ content }], "search", 30_000).then((vectors) => vectors[0]);
            }
            else {
                if (typeof input !== "string") {
                    throw badRequest(`inference endpoint [${inferenceId}] requires string query input`);
                }
                pending = executeSemanticTextInference(context.engine, inferenceId, [input], "search", 30_000).then((vectors) => vectors[0]);
            }
            embeddingCache.set(key, pending);
        }
        return pending;
    };
    const embeddingFromVectorBuilder = async (inferenceId: string, field: string, builder: Record<string,unknown>|undefined) => {
        const textEmbedding = asObject(builder?.text_embedding);
        if (textEmbedding) {
            if (typeof textEmbedding.model_text !== "string") {
                throw badRequest(`semantic kNN query for [${field}] requires [query_vector_builder.text_embedding.model_text]`);
            }
            if (context.engine.getInferenceEndpoint(inferenceId).task_type === "embedding") {
                throw badRequest(`semantic kNN query for [${field}] requires the [embedding] query vector builder`);
            }
            return embed(inferenceId, textEmbedding.model_text);
        }
        const embedding = asObject(builder?.embedding);
        if (embedding) {
            if (embedding.input === undefined) {
                throw badRequest(`semantic kNN query for [${field}] requires [query_vector_builder.embedding.input]`);
            }
            if (context.engine.getInferenceEndpoint(inferenceId).task_type !== "embedding") {
                throw badRequest(`semantic kNN query for [${field}] requires an [embedding] inference endpoint`);
            }
            return embedInput(inferenceId, embedding.input);
        }
        return undefined;
    };
    const requestedK = Math.max(1, Math.min(10_000, Math.floor(Number(request.size ?? 10))));
    const rewrite = async (value: unknown): Promise<unknown> => {
        if (Array.isArray(value))
            return Promise.all(value.map(rewrite));
        const object = asObject(value);
        if (!object)
            return value;
        const semanticQuery = asObject(object.semantic);
        if (semanticQuery) {
            const allowed = new Set(["field", "query", "boost", "_name"]);
            const unsupported = Object.keys(semanticQuery).find((name) => !allowed.has(name));
            if (unsupported)
                throw badRequest(`semantic query does not support [${unsupported}]`);
            const field = typeof semanticQuery.field === "string" ? semanticQuery.field : "";
            const query = semanticQuery.query;
            if (!field)
                throw badRequest("semantic query requires a non-empty [field]");
            if (typeof query !== "string")
                throw badRequest("semantic query requires a string [query]");
            const inferenceId = endpointForField(field);
            if (!inferenceId)
                throw badRequest(`field [${field}] must be mapped as [semantic] or [semantic_text] for a semantic query`);
            const endpoint = context.engine.getInferenceEndpoint(inferenceId);
            if (!new Set(["embedding", "text_embedding", "sparse_embedding"]).has(endpoint.task_type)) {
                throw badRequest(`semantic query for [${field}] requires an [embedding], [text_embedding], or [sparse_embedding] inference endpoint`);
            }
            const queryVector = await embed(inferenceId, query);
            return {
                knn: {
                    field,
                    query_vector: queryVector,
                    k: requestedK,
                    num_candidates: Math.min(10_000, Math.max(requestedK, Math.ceil(requestedK * 1.5))),
                    ...(semanticQuery.boost === undefined ? {} : { boost: semanticQuery.boost }),
                    ...(semanticQuery._name === undefined ? {} : { _name: semanticQuery._name }),
                },
            };
        }
        const boolQuery = asObject(object.bool);
        if (boolQuery) {
            const rewrittenBool = asObject(await rewrite(boolQuery));
            if (!rewrittenBool)
                throw badRequest("bool query must be an object");
            const must = queryClauses(rewrittenBool.must);
            const filter = queryClauses(rewrittenBool.filter);
            const should = queryClauses(rewrittenBool.should);
            const mustNot = queryClauses(rewrittenBool.must_not);
            for (const clause of [...must, ...filter, ...should]) {
                for (const knn of semanticKnnBodies(clause)) {
                    const prefilters = [
                        ...queryClauses(knn.filter),
                        ...must.filter((sibling) => !semanticKnnBodies(sibling).includes(knn)),
                        ...filter.filter((sibling) => !semanticKnnBodies(sibling).includes(knn)),
                        ...(() => {
                            const exclusions = mustNot.filter((sibling) => !semanticKnnBodies(sibling).includes(knn));
                            return exclusions.length === 0 ? [] : [{ bool: { must_not: exclusions } }];
                        })(),
                    ];
                    if (prefilters.length > 0) {
                        knn.filter = prefilters.length === 1 ? prefilters[0] : { bool: { must: prefilters } };
                    }
                }
            }
            return { ...object, bool: rewrittenBool };
        }
        const textExpansion = asObject(object.text_expansion);
        if (textExpansion) {
            const entries = Object.entries(textExpansion);
            if (entries.length !== 1)
                throw badRequest("text_expansion query requires exactly one field");
            const [field, rawOptions] = entries[0]!;
            const textOptions = asObject(rawOptions);
            if (!textOptions)
                throw badRequest(`text_expansion query for [${field}] must be an object`);
            const allowed = new Set(["model_id", "model_text", "pruning_config", "boost", "_name"]);
            const unsupported = Object.keys(textOptions).find((name) => !allowed.has(name));
            if (unsupported)
                throw badRequest(`text_expansion query does not support [${unsupported}]`);
            const modelId = textOptions.model_id;
            const modelText = textOptions.model_text;
            if (typeof modelId !== "string" || modelId.length === 0)
                throw badRequest("text_expansion query requires a non-empty [model_id]");
            if (typeof modelText !== "string")
                throw badRequest("text_expansion query requires a string [model_text]");
            const hasCompatibleField = indices.some((metadata) => sparseVectorFieldMapping(metadata, field) !== undefined || rankFeaturesFieldMapping(metadata, field) !== undefined);
            if (!hasCompatibleField) {
                throw badRequest(`field [${field}] must be mapped as [sparse_vector] or [rank_features] for a text_expansion query`);
            }
            const configuredSparseInferenceIds = new Set(context.engine.getInferenceEndpoints("sparse_embedding").map((endpoint) => endpoint.inference_id));
            const inferenceId = modelId === ".elser_model_2" && configuredSparseInferenceIds.has(DEFAULT_SEMANTIC_TEXT_INFERENCE_ID)
                ? DEFAULT_SEMANTIC_TEXT_INFERENCE_ID
                : modelId;
            const endpoint = context.engine.getInferenceEndpoint(inferenceId);
            if (endpoint.task_type !== "sparse_embedding") {
                throw badRequest(`text_expansion query requires a [sparse_embedding] inference endpoint, found [${endpoint.task_type}]`);
            }
            const queryVector = await embed(inferenceId, modelText);
            if (Array.isArray(queryVector))
                throw badRequest(`text_expansion query for [${field}] requires sparse token weights`);
            const weightedOptions: Record<string, unknown> = { tokens: queryVector };
            for (const key of ["pruning_config", "boost", "_name"]) {
                if (textOptions[key] !== undefined)
                    weightedOptions[key] = textOptions[key];
            }
            const rewritten = { ...object };
            delete rewritten.text_expansion;
            return { ...rewritten, weighted_tokens: { [field]: weightedOptions } };
        }
        const sparseQuery = asObject(object.sparse_vector);
        if (sparseQuery) {
            const field = typeof sparseQuery.field === "string" ? sparseQuery.field : "";
            const queryText = sparseQuery.query;
            const explicitInferenceId = sparseQuery.inference_id;
            if (explicitInferenceId !== undefined && (typeof explicitInferenceId !== "string" || explicitInferenceId.length === 0)) {
                throw badRequest("sparse_vector [inference_id] must be a non-empty string");
            }
            if (sparseQuery.query_vector !== undefined && (queryText !== undefined || explicitInferenceId !== undefined)) {
                throw badRequest("sparse_vector accepts either [query_vector] or [query] with [inference_id], not both");
            }
            if (queryText !== undefined || explicitInferenceId !== undefined) {
                if (typeof queryText !== "string")
                    throw badRequest("sparse_vector query with [inference_id] requires a string [query]");
                if (!field)
                    throw badRequest("sparse_vector query requires a non-empty [field]");
                const hasCompatibleField = indices.some((metadata) => semanticTextMapping(metadata, field) !== undefined || sparseVectorFieldMapping(metadata, field) !== undefined);
                if (!hasCompatibleField)
                    throw badRequest("field [" + field + "] must be mapped as [sparse_vector] or [semantic_text] for a sparse_vector query");
                const mappedInferenceId = endpointForField(field);
                const inferenceId = typeof explicitInferenceId === "string" ? explicitInferenceId : mappedInferenceId;
                if (!inferenceId)
                    throw badRequest("sparse_vector query for [" + field + "] requires an [inference_id]");
                if (mappedInferenceId && mappedInferenceId !== inferenceId) {
                    throw badRequest("sparse_vector query for semantic_text field [" + field + "] must use inference endpoint [" + mappedInferenceId + "]");
                }
                const endpoint = context.engine.getInferenceEndpoint(inferenceId);
                if (endpoint.task_type !== "sparse_embedding") {
                    throw badRequest("sparse_vector query requires a [sparse_embedding] inference endpoint, found [" + endpoint.task_type + "]");
                }
                const queryVector = await embed(inferenceId, queryText);
                if (Array.isArray(queryVector))
                    throw badRequest("sparse_vector query for [" + field + "] requires sparse token weights");
                const rewritten: Record<string, unknown> = { ...sparseQuery, query_vector: queryVector };
                delete rewritten.query;
                delete rewritten.inference_id;
                return { ...object, sparse_vector: rewritten };
            }
        }
        const match = asObject(object.match);
        if (match && options.rewriteSemanticTextMatch !== false) {
            for (const [field, rawOptions] of Object.entries(match)) {
                const inferenceId = endpointForField(field);
                if (!inferenceId)
                    continue;
                const options = asObject(rawOptions);
                const text = options ? options.query : rawOptions;
                if (typeof text !== "string")
                    throw badRequest(`semantic_text match query for [${field}] requires a string [query]`);
                const queryVector = await embed(inferenceId, text);
                const knn = {
                    field,
                    query_vector: queryVector,
                    k: requestedK,
                    num_candidates: Math.min(10_000, Math.max(requestedK, Math.ceil(requestedK * 1.5))),
                    ...(options?.boost === undefined ? {} : { boost: options.boost }),
                };
                if (Array.isArray(queryVector))
                    automaticPrefilterKnnQueries.add(knn);
                return { knn };
            }
        }
        const result: Record<string, unknown> = {};
        for (const [key, entry] of Object.entries(object)) {
            if (key === "knn") {
                const options = asObject(entry);
                const field = typeof options?.field === "string" ? options.field : "";
                const inferenceId = field ? endpointForField(field) : undefined;
                const builder = asObject(options?.query_vector_builder);
                const queryVector = inferenceId ? await embeddingFromVectorBuilder(inferenceId, field, builder) : undefined;
                if (inferenceId && queryVector !== undefined) {
                    const rewritten: Record<string, unknown> = { ...options, query_vector: queryVector };
                    delete rewritten.query_vector_builder;
                    result[key] = rewritten;
                    continue;
                }
            }
            if (key === "diversify") {
                const options = asObject(entry);
                const field = typeof options?.field === "string" ? options.field : "";
                const inferenceId = field ? endpointForField(field) : undefined;
                const builder = asObject(options?.query_vector_builder);
                const queryVector = inferenceId ? await embeddingFromVectorBuilder(inferenceId, field, builder) : undefined;
                if (inferenceId && queryVector !== undefined) {
                    if (options?.query_vector !== undefined) {
                        throw badRequest("[diversify] can have one of [query_vector] or [query_vector_builder], but not both");
                    }
                    const rewritten: Record<string, unknown> = { ...options, query_vector: queryVector };
                    delete rewritten.query_vector_builder;
                    result[key] = rewritten;
                    continue;
                }
            }
            result[key] = await rewrite(entry);
        }
        return result;
    };
    const prepared = {
        ...request,
        ...(request.query === undefined ? {} : { query: await rewrite(request.query) }),
        ...(request.retriever === undefined ? {} : { retriever: await rewrite(request.retriever) }),
    };
    if (request.knn !== undefined) {
        const entries = Array.isArray(request.knn) ? request.knn : [request.knn];
        const rewritten = await Promise.all(entries.map(async (entry) => {
            const options = asObject(entry);
            const field = typeof options?.field === "string" ? options.field : "";
            const inferenceId = field ? endpointForField(field) : undefined;
            const builder = asObject(options?.query_vector_builder);
            if (!inferenceId)
                return entry;
            const queryVector = await embeddingFromVectorBuilder(inferenceId, field, builder);
            if (queryVector === undefined)
                return entry;
            const result: Record<string, unknown> = { ...options, query_vector: queryVector };
            delete result.query_vector_builder;
            return result;
        }));
        prepared.knn = Array.isArray(request.knn) ? rewritten : rewritten[0];
    }
    return prepared;
}

async function dispatchInternalShardActions(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, parts: string[], url: URL) {
    const expectedToken = context.engine.getSecurityInternalToken();
    const requestToken = request.headers[INTERNAL_AUTH_HEADER];
    if (!expectedToken || typeof requestToken !== "string" || requestToken !== expectedToken) {
        throw securityException("internal shard action authentication is required");
    }
    if (parts[1] === "eql" && parts[2] === "search" && parts.length === 4 && method === "POST") {
        const id = parts[3]!;
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("internal EQL async action must be an object");
        const action = body?.action;
        if (action !== "get" && action !== "status" && action !== "delete") {
            throw badRequest("internal EQL async action must be [get], [status], or [delete]");
        }
        const search = context.eqlAsyncSearches.get(id);
        if (!search)
            throw notFound("resource_not_found_exception", `EQL search [${id}] not found`);
        if (action === "status") {
            sendJson(response, 200, eqlAsyncStatus(search));
            return;
        }
        if (action === "delete") {
            search.deleted = true;
            cancelEqlSearch(search);
            context.eqlAsyncSearches.delete(id);
            await search.persistence;
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (typeof body.keep_alive_millis === "number" && Number.isFinite(body.keep_alive_millis)) {
            search.keepAlive = body.keep_alive_millis;
        }
        search.expiresAt = eqlExpirationTime(Date.now(), search.keepAlive);
        const waitMilliseconds = body.wait_for_completion_timeout_millis === undefined
            ? -1
            : Number(body.wait_for_completion_timeout_millis);
        if (!Number.isSafeInteger(waitMilliseconds))
            throw badRequest("internal EQL wait timeout must be a safe integer");
        if (waitMilliseconds < 0) {
            await search.completion;
        }
        else if (waitMilliseconds > 0 && search.isRunning) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            await Promise.race([
                search.completion,
                new Promise((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
            ]);
            if (timer !== undefined)
                clearTimeout(timer);
        }
        if (!search.isRunning && search.retainResult && !search.deleted)
            await persistEqlAsyncResult(context, search);
        sendJson(response, 200, eqlAsyncResponse(search));
        return;
    }
    if (parts[1] === "document" && parts[2] === "shard" && parts.length === 5 && method === "POST") {
        const index = parts[3]!;
        const shard = Number(parts[4]);
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!Number.isSafeInteger(shard) || typeof body?.id !== "string") {
            throw badRequest("internal shard document request is invalid");
        }
        const document = await context.engine.getShardDocument(index, shard, body.id, normalizeDocumentSourceSelector(body.source_selector));
        sendJson(response, 200, { found: document !== undefined, ...(document === undefined ? {} : { document }) });
        return;
    }
    if (parts[1] === "search" && parts[2] === "shard" && parts.length === 5 && method === "POST") {
        const index = parts[3]!;
        const shard = Number(parts[4]);
        const body = asObject(await readJson(request, context.maxRequestBytes));
        const searchRequest = asObject(body?.request);
        if (!Number.isSafeInteger(shard) || !searchRequest)
            throw badRequest("internal shard search request is invalid");
        await reconcileLocalShardCopiesForRequest(context);
        sendJson(response, 200, await context.engine.searchShard(index, shard, searchRequest));
        return;
    }
    if (parts[1] === "search" && parts[2] === "shard-scroll" && parts.length === 3 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.scroll_id !== "string" || body.scroll_id.length === 0) {
            throw badRequest("internal shard scroll request requires a scroll_id");
        }
        sendJson(response, 200, context.engine.scroll(body.scroll_id, body.keep_alive ?? "1m"));
        return;
    }
    if (parts[1] === "search" && parts[2] === "shard-scroll" && parts[3] === "clear" && parts.length === 4 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.scroll_id !== "string" || body.scroll_id.length === 0) {
            throw badRequest("internal shard scroll clear requires a scroll_id");
        }
        sendJson(response, 200, context.engine.clearScroll(body.scroll_id));
        return;
    }
    if (parts[1] !== "shard_recovery") {
        throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    }
    if (parts[2] === "source" && parts[3] === "begin" && parts.length === 4 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.index !== "string" || typeof body.shard !== "number" || !Number.isSafeInteger(body.shard)
            || typeof body.targetNodeId !== "string" || !body.targetNodeId
            || (body.allowUnassignedSource !== undefined && typeof body.allowUnassignedSource !== "boolean")) {
            throw badRequest("shard recovery source request is invalid");
        }
        const descriptor = await context.engine.beginShardRecovery(body.index, body.shard, context.cluster.localNode.id, body.targetNodeId, body.allowUnassignedSource === true);
        sendJson(response, 200, descriptor);
        return;
    }
    if (parts[2] === "source" && parts.length === 5 && parts[4] === "page" && method === "GET") {
        const offset = Number(url.searchParams.get("offset"));
        const maxBytes = Number(url.searchParams.get("max_bytes") ?? 2 * 1024 * 1024);
        sendJson(response, 200, context.engine.getShardRecoveryPage(parts[3]!, offset, maxBytes));
        return;
    }
    if (parts[2] === "source" && parts.length === 4 && method === "DELETE") {
        context.engine.abortShardRecovery(parts[3]!);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[2] === "target" && parts[3] === "begin" && parts.length === 4 && method === "POST") {
        const descriptor = await readJson(request, context.maxRequestBytes) as ShardRecoveryDescriptor;
        await context.engine.beginShardRecoveryTarget(descriptor);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[2] === "target" && parts.length === 5 && parts[4] === "page" && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.offset !== "number" || !Number.isSafeInteger(body.offset) || typeof body.chunkBase64 !== "string") {
            throw badRequest("shard recovery page request is invalid");
        }
        await context.engine.appendShardRecoveryPage(parts[3]!, body.offset, body.chunkBase64);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[2] === "target" && parts.length === 5 && parts[4] === "complete" && method === "POST") {
        sendJson(response, 200, await context.engine.completeShardRecovery(parts[3]!));
        return;
    }
    if (parts[2] === "target" && parts.length === 4 && method === "DELETE") {
        context.engine.abortShardRecovery(parts[3]!);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
}

function shardRecoveryStatuses(context: HttpContext, indexPattern: string|undefined) {
    const indexNames = new Set(context.engine.listIndices(indexPattern).map((metadata) => metadata.name));
    return [...context.shardRecoveries.values()]
        .filter((status) => indexNames.has(status.index))
        .sort((left, right) => left.index.localeCompare(right.index)
        || left.shard - right.shard
        || left.copy - right.copy
        || left.target.id.localeCompare(right.target.id));
}

/** Cluster health as `_cluster/health` reports it, plus the unassigned primary count CAT health shows. */
function clusterHealthSummary(context: HttpContext, pattern: string | undefined) {
    const nodes = context.cluster.nodes();
    const hasMaster = context.cluster.masterNodeId !== undefined && context.cluster.hasQuorum;
    const indices = context.engine.listIndices(pattern);
    const indexHealth = context.engine.health(pattern, context.cluster.dataNodeCount);
    const allocations = shardAllocationPlan(context.engine, context.cluster, indices);
    const metadataByName = new Map(indices.map((metadata) => [metadata.name, metadata]));
    const copies = [...allocations.values()].flatMap((shards) => [...shards.values()].flat());
    const activeShards = copies.filter((copy) => copy.state === "STARTED").length;
    const activePrimaryShards = copies.filter((copy) => copy.primary && copy.state === "STARTED").length;
    const unassignedShards = copies.filter((copy) => copy.state === "UNASSIGNED").length;
    const unassignedPrimaryShards = copies.filter((copy) => copy.primary && copy.state === "UNASSIGNED").length;
    const delayedUnassignedShards = [...allocations.entries()].reduce((count, [indexName, shards]) => {
        const metadata = metadataByName.get(indexName);
        if (!metadata)
            return count;
        return count + [...shards.values()].flat().filter((copy) => copy.state === "UNASSIGNED"
            && !copy.primary
            && copy.unassignedReason === "NODE_LEFT"
            && delayedAllocationState(metadata, copy).delayed).length;
    }, 0);
    return {
        ...indexHealth,
        active_primary_shards: activePrimaryShards,
        active_shards: activeShards,
        unassigned_shards: unassignedShards,
        delayed_unassigned_shards: delayedUnassignedShards,
        active_shards_percent_as_number: copies.length === 0 ? 100 : activeShards / copies.length * 100,
        status: !hasMaster || unassignedPrimaryShards > 0
            ? "red" as const
            : unassignedShards > 0 ? "yellow" as const : "green" as const,
        number_of_nodes: context.cluster.nodeCount,
        number_of_data_nodes: nodes.filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_"))).length,
        unassigned_primary_shards: unassignedPrimaryShards,
    };
}

async function dispatch(context: HttpContext, request: IncomingMessage, response: ServerResponse, principal: HttpPrincipal | undefined) {
    const method = (request.method ?? "GET").toUpperCase();
    const url = new URL(request.url ?? "/", "http://localhost");
    const parts = decodePath(url.pathname);
    const [first, second, third, fourth] = parts;
    if (first === "_internal") {
        await dispatchInternalShardActions(context, request, response, method, parts, url);
        return;
    }
    if (first === "_dangling") {
        const isListRequest = method === "GET" && parts.length === 1;
        const isIndexRequest = ["POST", "DELETE"].includes(method) && parts.length === 2;
        if (!isListRequest && !isIndexRequest) {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const localOnly = request.headers[FORWARDED_HEADER] === "1" && url.searchParams.get("local") === "true";
        const supportedQuery = new Set([
            ...(isIndexRequest ? ["accept_data_loss"] : []),
            "local", "master_timeout", "timeout",
        ]);
        const unknownQuery = [...url.searchParams.keys()].find((key) => !supportedQuery.has(key));
        if (unknownQuery)
            throw badRequest(`unknown query parameter [${unknownQuery}]`);
        if (url.searchParams.has("local") && url.searchParams.get("local") !== "true" && url.searchParams.get("local") !== "false") {
            throw badRequest("[local] must be a boolean");
        }
        const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
        const forwardedQuery = new URLSearchParams();
        for (const name of ["master_timeout", "timeout"]) {
            for (const value of url.searchParams.getAll(name))
                forwardedQuery.append(name, value);
        }
        const includeQuery = forwardedQuery.size > 0 ? `&${forwardedQuery.toString()}` : "";
        if (isListRequest) {
            const danglingIndices = await collectDanglingIndexRecords(context, timeoutMilliseconds, localOnly, includeQuery);
            sendJson(response, 200, { dangling_indices: danglingIndices });
            return;
        }
        if (Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined) {
            await readBody(request, context.maxRequestBytes);
            throw badRequest("dangling index requests do not accept a request body");
        }
        if (!queryBooleanParameter(url, "accept_data_loss", false)) {
            throw badRequest("[accept_data_loss] must be true to manage a dangling index");
        }
        const indexUuid = second!;
        if (localOnly) {
            if (method === "POST")
                await context.engine.importDanglingIndex(indexUuid);
            else
                await context.engine.deleteDanglingIndex(indexUuid);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        const danglingIndices = await collectDanglingIndexRecords(context, timeoutMilliseconds, false, includeQuery);
        const danglingIndex = danglingIndices.find((entry) => entry.index_uuid === indexUuid);
        if (!danglingIndex)
            throw notFound("dangling_index_not_found_exception", `dangling index [${indexUuid}] not found`);
        const targetNodes = (danglingIndex.node_ids as string[]).map((nodeId) => context.cluster.nodeById(nodeId)).filter((node): node is ClusterNodeInfo => node !== undefined);
        if (targetNodes.length === 0)
            throw new ApiError(503, "remote_transport_exception", "no live node holds the dangling index");
        const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
        const nodeQuery = new URLSearchParams({ local: "true", accept_data_loss: "true" });
        for (const name of ["master_timeout", "timeout"]) {
            for (const value of url.searchParams.getAll(name))
                nodeQuery.append(name, value);
        }
        const requestPath = `/_dangling/${encodeURIComponent(indexUuid)}?${nodeQuery.toString()}`;
        if (method === "POST") {
            const sourceNode = targetNodes[0]!;
            if (sourceNode.id === context.cluster.localNode.id)
                await context.engine.importDanglingIndex(indexUuid);
            else {
                try {
                    const imported = await requestNodeJson(sourceNode, requestPath, internalToken, timeoutMilliseconds, "POST");
                    if (imported.acknowledged !== true) {
                        sendJson(response, 200, { acknowledged: false });
                        return;
                    }
                }
                catch (error) {
                    throw new ApiError(503, "remote_transport_exception", error instanceof Error ? error.message : String(error));
                }
            }
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        const deleteResults = await Promise.allSettled(targetNodes.map(async (node: ClusterNodeInfo) => {
            if (node.id === context.cluster.localNode.id) {
                await context.engine.deleteDanglingIndex(indexUuid);
                return true;
            }
            const deleted = await requestNodeJson(node, requestPath, internalToken, timeoutMilliseconds, "DELETE");
            return deleted.acknowledged === true;
        }));
        sendJson(response, 200, {
            acknowledged: deleteResults.every((result) => result.status === "fulfilled" && result.value),
        });
        return;
    }
    if (first === "_encryption") {
        if (second !== "_reset" || parts.length !== 2 || method !== "POST") {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const supportedQuery = new Set(["accept_data_loss", "master_timeout", "timeout"]);
        const unknownQuery = [...url.searchParams.keys()].find((key) => !supportedQuery.has(key));
        if (unknownQuery)
            throw badRequest(`unknown query parameter [${unknownQuery}]`);
        if (Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined) {
            await readBody(request, context.maxRequestBytes);
            throw badRequest("encryption reset does not accept a request body");
        }
        if (!queryBooleanParameter(url, "accept_data_loss", false)) {
            throw badRequest("accept_data_loss must be set to true");
        }
        eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
        eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
        await context.engine.resetInferenceEncryptionKey();
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (await dispatchCcrRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchInferenceRequest(context.engine, request, response, method, url, parts, {
        maxRequestBytes: context.maxRequestBytes,
        readJson,
        sendJson,
    }))
        return;
    if (await dispatchConnectorRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchOtlpRequest(context.engine, request, response, method, parts, principal, context.securityEnabled, context.maxRequestBytes, (index, privilege) => {
        if (principal && !principalHasIndexPrivilege(principal, index, privilege)) {
            throw securityException(`action requires index privilege [${privilege}] for index [${index}]`, 403);
        }
    }))
        return;
    if (await dispatchPrometheusRequest(context.engine, request, response, method, url, parts, principal, context.securityEnabled, context.maxRequestBytes, (index, privilege) => {
        if (principal && !principalHasIndexPrivilege(principal, index, privilege)) {
            throw securityException(`action requires index privilege [${privilege}] for index [${index}]`, 403);
        }
    }))
        return;
    if (await dispatchFleetRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchSecurityRequest(context, request, response, method, url, parts, principal))
        return;
    if (await dispatchMachineLearningRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchBehavioralAnalyticsRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchMigrationRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchRollupRequest(context, request, response, method, url, parts))
        return;
    if (first && !first.startsWith("_") && second === "_knn_eval" && parts.length === 2 && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("kNN evaluation request body must be an object");
        const result = context.engine.evaluateKnnSearchSettings(first, body, {
            ignoreUnavailable: queryBooleanParameter(url, "ignore_unavailable", false),
            allowNoIndices: queryBooleanParameter(url, "allow_no_indices", true),
            ...(url.searchParams.has("expand_wildcards") ? { expandWildcards: url.searchParams.get("expand_wildcards") ?? "open" } : {}),
        });
        if (!queryBooleanParameter(url, "wait_for_completion", true)) {
            const id = randomUUID();
            const taskId = `${context.cluster.localNode.id}:${taskNumericId(id)}`;
            context.knnEvalTasks.set(id, {
                id,
                taskId,
                startTime: Date.now(),
                description: `evaluating kNN search settings on [${first}]`,
                response: result,
                expiresAt: Date.now() + 24 * 60 * 60 * 1_000,
            });
            sendJson(response, 200, { task: taskId });
            return;
        }
        sendJson(response, 200, result);
        return;
    }
    if (await dispatchXpackRequest(context, response, method, parts))
        return;
    if (await dispatchLicenseRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchFeatureRequest(context, response, method, parts))
        return;
    if (await dispatchQueryRulesRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchStreamsRequest(context, response, method, url, parts))
        return;
    if (await dispatchHealthReportRequest(context, response, method, url, parts))
        return;
    if (await dispatchGraphExploreRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchWatcherRequest(context, request, response, method, url, parts, principal))
        return;
    if (await dispatchDataTransformRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchAutoscalingRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchSlmRequest(context, request, response, method, parts))
        return;
    if (await dispatchIlmRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchSearchableSnapshotsRequest(context, response, method, url, parts))
        return;
    if (await dispatchSnapshotRequest(context, request, response, method, url, parts))
        return;
    if (await dispatchIndexTransform(context, request, response, method, url, parts))
        return;
    if (await dispatchEqlRequest(context, request, response, method, url, parts, principal))
        return;
    if (await dispatchEsqlRequest(context, request, response, method, url, parts, principal))
        return;
    if (await dispatchEnrichRequest(context, request, response, method, url, parts))
        return;
    if (first === "_ssl" && second === "certificates" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.tlsCertificates);
        return;
    }
    if (parts.length === 0 && method === "GET") {
        sendJson(response, 200, makeInfo(context.engine, context.cluster));
        return;
    }
    if (parts.length === 0 && method === "HEAD") {
        response.statusCode = 200;
        response.setHeader("content-type", "application/json; charset=utf-8");
        response.setHeader("x-elastic-product", "Elasticsearch");
        response.end();
        return;
    }
    if (first === "_info" && second && parts.length === 2 && method === "GET") {
        sendJson(response, 200, clusterInfoResponse(context, second));
        return;
    }
    if (first === "_tasks") {
        const collectMatchingTasks = (targetTaskId?: string) => {
            const actionPatterns = (url.searchParams.getAll("actions").length ? url.searchParams.getAll("actions") : ["*"])
                .flatMap((value) => value.split(",")).map((value) => value.trim()).filter(Boolean);
            const nodePatterns = (url.searchParams.getAll("nodes").length ? url.searchParams.getAll("nodes") : ["*"])
                .flatMap((value) => value.split(",")).map((value) => value.trim()).filter(Boolean);
            const selectedNodeIds = new Set(context.cluster.nodes(nodePatterns.join(",") || "*").map((node) => node.id));
            const parentTaskId = url.searchParams.get("parent_task_id");
            return trackedTasks(context).filter((task) => (targetTaskId === undefined || task.taskId === targetTaskId)
                && actionPatterns.some((pattern) => wildcardMatch(pattern, task.action))
                && selectedNodeIds.has(task.node.id)
                && (parentTaskId === null
                    || parentTaskId === "-1" && task.parentTaskId === undefined
                    || task.parentTaskId === parentTaskId));
        };
        if (parts.length === 1 && method === "GET") {
            const groupBy = url.searchParams.get("group_by") ?? "nodes";
            if (groupBy !== "nodes" && groupBy !== "parents" && groupBy !== "none") {
                throw badRequest(`[group_by] must be one of [nodes], [parents], or [none]`);
            }
            const detailed = queryBooleanParameter(url, "detailed", false);
            const waitForCompletion = queryBooleanParameter(url, "wait_for_completion", false);
            const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
            let tasks = collectMatchingTasks();
            if (waitForCompletion) {
                await waitForTasks(tasks, timeout);
                tasks = collectMatchingTasks();
            }
            sendJson(response, 200, taskListResponse(tasks, groupBy, Date.now(), detailed));
            return;
        }
        if (parts.length === 2 && second === "_cancel" && method === "POST"
            || parts.length === 3 && second !== undefined && third === "_cancel" && method === "POST") {
            const targetTaskId = second === "_cancel" ? undefined : second;
            const tasks = collectMatchingTasks(targetTaskId);
            for (const task of tasks) {
                if (task.cancel)
                    task.cancelled = Boolean(task.cancel());
            }
            if (queryBooleanParameter(url, "wait_for_completion", false)) {
                await Promise.all(tasks.filter((task) => task.cancelled).map((task) => task.completion).filter((value) => value !== undefined));
            }
            sendJson(response, 200, taskListResponse(tasks, "nodes"));
            return;
        }
        if (parts.length === 2 && second && method === "GET") {
            const task = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === second);
            if (!task) {
                const storedResult = readPersistedAsyncTaskResult(context, second);
                if (!storedResult)
                    throw notFound("resource_not_found_exception", `task [${second}] is not running or retained`);
                sendJson(response, 200, storedResult);
                return;
            }
            const wait = queryBooleanParameter(url, "wait_for_completion", false);
            const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
            if (wait)
                await waitForTasks([task], timeout);
            if (task.persistentResult && !task.isRunning()) {
                const storedResult = readPersistedAsyncTaskResult(context, second);
                if (!storedResult)
                    throw notFound("resource_not_found_exception", `task [${second}] is not running or retained`);
                sendJson(response, 200, storedResult);
                return;
            }
            const evaluation = [...context.knnEvalTasks.values()].find((candidate) => candidate.taskId === second);
            const taskResponse = task.response?.();
            const taskError = task.error?.();
            sendJson(response, 200, {
                completed: !task.isRunning(),
                task: taskInfo(task),
                ...(evaluation ? { response: evaluation.response } : taskResponse === undefined ? {} : { response: taskResponse }),
                ...(taskError === undefined ? {} : { error: taskError }),
            });
            return;
        }
        throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    }
    if (first === "_application" && second === "search_application") {
        if (parts.length === 2 && method === "GET") {
            const query = url.searchParams.get("q") ?? "*";
            if (!query.trim())
                throw badRequest("search application query is missing");
            const from = Number(url.searchParams.get("from") ?? 0);
            const size = Number(url.searchParams.get("size") ?? 10);
            if (!Number.isSafeInteger(from) || from < 0)
                throw badRequest("search application [from] must be a non-negative integer");
            if (!Number.isSafeInteger(size) || size < 0)
                throw badRequest("search application [size] must be a non-negative integer");
            const results = context.engine.listSearchApplications().filter((application) => searchApplicationQueryMatches(application, query));
            sendJson(response, 200, { count: results.length, results: results.slice(from, from + size) });
            return;
        }
        if (parts.length === 3 && third) {
            if (method === "GET") {
                sendJson(response, 200, searchApplicationResponse(context.engine.getSearchApplication(third)));
                return;
            }
            if (method === "PUT") {
                const definition = parseSearchApplicationDefinition(third, await readJson(request, context.maxRequestBytes));
                const createParameter = url.searchParams.get("create");
                if (createParameter !== null && createParameter !== "true" && createParameter !== "false") {
                    throw badRequest("search application [create] must be a boolean");
                }
                const create = createParameter === "true";
                sendJson(response, 200, await context.engine.putSearchApplication(definition, create));
                return;
            }
            if (method === "DELETE") {
                sendJson(response, 200, await context.engine.deleteSearchApplication(third));
                return;
            }
        }
        if (parts.length === 4 && third && fourth === "_render_query" && method === "POST") {
            const body = await readJson(request, context.maxRequestBytes);
            sendJson(response, 200, context.engine.renderSearchApplication(third, searchApplicationParams(body, url)));
            return;
        }
        if (parts.length === 4 && third && fourth === "_search" && (method === "GET" || method === "POST")) {
            const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
            const body = method === "GET" && !hasBody
                ? {}
                : await readJson(request, context.maxRequestBytes);
            const rendered = context.engine.renderSearchApplication(third, searchApplicationParams(body, url));
            authorizeGeoShapeReferences(context, principal, rendered);
            const searchRequest = parseSearchRequest(rendered, url);
            sendJson(response, 200, presentSearchResult(context.engine.search(third, searchRequest), searchRequest, url));
            return;
        }
        throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
    }
    if (first === "_synonyms") {
        if (parts.length === 1 && method === "GET") {
            const from = synonymsPageNumber(url, "from", 0);
            const size = synonymsPageNumber(url, "size", 10);
            sendJson(response, 200, context.engine.getSynonymsSets(from, size));
            return;
        }
        if (parts.length === 2 && second) {
            if (method === "GET") {
                const from = synonymsPageNumber(url, "from", 0);
                const size = synonymsPageNumber(url, "size", 10);
                const searchAfter = url.searchParams.get("search_after") ?? undefined;
                if (searchAfter !== undefined && from > 0)
                    throw badRequest("[from] cannot be used with [search_after]");
                sendJson(response, 200, context.engine.getSynonymsSet(second, from, size, searchAfter));
                return;
            }
            if (method === "PUT") {
                const rules = synonymSetRulesFromBody(await readJson(request, context.maxRequestBytes));
                const append = synonymsBooleanParameter(url, "append", false);
                const refresh = synonymsBooleanParameter(url, "refresh", true);
                const result = await context.engine.putSynonymsSet(second, rules, append, refresh);
                sendJson(response, result === "created" ? 201 : 200, {
                    result,
                    ...(refresh ? { reload_analyzers_details: context.engine.getSynonymReloadDetails(second, eligibleDataNodes(context.engine, context.cluster).map((node) => node.id)) } : {}),
                });
                return;
            }
            if (method === "DELETE") {
                sendJson(response, 200, await context.engine.deleteSynonymsSet(second));
                return;
            }
        }
        if (parts.length === 3 && second && third) {
            if (method === "GET") {
                sendJson(response, 200, context.engine.getSynonymRule(second, third));
                return;
            }
            if (method === "PUT") {
                const body = synonymRuleFromPathBody(third, await readJson(request, context.maxRequestBytes));
                const refresh = synonymsBooleanParameter(url, "refresh", true);
                const result = await context.engine.putSynonymRule(second, third, body.synonyms, refresh);
                sendJson(response, result === "created" ? 201 : 200, {
                    result,
                    ...(refresh ? { reload_analyzers_details: context.engine.getSynonymReloadDetails(second, eligibleDataNodes(context.engine, context.cluster).map((node) => node.id)) } : {}),
                });
                return;
            }
            if (method === "DELETE") {
                const refresh = synonymsBooleanParameter(url, "refresh", true);
                await context.engine.deleteSynonymRule(second, third, refresh);
                sendJson(response, 200, {
                    result: "deleted",
                    ...(refresh ? { reload_analyzers_details: context.engine.getSynonymReloadDetails(second, eligibleDataNodes(context.engine, context.cluster).map((node) => node.id)) } : {}),
                });
                return;
            }
        }
        throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
    }
    if (parts[0] === "_cluster" && parts[1] === "allocation" && parts[2] === "explain"
        && parts.length === 3 && (method === "GET" || method === "POST")) {
        const body = await readJson(request, context.maxRequestBytes);
        sendJson(response, 200, allocationExplainResponse(context, body, url));
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "reroute" && parts.length === 2 && method === "POST") {
        const dryRun = queryBooleanParameter(url, "dry_run", false);
        const explain = queryBooleanParameter(url, "explain", false);
        const retryFailed = queryBooleanParameter(url, "retry_failed", false);
        eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
        eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
        const reroute = rerouteCommands(context, await readJson(request, context.maxRequestBytes), retryFailed);
        if (!dryRun) {
            await recoverDesiredShardCopies(context, context.engine.getShardAllocationAssignments(), reroute.assignments, eligibleDataNodes(context.engine, context.cluster));
            await context.engine.updateShardAllocationAssignments(reroute.assignments, reroute.primaryTerms);
            for (const shard of reroute.emptyPrimaries)
                await context.engine.emptyPrimaryShard(shard.index, shard.shard);
        }
        sendJson(response, 200, {
            acknowledged: true,
            ...(explain ? { explanations: reroute.explanations } : {}),
            ...(dryRun ? {
                state: clusterStateResponse(context.engine, context.cluster, new Set(["_all"]), undefined, false, reroute.assignments, reroute.primaryTerms),
            } : {}),
        });
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "voting_config_exclusions" && parts.length === 2 && method === "POST") {
        const hasNodeNames = url.searchParams.has("node_names");
        const hasNodeIds = url.searchParams.has("node_ids");
        if (hasNodeNames === hasNodeIds) {
            throw badRequest("exactly one of [node_names] or [node_ids] must be specified");
        }
        const selectors = (name: string) => url.searchParams.getAll(name)
            .flatMap((value) => value.split(","))
            .map((value) => value.trim());
        const nodeNames = hasNodeNames ? selectors("node_names") : [];
        const nodeIds = hasNodeIds ? selectors("node_ids") : [];
        eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
        const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
        await context.cluster.addVotingConfigExclusions({
            ...(hasNodeNames ? { nodeNames } : {}),
            ...(hasNodeIds ? { nodeIds } : {}),
        }, timeout);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "voting_config_exclusions" && parts.length === 2 && method === "DELETE") {
        const waitForRemoval = queryBooleanParameter(url, "wait_for_removal", true);
        const masterTimeout = eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
        await context.cluster.clearVotingConfigExclusions(waitForRemoval, masterTimeout);
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "stats" && method === "GET") {
        if (parts.length !== 2 && !(parts.length === 4 && parts[2] === "nodes" && parts[3])) {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const nodeFilter = parts.length === 4 ? parts[3] : "*";
        const includeRemotes = queryBooleanParameter(url, "include_remotes", false);
        if (url.searchParams.has("timeout"))
            eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
        sendJson(response, 200, clusterStatsResponse(context, context.cluster.nodes(nodeFilter), Date.now(), includeRemotes));
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "pending_tasks" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, { tasks: [] });
        return;
    }
    if (parts[0] === "_remote" && parts[1] === "info" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, remoteClusterInfo(context.engine.getClusterSettings(), context.remoteClusters.connectionCounts()));
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "settings" && parts.length === 2 && method === "GET") {
        const settings = context.engine.getClusterSettings();
        const flat = url.searchParams.get("flat_settings") === "true";
        const responseBody: Record<string, unknown> = {
            persistent: formatClusterSettings(settings.persistent, flat),
            transient: formatClusterSettings(settings.transient, flat),
        };
        if (url.searchParams.get("include_defaults") === "true") {
            responseBody.defaults = formatClusterSettings(context.engine.getDefaultClusterSettings(), flat);
        }
        sendJson(response, 200, responseBody);
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "settings" && parts.length === 2 && method === "PUT") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("cluster settings request body must be an object");
        const unknownScope = Object.keys(body).find((key) => key !== "persistent" && key !== "transient");
        if (unknownScope)
            throw badRequest(`unknown cluster settings scope [${unknownScope}]`);
        const persistent = body.persistent === undefined ? undefined : asObject(body.persistent);
        const transient = body.transient === undefined ? undefined : asObject(body.transient);
        if (body.persistent !== undefined && !persistent)
            throw badRequest("[persistent] cluster settings must be an object");
        if (body.transient !== undefined && !transient)
            throw badRequest("[transient] cluster settings must be an object");
        if (!persistent && !transient)
            throw badRequest("cluster settings request requires [persistent] or [transient]");
        const settings = await context.engine.updateClusterSettings({
            ...(persistent ? { persistent } : {}),
            ...(transient ? { transient } : {}),
        });
        await context.remoteClusters.refresh(settings);
        const flat = url.searchParams.get("flat_settings") === "true";
        sendJson(response, 200, {
            acknowledged: true,
            persistent: formatClusterSettings(settings.persistent, flat),
            transient: formatClusterSettings(settings.transient, flat),
        });
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "health" && (method === "GET" || method === "HEAD")) {
        const { unassigned_primary_shards: _unassignedPrimaryShards, ...health } = clusterHealthSummary(context, parts[2]);
        const waitForStatus = url.searchParams.get("wait_for_status");
        if (waitForStatus && waitForStatus !== "red" && waitForStatus !== "yellow" && waitForStatus !== "green") {
            throw badRequest(`invalid wait_for_status [${waitForStatus}]`);
        }
        sendJson(response, 200, health);
        return;
    }
    if (parts[0] === "_cluster" && parts[1] === "state" && method === "GET") {
        const supportedMetrics = new Set([
            "_all", "version", "master_node", "blocks", "nodes", "metadata", "routing_table", "routing_nodes", "customs",
        ]);
        const requestedMetrics = parts[2]?.split(",").filter(Boolean) ?? ["_all"];
        const unknownMetric = requestedMetrics.find((metric: string) => !supportedMetrics.has(metric));
        if (unknownMetric)
            throw badRequest(`unknown cluster state metric [${unknownMetric}]`);
        if (parts.length > 4)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const requestedIndexPattern = parts[3];
        let indexPattern = requestedIndexPattern;
        let indices;
        try {
            indices = context.engine.listIndices(indexPattern);
        }
        catch (error) {
            if (!(error instanceof ApiError) || error.statusCode !== 404 || url.searchParams.get("ignore_unavailable") !== "true")
                throw error;
            indexPattern = "__cluster_state_no_match__*";
            indices = [];
        }
        if (requestedIndexPattern && indices.length === 0 && url.searchParams.get("allow_no_indices") === "false") {
            throw notFound("index_not_found_exception", `no indices match [${requestedIndexPattern}]`);
        }
        sendJson(response, 200, clusterStateResponse(context.engine, context.cluster, new Set(requestedMetrics), indexPattern, url.searchParams.get("flat_settings") === "true"));
        return;
    }
    if (parts[0] === "_cat" && parts.length === 1 && method === "GET") {
        const commands = [
            "/_cat/aliases[/{name}]",
            "/_cat/allocation[/{node_id}]",
            "/_cat/circuit_breaker[/{circuit_breaker_patterns}]",
            "/_cat/component_templates[/{name}]",
            "/_cat/count[/{index}]",
            "/_cat/fielddata[/{fields}]",
            "/_cat/health",
            "/_cat/indices[/{index}]",
            "/_cat/ml/anomaly_detectors[/{job_id}]",
            "/_cat/ml/data_frame/analytics[/{id}]",
            "/_cat/ml/datafeeds[/{datafeed_id}]",
            "/_cat/ml/trained_models[/{model_id}]",
            "/_cat/master",
            "/_cat/nodeattrs",
            "/_cat/nodes",
            "/_cat/pending_tasks",
            "/_cat/plugins",
            "/_cat/recovery[/{index}]",
            "/_cat/repositories",
            "/_cat/segments[/{index}]",
            "/_cat/shards[/{index}]",
            "/_cat/snapshots[/{repository}]",
            "/_cat/tasks",
            "/_cat/templates[/{name}]",
            "/_cat/thread_pool[/{thread_pool_patterns}]",
            "/_cat/transforms[/{transform_id}]",
        ];
        sendText(response, 200, `=^.^=\n${commands.join("\n")}\n`);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "circuit_breaker" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const patterns = (parts[2] ?? ".*").split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
        const expressions = patterns.map((pattern) => {
            try {
                return new RegExp(pattern);
            }
            catch {
                throw badRequest(`[circuit_breaker_patterns] contains invalid regular expression [${pattern}]`);
            }
        });
        const byteFactors: Record<string, number> = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3, tb: 1024 ** 4, pb: 1024 ** 5 };
        const requestedUnit = url.searchParams.get("bytes")?.toLowerCase();
        const byteFactor = requestedUnit === undefined ? undefined : byteFactors[requestedUnit];
        if (requestedUnit !== undefined && byteFactor === undefined)
            throw badRequest(`unknown byte unit [${requestedUnit}]`);
        const formatBytes = (bytes: number) => {
            if (byteFactor !== undefined)
                return String(Math.floor(bytes / byteFactor));
            const units = ["b", "kb", "mb", "gb", "tb", "pb"];
            let value = bytes;
            let unit = 0;
            while (value >= 1024 && unit < units.length - 1) {
                value /= 1024;
                unit += 1;
            }
            return `${unit === 0 ? value : Number(value.toFixed(1))}${units[unit]}`;
        };
        const localOnly = queryBooleanParameter(url, "local", false);
        const nodes = context.cluster.nodes().filter((node) => !localOnly || node.id === context.cluster.localNode.id);
        const rows = nodes.flatMap((node) => {
            const metrics = node.metrics;
            if (!metrics || !expressions.some((expression) => expression.test("parent")))
                return [];
            const limitBytes = Math.floor(metrics.heapMaxBytes * 0.95);
            const estimatedBytes = Math.max(0, metrics.heapUsedBytes);
            return [{
                    node_id: node.id,
                    node_name: node.name,
                    breaker: "parent",
                    limit: formatBytes(limitBytes),
                    limit_bytes: String(limitBytes),
                    estimated: formatBytes(estimatedBytes),
                    estimated_bytes: String(estimatedBytes),
                    tripped: null,
                    overhead: null,
                }];
        });
        sendCatTable(response, url, rows, ["node_id", "node_name", "breaker", "limit", "limit_bytes", "estimated", "estimated_bytes", "tripped", "overhead"], { id: "node_id", nn: "node_name", br: "breaker", l: "limit", lb: "limit_bytes", e: "estimated", eb: "estimated_bytes", t: "tripped", o: "overhead" });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "thread_pool" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const patterns = (parts[2] ?? "*").split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
        const localOnly = queryBooleanParameter(url, "local", false);
        const selectedNodes = context.cluster.nodes().filter((node) => !localOnly || node.id === context.cluster.localNode.id);
        const activeTasks = trackedTasks(context).filter((task) => task.isRunning());
        const rows = selectedNodes.filter((node) => patterns.some((pattern) => globMatch(pattern, "typescript_async_tasks")))
            .map((node) => {
            const isLocal = node.id === context.cluster.localNode.id;
            const active = isLocal ? String(activeTasks.length) : null;
            return {
                node_name: node.name,
                node_id: node.id,
                ephemeral_id: null,
                pid: isLocal ? String(process.pid) : null,
                host: node.host,
                ip: node.ip,
                port: String(node.port),
                name: "typescript_async_tasks",
                type: "direct",
                active,
                pool_size: "1",
                queue: null,
                queue_size: null,
                rejected: null,
                largest: null,
                completed: null,
                core: null,
                max: null,
                size: null,
                keep_alive: null,
            };
        });
        sendCatTable(response, url, rows, ["node_name", "node_id", "ephemeral_id", "pid", "host", "ip", "port", "name", "type", "active", "pool_size", "queue", "queue_size", "rejected", "largest", "completed", "core", "max", "size", "keep_alive"], {
            a: "active", c: "completed", cr: "core", eid: "ephemeral_id", h: "host", i: "ip", k: "keep_alive", l: "largest",
            mx: "max", id: "node_id", nn: "node_name", p: "pid", psz: "pool_size", po: "port", q: "queue", qs: "queue_size",
            r: "rejected", sz: "size", t: "type",
        }, ["node_name", "name", "active", "queue", "rejected"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "ml" && method === "GET") {
        const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
        if (parts[2] === "trained_models") {
            if (parts.length > 4)
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            const selector = parts[3] ?? "_all";
            const models = context.engine.getMlTrainedModels(selector);
            if (models.length === 0 && !allowNoMatch)
                throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
            const rows = models.map((model) => ({
                id: model.model_id,
                model_id: model.model_id,
                created_by: typeof model.config.created_by === "string" ? model.config.created_by : null,
                create_time: String(model.create_time),
                description: typeof model.config.description === "string" ? model.config.description : null,
                license: typeof model.config.license_level === "string" ? model.config.license_level : null,
                model_type: typeof model.config.model_type === "string" ? model.config.model_type : null,
                operations: model.config.estimated_operations === undefined ? null : String(model.config.estimated_operations),
                version: typeof model.config.version === "string" ? model.config.version : null,
            }));
            sendCatTable(response, url, rows, ["id", "model_id", "created_by", "create_time", "description", "license", "model_type", "operations", "version"], { i: "id", id: "id", mi: "model_id", modelId: "model_id", cb: "created_by", createdBy: "created_by", ct: "create_time",
                d: "description", l: "license", mt: "model_type", o: "operations", v: "version" }, ["id", "model_id", "create_time", "model_type", "version"]);
            return;
        }
        if (parts[2] === "anomaly_detectors") {
            if (parts.length > 4)
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            const selector = parts[3] ?? "_all";
            const jobs = context.engine.getMlAnomalyJobs(selector);
            if (jobs.length === 0 && !allowNoMatch) {
                throw notFound("resource_not_found_exception", `no anomaly detection jobs match [${selector}]`);
            }
            const now = Date.now();
            const rows = jobs.map((job) => ({
                assignment_explanation: job.state === "opened" ? "" : null,
                "buckets.count": String(job.dataStats?.bucket_count ?? 0),
                "data.processed_records": String(job.dataStats?.processed_record_count ?? 0),
                "forecasts.total": String((job.forecasts ?? []).filter((forecast) => forecast.expires_at === undefined || forecast.expires_at > now).length),
                id: job.id,
                "model.bytes": String(Buffer.byteLength(JSON.stringify(job.modelState ?? {}), "utf8")),
                "model.memory_status": "ok",
                "node.address": job.state === "opened" ? context.cluster.localNode.transportAddress : null,
                "node.ephemeral_id": null,
                "node.id": job.state === "opened" ? context.cluster.localNode.id : null,
                "node.name": job.state === "opened" ? context.cluster.localNode.name : null,
                opened_time: job.opened_time === undefined ? null : `${Math.max(0, now - job.opened_time)}ms`,
                state: job.state,
            }));
            sendCatTable(response, url, rows, ["assignment_explanation", "buckets.count", "data.processed_records", "forecasts.total", "id", "model.bytes", "model.memory_status", "node.address", "node.ephemeral_id", "node.id", "node.name", "opened_time", "state"], {
                ae: "assignment_explanation", assignmentExplanation: "assignment_explanation", bc: "buckets.count", bucketsCount: "buckets.count",
                dpr: "data.processed_records", dataProcessedRecords: "data.processed_records", ft: "forecasts.total", forecastsTotal: "forecasts.total",
                mb: "model.bytes", modelBytes: "model.bytes", mms: "model.memory_status", modelMemoryStatus: "model.memory_status",
                na: "node.address", nodeAddress: "node.address", ne: "node.ephemeral_id", nodeEphemeralId: "node.ephemeral_id",
                ni: "node.id", nodeId: "node.id", nn: "node.name", nodeName: "node.name", ot: "opened_time", s: "state",
            }, ["buckets.count", "data.processed_records", "forecasts.total", "id", "model.bytes", "model.memory_status", "state"]);
            return;
        }
        if (parts[2] === "data_frame" && parts[3] === "analytics") {
            if (parts.length > 5)
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            const selector = parts[4] ?? "_all";
            const jobs = context.engine.getMlDataFrameAnalytics(selector);
            if (jobs.length === 0 && !allowNoMatch) {
                throw notFound("resource_not_found_exception", `no data frame analytics jobs match [${selector}]`);
            }
            const rows = jobs.map((job) => {
                const source = asObject(job.config.source) ?? {};
                const destination = asObject(job.config.dest) ?? {};
                const analysis = asObject(job.config.analysis) ?? {};
                const sourceIndex = Array.isArray(source.index) ? source.index.join(",") : source.index;
                const progress = job.progress.reduce((maximum, entry) => Math.max(maximum, Number(entry.progress_percent ?? 0)), 0);
                return {
                    id: job.id,
                    state: job.state,
                    analysis: Object.keys(analysis)[0] ?? null,
                    source_index: typeof sourceIndex === "string" ? sourceIndex : null,
                    destination_index: typeof destination.index === "string" ? destination.index : null,
                    "data.documents_processed": String(job.stats.documents_processed ?? 0),
                    "data.documents_indexed": String(job.stats.documents_indexed ?? 0),
                    "model.bytes": String(job.stats.model_bytes ?? 0),
                    progress: String(progress),
                    "node.id": job.state === "starting" || job.state === "started" ? context.cluster.localNode.id : null,
                    assignment_explanation: typeof job.reason === "string" ? job.reason : null,
                };
            });
            sendCatTable(response, url, rows, ["id", "state", "analysis", "source_index", "destination_index", "data.documents_processed", "data.documents_indexed", "model.bytes", "progress", "node.id", "assignment_explanation"], {
                a: "analysis", analysis: "analysis", ae: "assignment_explanation", assignmentExplanation: "assignment_explanation",
                dp: "data.documents_processed", dataDocumentsProcessed: "data.documents_processed", di: "data.documents_indexed",
                dataDocumentsIndexed: "data.documents_indexed", d: "destination_index", destinationIndex: "destination_index",
                id: "id", mb: "model.bytes", modelBytes: "model.bytes", ni: "node.id", nodeId: "node.id", p: "progress",
                si: "source_index", sourceIndex: "source_index", s: "state",
            }, ["id", "state", "analysis", "source_index", "destination_index", "data.documents_processed", "data.documents_indexed", "model.bytes", "progress"]);
            return;
        }
        if (parts[2] === "datafeeds") {
            if (parts.length > 4)
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            const selector = parts[3] ?? "_all";
            const datafeeds = context.engine.getMlDatafeeds(selector);
            if (datafeeds.length === 0 && !allowNoMatch) {
                throw notFound("resource_not_found_exception", `no datafeeds match [${selector}]`);
            }
            const rows = datafeeds.map((datafeed) => {
                const started = datafeed.state === "started";
                return {
                    assignment_explanation: started ? "" : null,
                    "buckets.count": String(datafeed.buckets_count),
                    id: datafeed.id,
                    "node.address": started ? context.cluster.localNode.transportAddress : null,
                    "node.ephemeral_id": null,
                    "node.id": started ? context.cluster.localNode.id : null,
                    "node.name": started ? context.cluster.localNode.name : null,
                    "search.bucket_avg": datafeed.search_count === 0 ? null : String((datafeed.buckets_count / datafeed.search_count).toFixed(1)),
                    "search.count": String(datafeed.search_count),
                    "search.exp_avg_hour": null,
                    "search.time": datafeed.last_search_duration_ms === undefined ? null : String(Math.round(datafeed.last_search_duration_ms)) + "ms",
                    state: datafeed.state,
                };
            });
            sendCatTable(response, url, rows, ["assignment_explanation", "buckets.count", "id", "node.address", "node.ephemeral_id", "node.id", "node.name", "search.bucket_avg", "search.count", "search.exp_avg_hour", "search.time", "state"], {
                ae: "assignment_explanation", assignmentExplanation: "assignment_explanation", bc: "buckets.count", bucketsCount: "buckets.count",
                na: "node.address", nodeAddress: "node.address", ne: "node.ephemeral_id", nodeEphemeralId: "node.ephemeral_id",
                ni: "node.id", nodeId: "node.id", nn: "node.name", nodeName: "node.name", sba: "search.bucket_avg", searchBucketAvg: "search.bucket_avg",
                sc: "search.count", searchCount: "search.count", seah: "search.exp_avg_hour", searchExpAvgHour: "search.exp_avg_hour",
                st: "search.time", searchTime: "search.time", s: "state",
            }, ["id", "state", "buckets.count", "search.count"]);
            return;
        }
    }
    if (parts[0] === "_cat" && parts[1] === "aliases" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const patterns = (parts[2] ?? "*").split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
        const aliases = context.engine.listIndices().flatMap((metadata) => Object.entries(metadata.aliases)
            .filter(([name]) => patterns.some((pattern) => globMatch(pattern, name)))
            .map(([alias, value]) => {
            const options = asObject(value) ?? {};
            const routing = options.routing;
            return {
                alias,
                index: metadata.name,
                filter: options.filter === undefined ? "-" : JSON.stringify(options.filter),
                "routing.index": options.index_routing === undefined ? String(routing ?? "-") : String(options.index_routing),
                "routing.search": options.search_routing === undefined ? String(routing ?? "-") : String(options.search_routing),
                is_write_index: options.is_write_index === undefined || options.is_write_index === null ? "-" : String(options.is_write_index),
            };
        }));
        sendCatTable(response, url, aliases, ["alias", "index", "filter", "routing.index", "routing.search", "is_write_index"], {
            a: "alias", i: "index", idx: "index", f: "filter", fi: "filter", ri: "routing.index", routingIndex: "routing.index",
            rs: "routing.search", routingSearch: "routing.search", w: "is_write_index", isWriteIndex: "is_write_index",
        }, ["alias", "index"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "allocation" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const dataNodes = eligibleDataNodes(context.engine, context.cluster);
        const selectedNodeIds = parts[2] === undefined
            ? undefined
            : new Set(context.cluster.nodes(parts[2]).map((node) => node.id));
        const nodeStats = new Map(dataNodes.map((node) => [node.id, { node, shards: 0, diskIndices: 0 }]));
        const allocationPlan = shardAllocationPlan(context.engine, context.cluster, context.engine.listIndices(), dataNodes);
        for (const [indexName, shards] of allocationPlan) {
            for (const [shardId, copies] of shards) {
                const stats = context.engine.shardStats(indexName, shardId);
                for (const copy of copies) {
                    if (!copy.node)
                        continue;
                    const allocation = nodeStats.get(copy.node.id);
                    if (!allocation)
                        continue;
                    allocation.shards += 1;
                    allocation.diskIndices += stats.storeBytes;
                }
            }
        }
        const byteUnits: Record<string, number> = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3, tb: 1024 ** 4, pb: 1024 ** 5 };
        const requestedUnit = (url.searchParams.get("bytes") ?? "b").toLowerCase();
        const byteFactor = byteUnits[requestedUnit];
        if (byteFactor === undefined)
            throw badRequest(`unknown byte unit [${requestedUnit}]`);
        const rows = [...nodeStats.values()]
            .filter(({ node }) => selectedNodeIds === undefined || selectedNodeIds.has(node.id))
            .map(({ node, shards, diskIndices }) => ({
            node: node.name,
            shards: String(shards),
            "shards.undesired": null,
            "write_load.forecast": null,
            "disk.indices.forecast": null,
            "disk.indices": `${Math.round(diskIndices / byteFactor)}${requestedUnit}`,
            "disk.used": null,
            "disk.avail": null,
            "disk.total": null,
            "disk.percent": null,
            host: node.host,
            ip: node.ip,
            "node.role": compactNodeRoles(node),
        }));
        sendCatTable(response, url, rows, ["node", "shards", "shards.undesired", "write_load.forecast", "disk.indices.forecast", "disk.indices", "disk.used", "disk.avail", "disk.total", "disk.percent", "host", "ip", "node.role"], {
            s: "shards", wlf: "write_load.forecast", writeLoadForecast: "write_load.forecast",
            dif: "disk.indices.forecast", diskIndicesForecast: "disk.indices.forecast",
            di: "disk.indices", diskIndices: "disk.indices", du: "disk.used", diskUsed: "disk.used",
            da: "disk.avail", diskAvail: "disk.avail", dt: "disk.total", diskTotal: "disk.total",
            dp: "disk.percent", diskPercent: "disk.percent", h: "host", n: "node", r: "node.role", role: "node.role", nodeRole: "node.role",
        }, ["node", "shards", "disk.indices", "disk.used", "disk.avail", "disk.total", "disk.percent", "host", "ip", "node.role"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "nodeattrs" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendCatTable(response, url, [], ["node", "id", "pid", "host", "ip", "port", "attr", "attr.name", "value", "attr.value"], {
            id: "id", nodeId: "id", p: "pid", h: "host", i: "ip", po: "port", "attr.name": "attr.name", "attr.value": "attr.value",
        }, ["node", "id", "pid", "host", "ip", "port", "attr", "value"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "pending_tasks" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendCatTable(response, url, [], ["insertOrder", "timeInQueue", "priority", "source"], {
            o: "insertOrder", t: "timeInQueue", p: "priority", s: "source",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "plugins" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendCatTable(response, url, [], ["id", "name", "component", "version", "description"], {
            n: "name", c: "component", v: "version", d: "description",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "tasks" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const now = Date.now();
        const tasks = trackedTasks(context, now);
        const rows = tasks.map((task) => {
            const elapsed = Math.max(0, now - task.startTime);
            const hours = Math.floor(elapsed / 3_600_000).toString().padStart(2, "0");
            const minutes = Math.floor(elapsed / 60_000 % 60).toString().padStart(2, "0");
            const seconds = Math.floor(elapsed / 1_000 % 60).toString().padStart(2, "0");
            return {
                id: String(task.id),
                action: task.action,
                task_id: task.taskId,
                parent_task_id: task.parentTaskId ?? null,
                type: "transport",
                start_time: new Date(task.startTime).toISOString(),
                timestamp: new Date(task.startTime).toISOString().slice(11, 19),
                hms: `${hours}:${minutes}:${seconds}`,
                running_time_ns: String(elapsed * 1_000_000),
                time: `${elapsed}ms`,
                running_time: `${elapsed}ms`,
                node_id: task.node.id,
                ip: task.node.ip,
                port: String(task.node.port),
                node: task.node.name,
                version: "9.6.0",
                x_opaque_id: null,
            };
        });
        const actionPatterns = (url.searchParams.get("actions") ?? "*").split(",").map((value) => value.trim()).filter(Boolean);
        const nodePatterns = (url.searchParams.get("nodes") ?? "*").split(",").map((value) => value.trim()).filter(Boolean);
        const selectedNodeIds = new Set(context.cluster.nodes(nodePatterns.join(",") || "*").map((item) => item.id));
        const parentTaskId = url.searchParams.get("parent_task_id");
        const filteredRows = rows.filter((row) => actionPatterns.some((pattern) => globMatch(pattern, row.action ?? ""))
            && selectedNodeIds.has(row.node_id ?? "")
            && (parentTaskId === null
                || parentTaskId === "-1" && row.parent_task_id === null
                || row.parent_task_id === parentTaskId));
        sendCatTable(response, url, filteredRows, ["id", "action", "task_id", "parent_task_id", "type", "start_time", "timestamp", "hms", "running_time_ns", "time", "running_time", "node_id", "ip", "port", "node", "version", "x_opaque_id"], {
            ac: "action", ti: "task_id", pti: "parent_task_id", ty: "type", start: "start_time", ts: "timestamp", hhmmss: "hms",
            ni: "node_id", i: "ip", po: "port", n: "node", v: "version", x: "x_opaque_id",
        }, ["id", "action", "task_id", "parent_task_id", "type", "start_time", "timestamp", "running_time", "node_id", "ip", "port", "node"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "fielddata" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendCatTable(response, url, [], ["id", "host", "ip", "node", "field", "size"], {
            h: "host", n: "node", f: "field", s: "size",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "recovery" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const rows = shardRecoveryStatuses(context, parts[2]).map((status) => {
            const totalFiles = status.totalBytes > 0 ? 1 : 0;
            const recoveredFiles = status.stage === "DONE" ? totalFiles : 0;
            const duration = Math.max(0, (status.stopTimeInMillis ?? Date.now()) - status.startTimeInMillis);
            const percent = totalFiles === 0 ? "100.0%" : `${(100 * recoveredFiles / totalFiles).toFixed(1)}%`;
            const bytes = `${status.recoveredBytes}b/${status.totalBytes}b`;
            const translog = `${status.translogOperations}/${status.translogOperations}`;
            return {
                index: status.index,
                shard: String(status.shard),
                start_time: new Date(status.startTimeInMillis).toISOString(),
                start_time_millis: String(status.startTimeInMillis),
                stop_time: status.stopTimeInMillis === undefined ? null : new Date(status.stopTimeInMillis).toISOString(),
                stop_time_millis: status.stopTimeInMillis === undefined ? null : String(status.stopTimeInMillis),
                time: `${duration}ms`,
                type: status.type,
                stage: status.stage,
                local_retries: "0",
                priority: "NORMAL",
                gate: "-",
                blocked_for_millis: "0",
                source_host: status.source.host,
                source_node: status.source.name,
                target_host: status.target.host,
                target_node: status.target.name,
                repository: null,
                snapshot: null,
                files: `${recoveredFiles}/${totalFiles}`,
                files_recovered: String(recoveredFiles),
                files_percent: percent,
                files_total: String(totalFiles),
                bytes,
                bytes_recovered: `${status.recoveredBytes}b`,
                bytes_percent: percent,
                bytes_total: `${status.totalBytes}b`,
                translog_ops: translog,
                translog_ops_recovered: String(status.translogOperations),
                translog_ops_percent: "100.0%",
            };
        });
        sendCatTable(response, url, rows, [
            "index", "shard", "start_time", "start_time_millis", "stop_time", "stop_time_millis", "time", "type", "stage",
            "local_retries", "priority", "gate", "blocked_for_millis", "source_host", "source_node", "target_host", "target_node", "repository", "snapshot", "files",
            "files_recovered", "files_percent", "files_total", "bytes", "bytes_recovered", "bytes_percent", "bytes_total",
            "translog_ops", "translog_ops_recovered", "translog_ops_percent",
        ], {
            i: "index", s: "shard", start: "start_time", start_millis: "start_time_millis", stop: "stop_time", stop_millis: "stop_time_millis",
            t: "time", ty: "type", st: "stage", lr: "local_retries", pr: "priority", g: "gate", bf: "blocked_for_millis", shost: "source_host", snode: "source_node", thost: "target_host",
            tnode: "target_node", rep: "repository", snap: "snapshot", f: "files", fr: "files_recovered", fp: "files_percent", tf: "files_total",
            b: "bytes", br: "bytes_recovered", bp: "bytes_percent", tb: "bytes_total", to: "translog_ops", tor: "translog_ops_recovered", top: "translog_ops_percent",
        }, ["index", "shard", "time", "type", "stage", "source_host", "source_node", "target_host", "target_node"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "segments" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendCatTable(response, url, [], [
            "index", "shard", "prirep", "ip", "segment", "generation", "docs.count", "docs.deleted", "size", "size.memory",
            "committed", "searchable", "version", "compound", "id",
        ], {
            i: "index", s: "shard", p: "prirep", pr: "prirep", primaryOrReplica: "prirep",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "count" && (method === "GET" || method === "POST")) {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const indexPattern = parts[2] ?? url.searchParams.get("index") ?? undefined;
        const body = method === "POST" ? await readJson(request, context.maxRequestBytes) : {};
        const query = parseSearchRequest(body, url).query ?? { match_all: {} };
        const now = new Date();
        const rows = [{
                epoch: String(Math.floor(now.getTime() / 1_000)),
                timestamp: now.toTimeString().slice(0, 8),
                count: String(context.engine.count(indexPattern, query)),
            }];
        sendCatTable(response, url, rows, ["epoch", "timestamp", "count"], { t: "timestamp", c: "count" });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "component_templates" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const indexTemplates = context.engine.getIndexTemplates();
        const rows = context.engine.getComponentTemplates(parts[2]).map(({ name, component_template: definition }) => {
            const template = asObject(definition.template) ?? {};
            const included = indexTemplates.filter(({ index_template }) => index_template.composed_of?.includes(name)).map(({ name: templateName }) => templateName);
            return {
                name,
                version: definition.version === undefined ? null : String(definition.version),
                alias_count: String(Object.keys(asObject(template.aliases) ?? {}).length),
                mapping_count: String(countMappingFields(template.mappings)),
                settings_count: String(countObjectLeaves(template.settings)),
                metadata_count: String(countObjectLeaves(definition._meta)),
                included_in: included.length ? `[${included.sort().join(",")}]` : "-",
            };
        });
        sendCatTable(response, url, rows, ["name", "version", "alias_count", "mapping_count", "settings_count", "metadata_count", "included_in"], {
            n: "name", v: "version", ac: "alias_count", mc: "mapping_count", sc: "settings_count", mdc: "metadata_count", ii: "included_in",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "templates" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const rows = context.engine.getLegacyIndexTemplates(parts[2]).map(({ name, template }) => ({
            name,
            index_patterns: `[${(template.index_patterns ?? []).join(",")}]`,
            order: String(template.order ?? 0),
            version: template.version === undefined ? "-" : String(template.version),
        }));
        sendCatTable(response, url, rows, ["name", "index_patterns", "order", "version"], {
            n: "name", i: "index_patterns", ip: "index_patterns", o: "order", v: "version",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "repositories" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const repositories = Object.entries(context.snapshots.getRepositories()).map(([id, repository]) => ({ id, type: repository.type }));
        sendCatTable(response, url, repositories, ["id", "type"], { i: "id", t: "type" });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "snapshots" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const repositories = context.snapshots.getRepositories(parts[2]);
        const requestedSnapshots = url.searchParams.get("snapshot") ?? "_all";
        const rows = (await Promise.all(Object.keys(repositories).map(async (repository) => {
            const { snapshots } = await context.snapshots.getSnapshots(repository, requestedSnapshots);
            return snapshots.map((snapshot) => {
                const start = new Date(snapshot.start_time_in_millis);
                const end = new Date(snapshot.end_time_in_millis);
                return {
                    id: snapshot.snapshot,
                    repository,
                    status: snapshot.state,
                    start_epoch: String(Math.floor(snapshot.start_time_in_millis / 1_000)),
                    start_time: start.toTimeString().slice(0, 8),
                    end_epoch: String(Math.floor(snapshot.end_time_in_millis / 1_000)),
                    end_time: end.toTimeString().slice(0, 8),
                    duration: `${snapshot.duration_in_millis}ms`,
                    indices: String(snapshot.indices.length),
                    successful_shards: String(snapshot.shards.successful),
                    failed_shards: String(snapshot.shards.failed),
                    total_shards: String(snapshot.shards.total),
                    reason: "-",
                };
            });
        }))).flat();
        sendCatTable(response, url, rows, ["id", "repository", "status", "start_epoch", "start_time", "end_epoch", "end_time", "duration",
            "indices", "successful_shards", "failed_shards", "total_shards", "reason"], {
            i: "id", r: "repository", s: "status", se: "start_epoch", st: "start_time", ee: "end_epoch", et: "end_time",
            d: "duration", si: "indices", ss: "successful_shards", fs: "failed_shards", ts: "total_shards",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "master" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const masterId = context.cluster.masterNodeId;
        const master = masterId ? context.cluster.nodeById(masterId) : undefined;
        if (!master)
            throw new ApiError(503, "master_not_discovered_exception", "no elected cluster coordinator is available");
        sendCatTable(response, url, [{ id: master.id, host: master.host, ip: master.ip, node: master.name }], ["id", "host", "ip", "node"], {
            h: "host", n: "node",
        });
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "indices" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const pattern = parts[2] ?? url.searchParams.get("index") ?? undefined;
        const rows = context.engine.indexStats(pattern).map(({ metadata, documentCount, storeBytes }) => {
            const open = metadata.state === "open";
            const createdAt = Date.parse(metadata.createdAt);
            return {
                health: context.engine.health(metadata.name, context.cluster.dataNodeCount).status,
                status: metadata.state,
                index: metadata.name,
                uuid: metadata.uuid ?? metadata.createdAt,
                pri: String(context.engine.shardCount(metadata.name)),
                rep: String(metadata.settings["index.number_of_replicas"] ?? 1),
                "docs.count": open ? String(documentCount) : null,
                "docs.deleted": open ? "0" : null,
                "creation.date": Number.isFinite(createdAt) ? String(createdAt) : null,
                "creation.date.string": Number.isFinite(createdAt) ? new Date(createdAt).toISOString() : null,
                "store.size": open ? formatCatBytes(url, storeBytes) : null,
                "pri.store.size": open ? formatCatBytes(url, storeBytes) : null,
                "dataset.size": open ? formatCatBytes(url, storeBytes) : null,
            };
        });
        sendCatTable(response, url, rows, [
            "health", "status", "index", "uuid", "pri", "rep", "docs.count", "docs.deleted", "creation.date", "creation.date.string",
            "store.size", "pri.store.size", "dataset.size",
        ], {
            h: "health", s: "status", i: "index", idx: "index", id: "uuid", p: "pri", "shards.primary": "pri", shardsPrimary: "pri",
            r: "rep", "shards.replica": "rep", shardsReplica: "rep", dc: "docs.count", docsCount: "docs.count", dd: "docs.deleted",
            docsDeleted: "docs.deleted", cd: "creation.date", cds: "creation.date.string", ss: "store.size", storeSize: "store.size",
        }, ["health", "status", "index", "uuid", "pri", "rep", "docs.count", "docs.deleted", "store.size", "pri.store.size", "dataset.size"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "shards" && method === "GET") {
        if (parts.length > 3)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const pattern = parts[2] ?? url.searchParams.get("index") ?? undefined;
        const selectedIndices = context.engine.listIndices(pattern);
        const allocationPlan = shardAllocationPlan(context.engine, context.cluster);
        const rows: Array<Record<string, unknown>> = selectedIndices.flatMap((metadata) => {
            const copies = allocationPlan.get(metadata.name);
            if (!copies)
                return [];
            return [...copies.values()].flatMap((shardCopies) => shardCopies.map((copy) => {
                const stats = copy.node ? context.engine.shardStats(metadata.name, copy.shard) : undefined;
                return {
                    index: metadata.name,
                    shard: String(copy.shard),
                    prirep: copy.primary ? "p" : "r",
                    state: copy.state,
                    docs: stats ? String(stats.documentCount) : null,
                    store: stats ? formatCatBytes(url, stats.storeBytes) : null,
                    ip: copy.node?.ip ?? null,
                    id: copy.node?.id ?? null,
                    node: copy.node?.name ?? null,
                    "unassigned.reason": copy.unassignedReason ?? null,
                };
            }));
        });
        sendCatTable(response, url, rows, ["index", "shard", "prirep", "state", "docs", "store", "ip", "id", "node", "unassigned.reason"], {
            i: "index", idx: "index", s: "shard", sh: "shard", pr: "prirep", p: "prirep", primaryOrReplica: "prirep",
            st: "state", d: "docs", dc: "docs", sto: "store", n: "node", ur: "unassigned.reason",
        }, ["index", "shard", "prirep", "state", "docs", "store", "ip", "id", "node"]);
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "health" && method === "GET") {
        if (parts.length !== 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const health = clusterHealthSummary(context, undefined);
        const now = new Date();
        const includeTimestamp = queryBooleanParameter(url, "ts", true);
        const row = {
            epoch: String(Math.floor(now.getTime() / 1_000)),
            timestamp: now.toTimeString().slice(0, 8),
            cluster: health.cluster_name,
            status: health.status,
            "node.total": String(health.number_of_nodes),
            "node.data": String(health.number_of_data_nodes),
            shards: String(health.active_shards),
            pri: String(health.active_primary_shards),
            relo: String(health.relocating_shards),
            init: String(health.initializing_shards),
            unassign: String(health.unassigned_shards),
            "unassign.pri": String(health.unassigned_primary_shards),
            pending_tasks: String(health.number_of_pending_tasks ?? 0),
            max_task_wait_time: health.task_max_waiting_in_queue_millis ? `${health.task_max_waiting_in_queue_millis}ms` : "-",
            active_shards_percent: `${health.active_shards_percent_as_number.toFixed(1)}%`,
        };
        const columns = ["epoch", "timestamp", "cluster", "status", "node.total", "node.data", "shards", "pri", "relo", "init", "unassign",
            "unassign.pri", "pending_tasks", "max_task_wait_time", "active_shards_percent"];
        sendCatTable(response, url, [row], columns, {
            t: "epoch", time: "epoch", ts: "timestamp", hms: "timestamp", hhmmss: "timestamp", cl: "cluster", st: "status",
            nt: "node.total", nodeTotal: "node.total", nd: "node.data", nodeData: "node.data", sh: "shards", "shards.total": "shards",
            shardsTotal: "shards", p: "pri", "shards.primary": "pri", shardsPrimary: "pri", r: "relo", "shards.relocating": "relo",
            shardsRelocating: "relo", i: "init", "shards.initializing": "init", shardsInitializing: "init", u: "unassign",
            "shards.unassigned": "unassign", shardsUnassigned: "unassign", up: "unassign.pri", "shards.unassigned.primary": "unassign.pri",
            shardsUnassignedPrimary: "unassign.pri", pt: "pending_tasks", pendingTasks: "pending_tasks", mtwt: "max_task_wait_time",
            maxTaskWaitTime: "max_task_wait_time", asp: "active_shards_percent", activeShardsPercent: "active_shards_percent",
        }, includeTimestamp ? columns : columns.filter((column) => column !== "epoch" && column !== "timestamp"));
        return;
    }
    if (parts[0] === "_cat" && parts[1] === "nodes" && method === "GET") {
        if (url.searchParams.has("help")) {
            if ([...url.searchParams.keys()].some((key) => key !== "help")) {
                throw badRequest("the [help] parameter cannot be combined with other parameters");
            }
            sendText(response, 200, `${[
                "ip", "heap.percent", "ram.percent", "cpu", "load_1m", "load_5m", "load_15m",
                "node.role", "master", "name", "id", "port", "version", "build", "host", "transport_address",
            ].join("\n")}\n`);
            return;
        }
        const filter = url.searchParams.get("node") ?? "*";
        const nodes = context.cluster.nodes(filter);
        const masterNodeId = context.cluster.masterNodeId;
        const fullId = url.searchParams.get("full_id") === "true";
        const columns = catNodeColumns(url);
        const rows: Array<Record<string, unknown>> = nodes.map((node) => catNodeRow(node, masterNodeId, fullId));
        const sort = url.searchParams.get("s");
        if (sort) {
            const sortColumns = sort.split(",").map((raw) => {
                const [name = "", direction] = raw.trim().split(":", 2);
                const column = catNodeColumnAliases[name] ?? name;
                if (!Object.hasOwn(rows[0] ?? {}, column))
                    throw badRequest(`unknown sort column [${name}]`);
                return { column, direction: direction?.toLowerCase() === "desc" ? -1 : 1 };
            });
            rows.sort((left, right) => {
                for (const { column, direction } of sortColumns) {
                    const leftValue = left[column] ?? "";
                    const rightValue = right[column] ?? "";
                    const leftNumber = Number(leftValue);
                    const rightNumber = Number(rightValue);
                    const order = Number.isFinite(leftNumber) && Number.isFinite(rightNumber)
                        ? leftNumber - rightNumber
                        : String(leftValue).localeCompare(String(rightValue));
                    if (order !== 0)
                        return order * direction;
                }
                return 0;
            });
        }
        if (url.searchParams.get("format") === "json") {
            sendJson(response, 200, rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null]))));
        }
        else {
            sendText(response, 200, formatCatText(url, columns, rows));
        }
        return;
    }
    if (parts[0] === "_nodes" && parts.at(-1) === "reload_secure_settings" && method === "POST") {
        if (parts.length !== 2 && parts.length !== 3) {
            throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
        }
        const nodeFilter = parts.length === 2 ? "*" : parts[1];
        const rawBody = await readJson(request, context.maxRequestBytes);
        const body = rawBody === undefined ? {} : asObject(rawBody);
        if (!body)
            throw badRequest("secure settings reload request body must be an object");
        const unknownField = Object.keys(body).find((field) => field !== "secure_settings_password");
        if (unknownField)
            throw badRequest("secure settings reload does not support [" + unknownField + "]");
        if (body.secure_settings_password !== undefined && typeof body.secure_settings_password !== "string") {
            throw badRequest("[secure_settings_password] must be a string");
        }
        const password = typeof body.secure_settings_password === "string" ? body.secure_settings_password : "";
        const nodeSelectors = (nodeFilter ?? "*").split(",").map((selector: string) => selector === "_master" ? context.cluster.masterNodeId ?? selector : selector);
        const selectedNodes = context.cluster.nodes(nodeSelectors.join(","));
        const selectsAllNodes = parts.length === 2 || (nodeFilter ?? "*").split(",").some((selector: string) => selector === "*" || selector === "_all");
        if ((selectsAllNodes || selectedNodes.length > 1) && !context.interNodeTlsEnabled) {
            throw badRequest("cluster-wide secure settings reload requires encrypted inter-node communications");
        }
        const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
        const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
        const requestBody = body.secure_settings_password === undefined ? {} : { secure_settings_password: password };
        const nodeResponses: Record<string, unknown> = {};
        const failures: Array<Record<string, unknown>> = [];
        await Promise.all(selectedNodes.map(async (node) => {
            let nodeResponse;
            if (node.id === context.cluster.localNode.id) {
                nodeResponse = await reloadSecureSettingsOnLocalNode(context, password);
            }
            else if (!node.httpTls) {
                nodeResponse = {
                    name: node.name,
                    reload_exception: {
                        type: "exception",
                        reason: "secure settings password forwarding requires HTTP TLS on the target node",
                    },
                };
            }
            else {
                try {
                    const remotePath = "/_nodes/_local/reload_secure_settings" + url.search;
                    const remote = await requestNodeJson(node, remotePath, internalToken, timeoutMilliseconds, "POST", requestBody);
                    const remoteNodes = asObject(remote.nodes);
                    const remoteNode = asObject(remoteNodes?.[node.id]);
                    if (!remoteNode)
                        throw new Error("remote node response did not include the requested node");
                    nodeResponse = remoteNode;
                }
                catch (error) {
                    nodeResponse = {
                        name: node.name,
                        reload_exception: {
                            type: "exception",
                            reason: error instanceof Error ? error.message : String(error),
                        },
                    };
                }
            }
            nodeResponses[node.id] = nodeResponse;
            const reloadException = asObject(nodeResponse.reload_exception);
            if (reloadException) {
                failures.push({
                    type: "failed_node_exception",
                    node_id: node.id,
                    node: node.name,
                    reason: typeof reloadException.reason === "string" ? reloadException.reason : "secure settings reload failed",
                });
            }
        }));
        const failed = failures.length;
        sendJson(response, 200, {
            _nodes: {
                total: selectedNodes.length,
                successful: selectedNodes.length - failed,
                failed,
                ...(failed > 0 ? { failures } : {}),
            },
            cluster_name: context.engine.clusterName,
            nodes: nodeResponses,
        });
        return;
    }
    if (parts[0] === "_nodes" && method === "GET" && parts.slice(1).includes("stats")) {
        const nodeSegments = parts.slice(1);
        const statsPosition = nodeSegments.indexOf("stats");
        const nodeFilter = nodeSegments.slice(0, statsPosition).join(",") || "*";
        const metricSegments = nodeSegments.slice(statsPosition + 1);
        if (metricSegments.length > 2)
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const metricNames = new Set([
            "_all", "_none", "indices", "os", "process", "jvm", "thread_pool", "fs", "transport", "http", "breaker",
            "script", "discovery", "ingest", "adaptive_selection", "script_cache", "indexing_pressure", "repositories", "allocations",
        ]);
        const requestedMetrics = new Set((metricSegments[0] ?? "_all").split(",").filter(Boolean));
        const unknownMetric = [...requestedMetrics].find((metric) => !metricNames.has(metric));
        if (unknownMetric)
            throw badRequest(`unknown node stats metric [${unknownMetric}]`);
        const indexMetricNames = new Set([
            "_all", "store", "indexing", "get", "search", "merge", "flush", "refresh", "query_cache", "fielddata", "docs",
            "warmer", "completion", "segments", "translog", "request_cache", "recovery", "bulk", "shard_stats", "mappings",
            "dense_vector", "sparse_vector",
        ]);
        const indexMetrics = new Set((metricSegments[1] ?? "_all").split(",").filter(Boolean));
        const unknownIndexMetric = [...indexMetrics].find((metric) => !indexMetricNames.has(metric));
        if (unknownIndexMetric)
            throw badRequest(`unknown index stats metric [${unknownIndexMetric}]`);
        if (metricSegments.length === 2 && !requestedMetrics.has("_all") && !requestedMetrics.has("indices")) {
            throw badRequest("an index stats metric requires the [indices] node stats metric");
        }
        const level = url.searchParams.get("level") ?? "node";
        if (level !== "node" && level !== "indices" && level !== "shards")
            throw badRequest("node stats [level] must be [node], [indices], or [shards]");
        const nodes = context.cluster.nodes(nodeFilter);
        const now = Date.now();
        sendJson(response, 200, {
            _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
            cluster_name: context.engine.clusterName,
            nodes: Object.fromEntries(nodes.map((node) => [node.id,
                nodeStatsResponse(context, node, requestedMetrics, indexMetrics, level, now)])),
        });
        return;
    }
    if (parts[0] === "_nodes" && parts[2] === "_repositories_metering"
        && (method === "GET" && parts.length === 3 || method === "DELETE" && parts.length === 4)) {
        const nodeFilter = parts[1];
        const maxArchiveVersion = method === "DELETE" ? Number(parts[3]) : undefined;
        if (maxArchiveVersion !== undefined && (!Number.isSafeInteger(maxArchiveVersion) || maxArchiveVersion < 0)) {
            throw badRequest(`node repositories metering [max_archive_version] must be a non-negative integer`);
        }
        const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
        const nodes = context.cluster.nodes(nodeFilter);
        const repositoryRecords = {};
        const failures: Array<Record<string, unknown>> = [];
        const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
        await Promise.all(nodes.map(async (node) => {
            if (node.id === context.cluster.localNode.id) {
                const localRecords = method === "GET"
                    ? context.snapshots.getRepositoryMetering(node.id)
                    : context.snapshots.clearArchivedRepositoryMetering(node.id, maxArchiveVersion!);
                Object.assign(repositoryRecords, localRecords);
                return;
            }
            const operationPath = method === "GET"
                ? `/_nodes/_local/_repositories_metering${url.search}`
                : `/_nodes/_local/_repositories_metering/${maxArchiveVersion}${url.search}`;
            try {
                const body = await requestNodeJson(node, operationPath, internalToken, timeoutMilliseconds, method);
                const remoteRecords = asObject(body.nodes);
                if (!remoteRecords)
                    throw new Error("remote repository metering response did not include node records");
                Object.assign(repositoryRecords, remoteRecords);
            }
            catch (error) {
                failures.push({ node_id: node.id, node: node.name, reason: error instanceof Error ? error.message : String(error) });
            }
        }));
        sendJson(response, 200, {
            _nodes: {
                total: nodes.length,
                successful: nodes.length - failures.length,
                failed: failures.length,
                ...(failures.length > 0 ? { failures } : {}),
            },
            cluster_name: context.engine.clusterName,
            nodes: repositoryRecords,
        });
        return;
    }
    if (parts[0] === "_nodes" && method === "GET" && parts.slice(1).includes("usage")) {
        const nodeSegments = parts.slice(1);
        const usagePosition = nodeSegments.indexOf("usage");
        if ((usagePosition !== 1 && usagePosition !== 2) || nodeSegments.length > usagePosition + 2) {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const nodeFilter = nodeSegments.slice(0, usagePosition).join(",") || "*";
        const metricValue = nodeSegments[usagePosition + 1];
        const requestedMetrics = new Set((metricValue ?? "_all").split(",").filter(Boolean));
        const supportedMetrics = new Set(["_all", "rest_actions", "aggregations"]);
        const unknownMetric = [...requestedMetrics].find((metric) => !supportedMetrics.has(metric));
        if (unknownMetric)
            throw badRequest(`unknown node usage metric [${unknownMetric}]`);
        if (requestedMetrics.size === 0)
            throw badRequest("node usage metric must not be empty");
        const includeRestActions = requestedMetrics.has("_all") || requestedMetrics.has("rest_actions");
        const includeAggregations = requestedMetrics.has("_all") || requestedMetrics.has("aggregations");
        const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
        const nodes = context.cluster.nodes(nodeFilter);
        const nodeResponses: Record<string, unknown> = {};
        const failures: Array<Record<string, unknown>> = [];
        const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
        await Promise.all(nodes.map(async (node) => {
            if (node.id === context.cluster.localNode.id) {
                nodeResponses[node.id] = nodeUsageResponse(context, includeRestActions, includeAggregations);
                return;
            }
            const metricPath = metricValue === undefined ? "" : `/${encodeURIComponent(metricValue)}`;
            const remotePath = `/_nodes/_local/usage${metricPath}${url.search}`;
            try {
                const body = await requestNodeJson(node, remotePath, internalToken, timeoutMilliseconds);
                const remoteNodes = asObject(body.nodes);
                const remoteNode = remoteNodes?.[node.id];
                if (!asObject(remoteNode))
                    throw new Error("remote node usage response did not include the requested node");
                nodeResponses[node.id] = remoteNode;
            }
            catch (error) {
                failures.push({
                    node_id: node.id,
                    node: node.name,
                    reason: error instanceof Error ? error.message : String(error),
                });
            }
        }));
        sendJson(response, 200, {
            _nodes: {
                total: nodes.length,
                successful: Object.keys(nodeResponses).length,
                failed: failures.length,
                ...(failures.length > 0 ? { failures } : {}),
            },
            cluster_name: context.engine.clusterName,
            nodes: nodeResponses,
        });
        return;
    }
    if (parts[0] === "_nodes" && parts.at(-1) === "hot_threads" && method === "GET") {
        if (parts.length !== 2 && parts.length !== 3) {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const nodeFilter = parts.length === 2 ? "*" : parts[1];
        const { options, timeoutMilliseconds } = hotThreadsOptions(url);
        const nodes = context.cluster.nodes(nodeFilter);
        const forwarded = request.headers[FORWARDED_HEADER] === "1";
        const selectedNodes = forwarded
            ? nodes.filter((node) => node.id === context.cluster.localNode.id)
            : nodes;
        const sampledNodes = await Promise.all(selectedNodes.map(async (node) => {
            const nodeIdentity = {
                id: node.id,
                name: node.name,
                host: node.host,
                ip: node.ip,
                transportAddress: node.transportAddress,
                roles: node.roles,
            };
            if (forwarded || node.id === context.cluster.localNode.id) {
                try {
                    return await captureNodeHotThreads(nodeIdentity, options);
                }
                catch (error) {
                    const reason = error instanceof Error ? error.message : String(error);
                    return `::: {${node.name}}{${node.id}}{${node.host}}{${node.ip}}{${node.transportAddress}}{${node.roles.join("")}}{9.6.0}\nFailed to sample hot threads: ${reason}\n`;
                }
            }
            try {
                const remotePath = `/_nodes/${encodeURIComponent(node.id)}/hot_threads${url.search}`;
                const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
                return await requestNodeHotThreads(node, remotePath, internalToken, timeoutMilliseconds);
            }
            catch (error) {
                const reason = error instanceof Error ? error.message : String(error);
                return `::: {${node.name}}{${node.id}}{${node.host}}{${node.ip}}{${node.transportAddress}}{${node.roles.join("")}}{9.6.0}\nFailed to sample hot threads: ${reason}\n`;
            }
        }));
        if (sampledNodes.length === 0) {
            sendText(response, 200, forwarded ? `No local node matched [${nodeFilter}]\n` : `No nodes matched [${nodeFilter}]\n`);
            return;
        }
        sendText(response, 200, `${sampledNodes.join("\n")}\n`);
        return;
    }
    if (parts[0] === "_nodes" && method === "GET") {
        const nodeSegments = parts.slice(1);
        const metric = nodeSegments.at(-1);
        const unsupportedNodeMetrics = new Set([
            "stats", "usage", "hot_threads", "reload_secure_settings", "_repositories_metering",
            "os", "process", "jvm", "thread_pool", "network", "transport", "http", "indices", "fs",
            "plugins", "ingest", "adaptive_selection", "script", "discovery", "cluster_manager", "repositories",
        ]);
        if (nodeSegments.length > 1 && metric !== "info" || metric && unsupportedNodeMetrics.has(metric)) {
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        }
        const filter = metric === "info" ? nodeSegments.slice(0, -1).join(",") || "*" : nodeSegments.join(",") || "*";
        const nodes = context.cluster.nodes(filter);
        sendJson(response, 200, {
            _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
            cluster_name: context.engine.clusterName,
            nodes: Object.fromEntries(nodes.map((node) => [node.id, nodeInfoResponse(node)])),
        });
        return;
    }
    if (first === "_ingest" && second === "processor" && third === "grok" && method === "GET") {
        const entries = Object.entries(GROK_PATTERNS);
        const patterns = url.searchParams.get("s") === "true" ? Object.fromEntries(entries.sort(([left], [right]) => left.localeCompare(right))) : GROK_PATTERNS;
        sendJson(response, 200, { patterns });
        return;
    }
    if (first === "_ingest" && second === "geoip" && third === "stats" && parts.length === 3 && method === "GET") {
        const nodeStats = context.engine.getGeoIpDatabaseNodeStats();
        sendJson(response, 200, {
            stats: context.engine.getGeoIpDownloaderStats(),
            nodes: nodeStats ? { [context.cluster.localNode.id]: nodeStats } : {},
        });
        return;
    }
    if (first === "_ingest" && (second === "geoip" || second === "ip_location") && third === "database"
        && (parts.length === 3 || parts.length === 4)) {
        const id = parts.length === 4 ? fourth : undefined;
        if (method === "GET") {
            const configurations = context.engine.getGeoIpDatabaseConfigurations(id);
            sendJson(response, 200, {
                databases: configurations.map((configuration) => ({
                    id: configuration.id,
                    version: configuration.version,
                    modified_date_millis: configuration.modifiedDateMillis,
                    ...(url.searchParams.get("human") === "true"
                        ? { modified_date: new Date(configuration.modifiedDateMillis).toISOString() }
                        : {}),
                    database: { name: configuration.name, ...configuration.provider },
                })),
            });
            return;
        }
        if (id !== undefined && method === "PUT") {
            await context.engine.putGeoIpDatabaseConfiguration(id, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (id !== undefined && method === "DELETE") {
            await context.engine.deleteGeoIpDatabaseConfigurations(id);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if (first === "_logstash" && second === "pipeline") {
        if (parts.length === 2 && method === "GET") {
            sendJson(response, 200, context.engine.getLogstashPipelines());
            return;
        }
        if (parts.length === 3 && method === "GET") {
            sendJson(response, 200, context.engine.getLogstashPipelines(third));
            return;
        }
        if (third && parts.length === 3 && method === "PUT") {
            await context.engine.putLogstashPipeline(third, await readJson(request, context.maxRequestBytes));
            sendJson(response, 200, {});
            return;
        }
        if (third && parts.length === 3 && method === "DELETE") {
            await context.engine.deleteLogstashPipeline(third);
            sendJson(response, 200, {});
            return;
        }
    }
    if (first === "_text_structure" && second === "test_grok_pattern" && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.grok_pattern !== "string" || !Array.isArray(body.text) || !body.text.every((line) => typeof line === "string")) {
            throw badRequest("request body must contain [grok_pattern] and a [text] array of strings");
        }
        const pattern = body.grok_pattern;
        const matches = body.text.map((line) => {
            const result = matchGrokPattern(pattern, line);
            return result ? { matched: true, fields: result.fields } : { matched: false };
        });
        sendJson(response, 200, { matches });
        return;
    }
    if (first === "_text_structure" && second === "find_field_structure" && parts.length === 2 && method === "GET") {
        const index = url.searchParams.get("index");
        const field = url.searchParams.get("field");
        if (!index)
            throw badRequest("query parameter [index] is required");
        if (!field)
            throw badRequest("query parameter [field] is required");
        const documentsToSample = textStructureSampleLimit(url, "documents_to_sample", 1_000);
        textStructureDuration(url);
        const result = context.engine.search(index, { query: { match_all: {} }, size: documentsToSample, _source: true });
        const values = result.hits.hits.map((hit) => textStructureSourceValue(hit._source, field));
        sendJson(response, 200, structureFieldValues(values, textStructureOptions(url)));
        return;
    }
    if (first === "_text_structure" && second === "find_message_structure" && parts.length === 2
        && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || !Array.isArray(body.messages))
            throw badRequest("request body must contain a [messages] array");
        textStructureDuration(url);
        sendJson(response, 200, structureMessages(body.messages, textStructureOptions(url)));
        return;
    }
    if (first === "_text_structure" && second === "find_structure" && parts.length === 2 && method === "POST") {
        const bodyBytes = await readBody(request, context.maxRequestBytes);
        if (bodyBytes.length === 0)
            throw badRequest("request body must contain text to analyze");
        const decodedBody = decodeTextStructureBody(bodyBytes, url.searchParams.get("charset") ?? undefined);
        const rawText = decodedBody.text;
        const linesToSample = textStructureSampleLimit(url, "lines_to_sample", 1_000);
        const lineMergeSizeLimit = Number(url.searchParams.get("line_merge_size_limit") ?? 10_000);
        if (!Number.isSafeInteger(lineMergeSizeLimit) || lineMergeSizeLimit < 0) {
            throw badRequest("[line_merge_size_limit] must be a non-negative integer");
        }
        textStructureDuration(url);
        const charset = decodedBody.charset;
        const options = textStructureOptions(url);
        let parsed;
        try {
            parsed = JSON.parse(rawText);
        }
        catch {
            parsed = undefined;
        }
        const result = Array.isArray(parsed)
            ? structureRecords(parsed.slice(0, linesToSample), options, { charset, lineMergeSizeLimit, hasByteOrderMarker: decodedBody.hasByteOrderMarker })
            : typeof parsed === "string"
                ? structureText(parsed, options, { charset, linesToSample, lineMergeSizeLimit, hasByteOrderMarker: decodedBody.hasByteOrderMarker })
                : parsed === undefined || asObject(parsed) !== undefined
                    ? structureText(rawText, options, { charset, linesToSample, lineMergeSizeLimit, hasByteOrderMarker: decodedBody.hasByteOrderMarker })
                    : (() => { throw badRequest("request body must be text or an array of JSON objects"); })();
        sendJson(response, 200, result);
        return;
    }
    if (first === "_ingest" && ((parts.length === 2 && second === "_simulate") || (parts.length === 3 && second !== "pipeline" && third === "_simulate")) && (method === "GET" || method === "POST")) {
        const index = second === "_simulate" ? undefined : second;
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || !Array.isArray(body.docs))
            throw badRequest("request body must contain a [docs] array");
        const docs = body.docs.map((doc, index) => {
            const value = asObject(doc);
            if (!value)
                throw badRequest(`document [${index}] must be an object`);
            return value;
        });
        const objectMap = (name: string) => {
            if (body[name] === undefined)
                return undefined;
            const value = asObject(body[name]);
            if (!value)
                throw badRequest(`[${name}] must be an object`);
            return value;
        };
        const mergeType = url.searchParams.get("merge_type") ?? "index";
        if (mergeType !== "index" && mergeType !== "template")
            throw badRequest("[merge_type] must be [index] or [template]");
        const pipelineSubstitutions = objectMap("pipeline_substitutions");
        const indexTemplateSubstitutions = objectMap("index_template_substitutions");
        const componentTemplateSubstitutions = objectMap("component_template_substitutions");
        const mappingAdditionValue = body.mapping_addition;
        const mappingAddition = mappingAdditionValue === undefined ? undefined : asObject(mappingAdditionValue);
        if (mappingAdditionValue !== undefined && !mappingAddition)
            throw badRequest("[mapping_addition] must be an object");
        const docsResult = context.engine.simulateIngest(docs, {
            ...(index === undefined ? {} : { index }),
            ...(url.searchParams.get("pipeline") === null ? {} : { pipeline: url.searchParams.get("pipeline")! }),
            ...(pipelineSubstitutions ? { pipelineSubstitutions: pipelineSubstitutions as Record<string, import("../core/types.js").IngestPipelineDefinition> } : {}),
            ...(indexTemplateSubstitutions ? { indexTemplateSubstitutions: indexTemplateSubstitutions as Record<string, import("../core/types.js").IndexTemplateDefinition> } : {}),
            ...(componentTemplateSubstitutions ? { componentTemplateSubstitutions: componentTemplateSubstitutions as Record<string, import("../core/types.js").ComponentTemplateDefinition> } : {}),
            ...(mappingAddition ? { mappingAddition } : {}),
            mergeType,
        });
        sendJson(response, 200, { docs: docsResult });
        return;
    }
    if (first === "_ingest" && second === "pipeline") {
        const simulationId = third === "_simulate" ? undefined : fourth === "_simulate" ? third : undefined;
        if ((third === "_simulate" || fourth === "_simulate") && (method === "GET" || method === "POST")) {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const definition = asObject(body.pipeline) as import("../core/types.js").IngestPipelineDefinition | undefined;
            const docs = Array.isArray(body.docs) ? body.docs.map((doc) => asObject(doc) ?? {}) : [];
            sendJson(response, 200, { docs: context.engine.simulateIngestPipeline(simulationId, definition as import("../core/types.js").IngestPipelineDefinition | undefined, docs) });
            return;
        }
        if (method === "GET") {
            sendJson(response, 200, context.engine.getIngestPipelines(third));
            return;
        }
        if (third && (method === "PUT" || method === "POST")) {
            const maxBodyBytes = Math.min(context.maxRequestBytes, context.engine.getIngestPipelineMaxPipelineSizeBytes());
            const pipeline = asObject(await readJson(request, maxBodyBytes)) ?? {};
            await context.engine.putIngestPipeline(third, pipeline as unknown as import("../core/types.js").IngestPipelineDefinition);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (third && method === "DELETE") {
            const pipelines = context.engine.getIngestPipelines(third);
            for (const name of Object.keys(pipelines))
                await context.engine.deleteIngestPipeline(name);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if (first === "_lifecycle" && second === "stats" && parts.length === 2 && method === "GET") {
        sendJson(response, 200, context.engine.getDataStreamLifecycleStats());
        return;
    }
    if (second === "_lifecycle" && third === "explain" && parts.length === 3 && method === "GET") {
        const includeDefaults = queryBooleanParameter(url, "include_defaults", false);
        const now = Date.now();
        const streams = context.engine.getDataStreams();
        const minimumLifecycleEnabled = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.minimum.enabled") !== false;
        const defaultRollover = parseDataStreamRolloverConditions(context.engine.getEffectiveClusterSetting("cluster.lifecycle.default.rollover"));
        const defaultRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.default");
        const maxRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.max");
        const indices: Record<string, unknown> = {};
        for (const metadata of context.engine.listIndices(first)) {
            const stream = streams.find((candidate) => candidate.indices.includes(metadata.name));
            const configuredLifecycle = stream?.lifecycle;
            const streamLifecycleEnabled = configuredLifecycle !== undefined
                ? configuredLifecycle.enabled !== false
                : stream !== undefined && minimumLifecycleEnabled;
            const policy = indexSettingValue(metadata.settings, "index.lifecycle.name");
            const rawPreferIlm = indexSettingValue(metadata.settings, "index.lifecycle.prefer_ilm");
            const preferIlm = rawPreferIlm !== false && rawPreferIlm !== "false";
            const managedByIlm = typeof policy === "string" && policy.length > 0 && (!streamLifecycleEnabled || preferIlm);
            const managedByLifecycle = streamLifecycleEnabled && !managedByIlm;
            let lifecycle = configuredLifecycle
                ? dataStreamLifecycleResponse(configuredLifecycle, defaultRetention, maxRetention, stream?.name.startsWith(".") ?? false)
                : streamLifecycleEnabled ? { enabled: true } : undefined;
            if (lifecycle && managedByLifecycle && includeDefaults) {
                lifecycle.rollover = dataStreamRolloverConditionsForExplain(defaultRollover);
            }
            const lifecycleError = context.engine.getDataStreamLifecycleError(metadata.name);
            if (lifecycleError && managedByLifecycle) {
                lifecycle ??= { enabled: true };
                lifecycle.error = lifecycleError;
            }
            const result: Record<string, unknown> = {
                index: metadata.name,
                managed_by_lifecycle: managedByLifecycle,
            };
            if (managedByIlm) {
                result.managed_by = "Index Lifecycle Management";
                result.ilm_policy = policy;
                result.prefer_ilm = preferIlm;
            }
            else if (managedByLifecycle) {
                result.managed_by = "Data stream lifecycle";
                if (typeof policy === "string" && policy.length > 0)
                    result.ilm_policy = policy;
                result.prefer_ilm = preferIlm;
            }
            if (managedByLifecycle) {
                const creationDate = Date.parse(metadata.createdAt) || now;
                result.index_creation_date_millis = creationDate;
                result.time_since_index_creation = formatIlmDuration(now - creationDate);
                if (stream) {
                    const position = stream.indices.indexOf(metadata.name);
                    if (position >= 0 && position < stream.indices.length - 1) {
                        const origination = indexSettingValue(metadata.settings, "index.lifecycle.origination_date");
                        const parsedOrigination = typeof origination === "number"
                            ? origination
                            : typeof origination === "string" && /^\d+$/.test(origination) ? Number(origination) : Number.NaN;
                        const nextIndex = context.engine.getIndex(stream.indices[position + 1]!);
                        const generationDate = Number.isFinite(parsedOrigination)
                            ? parsedOrigination
                            : nextIndex ? Date.parse(nextIndex.createdAt) : Number.NaN;
                        if (Number.isFinite(generationDate)) {
                            result.rollover_date_millis = generationDate;
                            result.time_since_rollover = formatIlmDuration(now - generationDate);
                        }
                    }
                }
            }
            else {
                result.unmanaged_reason = !stream
                    ? "index is not part of a data stream"
                    : managedByIlm
                        ? "index is managed by index lifecycle management"
                        : configuredLifecycle?.enabled === false
                            ? "data stream lifecycle is disabled"
                            : "data stream lifecycle is not enabled";
            }
            if (lifecycle)
                result.lifecycle = lifecycle;
            indices[metadata.name] = result;
        }
        sendJson(response, 200, { indices });
        return;
    }
    if (first === "_data_stream") {
        if (second === "_promote" && third && parts.length === 3 && method === "POST") {
            await context.engine.promoteDataStream(third);
            sendJson(response, 200, {});
            return;
        }
        if (second === "_migrate" && third && parts.length === 3 && method === "POST") {
            await context.engine.migrateIndexAliasToDataStream(third);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (second === "_modify" && method === "POST") {
            const actions = parseDataStreamModifyActions(await readJson(request, context.maxRequestBytes));
            await context.engine.modifyDataStreams(actions);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if ((second === "_stats" || third === "_stats") && method === "GET") {
            const pattern = second === "_stats" ? url.searchParams.get("name") ?? undefined : second;
            const streams = context.engine.getDataStreams(pattern);
            const stats = context.engine.dataStreamStats(pattern);
            const backingIndices = stats.reduce((sum, item) => sum + item.backingIndices, 0);
            const shardCount = context.engine.shardCount(pattern);
            const storeSizeBytes = stats.reduce((sum, item) => sum + item.storeSizeBytes, 0);
            sendJson(response, 200, {
                _shards: { total: shardCount, successful: shardCount, failed: 0 },
                backing_indices: backingIndices,
                data_stream_count: streams.length,
                data_streams: stats.map((item) => ({
                    data_stream: item.dataStream,
                    backing_indices: item.backingIndices,
                    maximum_timestamp: item.maximumTimestamp,
                    store_size_bytes: item.storeSizeBytes,
                })),
                total_store_size_bytes: storeSizeBytes,
            });
            return;
        }
        if (second && third === "_mappings" && (method === "GET" || method === "PUT")) {
            if (method === "GET") {
                const streams = context.engine.getDataStreams(second);
                sendJson(response, 200, {
                    data_streams: streams.map((stream) => ({
                        name: stream.name,
                        mappings: stream.mappingsOverride ?? {},
                        effective_mappings: context.engine.simulateIndexTemplate(stream.name, undefined, {
                            mappings: stream.mappingsOverride ?? {},
                        }).mappings ?? {},
                    })),
                });
            }
            else {
                const mapping = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
                const dryRun = url.searchParams.get("dry_run") === "true";
                const streams = await context.engine.updateDataStreamConfiguration(second, { mappings: mapping }, dryRun);
                sendJson(response, 200, {
                    data_streams: streams.map((stream) => ({
                        name: stream.name,
                        applied_to_data_stream: true,
                        mappings: stream.mappingsOverride ?? {},
                        effective_mappings: context.engine.simulateIndexTemplate(stream.name, undefined, {
                            mappings: stream.mappingsOverride ?? {},
                        }).mappings ?? {},
                    })),
                });
            }
            return;
        }
        if (second && third === "_settings" && (method === "GET" || method === "PUT")) {
            if (method === "GET") {
                const streams = context.engine.getDataStreams(second);
                sendJson(response, 200, {
                    data_streams: streams.map((stream) => {
                        const effective = context.engine.simulateIndexTemplate(stream.name, undefined, {
                            settings: stream.settingsOverride ?? {},
                        }).settings ?? {};
                        return {
                            name: stream.name,
                            settings: settingsView(stream.settingsOverride ?? {}),
                            effective_settings: settingsView(effective),
                        };
                    }),
                });
            }
            else {
                const settings = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
                const dryRun = url.searchParams.get("dry_run") === "true";
                const streams = await context.engine.updateDataStreamConfiguration(second, { settings }, dryRun);
                sendJson(response, 200, {
                    data_streams: streams.map((stream) => ({
                        name: stream.name,
                        applied_to_data_stream: true,
                        settings: settingsView(stream.settingsOverride ?? {}),
                        effective_settings: settingsView(context.engine.simulateIndexTemplate(stream.name, undefined, {
                            settings: stream.settingsOverride ?? {},
                        }).settings ?? {}),
                        index_settings_results: {
                            applied_to_data_stream_only: Object.keys(settings),
                            applied_to_data_stream_and_backing_indices: [],
                        },
                    })),
                });
            }
            return;
        }
        if (second && third === "_options") {
            if (method === "GET") {
                sendJson(response, 200, {
                    data_streams: context.engine.getDataStreams(second).map((stream) => ({ name: stream.name, options: stream.options ?? {} })),
                });
            }
            else if (method === "PUT") {
                const options = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
                await context.engine.updateDataStreamConfiguration(second, { options });
                sendJson(response, 200, { acknowledged: true });
            }
            else if (method === "DELETE") {
                await context.engine.updateDataStreamConfiguration(second, { options: null });
                sendJson(response, 200, { acknowledged: true });
            }
            else
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            return;
        }
        if (second && third === "_lifecycle") {
            if (method === "GET") {
                const includeDefaults = queryBooleanParameter(url, "include_defaults", false);
                const minimumLifecycleEnabled = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.minimum.enabled") !== false;
                const defaultRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.default");
                const maxRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.max");
                const rolloverDefaults = includeDefaults
                    ? parseDataStreamRolloverConditions(context.engine.getEffectiveClusterSetting("cluster.lifecycle.default.rollover"))
                    : undefined;
                sendJson(response, 200, {
                    data_streams: context.engine.getDataStreams(second).map((stream) => {
                        const lifecycle = dataStreamLifecycleResponse(stream.lifecycle, defaultRetention, maxRetention, stream.name.startsWith("."));
                        if (stream.lifecycle === undefined)
                            lifecycle.enabled = minimumLifecycleEnabled;
                        if (rolloverDefaults && lifecycle.enabled !== false) {
                            lifecycle.rollover = dataStreamRolloverConditionsForExplain(rolloverDefaults);
                        }
                        return { name: stream.name, lifecycle };
                    }),
                    global_retention: globalRetentionResponse(defaultRetention, maxRetention),
                });
            }
            else if (method === "PUT") {
                const lifecycle = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
                await context.engine.updateDataStreamConfiguration(second, { lifecycle });
                sendJson(response, 200, { acknowledged: true });
            }
            else if (method === "DELETE") {
                await context.engine.updateDataStreamConfiguration(second, { lifecycle: null });
                sendJson(response, 200, { acknowledged: true });
            }
            else
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            return;
        }
        if (method === "GET") {
            const streams = context.engine.getDataStreams(second);
            sendJson(response, 200, {
                data_streams: streams.map((stream) => {
                    const backing = stream.indices.map((index) => context.engine.getIndex(index));
                    const latest = backing.at(-1)!;
                    const streamOptions = asObject(stream.options);
                    const failureStoreOptions = asObject(streamOptions?.failure_store);
                    const failureStoreLifecycle = asObject(failureStoreOptions?.lifecycle);
                    const failureStoreLifecycleEnabled = failureStoreLifecycle?.enabled !== false;
                    const minimumLifecycleEnabled = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.minimum.enabled") !== false;
                    const streamLifecycleEnabled = stream.lifecycle !== undefined
                        ? stream.lifecycle.enabled !== false
                        : minimumLifecycleEnabled;
                    const nextDefinition = context.engine.simulateIndexTemplate(stream.name, undefined, {
                        settings: stream.settingsOverride ?? {},
                        mappings: stream.mappingsOverride ?? {},
                    });
                    const nextPolicy = indexSettingValue(nextDefinition.settings ?? {}, "index.lifecycle.name");
                    const nextPreferIlmSetting = indexSettingValue(nextDefinition.settings ?? {}, "index.lifecycle.prefer_ilm");
                    const nextPreferIlm = nextPreferIlmSetting !== false && nextPreferIlmSetting !== "false";
                    const nextManagedBy = typeof nextPolicy === "string" && nextPolicy.length > 0 && (!streamLifecycleEnabled || nextPreferIlm)
                        ? "Index Lifecycle Management"
                        : streamLifecycleEnabled ? "Data stream lifecycle" : "Unmanaged";
                    return {
                        name: stream.name,
                        timestamp_field: { name: stream.timestampField },
                        indices: backing.map((metadata) => {
                            const policy = indexSettingValue(metadata.settings, "index.lifecycle.name");
                            const preferIlmSetting = indexSettingValue(metadata.settings, "index.lifecycle.prefer_ilm");
                            const preferIlm = preferIlmSetting !== false && preferIlmSetting !== "false";
                            const managedBy = typeof policy === "string" && policy.length > 0 && (!streamLifecycleEnabled || preferIlm)
                                ? "Index Lifecycle Management"
                                : streamLifecycleEnabled && (!policy || !preferIlm) ? "Data stream lifecycle" : "Unmanaged";
                            return {
                                index_name: metadata.name,
                                index_uuid: metadata.uuid ?? metadata.createdAt,
                                ...(typeof policy === "string" && policy.length > 0 ? { ilm_policy: policy } : {}),
                                managed_by: managedBy,
                                prefer_ilm: preferIlm,
                            };
                        }),
                        generation: stream.generation,
                        status: context.engine.health(stream.indices.join(","), context.cluster.dataNodeCount).status.toUpperCase(),
                        next_generation_managed_by: nextManagedBy,
                        prefer_ilm: nextPreferIlm,
                        settings: { index: latest.settings },
                        mappings: latest.mappings,
                        template: stream.templateName,
                        hidden: stream.hidden,
                        allow_custom_routing: stream.allowCustomRouting,
                        replicated: stream.replicated === true,
                        rollover_on_write: false,
                        failure_store: {
                            enabled: context.engine.dataStreamFailureStoreEnabled(stream.name),
                            rollover_on_write: false,
                            lifecycle: failureStoreLifecycleResponse(failureStoreLifecycle, context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.failures_default"), context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.max")),
                            indices: (stream.failureStore?.indices ?? []).map((indexName) => {
                                const metadata = context.engine.getIndex(indexName);
                                return {
                                    index_name: metadata.name,
                                    index_uuid: metadata.uuid ?? metadata.createdAt,
                                    managed_by: failureStoreLifecycleEnabled ? "Data stream lifecycle" : "Unmanaged",
                                };
                            }),
                        },
                    };
                }),
            });
            return;
        }
        if (second && method === "PUT") {
            await context.engine.createDataStream(second);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (second && method === "DELETE") {
            const streams = context.engine.getDataStreams(second);
            for (const stream of streams)
                await context.engine.deleteDataStream(stream.name);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if (first && second === "_rollover" && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const dryRun = url.searchParams.get("dry_run") === "true";
        const conditions = asObject(body.conditions) ?? {};
        const failureStore = first.endsWith("::failures");
        const target = failureStore ? first.slice(0, -"::failures".length) : first;
        const result = failureStore
            ? await context.engine.rolloverDataStreamFailureStore(target, third, dryRun, conditions)
            : context.engine.isDataStream(target)
                ? await context.engine.rolloverDataStream(target, third, dryRun, conditions)
                : await context.engine.rolloverAlias(target, third, dryRun, conditions);
        sendJson(response, 200, {
            acknowledged: true,
            shards_acknowledged: true,
            old_index: result.oldIndex,
            new_index: result.newIndex,
            rolled_over: result.rolledOver,
            dry_run: dryRun,
            conditions: result.conditions,
        });
        return;
    }
    if (first && second === "_downsample" && third && parts.length === 3 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const configuration = normalizeDownsampleConfiguration(body);
        await context.engine.downsampleDataStreamIndex(first, third, configuration);
        sendJson(response, 200, {});
        return;
    }
    if (first === "_sql" && second === "async" && third === "status" && fourth && parts.length === 4 && method === "GET") {
        await pruneSqlAsyncSearches(context);
        const search = context.sqlAsyncSearches.get(fourth);
        if (!search)
            throw notFound("resource_not_found_exception", `SQL async search [${fourth}] not found`);
        assertSqlSearchAccess(context, principal, search.ownerUsername);
        sendJson(response, 200, sqlAsyncStatus(search));
        return;
    }
    if (first === "_sql" && second === "async" && third === "delete" && fourth && parts.length === 4 && method === "DELETE") {
        await pruneSqlAsyncSearches(context);
        const search = context.sqlAsyncSearches.get(fourth);
        if (search) {
            assertSqlSearchAccess(context, principal, search.ownerUsername, true);
            if (search.isRunning) {
                search.isStopped = true;
                search.isRunning = false;
                search.isPartial = false;
                search.completionTime = Date.now();
                search.expiresAt = search.completionTime + search.keepAlive;
                search.complete();
            }
            if (search.cursor) {
                const cursor = context.sqlCursors.get(search.cursor);
                context.sqlCursors.delete(search.cursor);
                await clearSqlCursor(context, search.cursor, cursor);
            }
        }
        sendJson(response, 200, { acknowledged: context.sqlAsyncSearches.delete(fourth) });
        return;
    }
    if (first === "_sql" && second === "async" && third && parts.length === 3 && method === "GET") {
        await pruneSqlAsyncSearches(context);
        const search = context.sqlAsyncSearches.get(third);
        if (!search)
            throw notFound("resource_not_found_exception", `SQL async search [${third}] not found`);
        assertSqlSearchAccess(context, principal, search.ownerUsername);
        if (url.searchParams.has("keep_alive")) {
            search.keepAlive = sqlDurationMilliseconds(url.searchParams.get("keep_alive"), 5 * 24 * 60 * 60 * 1_000);
            search.expiresAt = Date.now() + search.keepAlive;
        }
        const waitMilliseconds = url.searchParams.has("wait_for_completion_timeout")
            ? sqlDurationMilliseconds(url.searchParams.get("wait_for_completion_timeout"), 0)
            : Number.MAX_SAFE_INTEGER;
        await waitForSqlAsyncSearch(search, waitMilliseconds);
        if (search.error) {
            sendJson(response, search.errorStatusCode ?? 500, {
                error: search.error,
                status: search.errorStatusCode ?? 500,
            });
            return;
        }
        const format = sqlResponseFormat(request, url, {});
        sendSqlResult(response, search.columns, search.rows, format, search.columnar, search.cursor, true, {
            id: search.id,
            isRunning: search.isRunning,
            isPartial: search.isPartial,
        });
        return;
    }
    if (first === "_sql" && second === "translate" && parts.length === 2 && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const query = body.query ?? url.searchParams.get("query");
        if (typeof query !== "string" || query.length === 0)
            throw badRequest("SQL translate request requires a [query]");
        const fetchSize = body.fetch_size === undefined ? 1_000 : Number(body.fetch_size);
        if (!Number.isSafeInteger(fetchSize) || fetchSize < 1 || fetchSize > 10_000) {
            throw badRequest("SQL [fetch_size] must be an integer between 1 and 10000");
        }
        const { request: searchBody } = sqlColumnsAndRequest(context.engine, body, query, fetchSize);
        delete searchBody.runtime_mappings;
        sendJson(response, 200, searchBody);
        return;
    }
    if (first === "_sql" && second === "close" && parts.length === 2 && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        if (typeof body.cursor !== "string" || body.cursor.length === 0)
            throw badRequest("SQL close request requires a [cursor]");
        const cursor = context.sqlCursors.get(body.cursor);
        if (cursor)
            assertSqlSearchAccess(context, principal, cursor.ownerUsername);
        context.sqlCursors.delete(body.cursor);
        await clearSqlCursor(context, body.cursor, cursor);
        sendJson(response, 200, { succeeded: cursor !== undefined });
        return;
    }
    if (first === "_sql" && parts.length === 1 && (method === "GET" || method === "POST")) {
        await handleSqlQuery(context, request, response, url, principal);
        return;
    }
    if (first === "_index_template" && second?.startsWith("_simulate")) {
        if (method !== "POST")
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const templateBody = asObject(body.template) ?? {};
        const patterns = Array.isArray(templateBody.index_patterns) ? templateBody.index_patterns : [];
        const indexName = second === "_simulate_index" ? String(third ?? "") : String(patterns[0] ?? "simulate-index");
        const templateName = second === "_simulate" && third ? third : undefined;
        const definition = context.engine.simulateIndexTemplate(indexName, templateName, asObject(templateBody));
        sendJson(response, 200, { template: definition });
        return;
    }
    if (first === "_index_template") {
        if (method === "GET") {
            sendJson(response, 200, { index_templates: context.engine.getIndexTemplates(second) });
            return;
        }
        if (second && method === "HEAD") {
            try {
                context.engine.getIndexTemplates(second);
                response.statusCode = 200;
            }
            catch (error) {
                response.statusCode = error instanceof ApiError ? error.statusCode : 500;
            }
            response.setHeader("x-elastic-product", "Elasticsearch");
            response.end();
            return;
        }
        if (second && (method === "PUT" || method === "POST")) {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            await context.engine.putIndexTemplate(second, body as unknown as import("../core/types.js").IndexTemplateDefinition);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (second && method === "DELETE") {
            await context.engine.deleteIndexTemplate(second);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if (first === "_template") {
        if (method === "GET") {
            const templates = context.engine.getLegacyIndexTemplates(second);
            sendJson(response, 200, Object.fromEntries(templates.map(({ name, template }) => [name, template])));
            return;
        }
        if (second && method === "HEAD") {
            try {
                const templates = context.engine.getLegacyIndexTemplates(second);
                response.statusCode = templates.length ? 200 : 404;
            }
            catch (error) {
                response.statusCode = error instanceof ApiError ? error.statusCode : 500;
            }
            response.setHeader("x-elastic-product", "Elasticsearch");
            response.end();
            return;
        }
        if (second && (method === "PUT" || method === "POST")) {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body)
                throw badRequest("legacy index template body must be an object");
            const rawOrder = url.searchParams.get("order");
            const order = rawOrder === null ? undefined : Number(rawOrder);
            await context.engine.putLegacyIndexTemplate(second, body as unknown as import("../core/types.js").LegacyIndexTemplateDefinition, {
                create: booleanParameter(url, "create", false),
                ...(order === undefined ? {} : { order }),
            });
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (second && method === "DELETE") {
            await context.engine.deleteLegacyIndexTemplate(second);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if (first === "_component_template") {
        if (method === "GET") {
            sendJson(response, 200, { component_templates: context.engine.getComponentTemplates(second) });
            return;
        }
        if (second && method === "HEAD") {
            try {
                context.engine.getComponentTemplates(second);
                response.statusCode = 200;
            }
            catch (error) {
                response.statusCode = error instanceof ApiError ? error.statusCode : 500;
            }
            response.setHeader("x-elastic-product", "Elasticsearch");
            response.end();
            return;
        }
        if (second && (method === "PUT" || method === "POST")) {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            await context.engine.putComponentTemplate(second, body as unknown as import("../core/types.js").ComponentTemplateDefinition);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        if (second && method === "DELETE") {
            await context.engine.deleteComponentTemplate(second);
            sendJson(response, 200, { acknowledged: true });
            return;
        }
    }
    if ((first === "_mget" || second === "_mget") && (method === "GET" || method === "POST")) {
        await handleMultiGet(context, request, response, first === "_mget" ? undefined : first, url);
        return;
    }
    if (((first === "_search_shards" && parts.length === 1)
        || (first && !first.startsWith("_") && second === "_search_shards" && parts.length === 2))
        && (method === "GET" || method === "POST")) {
        sendJson(response, 200, searchShardsResponse(context.engine, context.cluster, first === "_search_shards" ? undefined : first, url.searchParams.get("routing") ?? undefined));
        return;
    }
    if (((first === "_msearch" && second === "template" && parts.length === 2)
        || (first && !first.startsWith("_") && second === "_msearch" && third === "template" && parts.length === 3))
        && (method === "GET" || method === "POST")) {
        await handleMultiSearchTemplate(context, request, response, first === "_msearch" ? undefined : first, url);
        return;
    }
    if (((first === "_msearch" && parts.length === 1) || (first && !first.startsWith("_") && second === "_msearch" && parts.length === 2))
        && (method === "GET" || method === "POST")) {
        await handleMultiSearch(context, request, response, first === "_msearch" ? undefined : first, url);
        return;
    }
    if (((first === "_rank_eval" && parts.length === 1)
        || (first && !first.startsWith("_") && second === "_rank_eval" && parts.length === 2))
        && (method === "GET" || method === "POST")) {
        await handleRankEvaluation(context, request, response, first === "_rank_eval" ? undefined : first, url, principal);
        return;
    }
    if (((first === "_mtermvectors" && parts.length === 1)
        || (first && !first.startsWith("_") && second === "_mtermvectors" && parts.length === 2))
        && (method === "GET" || method === "POST")) {
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? {}
            : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const defaultIndex = first === "_mtermvectors" ? undefined : first;
        const sharedOptions = parseTermVectorOptions(body, url);
        const rawDocs = Array.isArray(body.docs)
            ? body.docs
            : (Array.isArray(body.ids) ? body.ids : url.searchParams.get("ids")?.split(",") ?? []).map((id) => ({ _id: id }));
        const docs = [];
        for (const rawDoc of rawDocs) {
            const item = asObject(rawDoc) ?? {};
            const indexName = String(item._index ?? defaultIndex ?? body.index ?? url.searchParams.get("index") ?? "");
            const rawId = item._id ?? item.id;
            const id = rawId === undefined ? undefined : String(rawId);
            try {
                if (!indexName)
                    throw badRequest("multi-term-vectors document requires an index");
                const options = parseTermVectorOptions({ ...body, ...item }, url);
                const artificialDocument = asObject(item.doc);
                docs.push(context.engine.getTermVectors(indexName, id, artificialDocument, { ...sharedOptions, ...options }));
            }
            catch (error) {
                const failure = bulkError(error);
                docs.push({
                    _index: indexName || undefined,
                    ...(id === undefined ? {} : { _id: id }),
                    error: { type: failure.type, reason: failure.reason },
                });
            }
        }
        sendJson(response, 200, { docs });
        return;
    }
    if (first && second === "_termvectors" && (method === "GET" || method === "POST") && parts.length <= 3) {
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? {}
            : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const id = third ?? (body._id === undefined && body.id === undefined ? undefined : String(body._id ?? body.id));
        const artificialDocument = asObject(body.doc);
        sendJson(response, 200, context.engine.getTermVectors(first, id, artificialDocument, parseTermVectorOptions(body, url)));
        return;
    }
    if ((first === "_delete_by_query" || first === "_update_by_query")
        && second && third === "_rethrottle" && parts.length === 3 && method === "POST") {
        if (!url.searchParams.has("requests_per_second")) {
            throw badRequest("required parameter [requests_per_second] is missing");
        }
        const requestsPerSecond = reindexRequestsPerSecond(url);
        const groupBy = url.searchParams.get("group_by") ?? "nodes";
        if (groupBy !== "nodes" && groupBy !== "parents" && groupBy !== "none") {
            throw badRequest("[group_by] must be [nodes], [parents], or [none]");
        }
        const task = [...context.byQueryTasks.values()].find((candidate) => candidate.taskId === second);
        if (!task?.running || (first === "_delete_by_query" ? "delete" : "update") !== task.operation) {
            throw notFound("task_not_found_exception", `by-query task [${second}] was not found or has completed`);
        }
        rethrottleByQueryTask(task, requestsPerSecond);
        sendJson(response, 200, byQueryRethrottleResponse(context, task, groupBy));
        return;
    }
    if ((first === "_delete_by_query" || first === "_update_by_query" || second === "_delete_by_query" || second === "_update_by_query")
        && method === "POST" && parts.length <= 2) {
        const operation = first === "_delete_by_query" || second === "_delete_by_query" ? "delete" : "update";
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        queryBooleanParameter(url, "refresh", false);
        const pipeline = url.searchParams.get("pipeline") ?? undefined;
        if (operation === "delete" && pipeline !== undefined) {
            throw badRequest("[pipeline] is only supported by update-by-query");
        }
        const indexPattern = first === "_delete_by_query" || first === "_update_by_query"
            ? String(body.index ?? "*")
            : first;
        const manualSlice = manualByQuerySlice(body.slice);
        if (manualSlice && url.searchParams.has("slices")) {
            throw badRequest("[slice] cannot be combined with [slices]");
        }
        const slices = manualSlice ? 1 : byQuerySliceCount(context, indexPattern, url);
        const partial = asObject(body.doc) ?? {};
        attachJsonNumberTokens(partial, jsonNumberTokensAtPath(jsonNumberTokensFor(body), "doc"));
        if (operation === "update" && body.script !== undefined && body.doc !== undefined) {
            throw badRequest("update-by-query cannot specify both [script] and [doc]");
        }
        const script = operation === "update" && body.script !== undefined
            ? resolvePainlessUpdateScript(context.engine, body.script)
            : undefined;
        const conflicts = url.searchParams.get("conflicts") ?? "abort";
        if (conflicts !== "abort" && conflicts !== "proceed")
            throw badRequest("[conflicts] must be [abort] or [proceed]");
        const requestsPerSecond = reindexRequestsPerSecond(url);
        const scrollSizeValue = url.searchParams.get("scroll_size");
        const scrollSize = scrollSizeValue === null ? 1_000 : Number(scrollSizeValue);
        if (!Number.isSafeInteger(scrollSize) || scrollSize < 1)
            throw badRequest("[scroll_size] must be a positive integer");
        const maxDocsValue = url.searchParams.has("max_docs") ? url.searchParams.get("max_docs") : body.max_docs;
        const maxDocs = maxDocsValue === undefined ? Number.MAX_SAFE_INTEGER : Number(maxDocsValue);
        if (maxDocsValue === null || typeof maxDocsValue === "string" && !maxDocsValue.trim()
            || !Number.isSafeInteger(maxDocs) || maxDocs < 0) {
            throw badRequest("[max_docs] must be a non-negative integer");
        }
        const query = parseSearchRequest(body, url).query ?? { match_all: {} };
        const matchingDocuments = context.engine.documentsMatchingQuery(indexPattern ?? "*", query, url.searchParams.get("routing") ?? undefined);
        const documents = manualSlice
            ? matchingDocuments.filter((document) => byQuerySliceId(document, manualSlice.max, manualSlice.field) === manualSlice.id)
            : matchingDocuments;
        const waitForCompletion = queryBooleanParameter(url, "wait_for_completion", true);
        const task = createByQueryTask(context, {
            operation,
            indexPattern,
            documents,
            partial,
            ...(script === undefined ? {} : { script }),
            ...(pipeline === undefined ? {} : { pipeline }),
            ...(manualSlice === undefined ? {} : { sliceId: manualSlice.id }),
            conflicts,
            maxDocs,
            scrollSize,
            requestsPerSecond,
            retainResult: !waitForCompletion,
        });
        if (slices > 1)
            createByQuerySliceTasks(context, task, slices);
        context.byQueryTasks.set(task.id, task);
        if (!waitForCompletion) {
            void runByQueryTask(context, task);
            sendJson(response, 200, { task: task.taskId });
            return;
        }
        await runByQueryTask(context, task);
        if (task.error)
            throw new ApiError(500, task.error.type, task.error.reason);
        sendJson(response, 200, task.result ?? {});
        return;
    }
    if (first === "_reindex" && method === "GET" && parts.length === 1) {
        pruneReindexTasks(context);
        const now = Date.now();
        const human = queryBooleanParameter(url, "human", false);
        const reindex = [...context.reindexTasks.values()].filter((task) => task.running).map((task) => {
            const elapsed = Math.max(0, now - task.startTime);
            return {
                id: task.taskId,
                ...(queryBooleanParameter(url, "detailed", false) ? { description: task.description } : {}),
                start_time_in_millis: task.startTime,
                ...(human ? { start_time: new Date(task.startTime).toISOString(), running_time: `${elapsed}ms` } : {}),
                running_time_in_nanos: elapsed * 1_000_000,
                cancelled: task.cancelled,
                ...(queryBooleanParameter(url, "detailed", false) ? { status: task.progress } : {}),
            };
        });
        sendJson(response, 200, { reindex, task_failures: [], node_failures: [] });
        return;
    }
    if (first === "_reindex" && second && parts.length === 2 && method === "GET") {
        pruneReindexTasks(context);
        const task = [...context.reindexTasks.values()].find((candidate) => candidate.taskId === second);
        if (!task || task.resultPersisted && !task.running) {
            const storedResult = readPersistedAsyncTaskResult(context, second);
            const responseBody = storedResult
                ? reindexTaskResponseFromStoredResult(second, storedResult, Date.now(), queryBooleanParameter(url, "human", false))
                : undefined;
            if (responseBody !== undefined) {
                sendJson(response, 200, responseBody);
                return;
            }
            if (!task)
                throw notFound("resource_not_found_exception", `Reindex operation [${second}] not found`);
        }
        if (queryBooleanParameter(url, "wait_for_completion", false)) {
            const taskSnapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
            if (taskSnapshot)
                await waitForTasks([taskSnapshot], eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000));
        }
        if (task.resultPersisted && !task.running) {
            const storedResult = readPersistedAsyncTaskResult(context, second);
            const responseBody = storedResult
                ? reindexTaskResponseFromStoredResult(second, storedResult, Date.now(), queryBooleanParameter(url, "human", false))
                : undefined;
            if (responseBody !== undefined) {
                sendJson(response, 200, responseBody);
                return;
            }
            throw notFound("resource_not_found_exception", `Reindex operation [${second}] not found`);
        }
        sendJson(response, 200, reindexTaskResponse(task, Date.now(), queryBooleanParameter(url, "human", false)));
        return;
    }
    if (first === "_reindex" && second && third === "_cancel" && parts.length === 3 && method === "POST") {
        pruneReindexTasks(context);
        const task = [...context.reindexTasks.values()].find((candidate) => candidate.taskId === second);
        if (!task?.running)
            throw notFound("resource_not_found_exception", `reindex task [${second}] either not found or completed`);
        task.cancelled = true;
        signalReindexTaskThrottleWaiters(task);
        if (!queryBooleanParameter(url, "wait_for_completion", true)) {
            sendJson(response, 200, { acknowledged: true });
            return;
        }
        await task.completion;
        sendJson(response, 200, reindexTaskResponse(task, Date.now(), queryBooleanParameter(url, "human", false)));
        return;
    }
    if (first === "_reindex" && second && third === "_rethrottle" && parts.length === 3 && method === "POST") {
        pruneReindexTasks(context);
        if (!url.searchParams.has("requests_per_second")) {
            throw badRequest("required parameter [requests_per_second] is missing");
        }
        const requestsPerSecond = reindexRequestsPerSecond(url);
        const groupBy = url.searchParams.get("group_by") ?? "nodes";
        if (groupBy !== "nodes" && groupBy !== "parents" && groupBy !== "none") {
            throw badRequest("[group_by] must be [nodes], [parents], or [none]");
        }
        const task = [...context.reindexTasks.values()].find((candidate) => candidate.taskId === second);
        if (!task?.running)
            throw notFound("task_not_found_exception", `reindex task [${second}] was not found or has completed`);
        task.progress.requests_per_second = requestsPerSecond;
        signalReindexTaskThrottleWaiters(task);
        sendJson(response, 200, reindexRethrottleResponse(context, task, groupBy));
        return;
    }
    if (first === "_reindex" && method === "POST" && parts.length === 1) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const requestsPerSecond = reindexRequestsPerSecond(url);
        const { source, destination, conflicts, routing, versionType, maxDocs } = parseReindexRequest(body, url);
        const sourceIndex = Array.isArray(source.index) ? source.index.map(String).join(",") : String(source.index ?? "");
        const destinationIndex = String(destination.index ?? "");
        if (!sourceIndex || !destinationIndex)
            throw badRequest("reindex requires source.index and dest.index");
        const opType = destination.op_type === "create" ? "create" : "index";
        const script = body.script === undefined ? undefined : resolvePainlessUpdateScript(context.engine, body.script);
        if (script)
            validatePainlessScript(script.source);
        const waitForCompletion = queryBooleanParameter(url, "wait_for_completion", true);
        const sourceSelector = source._source === undefined
            ? undefined
            : normalizeDocumentSourceSelector(source._source);
        const slice = manualByQuerySlice(source.slice);
        const matching = context.engine.documentsMatchingQuery(sourceIndex, withExactQueryIntegers(source.query) ?? { match_all: {} }, undefined, sourceSelector);
        const documents = (slice ? matching.filter((document) => byQuerySliceId(document, slice.max, slice.field) === slice.id) : matching).slice(0, maxDocs);
        if (documents.length > 0 && !context.engine.documentWriteShard(destinationIndex, documents[0]!._id, documents[0]!._routing) && !context.engine.isDataStream(destinationIndex)) {
            await context.engine.createIndex(destinationIndex);
        }
        const task = createReindexTask(context, {
            sourceIndex,
            destinationIndex,
            documents,
            opType,
            versionType,
            routing,
            conflicts,
            pipeline: destination.pipeline === undefined ? undefined : String(destination.pipeline),
            script,
            requestsPerSecond,
            retainResult: !waitForCompletion,
        });
        context.reindexTasks.set(task.id, task);
        if (!waitForCompletion) {
            void runReindexTask(context, task);
            sendJson(response, 200, { task: task.taskId });
            return;
        }
        await runReindexTask(context, task);
        if (task.error)
            throw new ApiError(task.errorStatus ?? 500, task.error.type, task.error.reason);
        sendJson(response, 200, task.result ?? {});
        return;
    }
    if (first && second === "_explain" && third && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const query = { bool: { must: [parseSearchRequest(body, url).query ?? { match_all: {} }], filter: [{ ids: { values: [third] } }] } };
        const routing = url.searchParams.get("routing") ?? undefined;
        const document = context.engine.getDocument(first, third, routing);
        const result = context.engine.search(first, { query, size: 10_000, ...(routing === undefined ? {} : { routing }) });
        const hit = result.hits.hits.find((candidate) => candidate._id === third && candidate._index === document._index);
        sendJson(response, 200, {
            _index: document._index,
            _id: document._id,
            matched: hit !== undefined,
            explanation: {
                value: hit?._score ?? 0,
                description: hit ? "document matched the query" : "document did not match the query",
                details: [],
            },
        });
        return;
    }
    if ((first === "_field_caps" || second === "_field_caps") && (method === "GET" || method === "POST")) {
        const indexPattern = first === "_field_caps" ? undefined : first;
        const body = method === "GET" ? {} : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const rawFields = body.fields ?? (url.searchParams.has("fields") ? url.searchParams.getAll("fields") : ["*"]);
        const requestedFields = typeof rawFields === "string"
            ? rawFields.split(",").map((value) => value.trim()).filter(Boolean)
            : Array.isArray(rawFields) ? rawFields.flatMap((value) => String(value).split(",").map((item) => item.trim()).filter(Boolean))
                : ["*"];
        const requestedTypes = new Set(url.searchParams.getAll("types").flatMap((value) => value.split(",").map((item) => item.trim()).filter(Boolean)));
        const includeUnmapped = queryBooleanParameter(url, "include_unmapped", false);
        const runtimeMappings = asObject(body.runtime_mappings) ?? {};
        const resolved = await resolveIndexResponse(context, indexPattern ?? "*", url);
        const remoteAliases = context.remoteClusters.remoteClusterAliases();
        const remoteIndices = new Map();
        const localIndexNames = [];
        for (const index of resolved.indices) {
            const alias = remoteAliases.find((candidate) => index.name.startsWith(`${candidate}:`));
            if (!alias) {
                localIndexNames.push(index.name);
                continue;
            }
            const names = remoteIndices.get(alias) ?? [];
            names.push(index.name.slice(alias.length + 1));
            remoteIndices.set(alias, names);
        }
        const mappingsByIndex = new Map();
        if (localIndexNames.length > 0) {
            const localMappings = context.engine.getMappings(localIndexNames.join(","));
            for (const [indexName, raw] of Object.entries(localMappings)) {
                const mappings = asObject(asObject(raw)?.mappings);
                if (mappings)
                    mappingsByIndex.set(indexName, mappings);
            }
        }
        const remoteFieldCapabilities = await Promise.all([...remoteIndices].map(async ([alias, names]) => [alias, await context.remoteClusters.readFieldCapabilities(alias, {
                indices: names,
                fields: requestedFields,
                types: requestedTypes.has("unmapped") ? [] : [...requestedTypes],
                filters: url.searchParams.getAll("filters"),
                runtimeFields: runtimeMappings,
                clusterAlias: alias,
            })] as const));
        for (const [alias, response] of remoteFieldCapabilities) {
            for (const index of response.indexResponses) {
                mappingsByIndex.set(`${alias}:${index.indexName}`, {
                    properties: Object.fromEntries(index.fields.map((field) => [field.name, {
                            type: field.type,
                            index: field.searchable,
                            fielddata: field.aggregatable,
                            doc_values: field.aggregatable,
                            metadata_field: field.metadataField,
                            inference: field.inference,
                            time_series_dimension: field.dimension,
                            ...(field.metricType === undefined ? {} : { time_series_metric: field.metricType }),
                            meta: field.meta,
                            ...(field.indexAnalyzer === undefined ? {} : { analyzer: field.indexAnalyzer }),
                        }])),
                });
            }
        }
        const fields: Record<string, unknown> = {};
        const mappedIndicesByField = new Map();
        for (const [indexName, mappings] of mappingsByIndex) {
            const mergedMappings = { ...mappings, runtime: { ...asObject(mappings.runtime), ...runtimeMappings } };
            const entriesByName = new Map(mappingFieldEntries(mergedMappings).map((item) => [item.name, item.mapping]));
            for (const [name, mapping] of entriesByName) {
                if (!requestedFields.some((pattern) => wildcardMatch(pattern, name)))
                    continue;
                const mappedIndices = mappedIndicesByField.get(name) ?? new Set();
                mappedIndicesByField.set(name, mappedIndices);
                const type = String(mapping.type ?? "object");
                if (requestedTypes.size > 0 && !requestedTypes.has(type))
                    continue;
                mappedIndices.add(indexName);
                const field = asObject(fields[name]) ?? {};
                const searchable = mapping.index !== false && type !== "object" && type !== "nested";
                const aggregatable = type !== "object" && type !== "nested"
                    && (type !== "text" || mapping.fielddata === true)
                    && mapping.doc_values !== false;
                const previous = asObject(field[type]) ?? {
                    type,
                    metadata_field: false,
                    searchable: false,
                    aggregatable: false,
                    inference: false,
                    indices: [],
                };
                previous.inference = previous.inference === true || mapping.inference === true || type === "semantic_text";
                previous.metadata_field = previous.metadata_field === true || mapping.metadata_field === true;
                const indices = Array.isArray(previous.indices) ? previous.indices : [];
                previous.indices = indices.includes(indexName) ? indices : [...indices, indexName];
                previous.searchable = previous.searchable === true || searchable;
                previous.aggregatable = previous.aggregatable === true || aggregatable;
                if (!searchable) {
                    const excludedIndices = Array.isArray(previous.non_searchable_indices) ? previous.non_searchable_indices : [];
                    previous.non_searchable_indices = excludedIndices.includes(indexName) ? excludedIndices : [...excludedIndices, indexName];
                }
                if (!aggregatable) {
                    const excludedIndices = Array.isArray(previous.non_aggregatable_indices) ? previous.non_aggregatable_indices : [];
                    previous.non_aggregatable_indices = excludedIndices.includes(indexName) ? excludedIndices : [...excludedIndices, indexName];
                }
                field[type] = previous;
                fields[name] = field;
            }
        }
        if (includeUnmapped) {
            const indexNames = resolved.indices.map((index) => index.name).sort();
            for (const [name, mappedIndices] of mappedIndicesByField) {
                const unmappedIndices = indexNames.filter((indexName) => !mappedIndices.has(indexName));
                if (unmappedIndices.length > 0) {
                    const field = asObject(fields[name]) ?? {};
                    field.unmapped = {
                        type: "unmapped",
                        metadata_field: false,
                        searchable: false,
                        aggregatable: false,
                        indices: unmappedIndices,
                    };
                    fields[name] = field;
                }
            }
        }
        for (const rawField of Object.values(fields)) {
            const field = asObject(rawField) ?? {};
            if (Object.keys(field).length < 2) {
                for (const capabilities of Object.values(field)) {
                    const capability = asObject(capabilities);
                    if (capability) delete capability.indices;
                }
            }
        }
        sendJson(response, 200, { indices: resolved.indices.map((index) => index.name).sort(), fields });
        return;
    }
    if (first && second === "_reload_search_analyzers" && parts.length === 2 && (method === "GET" || method === "POST")) {
        const allowNoIndices = booleanParameter(url, "allow_no_indices", true);
        const ignoreUnavailable = booleanParameter(url, "ignore_unavailable", false);
        const expandWildcardsValue = url.searchParams.get("expand_wildcards") ?? "open";
        const wildcardValues = expandWildcardsValue.split(",").map((value) => value.trim()).filter(Boolean);
        const acceptedWildcards = new Set(["all", "open", "closed", "hidden", "none", "both"]);
        if (wildcardValues.length === 0 || wildcardValues.some((value) => !acceptedWildcards.has(value))
            || (wildcardValues.includes("hidden") && !wildcardValues.some((value) => ["all", "open", "closed", "both"].includes(value)))
            || (wildcardValues.includes("all") && wildcardValues.length > 1)
            || (wildcardValues.includes("none") && wildcardValues.length > 1)) {
            throw badRequest("[expand_wildcards] must contain a supported index state");
        }
        const expandWildcards = wildcardValues.includes("both")
            ? [...new Set([...wildcardValues.filter((value) => value !== "both"), "open", "closed"])].join(",")
            : wildcardValues.join(",");
        const result = await context.engine.reloadSearchAnalyzers(first, eligibleDataNodes(context.engine, context.cluster).map((node) => node.id), { allowNoIndices, ignoreUnavailable, expandWildcards });
        sendJson(response, 200, result);
        return;
    }
    if ((first === "_analyze" || second === "_analyze") && (method === "GET" || method === "POST")) {
        const textParameters = url.searchParams.getAll("text");
        const filterParameters = url.searchParams.getAll("filter");
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? {
                text: textParameters.length > 1 ? textParameters : textParameters[0] ?? "",
                ...(url.searchParams.has("analyzer") ? { analyzer: url.searchParams.get("analyzer") } : {}),
                ...(url.searchParams.has("tokenizer") ? { tokenizer: url.searchParams.get("tokenizer") } : {}),
                ...(url.searchParams.has("field") ? { field: url.searchParams.get("field") } : {}),
                ...(filterParameters.length > 0 ? { filter: filterParameters } : {}),
            }
            : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const metadata = second ? context.engine.listIndices(first)[0] : undefined;
        const field = typeof body.field === "string" ? mappedField(metadata?.mappings, body.field) : undefined;
        const analyzer = String(body.analyzer ?? body.tokenizer ?? field?.search_analyzer ?? field?.analyzer ?? (field?.type === "keyword" ? "keyword" : "standard"));
        const texts = Array.isArray(body.text) ? body.text.map(String) : [String(body.text ?? "")];
        const tokens = texts.flatMap((text) => analyzedTokens(text, analyzer, body.filter, metadata?.settings, context.engine.getSynonymSetDefinitions(metadata?.name)));
        sendJson(response, 200, { tokens });
        return;
    }
    if ((first === "_validate" && second === "query") || (second === "_validate" && third === "query")) {
        if (method !== "GET" && method !== "POST")
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? { query: url.searchParams.has("query") ? JSON.parse(url.searchParams.get("query")!) : { match_all: {} } }
            : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const query = asObject(body.query);
        sendJson(response, 200, { valid: Boolean(query && Object.keys(query).length > 0) });
        return;
    }
    if (method === "GET" && ((first === "_mapping" && second === "field" && third)
        || (second === "_mapping" && third === "field" && fourth))) {
        const indexPattern = first === "_mapping" ? undefined : first;
        const fieldExpression = (first === "_mapping" ? third : fourth);
        const fieldPatterns = fieldExpression!.split(",").map((pattern: string) => pattern.trim()).filter(Boolean);
        if (fieldPatterns.length === 0)
            throw badRequest("at least one field is required");
        const responseBody: Record<string, unknown> = {};
        for (const [indexName, rawIndexMapping] of Object.entries(context.engine.getMappings(indexPattern))) {
            const indexMapping = asObject(asObject(rawIndexMapping)?.mappings) ?? {};
            const definitions = mappingFieldEntries(indexMapping);
            const fields: Record<string, unknown> = {};
            for (const definition of definitions) {
                if (!fieldPatterns.some((pattern) => globMatch(pattern, definition.name)))
                    continue;
                fields[definition.name] = {
                    full_name: definition.name,
                    mapping: { [definition.name]: definition.mapping },
                };
            }
            responseBody[indexName] = { mappings: fields };
        }
        sendJson(response, 200, responseBody);
        return;
    }
    if (first && !first.startsWith("_") && second === "_field_usage_stats" && parts.length === 2 && method === "GET") {
        const indexNames = resolveFieldUsageIndexNames(context, first, url) as string[];
        const result = context.engine.getFieldUsageStats(indexNames, context.cluster.localNode.id, url.searchParams.get("fields") ?? undefined);
        sendJson(response, 200, { _shards: result._shards, ...result.indices });
        return;
    }
    if ((first === "_mapping" || second === "_mapping") && (method === "GET" || method === "PUT" || method === "POST")) {
        const indexPattern = first === "_mapping" ? second : first;
        if (method === "GET")
            sendJson(response, 200, context.engine.getMappings(indexPattern));
        else {
            if (!indexPattern)
                throw badRequest("an index is required to update mappings");
            const mapping = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            await context.engine.putMapping(indexPattern, mapping);
            sendJson(response, 200, { acknowledged: true });
        }
        return;
    }
    if (first && (second === "_open" || second === "_close") && method === "POST") {
        const indices = context.engine.listIndices(first);
        for (const metadata of indices) {
            if (second === "_close")
                await context.engine.closeIndex(metadata.name);
            else
                await context.engine.openIndex(metadata.name);
        }
        sendJson(response, 200, { acknowledged: true, shards_acknowledged: true });
        return;
    }
    if ((first === "_flush" || second === "_flush") && (method === "GET" || method === "POST")) {
        const indexPattern = first === "_flush" ? undefined : first;
        const result = await flushAllocatedShardCopies(context, indexPattern, url.searchParams.get("force") !== "false", url.searchParams.get("allow_no_indices") !== "false", request.headers[LOCAL_SHARD_REQUEST_HEADER] === "1");
        sendJson(response, 200, { _shards: result });
        return;
    }
    if ((first === "_forcemerge" || second === "_forcemerge") && method === "POST") {
        const indexPattern = first === "_forcemerge" ? undefined : first;
        const requestedSegments = url.searchParams.get("max_num_segments");
        const maxNumSegments = requestedSegments === null ? -1 : Number(requestedSegments);
        const onlyExpungeDeletes = queryBooleanParameter(url, "only_expunge_deletes", false);
        if (!Number.isSafeInteger(maxNumSegments) || maxNumSegments < -1 || maxNumSegments === 0) {
            throw badRequest("[max_num_segments] must be [-1] or a positive integer");
        }
        if (onlyExpungeDeletes && maxNumSegments !== -1) {
            throw badRequest("cannot set [only_expunge_deletes] and [max_num_segments] at the same time");
        }
        const result = await context.engine.forceMerge(indexPattern, maxNumSegments, url.searchParams.get("flush") !== "false", url.searchParams.get("allow_no_indices") !== "false", onlyExpungeDeletes);
        sendJson(response, 200, { _shards: result });
        return;
    }
    if ((first === "_cache" && second === "clear") || (second === "_cache" && third === "clear")) {
        if (method !== "POST")
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        sendJson(response, 200, { _shards: { total: 0, successful: 0, failed: 0 }, _nodes: { total: 1, successful: 1, failed: 0 } });
        return;
    }
    if (first && (second === "_stats" || (second === "_stats" && third)) || first === "_stats") {
        if (method !== "GET")
            throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
        const indexPattern = first === "_stats" ? undefined : first;
        const indices = context.engine.indexStats(indexPattern);
        const shards = context.engine.shardCount(indexPattern);
        const statsLevel = url.searchParams.get("level") ?? "indices";
        if (!["cluster", "indices", "shards"].includes(statsLevel))
            throw badRequest("[level] must be [cluster], [indices], or [shards]");
        const indexStats = Object.fromEntries(indices.map(({ metadata, documentCount, storeBytes }) => {
            const retentionLeaseShards = context.engine.getRetentionLeaseStats(metadata.name);
            const checkpoints = context.engine.getGlobalCheckpoints(metadata.name);
            const shardStats = statsLevel === "shards"
                ? Object.fromEntries(retentionLeaseShards.map((shard) => [shard.shardId, [{
                            routing: { state: metadata.state === "closed" ? "CLOSED" : "STARTED", primary: true, node: context.cluster.localNode.id },
                            docs: { count: documentCount, deleted: 0 },
                            store: { size_in_bytes: storeBytes },
                            seq_no: {
                                max_seq_no: checkpoints[shard.shardId] ?? -1,
                                local_checkpoint: checkpoints[shard.shardId] ?? -1,
                                global_checkpoint: checkpoints[shard.shardId] ?? -1,
                            },
                            retention_leases: {
                                primary_term: shard.primaryTerm,
                                version: shard.version,
                                leases: shard.leases.map((lease) => ({
                                    id: lease.id,
                                    retaining_seq_no: lease.retainingSequenceNumber,
                                    timestamp: lease.timestamp,
                                    source: lease.source,
                                })),
                            },
                        }]]))
                : undefined;
            return [metadata.name, {
                    uuid: metadata.uuid ?? metadata.name,
                    primaries: {
                        docs: { count: documentCount, deleted: 0 },
                        store: { size_in_bytes: storeBytes },
                    },
                    total: {
                        docs: { count: documentCount, deleted: 0 },
                        store: { size_in_bytes: storeBytes },
                    },
                    ...(shardStats === undefined ? {} : { shards: shardStats }),
                }];
        }));
        sendJson(response, 200, {
            _shards: { total: shards, successful: shards, failed: 0 },
            _all: { primaries: { docs: { count: indices.reduce((sum, item) => sum + item.documentCount, 0) } }, total: { docs: { count: indices.reduce((sum, item) => sum + item.documentCount, 0) } } },
            indices: indexStats,
        });
        return;
    }
    if (first && second === "_disk_usage" && parts.length === 2 && method === "POST") {
        if (!queryBooleanParameter(url, "run_expensive_tasks", false)) {
            throw badRequest("field disk usage analysis requires [run_expensive_tasks=true]");
        }
        const allowNoIndices = queryBooleanParameter(url, "allow_no_indices", true);
        const ignoreUnavailable = queryBooleanParameter(url, "ignore_unavailable", false);
        const shouldFlush = queryBooleanParameter(url, "flush", true);
        const wildcardOptions = (url.searchParams.get("expand_wildcards") ?? "open").split(",").map((value) => value.trim());
        const allowedWildcardOptions = new Set(["all", "open", "closed", "hidden", "none"]);
        if (wildcardOptions.some((value) => !allowedWildcardOptions.has(value))
            || wildcardOptions.includes("hidden") && !wildcardOptions.some((value) => ["all", "open", "closed"].includes(value))
            || wildcardOptions.includes("none") && wildcardOptions.length > 1) {
            throw badRequest("[expand_wildcards] must contain supported values [all], [open], [closed], [hidden], or [none]");
        }
        const selected = new Map();
        for (const expression of first.split(",").map((value: string) => value.trim()).filter(Boolean)) {
            let matches;
            try {
                matches = context.engine.listIndices(expression);
            }
            catch (error) {
                if (ignoreUnavailable && error instanceof ApiError && error.statusCode === 404)
                    continue;
                throw error;
            }
            const isWildcard = /[*?]/.test(expression) || expression === "_all";
            let includedForExpression = false;
            if (isWildcard && matches.length === 0 && !allowNoIndices) {
                throw notFound("index_not_found_exception", `no indices match [${expression}]`);
            }
            if (wildcardOptions.includes("none") && isWildcard)
                throw badRequest("wildcard expressions are not allowed when [expand_wildcards=none]");
            for (const metadata of matches) {
                const isHidden = metadata.settings["index.hidden"] === true || metadata.settings["index.hidden"] === "true"
                    || asObject(metadata.settings.index)?.hidden === true || asObject(metadata.settings.index)?.hidden === "true";
                if (isWildcard && isHidden && !wildcardOptions.includes("hidden") && !wildcardOptions.includes("all"))
                    continue;
                if (metadata.state === "closed") {
                    if (isWildcard && !wildcardOptions.includes("closed") && !wildcardOptions.includes("all"))
                        continue;
                    if (!ignoreUnavailable)
                        throw new ApiError(400, "index_closed_exception", `index [${metadata.name}] is closed`);
                    continue;
                }
                selected.set(metadata.name, metadata);
                includedForExpression = true;
            }
            if (isWildcard && !includedForExpression && !allowNoIndices) {
                throw notFound("index_not_found_exception", `no indices match [${expression}]`);
            }
        }
        if (selected.size === 0 && !allowNoIndices && !ignoreUnavailable) {
            throw notFound("index_not_found_exception", `no indices match [${first}]`);
        }
        const selectedIndices = [...selected.values()];
        if (shouldFlush && selectedIndices.length > 0) {
            await flushAllocatedShardCopies(context, selectedIndices.map((metadata) => metadata.name).join(","), true, true);
        }
        const result = context.engine.indexDiskUsage(selectedIndices);
        sendJson(response, 200, {
            _shards: { total: result.totalShards, successful: result.totalShards, failed: 0 },
            ...result.indices,
        });
        return;
    }
    if ((first === "_segments" || second === "_segments") && method === "GET") {
        const indexPattern = first === "_segments" ? undefined : first;
        const indexNames = resolveFieldUsageIndexNames(context, indexPattern ?? "*", url);
        const indices = indexNames.length === 0 ? [] : context.engine.listIndices(indexNames.join(","));
        const includeVectorFormats = queryBooleanParameter(url, "vector_formats", false);
        const indexSegmentStats: Record<string, unknown> = {};
        let totalShards = 0;
        for (const metadata of indices) {
            const shards: Record<string, unknown> = {};
            const shardCount = context.engine.shardCount(metadata.name);
            for (let id = 0; id < shardCount; id += 1) {
                const shardSegmentStats = context.engine.getIndexSegments(metadata.name, id, includeVectorFormats);
                shards[String(id)] = [{
                        routing: { state: "STARTED", primary: true, node: "local" },
                        num_committed_segments: shardSegmentStats.committedCount,
                        num_search_segments: shardSegmentStats.searchCount,
                        segments: shardSegmentStats.segments,
                    }];
                totalShards += 1;
            }
            indexSegmentStats[metadata.name] = { shards };
        }
        sendJson(response, 200, {
            _shards: { total: totalShards, successful: totalShards, failed: 0 },
            indices: indexSegmentStats,
        });
        return;
    }
    if ((first === "_recovery" || second === "_recovery") && method === "GET") {
        const indexPattern = first === "_recovery" ? undefined : first;
        const indices = context.engine.listIndices(indexPattern);
        const statuses = shardRecoveryStatuses(context, indexPattern);
        const recoveryStats = Object.fromEntries(indices.map((metadata) => [metadata.name, {
                shards: statuses.filter((status) => status.index === metadata.name).map((status) => {
                    const totalTime = Math.max(0, (status.stopTimeInMillis ?? Date.now()) - status.startTimeInMillis);
                    const totalFiles = status.totalBytes > 0 ? 1 : 0;
                    const recoveredFiles = status.stage === "DONE" ? totalFiles : 0;
                    const filesPercent = totalFiles === 0 ? "100.0%" : `${(100 * recoveredFiles / totalFiles).toFixed(1)}%`;
                    return {
                        id: status.shard,
                        type: status.type,
                        stage: status.stage,
                        primary: status.primary,
                        start_time_in_millis: status.startTimeInMillis,
                        ...(status.stopTimeInMillis === undefined ? {} : { stop_time_in_millis: status.stopTimeInMillis }),
                        total_time_in_millis: totalTime,
                        source: {
                            id: status.source.id,
                            name: status.source.name,
                            host: status.source.host,
                            transport_address: status.source.transportAddress,
                        },
                        target: {
                            id: status.target.id,
                            name: status.target.name,
                            host: status.target.host,
                            transport_address: status.target.transportAddress,
                        },
                        index: {
                            size: { total_in_bytes: status.totalBytes, reused_in_bytes: 0, recovered_in_bytes: status.recoveredBytes },
                            files: { total: totalFiles, reused: 0, recovered: recoveredFiles, percent: filesPercent },
                            translog: { recovered: status.translogOperations, total: status.translogOperations },
                            verify_index: { check_index_time_in_millis: 0, total_time_in_millis: 0 },
                            total_documents: status.totalDocuments,
                            recovered_documents: status.recoveredDocuments,
                        },
                        ...(status.failureReason ? { failure: status.failureReason } : {}),
                    };
                }),
            }]));
        const failed = statuses.filter((status) => status.stage === "FAILURE").length;
        sendJson(response, 200, {
            _shards: { total: statuses.length, successful: statuses.length - failed, failed },
            indices: recoveryStats,
        });
        return;
    }
    if ((first === "_shard_stores" || second === "_shard_stores") && method === "GET") {
        const indexPattern = first === "_shard_stores" ? undefined : first;
        const indices = context.engine.listIndices(indexPattern);
        const shardStores = Object.fromEntries(indices.map((metadata) => [metadata.name, {
                shards: Object.fromEntries(Array.from({ length: context.engine.shardCount(metadata.name) }, (_, id) => [String(id), {
                        stores: [{
                                allocation: { id: `local-primary-${id}`, primary: true, store_exception: null },
                                allocation_id: `local-primary-${id}`,
                                store_exception: null,
                            }],
                    }])),
            }]));
        sendJson(response, 200, {
            _shards: { total: context.engine.shardCount(indexPattern), successful: context.engine.shardCount(indexPattern), failed: 0 },
            indices: shardStores,
        });
        return;
    }
    if (first && second === "_block" && third && parts.length === 3 && (method === "PUT" || method === "DELETE")) {
        if (third !== "metadata" && third !== "read" && third !== "read_only" && third !== "write") {
            throw badRequest(`invalid index block [${third}]; expected one of [metadata], [read], [read_only], or [write]`);
        }
        const blocked = method === "PUT";
        const indices = await context.engine.updateIndexBlock(first, third, blocked, booleanParameter(url, "allow_no_indices", true));
        sendJson(response, 200, {
            acknowledged: true,
            ...(blocked ? { shards_acknowledged: true } : {}),
            indices: indices.map((name) => blocked ? { name, blocked: true } : { name, unblocked: true }),
        });
        return;
    }
    if ((first === "_settings" || second === "_settings") && (method === "GET" || method === "PUT")) {
        const indexPattern = first === "_settings" ? undefined : first;
        const settingPattern = first === "_settings" ? second : third;
        if (method === "GET") {
            sendJson(response, 200, indexSettingsResponse(context.engine, indexPattern, settingPattern, booleanParameter(url, "flat_settings", false)));
        }
        else {
            if (third !== undefined)
                throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
            const settings = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const target = indexPattern ?? "*";
            await context.engine.putSettings(target, settings, {
                preserveExisting: booleanParameter(url, "preserve_existing", false),
            });
            sendJson(response, 200, {
                acknowledged: true,
                shards_acknowledged: true,
                ...indexSettingsResponse(context.engine, target, undefined, booleanParameter(url, "flat_settings", false)),
            });
        }
        return;
    }
    if (first === "_alias" && method === "HEAD" && second) {
        const exists = context.engine.aliasesExist(undefined, second, {
            allowNoIndices: booleanParameter(url, "allow_no_indices", true),
            ignoreUnavailable: booleanParameter(url, "ignore_unavailable", false),
        });
        response.statusCode = exists ? 200 : 404;
        response.setHeader("content-type", "application/json; charset=utf-8");
        response.setHeader("x-elastic-product", "Elasticsearch");
        response.end();
        return;
    }
    if (first === "_alias" && method === "GET") {
        sendJson(response, 200, context.engine.getAliases(second, second));
        return;
    }
    if (first && (second === "_alias" || second === "_aliases") && third && method === "HEAD") {
        const exists = context.engine.aliasesExist(first, third, {
            allowNoIndices: booleanParameter(url, "allow_no_indices", true),
            ignoreUnavailable: booleanParameter(url, "ignore_unavailable", false),
        });
        response.statusCode = exists ? 200 : 404;
        response.setHeader("content-type", "application/json; charset=utf-8");
        response.setHeader("x-elastic-product", "Elasticsearch");
        response.end();
        return;
    }
    if (first && (second === "_alias" || second === "_aliases") && method === "GET") {
        sendJson(response, 200, context.engine.getAliases(first, third));
        return;
    }
    if (first === "_aliases" && (method === "POST" || method === "PUT")) {
        const actions = parseAliasActions(await readJson(request, context.maxRequestBytes));
        sendJson(response, 200, await context.engine.updateAliases(actions));
        return;
    }
    if (first && (second === "_alias" || second === "_aliases") && third && (method === "PUT" || method === "POST" || method === "DELETE")) {
        let result;
        if (method === "DELETE") {
            result = await context.engine.updateAliases([{ action: "remove", indices: [first], aliases: third.split(","), mustExist: true }]);
        }
        else {
            const options = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            result = await context.engine.updateAliases([{ action: "add", indices: [first], aliases: third.split(","), options }]);
        }
        if (result.errors === true && Array.isArray(result.action_results)) {
            const failed = asObject(result.action_results[0]);
            const error = asObject(failed?.error);
            throw new ApiError(Number(failed?.status ?? 400), String(error?.type ?? "alias_action_exception"), String(error?.reason ?? "alias action failed"));
        }
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts[0] === "_resolve" && parts[1] === "cluster" && parts.length >= 2 && parts.length <= 3 && method === "GET") {
        sendJson(response, 200, await resolveClusterResponse(context, parts[2], url));
        return;
    }
    if (parts[0] === "_resolve" && parts[1] === "index" && parts[2] && (method === "GET" || method === "POST")) {
        sendJson(response, 200, await resolveIndexResponse(context, parts[2], url));
        return;
    }
    if (parts.at(-1) === "_bulk" && (method === "POST" || method === "PUT")) {
        await handleBulk(context, request, response, parts.length === 1 ? undefined : first, url);
        return;
    }
    if (first === "_script_context" && parts.length === 1 && method === "GET") {
        sendJson(response, 200, scriptContextResponse());
        return;
    }
    if (first === "_script_language" && parts.length === 1 && method === "GET") {
        sendJson(response, 200, scriptLanguageResponse());
        return;
    }
    if (first === "_scripts" && second === "painless" && third === "_execute" && parts.length === 3 && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const rawRequest = method === "GET" && !hasBody
            ? Object.fromEntries(url.searchParams.entries())
            : await readJson(request, context.maxRequestBytes);
        const body = asObject(rawRequest) ?? {};
        const parseJsonParameter = (value: unknown) => {
            if (typeof value !== "string")
                return value;
            try {
                return JSON.parse(value);
            }
            catch {
                return value;
            }
        };
        const rawScript = parseJsonParameter(body.script);
        const scriptBody = typeof rawScript === "string" ? { source: rawScript } : asObject(rawScript) ?? {};
        const language = scriptBody.lang;
        if (language !== undefined && language !== "painless")
            throw badRequest(`script language [${String(language)}] is not supported by the execute API`);
        const scriptId = typeof scriptBody.id === "string" ? scriptBody.id : undefined;
        let source = typeof scriptBody.source === "string" ? scriptBody.source : undefined;
        if (scriptId) {
            const storedScript = context.engine.getStoredScriptDefinition(scriptId);
            if (!storedScript)
                throw notFound("resource_not_found_exception", `stored script [${scriptId}] not found`);
            if (storedScript.lang !== "painless")
                throw badRequest(`stored script [${scriptId}] uses language [${storedScript.lang}], expected [painless]`);
            if (typeof storedScript.source !== "string")
                throw badRequest(`stored script [${scriptId}] must have a string source`);
            source = storedScript.source;
        }
        if (source === undefined)
            throw badRequest("script execute request requires script.source or script.id");
        const rawContext = body.context ?? url.searchParams.get("context") ?? "painless_test";
        if (typeof rawContext !== "string" || !(PAINLESS_EXECUTE_API_CONTEXTS as readonly string[]).includes(rawContext)) {
            throw badRequest(`unsupported Painless execution context [${String(rawContext)}]`);
        }
        const scriptContext = rawContext;
        const rawSetup = parseJsonParameter(body.context_setup ?? url.searchParams.get("context_setup"));
        let document;
        let mappedDocValues;
        let rankVectorFields = {};
        let dateFields: string[] = [];
        let dateNanosFields: string[] = [];
        let scriptScore = 1;
        if (scriptContext !== "painless_test") {
            const setup = asObject(rawSetup);
            if (!setup)
                throw badRequest(`context_setup is required for [${scriptContext}] context`);
            if (typeof setup.index !== "string" || setup.index.length === 0)
                throw badRequest("context_setup.index is required");
            if (/[*,?]/.test(setup.index))
                throw badRequest("context_setup.index must name a single index without wildcards");
            document = asObject(setup.document);
            if (!document)
                throw badRequest("context_setup.document is required and must be an object");
            const indexMetadata = context.engine.getIndex(setup.index);
            const docValues = painlessDocValuesForDocument(indexedSource(document, indexMetadata.mappings, indexMetadata.settings).source, indexMetadata.mappings, (id) => context.engine.getStoredScriptDefinition(id), indexMetadata.settings);
            mappedDocValues = docValues.values;
            rankVectorFields = docValues.rankVectorFields;
            dateFields = docValues.dateFields;
            dateNanosFields = docValues.dateNanosFields;
            if (scriptContext === "score" && setup.query !== undefined) {
                if (!asObject(setup.query))
                    throw badRequest("context_setup.query must be an object");
                scriptScore = scoreQuery(document, "_execute", setup.query, indexMetadata.mappings, {
                    mappings: indexMetadata.mappings, settings: indexMetadata.settings, indexName: indexMetadata.name,
                });
            }
        }
        const params = asObject(scriptBody.params) ?? {};
        const result = executePainlessScript(source, {
            context: scriptContext as import("../core/painless.js").PainlessExecuteApiContext,
            params,
            ...(document === undefined ? {} : { document, source: document }),
            ...(mappedDocValues === undefined ? {} : { mappedDocValues }),
            rankVectorFields,
            dateFields,
            dateNanosFields,
            score: scriptScore,
        });
        sendJson(response, 200, { result });
        return;
    }
    if (first === "_scripts" && second && parts.length === 2) {
        if (method === "GET") {
            sendJson(response, 200, context.engine.getStoredScript(second));
            return;
        }
        if (method === "PUT" || method === "POST") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const script = asObject(body.script) as import("../core/types.js").StoredScriptDefinition | undefined;
            if (!script)
                throw badRequest("stored script request requires a script object");
            sendJson(response, 200, await context.engine.putStoredScript(second, script));
            return;
        }
        if (method === "DELETE") {
            sendJson(response, 200, await context.engine.deleteStoredScript(second));
            return;
        }
    }
    if (first === "_scripts" && second && third && parts.length === 3 && (method === "PUT" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const script = asObject(body.script) as import("../core/types.js").StoredScriptDefinition | undefined;
        if (!script)
            throw badRequest("stored script request requires a script object");
        const validationContext = third || url.searchParams.get("context") || undefined;
        if (validationContext && !/^[A-Za-z0-9_.-]+$/.test(validationContext))
            throw badRequest(`invalid script context [${validationContext}]`);
        sendJson(response, 200, await context.engine.putStoredScript(second, script));
        return;
    }
    if (first === "_render" && second === "template" && (parts.length === 2 || parts.length === 3) && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = method === "GET" && !hasBody
            ? parseTemplateRequestFromUrl(url)
            : await readJson(request, context.maxRequestBytes);
        sendJson(response, 200, context.engine.renderSearchTemplate(body, parts.length === 3 ? third : undefined));
        return;
    }
    if (((first === "_search" && second === "template" && parts.length === 2)
        || (first && !first.startsWith("_") && second === "_search" && third === "template" && parts.length === 3))
        && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = method === "GET" && !hasBody
            ? parseTemplateRequestFromUrl(url)
            : await readJson(request, context.maxRequestBytes);
        const rendered = context.engine.renderSearchTemplate(body);
        const searchRequest = parseSearchRequest(rendered.template_output, url);
        authorizeGeoShapeReferences(context, principal, searchRequest);
        sendJson(response, 200, presentSearchResult(await executeSearchWithShardFallback(context, first === "_search" ? undefined : first, searchRequest, resolveRequestIndexOptions(url, true)), searchRequest, url));
        return;
    }
    if (first === "_async_search" && parts.length === 1 && method === "POST") {
        await handleAsyncSearchSubmit(context, request, response, undefined, url, principal);
        return;
    }
    if (first === "_async_search" && second === "status" && third && parts.length === 3 && method === "GET") {
        sendJson(response, 200, redactWatcherHistoryPayload(context.engine.getAsyncSearchStatus(third, url.searchParams.get("keep_alive") ?? "5d")));
        return;
    }
    if (first === "_async_search" && second && parts.length === 2 && method === "GET") {
        const result = await context.engine.getAsyncSearch(second, {
            ...(url.searchParams.has("keep_alive") ? { keepAlive: url.searchParams.get("keep_alive") } : {}),
            ...(url.searchParams.has("wait_for_completion_timeout") ? { waitForCompletionTimeout: url.searchParams.get("wait_for_completion_timeout") } : {}),
            ...(url.searchParams.has("return_intermediate_results") ? { returnIntermediateResults: url.searchParams.get("return_intermediate_results") === "true" } : {}),
        });
        sendJson(response, 200, presentAsyncSearch(result, context.engine.asyncSearchRequest(second), url));
        return;
    }
    if (first === "_async_search" && second && parts.length === 2 && method === "DELETE") {
        sendJson(response, 200, context.engine.deleteAsyncSearch(second));
        return;
    }
    if (first && !first.startsWith("_") && second === "_async_search" && parts.length === 2 && method === "POST") {
        await handleAsyncSearchSubmit(context, request, response, first, url, principal);
        return;
    }
    if (first === "_search" && second === "scroll" && (parts.length === 2 || parts.length === 3)) {
        if (method === "DELETE") {
            const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const scrollIds = third ?? body.scroll_id ?? url.searchParams.get("scroll_id") ?? undefined;
            const result = context.engine.clearScroll(scrollIds);
            sendJson(response, result.succeeded ? 200 : 404, result);
            return;
        }
        if (method === "GET" || method === "POST") {
            const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
                ? {}
                : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
            const scrollId = third ?? body.scroll_id ?? url.searchParams.get("scroll_id");
            if (typeof scrollId !== "string" || scrollId.length === 0)
                throw badRequest("scroll request requires a scroll_id");
            const keepAlive = body.scroll ?? url.searchParams.get("scroll") ?? "1d";
            const page = context.engine.scroll(scrollId, keepAlive);
            sendJson(response, 200, presentSearchResult(page, { track_total_hits: true, ...context.engine.scrollSearchRequest(scrollId) }, url));
            return;
        }
    }
    if (first && !first.startsWith("_") && second === "_terms_enum" && parts.length === 2 && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const rawRequest = method === "GET" && !hasBody
            ? Object.fromEntries(url.searchParams.entries())
            : await readJson(request, context.maxRequestBytes);
        const termsRequest = { ...(asObject(rawRequest) ?? {}) };
        if (typeof termsRequest.size === "string")
            termsRequest.size = Number(termsRequest.size);
        if (typeof termsRequest.case_insensitive === "string") {
            if (!["true", "false"].includes(termsRequest.case_insensitive))
                throw badRequest("case_insensitive must be true or false");
            termsRequest.case_insensitive = termsRequest.case_insensitive === "true";
        }
        if (typeof termsRequest.index_filter === "string") {
            try {
                termsRequest.index_filter = JSON.parse(termsRequest.index_filter);
            }
            catch {
                throw badRequest("index_filter must contain valid JSON");
            }
        }
        sendJson(response, 200, context.engine.termsEnum(first, termsRequest));
        return;
    }
    if (first === "_pit" && parts.length === 1 && method === "DELETE") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        if (typeof body.id !== "string" || body.id.length === 0)
            throw badRequest("close point in time requires an id");
        const result = context.engine.closePointInTime(body.id);
        sendJson(response, result.succeeded ? 200 : 404, result);
        return;
    }
    if (first && !first.startsWith("_") && second === "_pit" && parts.length === 2 && method === "POST") {
        const result = context.engine.openPointInTime(first, url.searchParams.get("keep_alive"), url.searchParams.get("ignore_unavailable") === "true", url.searchParams.get("routing") ?? undefined);
        sendJson(response, 200, result);
        return;
    }
    if (await dispatchMvtRequest(context.engine, request, response, method, url, parts, {
        maxRequestBytes: context.maxRequestBytes,
        readJson,
        sendJson,
    }))
        return;
    if ((method === "GET" || method === "POST") && ((second === "_search" && parts.length <= 2) || (first === "_search" && parts.length === 1))) {
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? {}
            : await readJson(request, context.maxRequestBytes);
        assertSearchBody(body);
        const searchRequest = parseSearchRequest(body, url);
        if (searchRequest.pit !== undefined && (first !== "_search" || url.searchParams.has("routing") || url.searchParams.has("preference"))) {
            throw badRequest("search requests with a point in time must not specify an index, routing, or preference");
        }
        authorizeGeoShapeReferences(context, principal, searchRequest);
        const searchPattern = first === "_search" ? undefined : first;
        const result = presentSearchResult(await executeSearchWithShardFallback(context, searchPattern, searchRequest, resolveRequestIndexOptions(url, true)), searchRequest, url);
        sendJson(response, 200, result);
        return;
    }
    if ((method === "GET" || method === "POST") && ((second === "_count" && parts.length <= 2) || (first === "_count" && parts.length === 1))) {
        const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
            ? {}
            : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const indexPattern = first === "_count" ? undefined : first;
        const routing = url.searchParams.get("routing") ?? undefined;
        const indexOptions = resolveRequestIndexOptions(url, true);
        const countRequest = {
            query: parseSearchRequest(body, url).query ?? { match_all: {} },
            size: 0,
            track_total_hits: true,
            ...(routing === undefined ? {} : { routing }),
        };
        const remoteTarget = remoteSearchTarget(context, indexPattern);
        if (remoteTarget) {
            const result = await executeRemoteSearch(context, remoteTarget, countRequest);
            sendJson(response, 200, { count: result.hits.total.value, _shards: result._shards });
            return;
        }
        const searchRequest = await prepareSemanticTextSearch(context, indexPattern, countRequest, { rewriteSemanticTextMatch: false }, indexOptions);
        const result = await searchWithShardFanOut(context, indexPattern, searchRequest, indexOptions);
        if (result) {
            sendJson(response, 200, { count: result.hits.total.value, _shards: result._shards });
            return;
        }
        const count = context.engine.count(indexPattern, searchRequest.query ?? { match_all: {} }, routing, indexOptions);
        const shardCount = context.engine.shardCount(indexPattern, indexOptions);
        sendJson(response, 200, { count, _shards: { total: shardCount, successful: shardCount, skipped: 0, failed: 0 } });
        return;
    }
    if (parts.length === 1 && first && method === "PUT") {
        const metadata = await context.engine.createIndex(first, parseIndexDefinition(await readJson(request, context.maxRequestBytes)));
        sendJson(response, 200, { acknowledged: true, shards_acknowledged: true, index: metadata.name });
        return;
    }
    if (parts.length === 1 && first && method === "DELETE") {
        const expressions = first.split(",").map((name: string) => name.trim()).filter(Boolean);
        if (expressions.length === 0) throw badRequest("index name is required");
        const wildcard = (name: string|string[]) => name === "_all" || name.includes("*") || name.includes("?");
        if (expressions.some((name: string) => wildcard(name.startsWith("-") ? name.slice(1) : name))
            && context.engine.getEffectiveClusterSetting("action.destructive_requires_name") !== false) {
            throw badRequest("wildcard index deletion is disabled by [action.destructive_requires_name]");
        }
        const options = resolveRequestIndexOptions(url);
        if (!url.searchParams.has("expand_wildcards")) options.expandClosed = true;
        if (!options.expandOpen && !options.expandClosed && !options.expandHidden
            && expressions.some((name: string) => wildcard(name.startsWith("-") ? name.slice(1) : name))) {
            throw badRequest("wildcard index expressions are disabled by [expand_wildcards]");
        }
        const resolved = resolveLocalIndices(context.engine, expressions, options);
        const positive = expressions.filter((name: string) => !name.startsWith("-"))
            .map((name: string) => resolveDateMathIndexExpression(name));
        if (resolved.aliases.some((alias) => positive.includes(alias.name))
            || resolved.data_streams.some((stream) => positive.includes(stream.name))) {
            throw badRequest("index deletion requires concrete indices, not aliases or data streams");
        }
        const indices = resolved.indices.filter((index) => positive.some((name: string) => {
            if (!wildcard(name)) return name === index.name;
            const visible = !index.attributes.includes("hidden") || options.expandHidden || name.startsWith(".");
            const stateAllowed = index.attributes.includes("closed") ? options.expandClosed : options.expandOpen;
            return visible && stateAllowed && wildcardMatch(name, index.name);
        }));
        if (!options.allowNoIndices && indices.length === 0) {
            throw notFound("index_not_found_exception", `no such index [${first}]`);
        }
        await context.engine.deleteIndices(indices.map((index) => index.name));
        sendJson(response, 200, { acknowledged: true });
        return;
    }
    if (parts.length === 1 && first && (method === "GET" || method === "HEAD")) {
        context.engine.assertIndexMetadataReadable(first);
        const metadata = context.engine.getIndex(first);
        if (method === "HEAD") {
            response.statusCode = 200;
            response.setHeader("x-elastic-product", "Elasticsearch");
            response.end();
        }
        else
            sendJson(response, 200, indexResponse(metadata, booleanParameter(url, "flat_settings", false)));
        return;
    }
    if (first && second === "_doc" && (method === "GET" || method === "HEAD") && third) {
        try {
            const sourceSelector = method === "GET" ? sourceSelectorFromUrl(url) : undefined;
            const result = await getDocumentFromAssignedShardCopies(context, first, third, url.searchParams.get("routing") ?? undefined, false, sourceSelector);
            if (method === "HEAD") {
                response.statusCode = 200;
                response.setHeader("x-elastic-product", "Elasticsearch");
                response.end();
            }
            else {
                sendJson(response, 200, {
                    _index: result._index,
                    _id: result._id,
                    _version: result._version,
                    _seq_no: result._seq_no,
                    _primary_term: result._primary_term,
                    ...(result._routing === undefined ? {} : { _routing: result._routing }),
                    found: true,
                    ...(sourceSelector === false ? {} : { _source: redactWatcherHistoryDocument(result._index, result._source) }),
                });
            }
        }
        catch (error) {
            if (method === "HEAD" && error instanceof ApiError) {
                response.statusCode = error.statusCode;
                response.setHeader("x-elastic-product", "Elasticsearch");
                response.end();
            }
            else if (method === "GET" && error instanceof ApiError && error.type === "document_missing_exception") {
                sendJson(response, 404, { _index: first, _id: third, found: false });
            }
            else
                throw error;
        }
        return;
    }
    if (first && second === "_source" && method === "GET" && third) {
        const result = await getDocumentFromAssignedShardCopies(context, first, third, url.searchParams.get("routing") ?? undefined, false, sourceSelectorFromUrl(url));
        sendJson(response, 200, redactWatcherHistoryDocument(result._index, result._source));
        return;
    }
    if (first && (second === "_doc" || second === "_create") && (method === "PUT" || method === "POST")) {
        const id = third;
        if (second === "_create" && !id)
            throw badRequest("document ID is required for a create operation");
        const body = await readJson(request, context.maxRequestBytes);
        const internalPayload = internalSemanticTextReindexPayload(context, request, body);
        const result = await context.engine.indexDocument(first, id, internalPayload.source, {
            ...writeOptionsFromQuery(url),
            opType: second === "_create" || url.searchParams.get("op_type") === "create" ? "create" : "index",
            ...(url.searchParams.get("routing") === null ? {} : { routing: url.searchParams.get("routing")! }),
            ...(url.searchParams.get("pipeline") === null ? {} : { pipeline: url.searchParams.get("pipeline")! }),
            ...(internalPayload.semanticTextInferenceFields === undefined
                ? {}
                : { semanticTextInferenceFields: internalPayload.semanticTextInferenceFields }),
            ...(internalPayload.sourceNumberTokens === undefined
                ? {}
                : { sourceNumberTokens: internalPayload.sourceNumberTokens }),
        });
        const refresh = url.searchParams.get("refresh");
        await refreshAfterWrite(context, result._index, refresh);
        if (result.result === "created") {
            const routing = url.searchParams.get("routing");
            response.setHeader("location", `/${encodeURIComponent(result._index)}/_doc/${encodeURIComponent(result._id)}${routing === null ? "" : `?routing=${encodeURIComponent(routing)}`}`);
        }
        sendJson(response, result.result === "created" ? 201 : 200, writeResponse(context, result, refresh, url.searchParams.get("routing") ?? undefined));
        return;
    }
    if (first && second === "_doc" && method === "DELETE" && third) {
        const result = await context.engine.deleteDocument(first, third, url.searchParams.get("routing") ?? undefined, writeOptionsFromQuery(url));
        const refresh = url.searchParams.get("refresh");
        await refreshAfterWrite(context, result._index, refresh);
        sendJson(response, result.result === "not_found" ? 404 : 200, {
            ...result,
            _shards: writeShardStatsForDocument(context, result._index, result._id, url.searchParams.get("routing") ?? undefined),
            ...(refresh === "wait_for" || refresh === "true" ? { forced_refresh: true } : {}),
        });
        return;
    }
    if (first && second === "_update" && method === "POST" && third) {
        const updatePayload = internalSemanticTextReindexPayload(context, request, await readJson(request, context.maxRequestBytes));
        const body = asObject(updatePayload.source) ?? {};
        if (body.script !== undefined && body.doc !== undefined)
            throw badRequest("update request cannot specify both [script] and [doc]");
        const routing = url.searchParams.get("routing") ?? undefined;
        if (body.script !== undefined) {
            if (body.scripted_upsert !== undefined && typeof body.scripted_upsert !== "boolean") {
                throw badRequest("[scripted_upsert] must be a boolean");
            }
            const script = resolvePainlessUpdateScript(context.engine, body.script);
            const result = await context.engine.updateDocumentWithScript(first, third, script.source, script.params, routing, writeOptionsFromQuery(url), body.upsert === undefined ? undefined : {
                source: body.upsert,
                scripted: body.scripted_upsert === true,
                ...(jsonNumberTokensAtPath(updatePayload.sourceNumberTokens, "upsert") === undefined
                    ? {}
                    : { sourceNumberTokens: jsonNumberTokensAtPath(updatePayload.sourceNumberTokens, "upsert")! }),
            });
            const refresh = url.searchParams.get("refresh");
            await refreshAfterWrite(context, result._index, refresh);
            sendJson(response, 200, {
                ...result,
                _shards: writeShardStatsForDocument(context, result._index, result._id, routing),
                ...(refresh === "wait_for" || refresh === "true" ? { forced_refresh: true } : {}),
            });
            return;
        }
        const partial = body.doc ?? {};
        attachJsonNumberTokens(partial, jsonNumberTokensAtPath(updatePayload.sourceNumberTokens, "doc"));
        let result;
        try {
            result = await context.engine.updateDocument(first, third, partial, routing, writeOptionsFromQuery(url));
        }
        catch (error) {
            if (!(error instanceof ApiError) || error.statusCode !== 404 || (body.doc_as_upsert !== true && body.upsert === undefined))
                throw error;
            result = await context.engine.indexDocument(first, third, body.upsert ?? partial, {
                ...writeOptionsFromQuery(url),
                ...(body.upsert === undefined || jsonNumberTokensAtPath(updatePayload.sourceNumberTokens, "upsert") === undefined
                    ? {}
                    : { sourceNumberTokens: jsonNumberTokensAtPath(updatePayload.sourceNumberTokens, "upsert")! }),
                ...(url.searchParams.get("routing") === null ? {} : { routing: url.searchParams.get("routing")! }),
            });
        }
        const refresh = url.searchParams.get("refresh");
        await refreshAfterWrite(context, result._index, refresh);
        sendJson(response, 200, writeResponse(context, result, refresh, routing));
        return;
    }
    if ((first === "_refresh" || (first && second === "_refresh")) && (method === "POST" || method === "GET")) {
        const result = await context.engine.refresh(first === "_refresh" ? undefined : first, url.searchParams.get("allow_no_indices") !== "false");
        sendJson(response, 200, {
            _shards: result,
        });
        return;
    }
    if (parts[0]?.startsWith("_"))
        throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
}

export async function createElasticsearchServer(options: ElasticsearchServerOptions = {}): Promise<ElasticsearchHttpServer> {
    const dataPath = resolve(options.dataPath ?? "./data");
    const configPath = resolve(options.configPath ?? process.env.ES_PATH_CONF ?? "config");
    const clusterFaultDetectionSettings = await loadClusterFaultDetectionSettings(configPath);
    const nodeAttributes = await loadNodeAttributes(configPath);
    const transportSettings = await loadTransportSettings(configPath);
    const esqlExternalAllowedEndpointHosts = options.esqlExternalAllowedEndpointHosts === undefined
        ? await loadEsqlExternalAllowedEndpointHosts(configPath)
        : validateAllowedEndpointHosts(options.esqlExternalAllowedEndpointHosts);
    const esqlExternalSchemaMaxFields = options.esqlExternalSchemaMaxFields === undefined
        ? await loadEsqlExternalSchemaMaxFields(configPath)
        : validateEsqlExternalSchemaMaxFields(options.esqlExternalSchemaMaxFields);
    const securityEnabled = options.securityEnabled ?? true;
    const hasOperatorCertificate = options.httpTlsCertificate !== undefined || options.httpTlsPrivateKey !== undefined;
    const tls = await loadTlsMaterial({
        dataPath,
        bindHost: options.host ?? "127.0.0.1",
        advertiseHost: options.httpAdvertiseHost ?? options.host ?? "127.0.0.1",
        enabled: options.httpTls ?? (securityEnabled || hasOperatorCertificate),
        filePrefix: "http",
        ...(options.httpTlsCertificate ? { certificatePath: options.httpTlsCertificate } : {}),
        ...(options.httpTlsPrivateKey ? { privateKeyPath: options.httpTlsPrivateKey } : {}),
        ...(options.httpTlsCa ? { caPath: options.httpTlsCa } : {}),
        ...(options.httpTlsEnrollmentCaCertificate ? { enrollmentCaCertificatePath: options.httpTlsEnrollmentCaCertificate } : {}),
        ...(options.httpTlsEnrollmentCaPrivateKey ? { enrollmentCaPrivateKeyPath: options.httpTlsEnrollmentCaPrivateKey } : {}),
    });
    const hasTransportCertificate = options.transportTlsCertificate !== undefined;
    const hasTransportPrivateKey = options.transportTlsPrivateKey !== undefined;
    const hasTransportCa = options.transportTlsCa !== undefined;
    const hasTransportTlsFiles = hasTransportCertificate || hasTransportPrivateKey || hasTransportCa;
    const transportTlsEnabled = options.transportTls ?? (securityEnabled || hasTransportTlsFiles);
    if (securityEnabled && !transportTlsEnabled) {
        throw new Error("transport TLS cannot be disabled while security is enabled");
    }
    if (transportTlsEnabled && hasTransportTlsFiles && !(hasTransportCertificate && hasTransportPrivateKey && hasTransportCa)) {
        throw new Error("transport TLS requires a certificate, private key, and shared CA");
    }
    if (transportTlsEnabled && (options.discoverySeedHosts?.length ?? 0) > 0 && !hasTransportTlsFiles) {
        throw new Error("multi-node transport TLS requires a shared CA and per-node certificate and private key");
    }
    const transportTls = await loadTlsMaterial({
        dataPath,
        bindHost: options.transportHost ?? "127.0.0.1",
        advertiseHost: options.transportAdvertiseHost ?? options.transportHost ?? "127.0.0.1",
        enabled: transportTlsEnabled,
        filePrefix: "transport",
        clientAuth: true,
        ...(options.transportTlsCertificate ? { certificatePath: options.transportTlsCertificate } : {}),
        ...(options.transportTlsPrivateKey ? { privateKeyPath: options.transportTlsPrivateKey } : {}),
        ...(options.transportTlsCa ? { caPath: options.transportTlsCa } : {}),
        ...(options.transportTlsEnrollmentCaCertificate ? { enrollmentCaCertificatePath: options.transportTlsEnrollmentCaCertificate } : {}),
    });
    if (tls.enabled)
        createSecureContext({
            key: tls.key,
            cert: tls.cert,
            ...(tls.ca ? { ca: tls.ca } : {}),
        });
    if (transportTls.enabled)
        createSecureContext({
            key: transportTls.key,
            cert: transportTls.cert,
            ca: transportTls.ca,
        });
    const tlsCertificates = [...tlsCertificateInfo(tls), ...tlsCertificateInfo(transportTls)];
    const engine = await ElasticsearchEngine.open(dataPath, options.clusterName ?? "elasticsearch-ts", options.inferenceEncryptionKey ?? process.env.ELASTICSEARCH_TS_INFERENCE_ENCRYPTION_KEY, configPath);
    engine.setSemanticTextEmbeddingExecutor((inferenceId, inputs, inputType, timeoutMs) => executeSemanticTextInference(engine, inferenceId, inputs, inputType, timeoutMs));
    engine.setSemanticFieldEmbeddingExecutor((inferenceId, inputs, inputType, timeoutMs) => executeSemanticEmbeddingInference(engine, inferenceId, inputs, inputType, timeoutMs));
    let inboundEqlRequestContext: HttpContext | undefined;
    const ccrRestoreSources = new CcrRestoreSourceService();
    const cluster: ClusterMembership = await ClusterMembership.open({
        dataPath: engine.dataPath,
        clusterName: options.clusterName ?? "elasticsearch-ts",
        httpHost: options.host ?? "127.0.0.1",
        ...(options.httpAdvertiseHost ? { httpAdvertiseHost: options.httpAdvertiseHost } : {}),
        httpPort: options.port ?? 9200,
        ...(tls.enabled ? { httpTls: true } : {}),
        ...(tls.ca ? { httpCa: tls.ca } : {}),
        ...(options.nodeName ? { nodeName: options.nodeName } : {}),
        ...(options.nodeRoles ? { nodeRoles: options.nodeRoles } : {}),
        ...(options.transportHost ? { transportHost: options.transportHost } : {}),
        ...(options.transportAdvertiseHost ? { transportAdvertiseHost: options.transportAdvertiseHost } : {}),
        ...(options.transportPort !== undefined ? { transportPort: options.transportPort } : {}),
        ...(transportTls.enabled ? {
            transportTls: { key: transportTls.key!, cert: transportTls.cert!, ca: transportTls.ca! },
        } : {}),
        ...(options.discoverySeedHosts ? { discoverySeedHosts: options.discoverySeedHosts } : {}),
        faultDetectionSettings: clusterFaultDetectionSettings,
        nodeAttributes,
        nativeTransportMetadataProvider: () => engine.listIndices().map((metadata) => ({
            metadata,
            primaryTerms: engine.getGlobalCheckpoints(metadata.name)
                .map((_, shardId) => engine.getShardPrimaryTerm(metadata.name, shardId)),
        })),
        nativeTransportActionHandler: async (action, payload, transportVersion, localTransportNode, nativeRequestContext) => {
            const encodeNativeSearchResult = (result: SearchResult, remoteAlias: string | undefined, aggregationDefinitions: unknown) => encodeRemoteSearchResponsePayload(remoteAlias === undefined ? result : {
                ...result,
                hits: {
                    ...result.hits,
                    hits: result.hits.hits.map((hit) => ({ ...hit, _index: `${remoteAlias}:${hit._index}` })),
                },
            }, transportVersion, (hit) => {
                const indexName = remoteAlias !== undefined && hit._index.startsWith(`${remoteAlias}:`)
                    ? hit._index.slice(remoteAlias.length + 1)
                    : hit._index;
                const metadata = engine.getIndex(indexName);
                const document = engine.getDocument(indexName, hit._id, hit._routing);
                return {
                    nodeId: cluster.localNode.id,
                    indexUuid: metadata.uuid ?? metadata.name,
                    shard: shardForDocument(metadata, hit._id, hit._routing),
                    version: document._version,
                    sequenceNumber: document._seq_no,
                    primaryTerm: document._primary_term,
                };
            }, aggregationDefinitions);
            if (action === SEARCH_ACTION) {
                const search = decodeRemoteSearchQueryRequestPayload(payload, transportVersion);
                const aggregationDefinitions = search.request.aggs ?? search.request.aggregations;
                const result = engine.search(search.indices.join(","), search.request, search.indexOptions, true);
                const finalizedResult = aggregationDefinitions === undefined || result.aggregations === undefined
                    ? result
                    : { ...result, aggregations: finalizeHistogramAggregations(aggregationDefinitions, result.aggregations, searchMaxBuckets(engine.getEffectiveClusterSetting("search.max_buckets"))) };
                return encodeNativeSearchResult(finalizedResult, search.localClusterAlias, aggregationDefinitions);
            }
            if (action === SEARCH_SCROLL_ACTION) {
                const scroll = decodeRemoteSearchScrollRequestPayload(payload);
                const result = engine.scroll(scroll.scrollId, scroll.keepAlive ?? "1m");
                return encodeNativeSearchResult(result, undefined, undefined);
            }
            if (action === SEARCH_CLEAR_SCROLL_ACTION) {
                const scrollIds = decodeRemoteSearchClearScrollRequestPayload(payload);
                return encodeRemoteSearchClearScrollResponsePayload(engine.clearScroll(scrollIds));
            }
            if (action === EQL_SEARCH_ACTION) {
                const requestContext = inboundEqlRequestContext;
                if (!requestContext)
                    throw new ApiError(503, "service_unavailable", "EQL transport action is not ready");
                const eqlRequest = decodeEqlSearchRequestPayload(payload, transportVersion);
                let complete = () => { };
                const completion = new Promise<void>((resolve) => { complete = resolve; });
                const task = {
                    id: randomUUID(),
                    query: eqlRequest.options.query,
                    ...(nativeRequestContext.parentTaskId === undefined ? {} : { parentTaskId: nativeRequestContext.parentTaskId }),
                    abortController: new AbortController(),
                    isRunning: true,
                    startTime: Date.now(),
                    completion,
                    complete,
                };
                const cancelForDisconnectedRequest = () => task.abortController.abort();
                if (nativeRequestContext.signal.aborted)
                    cancelForDisconnectedRequest();
                else
                    nativeRequestContext.signal.addEventListener("abort", cancelForDisconnectedRequest, { once: true });
                requestContext.inboundEqlTransportTasks.set(task.id, task);
                try {
                    const result = await executeEqlWithShardFanOut(requestContext, eqlRequest.indices.join(","), eqlRequest.options, task.abortController.signal);
                    return encodeEqlSearchResponsePayload(result, transportVersion);
                }
                finally {
                    nativeRequestContext.signal.removeEventListener("abort", cancelForDisconnectedRequest);
                    task.isRunning = false;
                    task.complete();
                    requestContext.inboundEqlTransportTasks.delete(task.id);
                }
            }
            if (action === FIELD_CAPABILITIES_ACTION) {
                const request = decodeFieldCapabilitiesRequestPayload(payload, transportVersion);
                return nativeFieldCapabilitiesForRequest(engine, request);
            }
            if (action === RESOLVE_INDEX_ACTION) {
                const resolvedRequest = decodeResolveIndexRequestPayload(payload, transportVersion);
                const resolvedResponse = resolveLocalIndices(engine, resolvedRequest.names, resolvedRequest.options);
                return encodeResolveIndexResponsePayload(resolvedResponse, transportVersion);
            }
            if (action === INDICES_STATS_ACTION) {
                const requestedIndex = decodeIndicesStatsIndexRequestPayload(payload, transportVersion);
                const metadata = engine.getIndex(requestedIndex);
                const indexName = metadata.name;
                const indexUuid = metadata.uuid ?? indexName;
                const checkpoints = engine.getGlobalCheckpoints(indexName);
                const retentionLeases = engine.getRetentionLeaseStats(indexName);
                return encodeLeaderShardStatsResponsePayload({
                    indexName,
                    indexUuid,
                    nodeId: cluster.localNode.id,
                    shards: checkpoints.map((checkpoint, shardId) => {
                        const leaseStats = retentionLeases[shardId];
                        return {
                            shardId,
                            historyUuid: `${indexUuid}-${shardId}`,
                            maxSeqNo: checkpoint,
                            localCheckpoint: checkpoint,
                            globalCheckpoint: checkpoint,
                            primaryTerm: engine.getShardPrimaryTerm(indexName, shardId),
                            retentionLeaseVersion: leaseStats?.version ?? 0,
                            retentionLeases: leaseStats?.leases ?? [],
                        };
                    }),
                });
            }
            if (action === CCR_RETENTION_LEASE_ADD_ACTION
                || action === CCR_RETENTION_LEASE_RENEW_ACTION
                || action === CCR_RETENTION_LEASE_REMOVE_ACTION) {
                const request = decodeCcrRetentionLeaseActionRequest(action, payload);
                const metadata = engine.getIndex(request.indexName);
                if ((metadata.uuid ?? metadata.name) !== request.indexUuid) {
                    throw conflict("index_uuid_mismatch_exception", `index [${request.indexName}] has UUID [${metadata.uuid ?? metadata.name}]`);
                }
                if (action !== CCR_RETENTION_LEASE_REMOVE_ACTION && request.retainingSequenceNumber === undefined)
                    throw badRequest("CCR retention lease requires a retaining sequence number");
                if (action === CCR_RETENTION_LEASE_ADD_ACTION) {
                    await engine.addCcrRetentionLease(request.indexName, request.shardId, request.id, request.retainingSequenceNumber!, request.source);
                }
                else if (action === CCR_RETENTION_LEASE_RENEW_ACTION) {
                    await engine.renewCcrRetentionLease(request.indexName, request.shardId, request.id, request.retainingSequenceNumber!, request.source);
                }
                else {
                    await engine.removeCcrRetentionLease(request.indexName, request.shardId, request.id);
                }
                return Buffer.alloc(0);
            }
            if (action === CCR_SHARD_CHANGES_ACTION) {
                const request = decodeCcrShardChangesRequestPayload(payload);
                const metadata = engine.getIndex(request.indexName);
                if ((metadata.uuid ?? metadata.name) !== request.indexUuid) {
                    throw conflict("index_uuid_mismatch_exception", `index [${request.indexName}] has UUID [${metadata.uuid ?? metadata.name}]`);
                }
                const startedAt = Date.now();
                const deadline = startedAt + (request.pollTimeoutMs ?? 60_000);
                let shardChanges = engine.getCcrShardChanges(request);
                while (request.fromSeqNo > shardChanges.globalCheckpoint && Date.now() < deadline) {
                    await new Promise((resolve) => setTimeout(resolve, Math.min(50, deadline - Date.now())));
                    shardChanges = engine.getCcrShardChanges(request);
                }
                return encodeCcrShardChangesResponsePayload({
                    ...shardChanges,
                    tookInMillis: Date.now() - startedAt,
                });
            }
            if (action === CCR_RESTORE_SESSION_ACTION) {
                const request = decodeCcrRestoreSessionRequest(payload);
                const metadata = engine.getIndex(request.shard.indexName);
                const indexUuid = metadata.uuid ?? metadata.name;
                if (indexUuid !== request.shard.indexUuid) {
                    throw conflict("index_uuid_mismatch_exception", `index [${request.shard.indexName}] has UUID [${indexUuid}]`);
                }
                if (metadata.state !== "open") {
                    throw conflict("index_closed_exception", `index [${request.shard.indexName}] is closed`);
                }
                const commit = await engine.getCcrShardSourceCommit(request.shard.indexName, request.shard.shardId);
                const session = await ccrRestoreSources.openSession(request.sessionUuid, request.shard, commit, localTransportNode, metadata.mappingVersion ?? 1);
                return encodeCcrRestoreSessionResponsePayload(session);
            }
            if (action === CCR_RESTORE_FILE_CHUNK_ACTION) {
                const request = decodeCcrRestoreFileChunkRequest(payload);
                const metadata = engine.getIndex(request.shard.indexName);
                if ((metadata.uuid ?? metadata.name) !== request.shard.indexUuid) {
                    throw conflict("index_uuid_mismatch_exception", `index [${request.shard.indexName}] has a different UUID`);
                }
                const chunk = await ccrRestoreSources.readFileChunk(request.sessionUuid, request.fileName, request.size, request.shard);
                return encodeCcrRestoreFileChunkResponsePayload(chunk);
            }
            if (action === CCR_CLEAR_RESTORE_SESSION_ACTION) {
                const request = decodeCcrClearRestoreSessionRequest(payload);
                ccrRestoreSources.closeSession(request.sessionUuid, request.shard);
                return Buffer.alloc(0);
            }
            return undefined;
        },
    }).catch(async (error: unknown) => {
        await engine.close();
        throw error;
    });
    cluster.setReplicationLog({
        position: () => engine.eventLogPosition,
        hash: () => engine.eventLogHash,
        committedPosition: () => engine.committedEventLogPosition,
        committedHash: () => engine.committedEventLogHash,
        read: (sequence) => engine.readEventLog(sequence),
        checkpointPosition: () => engine.eventLogCheckpointPosition,
        readCheckpointChunk: (position, offset, length) => engine.readEventLogCheckpointChunk(position, offset, length),
        installCheckpoint: (checkpoint) => engine.installEventLogCheckpoint(checkpoint),
        prepare: (entry) => engine.prepareReplicatedEvent(entry),
        prepareBatch: (entries) => engine.prepareReplicatedEvents(entries),
        appendProposed: (event, expectedPosition, expectedHash) => engine.appendProposedEvent(event, expectedPosition, expectedHash),
        commit: (position) => engine.commitReplicatedEvents(position),
        abort: (position) => engine.abortReplicatedEvents(position),
    });
    cluster.setInferenceEncryptionKeyProvider({
        getState: () => engine.getInferenceEncryptionKeyState(),
        hasPendingRotation: () => engine.hasPendingInferenceEncryptionKeyRotation(),
        stage: (generationId, key) => engine.stageInferenceEncryptionKeyFromCoordinator(generationId, key),
        abort: (generationId) => engine.abortInferenceEncryptionKeyStage(generationId),
        install: (generationId, key) => engine.installInferenceEncryptionKeyFromCoordinator(generationId, key),
    });
    engine.setInferenceEncryptionKeyReplicator({
        stageOnPeers: (generationId, key) => cluster.stageInferenceEncryptionKeyOnPeers(generationId, key),
        abortOnPeers: (generationId) => cluster.abortInferenceEncryptionKeyOnPeers(generationId),
    });
    cluster.setDataReplicationRequirementProvider((event) => {
        let indexName: string;
        let shardId;
        if (event.type === "put-document") {
            indexName = event.index;
            shardId = event.document.shardId;
        }
        else if (event.type === "delete-document") {
            indexName = event.index;
            shardId = event.shardId;
        }
        else if (event.type === "update-index-metadata" && event.documentShardId !== undefined) {
            indexName = event.metadata.name;
            shardId = event.documentShardId;
        }
        else
            return undefined;
        const metadata = engine.viewIndex(indexName) ?? engine.getIndex(indexName);
        if (shardId === undefined)
            return { primaryAssigned: false, nodeIds: [] };
        const allocationVersion = `${engine.allocationGeneration}:${cluster.nodeCount}:${cluster.masterNodeId}`;
        const allocations = engine.getOrCreateShardWriteBatchValue(
            `data-replication:${metadata.uuid ?? metadata.name}`,
            allocationVersion,
            () => shardAllocationPlan(engine, cluster, [metadata]),
        );
        const copies = allocations.get(metadata.name)?.get(shardId) ?? [];
        const primaryNode = copies.find((copy) => copy.primary)?.node;
        return {
            primaryAssigned: primaryNode !== undefined,
            ...(primaryNode ? { primaryNodeId: primaryNode.id } : {}),
            nodeIds: copies.flatMap((copy) => copy.node ? [copy.node.id] : []),
        };
    });
    engine.setWriteAdmissionCheck((event) => {
        cluster.assertWriteQuorum(event);
        const readOnly = engine.getEffectiveClusterSetting("cluster.blocks.read_only") === true;
        const allowDelete = engine.getEffectiveClusterSetting("cluster.blocks.read_only_allow_delete") === true;
        if (event.type === "update-cluster-settings") {
            const nextReadOnly = event.settings.transient["cluster.blocks.read_only"]
                ?? event.settings.persistent["cluster.blocks.read_only"]
                ?? false;
            const nextAllowDelete = event.settings.transient["cluster.blocks.read_only_allow_delete"]
                ?? event.settings.persistent["cluster.blocks.read_only_allow_delete"]
                ?? false;
            if (!readOnly && !allowDelete)
                return;
            if ((readOnly && nextReadOnly !== true) || (allowDelete && nextAllowDelete !== true))
                return;
            throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
        }
        if (readOnly)
            throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
        if (!allowDelete)
            return;
        if (event.type === "delete-index" || event.type === "delete-data-stream" || event.type === "delete-document"
            || (event.type === "update-aliases" && event.deletedIndices.length > 0))
            return;
        throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
    });
    engine.setEventProposer((event, expectedPosition, expectedHash) => cluster.proposeEvent(event, expectedPosition, expectedHash));
    engine.setEventPublisher((entry) => cluster.replicateEvent(entry));
    engine.setEventCommitPublisher((position) => cluster.commitReplicatedEvents(position));
    engine.setEventAbortPublisher((position) => cluster.abortReplicatedEvents(position));
    engine.setLocalEventBatchAllowed(() => cluster.nodeCount === 1 && cluster.masterNodeId === cluster.localNodeId);
    try {
        await cluster.start();
        if (cluster.masterNodeId === cluster.localNode.id)
            await engine.initializeSecurityInternalToken();
        await engine.reconcileLocalShardCopies(localShardCopies(engine, cluster));
    }
    catch (error) {
        await Promise.all([engine.close(), cluster.close()]);
        throw error;
    }
    const remoteClusters = new RemoteClusterConnections(() => engine.getClusterSettings(), transportTls, transportSettings);
    const ccrFollowers = new CcrFollowerService(engine, remoteClusters, () => cluster.masterNodeId === cluster.localNode.id);
    engine.setIlmCcrUnfollowHandler(async (indexName) => {
        if (engine.getIndex(indexName).state !== "closed")
            await engine.closeIndex(indexName);
        try {
            await ccrFollowers.unfollow(indexName);
        }
        finally {
            if (engine.getIndex(indexName).state === "closed")
                await engine.openIndex(indexName);
        }
    });
    engine.setIlmShrinkPrepareHandler(async (indexName) => {
        const metadata = engine.getIndex(indexName);
        const nodes = eligibleDataNodes(engine, cluster);
        if (nodes.length === 0)
            return false;
        const assignments = engine.getShardAllocationAssignments();
        const currentPlan = shardAllocationPlan(engine, cluster, [metadata], nodes, assignments);
        const currentShards = currentPlan.get(indexName);
        let commonNodes: Set<string> | undefined;
        for (const copies of currentShards?.values() ?? []) {
            const shardNodes = new Set(copies.flatMap((copy) => copy.node && copy.state === "STARTED" ? [copy.node.id] : []));
            commonNodes = commonNodes === undefined
                ? shardNodes
                : new Set([...commonNodes].filter((nodeId) => shardNodes.has(nodeId)));
        }
        if (commonNodes && commonNodes.size > 0)
            return true;
        for (const node of nodes) {
            const candidateMetadata = {
                ...metadata,
                settings: {
                    ...metadata.settings,
                    "index.routing.allocation.require._id": node.id,
                    "index.routing.allocation.total_shards_per_node": null,
                },
            };
            const candidatePlan = shardAllocationPlan(engine, cluster, [candidateMetadata], nodes, assignments);
            const candidateShards = candidatePlan.get(indexName);
            const canHostEveryShard = [...Array(engine.shardCount(indexName)).keys()].every((shard) => candidateShards?.get(shard)?.some((copy) => copy.node?.id === node.id) === true);
            if (!canHostEveryShard)
                continue;
            await engine.putSettings(indexName, {
                "index.routing.allocation.require._id": node.id,
                "index.routing.allocation.total_shards_per_node": null,
            });
            return false;
        }
        return false;
    });
    const context: HttpContext = {
        engine,
        cluster,
        configPath,
        interNodeTlsEnabled: transportTls.enabled,
        secureSettings: new Map(),
        remoteClusters,
        ccrFollowers,
        securityEnabled,
        pkiRealms: [],
        oidcRealms: [],
        samlRealms: [],
        enrollmentEnabled: false,
        httpTlsMaterial: tls,
        transportTlsMaterial: transportTls,
        tlsCertificates,
        maxRequestBytes: options.maxRequestBytes ?? 100 * 1024 * 1024,
        esqlExternalAllowedEndpointHosts,
        esqlExternalSchemaMaxFields,
        httpConnections: { currentOpen: 0, totalOpened: 0 },
        nodeUsage: { since: Date.now(), restActions: new Map() },
        allocationNodeIds: new Set(cluster.nodes().map((node) => node.id)),
        shardRecoveries: new Map(),
        sqlCursors: new Map(),
        sqlAsyncSearches: new Map(),
        eqlAsyncSearches: new Map(),
        inboundEqlTransportTasks: new Map(),
        esqlAsyncQueries: new Map(),
        knnEvalTasks: new Map(),
        reindexTasks: new Map(),
        byQueryTasks: new Map(),
        migrationReindexStatuses: new Map(),
        enrichTasks: new Map(),
        snapshots: new SnapshotRepositoryService(engine, options.pathRepo ?? [resolve(options.dataPath ?? "./data", "repositories")]),
    };
    inboundEqlRequestContext = context;
    const configuredElasticPassword = options.elasticPassword ?? process.env.ELASTICSEARCH_PASSWORD;
    const closeServices = async () => {
        try {
            await Promise.all([context.ccrFollowers.close(), context.remoteClusters.close()]);
        } finally {
            try {
                await cluster.close();
            } finally {
                await engine.close();
            }
        }
    };
    try {
        if (context.securityEnabled && configuredElasticPassword !== undefined && configuredElasticPassword.length < 6) {
            throw new Error("ELASTICSEARCH_PASSWORD must be at least 6 characters long");
        }
        const secureSettingsPassword = options.secureSettingsPassword
            ?? process.env.ELASTICSEARCH_TS_KEYSTORE_PASSWORD
            ?? process.env.ES_KEYSTORE_PASSPHRASE
            ?? "";
        const initialSecureSettings = await reloadSecureSettingsOnLocalNode(context, secureSettingsPassword);
        const initialSecureSettingsError = asObject(initialSecureSettings.reload_exception);
        if (initialSecureSettingsError) {
            const reason = typeof initialSecureSettingsError.reason === "string" ? initialSecureSettingsError.reason : "secure settings could not be loaded";
            if (reason !== "secure settings keystore was not found in the configured directory") throw new Error(reason);
        }
        context.pkiRealms = context.securityEnabled ? await loadPkiRealms(configPath, context.secureSettings) : [];
        context.oidcRealms = context.securityEnabled ? await loadOidcRealms(configPath, context.secureSettings) : [];
        context.samlRealms = context.securityEnabled ? await loadSamlRealms(configPath, context.secureSettings) : [];
        context.enrollmentEnabled = context.securityEnabled ? await loadEnrollmentEnabled(configPath) : false;
        await context.remoteClusters.start();
        context.ccrFollowers.start();
    }
    catch (error) {
        await closeServices();
        throw error;
    }
    const bootstrapElasticPassword = configuredElasticPassword ?? randomBytes(24).toString("base64url");
    let securityBootstrapRunning = false;
    let lastSecurityBootstrapErrorAt = 0;
    const initializeSecurity = async () => {
        if (securityBootstrapRunning || context.cluster.masterNodeId !== context.cluster.localNode.id)
            return;
        securityBootstrapRunning = true;
        try {
            await context.engine.initializeSecurityInternalToken();
            if (!context.securityEnabled)
                return;
            if (!context.engine.hasSecurityRole("superuser")) {
                await context.engine.putSecurityRole("superuser", {
                    cluster: ["all"],
                    indices: [{ names: ["*"], privileges: ["all"] }],
                    applications: [{ application: "*", privileges: ["*"], resources: ["*"] }],
                    run_as: ["*"],
                }, true);
            }
            if (!context.engine.hasSecurityUser("elastic")) {
                const result = await context.engine.putSecurityUser("elastic", {
                    password: bootstrapElasticPassword,
                    roles: ["superuser"],
                });
                if (result.created && configuredElasticPassword === undefined) {
                    console.info(`Created the initial [elastic] user. Password: ${bootstrapElasticPassword}`);
                }
            }
        }
        finally {
            securityBootstrapRunning = false;
        }
    };
    try {
        await initializeSecurity();
    }
    catch (error) {
        lastSecurityBootstrapErrorAt = Date.now();
        console.error(context.securityEnabled
            ? "Security bootstrap is waiting for a cluster coordinator"
            : "Internal cluster authentication is waiting for a cluster coordinator", error);
    }
    const handleRequest = (request: IncomingMessage, response: ServerResponse<IncomingMessage>) => {
        void withElasticInferenceRequestHeaders(request.headers, async () => {
            try {
                const method = (request.method ?? "GET").toUpperCase();
                const requestUrl = new URL(request.url ?? "/", "http://localhost");
                const pathname = requestUrl.pathname;
                if (!pathname.startsWith("/_internal/"))
                    setResponseFormatting(response, requestUrl);
                if (request.headers[FORWARDED_HEADER] !== "1") {
                    const action = `${method} ${pathname}`;
                    context.nodeUsage.restActions.set(action, (context.nodeUsage.restActions.get(action) ?? 0) + 1);
                }
                const masterNodeId = context.cluster.masterNodeId;
                if (request.headers[FORWARDED_HEADER] !== "1"
                    && !isNodeLocalRequest(request)
                    && masterNodeId !== undefined
                    && masterNodeId !== context.cluster.localNode.id) {
                    const master = context.cluster.nodeById(masterNodeId);
                    if (master) {
                        if (method === "POST" && /^\/_nodes(?:\/[^/]+)?\/reload_secure_settings$/.test(pathname) && !master.httpTls) {
                            throw badRequest("secure settings password forwarding requires HTTP TLS on the cluster coordinator");
                        }
                        forwardRequest(master, request, response);
                        return;
                    }
                }
                const principal = await authenticateRequest(context, request, response);
                await authorizeRequest(context, request, principal);
                if (method !== "GET" && method !== "HEAD")
                    await reconcileClusterShardAllocations(context);
                if (await forwardDocumentWriteToPrimary(context, request, response))
                    return;
                if (request.headers[PRIMARY_FORWARDED_HEADER] === "1") {
                    await context.engine.reconcileLocalShardCopies(localShardCopies(context.engine, context.cluster));
                }
                const dispatchWithIngestSecurityContext = () => context.engine.withIngestSecurityContext({
                    securityEnabled: context.securityEnabled,
                    ...(principal === undefined ? {} : { principal }),
                }, () => dispatch(context, request, response, principal));
                if (context.securityEnabled && principal && principal.authenticationType !== "internal") {
                    await context.engine.withIndexReadAuthorization((selector, indices, privilege) => authorizeResolvedIndexRead(context, principal, selector, indices, privilege), principalIdentity(principal), dispatchWithIngestSecurityContext);
                }
                else {
                    await dispatchWithIngestSecurityContext();
                }
            }
            catch (error) {
                if (response.headersSent) {
                    response.destroy(error instanceof Error ? error : undefined);
                    return;
                }
                if (error instanceof ApiError)
                    sendJson(response, error.statusCode, error.toResponse());
                else {
                    const cause = { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
                    sendJson(response, 500, { error: { root_cause: [cause], ...cause }, status: 500 });
                }
            }
        });
    };
    const server = tls.enabled
        ? createHttpsServer({ key: tls.key, cert: tls.cert }, handleRequest)
        : createHttpServer(handleRequest);
    server.on("connection", (socket) => {
        context.httpConnections.currentOpen += 1;
        context.httpConnections.totalOpened += 1;
        socket.once("close", () => {
            context.httpConnections.currentOpen = Math.max(0, context.httpConnections.currentOpen - 1);
        });
    });
    server.requestTimeout = 30_000;
    server.keepAliveTimeout = 5_000;
    let allocationReconciliationTask: Promise<void> | undefined;
    let lastAllocationReconciliationErrorAt = 0;
    const allocationReconciliationTimer = setInterval(() => {
        if (allocationReconciliationTask)
            return;
        allocationReconciliationTask = (async () => {
            await reconcileClusterShardAllocations(context);
            await engine.reconcileLocalShardCopies(localShardCopies(engine, cluster));
        })()
            .catch((error) => {
            const now = Date.now();
            if (now - lastAllocationReconciliationErrorAt >= 10_000) {
                lastAllocationReconciliationErrorAt = now;
                console.error("Shard allocation reconciliation failed", error);
            }
        })
            .finally(() => {
            allocationReconciliationTask = undefined;
        });
    }, 1_000);
    allocationReconciliationTimer.unref();
    const securityBootstrapTimer = setInterval(() => {
        if (securityBootstrapRunning)
            return;
        void initializeSecurity().catch((error) => {
            const now = Date.now();
            if (now - lastSecurityBootstrapErrorAt >= 10_000) {
                lastSecurityBootstrapErrorAt = now;
                console.error(context.securityEnabled
                    ? "Security bootstrap is waiting for a cluster coordinator"
                    : "Internal cluster authentication is waiting for a cluster coordinator", error);
            }
        });
    }, 1_000);
    securityBootstrapTimer.unref();
    let transformRunnerRunning = false;
    let lastTransformRunnerErrorAt = 0;
    const transformRunnerTimer = setInterval(() => {
        if (transformRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getTransformUpgradeMode())
            return;
        transformRunnerRunning = true;
        void (async () => {
            for (const transform of engine.getDueDataTransforms()) {
                try {
                    await engine.executeDataTransform(transform.id);
                }
                catch (error) {
                    const now = Date.now();
                    if (now - lastTransformRunnerErrorAt >= 10_000) {
                        lastTransformRunnerErrorAt = now;
                        console.error(`Data transform [${transform.id}] failed`, error);
                    }
                }
            }
        })()
            .finally(() => {
            transformRunnerRunning = false;
        });
    }, 1_000);
    transformRunnerTimer.unref();
    let rollupRunnerRunning = false;
    let lastRollupRunnerErrorAt = 0;
    const rollupRunnerTimer = setInterval(() => {
        if (rollupRunnerRunning || cluster.masterNodeId !== cluster.localNode.id)
            return;
        rollupRunnerRunning = true;
        void (async () => {
            for (const job of engine.getDueRollupJobs()) {
                try {
                    await engine.executeRollupJob(job.id);
                }
                catch (error) {
                    const now = Date.now();
                    if (now - lastRollupRunnerErrorAt >= 10_000) {
                        lastRollupRunnerErrorAt = now;
                        console.error("Rollup job [" + job.id + "] failed", error);
                    }
                }
            }
        })().finally(() => {
            rollupRunnerRunning = false;
        });
    }, 1_000);
    rollupRunnerTimer.unref();
    let mlDatafeedRunnerRunning = false;
    let lastMlDatafeedRunnerErrorAt = 0;
    const mlDatafeedRunnerTimer = setInterval(() => {
        if (mlDatafeedRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getMlUpgradeMode())
            return;
        const datafeeds = engine.getDueMlDatafeeds();
        if (datafeeds.length === 0)
            return;
        mlDatafeedRunnerRunning = true;
        void (async () => {
            for (const datafeed of datafeeds) {
                try {
                    await engine.executeMlDatafeed(datafeed.id);
                }
                catch (error) {
                    const now = Date.now();
                    if (now - lastMlDatafeedRunnerErrorAt >= 10_000) {
                        lastMlDatafeedRunnerErrorAt = now;
                        console.error("ML datafeed [" + datafeed.id + "] search failed", error);
                    }
                }
            }
        })().finally(() => {
            mlDatafeedRunnerRunning = false;
        });
    }, 1_000);
    mlDatafeedRunnerTimer.unref();
    let watcherRunnerRunning = false;
    let lastWatcherRunnerErrorAt = 0;
    const watcherAttempts = new Map();
    const watcherRunnerTimer = setInterval(() => {
        if (watcherRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getWatcherServiceState() !== "started")
            return;
        watcherRunnerRunning = true;
        void (async () => {
            for (const watch of engine.getDueWatchers()) {
                const now = Date.now();
                const previous = watcherAttempts.get(watch.id);
                if (previous?.version === watch.version && previous.next > now)
                    continue;
                watcherAttempts.set(watch.id, { version: watch.version, next: nextWatcherExecution(watch.watch, now) });
                try {
                    await executeWatcher(engine, watch, {
                        recordExecution: true,
                        reschedule: true,
                        nodeId: cluster.localNode.id,
                        triggerData: {
                            type: "schedule",
                            scheduled_time: new Date(watch.next_run_at ?? Date.now()).toISOString(),
                        },
                    });
                    watcherAttempts.delete(watch.id);
                }
                catch (error) {
                    const now = Date.now();
                    try {
                        await engine.recordWatcherExecution(watch.id, {
                            conditionMet: true,
                            actions: {},
                            failed: true,
                            nextRunAt: nextWatcherExecution(watch.watch, now),
                            now,
                        });
                    }
                    catch {
                        // Keep the coordinator runner alive if the failed watch cannot be recorded.
                    }
                    if (now - lastWatcherRunnerErrorAt >= 10_000) {
                        lastWatcherRunnerErrorAt = now;
                        console.error(`Watcher [${watch.id}] execution failed`, error);
                    }
                }
            }
        })()
            .finally(() => {
            watcherRunnerRunning = false;
        });
    }, 1_000);
    watcherRunnerTimer.unref();
    let ilmRunnerRunning = false;
    let lastIlmRunnerErrorAt = 0;
    const ilmRunnerTimer = setInterval(() => {
        if (ilmRunnerRunning || cluster.masterNodeId !== cluster.localNode.id)
            return;
        ilmRunnerRunning = true;
        void engine.runIlmIteration()
            .catch((error) => {
            const now = Date.now();
            if (now - lastIlmRunnerErrorAt >= 10_000) {
                lastIlmRunnerErrorAt = now;
                console.error("Index lifecycle management iteration failed", error);
            }
        })
            .finally(() => {
            ilmRunnerRunning = false;
        });
    }, 1_000);
    ilmRunnerTimer.unref();
    let dataStreamLifecycleRunnerRunning = false;
    let lastDataStreamLifecycleRunnerErrorAt = 0;
    let dataStreamLifecyclePollInterval = 0;
    let nextDataStreamLifecycleRunAt = 0;
    const dataStreamLifecycleRunnerTimer = setInterval(() => {
        if (dataStreamLifecycleRunnerRunning || cluster.masterNodeId !== cluster.localNode.id)
            return;
        const configuredInterval = ilmDurationMilliseconds(engine.getEffectiveClusterSetting("data_streams.lifecycle.poll_interval"));
        const pollInterval = configuredInterval !== undefined && configuredInterval >= 1_000 ? configuredInterval : 5 * 60_000;
        if (pollInterval !== dataStreamLifecyclePollInterval) {
            dataStreamLifecyclePollInterval = pollInterval;
            nextDataStreamLifecycleRunAt = 0;
        }
        const now = Date.now();
        if (now < nextDataStreamLifecycleRunAt)
            return;
        nextDataStreamLifecycleRunAt = now + pollInterval;
        dataStreamLifecycleRunnerRunning = true;
        void engine.runDataStreamLifecycleIteration()
            .catch((error) => {
            const failedAt = Date.now();
            if (failedAt - lastDataStreamLifecycleRunnerErrorAt >= 10_000) {
                lastDataStreamLifecycleRunnerErrorAt = failedAt;
                console.error("Data stream lifecycle iteration failed", error);
            }
        })
            .finally(() => {
            dataStreamLifecycleRunnerRunning = false;
        });
    }, 1_000);
    dataStreamLifecycleRunnerTimer.unref();
    let slmRunnerRunning = false;
    let lastSlmRunnerErrorAt = 0;
    let slmRetentionSchedule = "";
    let nextSlmRetentionAt = 0;
    const slmRunnerTimer = setInterval(() => {
        if (slmRunnerRunning || cluster.masterNodeId !== cluster.localNode.id)
            return;
        slmRunnerRunning = true;
        void (async () => {
            for (const policy of engine.getDueSlmPolicies()) {
                try {
                    await executeSlmPolicy(context, policy.name, { scheduled: true });
                }
                catch (error) {
                    const now = Date.now();
                    if (now - lastSlmRunnerErrorAt >= 10_000) {
                        lastSlmRunnerErrorAt = now;
                        console.error(`Snapshot lifecycle policy [${policy.name}] failed`, error);
                    }
                }
            }
            if (engine.getSlmOperationMode() !== "RUNNING")
                return;
            const configuredSchedule = engine.getEffectiveClusterSetting("slm.retention_schedule");
            const schedule = typeof configuredSchedule === "string" ? configuredSchedule : "0 30 1 * * ?";
            if (schedule !== slmRetentionSchedule) {
                slmRetentionSchedule = schedule;
                nextSlmRetentionAt = nextSlmExecution(schedule);
            }
            const now = Date.now();
            if (now >= nextSlmRetentionAt) {
                nextSlmRetentionAt = nextSlmExecution(schedule, now);
                await executeSlmRetention(context);
            }
        })()
            .catch((error) => {
            const now = Date.now();
            if (now - lastSlmRunnerErrorAt >= 10_000) {
                lastSlmRunnerErrorAt = now;
                console.error("Snapshot lifecycle management iteration failed", error);
            }
        })
            .finally(() => {
            slmRunnerRunning = false;
        });
    }, 1_000);
    slmRunnerTimer.unref();
    server.on("listening", () => {
        const address = server.address();
        if (typeof address === "object" && address)
            cluster.setHttpPort(address.port);
    });
    let cleanup;
    const closeResources = () => {
        clearInterval(allocationReconciliationTimer);
        clearInterval(securityBootstrapTimer);
        clearInterval(transformRunnerTimer);
        clearInterval(rollupRunnerTimer);
        clearInterval(mlDatafeedRunnerTimer);
        clearInterval(watcherRunnerTimer);
        clearInterval(ilmRunnerTimer);
        clearInterval(dataStreamLifecycleRunnerTimer);
        clearInterval(slmRunnerTimer);
        ccrRestoreSources.close();
        cleanup ??= (async () => {
            try {
                if (allocationReconciliationTask)
                    await allocationReconciliationTask;
            } finally {
                await closeServices();
            }
        })();
        return cleanup;
    };
    server.on("close", () => {
        void closeResources().catch(() => undefined);
    });
    server.on("error", () => {
        if (!server.listening)
            void closeResources().catch(() => undefined);
    });
    const closeHttpServer = server.close.bind(server);
    server.close = ((callback) => {
        closeHttpServer((error) => {
            void closeResources().then(() => callback?.(error), (cleanupError: Error|undefined) => callback?.(cleanupError instanceof Error ? cleanupError : new Error("server resources could not be closed")));
        });
        return server;
    });
    return server;
}

export async function listenElasticsearchServer(options: ElasticsearchServerOptions = {}): Promise<ElasticsearchHttpServer> {
    const server = await createElasticsearchServer(options);
    const host = options.host ?? "127.0.0.1";
    const port = options.port ?? 9200;
    await new Promise<void>((resolve, reject) => {
        const failed = (error: Error) => server.close(() => reject(error));
        server.once("error", failed);
        try {
            server.listen(port, host, () => {
                server.off("error", failed);
                resolve();
            });
        } catch (error) {
            server.close(() => reject(error));
        }
    });
    return server;
}
