import { randomBytes, randomUUID } from "node:crypto";
import { createServer as createHttpServer, request as httpRequest, type ClientRequest, type IncomingMessage, type RequestOptions, type Server as HttpServer, type ServerResponse } from "node:http";
import { createServer as createHttpsServer, request as httpsRequest, type Server as HttpsServer } from "node:https";
import { resolve } from "node:path";
import { createSecureContext } from "node:tls";
import { encode as encodeCbor } from "cbor2";
import { encode as encodeSmile } from "smile-js";
import { stringify as stringifyYaml } from "yaml";
import { ClusterMembership, type ClusterNodeInfo } from "../core/cluster.js";
import { assignmentsFromPlan, planShardAllocations, type ShardCopyAllocation, type ShardAllocationPlan } from "../core/allocation.js";
import { configuredRemoteClusters, remoteClusterInfo } from "../core/remote-clusters.js";
import { RemoteClusterConnections } from "../core/remote-cluster-connections.js";
import { CcrFollowerService } from "../core/ccr-follower.js";
import { ccrRetentionLeaseId } from "../core/ccr-retention-transport.js";
import { analyzedTokens } from "../core/analysis.js";
import { compareSearchSortValues, matchesQuery, moreLikeThisReferenceIndices, reduceAggregations, supportsAggregationShardReduction } from "../core/query.js";
import { GROK_PATTERNS, matchGrokPattern } from "../core/grok.js";
import { ApiError, badRequest, conflict, notFound } from "../core/errors.js";
import { safePathSegments, setSafePathValue } from "../core/safe-path.js";
import { ElasticsearchEngine, type AliasAction, type DataStreamModifyAction, type DocumentResult, type IndexTransform, type LocalShardCopy, type QueryDocumentSnapshot, type ShardRecoveryDescriptor, type ShardRecoveryPage, type WriteOptions } from "../core/engine.js";
import { primaryShardCount, shardsForRouting } from "../core/routing.js";
import { combineRankEvaluationScores, evaluateRankMetric, type RankEvaluationMetricName, type RankEvaluationRating } from "../core/rank-eval.js";
import {
  compileSqlQuery,
  matchesSqlPredicate,
  parseSqlQuery,
  sqlAggregateReference,
  sqlPlanAggregates,
  sqlProjectionFields,
  type SqlExpression,
  type SqlPlan,
  type SqlProjection,
} from "../core/sql.js";
import { executeEsql, type EsqlResult, validateEsqlQuerySyntax } from "../core/esql.js";
import { encodeEsqlArrow } from "./esql-arrow.js";
import {
  loadEsqlExternalAllowedEndpointHosts,
  readEsqlS3Dataset,
  validateAllowedEndpointHosts,
} from "../core/esql-federation.js";
import {
  executeEql,
  isEqlSequenceQuery,
  prepareEqlSearchRequest,
  type EqlSearchOptions,
  type EqlSearchResult,
  type EqlSearchShardData,
  type EqlShardFailure,
  validateEqlQuery,
} from "../core/eql.js";
import { SnapshotRepositoryService } from "../core/snapshots.js";
import { nextSlmExecution } from "../core/slm.js";
import { captureNodeHotThreads, type NodeHotThreadsOptions } from "../core/hot-threads.js";
import { formatIlmDuration, ilmDurationMilliseconds } from "../core/ilm.js";
import {
  dataStreamLifecycleResponse,
  dataStreamRolloverConditionsForExplain,
  globalRetentionResponse,
  parseDataStreamRolloverConditions,
} from "../core/data-stream-lifecycle.js";
import { normalizeDownsampleConfiguration } from "../core/downsampling.js";
import { createWatcherRecord, nextWatcherExecution } from "../core/watcher.js";
import { executeWatcher, matchesWatcherQuery, redactWatcherSecrets, watcherQueryRecord, watcherRecordResponse } from "../core/watcher-runtime.js";
import { structureFieldValues, structureMessages, structureRecords, structureText, type TextStructureFormat, type TextStructureOptions } from "../core/text-structure.js";
import { SNAPSHOT_FEATURE_STATES } from "../core/feature-states.js";
import { isValidSecurityApplicationName, isValidSecurityApplicationPrivilegeName, normalizeSecurityApplicationPrivilege, normalizeSecurityRole } from "../core/security.js";
import { executePainlessScript, PAINLESS_EXECUTION_CONTEXTS, scriptContextResponse, scriptLanguageResponse, type PainlessExecutionContext } from "../core/painless.js";
import { rollupAggregations, rollupFieldCapabilities } from "../core/rollup.js";
import {
  deriveMlAnomalyInfluencers,
  estimateMlAnomalyModelMemory,
  mlDatafeedAggregationRecords,
  sortMlAnomalyRecords,
} from "../core/ml-anomaly.js";
import { searchSecurityRecords, validateDocumentSecurityQuery, type SecurityQueryRecord } from "../core/security-query.js";
import { parseFieldGrant, type FieldGrant, type IndexReadPolicy } from "../core/index-read-policy.js";
import { loadTlsMaterial, tlsCertificateInfo, type TlsCertificateInfo } from "./tls.js";
import { authenticatePkiCertificateChain, loadPkiRealms, type PkiRealmDefinition } from "../core/pki.js";
import {
  certificateAuthorities,
  certificateDerBase64,
  loadEnrollmentEnabled,
  parseCertificates,
  privateKeyDerBase64,
  privateKeyMatchesCertificate,
} from "../core/enrollment.js";
import {
  authenticateOidcResponse,
  buildOidcLogoutRedirect,
  loadOidcRealms,
  OidcAuthenticationError,
  oidcUserFromClaims,
  prepareOidcAuthentication,
  selectOidcRealm,
  type OidcRealmDefinition,
} from "../core/oidc.js";
import {
  authenticateSamlResponse,
  buildSamlLogoutRedirect,
  completeSamlLogout,
  invalidateSamlSession,
  loadSamlRealms,
  prepareSamlAuthentication,
  SamlAuthenticationError,
  samlServiceProviderMetadata,
  selectSamlRealms,
  type SamlRealmDefinition,
} from "../core/saml.js";
import type { TlsMaterial } from "./tls.js";
import { readSecureSettingsKeystore } from "../core/secure-settings.js";
import { dispatchPrometheusRequest } from "./prometheus.js";
import { dispatchInferenceRequest } from "./inference.js";
import { dispatchMvtRequest } from "./mvt.js";
import { BUILT_IN_SERVICE_ACCOUNTS } from "../core/security-service-accounts.js";
import { mlTrainedModelResponse } from "../core/ml-trained-model.js";
import type { TermVectorOptions } from "../core/termvectors.js";
import type {
  DocumentSource,
  ShardAllocationAssignment,
  ShardPrimaryTermUpdate,
  IndexDefinition,
  IndexMetadata,
  IndexTemplateDefinition,
  LegacyIndexTemplateDefinition,
  ComponentTemplateDefinition,
  IngestPipelineDefinition,
  SearchApplicationDefinition,
  SearchApplicationTemplateDefinition,
  SearchRequest,
  SearchResult,
  SynonymRuleDefinition,
  EsqlResourceDefinition,
  EsqlResourceKind,
  EnrichPolicyDefinition,
  EnrichPolicyType,
  SecurityApiKeyRecord,
  SecurityApplicationPrivilegeDefinition,
  SecurityRoleDefinition,
  SecurityUserProfileRecord,
  ConnectorRecord,
  ConnectorSyncJobRecord,
  WatcherRecord,
} from "../core/types.js";

export interface ElasticsearchServerOptions {
  dataPath?: string;
  configPath?: string;
  inferenceEncryptionKey?: string;
  esqlExternalAllowedEndpointHosts?: string[];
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

interface AuthenticatedPrincipal {
  username: string;
  roles: string[];
  full_name?: string | null;
  email?: string | null;
  metadata: Record<string, unknown>;
  roleDefinitions: SecurityRoleDefinition[];
  limitedBy?: SecurityRoleDefinition[];
  apiKey?: Omit<SecurityApiKeyRecord, "secretHash">;
  serviceAccount?: { namespace: string; service: string; tokenName: string };
  token?: { type: "access_token"; managed_by: "elasticsearch" };
  authenticationRealm?: { name: string; type: string };
  lookupRealm?: { name: string; type: string };
  authenticationType: "realm" | "api_key" | "bearer" | "service_account" | "internal";
}

type TokenIssuingPrincipal = Omit<AuthenticatedPrincipal, "authenticationType"> & {
  authenticationType: "realm" | "api_key" | "bearer";
};

type SecurityGrantPrincipal = Omit<AuthenticatedPrincipal, "authenticationType"> & {
  authenticationType: AuthenticatedPrincipal["authenticationType"];
};

interface SqlColumn {
  name: string;
  type: string;
  projection: SqlProjection;
}

interface SqlCursorContext {
  columns: SqlColumn[];
  plan: SqlPlan;
  ownerUsername?: string;
  fetchSize: number;
  rowsReturned: number;
  maxRows: number;
  fieldMultiValueLeniency: boolean;
  remainingRows?: unknown[][];
  distributed?: SqlDistributedCursorState;
  expiresAt?: number;
}

interface SqlShardScrollState {
  index: string;
  shard: number;
  node: ClusterNodeInfo;
  primary: boolean;
  scrollId?: string;
  total: number;
  fetched: number;
  hits: SearchResult["hits"]["hits"];
  position: number;
  active: boolean;
}

interface SqlDistributedCursorState {
  shards: SqlShardScrollState[];
  offsetRemaining: number;
  totalHits: number;
  totalShards: number;
  failedShards: number;
  allowPartial: boolean;
  pageTimeout: unknown;
  sort: unknown;
}

interface SqlAsyncContext {
  id: string;
  ownerUsername?: string;
  columns: SqlColumn[];
  rows: unknown[][];
  cursor?: string;
  columnar: boolean;
  isRunning: boolean;
  isPartial: boolean;
  isStopped: boolean;
  startTime: number;
  completionTime?: number;
  expiresAt: number;
  keepAlive: number;
  error?: { type: string; reason: string };
  errorStatusCode?: number;
  completion: Promise<void>;
  complete: () => void;
}

interface EsqlAsyncContext {
  id: string;
  ownerUsername?: string;
  query: string;
  isRunning: boolean;
  isStopped: boolean;
  keepOnCompletion: boolean;
  columnar: boolean;
  dropNullColumns: boolean;
  keepAlive: number;
  startTime: number;
  completionTime?: number;
  expiresAt: number;
  result?: EsqlResult;
  error?: { type: string; reason: string };
  errorStatusCode?: number;
  completion: Promise<void>;
  complete: () => void;
}

interface EnrichTaskContext {
  id: string;
  name: string;
  phase: "SCHEDULED" | "RUNNING" | "COMPLETE" | "FAILED";
  startTime: number;
  completionTime?: number;
  completion: Promise<void>;
  complete: () => void;
  error?: { type: string; reason: string };
}

interface EqlAsyncContext {
  id: string;
  ownerUsername?: string;
  indices: string;
  options: EqlSearchOptions;
  isRunning: boolean;
  isStopped: boolean;
  startTime: number;
  expiresAt: number;
  keepAlive: number;
  result?: EqlSearchResult;
  error?: { type: string; reason: string };
  completionStatus?: number;
  completionTime?: number;
  completion: Promise<void>;
  complete: () => void;
}

interface ReindexProgress {
  batches: number;
  created: number;
  deleted: number;
  noops: number;
  requests_per_second: number;
  retries: { bulk: number; search: number };
  throttled_millis: number;
  throttled_until_millis: number;
  total: number;
  updated: number;
  version_conflicts: number;
  failures: Array<Record<string, unknown>>;
  cancelled?: string;
  slice_id?: number;
  slices?: Array<Record<string, unknown>>;
}

interface ReindexTaskContext {
  id: string;
  taskId: string;
  sourceIndex: string;
  destinationIndex: string;
  description: string;
  opType: "index" | "create";
  pipeline?: string;
  documents: Array<{ _index: string; _id: string; _source: DocumentSource; _routing?: string }>;
  startTime: number;
  running: boolean;
  cancelled: boolean;
  progress: ReindexProgress;
  throttleWaiters: Set<() => void>;
  result?: Record<string, unknown>;
  error?: { type: string; reason: string };
  completion: Promise<void>;
  complete: () => void;
  expiresAt: number;
  retainResult: boolean;
  resultPersisted: boolean;
}

interface ByQueryTaskContext {
  id: string;
  taskId: string;
  operation: "update" | "delete";
  indexPattern: string;
  description: string;
  documents: QueryDocumentSnapshot[];
  partial: Record<string, unknown>;
  script?: { source: string; params: Record<string, unknown> };
  pipeline?: string;
  parentTaskId?: string;
  parent?: ByQueryTaskContext;
  sliceId?: number;
  children?: ByQueryTaskContext[];
  conflicts: "abort" | "proceed";
  maxDocs: number;
  scrollSize: number;
  startTime: number;
  running: boolean;
  cancelled: boolean;
  processed: number;
  progress: ReindexProgress;
  throttleWaiters: Set<() => void>;
  result?: Record<string, unknown>;
  error?: { type: string; reason: string };
  completion: Promise<void>;
  complete: () => void;
  expiresAt: number;
  retainResult: boolean;
  resultPersisted: boolean;
}

interface KnnEvalTaskContext {
  id: string;
  taskId: string;
  startTime: number;
  description: string;
  response: Record<string, unknown>;
  expiresAt: number;
}

interface TaskSnapshot {
  id: number;
  taskId: string;
  node: ClusterNodeInfo;
  action: string;
  description: string;
  startTime: number;
  cancellable: boolean;
  cancelled: boolean;
  completion?: Promise<void>;
  isRunning: () => boolean;
  cancel?: () => boolean;
  status?: () => ReindexProgress;
  response?: () => Record<string, unknown> | undefined;
  error?: () => { type: string; reason: string } | undefined;
  persistentResult?: boolean;
  parentTaskId?: string;
}

interface RequestContext {
  engine: ElasticsearchEngine;
  cluster: ClusterMembership;
  configPath: string;
  interNodeTlsEnabled: boolean;
  secureSettings: Map<string, Buffer>;
  remoteClusters: RemoteClusterConnections;
  ccrFollowers: CcrFollowerService;
  securityEnabled: boolean;
  pkiRealms: PkiRealmDefinition[];
  oidcRealms: OidcRealmDefinition[];
  samlRealms: SamlRealmDefinition[];
  enrollmentEnabled: boolean;
  httpTlsMaterial: TlsMaterial;
  transportTlsMaterial: TlsMaterial;
  tlsCertificates: TlsCertificateInfo[];
  maxRequestBytes: number;
  esqlExternalAllowedEndpointHosts: string[];
  httpConnections: { currentOpen: number; totalOpened: number };
  nodeUsage: { since: number; restActions: Map<string, number> };
  allocationSyncKey?: string;
  allocationSyncPromise?: Promise<void>;
  localShardSyncKey?: string;
  localShardSyncPromise?: Promise<void>;
  shardRecoveries: Map<string, ShardRecoveryStatus>;
  sqlCursors: Map<string, SqlCursorContext>;
  sqlAsyncSearches: Map<string, SqlAsyncContext>;
  esqlAsyncQueries: Map<string, EsqlAsyncContext>;
  eqlAsyncSearches: Map<string, EqlAsyncContext>;
  knnEvalTasks: Map<string, KnnEvalTaskContext>;
  reindexTasks: Map<string, ReindexTaskContext>;
  byQueryTasks: Map<string, ByQueryTaskContext>;
  migrationReindexStatuses: Map<string, Record<string, unknown>>;
  enrichTasks: Map<string, EnrichTaskContext>;
  snapshots: SnapshotRepositoryService;
}

interface ShardRecoveryNode {
  id: string;
  name: string;
  host: string;
  transportAddress: string;
}

interface ShardRecoveryStatus {
  index: string;
  shard: number;
  copy: number;
  recoveryId: string;
  type: "PEER" | "LOCAL_SHARDS";
  stage: "INIT" | "INDEX" | "TRANSLOG" | "FINALIZE" | "DONE" | "FAILURE";
  primary: boolean;
  startTimeInMillis: number;
  stopTimeInMillis?: number;
  source: ShardRecoveryNode;
  target: ShardRecoveryNode;
  totalBytes: number;
  recoveredBytes: number;
  totalDocuments: number;
  recoveredDocuments: number;
  translogOperations: number;
  failureReason?: string;
}

const ELASTICSEARCH_VERSION_INFO = Object.freeze({
  number: "9.6.0",
  build_flavor: "default",
  minimum_wire_compatibility_version: "8.19.0",
  minimum_index_compatibility_version: "8.0.0-beta1",
});

const XPACK_FEATURE_NAMES = [
  "aggregate_metric", "analytics", "archive", "ccr", "columnar", "data_streams", "data_tiers", "enrich",
  "enterprise_search", "eql", "esql", "graph", "gpu_vector_indexing", "ilm", "logstash", "logsdb",
  "logsdb_columnar", "ml", "monitoring", "rollup", "runtime_fields", "searchable_snapshots", "security",
  "slm", "spatial", "sql", "transform", "universal_profiling", "voting_only", "watcher",
] as const;

const XPACK_IMPLEMENTED_FEATURES = new Set<string>([
  "data_streams", "data_tiers", "enrich", "eql", "esql", "graph", "ilm", "monitoring", "searchable_snapshots",
  "security", "slm", "spatial", "sql", "transform", "voting_only", "watcher",
]);


const STREAM_TYPES = ["logs", "logs.otel", "logs.ecs"] as const;

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function wildcardMatch(pattern: string, value: string): boolean {
  if (pattern === "*" || pattern === "_all") return true;
  const source = [...pattern].map((character) => character === "*"
    ? ".*"
    : character === "?"
      ? "."
      : ".+^${}()|[]\\".includes(character) ? `\\${character}` : character).join("");
  const expression = new RegExp(`^${source}$`);
  return expression.test(value);
}

function queryBooleanParameter(url: URL, name: string, defaultValue: boolean): boolean {
  const value = url.searchParams.get(name);
  if (value === null) return defaultValue;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest(`[${name}] must be a boolean`);
}

function resolvePainlessUpdateScript(
  engine: ElasticsearchEngine,
  value: unknown,
): { source: string; params: Record<string, unknown> } {
  if (typeof value === "string") return { source: value, params: {} };
  const script = asObject(value);
  if (!script) throw badRequest("update script must be a string or an object");
  const lang = script.lang ?? "painless";
  if (lang !== "painless") throw badRequest(`script language [${String(lang)}] is not available for document updates`);
  const params = script.params === undefined ? {} : asObject(script.params);
  if (!params) throw badRequest("update script [params] must be an object");
  let source: unknown = script.source;
  if (source === undefined && script.id !== undefined) {
    if (typeof script.id !== "string" || script.id.length === 0) throw badRequest("update script [id] must be a non-empty string");
    const stored = engine.getStoredScriptDefinition(script.id);
    if (!stored) throw notFound("resource_not_found_exception", `stored script [${script.id}] not found`);
    if (stored.lang !== "painless") throw badRequest(`stored script [${script.id}] is not a Painless script`);
    source = stored.source;
  }
  if (typeof source !== "string" || source.length === 0) throw badRequest("update script requires [source] or [id]");
  return { source, params };
}

function textStructureOptions(url: URL): TextStructureOptions {
  const columnNames = url.searchParams.getAll("column_names")
    .flatMap((value) => value.split(",").map((name) => name.trim()).filter(Boolean));
  const format = url.searchParams.get("format");
  return {
    ...(format === null ? {} : { format: format as TextStructureFormat }),
    ...(url.searchParams.has("delimiter") ? { delimiter: url.searchParams.get("delimiter")! } : {}),
    ...(url.searchParams.has("quote") ? { quote: url.searchParams.get("quote")! } : {}),
    ...(columnNames.length > 0 ? { columnNames } : {}),
    ...(url.searchParams.has("has_header_row") ? { hasHeaderRow: queryBooleanParameter(url, "has_header_row", false) } : {}),
    ...(url.searchParams.has("should_trim_fields") ? { shouldTrimFields: queryBooleanParameter(url, "should_trim_fields", false) } : {}),
    shouldParseRecursively: queryBooleanParameter(url, "should_parse_recursively", false),
    ecsCompatibility: (url.searchParams.get("ecs_compatibility") ?? "disabled") as "disabled" | "v1",
    ...(url.searchParams.has("grok_pattern") ? { grokPattern: url.searchParams.get("grok_pattern")! } : {}),
    ...(url.searchParams.has("timestamp_field") ? { timestampField: url.searchParams.get("timestamp_field")! } : {}),
    ...(url.searchParams.has("timestamp_format") ? { timestampFormat: url.searchParams.get("timestamp_format")! } : {}),
    explain: queryBooleanParameter(url, "explain", false),
  };
}

function textStructureSampleLimit(url: URL, name: string, defaultValue: number): number {
  const raw = url.searchParams.get(name);
  if (raw === null) return defaultValue;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 2) throw badRequest(`[${name}] must be an integer greater than or equal to 2`);
  return value;
}

function textStructureDuration(url: URL): void {
  const raw = url.searchParams.get("timeout");
  if (raw === null || raw === "0" || raw === "-1") return;
  if (!/^\d+(?:\.\d+)?(?:nanos|micros|ms|s|m|h|d)$/.test(raw)) throw badRequest("[timeout] must be a valid duration");
}

function textStructureSourceValue(source: DocumentSource | undefined, path: string): unknown {
  const record = asObject(source);
  if (record && Object.hasOwn(record, path)) return record[path];
  let value: unknown = record;
  for (const segment of path.split(".")) {
    const record = asObject(value);
    if (!record) return undefined;
    value = record[segment];
  }
  return value;
}

function decodeTextStructureBody(bytes: Buffer, requestedCharset?: string): { text: string; charset: string; hasByteOrderMarker: boolean } {
  const hasPrefix = (prefix: number[]): boolean => prefix.every((value, index) => bytes[index] === value);
  const bom = hasPrefix([0xef, 0xbb, 0xbf]) ? { charset: "UTF-8", length: 3 }
    : hasPrefix([0xfe, 0xff]) ? { charset: "UTF-16BE", length: 2 }
      : hasPrefix([0xff, 0xfe]) ? { charset: "UTF-16LE", length: 2 }
        : undefined;
  const sample = bytes.subarray(0, Math.min(bytes.length, 64));
  const zeroEven = sample.filter((value, index) => index % 2 === 0 && value === 0).length;
  const zeroOdd = sample.filter((value, index) => index % 2 === 1 && value === 0).length;
  const guessedCharset = zeroEven > 0 || zeroOdd > 0
    ? zeroEven > zeroOdd ? "UTF-16BE" : "UTF-16LE"
    : "UTF-8";
  const charset = requestedCharset ?? bom?.charset ?? guessedCharset;
  const decoderCharset = /^(?:utf-?8)$/i.test(charset) ? "UTF-8"
    : /^(?:utf-?16le)$/i.test(charset) ? "UTF-16LE"
      : /^(?:utf-?16be)$/i.test(charset) ? "UTF-16BE"
        : charset;
  try {
    return {
      text: new TextDecoder(decoderCharset).decode(bytes.subarray(bom?.length ?? 0)),
      charset: decoderCharset,
      hasByteOrderMarker: bom !== undefined,
    };
  } catch {
    throw badRequest(`[charset] [${charset}] is not supported`);
  }
}

function resolveClusterResponse(context: RequestContext, expression: string | undefined, url: URL): Record<string, unknown> {
  const indexOptions = ["allow_no_indices", "expand_wildcards", "ignore_throttled", "ignore_unavailable"];
  if (expression === undefined) {
    const unsupported = indexOptions.find((name) => url.searchParams.has(name));
    if (unsupported) throw badRequest(`[${unsupported}] requires an index expression`);
    if (url.searchParams.has("timeout")) eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
    return {};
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
  if (url.searchParams.has("timeout")) eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);

  const localPatterns: string[] = [];
  const localExclusions: string[] = [];
  const remoteErrors = new Map<string, Record<string, unknown>>();
  let localIncluded = false;
  for (const rawExpression of expression.split(",").map((item) => item.trim()).filter(Boolean)) {
    const excluded = rawExpression.startsWith("-");
    const item = excluded ? rawExpression.slice(1) : rawExpression;
    const separator = item.indexOf(":");
    const clusterPattern = separator < 0 ? undefined : item.slice(0, separator);
    const indexPattern = separator < 0 ? item : item.slice(separator + 1);
    const includesLocal = clusterPattern === undefined
      || clusterPattern === "_local"
      || clusterPattern === "*"
      || clusterPattern === "_all";
    if (includesLocal) {
      if (excluded) localExclusions.push(indexPattern || "*");
      else {
        localIncluded = true;
        localPatterns.push(indexPattern || "*");
      }
    } else if (!excluded && clusterPattern && !clusterPattern.includes("*") && !clusterPattern.includes("?")) {
      remoteErrors.set(clusterPattern, {
        connected: false,
        skip_unavailable: false,
        error: `remote cluster [${clusterPattern}] is not configured`,
      });
    }
  }

  const result: Record<string, unknown> = Object.fromEntries(remoteErrors);
  if (!localIncluded && localExclusions.length > 0) {
    localIncluded = true;
    localPatterns.push("*");
  }
  if (!localIncluded) return result;

  const targets = new Map<string, { open: boolean; hidden: boolean }>();
  for (const metadata of context.engine.listIndices()) {
    const hidden = metadata.settings["index.hidden"] === true || metadata.settings.hidden === true
      || metadata.settings["index.hidden"] === "true";
    targets.set(metadata.name, { open: metadata.state === "open", hidden });
    for (const alias of Object.keys(metadata.aliases)) targets.set(alias, { open: metadata.state === "open", hidden });
  }
  for (const stream of context.engine.getDataStreams()) {
    targets.set(stream.name, { open: true, hidden: stream.hidden });
    for (const alias of Object.keys(stream.aliases ?? {})) targets.set(alias, { open: true, hidden: stream.hidden });
  }
  const hasWildcard = (pattern: string): boolean => pattern.includes("*") || pattern.includes("?");
  const expandAll = expandWildcards.includes("all");
  const expandClosed = expandAll || expandWildcards.includes("closed");
  const expandHidden = expandAll || expandWildcards.includes("hidden");
  const expandOpen = expandAll || expandWildcards.includes("open") || expandHidden;
  const matchesPattern = (pattern: string, name: string, target: { open: boolean; hidden: boolean }): boolean => {
    const wildcard = hasWildcard(pattern);
    if (wildcard && target.hidden && !expandHidden) return false;
    if (wildcard && target.open && !expandOpen) return false;
    if (wildcard && !target.open && !expandClosed) return false;
    if (!wildcard && !target.open && !expandClosed) return false;
    return wildcardMatch(pattern, name);
  };
  const positivePatterns = localPatterns.length > 0 ? localPatterns : ["*"];
  const matches = [...targets].filter(([name, target]) => positivePatterns.some((pattern) => matchesPattern(pattern, name, target))
    && !localExclusions.some((pattern) => matchesPattern(pattern, name, target)));
  const unavailableConcrete = positivePatterns.filter((pattern) => !hasWildcard(pattern)
    && (!targets.has(pattern) || !targets.get(pattern)!.open && !expandClosed));
  const unmatchedWildcards = positivePatterns.filter((pattern) => hasWildcard(pattern)
    && ![...targets].some(([name, target]) => matchesPattern(pattern, name, target)));
  let error: string | undefined;
  if (!ignoreUnavailable && unavailableConcrete.length > 0) error = `no such index [${unavailableConcrete.join(",")}]`;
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

function resolveFieldUsageIndexNames(context: RequestContext, expression: string, url: URL): string[] {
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
  const expressions = expression.split(",").map((value) => value.trim()).filter(Boolean);
  if (expressions.length === 0) throw badRequest("an index expression is required");
  const targets = new Map<string, { indices: string[]; open: boolean; hidden: boolean }>();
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

  const hasWildcard = (pattern: string): boolean => pattern === "_all" || pattern.includes("*") || pattern.includes("?");
  const wildcardPattern = (pattern: string): string => pattern === "_all" ? "*" : pattern;
  const includePatterns = expressions.filter((value) => !value.startsWith("-")).map(wildcardPattern);
  const excludePatterns = expressions.filter((value) => value.startsWith("-")).map((value) => wildcardPattern(value.slice(1)));
  const includes = includePatterns.length > 0 ? includePatterns : ["*"];
  const expandAll = expandWildcards.includes("all");
  const expandOpen = expandAll || expandWildcards.includes("open");
  const expandClosed = expandAll || expandWildcards.includes("closed");
  const expandHidden = expandAll || expandWildcards.includes("hidden");
  const matching = (pattern: string): Array<[string, { indices: string[]; open: boolean; hidden: boolean }]> => {
    const wildcard = hasWildcard(pattern);
    if (wildcard && expandWildcards.includes("none")) {
      throw badRequest("wildcard expressions are not accepted when [expand_wildcards] is [none]");
    }
    return [...targets.entries()].filter(([name, target]) => wildcardMatch(pattern, name)
      && (!wildcard || !target.hidden || expandHidden)
      && (target.open ? expandOpen || !wildcard : expandClosed || !wildcard));
  };
  const selected = new Set<string>();
  for (const pattern of includes) {
    const matches = matching(pattern);
    if (hasWildcard(pattern) && matches.length === 0 && !allowNoIndices) {
      throw notFound("index_not_found_exception", `wildcard expression [${pattern}] did not match any indices`);
    }
    if (!hasWildcard(pattern) && matches.length === 0) {
      if (!ignoreUnavailable) throw notFound("index_not_found_exception", `no such index [${pattern}]`);
      continue;
    }
    for (const [name, target] of matches) {
      if (!target.open) {
        if (ignoreUnavailable) continue;
        throw new ApiError(400, "index_closed_exception", `index [${name}] is closed`);
      }
      for (const index of target.indices) selected.add(index);
    }
  }
  for (const pattern of excludePatterns) {
    for (const [, target] of matching(pattern)) for (const index of target.indices) selected.delete(index);
  }
  if (selected.size === 0 && !allowNoIndices) {
    throw notFound("index_not_found_exception", `no indices matched [${expression}]`);
  }
  return [...selected].sort();
}

function settingsView(value: Record<string, unknown>): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  const visit = (object: Record<string, unknown>, prefix = ""): void => {
    for (const [key, entry] of Object.entries(object)) {
      const path = prefix ? `${prefix}.${key}` : key;
      const nested = asObject(entry);
      if (nested) visit(nested, path);
      else flattened[path] = entry;
    }
  };
  visit(value);
  const index: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(flattened)) {
    const path = key.startsWith("index.") ? key.slice(6) : key.startsWith("index") ? key.slice(5).replace(/^\./, "") : key;
    if (safePathSegments(path, { allowEmpty: true }).length > 0) setSafePathValue(index, path, entry);
  }
  return { index };
}

function indexSettingValue(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  const path = name.startsWith("index.") ? name.slice(6) : name;
  let current: unknown = settings;
  for (const segment of path.split(".")) {
    if (current === null || typeof current !== "object" || Array.isArray(current)) return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return current;
}

function sendJson(response: ServerResponse, statusCode: number, value: unknown): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(JSON.stringify(value));
}

function sendText(response: ServerResponse, statusCode: number, value: string, contentType = "text/plain; charset=utf-8"): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", contentType);
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(value);
}

function sendBinary(response: ServerResponse, statusCode: number, value: unknown, format: "cbor" | "smile"): void {
  const encoded = format === "cbor" ? encodeCbor(value) : encodeSmile(value);
  response.statusCode = statusCode;
  response.setHeader("content-type", format === "cbor" ? "application/cbor" : "application/smile");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(encoded);
}

function sendArrow(response: ServerResponse, statusCode: number, result: Pick<EsqlResult, "columns" | "values">): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/vnd.apache.arrow.stream");
  response.setHeader("x-elastic-product", "Elasticsearch");
  response.end(encodeEsqlArrow(result));
}

const FORWARDED_HEADER = "x-elasticsearch-typescript-forwarded";
const PRIMARY_FORWARDED_HEADER = "x-elasticsearch-typescript-primary-forwarded";
const LOCAL_SHARD_REQUEST_HEADER = "x-elasticsearch-typescript-local-shard-request";
const INTERNAL_AUTH_HEADER = "x-elasticsearch-typescript-internal-auth";
const BUILTIN_CLUSTER_PRIVILEGES = [
  "all", "cancel_task", "clone_api_key", "create_snapshot", "cross_cluster_replication", "cross_cluster_search", "delegate_pki",
  "grant_api_key", "manage", "manage_api_key", "manage_autoscaling", "manage_behavioral_analytics", "manage_ccr", "manage_connector",
  "manage_data_frame_transforms", "manage_data_stream_global_retention", "manage_enrich", "manage_esql", "manage_ilm",
  "manage_index_templates", "manage_inference", "manage_ingest_pipelines", "manage_logstash_pipelines", "manage_ml", "manage_oidc",
  "manage_own_api_key", "manage_pipeline", "manage_reindex", "manage_rollup", "manage_saml", "manage_search_application",
  "manage_search_query_rules", "manage_search_synonyms", "manage_security", "manage_service_account", "manage_slm", "manage_token",
  "manage_transform", "manage_user_profile", "manage_watcher", "monitor", "monitor_connector", "monitor_data_frame_transforms",
  "monitor_data_stream_global_retention", "monitor_enrich", "monitor_esql", "monitor_inference", "monitor_ml", "monitor_reindex",
  "monitor_rollup", "monitor_snapshot", "monitor_stats", "monitor_text_structure", "monitor_transform", "monitor_watcher", "none",
  "post_behavioral_analytics_event", "read_ccr", "read_connector_secrets", "read_fleet_secrets", "read_ilm", "read_pipeline", "read_security", "read_slm",
  "transport_client", "write_connector_secrets", "write_fleet_secrets",
];
const BUILTIN_INDEX_PRIVILEGES = [
  "all", "auto_configure", "create", "create_doc", "create_index", "create_view", "cross_cluster_replication",
  "cross_cluster_replication_internal", "delete", "delete_index", "delete_view", "index", "maintenance", "manage",
  "manage_data_stream_lifecycle", "manage_follow_index", "manage_ilm", "manage_leader_index", "manage_view", "monitor", "none",
  "read", "read_cross_cluster", "read_view_metadata", "view_index_metadata", "write",
];
const BUILTIN_REMOTE_CLUSTER_PRIVILEGES = ["monitor_enrich", "monitor_stats"];

function clusterRoleGrants(role: SecurityRoleDefinition, privilege: string): boolean {
  if (privilege === "none") return false;
  if (role.cluster.includes("all") || role.cluster.includes(privilege)) return true;
  if (privilege === "monitor") return role.cluster.includes("manage");
  if (privilege === "monitor_stats") return role.cluster.includes("monitor") || role.cluster.includes("manage");
  if (privilege === "read_security") return role.cluster.includes("manage_security");
  if (privilege === "manage_api_key") return role.cluster.includes("manage_security") || role.cluster.includes("manage");
  if (privilege === "read_ilm") return role.cluster.includes("manage_ilm");
  if (privilege === "manage_own_api_key") return role.cluster.includes("manage_api_key");
  return false;
}

function principalHasClusterPrivilege(principal: AuthenticatedPrincipal, privilege: string): boolean {
  const granted = principal.roleDefinitions.some((role) => clusterRoleGrants(role, privilege));
  const limited = principal.limitedBy === undefined
    || principal.limitedBy.some((role) => clusterRoleGrants(role, privilege));
  return granted && limited;
}

function roleGrantsIndex(role: SecurityRoleDefinition, index: string, privilege: string): boolean {
  return role.indices.some((entry) => entry.names.some((pattern) => wildcardMatch(pattern, index))
    && entry.privileges.some((granted) => {
      if (privilege === "none") return false;
      if (granted === "all") return true;
      if (privilege === "read") return granted === "read" || granted === "manage";
      if (privilege === "view_index_metadata") return granted === "read" || granted === "manage" || granted === "view_index_metadata";
      if (privilege === "write") return granted === "write" || granted === "manage";
      if (privilege === "index") return granted === "index" || granted === "write" || granted === "manage";
      if (privilege === "create") return granted === "create" || granted === "create_doc" || granted === "index" || granted === "write" || granted === "manage";
      if (privilege === "delete") return granted === "delete" || granted === "write" || granted === "manage";
      if (privilege === "update") return granted === "index" || granted === "write" || granted === "manage";
      if (privilege === "create_index") return granted === "create_index" || granted === "manage";
      if (privilege === "delete_index") return granted === "delete_index" || granted === "manage";
      return granted === privilege || granted === "manage";
    }));
}

function principalHasIndexPrivilege(principal: AuthenticatedPrincipal, index: string, privilege: string): boolean {
  const granted = principal.roleDefinitions.some((role) => roleGrantsIndex(role, index, privilege));
  const limited = principal.limitedBy === undefined
    || principal.limitedBy.some((role) => roleGrantsIndex(role, index, privilege));
  return granted && limited;
}

function principalIdentity(principal: AuthenticatedPrincipal): string {
  if (principal.apiKey) return JSON.stringify(["api_key", principal.apiKey.id]);
  const realm = principal.lookupRealm ?? principal.authenticationRealm;
  return JSON.stringify([realm?.type ?? "native", realm?.name ?? "native", principal.username]);
}

function apiKeyOwnerOptions(principal: AuthenticatedPrincipal): {
  ownerType: "native" | "service_account" | "realm";
  ownerRealm?: { name: string; type: string };
  limitedBy: SecurityRoleDefinition[];
} {
  if (principal.apiKey || principal.limitedBy !== undefined) {
    throw securityException("restricted credentials cannot create API keys", 403);
  }
  const realm = principal.lookupRealm ?? principal.authenticationRealm;
  const limitedBy = principal.roleDefinitions;
  if (principal.authenticationType === "service_account") return { ownerType: "service_account", limitedBy };
  if (!realm || realm.type === "native" || realm.type === "reserved") return { ownerType: "native", limitedBy };
  return { ownerType: "realm", ownerRealm: realm, limitedBy };
}

function ownsApiKey(principal: AuthenticatedPrincipal | undefined, key: Omit<SecurityApiKeyRecord, "secretHash">): boolean {
  if (!principal || principal.username !== key.username) return false;
  const realm = principal.lookupRealm ?? principal.authenticationRealm;
  const type = principal.authenticationType === "service_account" ? "_service_account" : realm?.type ?? "native";
  const name = principal.authenticationType === "service_account" ? "_service_account" : realm?.name ?? "native";
  return (key.realmType ?? "native") === type && (key.realm ?? "native") === name;
}

function authorizeResolvedIndexRead(
  context: RequestContext,
  principal: AuthenticatedPrincipal,
  selector: string | undefined,
  indices: import("../core/types.js").IndexMetadata[],
  privilege: "read" | "view_index_metadata",
): Map<string, IndexReadPolicy> {
  const selectors = (selector ?? "*").split(",").map((part) => part.trim() === "_all" ? "*" : part.trim()).filter(Boolean);
  const streams = context.engine.getDataStreams("*", { allowNoMatch: true });
  const policies = new Map<string, IndexReadPolicy>();
  for (const index of indices) {
    const matches = (name: string): boolean => selectors.some((pattern) => wildcardMatch(pattern, name));
    const aliases = Object.entries(index.aliases).filter(([name]) => matches(name));
    const streamNames = streams.filter((stream) => stream.indices.includes(index.name))
      .flatMap((stream) => [stream.name, ...Object.keys(stream.aliases ?? {})]).filter(matches);
    const names: Array<{ name: string; filter?: unknown }> = [
      ...(matches(index.name) ? [{ name: index.name }] : []),
      ...aliases.map(([name, options]) => ({ name, filter: asObject(options)?.filter })),
      ...streamNames.map((name) => ({ name })),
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
            if (!roleGrantsIndex({ ...role, indices: [entry] }, candidate.name, privilege)) continue;
            matched = true;
            try {
              const query = entry.query === undefined ? undefined : validateDocumentSecurityQuery(entry.query);
              const alias = candidate.filter === undefined ? undefined : validateDocumentSecurityQuery(candidate.filter);
              if (query === undefined && alias === undefined) unrestrictedDocuments = true;
              else filters.push(query === undefined ? alias : alias === undefined ? query : { bool: { filter: [query, alias] } });
              const grant = parseFieldGrant(entry.field_security);
              if (grant === undefined) unrestrictedFields = true;
              else grants.push(grant);
            } catch {
              throw securityException(`invalid read restrictions for index [${index.name}]`, 403);
            }
          }
        }
      }
      if (!matched) throw securityException(`action requires index privilege [${privilege}] for index [${index.name}]`, 403);
      if (!unrestrictedDocuments) policy.documentFilters.push(filters);
      if (!unrestrictedFields) policy.fieldGrants.push(grants);
    }
    if (policy.documentFilters.length || policy.fieldGrants.length) policies.set(index.name, policy);
  }
  return policies;
}

function geoShapeReferenceIndices(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(geoShapeReferenceIndices);
  const object = asObject(value);
  if (!object) return [];
  const reference = asObject(object.indexed_shape);
  const indices = reference
    ? [typeof reference.index === "string" ? reference.index : "shapes"]
    : [];
  return [...indices, ...Object.values(object).flatMap(geoShapeReferenceIndices)];
}

function authorizeGeoShapeReferences(
  context: RequestContext,
  principal: AuthenticatedPrincipal | undefined,
  value: unknown,
): void {
  if (!context.securityEnabled || !principal || principal.authenticationType === "internal") return;
  for (const index of geoShapeReferenceIndices(value)) {
    if (!principalHasIndexPrivilege(principal, index, "read")) {
      throw securityException(`action requires index privilege [read] for geo_shape index [${index}]`, 403);
    }
  }
}

function roleGrantsApplication(
  role: SecurityRoleDefinition,
  application: string,
  privilege: string,
  resource: string,
  definitions: readonly SecurityApplicationPrivilegeDefinition[] = [],
): boolean {
  if (privilege === "none") return false;
  return (role.applications ?? []).some((definition) => {
    const name = typeof definition.application === "string" ? definition.application : undefined;
    const privileges = Array.isArray(definition.privileges) ? definition.privileges : [];
    const resources = Array.isArray(definition.resources) ? definition.resources : [];
    if (name === undefined || !wildcardMatch(name, application)
      || !resources.some((pattern) => typeof pattern === "string" && wildcardMatch(pattern, resource))) return false;
    const directlyGranted = privileges.some((granted) => typeof granted === "string"
      && (granted === "all" || wildcardMatch(granted, privilege)));
    if (directlyGranted) return true;
    return definitions.some((registered) => registered.application === application
      && privileges.some((granted) => typeof granted === "string"
        && (granted === "all" || wildcardMatch(granted, registered.name)))
      && registered.actions.some((action) => wildcardMatch(action, privilege)));
  });
}

function principalHasApplicationPrivilege(
  principal: AuthenticatedPrincipal,
  application: string,
  privilege: string,
  resource: string,
  definitions: readonly SecurityApplicationPrivilegeDefinition[] = [],
): boolean {
  const granted = principal.roleDefinitions.some((role) => roleGrantsApplication(role, application, privilege, resource, definitions));
  const limited = principal.limitedBy === undefined
    || principal.limitedBy.some((role) => roleGrantsApplication(role, application, privilege, resource, definitions));
  return granted && limited;
}

function securityApplicationPatternMatch(pattern: string, application: string): boolean {
  if (pattern.length > 2 && pattern.startsWith("/") && pattern.endsWith("/")) {
    try {
      return new RegExp(`^(?:${pattern.slice(1, -1)})$`).test(application);
    } catch {
      return false;
    }
  }
  return wildcardMatch(pattern, application);
}

function roleGrantsApplicationManagement(role: SecurityRoleDefinition, application: string): boolean {
  const applicationGlobal = asObject(role.global?.application);
  const manage = asObject(applicationGlobal?.manage);
  const applications = Array.isArray(manage?.applications) ? manage.applications : [];
  return applications.some((pattern) => typeof pattern === "string" && securityApplicationPatternMatch(pattern, application));
}

function principalHasApplicationManagement(principal: AuthenticatedPrincipal, application: string): boolean {
  const granted = principal.roleDefinitions.some((role) => roleGrantsApplicationManagement(role, application));
  const limited = principal.limitedBy === undefined
    || principal.limitedBy.some((role) => roleGrantsApplicationManagement(role, application));
  return granted && limited;
}

function roleGrantsProfileNamespace(role: SecurityRoleDefinition, namespace: string): boolean {
  const profile = asObject(role.global?.profile);
  const write = asObject(profile?.write);
  const applications = Array.isArray(write?.applications) ? write.applications : [];
  return applications.some((pattern) => typeof pattern === "string" && securityApplicationPatternMatch(pattern, namespace));
}

function principalHasProfileDataPrivilege(principal: AuthenticatedPrincipal, namespaces: string[]): boolean {
  if (namespaces.length === 0) return false;
  return namespaces.every((namespace) => principal.roleDefinitions.some((role) => roleGrantsProfileNamespace(role, namespace)))
    && (principal.limitedBy === undefined
      || namespaces.every((namespace) => principal.limitedBy!.some((role) => roleGrantsProfileNamespace(role, namespace))));
}

function distinctValues<T>(values: T[]): T[] {
  const seen = new Set<string>();
  return values.filter((value) => {
    const encoded = JSON.stringify(value);
    if (seen.has(encoded)) return false;
    seen.add(encoded);
    return true;
  });
}

function mergeSecurityPrivilegeObjects(objects: Array<Record<string, unknown>>): Record<string, unknown> {
  const merged: Record<string, unknown> = {};
  for (const object of objects) {
    for (const [key, value] of Object.entries(object)) {
      const existing = merged[key];
      const existingObject = asObject(existing);
      const valueObject = asObject(value);
      if (existingObject && valueObject) {
        merged[key] = mergeSecurityPrivilegeObjects([existingObject, valueObject]);
      } else if (Array.isArray(existing) && Array.isArray(value)) {
        merged[key] = distinctValues([...existing, ...value]);
      } else if (existing === undefined) {
        merged[key] = structuredClone(value);
      }
    }
  }
  return merged;
}

function userPrivilegeResponse(principal: AuthenticatedPrincipal): Record<string, unknown> {
  const roles = principal.roleDefinitions;
  const global = mergeSecurityPrivilegeObjects(roles.flatMap((role) => role.global ? [role.global] : []));
  const remoteCluster = distinctValues(roles.flatMap((role) => role.remote_cluster ?? []));
  const dataSource = distinctValues(roles.flatMap((role) => role.data_source ?? []));
  return {
    cluster: [...new Set(roles.flatMap((role) => role.cluster))],
    global,
    indices: distinctValues(roles.flatMap((role) => role.indices)),
    applications: distinctValues(roles.flatMap((role) => role.applications ?? [])),
    run_as: [...new Set(roles.flatMap((role) => role.run_as ?? []))],
    ...(remoteCluster.length > 0 ? { remote_cluster: remoteCluster } : {}),
    ...(dataSource.length > 0 ? { data_source: dataSource } : {}),
  };
}

function privilegeStringList(value: unknown, field: string, required = false, allowScalar = false): string[] {
  if (value === undefined && !required) return [];
  if (allowScalar && typeof value === "string") return [value];
  if (Array.isArray(value) && value.every((entry) => typeof entry === "string")) return [...value] as string[];
  throw badRequest(`[${field}] must be a string or an array of strings`);
}

function validateSecurityPrivilegeRefresh(url: URL): void {
  const refresh = url.searchParams.get("refresh");
  if (refresh !== null && !["true", "false", "wait_for"].includes(refresh)) {
    throw badRequest("[refresh] must be [true], [false], or [wait_for]");
  }
}

function hasPrivilegesResponse(
  principal: AuthenticatedPrincipal,
  rawBody: unknown,
  applicationPrivilegeDefinitions: readonly SecurityApplicationPrivilegeDefinition[] = [],
): Record<string, unknown> {
  const body = asObject(rawBody);
  if (!body) throw badRequest("privilege request must be an object");
  const unknown = Object.keys(body).find((field) => !["cluster", "index", "application"].includes(field));
  if (unknown) throw badRequest(`unknown privilege request field [${unknown}]`);

  const clusterPrivileges = privilegeStringList(body.cluster, "cluster");
  const indexChecks = body.index === undefined ? [] : body.index;
  if (!Array.isArray(indexChecks)) throw badRequest("[index] must be an array");
  const applicationChecks = body.application === undefined ? [] : body.application;
  if (!Array.isArray(applicationChecks)) throw badRequest("[application] must be an array");

  const requested: boolean[] = [];
  const cluster = Object.fromEntries(clusterPrivileges.map((privilege) => {
    const allowed = principalHasClusterPrivilege(principal, privilege);
    requested.push(allowed);
    return [privilege, allowed];
  }));

  const index: Record<string, Record<string, boolean>> = {};
  for (const rawCheck of indexChecks) {
    const check = asObject(rawCheck);
    if (!check) throw badRequest("each [index] privilege check must be an object");
    const names = privilegeStringList(check.names, "index.names", true, true);
    const privileges = privilegeStringList(check.privileges, "index.privileges", true);
    if (names.length === 0 || privileges.length === 0) throw badRequest("[index.names] and [index.privileges] must not be empty");
    if (check.allow_restricted_indices !== undefined && typeof check.allow_restricted_indices !== "boolean") {
      throw badRequest("[index.allow_restricted_indices] must be a boolean");
    }
    for (const name of names) {
      const results = index[name] ?? (index[name] = {});
      for (const privilege of privileges) {
        const allowed = principalHasIndexPrivilege(principal, name, privilege);
        results[privilege] = allowed;
        requested.push(allowed);
      }
    }
  }

  const application: Record<string, Record<string, Record<string, boolean>>> = {};
  for (const rawCheck of applicationChecks) {
    const check = asObject(rawCheck);
    if (!check || typeof check.application !== "string") throw badRequest("each [application] privilege check requires an application name");
    const privileges = privilegeStringList(check.privileges, "application.privileges", true);
    const resources = privilegeStringList(check.resources, "application.resources", true);
    if (privileges.length === 0 || resources.length === 0) throw badRequest("[application.privileges] and [application.resources] must not be empty");
    const applicationResults = application[check.application] ?? (application[check.application] = {});
    for (const resource of resources) {
      const resourceResults = applicationResults[resource] ?? (applicationResults[resource] = {});
      for (const privilege of privileges) {
        const allowed = principalHasApplicationPrivilege(principal, check.application, privilege, resource, applicationPrivilegeDefinitions);
        resourceResults[privilege] = allowed;
        requested.push(allowed);
      }
    }
  }

  return {
    username: principal.username,
    has_all_requested: requested.every(Boolean),
    cluster,
    index,
    application,
  };
}

function securityException(reason: string, statusCode = 401): ApiError {
  return new ApiError(statusCode, "security_exception", reason);
}

async function authenticateRequest(context: RequestContext, request: IncomingMessage, response: ServerResponse): Promise<AuthenticatedPrincipal | undefined> {
  if (!context.securityEnabled) return undefined;
  const internalToken = request.headers[INTERNAL_AUTH_HEADER];
  if (typeof internalToken === "string" && internalToken === context.engine.getSecurityInternalToken()) {
    return {
      username: "_system",
      roles: ["superuser"],
      metadata: {},
      roleDefinitions: [{ cluster: ["all"], indices: [{ names: ["*"], privileges: ["all"] }] }],
      authenticationType: "internal",
    };
  }
  const authorization = request.headers.authorization;
  if (authorization) {
    const authorizationParts = /^([^\s]+)\s+([^\s]+)$/.exec(authorization.trim());
    const scheme = authorizationParts?.[1];
    const credentials = authorizationParts?.[2];
    if (scheme?.toLowerCase() === "basic" && credentials && /^[A-Za-z0-9+/]+={0,2}$/.test(credentials)) {
      const decoded = Buffer.from(credentials, "base64").toString("utf8");
      const separator = decoded.indexOf(":");
      if (separator > 0) {
        const username = decoded.slice(0, separator);
        const user = await context.engine.authenticateSecurityUser(username, decoded.slice(separator + 1));
        if (user) {
          return securityPrincipalForUser(context.engine, user);
        }
      }
    } else if (scheme?.toLowerCase() === "apikey" && credentials && /^[A-Za-z0-9+/]+={0,2}$/.test(credentials)) {
      const decoded = Buffer.from(credentials, "base64").toString("utf8");
      const separator = decoded.indexOf(":");
      if (separator > 0) {
        const apiKey = context.engine.authenticateSecurityApiKey(decoded.slice(0, separator), decoded.slice(separator + 1));
        if (apiKey) {
          const roleDefinitions = apiKey.roleDescriptors
            ? Object.values(apiKey.roleDescriptors)
            : apiKey.limitedBy;
          return {
            username: apiKey.username,
            roles: apiKey.roleDescriptors ? Object.keys(apiKey.roleDescriptors) : [],
            metadata: {},
            roleDefinitions,
            limitedBy: apiKey.limitedBy,
            apiKey,
            authenticationType: "api_key",
          };
        }
      }
    } else if (scheme?.toLowerCase() === "bearer" && credentials) {
      const serviceAccount = context.engine.authenticateSecurityServiceAccountToken(credentials);
      if (serviceAccount) {
        const [namespace, service] = serviceAccount.username.split("/");
        return {
          username: serviceAccount.username,
          roles: [...serviceAccount.roles],
          metadata: serviceAccount.metadata,
          roleDefinitions: serviceAccount.roleDefinitions,
          serviceAccount: { namespace: namespace!, service: service!, tokenName: serviceAccount.tokenName },
          authenticationType: "service_account",
        };
      }
      const token = context.engine.authenticateSecurityAccessToken(credentials);
      if (token) {
        return {
          username: token.username,
          roles: [...token.roles],
          ...(token.full_name === undefined ? {} : { full_name: token.full_name }),
          ...(token.email === undefined ? {} : { email: token.email }),
          metadata: token.metadata,
          roleDefinitions: token.roleDefinitions,
          ...(token.limitedBy === undefined ? {} : { limitedBy: token.limitedBy }),
          ...(token.authenticationRealm === undefined ? {} : { authenticationRealm: token.authenticationRealm }),
          ...(token.lookupRealm === undefined ? {} : { lookupRealm: token.lookupRealm }),
          token: { type: "access_token", managed_by: "elasticsearch" },
          authenticationType: "bearer",
        };
      }
    }
  }
  response.setHeader("www-authenticate", 'Basic realm="Elasticsearch" charset="UTF-8"');
  const path = request.url ?? "/";
  throw securityException(authorization
    ? `unable to authenticate user for REST request [${path}]`
    : `missing authentication credentials for REST request [${path}]`);
}

async function authorizeRequest(context: RequestContext, request: IncomingMessage, principal: AuthenticatedPrincipal | undefined): Promise<void> {
  if (!context.securityEnabled || !principal || principal.authenticationType === "internal") return;
  const method = (request.method ?? "GET").toUpperCase();
  const url = new URL(request.url ?? "/", "http://localhost");
  const parts = decodePath(url.pathname);
  const [first, second, third, fourth] = parts;
  const requireCluster = (privilege: string): void => {
    if (!principalHasClusterPrivilege(principal, privilege)) {
      throw securityException(`action requires cluster privilege [${privilege}]`, 403);
    }
  };
  const requireIndex = (index: string, privilege: string): void => {
    if (!principalHasIndexPrivilege(principal, index, privilege)) {
      throw securityException(`action requires index privilege [${privilege}] for index [${index}]`, 403);
    }
  };
  const queryOperation = parts.find((part) => [
    "_search", "_msearch", "_count", "_async_search", "_update_by_query", "_delete_by_query", "_knn_search",
    "_terms_enum", "_fleet_search", "_fleet_msearch", "_rank_eval", "_mvt",
  ].includes(part));
  if (queryOperation && (Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined)) {
    const body = await readBody(request, context.maxRequestBytes);
    if (queryOperation === "_msearch") {
      const lines = body.toString("utf8").split("\n").filter((line) => line.trim().length > 0);
      for (let index = 0; index < lines.length; index += 1) {
        try { authorizeGeoShapeReferences(context, principal, JSON.parse(lines[index]!)); } catch (error) {
          if (error instanceof ApiError && error.statusCode === 403) throw error;
        }
      }
    } else {
      try { authorizeGeoShapeReferences(context, principal, JSON.parse(body.toString("utf8"))); } catch (error) {
        if (error instanceof ApiError && error.statusCode === 403) throw error;
      }
    }
  }
  const urlSource = url.searchParams.get("source");
  if (queryOperation && urlSource) {
    try { authorizeGeoShapeReferences(context, principal, JSON.parse(urlSource)); } catch (error) {
      if (error instanceof ApiError && error.statusCode === 403) throw error;
    }
  }
  const matchingIndices = (selector: string): string[] => {
    try {
      return context.engine.listIndices(selector).map((index) => index.name);
    } catch (error) {
      if (error instanceof ApiError && error.statusCode === 404) return [];
      throw error;
    }
  };
  const requireIndexSelector = (selector: string, privilege: string): void => {
    const selectors = selector.split(",").map((entry) => entry.trim()).filter(Boolean);
    for (const expression of selectors) {
      const indices = matchingIndices(expression);
      if (indices.length === 0) {
        requireIndex(expression, privilege);
        continue;
      }
      const streams = context.engine.getDataStreams(expression, { allowNoMatch: true });
      for (const index of indices) {
        const metadata = context.engine.getIndex(index);
        const relatedStreams = streams.filter((stream) => stream.indices.includes(index)).map((stream) => stream.name);
        const matches = (name: string): boolean => wildcardMatch(expression, name);
        const candidates = matches(index) ? [index] : [
          ...Object.keys(metadata.aliases).filter(matches),
          ...relatedStreams,
          ...streams.filter((stream) => stream.indices.includes(index))
            .flatMap((stream) => Object.keys(stream.aliases ?? {})).filter(matches),
        ];
        if (!candidates.some((candidate) => principalHasIndexPrivilege(principal, candidate, privilege))) {
          requireIndex(index, privilege);
        }
      }
    }
  };
  const requireAllIndexPrivileges = (privilege: string): void => {
    const indices = context.engine.listIndices().map((index) => index.name);
    if (indices.length === 0) {
      requireCluster("monitor");
      return;
    }
    requireIndexSelector("*", privilege);
  };
  if (first === "_sql") {
    const isQuery = parts.length === 1 && (method === "GET" || method === "POST");
    const isTranslate = second === "translate" && parts.length === 2 && (method === "GET" || method === "POST");
    if (isQuery || isTranslate) {
      const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      if (body.cursor !== undefined) return;
      const query = body.query ?? url.searchParams.get("query");
      if (typeof query === "string" && query.length > 0) {
        const parameters = body.params ?? [];
        if (!Array.isArray(parameters)) throw badRequest("SQL [params] must be an array");
        const plan = parseSqlQuery(query, parameters);
        requireIndexSelector(plan.index, "read");
        if (body.filter !== undefined) {
          const filter = asObject(body.filter);
          if (!filter) throw badRequest("SQL [filter] must be a query object");
          authorizeGeoShapeReferences(context, principal, filter);
        }
      }
      return;
    }
    return;
  }
  if (first && second === "_field_usage_stats" && method === "GET") {
    requireIndexSelector(first, "manage");
    return;
  }
  if (first === "_dangling"
    && (method === "GET" && parts.length === 1
      || ["POST", "DELETE"].includes(method) && parts.length === 2)) {
    requireCluster("manage");
    return;
  }
  const authorizeBulkBody = async (defaultIndex: string | undefined): Promise<void> => {
    const lines = (await readBody(request, context.maxRequestBytes)).toString("utf8").split("\n").filter((line) => line.length > 0);
    for (let position = 0; position < lines.length;) {
      let action: string | undefined;
      let metadata: Record<string, unknown> | undefined;
      try {
        const actionLine = asObject(JSON.parse(lines[position++]!));
        const [actionName, rawMetadata] = Object.entries(actionLine ?? {})[0] ?? [];
        action = actionName;
        metadata = asObject(rawMetadata) ?? {};
      } catch {
        continue;
      }
      const target = metadata?._index === undefined ? defaultIndex : String(metadata._index);
      if (target) {
        const privilege = action === "create" ? "create"
          : action === "delete" ? "delete"
            : action === "update" ? "update" : "index";
        requireIndexSelector(target, privilege);
      }
      if (action !== "delete" && position < lines.length) position += 1;
    }
  };
  const authorizeMgetBody = async (defaultIndex: string | undefined): Promise<void> => {
    let body: Record<string, unknown> | undefined;
    try { body = asObject(await readJson(request, context.maxRequestBytes)); } catch { return; }
    const documents = Array.isArray(body?.docs) ? body.docs : undefined;
    if (documents) {
      for (const rawDocument of documents) {
        const document = asObject(rawDocument);
        const target = document?._index === undefined ? defaultIndex : String(document._index);
        if (target) requireIndexSelector(target, "read");
        else requireAllIndexPrivileges("read");
      }
      return;
    }
    if (defaultIndex) requireIndexSelector(defaultIndex, "read");
    else requireAllIndexPrivileges("read");
  };
  const authorizeMsearchBody = async (defaultIndex: string | undefined): Promise<void> => {
    const lines = (await readBody(request, context.maxRequestBytes)).toString("utf8").split("\n").filter((line) => line.trim().length > 0);
    let hadTarget = false;
    for (let position = 0; position < lines.length; position += 2) {
      try {
        const header = asObject(JSON.parse(lines[position]!)) ?? {};
        const targetValue = header.index ?? header._index ?? defaultIndex;
        if (targetValue === undefined) {
          requireAllIndexPrivileges("read");
          continue;
        }
        hadTarget = true;
        const target = typeof targetValue === "string" ? targetValue
          : Array.isArray(targetValue) ? targetValue.map(String).join(",") : String(targetValue);
        requireIndexSelector(target, "read");
      } catch (error) {
        if (error instanceof ApiError && error.statusCode === 403) throw error;
      }
    }
    if (!hadTarget && defaultIndex !== undefined) requireIndexSelector(defaultIndex, "read");
  };
  const authorizeFleetMultiSearch = async (defaultIndex: string | undefined): Promise<void> => {
    const lines = (await readBody(request, context.maxRequestBytes)).toString("utf8").split("\n").filter((line) => line.length > 0);
    for (let line = 0; line < lines.length; line += 2) {
      try {
        const header = asObject(JSON.parse(lines[line]!)) ?? {};
        const targetValue = header.index ?? header._index ?? defaultIndex;
        const target = typeof targetValue === "string" ? targetValue
          : Array.isArray(targetValue) ? targetValue.map(String).join(",") : undefined;
      if (!target) {
        requireAllIndexPrivileges("read");
        continue;
      }
        const selectors = target.split(",").map((selector) => selector.trim()).filter(Boolean);
        for (const selector of selectors) {
          const indices = matchingIndices(selector);
          for (const index of indices) requireIndex(index, "read");
          if (indices.length === 0) requireIndex(selector, "read");
        }
      } catch (error) {
        if (error instanceof ApiError && error.statusCode === 403) throw error;
      }
    }
  };

  if (first === "_prometheus") {
    return;
  }

  if (first === "_bulk" || second === "_bulk") {
    await authorizeBulkBody(first === "_bulk" ? undefined : first);
    return;
  }
  if (first === "_mget" || second === "_mget") {
    await authorizeMgetBody(first === "_mget" ? undefined : first);
    return;
  }
  if (first === "_msearch" || second === "_msearch") {
    await authorizeMsearchBody(first === "_msearch" ? undefined : first);
    return;
  }

  if (first === "_ccr") {
    if (second === "stats" && method === "GET") requireCluster("monitor");
    else requireCluster("manage_ccr");
    return;
  }

  if (first === "_data_stream" && second === "_migrate" && third && parts.length === 3 && method === "POST") {
    requireIndex(third, "manage");
    return;
  }
  if (first === "_data_stream" && second === "_promote" && third && parts.length === 3 && method === "POST") {
    requireIndexSelector(third, "manage_follow_index");
    return;
  }

  if (first && second === "_ccr") {
    if (third === "info" || third === "stats") {
      requireCluster("monitor");
    } else if (third === "forget_follower") {
      requireIndex(first, "manage_leader_index");
    } else {
      requireCluster("manage_ccr");
      requireIndex(first, "manage_follow_index");
    }
    return;
  }

  if (first === "_inference") {
    requireCluster(method === "GET" || method === "POST" ? "monitor_inference" : "manage_inference");
    return;
  }

  if (first === "_encryption") {
    if (second === "_reset" && parts.length === 2 && method === "POST") requireCluster("manage_security");
    return;
  }

  if (first === "_ingest" && ((second === "geoip" && third === "stats" && method === "GET")
    || ((second === "geoip" || second === "ip_location") && third === "database"))) {
    requireCluster(second === "geoip" && third === "stats" ? "monitor" : "manage");
    return;
  }

  if (first === "_connector") {
    requireCluster(method === "GET" || method === "HEAD" ? "monitor_connector" : "manage_connector");
    return;
  }

  if (first === "_security") {
    if (second === "_authenticate") return;
    if (second === "delegate_pki" && parts.length === 2 && method === "POST") {
      requireCluster("delegate_pki");
      return;
    }
    if (second === "enroll" && parts.length === 3 && method === "GET") {
      requireCluster(third === "kibana" ? "manage_service_account" : "manage_security");
      return;
    }
    if (second === "oidc" && parts.length === 3 && method === "POST") {
      requireCluster("manage_oidc");
      return;
    }
    if (second === "saml" && ((parts.length === 3 && method === "POST"
      && ["authenticate", "complete_logout", "invalidate", "logout", "prepare"].includes(third ?? ""))
      || (parts.length === 4 && method === "GET" && third === "metadata"))) {
      requireCluster("manage_saml");
      return;
    }
    if (second === "settings" && parts.length === 2) {
      if (method === "GET") requireCluster("read_security");
      else if (method === "PUT") requireCluster("manage_security");
      return;
    }
    if (second === "role_mapping") {
      requireCluster("manage_security");
      return;
    }
    if (second === "service") {
      if ((parts.length === 2 || parts.length === 3 || parts.length === 4) && method === "GET") {
        requireCluster("manage_service_account");
        return;
      }
      if (parts.length === 4 && (method === "PUT" || method === "DELETE")) {
        requireCluster("manage_security");
        return;
      }
      if (parts.length === 5 && parts[4] === "credential" && method === "GET") {
        if (principalHasClusterPrivilege(principal, "read_security")
          || principalHasClusterPrivilege(principal, "manage_service_account")
          || principalHasClusterPrivilege(principal, "manage_security")) return;
        requireCluster("read_security");
        return;
      }
      if (parts[4] === "credential" && parts[5] === "token" && parts.length >= 6) {
        if ((method === "POST" || method === "PUT") && (parts.length === 6 || parts.length === 7)) {
          requireCluster(parts[2] === "elastic" ? "manage_service_account" : "manage_security");
          return;
        }
        if (method === "DELETE" && parts.length === 7) {
          requireCluster(parts[2] === "elastic" ? "manage_service_account" : "manage_security");
          return;
        }
        if (method === "POST" && parts.length === 8 && parts[7] === "_clear_cache") {
          requireCluster("manage_security");
          return;
        }
      }
    }
    if (second === "cross_cluster" && third === "api_key") {
      if (principal.authenticationType === "api_key") {
        throw securityException("API key credentials cannot create or update cross-cluster API keys", 403);
      }
      if ((parts.length === 3 && method === "POST") || (parts.length === 4 && method === "PUT")) {
        requireCluster("manage_security");
        return;
      }
    }
    if (second === "stats" && parts.length === 2 && method === "GET") {
      requireCluster("monitor");
      return;
    }
    if (second === "oauth2" && third === "token" && parts.length === 3 && (method === "POST" || method === "DELETE")) {
      requireCluster("manage_token");
      return;
    }
    if (second === "profile") {
      if (third === "_activate" && parts.length === 3 && method === "POST") {
        requireCluster("manage_user_profile");
        return;
      }
      if ((third === "_suggest" || third === "_has_privileges") && parts.length === 3 && (method === "GET" || method === "POST")) {
        requireCluster("read_security");
        return;
      }
      if (third && parts.length === 3 && method === "GET") {
        requireCluster("read_security");
        return;
      }
      if (third && parts.length === 4 && parts[3] === "_data" && (method === "POST" || method === "PUT")) {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        const namespaces = ["labels", "data"].flatMap((field) => {
          const value = asObject(body?.[field]);
          return value ? Object.keys(value) : [];
        });
        if (principalHasClusterPrivilege(principal, "manage_user_profile")
          || principalHasProfileDataPrivilege(principal, namespaces)) return;
        requireCluster("manage_user_profile");
        return;
      }
      if (third && parts.length === 4 && ["_disable", "_enable"].includes(parts[3]!) && (method === "POST" || method === "PUT")) {
        requireCluster("manage_user_profile");
        return;
      }
    }
    if (second === "_query" && (method === "GET" || method === "POST")) {
      if (third === "user" || third === "role") {
        requireCluster("read_security");
        return;
      }
      if (third === "api_key") {
        if (principalHasClusterPrivilege(principal, "read_security")
          || principalHasClusterPrivilege(principal, "manage_api_key")
          || principalHasClusterPrivilege(principal, "manage_own_api_key")) return;
        requireCluster("manage_own_api_key");
        return;
      }
    }
    if (second === "privilege") {
      if (parts.length === 3 && third === "_builtin" && method === "GET") {
        requireCluster("manage_security");
        return;
      }
      if (parts.length === 4 && parts[3] === "_clear_cache" && method === "POST") {
        requireCluster("manage_security");
        return;
      }
      if (method === "GET") {
        if (parts.length === 2) {
          requireCluster("read_security");
          return;
        }
        if (principalHasClusterPrivilege(principal, "read_security")) return;
        const applications = third?.split(",").filter(Boolean) ?? [];
        if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application))) return;
        requireCluster("read_security");
        return;
      }
      if (method === "POST" || method === "PUT") {
        if (principalHasClusterPrivilege(principal, "manage_security")) return;
        const body = asObject(await readJson(request, context.maxRequestBytes));
        const applications = body ? Object.keys(body) : [];
        if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application))) return;
        requireCluster("manage_security");
        return;
      }
      if (method === "DELETE") {
        if (principalHasClusterPrivilege(principal, "manage_security")) return;
        const applications = third?.split(",").filter(Boolean) ?? [];
        if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application))) return;
        requireCluster("manage_security");
        return;
      }
    }
    if (second === "user" && third === "_privileges" && parts.length === 3 && method === "GET") return;
    if (second === "user" && (method === "GET" || method === "POST")
      && ((third === "_has_privileges" && parts.length === 3) || (third && parts[3] === "_has_privileges" && parts.length === 4))) {
      const requestedUser = third === "_has_privileges" ? principal.username : third;
      if (requestedUser !== principal.username) throw securityException("users can only check their own privileges", 403);
      return;
    }
    if (second === "user" && third && parts[3] === "_password" && third === principal.username
      && principal.authenticationType === "realm") return;
    if (second === "user" && third === "_password" && parts.length === 3 && (method === "POST" || method === "PUT")) {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if ((typeof body?.username !== "string" || body.username === principal.username)
        && principal.authenticationType === "realm") return;
    }
    if (second === "api_key") {
      if (method === "POST" && third === "grant" && parts.length === 3) {
        requireCluster("grant_api_key");
        return;
      }
      if ((method === "POST" || method === "PUT") && third === "clone" && parts.length === 3) {
        requireCluster("clone_api_key");
        return;
      }
      if ((method === "PUT" && parts.length === 3 && third !== "clone")
        || (method === "POST" && third === "_bulk_update" && parts.length === 3)) {
        if (principal.authenticationType === "api_key" || principal.apiKey) {
          throw securityException("API key credentials cannot update API keys", 403);
        }
        requireCluster("manage_own_api_key");
        return;
      }
      let ownerOnly = url.searchParams.get("owner") === "true";
      if (!ownerOnly && method === "DELETE") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        ownerOnly = body?.owner === true || body?.owner === "true";
      }
      const canManageAnyApiKey = principalHasClusterPrivilege(principal, "manage_security")
        || principalHasClusterPrivilege(principal, "manage_api_key");
      if ((method === "POST" || method === "PUT") && parts.length === 2) {
        if (principal.authenticationType === "api_key") {
          throw securityException("API key credentials cannot create API keys", 403);
        }
        if (!principalHasClusterPrivilege(principal, "manage_own_api_key") && !canManageAnyApiKey) requireCluster("manage_own_api_key");
        return;
      }
      if (method === "GET" || method === "DELETE") {
        if (method === "GET" && principalHasClusterPrivilege(principal, "read_security")) return;
        if (ownerOnly && principalHasClusterPrivilege(principal, "manage_own_api_key")) return;
        if (!canManageAnyApiKey) requireCluster(method === "GET" ? "read_security" : "manage_api_key");
        return;
      }
    }
    if (method === "GET" || method === "HEAD") requireCluster("read_security");
    else requireCluster("manage_security");
    return;
  }

  if (first === "_application" && second === "analytics") {
    if (parts.length === 5 && parts[3] === "event" && method === "POST") {
      requireCluster("post_behavioral_analytics_event");
    } else {
      requireCluster("manage_behavioral_analytics");
    }
    return;
  }

  if (first === "_ssl" && second === "certificates" && parts.length === 2 && method === "GET") {
    requireCluster("monitor");
    return;
  }

  if (first === "_nodes" && third === "_repositories_metering") {
    requireCluster("monitor");
    return;
  }

  if (first === "_license") {
    if (method === "GET") requireCluster("monitor");
    else requireCluster("manage");
    return;
  }

  if (first === "_script_context" && parts.length === 1 && method === "GET") {
    requireCluster("manage");
    return;
  }
  if (first === "_script_language" && parts.length === 1 && method === "GET") {
    requireCluster("manage");
    return;
  }
  if (first === "_scripts" && second === "painless" && third === "_execute" && parts.length === 3 && ["GET", "POST"].includes(method)) {
    requireCluster("manage");
    return;
  }
  if (first === "_scripts" && second && ((parts.length === 2 && ["GET", "PUT", "POST", "DELETE"].includes(method))
    || (parts.length === 3 && ["PUT", "POST"].includes(method)))) {
    requireCluster("manage");
    return;
  }

  if (first === "_ml") {
    const previewsMlDatafeed = second === "datafeeds"
      && ((parts.length === 3 && third === "_preview") || (parts.length === 4 && parts[3] === "_preview"))
      && ["GET", "POST"].includes(method);
    const managesMlFilters = second === "filters";
    const readsMlCalendars = second === "calendars" && parts.length <= 3 && ["GET", "POST"].includes(method);
    const readsMlResults = second === "anomaly_detectors" && parts[3] === "results"
      && ["records", "buckets", "categories", "influencers", "overall_buckets"].includes(parts[4] ?? "");
    const readsMlSnapshots = second === "anomaly_detectors" && parts[3] === "model_snapshots"
      && (method === "GET" || method === "POST" && parts.length <= 5);
    const readsMlDataFrame = second === "data_frame" && (method === "GET" || third === "_evaluate"
      || parts.includes("_preview") || parts.includes("_explain"));
    const readsMlTrainedModelInference = second === "trained_models" && parts[3] === "_infer" && method === "POST";
    requireCluster(previewsMlDatafeed || managesMlFilters
      ? "manage_ml"
      : readsMlCalendars || readsMlResults || readsMlSnapshots || readsMlDataFrame || readsMlTrainedModelInference || method === "GET" || method === "HEAD" ? "monitor_ml" : "manage_ml");
    if (previewsMlDatafeed || method === "PUT" && ((second === "datafeeds" && third) || (second === "anomaly_detectors" && third))) {
      const requestConfig = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const existingDatafeedId = previewsMlDatafeed && parts.length === 4 ? third : undefined;
      const datafeedConfig = existingDatafeedId
        ? context.engine.getMlDatafeed(existingDatafeedId).config
        : previewsMlDatafeed ? asObject(requestConfig.datafeed_config)
          : second === "datafeeds" ? requestConfig : asObject(requestConfig.datafeed_config);
      const rawIndices = datafeedConfig?.indices;
      const indices = typeof rawIndices === "string" ? [rawIndices]
        : Array.isArray(rawIndices) ? rawIndices.filter((value): value is string => typeof value === "string")
          : [];
      for (const selector of indices) {
        const matched = matchingIndices(selector);
        for (const index of matched.length > 0 ? matched : [selector]) requireIndex(index, "read");
      }
    }
    return;
  }

  if (first === "_cat" && second === "ml") {
    requireCluster("monitor_ml");
    return;
  }

  if (first === "_rollup") {
    const readOnly = method === "GET" || method === "HEAD";
    if (readOnly) requireCluster("monitor_rollup");
    else if (!principalHasClusterPrivilege(principal, "manage_rollup")
      && !principalHasClusterPrivilege(principal, "manage")) requireCluster("manage_rollup");
    return;
  }

  if (first && second === "_rollup_search") {
    const indices = matchingIndices(first);
    for (const index of indices) requireIndex(index, "read");
    if (indices.length === 0) requireIndex(first, "read");
    return;
  }

  if (first && second === "_rollup" && third === "data" && parts.length === 3 && method === "GET") {
    const indices = matchingIndices(first);
    for (const index of indices) requireIndex(index, "read");
    if (indices.length === 0) requireIndex(first, "read");
    return;
  }

  if (first === "_text_structure"
    && ((second === "find_field_structure" && parts.length === 2 && method === "GET")
      || (second === "find_message_structure" && parts.length === 2 && (method === "GET" || method === "POST"))
      || (second === "find_structure" && parts.length === 2 && method === "POST")
      || (second === "test_grok_pattern" && parts.length === 2 && (method === "GET" || method === "POST")))) {
    requireCluster("monitor_text_structure");
    return;
  }

  if (first === "_logstash" && second === "pipeline"
    && ((parts.length === 2 && method === "GET")
      || (parts.length === 3 && ["GET", "PUT", "DELETE"].includes(method)))) {
    requireCluster("manage_logstash_pipelines");
    return;
  }

  if (first && !first.startsWith("_") && second === "_knn_eval" && parts.length === 2 && (method === "GET" || method === "POST")) {
    const targets = matchingIndices(first);
    for (const index of targets) {
      requireIndex(index, "read");
      requireIndex(index, "view_index_metadata");
    }
    return;
  }

  if (first === "_create_from" && second && third && parts.length === 3 && ["POST", "PUT"].includes(method)) {
    requireIndex(second, "manage");
    requireIndex(third, matchingIndices(third).length > 0 ? "manage" : "create_index");
    return;
  }

  if (first === "_migration") {
    if (second === "reindex" && parts.length === 2 && method === "POST") {
      const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const source = asObject(body.source);
      if (typeof source?.index === "string") requireIndex(source.index, "manage");
      else throw badRequest("migration reindex requires source.index");
      return;
    }
    if (second === "reindex" && third && parts.length === 4 && ["GET", "POST"].includes(method)) {
      requireIndex(third, "manage");
      return;
    }
    requireCluster("manage");
    return;
  }

  if (first && second === "_migration" && third === "deprecations" && parts.length === 3 && method === "GET") {
    requireCluster("manage");
    requireIndex(first, "read");
    return;
  }

  if (first === "_reindex") {
    const readOnly = method === "GET" || method === "HEAD";
    const acceptedPrivileges = readOnly
      ? ["monitor", "monitor_reindex", "manage_reindex", "manage"]
      : ["manage_reindex", "manage"];
    if (!acceptedPrivileges.some((privilege) => principalHasClusterPrivilege(principal, privilege))) {
      requireCluster(readOnly ? "monitor_reindex" : "manage_reindex");
    }
    if (method === "POST" && parts.length === 1) {
      const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const source = asObject(body.source) ?? {};
      const sourceIndices = Array.isArray(source.index)
        ? source.index.filter((value): value is string => typeof value === "string")
        : typeof source.index === "string" ? [source.index] : [];
      const destination = asObject(body.dest);
      if (sourceIndices.length > 0) {
        for (const index of sourceIndices) requireIndex(index, "read");
      }
      if (typeof destination?.index === "string") {
        const exists = matchingIndices(destination.index).length > 0 || context.engine.isDataStream(destination.index);
        requireIndex(destination.index, exists ? "write" : "create_index");
      }
    }

    return;
  }

  if (first && !first.startsWith("_") && second === "_fleet" && third === "global_checkpoints"
    && parts.length === 3 && method === "GET") {
    requireIndex(first, "monitor");
    return;
  }
  if (first && !first.startsWith("_") && second === "_fleet" && third === "_fleet_search"
    && parts.length === 3 && (method === "GET" || method === "POST")) {
    const indices = matchingIndices(first);
    for (const index of indices) requireIndex(index, "read");
    if (indices.length === 0) requireIndex(first, "read");
    return;
  }
  if (first && !first.startsWith("_") && second === "_fleet" && third === "_fleet_msearch"
    && parts.length === 3 && (method === "GET" || method === "POST")) {
    await authorizeFleetMultiSearch(first);
    return;
  }
  if (first === "_fleet" && second === "_fleet_msearch" && parts.length === 2
    && (method === "GET" || method === "POST")) {
    await authorizeFleetMultiSearch(url.searchParams.get("index") ?? undefined);
    return;
  }

  if (first === "_health_report") {
    requireCluster("monitor");
    return;
  }

  if (first === "_features") {
    requireCluster("manage");
    return;
  }

  if (first === "_query_rules") {
    requireCluster("manage_search_query_rules");
    return;
  }

  if (first && second === "_graph" && third === "explore") {
    requireIndex(first, "read");
    return;
  }

  if (first === "_watcher") {
    const manageSettings = second === "settings";
    const queryWatches = second === "_query" && third === "watches";
    const stats = second === "stats";
    const getWatch = second === "watch" && parts.length === 3 && (method === "GET" || method === "HEAD");
    requireCluster(!manageSettings && (queryWatches || stats || getWatch) ? "monitor_watcher" : "manage_watcher");

    const definition = second === "watch" && parts.length === 3 && (method === "PUT" || method === "POST")
      ? asObject(await readJson(request, context.maxRequestBytes))
      : undefined;
    const executionDefinition = second === "watch" && parts.length === 4 && fourth === "_execute" && (method === "PUT" || method === "POST")
      ? asObject(await readJson(request, context.maxRequestBytes))
      : undefined;
    let watch: Record<string, unknown> | undefined;
    if (definition) watch = asObject(definition.watch) ?? definition;
    else if (executionDefinition) {
      watch = asObject(executionDefinition.watch)
        ?? context.engine.getWatcher(third!).watch;
    }
    if (watch) {
      const input = asObject(watch.input);
      const searchInput = asObject(input?.search);
      const searchRequest = asObject(searchInput?.request);
      const searchIndices = searchRequest?.indices;
      if (typeof searchIndices === "string") requireIndex(searchIndices, "read");
      else if (Array.isArray(searchIndices)) {
        for (const index of searchIndices) if (typeof index === "string") requireIndex(index, "read");
      }
      else if (searchInput) requireIndex("*", "read");
      const actions = asObject(watch.actions);
      for (const action of Object.values(actions ?? {})) {
        const indexAction = asObject(asObject(action)?.index);
        if (typeof indexAction?.index === "string") {
          const exists = matchingIndices(indexAction.index).length > 0;
          requireIndex(indexAction.index, exists ? "write" : "create_index");
        }
      }
    }
    return;
  }

  if (first === "_transform") {
    const readOnly = method === "GET" || method === "HEAD";
    const isPreview = second === "_preview" || third === "_preview";
    requireCluster(readOnly && !isPreview ? "monitor_transform" : "manage_transform");
    const requireTransformSource = (config: { source: { index: string | string[] } }): void => {
      const sources = Array.isArray(config.source.index) ? config.source.index : [config.source.index];
      for (const source of sources) {
        requireIndex(source, "read");
        requireIndex(source, "view_index_metadata");
      }
    };
    const requireTransformAccess = (config: { source: { index: string | string[] }; dest: { index: string } }): void => {
      requireTransformSource(config);
      const destinationExists = matchingIndices(config.dest.index).length > 0;
      requireIndex(config.dest.index, destinationExists ? "write" : "create_index");
    };
    if (isPreview) {
      const transformId = third === "_preview" ? second : url.searchParams.get("transform_id");
      const config = transformId
        ? context.engine.getDataTransform(transformId).config
        : asObject(await readJson(request, context.maxRequestBytes));
      if (config && asObject(config.source)?.index !== undefined) {
        requireTransformSource(config as { source: { index: string | string[] } });
      }
      return;
    }
    if (second && !second.startsWith("_") && method === "PUT" && parts.length === 2) {
      const config = asObject(await readJson(request, context.maxRequestBytes));
      if (config && asObject(config.source)?.index !== undefined && asObject(config.dest)?.index !== undefined) {
        requireTransformAccess(config as { source: { index: string | string[] }; dest: { index: string } });
      }
      return;
    }
    if (second && !second.startsWith("_") && third === "_update" && method === "POST") {
      const current = context.engine.getDataTransform(second).config;
      const update = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const config = {
        ...current,
        ...update,
        source: { ...current.source, ...(asObject(update.source) ?? {}) },
        dest: { ...current.dest, ...(asObject(update.dest) ?? {}) },
      };
      requireTransformAccess(config);
      return;
    }
    const transformId = second && !second.startsWith("_") && second !== "set_upgrade_mode" ? second : undefined;
    if (transformId && parts.length >= 3 && ["_start", "_schedule_now", "_reset"].includes(third ?? "")) {
      try {
        const matches = context.engine.getDataTransforms(transformId);
        if (matches.length > 0) for (const transform of matches) requireTransformAccess(transform.config);
        else requireTransformAccess(context.engine.getDataTransform(transformId).config);
      } catch (error) {
        if (!(error instanceof ApiError) || error.statusCode !== 404) throw error;
      }
    }
    if (transformId && method === "DELETE" && url.searchParams.get("delete_dest_index") === "true") {
      for (const transform of context.engine.getDataTransforms(transformId)) requireIndex(transform.config.dest.index, "delete_index");
    }
    if (transformId && parts.length >= 3 && third === "_stats") {
      try {
        const matches = context.engine.getDataTransforms(transformId);
        if (matches.length > 0) for (const transform of matches) requireTransformSource(transform.config);
        else requireTransformSource(context.engine.getDataTransform(transformId).config);
      } catch (error) {
        if (!(error instanceof ApiError) || error.statusCode !== 404) throw error;
      }
    }
    return;
  }

  if (first === "_cat" && (second === "circuit_breaker" || second === "thread_pool")) {
    requireCluster("monitor");
    return;
  }

  if (first === "_cat" && second === "transforms") {
    requireCluster("monitor_transform");
    return;
  }

  if (first === "_ilm") {
    if (second === "migrate_to_data_tiers") requireCluster("manage");
    else requireCluster(method === "GET" ? "read_ilm" : "manage_ilm");
    return;
  }

  if (first === "_lifecycle") {
    requireCluster("monitor");
    return;
  }

  if (first === "_slm") {
    requireCluster(second === "status" && method === "GET" ? "read_slm" : "manage_slm");
    return;
  }

  if (first === "_searchable_snapshots") {
    requireCluster("manage");
    if (second === "stats" && parts.length === 2) requireIndex("*", "manage");
    return;
  }

  if (second === "_searchable_snapshots" && first) {
    requireCluster("manage");
    requireIndex(first, "manage");
    return;
  }

  if (first === "_snapshot" && fourth === "_mount" && method === "POST") {
    requireCluster("manage");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (typeof body?.index !== "string") throw badRequest("searchable snapshot mount requires an [index]");
    requireIndex(body.index, "manage");
    return;
  }

  if (second === "_ilm") {
    if (third === "explain" && method === "GET") {
      requireIndex(first!, "view_index_metadata");
      requireIndex(first!, "manage_ilm");
    } else {
      requireIndex(first!, "manage_ilm");
    }
    return;
  }

  if (second === "_lifecycle") {
    requireIndex(first!, "view_index_metadata");
    return;
  }

  if (first === "_all" && second && ["_search", "_count", "_msearch", "_async_search", "_rank_eval", "_eql"].includes(second)) {
    requireIndexSelector("_all", "read");
    return;
  }
  if (first === "_query" || first === "_rank_eval" || first === "_async_search" || first === "_eql") return;
  if (first === "_search" && second === "scroll" || first === "_pit" && method === "DELETE") return;
  if (first === "_search" && parts.length === 1 && (method === "GET" || method === "POST")) {
    const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
    const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes))
      : urlSource ? asObject(JSON.parse(urlSource)) : undefined;
    if (asObject(body?.pit)?.id !== undefined) return;
  }
  if (!first || first.startsWith("_")) {
    const readOnly = method === "GET" || method === "HEAD";
    if (["_search", "_count", "_field_caps", "_terms_enum"].includes(first ?? "")) {
      if (readOnly || method === "POST") requireAllIndexPrivileges("read");
      else requireCluster("manage");
      return;
    }
    requireCluster(readOnly ? "monitor" : "manage");
    return;
  }

  const operation = parts.find((part) => part.startsWith("_"));
  const readOperations = new Set(["_search", "_msearch", "_count", "_mget", "_field_caps", "_terms_enum", "_termvectors", "_explain", "_validate", "_pit", "_async_search", "_eql", "_knn_search", "_knn_eval", "_rank_eval", "_mvt"]);
  const writeOperations = new Set(["_doc", "_create", "_update", "_bulk", "_update_by_query", "_delete_by_query"]);
  let privilege: string;
  if (!operation) {
    privilege = method === "GET" || method === "HEAD" ? "view_index_metadata"
      : method === "PUT" ? "create_index"
        : method === "DELETE" ? "delete_index" : "manage";
  } else if (readOperations.has(operation) || ((operation === "_doc" || operation === "_source") && (method === "GET" || method === "HEAD"))) {
    privilege = "read";
  } else if (writeOperations.has(operation)) {
    privilege = method === "GET" || method === "HEAD" ? "read"
      : operation === "_create" || operation === "_doc"
          && (url.searchParams.get("op_type") === "create" || method === "POST" && third === undefined) ? "create"
        : operation === "_doc" && method === "DELETE" ? "delete"
        : operation === "_delete_by_query" ? "delete"
          : operation === "_update" || operation === "_update_by_query" ? "update"
            : "index";
  } else if (method === "GET" || method === "HEAD") {
    privilege = "view_index_metadata";
  } else {
    privilege = "manage";
  }
  const targets = matchingIndices(first);
  if (targets.length === 0 && writeOperations.has(operation ?? "") && (method === "PUT" || method === "POST")) {
    requireIndex(first, "create_index");
  }
  if (targets.length === 0) {
    requireIndex(first, privilege);
    return;
  }
  requireIndexSelector(first, privilege);
}

function forwardRequest(
  node: ClusterNodeInfo,
  request: IncomingMessage,
  response: ServerResponse,
  path = request.url ?? "/",
  toPrimary = false,
): void {
  const headers = { ...request.headers };
  delete headers.host;
  delete headers.connection;
  headers[FORWARDED_HEADER] = "1";
  if (toPrimary) headers[PRIMARY_FORWARDED_HEADER] = "1";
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

function requestNode(
  node: ClusterNodeInfo,
  options: RequestOptions,
  callback: (response: IncomingMessage) => void,
): ClientRequest {
  if (node.httpTls === true) {
    return httpsRequest({
      ...options,
      ...(node.httpCa ? { ca: node.httpCa } : {}),
    }, callback);
  }
  return httpRequest(options, callback);
}

function hotThreadsDuration(value: string | null, fallback: number, name: string): number {
  if (value === null) return fallback;
  if (value === "-1") return -1;
  if (value === "0") return 0;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/.exec(value);
  if (!match) throw badRequest(`hot threads [${name}] duration [${value}] is invalid`);
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 }[match[2] as "ms" | "s" | "m" | "h" | "d" | "w"];
  const milliseconds = Number(match[1]) * unit;
  if (!Number.isFinite(milliseconds) || milliseconds < 0) throw badRequest(`hot threads [${name}] duration [${value}] is invalid`);
  return milliseconds;
}

function hotThreadsCount(value: string | null, fallback: number, name: string): number {
  if (value === null) return fallback;
  if (!/^\d+$/.test(value)) throw badRequest(`hot threads [${name}] must be a positive integer`);
  const count = Number(value);
  if (!Number.isSafeInteger(count) || count < 1) throw badRequest(`hot threads [${name}] must be a positive integer`);
  return count;
}

function hotThreadsOptions(url: URL): { options: NodeHotThreadsOptions; timeoutMilliseconds: number } {
  const type = url.searchParams.get("type") ?? "cpu";
  const supportedTypes = new Set(["cpu", "wait", "block", "gpu", "mem"]);
  if (!supportedTypes.has(type)) throw badRequest(`hot threads [type] must be one of [cpu, wait, block, gpu, mem]`);
  if (type !== "cpu" && type !== "mem") throw badRequest(`hot threads [type=${type}] is unavailable for Node.js profiling`);

  const sort = url.searchParams.get("sort") ?? "total";
  if (sort !== "total" && sort !== "cpu") throw badRequest(`hot threads [sort] must be [total] or [cpu]`);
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
      type,
      intervalMilliseconds,
      sampleDurationMilliseconds,
      snapshots,
      threads,
      sort,
      ignoreIdleThreads: ignoreIdleValue !== "false",
    },
    timeoutMilliseconds,
  };
}

function requestNodeHotThreads(
  node: ClusterNodeInfo,
  path: string,
  internalToken: string | undefined,
  timeoutMilliseconds: number,
): Promise<string> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const fail = (error: Error): void => {
      if (settled) return;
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
      upstreamResponse.on("data", (chunk: Buffer | string) => {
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
        if (settled) return;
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
  constructor(message: string, readonly statusCode: number) {
    super(message);
    this.name = "NodeRequestError";
  }
}

function requestNodeJson(
  node: ClusterNodeInfo,
  path: string,
  internalToken: string | undefined,
  timeoutMilliseconds: number,
  method: "GET" | "DELETE" | "POST" = "GET",
  body?: unknown,
  maxResponseBytes = 4 * 1024 * 1024,
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const encodedBody = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    let settled = false;
    const fail = (error: Error): void => {
      if (settled) return;
      settled = true;
      reject(error);
    };
    const upstream = requestNode(node, {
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
      upstreamResponse.on("data", (chunk: Buffer | string) => {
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
        if (settled) return;
        const body = Buffer.concat(chunks).toString("utf8");
        if ((upstreamResponse.statusCode ?? 500) >= 400) {
          fail(new NodeRequestError(body || `remote node request returned ${upstreamResponse.statusCode}`, upstreamResponse.statusCode ?? 500));
          return;
        }
        try {
          const value = asObject(JSON.parse(body));
          if (!value) throw new Error("remote node usage response must be an object");
          settled = true;
          resolve(value);
        } catch (error) {
          fail(error instanceof Error ? error : new Error(String(error)));
        }
      });
      upstreamResponse.on("aborted", () => fail(new Error("remote node usage response was interrupted")));
      upstreamResponse.on("error", fail);
    });
    upstream.on("timeout", () => upstream.destroy(new Error("remote node usage request timed out")));
    upstream.on("error", fail);
    upstream.end(encodedBody);
  });
}

interface DanglingIndexApiRecord {
  index_name: string;
  index_uuid: string;
  creation_date_millis: number;
  node_ids: string[];
}

function danglingIndexApiRecord(metadata: IndexMetadata, nodeId: string): DanglingIndexApiRecord {
  const creationDate = Date.parse(metadata.createdAt);
  return {
    index_name: metadata.name,
    index_uuid: metadata.uuid ?? metadata.name,
    creation_date_millis: Number.isFinite(creationDate) ? creationDate : 0,
    node_ids: [nodeId],
  };
}

async function collectDanglingIndexRecords(
  context: RequestContext,
  timeoutMilliseconds: number,
  localOnly: boolean,
  includeQuery: string,
): Promise<DanglingIndexApiRecord[]> {
  const nodes = localOnly
    ? [context.cluster.localNode]
    : [...context.cluster.nodes("*")];
  if (!nodes.some((node) => node.id === context.cluster.localNode.id)) nodes.push(context.cluster.localNode);
  const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
  let perNode: DanglingIndexApiRecord[][];
  try {
    perNode = await Promise.all(nodes.map(async (node): Promise<DanglingIndexApiRecord[]> => {
      if (node.id === context.cluster.localNode.id) {
        return (await context.engine.listDanglingIndexMetadata())
          .map((metadata) => danglingIndexApiRecord(metadata, node.id));
      }
      const body = await requestNodeJson(node, `/_dangling?local=true${includeQuery}`, internalToken, timeoutMilliseconds);
      const values = Array.isArray(body.dangling_indices) ? body.dangling_indices : [];
      return values.flatMap((raw): DanglingIndexApiRecord[] => {
        const value = asObject(raw);
        if (!value || typeof value.index_name !== "string" || typeof value.index_uuid !== "string"
          || typeof value.creation_date_millis !== "number" || !Number.isFinite(value.creation_date_millis)) return [];
        return [{
          index_name: value.index_name,
          index_uuid: value.index_uuid,
          creation_date_millis: value.creation_date_millis,
          node_ids: [node.id],
        }];
      });
    }));
  } catch (error) {
    throw new ApiError(503, "remote_transport_exception", error instanceof Error ? error.message : String(error));
  }
  const records = new Map<string, DanglingIndexApiRecord>();
  for (const record of perNode.flat()) {
    const existing = records.get(record.index_uuid);
    if (existing) existing.node_ids = [...new Set([...existing.node_ids, ...record.node_ids])].sort();
    else records.set(record.index_uuid, record);
  }
  return [...records.values()].sort((left, right) =>
    left.index_name.localeCompare(right.index_name) || left.index_uuid.localeCompare(right.index_uuid));
}

function nodeUsageResponse(
  context: RequestContext,
  includeRestActions: boolean,
  includeAggregations: boolean,
): Record<string, unknown> {
  return {
    since: context.nodeUsage.since,
    timestamp: Date.now(),
    ...(includeRestActions ? { rest_actions: Object.fromEntries([...context.nodeUsage.restActions.entries()].sort(([left], [right]) => left.localeCompare(right))) } : {}),
    ...(includeAggregations ? { aggregations: context.engine.getAggregationUsageStats() } : {}),
  };
}

function nodesApiTimeoutMilliseconds(url: URL): number {
  const value = url.searchParams.get("timeout");
  if (value === null) return 30_000;
  if (value === "-1") return -1;
  if (value === "0") return 0;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(value);
  if (!match) throw badRequest(`nodes API [timeout] value [${value}] is invalid`);
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  const milliseconds = Number(match[1]) * unit;
  if (!Number.isFinite(milliseconds) || milliseconds < 0 || milliseconds > 2_147_483_647) {
    throw badRequest(`nodes API [timeout] value [${value}] is invalid`);
  }
  return milliseconds;
}

async function reloadSecureSettingsOnLocalNode(
  context: RequestContext,
  password: string,
): Promise<Record<string, unknown>> {
  const node = context.cluster.localNode;
  try {
    const keystore = await readSecureSettingsKeystore(context.configPath, password);
    for (const value of context.secureSettings.values()) value.fill(0);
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
  } catch (error) {
    return {
      name: node.name,
      reload_exception: {
        type: "exception",
        reason: error instanceof Error ? error.message : String(error),
      },
    };
  }
}

function requestPrimaryDocumentWrite(
  node: ClusterNodeInfo,
  method: string,
  path: string,
  body: unknown,
  maxResponseBytes: number,
  internalToken?: string,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const encodedBody = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const headers: Record<string, string> = {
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
      upstreamResponse.on("data", (chunk: Buffer | string) => {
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
        let result: unknown = {};
        if (content.length > 0) {
          try {
            result = JSON.parse(content) as unknown;
          } catch {
            reject(new ApiError(upstreamResponse.statusCode ?? 502, "remote_transport_exception", content));
            return;
          }
        }
        if ((upstreamResponse.statusCode ?? 500) >= 400) {
          const envelope = asObject(result);
          const error = asObject(envelope?.error);
          reject(new ApiError(
            upstreamResponse.statusCode ?? 500,
            typeof error?.type === "string" ? error.type : "remote_transport_exception",
            typeof error?.reason === "string" ? error.reason : "primary write failed with status [" + (upstreamResponse.statusCode ?? 500) + "]",
          ));
          return;
        }
        resolve(result);
      });
      upstreamResponse.on("error", (error) => reject(new ApiError(503, "remote_transport_exception", error.message)));
    });
    upstream.on("timeout", () => upstream.destroy(new Error("primary write request timed out")));
    upstream.on("error", (error) => reject(new ApiError(503, "remote_transport_exception", error.message)));
    if (encodedBody) upstream.end(encodedBody);
    else upstream.end();
  });
}

function isNodeLocalRequest(request: IncomingMessage): boolean {
  const url = new URL(request.url ?? "/", "http://localhost");
  const pathname = url.pathname;
  return pathname === "/_ssl/certificates"
    || pathname === "/_nodes/_local"
    || pathname.startsWith("/_nodes/_local/")
    || (pathname.startsWith("/_dangling") && url.searchParams.get("local") === "true" && request.headers[FORWARDED_HEADER] === "1")
    || ((pathname === "/_cluster/state" || pathname.startsWith("/_cluster/state/")) && url.searchParams.get("local") === "true");
}

const bufferedRequestBodies = new WeakMap<IncomingMessage, Buffer>();

async function readBody(request: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const buffered = bufferedRequestBodies.get(request);
  if (buffered) return buffered;
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    length += buffer.length;
    if (length > maxBytes) throw new ApiError(413, "content_too_large_exception", `request body exceeds ${maxBytes} bytes`);
    chunks.push(buffer);
  }
  const body = Buffer.concat(chunks);
  bufferedRequestBodies.set(request, body);
  return body;
}

async function readJson(request: IncomingMessage, maxBytes: number): Promise<unknown> {
  const body = await readBody(request, maxBytes);
  if (body.length === 0) return {};
  try {
    return JSON.parse(body.toString("utf8")) as unknown;
  } catch {
    throw badRequest("request body must contain valid JSON");
  }
}

function indexResponse(metadata: ReturnType<ElasticsearchEngine["getIndex"]>): Record<string, unknown> {
  return {
    [metadata.name]: {
      aliases: metadata.aliases,
      mappings: metadata.mappings,
      settings: { index: metadata.settings },
    },
  };
}

function writeResponse(
  context: RequestContext,
  result: Awaited<ReturnType<ElasticsearchEngine["indexDocument"]>>,
  refresh: string | null,
): Record<string, unknown> {
  return {
    ...result,
    _shards: context.engine.writeShardStats(result._index, context.cluster.dataNodeCount),
    ...(refresh === "wait_for" || refresh === "true" ? { forced_refresh: true } : {}),
  };
}

function decodePath(pathname: string): string[] {
  try {
    return pathname.split("/").filter(Boolean).map((part) => decodeURIComponent(part));
  } catch {
    throw badRequest("request path contains invalid percent encoding");
  }
}

function parseIndexDefinition(value: unknown): IndexDefinition {
  const body = asObject(value) ?? {};
  const definition: IndexDefinition = {};
  if (asObject(body.settings)) definition.settings = body.settings as Record<string, unknown>;
  if (asObject(body.mappings)) definition.mappings = body.mappings as Record<string, unknown>;
  if (asObject(body.aliases)) definition.aliases = body.aliases as Record<string, unknown>;
  return definition;
}

function makeInfo(engine: ElasticsearchEngine, cluster: ClusterMembership): Record<string, unknown> {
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

function nodeInfoResponse(node: ClusterNodeInfo): Record<string, unknown> {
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
    attributes: {},
  };
}

function nodeIndexStats(
  context: RequestContext,
  nodeId: string,
  indexMetrics: Set<string>,
  level: "node" | "indices" | "shards",
): Record<string, unknown> {
  const indices = context.engine.listIndices();
  const plan = shardAllocationPlan(context.engine, context.cluster, indices);
  const perIndex = new Map<string, {
    metadata: IndexMetadata;
    docs: number;
    storeBytes: number;
    primaryDocs: number;
    primaryStoreBytes: number;
    shards: Record<string, unknown[]>;
  }>();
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
    if (!indexStats) continue;
    for (const [shardId, copies] of shards) {
      const stats = context.engine.shardStats(indexName, shardId);
      for (const copy of copies) {
        if (copy.node?.id !== nodeId) continue;
        indexStats.docs += stats.documentCount;
        indexStats.storeBytes += stats.storeBytes;
        if (copy.primary) {
          indexStats.primaryDocs += stats.documentCount;
          indexStats.primaryStoreBytes += stats.storeBytes;
        }
        (indexStats.shards[String(shardId)] ??= []).push({
          routing: { state: copy.state, primary: copy.primary, node: copy.node.id },
          docs: { count: stats.documentCount, deleted: 0 },
          store: { size_in_bytes: stats.storeBytes },
        });
      }
    }
  }
  const sum = (key: "docs" | "storeBytes" | "primaryDocs" | "primaryStoreBytes"): number =>
    [...perIndex.values()].reduce((total, index) => total + index[key], 0);
  const result: Record<string, unknown> = {};
  if (indexMetrics.has("_all") || indexMetrics.has("docs")) result.docs = { count: sum("docs"), deleted: 0 };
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
      if (level === "shards") indexResult.shards = shards;
      return [metadata.name, indexResult];
    }));
  }
  return result;
}

function nodeStatsResponse(
  context: RequestContext,
  node: ClusterNodeInfo,
  requestedMetrics: Set<string>,
  indexMetrics: Set<string>,
  level: "node" | "indices" | "shards",
  now: number,
): Record<string, unknown> {
  const metrics = node.metrics;
  const includeAll = requestedMetrics.has("_all");
  const includes = (metric: string): boolean => includeAll || requestedMetrics.has(metric);
  const result: Record<string, unknown> = {
    timestamp: now,
    name: node.name,
    transport_address: node.transportAddress,
    host: node.host,
    ip: node.ip,
    roles: node.roles,
    attributes: {},
  };
  if (includes("indices")) result.indices = nodeIndexStats(context, node.id, indexMetrics, level);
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

function clusterStatsResponse(context: RequestContext, nodes: ClusterNodeInfo[], now: number, includeRemotes: boolean): Record<string, unknown> {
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
    if (!shards) continue;
    let indexShardCount = 0;
    let indexPrimaryCount = 0;
    for (const [shardId, copies] of shards) {
      const stats = context.engine.shardStats(metadata.name, shardId);
      for (const copy of copies) {
        if (!copy.node || !selectedNodeIds.has(copy.node.id)) continue;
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
  const metrics = nodes.map((node) => node.metrics).filter((metric): metric is NonNullable<ClusterNodeInfo["metrics"]> => metric !== undefined);
  const sumMetric = (selector: (metric: NonNullable<ClusterNodeInfo["metrics"]>) => number): number =>
    metrics.reduce((sum, metric) => sum + selector(metric), 0);
  const memoryTotal = sumMetric((metric) => metric.memoryTotalBytes);
  const memoryFree = sumMetric((metric) => metric.memoryFreeBytes);
  const heapUsed = sumMetric((metric) => metric.heapUsedBytes);
  const heapMax = sumMetric((metric) => metric.heapMaxBytes);
  const cpuPercent = metrics.length === 0 ? -1 : Math.round(sumMetric((metric) => metric.cpuPercent) / metrics.length);
  const fsTotal = sumMetric((metric) => metric.fsTotalBytes);
  const fsFree = sumMetric((metric) => metric.fsFreeBytes);
  const fsAvailable = sumMetric((metric) => metric.fsAvailableBytes);
  const processors = sumMetric((metric) => metric.availableProcessors);
  const rolesCount = (role: string): number => nodes.filter((node) => node.roles.includes(role)).length;
  const dataNodeCount = nodes.filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_"))).length;
  const operatingSystems = new Map<string, number>();
  const prettyOperatingSystems = new Map<string, number>();
  const architectures = new Map<string, number>();
  const runtimes = new Map<string, NonNullable<ClusterNodeInfo["metrics"]>[]>();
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
      coordinating_only: nodes.filter((node) => !node.roles.some((role) => role === "data" || role.startsWith("data_"))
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
  const response: Record<string, unknown> = {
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

function eligibleDataNodes(engine: ElasticsearchEngine, cluster: ClusterMembership): ClusterNodeInfo[] {
  return cluster.nodes().filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_"))
    && node.logPosition === engine.committedEventLogPosition
    && node.logHash === engine.committedEventLogHash);
}

function shardAllocationPlan(
  engine: ElasticsearchEngine,
  cluster: ClusterMembership,
  indices = engine.listIndices(),
  nodes = eligibleDataNodes(engine, cluster),
  assignments = engine.getShardAllocationAssignments(),
): ShardAllocationPlan {
  return planShardAllocations(indices, nodes, assignments);
}

function allocationAssignmentKey(assignment: ShardAllocationAssignment): string {
  return `${assignment.index}\u0000${assignment.shard}\u0000${assignment.copy}`;
}

function sameAllocationAssignment(left: ShardAllocationAssignment, right: ShardAllocationAssignment): boolean {
  return left.index === right.index
    && left.shard === right.shard
    && left.copy === right.copy
    && left.primary === right.primary
    && left.state === right.state
    && left.nodeId === right.nodeId
    && left.allocationId === right.allocationId
    && left.unassignedReason === right.unassignedReason;
}

function shardRecoveryKey(status: Pick<ShardRecoveryStatus, "index" | "shard" | "copy" | "target">): string {
  return `${status.index}\u0000${status.shard}\u0000${status.copy}\u0000${status.target.id}`;
}

function recoveryNode(node: ClusterNodeInfo): ShardRecoveryNode {
  return { id: node.id, name: node.name, host: node.host, transportAddress: node.transportAddress };
}

function saveShardRecoveryStatus(context: RequestContext, status: ShardRecoveryStatus): void {
  context.shardRecoveries.set(shardRecoveryKey(status), status);
}

function setShardRecoveryStage(
  context: RequestContext,
  status: ShardRecoveryStatus,
  stage: ShardRecoveryStatus["stage"],
  update: Partial<ShardRecoveryStatus> = {},
): ShardRecoveryStatus {
  const next = { ...status, ...update, stage };
  saveShardRecoveryStatus(context, next);
  return next;
}

async function recoverShardCopy(
  context: RequestContext,
  assignment: ShardAllocationAssignment,
  current: ShardAllocationAssignment[],
  eligibleNodes: ClusterNodeInfo[],
): Promise<void> {
  if (assignment.state !== "STARTED" || !assignment.nodeId) return;
  const targetNode = context.cluster.nodeById(assignment.nodeId);
  if (!targetNode) throw new ApiError(503, "shard_recovery_exception", `target node [${assignment.nodeId}] is no longer available`);
  const recoveryPageBytes = Math.max(1, Math.min(2 * 1024 * 1024, Math.floor((context.maxRequestBytes - 1024) * 0.7)));
  const sourceNodes = current
    .filter((candidate) => candidate.index === assignment.index
      && candidate.shard === assignment.shard
      && candidate.state === "STARTED"
      && candidate.nodeId !== undefined
      && candidate.nodeId !== assignment.nodeId)
    .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy)
    .flatMap((candidate) => {
      const node = context.cluster.nodeById(candidate.nodeId!);
      return node && eligibleNodes.some((eligible) => eligible.id === node.id) ? [node] : [];
    });
  const uniqueSources = [...new Map(sourceNodes.map((node) => [node.id, node])).values()];
  const sources: Array<{ node: ClusterNodeInfo; allowUnassigned: boolean }> = uniqueSources.map((node) => ({ node, allowUnassigned: false }));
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
    let descriptor: ShardRecoveryDescriptor | undefined;
    let targetStarted = false;
    let targetCompleted = false;
    const internalToken = context.engine.getSecurityInternalToken();
    try {
      if (source.node.id === targetNode.id) {
        if (!source.allowUnassigned) throw new Error("source and target nodes are the same");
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
        ? await context.engine.beginShardRecovery(
          assignment.index,
          assignment.shard,
          source.node.id,
          targetNode.id,
          source.allowUnassigned,
        )
        : await requestNodeJson(source.node, "/_internal/shard_recovery/source/begin", internalToken, 30_000, "POST", beginBody) as unknown as ShardRecoveryDescriptor;
      descriptor = beginResult;
      status = setShardRecoveryStage(context, status, "INDEX", {
        recoveryId: descriptor.recoveryId,
        type: descriptor.type,
        totalBytes: descriptor.totalBytes,
        totalDocuments: descriptor.documentCount,
      });
      if (targetNode.id === context.cluster.localNode.id) {
        await context.engine.beginShardRecoveryTarget(descriptor);
      } else {
        await requestNodeJson(targetNode, "/_internal/shard_recovery/target/begin", internalToken, 30_000, "POST", descriptor);
      }
      targetStarted = true;

      let offset = 0;
      while (offset < descriptor.totalBytes) {
        const pagePath = `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}/page?offset=${offset}&max_bytes=${recoveryPageBytes}`;
        const page = source.node.id === context.cluster.localNode.id
          ? context.engine.getShardRecoveryPage(descriptor.recoveryId, offset, recoveryPageBytes)
          : await requestNodeJson(source.node, pagePath, internalToken, 30_000, "GET", undefined, 3 * 1024 * 1024) as unknown as ShardRecoveryPage;
        if (typeof page.chunkBase64 !== "string" || page.offset !== offset || page.nextOffset <= offset
          || page.nextOffset > descriptor.totalBytes || page.byteLength !== page.nextOffset - offset
          || page.done !== (page.nextOffset === descriptor.totalBytes)) {
          throw new Error("source returned an invalid shard recovery page");
        }
        const targetPagePath = `/_internal/shard_recovery/target/${encodeURIComponent(descriptor.recoveryId)}/page`;
        const targetBody = { offset, chunkBase64: page.chunkBase64 };
        if (targetNode.id === context.cluster.localNode.id) {
          await context.engine.appendShardRecoveryPage(descriptor.recoveryId, offset, page.chunkBase64);
        } else {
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
        : await requestNodeJson(targetNode, completePath, internalToken, 30_000, "POST") as unknown as {
          recoveredDocuments: number;
          recoveredBytes: number;
          translogOperations: number;
        };
      targetCompleted = true;
      status = setShardRecoveryStage(context, status, "DONE", {
        recoveredBytes: Math.min(descriptor.totalBytes, completion.recoveredBytes),
        recoveredDocuments: completion.recoveredDocuments,
        translogOperations: completion.translogOperations,
        stopTimeInMillis: Date.now(),
      });
      if (source.node.id === context.cluster.localNode.id) context.engine.abortShardRecovery(descriptor.recoveryId);
      else void requestNodeJson(source.node, `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
      return;
    } catch (error) {
      lastError = error;
      if (descriptor) {
        if (source.node.id === context.cluster.localNode.id) context.engine.abortShardRecovery(descriptor.recoveryId);
        else void requestNodeJson(source.node, `/_internal/shard_recovery/source/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
        if (targetStarted && !targetCompleted) {
          if (targetNode.id === context.cluster.localNode.id) context.engine.abortShardRecovery(descriptor.recoveryId);
          else void requestNodeJson(targetNode, `/_internal/shard_recovery/target/${encodeURIComponent(descriptor.recoveryId)}`, internalToken, 5_000, "DELETE").catch(() => undefined);
        }
      }
      if (sourcePosition + 1 < sources.length) continue;
      setShardRecoveryStage(context, status, "FAILURE", {
        stopTimeInMillis: Date.now(),
        failureReason: error instanceof Error ? error.message : String(error),
      });
    }
  }
  throw new ApiError(503, "shard_recovery_exception", lastError instanceof Error ? lastError.message : String(lastError ?? "shard recovery failed"));
}

async function recoverDesiredShardCopies(
  context: RequestContext,
  current: ShardAllocationAssignment[],
  desired: ShardAllocationAssignment[],
  eligibleNodes: ClusterNodeInfo[],
): Promise<void> {
  const currentByKey = new Map(current.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
  for (const assignment of desired) {
    if (assignment.state !== "STARTED" || !assignment.nodeId) continue;
    const previous = currentByKey.get(allocationAssignmentKey(assignment));
    if (previous?.state === "STARTED" && previous.nodeId === assignment.nodeId) continue;
    await recoverShardCopy(context, assignment, current, eligibleNodes);
  }
}

async function reconcileClusterShardAllocations(context: RequestContext): Promise<void> {
  if (context.allocationSyncPromise) return context.allocationSyncPromise;
  const reconciliation = reconcileClusterShardAllocationsOnce(context);
  context.allocationSyncPromise = reconciliation;
  try {
    await reconciliation;
  } finally {
    if (context.allocationSyncPromise === reconciliation) delete context.allocationSyncPromise;
  }
}

async function reconcileClusterShardAllocationsOnce(context: RequestContext): Promise<void> {
  const { engine, cluster } = context;
  const coordinatorId = cluster.masterNodeId;
  if (!coordinatorId || coordinatorId !== cluster.localNode.id) return;

  const nodes = eligibleDataNodes(engine, cluster);
  const syncKey = `${coordinatorId}:${engine.allocationGeneration}:${nodes.map((node) => node.id).sort().join(",")}`;
  if (context.allocationSyncKey === syncKey) return;

  const current = engine.getShardAllocationAssignments();
  const currentByKey = new Map(current.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
  const eligibleNodeIds = new Set(nodes.map((node) => node.id));
  const desired = assignmentsFromPlan(planShardAllocations(engine.listIndices(), nodes, current));
  const desiredByKey = new Map(desired.map((assignment) => [allocationAssignmentKey(assignment), assignment]));
  const primaryTerms: ShardPrimaryTermUpdate[] = [];

  for (const assignment of desired) {
    if (!assignment.primary || assignment.state !== "STARTED" || !assignment.nodeId) continue;
    const previous = currentByKey.get(allocationAssignmentKey(assignment));
    if (!previous || previous.nodeId === assignment.nodeId) continue;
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
    await recoverDesiredShardCopies(context, current, desired, nodes);
    await engine.updateShardAllocationAssignments(desired, primaryTerms);
  }
  context.allocationSyncKey = `${coordinatorId}:${engine.allocationGeneration}:${eligibleDataNodes(engine, cluster)
    .map((node) => node.id).sort().join(",")}`;
}

function rerouteCommands(
  context: RequestContext,
  value: unknown,
): { assignments: ShardAllocationAssignment[]; emptyPrimaries: Array<{ index: string; shard: number }>; primaryTerms: Array<{ index: string; shard: number; primaryTerm: number }>; explanations: Record<string, unknown>[] } {
  const body = asObject(value) ?? {};
  const unknownField = Object.keys(body).find((field) => field !== "commands");
  if (unknownField) throw badRequest(`unknown reroute request field [${unknownField}]`);
  if (body.commands !== undefined && !Array.isArray(body.commands)) throw badRequest("reroute [commands] must be an array");
  const commands = (body.commands ?? []) as unknown[];
  const indices = context.engine.listIndices();
  const nodes = eligibleDataNodes(context.engine, context.cluster);
  const plan = commands.length === 0
    ? planShardAllocations(indices, nodes)
    : shardAllocationPlan(context.engine, context.cluster, indices, nodes);
  const assignments = assignmentsFromPlan(plan);
  const emptyPrimaries: Array<{ index: string; shard: number }> = [];
  const primaryTerms: Array<{ index: string; shard: number; primaryTerm: number }> = [];
  const explanations: Record<string, unknown>[] = [];
  const allowedFields: Record<string, string[]> = {
    cancel: ["index", "shard", "node", "allow_primary"],
    move: ["index", "shard", "from_node", "to_node"],
    allocate_replica: ["index", "shard", "node"],
    allocate_stale_primary: ["index", "shard", "node", "accept_data_loss"],
    allocate_empty_primary: ["index", "shard", "node", "accept_data_loss"],
  };
  const requiredString = (action: Record<string, unknown>, field: string, command: string): string => {
    const value = action[field];
    if (typeof value !== "string" || value.length === 0) throw badRequest(`reroute [${command}] requires a non-empty [${field}]`);
    return value;
  };
  const selectNode = (selector: string, command: string): ClusterNodeInfo => {
    const node = nodes.find((candidate) => candidate.id === selector || candidate.name === selector);
    if (!node) throw badRequest(`reroute [${command}] node [${selector}] is not an eligible data node`);
    return node;
  };
  for (const rawCommand of commands) {
    const command = asObject(rawCommand);
    if (!command) throw badRequest("each reroute command must be an object");
    const commandNames = Object.keys(command);
    if (commandNames.length !== 1 || !allowedFields[commandNames[0]!]) {
      throw badRequest("each reroute command must contain exactly one supported action");
    }
    const name = commandNames[0]!;
    const action = asObject(command[name]);
    if (!action) throw badRequest(`reroute [${name}] action must be an object`);
    const unknownActionField = Object.keys(action).find((field) => !allowedFields[name]!.includes(field));
    if (unknownActionField) throw badRequest(`unknown reroute [${name}] field [${unknownActionField}]`);
    const index = requiredString(action, "index", name);
    const metadata = context.engine.getIndex(index);
    if (metadata.state === "closed") throw badRequest(`cannot reroute shards for closed index [${index}]`);
    const shard = Number(action.shard);
    if (!Number.isSafeInteger(shard) || shard < 0 || shard >= context.engine.shardCount(index)) {
      throw badRequest(`reroute [${name}] has an invalid shard for index [${index}]`);
    }
    const copies = assignments.filter((assignment) => assignment.index === index && assignment.shard === shard);
    const usedNode = (nodeId: string, exceptCopy: number): boolean => copies.some((assignment) =>
      assignment.copy !== exceptCopy && assignment.state === "STARTED" && assignment.nodeId === nodeId);
    let selectedNode: ClusterNodeInfo | undefined;
    let fromNode: string | undefined;
    let toNode: string | undefined;
    let allowPrimary = false;

    if (name === "move") {
      fromNode = requiredString(action, "from_node", name);
      toNode = requiredString(action, "to_node", name);
      const source = context.cluster.nodes().find((node) => node.id === fromNode || node.name === fromNode);
      if (!source) throw badRequest(`reroute [move] source node [${fromNode}] was not found`);
      selectedNode = selectNode(toNode, name);
      if (usedNode(selectedNode.id, -1)) throw badRequest(`reroute [move] target node [${toNode}] already holds a copy of [${index}][${shard}]`);
      const moving = copies.find((assignment) => assignment.state === "STARTED" && assignment.nodeId === source.id);
      if (!moving) throw badRequest(`reroute [move] found no started shard copy on node [${fromNode}]`);
      moving.nodeId = selectedNode.id;
      moving.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
    } else if (name === "cancel") {
      const nodeName = requiredString(action, "node", name);
      selectedNode = selectNode(nodeName, name);
      if (action.allow_primary !== undefined && typeof action.allow_primary !== "boolean") {
        throw badRequest("reroute [cancel] [allow_primary] must be a boolean");
      }
      allowPrimary = action.allow_primary === true;
      const cancelling = copies.find((assignment) => assignment.state === "STARTED" && assignment.nodeId === selectedNode!.id);
      if (!cancelling) throw badRequest(`reroute [cancel] found no started shard copy on node [${nodeName}]`);
      if (cancelling.primary && !allowPrimary) throw badRequest("reroute [cancel] requires [allow_primary] to cancel a primary shard");
      cancelling.state = "UNASSIGNED";
      delete cancelling.nodeId;
      delete cancelling.allocationId;
      cancelling.unassignedReason = "REROUTE_CANCELLED";
    } else if (name === "allocate_replica") {
      const nodeName = requiredString(action, "node", name);
      selectedNode = selectNode(nodeName, name);
      const replica = copies.find((assignment) => !assignment.primary && assignment.state === "UNASSIGNED");
      if (!replica) throw badRequest(`reroute [allocate_replica] found no unassigned replica for [${index}][${shard}]`);
      if (usedNode(selectedNode.id, replica.copy)) throw badRequest(`reroute [allocate_replica] node [${nodeName}] already holds a copy of [${index}][${shard}]`);
      replica.state = "STARTED";
      replica.nodeId = selectedNode.id;
      replica.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
      delete replica.unassignedReason;
    } else {
      const nodeName = requiredString(action, "node", name);
      selectedNode = selectNode(nodeName, name);
      if (action.accept_data_loss !== true) throw badRequest(`reroute [${name}] requires [accept_data_loss] to be true`);
      const primary = copies.find((assignment) => assignment.primary);
      if (!primary || primary.state !== "UNASSIGNED") {
        throw badRequest(`reroute [${name}] requires an unassigned primary for [${index}][${shard}]`);
      }
      if (usedNode(selectedNode.id, primary.copy)) throw badRequest(`reroute [${name}] node [${nodeName}] already holds a copy of [${index}][${shard}]`);
      primary.state = "STARTED";
      primary.nodeId = selectedNode.id;
      primary.allocationId = `${metadata.uuid ?? metadata.createdAt}:${shard}:${selectedNode.id}:${randomUUID()}`;
      delete primary.unassignedReason;
      primaryTerms.push({ index, shard, primaryTerm: context.engine.getShardPrimaryTerm(index, shard) + 1 });
      if (name === "allocate_empty_primary") emptyPrimaries.push({ index, shard });
    }

    const parameters: Record<string, unknown> = {
      allow_primary: allowPrimary,
      index,
      node: selectedNode?.name ?? "_na_",
      shard,
      ...(fromNode ? { from_node: fromNode } : {}),
      ...(toNode ? { to_node: toNode } : {}),
    };
    explanations.push({
      command: name,
      decisions: [{ decider: "same_shard", decision: "YES", explanation: "the command preserves one shard copy per node" }],
      parameters,
    });
  }
  return { assignments, emptyPrimaries, primaryTerms, explanations };
}

function allocationExplainResponse(
  context: RequestContext,
  bodyValue: unknown,
  url: URL,
): Record<string, unknown> {
  const body = asObject(bodyValue) ?? {};
  const selectorNames = ["index", "shard", "primary", "current_node"] as const;
  const unknownBodyField = Object.keys(body).find((field) => !selectorNames.includes(field as typeof selectorNames[number]));
  if (unknownBodyField) throw badRequest(`unknown allocation explain request field [${unknownBodyField}]`);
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
    if (typeof rawPrimary === "boolean") primary = rawPrimary;
    else if (rawPrimary === "true") primary = true;
    else if (rawPrimary === "false") primary = false;
    else throw badRequest("allocation explain [primary] must be a boolean");
  }
  const currentNodeValue = body.current_node ?? url.searchParams.get("current_node") ?? undefined;
  if (currentNodeValue !== undefined && (typeof currentNodeValue !== "string" || currentNodeValue.length === 0)) {
    throw badRequest("allocation explain [current_node] must be a non-empty string");
  }
  const includeYesDecisions = booleanParameter(url, "include_yes_decisions", false);
  booleanParameter(url, "include_disk_info", false);

  const indices = context.engine.listIndices(indexValue);
  if (indexValue && indices.length === 0) throw notFound("index_not_found_exception", `no such index [${indexValue}]`);
  const nodes = eligibleDataNodes(context.engine, context.cluster);
  const allocations = shardAllocationPlan(context.engine, context.cluster, indices, nodes);
  let candidates = [...allocations.entries()].flatMap(([indexName, shards]) =>
    [...shards.entries()].flatMap(([shardId, copies]) => copies.map((copy) => ({ indexName, shardId, copy }))));
  if (shard !== undefined) candidates = candidates.filter((candidate) => candidate.shardId === shard);
  if (primary !== undefined) candidates = candidates.filter((candidate) => candidate.copy.primary === primary);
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
    if (!hasSelector) throw notFound("resource_not_found_exception", "unable to find any unassigned shards to explain");
    if (indexValue && shard !== undefined) {
      throw notFound("resource_not_found_exception", `no shard [${shard}] found for index [${indexValue}]`);
    }
    throw notFound("resource_not_found_exception", "no shard allocation matched the requested selectors");
  }

  const { indexName, shardId, copy } = selected;
  if (copy.state === "UNASSIGNED") {
    const reason = copy.unassignedReason ?? "NODE_LEFT";
    return {
      index: indexName,
      shard: shardId,
      primary: copy.primary,
      current_state: "unassigned",
      unassigned_info: {
        reason,
        at: context.engine.getIndex(indexName).createdAt,
        last_allocation_status: "no",
      },
      can_allocate: "no",
      allocate_explanation: nodes.length === 0
        ? "This shard is unassigned because no eligible data nodes are available."
        : "This shard copy cannot be assigned because every data node already holds a copy of this shard.",
      node_allocation_decisions: nodes.map((node, position) => ({
        node_id: node.id,
        node_name: node.name,
        transport_address: node.transportAddress,
        roles: node.roles,
        node_attributes: {},
        node_decision: "no",
        weight_ranking: position + 1,
        deciders: [{
          decider: "same_shard",
          decision: "NO",
          explanation: "a copy of this shard is already allocated to this node",
        }],
      })),
    };
  }

  const node = copy.node!;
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
      attributes: {},
    },
    can_remain_on_current_node: "yes",
    ...(includeYesDecisions ? {
      can_remain_decisions: [{
        decider: "same_shard",
        decision: "YES",
        explanation: "this node currently holds this shard copy",
      }],
    } : {}),
    can_rebalance_cluster: "no",
    can_rebalance_to_other_node: "no",
    rebalance_explanation: "The current allocation plan keeps this shard copy on its assigned node.",
  };
}

function localShardCopies(engine: ElasticsearchEngine, cluster: ClusterMembership): LocalShardCopy[] {
  const localNodeId = cluster.localNode.id;
  const allocations = shardAllocationPlan(engine, cluster);
  const copies: LocalShardCopy[] = [];
  for (const [index, shards] of allocations) {
    for (const [shardId, shardCopies] of shards) {
      if (shardCopies.some((copy) => copy.node?.id === localNodeId)) copies.push({ index, shardId });
    }
  }
  return copies;
}

async function reconcileLocalShardCopiesForRequest(context: RequestContext): Promise<void> {
  const nodes = eligibleDataNodes(context.engine, context.cluster);
  const syncKey = `${context.engine.allocationGeneration}:${nodes.map((node) => node.id).sort().join(",")}`;
  if (context.localShardSyncKey === syncKey) return;
  if (context.localShardSyncPromise) {
    await context.localShardSyncPromise;
    return reconcileLocalShardCopiesForRequest(context);
  }
  const reconciliation = context.engine.reconcileLocalShardCopies(localShardCopies(context.engine, context.cluster));
  context.localShardSyncPromise = reconciliation;
  try {
    await reconciliation;
    context.localShardSyncKey = syncKey;
  } finally {
    if (context.localShardSyncPromise === reconciliation) delete context.localShardSyncPromise;
  }
}

function primaryNodeForDocumentWrite(
  context: RequestContext,
  indexName: string,
  id: string,
  routing?: string,
  existingDocument = false,
): ClusterNodeInfo | undefined {
  const writeShard = context.engine.documentWriteShard(indexName, id, routing, existingDocument);
  if (!writeShard) return undefined;
  const metadata = context.engine.getIndex(writeShard.index);
  const copies = shardAllocationPlan(context.engine, context.cluster, [metadata])
    .get(writeShard.index)?.get(writeShard.shardId) ?? [];
  return copies.find((copy) => copy.primary)?.node;
}

async function ensureWriteIndex(engine: ElasticsearchEngine, indexName: string): Promise<void> {
  if (engine.hasWriteTarget(indexName)) return;
  try {
    await engine.createIndex(indexName);
  } catch (error) {
    if (!engine.hasWriteTarget(indexName)) throw error;
  }
}

async function writeDocumentOnPrimary(
  context: RequestContext,
  indexName: string,
  id: string,
  routing: string | undefined,
  method: string,
  operation: "_doc" | "_update" | "_create",
  body: unknown,
  queryParameters: URLSearchParams = new URLSearchParams(),
): Promise<unknown> {
  await reconcileClusterShardAllocations(context);
  if (routing !== undefined) queryParameters.set("routing", routing);
  const query = queryParameters.size > 0 ? `?${queryParameters}` : "";
  const node = primaryNodeForDocumentWrite(context, indexName, id, routing);
  if (!node) throw new ApiError(503, "unavailable_shards_exception", `no primary shard is available for [${indexName}][${id}]`);
  return requestPrimaryDocumentWrite(
    node,
    method,
    `/${encodeURIComponent(indexName)}/${operation}/${encodeURIComponent(id)}${query}`,
    body,
    context.maxRequestBytes,
    context.engine.getSecurityInternalToken(),
  );
}

async function ensureTaskResultsIndex(context: RequestContext): Promise<void> {
  if (context.engine.hasWriteTarget(".tasks")) return;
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
  } catch (error) {
    if (!context.engine.hasWriteTarget(".tasks")) throw error;
  }
}

async function persistAsyncTaskResult(context: RequestContext, task: TaskSnapshot): Promise<void> {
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

function readPersistedAsyncTaskResult(context: RequestContext, taskId: string): Record<string, unknown> | undefined {
  try {
    const source = context.engine.getDocument(".tasks", taskId)._source;
    if (source.completed !== true || !asObject(source.task)) return undefined;
    return source;
  } catch (error) {
    if (error instanceof ApiError && error.statusCode === 404) return undefined;
    throw error;
  }
}

async function forwardDocumentWriteToPrimary(context: RequestContext, request: IncomingMessage, response: ServerResponse): Promise<boolean> {
  if (request.headers[PRIMARY_FORWARDED_HEADER] === "1"
    || context.cluster.masterNodeId !== context.cluster.localNode.id) return false;
  const method = request.method ?? "GET";
  const url = new URL(request.url ?? "/", "http://localhost");
  const parts = decodePath(url.pathname);
  const [indexName, operation, id] = parts;
  if (!indexName || indexName.startsWith("_")) return false;

  let documentId = id;
  let rewrittenPath: string | undefined;
  if ((method === "PUT" || method === "POST") && (operation === "_doc" || operation === "_create")) {
    if (parts.length > 3 || (operation === "_create" && !documentId)) return false;
    if (!documentId) {
      documentId = randomUUID();
      rewrittenPath = `/${encodeURIComponent(indexName)}/${operation}/${encodeURIComponent(documentId)}${url.search}`;
    }
  } else if ((method === "DELETE" && operation === "_doc") || (method === "POST" && operation === "_update")) {
    if (!documentId || parts.length !== 3) return false;
  } else return false;

  if (!documentId) return false;
  if ((method === "PUT" || method === "POST") && (operation === "_doc" || operation === "_create")) {
    await ensureWriteIndex(context.engine, indexName);
  } else if (method === "POST" && operation === "_update") {
    await ensureWriteIndex(context.engine, indexName);
  }
  await reconcileClusterShardAllocations(context);
  const primary = primaryNodeForDocumentWrite(
    context,
    indexName,
    documentId,
    url.searchParams.get("routing") ?? undefined,
    false,
  );
  if (!primary || primary.id === context.cluster.localNode.id) return false;
  forwardRequest(primary, request, response, rewrittenPath, true);
  return true;
}

interface FlushShardCounts {
  total: number;
  successful: number;
  failed: number;
}

function requestNodeFlush(node: ClusterNodeInfo, path: string, internalToken?: string): Promise<FlushShardCounts> {
  return new Promise((resolve, reject) => {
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
      response.on("data", (chunk: Buffer | string) => {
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
            if (typeof remoteError?.type === "string") type = remoteError.type;
            if (typeof remoteError?.reason === "string") reason = remoteError.reason;
          } catch {
            // The status and node identity still provide a useful error when the response is not JSON.
          }
          reject(new ApiError(response.statusCode ?? 502, type, reason));
          return;
        }
        try {
          const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { _shards?: FlushShardCounts };
          if (!body._shards
            || !Number.isSafeInteger(body._shards.total)
            || !Number.isSafeInteger(body._shards.successful)
            || !Number.isSafeInteger(body._shards.failed)) {
            throw new Error("flush response did not include shard counts");
          }
          resolve(body._shards);
        } catch (error) {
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

async function flushAllocatedShardCopies(
  context: RequestContext,
  indexPattern: string | undefined,
  force: boolean,
  allowNoIndices: boolean,
  localOnly = false,
): Promise<FlushShardCounts> {
  try {
    context.engine.listIndices(indexPattern);
  } catch (error) {
    if (allowNoIndices && error instanceof ApiError && error.statusCode === 404) {
      return { total: 0, successful: 0, failed: 0 };
    }
    throw error;
  }
  await reconcileLocalShardCopiesForRequest(context);
  if (localOnly) return context.engine.flush(indexPattern, force, allowNoIndices);
  const nodes = eligibleDataNodes(context.engine, context.cluster);
  if (nodes.length === 0) return context.engine.flush(indexPattern, force, allowNoIndices);
  const prefix = indexPattern === undefined ? "" : `${encodeURIComponent(indexPattern)}/`;
  const query = new URLSearchParams({ force: String(force), allow_no_indices: String(allowNoIndices) });
  const path = `/${prefix}_flush?${query.toString()}`;
  const requestedIndices = context.engine.listIndices(indexPattern);
  const allocationPlan = shardAllocationPlan(context.engine, context.cluster, requestedIndices, nodes);
  const expectedPerNode = new Map(nodes.map((node) => [node.id, 0]));
  for (const shards of allocationPlan.values()) {
    for (const copies of shards.values()) {
      for (const copy of copies) {
        if (copy.node) expectedPerNode.set(copy.node.id, (expectedPerNode.get(copy.node.id) ?? 0) + 1);
      }
    }
  }
  const results = await Promise.allSettled(nodes.map(async (node) => {
    if (node.id === context.cluster.localNode.id) return context.engine.flush(indexPattern, force, allowNoIndices);
    return requestNodeFlush(node, path, context.engine.getSecurityInternalToken());
  }));
  const totals = { total: 0, successful: 0, failed: 0 };
  for (let position = 0; position < results.length; position += 1) {
    const result = results[position]!;
    if (result.status === "fulfilled") {
      totals.total += result.value.total;
      totals.successful += result.value.successful;
      totals.failed += result.value.failed;
    } else {
      if (result.reason instanceof ApiError) throw result.reason;
      const failedCopies = expectedPerNode.get(nodes[position]!.id) ?? 0;
      totals.total += failedCopies;
      totals.failed += failedCopies;
    }
  }
  return totals;
}

function searchShardsResponse(
  engine: ElasticsearchEngine,
  cluster: ClusterMembership,
  patterns?: string,
  routing?: string,
): Record<string, unknown> {
  const response = engine.searchShards(patterns, routing);
  const rawGroups = Array.isArray(response.shards) ? response.shards as Array<Array<Record<string, unknown>>> : [];
  const allocations = shardAllocationPlan(engine, cluster);
  const usedNodes = new Map<string, ClusterNodeInfo>();
  const shards = rawGroups.map((group) => {
    const target = group[0];
    if (!target) return [];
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
    attributes: {},
  }]));
  return { nodes, shards, indices: response.indices ?? {} };
}

function flatClusterSettings(settings: Record<string, unknown>): Record<string, unknown> {
  const nested = settingsView(settings);
  const flattened: Record<string, unknown> = {};
  const visit = (value: Record<string, unknown>, prefix = ""): void => {
    for (const [key, entry] of Object.entries(value)) {
      const path = prefix ? `${prefix}.${key}` : key;
      const child = asObject(entry);
      if (child) visit(child, path);
      else flattened[path] = typeof entry === "string" ? entry : JSON.stringify(entry);
    }
  };
  visit(nested);
  return flattened;
}

function nestedClusterSettings(settings: Record<string, unknown>): Record<string, unknown> {
  const stringify = (value: Record<string, unknown>): Record<string, unknown> => Object.fromEntries(
    Object.entries(value).map(([key, entry]) => {
      const child = asObject(entry);
      return [key, child ? stringify(child) : typeof entry === "string" ? entry : JSON.stringify(entry)];
    }),
  );
  return stringify(settingsView(settings));
}

function formatClusterSettings(settings: Record<string, unknown>, flat: boolean): Record<string, unknown> {
  const flattened = Object.fromEntries(Object.entries(settings).map(([name, value]) => [
    name,
    typeof value === "string" ? value : JSON.stringify(value),
  ]));
  if (flat) return flattened;
  const nested: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(flattened)) {
    if (safePathSegments(name, { allowEmpty: true }).length > 0) setSafePathValue(nested, name, value);
  }
  return nested;
}

function flattenIndexSettings(value: unknown, prefix = ""): Record<string, unknown> {
  const object = asObject(value);
  if (!object || Object.keys(object).length === 0) return prefix ? { [prefix]: value } : {};
  return Object.fromEntries(Object.entries(object).flatMap(([name, entry]) => {
    const path = prefix ? `${prefix}.${name}` : name;
    safePathSegments(path);
    const child = asObject(entry);
    return child ? Object.entries(flattenIndexSettings(child, path)) : [[path, entry]];
  }));
}

function nestIndexSettings(settings: Record<string, unknown>): Record<string, unknown> {
  const nested: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(settings)) {
    if (safePathSegments(name, { allowEmpty: true }).length > 0) setSafePathValue(nested, name, value);
  }
  return nested;
}

function indexSettingsResponse(
  engine: ElasticsearchEngine,
  indexPattern: string | undefined,
  settingPattern: string | undefined,
  flat: boolean,
): Record<string, unknown> {
  const patterns = settingPattern?.split(",").map((pattern) => pattern.trim()).filter(Boolean);
  return Object.fromEntries(Object.entries(engine.getSettings(indexPattern)).map(([index, entry]) => {
    const settings = asObject(asObject(entry)?.settings) ?? {};
    const flattened = flattenIndexSettings(settings);
    const selected = Object.fromEntries(Object.entries(flattened).filter(([name]) =>
      !patterns?.length || patterns.some((pattern) => globMatch(pattern, name))));
    const formatted = flat
      ? Object.fromEntries(Object.entries(selected).map(([name, value]) => [name, typeof value === "string" ? value : JSON.stringify(value)]))
      : nestIndexSettings(selected);
    return [index, { settings: formatted }];
  }));
}

function clusterStateResponse(
  engine: ElasticsearchEngine,
  cluster: ClusterMembership,
  metrics: Set<string>,
  indexPattern: string | undefined,
  flatSettings: boolean,
  allocationAssignments = engine.getShardAllocationAssignments(),
  primaryTermUpdates: ShardPrimaryTermUpdate[] = [],
): Record<string, unknown> {
  const allMetrics = metrics.has("_all");
  const includes = (metric: string): boolean => allMetrics || metrics.has(metric);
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
  if (includes("master_node")) result.master_node = cluster.masterNodeId ?? null;
  if (includes("blocks")) result.blocks = { global: [], indices: {} };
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
        return [String(shardId), shardCopies.filter((copy) => copy.node && copy.allocationId).map((copy) => copy.allocationId!)];
      });
      return [metadata.name, {
        state: metadata.state === "closed" ? "close" : "open",
        settings: flatSettings ? flatClusterSettings(indexSettings) : nestedClusterSettings(indexSettings),
        mappings: metadata.mappings,
        aliases: metadata.aliases,
        primary_terms: Array.from({ length: shardCount }, (_, shardId) =>
          primaryTerms.get(`${metadata.name}\u0000${shardId}`) ?? engine.getShardPrimaryTerm(metadata.name, shardId)),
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
    const shards: Record<string, Array<Record<string, unknown>>> = {};
    for (let shard = 0; shard < shardCount; shard += 1) {
      const copies = allocations.get(metadata.name)?.get(shard) ?? [];
      shards[String(shard)] = copies.map((allocation) => {
        const node = allocation.node;
        const copy: Record<string, unknown> = {
          state: allocation.state,
          primary: allocation.primary,
          node: node?.id ?? null,
          relocating_node: null,
          shard,
          index: metadata.name,
          ...(node ? { allocation_id: { id: allocation.allocationId } } : {
            unassigned_info: {
              reason: allocation.unassignedReason ?? "NODE_LEFT",
              at: metadata.createdAt,
              delayed: false,
            },
          }),
        };
        if (node) routingNodes[node.id]?.push(copy);
        else unassigned.push(copy);
        return copy;
      });
    }
    routingIndices[metadata.name] = { shards };
  }
  if (includes("routing_table")) result.routing_table = { indices: routingIndices };
  if (includes("routing_nodes")) result.routing_nodes = { nodes: routingNodes, unassigned };
  if (includes("customs")) result.customs = {};
  return result;
}

function clusterInfoResponse(context: RequestContext, targetValue: string): Record<string, unknown> {
  const targets = new Set(targetValue.split(",").map((target) => target.trim()).filter(Boolean));
  const supportedTargets = new Set(["_all", "http", "ingest", "thread_pool", "script"]);
  const unknownTarget = [...targets].find((target) => !supportedTargets.has(target));
  if (targets.size === 0 || unknownTarget) {
    throw badRequest(`unknown cluster info target [${unknownTarget ?? targetValue}]`);
  }
  const includes = (name: string): boolean => targets.has("_all") || targets.has(name);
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
  if (includes("thread_pool")) result.thread_pool = {};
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

function compactNodeRoles(node: ClusterNodeInfo): string {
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
  const compact = node.roles.map((role) => roles.get(role)).filter((role): role is string => role !== undefined).sort().join("");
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

function globMatch(pattern: string, value: string): boolean {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".");
  return new RegExp(`^${escaped}$`).test(value);
}

function catNodeColumns(url: URL): string[] {
  const available = [
    "ip", "heap.percent", "ram.percent", "cpu", "load_1m", "load_5m", "load_15m",
    "node.role", "master", "name", "id", "port", "version", "build", "host", "transport_address",
  ];
  const requested = url.searchParams.get("h");
  if (!requested) return defaultCatNodeColumns;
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

function catNodeRow(node: ClusterNodeInfo, masterNodeId: string | undefined, fullId: boolean): Record<string, string | null> {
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

function sendCatTable(
  response: ServerResponse,
  url: URL,
  rows: Array<Record<string, string | null>>,
  availableColumns: string[],
  aliases: Record<string, string>,
  defaultColumns = availableColumns,
): void {
  if (url.searchParams.has("help")) {
    if ([...url.searchParams.keys()].some((key) => key !== "help")) {
      throw badRequest("the [help] parameter cannot be combined with other parameters");
    }
    sendText(response, 200, `${availableColumns.join("\n")}\n`);
    return;
  }
  const format = url.searchParams.get("format") ?? "text";
  if (format !== "text" && format !== "json") throw badRequest(`CAT format [${format}] is not available`);
  const expandColumns = (value: string): string[] => {
    const aliased = aliases[value] ?? value;
    if (/[*?]/.test(aliased)) return availableColumns.filter((column) => globMatch(aliased, column));
    return availableColumns.includes(aliased) ? [aliased] : [];
  };
  const requested = url.searchParams.has("h")
    ? (url.searchParams.get("h") ?? "").split(",").map((column) => column.trim()).filter(Boolean)
    : defaultColumns;
  const columns = [...new Set(requested.flatMap(expandColumns))];
  const unknownColumn = requested.find((column) => expandColumns(column).length === 0);
  if (unknownColumn) throw badRequest(`unknown column [${unknownColumn}]`);
  if (url.searchParams.has("h") && columns.length === 0) throw badRequest("CAT [h] requires at least one column");
  const sort = url.searchParams.get("s");
  if (sort) {
    const sortColumns = sort.split(",").map((item) => {
      const [rawName = "", rawDirection] = item.trim().split(":", 2);
      const name = aliases[rawName] ?? rawName;
      if (!availableColumns.includes(name)) throw badRequest(`unknown sort column [${rawName}]`);
      return { name, direction: rawDirection?.toLowerCase() === "desc" ? -1 : 1 };
    });
    rows.sort((left, right) => {
      for (const { name, direction } of sortColumns) {
        const leftValue = left[name] ?? "";
        const rightValue = right[name] ?? "";
        const leftNumber = Number(leftValue);
        const rightNumber = Number(rightValue);
        const order = Number.isFinite(leftNumber) && Number.isFinite(rightNumber)
          ? leftNumber - rightNumber
          : leftValue.localeCompare(rightValue);
        if (order !== 0) return order * direction;
      }
      return 0;
    });
  }
  const projected = rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null])));
  if (format === "json") {
    sendJson(response, 200, projected);
    return;
  }
  const output = projected.map((row) => columns.map((column) => String(row[column] ?? "-")).join(" "));
  if (url.searchParams.get("v") === "true") output.unshift(columns.join(" "));
  sendText(response, 200, output.length ? `${output.join("\n")}\n` : "");
}

function countObjectLeaves(value: unknown): number {
  const object = asObject(value);
  if (!object) return value === undefined || value === null ? 0 : 1;
  return Object.values(object).reduce<number>((total, entry) => total + countObjectLeaves(entry), 0);
}

function countMappingFields(value: unknown): number {
  const mappings = asObject(value);
  const properties = asObject(mappings?.properties);
  if (!properties) return 0;
  return Object.values(properties).reduce<number>((total, raw) => {
    const field = asObject(raw) ?? {};
    const nested = asObject(field.properties);
    const multiFields = asObject(field.fields);
    return total + (nested ? countMappingFields({ properties: nested }) : 1)
      + (multiFields ? Object.keys(multiFields).length : 0);
  }, 0);
}

function parseSearchRequest(body: unknown, url: URL): SearchRequest {
  const parsed = (asObject(body) ?? {}) as SearchRequest;
  const request: SearchRequest = { ...parsed };
  if (url.searchParams.has("q")) {
    request.query = {
      query_string: {
        query: url.searchParams.get("q") ?? "",
        default_operator: url.searchParams.get("default_operator") ?? "OR",
        ...(url.searchParams.has("df") ? { default_field: url.searchParams.get("df")! } : {}),
        ...(url.searchParams.has("analyzer") ? { analyzer: url.searchParams.get("analyzer")! } : {}),
        ...(url.searchParams.has("analyze_wildcard") ? { analyze_wildcard: url.searchParams.get("analyze_wildcard") === "true" } : {}),
        ...(url.searchParams.has("lenient") ? { lenient: url.searchParams.get("lenient") === "true" } : {}),
      },
    };
  }
  if (request.size === undefined && url.searchParams.has("size")) request.size = Number(url.searchParams.get("size"));
  if (request.from === undefined && url.searchParams.has("from")) request.from = Number(url.searchParams.get("from"));
  if (request.scroll === undefined) {
    const scroll = url.searchParams.get("scroll");
    if (scroll !== null) request.scroll = scroll;
  }
  if (request.routing === undefined) {
    const routing = url.searchParams.get("routing");
    if (routing !== null) request.routing = routing;
  }
  if (request.track_total_hits === undefined && url.searchParams.has("track_total_hits")) {
    const value = url.searchParams.get("track_total_hits");
    request.track_total_hits = value === "true" ? true : value === "false" ? false : Number(value);
  }
  if (url.searchParams.has("allow_partial_search_results")) {
    const value = url.searchParams.get("allow_partial_search_results");
    if (value !== "true" && value !== "false") throw badRequest("allow_partial_search_results must be true or false");
    request.allow_partial_search_results = value === "true";
  }
  return request;
}

function sqlType(type: string): string {
  if (["byte", "short"].includes(type)) return "integer";
  if (["float", "half_float", "scaled_float"].includes(type)) return "double";
  if (["constant_keyword", "wildcard"].includes(type)) return "keyword";
  return type || "keyword";
}

function sqlFieldsInMappings(mappings: Record<string, unknown>): Map<string, string> {
  const fields = new Map<string, string>();
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawDefinition] of Object.entries(properties)) {
      const definition = asObject(rawDefinition) ?? {};
      const field = prefix ? `${prefix}.${name}` : name;
      const nestedProperties = asObject(definition.properties);
      if (nestedProperties) visit(nestedProperties, field);
      else fields.set(field, sqlType(String(definition.type ?? "object")));
      const multiFields = asObject(definition.fields);
      if (multiFields) {
        for (const [multiName, rawMultiField] of Object.entries(multiFields)) {
          const multiField = asObject(rawMultiField) ?? {};
          fields.set(`${field}.${multiName}`, sqlType(String(multiField.type ?? "keyword")));
        }
      }
    }
  };
  visit(asObject(mappings.properties) ?? {});
  return fields;
}

function sqlExpressionType(expression: SqlExpression, fields: Map<string, string>): string {
  if (expression.kind === "literal") {
    if (typeof expression.value === "string") return "keyword";
    if (typeof expression.value === "boolean") return "boolean";
    if (expression.value === null) return "null";
    return typeof expression.value === "number" && !Number.isSafeInteger(expression.value) ? "double" : "long";
  }
  if (expression.kind === "field") {
    const type = fields.get(expression.field);
    if (!type) throw badRequest(`SQL field [${expression.field}] is not mapped`);
    return type;
  }
  if (expression.kind === "aggregate") {
    if (expression.field === "*") {
      if (expression.operation !== "COUNT") throw badRequest(`SQL aggregate [${expression.operation}] requires a field name`);
      return "long";
    }
    const fieldType = fields.get(expression.field);
    if (!fieldType) throw badRequest(`SQL field [${expression.field}] is not mapped`);
    if (expression.operation === "COUNT") return "long";
    if (expression.operation === "AVG" || expression.operation === "SUM") return "double";
    return fieldType;
  }
  if (expression.kind === "unary") return sqlExpressionType(expression.expression, fields);
  if (expression.kind === "binary") {
    if (expression.operator === "||") return "keyword";
    const left = sqlExpressionType(expression.left, fields);
    const right = sqlExpressionType(expression.right, fields);
    return expression.operator === "/" || left === "double" || right === "double" ? "double" : "long";
  }
  const first = expression.args[0];
  const firstType = first ? sqlExpressionType(first, fields) : "double";
  if (["CONCAT", "LOWER", "LCASE", "UPPER", "UCASE", "SUBSTRING", "SUBSTR", "TRIM"].includes(expression.name)) return "keyword";
  if (["LENGTH", "CHAR_LENGTH", "CEIL", "CEILING", "FLOOR"].includes(expression.name)) return "long";
  if (expression.name === "COALESCE") {
    const argumentTypes = expression.args.map((argument) => sqlExpressionType(argument, fields));
    return argumentTypes.find((type) => type !== "null") ?? "null";
  }
  if ((expression.name === "IFNULL" || expression.name === "NULLIF") && firstType === "null") {
    return expression.args[1] ? sqlExpressionType(expression.args[1], fields) : firstType;
  }
  if (expression.name === "ABS" || expression.name === "ROUND" || expression.name === "IFNULL" || expression.name === "NULLIF") return firstType;
  return "double";
}

function resolveSqlColumns(engine: ElasticsearchEngine, plan: SqlPlan): SqlColumn[] {
  const indices = engine.listReadableIndices(plan.index);
  if (indices.length === 0) throw notFound("index_not_found_exception", `no such index [${plan.index}]`);
  const fields = new Map<string, string>();
  for (const metadata of indices) {
    for (const [field, type] of sqlFieldsInMappings(metadata.mappings)) {
      if (!fields.has(field)) fields.set(field, type);
    }
  }
  fields.set("_id", "keyword");
  fields.set("_index", "keyword");
  fields.set("_score", "double");
  const projections = plan.projections.flatMap((projection) => projection.kind === "star"
    ? [...fields.entries()].filter(([field]) => !field.startsWith("_")).map(([field]) => ({ kind: "field" as const, field, name: field }))
    : [projection]);
  for (const projection of projections) {
    for (const field of sqlProjectionFields(projection)) {
      if (!fields.has(field)) throw badRequest(`SQL field [${field}] is not mapped`);
    }
    if (projection.kind === "aggregate" && projection.field === "*" && projection.operation !== "COUNT") {
      throw badRequest(`SQL aggregate [${projection.operation}] requires a field name`);
    }
  }
  return projections.map((projection) => {
    if (projection.kind === "aggregate") {
      const type = projection.operation === "COUNT" ? "long"
        : projection.operation === "AVG" || projection.operation === "SUM" ? "double"
          : fields.get(projection.field ?? "");
      if (type === undefined) throw badRequest(`SQL field [${projection.field ?? ""}] is not mapped`);
      return { name: projection.name, type, projection };
    }
    if (projection.kind === "expression" && projection.expression) {
      return { name: projection.name, type: sqlExpressionType(projection.expression, fields), projection };
    }
    const field = projection.field ?? "";
    const type = fields.get(field);
    if (!type) throw badRequest(`SQL field [${field}] is not mapped`);
    return { name: projection.name, type, projection };
  });
}

function sqlSearchFields(columns: SqlColumn[]): Array<{ field: string }> {
  return [...new Set(columns.flatMap(({ projection }) => sqlProjectionFields(projection, false)))]
    .filter((field) => !["_id", "_index", "_score"].includes(field))
    .map((field) => ({ field }));
}

function sqlRawFieldValue(hit: SearchResult["hits"]["hits"][number], field: string, lenient: boolean): unknown {
  if (field === "_id") return hit._id;
  if (field === "_index") return hit._index;
  if (field === "_score") return hit._score;
  const values = hit.fields?.[field];
  if (!values || values.length === 0) return null;
  if (values.length > 1 && !lenient) throw badRequest(`SQL field [${field}] contains multiple values`);
  return values[0] ?? null;
}

function sqlCell(hit: SearchResult["hits"]["hits"][number], column: SqlColumn, lenient: boolean): unknown {
  const projection = column.projection;
  if (projection.kind === "field") return sqlRawFieldValue(hit, projection.field ?? "", lenient);
  if (projection.kind !== "expression" || !projection.expression) return null;
  const fields: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const field of sqlProjectionFields(projection, false)) fields[field] = sqlRawFieldValue(hit, field, lenient);
  return evaluateSqlExpression(projection.expression, fields);
}

function sqlHasComputedSort(plan: SqlPlan, columns: SqlColumn[]): boolean {
  return plan.orderBy.some(({ field }) => columns.some((column) =>
    column.name.toLowerCase() === field.toLowerCase() && column.projection.kind === "expression"));
}

function sqlRecordValue(values: Record<string, unknown>, field: string): unknown {
  if (Object.hasOwn(values, field)) return values[field];
  const matchingName = Object.keys(values).find((name) => name.toLowerCase() === field.toLowerCase());
  return matchingName === undefined ? undefined : values[matchingName];
}

function evaluateSqlExpression(expression: SqlExpression, fields: Record<string, unknown>, aggregateValues: Record<string, unknown> = {}): unknown {
  if (expression.kind === "literal") return expression.value;
  if (expression.kind === "field") return sqlRecordValue(fields, expression.field) ?? null;
  if (expression.kind === "aggregate") {
    const projection: SqlProjection = {
      kind: "aggregate",
      operation: expression.operation,
      name: "",
      field: expression.field,
      distinct: expression.distinct,
    };
    projection.name = sqlAggregateReference(projection)!;
    return sqlRecordValue(aggregateValues, projection.name) ?? null;
  }
  if (expression.kind === "unary") {
    const value = evaluateSqlExpression(expression.expression, fields, aggregateValues);
    if (value === null || value === undefined) return null;
    if (typeof value !== "number") throw badRequest("SQL unary arithmetic requires a numeric value");
    return expression.operator === "-" ? -value : value;
  }
  if (expression.kind === "binary") {
    const left = evaluateSqlExpression(expression.left, fields, aggregateValues);
    const right = evaluateSqlExpression(expression.right, fields, aggregateValues);
    if (left === null || left === undefined || right === null || right === undefined) return null;
    if (expression.operator === "||") return `${left}${right}`;
    if (typeof left !== "number" || typeof right !== "number") throw badRequest("SQL arithmetic requires numeric values");
    if ((expression.operator === "/" || expression.operator === "%") && right === 0) throw badRequest("SQL division by zero");
    if (expression.operator === "+") return left + right;
    if (expression.operator === "-") return left - right;
    if (expression.operator === "*") return left * right;
    if (expression.operator === "/") return left / right;
    return left % right;
  }
  const values = expression.args.map((argument) => evaluateSqlExpression(argument, fields, aggregateValues));
  const value = values[0];
  const number = (input: unknown): number => {
    if (typeof input !== "number") throw badRequest(`SQL function [${expression.name}] requires numeric values`);
    return input;
  };
  const string = (input: unknown): string => typeof input === "string" ? input : String(input);
  switch (expression.name) {
    case "COALESCE": return values.find((candidate) => candidate !== null && candidate !== undefined) ?? null;
    case "IFNULL": return value === null || value === undefined ? values[1] ?? null : value;
    case "NULLIF": return value === null || value === undefined || value === values[1] ? null : value;
    case "CONCAT": return values.map((candidate) => candidate === null || candidate === undefined ? "" : string(candidate)).join("");
    case "ABS": return value === null || value === undefined ? null : Math.abs(number(value));
    case "CEIL":
    case "CEILING": return value === null || value === undefined ? null : Math.ceil(number(value));
    case "FLOOR": return value === null || value === undefined ? null : Math.floor(number(value));
    case "ROUND": {
      if (value === null || value === undefined) return null;
      const digits = values[1] === undefined || values[1] === null ? 0 : number(values[1]);
      const scale = 10 ** digits;
      return Math.round(number(value) * scale) / scale;
    }
    case "LOWER":
    case "LCASE": return value === null || value === undefined ? null : string(value).toLowerCase();
    case "UPPER":
    case "UCASE": return value === null || value === undefined ? null : string(value).toUpperCase();
    case "LENGTH": return value === null || value === undefined ? null : [...string(value).replace(/ +$/u, "")].length;
    case "CHAR_LENGTH": return value === null || value === undefined ? null : [...string(value)].length;
    case "TRIM": return value === null || value === undefined ? null : string(value).trim();
    case "SUBSTRING":
    case "SUBSTR": {
      if (value === null || value === undefined || values[1] === null || values[1] === undefined) return null;
      const source = [...string(value)];
      const start = Math.max(0, Math.trunc(number(values[1])));
      const length = values[2] === undefined || values[2] === null ? undefined : Math.max(0, Math.trunc(number(values[2])));
      return source.slice(start, length === undefined ? undefined : start + length).join("");
    }
    case "SQRT": return value === null || value === undefined ? null : Math.sqrt(number(value));
    case "POWER": return value === null || value === undefined || values[1] === null || values[1] === undefined
      ? null : Math.pow(number(value), number(values[1]));
    case "MOD": return value === null || value === undefined || values[1] === null || values[1] === undefined
      ? null : number(value) % number(values[1]);
    default: throw badRequest(`SQL function [${expression.name}] is not supported`);
  }
}

function sqlRowsFromResult(
  result: SearchResult,
  plan: SqlPlan,
  columns: SqlColumn[],
  lenient: boolean,
): unknown[][] {
  const groupFields = plan.groupBy.length > 0
    ? plan.groupBy
    : plan.distinct ? [...new Set(plan.projections.flatMap((projection) => sqlProjectionFields(projection, false)))] : [];
  const allAggregates = sqlPlanAggregates(plan);
  const rows: unknown[][] = [];
  const projectAggregateRow = (groupValues: unknown[], aggregationValues: Record<string, unknown>, bucket?: Record<string, unknown>): unknown[] => {
    const groupedFields: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    groupFields.forEach((field, position) => { groupedFields[field] = groupValues[position] ?? null; });
    const aggregateValues: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const projection of allAggregates) {
      const reference = sqlAggregateReference(projection);
      if (!reference) continue;
      const metricIndex = allAggregates.findIndex((candidate) => sqlAggregateReference(candidate) === reference);
      const metric = asObject(aggregationValues[`sql_metric_${metricIndex}`]);
      const value = projection.operation === "COUNT" && projection.field === "*"
        ? Number(bucket?.doc_count ?? result.hits.total.value)
        : metric?.value ?? null;
      aggregateValues[reference] = value;
      aggregateValues[projection.name] = value;
    }
    return columns.map((column) => {
      const projection = column.projection;
      if (projection.kind === "field") {
        const groupIndex = groupFields.indexOf(projection.field ?? "");
        return groupIndex >= 0 ? groupValues[groupIndex] ?? null : null;
      }
      if (projection.kind === "aggregate") {
        const reference = sqlAggregateReference(projection)!;
        return sqlRecordValue(aggregateValues, reference) ?? null;
      }
      return projection.expression ? evaluateSqlExpression(projection.expression, groupedFields, aggregateValues) : null;
    });
  };
  const passesHaving = (row: unknown[], groupValues: unknown[], aggregationValues: Record<string, unknown>, bucket?: Record<string, unknown>): boolean => {
    if (!plan.having) return true;
    const values: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    groupFields.forEach((field, position) => { values[field] = groupValues[position] ?? null; });
    columns.forEach((column, position) => {
      const value = row[position];
      values[column.name] = value;
      if (column.projection.kind === "field" && column.projection.field) values[column.projection.field] = value;
      const reference = sqlAggregateReference(column.projection);
      if (reference) values[reference] = value;
    });
    for (const projection of allAggregates) {
      const reference = sqlAggregateReference(projection);
      if (reference) {
        const metricIndex = allAggregates.findIndex((candidate) => sqlAggregateReference(candidate) === reference);
        const metric = asObject(aggregationValues[`sql_metric_${metricIndex}`]);
        values[projection.name] = projection.operation === "COUNT" && projection.field === "*"
          ? Number(bucket?.doc_count ?? result.hits.total.value)
          : metric?.value ?? null;
        values[reference] = values[projection.name];
      }
    }
    return matchesSqlPredicate(plan.having, values);
  };

  const hasComputedSort = sqlHasComputedSort(plan, columns);
  const sortRows = (input: unknown[][]): unknown[][] => {
    if (!hasComputedSort) return input;
    return input.sort((left, right) => {
      for (const order of plan.orderBy) {
        const position = columns.findIndex((column) => column.name.toLowerCase() === order.field.toLowerCase()
          || column.projection.kind === "field" && column.projection.field?.toLowerCase() === order.field.toLowerCase());
        if (position < 0) continue;
        const leftValue = left[position];
        const rightValue = right[position];
        const comparison = leftValue === null || leftValue === undefined
          ? rightValue === null || rightValue === undefined ? 0 : 1
          : rightValue === null || rightValue === undefined ? -1
            : typeof leftValue === "number" && typeof rightValue === "number" ? leftValue - rightValue
              : Buffer.compare(Buffer.from(String(leftValue), "utf8"), Buffer.from(String(rightValue), "utf8"));
        if (comparison !== 0) return order.order === "asc" ? comparison : -comparison;
      }
      return 0;
    });
  };

  const finishRows = (): unknown[][] => {
    let output = rows;
    if (plan.distinct) {
      const seen = new Set<string>();
      output = output.filter((row) => {
        const key = JSON.stringify(row);
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      });
    }
    output = sortRows(output);
    return plan.groupBy.length > 0 || allAggregates.length > 0 || plan.distinct || hasComputedSort
      ? output.slice(plan.offset, plan.limit === undefined ? undefined : plan.offset + plan.limit)
      : output;
  };

  if (groupFields.length > 0) {
    const root = asObject(result.aggregations) ?? {};
    const visit = (parent: Record<string, unknown>, depth: number, values: unknown[]): void => {
      const aggregation = asObject(parent[`sql_group_${depth}`]);
      const buckets = Array.isArray(aggregation?.buckets) ? aggregation.buckets : [];
      for (const rawBucket of buckets) {
        const bucket = asObject(rawBucket);
        if (!bucket) continue;
        const nextValues = [...values, bucket.key ?? null];
        if (depth + 1 < groupFields.length) visit(bucket, depth + 1, nextValues);
        else {
          const row = projectAggregateRow(nextValues, bucket, bucket);
          if (passesHaving(row, nextValues, bucket, bucket)) rows.push(row);
        }
      }
    };
    visit(root, 0, []);
    return finishRows();
  }
  if (allAggregates.length > 0) {
    rows.push(projectAggregateRow([], asObject(result.aggregations) ?? {}));
    return finishRows();
  }
  rows.push(...result.hits.hits.map((hit) => columns.map((column) => sqlCell(hit, column, lenient))));
  return finishRows();
}

function sqlResponseFormat(request: IncomingMessage, url: URL, body: Record<string, unknown>): string {
  const accepted = String(request.headers.accept ?? "").toLowerCase();
  const format = String(url.searchParams.get("format") ?? body.format ?? (
    accepted.includes("text/csv") ? "csv" : accepted.includes("text/tab-separated-values") ? "tsv"
      : accepted.includes("smile") ? "smile" : accepted.includes("cbor") ? "cbor"
        : accepted.includes("yaml") ? "yaml" : "json"
  )).toLowerCase();
  if (!["csv", "json", "tsv", "txt", "yaml", "cbor", "smile"].includes(format)) {
    throw badRequest(`unsupported SQL response format [${format}]`);
  }
  return format;
}

const DEFAULT_SQL_PAGE_TIMEOUT = "45s";
const DEFAULT_SQL_PAGE_TIMEOUT_MILLISECONDS = 45_000;

function sqlDurationMilliseconds(value: unknown, defaultMilliseconds: number): number {
  if (value === undefined || value === null) return defaultMilliseconds;
  if (String(value) === "-1") return Number.MAX_SAFE_INTEGER;
  if (String(value) === "0") return 0;
  if (typeof value === "number" && Number.isFinite(value)) return Math.max(0, value);
  const match = /^(\d+)(ms|s|m|h|d)$/.exec(String(value));
  if (!match) throw badRequest(`invalid SQL duration [${String(value)}]`);
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  return Number(match[1]) * unit;
}

async function clearSqlShardScrolls(context: RequestContext, shards: SqlShardScrollState[]): Promise<void> {
  const internalToken = context.engine.getSecurityInternalToken();
  const maxResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
  await Promise.all(shards.map(async (shard) => {
    if (!shard.scrollId) return;
    try {
      if (shard.node.id === context.cluster.localNode.id) {
        context.engine.releaseScroll(shard.scrollId);
      } else {
        await requestNodeJson(
          shard.node,
          "/_internal/search/shard-scroll/clear",
          internalToken,
          30_000,
          "POST",
          { scroll_id: shard.scrollId },
          1024,
        );
      }
    } catch {}
  }));
}

async function clearSqlCursor(context: RequestContext, id: string, cursor?: SqlCursorContext): Promise<void> {
  if (!cursor) return;
  if (cursor?.distributed) await clearSqlShardScrolls(context, cursor.distributed.shards);
  else context.engine.releaseScroll(id);
}

async function pruneSqlAsyncSearches(context: RequestContext, now = Date.now()): Promise<void> {
  for (const [id, search] of context.sqlAsyncSearches) {
    if (search.isRunning) continue;
    if (search.expiresAt > now) continue;
    context.sqlAsyncSearches.delete(id);
    if (search.cursor) {
      const cursor = context.sqlCursors.get(search.cursor);
      context.sqlCursors.delete(search.cursor);
      await clearSqlCursor(context, search.cursor, cursor);
    }
  }
}

async function pruneSqlCursors(context: RequestContext, now = Date.now()): Promise<void> {
  for (const [id, cursor] of context.sqlCursors) {
    if (cursor.expiresAt === undefined || cursor.expiresAt > now) continue;
    context.sqlCursors.delete(id);
    await clearSqlCursor(context, id, cursor);
  }
}

function sqlTextValue(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function sendSqlResult(
  response: ServerResponse,
  columns: SqlColumn[],
  rows: unknown[][],
  format: string,
  columnar: boolean,
  cursor?: string,
  header = true,
  asyncState?: { id?: string; isRunning: boolean; isPartial: boolean },
): void {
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
    if (format === "cbor" || format === "smile") sendBinary(response, 200, output, format);
    else sendText(response, 200, format === "yaml" ? stringifyYaml(output) : JSON.stringify(output), format === "yaml" ? "application/yaml; charset=utf-8" : "application/json; charset=utf-8");
    return;
  }
  if (cursor) response.setHeader("Cursor", cursor);
  if (asyncState) {
    if (asyncState.id !== undefined) response.setHeader("Async-ID", asyncState.id);
    response.setHeader("Async-partial", String(asyncState.isPartial));
    response.setHeader("Async-running", String(asyncState.isRunning));
  }
  if (format === "csv" || format === "tsv") {
    const separator = format === "csv" ? "," : "\t";
    const encode = (value: unknown): string => {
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
  const border = `+${widths.map((width) => "-".repeat(width + 2)).join("+")}+`;
  const lines = [
    border,
    ...(header ? [textRows[0]!.map((cell, position) => ` ${cell.padEnd(widths[position]!)} `).join("|")].map((line) => `|${line}|`) : []),
    ...(header ? [border] : []),
    ...rows.map((row) => `|${row.map((cell, position) => ` ${sqlTextValue(cell).padEnd(widths[position]!)} `).join("|")}|`),
    border,
  ];
  sendText(response, 200, lines.join("\n") + "\n");
}

function sqlAsyncStatus(search: SqlAsyncContext): Record<string, unknown> {
  const result: Record<string, unknown> = {
    id: search.id,
    is_running: search.isRunning,
    is_partial: search.isPartial,
    start_time_in_millis: search.startTime,
    expiration_time_in_millis: search.expiresAt,
  };
  if (search.completionTime !== undefined) result.completion_time_in_millis = search.completionTime;
  if (!search.isRunning) result.completion_status = search.errorStatusCode ?? 200;
  if (search.error) result.error = search.error;
  return result;
}

function assertSqlSearchAccess(
  context: RequestContext,
  principal: AuthenticatedPrincipal | undefined,
  ownerUsername: string | undefined,
  allowCancelTask = false,
): void {
  if (!context.securityEnabled || principal?.authenticationType === "internal") return;
  if (ownerUsername !== undefined && principal && principalIdentity(principal) === ownerUsername) return;
  if (allowCancelTask && principal && principalHasClusterPrivilege(principal, "cancel_task")) return;
  throw securityException("user is not authorized to access this saved search", 403);
}

async function waitForSqlAsyncSearch(search: SqlAsyncContext, timeoutMilliseconds: number): Promise<void> {
  if (!search.isRunning || timeoutMilliseconds <= 0) return;
  if (timeoutMilliseconds >= Number.MAX_SAFE_INTEGER) {
    await search.completion;
    return;
  }
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      search.completion,
      new Promise<void>((resolve) => { timeout = setTimeout(resolve, timeoutMilliseconds); }),
    ]);
  } finally {
    if (timeout) clearTimeout(timeout);
  }
}

async function openSqlDistributedCursor(
  context: RequestContext,
  patterns: string,
  request: SearchRequest,
  pageTimeout: unknown,
  offset: number,
  allowPartial: boolean,
): Promise<SqlDistributedCursorState | undefined> {
  const indices = context.engine.resolveAuthorizedIndices(patterns);
  if (context.engine.hasRestrictedIndexReads(patterns)) return undefined;
  if (indices.length === 0) return undefined;
  for (const metadata of indices) context.engine.assertIndexMetadataReadable(metadata.name);
  await reconcileLocalShardCopiesForRequest(context);
  const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
  const targets = indices.flatMap((metadata) => {
    const shards = request.routing === undefined
      ? Array.from({ length: primaryShardCount(metadata) }, (_, shard) => shard)
      : [...new Set(request.routing.split(",").flatMap((routing) => shardsForRouting(metadata, routing)))].sort((left, right) => left - right);
    const allocations = allocationPlan.get(metadata.name);
    return shards.map((shard) => ({ index: metadata.name, shard, copies: allocations?.get(shard) ?? [] }));
  });
  const shardRequest: SearchRequest = {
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
  const outcomes = new Array<SqlShardScrollState | { failure: true }>(targets.length);
  const fatalErrors: unknown[] = [];
  let nextTarget = 0;
  const runTarget = async (target: typeof targets[number]): Promise<SqlShardScrollState | { failure: true }> => {
    const copies = target.copies
      .filter((copy) => copy.state === "STARTED" && copy.node !== undefined)
      .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
    for (const copy of copies) {
      const node = copy.node!;
      try {
        const result = node.id === localNodeId
          ? await context.engine.searchShard(target.index, target.shard, shardRequest)
          : await requestNodeJson(
            node,
            `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`,
            internalToken,
            30_000,
            "POST",
            { request: shardRequest },
            maxResponseBytes,
          ) as unknown as SearchResult;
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
      } catch (error) {
        if (error instanceof ApiError && error.statusCode < 500) throw error;
        if (error instanceof NodeRequestError && error.statusCode < 500) throw apiErrorFromNodeRequest(error);
      }
    }
    return { failure: true };
  };
  const worker = async (): Promise<void> => {
    while (true) {
      const position = nextTarget++;
      if (position >= targets.length) return;
      try {
        outcomes[position] = await runTarget(targets[position]!);
      } catch (error) {
        fatalErrors.push(error);
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));
  const shards = outcomes.filter((outcome): outcome is SqlShardScrollState => outcome !== undefined && !("failure" in outcome));
  const failedShards = outcomes.filter((outcome) => outcome !== undefined && "failure" in outcome).length;
  if (fatalErrors.length > 0 || failedShards > 0 && (!allowPartial || shards.length === 0)) {
    await clearSqlShardScrolls(context, shards);
    if (fatalErrors.length > 0) throw fatalErrors[0];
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

async function fetchSqlShardScrollPage(
  context: RequestContext,
  cursor: SqlDistributedCursorState,
  shard: SqlShardScrollState,
): Promise<void> {
  if (!shard.active || !shard.scrollId) return;
  const maxResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
  try {
    const page = shard.node.id === context.cluster.localNode.id
      ? context.engine.scroll(shard.scrollId, cursor.pageTimeout)
      : await requestNodeJson(
        shard.node,
        "/_internal/search/shard-scroll",
        context.engine.getSecurityInternalToken(),
        30_000,
        "POST",
        { scroll_id: shard.scrollId, keep_alive: cursor.pageTimeout },
        maxResponseBytes,
      ) as unknown as SearchResult;
    if (!Array.isArray(page.hits?.hits)) throw new ApiError(503, "search_phase_execution_exception", "shard scroll returned an invalid hit page");
    if (typeof page._scroll_id === "string") shard.scrollId = page._scroll_id;
    shard.hits = [...page.hits.hits];
    shard.position = 0;
    shard.fetched += shard.hits.length;
    shard.active = shard.hits.length > 0 && shard.fetched < shard.total;
  } catch (error) {
    if (!cursor.allowPartial) {
      throw new ApiError(503, "search_phase_execution_exception", error instanceof Error ? error.message : String(error));
    }
    cursor.failedShards += 1;
    shard.active = false;
    shard.hits = [];
    shard.position = 0;
  }
}

async function nextSqlDistributedHit(
  context: RequestContext,
  cursor: SqlDistributedCursorState,
): Promise<SearchResult["hits"]["hits"][number] | undefined> {
  const refill = cursor.shards.filter((shard) => shard.active && shard.position >= shard.hits.length);
  await Promise.all(refill.map((shard) => fetchSqlShardScrollPage(context, cursor, shard)));
  let selected: SqlShardScrollState | undefined;
  for (const shard of cursor.shards) {
    if (shard.position >= shard.hits.length) continue;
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
    if (comparison < 0) selected = shard;
  }
  if (!selected) return undefined;
  return selected.hits[selected.position++]!;
}

function sqlDistributedPageResult(
  cursor: SqlDistributedCursorState,
  hits: SearchResult["hits"]["hits"],
): SearchResult {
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

async function readSqlDistributedPage(
  context: RequestContext,
  cursorContext: SqlCursorContext,
): Promise<{ rows: unknown[][]; finished: boolean; isPartial: boolean }> {
  const distributed = cursorContext.distributed!;
  const hits: SearchResult["hits"]["hits"] = [];
  try {
    while (hits.length < cursorContext.fetchSize
      && cursorContext.rowsReturned + hits.length < cursorContext.maxRows) {
      const hit = await nextSqlDistributedHit(context, distributed);
      if (!hit) break;
      if (distributed.offsetRemaining > 0) {
        distributed.offsetRemaining -= 1;
        continue;
      }
      hits.push(hit);
    }
    const rows = sqlRowsFromResult(
      sqlDistributedPageResult(distributed, hits),
      cursorContext.plan,
      cursorContext.columns,
      cursorContext.fieldMultiValueLeniency,
    );
    cursorContext.rowsReturned += rows.length;
    const hasMore = distributed.shards.some((shard) => shard.position < shard.hits.length || shard.active);
    const finished = cursorContext.rowsReturned >= cursorContext.maxRows || !hasMore;
    if (finished) await clearSqlShardScrolls(context, distributed.shards);
    return { rows, finished, isPartial: distributed.failedShards > 0 };
  } catch (error) {
    await clearSqlShardScrolls(context, distributed.shards);
    throw error;
  }
}

async function collectSqlDistributedHits(
  context: RequestContext,
  cursor: SqlDistributedCursorState,
): Promise<SearchResult["hits"]["hits"]> {
  const hits: SearchResult["hits"]["hits"] = [];
  try {
    while (true) {
      const hit = await nextSqlDistributedHit(context, cursor);
      if (!hit) return hits;
      hits.push(hit);
    }
  } finally {
    await clearSqlShardScrolls(context, cursor.shards);
  }
}

function sqlColumnsAndRequest(
  engine: ElasticsearchEngine,
  body: Record<string, unknown>,
  queryString: string,
  fetchSize: number,
): { plan: SqlPlan; columns: SqlColumn[]; request: Record<string, unknown> } {
  const parameters = body.params ?? [];
  if (!Array.isArray(parameters)) throw badRequest("SQL [params] must be an array");
  const plan = parseSqlQuery(queryString, parameters);
  const columns = resolveSqlColumns(engine, plan);
  const request = compileSqlQuery(plan, fetchSize);
  const fields = sqlSearchFields(columns);
  if (fields.length > 0) request.fields = fields;
  if (body.filter !== undefined) {
    const filter = asObject(body.filter);
    if (!filter) throw badRequest("SQL [filter] must be a query object");
    request.query = { bool: { filter: [request.query, filter] } };
  }
  if (body.runtime_mappings !== undefined) {
    const runtimeMappings = asObject(body.runtime_mappings);
    if (!runtimeMappings) throw badRequest("SQL [runtime_mappings] must be an object");
    request.runtime_mappings = runtimeMappings;
  }
  return { plan, columns, request };
}

async function handleSqlQuery(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  url: URL,
  principal: AuthenticatedPrincipal | undefined,
): Promise<void> {
  await pruneSqlAsyncSearches(context);
  await pruneSqlCursors(context);
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const pageTimeout = body.page_timeout ?? DEFAULT_SQL_PAGE_TIMEOUT;
  const pageTimeoutMilliseconds = sqlDurationMilliseconds(pageTimeout, DEFAULT_SQL_PAGE_TIMEOUT_MILLISECONDS);
  const format = sqlResponseFormat(request, url, body);
  const columnar = body.columnar ?? false;
  if (typeof columnar !== "boolean") throw badRequest("SQL [columnar] must be a boolean");
  if (columnar && !["json", "yaml", "cbor", "smile"].includes(format)) throw badRequest("SQL columnar results require JSON, YAML, CBOR, or SMILE format");
  const header = url.searchParams.get("header") !== "false";
  const cursorId = body.cursor;
  if (cursorId !== undefined) {
    if (typeof cursorId !== "string" || cursorId.length === 0) throw badRequest("SQL [cursor] must be a non-empty string");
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
      let page: { rows: unknown[][]; finished: boolean; isPartial: boolean };
      try {
        page = await readSqlDistributedPage(context, cursorContext);
      } catch (error) {
        context.sqlCursors.delete(cursorId);
        throw error;
      }
      if (page.finished) context.sqlCursors.delete(cursorId);
      sendSqlResult(response, cursorContext.columns, page.rows, format, columnar, page.finished ? undefined : cursorId, header);
      return;
    }
    cursorContext.expiresAt = Date.now() + pageTimeoutMilliseconds;
    const rawPage = context.engine.scroll(cursorId, pageTimeout);
    const remaining = cursorContext.maxRows - cursorContext.rowsReturned;
    const hits = rawPage.hits.hits.slice(0, Math.max(0, remaining));
    const page: SearchResult = { ...rawPage, hits: { ...rawPage.hits, hits } };
    const rows = sqlRowsFromResult(page, cursorContext.plan, cursorContext.columns, cursorContext.fieldMultiValueLeniency);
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
  if (typeof queryString !== "string" || queryString.length === 0) throw badRequest("SQL request requires a [query]");
  const fetchSize = body.fetch_size === undefined ? 1_000 : Number(body.fetch_size);
  if (!Number.isSafeInteger(fetchSize) || fetchSize < 1 || fetchSize > 10_000) {
    throw badRequest("SQL [fetch_size] must be an integer between 1 and 10000");
  }
  const { plan, columns, request: searchBody } = sqlColumnsAndRequest(context.engine, body, queryString, fetchSize);
  const fieldMultiValueLeniency = body.field_multi_value_leniency ?? false;
  if (typeof fieldMultiValueLeniency !== "boolean") throw badRequest("SQL [field_multi_value_leniency] must be a boolean");
  const allowPartial = body.allow_partial_search_results ?? false;
  if (typeof allowPartial !== "boolean") throw badRequest("SQL [allow_partial_search_results] must be a boolean");
  searchBody.allow_partial_search_results = allowPartial;
  const keepOnCompletion = body.keep_on_completion ?? false;
  if (typeof keepOnCompletion !== "boolean") throw badRequest("SQL [keep_on_completion] must be a boolean");
  const waitValue = body.wait_for_completion_timeout ?? url.searchParams.get("wait_for_completion_timeout") ?? undefined;
  const waitMilliseconds = waitValue === undefined ? undefined : sqlDurationMilliseconds(waitValue, 0);
  const isAggregate = plan.groupBy.length > 0 || plan.distinct || sqlPlanAggregates(plan).length > 0;
  const computedSort = !isAggregate && sqlHasComputedSort(plan, columns);
  if (!isAggregate) searchBody.scroll = pageTimeout;
  if (computedSort) {
    searchBody.from = 0;
    searchBody.size = fetchSize;
  }
  const executeSearch = async (): Promise<{ rows: unknown[][]; cursor?: string; isPartial: boolean }> => {
    if (isAggregate) {
      const result = await executeSearchWithShardFallback(context, plan.index, searchBody as unknown as SearchRequest);
      return {
        rows: sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency),
        isPartial: result._shards.failed > 0,
      };
    }
    if (plan.limit === 0) return { rows: [], isPartial: false };

    const distributed = await openSqlDistributedCursor(
      context,
      plan.index,
      searchBody as unknown as SearchRequest,
      pageTimeout,
      plan.offset,
      allowPartial,
    );
    if (distributed) {
      if (computedSort) {
        const hits = await collectSqlDistributedHits(context, distributed);
        const result = sqlDistributedPageResult(distributed, hits);
        const allRows = sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency);
        const rows = allRows.slice(0, fetchSize);
        const remainingRows = allRows.slice(fetchSize);
        let cursor: string | undefined;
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
            remainingRows,
            expiresAt: Date.now() + pageTimeoutMilliseconds,
          });
        }
        return { rows, ...(cursor ? { cursor } : {}), isPartial: distributed.failedShards > 0 };
      }

      const cursorContext: SqlCursorContext = {
        columns,
        plan,
        ...(principal?.username ? { ownerUsername: principalIdentity(principal) } : {}),
        fetchSize,
        rowsReturned: 0,
        maxRows: plan.limit ?? Number.POSITIVE_INFINITY,
        fieldMultiValueLeniency,
        distributed,
        expiresAt: Date.now() + pageTimeoutMilliseconds,
      };
      const page = await readSqlDistributedPage(context, cursorContext);
      let cursor: string | undefined;
      if (!page.finished) {
        cursor = randomUUID();
        context.sqlCursors.set(cursor, cursorContext);
      }
      return { rows: page.rows, ...(cursor ? { cursor } : {}), isPartial: distributed.failedShards > 0 };
    }

    const initialResult = context.engine.search(plan.index, searchBody as unknown as SearchRequest);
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
          if (nextPage.hits.hits.length === 0) break;
        }
        result = { ...initialResult, hits: { ...initialResult.hits, hits } };
      }
      const allRows = sqlRowsFromResult(result, plan, columns, fieldMultiValueLeniency);
      let rows = allRows;
      const rowLimit = plan.limit ?? Number.POSITIVE_INFINITY;
      let hasNextPage: boolean;
      let cursor: string | undefined;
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
            remainingRows,
            expiresAt: Date.now() + pageTimeoutMilliseconds,
          });
        }
      } else {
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
          expiresAt: Date.now() + pageTimeoutMilliseconds,
        });
        cursor = result._scroll_id;
        retainScroll = true;
      }
      return { rows, ...(cursor ? { cursor } : {}), isPartial: false };
    } finally {
      if (scrollId && !retainScroll) context.engine.clearScroll(scrollId);
    }
  };

  if (waitMilliseconds === undefined) {
    const result = await executeSearch();
    sendSqlResult(response, columns, result.rows, format, columnar, result.cursor, header);
    return;
  }

  let complete = (): void => {};
  const completion = new Promise<void>((resolve) => { complete = resolve; });
  const startTime = Date.now();
  const keepAlive = sqlDurationMilliseconds(body.keep_alive ?? url.searchParams.get("keep_alive"), 5 * 24 * 60 * 60 * 1_000);
  const asyncSearch: SqlAsyncContext = {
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
    if (asyncSearch.isStopped) return;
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
      if (result.cursor) asyncSearch.cursor = result.cursor;
      asyncSearch.isPartial = result.isPartial;
    } catch (error) {
      asyncSearch.error = error instanceof ApiError
        ? { type: error.type, reason: error.message }
        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
      asyncSearch.errorStatusCode = error instanceof ApiError ? error.statusCode : 500;
      asyncSearch.isPartial = false;
    } finally {
      if (asyncSearch.isRunning) {
        asyncSearch.isRunning = false;
        asyncSearch.completionTime = Date.now();
        asyncSearch.expiresAt = asyncSearch.completionTime + asyncSearch.keepAlive;
        asyncSearch.complete();
      }
    }
  });
  await waitForSqlAsyncSearch(asyncSearch, waitMilliseconds);
  if (!asyncSearch.isRunning && !keepOnCompletion) context.sqlAsyncSearches.delete(asyncSearch.id);
  if (asyncSearch.error && !asyncSearch.isRunning && !keepOnCompletion) {
    sendJson(response, asyncSearch.errorStatusCode ?? 500, {
      error: asyncSearch.error,
      status: asyncSearch.errorStatusCode ?? 500,
    });
    return;
  }
  if (!asyncSearch.isRunning && !keepOnCompletion) {
    sendSqlResult(response, columns, asyncSearch.rows, format, columnar, asyncSearch.cursor, header,
      asyncSearch.isPartial ? { isRunning: false, isPartial: true } : undefined);
    return;
  }
  sendSqlResult(response, columns, asyncSearch.rows, format, columnar, asyncSearch.cursor, header, {
    id: asyncSearch.id,
    isRunning: asyncSearch.isRunning,
    isPartial: asyncSearch.isPartial,
  });
}

function pruneEsqlAsyncQueries(context: RequestContext, now = Date.now()): void {
  for (const [id, query] of context.esqlAsyncQueries) {
    if (query.expiresAt > now) continue;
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

function esqlBooleanOption(name: string, body: Record<string, unknown>, url: URL, defaultValue: boolean): boolean {
  const value = body[name] ?? url.searchParams.get(name) ?? undefined;
  if (value === undefined) return defaultValue;
  if (typeof value === "boolean") return value;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest(`ES|QL [${name}] must be a boolean`);
}

function esqlResponseFormat(request: IncomingMessage, url: URL, body: Record<string, unknown>): { format: string; delimiter: string; header: boolean } {
  const accepted = String(request.headers.accept ?? "").toLowerCase();
  const format = String(url.searchParams.get("format") ?? body.format ?? (
    accepted.includes("text/csv") ? "csv" : accepted.includes("text/tab-separated-values") ? "tsv"
      : accepted.includes("text/markdown") || accepted.includes("text/vnd.elasticsearch+markdown") ? "md"
        : accepted.includes("text/plain") ? "txt" : accepted.includes("smile") ? "smile"
        : accepted.includes("cbor") ? "cbor" : accepted.includes("arrow") ? "arrow"
          : accepted.includes("yaml") ? "yaml" : "json"
  )).toLowerCase();
  if (!["csv", "json", "tsv", "txt", "md", "yaml", "cbor", "smile", "arrow"].includes(format)) {
    throw badRequest(`unsupported ES|QL response format [${format}]`);
  }
  const delimiter = url.searchParams.get("delimiter") ?? ",";
  if (format !== "csv" && url.searchParams.has("delimiter")) throw badRequest("ES|QL [delimiter] is only valid with CSV format");
  if (format === "csv" && Array.from(delimiter).length !== 1) throw badRequest("ES|QL [delimiter] must be one character");
  const headerParameter = url.searchParams.get("header");
  const headerAbsent = headerParameter === null
    ? accepted.split(";").some((parameter) => parameter.trim() === "header=absent")
    : headerParameter.toLowerCase() === "absent";
  if (format === "md" && headerAbsent) {
    throw badRequest("[header=absent] is not supported for the [md] format; markdown tables require a header row");
  }
  return { format, delimiter, header: !headerAbsent };
}

function prepareEsqlResult(result: EsqlResult, columnar: boolean, dropNullColumns: boolean): EsqlResult {
  const allColumns = result.columns;
  const keep = dropNullColumns
    ? allColumns.map((_, position) => position).filter((position) => result.values.some((row) => row[position] !== null && row[position] !== undefined))
    : allColumns.map((_, position) => position);
  const columns = keep.map((position) => allColumns[position]!);
  const rows = result.values.map((row) => keep.map((position) => row[position] ?? null));
  return {
    ...result,
    ...(dropNullColumns ? { all_columns: allColumns } : {}),
    columns,
    values: columnar ? columns.map((_, position) => rows.map((row) => row[position] ?? null)) : rows,
  };
}

function esqlResultWithoutWarnings(result: EsqlResult): Omit<EsqlResult, "warnings"> {
  const payload = { ...result };
  delete payload.warnings;
  return payload;
}

function setEsqlWarningHeaders(response: ServerResponse, warnings?: string[]): void {
  if (!warnings || warnings.length === 0) return;
  const values = warnings.map((warning) => {
    const safe = warning.replace(/[\r\n]/g, " ").replaceAll("\\", "\\\\").replaceAll('"', '\\"')
      .replace(/[^\x20-\x7e]/g, (character) => encodeURIComponent(character));
    return `299 Elasticsearch-9.6.0 "${safe}"`;
  });
  response.setHeader("Warning", values);
}

function esqlTextValue(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function markdownEscape(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("|", "\\|").replace(/[\r\n]/g, " ");
}

function sendEsqlResult(response: ServerResponse, result: EsqlResult, format: string, delimiter: string, header = true): void {
  setEsqlWarningHeaders(response, result.warnings);
  if (format === "arrow") {
    sendArrow(response, 200, result);
    return;
  }
  if (["json", "yaml", "cbor", "smile"].includes(format)) {
    const output = esqlResultWithoutWarnings(result);
    if (format === "cbor" || format === "smile") sendBinary(response, 200, output, format);
    else sendText(response, 200, format === "yaml" ? stringifyYaml(output) : JSON.stringify(output), format === "yaml" ? "application/yaml; charset=utf-8" : "application/json; charset=utf-8");
    return;
  }
  if (format === "md") {
    const lines = [
      `${result.columns.map((column) => `| ${markdownEscape(column.name)} `).join("")}|`,
      `${result.columns.map(() => "| --- ").join("")}|`,
      ...result.values.map((row) => `${row.map((value) => `| ${markdownEscape(esqlTextValue(value))} `).join("")}|`),
    ];
    sendText(response, 200, `${lines.join("\n")}\n`, "text/markdown; charset=utf-8");
    return;
  }
  if (format === "csv" || format === "tsv") {
    const separator = format === "csv" ? delimiter : "\t";
    const encode = (value: unknown): string => {
      const text = esqlTextValue(value);
      if (format === "csv") return text.includes(delimiter) || /["\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
      return text.replaceAll("\n", "\\n").replaceAll("\t", "\\t");
    };
    const lines = [
      ...(format === "csv" && !header ? [] : [result.columns.map((column) => encode(column.name)).join(separator)]),
      ...result.values.map((row) => row.map(encode).join(separator)),
    ];
    const contentType = format === "csv"
      ? `text/csv; charset=utf-8; header=${header ? "present" : "absent"}`
      : "text/tab-separated-values; charset=utf-8";
    const lineEnding = format === "csv" ? "\r\n" : "\n";
    sendText(response, 200, lines.join(lineEnding) + (lines.length ? lineEnding : ""), contentType);
    return;
  }
  const widths = result.columns.map((column, position) => Math.max(15, column.name.length, ...result.values.map((row) => esqlTextValue(row[position]).length)));
  const lines: string[] = [];
  if (header) {
    lines.push(result.columns.map((column, position) => {
      const left = Math.floor((widths[position]! - column.name.length) / 2);
      return `${" ".repeat(left)}${column.name}${" ".repeat(widths[position]! - column.name.length - left)}`;
    }).join("|"));
    lines.push(widths.map((width) => "-".repeat(width)).join("+"));
  }
  for (const row of result.values) {
    lines.push(row.map((value, position) => {
      const text = esqlTextValue(value);
      return text.length <= widths[position]! ? text.padEnd(widths[position]!) : `${text.slice(0, widths[position]! - 1)}~`;
    }).join("|"));
  }
  sendText(response, 200, lines.join("\n") + "\n");
}

function esqlAsyncStatus(query: EsqlAsyncContext): Record<string, unknown> {
  const response: Record<string, unknown> = {
    id: query.id,
    is_running: query.isRunning,
    is_partial: false,
    start_time_in_millis: query.startTime,
    expiration_time_in_millis: query.expiresAt,
  };
  if (query.completionTime !== undefined) response.completion_time_in_millis = query.completionTime;
  if (query.result) {
    Object.assign(response, esqlResultWithoutWarnings(prepareEsqlResult(query.result, query.columnar, query.dropNullColumns)));
  }
  if (query.error) response.error = query.error;
  return response;
}

function parseEsqlResourceDefinition(
  kind: EsqlResourceKind,
  name: string,
  value: unknown,
): EsqlResourceDefinition {
  const body = asObject(value);
  if (!body) throw badRequest(`ES|QL ${kind.replace("_", " ")} requires an object body`);
  if (kind === "data_source") {
    const unknownField = Object.keys(body).find((field) => !["name", "type", "settings", "description"].includes(field));
    if (unknownField) throw badRequest(`ES|QL data source field [${unknownField}] is not supported`);
    if (typeof body.type !== "string" || !/^[a-z][a-z0-9_-]*$/.test(body.type)) {
      throw badRequest("ES|QL data source [type] must be a lowercase identifier");
    }
    if (body.type !== "s3") throw badRequest(`ES|QL data source type [${body.type}] is not supported`);
    if (body.settings !== undefined && !asObject(body.settings)) throw badRequest("ES|QL data source [settings] must be an object");
    if (body.description !== undefined && typeof body.description !== "string") throw badRequest("ES|QL data source [description] must be a string");
    return { ...body, name };
  }
  if (kind === "dataset") {
    if (typeof body.data_source !== "string" || body.data_source.length === 0) throw badRequest("ES|QL dataset requires [data_source]");
    if (typeof body.resource !== "string" || body.resource.length === 0) throw badRequest("ES|QL dataset requires [resource]");
    if (body.settings !== undefined && !asObject(body.settings)) throw badRequest("ES|QL dataset [settings] must be an object");
    if (body.description !== undefined && typeof body.description !== "string") throw badRequest("ES|QL dataset [description] must be a string");
    return { ...body, name };
  }
  if (typeof body.query !== "string" || body.query.trim().length === 0) throw badRequest("ES|QL view requires a non-empty [query]");
  validateEsqlQuerySyntax(body.query);
  if (body.description !== undefined && typeof body.description !== "string") throw badRequest("ES|QL view [description] must be a string");
  return { ...body, name };
}

function enrichStringList(value: unknown, field: string): string[] {
  const values = typeof value === "string" ? [value] : value;
  if (!Array.isArray(values) || values.length === 0 || values.some((entry) => typeof entry !== "string" || entry.trim().length === 0)) {
    throw badRequest(`enrich policy [${field}] must be a non-empty string or array of strings`);
  }
  return values.map((entry) => (entry as string).trim());
}

function parseEnrichPolicyConfig(value: unknown): { type: EnrichPolicyType; config: EnrichPolicyDefinition["config"] } {
  const body = asObject(value);
  if (!body) throw badRequest("enrich policy requires an object body");
  const policyTypes = (["match", "range", "geo_match"] as const).filter((type) => body[type] !== undefined);
  if (policyTypes.length !== 1) throw badRequest("enrich policy body must define exactly one of [match], [range], or [geo_match]");
  const type = policyTypes[0]!;
  const config = asObject(body[type]);
  if (!config) throw badRequest(`enrich policy [${type}] definition must be an object`);
  if (typeof config.match_field !== "string" || config.match_field.trim().length === 0) {
    throw badRequest(`enrich policy [${type}] requires [match_field]`);
  }
  if (config.query !== undefined && !asObject(config.query)) throw badRequest(`enrich policy [${type}] [query] must be an object`);
  return {
    type,
    config: {
      indices: enrichStringList(config.indices, "indices"),
      match_field: config.match_field.trim(),
      enrich_fields: enrichStringList(config.enrich_fields, "enrich_fields"),
      ...(config.query === undefined ? {} : { query: config.query }),
    },
  };
}

function enrichPolicySummary(policy: EnrichPolicyDefinition): Record<string, unknown> {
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

function pruneEnrichTasks(context: RequestContext, now = Date.now()): void {
  for (const [id, task] of context.enrichTasks) {
    if (task.completionTime !== undefined && now - task.completionTime > 15 * 60 * 1_000) context.enrichTasks.delete(id);
  }
}

async function dispatchEnrichRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_enrich") return false;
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
      if (!name.includes(",") && !name.includes("*") && !name.includes("?")) context.engine.getEnrichPolicy(name);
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
    let complete = (): void => {};
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const task: EnrichTaskContext = { id, name, phase: "SCHEDULED", startTime: Date.now(), completion, complete };
    context.enrichTasks.set(id, task);
    setImmediate(() => {
      task.phase = "RUNNING";
      void context.engine.executeEnrichPolicy(name).then(() => {
        task.phase = "COMPLETE";
      }).catch((error: unknown) => {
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

function eqlDurationMilliseconds(value: unknown, defaultValue: number): number {
  if (value === undefined || value === null || value === "") return defaultValue;
  if (String(value) === "-1") return -1;
  if (String(value) === "0") return 0;
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(String(value));
  if (!match) throw badRequest("EQL duration [" + String(value) + "] is invalid");
  const factor = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  return Number(match[1]) * factor;
}

function eqlExpirationTime(now: number, keepAlive: number): number {
  return keepAlive < 0 ? Number.MAX_SAFE_INTEGER : now + keepAlive;
}

function eqlBooleanOption(name: string, body: Record<string, unknown>, url: URL, defaultValue: boolean): boolean {
  const value = body[name] ?? url.searchParams.get(name) ?? undefined;
  if (value === undefined) return defaultValue;
  if (typeof value === "boolean") return value;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest(`EQL [${name}] must be a boolean`);
}

function pruneEqlAsyncSearches(context: RequestContext, now = Date.now()): void {
  for (const [id, search] of context.eqlAsyncSearches) {
    if (search.expiresAt !== Number.MAX_SAFE_INTEGER && search.expiresAt <= now) context.eqlAsyncSearches.delete(id);
  }
}

function taskNumericId(id: string): number {
  return Number.parseInt(id.replaceAll("-", "").slice(0, 12), 16);
}

function cancelEsqlQuery(query: EsqlAsyncContext): boolean {
  if (!query.isRunning) return false;
  query.isStopped = true;
  query.isRunning = false;
  query.error = { type: "task_cancelled_exception", reason: "ES|QL query was cancelled" };
  query.completionTime = Date.now();
  query.expiresAt = query.completionTime + query.keepAlive;
  query.complete();
  return true;
}

function cancelEqlSearch(search: EqlAsyncContext): boolean {
  if (!search.isRunning) return false;
  search.isStopped = true;
  search.isRunning = false;
  search.error = { type: "task_cancelled_exception", reason: "EQL search was cancelled" };
  search.completionStatus = 400;
  search.completionTime = Date.now();
  search.expiresAt = eqlExpirationTime(search.completionTime, search.keepAlive);
  search.complete();
  return true;
}

function pruneReindexTasks(context: RequestContext, now = Date.now()): void {
  for (const [id, task] of context.reindexTasks) {
    if (!task.running && task.expiresAt <= now) context.reindexTasks.delete(id);
  }
}

function pruneByQueryTasks(context: RequestContext, now = Date.now()): void {
  for (const [id, task] of context.byQueryTasks) {
    if (!task.running && task.expiresAt <= now) context.byQueryTasks.delete(id);
  }
}

function pruneKnnEvalTasks(context: RequestContext, now = Date.now()): void {
  for (const [id, task] of context.knnEvalTasks) {
    if (task.expiresAt <= now) context.knnEvalTasks.delete(id);
  }
}

function reindexTaskProgress(): ReindexProgress {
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

function reindexRequestsPerSecond(url: URL): number {
  const raw = url.searchParams.get("requests_per_second");
  if (raw === null) return -1;
  const value = Number(raw);
  if (!Number.isFinite(value) || value !== -1 && value <= 0) {
    throw badRequest("[requests_per_second] must be [-1] or a positive finite number");
  }
  return value;
}

function signalReindexTaskThrottleWaiters(task: ReindexTaskContext): void {
  for (const wake of task.throttleWaiters) wake();
}

async function waitForReindexThrottle(
  task: ReindexTaskContext,
  batchStartedAt: number,
  batchSize: number,
): Promise<void> {
  while (!task.cancelled) {
    const requestsPerSecond = task.progress.requests_per_second;
    if (requestsPerSecond === -1) break;
    const targetDuration = batchSize * 1_000 / requestsPerSecond;
    const remaining = targetDuration - (performance.now() - batchStartedAt);
    if (remaining <= 0) break;
    task.progress.throttled_until_millis = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(Date.now() + remaining));
    const sleepStartedAt = performance.now();
    await new Promise<void>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const wake = (): void => {
        if (timer !== undefined) clearTimeout(timer);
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

function signalByQueryTaskThrottleWaiters(task: ByQueryTaskContext): void {
  for (const wake of task.throttleWaiters) wake();
  for (const child of task.children ?? []) signalByQueryTaskThrottleWaiters(child);
}

function cancelByQueryTask(task: ByQueryTaskContext): boolean {
  if (!task.running) return false;
  task.cancelled = true;
  for (const child of task.children ?? []) child.cancelled = true;
  signalByQueryTaskThrottleWaiters(task);
  return true;
}

function rethrottleByQueryTask(task: ByQueryTaskContext, requestsPerSecond: number): void {
  task.progress.requests_per_second = requestsPerSecond;
  const children = task.children ?? [];
  for (const child of children) {
    child.progress.requests_per_second = requestsPerSecond === -1 ? -1 : requestsPerSecond / children.length;
  }
  if (task.parent) refreshByQueryTaskAggregate(task.parent);
  else if (task.children) refreshByQueryTaskAggregate(task);
  signalByQueryTaskThrottleWaiters(task);
}

async function waitForByQueryThrottle(
  task: ByQueryTaskContext,
  batchStartedAt: number,
  batchSize: number,
): Promise<void> {
  while (!task.cancelled) {
    const requestsPerSecond = task.progress.requests_per_second;
    if (requestsPerSecond === -1) break;
    const targetDuration = batchSize * 1_000 / requestsPerSecond;
    const remaining = targetDuration - (performance.now() - batchStartedAt);
    if (remaining <= 0) break;
    task.progress.throttled_until_millis = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(Date.now() + remaining));
    if (task.parent) refreshByQueryTaskAggregate(task.parent);
    const sleepStartedAt = performance.now();
    await new Promise<void>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const wake = (): void => {
        if (timer !== undefined) clearTimeout(timer);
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

function createByQueryTask(
  context: RequestContext,
  options: {
    operation: ByQueryTaskContext["operation"];
    indexPattern: string;
    documents: QueryDocumentSnapshot[];
    partial?: Record<string, unknown>;
    script?: ByQueryTaskContext["script"];
    pipeline?: string;
    parentTaskId?: string;
    parent?: ByQueryTaskContext;
    sliceId?: number;
    conflicts: ByQueryTaskContext["conflicts"];
    maxDocs: number;
    scrollSize: number;
    requestsPerSecond: number;
    retainResult: boolean;
  },
): ByQueryTaskContext {
  let complete!: () => void;
  const completion = new Promise<void>((resolve) => { complete = resolve; });
  const id = randomUUID();
  const numericId = taskNumericId(id);
  const taskId = `${context.cluster.localNode.id}:${numericId}`;
  const progress = reindexTaskProgress();
  progress.requests_per_second = options.requestsPerSecond;
  progress.total = options.documents.length;
  if (options.sliceId !== undefined) progress.slice_id = options.sliceId;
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
    throttleWaiters: new Set(),
    completion,
    complete,
    expiresAt: Number.MAX_SAFE_INTEGER,
    retainResult: options.retainResult,
    resultPersisted: false,
  };
}

function byQuerySliceFieldValue(document: QueryDocumentSnapshot, field?: string): string {
  if (!field || field === "_id") return document._id;
  let value: unknown = document._source;
  for (const segment of field.split(".")) {
    const object = asObject(value);
    if (!object || !Object.hasOwn(object, segment)) return document._id;
    value = object[segment];
    if (Array.isArray(value)) value = value[0];
  }
  if (value === undefined || value === null) return document._id;
  if (typeof value === "string") return value;
  return JSON.stringify(value) ?? String(value);
}

function byQuerySliceId(document: QueryDocumentSnapshot, max: number, field?: string): number {
  const value = byQuerySliceFieldValue(document, field);
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
  return ((hash % max) + max) % max;
}

function byQuerySliceCount(context: RequestContext, indexPattern: string, url: URL): number {
  const raw = url.searchParams.get("slices");
  if (raw === null) return 1;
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

function manualByQuerySlice(value: unknown): { id: number; max: number; field?: string } | undefined {
  if (value === undefined) return undefined;
  const slice = asObject(value);
  if (!slice) throw badRequest("[slice] must be an object");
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

function createByQuerySliceTasks(context: RequestContext, task: ByQueryTaskContext, sliceCount: number): void {
  const partitions = Array.from({ length: sliceCount }, () => [] as QueryDocumentSnapshot[]);
  for (const document of task.documents) partitions[byQuerySliceId(document, sliceCount)]!.push(document);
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

function refreshByQueryTaskAggregate(task: ByQueryTaskContext): void {
  if (!task.children) return;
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

async function runByQueryTask(context: RequestContext, task: ByQueryTaskContext): Promise<void> {
  const startedAt = performance.now();
  try {
    if (task.children) {
      await Promise.all(task.children.map((child) => runByQueryTask(context, child)));
      refreshByQueryTaskAggregate(task);
      const childError = task.children.find((child) => child.error)?.error;
      if (childError) task.error = childError;
    } else {
      let batchStartedAt = performance.now();
      let batchSize = 0;
      for (let index = 0; index < task.documents.length; index += 1) {
        if (task.cancelled || task.processed >= task.maxDocs) break;
        const document = task.documents[index]!;
        batchSize += 1;
        const writeParameters = new URLSearchParams({
          if_seq_no: String(document._seq_no),
          if_primary_term: String(document._primary_term),
        });
        if (task.script) writeParameters.set("_update_by_query", "true");
        if (task.pipeline !== undefined) writeParameters.set("pipeline", task.pipeline);
        let stopAfterBatch = false;
        try {
          if (task.operation === "delete") {
            await writeDocumentOnPrimary(context, document._index, document._id, document._routing,
              "DELETE", "_doc", undefined, writeParameters);
            task.progress.deleted += 1;
          } else {
            const updateBody = task.script
              ? { script: { source: task.script.source, params: task.script.params } }
              : { doc: task.partial };
            const result = asObject(await writeDocumentOnPrimary(context, document._index, document._id, document._routing,
              "POST", "_update", updateBody, writeParameters));
            if (result?.result === "noop") task.progress.noops += 1;
            else if (result?.result === "deleted") task.progress.deleted += 1;
            else task.progress.updated += 1;
          }
          task.processed += 1;
        } catch (error) {
          const failure = bulkError(error);
          if (failure.status === 409) task.progress.version_conflicts += 1;
          task.progress.failures.push({
            _index: document._index,
            _id: document._id,
            status: failure.status,
            cause: { type: failure.type, reason: failure.reason },
          });
          if (failure.status !== 409 || task.conflicts === "abort") stopAfterBatch = true;
        }
        if (task.parent) refreshByQueryTaskAggregate(task.parent);
        const batchComplete = batchSize >= task.scrollSize || index === task.documents.length - 1
          || stopAfterBatch || task.cancelled || task.processed >= task.maxDocs;
        if (batchComplete) {
          task.progress.batches += 1;
          await waitForByQueryThrottle(task, batchStartedAt, batchSize);
          if (task.parent) refreshByQueryTaskAggregate(task.parent);
          batchStartedAt = performance.now();
          batchSize = 0;
        }
        if (stopAfterBatch || task.cancelled || task.processed >= task.maxDocs) break;
      }
    }
    if (task.parent) refreshByQueryTaskAggregate(task.parent);
    if (task.cancelled) task.progress.cancelled = "Task cancelled";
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
  } catch (error) {
    task.error = error instanceof ApiError
      ? { type: error.type, reason: error.message }
      : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
  } finally {
    task.documents = [];
    task.expiresAt = task.retainResult ? Date.now() + 24 * 60 * 60 * 1_000 : Date.now();
    if (task.retainResult) {
      const snapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
      if (snapshot) {
        try {
          await persistAsyncTaskResult(context, snapshot);
          task.resultPersisted = true;
        } catch (error) {
          task.error ??= error instanceof ApiError
            ? { type: error.type, reason: error.message }
            : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
        }
      }
    }
    task.running = false;
    task.complete();
    if (!task.retainResult) context.byQueryTasks.delete(task.id);
  }
}

function createReindexTask(
  context: RequestContext,
  sourceIndex: string,
  destinationIndex: string,
  documents: ReindexTaskContext["documents"],
  opType: "index" | "create",
  requestsPerSecond: number,
  retainResult: boolean,
  pipeline?: string,
): ReindexTaskContext {
  let complete!: () => void;
  const completion = new Promise<void>((resolve) => { complete = resolve; });
  const id = randomUUID();
  const numericId = taskNumericId(id);
  const taskId = `${context.cluster.localNode.id}:${numericId}`;
  return {
    id,
    taskId,
    sourceIndex,
    destinationIndex,
    description: `reindex from [${sourceIndex}] to [${destinationIndex}]`,
    opType,
    ...(pipeline === undefined ? {} : { pipeline }),
    documents,
    startTime: Date.now(),
    running: true,
    cancelled: false,
    progress: { ...reindexTaskProgress(), requests_per_second: requestsPerSecond },
    throttleWaiters: new Set(),
    completion,
    complete,
    expiresAt: Number.MAX_SAFE_INTEGER,
    retainResult,
    resultPersisted: false,
  };
}

async function runReindexTask(context: RequestContext, task: ReindexTaskContext): Promise<void> {
  const startedAt = performance.now();
  try {
    let batchStartedAt = performance.now();
    let batchSize = 0;
    for (let documentIndex = 0; documentIndex < task.documents.length; documentIndex += 1) {
      const document = task.documents[documentIndex]!;
      if (task.cancelled) break;
      task.progress.total += 1;
      batchSize += 1;
      const queryParameters = new URLSearchParams();
      if (task.pipeline !== undefined) queryParameters.set("pipeline", task.pipeline);
      try {
        const result = asObject(await writeDocumentOnPrimary(
          context,
          task.destinationIndex,
          document._id,
          document._routing,
          "PUT",
          task.opType === "create" ? "_create" : "_doc",
          document._source,
          queryParameters,
        ));
        if (result?.result === "created") task.progress.created += 1;
        else task.progress.updated += 1;
      } catch (error) {
        const failure = bulkError(error);
        if (failure.status === 409) task.progress.version_conflicts += 1;
        task.progress.failures.push({
          _index: task.destinationIndex,
          _id: document._id,
          status: failure.status,
          cause: { type: failure.type, reason: failure.reason },
        });
      }
      task.progress.batches = Math.ceil(task.progress.total / 1_000);
      if (batchSize === 1_000 || documentIndex === task.documents.length - 1) {
        await waitForReindexThrottle(task, batchStartedAt, batchSize);
        batchStartedAt = performance.now();
        batchSize = 0;
      }
    }
    if (task.cancelled) task.progress.cancelled = "Task cancelled";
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
  } catch (error) {
    task.error = error instanceof ApiError
      ? { type: error.type, reason: error.message }
      : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
  } finally {
    task.documents = [];
    task.expiresAt = task.retainResult ? Date.now() + 24 * 60 * 60 * 1_000 : Date.now();
    if (task.retainResult) {
      const snapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
      if (snapshot) {
        try {
          await persistAsyncTaskResult(context, snapshot);
          task.resultPersisted = true;
        } catch (error) {
          task.error ??= error instanceof ApiError
            ? { type: error.type, reason: error.message }
            : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
        }
      }
    }
    task.running = false;
    task.complete();
    if (!task.retainResult) context.reindexTasks.delete(task.id);
  }
}

function reindexTaskResponse(task: ReindexTaskContext, now = Date.now(), human = false): Record<string, unknown> {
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

function reindexTaskResponseFromStoredResult(
  taskId: string,
  record: Record<string, unknown>,
  now = Date.now(),
  human = false,
): Record<string, unknown> | undefined {
  const task = asObject(record.task);
  if (!task || task.action !== "indices:data/write/reindex") return undefined;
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

function reindexRethrottleResponse(
  context: RequestContext,
  task: ReindexTaskContext,
  groupBy: "nodes" | "parents" | "none",
): Record<string, unknown> {
  const now = Date.now();
  const snapshot = trackedTasks(context, now, true).find((candidate) => candidate.taskId === task.taskId);
  if (!snapshot) throw notFound("task_not_found_exception", `reindex task [${task.taskId}] was not found`);
  const taskResponse = { ...taskInfo(snapshot, now, true), status: task.progress };
  if (groupBy === "none") return { tasks: [taskResponse], task_failures: [] };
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
        attributes: {},
        tasks: { [task.taskId]: taskResponse },
      },
    },
    task_failures: [],
    node_failures: [],
  };
}

function byQueryRethrottleResponse(
  context: RequestContext,
  task: ByQueryTaskContext,
  groupBy: "nodes" | "parents" | "none",
): Record<string, unknown> {
  const now = Date.now();
  const root = task.parent ?? task;
  const snapshots = trackedTasks(context, now, true).filter((candidate) =>
    candidate.taskId === root.taskId || candidate.parentTaskId === root.taskId);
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

function trackedTasks(context: RequestContext, now = Date.now(), includeCompleted = false): TaskSnapshot[] {
  pruneEnrichTasks(context, now);
  pruneEqlAsyncSearches(context, now);
  pruneEsqlAsyncQueries(context, now);
  pruneReindexTasks(context, now);
  pruneByQueryTasks(context, now);
  pruneKnnEvalTasks(context, now);
  const node = context.cluster.localNode;
  const tasks: TaskSnapshot[] = [];
  const add = (
    id: string,
    action: string,
    description: string,
    startTime: number,
    isRunning: () => boolean,
    options: {
      cancellable?: boolean;
      cancelled?: boolean;
      completion?: Promise<void>;
      cancel?: () => boolean;
      status?: () => ReindexProgress;
      response?: () => Record<string, unknown> | undefined;
      error?: () => { type: string; reason: string } | undefined;
      persistentResult?: boolean;
      parentTaskId?: string;
    } = {},
  ): void => {
    const numericId = taskNumericId(id);
    if (!Number.isSafeInteger(numericId)) return;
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
      add(task.id, "cluster:admin/xpack/enrich/execute", `executing enrich policy [${task.name}]`, task.startTime,
        () => task.phase === "SCHEDULED" || task.phase === "RUNNING", { completion: task.completion });
    }
  }
  for (const query of context.esqlAsyncQueries.values()) {
    if (query.isRunning || includeCompleted) {
      add(query.id, "indices:data/read/esql", `executing ES|QL query [${query.query}]`, query.startTime,
        () => query.isRunning, {
          cancellable: query.isRunning,
          cancelled: query.error?.type === "task_cancelled_exception",
          completion: query.completion,
          ...(query.isRunning ? { cancel: () => cancelEsqlQuery(query) } : {}),
        });
    }
  }
  for (const search of context.eqlAsyncSearches.values()) {
    if (search.isRunning || includeCompleted) {
      add(search.id, "indices:data/read/eql", `executing EQL query [${search.options.query}]`, search.startTime,
        () => search.isRunning, {
          cancellable: search.isRunning,
          cancelled: search.error?.type === "task_cancelled_exception",
          completion: search.completion,
          ...(search.isRunning ? { cancel: () => cancelEqlSearch(search) } : {}),
        });
    }
  }
  for (const task of context.reindexTasks.values()) {
    if (task.running || includeCompleted) {
      add(task.id, "indices:data/write/reindex", task.description, task.startTime,
        () => task.running, {
          cancellable: task.running,
          cancelled: task.cancelled,
          completion: task.completion,
          status: () => task.progress,
          response: () => task.result,
          error: () => task.error,
          persistentResult: task.retainResult && task.resultPersisted,
          ...(task.running ? { cancel: () => {
            if (!task.running) return false;
            task.cancelled = true;
            signalReindexTaskThrottleWaiters(task);
            return true;
          } } : {}),
        });
    }
  }
  for (const task of context.byQueryTasks.values()) {
    if (task.running || includeCompleted) {
      add(task.id, `indices:data/write/${task.operation}/byquery`, task.description, task.startTime,
        () => task.running, {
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

function taskInfo(task: TaskSnapshot, now = Date.now(), detailed = true): Record<string, unknown> {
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

function taskListResponse(tasks: TaskSnapshot[], groupBy: "nodes" | "parents" | "none", now = Date.now(), detailed = false): Record<string, unknown> {
  if (groupBy === "none") return { tasks: tasks.map((task) => taskInfo(task, now, detailed)) };
  if (groupBy === "parents") {
    const grouped: Record<string, Record<string, unknown> & { children: Record<string, unknown>[] }> = {};
    for (const task of tasks) {
      if (task.parentTaskId !== undefined) continue;
      grouped[task.taskId] = { ...taskInfo(task, now, detailed), children: [] };
    }
    for (const task of tasks) {
      if (task.parentTaskId === undefined) continue;
      const parent = grouped[task.parentTaskId];
      if (parent) parent.children.push(taskInfo(task, now, detailed));
      else grouped[task.taskId] = { ...taskInfo(task, now, detailed), children: [] };
    }
    return { tasks: grouped };
  }
  const nodes: Record<string, Record<string, unknown>> = {};
  for (const task of tasks) {
    const group = nodes[task.node.id] ??= {
      name: task.node.name,
      transport_address: task.node.transportAddress,
      host: task.node.host,
      ip: task.node.ip,
      roles: task.node.roles,
      attributes: {},
      tasks: {},
    };
    (group.tasks as Record<string, unknown>)[task.taskId] = taskInfo(task, now, detailed);
  }
  return { nodes };
}

async function waitForTasks(tasks: TaskSnapshot[], timeoutMilliseconds: number): Promise<void> {
  const completions = tasks.filter((task) => task.isRunning() && task.completion).map((task) => task.completion!);
  if (completions.length === 0 || timeoutMilliseconds === 0) return;
  const completion = Promise.all(completions).then(() => undefined);
  if (timeoutMilliseconds < 0) {
    await completion;
    return;
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  await Promise.race([completion, new Promise<void>((resolve) => { timer = setTimeout(resolve, timeoutMilliseconds); })]);
  if (timer !== undefined) clearTimeout(timer);
}

function emptyEqlResult(): EqlSearchResult {
  return {
    took: 0,
    is_partial: false,
    is_running: false,
    timed_out: false,
    hits: { total: { value: 0, relation: "eq" }, events: [] },
  };
}

function eqlAsyncStatus(search: EqlAsyncContext): Record<string, unknown> {
  return {
    id: search.id,
    is_partial: search.isRunning,
    is_running: search.isRunning,
    start_time_in_millis: search.startTime,
    expiration_time_in_millis: search.expiresAt,
    ...(search.completionStatus === undefined ? {} : { completion_status: search.completionStatus }),
  };
}

function eqlAsyncResponse(search: EqlAsyncContext): Record<string, unknown> {
  return {
    ...(search.result ?? emptyEqlResult()),
    ...eqlAsyncStatus(search),
    ...(search.error === undefined ? {} : { error: search.error }),
  };
}

async function dispatchEqlRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  principal: AuthenticatedPrincipal | undefined,
): Promise<boolean> {
  pruneEqlAsyncSearches(context);
  if (parts[0] === "_eql") {
    if (parts[1] === "search" && parts[2] === "status" && parts[3] && parts.length === 4 && method === "GET") {
      const search = context.eqlAsyncSearches.get(parts[3]);
      if (!search) throw notFound("resource_not_found_exception", `EQL search [${parts[3]}] not found`);
      assertSqlSearchAccess(context, principal, search.ownerUsername);
      sendJson(response, 200, eqlAsyncStatus(search));
      return true;
    }
    if (parts[1] === "search" && parts[2] && parts.length === 3) {
      const search = context.eqlAsyncSearches.get(parts[2]);
      if (!search) throw notFound("resource_not_found_exception", `EQL search [${parts[2]}] not found`);
      assertSqlSearchAccess(context, principal, search.ownerUsername);
      if (method === "DELETE") {
        sendJson(response, 200, { acknowledged: context.eqlAsyncSearches.delete(parts[2]) });
        return true;
      }
      if (method === "GET") {
        const keepAliveValue = url.searchParams.get("keep_alive");
        if (keepAliveValue !== null) search.keepAlive = eqlDurationMilliseconds(keepAliveValue, search.keepAlive);
        search.expiresAt = eqlExpirationTime(Date.now(), search.keepAlive);
        const waitMilliseconds = eqlDurationMilliseconds(url.searchParams.get("wait_for_completion_timeout"), -1);
        if (waitMilliseconds < 0) await search.completion;
        else if (waitMilliseconds > 0 && search.isRunning) {
          let timer: ReturnType<typeof setTimeout> | undefined;
          await Promise.race([
            search.completion,
            new Promise<void>((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
          ]);
          if (timer !== undefined) clearTimeout(timer);
        }
        sendJson(response, 200, eqlAsyncResponse(search));
        return true;
      }
    }
    throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
  }
  if (parts.length !== 3 || parts[1] !== "_eql" || parts[2] !== "search" || !["GET", "POST"].includes(method)) return false;
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const query = body.query ?? url.searchParams.get("query");
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("EQL request requires a non-empty [query]");
  validateEqlQuery(query);
  const size = body.size === undefined ? 10 : Number(body.size);
  if (!Number.isSafeInteger(size) || size < 0 || size > 10_000) throw badRequest("EQL [size] must be between 0 and 10000");
  const fetchSize = body.fetch_size === undefined ? 1_000 : Number(body.fetch_size);
  if (!Number.isSafeInteger(fetchSize) || fetchSize < 1 || fetchSize > 10_000) throw badRequest("EQL [fetch_size] must be between 1 and 10000");
  const maxSamplesPerKey = body.max_samples_per_key === undefined ? 1 : Number(body.max_samples_per_key);
  if (!Number.isSafeInteger(maxSamplesPerKey) || maxSamplesPerKey < 1 || maxSamplesPerKey > 100) {
    throw badRequest("EQL [max_samples_per_key] must be between 1 and 100");
  }
  if (body.filter !== undefined && !asObject(body.filter) && !Array.isArray(body.filter)) throw badRequest("EQL [filter] must be a query object or an array of query objects");
  if (body.fields !== undefined && !Array.isArray(body.fields) && !asObject(body.fields) && typeof body.fields !== "string") {
    throw badRequest("EQL [fields] must be a field name or an array of fields");
  }
  const runtimeMappings = body.runtime_mappings === undefined ? undefined : asObject(body.runtime_mappings);
  if (body.runtime_mappings !== undefined && !runtimeMappings) throw badRequest("EQL [runtime_mappings] must be an object");
  const caseSensitive = eqlBooleanOption("case_sensitive", body, url, false);
  const keepOnCompletion = eqlBooleanOption("keep_on_completion", body, url, false);
  const allowNoIndices = eqlBooleanOption("allow_no_indices", body, url, true);
  const allowPartialSearchResults = eqlBooleanOption("allow_partial_search_results", body, url, true);
  const allowPartialSequenceResults = eqlBooleanOption("allow_partial_sequence_results", body, url, false);
  const resultPosition = body.result_position ?? "tail";
  if (resultPosition !== "head" && resultPosition !== "tail") throw badRequest("EQL [result_position] must be [head] or [tail]");
  const keepAlive = eqlDurationMilliseconds(body.keep_alive ?? url.searchParams.get("keep_alive"), 5 * 24 * 60 * 60 * 1_000);
  const waitMilliseconds = eqlDurationMilliseconds(body.wait_for_completion_timeout ?? url.searchParams.get("wait_for_completion_timeout"), -1);
  const options: EqlSearchOptions = {
    query,
    size,
    fetch_size: fetchSize,
    max_samples_per_key: maxSamplesPerKey,
    case_sensitive: caseSensitive,
    result_position: resultPosition,
    allow_no_indices: allowNoIndices,
    allow_partial_search_results: allowPartialSearchResults,
    allow_partial_sequence_results: allowPartialSequenceResults,
    ...(typeof body.event_category_field === "string" ? { event_category_field: body.event_category_field } : {}),
    ...(typeof body.timestamp_field === "string" ? { timestamp_field: body.timestamp_field } : {}),
    ...(typeof body.tiebreaker_field === "string" ? { tiebreaker_field: body.tiebreaker_field } : {}),
    ...(body.filter === undefined ? {} : { filter: body.filter }),
    ...(body.fields === undefined ? {} : { fields: body.fields }),
    ...(runtimeMappings === undefined ? {} : { runtime_mappings: runtimeMappings }),
  };
  const startTime = Date.now();
  let complete = (): void => {};
  const completion = new Promise<void>((resolve) => { complete = resolve; });
  const search: EqlAsyncContext = {
    id: randomUUID(),
    ...(principal ? { ownerUsername: principalIdentity(principal) } : {}),
    indices: parts[0]!,
    options,
    isRunning: true,
    isStopped: false,
    startTime,
    expiresAt: eqlExpirationTime(startTime, keepAlive),
    keepAlive,
    completion,
    complete,
  };
  context.eqlAsyncSearches.set(search.id, search);
  setImmediate(async () => {
    if (search.isStopped) return;
    try {
      search.result = await executeEqlWithShardFanOut(context, search.indices, search.options);
      search.completionStatus = 200;
    } catch (error) {
      search.error = error instanceof ApiError
        ? { type: error.type, reason: error.message }
        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
      search.completionStatus = error instanceof ApiError ? error.statusCode : 500;
    } finally {
      search.isRunning = false;
      search.completionTime = Date.now();
      search.expiresAt = eqlExpirationTime(search.completionTime, keepAlive);
      search.complete();
    }
  });
  let timedOut = waitMilliseconds === 0;
  if (waitMilliseconds < 0) {
    await completion;
  } else if (waitMilliseconds > 0) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      completion,
      new Promise<void>((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
    ]);
    if (timer !== undefined) clearTimeout(timer);
    timedOut = search.isRunning || (search.completionTime !== undefined && search.completionTime - startTime > waitMilliseconds);
  }
  if (search.error && (!search.isRunning || timedOut)) {
    context.eqlAsyncSearches.delete(search.id);
    sendJson(response, search.completionStatus ?? 500, { error: search.error, status: search.completionStatus ?? 500 });
    return true;
  }
  if (!search.isRunning && !keepOnCompletion && !timedOut) {
    context.eqlAsyncSearches.delete(search.id);
    sendJson(response, 200, search.result ?? emptyEqlResult());
    return true;
  }
  if (!search.isRunning && !timedOut) sendJson(response, 200, eqlAsyncResponse(search));
  else sendJson(response, 200, eqlAsyncResponse(search));
  return true;
}

async function submitEsqlQuery(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  url: URL,
  asynchronous: boolean,
  principal: AuthenticatedPrincipal | undefined,
): Promise<void> {
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const queryText = body.query ?? url.searchParams.get("query");
  if (typeof queryText !== "string" || queryText.trim().length === 0) throw badRequest("ES|QL request requires a non-empty [query]");
  if (body.params !== undefined && !Array.isArray(body.params) && !asObject(body.params)) {
    throw badRequest("ES|QL [params] must be an array or object");
  }
  if (body.filter !== undefined && !asObject(body.filter)) throw badRequest("ES|QL [filter] must be an object");
  const settings = body.settings === undefined ? undefined : asObject(body.settings);
  if (body.settings !== undefined && !settings) throw badRequest("ES|QL [settings] must be an object");
  if (body.time_zone !== undefined && typeof body.time_zone !== "string") throw badRequest("ES|QL [time_zone] must be a string");
  if (settings?.time_zone !== undefined && typeof settings.time_zone !== "string") throw badRequest("ES|QL [settings.time_zone] must be a string");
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
  if (columnar && !["json", "yaml", "cbor", "smile"].includes(format)) throw badRequest("ES|QL columnar results require JSON, YAML, CBOR, or SMILE format");
  const options = {
    ...(body.params === undefined ? {} : { params: body.params }),
    ...(body.filter === undefined ? {} : { filter: body.filter }),
    profile,
    includeExecutionMetadata,
    ...(timeZone === undefined ? {} : { timeZone }),
    ...(typeof body.include_frozen === "boolean" ? { includeFrozen: body.include_frozen } : {}),
    allowPartialResults,
    maxFillNullFields: Number(context.engine.getEffectiveClusterSetting("esql.query.max_fillnull_fields") ?? 1_000),
    loadDataset: async (name: string, maxRows: number) => {
      const resources = context.engine.getEsqlDatasetForExecution(name);
      if (!resources) return undefined;
      return readEsqlS3Dataset(
        name,
        resources.dataset,
        resources.dataSource,
        context.esqlExternalAllowedEndpointHosts,
        maxRows,
      );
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
  let complete = (): void => {};
  const completion = new Promise<void>((resolve) => { complete = resolve; });
  const state: EsqlAsyncContext = {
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
    if (state.isStopped) return;
    try {
      state.result = await executeEsql(context.engine, queryText, options);
    } catch (error) {
      state.error = error instanceof ApiError
        ? { type: error.type, reason: error.message }
        : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) };
      state.errorStatusCode = error instanceof ApiError ? error.statusCode : 500;
    } finally {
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
    await Promise.race([completion, new Promise<void>((resolve) => { setTimeout(resolve, waitMilliseconds); })]);
  }
  if (!state.isRunning && !keepOnCompletion) context.esqlAsyncQueries.delete(state.id);
  if (state.result) setEsqlWarningHeaders(response, state.result.warnings);
  if (!state.isRunning && !keepOnCompletion) {
    if (state.error) {
      sendJson(response, state.errorStatusCode ?? 500, { error: state.error, status: state.errorStatusCode ?? 500 });
      return;
    }
    if (!state.result) throw new ApiError(500, "internal_server_error", "ES|QL query completed without a result");
    sendEsqlResult(response, prepareEsqlResult(state.result, columnar, dropNullColumns), format, delimiter);
    return;
  }
  response.setHeader("X-Elasticsearch-Async-Id", state.id);
  response.setHeader("X-Elasticsearch-Async-Is-Running", String(state.isRunning));
  if (state.isRunning && !["json", "yaml"].includes(format)) sendText(response, 200, "", format === "csv" ? `text/csv; charset=utf-8; header=${header ? "present" : "absent"}` : format === "tsv" ? "text/tab-separated-values; charset=utf-8" : format === "md" ? "text/markdown; charset=utf-8" : format === "arrow" ? "application/vnd.apache.arrow.stream" : "text/plain; charset=utf-8");
  else if (!state.isRunning && state.result && !state.error) sendEsqlResult(response, prepareEsqlResult(state.result, columnar, dropNullColumns), format, delimiter, header);
  else sendJson(response, 200, esqlAsyncStatus(state));
}

async function dispatchEsqlRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  principal: AuthenticatedPrincipal | undefined,
): Promise<boolean> {
  if (parts[0] !== "_query") return false;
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
    if (query) assertSqlSearchAccess(context, principal, query.ownerUsername);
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
    if (!query) throw notFound("resource_not_found_exception", `No ES|QL query found for id [${id}]`);
    const keepAlive = url.searchParams.get("keep_alive");
    if (keepAlive !== null) query.expiresAt = Date.now() + sqlDurationMilliseconds(keepAlive, 5 * 24 * 60 * 60 * 1_000);
    const { format, delimiter, header } = esqlResponseFormat(request, url, {});
    if (query.result) setEsqlWarningHeaders(response, query.result.warnings);
    if (query.result && !query.error) {
      const result = prepareEsqlResult(query.result, format === "arrow" ? false : query.columnar, query.dropNullColumns);
      response.setHeader("X-Elasticsearch-Async-Id", query.id);
      response.setHeader("X-Elasticsearch-Async-Is-Running", String(query.isRunning));
      if (["csv", "tsv", "txt", "md", "arrow"].includes(format)) sendEsqlResult(response, result, format, delimiter, header);
      else sendJson(response, 200, { ...esqlAsyncStatus(query), ...esqlResultWithoutWarnings(result) });
    } else sendJson(response, 200, esqlAsyncStatus(query));
    return true;
  }
  if (operation === "async" && id && action === "stop" && parts.length === 4 && method === "POST") {
    const query = context.esqlAsyncQueries.get(id);
    if (query) assertSqlSearchAccess(context, principal, query.ownerUsername, true);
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
  if (["data_source", "dataset", "view"].includes(operation ?? "")) {
    const kind = operation as EsqlResourceKind;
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
    if (!query) throw notFound("resource_not_found_exception", `No ES|QL query found for id [${id}]`);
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

interface ParsedRankEvaluationMetric {
  name: RankEvaluationMetricName;
  options: Record<string, unknown>;
}

function parseRankEvaluationMetric(value: unknown): ParsedRankEvaluationMetric {
  const metric = asObject(value);
  if (!metric) throw badRequest("rank evaluation requires a metric object");
  const entries = Object.entries(metric);
  if (entries.length !== 1) throw badRequest("rank evaluation metric must define exactly one metric");
  const [rawName, rawOptions] = entries[0]!;
  const supported: RankEvaluationMetricName[] = ["precision", "recall", "mean_reciprocal_rank", "dcg", "expected_reciprocal_rank"];
  if (!supported.includes(rawName as RankEvaluationMetricName)) throw badRequest(`unknown rank evaluation metric [${rawName}]`);
  const name = rawName as RankEvaluationMetricName;
  const options = asObject(rawOptions);
  if (!options) throw badRequest(`rank evaluation metric [${name}] must be an object`);
  const allowedOptions: Record<RankEvaluationMetricName, string[]> = {
    precision: ["k", "relevant_rating_threshold", "ignore_unlabeled"],
    recall: ["k", "relevant_rating_threshold"],
    mean_reciprocal_rank: ["k", "relevant_rating_threshold"],
    dcg: ["k", "normalize", "unknown_doc_rating"],
    expected_reciprocal_rank: ["k", "maximum_relevance", "unknown_doc_rating"],
  };
  for (const option of Object.keys(options)) {
    if (!allowedOptions[name].includes(option)) throw badRequest(`unknown option [${option}] for rank evaluation metric [${name}]`);
  }
  const integerOption = (key: string, fallback: number, minimum: number): number => {
    const option = options[key];
    if (option === undefined) return fallback;
    if (typeof option !== "number" || !Number.isInteger(option)) throw badRequest(`rank evaluation metric [${name}] option [${key}] must be an integer`);
    if (option < minimum) throw badRequest(`rank evaluation metric [${name}] option [${key}] must be at least [${minimum}]`);
    if (option > 2147483647) throw badRequest(`rank evaluation metric [${name}] option [${key}] must fit a signed 32-bit integer`);
    return option;
  };
  const parsed: Record<string, unknown> = {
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
    if (normalize !== undefined && typeof normalize !== "boolean") throw badRequest("rank evaluation metric [dcg] option [normalize] must be a boolean");
    parsed.normalize = normalize ?? false;
  }
  if (name === "expected_reciprocal_rank") {
    if (options.maximum_relevance === undefined) throw badRequest("rank evaluation metric [expected_reciprocal_rank] requires [maximum_relevance]");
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

function parseTermVectorOptions(bodyValue: unknown, url: URL): TermVectorOptions {
  const body = asObject(bodyValue) ?? {};
  const booleanOption = (name: string): boolean | undefined => {
    if (typeof body[name] === "boolean") return body[name] as boolean;
    const queryValue = url.searchParams.get(name);
    if (queryValue === "true") return true;
    if (queryValue === "false") return false;
    return undefined;
  };
  const fields = body.fields ?? url.searchParams.get("fields") ?? undefined;
  const routing = body.routing ?? url.searchParams.get("routing") ?? undefined;
  const options: TermVectorOptions = {
    ...(typeof fields === "string" || Array.isArray(fields) ? { fields: fields as string | string[] } : {}),
    ...(typeof routing === "string" || Array.isArray(routing) ? { routing: routing as string | string[] } : {}),
    ...(asObject(body.per_field_analyzer) ? { per_field_analyzer: asObject(body.per_field_analyzer)! as Record<string, string> } : {}),
    ...(asObject(body.filter) ? { filter: asObject(body.filter)! } : {}),
  };
  for (const name of ["offsets", "positions", "payloads", "term_statistics", "field_statistics"] as const) {
    const value = booleanOption(name);
    if (value !== undefined) options[name] = value;
  }
  return options;
}

function parseTemplateRequestFromUrl(url: URL): Record<string, unknown> {
  const request: Record<string, unknown> = {};
  for (const name of ["id", "file"]) {
    const value = url.searchParams.get(name);
    if (value !== null) request[name] = value;
  }
  for (const name of ["params", "source"]) {
    const value = url.searchParams.get(name);
    if (value === null) continue;
    try { request[name] = JSON.parse(value) as unknown; }
    catch {
      if (name === "source") request.source = value;
      else throw badRequest("template params must contain valid JSON");
    }
  }
  return request;
}

async function handleAsyncSearchSubmit(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  patterns: string | undefined,
  url: URL,
  principal: AuthenticatedPrincipal | undefined,
): Promise<void> {
  const body = await readJson(request, context.maxRequestBytes);
  const searchRequest = parseSearchRequest(body, url);
  authorizeGeoShapeReferences(context, principal, searchRequest);
  const result = await context.engine.submitAsyncSearch(patterns, searchRequest, {
    waitForCompletionTimeout: url.searchParams.get("wait_for_completion_timeout") ?? undefined,
    keepAlive: url.searchParams.get("keep_alive") ?? undefined,
    keepOnCompletion: url.searchParams.get("keep_on_completion") === "true",
  });
  sendJson(response, 200, redactWatcherHistoryPayload(result));
}

function bulkError(error: unknown): { type: string; reason: string; status: number } {
  if (error instanceof ApiError) return { type: error.type, reason: error.message, status: error.statusCode };
  return { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error), status: 500 };
}

function bulkItem(action: string, value: unknown): Record<string, unknown> {
  const result = asObject(value) ?? {};
  const status = result.result === "created" ? 201 : result.result === "not_found" ? 404 : 200;
  return { [action]: { ...result, status } };
}

async function handleBulk(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  defaultIndex: string | undefined,
  url: URL,
): Promise<void> {
  const bytes = await readBody(request, context.maxRequestBytes);
  const lines = bytes.toString("utf8").split("\n").filter((line) => line.length > 0);
  const items: Array<Record<string, unknown>> = [];
  let errors = false;
  let position = 0;
  const startedAt = performance.now();
  while (position < lines.length) {
    let actionLine: Record<string, unknown>;
    try {
      actionLine = JSON.parse(lines[position++]!) as Record<string, unknown>;
    } catch {
      throw badRequest("bulk body must contain newline-delimited JSON action and document lines");
    }
    const [action, rawMetadata] = Object.entries(actionLine)[0] ?? [];
    const metadata = asObject(rawMetadata) ?? {};
    const indexName = String(metadata._index ?? defaultIndex ?? "");
    let id = metadata._id === undefined ? undefined : String(metadata._id);
    if (!action || !indexName) throw badRequest("bulk action requires an index name");

    let source: unknown;
    if (action !== "delete") {
      const sourceLine = lines[position++];
      if (sourceLine === undefined) throw badRequest(`bulk [${action}] action is missing its document line`);
      try {
        source = JSON.parse(sourceLine) as unknown;
      } catch {
        throw badRequest("bulk document line must contain valid JSON");
      }
    }

    try {
      const updateBody = action === "update" ? asObject(source) ?? {} : undefined;
      if (context.engine.isDataStream(indexName) && action !== "create") {
        throw badRequest(`data stream [${indexName}] requires bulk create actions`);
      }
      if ((action === "index" || action === "create") && !id) id = randomUUID();
      if ((action === "index" || action === "create")
        || (action === "update" && (updateBody?.upsert !== undefined || updateBody?.doc_as_upsert === true))) {
        await ensureWriteIndex(context.engine, indexName);
      }
      await reconcileClusterShardAllocations(context);
      if ((action === "delete" || action === "update") && !id) {
        throw badRequest(`bulk ${action} action requires an _id`);
      }
      const conditionalOptions = writeOptionsFromMetadata(metadata);
      const routing = metadata.routing === undefined ? undefined : String(metadata.routing);
      const canRoute = action === "index" || action === "create" || action === "delete" || action === "update";
      const primary = canRoute && id
        ? primaryNodeForDocumentWrite(
          context,
          indexName,
          id,
          routing,
          action === "delete" || (action === "update" && updateBody?.upsert === undefined && updateBody?.doc_as_upsert !== true),
        )
        : undefined;
      if (primary && primary.id !== context.cluster.localNode.id && id) {
        const parameters = new URLSearchParams();
        if (routing !== undefined) parameters.set("routing", routing);
        for (const [queryName, value] of Object.entries(conditionalQueryParameters(conditionalOptions))) parameters.set(queryName, value);
        const pipeline = metadata.pipeline ?? url.searchParams.get("pipeline");
        if (pipeline !== undefined && pipeline !== null) parameters.set("pipeline", String(pipeline));
        const refresh = url.searchParams.get("refresh");
        if (refresh !== null) parameters.set("refresh", refresh);
        const query = parameters.size > 0 ? `?${parameters}` : "";
        const itemPath = action === "delete"
          ? `/${encodeURIComponent(indexName)}/_doc/${encodeURIComponent(id)}${query}`
          : action === "update"
            ? `/${encodeURIComponent(indexName)}/_update/${encodeURIComponent(id)}${query}`
            : `/${encodeURIComponent(indexName)}/${action === "create" ? "_create" : "_doc"}/${encodeURIComponent(id)}${query}`;
        const itemMethod = action === "delete" ? "DELETE" : action === "update" ? "POST" : action === "create" ? "PUT" : "PUT";
        const itemBody = action === "delete" ? undefined : action === "update" ? updateBody : source;
        const result = await requestPrimaryDocumentWrite(
          primary,
          itemMethod,
          itemPath,
          itemBody,
          context.maxRequestBytes,
          context.engine.getSecurityInternalToken(),
        );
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
        items.push(bulkItem(action, writeResponse(context, result, url.searchParams.get("refresh"))));
      } else if (action === "delete") {
        if (!id) throw badRequest("bulk delete action requires an _id");
        const result = await context.engine.deleteDocument(indexName, id,
          metadata.routing === undefined ? undefined : String(metadata.routing), conditionalOptions);
        items.push(bulkItem("delete", { ...result, _shards: context.engine.writeShardStats(result._index, context.cluster.dataNodeCount) }));
      } else if (action === "update") {
        if (!id) throw badRequest("bulk update action requires an _id");
        const update = updateBody ?? {};
        const partial = update.doc ?? update.upsert;
        let result;
        if (!context.engine.hasIndex(indexName) || (() => {
          try { context.engine.getDocument(indexName, id, metadata.routing === undefined ? undefined : String(metadata.routing)); return false; } catch { return true; }
        })()) {
          if (update.doc_as_upsert !== true && update.upsert === undefined) throw notFound("document_missing_exception", `document [${id}] not found`);
          result = await context.engine.indexDocument(indexName, id, update.upsert ?? partial, {
            ...conditionalOptions,
            ...(metadata.routing === undefined ? {} : { routing: String(metadata.routing) }),
          });
        } else {
          result = await context.engine.updateDocument(indexName, id,
            partial, metadata.routing === undefined ? undefined : String(metadata.routing), conditionalOptions);
        }
        items.push(bulkItem("update", writeResponse(context, result, url.searchParams.get("refresh"))));
      } else {
        throw badRequest(`unsupported bulk action [${action}]`);
      }
    } catch (error) {
      errors = true;
      const { status, ...details } = bulkError(error);
      items.push({ [action]: { _index: indexName, ...(id ? { _id: id } : {}), status, error: details } });
    }
  }
  sendJson(response, 200, { took: Math.max(0, Math.floor(performance.now() - startedAt)), errors, items });
}

async function handleMultiGet(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  defaultIndex: string | undefined,
  url: URL,
): Promise<void> {
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const requested: Array<Record<string, unknown>> = Array.isArray(body.docs)
    ? body.docs.map((value) => asObject(value) ?? {})
    : Array.isArray(body.ids)
      ? body.ids.map((id) => ({ _id: id }))
      : [];
  const defaultRouting = url.searchParams.get("routing") ?? undefined;
  const docs: unknown[] = new Array(requested.length);
  let next = 0;
  const worker = async (): Promise<void> => {
    while (true) {
      const position = next++;
      if (position >= requested.length) return;
      const item = requested[position]!;
      const index = String(item._index ?? defaultIndex ?? "");
      const id = String(item._id ?? "");
      if (!index || !id) {
        docs[position] = { _index: index, _id: id, found: false, error: { type: "illegal_argument_exception", reason: "_index and _id are required" } };
        continue;
      }
      try {
        const routing = item.routing === undefined ? defaultRouting : String(item.routing);
        const result = await getDocumentFromAssignedShardCopies(context, index, id, routing, true);
        docs[position] = {
          _index: result._index,
          _id: result._id,
          _version: result._version,
          _seq_no: result._seq_no,
          _primary_term: result._primary_term,
          found: true,
          _source: redactWatcherHistoryDocument(result._index, result._source),
        };
      } catch (error) {
        if (error instanceof ApiError && error.statusCode === 404) docs[position] = { _index: index, _id: id, found: false };
        else if (error instanceof ApiError) docs[position] = { _index: index, _id: id, error: error.toResponse().error };
        else throw error;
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

async function handleMultiSearch(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  defaultIndex: string | undefined,
  url: URL,
): Promise<void> {
  const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
  const lines = contents.split("\n").filter((line) => line.length > 0);
  if (lines.length % 2 !== 0) throw badRequest("multi-search body must contain alternating header and query lines");
  const responses: unknown[] = [];
  for (let index = 0; index < lines.length; index += 2) {
    try {
      const header = asObject(JSON.parse(lines[index]!)) ?? {};
      const body = JSON.parse(lines[index + 1]!) as unknown;
      const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
      const searchRequest = parseSearchRequest(body, url);
      if (header.routing !== undefined) searchRequest.routing = String(header.routing);
      responses.push(redactWatcherHistorySearch(await executeSearchWithShardFallback(context, selectedIndex, searchRequest)));
    } catch (error) {
      responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
    }
  }
  sendJson(response, 200, { responses });
}

function fleetCheckpointVector(url: URL, parameter: string): number[] {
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

async function waitForFleetSearchCheckpoints(
  context: RequestContext,
  index: string,
  checkpoints: number[],
  url: URL,
): Promise<void> {
  if (checkpoints.length === 0) return;
  const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
  const deadline = timeout < 0 ? Number.POSITIVE_INFINITY : Date.now() + timeout;
  while (true) {
    const current = context.engine.getGlobalCheckpoints(index);
    if (checkpoints.length !== current.length) {
      throw badRequest(`[wait_for_checkpoints] must contain one value for each of the [${current.length}] primary shards`);
    }
    if (current.every((checkpoint, shard) => checkpoint >= checkpoints[shard]!)) return;
    if (Date.now() >= deadline) {
      throw new ApiError(408, "timeout_exception", `timed out waiting for requested checkpoints to become searchable for [${index}]`);
    }
    await new Promise((resolve) => setTimeout(resolve, Math.min(10, Math.max(1, deadline - Date.now()))));
  }
}

async function waitForFleetGlobalCheckpointAdvance(
  context: RequestContext,
  index: string,
  checkpoints: number[],
  waitForIndex: boolean,
  timeout: number,
): Promise<{ checkpoints: number[]; timedOut: boolean }> {
  const deadline = timeout < 0 ? Number.POSITIVE_INFINITY : Date.now() + timeout;
  while (true) {
    let current: number[] | undefined;
    try {
      current = context.engine.getGlobalCheckpoints(index);
    } catch (error) {
      if (!(waitForIndex && error instanceof ApiError && error.statusCode === 404)) throw error;
    }
    if (current) {
      if (checkpoints.length === 0) return { checkpoints: current, timedOut: false };
      if (checkpoints.length !== current.length) {
        throw badRequest(`[checkpoints] must contain one value for each of the [${current.length}] primary shards`);
      }
      if (current.every((checkpoint, shard) => checkpoint > checkpoints[shard]!)) {
        return { checkpoints: current, timedOut: false };
      }
    }
    if (Date.now() >= deadline) return { checkpoints: current ?? [], timedOut: true };
    await new Promise((resolve) => setTimeout(resolve, Math.min(10, Math.max(1, deadline - Date.now()))));
  }
}

async function handleFleetMultiSearch(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  defaultIndex: string | undefined,
  url: URL,
): Promise<void> {
  const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
  const lines = contents.split("\n").filter((line) => line.length > 0);
  if (lines.length % 2 !== 0) throw badRequest("multi-search body must contain alternating header and query lines");
  const checkpoints = fleetCheckpointVector(url, "wait_for_checkpoints");
  const responses: unknown[] = [];
  for (let line = 0; line < lines.length; line += 2) {
    try {
      const header = asObject(JSON.parse(lines[line]!)) ?? {};
      const body = JSON.parse(lines[line + 1]!) as unknown;
      const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
      if (checkpoints.length > 0) {
        if (!selectedIndex) throw badRequest("[wait_for_checkpoints] requires a target index for each Fleet search");
        await waitForFleetSearchCheckpoints(context, selectedIndex, checkpoints, url);
      }
      const searchRequest = parseSearchRequest(body, url);
      if (header.routing !== undefined) searchRequest.routing = String(header.routing);
      responses.push(redactWatcherHistorySearch(await executeSearchWithShardFallback(context, selectedIndex, searchRequest)));
    } catch (error) {
      responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
    }
  }
  sendJson(response, 200, { responses });
}

async function dispatchFleetRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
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
    if (checkpoints.length > 0) await waitForFleetSearchCheckpoints(context, first, checkpoints, url);
    const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
    const body = method === "GET" && !hasBody ? {} : await readJson(request, context.maxRequestBytes);
    sendJson(response, 200, redactWatcherHistorySearch(await executeSearchWithShardFallback(context, first, parseSearchRequest(body, url))));
    return true;
  }
  if (first && !first.startsWith("_") && second === "_fleet" && third === "global_checkpoints"
    && parts.length === 3 && method === "GET") {
    const waitForAdvance = queryBooleanParameter(url, "wait_for_advance", false);
    const waitForIndex = queryBooleanParameter(url, "wait_for_index", false);
    if (waitForIndex && !waitForAdvance) throw badRequest("[wait_for_index] requires [wait_for_advance] to be true");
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

async function handleMultiSearchTemplate(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  defaultIndex: string | undefined,
  url: URL,
): Promise<void> {
  const contents = (await readBody(request, context.maxRequestBytes)).toString("utf8");
  const lines = contents.split("\n").filter((line) => line.length > 0);
  if (lines.length % 2 !== 0) throw badRequest("multi-search template body must contain alternating header and template lines");
  const responses: unknown[] = [];
  for (let index = 0; index < lines.length; index += 2) {
    try {
      const header = asObject(JSON.parse(lines[index]!)) ?? {};
      const template = JSON.parse(lines[index + 1]!) as unknown;
      const selectedIndex = String(header.index ?? header._index ?? defaultIndex ?? "") || undefined;
      const rendered = context.engine.renderSearchTemplate(template);
      const searchRequest = parseSearchRequest(rendered.template_output, url);
      if (header.routing !== undefined) searchRequest.routing = String(header.routing);
      responses.push(redactWatcherHistorySearch(await executeSearchWithShardFallback(context, selectedIndex, searchRequest)));
    } catch (error) {
      responses.push({ error: bulkError(error), status: error instanceof ApiError ? error.statusCode : 500 });
    }
  }
  sendJson(response, 200, { responses });
}

function rankEvaluationTemplateSource(template: unknown): { id?: string; source?: unknown; lang?: string } {
  if (typeof template === "string") return { source: template };
  const script = asObject(template);
  if (!script) throw badRequest("rank evaluation template must be an object or string");
  const lang = script.lang === undefined ? undefined : String(script.lang);
  if (lang !== undefined && lang !== "mustache") throw badRequest("rank evaluation templates must use the [mustache] language");
  if (typeof script.id === "string") return { id: script.id, ...(lang === undefined ? {} : { lang }) };
  const source = script.source ?? script.inline;
  if (source === undefined) throw badRequest("rank evaluation template requires [source] or a stored template [id]");
  return { source, ...(lang === undefined ? {} : { lang }) };
}

function rankEvaluationFailure(error: unknown): Record<string, unknown> {
  const failure = bulkError(error);
  const rootCause = { type: failure.type, reason: failure.reason };
  return {
    error: { root_cause: [rootCause], ...rootCause },
    status: failure.status,
  };
}

async function handleRankEvaluation(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  indexPattern: string | undefined,
  url: URL,
  principal: AuthenticatedPrincipal | undefined,
): Promise<void> {
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const metric = parseRankEvaluationMetric(body.metric);
  if (!Array.isArray(body.requests) || body.requests.length === 0) {
    throw badRequest("rank evaluation requires at least one rated request");
  }
  if (body.max_concurrent_searches !== undefined
    && (typeof body.max_concurrent_searches !== "number" || !Number.isInteger(body.max_concurrent_searches) || body.max_concurrent_searches <= 0)) {
    throw badRequest("rank evaluation option [max_concurrent_searches] must be a positive integer");
  }

  const templates = new Map<string, unknown>();
  if (body.templates !== undefined) {
    if (!Array.isArray(body.templates)) throw badRequest("rank evaluation [templates] must be an array");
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
    if (!Array.isArray(ratedRequest.ratings)) throw badRequest(`rank evaluation request [${ratedRequest.id}] requires a [ratings] array`);
    const searchRequest = ratedRequest.request === undefined ? undefined : asObject(ratedRequest.request);
    if (ratedRequest.request !== undefined && !searchRequest) throw badRequest(`rank evaluation request [${ratedRequest.id}] field [request] must be an object`);
    const templateId = ratedRequest.template_id;
    if (templateId !== undefined && (typeof templateId !== "string" || templateId.length === 0)) {
      throw badRequest(`rank evaluation request [${ratedRequest.id}] field [template_id] must be a non-empty string`);
    }
    const params = ratedRequest.params === undefined ? undefined : asObject(ratedRequest.params);
    if (ratedRequest.params !== undefined && !params) throw badRequest(`rank evaluation request [${ratedRequest.id}] field [params] must be an object`);
    if (searchRequest && templateId !== undefined) throw badRequest(`rank evaluation request [${ratedRequest.id}] cannot contain both [request] and [template_id]`);
    if (!searchRequest && templateId === undefined) throw badRequest(`rank evaluation request [${ratedRequest.id}] requires [request] or [template_id]`);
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
    const ratingKeys = new Set<string>();
    const ratings: RankEvaluationRating[] = ratedRequest.ratings.map((rawRating, ratingPosition) => {
      const rating = asObject(rawRating);
      if (!rating || typeof rating._index !== "string" || typeof rating._id !== "string"
        || typeof rating.rating !== "number" || !Number.isInteger(rating.rating)) {
        throw badRequest(`rank evaluation request [${ratedRequest.id}] rating at position [${ratingPosition}] requires string [_index], string [_id], and integer [rating]`);
      }
      if (rating.rating < -2147483648 || rating.rating > 2147483647) throw badRequest(`rank evaluation request [${ratedRequest.id}] ratings must fit a signed 32-bit integer`);
      const key = `${rating._index}\u0000${rating._id}`;
      if (ratingKeys.has(key)) throw badRequest(`rank evaluation request [${ratedRequest.id}] contains a duplicate rated document [${rating._index}/${rating._id}]`);
      ratingKeys.add(key);
      return { _index: rating._index, _id: rating._id, rating: rating.rating };
    });
    return {
      id: ratedRequest.id,
      searchRequest,
      templateId: templateId as string | undefined,
      params: params ?? {},
      summaryFields: summaryFields as string[],
      ratings,
    };
  });

  const details: Record<string, unknown> = {};
  const failures: Record<string, unknown> = {};
  const scores: number[] = [];
  for (const ratedRequest of ratedRequests) {
    try {
      let searchBody = ratedRequest.searchRequest;
      if (ratedRequest.templateId !== undefined) {
        const template = rankEvaluationTemplateSource(templates.get(ratedRequest.templateId)!);
        const rendered = template.id !== undefined
          ? context.engine.renderSearchTemplate({ id: template.id, params: ratedRequest.params })
          : context.engine.renderSearchTemplate({ source: template.source, params: ratedRequest.params });
        searchBody = rendered.template_output;
      }
      const evaluatedBody = asObject(searchBody) ?? {};
      authorizeGeoShapeReferences(context, principal, evaluatedBody);
      if (evaluatedBody.suggest !== undefined) throw badRequest("Query in rated requests should not contain a suggest section.");
      if (evaluatedBody.aggs !== undefined || evaluatedBody.aggregations !== undefined) {
        throw badRequest("Query in rated requests should not contain aggregations.");
      }
      if (evaluatedBody.highlight !== undefined) throw badRequest("Query in rated requests should not contain a highlighter section.");
      if (evaluatedBody.explain === true) throw badRequest("Query in rated requests should not use explain.");
      if (evaluatedBody.profile === true) throw badRequest("Query in rated requests should not use profile.");

      const searchRequest = parseSearchRequest(evaluatedBody, url);
      searchRequest.size = metric.options.k as number;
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
    } catch (error) {
      failures[ratedRequest.id] = rankEvaluationFailure(error);
    }
  }
  sendJson(response, 200, {
    metric_score: combineRankEvaluationScores(scores),
    details,
    failures,
  });
}

function parseSearchApplicationDefinition(name: string, value: unknown): SearchApplicationDefinition {
  const body = asObject(value);
  if (!body) throw badRequest("search application request body must be an object");
  const allowedFields = ["name", "indices", "analytics_collection_name", "updated_at_millis", "template"];
  const unknown = Object.keys(body).find((key) => !allowedFields.includes(key));
  if (unknown) throw badRequest("unknown search application field [" + unknown + "]");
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
  let template = body.template as SearchApplicationTemplateDefinition | null | undefined;
  const rawTemplate = asObject(body.template);
  const script = asObject(rawTemplate?.script);
  if (rawTemplate && script && script.lang === undefined) {
    template = { ...rawTemplate, script: { ...script, lang: "mustache" } } as SearchApplicationTemplateDefinition;
  }
  return {
    name,
    indices: body.indices as string[],
    updated_at_millis: body.updated_at_millis === undefined || body.updated_at_millis === null ? Date.now() : body.updated_at_millis as number,
    ...(typeof body.analytics_collection_name === "string" ? { analytics_collection_name: body.analytics_collection_name } : {}),
    ...(body.template === undefined ? {} : { template: template ?? null }),
  };
}

function searchApplicationParams(value: unknown, url: URL): Record<string, unknown> {
  const body = asObject(value) ?? {};
  const unknown = Object.keys(body).find((key) => key !== "name" && key !== "params");
  if (unknown) throw badRequest("unknown search application request field [" + unknown + "]");
  if (body.name !== undefined && typeof body.name !== "string") throw badRequest("search application request [name] must be a string");
  let params = body.params;
  if (params === undefined && url.searchParams.has("params")) {
    try { params = JSON.parse(url.searchParams.get("params") ?? "{}") as unknown; }
    catch { throw badRequest("search application [params] must contain valid JSON"); }
  }
  if (params === undefined) return {};
  const object = asObject(params);
  if (!object) throw badRequest("search application [params] must be an object");
  return object;
}

function searchApplicationQueryMatches(
  application: Pick<SearchApplicationDefinition, "name" | "updated_at_millis"> & Partial<Pick<SearchApplicationDefinition, "analytics_collection_name">>,
  query: string,
): boolean {
  const valueMatches = (field: string | undefined, term: string): boolean => {
    if (field === "updated_at_millis") return String(application.updated_at_millis) === term;
    const values = field === "analytics_collection_name"
      ? [application.analytics_collection_name ?? ""]
      : field === "name" || field === "_id"
        ? [application.name]
        : [application.name, application.analytics_collection_name ?? ""];
    const normalized = term.replace(/^"(.*)"$/, "$1");
    return values.some((value) => /[*?]/.test(normalized) ? globMatch(normalized, value) : value === normalized);
  };
  return query.split(/\s+OR\s+/i).some((clause) => clause.split(/\s+AND\s+/i).every((rawTerm) => {
    const term = rawTerm.trim().replace(/^\((.*)\)$/, "$1");
    if (!term) return true;
    const separator = term.indexOf(":");
    return separator < 0
      ? valueMatches(undefined, term)
      : valueMatches(term.slice(0, separator), term.slice(separator + 1));
  }));
}

function searchApplicationResponse(application: SearchApplicationDefinition): Record<string, unknown> {
  return {
    name: application.name,
    indices: application.indices,
    ...(application.analytics_collection_name === undefined ? {} : { analytics_collection_name: application.analytics_collection_name }),
    updated_at_millis: application.updated_at_millis,
    template: application.template ?? null,
  };
}

function synonymRuleFromBody(value: unknown): SynonymRuleDefinition {
  const rule = asObject(value);
  if (!rule) throw badRequest("synonym rule must be an object");
  const unknown = Object.keys(rule).find((key) => key !== "id" && key !== "synonyms");
  if (unknown) throw badRequest("unknown synonym rule field [" + unknown + "]");
  if (rule.id !== undefined && typeof rule.id !== "string") throw badRequest("synonym rule [id] must be a string");
  if (typeof rule.synonyms !== "string") throw badRequest("synonym rule requires a [synonyms] string");
  const id = typeof rule.id === "string" ? rule.id : randomUUID();
  if (!id) throw badRequest("synonym rule id must be specified");
  return { id, synonyms: rule.synonyms };
}

function synonymSetRulesFromBody(value: unknown): SynonymRuleDefinition[] {
  const body = asObject(value);
  if (!body) throw badRequest("synonyms set request body must be an object");
  const unknown = Object.keys(body).find((key) => key !== "synonyms_set");
  if (unknown) throw badRequest("unknown synonyms set field [" + unknown + "]");
  if (body.synonyms_set === undefined) throw badRequest("synonyms set request requires [synonyms_set]");
  const rules = Array.isArray(body.synonyms_set) ? body.synonyms_set : [body.synonyms_set];
  return rules.map(synonymRuleFromBody);
}

function synonymRuleFromPathBody(ruleId: string, value: unknown): SynonymRuleDefinition {
  const body = asObject(value);
  if (!body) throw badRequest("synonym rule request body must be an object");
  const unknown = Object.keys(body).find((key) => key !== "synonyms");
  if (unknown) throw badRequest("unknown synonym rule field [" + unknown + "]");
  if (typeof body.synonyms !== "string") throw badRequest("synonym rule requires a [synonyms] string");
  return { id: ruleId, synonyms: body.synonyms };
}

function parseAliasActions(body: unknown): AliasAction[] {
  const request = asObject(body);
  if (!request || !Array.isArray(request.actions)) throw badRequest("alias update request requires an [actions] array");
  return request.actions.map((rawAction, position) => {
    const actionObject = asObject(rawAction);
    if (!actionObject) throw badRequest(`alias action [${position}] must be an object`);
    const entries = Object.entries(actionObject);
    if (entries.length !== 1 || !["add", "remove", "remove_index"].includes(entries[0]![0])) {
      throw badRequest(`alias action [${position}] must contain exactly one of [add], [remove], or [remove_index]`);
    }
    const [actionName, rawDefinition] = entries[0]!;
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`alias action [${position}] [${actionName}] must be an object`);
    const rawIndices = definition.indices ?? definition.index;
    const indices = typeof rawIndices === "string"
      ? rawIndices.split(",").map((value) => value.trim()).filter(Boolean)
      : Array.isArray(rawIndices) && rawIndices.every((value) => typeof value === "string")
        ? rawIndices.flatMap((value) => value.split(",").map((part) => part.trim()).filter(Boolean))
        : [];
    if (indices.length === 0) throw badRequest(`alias action [${position}] requires [index] or [indices]`);
    if (definition.must_exist !== undefined && typeof definition.must_exist !== "boolean") {
      throw badRequest(`alias action [${position}] [must_exist] must be a boolean`);
    }
    const mustExist = definition.must_exist === true;
    if (actionName === "remove_index") return { action: "remove_index", indices, mustExist };
    const rawAliases = definition.aliases ?? definition.alias;
    const aliases = typeof rawAliases === "string"
      ? rawAliases.split(",").map((value) => value.trim()).filter(Boolean)
      : Array.isArray(rawAliases) && rawAliases.every((value) => typeof value === "string")
        ? rawAliases.flatMap((value) => value.split(",").map((part) => part.trim()).filter(Boolean))
        : [];
    if (aliases.length === 0) throw badRequest(`alias action [${position}] requires [alias] or [aliases]`);
    const options = Object.fromEntries(Object.entries(definition).filter(([key]) => ![
      "index", "indices", "alias", "aliases", "must_exist",
    ].includes(key)));
    return { action: actionName as "add" | "remove", indices, aliases, options, mustExist };
  });
}

function parseDataStreamModifyActions(body: unknown): DataStreamModifyAction[] {
  const request = asObject(body);
  if (!request || !Array.isArray(request.actions)) throw badRequest("data stream modify request requires an [actions] array");
  return request.actions.map((rawAction, position) => {
    const actionObject = asObject(rawAction);
    if (!actionObject) throw badRequest(`data stream modify action [${position}] must be an object`);
    const entries = Object.entries(actionObject);
    const allowed = ["add_backing_index", "remove_backing_index", "delete_backing_index"];
    if (entries.length !== 1 || !allowed.includes(entries[0]![0])) {
      throw badRequest(`data stream modify action [${position}] must contain exactly one supported backing index action`);
    }
    const [action, rawDefinition] = entries[0]!;
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`data stream modify action [${position}] [${action}] must be an object`);
    const unknown = Object.keys(definition).find((key) => key !== "data_stream" && key !== "index");
    if (unknown) throw badRequest(`unknown data stream modify field [${unknown}]`);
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
    };
  });
}

function synonymsPageNumber(url: URL, name: "from" | "size", defaultValue: number): number {
  const value = url.searchParams.get(name);
  if (value === null) return defaultValue;
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 0) throw badRequest("synonyms [" + name + "] must be a non-negative integer");
  return number;
}

function booleanParameter(url: URL, name: string, defaultValue: boolean): boolean {
  const value = url.searchParams.get(name);
  if (value === null) return defaultValue;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest("[" + name + "] must be a boolean");
}

function synonymsBooleanParameter(url: URL, name: "append" | "refresh", defaultValue: boolean): boolean {
  return booleanParameter(url, name, defaultValue);
}

function mappedField(mappings: Record<string, unknown> | undefined, fieldName: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let current = mappings;
  for (const segment of fieldName.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const field = asObject(properties[segment] ?? fields[segment]);
    if (!field) return undefined;
    current = field;
  }
  return current;
}

function mappingFields(value: unknown, prefix = ""): Array<{ name: string; type: string }> {
  const object = asObject(value) ?? {};
  const properties = asObject(object.properties) ?? {};
  const fields: Array<{ name: string; type: string }> = [];
  for (const [name, rawField] of Object.entries(properties)) {
    const field = asObject(rawField) ?? {};
    const path = prefix ? `${prefix}.${name}` : name;
    const type = String(field.type ?? "object");
    fields.push({ name: path, type });
    if (type === "object" || type === "nested") fields.push(...mappingFields(field, path));
  }
  return fields;
}

function mappingFieldEntries(value: unknown, prefix = ""): Array<{ name: string; mapping: Record<string, unknown> }> {
  const object = asObject(value) ?? {};
  const entries: Array<{ name: string; mapping: Record<string, unknown> }> = [];
  const visit = (fields: Record<string, unknown>, parent: string): void => {
    for (const [name, rawMapping] of Object.entries(fields)) {
      const mapping = asObject(rawMapping);
      if (!mapping) continue;
      const fullName = parent ? `${parent}.${name}` : name;
      entries.push({ name: fullName, mapping });
      if (mapping.type === "object" || mapping.type === "nested" || mapping.properties !== undefined) {
        visit(asObject(mapping.properties) ?? {}, fullName);
      }
      visit(asObject(mapping.fields) ?? {}, fullName);
    }
  };
  visit(asObject(object.properties) ?? {}, prefix);
  visit(asObject(object.runtime) ?? {}, prefix);
  return entries;
}

function snapshotStringList(value: unknown, name: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (typeof value === "string") return value.split(",").map((entry) => entry.trim()).filter(Boolean);
  if (Array.isArray(value) && value.every((entry) => typeof entry === "string")) {
    return value.flatMap((entry) => (entry as string).split(",").map((part) => part.trim()).filter(Boolean));
  }
  throw badRequest(`snapshot [${name}] must be a comma-separated string or an array of strings`);
}

function snapshotBoolean(body: Record<string, unknown>, name: string, url: URL, defaultValue: boolean): boolean {
  const value = body[name] ?? url.searchParams.get(name) ?? undefined;
  if (value === undefined) return defaultValue;
  if (value === true || value === "true") return true;
  if (value === false || value === "false") return false;
  throw badRequest(`snapshot [${name}] must be a boolean`);
}

function roundedSlmDate(value: Date, unit: string | undefined): Date {
  if (!unit) return value;
  const time = value.getTime();
  if (unit === "y") return new Date(Date.UTC(value.getUTCFullYear(), 0, 1));
  if (unit === "M") return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), 1));
  if (unit === "w") {
    const day = value.getUTCDay();
    return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate() - ((day + 6) % 7)));
  }
  if (unit === "d") return new Date(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate()));
  if (unit === "h" || unit === "H") return new Date(Math.floor(time / 3_600_000) * 3_600_000);
  if (unit === "m") return new Date(Math.floor(time / 60_000) * 60_000);
  if (unit === "s") return new Date(Math.floor(time / 1_000) * 1_000);
  return value;
}

function formatSlmDate(value: Date, pattern: string): string {
  const parts: Record<string, string> = {
    yyyy: String(value.getUTCFullYear()).padStart(4, "0"),
    yy: String(value.getUTCFullYear() % 100).padStart(2, "0"),
    MM: String(value.getUTCMonth() + 1).padStart(2, "0"),
    dd: String(value.getUTCDate()).padStart(2, "0"),
    HH: String(value.getUTCHours()).padStart(2, "0"),
    mm: String(value.getUTCMinutes()).padStart(2, "0"),
    ss: String(value.getUTCSeconds()).padStart(2, "0"),
  };
  return pattern.replace(/yyyy|yy|MM|dd|HH|mm|ss/g, (token) => parts[token]!);
}

function expandSlmSnapshotName(pattern: string, now = Date.now()): string {
  const unwrapped = pattern.startsWith("<") && pattern.endsWith(">") ? pattern.slice(1, -1) : pattern;
  return unwrapped.replace(/\{now((?:[+-]\d+[yMwdhHms])*)(?:\/([yMwdhHms]))?(?:\{([^{}|]+)(?:\|[^{}]*)?\})?\}/g,
    (_match, offsetText: string, roundUnit: string | undefined, format: string | undefined) => {
      let date = new Date(now);
      for (const offset of offsetText.matchAll(/([+-])(\d+)([yMwdhHms])/g)) {
        const direction = offset[1] === "+" ? 1 : -1;
        const amount = Number(offset[2]) * direction;
        const unit = offset[3];
        if (unit === "y") date.setUTCFullYear(date.getUTCFullYear() + amount);
        else if (unit === "M") date.setUTCMonth(date.getUTCMonth() + amount);
        else if (unit === "w") date.setUTCDate(date.getUTCDate() + amount * 7);
        else if (unit === "d") date.setUTCDate(date.getUTCDate() + amount);
        else date = new Date(date.getTime() + amount * ({ h: 3_600_000, H: 3_600_000, m: 60_000, s: 1_000 }[unit as "h" | "H" | "m" | "s"] ?? 0));
      }
      date = roundedSlmDate(date, roundUnit);
      return formatSlmDate(date, format ?? "yyyy.MM.dd");
    });
}

function newSlmSnapshotName(pattern: string, now = Date.now()): string {
  const expanded = expandSlmSnapshotName(pattern, now).toLowerCase();
  const suffix = randomUUID().replaceAll("-", "");
  return `${expanded}-${suffix}`;
}

async function executeSlmPolicy(
  context: RequestContext,
  policyName: string,
  options: { scheduled?: boolean; now?: number } = {},
): Promise<{ snapshot_name: string } | undefined> {
  const current = context.engine.getSlmPolicy(policyName);
  const now = options.now ?? Date.now();
  const snapshotName = newSlmSnapshotName(current.policy.name, now);
  const policy = await context.engine.beginSlmExecution(policyName, snapshotName, { ...options, now });
  if (!policy) return undefined;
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
  } catch (error) {
    await context.engine.completeSlmExecution(policyName, {
      snapshotName,
      success: false,
      cause: error instanceof Error ? error.message : String(error),
    });
    throw error;
  }
}

async function executeSlmRetention(context: RequestContext): Promise<{ acknowledged: false }> {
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
    if (!retention) continue;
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
        } catch {
          failed = true;
          failuresByPolicy[policy.name] = (failuresByPolicy[policy.name] ?? 0) + 1;
        }
      }
    } catch {
      failed = true;
      failuresByPolicy[policy.name] = (failuresByPolicy[policy.name] ?? 0) + 1;
    }
    if (timedOut) break;
  }
  await context.engine.recordSlmRetention(deletedByPolicy, failuresByPolicy, Date.now() - started, failed, timedOut);
  return { acknowledged: false };
}

function searchableSnapshotIndex(metadata: IndexMetadata): boolean {
  const settings = flattenIndexSettings(metadata.settings);
  return typeof settings["index.store.snapshot.repository_name"] === "string"
    && typeof settings["index.store.snapshot.snapshot_name"] === "string";
}

function sharedSnapshotCacheStats(): Record<string, unknown> {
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

async function dispatchSearchableSnapshotsRequest(
  context: RequestContext,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  const [first, second, third, fourth] = parts;
  if (first === "_searchable_snapshots") {
    if (second === "cache" && third === "stats" && parts.length === 3 && method === "GET") {
      sendJson(response, 200, { nodes: Object.fromEntries(context.cluster.nodes().map((node) => [node.id, sharedSnapshotCacheStats()])) });
      return true;
    }
    if (second && third === "cache" && fourth === "stats" && parts.length === 4 && method === "GET") {
      const selectors = second.split(",");
      const nodes = context.cluster.nodes().filter((node) => selectors.some((selector) =>
        wildcardMatch(selector, node.id) || wildcardMatch(selector, node.name)));
      sendJson(response, 200, { nodes: Object.fromEntries(nodes.map((node) => [node.id, sharedSnapshotCacheStats()])) });
      return true;
    }
    if (second === "cache" && third === "clear" && parts.length === 3 && method === "POST") {
      sendJson(response, 200, {});
      return true;
    }
    if (second === "stats" && parts.length === 2 && method === "GET") {
      const level = url.searchParams.get("level") ?? "indices";
      if (!["cluster", "indices", "shards"].includes(level)) throw badRequest("searchable snapshot stats [level] must be [cluster], [indices], or [shards]");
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
        if (!allowNoIndices && indices.length === 0) throw notFound("index_not_found_exception", `no indices match [${first}]`);
      } catch (error) {
        const wildcard = /[*?]/.test(first) || first === "_all";
        if (!(error instanceof ApiError && error.statusCode === 404 && (ignoreUnavailable || wildcard && allowNoIndices))) throw error;
      }
      sendJson(response, 200, {});
      return true;
    }
    if (third === "stats" && parts.length === 3 && method === "GET") {
      const level = url.searchParams.get("level") ?? "indices";
      if (!["cluster", "indices", "shards"].includes(level)) throw badRequest("searchable snapshot stats [level] must be [cluster], [indices], or [shards]");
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

async function dispatchSnapshotRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_snapshot") return false;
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
      if (body.metadata !== undefined && !metadata) throw badRequest("snapshot [metadata] must be an object");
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
      if (unknown) throw badRequest(`unknown searchable snapshot mount field [${unknown}]`);
      if (body.renamed_index !== undefined && (typeof body.renamed_index !== "string" || body.renamed_index.trim() === "")) {
        throw badRequest("searchable snapshot [renamed_index] must be a non-empty string");
      }
      const indexSettings = body.index_settings === undefined ? {} : asObject(body.index_settings);
      if (!indexSettings) throw badRequest("searchable snapshot [index_settings] must be an object");
      const ignoreIndexSettings = snapshotStringList(body.ignore_index_settings, "ignore_index_settings");
      const storage = url.searchParams.get("storage") ?? "full_copy";
      if (storage !== "full_copy" && storage !== "shared_cache") throw badRequest("searchable snapshot [storage] must be [full_copy] or [shared_cache]");
      queryBooleanParameter(url, "wait_for_completion", false);
      const targetName = typeof body.renamed_index === "string" ? body.renamed_index : body.index;
      try {
        context.engine.getIndex(targetName);
        throw conflict("resource_already_exists_exception", `index [${targetName}] already exists`);
      } catch (error) {
        if (!(error instanceof ApiError) || error.type !== "index_not_found_exception") throw error;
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
      if (body.index_settings !== undefined && !indexSettings) throw badRequest("snapshot [index_settings] must be an object");
      for (const [name, value] of Object.entries(body)) {
        if (!["indices", "ignore_unavailable", "include_global_state", "include_aliases", "rename_pattern", "rename_replacement", "index_settings", "ignore_index_settings", "feature_states", "partial"].includes(name)) {
          throw badRequest(`unknown snapshot restore field [${name}]`);
        }
        if (["rename_pattern", "rename_replacement"].includes(name) && typeof value !== "string") {
          throw badRequest(`snapshot [${name}] must be a string`);
        }
        if (name === "partial" && typeof value !== "boolean") throw badRequest("snapshot [partial] must be a boolean");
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

async function dispatchIndexTransform(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  const [sourceName, action, targetName] = parts;
  if (!sourceName || !targetName || parts.length !== 3
    || (action !== "_clone" && action !== "_shrink" && action !== "_split")
    || (method !== "PUT" && method !== "POST")) return false;

  const operation = action.slice(1) as IndexTransform;
  const body = asObject(await readJson(request, context.maxRequestBytes));
  if (!body) throw badRequest("index transform request body must be an object");
  const unknown = Object.keys(body).find((key) => key !== "settings" && key !== "aliases");
  if (unknown) throw badRequest(`unknown index transform field [${unknown}]`);
  const settings = body.settings === undefined ? {} : asObject(body.settings);
  const aliases = body.aliases === undefined ? {} : asObject(body.aliases);
  if (!settings) throw badRequest("index transform [settings] must be an object");
  if (!aliases) throw badRequest("index transform [aliases] must be an object");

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
    if (value === null) delete targetSettingsForWait[name];
    else targetSettingsForWait[name] = value;
  }
  const replicas = Number(targetSettingsForWait["index.number_of_replicas"] ?? 1);
  if (!Number.isInteger(replicas) || replicas < 0) throw badRequest("target [index.number_of_replicas] must be a non-negative integer");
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

  const target = await context.engine.transformIndex(operation, sourceName, targetName, settings, aliases);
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

function jsonSecurityQueryParameter(url: URL, name: string): unknown {
  const value = url.searchParams.get(name);
  if (value === null) return undefined;
  try {
    return JSON.parse(value) as unknown;
  } catch {
    throw badRequest(`security query parameter [${name}] must contain valid JSON`);
  }
}

function integerSecurityQueryOption(
  body: Record<string, unknown>,
  url: URL,
  name: "from" | "size",
  defaultValue: number,
): number {
  const raw = body[name] ?? url.searchParams.get(name) ?? defaultValue;
  const value = typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() ? Number(raw) : Number.NaN;
  if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`security query [${name}] must be a non-negative integer`);
  return value;
}

function urlSecuritySort(url: URL): unknown {
  const values = url.searchParams.getAll("sort").flatMap((value) => value.split(",").filter(Boolean));
  if (values.length === 0) return undefined;
  return values.map((value) => {
    const separator = value.lastIndexOf(":");
    if (separator > 0 && ["asc", "desc"].includes(value.slice(separator + 1))) {
      return { [value.slice(0, separator)]: { order: value.slice(separator + 1) } };
    }
    return value;
  });
}

function securityFieldValues(source: Record<string, unknown>, field: string): unknown[] {
  let values: unknown[] = [source];
  for (const segment of field.split(".")) {
    values = values.flatMap((value) => {
      if (Array.isArray(value)) return value.flatMap((item) => {
        const object = asObject(item);
        return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
      });
      const object = asObject(value);
      return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
    });
  }
  return values.flatMap((value) => Array.isArray(value) ? value : [value]);
}

function typedSecurityAggregations(
  definitions: Record<string, unknown>,
  results: Record<string, unknown>,
  records: Array<{ source: Record<string, unknown> }>,
): Record<string, unknown> {
  const typed: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    if (!type || !Object.hasOwn(results, name)) continue;
    const options = asObject(rawOptions) ?? {};
    let prefix = type;
    if (type === "terms") {
      const sample = records.flatMap((record) => securityFieldValues(record.source, String(options.field ?? "")))
        .find((value) => value !== undefined && value !== null);
      prefix = typeof sample === "string" || sample === undefined ? "sterms"
        : typeof sample === "boolean" ? "bterms"
          : Number.isInteger(sample) ? "lterms" : "dterms";
    }
    const result = asObject(results[name]);
    const children = asObject(definition.aggs ?? definition.aggregations);
    let value: unknown = results[name];
    if (result && children) {
      const typedChildren = (entry: Record<string, unknown>): Record<string, unknown> => {
        const childNames = new Set(Object.keys(children));
        const structural: Record<string, unknown> = {};
        const childResults: Record<string, unknown> = {};
        for (const [key, childValue] of Object.entries(entry)) {
          if (childNames.has(key)) childResults[key] = childValue;
          else structural[key] = childValue;
        }
        return { ...structural, ...typedSecurityAggregations(children, childResults, records) };
      };
      if (Array.isArray(result.buckets)) value = { ...result, buckets: result.buckets.map((bucket) => asObject(bucket) ? typedChildren(asObject(bucket)!) : bucket) };
      else if (asObject(result.buckets)) {
        value = { ...result, buckets: Object.fromEntries(Object.entries(asObject(result.buckets)!).map(([key, bucket]) => [key, asObject(bucket) ? typedChildren(asObject(bucket)!) : bucket])) };
      } else value = typedChildren(result);
    }
    typed[`${prefix}#${name}`] = value;
  }
  return typed;
}

function defaultAuthenticationRealm(principal: AuthenticatedPrincipal): { name: string; type: string } {
  if (principal.authenticationRealm) return principal.authenticationRealm;
  if (principal.authenticationType === "api_key") return { name: "_es_api_key", type: "_es_api_key" };
  if (principal.authenticationType === "service_account") return { name: "_service_account", type: "_service_account" };
  return { name: "native", type: "native" };
}

function defaultLookupRealm(principal: AuthenticatedPrincipal): { name: string; type: string } {
  if (principal.lookupRealm) return principal.lookupRealm;
  if (principal.authenticationType === "service_account") return { name: "_service_account", type: "_service_account" };
  return { name: "native", type: "native" };
}

function securityPrincipalForUser(
  engine: ElasticsearchEngine,
  user: {
    username: string;
    roles: string[];
    full_name?: string | null;
    email?: string | null;
    metadata: Record<string, unknown>;
    groups?: unknown;
    dn?: unknown;
  },
  realm: { name: string; type: string } = { name: "native", type: "native" },
): TokenIssuingPrincipal {
  const roles = [...new Set([...user.roles, ...engine.resolveSecurityRoleMappingRoles({ ...user, realm })])];
  return {
    username: user.username,
    roles,
    ...(user.full_name === undefined ? {} : { full_name: user.full_name }),
    ...(user.email === undefined ? {} : { email: user.email }),
    metadata: structuredClone(user.metadata),
    roleDefinitions: roles.flatMap((role) => {
      const definition = engine.getSecurityRole(role);
      return definition ? [definition] : [];
    }),
    authenticationRealm: realm,
    lookupRealm: realm,
    authenticationType: "realm",
  };
}

function canonicalSecurityJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalSecurityJson).join(",")}]`;
  return `{${Object.entries(value as Record<string, unknown>)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalSecurityJson(entry)}`).join(",")}}`;
}

function securityAuthenticationResponse(
  principal: AuthenticatedPrincipal,
  engine: ElasticsearchEngine,
): Record<string, unknown> {
  const user = engine.getSecurityUser(principal.username);
  return {
    username: principal.username,
    roles: principal.roles,
    full_name: principal.full_name ?? user?.full_name ?? null,
    email: principal.email ?? user?.email ?? null,
    metadata: user?.metadata ?? principal.metadata,
    enabled: user?.enabled ?? true,
    ...(engine.getSecurityUserProfileUid(principal.username)
      ? { profile_uid: engine.getSecurityUserProfileUid(principal.username) }
      : {}),
    authentication_realm: defaultAuthenticationRealm(principal),
    lookup_realm: defaultLookupRealm(principal),
    authentication_type: principal.authenticationType === "bearer" ? "token" : principal.authenticationType,
    ...(principal.apiKey ? { api_key: { id: principal.apiKey.id, name: principal.apiKey.name } } : {}),
    ...(principal.token ? { token: principal.token } : {}),
  };
}

function profileDataProjection(raw: unknown): string[] | "all" {
  if (raw === undefined) return [];
  const values = typeof raw === "string" ? raw.split(",")
    : Array.isArray(raw) && raw.every((value) => typeof value === "string")
      ? raw.flatMap((value) => value.split(","))
      : undefined;
  if (!values) throw badRequest("profile [data] must be a string or an array of strings");
  const namespaces = values.map((value) => value.trim()).filter(Boolean);
  if (namespaces.includes("*")) return "all";
  return [...new Set(namespaces)];
}

function projectProfileData(profile: SecurityUserProfileRecord, projection: string[] | "all"): Record<string, unknown> {
  if (projection === "all") return structuredClone(profile.data);
  return Object.fromEntries(projection.flatMap((namespace) => Object.hasOwn(profile.data, namespace)
    ? [[namespace, structuredClone(profile.data[namespace])]]
    : []));
}

function securityProfileResponse(
  profile: SecurityUserProfileRecord,
  projection: string[] | "all",
  includeDocumentVersion: boolean,
): Record<string, unknown> {
  return {
    uid: profile.uid,
    enabled: profile.enabled,
    ...(includeDocumentVersion ? { last_synchronized: profile.last_synchronized } : {}),
    user: structuredClone(profile.user),
    labels: structuredClone(profile.labels),
    data: projectProfileData(profile, projection),
    ...(includeDocumentVersion ? { _doc: { _primary_term: profile.primary_term, _seq_no: profile.seq_no } } : {}),
  };
}

function securityProfilePrincipal(
  engine: ElasticsearchEngine,
  profile: SecurityUserProfileRecord,
): AuthenticatedPrincipal {
  return {
    username: profile.user.username,
    roles: [...profile.user.roles],
    ...(profile.user.full_name === undefined ? {} : { full_name: profile.user.full_name }),
    ...(profile.user.email === undefined ? {} : { email: profile.user.email }),
    metadata: {},
    roleDefinitions: profile.user.roles.flatMap((role) => {
      const definition = engine.getSecurityRole(role);
      return definition ? [definition] : [];
    }),
    authenticationType: "realm",
  };
}

function profileSearchScore(profile: SecurityUserProfileRecord, name: string | undefined): number | undefined {
  if (name === undefined || name.trim() === "") return 0;
  const fields = [profile.user.username, profile.user.full_name, profile.user.email]
    .filter((value): value is string => typeof value === "string")
    .map((value) => value.toLocaleLowerCase());
  const terms = name.trim().toLocaleLowerCase().split(/\s+/);
  let score = 0;
  for (const term of terms) {
    const candidates = fields.flatMap((field) => [field, ...field.split(/\s+/)]);
    const matched = candidates.map((candidate) => candidate === term ? 10
      : term.includes("*") || term.includes("?")
        ? wildcardMatch(term, candidate) ? 4 : 0
        : candidate.startsWith(term) ? 5 : candidate.includes(term) ? 2 : 0)
      .reduce<number>((best, current) => Math.max(best, current), 0);
    if (matched === 0) return undefined;
    score += matched;
  }
  return score;
}

function parseSecurityProfileHint(raw: unknown): { uids: Set<string>; labels: Record<string, string[]> } {
  const hint = asObject(raw);
  if (!hint) throw badRequest("profile [hint] must be an object");
  const unknown = Object.keys(hint).find((key) => key !== "uids" && key !== "labels");
  if (unknown) throw badRequest(`unknown profile hint field [${unknown}]`);
  const uids = hint.uids === undefined ? []
    : Array.isArray(hint.uids) && hint.uids.every((uid) => typeof uid === "string")
      ? hint.uids as string[]
      : undefined;
  if (!uids) throw badRequest("profile hint [uids] must be an array of strings");
  const rawLabels = hint.labels === undefined ? {} : asObject(hint.labels);
  if (!rawLabels) throw badRequest("profile hint [labels] must be an object");
  const labels: Record<string, string[]> = {};
  for (const [key, rawValues] of Object.entries(rawLabels)) {
    const values = typeof rawValues === "string" ? [rawValues]
      : Array.isArray(rawValues) && rawValues.every((value) => typeof value === "string")
        ? rawValues as string[]
        : undefined;
    if (!values) throw badRequest(`profile hint label [${key}] must be a string or an array of strings`);
    labels[key] = values;
  }
  return { uids: new Set(uids), labels };
}

function profileHintScore(
  profile: SecurityUserProfileRecord,
  hint: { uids: Set<string>; labels: Record<string, string[]> },
): number {
  let score = hint.uids.has(profile.uid) ? 1_000 : 0;
  for (const [key, values] of Object.entries(hint.labels)) {
    const profileLabel = profile.labels[key];
    const candidates = Array.isArray(profileLabel) ? profileLabel : [profileLabel];
    if (candidates.some((candidate) => values.some((value) => candidate === value))) score += 100;
  }
  return score;
}

async function dispatchSecurityQueryRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  kind: "api_key" | "role" | "user",
  principal: AuthenticatedPrincipal | undefined,
): Promise<boolean> {
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const allowedBodyFields = new Set(["query", "from", "size", "sort", "search_after", ...(kind === "api_key" ? ["aggregations"] : [])]);
  const unknown = Object.keys(body).find((field) => !allowedBodyFields.has(field));
  if (unknown) throw badRequest(`unknown security query request field [${unknown}]`);
  const query = body.query ?? jsonSecurityQueryParameter(url, "query");
  const from = integerSecurityQueryOption(body, url, "from", 0);
  const size = integerSecurityQueryOption(body, url, "size", 10);
  const sort = body.sort ?? urlSecuritySort(url);
  const searchAfter = body.search_after ?? jsonSecurityQueryParameter(url, "search_after");
  const aggregations = body.aggregations;
  const typedKeys = kind === "api_key" ? queryBooleanParameter(url, "typed_keys", false) : false;
  const withProfileUid = kind === "user" || kind === "api_key"
    ? queryBooleanParameter(url, "with_profile_uid", false)
    : false;

  if (kind === "user") {
    const queryableFields = ["username", "roles", "enabled", "full_name", "email", "profile_uid"];
    const sortableFields = ["username", "roles", "enabled", "profile_uid", "_doc"];
    const result = searchSecurityRecords(context.engine.getSecurityUsers().filter((user) => user.username !== "elastic").map((user) => ({
      id: user.username,
      source: {
        ...user,
        ...(withProfileUid && context.engine.getSecurityUserProfileUid(user.username)
          ? { profile_uid: context.engine.getSecurityUserProfileUid(user.username) }
          : {}),
      },
    })), {
      query,
      from,
      size,
      sort,
      searchAfter,
      queryableFields,
      sortableFields,
    });
    const users = result.hits.map(({ record, sortValues }) => ({
      ...record.source,
      ...(sortValues === undefined ? {} : { _sort: sortValues }),
    }));
    sendJson(response, 200, { total: result.total, count: users.length, users });
    return true;
  }

  if (kind === "role") {
    const queryableFields = ["name", "description", "metadata", "metadata.*", "applications.application", "applications.privileges", "applications.resources"];
    const result = searchSecurityRecords(Object.entries(context.engine.getSecurityRoles())
      .filter(([name]) => name !== "superuser")
      .map(([name, role]) => ({
        id: name,
        source: { ...role, name },
      })), {
        query,
        from,
        size,
        sort,
        searchAfter,
        queryableFields,
        sortableFields: [...queryableFields, "_doc"],
      });
    const roles = result.hits.map(({ record, sortValues }) => ({
      ...record.source,
      transient_metadata: { enabled: true },
      ...(sortValues === undefined ? {} : { _sort: sortValues }),
    }));
    sendJson(response, 200, { total: result.total, count: roles.length, roles });
    return true;
  }

  const canSeeAllKeys = principal !== undefined && (principalHasClusterPrivilege(principal, "read_security")
    || principalHasClusterPrivilege(principal, "manage_api_key")
    || principalHasClusterPrivilege(principal, "manage_security"));
  const ownerOnly = context.securityEnabled && !canSeeAllKeys;
  const withLimitedBy = queryBooleanParameter(url, "with_limited_by", false);
  if (context.securityEnabled && withLimitedBy && (!principal || !principalHasClusterPrivilege(principal, "manage_api_key"))) {
    throw securityException("action requires cluster privilege [manage_api_key]", 403);
  }
  const queryableFields = ["id", "type", "name", "creation", "expiration", "invalidated", "invalidation", "username", "realm", "profile_uid", "metadata", "metadata.*", "access"];
  const records = context.engine.getSecurityApiKeys()
    .filter((apiKey) => !ownerOnly || ownsApiKey(principal, apiKey))
    .map((apiKey) => ({
      id: apiKey.id,
      source: {
        id: apiKey.id,
        type: apiKey.type ?? "rest",
        name: apiKey.name,
        creation: apiKey.createdAt,
        ...(apiKey.expiresAt === undefined ? {} : { expiration: apiKey.expiresAt }),
        invalidated: apiKey.invalidatedAt !== undefined,
        ...(apiKey.invalidatedAt === undefined ? {} : { invalidation: apiKey.invalidatedAt }),
        username: apiKey.username,
        realm: apiKey.realm ?? "native",
        realm_type: apiKey.realmType ?? "native",
        metadata: apiKey.metadata,
        role_descriptors: apiKey.roleDescriptors ?? {},
        ...(apiKey.access === undefined ? {} : { access: apiKey.access }),
        ...(apiKey.certificateIdentity === undefined ? {} : { certificate_identity: apiKey.certificateIdentity }),
        ...(withProfileUid && context.engine.getSecurityUserProfileUid(apiKey.username)
          ? { profile_uid: context.engine.getSecurityUserProfileUid(apiKey.username) }
          : {}),
        ...(withLimitedBy ? { limited_by: apiKey.limitedBy } : {}),
      },
    }));
  const result = searchSecurityRecords(records, {
    query,
    from,
    size,
    sort,
    searchAfter,
    queryableFields,
    sortableFields: [...queryableFields.filter((field) => field !== "id"), "realm_type", "role_descriptors", "limited_by", "profile_uid", "_doc"],
    aggregations,
    matchAsKeyword: true,
  });
  const apiKeys = result.hits.map(({ record, sortValues }) => ({
    ...record.source,
    ...(sortValues === undefined ? {} : { _sort: sortValues }),
  }));
  const aggregationResponse = result.aggregations === undefined ? undefined
    : typedKeys ? typedSecurityAggregations(asObject(aggregations) ?? {}, result.aggregations, records)
      : result.aggregations;
  sendJson(response, 200, {
    total: result.total,
    count: apiKeys.length,
    api_keys: apiKeys,
    ...(aggregationResponse === undefined ? {} : { aggregations: aggregationResponse }),
  });
  return true;
}

async function dispatchSecurityRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  principal: AuthenticatedPrincipal | undefined,
): Promise<boolean> {
  if (parts[0] !== "_security") return false;
  const [, resource, name, action] = parts;
  if (resource === "delegate_pki" && parts.length === 2 && method === "POST") {
    if (!principal) throw securityException("authentication is required to delegate PKI authentication");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("delegate PKI request body must be an object");
    const unknownField = Object.keys(body).find((field) => field !== "x509_certificate_chain");
    if (unknownField) throw badRequest(`unknown delegate PKI field [${unknownField}]`);
    const encodedChain = body.x509_certificate_chain;
    if (!Array.isArray(encodedChain) || !encodedChain.every((certificate) => typeof certificate === "string")) {
      throw badRequest("delegate PKI request requires [x509_certificate_chain] as an array of base64 certificates");
    }
    if (encodedChain.length === 0) throw badRequest("Validation Failed: 1: certificates chain must not be empty;");
    const certificateBytes: Buffer[] = [];
    for (const encodedCertificate of encodedChain) {
      if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(encodedCertificate)) {
        throw badRequest("delegate PKI certificate chain entries must use standard base64 encoding");
      }
      const der = Buffer.from(encodedCertificate, "base64");
      if (der.length === 0 || der.toString("base64") !== encodedCertificate) {
        throw badRequest("delegate PKI certificate chain contains an invalid base64 certificate");
      }
      certificateBytes.push(der);
    }
    const delegatedIdentity = await authenticatePkiCertificateChain(certificateBytes, context.pkiRealms);
    if (delegatedIdentity.status === "invalid_chain") {
      if (delegatedIdentity.reason === "unordered") {
        throw badRequest("Validation Failed: 1: certificates chain must be an ordered chain;");
      }
      throw badRequest("delegate PKI certificate chain contains an invalid X.509 certificate");
    }
    if (delegatedIdentity.status === "rejected") {
      throw securityException(
        `unable to authenticate user [${delegatedIdentity.distinguishedName}] for action [cluster:admin/xpack/security/delegate_pki]`,
      );
    }

    const delegateeRealm = defaultAuthenticationRealm(principal);
    const metadata = {
      pki_dn: delegatedIdentity.distinguishedName,
      pki_cert_fingerprint: delegatedIdentity.certificateFingerprint,
      pki_public_key_fingerprint: delegatedIdentity.publicKeyFingerprint,
      pki_delegated_by_user: principal.username,
      pki_delegated_by_realm: delegateeRealm.name,
    };
    const tokenPrincipal = securityPrincipalForUser(context.engine, {
      username: delegatedIdentity.username,
      roles: [],
      full_name: null,
      email: null,
      metadata,
    }, delegatedIdentity.realm);
    const token = await context.engine.createSecurityAccessToken(tokenPrincipal, false);
    sendJson(response, 200, {
      access_token: token.accessToken,
      type: "Bearer",
      expires_in: token.expiresIn,
      authentication: securityAuthenticationResponse(tokenPrincipal, context.engine),
    });
    return true;
  }
  if (resource === "enroll" && parts.length === 3 && method === "GET" && (name === "kibana" || name === "node")) {
    if (!context.enrollmentEnabled) {
      throw new ApiError(
        403,
        "security_exception",
        "Enrollment mode is not enabled. Set [xpack.security.enrollment.enabled] to true, in order to use this API.",
      );
    }
    if (!principal) throw securityException("authentication is required for enrollment");

    const enrollmentCa = (
      material: TlsMaterial,
      layer: "HTTP" | "transport",
      requirePrivateKey: boolean,
    ): { certificate: ReturnType<typeof certificateAuthorities>[number]; privateKey?: string } => {
      const caPem = material.enrollmentCa ?? material.ca ?? material.cert;
      if (!material.enabled || !caPem) {
        throw new ApiError(
          500,
          "exception",
          `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration is not configured with a keystore`,
        );
      }
      let authorities: ReturnType<typeof certificateAuthorities>;
      try {
        authorities = certificateAuthorities(caPem);
      } catch {
        throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. ${layer} layer CA certificate is malformed`);
      }
      if (authorities.length !== 1) {
        throw new ApiError(
          500,
          "exception",
          `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration must contain a single CA certificate`,
        );
      }
      const privateKey = material.enrollmentCaKey;
      if (requirePrivateKey && !privateKey) {
        throw new ApiError(
          500,
          "exception",
          `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration must contain a CA private key`,
        );
      }
      if (privateKey) {
        try {
          if (!privateKeyMatchesCertificate(privateKey, authorities[0]!)) {
            throw new Error("CA private key does not match its certificate");
          }
        } catch {
          throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. ${layer} CA private key does not match its certificate`);
        }
      }
      return { certificate: authorities[0]!, ...(privateKey ? { privateKey } : {}) };
    };

    const httpTls = context.httpTlsMaterial;
    if (!httpTls.enabled || !httpTls.key || !httpTls.cert) {
      throw new ApiError(
        500,
        "exception",
        `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node HTTP layer SSL configuration is not configured with a keystore`,
      );
    }
    const httpCa = enrollmentCa(httpTls, "HTTP", name === "kibana" || name === "node");

    if (name === "kibana") {
      const tokenName = `enroll-process-token-${Date.now()}`;
      let token: { name: string; value: string };
      try {
        token = await context.engine.createSecurityServiceAccountToken("elastic", "kibana", tokenName, principal.username);
      } catch (error) {
        throw new ApiError(500, "exception", `Failed to create token for the [elastic/kibana] service account: ${error instanceof Error ? error.message : String(error)}`);
      }
      sendJson(response, 200, {
        token: { name: token.name, value: token.value },
        http_ca: certificateDerBase64(httpCa.certificate),
      });
      return true;
    }

    const transportTls = context.transportTlsMaterial;
    if (!transportTls.enabled || !transportTls.key || !transportTls.cert) {
      throw new ApiError(
        500,
        "exception",
        "Unable to enroll node. Elasticsearch node transport layer SSL configuration is not configured with a keystore",
      );
    }
    const transportCa = enrollmentCa(transportTls, "transport", false);
    let transportCertificate: ReturnType<typeof parseCertificates>[number];
    try {
      transportCertificate = parseCertificates(transportTls.cert)[0]!;
    } catch {
      throw new ApiError(500, "exception", "Unable to enroll node. Elasticsearch node transport layer certificate is malformed");
    }
    let httpCaKey: string;
    let transportKey: string;
    try {
      httpCaKey = privateKeyDerBase64(httpCa.privateKey!);
      transportKey = privateKeyDerBase64(transportTls.key);
    } catch {
      throw new ApiError(500, "exception", "Unable to enroll node. Elasticsearch TLS private key is malformed");
    }
    sendJson(response, 200, {
      http_ca_key: httpCaKey,
      http_ca_cert: certificateDerBase64(httpCa.certificate),
      transport_ca_cert: certificateDerBase64(transportCa.certificate),
      transport_key: transportKey,
      transport_cert: certificateDerBase64(transportCertificate),
      nodes_addresses: context.cluster.nodes().map((node) => node.transportAddress),
    });
    return true;
  }
  if (resource === "oidc" && parts.length === 3 && method === "POST" && name === "prepare") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("OpenID Connect prepare request must be an object");
    const allowedFields = new Set(["realm", "iss", "login_hint", "state", "nonce"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown OpenID Connect prepare field [${unknownField}]`);
    for (const field of ["realm", "iss", "login_hint", "state", "nonce"] as const) {
      if (body[field] !== undefined && typeof body[field] !== "string") throw badRequest(`OpenID Connect [${field}] must be a string`);
    }
    let realm: OidcRealmDefinition;
    try {
      realm = selectOidcRealm(context.oidcRealms, { realm: body.realm, issuer: body.iss });
    } catch (error) {
      throw securityException(error instanceof Error ? error.message : "OpenID Connect realm could not be selected", 400);
    }
    sendJson(response, 200, prepareOidcAuthentication(realm, {
      ...(typeof body.state === "string" ? { state: body.state } : {}),
      ...(typeof body.nonce === "string" ? { nonce: body.nonce } : {}),
      ...(typeof body.login_hint === "string" ? { loginHint: body.login_hint } : {}),
    }));
    return true;
  }
  if (resource === "oidc" && parts.length === 3 && method === "POST" && name === "authenticate") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("OpenID Connect authenticate request must be an object");
    const allowedFields = new Set(["redirect_uri", "state", "nonce", "realm"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown OpenID Connect authenticate field [${unknownField}]`);
    if (typeof body.redirect_uri !== "string" || typeof body.state !== "string" || typeof body.nonce !== "string") {
      throw badRequest("OpenID Connect authenticate request requires [redirect_uri], [state], and [nonce] strings");
    }
    if (body.realm !== undefined && body.realm !== null && typeof body.realm !== "string") {
      throw badRequest("OpenID Connect [realm] must be a string or null");
    }
    let realm: OidcRealmDefinition;
    try {
      let issuer: string | undefined;
      if (body.realm === undefined || body.realm === null) {
        const callback = new URL(body.redirect_uri);
        issuer = callback.searchParams.get("iss") ?? undefined;
        if (issuer === undefined && callback.hash.length > 1) issuer = new URLSearchParams(callback.hash.slice(1)).get("iss") ?? undefined;
      }
      realm = body.realm
        ? selectOidcRealm(context.oidcRealms, { realm: body.realm })
        : issuer
          ? selectOidcRealm(context.oidcRealms, { issuer })
          : context.oidcRealms.length === 1
            ? context.oidcRealms[0]!
            : selectOidcRealm(context.oidcRealms, {});
    } catch (error) {
      throw securityException(error instanceof Error ? error.message : "OpenID Connect realm could not be selected", 401);
    }
    try {
      const result = await authenticateOidcResponse(realm, {
        redirectUri: body.redirect_uri,
        state: body.state,
        nonce: body.nonce,
      }, context.configPath);
      const user = oidcUserFromClaims(realm, result.claims);
      const tokenPrincipal = securityPrincipalForUser(context.engine, user, { name: realm.name, type: "oidc" });
      const token = await context.engine.createSecurityAccessToken(tokenPrincipal, true, result.oidcSession);
      sendJson(response, 200, {
        username: tokenPrincipal.username,
        access_token: token.accessToken,
        ...(token.refreshToken === undefined ? {} : { refresh_token: token.refreshToken }),
        expires_in: token.expiresIn,
        authentication: securityAuthenticationResponse(tokenPrincipal, context.engine),
      });
      return true;
    } catch (error) {
      if (error instanceof OidcAuthenticationError) throw securityException(error.message, 401);
      throw error;
    }
  }
  if (resource === "oidc" && parts.length === 3 && method === "POST" && name === "logout") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("OpenID Connect logout request must be an object");
    const unknownField = Object.keys(body).find((field) => field !== "token" && field !== "refresh_token");
    if (unknownField) throw badRequest(`unknown OpenID Connect logout field [${unknownField}]`);
    if (typeof body.token !== "string" || body.token.length === 0) throw badRequest("OpenID Connect logout request requires [token]");
    if (body.refresh_token !== undefined && typeof body.refresh_token !== "string") {
      throw badRequest("OpenID Connect logout [refresh_token] must be a string");
    }
    const token = context.engine.authenticateSecurityAccessToken(body.token);
    if (!token?.oidcSession || token.authenticationRealm?.type !== "oidc"
      || token.authenticationRealm.name !== token.oidcSession.realmName) {
      throw securityException("OpenID Connect logout requires an active OpenID Connect access token");
    }
    if (typeof body.refresh_token === "string") {
      if (!context.engine.isSecurityRefreshTokenForAccessToken(body.token, body.refresh_token)) {
        throw securityException("OpenID Connect refresh token does not match the access token");
      }
      await context.engine.invalidateSecurityAccessTokens({ refreshToken: body.refresh_token });
    }
    await context.engine.invalidateSecurityAccessTokens({ accessToken: body.token });
    sendJson(response, 200, { redirect: buildOidcLogoutRedirect(token.oidcSession) });
    return true;
  }
  if (resource === "saml" && parts.length === 3 && method === "POST" && name === "prepare") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("SAML prepare request must be an object");
    const allowedFields = new Set(["realm", "acs", "relay_state"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown SAML prepare field [${unknownField}]`);
    for (const field of ["realm", "acs", "relay_state"] as const) {
      if (body[field] !== undefined && typeof body[field] !== "string") throw badRequest(`SAML [${field}] must be a string`);
    }
    let realm: SamlRealmDefinition;
    try {
      realm = selectSamlRealms(context.samlRealms, { realm: body.realm, acs: body.acs })[0]!;
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
    }
    try {
      const prepared = await prepareSamlAuthentication(realm, context.configPath, body.relay_state as string | undefined);
      sendJson(response, 200, { realm: realm.name, id: prepared.id, redirect: prepared.redirect });
      return true;
    } catch (error) {
      if (error instanceof SamlAuthenticationError) throw securityException(error.message, error.statusCode);
      throw error;
    }
  }
  if (resource === "saml" && parts.length === 3 && method === "POST" && name === "authenticate") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("SAML authenticate request must be an object");
    const allowedFields = new Set(["content", "ids", "realm"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown SAML authenticate field [${unknownField}]`);
    if (typeof body.content !== "string" || body.content.length === 0) throw badRequest("SAML authenticate request requires [content]");
    if (!Object.hasOwn(body, "ids")) throw badRequest("SAML authenticate request requires [ids]");
    const samlIds = (value: unknown, required: boolean): string[] => {
      const values = typeof value === "string" ? [value]
        : Array.isArray(value) && value.every((entry) => typeof entry === "string") ? value as string[]
          : undefined;
      if (!values || (required && values.length === 0) || values.some((entry) => entry.length === 0 || entry.length > 1024)) {
        throw badRequest(`SAML [ids] must be ${required ? "a non-empty" : "an"} array or string of request IDs`);
      }
      if (values.length > 1024) throw badRequest("SAML [ids] cannot contain more than 1024 request IDs");
      return [...new Set(values)];
    };
    const ids = samlIds(body.ids, false);
    if (body.realm !== undefined && body.realm !== null && typeof body.realm !== "string") {
      throw badRequest("SAML [realm] must be a string or null");
    }
    let realms: SamlRealmDefinition[];
    try {
      realms = body.realm === undefined || body.realm === null
        ? context.samlRealms
        : selectSamlRealms(context.samlRealms, { realm: body.realm });
    } catch (error) {
      throw securityException(error instanceof Error ? error.message : "SAML realm could not be selected");
    }
    if (realms.length === 0) throw securityException("no SAML realms are configured");
    let lastError: unknown;
    for (const realm of realms) {
      try {
        const user = await authenticateSamlResponse(realm, context.configPath, body.content, ids);
        const mappedPrincipal = securityPrincipalForUser(context.engine, {
          username: user.username,
          roles: [],
          full_name: user.full_name,
          email: user.email,
          metadata: user.metadata,
          groups: user.groups,
          ...(user.dn === undefined ? {} : { dn: user.dn }),
        }, { name: realm.name, type: "saml" });
        const excludedRoles = new Set(realm.excludeRoles);
        const roles = excludedRoles.size === 0
          ? mappedPrincipal.roles
          : mappedPrincipal.roles.filter((role) => !excludedRoles.has(role));
        const tokenPrincipal = excludedRoles.size === 0 ? mappedPrincipal : {
          ...mappedPrincipal,
          roles,
          roleDefinitions: roles.flatMap((role) => {
            const definition = context.engine.getSecurityRole(role);
            return definition ? [definition] : [];
          }),
        };
        const token = await context.engine.createSecurityAccessToken(tokenPrincipal, true, undefined, user.samlSession);
        sendJson(response, 200, {
          username: tokenPrincipal.username,
          realm: realm.name,
          access_token: token.accessToken,
          ...(token.refreshToken === undefined ? {} : { refresh_token: token.refreshToken }),
          expires_in: token.expiresIn,
          authentication: securityAuthenticationResponse(tokenPrincipal, context.engine),
          ...(user.inResponseTo === undefined ? {} : { in_response_to: user.inResponseTo }),
        });
        return true;
      } catch (error) {
        lastError = error;
      }
    }
    if (lastError instanceof SamlAuthenticationError) throw securityException(lastError.message, lastError.statusCode);
    throw securityException(lastError instanceof Error ? lastError.message : "SAML response could not be authenticated");
  }
  if (resource === "saml" && parts.length === 3 && method === "POST" && name === "logout") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("SAML logout request must be an object");
    const unknownField = Object.keys(body).find((field) => field !== "token" && field !== "refresh_token");
    if (unknownField) throw badRequest(`unknown SAML logout field [${unknownField}]`);
    if (typeof body.token !== "string" || body.token.length === 0) throw badRequest("SAML logout request requires [token]");
    if (body.refresh_token !== undefined && typeof body.refresh_token !== "string") {
      throw badRequest("SAML logout [refresh_token] must be a string");
    }
    const token = context.engine.authenticateSecurityAccessToken(body.token);
    if (!token?.samlSession || token.authenticationRealm?.type !== "saml"
      || token.authenticationRealm.name !== token.samlSession.realmName) {
      throw securityException("SAML logout requires an active SAML access token");
    }
    if (typeof body.refresh_token === "string" && !context.engine.isSecurityRefreshTokenForAccessToken(body.token, body.refresh_token)) {
      throw securityException("SAML refresh token does not match the access token");
    }
    const realm = context.samlRealms.find((candidate) => candidate.name === token.samlSession!.realmName);
    let redirect: string | undefined;
    if (realm) {
      try {
        redirect = await buildSamlLogoutRedirect(realm, context.configPath, token.samlSession);
      } catch (error) {
        if (error instanceof SamlAuthenticationError) throw securityException(error.message, error.statusCode);
        throw error;
      }
    }
    await context.engine.invalidateSecurityAccessTokens({ accessToken: body.token });
    sendJson(response, 200, { redirect: redirect ?? null });
    return true;
  }
  if (resource === "saml" && parts.length === 3 && method === "POST" && name === "invalidate") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("SAML invalidate request must be an object");
    const allowedFields = new Set(["query_string", "acs", "realm"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown SAML invalidate field [${unknownField}]`);
    if (typeof body.query_string !== "string" || body.query_string.length === 0) throw badRequest("SAML invalidate request requires [query_string]");
    let realm: SamlRealmDefinition;
    try {
      realm = selectSamlRealms(context.samlRealms, { realm: body.realm, acs: body.acs })[0]!;
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
    }
    try {
      const result = await invalidateSamlSession(
        realm,
        context.configPath,
        body.query_string,
        (session) => context.engine.invalidateSecuritySamlSessionTokens(session),
      );
      sendJson(response, 200, { realm: realm.name, invalidated: result.invalidated, redirect: result.redirect });
      return true;
    } catch (error) {
      if (error instanceof SamlAuthenticationError) throw securityException(error.message, error.statusCode);
      throw error;
    }
  }
  if (resource === "saml" && parts.length === 3 && method === "POST" && name === "complete_logout") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("SAML complete logout request must be an object");
    const allowedFields = new Set(["realm", "ids", "content", "query_string"]);
    const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknownField) throw badRequest(`unknown SAML complete logout field [${unknownField}]`);
    if (typeof body.realm !== "string" || body.realm.length === 0) throw badRequest("SAML complete logout request requires [realm]");
    const hasContent = typeof body.content === "string";
    const hasQueryString = typeof body.query_string === "string";
    if (hasContent === hasQueryString || (hasContent && (body.content as string).length === 0)
      || (hasQueryString && (body.query_string as string).length === 0)) {
      throw badRequest("SAML complete logout request requires exactly one of [content] or [query_string]");
    }
    if (!Object.hasOwn(body, "ids")) throw badRequest("SAML complete logout request requires [ids]");
    const idValues = typeof body.ids === "string" ? [body.ids]
      : Array.isArray(body.ids) && body.ids.every((entry) => typeof entry === "string") ? body.ids as string[]
        : undefined;
    if (!idValues || idValues.length === 0 || idValues.some((id) => id.length === 0 || id.length > 1024) || idValues.length > 1024) {
      throw badRequest("SAML complete logout [ids] must contain one or more request IDs");
    }
    let realm: SamlRealmDefinition;
    try {
      realm = selectSamlRealms(context.samlRealms, { realm: body.realm })[0]!;
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
    }
    try {
      await completeSamlLogout(realm, context.configPath, {
        ids: [...new Set(idValues)],
        ...(hasContent ? { content: body.content as string } : { queryString: body.query_string as string }),
      });
      sendJson(response, 200, {});
      return true;
    } catch (error) {
      if (error instanceof SamlAuthenticationError) throw securityException(error.message, error.statusCode);
      throw error;
    }
  }
  if (resource === "saml" && parts.length === 4 && method === "GET" && name === "metadata") {
    let realm: SamlRealmDefinition;
    try {
      realm = selectSamlRealms(context.samlRealms, { realm: action })[0]!;
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
    }
    try {
      sendJson(response, 200, { metadata: await samlServiceProviderMetadata(realm, context.configPath) });
      return true;
    } catch (error) {
      if (error instanceof SamlAuthenticationError) throw securityException(error.message, error.statusCode);
      throw error;
    }
  }
  if (resource === "settings" && parts.length === 2) {
    if (method === "GET") {
      sendJson(response, 200, context.engine.getSecurityIndexSettings());
      return true;
    }
    if (method === "PUT") {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("security settings request body must be an object");
      sendJson(response, 200, await context.engine.updateSecurityIndexSettings(body));
      return true;
    }
  }
  if (resource === "service") {
    const namespace = parts[2];
    const service = parts[3];
    if ((parts.length === 2 || parts.length === 3 || parts.length === 4) && method === "GET") {
      const rawTypes = url.searchParams.getAll("type").flatMap((value) => value.split(",")).map((value) => value.trim()).filter(Boolean);
      const types = rawTypes.length === 0 ? (namespace === undefined ? ["built_in"] : ["built_in", "user_managed"]) : [...new Set(rawTypes)];
      if (types.some((type) => type !== "built_in" && type !== "user_managed")) {
        throw badRequest("service account [type] must contain [built_in] or [user_managed]");
      }
      const withProfileUid = queryBooleanParameter(url, "with_profile_uid", false);
      const accounts: Record<string, Record<string, unknown>> = {};
      if (types.includes("built_in")) {
        for (const [principalName, account] of Object.entries(BUILT_IN_SERVICE_ACCOUNTS)) {
          const [accountNamespace, accountService] = principalName.split("/");
          if ((namespace !== undefined && accountNamespace !== namespace) || (service !== undefined && accountService !== service)) continue;
          accounts[principalName] = { type: "built_in", role_descriptor: structuredClone(account.roleDescriptor) };
        }
      }
      if (types.includes("user_managed")) {
        for (const account of context.engine.getSecurityServiceAccounts()) {
          if ((namespace !== undefined && account.namespace !== namespace) || (service !== undefined && account.service !== service)) continue;
          const principalName = `${account.namespace}/${account.service}`;
          accounts[principalName] = {
            type: "user_managed",
            roles: account.roles,
            enabled: account.enabled,
            ...(account.description === undefined ? {} : { description: account.description }),
            created_by: account.createdBy,
            created_at: account.createdAt,
            updated_by: account.updatedBy,
            updated_at: account.updatedAt,
            ...(withProfileUid && context.engine.getSecurityUserProfileUid(account.createdBy)
              ? { created_by_profile_uid: context.engine.getSecurityUserProfileUid(account.createdBy) }
              : {}),
            ...(withProfileUid && context.engine.getSecurityUserProfileUid(account.updatedBy)
              ? { updated_by_profile_uid: context.engine.getSecurityUserProfileUid(account.updatedBy) }
              : {}),
          };
        }
      }
      sendJson(response, 200, Object.fromEntries(Object.entries(accounts).sort(([left], [right]) => left.localeCompare(right))));
      return true;
    }
    if (namespace && service && parts.length === 4 && method === "PUT") {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body || Object.keys(body).some((field) => !["roles", "enabled", "description"].includes(field))) {
        throw badRequest("user-managed service account accepts [roles], [enabled], and [description]");
      }
      if (!Array.isArray(body.roles) || !body.roles.every((role) => typeof role === "string")) {
        throw badRequest("user-managed service account requires [roles] as an array of strings");
      }
      if (body.enabled !== undefined && typeof body.enabled !== "boolean") throw badRequest("service account [enabled] must be a boolean");
      if (body.description !== undefined && typeof body.description !== "string") throw badRequest("service account [description] must be a string");
      sendJson(response, 200, await context.engine.putSecurityServiceAccount(namespace, service, {
        roles: body.roles as string[],
        ...(body.enabled === undefined ? {} : { enabled: body.enabled }),
        ...(body.description === undefined ? {} : { description: body.description }),
        actor: principal?.username ?? "_system",
      }));
      return true;
    }
    if (namespace && service && parts.length === 4 && method === "DELETE") {
      const force = queryBooleanParameter(url, "force", false);
      sendJson(response, 200, await context.engine.deleteSecurityServiceAccount(namespace, service, force));
      return true;
    }
    if (namespace && service && parts.length === 5 && parts[4] === "credential" && method === "GET") {
      const tokens = context.engine.getSecurityServiceAccountTokens(namespace, service);
      const nodes = context.cluster.nodes();
      sendJson(response, 200, {
        service_account: `${namespace}/${service}`,
        count: tokens.length,
        tokens: Object.fromEntries(tokens.map((token) => [token.name, {}])),
        nodes_credentials: {
          _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
          file_tokens: {},
        },
      });
      return true;
    }
    if (namespace && service && parts[4] === "credential" && parts[5] === "token") {
      if (parts.length === 6 && method === "POST") {
        const token = await context.engine.createSecurityServiceAccountToken(namespace, service, undefined, principal?.username ?? "_system");
        sendJson(response, 200, { created: true, token });
        return true;
      }
      if (parts.length === 7 && (method === "POST" || method === "PUT")) {
        const token = await context.engine.createSecurityServiceAccountToken(namespace, service, parts[6], principal?.username ?? "_system");
        sendJson(response, 200, { created: true, token });
        return true;
      }
      if (parts.length === 7 && method === "DELETE") {
        sendJson(response, 200, await context.engine.deleteSecurityServiceAccountToken(namespace, service, parts[6]!));
        return true;
      }
      if (parts.length === 8 && parts[7] === "_clear_cache" && method === "POST") {
        const names = parts[6]!.split(",");
        if (names.length === 0 || names.some((tokenName) => !tokenName || (tokenName.includes("*") && tokenName !== "*"))) {
          throw badRequest("service account token cache clearing accepts comma-separated token names or [*]");
        }
        const nodes = context.cluster.nodes();
        sendJson(response, 200, {
          _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
          cluster_name: context.engine.clusterName,
          nodes: Object.fromEntries(nodes.map((node) => [node.id, { name: node.name }])),
        });
        return true;
      }
    }
  }
  if (resource === "cross_cluster" && name === "api_key") {
    if (parts.length === 3 && method === "POST") {
      if (!principal) throw securityException("authentication is required to create a cross-cluster API key");
      if (principal.authenticationType === "api_key") {
        throw securityException("API key credentials cannot create cross-cluster API keys", 403);
      }
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body || Object.keys(body).some((field) => !["name", "access", "expiration", "metadata", "certificate_identity"].includes(field))) {
        throw badRequest("cross-cluster API key creation supports [name], [access], [expiration], [metadata], and [certificate_identity]");
      }
      if (typeof body.name !== "string") throw badRequest("cross-cluster API key creation requires [name]");
      if (body.access === undefined) throw badRequest("cross-cluster API key creation requires [access]");
      const expirationDuration = body.expiration === undefined || body.expiration === null
        ? undefined
        : eqlDurationMilliseconds(body.expiration, 0);
      const expiresAt = expirationDuration === undefined || expirationDuration <= 0 ? undefined : Date.now() + expirationDuration;
      const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
      if (body.metadata !== undefined && !metadata) throw badRequest("cross-cluster API key [metadata] must be an object");
      if (body.certificate_identity !== undefined && typeof body.certificate_identity !== "string") {
        throw badRequest("cross-cluster API key [certificate_identity] must be a string");
      }
      const owner = apiKeyOwnerOptions(principal);
      if (owner.ownerType === "realm") throw badRequest("cross-cluster API keys require a native or service account owner");
      const created = await context.engine.createSecurityCrossClusterApiKey(principal.username, {
        name: body.name,
        access: body.access,
        ownerType: owner.ownerType,
        ...(expiresAt === undefined ? {} : { expiresAt }),
        ...(metadata === undefined ? {} : { metadata }),
        ...(body.certificate_identity === undefined ? {} : { certificateIdentity: body.certificate_identity as string }),
      });
      sendJson(response, 200, {
        id: created.apiKey.id,
        name: created.apiKey.name,
        api_key: created.secret,
        encoded: created.encoded,
        ...(created.apiKey.expiresAt === undefined ? {} : { expiration: created.apiKey.expiresAt }),
      });
      return true;
    }
    if (parts.length === 4 && method === "PUT") {
      if (!principal) throw securityException("authentication is required to update a cross-cluster API key");
      if (principal.authenticationType === "api_key") {
        throw securityException("API key credentials cannot update cross-cluster API keys", 403);
      }
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body || Object.keys(body).some((field) => !["access", "expiration", "metadata", "certificate_identity"].includes(field))) {
        throw badRequest("cross-cluster API key update supports [access], [expiration], [metadata], and [certificate_identity]");
      }
      if (body.access === undefined) throw badRequest("cross-cluster API key update requires [access]");
      const expirationDuration = body.expiration === undefined || body.expiration === null
        ? undefined
        : eqlDurationMilliseconds(body.expiration, 0);
      const expiresAt = body.expiration === undefined ? undefined
        : body.expiration === null || expirationDuration! <= 0 ? null
          : Date.now() + expirationDuration!;
      const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
      if (body.metadata !== undefined && !metadata) throw badRequest("cross-cluster API key [metadata] must be an object");
      if (body.certificate_identity !== undefined && body.certificate_identity !== null && typeof body.certificate_identity !== "string") {
        throw badRequest("cross-cluster API key [certificate_identity] must be a string or null");
      }
      sendJson(response, 200, await context.engine.updateSecurityCrossClusterApiKey(action!, principal.username, {
        access: body.access,
        ownerType: principal.authenticationType === "service_account" ? "service_account" : "native",
        ...(metadata === undefined ? {} : { metadata }),
        ...(expiresAt === undefined ? {} : { expiresAt }),
        ...(body.certificate_identity === undefined ? {} : { certificateIdentity: body.certificate_identity as string | null }),
      }));
      return true;
    }
  }
  if (resource === "api_key" && name === "clone" && parts.length === 3 && (method === "POST" || method === "PUT")) {
    if (!principal) throw securityException("authentication is required to clone an API key");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((field) => !["api_key", "name", "expiration", "metadata"].includes(field))) {
      throw badRequest("API key clone accepts [api_key], [name], [expiration], and [metadata]");
    }
    if (typeof body.api_key !== "string" || body.api_key.length === 0) {
      throw badRequest("API key clone requires [api_key] credentials");
    }
    let sourceCredentials: { id: string; secret: string } | undefined;
    if (principal.apiKey && context.engine.authenticateSecurityApiKey(principal.apiKey.id, body.api_key)) {
      sourceCredentials = { id: principal.apiKey.id, secret: body.api_key };
    } else {
      const decoded = Buffer.from(body.api_key, "base64").toString("utf8");
      const candidate = decoded.includes(":") ? decoded : body.api_key;
      const separator = candidate.indexOf(":");
      if (separator > 0 && separator < candidate.length - 1) {
        sourceCredentials = { id: candidate.slice(0, separator), secret: candidate.slice(separator + 1) };
      }
    }
    if (!sourceCredentials) throw securityException("API key clone credentials are invalid");
    const source = context.engine.authenticateSecurityApiKey(sourceCredentials.id, sourceCredentials.secret);
    if (!source) throw securityException("API key clone credentials are invalid");
    if (body.name !== undefined && typeof body.name !== "string") throw badRequest("cloned API key [name] must be a string");
    const metadata = body.metadata === undefined ? {} : asObject(body.metadata);
    if (!metadata) throw badRequest("cloned API key [metadata] must be an object");
    const expirationDuration = body.expiration === undefined || body.expiration === null
      ? undefined
      : eqlDurationMilliseconds(body.expiration, 0);
    const expiration = expirationDuration === undefined || expirationDuration <= 0
      ? undefined
      : Date.now() + expirationDuration;
    const created = await context.engine.createSecurityApiKey(source.username, {
      name: typeof body.name === "string" ? body.name : source.name,
      ownerType: source.realmType === "_service_account" ? "service_account"
        : source.realmType && source.realmType !== "native" ? "realm" : "native",
      ...(source.realmType && source.realmType !== "native" && source.realmType !== "_service_account"
        ? { ownerRealm: { name: source.realm ?? source.realmType, type: source.realmType } } : {}),
      ...(source.roleDescriptors === undefined ? {} : { roleDescriptors: source.roleDescriptors }),
      ...(expiration === undefined ? {} : { expiresAt: expiration }),
      metadata,
      limitedBy: source.limitedBy,
    });
    sendJson(response, 200, {
      id: created.apiKey.id,
      name: created.apiKey.name,
      api_key: created.secret,
      encoded: created.encoded,
      ...(created.apiKey.expiresAt === undefined ? {} : { expiration: created.apiKey.expiresAt }),
    });
    return true;
  }
  if (resource === "api_key" && name === "grant" && parts.length === 3 && method === "POST") {
    if (!principal) throw securityException("authentication is required to grant an API key");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((field) => ![
      "api_key", "grant_type", "access_token", "client_authentication", "service_account_token", "username", "password", "run_as",
    ].includes(field))) throw badRequest("API key grant request contains unsupported fields");
    const definition = asObject(body.api_key);
    if (!definition) throw badRequest("API key grant request requires an [api_key] object");
    const unknownKeyField = Object.keys(definition).find((field) => !["name", "expiration", "role_descriptors", "metadata"].includes(field));
    if (unknownKeyField) throw badRequest(`unknown granted API key field [${unknownKeyField}]`);
    if (typeof definition.name !== "string") throw badRequest("granted API key requires a [name]");
    if (typeof body.grant_type !== "string") throw badRequest("API key grant requires a [grant_type]");

    let credentialPrincipal: SecurityGrantPrincipal;
    if (body.grant_type === "password") {
      if (typeof body.username !== "string" || typeof body.password !== "string") {
        throw badRequest("password API key grant requires [username] and [password]");
      }
      if (body.access_token !== undefined || body.service_account_token !== undefined || body.client_authentication !== undefined) {
        throw badRequest("password API key grant accepts only [username] and [password] credentials");
      }
      const user = await context.engine.authenticateSecurityUser(body.username, body.password);
      if (!user) throw securityException(`unable to authenticate user [${body.username}]`);
      credentialPrincipal = securityPrincipalForUser(context.engine, user);
    } else if (body.grant_type === "access_token") {
      if (typeof body.access_token !== "string") throw badRequest("access_token API key grant requires [access_token]");
      if (body.username !== undefined || body.password !== undefined || body.service_account_token !== undefined) {
        throw badRequest("access_token API key grant does not accept username, password, or service account credentials");
      }
      if (body.client_authentication !== undefined) {
        throw badRequest("JWT client authentication is not available for native access tokens");
      }
      const token = context.engine.authenticateSecurityAccessToken(body.access_token);
      if (!token) throw securityException("unable to authenticate access token");
      if (token.apiKey !== undefined) throw badRequest("API key grant from an API-key-backed access token is not supported");
      credentialPrincipal = {
        username: token.username,
        roles: token.roles,
        ...(token.full_name === undefined ? {} : { full_name: token.full_name }),
        ...(token.email === undefined ? {} : { email: token.email }),
        metadata: token.metadata,
        roleDefinitions: token.roleDefinitions,
        ...(token.limitedBy === undefined ? {} : { limitedBy: token.limitedBy }),
        ...(token.authenticationRealm === undefined ? {} : { authenticationRealm: token.authenticationRealm }),
        ...(token.lookupRealm === undefined ? {} : { lookupRealm: token.lookupRealm }),
        token: { type: "access_token", managed_by: "elasticsearch" },
        authenticationType: "bearer",
      };
    } else if (body.grant_type === "_user_managed_service_account") {
      if (typeof body.service_account_token !== "string") {
        throw badRequest("user-managed service account API key grant requires [service_account_token]");
      }
      if (body.username !== undefined || body.password !== undefined || body.access_token !== undefined
        || body.client_authentication !== undefined || body.run_as !== undefined) {
        throw badRequest("user-managed service account grant accepts only [service_account_token] credentials");
      }
      const serviceAccount = context.engine.authenticateSecurityServiceAccountToken(body.service_account_token);
      if (!serviceAccount) throw securityException("unable to authenticate service account token");
      const [namespace, service] = serviceAccount.username.split("/");
      if (namespace === "elastic") throw badRequest("API key grant requires a user-managed service account token");
      credentialPrincipal = {
        username: serviceAccount.username,
        roles: serviceAccount.roles,
        metadata: serviceAccount.metadata,
        roleDefinitions: serviceAccount.roleDefinitions,
        serviceAccount: { namespace: namespace!, service: service!, tokenName: serviceAccount.tokenName },
        authenticationType: "service_account",
      };
    } else {
      throw badRequest(`unsupported API key grant type [${body.grant_type}]`);
    }

    let ownerPrincipal = credentialPrincipal;
    if (body.run_as !== undefined) {
      if (typeof body.run_as !== "string") throw badRequest("API key grant [run_as] must be a string");
      const permitsRunAs = (roles: SecurityRoleDefinition[]): boolean => roles.some((role) =>
        (role.run_as ?? []).some((pattern) => wildcardMatch(pattern, body.run_as as string)));
      if (!permitsRunAs(credentialPrincipal.roleDefinitions)
        || (credentialPrincipal.limitedBy !== undefined && !permitsRunAs(credentialPrincipal.limitedBy))) {
        throw securityException(`user [${credentialPrincipal.username}] cannot run as [${body.run_as}]`, 403);
      }
      const runAsUser = context.engine.getSecurityUser(body.run_as);
      if (!runAsUser?.enabled) throw notFound("user_not_found_exception", `user [${body.run_as}] not found`);
      ownerPrincipal = securityPrincipalForUser(context.engine, runAsUser);
    }

    const roleDescriptors = definition.role_descriptors === undefined ? undefined : asObject(definition.role_descriptors);
    if (definition.role_descriptors !== undefined && !roleDescriptors) {
      throw badRequest("granted API key [role_descriptors] must be an object");
    }
    const metadata = definition.metadata === undefined ? undefined : asObject(definition.metadata);
    if (definition.metadata !== undefined && !metadata) throw badRequest("granted API key [metadata] must be an object");
    const expirationDuration = definition.expiration === undefined || definition.expiration === null
      ? undefined
      : eqlDurationMilliseconds(definition.expiration, 0);
    const expiration = expirationDuration === undefined || expirationDuration <= 0
      ? undefined
      : Date.now() + expirationDuration;
    const created = await context.engine.createSecurityApiKey(ownerPrincipal.username, {
      name: definition.name,
      ...apiKeyOwnerOptions(ownerPrincipal),
      ...(roleDescriptors === undefined ? {} : { roleDescriptors }),
      ...(expiration === undefined ? {} : { expiresAt: expiration }),
      ...(metadata === undefined ? {} : { metadata }),
    });
    sendJson(response, 200, {
      id: created.apiKey.id,
      name: created.apiKey.name,
      api_key: created.secret,
      encoded: created.encoded,
      ...(created.apiKey.expiresAt === undefined ? {} : { expiration: created.apiKey.expiresAt }),
    });
    return true;
  }
  if (resource === "stats" && parts.length === 2 && method === "GET") {
    const nodes = context.cluster.nodes();
    sendJson(response, 200, {
      nodes: Object.fromEntries(nodes.map((node) => [node.id, {
        roles: {
          dls: {
            bit_set_cache: {
              count: 0,
              memory_in_bytes: 0,
              hits: 0,
              misses: 0,
              evictions: 0,
              hits_time_in_millis: 0,
              misses_time_in_millis: 0,
            },
          },
        },
      }])),
    });
    return true;
  }
  if (resource === "realm" && name && parts.length === 4 && action === "_clear_cache" && method === "POST") {
    const realms = name.split(",");
    if (realms.some((realm) => !realm || (realm.includes("*") && realm !== "*"))) {
      throw badRequest("realm cache clearing accepts comma-separated realm names or [*]");
    }
    const nodes = context.cluster.nodes();
    sendJson(response, 200, {
      _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
      cluster_name: context.engine.clusterName,
      nodes: Object.fromEntries(nodes.map((node) => [node.id, { name: node.name }])),
    });
    return true;
  }
  if (resource === "_query" && name && parts.length === 3
    && ["api_key", "role", "user"].includes(name) && (method === "GET" || method === "POST")) {
    return dispatchSecurityQueryRequest(context, request, response, method, url, name as "api_key" | "role" | "user", principal);
  }
  if (resource === "oauth2" && name === "token" && parts.length === 3 && method === "POST") {
    if (!principal || principal.authenticationType === "internal") {
      throw securityException("authentication is required to create an access token");
    }
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || typeof body.grant_type !== "string") throw badRequest("token request requires [grant_type]");
    const allowedFields = new Set(["grant_type", "username", "password", "refresh_token", "scope"]);
    const unknown = Object.keys(body).find((field) => !allowedFields.has(field));
    if (unknown) throw badRequest(`unknown token request field [${unknown}]`);
    if (body.scope !== undefined && typeof body.scope !== "string") throw badRequest("token [scope] must be a string");

    let token: Awaited<ReturnType<ElasticsearchEngine["createSecurityAccessToken"]>> | undefined;
    let tokenPrincipal: TokenIssuingPrincipal;
    if (body.grant_type === "password") {
      if (typeof body.username !== "string" || typeof body.password !== "string") {
        throw badRequest("password token grant requires [username] and [password]");
      }
      if (body.refresh_token !== undefined) throw badRequest("[refresh_token] is only valid with the refresh_token grant");
      const user = await context.engine.authenticateSecurityUser(body.username, body.password);
      if (!user) throw securityException(`unable to authenticate user [${body.username}]`);
      tokenPrincipal = securityPrincipalForUser(context.engine, user);
      token = await context.engine.createSecurityAccessToken(tokenPrincipal, true);
    } else if (body.grant_type === "client_credentials") {
      if (body.username !== undefined || body.password !== undefined || body.refresh_token !== undefined) {
        throw badRequest("client_credentials grant does not accept [username], [password], or [refresh_token]");
      }
      tokenPrincipal = principal as TokenIssuingPrincipal;
      token = await context.engine.createSecurityAccessToken(tokenPrincipal, false);
    } else if (body.grant_type === "refresh_token") {
      if (typeof body.refresh_token !== "string") throw badRequest("refresh_token grant requires [refresh_token]");
      if (body.username !== undefined || body.password !== undefined) {
        throw badRequest("refresh_token grant does not accept [username] or [password]");
      }
      token = await context.engine.refreshSecurityAccessToken(body.refresh_token);
      if (!token) throw securityException("refresh token is invalid or expired");
      const refreshedPrincipal = context.engine.authenticateSecurityAccessToken(token.accessToken);
      if (!refreshedPrincipal) throw securityException("refreshed access token is unavailable");
      tokenPrincipal = {
        username: refreshedPrincipal.username,
        roles: refreshedPrincipal.roles,
        ...(refreshedPrincipal.full_name === undefined ? {} : { full_name: refreshedPrincipal.full_name }),
        ...(refreshedPrincipal.email === undefined ? {} : { email: refreshedPrincipal.email }),
        metadata: refreshedPrincipal.metadata,
        roleDefinitions: refreshedPrincipal.roleDefinitions,
        ...(refreshedPrincipal.limitedBy === undefined ? {} : { limitedBy: refreshedPrincipal.limitedBy }),
        ...(refreshedPrincipal.authenticationRealm === undefined ? {} : { authenticationRealm: refreshedPrincipal.authenticationRealm }),
        ...(refreshedPrincipal.lookupRealm === undefined ? {} : { lookupRealm: refreshedPrincipal.lookupRealm }),
        token: { type: "access_token", managed_by: "elasticsearch" },
        authenticationType: "bearer",
      };
    } else {
      throw badRequest(`unsupported token grant type [${body.grant_type}]`);
    }
    sendJson(response, 200, {
      access_token: token.accessToken,
      type: "Bearer",
      expires_in: token.expiresIn,
      scope: "FULL",
      ...(token.refreshToken === undefined ? {} : { refresh_token: token.refreshToken }),
      authentication: securityAuthenticationResponse(tokenPrincipal, context.engine),
    });
    return true;
  }
  if (resource === "oauth2" && name === "token" && parts.length === 3 && method === "DELETE") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("token invalidation request must be an object");
    const unknown = Object.keys(body).find((field) => !["token", "refresh_token", "username", "realm_name"].includes(field));
    if (unknown) throw badRequest(`unknown token invalidation field [${unknown}]`);
    const hasToken = typeof body.token === "string";
    const hasRefreshToken = typeof body.refresh_token === "string";
    const hasUsername = typeof body.username === "string";
    const hasRealm = typeof body.realm_name === "string";
    if (body.token !== undefined && !hasToken) throw badRequest("token invalidation [token] must be a string");
    if (body.refresh_token !== undefined && !hasRefreshToken) throw badRequest("token invalidation [refresh_token] must be a string");
    if (body.username !== undefined && !hasUsername) throw badRequest("token invalidation [username] must be a string");
    if (body.realm_name !== undefined && !hasRealm) throw badRequest("token invalidation [realm_name] must be a string");
    if ((hasToken && (hasRefreshToken || hasUsername || hasRealm)) || (hasRefreshToken && (hasUsername || hasRealm))) {
      throw badRequest("token, refresh_token, and username/realm_name selectors cannot be combined");
    }
    if (!hasToken && !hasRefreshToken && !hasUsername && !hasRealm) {
      throw badRequest("token invalidation requires [token], [refresh_token], [username], or [realm_name]");
    }
    if (hasRealm && body.realm_name !== "native") {
      sendJson(response, 200, { error_count: 0, invalidated_tokens: 0, previously_invalidated_tokens: 0 });
      return true;
    }
    const result = await context.engine.invalidateSecurityAccessTokens({
      ...(hasToken ? { accessToken: body.token as string } : {}),
      ...(hasRefreshToken ? { refreshToken: body.refresh_token as string } : {}),
      ...(hasUsername ? { username: body.username as string } : {}),
    });
    sendJson(response, 200, {
      error_count: 0,
      invalidated_tokens: result.invalidatedTokens,
      previously_invalidated_tokens: result.previouslyInvalidatedTokens,
    });
    return true;
  }
  if (resource === "profile" && name === "_activate" && parts.length === 3 && method === "POST") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || typeof body.grant_type !== "string") throw badRequest("profile activation requires [grant_type]");
    const unknown = Object.keys(body).find((field) => !["grant_type", "username", "password", "access_token"].includes(field));
    if (unknown) throw badRequest(`unknown profile activation field [${unknown}]`);
    let user: { username: string; roles: string[]; enabled: boolean; full_name?: string | null; email?: string | null; metadata: Record<string, unknown> } | undefined;
    if (body.grant_type === "password") {
      if (typeof body.username !== "string" || typeof body.password !== "string") {
        throw badRequest("password profile activation requires [username] and [password]");
      }
      if (body.access_token !== undefined) throw badRequest("[access_token] is only valid with the access_token grant");
      user = await context.engine.authenticateSecurityUser(body.username, body.password);
      if (!user) throw securityException(`unable to authenticate user [${body.username}]`);
    } else if (body.grant_type === "access_token") {
      if (typeof body.access_token !== "string") throw badRequest("access_token profile activation requires [access_token]");
      if (body.username !== undefined || body.password !== undefined) {
        throw badRequest("access_token profile activation does not accept [username] or [password]");
      }
      const token = context.engine.authenticateSecurityAccessToken(body.access_token);
      if (!token) throw securityException("unable to authenticate access token");
      user = {
        username: token.username,
        roles: token.roles,
        enabled: true,
        ...(token.full_name === undefined ? {} : { full_name: token.full_name }),
        ...(token.email === undefined ? {} : { email: token.email }),
        metadata: token.metadata,
      };
    } else {
      throw badRequest(`unsupported profile activation grant type [${body.grant_type}]`);
    }
    const profile = await context.engine.activateSecurityUserProfile(user);
    sendJson(response, 200, securityProfileResponse(profile, "all", true));
    return true;
  }
  if (resource === "profile" && name === "_suggest" && parts.length === 3 && (method === "GET" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const unknown = Object.keys(body).find((field) => !["name", "hint", "size", "data"].includes(field));
    if (unknown) throw badRequest(`unknown profile suggestion field [${unknown}]`);
    if (body.data !== undefined && url.searchParams.has("data")) {
      throw badRequest("profile [data] cannot be provided in both the query parameters and request body");
    }
    const rawName = body.name ?? url.searchParams.get("name") ?? undefined;
    if (rawName !== undefined && typeof rawName !== "string") throw badRequest("profile [name] must be a string");
    const rawHint = body.hint ?? jsonSecurityQueryParameter(url, "hint");
    const hint = rawHint === undefined ? { uids: new Set<string>(), labels: {} } : parseSecurityProfileHint(rawHint);
    const projection = profileDataProjection(body.data ?? url.searchParams.get("data") ?? undefined);
    const size = integerSecurityQueryOption(body, url, "size", 10);
    if (size > 10_000) throw badRequest("profile suggestion [size] must not exceed [10000]");
    const startedAt = Date.now();
    const matching = context.engine.getSecurityUserProfiles().flatMap((profile) => {
      if (!profile.enabled) return [];
      const nameScore = profileSearchScore(profile, rawName as string | undefined);
      if (nameScore === undefined) return [];
      return [{ profile, score: nameScore + profileHintScore(profile, hint) }];
    }).sort((left, right) => right.score - left.score || left.profile.uid.localeCompare(right.profile.uid));
    sendJson(response, 200, {
      total: { value: matching.length, relation: "eq" },
      took: Date.now() - startedAt,
      profiles: matching.slice(0, size).map(({ profile }) => securityProfileResponse(profile, projection, false)),
    });
    return true;
  }
  if (resource === "profile" && name === "_has_privileges" && parts.length === 3 && (method === "GET" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("profile privilege request must be an object");
    const unknown = Object.keys(body).find((field) => field !== "uids" && field !== "privileges");
    if (unknown) throw badRequest(`unknown profile privilege request field [${unknown}]`);
    if (!Array.isArray(body.uids) || !body.uids.every((uid) => typeof uid === "string") || body.uids.length === 0) {
      throw badRequest("profile privilege request requires a non-empty [uids] array of strings");
    }
    const privileges = asObject(body.privileges);
    if (!privileges) throw badRequest("profile privilege request requires a [privileges] object");
    const hasPrivilegeUids = (body.uids as string[]).flatMap((uid) => {
      const profile = context.engine.getSecurityUserProfile(uid);
      if (!profile) return [];
      const evaluated = hasPrivilegesResponse(
        securityProfilePrincipal(context.engine, profile),
        privileges,
        context.engine.getSecurityApplicationPrivilegeDefinitions(),
      );
      return evaluated.has_all_requested === true ? [uid] : [];
    });
    sendJson(response, 200, { has_privilege_uids: [...new Set(hasPrivilegeUids)] });
    return true;
  }
  if (resource === "profile" && name && parts.length === 3 && method === "GET") {
    const projection = profileDataProjection(url.searchParams.get("data") ?? undefined);
    const profiles = name.split(",").flatMap((uid) => {
      const profile = context.engine.getSecurityUserProfile(uid);
      return profile ? [securityProfileResponse(profile, projection, true)] : [];
    });
    sendJson(response, 200, { profiles });
    return true;
  }
  if (resource === "profile" && name && parts.length === 4 && action === "_data" && (method === "POST" || method === "PUT")) {
    validateSecurityPrivilegeRefresh(url);
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("profile data update must be an object");
    const unknown = Object.keys(body).find((field) => field !== "labels" && field !== "data");
    if (unknown) throw badRequest(`unknown profile data field [${unknown}]`);
    const parseNamespaces = (field: "labels" | "data"): Record<string, unknown> | undefined => {
      const value = body[field];
      if (value === undefined) return undefined;
      const namespaces = asObject(value);
      if (!namespaces) throw badRequest(`profile [${field}] must be an object`);
      const invalid = Object.keys(namespaces).find((key) => key.startsWith("_") || key.includes("."));
      if (invalid !== undefined) throw badRequest(`profile [${field}] namespace [${invalid}] cannot start with an underscore or contain a period`);
      return namespaces;
    };
    const labels = parseNamespaces("labels");
    const data = parseNamespaces("data");
    const rawSeqNo = url.searchParams.get("if_seq_no");
    const rawPrimaryTerm = url.searchParams.get("if_primary_term");
    const parseVersion = (raw: string | null, field: string, minimum: number): number | undefined => {
      if (raw === null) return undefined;
      const value = Number(raw);
      if (!Number.isSafeInteger(value) || value < minimum) throw badRequest(`profile [${field}] must be an integer greater than or equal to [${minimum}]`);
      return value;
    };
    const seqNo = parseVersion(rawSeqNo, "if_seq_no", 0);
    const primaryTerm = parseVersion(rawPrimaryTerm, "if_primary_term", 1);
    if ((seqNo === undefined) !== (primaryTerm === undefined)) {
      throw badRequest("profile [if_seq_no] and [if_primary_term] must be specified together");
    }
    await context.engine.updateSecurityUserProfileData(name, {
      ...(labels === undefined ? {} : { labels }),
      ...(data === undefined ? {} : { data }),
    }, seqNo === undefined ? undefined : { seqNo, primaryTerm: primaryTerm! });
    sendJson(response, 200, { acknowledged: true });
    return true;
  }
  if (resource === "profile" && name && parts.length === 4 && (action === "_disable" || action === "_enable")
    && (method === "POST" || method === "PUT")) {
    validateSecurityPrivilegeRefresh(url);
    const acknowledged = await context.engine.setSecurityUserProfileEnabled(name, action === "_enable");
    sendJson(response, 200, { acknowledged });
    return true;
  }
  if (resource === "user" && name === "_privileges" && parts.length === 3 && method === "GET") {
    if (!principal) throw securityException("authentication is required to read user privileges");
    sendJson(response, 200, userPrivilegeResponse(principal));
    return true;
  }
  if (resource === "user" && (method === "GET" || method === "POST")
    && ((name === "_has_privileges" && parts.length === 3) || (name && action === "_has_privileges" && parts.length === 4))) {
    if (!principal) throw securityException("authentication is required to check user privileges");
    const requestedUser = name === "_has_privileges" ? principal.username : name;
    if (requestedUser !== principal.username) throw securityException("users can only check their own privileges", 403);
    const body = await readJson(request, context.maxRequestBytes);
    sendJson(response, 200, hasPrivilegesResponse(principal, body, context.engine.getSecurityApplicationPrivilegeDefinitions()));
    return true;
  }
  if (resource === "_authenticate" && parts.length === 2 && method === "GET") {
    if (!principal) throw securityException("authentication is disabled or no principal is available");
    sendJson(response, 200, securityAuthenticationResponse(principal, context.engine));
    return true;
  }

  if (resource === "privilege") {
    if (name === "_builtin" && parts.length === 3 && method === "GET") {
      sendJson(response, 200, {
        cluster: BUILTIN_CLUSTER_PRIVILEGES,
        index: BUILTIN_INDEX_PRIVILEGES,
        remote_cluster: BUILTIN_REMOTE_CLUSTER_PRIVILEGES,
      });
      return true;
    }
    if (name && parts.length === 4 && action === "_clear_cache" && method === "POST") {
      const applications = name.split(",");
      if (name !== "*" && applications.some((application) => !isValidSecurityApplicationName(application) || application.includes("*"))) {
        throw badRequest("application cache clearing accepts application names or [*]");
      }
      const nodes = context.cluster.nodes();
      sendJson(response, 200, {
        _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
        cluster_name: context.engine.clusterName,
        nodes: Object.fromEntries(nodes.map((node) => [node.id, { name: node.name }])),
      });
      return true;
    }
    if (parts.length === 2 && method === "GET") {
      const privileges: Record<string, Record<string, Record<string, unknown>>> = {};
      for (const definition of context.engine.getSecurityApplicationPrivilegeDefinitions()) {
        const application = privileges[definition.application] ?? (privileges[definition.application] = {});
        application[definition.name] = {
          application: definition.application,
          name: definition.name,
          actions: definition.actions,
          ...(definition.metadata === undefined ? {} : { metadata: definition.metadata }),
        };
      }
      sendJson(response, 200, privileges);
      return true;
    }
    if (parts.length === 2 && (method === "POST" || method === "PUT")) {
      validateSecurityPrivilegeRefresh(url);
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body || Object.keys(body).length === 0) throw badRequest("application privilege request must contain at least one application");
      const definitions: SecurityApplicationPrivilegeDefinition[] = [];
      for (const [application, rawPrivileges] of Object.entries(body)) {
        if (!isValidSecurityApplicationName(application)) throw badRequest(`invalid application name [${application}]`);
        const applicationPrivileges = asObject(rawPrivileges);
        if (!applicationPrivileges || Object.keys(applicationPrivileges).length === 0) {
          throw badRequest(`application [${application}] must contain at least one privilege`);
        }
        for (const [privilegeName, rawDefinition] of Object.entries(applicationPrivileges)) {
          if (!isValidSecurityApplicationPrivilegeName(privilegeName)) {
            throw badRequest(`invalid application privilege name [${privilegeName}]`);
          }
          const definition = asObject(rawDefinition);
          if (!definition) throw badRequest(`application privilege [${application}/${privilegeName}] must be an object`);
          const unknown = Object.keys(definition).find((field) => !["actions", "application", "name", "metadata"].includes(field));
          if (unknown) throw badRequest(`unknown application privilege field [${unknown}]`);
          const normalized = normalizeSecurityApplicationPrivilege(application, privilegeName, definition);
          if (!normalized) throw badRequest(`invalid application privilege definition [${application}/${privilegeName}]`);
          definitions.push(normalized);
        }
      }
      sendJson(response, 200, await context.engine.putSecurityApplicationPrivileges(definitions));
      return true;
    }
    if (name && parts.length === 3 && method === "GET") {
      if (!isValidSecurityApplicationName(name)) throw badRequest(`invalid application name [${name}]`);
      const privileges: Record<string, Record<string, Record<string, unknown>>> = { [name]: {} };
      for (const definition of context.engine.getSecurityApplicationPrivilegeDefinitions()) {
        if (definition.application !== name) continue;
        privileges[name]![definition.name] = {
          application: definition.application,
          name: definition.name,
          actions: definition.actions,
          ...(definition.metadata === undefined ? {} : { metadata: definition.metadata }),
        };
      }
      sendJson(response, 200, privileges);
      return true;
    }
    if (name && parts.length === 4 && (method === "GET" || method === "DELETE")) {
      if (!isValidSecurityApplicationName(name)) throw badRequest(`invalid application name [${name}]`);
      const names = action?.split(",") ?? [];
      if (names.length === 0 || names.some((privilegeName) => !isValidSecurityApplicationPrivilegeName(privilegeName))) {
        throw badRequest("application privilege name must contain valid privilege names");
      }
      if (method === "DELETE") {
        validateSecurityPrivilegeRefresh(url);
        sendJson(response, 200, await context.engine.deleteSecurityApplicationPrivileges(name, names));
        return true;
      }
      const definitions = context.engine.getSecurityApplicationPrivilegeDefinitions();
      const selected = definitions.filter((definition) => definition.application === name && names.includes(definition.name));
      const missing = names.filter((privilegeName) => !selected.some((definition) => definition.name === privilegeName));
      if (missing.length > 0) throw notFound("resource_not_found_exception", `application privilege [${name}/${missing.join(",")}] not found`);
      const privileges: Record<string, Record<string, Record<string, unknown>>> = { [name]: {} };
      for (const definition of selected) {
        privileges[name]![definition.name] = {
          application: definition.application,
          name: definition.name,
          actions: definition.actions,
          ...(definition.metadata === undefined ? {} : { metadata: definition.metadata }),
        };
      }
      sendJson(response, 200, privileges);
      return true;
    }
  }

  if (resource === "user" && parts.length === 2 && method === "GET") {
    const users = context.engine.getSecurityUsers();
    const withProfileUid = queryBooleanParameter(url, "with_profile_uid", false);
    sendJson(response, 200, Object.fromEntries(users.map((user) => [user.username, {
      ...user,
      authentication_realm: { name: "native", type: "native" },
      lookup_realm: null,
      ...(withProfileUid && context.engine.getSecurityUserProfileUid(user.username)
        ? { profile_uid: context.engine.getSecurityUserProfileUid(user.username) }
        : {}),
    }])));
    return true;
  }
  if (resource === "user" && name === "_password" && parts.length === 3 && (method === "POST" || method === "PUT")) {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    const username = typeof body?.username === "string" ? body.username : principal?.username;
    if (!body || !username || typeof body.password !== "string") {
      throw badRequest("user password request requires a password");
    }
    await context.engine.changeSecurityUserPassword(username, body.password);
    sendJson(response, 200, { acknowledged: true });
    return true;
  }
  if (resource === "user" && name && parts.length === 4 && action === "_password" && (method === "POST" || method === "PUT")) {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || typeof body.password !== "string") throw badRequest("user password request requires a password");
    await context.engine.changeSecurityUserPassword(name, body.password);
    sendJson(response, 200, { acknowledged: true });
    return true;
  }
  if (resource === "user" && name && parts.length === 4 && (action === "_disable" || action === "_enable") && (method === "POST" || method === "PUT")) {
    const user = context.engine.getSecurityUser(name);
    if (!user) throw notFound("user_not_found_exception", `user [${name}] not found`);
    await context.engine.putSecurityUser(name, { roles: user.roles, enabled: action === "_enable" });
    sendJson(response, 200, { enabled: action === "_enable", user: name });
    return true;
  }
  if (resource === "user" && name && parts.length === 3 && method === "GET") {
    const users = context.engine.getSecurityUsers();
    const withProfileUid = queryBooleanParameter(url, "with_profile_uid", false);
    const selectors = name.split(",");
    const matching = users.filter((user) => selectors.some((selector) => wildcardMatch(selector, user.username)));
    sendJson(response, 200, Object.fromEntries(matching.map((user) => [user.username, {
      ...user,
      authentication_realm: { name: "native", type: "native" },
      lookup_realm: null,
      ...(withProfileUid && context.engine.getSecurityUserProfileUid(user.username)
        ? { profile_uid: context.engine.getSecurityUserProfileUid(user.username) }
        : {}),
    }])));
    return true;
  }
  if (resource === "user" && name && parts.length === 3 && (method === "PUT" || method === "POST")) {
    if (name === "elastic") throw badRequest("the built-in [elastic] user can only be changed with the password API");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("user definition must be an object");
    const allowed = new Set(["password", "roles", "enabled", "full_name", "email", "metadata"]);
    const unknown = Object.keys(body).find((key) => !allowed.has(key));
    if (unknown) throw badRequest(`unknown user field [${unknown}]`);
    const result = await context.engine.putSecurityUser(name, {
      ...(typeof body.password === "string" ? { password: body.password } : body.password === undefined ? {} : { password: body.password as string }),
      ...(body.roles === undefined ? {} : { roles: body.roles as string[] }),
      ...(body.enabled === undefined ? {} : { enabled: body.enabled as boolean }),
      ...(body.full_name === undefined ? {} : { full_name: body.full_name as string | null }),
      ...(body.email === undefined ? {} : { email: body.email as string | null }),
      ...(body.metadata === undefined ? {} : { metadata: body.metadata as Record<string, unknown> }),
    });
    sendJson(response, 200, result);
    return true;
  }
  if (resource === "user" && name && parts.length === 3 && method === "DELETE") {
    sendJson(response, 200, { found: await context.engine.deleteSecurityUser(name) });
    return true;
  }

  if (resource === "role" && parts.length === 2 && method === "GET") {
    sendJson(response, 200, context.engine.getSecurityRoles());
    return true;
  }
  if (resource === "role" && parts.length === 2 && method === "POST") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((key) => key !== "roles")) {
      throw badRequest("bulk role request requires only a [roles] object");
    }
    const definitions = asObject(body.roles);
    if (!definitions) throw badRequest("bulk role request requires a [roles] object");
    const created: string[] = [];
    const updated: string[] = [];
    const noop: string[] = [];
    const errors: Record<string, { type: string; reason: string }> = {};
    for (const [roleName, definition] of Object.entries(definitions)) {
      try {
        if (roleName === "superuser") throw badRequest("the built-in [superuser] role cannot be changed");
        const normalized = normalizeSecurityRole(definition);
        if (!normalized) throw badRequest("role definition must include valid cluster and indices privileges");
        const previous = context.engine.getSecurityRole(roleName);
        if (previous && canonicalSecurityJson(previous) === canonicalSecurityJson(normalized)) {
          noop.push(roleName);
          continue;
        }
        await context.engine.putSecurityRole(roleName, definition);
        (previous ? updated : created).push(roleName);
      } catch (error) {
        errors[roleName] = error instanceof ApiError
          ? { type: error.type, reason: error.message }
          : { type: "exception", reason: error instanceof Error ? error.message : String(error) };
      }
    }
    sendJson(response, 200, {
      ...(created.length === 0 ? {} : { created }),
      ...(updated.length === 0 ? {} : { updated }),
      ...(noop.length === 0 ? {} : { noop }),
      ...(Object.keys(errors).length === 0 ? {} : { errors: { count: Object.keys(errors).length, details: errors } }),
    });
    return true;
  }
  if (resource === "role" && parts.length === 2 && method === "DELETE") {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((key) => key !== "names")) {
      throw badRequest("bulk role delete request requires only a [names] array");
    }
    if (!Array.isArray(body.names) || !body.names.every((roleName) => typeof roleName === "string")) {
      throw badRequest("bulk role delete request requires a [names] array of strings");
    }
    const deleted: string[] = [];
    const notFoundNames: string[] = [];
    const errors: Record<string, { type: string; reason: string }> = {};
    for (const roleName of body.names as string[]) {
      try {
        (await context.engine.deleteSecurityRole(roleName) ? deleted : notFoundNames).push(roleName);
      } catch (error) {
        errors[roleName] = error instanceof ApiError
          ? { type: error.type, reason: error.message }
          : { type: "exception", reason: error instanceof Error ? error.message : String(error) };
      }
    }
    sendJson(response, 200, {
      ...(deleted.length === 0 ? {} : { deleted }),
      ...(notFoundNames.length === 0 ? {} : { not_found: notFoundNames }),
      ...(Object.keys(errors).length === 0 ? {} : { errors: { count: Object.keys(errors).length, details: errors } }),
    });
    return true;
  }
  if (resource === "role" && name && parts.length === 4 && action === "_clear_cache" && method === "POST") {
    const roleNames = name.split(",");
    if (roleNames.some((roleName) => !roleName || (roleName.includes("*") && roleName !== "*"))) {
      throw badRequest("role cache clearing accepts comma-separated role names or [*]");
    }
    const nodes = context.cluster.nodes();
    sendJson(response, 200, {
      _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
      cluster_name: context.engine.clusterName,
      nodes: Object.fromEntries(nodes.map((node) => [node.id, { name: node.name }])),
    });
    return true;
  }
  if (resource === "role" && name && parts.length === 3 && method === "GET") {
    const selectors = name.split(",");
    const roles = context.engine.getSecurityRoles();
    const matching = Object.fromEntries(Object.entries(roles).filter(([roleName]) => selectors.some((selector) => wildcardMatch(selector, roleName))));
    sendJson(response, 200, matching);
    return true;
  }
  if (resource === "role" && name && parts.length === 3 && (method === "PUT" || method === "POST")) {
    const body = await readJson(request, context.maxRequestBytes);
    await context.engine.putSecurityRole(name, body);
    sendJson(response, 200, { created: true });
    return true;
  }
  if (resource === "role" && name && parts.length === 3 && method === "DELETE") {
    sendJson(response, 200, { found: await context.engine.deleteSecurityRole(name) });
    return true;
  }

  if (resource === "role_mapping" && parts.length === 2 && method === "GET") {
    sendJson(response, 200, context.engine.getSecurityRoleMappings());
    return true;
  }
  if (resource === "role_mapping" && name && parts.length === 3 && method === "GET") {
    const selectors = name.split(",");
    const mappings = context.engine.getSecurityRoleMappings();
    const matching = Object.fromEntries(Object.entries(mappings)
      .filter(([mappingName]) => selectors.some((selector) => wildcardMatch(selector, mappingName))));
    sendJson(response, 200, matching);
    return true;
  }
  if (resource === "role_mapping" && name && parts.length === 3 && (method === "PUT" || method === "POST")) {
    const definition = await readJson(request, context.maxRequestBytes);
    sendJson(response, 200, await context.engine.putSecurityRoleMapping(name, definition));
    return true;
  }
  if (resource === "role_mapping" && name && parts.length === 3 && method === "DELETE") {
    sendJson(response, 200, await context.engine.deleteSecurityRoleMapping(name));
    return true;
  }

  if (resource === "api_key" && name === "_bulk_update" && parts.length === 3 && method === "POST") {
    if (!principal) throw securityException("authentication is required to update API keys");
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((field) => !["ids", "role_descriptors", "metadata", "expiration"].includes(field))) {
      throw badRequest("bulk API key update requires [ids] and supports role descriptors, metadata, and expiration");
    }
    const ids = typeof body.ids === "string" ? [body.ids]
      : Array.isArray(body.ids) && body.ids.every((id) => typeof id === "string") ? body.ids as string[] : undefined;
    if (!ids) throw badRequest("bulk API key update requires [ids] as a string or array of strings");
    const roleDescriptors = body.role_descriptors === undefined ? undefined : asObject(body.role_descriptors);
    if (body.role_descriptors !== undefined && !roleDescriptors) throw badRequest("API key [role_descriptors] must be an object");
    const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
    if (body.metadata !== undefined && !metadata) throw badRequest("API key [metadata] must be an object");
    const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
    const expiresAt = expirationDuration === undefined ? undefined
      : expirationDuration <= 0 ? null : Date.now() + expirationDuration;
    const update = {
      ...(roleDescriptors === undefined ? {} : { roleDescriptors }),
      ...(metadata === undefined ? {} : { metadata }),
      ...(expiresAt === undefined ? {} : { expiresAt }),
    };
    const updated: string[] = [];
    const noops: string[] = [];
    const errors: Record<string, { type: string; reason: string }> = {};
    for (const id of new Set(ids)) {
      try {
        const key = context.engine.getSecurityApiKeys().find((entry) => entry.id === id);
        if (!key || !ownsApiKey(principal, key)) throw notFound("api_key_not_found", `API key [${id}] does not exist or cannot be updated`);
        const result = await context.engine.updateSecurityApiKey(id, principal.username, update);
        (result.updated ? updated : noops).push(id);
      } catch (error) {
        errors[id] = error instanceof ApiError
          ? { type: error.type, reason: error.message }
          : { type: "exception", reason: error instanceof Error ? error.message : String(error) };
      }
    }
    sendJson(response, 200, {
      updated,
      noops,
      ...(Object.keys(errors).length === 0 ? {} : { errors: { count: Object.keys(errors).length, details: errors } }),
    });
    return true;
  }
  if (resource === "api_key" && name && parts.length === 4 && action === "_clear_cache" && method === "POST") {
    const ids = name.split(",");
    if (ids.some((id) => !id || (id.includes("*") && id !== "*"))) {
      throw badRequest("API key cache clearing accepts comma-separated IDs or [*]");
    }
    const nodes = context.cluster.nodes();
    sendJson(response, 200, {
      _nodes: { total: nodes.length, successful: nodes.length, failed: 0 },
      cluster_name: context.engine.clusterName,
      nodes: Object.fromEntries(nodes.map((node) => [node.id, { name: node.name }])),
    });
    return true;
  }
  if (resource === "api_key" && name && parts.length === 3 && method === "PUT" && name !== "clone") {
    if (!principal) throw securityException("authentication is required to update an API key");
    const key = context.engine.getSecurityApiKeys().find((entry) => entry.id === name);
    if (!key || !ownsApiKey(principal, key)) throw notFound("api_key_not_found", `API key [${name}] does not exist or cannot be updated`);
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || Object.keys(body).some((field) => !["role_descriptors", "metadata", "expiration"].includes(field))) {
      throw badRequest("API key update supports [role_descriptors], [metadata], and [expiration]");
    }
    const roleDescriptors = body.role_descriptors === undefined ? undefined : asObject(body.role_descriptors);
    if (body.role_descriptors !== undefined && !roleDescriptors) throw badRequest("API key [role_descriptors] must be an object");
    const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
    if (body.metadata !== undefined && !metadata) throw badRequest("API key [metadata] must be an object");
    const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
    const expiresAt = expirationDuration === undefined ? undefined
      : expirationDuration <= 0 ? null : Date.now() + expirationDuration;
    sendJson(response, 200, await context.engine.updateSecurityApiKey(name, principal.username, {
      ...(roleDescriptors === undefined ? {} : { roleDescriptors }),
      ...(metadata === undefined ? {} : { metadata }),
      ...(expiresAt === undefined ? {} : { expiresAt }),
    }));
    return true;
  }
  if (resource === "api_key" && parts.length === 2 && (method === "POST" || method === "PUT")) {
    if (!principal) throw securityException("authentication is required to create an API key");
    if (principal.authenticationType === "api_key") {
      throw securityException("API key credentials cannot create API keys", 403);
    }
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body || typeof body.name !== "string") throw badRequest("API key creation requires a name");
    const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
    const expiration = expirationDuration === undefined || expirationDuration <= 0 ? undefined : Date.now() + expirationDuration;
    const created = await context.engine.createSecurityApiKey(principal.username, {
      name: body.name,
      ...apiKeyOwnerOptions(principal),
      ...(body.role_descriptors === undefined ? {} : { roleDescriptors: body.role_descriptors as Record<string, unknown> }),
      ...(expiration === undefined ? {} : { expiresAt: expiration }),
      ...(body.metadata === undefined ? {} : { metadata: body.metadata as Record<string, unknown> }),
    });
    sendJson(response, 200, {
      id: created.apiKey.id,
      name: created.apiKey.name,
      api_key: created.secret,
      encoded: created.encoded,
      ...(created.apiKey.expiresAt === undefined ? {} : { expiration: created.apiKey.expiresAt }),
    });
    return true;
  }
  if (resource === "api_key" && parts.length === 2 && method === "GET") {
    const owner = url.searchParams.get("owner") === "true";
    const ids = (url.searchParams.get("id") ?? "").split(",").filter(Boolean);
    const names = (url.searchParams.get("name") ?? "").split(",").filter(Boolean);
    const username = url.searchParams.get("username");
    const types = url.searchParams.getAll("type").flatMap((value) => value.split(",")).filter(Boolean);
    const includeLimitedBy = url.searchParams.get("with_limited_by") === "true";
    const withProfileUid = queryBooleanParameter(url, "with_profile_uid", false);
    const apiKeys = context.engine.getSecurityApiKeys().filter((apiKey) => (!owner || ownsApiKey(principal, apiKey))
      && (!username || apiKey.username === username)
      && (types.length === 0 || types.includes(apiKey.type ?? "rest"))
      && (ids.length === 0 || ids.some((selector) => wildcardMatch(selector, apiKey.id)))
      && (names.length === 0 || names.some((selector) => wildcardMatch(selector, apiKey.name))))
      .map((apiKey) => ({
        id: apiKey.id,
        name: apiKey.name,
        username: apiKey.username,
        realm: apiKey.realm ?? "native",
        realm_type: apiKey.realmType ?? "native",
        type: apiKey.type ?? "rest",
        creation: apiKey.createdAt,
        ...(apiKey.expiresAt === undefined ? {} : { expiration: apiKey.expiresAt }),
        invalidated: apiKey.invalidatedAt !== undefined,
        ...(apiKey.invalidatedAt === undefined ? {} : { invalidation: apiKey.invalidatedAt }),
        metadata: apiKey.metadata,
        ...(apiKey.access === undefined ? {} : { access: apiKey.access }),
        ...(apiKey.certificateIdentity === undefined ? {} : { certificate_identity: apiKey.certificateIdentity }),
        ...(withProfileUid && context.engine.getSecurityUserProfileUid(apiKey.username)
          ? { profile_uid: context.engine.getSecurityUserProfileUid(apiKey.username) }
          : {}),
        ...(apiKey.roleDescriptors === undefined ? {} : { role_descriptors: apiKey.roleDescriptors }),
        ...(includeLimitedBy ? { limited_by: apiKey.limitedBy } : {}),
      }));
    sendJson(response, 200, { api_keys: apiKeys });
    return true;
  }
  if (resource === "api_key" && parts.length === 2 && method === "DELETE") {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const selectors = (value: unknown): string[] => Array.isArray(value)
      ? value.filter((item): item is string => typeof item === "string")
      : typeof value === "string" ? value.split(",").filter(Boolean) : [];
    const ids = selectors(body.ids);
    const names = selectors(body.name ?? body.names);
    const username = typeof body.username === "string" ? body.username : undefined;
    const owner = body.owner === true || body.owner === "true" || url.searchParams.get("owner") === "true";
    const selected = context.engine.getSecurityApiKeys().filter((apiKey) => (!owner || ownsApiKey(principal, apiKey))
      && (!username || apiKey.username === username)
      && (ids.length === 0 || ids.some((selector) => wildcardMatch(selector, apiKey.id)))
      && (names.length === 0 || names.some((selector) => wildcardMatch(selector, apiKey.name))));
    const invalidated = await context.engine.invalidateSecurityApiKeys(selected.filter((apiKey) => apiKey.invalidatedAt === undefined).map((apiKey) => apiKey.id));
    const previouslyInvalidated = selected.filter((apiKey) => apiKey.invalidatedAt !== undefined).map((apiKey) => apiKey.id);
    sendJson(response, 200, {
      invalidated_api_keys: invalidated,
      previously_invalidated_api_keys: previouslyInvalidated,
      error_count: 0,
    });
    return true;
  }
  return false;
}

function dataTransformSummary(transform: ReturnType<ElasticsearchEngine["getDataTransform"]>): Record<string, unknown> {
  return {
    id: transform.id,
    version: transform.version,
    create_time: transform.create_time,
    create_time_string: new Date(transform.create_time).toISOString(),
    ...transform.config,
  };
}

function dataTransformStats(transform: ReturnType<ElasticsearchEngine["getDataTransform"]>, context: RequestContext): Record<string, unknown> {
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
      attributes: {},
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

async function dispatchDataTransformRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] === "_cat" && parts[1] === "transforms" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
  if (parts[0] !== "_transform") return false;
  const [, second, third] = parts;

  if (second === "_preview" && (method === "POST" || method === "GET") && parts.length === 2) {
    const body = await readJson(request, context.maxRequestBytes);
    if (Object.keys(asObject(body) ?? {}).length === 0) {
      const transformId = url.searchParams.get("transform_id");
      if (!transformId) throw badRequest("transform preview requires a configuration body");
      const transform = context.engine.getDataTransform(transformId);
      sendJson(response, 200, context.engine.previewDataTransform(transform.config));
      return true;
    }
    sendJson(response, 200, context.engine.previewDataTransform(body));
    return true;
  }

  if (second === "_node_stats" && method === "GET" && parts.length === 2) {
    const transforms = context.engine.getDataTransforms();
    const scheduler = {
      registered_transform_count: transforms.filter((transform) => transform.state === "started" || transform.state === "indexing").length,
      ...(transforms.find((transform) => transform.state === "started" || transform.state === "indexing")
        ? { peek_transform: transforms.find((transform) => transform.state === "started" || transform.state === "indexing")!.id }
        : {}),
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

  if (second.startsWith("_") || second === "set_upgrade_mode") return false;
  if (third === "_preview" && (method === "GET" || method === "POST") && parts.length === 3) {
    const transform = context.engine.getDataTransform(second);
    sendJson(response, 200, context.engine.previewDataTransform(transform.config));
    return true;
  }
  if (third === "_stats" && method === "GET" && parts.length === 3) {
    const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
    const transforms = context.engine.getDataTransforms(second);
    if (transforms.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
    const from = Math.max(0, Number(url.searchParams.get("from") ?? 0) || 0);
    const size = Math.max(0, Math.min(10_000, Number(url.searchParams.get("size") ?? 100) || 0));
    const selected = transforms.slice(from, from + size);
    sendJson(response, 200, { count: transforms.length, transforms: selected.map((transform) => dataTransformStats(transform, context)) });
    return true;
  }
  if (third === "_start" && method === "POST" && parts.length === 3) {
    const transforms = context.engine.getDataTransforms(second);
    if (transforms.length === 0) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
    for (const transform of transforms) {
      await context.engine.startDataTransform(transform.id, url.searchParams.get("initial_delay") ?? undefined);
    }
    sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
    return true;
  }
  if (third === "_stop" && method === "POST" && parts.length === 3) {
    const transforms = context.engine.getDataTransforms(second);
    const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
    if (transforms.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
    for (const transform of transforms) await context.engine.stopDataTransform(transform.id);
    sendJson(response, 200, { acknowledged: true, node: context.cluster.localNode.id });
    return true;
  }
  if (third === "_reset" && method === "POST" && parts.length === 3) {
    const transforms = context.engine.getDataTransforms(second);
    if (transforms.length === 0) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
    const force = queryBooleanParameter(url, "force", false);
    for (const transform of transforms) await context.engine.resetDataTransform(transform.id, force);
    sendJson(response, 200, { acknowledged: true });
    return true;
  }
  if (third === "_schedule_now" && method === "POST" && parts.length === 3) {
    const transforms = context.engine.getDataTransforms(second);
    if (transforms.length === 0) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
    for (const transform of transforms) await context.engine.scheduleDataTransformNow(transform.id);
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
      if (transforms.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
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
      if (transforms.length === 0) throw notFound("resource_not_found_exception", `transform [${second}] not found`);
      const options = {
        force: queryBooleanParameter(url, "force", false),
        deleteDestination: queryBooleanParameter(url, "delete_dest_index", false),
      };
      for (const transform of transforms) await context.engine.deleteDataTransform(transform.id, options);
      sendJson(response, 200, { acknowledged: true });
      return true;
    }
  }
  return false;
}

function rollupJobResponse(job: ReturnType<ElasticsearchEngine["getRollupJob"]>, nodeId: string): Record<string, unknown> {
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

function mergeMigrationDefinition(base: Record<string, unknown>, overlay: Record<string, unknown>): Record<string, unknown> {
  const result = structuredClone(base);
  for (const [name, value] of Object.entries(overlay)) {
    const previous = asObject(result[name]);
    const next = asObject(value);
    result[name] = previous && next ? mergeMigrationDefinition(previous, next) : structuredClone(value);
  }
  return result;
}

function migrationReindexStatus(index: string, context: RequestContext): Record<string, unknown> {
  const stream = context.engine.getDataStreams(index)[0];
  if (!stream) throw badRequest("migration reindex supports data streams");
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

async function dispatchMigrationRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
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
    if (!sourceName) throw badRequest("create-from requires one source index or data stream");
    const source = context.engine.getIndex(sourceName);
    const settings = mergeMigrationDefinition(source.settings, settingsOverride);
    if (body.remove_index_blocks !== false) {
      for (const name of Object.keys(settings)) {
        if (name.startsWith("index.blocks.") || name.startsWith("blocks.")) delete settings[name];
      }
      const indexSettings = asObject(settings.index);
      if (indexSettings?.blocks !== undefined) delete indexSettings.blocks;
      if (indexSettings && Object.keys(indexSettings).length === 0) delete settings.index;
      const blocks = asObject(settings.blocks);
      if (blocks) delete settings.blocks;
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
    if (body.mode !== "upgrade") throw badRequest("migration reindex [mode] must be [upgrade]");
    if (typeof source?.index !== "string") throw badRequest("migration reindex requires [source.index]");
    const stream = context.engine.getDataStreams(source.index)[0];
    if (!stream) throw badRequest("migration reindex supports data streams");
    const status: Record<string, unknown> = {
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

function behavioralAnalyticsStreamName(collectionName: string): string {
  if (!/^[a-z0-9][a-z0-9._-]*$/.test(collectionName)
    || collectionName.length + BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length > 255) {
    throw badRequest(`invalid behavioral analytics collection name [${collectionName}]`);
  }
  return `${BEHAVIORAL_ANALYTICS_STREAM_PREFIX}${collectionName}`;
}

async function ensureBehavioralAnalyticsTemplate(context: RequestContext): Promise<void> {
  const current = context.engine.getIndexTemplates().find(({ name }) => name === BEHAVIORAL_ANALYTICS_TEMPLATE_NAME);
  const matches = current?.index_template.index_patterns.some((pattern) =>
    wildcardMatch(pattern, `${BEHAVIORAL_ANALYTICS_STREAM_PREFIX}collection`)) ?? false;
  if (current && current.index_template.data_stream !== undefined && matches) return;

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

async function dispatchBehavioralAnalyticsRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_application" || parts[1] !== "analytics") return false;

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
    if (patterns.length === 0 || patterns.some((pattern) =>
      pattern.length > 255 - BEHAVIORAL_ANALYTICS_STREAM_PREFIX.length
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
      } catch (error) {
        if (!context.engine.getDataStreams().some((stream) => stream.name === streamName)) throw error;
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
    if (!payload) throw badRequest("behavioral analytics event payload must be an object");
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
    const eventDocument: Record<string, unknown> = {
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

function rollupCapabilitiesResponse(jobs: ReturnType<ElasticsearchEngine["getRollupCapabilities"]>): Record<string, unknown> {
  const response: Record<string, { rollup_jobs: Array<Record<string, unknown>> }> = {};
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

function rollupIndexCapabilitiesResponse(jobs: ReturnType<ElasticsearchEngine["getRollupIndexCapabilities"]>): Record<string, unknown> {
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

function readAllRollupSearchDocuments(
  engine: ElasticsearchEngine,
  indices: string,
  query: unknown,
): Array<Record<string, unknown>> {
  let page = engine.search(indices, { query, size: 10_000, scroll: "1m", _source: true });
  const scrollId = page._scroll_id;
  const documents: Array<Record<string, unknown>> = [];
  try {
    while (true) {
      for (const hit of page.hits.hits) if (hit._source) documents.push(hit._source as Record<string, unknown>);
      if (!scrollId || page.hits.hits.length === 0) break;
      page = engine.scroll(scrollId, "1m");
    }
  } finally {
    if (scrollId) engine.clearScroll(scrollId);
  }
  return documents;
}

async function dispatchRollupRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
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
    for (const unsupported of ["highlight", "suggest", "post_filter", "profile", "explain"] as const) {
      if (Object.hasOwn(searchRequest, unsupported)) throw badRequest("rollup search does not support [" + unsupported + "]");
    }
    if (first === "_all" || first.split(",").includes("_all")) throw badRequest("rollup search requires an explicit index or index pattern");
    const targetIndices = context.engine.listIndices(first).map((index) => index.name);
    if (targetIndices.length === 0) throw notFound("index_not_found_exception", "no indices match [" + first + "]");
    const rollupJobs = context.engine.getRollupIndexCapabilities(first);
    const rollupIndices = [...new Set(rollupJobs.map((job) => job.config.rollup_index))]
      .filter((index) => targetIndices.includes(index));
    if (rollupIndices.length > 1) throw badRequest("rollup search can target at most one rollup index");
    const rawIndices = targetIndices.filter((index) => !rollupIndices.includes(index));
    const query = searchRequest.query ?? { match_all: {} };
    const documents = [
      ...(rollupIndices.length > 0 ? readAllRollupSearchDocuments(context.engine, rollupIndices.join(","), query) : []),
      ...(rawIndices.length > 0 ? readAllRollupSearchDocuments(context.engine, rawIndices.join(","), query) : []),
    ];
    const aggregations = searchRequest.aggs ?? searchRequest.aggregations;
    const responseBody: Record<string, unknown> = {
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

async function dispatchWatcherRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  principal: AuthenticatedPrincipal | undefined,
): Promise<boolean> {
  if (parts[0] !== "_watcher") return false;
  const [, resource, id, operation, actionId] = parts;

  if (resource === "settings" && parts.length === 2) {
    if (method === "GET") {
      sendJson(response, 200, context.engine.getWatcherSettings());
      return true;
    }
    if (method === "PUT") {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("Watcher settings must be an object");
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
    if (unknownMetric) throw badRequest(`unknown Watcher metric [${unknownMetric}]`);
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
      if (!sort) return [];
      return Object.entries(sort).map(([field, rawOrder]) => {
        const orderValue = asObject(rawOrder)?.order ?? rawOrder;
        return { field, direction: String(orderValue).toLowerCase() === "desc" ? -1 : 1 };
      });
    });
    if (sortDefinitions.length === 0) throw badRequest("[sort] must contain at least one sort field");
    const valueForSort = (watcher: WatcherRecord, field: string): unknown => field === "_id"
      ? watcher.id
      : field === "_seq_no" ? watcher.seq_no
        : field === "_primary_term" ? watcher.primary_term
          : nestedWatcherMetadataValue(watcher, field);
    matches.sort((left, right) => {
      for (const { field, direction } of sortDefinitions) {
        const a = valueForSort(left, field);
        const b = valueForSort(right, field);
        const order = typeof a === "number" && typeof b === "number" ? a - b : String(a ?? "").localeCompare(String(b ?? ""));
        if (order !== 0) return order * direction;
      }
      return left.id.localeCompare(right.id);
    });
    const fromValue = Number(body.from ?? 0);
    const sizeValue = Number(body.size ?? 10);
    if (!Number.isInteger(fromValue) || fromValue < 0) throw badRequest("[from] must be a non-negative integer");
    if (!Number.isInteger(sizeValue) || sizeValue < 0) throw badRequest("[size] must be a non-negative integer");
    let from = fromValue;
    if (Array.isArray(body.search_after)) {
      const cursor = body.search_after;
      const after = matches.findIndex((watcher) => {
        for (let index = 0; index < sortDefinitions.length; index += 1) {
          const order = sortDefinitions[index]!;
          const a = valueForSort(watcher, order.field);
          const b = cursor[index];
          const compared = typeof a === "number" && typeof b === "number" ? a - b : String(a ?? "").localeCompare(String(b ?? ""));
          if (compared !== 0) return compared * order.direction > 0;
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
    if (!definition) throw badRequest("inline watch execution requires [watch]");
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

async function dispatchHealthReportRequest(
  context: RequestContext,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_health_report" || method !== "GET" || parts.length > 2) return false;
  const available = new Set(["master_is_stable", "shards_availability", "disk", "ilm", "slm"]);
  const requested = (parts[1] ?? [...available].join(",")).split(",").map((name) => name.trim()).filter(Boolean);
  const unknown = requested.find((name) => !available.has(name));
  if (unknown) throw notFound("resource_not_found_exception", `health indicator [${unknown}] not found`);
  const verbose = queryBooleanParameter(url, "verbose", true);
  const size = Number(url.searchParams.get("size") ?? 1_000);
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest("[size] must be a non-negative integer");
  void verbose;
  void size;
  if (url.searchParams.has("timeout")) eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);

  const nodes = context.cluster.nodes();
  const master = context.cluster.masterNodeId ? context.cluster.nodeById(context.cluster.masterNodeId) : undefined;
  const assignments = context.engine.getShardAllocationAssignments();
  const countAssignments = (primary: boolean, state: string): number => assignments.filter((entry) => entry.primary === primary && entry.state === state).length;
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

async function dispatchLicenseRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_license") return false;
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
    sendJson(response, 200, await context.engine.startTrialLicense(
      queryBooleanParameter(url, "acknowledge", false),
      url.searchParams.get("type") ?? "trial",
    ));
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

async function dispatchXpackRequest(
  context: RequestContext,
  response: ServerResponse,
  method: string,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_xpack") return false;
  if (method !== "GET") return false;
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
  if (parts.length !== 2 || parts[1] !== "usage") return false;

  const feature = (name: string): { available: boolean; enabled: boolean } => {
    const supported = XPACK_IMPLEMENTED_FEATURES.has(name);
    return { available: supported, enabled: supported };
  };
  const watches = context.engine.getWatchers();
  const activeWatches = watches.filter((watch) => watch.status.state.active).length;
  const nodes = context.cluster.nodes();
  const dataStreams = context.engine.getDataStreams();
  const zeroTierStats = (tier: string): Record<string, number> => ({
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
  const available = (name: string): boolean => XPACK_IMPLEMENTED_FEATURES.has(name);
  const zeroBase = (name: string): { available: boolean; enabled: boolean } => ({ available: available(name), enabled: available(name) });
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

async function dispatchStreamsRequest(
  context: RequestContext,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_streams") return false;
  if (url.searchParams.has("master_timeout")) eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
  if (url.searchParams.has("timeout")) eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
  if (parts.length === 2 && parts[1] === "status" && method === "GET") {
    sendJson(response, 200, Object.fromEntries(STREAM_TYPES.map((name) => [name, {
      enabled: context.engine.getEffectiveClusterSetting(`streams.${name}.enabled`) === true,
    }])));
    return true;
  }
  if (parts.length !== 3 || !STREAM_TYPES.includes(parts[1] as typeof STREAM_TYPES[number]) || method !== "POST") return false;
  const name = parts[1]!;
  const setting = `streams.${name}.enabled`;
  const operation = parts[2];
  if (operation !== "_enable" && operation !== "_disable") return false;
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

async function dispatchFeatureRequest(
  context: RequestContext,
  response: ServerResponse,
  method: string,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_features") return false;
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

async function dispatchQueryRulesRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_query_rules") return false;
  const pageParameter = (name: string, defaultValue: number): number => {
    const raw = url.searchParams.get(name);
    if (raw === null) return defaultValue;
    const value = Number(raw);
    if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`query rulesets [${name}] must be a non-negative integer`);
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

async function dispatchGraphExploreRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (!parts[0] || parts[1] !== "_graph" || parts[2] !== "explore" || parts.length !== 3 || !["GET", "POST"].includes(method)) return false;
  const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
  const vertexDefinitions = Array.isArray(body.vertices) ? body.vertices.map(asObject) : [];
  if (vertexDefinitions.length === 0 || vertexDefinitions.some((definition) => typeof definition?.field !== "string")) {
    throw badRequest("graph exploration requires at least one vertex definition with a [field]");
  }
  if (body.controls !== undefined && !asObject(body.controls)) throw badRequest("[controls] must be an object");
  const controls = asObject(body.controls) ?? {};
  if (controls.use_significance !== undefined && typeof controls.use_significance !== "boolean") {
    throw badRequest("[controls.use_significance] must be a boolean");
  }
  const rawSampleSize = Number(controls.sample_size ?? 100);
  if (!Number.isSafeInteger(rawSampleSize) || rawSampleSize < 1) throw badRequest("[controls.sample_size] must be a positive integer");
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
  const checkTimeout = (): boolean => {
    if (Date.now() - startedAt >= timeout) timedOut = true;
    return timedOut;
  };
  const mappingsByIndex = new Map<string, Record<string, unknown>>();
  for (const [name, value] of Object.entries(context.engine.getMappings(index))) {
    const mapping = asObject(asObject(value)?.mappings);
    if (mapping) mappingsByIndex.set(name, mapping);
  }
  const settingsByIndex = new Map<string, Record<string, unknown>>();
  for (const [name, value] of Object.entries(context.engine.getSettings(index))) {
    const settings = asObject(asObject(value)?.settings);
    const indexSettings = asObject(settings?.index);
    if (indexSettings) settingsByIndex.set(name, indexSettings);
  }
  const fieldConfiguration = (indexName: string, field: string): { sourceField: string; mapping?: Record<string, unknown> } => {
    let mapping = mappingsByIndex.get(indexName);
    if (!mapping) return { sourceField: field };
    const sourceSegments: string[] = [];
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
  const documentKey = (doc: { _index: string; _id: string }): string => `${doc._index}\u0000${doc._id}`;
  const valuesAt = (source: DocumentSource, field: string, indexName: string): string[] => {
    const configuration = fieldConfiguration(indexName, field);
    let current: unknown[] = [source];
    for (const segment of configuration.sourceField.split(".").filter(Boolean)) {
      current = current.flatMap((value) => {
        if (Array.isArray(value)) return value;
        const object = asObject(value);
        return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
      });
    }
    const rawValues = current.flatMap((value) => Array.isArray(value) ? value : [value])
      .filter((value) => typeof value === "string" || typeof value === "number" || typeof value === "boolean");
    if (configuration.mapping?.type !== "text" && configuration.mapping?.type !== "match_only_text"
      && configuration.mapping?.type !== "search_as_you_type") return rawValues.map(String);
    const analyzer = String(configuration.mapping.analyzer ?? "standard");
    const settings = settingsByIndex.get(indexName) ?? {};
    return rawValues.flatMap((value) => analyzedTokens(String(value), analyzer, [], settings).map((token) => token.token));
  };
  const queryHits = (query: unknown, requestedSize = sampleSize, applyDiversity = true): Array<{ _index: string; _id: string; _source: DocumentSource }> => {
    if (checkTimeout()) return [];
    const searchSize = maxDocsPerValue !== undefined && applyDiversity
      ? Math.min(10_000, requestedSize * maxDocsPerValue)
      : requestedSize;
    const result = context.engine.search(index, {
      query: asObject(query) ?? { match_all: {} },
      size: searchSize,
      ...(routing === undefined ? {} : { routing }),
    });
    const hits = result.hits.hits.flatMap((hit) => hit._source === undefined ? [] : [{ _index: hit._index, _id: hit._id, _source: hit._source }]);
    if (checkTimeout()) return hits.slice(0, requestedSize);
    if (maxDocsPerValue === undefined || !applyDiversity || typeof diversity?.field !== "string") return hits.slice(0, requestedSize);
    const counts = new Map<string, number>();
    const selected: typeof hits = [];
    for (const hit of hits) {
      const keyValue = valuesAt(hit._source, diversity.field, hit._index)[0];
      const key = keyValue === undefined ? `missing:${documentKey(hit)}` : `${hit._index}\u0000${keyValue}`;
      const count = counts.get(key) ?? 0;
      if (count >= maxDocsPerValue) continue;
      counts.set(key, count + 1);
      selected.push(hit);
      if (selected.length >= requestedSize) break;
    }
    return selected;
  };
  const seedDocs = queryHits(body.query);
  const allDocs = useSignificance ? queryHits({ match_all: {} }, 10_000, false) : seedDocs;
  const vertexIndices = new Map<string, number>();
  const vertexDocs = new Map<number, Map<string, { _index: string; _id: string; _source: DocumentSource }>>();
  const vertices: Array<{ field: string; term: string; weight: number; depth: number }> = [];
  const connections = new Map<string, { source: number; target: number; weight: number; doc_count: number }>();
  const countsFor = (field: string, docs: Array<{ _index: string; _id: string; _source: DocumentSource }>): Map<string, { count: number; docs: Map<string, { _index: string; _id: string; _source: DocumentSource }> }> => {
    const counts = new Map<string, { count: number; docs: Map<string, { _index: string; _id: string; _source: DocumentSource }> }>();
    for (const doc of docs) {
      if (checkTimeout()) break;
      for (const term of new Set(valuesAt(doc._source, field, doc._index))) {
        const entry = counts.get(term) ?? { count: 0, docs: new Map() };
        entry.count += 1;
        entry.docs.set(documentKey(doc), doc);
        counts.set(term, entry);
      }
    }
    return counts;
  };
  const candidatesFor = (
    definition: Record<string, unknown>,
    docs: Array<{ _index: string; _id: string; _source: DocumentSource }>,
  ): Array<{ term: string; count: number; docs: Map<string, { _index: string; _id: string; _source: DocumentSource }>; boost: number }> => {
    const field = String(definition.field ?? "");
    const minCountValue = Number(definition.min_doc_count ?? 3);
    const sizeValue = Number(definition.size ?? 5);
    if (!Number.isSafeInteger(minCountValue) || minCountValue < 0) throw badRequest(`[${field}.min_doc_count] must be a non-negative integer`);
    if (!Number.isSafeInteger(sizeValue) || sizeValue < 0) throw badRequest(`[${field}.size] must be a non-negative integer`);
    const shardMinCount = Number(definition.shard_min_doc_count ?? 2);
    if (!Number.isSafeInteger(shardMinCount) || shardMinCount < 0) throw badRequest(`[${field}.shard_min_doc_count] must be a non-negative integer`);
    if (definition.exclude !== undefined && (!Array.isArray(definition.exclude) || definition.exclude.some((term) => typeof term !== "string"))) {
      throw badRequest(`[${field}.exclude] must be an array of strings`);
    }
    if (definition.include !== undefined && (!Array.isArray(definition.include) || definition.include.some((entry) => {
      const include = asObject(entry);
      return !include || typeof include.term !== "string" || include.boost !== undefined && !Number.isFinite(Number(include.boost));
    }))) throw badRequest(`[${field}.include] must contain terms with finite boosts`);
    const excluded = new Set(Array.isArray(definition.exclude) ? definition.exclude as string[] : []);
    const includes = Array.isArray(definition.include) ? definition.include.map(asObject).filter((entry): entry is Record<string, unknown> => entry !== undefined) : [];
    const counts = countsFor(field, docs);
    const candidates = includes.length > 0
      ? includes.flatMap((entry) => {
        const count = counts.get(String(entry.term));
        if (!count) return [];
        const boost = Number(entry.boost ?? 1);
        if (!Number.isFinite(boost)) throw badRequest(`[${field}.include.boost] must be a finite number`);
        return [{ term: String(entry.term), ...count, boost }];
      })
      : [...counts].map(([term, count]) => ({ term, ...count, boost: 1 }));
    return candidates
      .filter((entry) => entry.count >= minCountValue && !excluded.has(entry.term))
      .sort((left, right) => right.count - left.count || left.term.localeCompare(right.term))
      .slice(0, Math.min(10_000, sizeValue));
  };
  const addVertex = (field: string, term: string, weight: number, depth: number, docs: Map<string, { _index: string; _id: string; _source: DocumentSource }>): number => {
    const key = `${field}\u0000${term}`;
    let indexValue = vertexIndices.get(key);
    if (indexValue === undefined) {
      indexValue = vertices.length;
      vertexIndices.set(key, indexValue);
      vertices.push({ field, term, weight, depth });
      vertexDocs.set(indexValue, new Map(docs));
    } else {
      const current = vertices[indexValue]!;
      current.weight = Math.max(current.weight, weight);
      current.depth = Math.min(current.depth, depth);
      const currentDocs = vertexDocs.get(indexValue)!;
      for (const [docKey, doc] of docs) currentDocs.set(docKey, doc);
    }
    return indexValue;
  };
  const globalTermCounts = new Map<string, Map<string, number>>();
  const globalTermCount = (field: string, term: string): number => {
    let counts = globalTermCounts.get(field);
    if (!counts) {
      counts = new Map();
      for (const doc of allDocs) {
        if (checkTimeout()) break;
        for (const value of new Set(valuesAt(doc._source, field, doc._index))) counts.set(value, (counts.get(value) ?? 0) + 1);
      }
      globalTermCounts.set(field, counts);
    }
    return counts.get(term) ?? 0;
  };
  const vertexWeight = (field: string, term: string, count: number, scopeSize: number, boost = 1): number => {
    if (!useSignificance) return count * boost;
    const globalCount = globalTermCount(field, term);
    return count * boost * Math.log1p(((count + 1) * (allDocs.length + 1)) / ((globalCount + 1) * (scopeSize + 1)));
  };
  const addDefinitions = (
    definitions: Array<Record<string, unknown> | undefined>,
    docs: Array<{ _index: string; _id: string; _source: DocumentSource }>,
    depth: number,
  ): number[] => {
    const indices: number[] = [];
    for (const definition of definitions) {
      if (checkTimeout()) break;
      if (!definition || typeof definition.field !== "string") continue;
      const field = definition.field;
      for (const entry of candidatesFor(definition, docs)) {
        if (checkTimeout()) break;
        indices.push(addVertex(field, entry.term, vertexWeight(field, entry.term, entry.count, docs.length, entry.boost), depth, entry.docs));
      }
    }
    return [...new Set(indices)];
  };

  const rootVertices = addDefinitions(vertexDefinitions, seedDocs, 0);
  const processHop = (sourceIndices: number[], hopValue: unknown, depth: number): void => {
    const hop = asObject(hopValue);
    if (!hop || !Array.isArray(hop.vertices)) throw badRequest("each graph [connections] hop requires a [vertices] array");
    const nextIndices = new Set<number>();
    let allowedDocs: Set<string> | undefined;
    if (hop.query !== undefined) allowedDocs = new Set(queryHits(hop.query).map(documentKey));
    for (const sourceIndex of sourceIndices) {
      if (checkTimeout()) break;
      const source = vertices[sourceIndex];
      if (!source) continue;
      const sourceDocs = [...(vertexDocs.get(sourceIndex)?.values() ?? [])]
        .filter((doc) => allowedDocs === undefined || allowedDocs.has(documentKey(doc)));
      const targetDefinitions = hop.vertices.map(asObject);
      for (const definition of targetDefinitions) {
        if (checkTimeout()) break;
        if (!definition || typeof definition.field !== "string" || definition.field.length === 0) {
          throw badRequest("each graph hop vertex requires a [field]");
        }
        const targetField = definition.field;
        for (const entry of candidatesFor(definition, sourceDocs)) {
          if (checkTimeout()) break;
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
    if (!checkTimeout() && hop.connections && nextIndices.size > 0) processHop([...nextIndices], hop.connections, depth + 1);
  };
  if (body.connections !== undefined) processHop(rootVertices, body.connections, 1);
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

function nestedWatcherMetadataValue(watcher: WatcherRecord, field: string): unknown {
  const metadata = asObject(watcher.watch.metadata) ?? {};
  return field.split(".").reduce<unknown>((value, key) => asObject(value)?.[key], metadata);
}

function optionalQueryInteger(url: URL, name: string): number | undefined {
  const value = url.searchParams.get(name);
  if (value === null) return undefined;
  if (!/^-?\d+$/.test(value)) throw badRequest(`[${name}] must be an integer`);
  return Number(value);
}

function redactWatcherHistoryDocument(indexName: string, source: DocumentSource | undefined): DocumentSource | undefined {
  if (!source || !/^\.watcher-history(?:-|$)/.test(indexName)) return source;
  return redactWatcherSecrets(source) as DocumentSource;
}

function redactWatcherHistorySearch(result: SearchResult): SearchResult {
  for (const hit of result.hits.hits) {
    const source = redactWatcherHistoryDocument(hit._index, hit._source);
    if (source === undefined) delete hit._source;
    else hit._source = source;
  }
  return result;
}

function redactWatcherHistoryPayload(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(redactWatcherHistoryPayload);
  const object = asObject(value);
  if (!object) return value;
  const result = Object.fromEntries(Object.entries(object).map(([key, child]) => [key, redactWatcherHistoryPayload(child)]));
  if (typeof object._index === "string" && /^\.watcher-history(?:-|$)/.test(object._index)
    && asObject(object._source)) {
    result._source = redactWatcherHistoryDocument(object._index, object._source as DocumentSource);
  }
  return result;
}

function writeOptionsFromQuery(url: URL): WriteOptions {
  const versionType = url.searchParams.get("version_type") ?? undefined;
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
    ...(versionType === undefined ? {} : { versionType: versionType as NonNullable<WriteOptions["versionType"]> }),
    ...(pipeline === undefined ? {} : { pipeline }),
  };
}

function writeOptionsFromMetadata(metadata: Record<string, unknown>): WriteOptions {
  const integer = (field: string): number | undefined => {
    const value = metadata[field];
    if (value === undefined) return undefined;
    const parsed = typeof value === "number" ? value : typeof value === "string" && /^-?\d+$/.test(value) ? Number(value) : Number.NaN;
    if (!Number.isSafeInteger(parsed)) throw badRequest(`bulk [${field}] must be an integer`);
    return parsed;
  };
  const versionType = metadata.version_type;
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
    ...(versionType === undefined ? {} : { versionType: versionType as NonNullable<WriteOptions["versionType"]> }),
  };
}

function conditionalQueryParameters(options: WriteOptions): Record<string, string> {
  return {
    ...(options.ifSeqNo === undefined ? {} : { if_seq_no: String(options.ifSeqNo) }),
    ...(options.ifPrimaryTerm === undefined ? {} : { if_primary_term: String(options.ifPrimaryTerm) }),
    ...(options.version === undefined ? {} : { version: String(options.version) }),
    ...(options.versionType === undefined ? {} : { version_type: options.versionType }),
  };
}

function watchExecutionBoolean(bodyValue: unknown, url: URL, name: string, defaultValue: boolean): boolean {
  if (bodyValue === undefined) return queryBooleanParameter(url, name, defaultValue);
  if (typeof bodyValue !== "boolean") throw badRequest(`[${name}] must be a boolean`);
  return bodyValue;
}

function watcherExecutionOptions(
  context: RequestContext,
  principal: AuthenticatedPrincipal | undefined,
  body: Record<string, unknown>,
  url: URL,
  recordExecution: boolean,
): Parameters<typeof executeWatcher>[2] {
  const rawActionModes = body.action_modes === undefined ? undefined : asObject(body.action_modes);
  if (body.action_modes !== undefined && !rawActionModes) throw badRequest("[action_modes] must be an object");
  const allowedActionModes = new Set(["simulate", "force_simulate", "execute", "force_execute", "skip"]);
  for (const [actionId, mode] of Object.entries(rawActionModes ?? {})) {
    if (typeof mode !== "string" || !allowedActionModes.has(mode)) throw badRequest(`unsupported action mode for [${actionId}]`);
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

async function dispatchSlmRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_slm") return false;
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
    if (!result) throw new ApiError(409, "snapshot_in_progress_exception", `snapshot lifecycle policy [${policyId}] is already running`);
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

async function dispatchIlmRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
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
        if (!body || !Object.hasOwn(body, "policy")) throw badRequest("lifecycle policy request requires a [policy] object");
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

function mlByteSize(bytes: number): string {
  if (bytes < 1024) return `${bytes}b`;
  const units = ["kb", "mb", "gb", "tb"];
  let value = bytes;
  let unit = -1;
  do {
    value /= 1024;
    unit += 1;
  } while (value >= 1024 && unit < units.length - 1);
  return `${Number(value.toFixed(1))}${units[unit]}`;
}

function mlDuration(url: URL, name: string): void {
  const value = url.searchParams.get(name);
  if (value === null || value === "0" || value === "-1") return;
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

async function dispatchMachineLearningRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  const [, second, third, fourth] = parts;
  if (parts[0] !== "_ml") return false;

  if (second === "_delete_expired_data" && (parts.length === 2 || parts.length === 3) && method === "DELETE") {
    const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
    const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) : {};
    if (!body) throw badRequest("expired ML data cleanup request body must be an object");
    const option = (name: string): unknown => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
    const requestsPerSecond = option("requests_per_second");
    if (requestsPerSecond !== undefined && requestsPerSecond !== null) {
      const parsed = typeof requestsPerSecond === "number" ? requestsPerSecond
        : typeof requestsPerSecond === "string" && requestsPerSecond.trim() !== "" ? Number(requestsPerSecond) : Number.NaN;
      if (!Number.isFinite(parsed) || parsed < -1) throw badRequest("[requests_per_second] must be a finite number greater than or equal to [-1]");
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
    const selector = parts.length === 4 ? third! : "*";
    const nodes = context.cluster.nodes(selector).filter((node) => node.roles.includes("ml"));
    const memoryNodes = Object.fromEntries(nodes.map((node) => {
      const metrics = node.metrics;
      const totalBytes = Math.max(0, Math.floor(metrics?.memoryTotalBytes ?? 0));
      const heapMaxBytes = Math.max(0, Math.floor(metrics?.heapMaxBytes ?? 0));
      const mlLimitBytes = Math.floor(totalBytes * 0.3);
      return [node.id, {
        attributes: {},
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
  const getMlJobs = (selector?: string): ReturnType<ElasticsearchEngine["getMlAnomalyJobs"]> =>
    context.engine.getMlAnomalyJobs(selector ?? "_all");
  const getMlFeeds = (selector?: string): ReturnType<ElasticsearchEngine["getMlDatafeeds"]> =>
    context.engine.getMlDatafeeds(selector ?? "_all");
  const mlJobResponse = (job: ReturnType<ElasticsearchEngine["getMlAnomalyJob"]>): Record<string, unknown> => ({
    ...job.config,
    job_id: job.id,
    job_type: "anomaly_detector",
    job_version: ELASTICSEARCH_VERSION_INFO.number,
    create_time: job.create_time,
    state: job.state,
    is_open: job.state === "opened",
    ...(job.opened_time === undefined ? {} : { opened_time: job.opened_time }),
  });
  const mlDatafeedResponse = (datafeed: ReturnType<ElasticsearchEngine["getMlDatafeed"]>): Record<string, unknown> => ({
    ...datafeed.config,
    datafeed_id: datafeed.id,
    create_time: datafeed.create_time,
    state: datafeed.state,
    ...(datafeed.state === "started" ? { node: context.cluster.localNode.id } : {}),
    buckets_count: datafeed.buckets_count,
    search_count: datafeed.search_count,
  });
  const mlDatafeedStatsResponse = (datafeed: ReturnType<ElasticsearchEngine["getMlDatafeed"]>): Record<string, unknown> => {
    if (datafeed.state !== "started") return { datafeed_id: datafeed.id, state: datafeed.state };
    const totalSearchTime = datafeed.total_search_time_ms ?? 0;
    const searchCount = datafeed.search_count;
    const averageSearchTime = searchCount === 0 ? 0 : totalSearchTime / searchCount;
    const rawFrequency = datafeed.config.frequency;
    const frequencyMatch = typeof rawFrequency === "string" ? /^(\d+)(ms|s|m|h|d)$/.exec(rawFrequency) : undefined;
    const frequencyUnit = frequencyMatch
      ? { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[frequencyMatch[2] as "ms" | "s" | "m" | "h" | "d"]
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
        attributes: {},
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
  const mlJobStatsResponse = (job: ReturnType<ElasticsearchEngine["getMlAnomalyJob"]>): Record<string, unknown> => {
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
  const noMlMatch = (resource: string, selector: string): never => {
    throw notFound("resource_not_found_exception", `no ${resource} configurations match [${selector}]`);
  };

  const previewDatafeed = (
    config: Record<string, unknown>,
    jobConfig: Record<string, unknown> | undefined,
  ): Array<Record<string, unknown>> => {
    const rawIndices = config.indices;
    const indices = typeof rawIndices === "string" ? [rawIndices]
      : Array.isArray(rawIndices) ? rawIndices.filter((value): value is string => typeof value === "string")
        : [];
    if (indices.length === 0) throw badRequest("datafeed preview requires [indices]");
    const analysisConfig = asObject(jobConfig?.analysis_config) ?? {};
    const dataDescription = asObject(jobConfig?.data_description) ?? {};
    const timeField = typeof dataDescription.time_field === "string" ? dataDescription.time_field : "time";
    const timeFormat = typeof dataDescription.time_format === "string" ? dataDescription.time_format : "epoch";
    const previewTimestamp = (value: string | null): number | undefined => {
      if (value === null || value === "") return undefined;
      const numeric = Number(value);
      if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(value)) return numeric;
      const parsed = Date.parse(value);
      if (!Number.isFinite(parsed)) throw badRequest("datafeed preview time must be an epoch-millisecond or ISO 8601 value");
      return parsed;
    };
    const toInputTime = (timestamp: number): string | number => timeFormat === "epoch_ms"
      ? timestamp
      : timeFormat === "epoch" ? timestamp / 1_000 : new Date(timestamp).toISOString();
    const range: Record<string, unknown> = {};
    const start = previewTimestamp(url.searchParams.get("start"));
    const end = previewTimestamp(url.searchParams.get("end"));
    if (start !== undefined) range.gte = toInputTime(start);
    if (end !== undefined) range.lt = toInputTime(end);
    if (start !== undefined && end !== undefined && end <= start) {
      throw badRequest("datafeed preview [end] must be later than [start]");
    }
    const filters: unknown[] = [config.query ?? { match_all: {} }];
    if (Object.keys(range).length > 0) filters.push({ range: { [timeField]: range } });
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
      return sortMlAnomalyRecords(
        mlDatafeedAggregationRecords(aggregationDefinitions, result.aggregations, timeField, timeFormat, summaryCountField),
        timeField,
        timeFormat,
      ).slice(0, size);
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
    const pageNumber = (value: unknown, name: "from" | "size", fallback: number): number => {
      const parsed = value === undefined || value === null ? fallback : Number(value);
      if (!Number.isSafeInteger(parsed) || parsed < 0) throw badRequest(`calendar [${name}] must be a non-negative integer`);
      return parsed;
    };
    const queryTime = (value: string | null, name: "start" | "end"): number | undefined => {
      if (value === null || value.length === 0) return undefined;
      const numeric = Number(value);
      if (/^-?\d+(?:\.\d+)?$/.test(value) && Number.isFinite(numeric)) return numeric;
      const parsed = Date.parse(value);
      if (!Number.isFinite(parsed)) throw badRequest(`calendar event query [${name}] must be an epoch-millisecond or ISO 8601 value`);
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
      if (start !== undefined && end !== undefined && end <= start) throw badRequest("calendar event query [end] must be later than [start]");
      let events = context.engine.getMlCalendarEvents(selector).filter((event) =>
        (start === undefined || Number(event.start_time) > start)
        && (end === undefined || Number(event.start_time) < end));
      if (jobId) {
        const calendars = context.engine.getMlCalendars(selector);
        const matchingCalendars = new Set(calendars.filter((calendar) =>
          calendar.job_ids.some((entry) => entry === jobId || wildcardMatch(entry, jobId))).map((calendar) => calendar.calendar_id));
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
      await context.engine.deleteMlCalendarEvent(third, parts[4]!);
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
    const analyticsResponse = (job: ReturnType<ElasticsearchEngine["getMlDataFrameAnalyticsJob"]>): Record<string, unknown> => ({
      ...job.config,
      id: job.id,
      job_type: "analytics",
      create_time: job.create_time,
      state: job.state,
      progress: job.progress,
      ...(job.reason === undefined ? {} : { reason: job.reason }),
    });
    const analyticsStatsResponse = (job: ReturnType<ElasticsearchEngine["getMlDataFrameAnalyticsJob"]>): Record<string, unknown> => ({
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
    const readOptionalBody = async (): Promise<Record<string, unknown>> => {
      const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
      if (!hasBody) return {};
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("data frame analytics request body must be an object");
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
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("data frame analytics job", selector);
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
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("data frame analytics job", fourth);
      sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsResponse(job)) });
      return true;
    }
    if (third === "analytics" && parts.length === 4 && fourth && method === "PUT") {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("data frame analytics configuration must be an object");
      if (body.id !== undefined && body.id !== fourth) throw badRequest("data frame analytics body [id] must match the path ID");
      const job = await context.engine.putMlDataFrameAnalyticsJob(fourth, body);
      sendJson(response, 200, { acknowledged: true, id: job.id });
      return true;
    }
    if (third === "analytics" && parts.length === 4 && fourth && method === "DELETE") {
      const jobs = context.engine.getMlDataFrameAnalytics(fourth);
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("data frame analytics job", fourth);
      const force = queryBooleanParameter(url, "force", false);
      const deleteDestination = queryBooleanParameter(url, "delete_dest_index", false);
      for (const job of jobs) await context.engine.deleteMlDataFrameAnalyticsJob(job.id, { force, deleteDestination });
      sendJson(response, 200, { acknowledged: true });
      return true;
    }
    if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_stats" && method === "GET") {
      const jobs = context.engine.getMlDataFrameAnalytics(fourth);
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("data frame analytics job", fourth);
      sendJson(response, 200, { count: jobs.length, data_frame_analytics: jobs.map((job) => analyticsStatsResponse(job)) });
      return true;
    }
    if (third === "analytics" && parts.length === 5 && fourth && parts[4] === "_start" && method === "POST") {
      const body = await readOptionalBody();
      if (body.id !== undefined && body.id !== fourth) throw badRequest("data frame analytics body [id] must match the path ID");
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
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("data frame analytics job", fourth);
      for (const job of jobs) await context.engine.stopMlDataFrameAnalyticsJob(job.id);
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
      if (!config) throw badRequest("data frame analytics preview requires a [config] or job ID");
      const rawLimit = body.row_limit ?? url.searchParams.get("row_limit") ?? 100;
      const limit = Number(rawLimit);
      if (!Number.isSafeInteger(limit) || limit < 0) throw badRequest("data frame analytics [row_limit] must be a non-negative integer");
      sendJson(response, 200, context.engine.previewMlDataFrameAnalytics(config, limit));
      return true;
    }
    if (third === "analytics" && parts.length >= 4 && parts.length <= 5
      && (fourth === "_explain" || parts[4] === "_explain") && (method === "GET" || method === "POST")) {
      const jobId = fourth === "_explain" ? undefined : fourth;
      const body = await readOptionalBody();
      const config = asObject(body.config) ?? (jobId ? context.engine.getMlDataFrameAnalyticsJob(jobId).config : undefined);
      if (!config) throw badRequest("data frame analytics explain requires a [config] or job ID");
      sendJson(response, 200, context.engine.explainMlDataFrameAnalytics(config));
      return true;
    }
  }

  if (second === "filters") {
    const pagination = (): { from: number; size: number } => {
      const parse = (name: "from" | "size", fallback: number): number => {
        const raw = url.searchParams.get(name);
        const value = raw === null ? fallback : Number(raw);
        if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`ML filter [${name}] must be a non-negative integer`);
        return value;
      };
      return { from: parse("from", 0), size: parse("size", 100) };
    };
    const readFilters = (selector: string): void => {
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
    if (!config) throw badRequest("datafeed preview requires [datafeed_id] or [datafeed_config]");
    let jobConfig = asObject(body.job_config);
    const jobId = typeof config.job_id === "string" ? config.job_id : undefined;
    if (!jobConfig && jobId) {
      try {
        jobConfig = context.engine.getMlAnomalyJob(jobId).config;
      } catch {
        throw badRequest("datafeed preview requires a valid [job_config] or existing [job_id]");
      }
    }
    sendJson(response, 200, previewDatafeed(config, jobConfig));
    return true;
  }

  if (second === "trained_models") {
    const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
    const readOptionalBody = async (): Promise<Record<string, unknown>> => {
      const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
      if (!hasBody) return {};
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("trained model request body must be an object");
      return body;
    };
    const parsePageNumber = (name: "from" | "size", fallback: number): number => {
      const raw = url.searchParams.get(name);
      const value = raw === null ? fallback : Number(raw);
      if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`trained model [${name}] must be a non-negative integer`);
      return value;
    };
    const include = new Set((url.searchParams.get("include") ?? "").split(",").map((value) => value.trim()).filter(Boolean));
    const modelResponseOptions = {
      includeDefinition: include.has("definition"),
      decompressDefinition: queryBooleanParameter(url, "decompress_definition", true),
      includeDefinitionStatus: include.has("definition_status"),
      excludeGenerated: queryBooleanParameter(url, "exclude_generated", false),
    };
    const modelResponse = (model: ReturnType<ElasticsearchEngine["getMlTrainedModel"]>): Record<string, unknown> =>
      mlTrainedModelResponse(model, modelResponseOptions);
    const modelStats = (model: ReturnType<ElasticsearchEngine["getMlTrainedModel"]>): Record<string, unknown> => {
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
    const assignmentResponse = (model: ReturnType<ElasticsearchEngine["getMlTrainedModel"]>): Record<string, unknown> => {
      const deployment = model.deployment;
      if (!deployment) throw badRequest(`trained model [${model.model_id}] has no deployment`);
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
      if (models.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
      sendJson(response, 200, { count: models.length, trained_model_stats: models.map(modelStats) });
      return true;
    }
    if (parts.length === 2 && method === "GET" || parts.length === 3 && third && method === "GET") {
      const selector = third ?? url.searchParams.get("model_id") ?? "_all";
      let models = context.engine.getMlTrainedModels(selector);
      const requestedTags = (url.searchParams.get("tags") ?? "").split(",").map((tag) => tag.trim()).filter(Boolean);
      if (requestedTags.length > 0) models = models.filter((model) => {
        const tags = Array.isArray(model.config.tags) ? model.config.tags : [];
        return requestedTags.every((tag) => tags.includes(tag));
      });
      if (models.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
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
      if (!body || !Array.isArray(body.docs)) throw badRequest("trained model inference requires [docs]");
      const timeout = url.searchParams.get("timeout");
      if (timeout !== null && timeout !== "0" && timeout !== "-1" && !/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(timeout)) {
        throw badRequest("trained model inference [timeout] must be a valid duration");
      }
      sendJson(response, 200, await context.engine.inferMlTrainedModel(third, body.docs, body.inference_config));
      return true;
    }
    if (parts.length === 5 && third && fourth === "definition" && method === "PUT") {
      const part = Number(parts[4]);
      if (!Number.isSafeInteger(part) || part < 0) throw badRequest("trained model definition [part] must be a non-negative integer");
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
      if (body.id !== undefined && body.id !== third) throw badRequest("trained model deployment body [id] must match the path ID");
      const options: Record<string, unknown> = { ...body };
      for (const key of ["deployment_id", "number_of_allocations", "threads_per_allocation", "queue_capacity", "cache_size", "priority"] as const) {
        const value = url.searchParams.get(key);
        if (value !== null) options[key] = ["number_of_allocations", "threads_per_allocation", "queue_capacity"].includes(key) ? Number(value) : value;
      }
      if (url.searchParams.has("timeout")) mlDuration(url, "timeout");
      const waitFor = url.searchParams.get("wait_for") ?? "started";
      if (!["started", "starting", "fully_allocated"].includes(waitFor)) throw badRequest("trained model deployment [wait_for] must be [started], [starting], or [fully_allocated]");
      const model = await context.engine.startMlTrainedModelDeployment(third, options);
      sendJson(response, 200, assignmentResponse(model));
      return true;
    }
    if (parts.length === 5 && third && fourth === "deployment" && parts[4] === "_stop" && method === "POST") {
      const body = await readOptionalBody();
      if (body.id !== undefined && body.id !== third) throw badRequest("trained model deployment body [id] must match the path ID");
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
      const options: Record<string, unknown> = { ...body };
      const numberOfAllocations = url.searchParams.get("number_of_allocations");
      if (numberOfAllocations !== null) options.number_of_allocations = Number(numberOfAllocations);
      const model = await context.engine.updateMlTrainedModelDeployment(third, options);
      sendJson(response, 200, assignmentResponse(model));
      return true;
    }
    if (parts.length === 6 && third && fourth === "deployment" && parts[4] === "cache" && parts[5] === "_clear" && method === "POST") {
      const model = context.engine.getMlTrainedModel(third);
      if (model.deployment?.state !== "started") throw notFound("resource_not_found_exception", `trained model deployment [${model.model_id}] is not started`);
      await context.engine.clearMlTrainedModelInferenceCache(third);
      sendJson(response, 200, { cleared: true });
      return true;
    }
  }

  if (second === "anomaly_detectors") {
    const mlModelSnapshotResponse = (snapshot: ReturnType<ElasticsearchEngine["getMlAnomalyModelSnapshots"]>[number]): Record<string, unknown> => {
      const { modelState: _modelState, dataStats: _dataStats, results: _results, ...metadata } = snapshot;
      return metadata;
    };
    if (third && parts[3] === "model_snapshots") {
      const snapshotId = parts[4];
      const action = parts[5];
      const isUpgradeStats = parts.length === 7 && action === "_upgrade" && parts[6] === "_stats" && method === "GET";
      if (isUpgradeStats) {
        const jobs = getMlJobs(third);
        if (jobs.length === 0 && !queryBooleanParameter(url, "allow_no_match", true)) noMlMatch("anomaly detection job", third);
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
              attributes: {},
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
        const snapshot = await context.engine.updateMlAnomalyModelSnapshot(
          third,
          snapshotId,
          await readJson(request, context.maxRequestBytes),
        );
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
        const option = (name: string): unknown => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
        const jobs = getMlJobs(third);
        if (jobs.length === 0 && !allowNoMatch) noMlMatch("anomaly detection job", third);
        let snapshots = jobs.flatMap((job) => context.engine.getMlAnomalyModelSnapshots(job.id, snapshotId ?? "_all"));
        const queryTime = (name: "start" | "end"): number | undefined => {
          const value = option(name);
          if (value === undefined || value === null || value === "" || String(value) === "-1") return undefined;
          const numeric = Number(value);
          if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value))) return numeric;
          const parsed = Date.parse(String(value));
          if (!Number.isFinite(parsed)) throw badRequest(`model snapshot [${name}] must be an epoch-millisecond or ISO 8601 value`);
          return parsed;
        };
        const start = queryTime("start");
        const end = queryTime("end");
        snapshots = snapshots.filter((snapshot) =>
          (start === undefined || snapshot.timestamp > start)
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
        const pageNumber = (name: "from" | "size", fallback: number): number => {
          const raw = page[name] ?? body[name] ?? url.searchParams.get(name) ?? fallback;
          const value = Number(raw);
          if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`model snapshot page [${name}] must be a non-negative integer`);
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
      const option = (name: string): unknown => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
      const duration = ilmDurationMilliseconds(option("duration") ?? "1d");
      const rawExpiresIn = option("expires_in") ?? "14d";
      const expiresIn = rawExpiresIn === 0 || rawExpiresIn === "0" ? 0 : ilmDurationMilliseconds(rawExpiresIn);
      if (duration === undefined || duration <= 0) throw badRequest("forecast [duration] must be a positive duration");
      if (expiresIn === undefined || expiresIn < 0) throw badRequest("forecast [expires_in] must be a non-negative duration");
      const rawMaxMemory = String(option("max_model_memory") ?? "20mb").toLowerCase();
      const memoryMatch = /^(\d+(?:\.\d+)?)(b|kb|mb|gb)$/.exec(rawMaxMemory);
      if (!memoryMatch) throw badRequest("forecast [max_model_memory] must be a byte size between [1mb] and [500mb]");
      const memoryUnit = { b: 1, kb: 1_024, mb: 1_048_576, gb: 1_073_741_824 }[memoryMatch[2] as "b" | "kb" | "mb" | "gb"];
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
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("anomaly detection job", third);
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
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("anomaly detection job", third);
      const force = queryBooleanParameter(url, "force", false);
      for (const job of jobs) await context.engine.deleteMlAnomalyJob(job.id, force);
      sendJson(response, 200, { acknowledged: true });
      return true;
    }
    if (parts.length === 4 && third && fourth === "_stats" && method === "GET") {
      const jobs = getMlJobs(third);
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("anomaly detection job", third);
      sendJson(response, 200, { count: jobs.length, jobs: jobs.map(mlJobStatsResponse) });
      return true;
    }
    if (parts.length === 4 && third && ["_open", "_close"].includes(fourth ?? "") && method === "POST") {
      const jobs = getMlJobs(third);
      if (jobs.length === 0 && !allowNoMatch) noMlMatch("anomaly detection job", third);
      const state = fourth === "_open" ? "opened" : "closed";
      for (const job of jobs) await context.engine.setMlAnomalyJobState(job.id, state);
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
    if (parts.length !== 5 && parts.length !== 6) return false;
    if (!["records", "buckets", "categories", "influencers", "overall_buckets"].includes(resultType ?? "")) return false;
    if (parts.length === 6 && resultType !== "buckets" && resultType !== "categories") return false;
    const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
    const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
    const page = asObject(body.page) ?? {};
    const option = (name: string): unknown => Object.hasOwn(body, name) ? body[name] : url.searchParams.get(name) ?? undefined;
    const timeOption = (name: string): number | undefined => {
      const value = option(name);
      if (value === undefined || value === null || value === "" || String(value) === "-1") return undefined;
      if (typeof value === "number" && Number.isFinite(value)) return value;
      const numeric = Number(value);
      if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value))) return numeric;
      const parsed = Date.parse(String(value));
      if (!Number.isFinite(parsed)) throw badRequest("ML result time filter [" + name + "] is invalid");
      return parsed;
    };
    const booleanOption = (name: string, fallback: boolean): boolean => {
      const value = option(name);
      if (value === undefined) return fallback;
      if (typeof value === "boolean") return value;
      if (value === "true") return true;
      if (value === "false") return false;
      throw badRequest("ML result option [" + name + "] must be a boolean");
    };
    const numberOption = (name: string, fallback: number): number => {
      const value = option(name);
      if (value === undefined) return fallback;
      const parsed = Number(value);
      if (!Number.isFinite(parsed) || parsed < 0) throw badRequest("ML result option [" + name + "] must be a non-negative number");
      return parsed;
    };
    const pageValue = (name: "from" | "size", fallback: number): number => {
      const raw = page[name] ?? body[name] ?? url.searchParams.get(name) ?? fallback;
      const parsed = Number(raw);
      if (!Number.isSafeInteger(parsed) || parsed < 0) throw badRequest("ML result page [" + name + "] must be a non-negative integer");
      return parsed;
    };
    if (resultType === "categories") {
      const job = context.engine.getMlAnomalyJob(third);
      const categoryId = categoryIdPath === undefined ? undefined : Number(categoryIdPath);
      if (categoryId !== undefined && (!Number.isSafeInteger(categoryId) || categoryId < 0)) {
        throw badRequest("ML category path [category_id] must be a non-negative integer");
      }
      const partitionValue = option("partition_field_value");
      const categories = (job.categories ?? []).filter((category) =>
        (categoryId === undefined || Number(category.category_id) === categoryId)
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
      if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(timestampPath)) return numeric;
      const parsed = Date.parse(timestampPath);
      if (!Number.isFinite(parsed)) throw badRequest("ML result timestamp path is invalid");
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
    const compare = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
      const leftValue = left[sort];
      const rightValue = right[sort];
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
      const influencers = deriveMlAnomalyInfluencers(job.results?.records ?? []).filter((influencer) =>
        Number(influencer.influencer_score ?? 0) >= minimumScore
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
      if (jobs.length === 0 && !booleanOption("allow_no_match", true)) noMlMatch("anomaly detection job", third);
      const jobSpanMilliseconds = (job: ReturnType<ElasticsearchEngine["getMlAnomalyJob"]>): number => {
        const analysisConfig = asObject(job.config.analysis_config);
        const configured = ilmDurationMilliseconds(analysisConfig?.bucket_span);
        if (configured !== undefined && Number.isFinite(configured) && configured > 0) return configured;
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
      if (!Number.isSafeInteger(topN) || topN < 1) throw badRequest("ML result [top_n] must be a positive integer");
      const groupedBuckets = new Map<number, {
        scores: Map<string, number>;
        isInterim: boolean;
      }>();
      for (const job of jobs) {
        for (const bucket of job.results?.buckets ?? []) {
          const timestamp = Number(bucket.timestamp);
          if (!Number.isFinite(timestamp)) continue;
          const overallTimestamp = Math.floor(timestamp / bucketSpanMilliseconds) * bucketSpanMilliseconds;
          const group = groupedBuckets.get(overallTimestamp) ?? { scores: new Map<string, number>(), isInterim: false };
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
      }).filter((bucket) =>
        bucket.overall_score >= minimumScore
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
      const filtered = (job.results?.records ?? []).filter((record) =>
        Number(record.record_score ?? record.anomaly_score ?? 0) >= minimumScore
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
    const filtered = (job.results?.buckets ?? []).filter((bucket) =>
      Number(bucket.anomaly_score ?? 0) >= minimumScore
      && (startTime === undefined || Number(bucket.timestamp) >= startTime)
      && (endTime === undefined || Number(bucket.timestamp) <= endTime)
      && (!excludeInterim || bucket.is_interim !== true));
    filtered.sort(compare);
    const buckets = filtered.slice(from, from + size).map((bucket) => {
      if (expand) return {
        ...bucket,
        ...(Array.isArray(bucket.records) ? {
          records: (bucket.records as Array<Record<string, unknown>>).map(({ ml_influencer_values: _internal, ...record }) => record),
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
      if (datafeeds.length === 0 && !allowNoMatch) noMlMatch("datafeed", third);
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
      if (datafeeds.length === 0 && !allowNoMatch) noMlMatch("datafeed", third);
      for (const datafeed of datafeeds) await context.engine.deleteMlDatafeed(datafeed.id);
      sendJson(response, 200, { acknowledged: true });
      return true;
    }
    if (parts.length === 4 && third && fourth === "_stats" && method === "GET") {
      const datafeeds = getMlFeeds(third);
      if (datafeeds.length === 0 && !allowNoMatch) noMlMatch("datafeed", third);
      sendJson(response, 200, { count: datafeeds.length, datafeeds: datafeeds.map(mlDatafeedStatsResponse) });
      return true;
    }
    if (parts.length === 4 && third && fourth === "_start" && method === "POST") {
      const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const parseDatafeedTime = (value: unknown, name: string): number | undefined => {
        if (value === undefined || value === null || value === "") return undefined;
        if (typeof value === "number" && Number.isFinite(value)) return value;
        const numeric = Number(value);
        if (Number.isFinite(numeric) && /^-?\d+(?:\.\d+)?$/.test(String(value))) return numeric;
        const parsed = Date.parse(String(value));
        if (Number.isFinite(parsed)) return parsed;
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

async function dispatchConnectorRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] !== "_connector") return false;

  const now = (): string => new Date().toISOString();
  const readObjectBody = async (): Promise<Record<string, unknown>> => {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("connector request body must be an object");
    return body;
  };
  const pageValue = (name: string, fallback: number): number => {
    const value = url.searchParams.get(name);
    if (value === null) return fallback;
    const parsed = Number(value);
    if (!Number.isSafeInteger(parsed) || parsed < 0) throw badRequest(`[${name}] must be a non-negative integer`);
    return parsed;
  };
  const csv = (name: string): string[] => (url.searchParams.get(name) ?? "")
    .split(",").map((item) => item.trim()).filter(Boolean);
  const matchesAny = (filters: string[], value: string): boolean => filters.length === 0
    || filters.some((filter) => wildcardMatch(filter, value));
  const schedule = (): Record<string, unknown> => Object.fromEntries(["full", "incremental", "access_control"].map((key) => [key, {
    enabled: false,
    interval: "0 0 0 * * ?",
  }]));
  const defaultFiltering = (): Record<string, unknown> => {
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
    for (const field of ["description", "index_name", "language", "name", "service_type"] as const) {
      if (Object.hasOwn(body, field)) connector[field] = body[field];
    }
    if (Object.hasOwn(body, "is_native")) connector.is_native = isNative;
    return connector;
  };
  const checkIndexName = (connector: ConnectorRecord): void => {
    if (typeof connector.index_name !== "string" || !connector.index_name) return;
    const duplicate = context.engine.getConnectors(true).find((candidate) => candidate.id !== connector.id
      && candidate.deleted !== true && candidate.index_name === connector.index_name);
    if (duplicate) throw conflict("resource_already_exists_exception", `index name [${connector.index_name}] is used by another connector`);
  };
  const saveConnector = async (id: string, body: Record<string, unknown>): Promise<{ id: string; result: string }> => {
    for (const field of ["description", "index_name", "language", "name", "service_type"] as const) {
      if (!Object.hasOwn(body, field)) continue;
      const nullable = field === "description" || field === "index_name";
      if (body[field] === null && nullable) continue;
      if (typeof body[field] !== "string") throw badRequest(`[${field}] must be a string${nullable ? " or null" : ""}`);
    }
    let existing: ConnectorRecord | undefined;
    try { existing = context.engine.getConnector(id, true); } catch (error) {
      if (!(error instanceof ApiError) || error.statusCode !== 404) throw error;
    }
    const connector = existing ?? createConnector(id, body);
    for (const field of ["description", "index_name", "language", "name", "service_type"] as const) {
      if (Object.hasOwn(body, field)) connector[field] = body[field];
    }
    if (Object.hasOwn(body, "is_native")) {
      if (typeof body.is_native !== "boolean") throw badRequest("[is_native] must be a boolean");
      connector.is_native = body.is_native;
      if (!existing) connector.status = body.is_native ? "needs_configuration" : "created";
    }
    checkIndexName(connector);
    const saved = await context.engine.saveConnector(connector);
    return { id, result: saved.created ? "created" : "updated" };
  };
  const cleanJob = (job: ConnectorSyncJobRecord): Record<string, unknown> => {
    const responseJob: Record<string, unknown> = { ...job };
    delete responseJob.connector_id;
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
      if (status && !allowedStatuses.has(status)) throw badRequest(`[status] must be a connector sync job status`);
      const jobs = context.engine.getConnectorSyncJobs().filter((job) => (!status || job.status === status)
        && (!connectorId || job.connector_id === connectorId)
        && matchesAny(jobTypes, String(job.job_type ?? "")));
      sendJson(response, 200, { count: jobs.length, results: jobs.slice(from, from + size).map(cleanJob) });
      return true;
    }
    if (parts.length === 2 && method === "POST") {
      const body = await readObjectBody();
      if (typeof body.id !== "string" || body.id.length === 0) throw badRequest("[id] is required");
      const connector = context.engine.getConnector(body.id);
      const jobType = body.job_type ?? "full";
      const triggerMethod = body.trigger_method ?? "on_demand";
      if (!["full", "incremental", "access_control"].includes(String(jobType))) throw badRequest("[job_type] must be full, incremental, or access_control");
      if (!["on_demand", "scheduled"].includes(String(triggerMethod))) throw badRequest("[trigger_method] must be on_demand or scheduled");
      const filteringList = Array.isArray(connector.filtering) ? connector.filtering : [];
      const defaultJob: ConnectorSyncJobRecord = {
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
      const action = parts[3]!;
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
        if (typeof body.worker_hostname !== "string" || body.worker_hostname.length === 0) throw badRequest("[worker_hostname] is required");
        const job = await context.engine.updateConnectorSyncJobRecord(id, (current) => {
          if (current.status !== "pending") throw conflict("version_conflict_engine_exception", `connector sync job [${id}] is not pending`);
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
        if (typeof body.error !== "string") throw badRequest("[error] is required");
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
        for (const field of ["deleted_document_count", "indexed_document_count", "indexed_document_volume"] as const) {
          if (typeof body[field] !== "number" || !Number.isFinite(body[field])) throw badRequest(`[${field}] must be a number`);
        }
        if (body.total_document_count !== undefined && (typeof body.total_document_count !== "number" || !Number.isFinite(body.total_document_count))) {
          throw badRequest("[total_document_count] must be a number");
        }
        if (body.metadata !== undefined && !asObject(body.metadata)) throw badRequest("[metadata] must be an object");
        if (body.last_seen !== undefined && typeof body.last_seen !== "string" && typeof body.last_seen !== "number") {
          throw badRequest("[last_seen] must be a string or number");
        }
        const allowed = ["deleted_document_count", "indexed_document_count", "indexed_document_volume", "metadata", "total_document_count"];
        await context.engine.updateConnectorSyncJobRecord(id, (current) => {
          const updated: ConnectorSyncJobRecord = { ...current, last_seen: body.last_seen ?? now() };
          for (const field of allowed) if (Object.hasOwn(body, field)) updated[field] = body[field];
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
    const action = parts[2]!;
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
      if (!validation) throw badRequest("[validation] must be an object");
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
          for (const field of ["api_key_id", "api_key_secret_id"]) if (Object.hasOwn(body, field)) connector[field] = body[field];
          break;
        case "_check_in":
          connector.last_seen = now();
          break;
        case "_configuration": {
          if (asObject(body.configuration)) {
            connector.configuration = structuredClone(body.configuration);
            connector.status = "configured";
          } else if (asObject(body.values)) {
            const configuration = { ...(asObject(connector.configuration) ?? {}) };
            for (const [key, value] of Object.entries(body.values as Record<string, unknown>)) {
              const current = asObject(configuration[key]);
              configuration[key] = current ? { ...current, value } : { value };
            }
            connector.configuration = configuration;
          } else {
            throw badRequest("[configuration] or [values] is required");
          }
          break;
        }
        case "_error":
          if (body.error !== null && typeof body.error !== "string") throw badRequest("[error] must be a string or null");
          connector.error = body.error;
          connector.status = body.error === null ? "connected" : "error";
          break;
        case "_features":
          if (!asObject(body.features)) throw badRequest("[features] must be an object");
          connector.features = structuredClone(body.features as Record<string, unknown>);
          break;
        case "_filtering": {
          if (!Array.isArray(body.filtering)) throw badRequest("[filtering] must be an array");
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
          if (body.index_name !== null && typeof body.index_name !== "string") throw badRequest("[index_name] must be a string or null");
          if (body.index_name === "") throw badRequest("[index_name] must be a non-empty string or null");
          connector.index_name = body.index_name;
          checkIndexName(connector);
          break;
        case "_name":
          if (typeof body.name === "string") connector.name = body.name;
          if (typeof body.description === "string" || body.description === null) connector.description = body.description;
          break;
        case "_native":
          if (typeof body.is_native !== "boolean") throw badRequest("[is_native] must be a boolean");
          connector.is_native = body.is_native;
          break;
        case "_pipeline":
          if (!asObject(body.pipeline)) throw badRequest("[pipeline] must be an object");
          connector.pipeline = structuredClone(body.pipeline as Record<string, unknown>);
          break;
        case "_scheduling":
          if (!asObject(body.scheduling)) throw badRequest("[scheduling] must be an object");
          connector.scheduling = structuredClone(body.scheduling as Record<string, unknown>);
          break;
        case "_service_type":
          if (typeof body.service_type !== "string") throw badRequest("[service_type] is required");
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

async function dispatchCcrRequest(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
): Promise<boolean> {
  if (parts[0] === "_ccr" && parts[1] === "stats" && parts.length === 2 && method === "GET") {
    sendJson(response, 200, context.ccrFollowers.getStats());
    return true;
  }
  if (parts[0] && parts[1] === "_ccr" && parts[2] === "forget_follower" && parts.length === 3 && method === "POST") {
    const leaderIndex = parts[0];
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("cross-cluster replication forget_follower request must be an object");
    const requiredFields = ["follower_cluster", "follower_index", "follower_index_uuid", "leader_remote_cluster"];
    for (const field of requiredFields) {
      if (typeof body[field] !== "string" || body[field].length === 0) {
        throw badRequest(`cross-cluster replication forget_follower request requires [${field}]`);
      }
    }
    const unknownField = Object.keys(body).find((field) => !requiredFields.includes(field));
    if (unknownField) throw badRequest(`cross-cluster replication forget_follower request does not support [${unknownField}]`);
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
      if (!body) throw badRequest("cross-cluster replication follow request must be an object");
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
  if (parts[0] !== "_ccr" || parts[1] !== "auto_follow") return false;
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
  if (!name) return false;
  if (parts.length === 3 && method === "GET") {
    const pattern = context.engine.getCcrAutoFollowPatterns(name)[0]!;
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
    if (!body) throw badRequest("cross-cluster replication auto-follow pattern must be an object");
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
  if (Array.isArray(value)) return value.some((entry) => containsObjectKey(entry, expected));
  const object = asObject(value);
  if (!object) return false;
  return Object.entries(object).some(([key, entry]) => key === expected || containsObjectKey(entry, expected));
}

function supportsShardSearch(request: SearchRequest): boolean {
  const supported = new Set([
    "query", "routing", "from", "size", "sort", "_source", "highlight", "fields", "docvalue_fields",
    "track_total_hits", "allow_partial_search_results", "timeout", "knn", "aggs", "aggregations", "search_after",
  ]);
  if (Object.keys(request).some((key) => !supported.has(key))) return false;
  if (request.search_after !== undefined
    && (!Array.isArray(request.search_after) || Number(request.from ?? 0) !== 0)) return false;
  const aggregationDefinitions = request.aggs ?? request.aggregations;
  if (aggregationDefinitions !== undefined) {
    const definitions = asObject(aggregationDefinitions);
    if (!definitions || !supportsAggregationShardReduction(definitions)
      || request.knn !== undefined || containsObjectKey(request.query, "knn")) return false;
  }
  return !containsObjectKey(request.sort, "_shard_doc");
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

interface SearchShardFailureOutcome {
  index: string;
  shard: number;
  node?: string;
  status: number;
  reason: { type: string; reason: string };
}

type SearchShardOutcome =
  | { index: string; shard: number; result: SearchResult }
  | SearchShardFailureOutcome;

async function getDocumentFromAssignedShardCopies(
  context: RequestContext,
  indexName: string,
  id: string,
  routing?: string,
  shardCopiesReady = false,
): Promise<DocumentResult> {
  if (context.engine.hasRestrictedIndexReads(indexName)) return context.engine.getDocument(indexName, id, routing);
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
      ?.filter((copy) => copy.state === "STARTED" && copy.node !== undefined)
      .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy) ?? [];
    let targetRead = false;
    for (const copy of copies) {
      const node = copy.node!;
      try {
        let body: Record<string, unknown>;
        if (node.id === context.cluster.localNode.id) {
          const document = await context.engine.getShardDocument(target.index, target.shardId, id);
          body = { found: document !== undefined, ...(document === undefined ? {} : { document }) };
        } else {
          body = await requestNodeJson(
            node,
            `/_internal/document/shard/${encodeURIComponent(target.index)}/${target.shardId}`,
            internalToken,
            30_000,
            "POST",
            { id },
            maxDocumentResponseBytes,
          );
        }
        if (body.found !== true && body.found !== false) throw new Error("shard document response is invalid");
        if (body.found === false) {
          targetRead = true;
          break;
        }
        const document = body.document;
        if (!document || typeof document !== "object" || Array.isArray(document)
          || typeof (document as Record<string, unknown>)._index !== "string"
          || typeof (document as Record<string, unknown>)._id !== "string"
          || !asObject((document as Record<string, unknown>)._source)) {
          throw new Error("shard document response did not include a document");
        }
        targetRead = true;
        return document as DocumentResult;
      } catch (error) {
        if (error instanceof ApiError && error.statusCode < 500) throw error;
        if (error instanceof NodeRequestError && error.statusCode < 500) throw apiErrorFromNodeRequest(error);
        lastError = error;
      }
    }
    if (!targetRead) {
      unavailable = true;
      if (copies.length === 0) lastError = new Error(`no started shard copy is available for [${target.index}][${target.shardId}]`);
    }
  }

  if (unavailable) {
    throw new ApiError(
      503,
      "unavailable_shards_exception",
      `no allocated shard copy could answer document [${id}]${lastError instanceof Error ? `: ${lastError.message}` : ""}`,
    );
  }
  throw notFound("document_missing_exception", `document [${id}] not found`);
}

function apiErrorFromNodeRequest(error: NodeRequestError): ApiError {
  try {
    const response = asObject(JSON.parse(error.message));
    const details = asObject(response?.error);
    return new ApiError(
      error.statusCode,
      typeof details?.type === "string" ? details.type : "remote_exception",
      typeof details?.reason === "string" ? details.reason : error.message,
    );
  } catch {
    return new ApiError(error.statusCode, "remote_exception", error.message);
  }
}

function searchFailureDetails(error: unknown): { status: number; reason: { type: string; reason: string } } {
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
    } catch {
      return { status: error.statusCode, reason: { type: "transport_exception", reason: error.message } };
    }
  }
  return {
    status: 503,
    reason: {
      type: "node_not_connected_exception",
      reason: error instanceof Error ? error.message : String(error),
    },
  };
}

async function searchWithShardFanOut(
  context: RequestContext,
  patterns: string | undefined,
  request: SearchRequest,
): Promise<SearchResult | undefined> {
  if (!supportsShardSearch(request)) return undefined;
  if (moreLikeThisReferenceIndices(request).size || geoShapeReferenceIndices(request).length) return undefined;
  const indices = context.engine.resolveAuthorizedIndices(patterns);
  if (context.engine.hasRestrictedIndexReads(patterns)) return undefined;
  await reconcileLocalShardCopiesForRequest(context);
  const startedAt = Date.now();
  if (indices.length === 0) return undefined;
  for (const metadata of indices) context.engine.assertIndexMetadataReadable(metadata.name);

  const fromValue = Number(request.from ?? 0);
  const sizeValue = Number(request.size ?? 10);
  if (!Number.isSafeInteger(fromValue) || fromValue < 0) throw badRequest("[from] must be a non-negative integer");
  if (!Number.isSafeInteger(sizeValue) || sizeValue < 0) throw badRequest("[size] must be a non-negative integer");
  const resultWindow = indices.reduce((minimum, metadata) => {
    const configured = searchIndexSetting(metadata.settings, "index.max_result_window");
    if (configured === undefined) return minimum;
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
  const targets: Array<{ index: string; shard: number; copies: ShardCopyAllocation[] }> = [];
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
  const shardRequest: SearchRequest = { ...request, from: 0, size: pageSize, track_total_hits: true };
  const internalToken = context.engine.getSecurityInternalToken();
  const maxSearchResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
  let nextTarget = 0;
  const outcomes = new Array<SearchShardOutcome>(targets.length);
  const runTarget = async (target: typeof targets[number]): Promise<SearchShardOutcome> => {
    const copies = target.copies
      .filter((copy) => copy.state === "STARTED" && copy.node !== undefined)
      .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
    let lastError: unknown = new Error("no started shard copy is available");
    let lastNode: string | undefined;
    for (const copy of copies) {
      const node = copy.node!;
      lastNode = node.id;
      try {
        const result = node.id === context.cluster.localNode.id
          ? await context.engine.searchShard(target.index, target.shard, shardRequest)
          : await requestNodeJson(
            node,
            `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`,
            internalToken,
            30_000,
            "POST",
            { request: shardRequest },
            maxSearchResponseBytes,
          ) as unknown as SearchResult;
        return { index: target.index, shard: target.shard, result };
      } catch (error) {
        if (error instanceof ApiError && error.statusCode < 500) throw error;
        if (error instanceof NodeRequestError && error.statusCode < 500) throw apiErrorFromNodeRequest(error);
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
  const worker = async (): Promise<void> => {
    while (true) {
      const position = nextTarget++;
      if (position >= targets.length) return;
      outcomes[position] = await runTarget(targets[position]!);
    }
  };
  await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));

  const successful = outcomes.filter((outcome): outcome is Extract<SearchShardOutcome, { result: SearchResult }> => "result" in outcome);
  const failures = outcomes.filter((outcome): outcome is SearchShardFailureOutcome => !("result" in outcome));
  const allowPartial = request.allow_partial_search_results !== false;
  if (failures.length > 0 && (!allowPartial || successful.length === 0)) {
    throw new ApiError(503, "search_phase_execution_exception", successful.length === 0
      ? "all shards failed"
      : "one or more shards failed and partial search results are disabled");
  }

  const merged = successful.flatMap(({ index, shard, result }) => result.hits.hits.map((hit) => ({ hit, index, shard })));
  merged.sort((left, right) => compareSearchSortValues(left.hit.sort ?? [], right.hit.sort ?? [], request.sort)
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
  const scores = pageHits.flatMap((hit) => typeof hit._score === "number" ? [hit._score] : []);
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
    result.aggregations = reduceAggregations(
      aggregationDefinitions,
      successful.map(({ result: shardResult }) => shardResult.aggregations),
    );
  }
  return result;
}

interface EqlShardTarget {
  index: string;
  shard: number;
  copies: ShardCopyAllocation[];
}

interface EqlShardPageState {
  target: EqlShardTarget;
  node: ClusterNodeInfo;
  primary: boolean;
  scrollId?: string;
  total: number;
  hits: SearchResult["hits"]["hits"];
  active: boolean;
}

function eqlShardFailure(
  target: EqlShardTarget,
  node: string | undefined,
  primary: boolean,
  error: unknown,
): EqlShardFailure {
  const details = error instanceof ApiError
    ? { status: error.statusCode, reason: { type: error.type, reason: error.message } }
    : searchFailureDetails(error);
  return {
    index: target.index,
    shard: target.shard,
    ...(node === undefined ? {} : { node }),
    primary,
    status: details.status,
    reason: details.reason,
  };
}

async function executeEqlWithShardFanOut(
  context: RequestContext,
  patterns: string,
  options: EqlSearchOptions,
): Promise<EqlSearchResult> {
  const searchRequest = prepareEqlSearchRequest(context.engine, patterns, options);
  if (moreLikeThisReferenceIndices(searchRequest).size || geoShapeReferenceIndices(searchRequest).length) {
    return executeEql(context.engine, patterns, options);
  }
  const fetchStartedAt = Date.now();
  let indices: IndexMetadata[];
  try {
    indices = context.engine.resolveAuthorizedIndices(patterns);
  } catch (error) {
    if (options.allow_no_indices !== false && error instanceof ApiError
      && error.statusCode === 404 && error.type === "index_not_found_exception") {
      return executeEql(context.engine, patterns, options, { hits: [], is_partial: false });
    }
    throw error;
  }
  if (context.engine.hasRestrictedIndexReads(patterns)) return executeEql(context.engine, patterns, options);
  if (indices.length === 0) return executeEql(context.engine, patterns, options, { hits: [], is_partial: false });
  for (const metadata of indices) context.engine.assertIndexMetadataReadable(metadata.name);

  await reconcileLocalShardCopiesForRequest(context);
  const allocationPlan = shardAllocationPlan(context.engine, context.cluster, indices);
  const targets: EqlShardTarget[] = [];
  for (const metadata of indices) {
    const allocatedShards = allocationPlan.get(metadata.name);
    for (let shard = 0; shard < primaryShardCount(metadata); shard += 1) {
      targets.push({ index: metadata.name, shard, copies: allocatedShards?.get(shard) ?? [] });
    }
  }

  const internalToken = context.engine.getSecurityInternalToken();
  const maxSearchResponseBytes = Math.max(4 * 1024 * 1024, context.maxRequestBytes + 1024 * 1024);
  const localNodeId = context.cluster.localNode.id;
  const initialOutcomes = new Array<EqlShardPageState | EqlShardFailure>(targets.length);
  const activeScrolls: Array<{ node: ClusterNodeInfo; id: string }> = [];
  const clearScrolls = async (): Promise<void> => {
    await Promise.all(activeScrolls.map(async ({ node, id }) => {
      try {
        if (node.id === localNodeId) context.engine.clearScroll(id);
        else await requestNodeJson(
          node,
          "/_internal/search/shard-scroll/clear",
          internalToken,
          30_000,
          "POST",
          { scroll_id: id },
          1024,
        );
      } catch {}
    }));
  };
  let nextTarget = 0;
  const fatalErrors: unknown[] = [];
  const runTarget = async (target: EqlShardTarget): Promise<EqlShardPageState | EqlShardFailure> => {
    const copies = target.copies
      .filter((copy) => copy.state === "STARTED" && copy.node !== undefined)
      .sort((left, right) => Number(right.primary) - Number(left.primary) || left.copy - right.copy);
    let lastError: unknown = new ApiError(503, "unavailable_shards_exception", "no started shard copy is available");
    let lastNode: string | undefined;
    let lastPrimary = true;
    for (const copy of copies) {
      const node = copy.node!;
      lastNode = node.id;
      lastPrimary = copy.primary;
      try {
        const result = node.id === localNodeId
          ? await context.engine.searchShard(target.index, target.shard, searchRequest)
          : await requestNodeJson(
            node,
            `/_internal/search/shard/${encodeURIComponent(target.index)}/${target.shard}`,
            internalToken,
            30_000,
            "POST",
            { request: searchRequest },
            maxSearchResponseBytes,
          ) as unknown as SearchResult;
        const scrollId = result._scroll_id;
        if (scrollId !== undefined) activeScrolls.push({ node, id: scrollId });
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
      } catch (error) {
        if (error instanceof ApiError && error.statusCode < 500) throw error;
        if (error instanceof NodeRequestError && error.statusCode < 500) throw apiErrorFromNodeRequest(error);
        lastError = error;
      }
    }
    return eqlShardFailure(target, lastNode, lastPrimary, lastError);
  };
  const worker = async (): Promise<void> => {
    while (true) {
      const position = nextTarget++;
      if (position >= targets.length) return;
      try {
        initialOutcomes[position] = await runTarget(targets[position]!);
      } catch (error) {
        fatalErrors.push(error);
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(16, targets.length) }, () => worker()));
  if (fatalErrors.length > 0) {
    await clearScrolls();
    throw fatalErrors[0];
  }

  const pageStates = initialOutcomes.filter((outcome): outcome is EqlShardPageState => "target" in outcome);
  const failures = initialOutcomes.filter((outcome): outcome is EqlShardFailure => !("target" in outcome));
  const allowPartialSearch = options.allow_partial_search_results !== false;
  const sequenceQuery = isEqlSequenceQuery(options.query);
  const allowPartialSequences = options.allow_partial_sequence_results === true;

  try {
    if (failures.length > 0 && (!allowPartialSearch || pageStates.length === 0)) {
      throw new ApiError(503, "search_phase_execution_exception", pageStates.length === 0
        ? "all shards failed"
        : "one or more shards failed and partial search results are disabled");
    }
    let totalHits = pageStates.reduce((sum, state) => sum + state.hits.length, 0);
    if (totalHits > 1_000_000) throw badRequest("EQL search exceeds the maximum event count [1000000]");
    const hasFailedInitialShard = failures.length > 0;
    const canReturnSequences = !sequenceQuery || allowPartialSequences || !hasFailedInitialShard;

    while (canReturnSequences && pageStates.some((state) => state.active)) {
      const activeStates = pageStates.filter((state) => state.active);
      await Promise.all(activeStates.map(async (state) => {
        let page: SearchResult;
        try {
          page = state.node.id === localNodeId
            ? context.engine.scroll(state.scrollId!, "1m")
            : await requestNodeJson(
              state.node,
              "/_internal/search/shard-scroll",
              internalToken,
              30_000,
              "POST",
              { scroll_id: state.scrollId, keep_alive: "1m" },
              maxSearchResponseBytes,
            ) as unknown as SearchResult;
        } catch (error) {
          state.active = false;
          failures.push(eqlShardFailure(state.target, state.node.id, state.primary, error));
          return;
        }
        state.hits.push(...page.hits.hits);
        totalHits += page.hits.hits.length;
        if (totalHits > 1_000_000) throw badRequest("EQL search exceeds the maximum event count [1000000]");
        state.active = page.hits.hits.length > 0 && state.hits.length < state.total;
      }));
    }

    if (failures.length > 0 && !allowPartialSearch) {
      throw new ApiError(503, "search_phase_execution_exception", "one or more shards failed and partial search results are disabled");
    }
    const incompleteSequences = sequenceQuery && failures.length > 0 && !allowPartialSequences;
    const hits = incompleteSequences
      ? []
      : pageStates.flatMap((state) => state.hits);
    const shardData: EqlSearchShardData = {
      hits,
      is_partial: failures.length > 0,
      took: Math.max(0, Date.now() - fetchStartedAt),
      ...(failures.length > 0 ? { shard_failures: failures } : {}),
    };
    return executeEql(context.engine, patterns, options, shardData);
  } finally {
    await clearScrolls();
  }
}

async function executeSearchWithShardFallback(
  context: RequestContext,
  patterns: string | undefined,
  request: SearchRequest,
): Promise<SearchResult> {
  return await searchWithShardFanOut(context, patterns, request) ?? context.engine.search(patterns, request);
}

async function dispatchInternalShardActions(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  parts: string[],
  url: URL,
): Promise<void> {
  const expectedToken = context.engine.getSecurityInternalToken();
  const requestToken = request.headers[INTERNAL_AUTH_HEADER];
  if (!expectedToken || typeof requestToken !== "string" || requestToken !== expectedToken) {
    throw securityException("internal shard action authentication is required");
  }
  if (parts[1] === "document" && parts[2] === "shard" && parts.length === 5 && method === "POST") {
    const index = parts[3]!;
    const shard = Number(parts[4]);
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!Number.isSafeInteger(shard) || typeof body?.id !== "string") {
      throw badRequest("internal shard document request is invalid");
    }
    const document = await context.engine.getShardDocument(index, shard, body.id);
    sendJson(response, 200, { found: document !== undefined, ...(document === undefined ? {} : { document }) });
    return;
  }
  if (parts[1] === "search" && parts[2] === "shard" && parts.length === 5 && method === "POST") {
    const index = parts[3]!;
    const shard = Number(parts[4]);
    const body = asObject(await readJson(request, context.maxRequestBytes));
    const searchRequest = asObject(body?.request);
    if (!Number.isSafeInteger(shard) || !searchRequest) throw badRequest("internal shard search request is invalid");
    await reconcileLocalShardCopiesForRequest(context);
    sendJson(response, 200, await context.engine.searchShard(index, shard, searchRequest as SearchRequest));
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
    if (typeof body?.index !== "string" || !Number.isSafeInteger(body.shard)
      || typeof body.targetNodeId !== "string" || !body.targetNodeId
      || (body.allowUnassignedSource !== undefined && typeof body.allowUnassignedSource !== "boolean")) {
      throw badRequest("shard recovery source request is invalid");
    }
    const descriptor = await context.engine.beginShardRecovery(
      body.index,
      body.shard as number,
      context.cluster.localNode.id,
      body.targetNodeId,
      body.allowUnassignedSource === true,
    );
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
    if (!Number.isSafeInteger(body?.offset) || typeof body?.chunkBase64 !== "string") {
      throw badRequest("shard recovery page request is invalid");
    }
    await context.engine.appendShardRecoveryPage(
      parts[3]!,
      body.offset as number,
      body.chunkBase64,
    );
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

function shardRecoveryStatuses(context: RequestContext, indexPattern?: string): ShardRecoveryStatus[] {
  const indexNames = new Set(context.engine.listIndices(indexPattern).map((metadata) => metadata.name));
  return [...context.shardRecoveries.values()]
    .filter((status) => indexNames.has(status.index))
    .sort((left, right) => left.index.localeCompare(right.index)
      || left.shard - right.shard
      || left.copy - right.copy
      || left.target.id.localeCompare(right.target.id));
}

async function dispatch(
  context: RequestContext,
  request: IncomingMessage,
  response: ServerResponse,
  principal: AuthenticatedPrincipal | undefined,
): Promise<void> {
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
    if (unknownQuery) throw badRequest(`unknown query parameter [${unknownQuery}]`);
    if (url.searchParams.has("local") && url.searchParams.get("local") !== "true" && url.searchParams.get("local") !== "false") {
      throw badRequest("[local] must be a boolean");
    }
    const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
    const forwardedQuery = new URLSearchParams();
    for (const name of ["master_timeout", "timeout"]) {
      for (const value of url.searchParams.getAll(name)) forwardedQuery.append(name, value);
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
      if (method === "POST") await context.engine.importDanglingIndex(indexUuid);
      else await context.engine.deleteDanglingIndex(indexUuid);
      sendJson(response, 200, { acknowledged: true });
      return;
    }
    const danglingIndices = await collectDanglingIndexRecords(context, timeoutMilliseconds, false, includeQuery);
    const danglingIndex = danglingIndices.find((entry) => entry.index_uuid === indexUuid);
    if (!danglingIndex) throw notFound("dangling_index_not_found_exception", `dangling index [${indexUuid}] not found`);
    const targetNodes = danglingIndex.node_ids.map((nodeId) => context.cluster.nodeById(nodeId)).filter(
      (node): node is ClusterNodeInfo => node !== undefined,
    );
    if (targetNodes.length === 0) throw new ApiError(503, "remote_transport_exception", "no live node holds the dangling index");
    const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
    const nodeQuery = new URLSearchParams({ local: "true", accept_data_loss: "true" });
    for (const name of ["master_timeout", "timeout"]) {
      for (const value of url.searchParams.getAll(name)) nodeQuery.append(name, value);
    }
    const requestPath = `/_dangling/${encodeURIComponent(indexUuid)}?${nodeQuery.toString()}`;
    if (method === "POST") {
      const sourceNode = targetNodes[0]!;
      if (sourceNode.id === context.cluster.localNode.id) await context.engine.importDanglingIndex(indexUuid);
      else {
        try {
          const imported = await requestNodeJson(sourceNode, requestPath, internalToken, timeoutMilliseconds, "POST");
          if (imported.acknowledged !== true) {
            sendJson(response, 200, { acknowledged: false });
            return;
          }
        } catch (error) {
          throw new ApiError(503, "remote_transport_exception", error instanceof Error ? error.message : String(error));
        }
      }
      sendJson(response, 200, { acknowledged: true });
      return;
    }
    const deleteResults = await Promise.allSettled(targetNodes.map(async (node): Promise<boolean> => {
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
    if (unknownQuery) throw badRequest(`unknown query parameter [${unknownQuery}]`);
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

  if (await dispatchCcrRequest(context, request, response, method, url, parts)) return;

  if (await dispatchInferenceRequest(context.engine, request, response, method, url, parts, {
    maxRequestBytes: context.maxRequestBytes,
    readJson,
    sendJson,
  })) return;

  if (await dispatchConnectorRequest(context, request, response, method, url, parts)) return;

  if (await dispatchPrometheusRequest(
    context.engine,
    request,
    response,
    method,
    url,
    parts,
    principal,
    context.securityEnabled,
    context.maxRequestBytes,
    (index, privilege) => {
      if (principal && !principalHasIndexPrivilege(principal, index, privilege)) {
        throw securityException(`action requires index privilege [${privilege}] for index [${index}]`, 403);
      }
    },
  )) return;

  if (await dispatchFleetRequest(context, request, response, method, url, parts)) return;
  if (await dispatchSecurityRequest(context, request, response, method, url, parts, principal)) return;
  if (await dispatchMachineLearningRequest(context, request, response, method, url, parts)) return;
  if (await dispatchBehavioralAnalyticsRequest(context, request, response, method, url, parts)) return;
  if (await dispatchMigrationRequest(context, request, response, method, url, parts)) return;
  if (await dispatchRollupRequest(context, request, response, method, url, parts)) return;
  if (first && !first.startsWith("_") && second === "_knn_eval" && parts.length === 2 && (method === "GET" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (!body) throw badRequest("kNN evaluation request body must be an object");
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
  if (await dispatchXpackRequest(context, response, method, parts)) return;
  if (await dispatchLicenseRequest(context, request, response, method, url, parts)) return;
  if (await dispatchFeatureRequest(context, response, method, parts)) return;
  if (await dispatchQueryRulesRequest(context, request, response, method, url, parts)) return;
  if (await dispatchStreamsRequest(context, response, method, url, parts)) return;
  if (await dispatchHealthReportRequest(context, response, method, url, parts)) return;
  if (await dispatchGraphExploreRequest(context, request, response, method, url, parts)) return;
  if (await dispatchWatcherRequest(context, request, response, method, url, parts, principal)) return;
  if (await dispatchDataTransformRequest(context, request, response, method, url, parts)) return;
  if (await dispatchSlmRequest(context, request, response, method, parts)) return;
  if (await dispatchIlmRequest(context, request, response, method, url, parts)) return;
  if (await dispatchSearchableSnapshotsRequest(context, response, method, url, parts)) return;
  if (await dispatchSnapshotRequest(context, request, response, method, url, parts)) return;
  if (await dispatchIndexTransform(context, request, response, method, url, parts)) return;
  if (await dispatchEqlRequest(context, request, response, method, url, parts, principal)) return;
  if (await dispatchEsqlRequest(context, request, response, method, url, parts, principal)) return;
  if (await dispatchEnrichRequest(context, request, response, method, url, parts)) return;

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
    const collectMatchingTasks = (targetTaskId?: string): TaskSnapshot[] => {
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
        if (task.cancel) task.cancelled = task.cancel();
      }
      if (queryBooleanParameter(url, "wait_for_completion", false)) {
        await Promise.all(tasks.filter((task) => task.cancelled).map((task) => task.completion).filter((value): value is Promise<void> => value !== undefined));
      }
      sendJson(response, 200, taskListResponse(tasks, "nodes"));
      return;
    }
    if (parts.length === 2 && second && method === "GET") {
      const task = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === second);
      if (!task) {
        const storedResult = readPersistedAsyncTaskResult(context, second);
        if (!storedResult) throw notFound("resource_not_found_exception", `task [${second}] is not running or retained`);
        sendJson(response, 200, storedResult);
        return;
      }
      const wait = queryBooleanParameter(url, "wait_for_completion", false);
      const timeout = eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
      if (wait) await waitForTasks([task], timeout);
      if (task.persistentResult && !task.isRunning()) {
        const storedResult = readPersistedAsyncTaskResult(context, second);
        if (!storedResult) throw notFound("resource_not_found_exception", `task [${second}] is not running or retained`);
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
      if (!query.trim()) throw badRequest("search application query is missing");
      const from = Number(url.searchParams.get("from") ?? 0);
      const size = Number(url.searchParams.get("size") ?? 10);
      if (!Number.isSafeInteger(from) || from < 0) throw badRequest("search application [from] must be a non-negative integer");
      if (!Number.isSafeInteger(size) || size < 0) throw badRequest("search application [size] must be a non-negative integer");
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
      sendJson(response, 200, redactWatcherHistorySearch(context.engine.search(third, parseSearchRequest(rendered, url))));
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
        if (searchAfter !== undefined && from > 0) throw badRequest("[from] cannot be used with [search_after]");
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
    queryBooleanParameter(url, "retry_failed", false);
    eqlDurationMilliseconds(url.searchParams.get("master_timeout"), 30_000);
    eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
    const reroute = rerouteCommands(context, await readJson(request, context.maxRequestBytes));
    if (!dryRun) {
      await recoverDesiredShardCopies(
        context,
        context.engine.getShardAllocationAssignments(),
        reroute.assignments,
        eligibleDataNodes(context.engine, context.cluster),
      );
      await context.engine.updateShardAllocationAssignments(reroute.assignments, reroute.primaryTerms);
      for (const shard of reroute.emptyPrimaries) await context.engine.emptyPrimaryShard(shard.index, shard.shard);
    }
    sendJson(response, 200, {
      acknowledged: true,
      ...(explain ? { explanations: reroute.explanations } : {}),
      ...(dryRun ? {
        state: clusterStateResponse(
          context.engine,
          context.cluster,
          new Set(["_all"]),
          undefined,
          false,
          reroute.assignments,
          reroute.primaryTerms,
        ),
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
    const selectors = (name: string): string[] => url.searchParams.getAll(name)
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
    const nodeFilter = parts.length === 4 ? parts[3]! : "*";
    const includeRemotes = queryBooleanParameter(url, "include_remotes", false);
    if (url.searchParams.has("timeout")) eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000);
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
    if (!body) throw badRequest("cluster settings request body must be an object");
    const unknownScope = Object.keys(body).find((key) => key !== "persistent" && key !== "transient");
    if (unknownScope) throw badRequest(`unknown cluster settings scope [${unknownScope}]`);
    const persistent = body.persistent === undefined ? undefined : asObject(body.persistent);
    const transient = body.transient === undefined ? undefined : asObject(body.transient);
    if (body.persistent !== undefined && !persistent) throw badRequest("[persistent] cluster settings must be an object");
    if (body.transient !== undefined && !transient) throw badRequest("[transient] cluster settings must be an object");
    if (!persistent && !transient) throw badRequest("cluster settings request requires [persistent] or [transient]");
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
    const nodes = context.cluster.nodes();
    const hasMaster = context.cluster.masterNodeId !== undefined && context.cluster.hasQuorum;
    const indexHealth = context.engine.health(parts[2], context.cluster.dataNodeCount);
    const health = {
      ...indexHealth,
      status: hasMaster ? indexHealth.status : "red",
      number_of_nodes: context.cluster.nodeCount,
      number_of_data_nodes: nodes.filter((node) => node.roles.some((role) => role === "data" || role.startsWith("data_"))).length,
    };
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
    const unknownMetric = requestedMetrics.find((metric) => !supportedMetrics.has(metric));
    if (unknownMetric) throw badRequest(`unknown cluster state metric [${unknownMetric}]`);
    if (parts.length > 4) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const requestedIndexPattern = parts[3];
    let indexPattern = requestedIndexPattern;
    let indices: ReturnType<ElasticsearchEngine["listIndices"]>;
    try {
      indices = context.engine.listIndices(indexPattern);
    } catch (error) {
      if (!(error instanceof ApiError) || error.statusCode !== 404 || url.searchParams.get("ignore_unavailable") !== "true") throw error;
      indexPattern = "__cluster_state_no_match__*";
      indices = [];
    }
    if (requestedIndexPattern && indices.length === 0 && url.searchParams.get("allow_no_indices") === "false") {
      throw notFound("index_not_found_exception", `no indices match [${requestedIndexPattern}]`);
    }
    sendJson(response, 200, clusterStateResponse(
      context.engine,
      context.cluster,
      new Set(requestedMetrics),
      indexPattern,
      url.searchParams.get("flat_settings") === "true",
    ));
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const patterns = (parts[2] ?? ".*").split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const expressions = patterns.map((pattern) => {
      try {
        return new RegExp(pattern);
      } catch {
        throw badRequest(`[circuit_breaker_patterns] contains invalid regular expression [${pattern}]`);
      }
    });
    const byteFactors: Record<string, number> = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3, tb: 1024 ** 4, pb: 1024 ** 5 };
    const requestedUnit = url.searchParams.get("bytes")?.toLowerCase();
    const byteFactor = requestedUnit === undefined ? undefined : byteFactors[requestedUnit];
    if (requestedUnit !== undefined && byteFactor === undefined) throw badRequest(`unknown byte unit [${requestedUnit}]`);
    const formatBytes = (bytes: number): string => {
      if (byteFactor !== undefined) return String(Math.floor(bytes / byteFactor));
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
    const rows = nodes.flatMap((node): Array<Record<string, string | null>> => {
      const metrics = node.metrics;
      if (!metrics || !expressions.some((expression) => expression.test("parent"))) return [];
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
    sendCatTable(response, url, rows,
      ["node_id", "node_name", "breaker", "limit", "limit_bytes", "estimated", "estimated_bytes", "tripped", "overhead"],
      { id: "node_id", nn: "node_name", br: "breaker", l: "limit", lb: "limit_bytes", e: "estimated", eb: "estimated_bytes", t: "tripped", o: "overhead" });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "thread_pool" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const patterns = (parts[2] ?? "*").split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const localOnly = queryBooleanParameter(url, "local", false);
    const selectedNodes = context.cluster.nodes().filter((node) => !localOnly || node.id === context.cluster.localNode.id);
    const activeTasks = trackedTasks(context).filter((task) => task.isRunning());
    const rows = selectedNodes.filter((node) => patterns.some((pattern) => globMatch(pattern, "typescript_async_tasks")))
      .map((node): Record<string, string | null> => {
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
    sendCatTable(response, url, rows,
      ["node_name", "node_id", "ephemeral_id", "pid", "host", "ip", "port", "name", "type", "active", "pool_size", "queue", "queue_size", "rejected", "largest", "completed", "core", "max", "size", "keep_alive"],
      {
        a: "active", c: "completed", cr: "core", eid: "ephemeral_id", h: "host", i: "ip", k: "keep_alive", l: "largest",
        mx: "max", id: "node_id", nn: "node_name", p: "pid", psz: "pool_size", po: "port", q: "queue", qs: "queue_size",
        r: "rejected", sz: "size", t: "type",
      }, ["node_name", "name", "active", "queue", "rejected"]);
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "ml" && method === "GET") {
    const allowNoMatch = queryBooleanParameter(url, "allow_no_match", true);
    if (parts[2] === "trained_models") {
      if (parts.length > 4) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      const selector = parts[3] ?? "_all";
      const models = context.engine.getMlTrainedModels(selector);
      if (models.length === 0 && !allowNoMatch) throw notFound("resource_not_found_exception", `no trained models match [${selector}]`);
      const rows = models.map((model): Record<string, string | null> => ({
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
      sendCatTable(response, url, rows,
        ["id", "model_id", "created_by", "create_time", "description", "license", "model_type", "operations", "version"],
        { i: "id", id: "id", mi: "model_id", modelId: "model_id", cb: "created_by", createdBy: "created_by", ct: "create_time",
          d: "description", l: "license", mt: "model_type", o: "operations", v: "version" },
        ["id", "model_id", "create_time", "model_type", "version"]);
      return;
    }
    if (parts[2] === "anomaly_detectors") {
      if (parts.length > 4) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      const selector = parts[3] ?? "_all";
      const jobs = context.engine.getMlAnomalyJobs(selector);
      if (jobs.length === 0 && !allowNoMatch) {
        throw notFound("resource_not_found_exception", `no anomaly detection jobs match [${selector}]`);
      }
      const now = Date.now();
      const rows = jobs.map((job): Record<string, string | null> => ({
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
      sendCatTable(response, url, rows,
        ["assignment_explanation", "buckets.count", "data.processed_records", "forecasts.total", "id", "model.bytes", "model.memory_status", "node.address", "node.ephemeral_id", "node.id", "node.name", "opened_time", "state"],
        {
          ae: "assignment_explanation", assignmentExplanation: "assignment_explanation", bc: "buckets.count", bucketsCount: "buckets.count",
          dpr: "data.processed_records", dataProcessedRecords: "data.processed_records", ft: "forecasts.total", forecastsTotal: "forecasts.total",
          mb: "model.bytes", modelBytes: "model.bytes", mms: "model.memory_status", modelMemoryStatus: "model.memory_status",
          na: "node.address", nodeAddress: "node.address", ne: "node.ephemeral_id", nodeEphemeralId: "node.ephemeral_id",
          ni: "node.id", nodeId: "node.id", nn: "node.name", nodeName: "node.name", ot: "opened_time", s: "state",
        }, ["buckets.count", "data.processed_records", "forecasts.total", "id", "model.bytes", "model.memory_status", "state"]);
      return;
    }
    if (parts[2] === "data_frame" && parts[3] === "analytics") {
      if (parts.length > 5) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      const selector = parts[4] ?? "_all";
      const jobs = context.engine.getMlDataFrameAnalytics(selector);
      if (jobs.length === 0 && !allowNoMatch) {
        throw notFound("resource_not_found_exception", `no data frame analytics jobs match [${selector}]`);
      }
      const rows = jobs.map((job): Record<string, string | null> => {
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
      sendCatTable(response, url, rows,
        ["id", "state", "analysis", "source_index", "destination_index", "data.documents_processed", "data.documents_indexed", "model.bytes", "progress", "node.id", "assignment_explanation"],
        {
          a: "analysis", analysis: "analysis", ae: "assignment_explanation", assignmentExplanation: "assignment_explanation",
          dp: "data.documents_processed", dataDocumentsProcessed: "data.documents_processed", di: "data.documents_indexed",
          dataDocumentsIndexed: "data.documents_indexed", d: "destination_index", destinationIndex: "destination_index",
          id: "id", mb: "model.bytes", modelBytes: "model.bytes", ni: "node.id", nodeId: "node.id", p: "progress",
          si: "source_index", sourceIndex: "source_index", s: "state",
        }, ["id", "state", "analysis", "source_index", "destination_index", "data.documents_processed", "data.documents_indexed", "model.bytes", "progress"]);
      return;
    }
    if (parts[2] === "datafeeds") {
      if (parts.length > 4) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      const selector = parts[3] ?? "_all";
      const datafeeds = context.engine.getMlDatafeeds(selector);
      if (datafeeds.length === 0 && !allowNoMatch) {
        throw notFound("resource_not_found_exception", `no datafeeds match [${selector}]`);
      }
      const rows = datafeeds.map((datafeed): Record<string, string | null> => {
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
      sendCatTable(response, url, rows,
        ["assignment_explanation", "buckets.count", "id", "node.address", "node.ephemeral_id", "node.id", "node.name", "search.bucket_avg", "search.count", "search.exp_avg_hour", "search.time", "state"],
        {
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const patterns = (parts[2] ?? "*").split(",").map((pattern) => pattern.trim()).filter(Boolean);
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
          if (!copy.node) continue;
          const allocation = nodeStats.get(copy.node.id);
          if (!allocation) continue;
          allocation.shards += 1;
          allocation.diskIndices += stats.storeBytes;
        }
      }
    }
    const byteUnits: Record<string, number> = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3, tb: 1024 ** 4, pb: 1024 ** 5 };
    const requestedUnit = (url.searchParams.get("bytes") ?? "b").toLowerCase();
    const byteFactor = byteUnits[requestedUnit];
    if (byteFactor === undefined) throw badRequest(`unknown byte unit [${requestedUnit}]`);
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
    sendCatTable(response, url, rows,
      ["node", "shards", "shards.undesired", "write_load.forecast", "disk.indices.forecast", "disk.indices", "disk.used", "disk.avail", "disk.total", "disk.percent", "host", "ip", "node.role"],
      {
        s: "shards", wlf: "write_load.forecast", writeLoadForecast: "write_load.forecast",
        dif: "disk.indices.forecast", diskIndicesForecast: "disk.indices.forecast",
        di: "disk.indices", diskIndices: "disk.indices", du: "disk.used", diskUsed: "disk.used",
        da: "disk.avail", diskAvail: "disk.avail", dt: "disk.total", diskTotal: "disk.total",
        dp: "disk.percent", diskPercent: "disk.percent", h: "host", n: "node", r: "node.role", role: "node.role", nodeRole: "node.role",
      }, ["node", "shards", "disk.indices", "disk.used", "disk.avail", "disk.total", "disk.percent", "host", "ip", "node.role"]);
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "nodeattrs" && method === "GET") {
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendCatTable(response, url, [], ["node", "id", "pid", "host", "ip", "port", "attr", "attr.name", "value", "attr.value"], {
      id: "id", nodeId: "id", p: "pid", h: "host", i: "ip", po: "port", "attr.name": "attr.name", "attr.value": "attr.value",
    }, ["node", "id", "pid", "host", "ip", "port", "attr", "value"]);
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "pending_tasks" && method === "GET") {
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendCatTable(response, url, [], ["insertOrder", "timeInQueue", "priority", "source"], {
      o: "insertOrder", t: "timeInQueue", p: "priority", s: "source",
    });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "plugins" && method === "GET") {
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendCatTable(response, url, [], ["id", "name", "component", "version", "description"], {
      n: "name", c: "component", v: "version", d: "description",
    });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "tasks" && method === "GET") {
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const now = Date.now();
    const tasks = trackedTasks(context, now);
    const rows = tasks.map((task): Record<string, string | null> => {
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
    sendCatTable(response, url, filteredRows,
      ["id", "action", "task_id", "parent_task_id", "type", "start_time", "timestamp", "hms", "running_time_ns", "time", "running_time", "node_id", "ip", "port", "node", "version", "x_opaque_id"],
      {
        ac: "action", ti: "task_id", pti: "parent_task_id", ty: "type", start: "start_time", ts: "timestamp", hhmmss: "hms",
        ni: "node_id", i: "ip", po: "port", n: "node", v: "version", x: "x_opaque_id",
      }, ["id", "action", "task_id", "parent_task_id", "type", "start_time", "timestamp", "running_time", "node_id", "ip", "port", "node"]);
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "fielddata" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendCatTable(response, url, [], ["id", "host", "ip", "node", "field", "size"], {
      h: "host", n: "node", f: "field", s: "size",
    });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "recovery" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const rows = shardRecoveryStatuses(context, parts[2]).map((status): Record<string, string | null> => {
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendCatTable(response, url, [], [
      "index", "shard", "prirep", "ip", "segment", "generation", "docs.count", "docs.deleted", "size", "size.memory",
      "committed", "searchable", "version", "compound", "id",
    ], {
      i: "index", s: "shard", p: "prirep", pr: "prirep", primaryOrReplica: "prirep",
    });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "count" && (method === "GET" || method === "POST")) {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const repositories = Object.entries(context.snapshots.getRepositories()).map(([id, repository]) => ({ id, type: repository.type }));
    sendCatTable(response, url, repositories, ["id", "type"], { i: "id", t: "type" });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "snapshots" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
    if (parts.length !== 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const masterId = context.cluster.masterNodeId;
    const master = masterId ? context.cluster.nodeById(masterId) : undefined;
    if (!master) throw new ApiError(503, "master_not_discovered_exception", "no elected cluster coordinator is available");
    sendCatTable(response, url, [{ id: master.id, host: master.host, ip: master.ip, node: master.name }], ["id", "host", "ip", "node"], {
      h: "host", n: "node",
    });
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "indices" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const pattern = parts[2] ?? url.searchParams.get("index") ?? undefined;
    const indices = context.engine.listIndices(pattern).map((metadata) => ({
      health: context.engine.health(metadata.name, context.cluster.dataNodeCount).status,
      status: metadata.state,
      index: metadata.name,
      uuid: metadata.createdAt,
      pri: context.engine.shardCount(metadata.name),
      rep: Number(metadata.settings["index.number_of_replicas"] ?? 1),
      "docs.count": context.engine.count(metadata.name),
      "store.size": "0b",
    }));
    if (url.searchParams.get("format") === "json") sendJson(response, 200, indices);
    else sendText(response, 200, indices.map((item) => `${item.health} ${item.status} ${item.index} ${item.pri} ${item.rep} ${item["docs.count"]} ${item["store.size"]}`).join("\n") + (indices.length ? "\n" : ""));
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "shards" && method === "GET") {
    if (parts.length > 3) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const pattern = parts[2] ?? url.searchParams.get("index") ?? undefined;
    const selectedIndices = context.engine.listIndices(pattern);
    const allocationPlan = shardAllocationPlan(context.engine, context.cluster);
    const rows = selectedIndices.flatMap((metadata) => {
      const copies = allocationPlan.get(metadata.name);
      if (!copies) return [];
      return [...copies.values()].flatMap((shardCopies) => shardCopies.map((copy) => {
        const stats = copy.node ? context.engine.shardStats(metadata.name, copy.shard) : undefined;
        return {
          index: metadata.name,
          shard: copy.shard,
          prirep: copy.primary ? "p" : "r",
          state: copy.state,
          docs: stats?.documentCount ?? 0,
          store: `${stats?.storeBytes ?? 0}b`,
          ip: copy.node?.ip ?? null,
          id: copy.node?.id ?? null,
          node: copy.node?.name ?? null,
          "unassigned.reason": copy.unassignedReason ?? null,
        };
      }));
    });
    const aliases: Record<string, string> = {
      i: "index", idx: "index", s: "shard", sh: "shard", pr: "prirep", p: "prirep",
      st: "state", d: "docs", dc: "docs", sto: "store", n: "node", ur: "unassigned.reason",
    };
    const availableColumns = ["index", "shard", "prirep", "state", "docs", "store", "ip", "id", "node", "unassigned.reason"];
    const requestedColumns = url.searchParams.get("h")?.split(",").map((column) => column.trim()).filter(Boolean)
      ?? ["index", "shard", "prirep", "state", "docs", "store", "ip", "id", "node"];
    const columns = requestedColumns.map((column) => aliases[column] ?? column);
    const unknownColumn = columns.find((column) => !availableColumns.includes(column));
    if (unknownColumn) throw badRequest(`unknown column [${unknownColumn}]`);
    const projectedRows = rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column as keyof typeof row]])));
    if (url.searchParams.get("format") === "json") sendJson(response, 200, projectedRows);
    else {
      const output = projectedRows.map((row) => columns.map((column) => String(row[column] ?? "-")).join(" "));
      if (url.searchParams.has("v") && url.searchParams.get("v") !== "false") output.unshift(columns.join(" "));
      sendText(response, 200, output.length ? `${output.join("\n")}\n` : "");
    }
    return;
  }
  if (parts[0] === "_cat" && parts[1] === "health" && method === "GET") {
    const nodes = context.cluster.nodes();
    const health = context.engine.health(undefined, context.cluster.dataNodeCount);
    const status = context.cluster.masterNodeId === undefined || !context.cluster.hasQuorum ? "red" : health.status;
    sendText(response, 200, `${Date.now()} ${health.cluster_name} ${status} ${nodes.length} ${health.active_primary_shards}\n`);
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
    const rows = nodes.map((node) => catNodeRow(node, masterNodeId, fullId));
    const sort = url.searchParams.get("s");
    if (sort) {
      const sortColumns = sort.split(",").map((raw) => {
        const [name = "", direction] = raw.trim().split(":", 2);
        const column = catNodeColumnAliases[name] ?? name;
        if (!Object.hasOwn(rows[0] ?? {}, column)) throw badRequest(`unknown sort column [${name}]`);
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
            : leftValue.localeCompare(rightValue);
          if (order !== 0) return order * direction;
        }
        return 0;
      });
    }
    if (url.searchParams.get("format") === "json") {
      sendJson(response, 200, rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null]))));
    } else {
      const output = rows.map((row) => columns.map((column) => row[column] ?? "-").join(" "));
      if (url.searchParams.get("v") === "true") output.unshift(columns.join(" "));
      sendText(response, 200, output.join("\n") + (output.length ? "\n" : ""));
    }
    return;
  }
  if (parts[0] === "_nodes" && parts.at(-1) === "reload_secure_settings" && method === "POST") {
    if (parts.length !== 2 && parts.length !== 3) {
      throw notFound("no_handler_found_exception", "no handler found for " + method + " " + url.pathname);
    }
    const nodeFilter = parts.length === 2 ? "*" : parts[1]!;
    const rawBody = await readJson(request, context.maxRequestBytes);
    const body = rawBody === undefined ? {} : asObject(rawBody);
    if (!body) throw badRequest("secure settings reload request body must be an object");
    const unknownField = Object.keys(body).find((field) => field !== "secure_settings_password");
    if (unknownField) throw badRequest("secure settings reload does not support [" + unknownField + "]");
    if (body.secure_settings_password !== undefined && typeof body.secure_settings_password !== "string") {
      throw badRequest("[secure_settings_password] must be a string");
    }
    const password = typeof body.secure_settings_password === "string" ? body.secure_settings_password : "";
    const nodeSelectors = nodeFilter.split(",").map((selector) =>
      selector === "_master" ? context.cluster.masterNodeId ?? selector : selector);
    const selectedNodes = context.cluster.nodes(nodeSelectors.join(","));
    const selectsAllNodes = parts.length === 2 || nodeFilter.split(",").some((selector) => selector === "*" || selector === "_all");
    if ((selectsAllNodes || selectedNodes.length > 1) && !context.interNodeTlsEnabled) {
      throw badRequest("cluster-wide secure settings reload requires encrypted inter-node communications");
    }
    const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
    const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
    const requestBody = body.secure_settings_password === undefined ? {} : { secure_settings_password: password };
    const nodeResponses: Record<string, Record<string, unknown>> = {};
    const failures: Array<Record<string, unknown>> = [];
    await Promise.all(selectedNodes.map(async (node) => {
      let nodeResponse: Record<string, unknown>;
      if (node.id === context.cluster.localNode.id) {
        nodeResponse = await reloadSecureSettingsOnLocalNode(context, password);
      } else if (!node.httpTls) {
        nodeResponse = {
          name: node.name,
          reload_exception: {
            type: "exception",
            reason: "secure settings password forwarding requires HTTP TLS on the target node",
          },
        };
      } else {
        try {
          const remotePath = "/_nodes/_local/reload_secure_settings" + url.search;
          const remote = await requestNodeJson(node, remotePath, internalToken, timeoutMilliseconds, "POST", requestBody);
          const remoteNodes = asObject(remote.nodes);
          const remoteNode = asObject(remoteNodes?.[node.id]);
          if (!remoteNode) throw new Error("remote node response did not include the requested node");
          nodeResponse = remoteNode;
        } catch (error) {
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
    if (metricSegments.length > 2) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const metricNames = new Set([
      "_all", "_none", "indices", "os", "process", "jvm", "thread_pool", "fs", "transport", "http", "breaker",
      "script", "discovery", "ingest", "adaptive_selection", "script_cache", "indexing_pressure", "repositories", "allocations",
    ]);
    const requestedMetrics = new Set((metricSegments[0] ?? "_all").split(",").filter(Boolean));
    const unknownMetric = [...requestedMetrics].find((metric) => !metricNames.has(metric));
    if (unknownMetric) throw badRequest(`unknown node stats metric [${unknownMetric}]`);
    const indexMetricNames = new Set([
      "_all", "store", "indexing", "get", "search", "merge", "flush", "refresh", "query_cache", "fielddata", "docs",
      "warmer", "completion", "segments", "translog", "request_cache", "recovery", "bulk", "shard_stats", "mappings",
      "dense_vector", "sparse_vector",
    ]);
    const indexMetrics = new Set((metricSegments[1] ?? "_all").split(",").filter(Boolean));
    const unknownIndexMetric = [...indexMetrics].find((metric) => !indexMetricNames.has(metric));
    if (unknownIndexMetric) throw badRequest(`unknown index stats metric [${unknownIndexMetric}]`);
    if (metricSegments.length === 2 && !requestedMetrics.has("_all") && !requestedMetrics.has("indices")) {
      throw badRequest("an index stats metric requires the [indices] node stats metric");
    }
    const level = url.searchParams.get("level") ?? "node";
    if (level !== "node" && level !== "indices" && level !== "shards") throw badRequest("node stats [level] must be [node], [indices], or [shards]");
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
    const nodeFilter = parts[1]!;
    const maxArchiveVersion = method === "DELETE" ? Number(parts[3]) : undefined;
    if (maxArchiveVersion !== undefined && (!Number.isSafeInteger(maxArchiveVersion) || maxArchiveVersion < 0)) {
      throw badRequest(`node repositories metering [max_archive_version] must be a non-negative integer`);
    }
    const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
    const nodes = context.cluster.nodes(nodeFilter);
    const repositoryRecords: Record<string, unknown> = {};
    const failures: Array<{ node_id: string; node: string; reason: string }> = [];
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
        if (!remoteRecords) throw new Error("remote repository metering response did not include node records");
        Object.assign(repositoryRecords, remoteRecords);
      } catch (error) {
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
    if (unknownMetric) throw badRequest(`unknown node usage metric [${unknownMetric}]`);
    if (requestedMetrics.size === 0) throw badRequest("node usage metric must not be empty");
    const includeRestActions = requestedMetrics.has("_all") || requestedMetrics.has("rest_actions");
    const includeAggregations = requestedMetrics.has("_all") || requestedMetrics.has("aggregations");
    const timeoutMilliseconds = nodesApiTimeoutMilliseconds(url);
    const nodes = context.cluster.nodes(nodeFilter);
    const nodeResponses: Record<string, unknown> = {};
    const failures: Array<{ node_id: string; node: string; reason: string }> = [];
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
        if (!asObject(remoteNode)) throw new Error("remote node usage response did not include the requested node");
        nodeResponses[node.id] = remoteNode;
      } catch (error) {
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
    const nodeFilter = parts.length === 2 ? "*" : parts[1]!;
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
        } catch (error) {
          const reason = error instanceof Error ? error.message : String(error);
          return `::: {${node.name}}{${node.id}}{${node.host}}{${node.ip}}{${node.transportAddress}}{${node.roles.join("")}}{9.6.0}\nFailed to sample hot threads: ${reason}\n`;
        }
      }
      try {
        const remotePath = `/_nodes/${encodeURIComponent(node.id)}/hot_threads${url.search}`;
        const internalToken = context.securityEnabled ? context.engine.getSecurityInternalToken() : undefined;
        return await requestNodeHotThreads(node, remotePath, internalToken, timeoutMilliseconds);
      } catch (error) {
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
    if (parts.length === 3 && method === "PUT") {
      await context.engine.putLogstashPipeline(third!, await readJson(request, context.maxRequestBytes));
      sendJson(response, 200, {});
      return;
    }
    if (parts.length === 3 && method === "DELETE") {
      await context.engine.deleteLogstashPipeline(third!);
      sendJson(response, 200, {});
      return;
    }
  }

  if (first === "_text_structure" && second === "test_grok_pattern" && (method === "GET" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes));
    if (typeof body?.grok_pattern !== "string" || !Array.isArray(body.text) || !body.text.every((line) => typeof line === "string")) {
      throw badRequest("request body must contain [grok_pattern] and a [text] array of strings");
    }
    const matches = body.text.map((line) => {
      const result = matchGrokPattern(body.grok_pattern as string, line as string);
      return result ? { matched: true, fields: result.fields } : { matched: false };
    });
    sendJson(response, 200, { matches });
    return;
  }

  if (first === "_text_structure" && second === "find_field_structure" && parts.length === 2 && method === "GET") {
    const index = url.searchParams.get("index");
    const field = url.searchParams.get("field");
    if (!index) throw badRequest("query parameter [index] is required");
    if (!field) throw badRequest("query parameter [field] is required");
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
    if (!body || !Array.isArray(body.messages)) throw badRequest("request body must contain a [messages] array");
    textStructureDuration(url);
    sendJson(response, 200, structureMessages(body.messages, textStructureOptions(url)));
    return;
  }

  if (first === "_text_structure" && second === "find_structure" && parts.length === 2 && method === "POST") {
    const bodyBytes = await readBody(request, context.maxRequestBytes);
    if (bodyBytes.length === 0) throw badRequest("request body must contain text to analyze");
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
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawText) as unknown;
    } catch {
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
    if (!body || !Array.isArray(body.docs)) throw badRequest("request body must contain a [docs] array");
    const docs = body.docs.map((doc, index) => {
      const value = asObject(doc);
      if (!value) throw badRequest(`document [${index}] must be an object`);
      return value;
    });
    const objectMap = (name: string): Record<string, unknown> | undefined => {
      if (body[name] === undefined) return undefined;
      const value = asObject(body[name]);
      if (!value) throw badRequest(`[${name}] must be an object`);
      return value;
    };
    const mergeType = url.searchParams.get("merge_type") ?? "index";
    if (mergeType !== "index" && mergeType !== "template") throw badRequest("[merge_type] must be [index] or [template]");
    const pipelineSubstitutions = objectMap("pipeline_substitutions") as Record<string, IngestPipelineDefinition> | undefined;
    const indexTemplateSubstitutions = objectMap("index_template_substitutions") as Record<string, IndexTemplateDefinition> | undefined;
    const componentTemplateSubstitutions = objectMap("component_template_substitutions") as Record<string, ComponentTemplateDefinition> | undefined;
    const mappingAdditionValue = body.mapping_addition;
    const mappingAddition = mappingAdditionValue === undefined ? undefined : asObject(mappingAdditionValue);
    if (mappingAdditionValue !== undefined && !mappingAddition) throw badRequest("[mapping_addition] must be an object");
    const docsResult = context.engine.simulateIngest(docs, {
      ...(index === undefined ? {} : { index }),
      ...(url.searchParams.has("pipeline") ? { pipeline: url.searchParams.get("pipeline")! } : {}),
      ...(pipelineSubstitutions ? { pipelineSubstitutions } : {}),
      ...(indexTemplateSubstitutions ? { indexTemplateSubstitutions } : {}),
      ...(componentTemplateSubstitutions ? { componentTemplateSubstitutions } : {}),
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
      const definition = asObject(body.pipeline) as unknown as IngestPipelineDefinition | undefined;
      const docs = Array.isArray(body.docs) ? body.docs.map((doc) => asObject(doc) ?? {}) : [];
      sendJson(response, 200, { docs: context.engine.simulateIngestPipeline(simulationId, definition, docs) });
      return;
    }
    if (method === "GET") {
      sendJson(response, 200, context.engine.getIngestPipelines(third));
      return;
    }
    if (third && (method === "PUT" || method === "POST")) {
      const pipeline = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      await context.engine.putIngestPipeline(third, pipeline as unknown as IngestPipelineDefinition);
      sendJson(response, 200, { acknowledged: true });
      return;
    }
    if (third && method === "DELETE") {
      const pipelines = context.engine.getIngestPipelines(third);
      for (const name of Object.keys(pipelines)) await context.engine.deleteIngestPipeline(name);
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
    const defaultRollover = parseDataStreamRolloverConditions(
      context.engine.getEffectiveClusterSetting("cluster.lifecycle.default.rollover"),
    );
    const defaultRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.default");
    const maxRetention = context.engine.getEffectiveClusterSetting("data_streams.lifecycle.retention.max");
    const indices: Record<string, Record<string, unknown>> = {};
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
      let lifecycle: Record<string, unknown> | undefined = configuredLifecycle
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
      } else if (managedByLifecycle) {
        result.managed_by = "Data stream lifecycle";
        if (typeof policy === "string" && policy.length > 0) result.ilm_policy = policy;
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
      } else {
        result.unmanaged_reason = !stream
          ? "index is not part of a data stream"
          : managedByIlm
            ? "index is managed by index lifecycle management"
            : configuredLifecycle?.enabled === false
            ? "data stream lifecycle is disabled"
            : "data stream lifecycle is not enabled";
      }
      if (lifecycle) result.lifecycle = lifecycle;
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
      } else {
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
      } else {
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
      } else if (method === "PUT") {
        const options = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        await context.engine.updateDataStreamConfiguration(second, { options });
        sendJson(response, 200, { acknowledged: true });
      } else if (method === "DELETE") {
        await context.engine.updateDataStreamConfiguration(second, { options: null });
        sendJson(response, 200, { acknowledged: true });
      } else throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
            const lifecycle = dataStreamLifecycleResponse(
              stream.lifecycle,
              defaultRetention,
              maxRetention,
              stream.name.startsWith("."),
            );
            if (stream.lifecycle === undefined) lifecycle.enabled = minimumLifecycleEnabled;
            if (rolloverDefaults && lifecycle.enabled !== false) {
              lifecycle.rollover = dataStreamRolloverConditionsForExplain(rolloverDefaults);
            }
            return { name: stream.name, lifecycle };
          }),
          global_retention: globalRetentionResponse(defaultRetention, maxRetention),
        });
      } else if (method === "PUT") {
        const lifecycle = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        await context.engine.updateDataStreamConfiguration(second, { lifecycle });
        sendJson(response, 200, { acknowledged: true });
      } else if (method === "DELETE") {
        await context.engine.updateDataStreamConfiguration(second, { lifecycle: null });
        sendJson(response, 200, { acknowledged: true });
      } else throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      return;
    }
    if (method === "GET") {
      const streams = context.engine.getDataStreams(second);
      sendJson(response, 200, {
        data_streams: streams.map((stream) => {
          const backing = stream.indices.map((index) => context.engine.getIndex(index));
          const latest = backing.at(-1)!;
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
      for (const stream of streams) await context.engine.deleteDataStream(stream.name);
      sendJson(response, 200, { acknowledged: true });
      return;
    }
  }
  if (first && second === "_rollover" && method === "POST") {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const dryRun = url.searchParams.get("dry_run") === "true";
    const conditions = asObject(body.conditions) ?? {};
    const result = context.engine.isDataStream(first)
      ? await context.engine.rolloverDataStream(first, third, dryRun, conditions)
      : await context.engine.rolloverAlias(first, third, dryRun, conditions);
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
    if (!search) throw notFound("resource_not_found_exception", `SQL async search [${fourth}] not found`);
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
    if (!search) throw notFound("resource_not_found_exception", `SQL async search [${third}] not found`);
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
    if (typeof query !== "string" || query.length === 0) throw badRequest("SQL translate request requires a [query]");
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
    if (typeof body.cursor !== "string" || body.cursor.length === 0) throw badRequest("SQL close request requires a [cursor]");
    const cursor = context.sqlCursors.get(body.cursor);
    if (cursor) assertSqlSearchAccess(context, principal, cursor.ownerUsername);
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
    if (method !== "POST") throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const templateBody = asObject(body.template) ?? {};
    const patterns = Array.isArray(templateBody.index_patterns) ? templateBody.index_patterns : [];
    const indexName = second === "_simulate_index" ? String(third ?? "") : String(patterns[0] ?? "simulate-index");
    const templateName = second === "_simulate" && third ? third : undefined;
    const definition = context.engine.simulateIndexTemplate(indexName, templateName, asObject(templateBody) as IndexDefinition | undefined);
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
      } catch (error) {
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
      } catch (error) {
        response.statusCode = error instanceof ApiError ? error.statusCode : 500;
      }
      response.setHeader("x-elastic-product", "Elasticsearch");
      response.end();
      return;
    }
    if (second && (method === "PUT" || method === "POST")) {
      const body = asObject(await readJson(request, context.maxRequestBytes));
      if (!body) throw badRequest("legacy index template body must be an object");
      const rawOrder = url.searchParams.get("order");
      const order = rawOrder === null ? undefined : Number(rawOrder);
      await context.engine.putLegacyIndexTemplate(second, body as unknown as LegacyIndexTemplateDefinition, {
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
      } catch (error) {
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
    sendJson(response, 200, searchShardsResponse(
      context.engine,
      context.cluster,
      first === "_search_shards" ? undefined : first,
      url.searchParams.get("routing") ?? undefined,
    ));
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
    const docs: unknown[] = [];
    for (const rawDoc of rawDocs) {
      const item = asObject(rawDoc) ?? {};
      const indexName = String(item._index ?? defaultIndex ?? body.index ?? url.searchParams.get("index") ?? "");
      const rawId = item._id ?? item.id;
      const id = rawId === undefined ? undefined : String(rawId);
      try {
        if (!indexName) throw badRequest("multi-term-vectors document requires an index");
        const options = parseTermVectorOptions({ ...body, ...item }, url);
        const artificialDocument = asObject(item.doc) as DocumentSource | undefined;
        docs.push(context.engine.getTermVectors(indexName, id, artificialDocument, { ...sharedOptions, ...options }));
      } catch (error) {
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
    const artificialDocument = asObject(body.doc) as DocumentSource | undefined;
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
      : first!;
    const manualSlice = manualByQuerySlice(body.slice);
    if (manualSlice && url.searchParams.has("slices")) {
      throw badRequest("[slice] cannot be combined with [slices]");
    }
    const slices = manualSlice ? 1 : byQuerySliceCount(context, indexPattern, url);
    const partial = asObject(body.doc) ?? {};
    if (operation === "update" && body.script !== undefined && body.doc !== undefined) {
      throw badRequest("update-by-query cannot specify both [script] and [doc]");
    }
    const script = operation === "update" && body.script !== undefined
      ? resolvePainlessUpdateScript(context.engine, body.script)
      : undefined;
    const conflicts = url.searchParams.get("conflicts") ?? "abort";
    if (conflicts !== "abort" && conflicts !== "proceed") throw badRequest("[conflicts] must be [abort] or [proceed]");
    const requestsPerSecond = reindexRequestsPerSecond(url);
    const scrollSizeValue = url.searchParams.get("scroll_size");
    const scrollSize = scrollSizeValue === null ? 1_000 : Number(scrollSizeValue);
    if (!Number.isSafeInteger(scrollSize) || scrollSize < 1) throw badRequest("[scroll_size] must be a positive integer");
    const maxDocsValue = url.searchParams.has("max_docs") ? url.searchParams.get("max_docs") : body.max_docs;
    const maxDocs = maxDocsValue === undefined ? Number.MAX_SAFE_INTEGER : Number(maxDocsValue);
    if (maxDocsValue === null || typeof maxDocsValue === "string" && !maxDocsValue.trim()
      || !Number.isSafeInteger(maxDocs) || maxDocs < 0) {
      throw badRequest("[max_docs] must be a non-negative integer");
    }
    const query = parseSearchRequest(body, url).query ?? { match_all: {} };
    const matchingDocuments = context.engine.documentsMatchingQuery(
      indexPattern,
      query,
      url.searchParams.get("routing") ?? undefined,
    );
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
    if (slices > 1) createByQuerySliceTasks(context, task, slices);
    context.byQueryTasks.set(task.id, task);
    if (!waitForCompletion) {
      void runByQueryTask(context, task);
      sendJson(response, 200, { task: task.taskId });
      return;
    }
    await runByQueryTask(context, task);
    if (task.error) throw new ApiError(500, task.error.type, task.error.reason);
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
      if (!task) throw notFound("resource_not_found_exception", `Reindex operation [${second}] not found`);
    }
    if (queryBooleanParameter(url, "wait_for_completion", false)) {
      const taskSnapshot = trackedTasks(context, Date.now(), true).find((candidate) => candidate.taskId === task.taskId);
      if (taskSnapshot) await waitForTasks([taskSnapshot], eqlDurationMilliseconds(url.searchParams.get("timeout"), 30_000));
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
    if (!task?.running) throw notFound("resource_not_found_exception", `reindex task [${second}] either not found or completed`);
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
    if (!task?.running) throw notFound("task_not_found_exception", `reindex task [${second}] was not found or has completed`);
    task.progress.requests_per_second = requestsPerSecond;
    signalReindexTaskThrottleWaiters(task);
    sendJson(response, 200, reindexRethrottleResponse(context, task, groupBy));
    return;
  }
  if (first === "_reindex" && method === "POST" && parts.length === 1) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const requestsPerSecond = reindexRequestsPerSecond(url);
    const source = asObject(body.source) ?? {};
    const destination = asObject(body.dest) ?? {};
    const sourceIndex = Array.isArray(source.index) ? source.index.map(String).join(",") : String(source.index ?? "");
    const destinationIndex = String(destination.index ?? "");
    if (!sourceIndex || !destinationIndex) throw badRequest("reindex requires source.index and dest.index");
    const opType = destination.op_type === "create" ? "create" : "index";
    const waitForCompletion = queryBooleanParameter(url, "wait_for_completion", true);
    const documents = context.engine.documentsMatchingQuery(sourceIndex, source.query ?? { match_all: {} });
    if (documents.length > 0 && !context.engine.documentWriteShard(destinationIndex, documents[0]!._id, documents[0]!._routing) && !context.engine.isDataStream(destinationIndex)) {
      await context.engine.createIndex(destinationIndex);
    }
    const task = createReindexTask(
      context,
      sourceIndex,
      destinationIndex,
      documents,
      opType,
      requestsPerSecond,
      !waitForCompletion,
      destination.pipeline === undefined ? undefined : String(destination.pipeline),
    );
    context.reindexTasks.set(task.id, task);
    if (!waitForCompletion) {
      void runReindexTask(context, task);
      sendJson(response, 200, { task: task.taskId });
      return;
    }
    await runReindexTask(context, task);
    if (task.error) throw new ApiError(500, task.error.type, task.error.reason);
    sendJson(response, 200, task.result ?? {});
    return;
  }
  if (first && second === "_explain" && third && (method === "GET" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const query = body.query ?? { match_all: {} };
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
    const mappings = context.engine.getMappings(indexPattern);
    const body = method === "GET" ? {} : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const requestedFields = Array.isArray(body.fields) ? body.fields.map(String) : ["*"];
    const fields: Record<string, Record<string, unknown>> = {};
    for (const [indexName, raw] of Object.entries(mappings)) {
      const mapping = asObject(asObject(raw)?.mappings)?.properties;
      for (const item of mappingFields({ properties: mapping })) {
        if (!requestedFields.some((pattern) => new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`).test(item.name))) continue;
        const field = fields[item.name] ?? {};
        const previous = asObject(field[item.type]) ?? { type: item.type, searchable: true, aggregatable: item.type !== "text" };
        const indices = Array.isArray(previous.indices) ? previous.indices : [];
        previous.indices = [...indices, indexName];
        field[item.type] = previous;
        fields[item.name] = field;
      }
    }
    sendJson(response, 200, { fields });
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
    const result = await context.engine.reloadSearchAnalyzers(
      first,
      eligibleDataNodes(context.engine, context.cluster).map((node) => node.id),
      { allowNoIndices, ignoreUnavailable, expandWildcards },
    );
    sendJson(response, 200, result);
    return;
  }
  if ((first === "_analyze" || second === "_analyze") && (method === "GET" || method === "POST")) {
    const textParameters = url.searchParams.getAll("text");
    const filterParameters = url.searchParams.getAll("filter");
    const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
      ? {
        text: textParameters.length > 1 ? textParameters : textParameters[0] ?? "",
        ...(url.searchParams.has("analyzer") ? { analyzer: url.searchParams.get("analyzer")! } : {}),
        ...(url.searchParams.has("tokenizer") ? { tokenizer: url.searchParams.get("tokenizer")! } : {}),
        ...(url.searchParams.has("field") ? { field: url.searchParams.get("field")! } : {}),
        ...(filterParameters.length > 0 ? { filter: filterParameters } : {}),
      }
      : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const metadata = second ? context.engine.listIndices(first)[0] : undefined;
    const field = typeof body.field === "string" ? mappedField(metadata?.mappings, body.field) : undefined;
    const analyzer = String(body.analyzer ?? body.tokenizer ?? field?.search_analyzer ?? field?.analyzer ?? (field?.type === "keyword" ? "keyword" : "standard"));
    const texts = Array.isArray(body.text) ? body.text.map(String) : [String(body.text ?? "")];
    const tokens = texts.flatMap((text) => analyzedTokens(
      text,
      analyzer,
      body.filter,
      metadata?.settings,
      context.engine.getSynonymSetDefinitions(metadata?.name),
    ));
    sendJson(response, 200, { tokens });
    return;
  }
  if ((first === "_validate" && second === "query") || (second === "_validate" && third === "query")) {
    if (method !== "GET" && method !== "POST") throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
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
    const fieldExpression = (first === "_mapping" ? third : fourth)!;
    const fieldPatterns = fieldExpression.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    if (fieldPatterns.length === 0) throw badRequest("at least one field is required");
    const responseBody: Record<string, unknown> = {};
    for (const [indexName, rawIndexMapping] of Object.entries(context.engine.getMappings(indexPattern))) {
      const indexMapping = asObject(asObject(rawIndexMapping)?.mappings) ?? {};
      const definitions = mappingFieldEntries(indexMapping);
      const fields: Record<string, unknown> = {};
      for (const definition of definitions) {
        if (!fieldPatterns.some((pattern) => globMatch(pattern, definition.name))) continue;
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
    const indexNames = resolveFieldUsageIndexNames(context, first, url);
    const result = context.engine.getFieldUsageStats(
      indexNames,
      context.cluster.localNode.id,
      url.searchParams.get("fields") ?? undefined,
    );
    sendJson(response, 200, { _shards: result._shards, ...result.indices });
    return;
  }
  if ((first === "_mapping" || second === "_mapping") && (method === "GET" || method === "PUT" || method === "POST")) {
    const indexPattern = first === "_mapping" ? second : first;
    if (method === "GET") sendJson(response, 200, context.engine.getMappings(indexPattern));
    else {
      if (!indexPattern) throw badRequest("an index is required to update mappings");
      const mapping = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      await context.engine.putMapping(indexPattern, mapping);
      sendJson(response, 200, { acknowledged: true });
    }
    return;
  }
  if (first && (second === "_open" || second === "_close") && method === "POST") {
    const indices = context.engine.listIndices(first);
    for (const metadata of indices) {
      if (second === "_close") await context.engine.closeIndex(metadata.name);
      else await context.engine.openIndex(metadata.name);
    }
    sendJson(response, 200, { acknowledged: true, shards_acknowledged: true });
    return;
  }
  if ((first === "_flush" || second === "_flush") && (method === "GET" || method === "POST")) {
    const indexPattern = first === "_flush" ? undefined : first;
    const result = await flushAllocatedShardCopies(
      context,
      indexPattern,
      url.searchParams.get("force") !== "false",
      url.searchParams.get("allow_no_indices") !== "false",
      request.headers[LOCAL_SHARD_REQUEST_HEADER] === "1",
    );
    sendJson(response, 200, { _shards: result });
    return;
  }
  if ((first === "_forcemerge" || second === "_forcemerge") && method === "POST") {
    const indexPattern = first === "_forcemerge" ? undefined : first;
    const count = context.engine.shardCount(indexPattern);
    sendJson(response, 200, { _shards: { total: count, successful: count, failed: 0 } });
    return;
  }
  if ((first === "_cache" && second === "clear") || (second === "_cache" && third === "clear")) {
    if (method !== "POST") throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    sendJson(response, 200, { _shards: { total: 0, successful: 0, failed: 0 }, _nodes: { total: 1, successful: 1, failed: 0 } });
    return;
  }
  if (first && (second === "_stats" || (second === "_stats" && third)) || first === "_stats") {
    if (method !== "GET") throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
    const indexPattern = first === "_stats" ? undefined : first;
    const indices = context.engine.indexStats(indexPattern);
    const shards = context.engine.shardCount(indexPattern);
    const statsLevel = url.searchParams.get("level") ?? "indices";
    if (!["cluster", "indices", "shards"].includes(statsLevel)) throw badRequest("[level] must be [cluster], [indices], or [shards]");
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
    const selected = new Map<string, IndexMetadata>();
    for (const expression of first.split(",").map((value) => value.trim()).filter(Boolean)) {
      let matches: IndexMetadata[];
      try {
        matches = context.engine.listIndices(expression);
      } catch (error) {
        if (ignoreUnavailable && error instanceof ApiError && error.statusCode === 404) continue;
        throw error;
      }
      const isWildcard = /[*?]/.test(expression) || expression === "_all";
      let includedForExpression = false;
      if (isWildcard && matches.length === 0 && !allowNoIndices) {
        throw notFound("index_not_found_exception", `no indices match [${expression}]`);
      }
      if (wildcardOptions.includes("none") && isWildcard) throw badRequest("wildcard expressions are not allowed when [expand_wildcards=none]");
      for (const metadata of matches) {
        const isHidden = metadata.settings["index.hidden"] === true || metadata.settings["index.hidden"] === "true"
          || asObject(metadata.settings.index)?.hidden === true || asObject(metadata.settings.index)?.hidden === "true";
        if (isWildcard && isHidden && !wildcardOptions.includes("hidden") && !wildcardOptions.includes("all")) continue;
        if (metadata.state === "closed") {
          if (isWildcard && !wildcardOptions.includes("closed") && !wildcardOptions.includes("all")) continue;
          if (!ignoreUnavailable) throw new ApiError(400, "index_closed_exception", `index [${metadata.name}] is closed`);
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
    const indices = context.engine.listIndices(indexPattern);
    const segmentStats = Object.fromEntries(indices.map((metadata) => [metadata.name, {
      shards: Object.fromEntries(Array.from({ length: context.engine.shardCount(metadata.name) }, (_, id) => [String(id), [{
          routing: { state: "STARTED", primary: true, node: "local" },
          num_committed_segments: 1,
          num_search_segments: 1,
          segments: {},
        }]])),
    }]));
    sendJson(response, 200, {
      _shards: { total: context.engine.shardCount(indexPattern), successful: context.engine.shardCount(indexPattern), failed: 0 },
      indices: segmentStats,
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
    const indices = await context.engine.updateIndexBlock(
      first,
      third,
      blocked,
      booleanParameter(url, "allow_no_indices", true),
    );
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
      sendJson(response, 200, indexSettingsResponse(
        context.engine,
        indexPattern,
        settingPattern,
        booleanParameter(url, "flat_settings", false),
      ));
    }
    else {
      if (third !== undefined) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
      const settings = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
      const target = indexPattern ?? "*";
      await context.engine.putSettings(target, settings);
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
    let result: Record<string, unknown>;
    if (method === "DELETE") {
      result = await context.engine.updateAliases([{ action: "remove", indices: [first], aliases: third.split(","), mustExist: true }]);
    } else {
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
    sendJson(response, 200, resolveClusterResponse(context, parts[2], url));
    return;
  }
  if (parts[0] === "_resolve" && parts[1] === "index" && parts[2] && (method === "GET" || method === "POST")) {
    const allStreams = context.engine.getDataStreams();
    const streamsByName = new Map(allStreams.map((stream) => [stream.name, stream]));
    const streamByBackingIndex = new Map(allStreams.flatMap((stream) => stream.indices.map((index) => [index, stream] as const)));
    const patterns = parts[2].split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const indices = context.engine.listIndices().filter((metadata) => patterns.some((pattern) => wildcardMatch(pattern, metadata.name))).map((metadata) => {
      const parentStream = streamByBackingIndex.get(metadata.name);
      const attributes: string[] = [metadata.state];
      if (parentStream?.hidden) attributes.push("hidden");
      return {
        name: metadata.name,
        ...(Object.keys(metadata.aliases).length > 0 ? { aliases: Object.keys(metadata.aliases).sort() } : {}),
        attributes: attributes.sort(),
        ...(parentStream ? { data_stream: parentStream.name } : {}),
      };
    });
    const aliasTargets = new Map<string, Set<string>>();
    for (const [targetName, value] of Object.entries(context.engine.getAliases(parts[2]))) {
      const aliasDefinitions = asObject(asObject(value)?.aliases);
      if (!aliasDefinitions) continue;
      const stream = streamsByName.get(targetName);
      const targetIndices = stream?.indices ?? [targetName];
      for (const alias of Object.keys(aliasDefinitions)) {
        const resolved = aliasTargets.get(alias) ?? new Set<string>();
        for (const index of targetIndices) resolved.add(index);
        aliasTargets.set(alias, resolved);
      }
    }
    const aliases = [...aliasTargets].sort(([left], [right]) => left.localeCompare(right)).map(([name, targets]) => ({
      name,
      indices: [...targets].sort(),
    }));
    const dataStreams = context.engine.getDataStreams(parts[2], { allowNoMatch: true, includeAliases: false }).map((stream) => ({
      name: stream.name,
      timestamp_field: stream.timestampField,
      backing_indices: stream.indices,
    }));
    sendJson(response, 200, {
      indices,
      aliases,
      data_streams: dataStreams,
    });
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
    const parseJsonParameter = (value: unknown): unknown => {
      if (typeof value !== "string") return value;
      try { return JSON.parse(value) as unknown; }
      catch { return value; }
    };
    const rawScript = parseJsonParameter(body.script);
    const scriptBody = typeof rawScript === "string" ? { source: rawScript } : asObject(rawScript) ?? {};
    const language = scriptBody.lang;
    if (language !== undefined && language !== "painless") throw badRequest(`script language [${String(language)}] is not supported by the execute API`);
    const scriptId = typeof scriptBody.id === "string" ? scriptBody.id : undefined;
    let source = typeof scriptBody.source === "string" ? scriptBody.source : undefined;
    if (scriptId) {
      const storedScript = context.engine.getStoredScriptDefinition(scriptId);
      if (!storedScript) throw notFound("resource_not_found_exception", `stored script [${scriptId}] not found`);
      if (storedScript.lang !== "painless") throw badRequest(`stored script [${scriptId}] uses language [${storedScript.lang}], expected [painless]`);
      if (typeof storedScript.source !== "string") throw badRequest(`stored script [${scriptId}] must have a string source`);
      source = storedScript.source;
    }
    if (source === undefined) throw badRequest("script execute request requires script.source or script.id");
    const rawContext = body.context ?? url.searchParams.get("context") ?? "painless_test";
    if (typeof rawContext !== "string" || !(PAINLESS_EXECUTION_CONTEXTS as readonly string[]).includes(rawContext)) {
      throw badRequest(`unsupported Painless execution context [${String(rawContext)}]`);
    }
    const scriptContext = rawContext as PainlessExecutionContext;
    const rawSetup = parseJsonParameter(body.context_setup ?? url.searchParams.get("context_setup"));
    let document: Record<string, unknown> | undefined;
    let dateFields: string[] = [];
    let scriptScore = 1;
    if (scriptContext !== "painless_test") {
      const setup = asObject(rawSetup);
      if (!setup) throw badRequest(`context_setup is required for [${scriptContext}] context`);
      if (typeof setup.index !== "string" || setup.index.length === 0) throw badRequest("context_setup.index is required");
      if (/[*,?]/.test(setup.index)) throw badRequest("context_setup.index must name a single index without wildcards");
      document = asObject(setup.document);
      if (!document) throw badRequest("context_setup.document is required and must be an object");
      const indexMetadata = context.engine.getIndex(setup.index);
      const collectDateFields = (properties: Record<string, unknown> | undefined, prefix = ""): void => {
        for (const [field, rawDefinition] of Object.entries(properties ?? {})) {
          const definition = asObject(rawDefinition);
          if (!definition) continue;
          const path = prefix ? `${prefix}.${field}` : field;
          if (definition.type === "date" || definition.type === "date_nanos") dateFields.push(path);
          collectDateFields(asObject(definition.properties), path);
        }
      };
      collectDateFields(asObject(asObject(indexMetadata.mappings)?.properties));
      if (scriptContext === "score" && setup.query !== undefined) {
        if (!asObject(setup.query)) throw badRequest("context_setup.query must be an object");
        scriptScore = matchesQuery(document, "_execute", setup.query, [], indexMetadata.mappings) ? 1 : 0;
      }
    }
    const params = asObject(scriptBody.params) ?? {};
    const result = executePainlessScript(source, {
      context: scriptContext,
      params,
      ...(document === undefined ? {} : { document, source: document }),
      dateFields,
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
      const script = asObject(body.script);
      if (!script) throw badRequest("stored script request requires a script object");
      sendJson(response, 200, await context.engine.putStoredScript(second, script as unknown as import("../core/types.js").StoredScriptDefinition));
      return;
    }
    if (method === "DELETE") {
      sendJson(response, 200, await context.engine.deleteStoredScript(second));
      return;
    }
  }

  if (first === "_scripts" && second && third && parts.length === 3 && (method === "PUT" || method === "POST")) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const script = asObject(body.script);
    if (!script) throw badRequest("stored script request requires a script object");
    const validationContext = third || url.searchParams.get("context") || undefined;
    if (validationContext && !/^[A-Za-z0-9_.-]+$/.test(validationContext)) throw badRequest(`invalid script context [${validationContext}]`);
    sendJson(response, 200, await context.engine.putStoredScript(second, script as unknown as import("../core/types.js").StoredScriptDefinition));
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
    sendJson(response, 200, redactWatcherHistorySearch(await executeSearchWithShardFallback(context, first === "_search" ? undefined : first, searchRequest)));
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
    sendJson(response, 200, redactWatcherHistoryPayload(await context.engine.getAsyncSearch(second, {
      ...(url.searchParams.has("keep_alive") ? { keepAlive: url.searchParams.get("keep_alive")! } : {}),
      ...(url.searchParams.has("wait_for_completion_timeout") ? { waitForCompletionTimeout: url.searchParams.get("wait_for_completion_timeout")! } : {}),
      ...(url.searchParams.has("return_intermediate_results") ? { returnIntermediateResults: url.searchParams.get("return_intermediate_results") === "true" } : {}),
    })));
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
      if (typeof scrollId !== "string" || scrollId.length === 0) throw badRequest("scroll request requires a scroll_id");
      const keepAlive = body.scroll ?? url.searchParams.get("scroll") ?? "1d";
      sendJson(response, 200, context.engine.scroll(scrollId, keepAlive));
      return;
    }
  }

  if (first && !first.startsWith("_") && second === "_terms_enum" && parts.length === 2 && (method === "GET" || method === "POST")) {
    const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
    const rawRequest = method === "GET" && !hasBody
      ? Object.fromEntries(url.searchParams.entries())
      : await readJson(request, context.maxRequestBytes);
    const termsRequest = { ...(asObject(rawRequest) ?? {}) };
    if (typeof termsRequest.size === "string") termsRequest.size = Number(termsRequest.size);
    if (typeof termsRequest.case_insensitive === "string") {
      if (!["true", "false"].includes(termsRequest.case_insensitive)) throw badRequest("case_insensitive must be true or false");
      termsRequest.case_insensitive = termsRequest.case_insensitive === "true";
    }
    if (typeof termsRequest.index_filter === "string") {
      try { termsRequest.index_filter = JSON.parse(termsRequest.index_filter) as unknown; }
      catch { throw badRequest("index_filter must contain valid JSON"); }
    }
    sendJson(response, 200, context.engine.termsEnum(first, termsRequest));
    return;
  }

  if (first === "_pit" && parts.length === 1 && method === "DELETE") {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    if (typeof body.id !== "string" || body.id.length === 0) throw badRequest("close point in time requires an id");
    const result = context.engine.closePointInTime(body.id);
    sendJson(response, result.succeeded ? 200 : 404, result);
    return;
  }
  if (first && !first.startsWith("_") && second === "_pit" && parts.length === 2 && method === "POST") {
    const result = context.engine.openPointInTime(
      first,
      url.searchParams.get("keep_alive"),
      url.searchParams.get("ignore_unavailable") === "true",
      url.searchParams.get("routing") ?? undefined,
    );
    sendJson(response, 200, result);
    return;
  }

  if (await dispatchMvtRequest(context.engine, request, response, method, url, parts, {
    maxRequestBytes: context.maxRequestBytes,
    readJson,
    sendJson,
  })) return;

  if ((method === "GET" || method === "POST") && ((second === "_search" && parts.length <= 2) || (first === "_search" && parts.length === 1))) {
    const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
      ? {}
      : await readJson(request, context.maxRequestBytes);
    const searchRequest = parseSearchRequest(body, url);
    if (searchRequest.pit !== undefined && (first !== "_search" || url.searchParams.has("routing") || url.searchParams.has("preference"))) {
      throw badRequest("search requests with a point in time must not specify an index, routing, or preference");
    }
    authorizeGeoShapeReferences(context, principal, searchRequest);
    const searchPattern = first === "_search" ? undefined : first;
    const result = redactWatcherHistorySearch(await executeSearchWithShardFallback(context, searchPattern, searchRequest));
    sendJson(response, 200, result);
    return;
  }
  if ((method === "GET" || method === "POST") && ((second === "_count" && parts.length <= 2) || (first === "_count" && parts.length === 1))) {
    const body = method === "GET" && Number(request.headers["content-length"] ?? 0) === 0
      ? {}
      : asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const indexPattern = first === "_count" ? undefined : first;
    const routing = url.searchParams.get("routing") ?? undefined;
    const result = await searchWithShardFanOut(context, indexPattern, {
      query: body.query ?? { match_all: {} },
      size: 0,
      track_total_hits: true,
      ...(routing === undefined ? {} : { routing }),
    });
    if (result) {
      sendJson(response, 200, { count: result.hits.total.value, _shards: result._shards });
      return;
    }
    const count = context.engine.count(indexPattern, body.query ?? { match_all: {} }, routing);
    const shardCount = context.engine.shardCount(indexPattern);
    sendJson(response, 200, { count, _shards: { total: shardCount, successful: shardCount, skipped: 0, failed: 0 } });
    return;
  }
  if (parts.length === 1 && first && method === "PUT") {
    const metadata = await context.engine.createIndex(first, parseIndexDefinition(await readJson(request, context.maxRequestBytes)));
    sendJson(response, 200, { acknowledged: true, shards_acknowledged: true, index: metadata.name });
    return;
  }
  if (parts.length === 1 && first && method === "DELETE") {
    await context.engine.deleteIndex(first);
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
    } else sendJson(response, 200, indexResponse(metadata));
    return;
  }
  if (first && second === "_doc" && (method === "GET" || method === "HEAD") && third) {
    try {
      const result = await getDocumentFromAssignedShardCopies(context, first, third, url.searchParams.get("routing") ?? undefined);
      if (method === "HEAD") {
        response.statusCode = 200;
        response.setHeader("x-elastic-product", "Elasticsearch");
        response.end();
      } else {
        sendJson(response, 200, {
          _index: result._index,
          _id: result._id,
          _version: result._version,
          _seq_no: result._seq_no,
          _primary_term: result._primary_term,
          found: true,
          _source: redactWatcherHistoryDocument(result._index, result._source),
        });
      }
    } catch (error) {
      if (method === "HEAD" && error instanceof ApiError) {
        response.statusCode = error.statusCode;
        response.setHeader("x-elastic-product", "Elasticsearch");
        response.end();
      } else throw error;
    }
    return;
  }
  if (first && second === "_source" && method === "GET" && third) {
    const result = await getDocumentFromAssignedShardCopies(context, first, third, url.searchParams.get("routing") ?? undefined);
    sendJson(response, 200, redactWatcherHistoryDocument(result._index, result._source));
    return;
  }
  if (first && (second === "_doc" || second === "_create") && (method === "PUT" || method === "POST")) {
    const id = third;
    if (second === "_create" && !id) throw badRequest("document ID is required for a create operation");
    const source = await readJson(request, context.maxRequestBytes);
    const result = await context.engine.indexDocument(first, id, source, {
      ...writeOptionsFromQuery(url),
      opType: second === "_create" || url.searchParams.get("op_type") === "create" ? "create" : "index",
      ...(url.searchParams.has("routing") ? { routing: url.searchParams.get("routing")! } : {}),
      ...(url.searchParams.has("pipeline") ? { pipeline: url.searchParams.get("pipeline")! } : {}),
    });
    sendJson(response, result.result === "created" ? 201 : 200, writeResponse(context, result, url.searchParams.get("refresh")));
    return;
  }
  if (first && second === "_doc" && method === "DELETE" && third) {
    const result = await context.engine.deleteDocument(first, third,
      url.searchParams.get("routing") ?? undefined, writeOptionsFromQuery(url));
    sendJson(response, 200, { ...result, _shards: context.engine.writeShardStats(result._index, context.cluster.dataNodeCount) });
    return;
  }
  if (first && second === "_update" && method === "POST" && third) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    if (body.script !== undefined && body.doc !== undefined) throw badRequest("update request cannot specify both [script] and [doc]");
    const routing = url.searchParams.get("routing") ?? undefined;
    if (body.script !== undefined) {
      const script = resolvePainlessUpdateScript(context.engine, body.script);
      const result = await context.engine.updateDocumentWithScript(first, third, script.source, script.params,
        routing, writeOptionsFromQuery(url), !queryBooleanParameter(url, "_update_by_query", false));
      sendJson(response, 200, {
        ...result,
        _shards: context.engine.writeShardStats(result._index, context.cluster.dataNodeCount),
        ...(url.searchParams.get("refresh") === "wait_for" || url.searchParams.get("refresh") === "true" ? { forced_refresh: true } : {}),
      });
      return;
    }
    const partial = body.doc ?? {};
    let result;
    try {
      result = await context.engine.updateDocument(first, third,
        partial, routing, writeOptionsFromQuery(url));
    } catch (error) {
      if (!(error instanceof ApiError) || error.statusCode !== 404 || (body.doc_as_upsert !== true && body.upsert === undefined)) throw error;
      result = await context.engine.indexDocument(first, third, body.upsert ?? partial, {
        ...writeOptionsFromQuery(url),
        ...(url.searchParams.has("routing") ? { routing: url.searchParams.get("routing")! } : {}),
      });
    }
    sendJson(response, 200, writeResponse(context, result, url.searchParams.get("refresh")));
    return;
  }
  if ((first === "_refresh" || (first && second === "_refresh")) && (method === "POST" || method === "GET")) {
    const indices = context.engine.listIndices(first === "_refresh" ? undefined : first);
    sendJson(response, 200, {
      _shards: { total: indices.length, successful: indices.length, failed: 0 },
    });
    return;
  }

  if (parts[0]?.startsWith("_")) throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
  throw notFound("no_handler_found_exception", `no handler found for ${method} ${url.pathname}`);
}

export async function createElasticsearchServer(options: ElasticsearchServerOptions = {}): Promise<ElasticsearchHttpServer> {
  const dataPath = options.dataPath ?? "./data";
  const configPath = resolve(options.configPath ?? process.env.ES_PATH_CONF ?? "config");
  const esqlExternalAllowedEndpointHosts = options.esqlExternalAllowedEndpointHosts === undefined
    ? await loadEsqlExternalAllowedEndpointHosts(configPath)
    : validateAllowedEndpointHosts(options.esqlExternalAllowedEndpointHosts);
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
  if (tls.enabled) createSecureContext({
    key: tls.key!,
    cert: tls.cert!,
    ...(tls.ca ? { ca: tls.ca } : {}),
  });
  if (transportTls.enabled) createSecureContext({
    key: transportTls.key!,
    cert: transportTls.cert!,
    ca: transportTls.ca!,
  });
  const tlsCertificates = [...tlsCertificateInfo(tls), ...tlsCertificateInfo(transportTls)];
  const engine = await ElasticsearchEngine.open(
    dataPath,
    options.clusterName ?? "elasticsearch-ts",
    options.inferenceEncryptionKey ?? process.env.ELASTICSEARCH_TS_INFERENCE_ENCRYPTION_KEY,
    configPath,
  );
  const cluster = await ClusterMembership.open({
    dataPath,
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
    nativeTransportMetadataProvider: () => engine.listIndices().map((metadata) => ({
      metadata,
      primaryTerms: engine.getGlobalCheckpoints(metadata.name)
        .map((_, shardId) => engine.getShardPrimaryTerm(metadata.name, shardId)),
    })),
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
    let metadata: ReturnType<ElasticsearchEngine["getIndex"]>;
    let shardId: number | undefined;
    if (event.type === "put-document") {
      metadata = engine.getIndex(event.index);
      shardId = event.document.shardId;
    } else if (event.type === "delete-document") {
      metadata = engine.getIndex(event.index);
      shardId = event.shardId;
    } else if (event.type === "update-index-metadata" && event.documentShardId !== undefined) {
      metadata = engine.getIndex(event.metadata.name);
      shardId = event.documentShardId;
    } else return undefined;
    if (shardId === undefined) return { primaryAssigned: false, nodeIds: [] };
    const allocations = shardAllocationPlan(engine, cluster, [metadata]);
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
      if (!readOnly && !allowDelete) return;
      if ((readOnly && nextReadOnly !== true) || (allowDelete && nextAllowDelete !== true)) return;
      throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
    }
    if (readOnly) throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
    if (!allowDelete) return;
    if (event.type === "delete-index" || event.type === "delete-data-stream" || event.type === "delete-document"
      || (event.type === "update-aliases" && event.deletedIndices.length > 0)) return;
    throw new ApiError(403, "cluster_block_exception", "cluster is read-only");
  });
  engine.setEventProposer((event, expectedPosition, expectedHash) => cluster.proposeEvent(event, expectedPosition, expectedHash));
  engine.setEventPublisher((entry) => cluster.replicateEvent(entry));
  engine.setEventCommitPublisher((position) => cluster.commitReplicatedEvents(position));
  engine.setEventAbortPublisher((position) => cluster.abortReplicatedEvents(position));
  try {
    await cluster.start();
    if (cluster.masterNodeId === cluster.localNode.id) await engine.initializeSecurityInternalToken();
    await engine.reconcileLocalShardCopies(localShardCopies(engine, cluster));
  } catch (error) {
    await Promise.all([engine.close(), cluster.close()]);
    throw error;
  }
  const remoteClusters = new RemoteClusterConnections(() => engine.getClusterSettings(), transportTls);
  const ccrFollowers = new CcrFollowerService(
    engine,
    remoteClusters,
    () => cluster.masterNodeId === cluster.localNode.id,
  );
  const context: RequestContext = {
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
    httpConnections: { currentOpen: 0, totalOpened: 0 },
    nodeUsage: { since: Date.now(), restActions: new Map() },
    shardRecoveries: new Map(),
    sqlCursors: new Map(),
    sqlAsyncSearches: new Map(),
    eqlAsyncSearches: new Map(),
    esqlAsyncQueries: new Map(),
    knnEvalTasks: new Map(),
    reindexTasks: new Map(),
    byQueryTasks: new Map(),
    migrationReindexStatuses: new Map(),
    enrichTasks: new Map(),
    snapshots: new SnapshotRepositoryService(engine, options.pathRepo ?? [resolve(options.dataPath ?? "./data", "repositories")]),
  };
  const configuredElasticPassword = options.elasticPassword ?? process.env.ELASTICSEARCH_PASSWORD;
  if (context.securityEnabled && configuredElasticPassword !== undefined && configuredElasticPassword.length < 6) {
    context.remoteClusters.close();
    await Promise.all([engine.close(), cluster.close()]);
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
    if (reason !== "secure settings keystore was not found in the configured directory") {
      context.remoteClusters.close();
      await Promise.all([engine.close(), cluster.close()]);
      throw new Error(reason);
    }
  }
  try {
    context.pkiRealms = context.securityEnabled ? await loadPkiRealms(configPath, context.secureSettings) : [];
    context.oidcRealms = context.securityEnabled ? await loadOidcRealms(configPath, context.secureSettings) : [];
    context.samlRealms = context.securityEnabled ? await loadSamlRealms(configPath, context.secureSettings) : [];
    context.enrollmentEnabled = context.securityEnabled ? await loadEnrollmentEnabled(configPath) : false;
  } catch (error) {
    await context.ccrFollowers.close();
    context.remoteClusters.close();
    await Promise.all([engine.close(), cluster.close()]);
    throw error;
  }
  await context.remoteClusters.start();
  context.ccrFollowers.start();
  const bootstrapElasticPassword = configuredElasticPassword ?? randomBytes(24).toString("base64url");
  let securityBootstrapRunning = false;
  let lastSecurityBootstrapErrorAt = 0;
  const initializeSecurity = async (): Promise<void> => {
    if (securityBootstrapRunning || context.cluster.masterNodeId !== context.cluster.localNode.id) return;
    securityBootstrapRunning = true;
    try {
      await context.engine.initializeSecurityInternalToken();
      if (!context.securityEnabled) return;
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
    } finally {
      securityBootstrapRunning = false;
    }
  };
  try {
    await initializeSecurity();
  } catch (error) {
    lastSecurityBootstrapErrorAt = Date.now();
    console.error(context.securityEnabled
      ? "Security bootstrap is waiting for a cluster coordinator"
      : "Internal cluster authentication is waiting for a cluster coordinator", error);
  }
  const handleRequest = (request: IncomingMessage, response: ServerResponse): void => {
    void (async () => {
      try {
        const method = (request.method ?? "GET").toUpperCase();
        const pathname = new URL(request.url ?? "/", "http://localhost").pathname;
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
        if (method !== "GET" && method !== "HEAD") await reconcileClusterShardAllocations(context);
        if (await forwardDocumentWriteToPrimary(context, request, response)) return;
        if (request.headers[PRIMARY_FORWARDED_HEADER] === "1") {
          await context.engine.reconcileLocalShardCopies(localShardCopies(context.engine, context.cluster));
        }
        if (context.securityEnabled && principal && principal.authenticationType !== "internal") {
          await context.engine.withIndexReadAuthorization(
            (selector, indices, privilege) => authorizeResolvedIndexRead(context, principal, selector, indices, privilege),
            principalIdentity(principal),
            () => dispatch(context, request, response, principal),
          );
        } else {
          await dispatch(context, request, response, principal);
        }
      } catch (error: unknown) {
        if (response.headersSent) {
          response.destroy(error instanceof Error ? error : undefined);
          return;
        }
        if (error instanceof ApiError) sendJson(response, error.statusCode, error.toResponse());
        else sendJson(response, 500, {
          error: { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) },
          status: 500,
        });
      }
    })();
  };
  const server: ElasticsearchHttpServer = tls.enabled
    ? createHttpsServer({ key: tls.key!, cert: tls.cert! }, handleRequest)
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
  let allocationReconciliationRunning = false;
  let lastAllocationReconciliationErrorAt = 0;
  const allocationReconciliationTimer = setInterval(() => {
    if (allocationReconciliationRunning) return;
    allocationReconciliationRunning = true;
    void (async () => {
      await reconcileClusterShardAllocations(context);
      await engine.reconcileLocalShardCopies(localShardCopies(engine, cluster));
    })()
      .catch((error: unknown) => {
        const now = Date.now();
        if (now - lastAllocationReconciliationErrorAt >= 10_000) {
          lastAllocationReconciliationErrorAt = now;
          console.error("Shard allocation reconciliation failed", error);
        }
      })
      .finally(() => {
        allocationReconciliationRunning = false;
      });
  }, 1_000);
  allocationReconciliationTimer.unref();
  const securityBootstrapTimer = setInterval(() => {
    if (securityBootstrapRunning) return;
    void initializeSecurity().catch((error: unknown) => {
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
    if (transformRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getTransformUpgradeMode()) return;
    transformRunnerRunning = true;
    void (async () => {
      for (const transform of engine.getDueDataTransforms()) {
        try {
          await engine.executeDataTransform(transform.id);
        } catch (error) {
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
    if (rollupRunnerRunning || cluster.masterNodeId !== cluster.localNode.id) return;
    rollupRunnerRunning = true;
    void (async () => {
      for (const job of engine.getDueRollupJobs()) {
        try {
          await engine.executeRollupJob(job.id);
        } catch (error) {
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
    if (mlDatafeedRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getMlUpgradeMode()) return;
    const datafeeds = engine.getDueMlDatafeeds();
    if (datafeeds.length === 0) return;
    mlDatafeedRunnerRunning = true;
    void (async () => {
      for (const datafeed of datafeeds) {
        try {
          await engine.executeMlDatafeed(datafeed.id);
        } catch (error) {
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
  const watcherAttempts = new Map<string, { version: number; next: number }>();
  const watcherRunnerTimer = setInterval(() => {
    if (watcherRunnerRunning || cluster.masterNodeId !== cluster.localNode.id || engine.getWatcherServiceState() !== "started") return;
    watcherRunnerRunning = true;
    void (async () => {
      for (const watch of engine.getDueWatchers()) {
        const now = Date.now();
        const previous = watcherAttempts.get(watch.id);
        if (previous?.version === watch.version && previous.next > now) continue;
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
        } catch (error) {
          const now = Date.now();
          try {
            await engine.recordWatcherExecution(watch.id, {
              conditionMet: true,
              actions: {},
              failed: true,
              nextRunAt: nextWatcherExecution(watch.watch, now),
              now,
            });
          } catch {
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
    if (ilmRunnerRunning || cluster.masterNodeId !== cluster.localNode.id) return;
    ilmRunnerRunning = true;
    void engine.runIlmIteration()
      .catch((error: unknown) => {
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
    if (dataStreamLifecycleRunnerRunning || cluster.masterNodeId !== cluster.localNode.id) return;
    const configuredInterval = ilmDurationMilliseconds(engine.getEffectiveClusterSetting("data_streams.lifecycle.poll_interval"));
    const pollInterval = configuredInterval !== undefined && configuredInterval >= 1_000 ? configuredInterval : 5 * 60_000;
    if (pollInterval !== dataStreamLifecyclePollInterval) {
      dataStreamLifecyclePollInterval = pollInterval;
      nextDataStreamLifecycleRunAt = 0;
    }
    const now = Date.now();
    if (now < nextDataStreamLifecycleRunAt) return;
    nextDataStreamLifecycleRunAt = now + pollInterval;
    dataStreamLifecycleRunnerRunning = true;
    void engine.runDataStreamLifecycleIteration()
      .catch((error: unknown) => {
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
    if (slmRunnerRunning || cluster.masterNodeId !== cluster.localNode.id) return;
    slmRunnerRunning = true;
    void (async () => {
      for (const policy of engine.getDueSlmPolicies()) {
        try {
          await executeSlmPolicy(context, policy.name, { scheduled: true });
        } catch (error) {
          const now = Date.now();
          if (now - lastSlmRunnerErrorAt >= 10_000) {
            lastSlmRunnerErrorAt = now;
            console.error(`Snapshot lifecycle policy [${policy.name}] failed`, error);
          }
        }
      }
      if (engine.getSlmOperationMode() !== "RUNNING") return;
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
      .catch((error: unknown) => {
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
    if (typeof address === "object" && address) cluster.setHttpPort(address.port);
  });
  let cleanup: Promise<void> | undefined;
  const closeResources = (): Promise<void> => {
    clearInterval(allocationReconciliationTimer);
    clearInterval(securityBootstrapTimer);
    clearInterval(transformRunnerTimer);
    clearInterval(rollupRunnerTimer);
    clearInterval(mlDatafeedRunnerTimer);
    clearInterval(watcherRunnerTimer);
    clearInterval(ilmRunnerTimer);
    clearInterval(dataStreamLifecycleRunnerTimer);
    clearInterval(slmRunnerTimer);
    cleanup ??= Promise.all([context.ccrFollowers.close(), context.remoteClusters.close()])
      .then(async () => {
        await cluster.close();
        await engine.close();
      });
    return cleanup;
  };
  server.on("close", () => {
    void closeResources().catch(() => undefined);
  });
  server.on("error", () => {
    if (!server.listening) void closeResources().catch(() => undefined);
  });
  const closeHttpServer = server.close.bind(server);
  server.close = ((callback?: (error?: Error) => void) => {
    closeHttpServer((error) => {
      void closeResources().then(
        () => callback?.(error),
        (cleanupError: unknown) => callback?.(cleanupError instanceof Error ? cleanupError : new Error("server resources could not be closed")),
      );
    });
    return server;
  }) as typeof server.close;
  return server;
}

export async function listenElasticsearchServer(options: ElasticsearchServerOptions = {}): Promise<ElasticsearchHttpServer> {
  const server = await createElasticsearchServer(options);
  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? 9200;
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.off("error", reject);
      resolve();
    });
  });
  return server;
}
