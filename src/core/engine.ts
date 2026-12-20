import { createHash, randomBytes, randomUUID } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { availableParallelism } from "node:os";
import { performance } from "node:perf_hooks";
import { Worker } from "node:worker_threads";
import { join } from "node:path";
import { ApiError, conflict, notFound, badRequest } from "./errors.js";
import { AsyncMutex } from "./mutex.js";
import { EventLog, type EventLogCheckpoint, type EventLogEntry } from "./storage.js";
import { ShardDataStore } from "./shard-storage.js";
import {
  commitInferenceEncryptionKey,
  decryptInferenceSettings,
  deriveInferenceEncryptionKey,
  discardStagedInferenceEncryptionKey,
  encryptInferenceSettings,
  installInferenceEncryptionKey,
  loadInferenceEncryptionKey,
  redactInferenceSettings,
  stageInferenceEncryptionKey,
  type InferenceEncryptionKeyMaterial,
} from "./inference-secrets.js";
import { createInvertedIndex, indexDocument, removeDocument } from "./inverted-index.js";
import { isUnitVector, mergeVectorSegments, numericVector, planVectorSegmentMerge, replaceVectorSegmentList, restoreDiskBbqVectorFields, restoreVectorSegments, sealVectorSegment, serializeDiskBbqVectorFields, shouldMergeVectorSegments, storedDenseVector, vectorMergeSourceDocumentsAreCurrent, vectorMergeTrainingProfiles, vectorSegmentDescriptors, vectorSquaredMagnitude, type VectorSegmentDocument, type VectorSegmentMergePolicy } from "./vector-index.js";
import { parseRankVectorField } from "./rank-vectors.js";
import { isStoredRankVectorValuesMap } from "./rank-vector-storage.js";
import {
  attachJsonNumberTokens,
  filterJsonNumberTokens,
  isJsonNumberTokens,
  jsonNumberTokensAtPath,
  jsonNumberTokensFor,
  mergeJsonNumberTokens,
  type JsonNumberTokens,
} from "./json-number-tokens.js";
import { normalizeAutoscalingPolicy } from "./autoscaling.js";
import { applyDocumentReadPolicy, applyIndexReadPolicy, projectMappings, type IndexReadPolicy } from "./index-read-policy.js";
import { buildTermVectors, type TermVectorOptions } from "./termvectors.js";
import { parseEsqlUriParts } from "./esql-uri-parts.js";
import { parseEsqlRegisteredDomain } from "./esql-registered-domain.js";
import { aggregateDocuments, matchesStoredQuery, moreLikeThisReferenceIndices, searchIndices, shouldExcludeVectorSource, sourceForHit, validatePercolateQueries, validateTermsLookups, vectorSimilarity, type AggregationDocumentContext } from "./query.js";
import { emptyFieldUsageCounter, incrementFieldUsageCounter, searchFieldUsage, sumFieldUsageCounters, type FieldUsageCounter } from "./field-usage.js";
import { aggregationUsageResponse, recordAggregationUsage, type AggregationUsage } from "./aggregation-usage.js";
import { matchesEnrichValue, type EnrichShapeRelation } from "./enrich.js";
import { geoIpData, geoIpOutputFields, GeoIpDatabaseService } from "./geoip.js";
import { GeoIpDatabaseDownloader, type GeoIpDownloaderStats } from "./geoip-downloader.js";
import { loadEsqlUserAgentParsers, type EsqlUserAgentParser } from "./esql-user-agent.js";
import { parseGeoPoints } from "./geo.js";
import { parseCartesianPoints, parseCartesianShape, parseGeoShape, parseGeoShapeOrientation, type GeoShapeGeometry } from "./geo-shape.js";
import { validateCompletionContextDocument, validateCompletionContextMappings } from "./suggest.js";
import { validateParentJoinDocument, validateParentJoinMappingUpdate, validateParentJoinMappings } from "./parent-join.js";
import { renderSearchTemplateSource } from "./templates.js";
import { renderSearchApplicationQuery, validateSearchApplicationDefinition } from "./search-applications.js";
import { extractGrokFields } from "./grok.js";
import {
  dissectIngestFields,
  fingerprintIngestFields,
  formatIngestIndexDate,
  ingestDateParseFailureCause,
  ingestDateIndexName,
  normalizeIngestLocale,
  parseIngestCsv,
  parseIngestDateValue,
  parseIngestJson,
  resolveIngestDateMathIndexName,
  validateIngestDateOutputFormat,
} from "./ingest-processors.js";
import { networkDirection } from "./network-direction.js";
import { communityId } from "./community-id.js";
import { stripIngestHtml } from "./html-strip.js";
import { validateSolrSynonymRule } from "./synonyms.js";
import { primaryShardCount, shardForDocument, shardsForRouting } from "./routing.js";
import { validateIndexAllocationFilterSettings } from "./allocation-filters.js";
import { delayedAllocationState } from "./allocation-delay.js";
import { validateIndexTierPreferenceSettings, withDefaultIndexTierPreference } from "./allocation-tiers.js";
import { resolveLocalIndexTargets, type ResolveIndexOptions } from "./resolve-index.js";
import {
  BALANCE_CLUSTER_SETTING_DEFAULTS,
  BALANCE_DISK_USAGE_SETTING,
  BALANCE_INDEX_SETTING,
  BALANCE_SHARD_SETTING,
  BALANCE_THRESHOLD_SETTING,
  BALANCE_WRITE_LOAD_SETTING,
  allocationBalanceWeights,
  validateAllocationBalanceFactorValue,
  validateAllocationBalanceThresholdValue,
} from "./allocation-balancing.js";
import {
  ALLOCATION_CONCURRENCY_DEFAULTS,
  CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING,
  CLUSTER_CONCURRENT_REBALANCE_SETTING,
  validateAllocationRebalanceLimit,
} from "./allocation-concurrency.js";
import {
  SAME_SHARD_CLUSTER_SETTING_DEFAULTS,
  SAME_SHARD_HOST_SETTING,
  validateSameShardHostValue,
} from "./allocation-same-shard.js";
import {
  ALLOCATION_RECOVERY_DEFAULTS,
  NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
  NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING,
  NODE_CONCURRENT_RECOVERIES_SETTING,
  NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING,
  validateAllocationRecoveryLimit,
} from "./allocation-recovery.js";
import {
  CLUSTER_ALLOCATION_ENABLE_SETTING,
  CLUSTER_ALLOW_REBALANCE_SETTING,
  CLUSTER_REBALANCE_ENABLE_SETTING,
  CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING,
  validateAllowRebalanceValue,
  validateAllocationEnableValue,
  validateIndexAllocationControlSettings,
  validateRebalanceEnableValue,
  validateTotalShardsPerNodeValue,
} from "./allocation-controls.js";
import {
  DISK_CLUSTER_SETTING_DEFAULTS,
  DISK_FLOOD_STAGE_HEADROOM_SETTING,
  DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING,
  DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING,
  DISK_HIGH_HEADROOM_SETTING,
  DISK_HIGH_WATERMARK_SETTING,
  DISK_LOW_HEADROOM_SETTING,
  DISK_LOW_WATERMARK_SETTING,
  DISK_REROUTE_INTERVAL_SETTING,
  DISK_THRESHOLD_ENABLED_SETTING,
  DISK_FLOOD_STAGE_WATERMARK_SETTING,
  validateDiskMaxHeadroomValue,
  validateDiskThresholdEnabledValue,
  validateDiskWatermarkSettingValue,
  validateDiskWatermarkSettings,
  validateDiskRerouteIntervalValue,
} from "./allocation-disk.js";
import { createApiKeySecret, hashApiKeySecret, hashPassword, normalizeSecurityApplicationPrivilege, normalizeSecurityRole, verifyApiKeySecret, verifyPassword } from "./security.js";
import {
  formatIlmDuration,
  ilmShrinkTargetShardCount,
  ilmDurationMilliseconds,
  ilmPhaseActionEntries,
  normalizeIlmPolicy,
  phaseMinAgeMilliseconds,
} from "./ilm.js";
import { normalizeSlmPolicy, nextSlmExecution } from "./slm.js";
import { normalizeQueryRule, normalizeQueryRules, orderQueryRules, queryRuleMatches } from "./query-rules.js";
import { normalizeSecurityRoleMapping, resolveSecurityRoleMappingRoles } from "./security-role-mappings.js";
import { BUILT_IN_SERVICE_ACCOUNTS, encodeServiceAccountToken, isBuiltInServiceAccount, parseServiceAccountToken, qualifiedServiceTokenName } from "./security-service-accounts.js";
import { crossClusterRoleDescriptors, normalizeSecurityCrossClusterAccess } from "./cross-cluster-api-keys.js";
import type { SearchIndexAnalysisContext, SynonymAnalysisContext } from "./analysis.js";
import { normalizeRemoteClusterSetting, validateRemoteClusterSettings } from "./remote-clusters.js";
import { normalizeCcrAutoFollowPattern } from "./ccr.js";
import { chunkEsqlValue } from "./esql-chunking.js";
import { effectiveIndexReplicaCount } from "./index-replicas.js";
import {
  DEFAULT_DATA_STREAM_LIFECYCLE_ROLLOVER,
  effectiveDataStreamRetention,
  effectiveFailureStoreRetention,
  parseDataStreamRolloverConditions,
  resolvedDataStreamRolloverConditions,
  rolloverConditionsMet,
  retentionMilliseconds,
  validateDataStreamLifecycle,
  validGlobalRetention,
} from "./data-stream-lifecycle.js";
import { safePathSegments, setSafePathValue } from "./safe-path.js";
import { downsampleTimeSeriesDocuments, normalizeDownsampleConfiguration, type DownsampleConfiguration } from "./downsampling.js";
import { executePainlessUpdateScript } from "./painless.js";
import {
  CcrRestoreFileStore,
  type CcrRestoreChunkReader,
  type CcrRestoredShardCommit,
} from "./ccr-restore-store.js";
import type { CcrRestoreSourceCommit } from "./ccr-restore-source.js";
import {
  writeEmptyLuceneCommit,
  writeLuceneStoredDocumentsCommit,
  type LuceneStoredDocument,
} from "./lucene-commit-writer.js";
import type { CcrRestoreSessionMetadata, CcrShardId } from "./ccr-restore-transport.js";
import type {
  CcrShardChangesRequest,
  CcrShardChangesResponse,
  CcrTranslogOperation,
} from "./ccr-transport.js";
import {
  assertLuceneCcrRestoreSupported,
  readLuceneCommittedDocuments,
} from "./lucene-committed-documents.js";
import { dataTransformDuration, dataTransformRecord, initialDataTransformStats, normalizeDataTransformConfig, transformDocumentId, transformGroupValues, transformMetricValue, transformSourceIndices } from "./transforms.js";
import { buildRollupDocuments, normalizeRollupJobConfig, rollupFieldCapabilities, type RollupSourceDocument } from "./rollup.js";
import { createWatcherRecord, nextWatcherExecution, normalizeWatcherDefinition } from "./watcher.js";
import { normalizeSnapshotFeatureStates, SNAPSHOT_FEATURE_STATE_NAMES } from "./feature-states.js";
import { basicLicense, createInitialLicenseState, licenseInformation, licenseRank, licenseStatus, normalizeAndVerifyLicense, trialLicense, xpackLicenseInformation } from "./license.js";
import { executePainlessScript, validatePainlessScript } from "./painless.js";
import {
  evaluateMlDataFrameAnalytics,
  explainMlDataFrameAnalytics,
  normalizeMlDataFrameAnalyticsConfig,
  previewMlDataFrameAnalytics,
  runMlDataFrameAnalytics,
} from "./ml-data-frame.js";
import {
  mlDatafeedAggregationRecords,
  nextMlDatafeedAggregationPage,
  processMlAnomalyInput,
  sortMlAnomalyRecords,
  type MlAnomalyDataResponse,
} from "./ml-anomaly.js";
import {
  completeMlTrainedModelDefinition,
  inferMlTrainedModel,
  mlTrainedModelUncompressedDefinitionLength,
  normalizeMlTrainedModelConfig,
  trainedModelIsFullyDefined,
  tryDecodeMlTrainedModelDefinition,
} from "./ml-trained-model.js";
import type {
  CcrAutoFollowPatternRecord,
  CcrFollowerRecord,
  CcrRetentionLeaseRecord,
  DataStreamMetadata,
  DataStreamConfigurationUpdate,
  DataTransformConfig,
  DataTransformRecord,
  DocumentSource,
  ComponentTemplateDefinition,
  ClusterSettings,
  IndexDefinition,
  IndexMetadata,
  IndexState,
  IndexShardState,
  LuceneSegmentState,
  IndexTemplateDefinition,
  LegacyIndexTemplateDefinition,
  GeoIpDatabaseConfigurationRecord,
  GeoIpDatabaseProvider,
  IngestPipelineDefinition,
  LogstashPipelineDefinition,
  LicenseDefinition,
  LicenseState,
  SearchRequest,
  SearchApplicationDefinition,
  SynonymRuleDefinition,
  SearchIndexState,
  SearchResult,
  SemanticTextInferenceField,
  SemanticTextVector,
  QueryRuleDefinition,
  StoreEvent,
  StoredScriptDefinition,
  StoredDocument,
  StoredRankVectorValues,
  SnapshotContents,
  SnapshotFeatureStateName,
  SnapshotGlobalState,
  SnapshotRepositoryDefinition,
  ShardAllocationAssignment,
  ShardPrimaryTermUpdate,
  VectorIndexSegment,
  EsqlResourceDefinition,
  EsqlResourceKind,
  EnrichPolicyDefinition,
  EnrichPolicyType,
  AutoscalingPolicyDefinition,
  IlmIndexLifecycleState,
  IlmOperationMode,
  IlmPolicyDefinition,
  SlmGlobalStats,
  SlmOperationMode,
  SlmPolicyDefinition,
  SlmSnapshotAttempt,
  RollupJobConfig,
  RollupJobRecord,
  SecurityApiKeyRecord,
  SecurityAccessTokenRecord,
  SecurityCrossClusterAccess,
  SecurityApplicationPrivilegeDefinition,
  SecurityRoleDefinition,
  SecurityRoleMappingDefinition,
  SecurityUserRecord,
  SecurityUserProfileRecord,
  SecurityServiceAccountRecord,
  SecurityServiceAccountTokenRecord,
  SecurityIndexName,
  SecurityIndexSettings,
  ConnectorRecord,
  ConnectorSyncJobRecord,
  InferenceEndpointRecord,
  InferenceRegionPolicy,
  InferenceRegionPolicyRecord,
  MlAnomalyJobRecord,
  MlAnomalyForecastRecord,
  MlAnomalyModelSnapshot,
  MlCalendarEvent,
  MlCalendarRecord,
  MlDatafeedRecord,
  MlDataFrameAnalyticsJobRecord,
  MlTrainedModelRecord,
  MlFilterRecord,
  WatcherRecord,
  WatcherServiceState,
  WatcherSettings,
} from "./types.js";

export interface WriteOptions {
  opType?: "index" | "create";
  routing?: string;
  pipeline?: string;
  semanticTextInferenceFields?: Record<string, SemanticTextInferenceField>;
  sourceNumberTokens?: JsonNumberTokens;
  ifSeqNo?: number;
  ifPrimaryTerm?: number;
  version?: number;
  versionType?: "internal" | "external" | "external_gte" | "force";
}

interface IngestPipelineExecution {
  source: DocumentSource;
  index?: string;
  id?: string;
  routing?: string;
  rerouted: boolean;
  dropped: boolean;
}

const droppedIngestDocumentKey = Symbol("droppedIngestDocument");
const terminatedIngestDocumentKey = Symbol("terminatedIngestDocument");
const ingestDocumentIdentityKey = Symbol("ingestDocumentIdentity");

type IngestDocumentIdentity = { id?: string; routing?: string };

function ingestDocumentIdentity(source: DocumentSource): IngestDocumentIdentity {
  const document = source as DocumentSource & { [ingestDocumentIdentityKey]?: IngestDocumentIdentity };
  if (!document[ingestDocumentIdentityKey]) {
    Object.defineProperty(document, ingestDocumentIdentityKey, { configurable: true, value: {} });
  }
  return document[ingestDocumentIdentityKey]!;
}

function markIngestDocumentDropped(source: DocumentSource): void {
  Object.defineProperty(source, droppedIngestDocumentKey, { configurable: true, value: true });
}

function ingestDocumentWasDropped(source: DocumentSource): boolean {
  return (source as Record<PropertyKey, unknown>)[droppedIngestDocumentKey] === true;
}

function markIngestDocumentTerminated(source: DocumentSource): void {
  Object.defineProperty(source, terminatedIngestDocumentKey, { configurable: true, value: true });
}

function ingestDocumentWasTerminated(source: DocumentSource): boolean {
  return (source as Record<PropertyKey, unknown>)[terminatedIngestDocumentKey] === true;
}

function ingestJavaTypeName(value: unknown): string {
  if (typeof value === "string") return "java.lang.String";
  if (typeof value === "boolean") return "java.lang.Boolean";
  if (typeof value === "number") {
    if (Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647) return "java.lang.Integer";
    if (Number.isSafeInteger(value)) return "java.lang.Long";
    return "java.lang.Double";
  }
  if (Array.isArray(value)) return "java.util.ArrayList";
  if (value !== null && typeof value === "object") return "java.util.LinkedHashMap";
  return "null";
}

function parseIngestByteSize(value: string, field: string): number {
  const fail = (): never => {
    throw new ApiError(400, "ingest_processor_exception", `field [${field}] value [${value}] could not be parsed as a size in bytes`);
  };
  const normalized = value.trim();
  if (["0", "0b", "1b", "-1", "-1b"].includes(normalized.toLowerCase())) {
    return normalized.startsWith("-") ? -1 : normalized.startsWith("1") ? 1 : 0;
  }
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\s*(pb|p|tb|t|gb|g|mb|m|kb|k|b)$/iu.exec(normalized);
  if (!match || (match[2]!.length === 0 && (match[3] ?? "").length === 0)) return fail();
  const [, sign, whole, fraction = "", exponentText, suffixValue] = match;
  const suffix = suffixValue!.toLowerCase();
  const multiplier = suffix.startsWith("p") ? 1n << 50n
    : suffix.startsWith("t") ? 1n << 40n
      : suffix.startsWith("g") ? 1n << 30n
        : suffix.startsWith("m") ? 1n << 20n
          : suffix.startsWith("k") ? 1n << 10n
            : 1n;
  const exponent = exponentText === undefined ? 0 : Number(exponentText);
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 100) return fail();
  if (suffix === "b") {
    if (fraction.length > 0 || exponent !== 0) return fail();
    let bytes: bigint;
    try { bytes = BigInt(`${sign}${whole}`); } catch { return fail(); }
    if (bytes < -1n || bytes > (1n << 63n) - 1n) return fail();
    return Number(bytes);
  }
  let scale = fraction.length - exponent;
  if (scale > 2) return fail();
  let amount: bigint;
  try { amount = BigInt(`${whole || "0"}${fraction}`); } catch { return fail(); }
  if (sign === "-" && amount !== 0n) return fail();
  if (scale < 0) {
    amount *= 10n ** BigInt(-scale);
    scale = 0;
  }
  let byteCount = amount * multiplier;
  if (scale > 0) {
    const denominator = 10n ** BigInt(scale);
    byteCount = (byteCount + denominator - 1n) / denominator;
  }
  if (byteCount > (1n << 63n) - 1n) return fail();
  return Number(byteCount);
}

function prepareVectorShardSnapshot(
  index: IndexShardState["invertedIndex"],
  shardDocuments: Iterable<StoredDocument>,
  mappings: Record<string, unknown>,
  onSegmentSealed?: () => void,
): {
  diskBbqVectors: string | undefined;
  vectorSegments: Array<Array<[string, number]>>;
} {
  const documents = [...shardDocuments];
  if (sealVectorSegment(index, documents, mappings)) onSegmentSealed?.();
  const diskBbqVectors = serializeDiskBbqVectorFields(index);
  return {
    diskBbqVectors,
    vectorSegments: vectorSegmentDescriptors(index),
  };
}

function appendLuceneSegmentDocument(shard: IndexShardState, document: StoredDocument): void {
  let segment = shard.luceneSegments.find((candidate) => candidate.generation === shard.activeLuceneSegmentGeneration);
  if (!segment) {
    const generation = shard.nextLuceneSegmentGeneration;
    shard.nextLuceneSegmentGeneration += 1;
    segment = { generation, documents: [], committed: false, search: true };
    shard.luceneSegments.push(segment);
    shard.activeLuceneSegmentGeneration = generation;
  }
  segment.documents.push(clone(document));
}

function sealActiveLuceneSegment(shard: IndexShardState): void {
  const active = shard.luceneSegments.find((segment) => segment.generation === shard.activeLuceneSegmentGeneration);
  if (active) active.search = true;
  shard.activeLuceneSegmentGeneration = undefined;
}

function luceneSegmentsForSnapshot(shard: IndexShardState): LuceneSegmentState[] {
  return shard.luceneSegments.map((segment) => ({
    ...segment,
    documents: segment.documents.map((document) => clone(document)),
    committed: true,
  }));
}

function markLuceneSegmentsCommitted(shard: IndexShardState): void {
  for (const segment of shard.luceneSegments) segment.committed = true;
  sealActiveLuceneSegment(shard);
}

function createLuceneSegmentsFromDocuments(
  startingGeneration: number,
  documents: Iterable<StoredDocument>,
  committed: boolean,
): { segments: LuceneSegmentState[]; nextGeneration: number } {
  const storedDocuments = [...documents].map((document) => clone(document));
  if (storedDocuments.length === 0) return { segments: [], nextGeneration: startingGeneration };
  return {
    segments: [{
      generation: startingGeneration,
      documents: storedDocuments,
      committed,
      search: true,
    }],
    nextGeneration: startingGeneration + 1,
  };
}

function restoreLuceneSegments(shard: IndexShardState, segments: LuceneSegmentState[] | undefined, nextGeneration?: number): void {
  if (segments === undefined) {
    const restored = createLuceneSegmentsFromDocuments(0, shard.documents.values(), true);
    shard.luceneSegments = restored.segments;
    shard.nextLuceneSegmentGeneration = restored.nextGeneration;
  } else {
    shard.luceneSegments = segments.map((segment) => ({
      ...segment,
      documents: segment.documents.map((document) => clone(document)),
    }));
    const maximumGeneration = shard.luceneSegments.reduce((maximum, segment) => Math.max(maximum, segment.generation), -1);
    shard.nextLuceneSegmentGeneration = Math.max(nextGeneration ?? 0, maximumGeneration + 1);
  }
  shard.activeLuceneSegmentGeneration = undefined;
}

function replaceLuceneSegmentsWithDocuments(shard: IndexShardState, documents: Iterable<StoredDocument>, committed = false): void {
  const replacement = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, documents, committed);
  shard.luceneSegments = replacement.segments;
  shard.nextLuceneSegmentGeneration = replacement.nextGeneration;
  shard.activeLuceneSegmentGeneration = undefined;
}

function mergeLuceneSegments(shard: IndexShardState, maxNumSegments: number, onlyExpungeDeletes: boolean): void {
  sealActiveLuceneSegment(shard);
  const isLiveDocument = (document: StoredDocument): boolean => shard.documents.get(document.id)?.seqNo === document.seqNo;
  if (onlyExpungeDeletes) {
    const hasDeletedDocuments = shard.luceneSegments.some((segment) => segment.documents.some((document) => !isLiveDocument(document)));
    if (!hasDeletedDocuments) return;
    const merged = shard.luceneSegments
      .map((segment) => segment.documents.filter(isLiveDocument))
      .filter((documents) => documents.length > 0);
    const replacement: LuceneSegmentState[] = [];
    for (const documents of merged) {
      const next = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, documents, false);
      replacement.push(...next.segments);
      shard.nextLuceneSegmentGeneration = next.nextGeneration;
    }
    shard.luceneSegments = replacement;
    shard.activeLuceneSegmentGeneration = undefined;
    return;
  }

  const targetSegmentCount = maxNumSegments === -1 ? 1 : maxNumSegments;
  const liveDocuments = [...shard.documents.values()].sort((left, right) => left.id.localeCompare(right.id));
  if (shard.luceneSegments.length <= targetSegmentCount
    && shard.luceneSegments.every((segment) => segment.documents.every(isLiveDocument))) return;
  const count = Math.min(targetSegmentCount, liveDocuments.length);
  const replacement: LuceneSegmentState[] = [];
  for (let segmentIndex = 0; segmentIndex < count; segmentIndex += 1) {
    const start = Math.floor(segmentIndex * liveDocuments.length / count);
    const end = Math.floor((segmentIndex + 1) * liveDocuments.length / count);
    const next = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, liveDocuments.slice(start, end), false);
    replacement.push(...next.segments);
    shard.nextLuceneSegmentGeneration = next.nextGeneration;
  }
  shard.luceneSegments = replacement;
  shard.activeLuceneSegmentGeneration = undefined;
}

function luceneVectorFormatName(indexType: string): string | undefined {
  switch (indexType) {
    case "hnsw": return "ES93HnswVectorsFormat";
    case "int8_hnsw":
    case "int4_hnsw": return "ES94HnswScalarQuantizedVectorsFormat";
    case "bbq_hnsw": return "ES93HnswBinaryQuantizedVectorsFormat";
    case "flat": return "ES93FlatVectorFormat";
    case "int8_flat":
    case "int4_flat": return "ES94ScalarQuantizedVectorsFormat";
    case "bbq_flat": return "ES93BinaryQuantizedVectorsFormat";
    case "bbq_disk": return "ES950DiskBBQVectorsFormat";
    default: return undefined;
  }
}

function vectorFormatAttributesForSegment(
  documents: StoredDocument[],
  mappings: Record<string, unknown>,
): Record<string, string> {
  const fieldsByFormat = new Map<string, Set<string>>();
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (mapping.type === "dense_vector") {
        if (mapping.index === false) continue;
        const elementType = String(mapping.element_type ?? "float");
        const dimensions = Number(mapping.dims);
        const hasVector = documents.some((document) => storedDenseVector(
          getFieldValue(document.source, path),
          elementType,
          Number.isSafeInteger(dimensions) && dimensions > 0 ? dimensions : undefined,
        ) !== undefined);
        if (!hasVector) continue;
        const indexOptions = objectRecord(mapping.index_options);
        const formatName = luceneVectorFormatName(String(indexOptions?.type ?? "hnsw"));
        if (!formatName) continue;
        const fields = fieldsByFormat.get(formatName) ?? new Set<string>();
        fields.add(path);
        fieldsByFormat.set(formatName, fields);
      } else {
        const nestedProperties = objectRecord(mapping.properties);
        if (nestedProperties) visit(nestedProperties, path);
      }
    }
  };
  const rootProperties = objectRecord(mappings.properties);
  if (rootProperties) visit(rootProperties);
  return Object.fromEntries([...fieldsByFormat]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([format, fields]) => [format, `[${[...fields].sort().join(", ")}]`]));
}

export const DEFAULT_SEMANTIC_TEXT_INFERENCE_ID = ".elser-2-elasticsearch";

type SemanticTextEmbeddingExecutor = (
  inferenceId: string,
  inputs: string[],
  inputType: "ingest" | "search",
  timeoutMs: number,
) => Promise<SemanticTextVector[]>;

type SemanticFieldEmbeddingExecutor = (
  inferenceId: string,
  inputs: unknown[],
  inputType: "ingest" | "search",
  timeoutMs: number,
) => Promise<number[][]>;

export type IndexTransform = "clone" | "shrink" | "split";

export interface RestoreSnapshotOptions {
  indices?: string[];
  ignoreUnavailable?: boolean;
  renamePattern?: string;
  renameReplacement?: string;
  includeAliases?: boolean;
  indexSettings?: Record<string, unknown>;
  ignoreIndexSettings?: string[];
  includeGlobalState?: boolean;
  featureStates?: string[];
}

export interface LocalShardCopy {
  index: string;
  shardId: number;
}

export interface ShardRecoveryDescriptor {
  recoveryId: string;
  index: string;
  indexUuid: string;
  shardId: number;
  nextSequenceNumber: number;
  primaryTerm: number;
  eventLogPosition: number;
  eventLogHash: string;
  documentCount: number;
  totalBytes: number;
  sourceNodeId: string;
  targetNodeId: string;
  type: "PEER" | "LOCAL_SHARDS";
}

export interface ShardRecoveryPage {
  offset: number;
  nextOffset: number;
  done: boolean;
  byteLength: number;
  chunkBase64: string;
}

interface IncomingShardRecoveryData {
  chunks: Buffer[];
  receivedBytes: number;
}

interface ShardRecoverySession<T> {
  descriptor: ShardRecoveryDescriptor;
  value: T;
  expiresAt: number;
}

export interface WriteResult {
  _index: string;
  _id: string;
  _version: number;
  result: "created" | "updated" | "noop";
  _seq_no: number;
  _primary_term: number;
  failure_store?: "used";
}

type FailureStoreWriteContext = {
  originalSource: DocumentSource;
  failureSource?: DocumentSource;
  dataStreamName?: string;
  logicalTargetName?: string;
  stage: "pre_index" | "pipeline" | "mapping";
  documentId: string;
  routing?: string;
  pipelineName?: string;
  pipelineTrace: string[];
};

export interface DeleteResult {
  _index: string;
  _id: string;
  _version: number;
  result: "deleted";
  _seq_no: number;
  _primary_term: number;
}

export interface QueryDocumentSnapshot {
  _index: string;
  _id: string;
  _source: DocumentSource;
  sourceNumberTokens?: JsonNumberTokens;
  semanticTextInferenceFields?: Record<string, SemanticTextInferenceField>;
  _seq_no: number;
  _primary_term: number;
  _routing?: string;
}

export interface DocumentResult extends WriteResult {
  _source: DocumentSource;
}

export type AliasAction =
  | { action: "add" | "remove"; indices: string[]; aliases: string[]; options?: Record<string, unknown>; mustExist?: boolean }
  | { action: "remove_index"; indices: string[]; mustExist?: boolean };

export type DataStreamModifyAction =
  | { action: "add_backing_index" | "remove_backing_index" | "delete_backing_index"; dataStream: string; index: string; failureStore?: boolean };

export interface ClusterHealth {
  cluster_name: string;
  status: "green" | "yellow" | "red";
  timed_out: false;
  number_of_nodes: number;
  number_of_data_nodes: number;
  active_primary_shards: number;
  active_shards: number;
  relocating_shards: 0;
  initializing_shards: 0;
  unassigned_shards: number;
  delayed_unassigned_shards: number;
  number_of_pending_tasks: 0;
  number_of_in_flight_fetch: 0;
  task_max_waiting_in_queue_millis: 0;
  active_shards_percent_as_number: number;
}

function clone<T>(value: T): T {
  return structuredClone(value);
}

function isRecoveryStoredDocument(value: unknown, shardId: number): value is StoredDocument {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const document = value as Partial<StoredDocument>;
  return typeof document.id === "string"
    && document.shardId === shardId
    && document.source !== null
    && typeof document.source === "object"
    && !Array.isArray(document.source)
    && Number.isSafeInteger(document.version)
    && (document.version ?? 0) > 0
    && Number.isSafeInteger(document.seqNo)
    && (document.seqNo ?? -1) >= 0
    && Number.isSafeInteger(document.primaryTerm)
    && (document.primaryTerm ?? 0) > 0
    && typeof document.indexedAt === "string"
    && (document.sourceNumberTokens === undefined || isJsonNumberTokens(document.sourceNumberTokens))
    && (document.rankVectorValues === undefined || isStoredRankVectorValuesMap(document.rankVectorValues))
    && (document.routing === undefined || typeof document.routing === "string");
}

type SecurityTokenPrincipal = Pick<SecurityAccessTokenRecord,
  "username" | "roles" | "metadata" | "roleDefinitions" | "authenticationType">
  & Partial<Pick<SecurityAccessTokenRecord, "full_name" | "email" | "limitedBy" | "apiKey" | "authenticationRealm" | "lookupRealm" | "oidcSession" | "samlSession">>;

function hashSecurityToken(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

function createSecurityTokenRecord(
  principal: SecurityTokenPrincipal,
  includeRefreshToken: boolean,
): { token: SecurityAccessTokenRecord; accessToken: string; refreshToken?: string } {
  const now = Date.now();
  const accessToken = randomBytes(32).toString("base64");
  const refreshToken = includeRefreshToken ? randomBytes(32).toString("base64") : undefined;
  return {
    token: {
      accessTokenHash: hashSecurityToken(accessToken),
      ...(refreshToken === undefined ? {} : { refreshTokenHash: hashSecurityToken(refreshToken) }),
      username: principal.username,
      roles: [...principal.roles],
      ...(principal.full_name === undefined ? {} : { full_name: principal.full_name }),
      ...(principal.email === undefined ? {} : { email: principal.email }),
      metadata: clone(principal.metadata),
      roleDefinitions: clone(principal.roleDefinitions),
      ...(principal.limitedBy === undefined ? {} : { limitedBy: clone(principal.limitedBy) }),
      ...(principal.apiKey === undefined ? {} : { apiKey: clone(principal.apiKey) }),
      ...(principal.authenticationRealm === undefined ? {} : { authenticationRealm: clone(principal.authenticationRealm) }),
      ...(principal.lookupRealm === undefined ? {} : { lookupRealm: clone(principal.lookupRealm) }),
      ...(principal.oidcSession === undefined ? {} : { oidcSession: clone(principal.oidcSession) }),
      ...(principal.samlSession === undefined ? {} : { samlSession: clone(principal.samlSession) }),
      authenticationType: principal.authenticationType,
      createdAt: now,
      expiresAt: now + 20 * 60 * 1000,
      ...(refreshToken === undefined ? {} : { refreshExpiresAt: now + 24 * 60 * 60 * 1000 }),
    },
    accessToken,
    ...(refreshToken === undefined ? {} : { refreshToken }),
  };
}

function redactEsqlSecrets(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(redactEsqlSecrets);
  if (value === null || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([key, entry]) => [
    key,
    /(?:secret|password|token|access.?key|credential)/i.test(key) ? "::es_redacted::" : redactEsqlSecrets(entry),
  ]));
}

function preserveRedactedEsqlSecrets(incoming: unknown, previous: unknown): unknown {
  if (incoming === "::es_redacted::") return previous === undefined ? incoming : clone(previous);
  if (Array.isArray(incoming)) return incoming.map((entry, index) => preserveRedactedEsqlSecrets(entry, Array.isArray(previous) ? previous[index] : undefined));
  if (incoming === null || typeof incoming !== "object") return clone(incoming);
  const previousRecord = previous !== null && typeof previous === "object" && !Array.isArray(previous)
    ? previous as Record<string, unknown>
    : {};
  return Object.fromEntries(Object.entries(incoming as Record<string, unknown>).map(([key, entry]) => [
    key,
    preserveRedactedEsqlSecrets(entry, previousRecord[key]),
  ]));
}

const MAX_PRIMARY_PROPOSAL_ATTEMPTS = 4;

async function retryStalePrimaryProposal<T>(operation: () => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await operation();
    } catch (error) {
      const retryable = error instanceof ApiError
        && error.statusCode === 409
        && error.type === "version_conflict_engine_exception"
        && (error.message === "event proposal is based on a stale committed log position"
          || error.message === "the document changed while the primary prepared its write");
      if (!retryable || attempt >= MAX_PRIMARY_PROPOSAL_ATTEMPTS) throw error;
    }
  }
}

function createIndexState(metadata: IndexMetadata): IndexState {
  const versionedMetadata: IndexMetadata = {
    ...metadata,
    metadataVersion: metadata.metadataVersion ?? 1,
    mappingVersion: metadata.mappingVersion ?? 1,
    settingsVersion: metadata.settingsVersion ?? 1,
    aliasesVersion: metadata.aliasesVersion ?? 1,
  };
  return {
    metadata: versionedMetadata,
    shards: Array.from({ length: primaryShardCount(versionedMetadata) }, (_, id): IndexShardState => ({
      id,
      documents: new Map(),
      invertedIndex: createInvertedIndex(),
      luceneSegments: [],
      nextLuceneSegmentGeneration: 0,
      activeLuceneSegmentGeneration: undefined,
      nextSeqNo: 0,
      primaryTerm: 1,
      retentionLeases: new Map(),
      retentionLeasesVersion: 0,
    })),
  };
}

function updateIndexMetadataVersions(previous: IndexMetadata, next: IndexMetadata): IndexMetadata {
  const previousContent = { ...previous };
  const nextContent = { ...next };
  delete previousContent.metadataVersion;
  delete previousContent.mappingVersion;
  delete previousContent.settingsVersion;
  delete previousContent.aliasesVersion;
  delete nextContent.metadataVersion;
  delete nextContent.mappingVersion;
  delete nextContent.settingsVersion;
  delete nextContent.aliasesVersion;
  const metadataChanged = JSON.stringify(previousContent) !== JSON.stringify(nextContent);
  const mappingChanged = JSON.stringify(previous.mappings) !== JSON.stringify(next.mappings);
  const settingsChanged = JSON.stringify(previous.settings) !== JSON.stringify(next.settings);
  const aliasesChanged = JSON.stringify(previous.aliases) !== JSON.stringify(next.aliases);
  const nextVersion = (previousVersion: number | undefined, incomingVersion: number | undefined, changed: boolean): number => {
    const current = Math.max(previousVersion ?? 1, incomingVersion ?? 1);
    const result = current + (changed ? 1 : 0);
    if (!Number.isSafeInteger(result)) throw new RangeError("index metadata version exceeds the safe integer range");
    return result;
  };
  return {
    ...next,
    metadataVersion: nextVersion(previous.metadataVersion, next.metadataVersion, metadataChanged),
    mappingVersion: nextVersion(previous.mappingVersion, next.mappingVersion, mappingChanged),
    settingsVersion: nextVersion(previous.settingsVersion, next.settingsVersion, settingsChanged),
    aliasesVersion: nextVersion(previous.aliasesVersion, next.aliasesVersion, aliasesChanged),
  };
}

function shardCopyKey(metadata: IndexMetadata, shardId: number): string {
  return `${metadata.uuid ?? metadata.name}:${shardId}`;
}

function documentsForIndex(state: IndexState): StoredDocument[] {
  return state.shards.flatMap((shard) => [...shard.documents.values()]);
}

function queryContextsForIndices(
  preferredIndices: IndexState[],
  availableIndices: IndexState[],
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
  referencedIndices: ReadonlySet<string> = new Set(),
): {
  documentsByIndex: Map<string, StoredDocument[]>;
  indexAnalysisContextsByName: Map<string, SearchIndexAnalysisContext>;
} {
  const selectedNames = new Set([...preferredIndices.map((state) => state.metadata.name), ...referencedIndices]);
  const indicesByName = new Map(availableIndices
    .filter((state) => selectedNames.has(state.metadata.name))
    .map((state) => [state.metadata.name, state]));
  for (const state of preferredIndices) indicesByName.set(state.metadata.name, state);
  const selectedIndices = [...indicesByName.values()];
  return {
    documentsByIndex: new Map(selectedIndices.map((state) => [state.metadata.name, documentsForIndex(state)])),
    indexAnalysisContextsByName: new Map(selectedIndices.map((state) => {
      const synonymSets = loadedSynonymSets?.get(state.metadata.name);
      return [state.metadata.name, {
        mappings: state.metadata.mappings,
        settings: state.metadata.settings,
        ...(synonymSets ? { synonymSets } : {}),
      }];
    })),
  };
}

function searchStatesForIndex(
  state: IndexState,
  routing?: string,
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
): SearchIndexState[] {
  const shardIds = routing === undefined
    ? state.shards.map((shard) => shard.id)
    : [...new Set(routing.split(",").flatMap((value) => shardsForRouting(state.metadata, value)))];
  return shardIds.flatMap((shardId) => {
    const shard = state.shards[shardId];
    const synonymSets = loadedSynonymSets?.get(state.metadata.name);
    return shard ? [{
      metadata: state.metadata,
      shardId,
      documents: shard.documents,
      invertedIndex: shard.invertedIndex,
      ...(synonymSets ? { synonymSets } : {}),
    }] : [];
  });
}

function searchStatesForIndices(
  indices: IndexState[],
  routing?: string,
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
): SearchIndexState[] {
  return indices.flatMap((state) => searchStatesForIndex(state, routing, loadedSynonymSets));
}

function shardsForIndex(state: IndexState, routing?: string): IndexShardState[] {
  return searchStatesForIndex(state, routing).flatMap(({ shardId }) => state.shards[shardId] ? [state.shards[shardId]!] : []);
}

function shardFor(state: IndexState, id: string, routing?: string): IndexShardState {
  const shardId = shardForDocument(state.metadata, id, routing);
  const shard = state.shards[shardId];
  if (!shard) throw new Error(`Index [${state.metadata.name}] is missing primary shard [${shardId}]`);
  return shard;
}

function shardContainingDocument(state: IndexState, id: string, routing?: string): IndexShardState | undefined {
  return shardFor(state, id, routing);
}

function assertIndexName(name: string): void {
  if (!name || name.length > 255 || !/^[a-z0-9.][a-z0-9._-]*$/.test(name) || name === "." || name === "..") {
    throw badRequest(`Invalid index name [${name}]. Index names must be lowercase and may contain letters, digits, dots, hyphens, and underscores.`);
  }
}

function assertDataStreamName(name: string): void {
  assertIndexName(name);
  if (!/^[a-z0-9][a-z0-9._-]*$/.test(name) || name.startsWith(".ds-")) {
    throw badRequest(`Invalid data stream name [${name}]. Data stream names must start with a lowercase letter or digit and cannot use the .ds- prefix.`);
  }
}

function normalizeDataStreamOptions(value: unknown): Record<string, unknown> {
  const options = objectRecord(value);
  if (!options) throw badRequest("data stream options must be an object");
  const unknownOption = Object.keys(options).find((key) => key !== "failure_store");
  if (unknownOption) throw badRequest(`unsupported data stream option [${unknownOption}]`);
  if (options.failure_store === undefined) return clone(options);
  const failureStore = objectRecord(options.failure_store);
  if (!failureStore) throw badRequest("data stream option [failure_store] must be an object");
  const unsupportedFailureStoreOption = Object.keys(failureStore).find((key) => key !== "enabled" && key !== "lifecycle");
  if (unsupportedFailureStoreOption) {
    throw badRequest(`unsupported failure store option [${unsupportedFailureStoreOption}]`);
  }
  if (failureStore.enabled !== undefined && typeof failureStore.enabled !== "boolean") {
    throw badRequest("data stream option [failure_store.enabled] must be a boolean");
  }
  if (failureStore.lifecycle !== undefined) {
    const lifecycle = objectRecord(failureStore.lifecycle);
    if (!lifecycle) throw badRequest("data stream option [failure_store.lifecycle] must be an object");
    const unsupportedLifecycleOption = Object.keys(lifecycle).find((key) => key !== "enabled" && key !== "data_retention");
    if (unsupportedLifecycleOption) {
      throw badRequest(`unsupported failure store lifecycle option [${unsupportedLifecycleOption}]`);
    }
    if (lifecycle.enabled !== undefined && typeof lifecycle.enabled !== "boolean") {
      throw badRequest("data stream option [failure_store.lifecycle.enabled] must be a boolean");
    }
    const retention = lifecycle.data_retention;
    if (retention !== undefined && retention !== -1 && retention !== 0
      && (typeof retention !== "string" || ilmDurationMilliseconds(retention) === undefined)) {
      throw badRequest("data stream option [failure_store.lifecycle.data_retention] must be a time value, [-1], or [0]");
    }
  }
  return clone(options);
}

function assertSource(source: unknown): asserts source is DocumentSource {
  if (!source || typeof source !== "object" || Array.isArray(source)) {
    throw badRequest("Document source must be a JSON object.");
  }
}

function validateWriteOptions(options: WriteOptions): void {
  if (options.sourceNumberTokens !== undefined && !isJsonNumberTokens(options.sourceNumberTokens)) {
    throw badRequest("[sourceNumberTokens] must contain JSON number tokens by field path");
  }
  const hasSeqNo = options.ifSeqNo !== undefined;
  const hasPrimaryTerm = options.ifPrimaryTerm !== undefined;
  if (hasSeqNo !== hasPrimaryTerm) {
    throw badRequest("[if_seq_no] and [if_primary_term] must be specified together");
  }
  if (hasSeqNo && options.version !== undefined) {
    throw badRequest("[version] cannot be used with [if_seq_no] and [if_primary_term]");
  }
  if (hasSeqNo && (!Number.isSafeInteger(options.ifSeqNo) || options.ifSeqNo! < 0
    || !Number.isSafeInteger(options.ifPrimaryTerm) || options.ifPrimaryTerm! < 1)) {
    throw badRequest("[if_seq_no] must be a non-negative integer and [if_primary_term] must be a positive integer");
  }
  if (options.version !== undefined && (!Number.isSafeInteger(options.version) || options.version < 0)) {
    throw badRequest("[version] must be a non-negative integer");
  }
  if (options.versionType !== undefined && !["internal", "external", "external_gte", "force"].includes(options.versionType)) {
    throw badRequest("[version_type] must be [internal], [external], [external_gte], or [force]");
  }
  if (options.versionType !== undefined && options.version === undefined) {
    throw badRequest("[version_type] requires [version]");
  }
}

function assertWriteConditions(previous: StoredDocument | undefined, options: WriteOptions): void {
  if (options.ifSeqNo !== undefined
    && (!previous || previous.seqNo !== options.ifSeqNo || previous.primaryTerm !== options.ifPrimaryTerm)) {
    throw conflict("version_conflict_engine_exception", "document has changed since it was last read");
  }
  if (options.version === undefined) return;
  const currentVersion = previous?.version ?? 0;
  const versionType = options.versionType ?? "internal";
  const valid = versionType === "internal" ? options.version === currentVersion
    : versionType === "external" ? options.version > currentVersion
      : versionType === "external_gte" ? options.version >= currentVersion
        : true;
  if (!valid) {
    throw conflict("version_conflict_engine_exception", `version conflict, current version [${currentVersion}] is not compatible with requested version [${options.version}]`);
  }
}

function nextDocumentVersion(previous: StoredDocument | undefined, options: WriteOptions): number {
  if (options.version === undefined) return (previous?.version ?? 0) + 1;
  if (options.versionType === undefined || options.versionType === "internal") return (previous?.version ?? 0) + 1;
  return options.version;
}

function mergeObjects(target: DocumentSource, source: DocumentSource): DocumentSource {
  const result = clone(target);
  for (const [key, value] of Object.entries(source)) {
    const previous = result[key];
    if (
      previous !== null && typeof previous === "object" && !Array.isArray(previous) &&
      value !== null && typeof value === "object" && !Array.isArray(value)
    ) {
      result[key] = mergeObjects(previous as DocumentSource, value as DocumentSource);
    } else {
      result[key] = clone(value);
    }
  }
  return result;
}

function mergeEnrichFields(existing: unknown, incoming: unknown): unknown {
  if (existing === null || existing === undefined) return clone(incoming);
  if (!existing || typeof existing !== "object" || Array.isArray(existing)
    || !incoming || typeof incoming !== "object" || Array.isArray(incoming)) return clone(existing);
  const result = clone(existing as DocumentSource);
  for (const [key, value] of Object.entries(incoming as DocumentSource)) {
    result[key] = key in result ? mergeEnrichFields(result[key], value) : clone(value);
  }
  return result;
}

function mergeRecords(target: Record<string, unknown>, source: Record<string, unknown>): Record<string, unknown> {
  const result = clone(target);
  for (const [key, value] of Object.entries(source)) {
    const previous = result[key];
    if (
      previous !== null && typeof previous === "object" && !Array.isArray(previous) &&
      value !== null && typeof value === "object" && !Array.isArray(value)
    ) {
      result[key] = mergeRecords(previous as Record<string, unknown>, value as Record<string, unknown>);
    } else {
      result[key] = clone(value);
    }
  }
  return result;
}

function mergeIngestJsonRoot(target: DocumentSource, incoming: Record<string, unknown>, recursive: boolean): DocumentSource {
  const result: DocumentSource = {};
  const set = (record: DocumentSource, key: string, value: unknown): void => {
    Object.defineProperty(record, key, { value, enumerable: true, configurable: true, writable: true });
  };
  for (const [key, value] of Object.entries(target)) set(result, key, value);
  for (const [key, value] of Object.entries(incoming)) {
    const previous = target[key];
    if (recursive && previous !== null && typeof previous === "object" && !Array.isArray(previous)
      && value !== null && typeof value === "object" && !Array.isArray(value)) {
      set(result, key, mergeIngestJsonRoot(previous as DocumentSource, value as Record<string, unknown>, true));
    } else {
      set(result, key, value);
    }
  }
  return result;
}

function replaceIngestDocumentSource(source: DocumentSource, replacement: DocumentSource): void {
  const ingestMetadata = source._ingest;
  for (const key of Object.keys(source)) delete source[key];
  for (const [key, value] of Object.entries(replacement)) {
    Object.defineProperty(source, key, { value, enumerable: true, configurable: true, writable: true });
  }
  if (ingestMetadata !== undefined) source._ingest = ingestMetadata;
}

function ingestJsonNumberTokensAtTarget(tokens: JsonNumberTokens | undefined, target: string): JsonNumberTokens | undefined {
  if (!tokens) return undefined;
  const prefixed: JsonNumberTokens = {};
  for (const [path, values] of Object.entries(tokens)) prefixed[path.length === 0 ? target : `${target}.${path}`] = [...values];
  return prefixed;
}

function flattenSettings(value: Record<string, unknown>, prefix = ""): Record<string, unknown> {
  const flattened: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    safePathSegments(path);
    if (entry !== null && typeof entry === "object" && !Array.isArray(entry)) {
      Object.assign(flattened, flattenSettings(entry as Record<string, unknown>, path));
    } else {
      flattened[path] = entry;
    }
  }
  return flattened;
}

function normalizeIndexSettingsUpdate(update: Record<string, unknown>): Record<string, unknown> {
  const wrapper = objectRecord(update.settings);
  if (update.settings !== undefined && !wrapper) throw badRequest("index settings [settings] must be an object");
  const source = wrapper ?? update;
  const normalized: Record<string, unknown> = {};
  const addSetting = (name: string, value: unknown): void => {
    const path = name.startsWith("index.") ? name : `index.${name}`;
    safePathSegments(path);
    normalized[path] = clone(value);
    setSafePathValue(normalized, path, value, { cloneValue: clone });
    if (value !== null && typeof value === "object" && !Array.isArray(value)) {
      for (const [nestedName, nestedValue] of Object.entries(flattenSettings(value as Record<string, unknown>))) {
        const nestedPath = `${path}.${nestedName}`;
        normalized[nestedPath] = clone(nestedValue);
        setSafePathValue(normalized, nestedPath, nestedValue, { cloneValue: clone });
      }
    }
  };

  for (const [name, value] of Object.entries(source)) {
    if (name === "index" && value !== null && typeof value === "object" && !Array.isArray(value)) {
      normalized.index = clone(value);
      for (const [nestedName, nestedValue] of Object.entries(flattenSettings(value as Record<string, unknown>))) {
        const path = `index.${nestedName}`;
        normalized[path] = clone(nestedValue);
        setSafePathValue(normalized, path, nestedValue, { cloneValue: clone });
      }
      continue;
    }
    addSetting(name, value);
  }
  return normalized;
}

function mergeIndexSettingsUpdate(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const merged = mergeRecords(current, update);
  let resetToDefaults = false;
  for (const [name, value] of Object.entries(flattenSettings(update))) {
    if (value !== null) continue;
    resetToDefaults = true;
    deleteNestedSetting(merged, name);
    if (name.startsWith("index.")) deleteNestedSetting(merged, name.slice("index.".length));
  }
  return resetToDefaults ? indexSettingsWithDefaults(merged) : merged;
}

function indexSettingsMissingFromCurrent(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const missing: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(flattenSettings(update))) {
    if (getSetting(current, name) !== undefined) continue;
    missing[name] = clone(value);
    setSafePathValue(missing, name, value, { cloneValue: clone });
  }
  return missing;
}

function mergeClusterSettingsScope(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const next = { ...current };
  for (const [key, value] of Object.entries(flattenSettings(update))) {
    if (value === null) delete next[key];
    else next[key] = clone(value);
  }
  return next;
}

const INGEST_PIPELINE_MAX_PIPELINES_SETTING = "ingest.pipeline.max_pipelines";
const INGEST_PIPELINE_MAX_SIZE_SETTING = "ingest.pipeline.max_pipeline_size";
const INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING = "ingest.pipeline.max_total_metadata_size";
const DEFAULT_INGEST_PIPELINE_MAX_SIZE = 1_048_576;
const DEFAULT_INGEST_PIPELINE_MAX_TOTAL_SIZE = 26_214_400;

function parseIngestPipelineByteSize(value: unknown): number | undefined {
  if (typeof value === "number") {
    if (value === -1) return value;
    if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0) return undefined;
    return BigInt(value) <= (1n << 63n) - 1n ? value : undefined;
  }
  if (typeof value !== "string") return undefined;
  const normalized = value.trim().toLowerCase();
  if (normalized === "0" || normalized === "0b") return 0;
  if (normalized === "-1" || normalized === "-1b") return -1;
  const match = /^(\d+(?:\.\d{1,2})?)\s*(pb|p|tb|t|gb|g|mb|m|kb|k|b)$/u.exec(normalized);
  if (!match) return undefined;
  const unit = match[2]!;
  const power = unit === "pb" || unit === "p" ? 5
    : unit === "tb" || unit === "t" ? 4
      : unit === "gb" || unit === "g" ? 3
        : unit === "mb" || unit === "m" ? 2
          : unit === "kb" || unit === "k" ? 1 : 0;
  const amountParts = match[1]!.split(".");
  if (power === 0 && amountParts.length > 1) return undefined;
  const decimalPlaces = amountParts[1]?.length ?? 0;
  const numerator = BigInt(amountParts.join(""));
  const denominator = 10n ** BigInt(decimalPlaces);
  const multiplier = 1_024n ** BigInt(power);
  const bytes = (numerator * multiplier + denominator - 1n) / denominator;
  if (bytes > (1n << 63n) - 1n) return undefined;
  return Number(bytes);
}

function variableIntSize(value: number): number {
  let remaining = Math.max(0, Math.trunc(value));
  let size = 1;
  while (remaining >= 128) {
    remaining = Math.floor(remaining / 128);
    size += 1;
  }
  return size;
}

function serializedIngestStringSize(value: string): number {
  return variableIntSize(value.length) + Buffer.byteLength(value, "utf8");
}

function ingestPipelineConfigsMatch(requested: IngestPipelineDefinition, stored: IngestPipelineDefinition): boolean {
  const managedFields = new Set(["created_date_millis", "modified_date_millis"]);
  const equal = (left: unknown, right: unknown, root = false): boolean => {
    if (Object.is(left, right)) return true;
    if (Array.isArray(left) || Array.isArray(right)) {
      return Array.isArray(left) && Array.isArray(right)
        && left.length === right.length
        && left.every((value, index) => equal(value, right[index]));
    }
    if (left === null || right === null || typeof left !== "object" || typeof right !== "object") return false;
    const leftObject = left as Record<string, unknown>;
    const rightObject = right as Record<string, unknown>;
    const leftKeys = Object.keys(leftObject).filter((key) => !root || !managedFields.has(key)).sort();
    const rightKeys = Object.keys(rightObject).filter((key) => !root || !managedFields.has(key)).sort();
    return leftKeys.length === rightKeys.length
      && leftKeys.every((key, index) => key === rightKeys[index] && equal(leftObject[key], rightObject[key]));
  };
  return equal(requested, stored, true);
}

function serializedIngestPipelineSize(name: string, pipeline: IngestPipelineDefinition): number {
  const numberTokens = jsonNumberTokensFor(pipeline);
  const numberTokenOffsets = new Map<string, number>();
  const numberTokenAt = (path: string): string | undefined => {
    const tokens = numberTokens?.[path];
    if (!tokens) return undefined;
    const offset = numberTokenOffsets.get(path) ?? 0;
    numberTokenOffsets.set(path, offset + 1);
    return tokens[offset];
  };
  const writeGenericValueSize = (value: unknown, path: string): number => {
    if (value === null || value === undefined) return 1;
    if (typeof value === "string") return 1 + serializedIngestStringSize(value);
    if (typeof value === "boolean") return 2;
    if (typeof value === "number") {
      const token = numberTokenAt(path);
      if (!Number.isFinite(value) || token && /[.eE]/u.test(token) || !token && !Number.isInteger(value)) return 9;
      let integer: bigint;
      try {
        integer = BigInt(token ?? String(value));
      } catch {
        return 9;
      }
      if (integer >= -2_147_483_648n && integer <= 2_147_483_647n) return 5;
      if (integer >= -9_223_372_036_854_775_808n && integer <= 9_223_372_036_854_775_807n) return 9;
      return 1 + serializedIngestStringSize(integer.toString());
    }
    if (Array.isArray(value)) {
      return 1 + variableIntSize(value.length)
        + value.reduce((size, entry) => size + writeGenericValueSize(entry, path), 0);
    }
    if (typeof value === "object") {
      const entries = Object.entries(value);
      return 1 + variableIntSize(entries.length) + entries.reduce((size, [key, entry]) => {
        const childPath = path ? path + "." + key : key;
        return size
          + 1 + serializedIngestStringSize(key)
          + writeGenericValueSize(entry, childPath);
      }, 0);
    }
    return 1;
  };
  return serializedIngestStringSize(name) + writeGenericValueSize(pipeline, "");
}

function formatIngestPipelineByteSize(bytes: number): string {
  if (bytes < 0) return String(bytes) + "b";
  const units = [
    { divisor: 1_125_899_906_842_624, suffix: "pb" },
    { divisor: 1_099_511_627_776, suffix: "tb" },
    { divisor: 1_073_741_824, suffix: "gb" },
    { divisor: 1_048_576, suffix: "mb" },
    { divisor: 1_024, suffix: "kb" },
  ];
  const unit = units.find((candidate) => bytes >= candidate.divisor);
  if (!unit) return String(bytes) + "b";
  return (bytes / unit.divisor).toFixed(1).replace(/\.0$/u, "") + unit.suffix;
}

function validateIngestPipelineLimits(
  name: string,
  serializedSize: number,
  existingSizes: ReadonlyMap<string, number>,
  limits: { maxPipelines: number; maxPipelineSize: number; maxTotalSize: number },
): void {
  if (serializedSize > limits.maxPipelineSize) {
    throw badRequest(
      "pipeline [" + name + "] of size [" + formatIngestPipelineByteSize(serializedSize)
        + "] exceeds the maximum allowed size of [" + formatIngestPipelineByteSize(limits.maxPipelineSize)
        + "]; this limit is controlled by the [" + INGEST_PIPELINE_MAX_SIZE_SETTING + "] setting",
    );
  }
  const replacedSize = existingSizes.get(name) ?? 0;
  if (!existingSizes.has(name) && existingSizes.size >= limits.maxPipelines) {
    throw badRequest(
      "could not create pipeline [" + name + "] because the maximum number of pipelines ["
        + limits.maxPipelines + "] would be exceeded; this limit is controlled by ["
        + INGEST_PIPELINE_MAX_PIPELINES_SETTING + "] setting",
    );
  }
  if (serializedSize <= replacedSize) return;
  let totalSize = serializedSize;
  for (const [existingName, existingSize] of existingSizes) {
    if (existingName !== name) totalSize += existingSize;
  }
  if (totalSize > limits.maxTotalSize) {
    throw badRequest(
      "could not store pipeline [" + name + "] because the total size of all ingest pipelines ["
        + formatIngestPipelineByteSize(totalSize) + "] would exceed the maximum allowed size of ["
        + formatIngestPipelineByteSize(limits.maxTotalSize) + "]; this limit is controlled by ["
        + INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING + "] setting",
    );
  }
}

const CLUSTER_SETTING_VALIDATORS: Record<string, (value: unknown) => boolean> = {
  "cluster.blocks.read_only": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "cluster.blocks.read_only_allow_delete": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.otel.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "streams.logs.ecs.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "xpack.metrics.exemplars.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "xpack.otel_data.histogram_field_type": (value) => value === "histogram" || value === "exponential_histogram",
  "search.allow_expensive_queries": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "search.knn_eval.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.rerank.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.rerank.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.completion.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.completion.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.dense_vector.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.command.dense_vector.limit": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "esql.command.dense_vector.batch_size": (value) => Number.isSafeInteger(value) && Number(value) >= 1 && Number(value) <= 1_000,
  "esql.command.dense_vector.default_inference_id": (value) => typeof value === "string" && (value.length === 0 || value.trim().length > 0),
  "esql.external.managed_identity.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "esql.query.max_fillnull_fields": (value) => Number.isSafeInteger(value) && Number(value) >= 1 && Number(value) <= 10_000,
  "esql.query.max_branch_count_per_merge": (value) => Number.isSafeInteger(value) && Number(value) >= 1,
  "xpack.prometheus.query.timeout": (value) => value === -1 || value === "-1"
    || typeof value === "string" && (durationMilliseconds(value) ?? 0) > 0
    || typeof value === "number" && Number.isFinite(value) && value > 0,
  "esql.query.metrics_info_max_time_range": (value) => value === -1 || value === "-1"
    || typeof value === "string" && (durationMilliseconds(value) ?? 0) > 0,
  "ingest.geoip.downloader.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "ingest.geoip.downloader.eager.download": (value) => typeof value === "boolean" || value === "true" || value === "false",
  [INGEST_PIPELINE_MAX_PIPELINES_SETTING]: (value) => Number.isSafeInteger(Number(value))
    && Number(value) >= 1 && Number(value) <= 2_147_483_647,
  [INGEST_PIPELINE_MAX_SIZE_SETTING]: (value) => parseIngestPipelineByteSize(value) !== undefined,
  [INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING]: (value) => parseIngestPipelineByteSize(value) !== undefined,
  "ingest.geoip.downloader.poll.interval": (value) => {
    const duration = durationMilliseconds(value);
    return duration !== undefined && duration >= 86_400_000;
  },
  "slm.retention_schedule": (value) => {
    if (typeof value !== "string") return false;
    try {
      nextSlmExecution(value);
      return true;
    } catch {
      return false;
    }
  },
  "slm.retention_duration": (value) => {
    const duration = ilmDurationMilliseconds(value);
    return duration !== undefined && (duration === -1 || duration >= 0);
  },
  "data_streams.lifecycle.retention.default": validGlobalRetention,
  "data_streams.lifecycle.retention.max": validGlobalRetention,
  "data_streams.lifecycle.retention.failures_default": validGlobalRetention,
  "data_streams.lifecycle.poll_interval": (value) => {
    const duration = ilmDurationMilliseconds(value);
    return duration !== undefined && duration >= 1_000;
  },
  "data_streams.lifecycle.minimum.enabled": (value) => typeof value === "boolean" || value === "true" || value === "false",
  "data_streams.failure_store.enabled": (value) => Array.isArray(value)
    && value.every((pattern) => typeof pattern === "string" && pattern.length > 0),
  "cluster.lifecycle.default.rollover": (value) => {
    try {
      parseDataStreamRolloverConditions(value);
      return true;
    } catch {
      return false;
    }
  },
};

const CLUSTER_SETTING_DEFAULTS: Record<string, unknown> = {
  ...BALANCE_CLUSTER_SETTING_DEFAULTS,
  ...ALLOCATION_CONCURRENCY_DEFAULTS,
  ...SAME_SHARD_CLUSTER_SETTING_DEFAULTS,
  ...ALLOCATION_RECOVERY_DEFAULTS,
  ...DISK_CLUSTER_SETTING_DEFAULTS,
  [CLUSTER_ALLOCATION_ENABLE_SETTING]: "all",
  [CLUSTER_REBALANCE_ENABLE_SETTING]: "all",
  [CLUSTER_ALLOW_REBALANCE_SETTING]: "indices_all_active",
  [CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING]: -1,
  "cluster.blocks.read_only": false,
  "cluster.blocks.read_only_allow_delete": false,
  "streams.logs.enabled": false,
  "streams.logs.otel.enabled": false,
  "streams.logs.ecs.enabled": false,
  "xpack.metrics.exemplars.enabled": true,
  "xpack.otel_data.histogram_field_type": "exponential_histogram",
  "search.allow_expensive_queries": true,
  "search.knn_eval.enabled": true,
  "esql.command.rerank.enabled": true,
  "esql.command.rerank.limit": 1_000,
  "esql.command.completion.enabled": true,
  "esql.command.completion.limit": 100,
  "esql.command.dense_vector.enabled": true,
  "esql.command.dense_vector.limit": 1_000,
  "esql.command.dense_vector.batch_size": 20,
  "esql.command.dense_vector.default_inference_id": "",
  "esql.external.managed_identity.enabled": false,
  "esql.query.max_fillnull_fields": 1_000,
  "esql.query.max_branch_count_per_merge": 8,
  "xpack.prometheus.query.timeout": "2m",
  "esql.query.metrics_info_max_time_range": "1d",
  "ingest.geoip.downloader.enabled": true,
  "ingest.geoip.downloader.eager.download": false,
  "ingest.geoip.downloader.poll.interval": "3d",
  [INGEST_PIPELINE_MAX_PIPELINES_SETTING]: 10_000,
  [INGEST_PIPELINE_MAX_SIZE_SETTING]: "1mb",
  [INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING]: "25mb",
  "slm.retention_schedule": "0 30 1 * * ?",
  "slm.retention_duration": "1h",
  "data_streams.lifecycle.retention.default": -1,
  "data_streams.lifecycle.retention.max": -1,
  "data_streams.lifecycle.retention.failures_default": "30d",
  "data_streams.lifecycle.poll_interval": "5m",
  "data_streams.lifecycle.minimum.enabled": true,
  "cluster.lifecycle.default.rollover": DEFAULT_DATA_STREAM_LIFECYCLE_ROLLOVER,
};

function normalizeClusterSettingValue(name: string, value: unknown): unknown {
  const remoteValue = normalizeRemoteClusterSetting(name, value);
  if (remoteValue !== undefined) return remoteValue;
  if (name === CLUSTER_ALLOCATION_ENABLE_SETTING) {
    validateAllocationEnableValue(value, name);
    return String(value).toLowerCase();
  }
  if (name === CLUSTER_REBALANCE_ENABLE_SETTING) return validateRebalanceEnableValue(value, name);
  if (name === CLUSTER_ALLOW_REBALANCE_SETTING) return validateAllowRebalanceValue(value, name);
  if (name === CLUSTER_CONCURRENT_REBALANCE_SETTING || name === CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING) {
    return validateAllocationRebalanceLimit(value, name);
  }
  if (name === SAME_SHARD_HOST_SETTING) return validateSameShardHostValue(value, name);
  if ([NODE_CONCURRENT_RECOVERIES_SETTING, NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
    NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING, NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING].includes(name)) {
    return validateAllocationRecoveryLimit(value, name);
  }
  if ([BALANCE_SHARD_SETTING, BALANCE_INDEX_SETTING, BALANCE_WRITE_LOAD_SETTING, BALANCE_DISK_USAGE_SETTING].includes(name)) {
    return validateAllocationBalanceFactorValue(value, name);
  }
  if (name === BALANCE_THRESHOLD_SETTING) return validateAllocationBalanceThresholdValue(value, name);
  if (name === DISK_THRESHOLD_ENABLED_SETTING) return validateDiskThresholdEnabledValue(value, name);
  if (name === DISK_REROUTE_INTERVAL_SETTING) return validateDiskRerouteIntervalValue(value, name);
  if ([DISK_LOW_WATERMARK_SETTING, DISK_HIGH_WATERMARK_SETTING, DISK_FLOOD_STAGE_WATERMARK_SETTING,
    DISK_FROZEN_FLOOD_STAGE_WATERMARK_SETTING].includes(name as typeof DISK_LOW_WATERMARK_SETTING)) {
    return validateDiskWatermarkSettingValue(value, name);
  }
  if ([DISK_LOW_HEADROOM_SETTING, DISK_HIGH_HEADROOM_SETTING, DISK_FLOOD_STAGE_HEADROOM_SETTING,
    DISK_FROZEN_FLOOD_STAGE_HEADROOM_SETTING].includes(name as typeof DISK_LOW_HEADROOM_SETTING)) {
    return validateDiskMaxHeadroomValue(value, name);
  }
  if (name === CLUSTER_TOTAL_SHARDS_PER_NODE_SETTING) {
    return validateTotalShardsPerNodeValue(value, name);
  }
  if (/^cluster\.routing\.allocation\.(?:require|include|exclude)\..+$/.test(name)) {
    if (name.endsWith("._tier_preference")) throw badRequest(`[${name}] is only valid as an index allocation setting`);
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  if (name === "cluster.routing.allocation.awareness.attributes") {
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  if (/^cluster\.routing\.allocation\.awareness\.force\..+\.values$/.test(name)) {
    if (typeof value !== "string") throw badRequest(`[${name}] must be a string`);
    return value;
  }
  const validate = CLUSTER_SETTING_VALIDATORS[name];
  if (!validate) throw badRequest(`unknown cluster setting [${name}]`);
  if (!validate(value)) throw badRequest(`invalid value for cluster setting [${name}]`);
  return value === "true" || value === "false" ? value === "true" : value;
}

function getFieldValue(source: DocumentSource, path: string): unknown {
  if (path === "_index") return asAliasOptions(source._ingest)?.index;
  if (path === "_id") return ingestDocumentIdentity(source).id;
  if (path === "_routing") return ingestDocumentIdentity(source).routing;
  const segments = path.split(".");
  const read = (current: unknown, segmentIndex: number): unknown => {
    if (segmentIndex === segments.length) return current;
    if (Array.isArray(current)) {
      return current.flatMap((entry) => {
        const value = read(entry, segmentIndex);
        return value === undefined ? [] : [value];
      });
    }
    if (current === null || typeof current !== "object") return undefined;
    const object = current as Record<string, unknown>;
    const segment = segments[segmentIndex]!;
    return segment in object ? read(object[segment], segmentIndex + 1) : undefined;
  };
  return read(source, 0);
}

function flattenValues(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flattenValues) : [value];
}

function mappingAtPath(mappings: Record<string, unknown>, path: string): { mapping: Record<string, unknown> | undefined; multiField: boolean } {
  let current: Record<string, unknown> = mappings;
  let multiField = false;
  for (const segment of path.split(".")) {
    const properties = current.properties !== null && typeof current.properties === "object" && !Array.isArray(current.properties)
      ? current.properties as Record<string, unknown>
      : {};
    const fields = current.fields !== null && typeof current.fields === "object" && !Array.isArray(current.fields)
      ? current.fields as Record<string, unknown>
      : {};
    const isProperty = Object.hasOwn(properties, segment);
    const child = isProperty ? properties[segment] : fields[segment];
    if (child === null || typeof child !== "object" || Array.isArray(child)) return { multiField, mapping: undefined };
    if (!isProperty) multiField = true;
    current = child as Record<string, unknown>;
  }
  return { mapping: current, multiField };
}

function setFieldValue(source: DocumentSource, path: string, value: unknown): void {
  if (path === "_index") {
    const metadata = asAliasOptions(source._ingest) ?? {};
    metadata.index = value;
    source._ingest = metadata;
    return;
  }
  if (path === "_id" || path === "_routing") {
    const identity = ingestDocumentIdentity(source);
    const key = path === "_id" ? "id" : "routing";
    if (value === null || value === undefined) delete identity[key];
    else if (typeof value === "string" || typeof value === "number") identity[key] = String(value);
    else throw badRequest(`field [${path}] must be a string`);
    return;
  }
  setSafePathValue(source, path, value, {
    cloneValue: clone,
    emptyPathMessage: "processor field name must not be empty",
  });
}

function removeFieldValue(source: DocumentSource, path: string): boolean {
  const segments = safePathSegments(path, { allowEmpty: true });
  if (segments.length === 0) return false;
  let current: DocumentSource = source;
  for (const segment of segments.slice(0, -1)) {
    const next = current[segment];
    if (next === null || typeof next !== "object" || Array.isArray(next)) return false;
    current = next as DocumentSource;
  }
  const leaf = segments.at(-1)!;
  if (!Object.hasOwn(current, leaf)) return false;
  delete current[leaf];
  return true;
}

function getSetting(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  const segments = name.split(".");
  let value: unknown = settings[segments.shift() ?? ""];
  for (const segment of segments) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

function semanticTextMappings(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown>; nested: boolean }> {
  const found: Array<{ path: string; mapping: Record<string, unknown>; nested: boolean }> = [];
  const visit = (current: Record<string, unknown>, prefix = "", nested = false): void => {
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "semantic_text") found.push({ path, mapping, nested });
      if (objectRecord(mapping.properties)) visit(mapping, path, nested || mapping.type === "nested");
    }
  };
  visit(mappings);
  return found;
}

function semanticFieldMappings(mappings: Record<string, unknown>): Array<{
  path: string;
  mapping: Record<string, unknown>;
  nested: boolean;
  subobjectsDisabled: boolean;
}> {
  const found: Array<{ path: string; mapping: Record<string, unknown>; nested: boolean; subobjectsDisabled: boolean }> = [];
  const visit = (
    current: Record<string, unknown>,
    prefix = "",
    nested = false,
    parentSubobjectsDisabled = false,
  ): void => {
    const subobjectsDisabled = parentSubobjectsDisabled || current.subobjects === false;
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "semantic") found.push({ path, mapping, nested, subobjectsDisabled });
      if (objectRecord(mapping.properties)) {
        visit(mapping, path, nested || mapping.type === "nested", subobjectsDisabled);
      }
    }
  };
  visit(mappings);
  return found;
}

function validateSemanticTextMappings(mappings: Record<string, unknown>): void {
  for (const { path, mapping, nested } of semanticTextMappings(mappings)) {
    if (nested) throw badRequest(`semantic_text field [${path}] must not be inside a nested object`);
    for (const key of ["inference_id", "search_inference_id"] as const) {
      const value = mapping[key];
      if (value !== undefined && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic_text field [${path}] [${key}] must be a non-empty string`);
      }
    }
    if (mapping.chunking_settings !== undefined && !objectRecord(mapping.chunking_settings)) {
      throw badRequest(`semantic_text field [${path}] [chunking_settings] must be an object`);
    }
    if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
      throw badRequest(`semantic_text field [${path}] [index_options] must be an object`);
    }
  }
  validateSemanticMappings(mappings);
}

function validateSemanticMappings(mappings: Record<string, unknown>): void {
  for (const { path, mapping, nested, subobjectsDisabled } of semanticFieldMappings(mappings)) {
    if (nested) throw badRequest(`semantic field [${path}] must not be inside a nested object`);
    if (subobjectsDisabled) throw badRequest(`semantic field [${path}] must not be inside an object with [subobjects: false]`);
    for (const key of ["inference_id", "search_inference_id"] as const) {
      const value = mapping[key];
      if (key === "inference_id" && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic field [${path}] requires a non-empty [inference_id]`);
      }
      if (key === "search_inference_id" && value !== undefined && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic field [${path}] [search_inference_id] must be a non-empty string`);
      }
    }
    if (mapping.chunking_settings !== undefined && !objectRecord(mapping.chunking_settings)) {
      throw badRequest(`semantic field [${path}] [chunking_settings] must be an object`);
    }
    if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
      throw badRequest(`semantic field [${path}] [index_options] must be an object`);
    }
    const indexOptions = objectRecord(mapping.index_options) ?? {};
    const unsupported = Object.keys(indexOptions).find((key) => key !== "dense_vector");
    if (unsupported) throw badRequest(`semantic field [${path}] [index_options] does not support [${unsupported}]`);
    if (indexOptions.dense_vector !== undefined && !objectRecord(indexOptions.dense_vector)) {
      throw badRequest(`semantic field [${path}] [index_options.dense_vector] must be an object`);
    }
  }
  const dynamicTemplates = mappings.dynamic_templates;
  const containsSemanticMapping = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.some(containsSemanticMapping);
    const object = objectRecord(value);
    if (!object) return false;
    if (object.type === "semantic") return true;
    return Object.values(object).some(containsSemanticMapping);
  };
  if (containsSemanticMapping(dynamicTemplates)) {
    throw badRequest("semantic fields cannot be created by a dynamic template");
  }
}

function diskBbqVectorFields(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown> }> {
  const fields: Array<{ path: string; mapping: Record<string, unknown> }> = [];
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      const indexOptions = objectRecord(mapping.index_options);
      if (mapping.type === "dense_vector" && mapping.index !== false && indexOptions?.type === "bbq_disk") {
        fields.push({ path, mapping });
      }
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
  return fields;
}

function diskBbqLicenseAvailable(licenseState: LicenseState): boolean {
  const license = licenseState.license;
  return license !== null && ["enterprise", "trial"].includes(license.type) && licenseStatus(license) === "active";
}

function rankVectorsLicenseAvailable(licenseState: LicenseState): boolean {
  const license = licenseState.license;
  return license !== null && ["enterprise", "trial"].includes(license.type) && licenseStatus(license) === "active";
}

function normalizeDenseVectorIndexOptions(
  mappings: Record<string, unknown>,
  licenseState: LicenseState,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  const canUseDiskBbq = diskBbqLicenseAvailable(licenseState);
  let changed = false;
  const visit = (current: Record<string, unknown>): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      if (mapping.type === "dense_vector" && mapping.index !== false) {
        const indexOptions = objectRecord(mapping.index_options);
        if (mapping.index_options === undefined || indexOptions && indexOptions.type === undefined) {
          const dimensions = Number(mapping.dims);
          if (Number.isSafeInteger(dimensions) && dimensions > 0) {
            const elementType = String(mapping.element_type ?? "float");
            const type = elementType === "byte" || elementType === "bit"
              ? "hnsw"
              : canUseDiskBbq
                ? "bbq_disk"
                : dimensions >= 384 ? "bbq_hnsw" : "int8_hnsw";
            const properties = objectRecord(current.properties)!;
            properties[name] = {
              ...mapping,
              index_options: { ...indexOptions, type },
            };
            changed = true;
          }
        }
      }
      if (objectRecord(mapping.properties)) visit(mapping);
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}

function validateDenseVectorMappings(mappings: Record<string, unknown>): void {
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "dense_vector") {
        const elementType = String(mapping.element_type ?? "float");
        if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) {
          throw badRequest(`dense_vector field [${path}] has unsupported element_type [${elementType}]`);
        }
        if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
          throw badRequest(`dense_vector field [${path}] [index_options] must be an object`);
        }
        const indexOptions = objectRecord(mapping.index_options) ?? {};
        const indexType = indexOptions.type;
        const supportedIndexTypes = new Set(["hnsw", "int8_hnsw", "int4_hnsw", "bbq_hnsw", "flat", "int8_flat", "int4_flat", "bbq_flat", "bbq_disk"]);
        if (indexType !== undefined && (typeof indexType !== "string" || !supportedIndexTypes.has(indexType))) {
          throw badRequest(`dense_vector field [${path}] has unsupported index_options type [${String(indexType)}]`);
        }
        if ((indexType === "int8_flat" || indexType === "int4_flat")
          && elementType !== "float" && elementType !== "bfloat16") {
          throw badRequest(`dense_vector field [${path}] [${indexType}] supports [float] and [bfloat16] vectors`);
        }
        if (indexOptions.type === "bbq_disk") {
          if (elementType !== "float" && elementType !== "bfloat16") {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] supports [float] and [bfloat16] vectors`);
          }
          const supportedOptions = new Set(["type", "bits", "cluster_size", "default_visit_percentage", "rescore_vector"]);
          const unsupported = Object.keys(indexOptions).find((option) => !supportedOptions.has(option));
          if (unsupported) throw badRequest(`dense_vector field [${path}] [bbq_disk] does not support [${unsupported}]`);
          const bits = indexOptions.bits ?? 1;
          if (!Number.isSafeInteger(bits) || ![1, 2, 4, 7].includes(Number(bits))) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [bits] must be one of [1, 2, 4, 7]`);
          }
          const clusterSize = indexOptions.cluster_size ?? 384;
          if (!Number.isSafeInteger(clusterSize) || Number(clusterSize) < 64 || Number(clusterSize) > 65_536) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [cluster_size] must be between [64] and [65536]`);
          }
          const visitPercentage = indexOptions.default_visit_percentage ?? 0;
          if (typeof visitPercentage !== "number" || !Number.isFinite(visitPercentage)
            || visitPercentage < 0 || visitPercentage > 100) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [default_visit_percentage] must be between [0] and [100]`);
          }
          if (indexOptions.rescore_vector !== undefined) {
            const rescore = objectRecord(indexOptions.rescore_vector);
            const oversample = rescore?.oversample;
            if (!rescore || Object.keys(rescore).some((option) => option !== "oversample")
              || typeof oversample !== "number" || !Number.isFinite(oversample)
              || oversample < 1 && oversample !== 0 || oversample > 10) {
              throw badRequest(`dense_vector field [${path}] [bbq_disk] [rescore_vector] requires an [oversample] value from [1] to [10] or exactly [0]`);
            }
          }
        }
      }
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
}

function rankVectorFields(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown> }> {
  const fields: Array<{ path: string; mapping: Record<string, unknown> }> = [];
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "rank_vectors") fields.push({ path, mapping });
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
  return fields;
}

function rankVectorValuesForSource(
  mappings: Record<string, unknown>,
  source: DocumentSource,
): Record<string, StoredRankVectorValues | null> | undefined {
  const values: Record<string, StoredRankVectorValues | null> = {};
  for (const { path, mapping } of rankVectorFields(mappings)) {
    const value = getFieldValue(source, path);
    if (value === undefined) continue;
    if (value === null) {
      values[path] = null;
      continue;
    }
    const elementType = String(mapping.element_type ?? "float");
    const dimensions = mapping.dims === undefined ? undefined : Number(mapping.dims);
    const parsed = parseRankVectorField(value, elementType, dimensions);
    if (parsed) values[path] = parsed;
  }
  return Object.keys(values).length === 0 ? undefined : values;
}

function rankVectorStorageProperties(metadata: IndexMetadata, source: DocumentSource): Pick<StoredDocument, "rankVectorValues"> {
  if (!shouldExcludeVectorSource(metadata.settings)) return {};
  const rankVectorValues = rankVectorValuesForSource(metadata.mappings, source);
  return rankVectorValues === undefined ? {} : { rankVectorValues };
}

function normalizeRankVectorMappings(
  mappings: Record<string, unknown>,
  source: DocumentSource,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "rank_vectors") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        const elementType = String(mapping.element_type ?? "float");
        const dimensions = mapping.dims === undefined ? undefined : Number(mapping.dims);
        const parsed = parseRankVectorField(value, elementType, dimensions);
        if (!parsed) throw badRequest(`field [${path}] must contain up to [8192] vectors with equal dimensions and valid [${elementType}] values`);
        if (mapping.dims === undefined) {
          mapping.dims = parsed.dimensions;
          changed = true;
        }
      } else if (objectRecord(mapping.properties)) {
        visit(mapping, path);
      }
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}

function validateRankVectorMappings(mappings: Record<string, unknown>, source?: DocumentSource): void {
  for (const { path, mapping } of rankVectorFields(mappings)) {
    const elementType = String(mapping.element_type ?? "float");
    if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) {
      throw badRequest(`rank_vectors field [${path}] has unsupported element_type [${elementType}]`);
    }
    if (mapping.dims !== undefined) {
      const dimensions = mapping.dims;
      if (typeof dimensions !== "number" || !Number.isSafeInteger(dimensions) || dimensions < 1 || dimensions > 4096
        || elementType === "bit" && dimensions % 8 !== 0) {
        throw badRequest(`rank_vectors field [${path}] has invalid dimensions [${String(mapping.dims)}]`);
      }
    }
    if (source) {
      const value = getFieldValue(source, path);
      if (value !== undefined && value !== null
        && !parseRankVectorField(value, elementType, mapping.dims === undefined ? undefined : Number(mapping.dims))) {
        throw badRequest(`field [${path}] must contain up to [8192] vectors with equal dimensions and valid [${elementType}] values`);
      }
    }
  }
}

function validateTokenCountMappings(mappings: Record<string, unknown>): void {
  function visitField(fieldMapping: Record<string, unknown>, path: string): void {
    if (fieldMapping.type === "token_count"
      && (typeof fieldMapping.analyzer !== "string" || fieldMapping.analyzer.length === 0)) {
      throw badRequest(`Analyzer must be set for field [${path}] but wasn't.`);
    }
    visit(fieldMapping, path);
    for (const [multiFieldName, rawMultiField] of Object.entries(objectRecord(fieldMapping.fields) ?? {})) {
      const multiField = objectRecord(rawMultiField);
      if (multiField) visitField(multiField, `${path}.${multiFieldName}`);
    }
  }
  function visit(mapping: Record<string, unknown>, prefix = ""): void {
    for (const [name, rawMapping] of Object.entries(objectRecord(mapping.properties) ?? {})) {
      const fieldMapping = objectRecord(rawMapping);
      if (fieldMapping) visitField(fieldMapping, prefix ? `${prefix}.${name}` : name);
    }
  }
  visit(mappings);
}

function normalizeConstantKeywordMappings(
  mappings: Record<string, unknown>,
  source?: DocumentSource,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(mapping.properties) ?? {})) {
      const fieldMapping = objectRecord(rawFieldMapping);
      if (!fieldMapping) continue;
      visitField(fieldMapping, prefix ? prefix + "." + name : name);
    }
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(mapping.fields) ?? {})) {
      const fieldMapping = objectRecord(rawFieldMapping);
      if (!fieldMapping) continue;
      visitField(fieldMapping, prefix ? prefix + "." + name : name);
    }
  };
  const visitField = (fieldMapping: Record<string, unknown>, path: string): void => {
    if (fieldMapping.type === "constant_keyword") {
      let value: string | undefined;
      if (Object.hasOwn(fieldMapping, "value")) {
        const configured = fieldMapping.value;
        if (typeof configured !== "string" && (typeof configured !== "number" || !Number.isFinite(configured))) {
          throw badRequest("Property [value] on field [" + path + "] must be a number or a string");
        }
        value = String(configured);
        if (fieldMapping.value !== value) {
          fieldMapping.value = value;
          changed = true;
        }
      }
      const raw = source === undefined ? undefined : getFieldValue(source, path);
      if (raw !== undefined) {
        const values = flattenValues(raw).map((entry) => {
          if (entry === null) throw badRequest("[constant_keyword] field [" + path + "] doesn't accept [null] values");
          if (typeof entry !== "string" && typeof entry !== "number" && typeof entry !== "boolean") {
            throw badRequest("[constant_keyword] field [" + path + "] only accepts string or numeric values");
          }
          return String(entry);
        });
        if (values.length > 0) {
          value ??= values[0];
          if (values.some((entry) => entry !== value)) {
            throw badRequest("[constant_keyword] field [" + path + "] only accepts values equal to its mapped value, but got [" + values.find((entry) => entry !== value) + "]");
          }
          if (fieldMapping.value === undefined) {
            fieldMapping.value = value;
            changed = true;
          }
        }
      }
    }
    visit(fieldMapping, path);
  };
  visit(updated);
  return { mappings: updated, changed };
}

function validateConstantKeywordMappingUpdate(
  previous: Record<string, unknown>,
  updated: Record<string, unknown>,
): void {
  const visit = (current: Record<string, unknown>, next: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const previousField = objectRecord(rawFieldMapping);
      const nextProperties = objectRecord(next.properties) ?? {};
      const updatedField = objectRecord(nextProperties[name]);
      if (previousField?.type === "constant_keyword" && Object.hasOwn(nextProperties, name) && !updatedField) {
        throw badRequest("[constant_keyword] field [" + (prefix ? prefix + "." + name : name) + "] cannot be removed");
      }
      if (!previousField || !updatedField) continue;
      const path = prefix ? prefix + "." + name : name;
      if (previousField.type === "constant_keyword") {
        if (updatedField.type !== "constant_keyword") {
          throw badRequest("[constant_keyword] field [" + path + "] cannot change its mapped field type");
        }
        if (previousField.value !== undefined && String(previousField.value) !== String(updatedField.value)) {
          throw badRequest("[constant_keyword] field [" + path + "] value cannot be changed once it has been set");
        }
      }
      visit(previousField, updatedField, path);
    }
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(current.fields) ?? {})) {
      const previousField = objectRecord(rawFieldMapping);
      const nextFields = objectRecord(next.fields) ?? {};
      const updatedField = objectRecord(nextFields[name]);
      if (previousField?.type === "constant_keyword" && Object.hasOwn(nextFields, name) && !updatedField) {
        throw badRequest("[constant_keyword] field [" + (prefix ? prefix + "." + name : name) + "] cannot be removed");
      }
      if (!previousField || !updatedField) continue;
      const path = prefix ? prefix + "." + name : name;
      if (previousField.type === "constant_keyword") {
        if (updatedField.type !== "constant_keyword") {
          throw badRequest("[constant_keyword] field [" + path + "] cannot change its mapped field type");
        }
        if (previousField.value !== undefined && String(previousField.value) !== String(updatedField.value)) {
          throw badRequest("[constant_keyword] field [" + path + "] value cannot be changed once it has been set");
        }
      }
      visit(previousField, updatedField, path);
    }
  };
  visit(previous, updated);
}

function knnFieldsInRequest(value: unknown): string[] {
  const fields = new Set<string>();
  const visit = (current: unknown): void => {
    if (Array.isArray(current)) {
      for (const entry of current) visit(entry);
      return;
    }
    const object = objectRecord(current);
    if (!object) return;
    for (const [key, child] of Object.entries(object)) {
      if (key === "knn") {
        const knnOptions = Array.isArray(child) ? child : [child];
        for (const option of knnOptions) {
          const field = objectRecord(option)?.field;
          if (typeof field === "string" && field.length > 0) fields.add(field);
        }
      }
      visit(child);
    }
  };
  visit(value);
  return [...fields];
}

function semanticTextChunkingSettings(fieldSettings: unknown, endpointSettings: unknown): Record<string, unknown> {
  const input = objectRecord(fieldSettings) ?? objectRecord(endpointSettings) ?? {};
  const settings = { ...input };
  const strategyValue = settings.strategy ?? settings.type ?? "sentence";
  delete settings.type;
  if (typeof strategyValue !== "string") throw badRequest("semantic_text [chunking_settings.strategy] must be a string");
  settings.strategy = strategyValue;
  if (strategyValue === "none") return { strategy: "none" };
  if (strategyValue === "sentence") {
    settings.max_chunk_size ??= 250;
    settings.sentence_overlap ??= 1;
  } else if (strategyValue === "word") {
    settings.max_chunk_size ??= 250;
    settings.overlap ??= 1;
  }
  return settings;
}

function semanticTextValues(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(semanticTextValues);
  if (value === null || value === undefined) return [];
  if (typeof value !== "string") throw badRequest("semantic_text fields accept only string values");
  return [value];
}

function semanticFieldValues(value: unknown): unknown[] {
  if (Array.isArray(value)) return value.flatMap(semanticFieldValues);
  if (value === null || value === undefined) return [];
  if (typeof value === "string") return [value];
  const object = objectRecord(value);
  if (!object || typeof object.type !== "string" || typeof object.value !== "string") {
    throw badRequest("semantic fields accept strings or objects with string [type] and [value] fields");
  }
  if (!new Set(["text", "image", "audio", "video", "pdf"]).has(object.type.toLowerCase())) {
    throw badRequest(`semantic field input type [${object.type}] is unsupported`);
  }
  return [clone(object)];
}

function semanticFieldInferenceInput(value: unknown): Record<string, unknown> {
  return {
    content: typeof value === "string"
      ? { type: "text", format: "text", value }
      : clone(value),
  };
}

function timestampSettingMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const numeric = /^\d+$/.test(value) ? Number(value) : Number.NaN;
  const timestamp = Number.isFinite(numeric) ? numeric : Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function deleteNestedSetting(settings: Record<string, unknown>, name: string): void {
  delete settings[name];
  const segments = name.split(".");
  const parents: Array<{ value: Record<string, unknown>; key: string }> = [];
  let current: Record<string, unknown> = settings;
  for (const segment of segments.slice(0, -1)) {
    const next = objectRecord(current[segment]);
    if (!next) return;
    parents.push({ value: current, key: segment });
    current = next;
  }
  delete current[segments.at(-1)!];
  for (const parent of parents.reverse()) {
    const child = objectRecord(parent.value[parent.key]);
    if (child && Object.keys(child).length === 0) delete parent.value[parent.key];
    else break;
  }
}

function tierPreferenceForAllocationValue(value: unknown): string | undefined {
  if (typeof value !== "string" || !value) return undefined;
  if (value.startsWith("data_")) return value;
  const tiers: Record<string, string> = {
    hot: "data_hot",
    warm: "data_warm,data_hot",
    cold: "data_cold,data_warm,data_hot",
    frozen: "data_frozen,data_cold,data_warm,data_hot",
  };
  return tiers[value.toLowerCase()];
}

function migrateAllocationSettings(
  input: Record<string, unknown>,
  nodeAttribute: string,
): { settings: Record<string, unknown>; migrated: boolean } {
  const settings = structuredClone(input);
  const allocationKeys = ["require", "include", "exclude"];
  const paths = allocationKeys.map((key) => `index.routing.allocation.${key}.${nodeAttribute}`);
  const previousTier = paths.map((path) => getSetting(settings, path)).find((value) => value !== undefined);
  const changedPaths = paths.filter((path) => getSetting(settings, path) !== undefined);
  if (changedPaths.length === 0) return { settings, migrated: false };
  const existingPreference = getSetting(settings, "index.routing.allocation.include._tier_preference");
  const preference = tierPreferenceForAllocationValue(previousTier);
  if (existingPreference === undefined && preference !== undefined) {
    settings["index.routing.allocation.include._tier_preference"] = preference;
  }
  for (const path of changedPaths) deleteNestedSetting(settings, path);
  return { settings, migrated: true };
}

function migrateIlmPolicyAllocation(policy: IlmPolicyDefinition, nodeAttribute: string): IlmPolicyDefinition | undefined {
  const migrated = structuredClone(policy);
  let changed = false;
  for (const phase of Object.values(migrated.policy.phases)) {
    const actions = objectRecord(phase.actions);
    const allocate = objectRecord(actions?.allocate);
    if (!actions || !allocate) continue;
    for (const key of ["require", "include", "exclude"]) {
      const filter = objectRecord(allocate[key]);
      if (filter && Object.hasOwn(filter, nodeAttribute)) {
        delete filter[nodeAttribute];
        if (Object.keys(filter).length === 0) delete allocate[key];
        changed = true;
      }
    }
    if (Object.keys(allocate).length === 0) delete actions.allocate;
  }
  if (!changed) return undefined;
  migrated.version += 1;
  migrated.modified_date = Date.now();
  return migrated;
}

function settingEnabled(settings: Record<string, unknown>, name: string): boolean {
  const value = getSetting(settings, name);
  return value === true || value === "true";
}

function byteSizeValue(value: unknown, settingName: string): number {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value !== "string") throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb)?\s*$/i.exec(value);
  if (!match) throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  const amount = Number(match[1]);
  const unit = (match[2] ?? "b").toLowerCase();
  const multiplier = unit === "tb" ? 1_099_511_627_776
    : unit === "gb" ? 1_073_741_824
      : unit === "mb" ? 1_048_576
        : unit === "kb" ? 1_024 : 1;
  const bytes = amount * multiplier;
  if (!Number.isFinite(bytes) || bytes < 1) throw badRequest(`index setting [${settingName}] must be a positive byte size`);
  return bytes;
}

function indexSettingsWithDefaults(
  settings: Record<string, unknown> = {},
  defaultTierPreference?: string,
): Record<string, unknown> {
  const settingsWithTier = withDefaultIndexTierPreference(settings, defaultTierPreference);
  const topMetricsMaxSize = getSetting(settingsWithTier, "index.top_metrics_max_size") ?? settingsWithTier.top_metrics_max_size;
  const resolved = {
    ...clone(settingsWithTier),
    "index.number_of_shards": getSetting(settingsWithTier, "index.number_of_shards") ?? settingsWithTier.number_of_shards ?? 1,
    "index.number_of_replicas": getSetting(settingsWithTier, "index.number_of_replicas") ?? settingsWithTier.number_of_replicas ?? 1,
    "index.translog.flush_threshold_size": getSetting(settingsWithTier, "index.translog.flush_threshold_size") ?? "10gb",
    ...(topMetricsMaxSize === undefined ? {} : { "index.top_metrics_max_size": topMetricsMaxSize }),
    ...(getSetting(settingsWithTier, "index.number_of_routing_shards") === undefined && settingsWithTier.number_of_routing_shards === undefined
      ? {}
      : { "index.number_of_routing_shards": getSetting(settingsWithTier, "index.number_of_routing_shards") ?? settingsWithTier.number_of_routing_shards }),
  };
  const excludeSourceVectors = getSetting(resolved, "index.mapping.exclude_source_vectors");
  if (excludeSourceVectors !== undefined
    && excludeSourceVectors !== true && excludeSourceVectors !== false
    && excludeSourceVectors !== "true" && excludeSourceVectors !== "false") {
    throw badRequest("index setting [index.mapping.exclude_source_vectors] must be a boolean");
  }
  validateTopMetricsMaxSize(resolved);
  validateIndexAllocationControlSettings(resolved);
  validateIndexTierPreferenceSettings(resolved);
  validateVectorSegmentMergePolicySettings(resolved);
  return resolved;
}

function validateTopMetricsMaxSize(settings: Record<string, unknown>): void {
  const value = getSetting(settings, "index.top_metrics_max_size");
  if (value === undefined || value === null) return;
  const maximum = typeof value === "number" ? value
    : typeof value === "string" && /^\d+$/u.test(value) ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > 2_147_483_647) {
    throw badRequest("index setting [index.top_metrics_max_size] must be a positive integer");
  }
}

function validateVectorSegmentMergePolicySettings(settings: Record<string, unknown>): void {
  try {
    vectorSegmentMergePolicy(settings);
  } catch (error) {
    if (error instanceof RangeError) throw badRequest(error.message);
    throw error;
  }
}

function mergePolicyByteSize(value: unknown, settingName: string, allowZero = false): number {
  let bytes: number;
  if (typeof value === "number" && Number.isFinite(value)) {
    bytes = value;
  } else if (typeof value === "string") {
    const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)?\s*$/i.exec(value);
    if (!match) throw new RangeError(`index setting [${settingName}] must be a valid byte size`);
    const unit = (match[2] ?? "b").toLowerCase();
    const multiplier = unit === "pb" ? 1_125_899_906_842_624
      : unit === "tb" ? 1_099_511_627_776
        : unit === "gb" ? 1_073_741_824
          : unit === "mb" ? 1_048_576
            : unit === "kb" ? 1_024 : 1;
    bytes = Number(match[1]) * multiplier;
  } else {
    throw new RangeError(`index setting [${settingName}] must be a valid byte size`);
  }
  if (!Number.isSafeInteger(bytes) || bytes < (allowZero ? 0 : 1)) {
    throw new RangeError(`index setting [${settingName}] must be ${allowZero ? "a non-negative" : "a positive"} byte size`);
  }
  return bytes;
}

function mergePolicyNumber(
  settings: Record<string, unknown>,
  settingName: string,
  defaultValue: number,
  minimum: number,
  maximum = Number.POSITIVE_INFINITY,
  integer = false,
): number {
  const value = getSetting(settings, settingName) ?? defaultValue;
  const parsed = typeof value === "number" ? value : typeof value === "string" && value.trim() ? Number(value) : Number.NaN;
  if (!Number.isFinite(parsed) || parsed < minimum || parsed > maximum || (integer && !Number.isSafeInteger(parsed))) {
    const bounds = Number.isFinite(maximum) ? `[${minimum}, ${maximum}]` : `at least [${minimum}]`;
    throw new RangeError(`index setting [${settingName}] must be ${integer ? "an integer " : ""}${bounds}`);
  }
  return parsed;
}

function vectorSegmentMergePolicy(settings: Record<string, unknown>): VectorSegmentMergePolicy {
  const rawType = getSetting(settings, "index.merge.policy.type");
  const typeName = typeof rawType === "string" ? rawType.toLowerCase() : "unset";
  if (!["unset", "tiered", "time_based"].includes(typeName)) {
    throw new RangeError("index setting [index.merge.policy.type] must be one of [unset, tiered, time_based]");
  }
  const type: VectorSegmentMergePolicy["type"] = typeName === "unset"
    ? getSetting(settings, "index.mode") === "time_series" ? "time_based" : "tiered"
    : typeName as VectorSegmentMergePolicy["type"];
  const maximumSetting = getSetting(settings, "index.merge.policy.max_merged_segment");
  const configuredMaximum = maximumSetting === undefined ? 0 : mergePolicyByteSize(maximumSetting, "index.merge.policy.max_merged_segment", true);
  return {
    type,
    mergesEnabled: getSetting(settings, "index.merge.enabled") !== false && getSetting(settings, "index.merge.enabled") !== "false",
    segmentsPerTier: mergePolicyNumber(settings, "index.merge.policy.segments_per_tier", 8, 2),
    maxMergeAtOnce: mergePolicyNumber(settings, "index.merge.policy.max_merge_at_once", 16, 2, Number.POSITIVE_INFINITY, true),
    floorSegmentBytes: mergePolicyByteSize(getSetting(settings, "index.merge.policy.floor_segment") ?? "16mb", "index.merge.policy.floor_segment"),
    maxMergedSegmentBytes: configuredMaximum || (type === "time_based" ? 100 * 1_073_741_824 : 5 * 1_073_741_824),
    mergeFactor: mergePolicyNumber(settings, "index.merge.policy.merge_factor", 32, 2, Number.POSITIVE_INFINITY, true),
    deletesPctAllowed: mergePolicyNumber(settings, "index.merge.policy.deletes_pct_allowed", 20, 5, 50),
    maxMergeAtOnceExplicit: mergePolicyNumber(settings, "index.merge.policy.max_merge_at_once_explicit", 30, 2, Number.POSITIVE_INFINITY, true),
    expungeDeletesAllowedPct: mergePolicyNumber(settings, "index.merge.policy.expunge_deletes_allowed", 10, 0, 100),
  };
}

interface BackgroundVectorMergeJob {
  id: number;
  key: string;
  indexName: string;
  indexUuid: string;
  shardId: number;
  vectorSegmentCount: number;
  selectedDocumentSequenceNumbers: Array<[string, number]>;
  mappingVersion: number | undefined;
  settingsVersion: number | undefined;
  vectorSegments: VectorIndexSegment[];
  vectorSegmentOrder: Array<number | null>;
}

interface BackgroundVectorMergeResult {
  id: number;
  merged?: boolean;
  mergedSegment?: VectorIndexSegment;
  error?: string;
}

export function vectorMergeWorkerLimit(processorCount = availableParallelism()): number {
  if (!Number.isSafeInteger(processorCount) || processorCount < 1) {
    throw new RangeError("vector merge processor count must be a positive integer");
  }
  return Math.max(1, Math.floor(processorCount / 2));
}

function vectorSegmentsFromMergeResult(
  job: BackgroundVectorMergeJob,
  result: BackgroundVectorMergeResult,
): VectorIndexSegment[] | undefined {
  if (!job.vectorSegmentOrder) return undefined;
  const positions = new Set<number>();
  const segments: VectorIndexSegment[] = [];
  let insertedMergedSegment = false;
  for (const position of job.vectorSegmentOrder) {
    if (position === null) {
      if (!result.mergedSegment || insertedMergedSegment) return undefined;
      segments.push(result.mergedSegment);
      insertedMergedSegment = true;
      continue;
    }
    if (!Number.isSafeInteger(position) || position < 0 || position >= job.vectorSegments.length || positions.has(position)) {
      return undefined;
    }
    positions.add(position);
    segments.push(job.vectorSegments[position]!);
  }
  if ((result.mergedSegment !== undefined) !== insertedMergedSegment) return undefined;
  return segments;
}

function settingsReferenceSynonymSet(value: unknown, id: string): boolean {
  if (Array.isArray(value)) return value.some((entry) => settingsReferenceSynonymSet(entry, id));
  if (!value || typeof value !== "object") return false;
  return Object.entries(value as Record<string, unknown>).some(([key, entry]) =>
    key === "synonyms_set" && entry === id || settingsReferenceSynonymSet(entry, id));
}

function settingsSynonymSetIds(value: unknown): string[] {
  const ids = new Set<string>();
  const visit = (entry: unknown): void => {
    if (Array.isArray(entry)) {
      entry.forEach(visit);
      return;
    }
    const object = objectRecord(entry);
    if (!object) return;
    for (const [key, child] of Object.entries(object)) {
      if (key === "synonyms_set" && typeof child === "string") ids.add(child);
      visit(child);
    }
  };
  visit(value);
  return [...ids];
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function normalizeMlIdentifier(id: string, parameter: string): void {
  if (!/^[a-z0-9][a-z0-9_-]*[a-z0-9]$|^[a-z0-9]$/.test(id)) {
    throw badRequest(`[${parameter}] must start and end with a lowercase letter or number and contain only lowercase letters, numbers, underscores, or hyphens`);
  }
}

function normalizeMlFilterItems(value: unknown): string[] {
  if (!Array.isArray(value) || value.some((item) => typeof item !== "string")) {
    throw badRequest("ML filter items must be an array of strings");
  }
  if (value.length > 10_000) throw badRequest("ML filters can contain at most [10000] items");
  return [...new Set(value as string[])];
}

function mlCalendarTimestamp(value: unknown, field: string): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && /^-?\d+(?:\.\d+)?$/.test(value)) {
    const numeric = Number(value);
    if (Number.isFinite(numeric)) return numeric;
  }
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  throw badRequest(`calendar event [${field}] must be an epoch-millisecond or ISO 8601 value`);
}

function normalizeMlAnomalyJobConfig(
  id: string,
  rawConfig: unknown,
  baseConfig?: Record<string, unknown>,
): Record<string, unknown> {
  normalizeMlIdentifier(id, "job_id");
  const patch = objectRecord(rawConfig);
  if (!patch) throw badRequest("anomaly detection job configuration must be an object");
  const merged = baseConfig ? mergeRecords(baseConfig, patch) : clone(patch);
  const analysisConfig = objectRecord(merged.analysis_config);
  if (!analysisConfig) throw badRequest("anomaly detection job requires [analysis_config]");
  if (!Array.isArray(analysisConfig.detectors) || analysisConfig.detectors.length === 0
    || analysisConfig.detectors.some((detector) => {
      const item = objectRecord(detector);
      return !item || typeof item.function !== "string" || item.function.length === 0;
    })) {
    throw badRequest("anomaly detection job [analysis_config.detectors] must contain at least one detector with a [function]");
  }
  const dataDescription = objectRecord(merged.data_description);
  if (!dataDescription) throw badRequest("anomaly detection job requires [data_description]");
  const bucketSpan = analysisConfig.bucket_span ?? "5m";
  if (typeof bucketSpan !== "string" || !/^\d+(?:ms|s|m|h|d)$/.test(bucketSpan) || Number.parseFloat(bucketSpan) <= 0) {
    throw badRequest("anomaly detection job [analysis_config.bucket_span] must be a positive duration");
  }
  return {
    ...merged,
    job_id: id,
    analysis_config: { ...analysisConfig, bucket_span: bucketSpan },
    data_description: {
      time_field: "time",
      time_format: "epoch",
      ...dataDescription,
    },
  };
}

function normalizeMlDatafeedConfig(
  id: string,
  rawConfig: unknown,
  defaultJobId?: string,
  baseConfig?: Record<string, unknown>,
): Record<string, unknown> {
  normalizeMlIdentifier(id, "datafeed_id");
  const patch = objectRecord(rawConfig);
  if (!patch) throw badRequest("datafeed configuration must be an object");
  const merged = baseConfig ? mergeRecords(baseConfig, patch) : clone(patch);
  const jobId = typeof merged.job_id === "string" ? merged.job_id : defaultJobId;
  if (!jobId) throw badRequest("datafeed requires [job_id]");
  normalizeMlIdentifier(jobId, "job_id");
  const rawIndices = merged.indices;
  const indices = typeof rawIndices === "string" ? [rawIndices]
    : Array.isArray(rawIndices) ? rawIndices
      : [];
  if (indices.length === 0 || indices.some((index) => typeof index !== "string" || index.length === 0)) {
    throw badRequest("datafeed [indices] must contain at least one index expression");
  }
  const query = merged.query ?? { match_all: {} };
  if (!objectRecord(query)) throw badRequest("datafeed [query] must be an object");
  const queryDelay = merged.query_delay ?? "60s";
  mlDurationMilliseconds(queryDelay, "query_delay");
  const scrollSize = merged.scroll_size ?? 1_000;
  if (!Number.isSafeInteger(scrollSize) || Number(scrollSize) < 1 || Number(scrollSize) > 10_000) {
    throw badRequest("datafeed [scroll_size] must be an integer between [1] and [10000]");
  }
  if (merged.frequency !== undefined && mlDurationMilliseconds(merged.frequency, "frequency") < 1) {
    throw badRequest("datafeed [frequency] must be a positive duration");
  }
  return {
    ...merged,
    datafeed_id: id,
    job_id: jobId,
    indices: indices as string[],
    query: clone(query),
    query_delay: queryDelay,
    scroll_size: scrollSize,
  };
}

function mlDurationMilliseconds(value: unknown, name: string): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value === "string" && /^\d+$/.test(value)) return Number(value);
  if (typeof value !== "string") throw badRequest("datafeed [" + name + "] must be a duration");
  const match = /^(\d+)(ms|s|m|h|d)$/.exec(value);
  if (!match) throw badRequest("datafeed [" + name + "] must be a duration");
  const unit = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  const duration = Number(match[1]) * unit;
  if (!Number.isSafeInteger(duration)) throw badRequest("datafeed [" + name + "] must be a valid duration");
  return duration;
}

function isValidAutoExpandReplicas(value: string): boolean {
  if (value === "false") return true;
  const match = /^(\d+)-(\d+|all)$/.exec(value);
  if (!match) return false;
  const minimum = Number(match[1]);
  const maximum = match[2] === "all" ? Number.POSITIVE_INFINITY : Number(match[2]);
  return Number.isSafeInteger(minimum)
    && (match[2] === "all" || Number.isSafeInteger(maximum))
    && minimum <= maximum;
}

function normalizeSecurityReplicaCount(value: unknown): number | undefined {
  if (typeof value !== "number" && typeof value !== "string") return undefined;
  if (typeof value === "string" && !/^\d+$/.test(value.trim())) return undefined;
  const replicas = Number(value);
  return Number.isSafeInteger(replicas) && replicas >= 0 ? replicas : undefined;
}

function settingsAnalysisSection(settings: Record<string, unknown>, section: "analyzer" | "filter"): Record<string, unknown> {
  return objectRecord(objectRecord(settings["index.analysis"])?.[section])
    ?? objectRecord(getSetting(settings, `index.analysis.${section}`))
    ?? objectRecord(getSetting(settings, `analysis.${section}`))
    ?? {};
}

function analyzerSynonymSetReferences(settings: Record<string, unknown>): Map<string, string[]> {
  const analyzers = settingsAnalysisSection(settings, "analyzer");
  const filters = settingsAnalysisSection(settings, "filter");
  return new Map(Object.entries(analyzers).flatMap(([name, rawAnalyzer]) => {
    const analyzer = objectRecord(rawAnalyzer);
    const entries = Array.isArray(analyzer?.filter) ? analyzer.filter : [];
    const references = entries.flatMap((rawFilter) => {
      const inline = objectRecord(rawFilter);
      const filterName = inline ? undefined : String(rawFilter);
      const definition = inline ?? objectRecord(filters[filterName ?? ""]);
      return typeof definition?.synonyms_set === "string" ? [definition.synonyms_set] : [];
    });
    return references.length > 0 ? [[name, [...new Set(references)].sort()] as const] : [];
  }));
}

function analyzerNamesUsingSynonymSet(settings: Record<string, unknown>, id: string): string[] {
  return [...analyzerSynonymSetReferences(settings)]
    .flatMap(([name, ids]) => ids.includes(id) ? [name] : [])
    .sort();
}

function inferFieldMapping(value: unknown, dynamic: unknown): Record<string, unknown> | undefined {
  if (Array.isArray(value)) {
    if (value.length >= 128 && value.length <= 4096 && value.every((entry) => typeof entry === "number" && Number.isFinite(entry))) {
      return { type: "dense_vector", dims: value.length };
    }
    const first = value.find((entry) => entry !== null && entry !== undefined);
    return first === undefined ? undefined : inferFieldMapping(first, dynamic);
  }
  if (value === null || value === undefined) return undefined;
  if (typeof value === "string") {
    if (/^\d{4}-\d{2}-\d{2}(?:T.*)?$/.test(value) && Number.isFinite(Date.parse(value))) return { type: "date" };
    return { type: "text", fields: { keyword: { type: "keyword", ignore_above: 256 } } };
  }
  if (typeof value === "boolean") return { type: "boolean" };
  if (typeof value === "number") return { type: Number.isInteger(value) ? "long" : "double" };
  if (typeof value === "object") {
    const child = inferProperties({}, value as Record<string, unknown>, dynamic);
    return { type: "object", properties: child.properties };
  }
  return undefined;
}

function inferProperties(
  existing: Record<string, unknown>,
  source: Record<string, unknown>,
  inheritedDynamic: unknown,
): { properties: Record<string, unknown>; changed: boolean } {
  const properties = clone(existing);
  let changed = false;
  for (const [field, value] of Object.entries(source)) {
    const current = properties[field];
    if (current === undefined) {
      if (inheritedDynamic === false) continue;
      if (inheritedDynamic === "strict") throw new ApiError(400, "strict_dynamic_mapping_exception", `mapping set to strict, dynamic introduction of [${field}] is not allowed`);
      const mapping = inferFieldMapping(value, inheritedDynamic);
      if (mapping) {
        properties[field] = mapping;
        changed = true;
      }
      continue;
    }
    const fieldMapping = current !== null && typeof current === "object" && !Array.isArray(current)
      ? current as Record<string, unknown>
      : {};
    const type = fieldMapping.type;
    const nestedDynamic = fieldMapping.dynamic ?? inheritedDynamic;
    const objectValue = Array.isArray(value) ? value.find((entry) => entry !== null && typeof entry === "object" && !Array.isArray(entry)) : value;
    if ((type === undefined || type === "object" || type === "nested") && objectValue !== null && typeof objectValue === "object" && !Array.isArray(objectValue)) {
      const previousProperties = (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties))
        ? fieldMapping.properties as Record<string, unknown>
        : {};
      const nested = inferProperties(previousProperties, objectValue as Record<string, unknown>, nestedDynamic);
      if (nested.changed) {
        properties[field] = { ...fieldMapping, properties: nested.properties };
        changed = true;
      }
    }
  }
  return { properties, changed };
}

function inferMappings(mappings: Record<string, unknown>, source: DocumentSource): { mappings: Record<string, unknown>; changed: boolean } {
  const dynamic = mappings.dynamic ?? true;
  const existing = mappings.properties !== null && typeof mappings.properties === "object" && !Array.isArray(mappings.properties)
    ? mappings.properties as Record<string, unknown>
    : {};
  const inferred = inferProperties(existing, source, dynamic);
  return inferred.changed
    ? { mappings: { ...mappings, properties: inferred.properties }, changed: true }
    : { mappings, changed: false };
}

function validateMappedDocumentValues(mappings: Record<string, unknown>, source: DocumentSource): void {
  const validateProperties = (properties: Record<string, unknown>, value: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawValue] of Object.entries(value)) {
      const rawMapping = properties[field];
      if (rawMapping === undefined || rawValue === null || rawValue === undefined) continue;
      const mapping = objectRecord(rawMapping) ?? {};
      if (mapping.enabled === false || mapping.type === "alias") continue;
      const path = prefix ? `${prefix}.${field}` : field;
      const fieldValues = Array.isArray(rawValue) ? rawValue : [rawValue];
      for (const fieldValue of fieldValues) {
        if (fieldValue === null || fieldValue === undefined) continue;
        if (mapping.type === "object" || mapping.type === "nested" || mapping.type === undefined) {
          if (typeof fieldValue !== "object" || Array.isArray(fieldValue)) {
            throw new ApiError(400, "document_parsing_exception", `failed to parse field [${path}] of type [${mapping.type ?? "object"}]`);
          }
          validateProperties(objectRecord(mapping.properties) ?? {}, fieldValue as Record<string, unknown>, path);
          continue;
        }
        if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(String(mapping.type))) {
          const numeric = typeof fieldValue === "number"
            ? fieldValue
            : typeof fieldValue === "string" && fieldValue.trim() !== "" ? Number(fieldValue) : Number.NaN;
          if (!Number.isFinite(numeric)) {
            throw new ApiError(400, "document_parsing_exception", `failed to parse field [${path}] of type [${String(mapping.type)}]`);
          }
          if (mapping.type === "unsigned_long" && numeric < 0) {
            throw new ApiError(400, "document_parsing_exception", `failed to parse field [${path}] of type [unsigned_long]`);
          }
          continue;
        }
        if (mapping.type === "boolean") {
          const valid = typeof fieldValue === "boolean"
            || fieldValue === "true" || fieldValue === "false" || fieldValue === "1" || fieldValue === "0"
            || fieldValue === 1 || fieldValue === 0;
          if (!valid) throw new ApiError(400, "document_parsing_exception", `failed to parse field [${path}] of type [boolean]`);
          continue;
        }
        if (mapping.type === "date" || mapping.type === "date_nanos") {
          const valid = typeof fieldValue === "number"
            ? Number.isFinite(fieldValue)
            : typeof fieldValue === "string" && Number.isFinite(Date.parse(fieldValue));
          if (!valid) throw new ApiError(400, "document_parsing_exception", `failed to parse field [${path}] of type [${String(mapping.type)}]`);
        }
      }
    }
  };
  validateProperties(objectRecord(mappings.properties) ?? {}, source);
}

function denseVectorValues(value: unknown, elementType: string, dimensions?: number): number[] | undefined {
  return numericVector(value, elementType, dimensions);
}

interface KnnEvalSettings {
  visitPercentage?: number;
  numCandidates?: number;
  rescoreOversample?: number;
  exact?: boolean;
}

interface KnnEvalVectorDocument {
  key: string;
  index: string;
  shard: number;
  id: string;
  vector: number[];
}

function nestedAncestorForField(mappings: Record<string, unknown>, path: string): boolean {
  let current: Record<string, unknown> = mappings;
  const segments = path.split(".");
  for (const segment of segments.slice(0, -1)) {
    const properties = objectRecord(current.properties) ?? {};
    const field = objectRecord(properties[segment]);
    if (!field) return false;
    if (field.type === "nested") return true;
    current = field;
  }
  return false;
}

function normalizeKnnEvalSettings(value: unknown, k: number, options: { baseline: boolean; allowExact: boolean }): KnnEvalSettings {
  const settings = objectRecord(value);
  if (!settings) throw badRequest("each [knn_settings] entry must be an object");
  const supported = new Set(["visit_percentage", "num_candidates", "rescore_vector", "exact"]);
  const unknown = Object.keys(settings).find((field) => !supported.has(field));
  if (unknown) throw badRequest(`unknown kNN evaluation setting [${unknown}]`);

  const normalized: KnnEvalSettings = {};
  if (settings.visit_percentage !== undefined) {
    if (typeof settings.visit_percentage !== "number" || !Number.isFinite(settings.visit_percentage)
      || settings.visit_percentage < 0 || settings.visit_percentage > 100) {
      throw badRequest("kNN evaluation [visit_percentage] must be a number between [0] and [100]");
    }
    normalized.visitPercentage = settings.visit_percentage;
  }
  if (settings.num_candidates !== undefined) {
    if (typeof settings.num_candidates !== "number" || !Number.isSafeInteger(settings.num_candidates)
      || settings.num_candidates < k || settings.num_candidates > 10_000) {
      throw badRequest(`kNN evaluation [num_candidates] must be an integer between [${k}] and [10000]`);
    }
    normalized.numCandidates = settings.num_candidates;
  }
  if (settings.rescore_vector !== undefined) {
    const rescore = objectRecord(settings.rescore_vector);
    if (!rescore || Object.keys(rescore).some((field) => field !== "oversample")
      || typeof rescore.oversample !== "number" || !Number.isFinite(rescore.oversample) || rescore.oversample < 1) {
      throw badRequest("kNN evaluation [rescore_vector] requires an [oversample] value of at least [1]");
    }
    normalized.rescoreOversample = rescore.oversample;
  }
  if (settings.exact !== undefined && typeof settings.exact !== "boolean") {
    throw badRequest("kNN evaluation [exact] must be a boolean");
  }
  if (settings.exact === true) {
    if (!options.baseline) throw badRequest("[exact] can only be set on the kNN evaluation [baseline]");
    if (!options.allowExact) throw badRequest("an exact kNN evaluation baseline requires [allow_exact_baseline] to be true");
    if (Object.keys(settings).some((field) => field !== "exact")) {
      throw badRequest("an exact kNN evaluation baseline cannot be combined with other settings");
    }
    normalized.exact = true;
  }
  return normalized;
}

function reportedKnnEvalSettings(settings: KnnEvalSettings, k: number): Record<string, unknown> {
  const rescoreWindowCapped = settings.rescoreOversample !== undefined && k * settings.rescoreOversample > 10_000;
  const result: Record<string, unknown> = {
    ...(settings.visitPercentage === undefined ? {} : { visit_percentage: settings.visitPercentage }),
    ...(settings.numCandidates === undefined ? {} : { num_candidates: settings.numCandidates }),
    ...(settings.rescoreOversample === undefined ? {} : { rescore_vector: { oversample: settings.rescoreOversample } }),
    ...(settings.exact === undefined ? {} : { exact: settings.exact }),
    rescore_window_capped: rescoreWindowCapped,
    quantized_scores: settings.exact !== true && settings.rescoreOversample === undefined,
  };
  return result;
}

function normalizeDenseVectorMappings(mappings: Record<string, unknown>, source: DocumentSource): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "dense_vector") {
        const value = getFieldValue(source, path);
        if (value === undefined) continue;
        const elementType = String(fieldMapping.element_type ?? "float");
        if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) throw badRequest(`field [${path}] has unsupported dense_vector element_type [${elementType}]`);
        const configuredDimensions = Number(fieldMapping.dims);
        const knownDimensions = Number.isSafeInteger(configuredDimensions) && configuredDimensions > 0
          ? configuredDimensions
          : undefined;
        const vector = denseVectorValues(value, elementType, knownDimensions);
        if (!vector) throw badRequest(`field [${path}] must contain a single vector of finite numbers or an encoded vector string`);
        const inferredDimensions = elementType === "bit" ? vector.length * 8 : vector.length;
        const dimensions = Number(fieldMapping.dims ?? inferredDimensions);
        if (!Number.isInteger(dimensions) || dimensions < 1 || dimensions > 4096 || (elementType === "bit" && dimensions % 8 !== 0)) {
          throw badRequest(`field [${path}] has invalid dense_vector dimensions [${dimensions}]`);
        }
        if (fieldMapping.dims === undefined) {
          fieldMapping.dims = dimensions;
          changed = true;
        }
        const expectedLength = elementType === "bit" ? dimensions / 8 : dimensions;
        if (vector.length !== expectedLength) throw badRequest(`field [${path}] expects [${expectedLength}] vector values but received [${vector.length}]`);
        if (elementType === "byte" && !vector.every((entry) => Number.isInteger(entry) && entry >= -128 && entry <= 127)) {
          throw badRequest(`field [${path}] byte vectors must contain integers between [-128] and [127]`);
        }
        if (elementType === "bit" && !vector.every((entry) => Number.isInteger(entry) && entry >= -128 && entry <= 127)) {
          throw badRequest(`field [${path}] bit vectors must contain integers between [-128] and [127]`);
        }
        const magnitudeSquared = vectorSquaredMagnitude(vector);
        const similarity = String(fieldMapping.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
        if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) {
          throw badRequest(`field [${path}] has unsupported dense_vector similarity [${similarity}]`);
        }
        if (elementType === "bit" && similarity !== "l2_norm") throw badRequest(`field [${path}] bit vectors only support [l2_norm] similarity`);
        if (similarity === "cosine" && magnitudeSquared === 0) throw badRequest(`field [${path}] cannot contain a zero vector with [cosine] similarity`);
        if (similarity === "dot_product" && elementType !== "byte" && !isUnitVector(vector, elementType)) {
          throw badRequest(`field [${path}] vectors must have unit length for [dot_product] similarity`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}

function validateGeoPointMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "geo_point") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        const ignoreMalformed = fieldMapping.ignore_malformed === true;
        try {
          parseGeoPoints(value, {
            coerce: ignoreMalformed,
            ignoreMalformed,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          throw badRequest(`field [${path}] contains an invalid geo_point: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateGeoShapeMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "geo_shape") {
        try {
          parseGeoShapeOrientation(fieldMapping.orientation);
        } catch (error) {
          throw badRequest(`field [${path}] has an invalid geo_shape orientation: ${error instanceof Error ? error.message : String(error)}`);
        }
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseGeoShape(value, {
            coerce: fieldMapping.coerce === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
            orientation: fieldMapping.orientation,
          });
        } catch (error) {
          if (fieldMapping.ignore_malformed === true) continue;
          throw badRequest(`field [${path}] contains an invalid geo_shape: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateCartesianPointMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "point") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseCartesianPoints(value, {
            ignoreMalformed: fieldMapping.ignore_malformed === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          throw badRequest(`field [${path}] contains an invalid cartesian_point: ${error instanceof Error ? error.message : String(error)}`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateCartesianShapeMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "shape") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        try {
          parseCartesianShape(value, {
            coerce: fieldMapping.coerce === true,
            ignoreZ: fieldMapping.ignore_z_value !== false,
          });
        } catch (error) {
          if (fieldMapping.ignore_malformed !== true) {
            throw badRequest(`field [${path}] contains an invalid cartesian_shape: ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateCompletionMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  validateCompletionContextDocument(mappings, source);
  const validateInput = (input: unknown, path: string): void => {
    const inputs = typeof input === "string" ? [input] : input;
    if (!Array.isArray(inputs) || inputs.length === 0 || !inputs.every((entry) => typeof entry === "string" && entry.length > 0)) {
      throw badRequest(`field [${path}] completion input must be a non-empty string or array of strings`);
    }
    if ((inputs as string[]).some((entry) => /[\u0000\u001e\u001f]/u.test(entry))) {
      throw badRequest(`field [${path}] completion input contains a reserved control character`);
    }
  };
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "completion") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        for (const candidate of flattenValues(value)) {
          if (typeof candidate === "string") {
            validateInput(candidate, path);
            continue;
          }
          if (candidate === null || typeof candidate !== "object" || Array.isArray(candidate)) {
            throw badRequest(`field [${path}] completion values must be strings or objects with [input]`);
          }
          const suggestion = candidate as Record<string, unknown>;
          if (!("input" in suggestion)) throw badRequest(`field [${path}] completion object requires [input]`);
          validateInput(suggestion.input, path);
          if (suggestion.weight !== undefined) {
            const weight = typeof suggestion.weight === "string" && /^\d+$/.test(suggestion.weight)
              ? Number(suggestion.weight)
              : suggestion.weight;
            if (!Number.isSafeInteger(weight) || (weight as number) < 1) {
              throw badRequest(`field [${path}] completion weight must be a positive integer`);
            }
          }
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateRankFeatureMappings(mappings: Record<string, unknown>, source: DocumentSource): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      const value = getFieldValue(source, path);
      if (fieldMapping.type === "rank_feature") {
        if (value === undefined || value === null) continue;
        if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
          throw badRequest(`field [${path}] rank_feature values must be a single positive finite number`);
        }
        continue;
      }
      if (fieldMapping.type === "rank_features") {
        if (value === undefined || value === null) continue;
        if (typeof value !== "object" || Array.isArray(value)) {
          throw badRequest(`field [${path}] rank_features values must be an object of positive finite numbers`);
        }
        for (const [feature, featureValue] of Object.entries(value as Record<string, unknown>)) {
          if (typeof featureValue !== "number" || !Number.isFinite(featureValue) || featureValue <= 0) {
            throw badRequest(`field [${path}.${feature}] rank_features values must be positive finite numbers`);
          }
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(mappings);
}

function validateSparseVectorMappings(mappings: Record<string, unknown>, source?: DocumentSource): void {
  const validatePruningConfig = (value: unknown, path: string, fieldType = "sparse_vector", optionsPath = ""): void => {
    const configPath = optionsPath ? `[index_options.${optionsPath}.pruning_config]` : "[pruning_config]";
    const config = objectRecord(value);
    if (!config) throw badRequest(`${fieldType} field [${path}] ${configPath} must be an object`);
    const unsupported = Object.keys(config).find((name) => !["tokens_freq_ratio_threshold", "tokens_weight_threshold"].includes(name));
    if (unsupported) throw badRequest(`${fieldType} field [${path}] ${configPath} does not support [${unsupported}]`);
    const frequencyRatio = config.tokens_freq_ratio_threshold ?? 5;
    if (!Number.isSafeInteger(frequencyRatio) || Number(frequencyRatio) < 1 || Number(frequencyRatio) > 100) {
      throw badRequest(`${fieldType} field [${path}] ${configPath.replace("pruning_config]", "pruning_config.tokens_freq_ratio_threshold]")} must be an integer between [1] and [100]`);
    }
    const weightThreshold = config.tokens_weight_threshold ?? 0.4;
    if (typeof weightThreshold !== "number" || !Number.isFinite(weightThreshold) || weightThreshold < 0 || weightThreshold > 1) {
      throw badRequest(`${fieldType} field [${path}] ${configPath.replace("pruning_config]", "pruning_config.tokens_weight_threshold]")} must be between [0] and [1]`);
    }
  };
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? prefix + "." + name : name;
      if (mapping.type === "semantic_text") {
        const sparseOptions = objectRecord(objectRecord(mapping.index_options)?.sparse_vector);
        if (objectRecord(mapping.index_options)?.sparse_vector !== undefined && !sparseOptions) {
          throw badRequest(`semantic_text field [${path}] [index_options.sparse_vector] must be an object`);
        }
        if (sparseOptions) {
          const unsupported = Object.keys(sparseOptions).find((option) => !["prune", "pruning_config"].includes(option));
          if (unsupported) throw badRequest(`semantic_text field [${path}] [index_options.sparse_vector] does not support [${unsupported}]`);
          if (sparseOptions.prune !== undefined && typeof sparseOptions.prune !== "boolean") {
            throw badRequest(`semantic_text field [${path}] [index_options.sparse_vector.prune] must be a boolean`);
          }
          if (sparseOptions.prune === false && sparseOptions.pruning_config !== undefined) {
            throw badRequest(`semantic_text field [${path}] [index_options.sparse_vector.pruning_config] requires [prune] to be true`);
          }
          if (sparseOptions.pruning_config !== undefined) {
            validatePruningConfig(sparseOptions.pruning_config, path, "semantic_text", "sparse_vector");
          }
        }
      }
      if (mapping.type === "sparse_vector") {
        if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
          throw badRequest("sparse_vector field [" + path + "] [index_options] must be an object");
        }
        const indexOptions = objectRecord(mapping.index_options) ?? {};
        const unsupported = Object.keys(indexOptions).find((option) => !["prune", "pruning_config"].includes(option));
        if (unsupported) throw badRequest("sparse_vector field [" + path + "] [index_options] does not support [" + unsupported + "]");
        if (indexOptions.prune !== undefined && typeof indexOptions.prune !== "boolean") {
          throw badRequest("sparse_vector field [" + path + "] [index_options.prune] must be a boolean");
        }
        if (indexOptions.pruning_config !== undefined && indexOptions.prune === false) {
          throw badRequest("sparse_vector field [" + path + "] [index_options.pruning_config] requires [prune] to be true");
        }
        if (indexOptions.pruning_config !== undefined) validatePruningConfig(indexOptions.pruning_config, path);
        if (source !== undefined) {
          const value = getFieldValue(source, path);
          if (value !== undefined && value !== null) {
            const vectors = flattenValues(value).filter((entry) => entry !== undefined && entry !== null);
            if (vectors.length === 0 || vectors.some((entry) => {
              const vector = objectRecord(entry);
              return !vector || Object.keys(vector).length === 0;
            })) {
              throw badRequest("sparse_vector field [" + path + "] must contain a non-empty object of positive token weights");
            }
            for (const entry of vectors) {
              const vector = objectRecord(entry)!;
              for (const [token, weight] of Object.entries(vector)) {
                if (token.length === 0 || typeof weight !== "number" || !Number.isFinite(weight) || weight <= 0) {
                  throw badRequest("sparse_vector field [" + path + "] values must be positive finite numbers");
                }
              }
            }
          }
        }
      }
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
}

function validatePercolatorStoredQueries(
  mappings: Record<string, unknown>,
  source: DocumentSource,
  settings: Record<string, unknown>,
): void {
  const unmappedFieldsAsText = getSetting(settings, "index.percolator.map_unmapped_fields_as_text") === true
    || getSetting(settings, "index.percolator.map_unmapped_fields_as_text") === "true";
  const queryFieldNames = new Set([
    "bitmap_terms", "term", "terms", "terms_set", "range", "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix",
    "prefix", "wildcard", "regexp", "fuzzy", "span_term", "rank_feature", "rank_features", "knn", "sparse_vector",
    "text_expansion", "weighted_tokens",
  ]);
  const validateField = (field: unknown, allowWildcard = false): void => {
    if (typeof field !== "string" || field.length === 0) return;
    if (mappingAtPath(mappings, field).mapping || unmappedFieldsAsText || allowWildcard && /[*?]/u.test(field)) return;
    throw badRequest(`field [${field}] in percolator query is not mapped`);
  };
  const visitQuery = (query: unknown): void => {
    if (Array.isArray(query)) {
      query.forEach(visitQuery);
      return;
    }
    const object = objectRecord(query);
    if (!object) return;
    for (const [name, body] of Object.entries(object)) {
      const options = objectRecord(body);
      if (name === "bitmap_terms") {
        validateField(options?.field);
        continue;
      }
      if (queryFieldNames.has(name)) {
        if (name === "text_expansion" || name === "weighted_tokens") {
          for (const field of Object.keys(options ?? {})) validateField(field);
        } else if (["knn", "sparse_vector", "rank_feature", "rank_features"].includes(name)) validateField(options?.field);
        else for (const field of Object.keys(options ?? {}).filter((field) => field !== "boost")) validateField(field);
        continue;
      }
      if (name === "exists" || name === "distance_feature") {
        validateField(options?.field);
        continue;
      }
      if (name === "multi_match" || name === "combined_fields") {
        const fields = Array.isArray(options?.fields) ? options.fields : [];
        for (const field of fields) validateField(String(field).replace(/\^(?:\d+(?:\.\d+)?)$/u, ""), true);
        continue;
      }
      if (name === "geo_distance") {
        for (const field of Object.keys(options ?? {}).filter((field) => ![
          "distance", "distance_type", "validation_method", "ignore_unmapped", "boost", "_name",
        ].includes(field))) validateField(field);
        continue;
      }
      if (name === "geo_shape") {
        for (const field of Object.keys(options ?? {}).filter((field) => !["ignore_unmapped", "boost", "_name", "relation"].includes(field))) validateField(field);
        continue;
      }
      if (name === "geo_bounding_box" || name === "geo_polygon") {
        for (const field of Object.keys(options ?? {}).filter((field) => ![
          "ignore_unmapped", "ignore_malformed", "validation_method", "boost", "_name", "type", "coerce",
        ].includes(field))) validateField(field);
        continue;
      }
      if (name === "nested") validateField(options?.path);
      visitQuery(body);
    }
  };
  const percolatorFields: string[] = [];
  const visitMappings = (mapping: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawMapping] of Object.entries(objectRecord(mapping.properties) ?? {})) {
      const current = objectRecord(rawMapping);
      if (!current) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (current.type === "percolator") percolatorFields.push(path);
      if (objectRecord(current.properties)) visitMappings(current, path);
    }
  };
  visitMappings(mappings);
  for (const path of percolatorFields) {
    const values = getFieldValue(source, path);
    if (values === undefined || values === null) continue;
    for (const storedQuery of flattenValues(values)) {
      if (storedQuery === undefined || storedQuery === null) continue;
      if (!objectRecord(storedQuery)) throw badRequest(`field [${path}] must contain a Query DSL object`);
      visitQuery(storedQuery);
    }
  }
}

function replicaCount(metadata: IndexMetadata, dataNodeCount = 1): number {
  return effectiveIndexReplicaCount(metadata.settings, dataNodeCount);
}

function wildcardMatch(pattern: string, value: string): boolean {
  const expression = new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`);
  return expression.test(value);
}

function asAliasOptions(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

type IngestFailureMetadata = {
  on_failure_message: string;
  on_failure_processor_type: string;
  on_failure_processor_tag: string | null;
  on_failure_pipeline: string | null;
};

const ingestFailureMetadataByError = new WeakMap<object, IngestFailureMetadata>();

function ingestFailureCauseMessage(error: unknown): string {
  let current = error;
  const seen = new Set<Error>();
  while (current instanceof Error && current.cause !== undefined && !seen.has(current)) {
    seen.add(current);
    current = current.cause;
  }
  return current instanceof Error ? current.message : String(current);
}

function withIngestFailureMetadata<T>(source: DocumentSource, metadata: IngestFailureMetadata, run: () => T): T {
  const hadIngestMetadata = Object.hasOwn(source, "_ingest");
  const originalIngestMetadata = source._ingest;
  const ingestMetadata = asAliasOptions(source._ingest) ?? {};
  source._ingest = ingestMetadata;
  const keys = Object.keys(metadata) as Array<keyof IngestFailureMetadata>;
  const previous = new Map(keys.map((key) => [key, {
    present: Object.hasOwn(ingestMetadata, key),
    value: ingestMetadata[key],
  }] as const));
  for (const key of keys) ingestMetadata[key] = metadata[key];
  try {
    return run();
  } finally {
    for (const key of keys) {
      const prior = previous.get(key)!;
      if (prior.present) ingestMetadata[key] = prior.value;
      else delete ingestMetadata[key];
    }
    if (!asAliasOptions(originalIngestMetadata)) {
      if (hadIngestMetadata) source._ingest = originalIngestMetadata;
      else delete source._ingest;
    }
  }
}

function ingestFailureMetadata(
  error: unknown,
  processorType: string,
  processorTag: unknown,
  pipelineStack: string[],
): IngestFailureMetadata {
  return {
    on_failure_message: ingestFailureCauseMessage(error),
    on_failure_processor_type: processorType,
    on_failure_processor_tag: typeof processorTag === "string" ? processorTag : null,
    on_failure_pipeline: pipelineStack.at(-1) ?? null,
  };
}

function durationMilliseconds(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2];
  const multiplier = unit === "ms" ? 1 : unit === "s" ? 1_000 : unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : unit === "d" ? 86_400_000 : 604_800_000;
  return amount * multiplier;
}

function searchContextKeepAliveMilliseconds(value: unknown): number {
  if (value === -1 || (typeof value === "string" && value.trim() === "-1")) return Number.POSITIVE_INFINITY;
  if (value === 0 || (typeof value === "string" && value.trim() === "0")) return 0;
  const duration = durationMilliseconds(value);
  if (duration === undefined || duration < 0) throw badRequest(`invalid search context keep_alive [${String(value)}]`);
  return duration;
}

function asyncSearchWaitMilliseconds(value: unknown, defaultValue: number): number {
  if (value === undefined) return defaultValue;
  if (value === "-1" || value === -1) return -1;
  if (value === "0" || value === 0) return 0;
  const duration = durationMilliseconds(value);
  if (duration === undefined || duration < 0) throw badRequest(`invalid async search wait timeout [${String(value)}]`);
  return duration;
}

interface ScrollContext {
  indices: IndexState[];
  selector?: string;
  owner?: string;
  searchStates?: SearchIndexState[];
  request: SearchRequest;
  searchAfter?: unknown[];
  position: number;
  pageSize: number;
  expiresAt: number;
}

function stableScrollRequest(request: SearchRequest): SearchRequest {
  const sort: unknown[] = request.sort === undefined ? ["_score"]
    : Array.isArray(request.sort) ? [...request.sort] : [request.sort];
  if (!sort.some((entry) => entry === "_shard_doc"
    || (entry !== null && typeof entry === "object" && Object.hasOwn(entry, "_shard_doc")))) {
    sort.push({ _shard_doc: "asc" });
  }
  return { ...request, sort };
}

interface RuntimeOperationStats {
  count: number;
  current: number;
  failed: number;
  timeInMillis: number;
}

interface IngestPipelineRuntimeStats extends RuntimeOperationStats {
  processors: Map<string, RuntimeOperationStats & { type: string }>;
}

function emptyRuntimeOperationStats(): RuntimeOperationStats {
  return { count: 0, current: 0, failed: 0, timeInMillis: 0 };
}

function runtimeStatsResponse(stats: RuntimeOperationStats): Record<string, number | string> {
  return {
    count: stats.count,
    current: stats.current,
    failed: stats.failed,
    time: `${Math.round(stats.timeInMillis)}ms`,
    time_in_millis: Math.round(stats.timeInMillis),
  };
}

interface AsyncSearchContext {
  id: string;
  owner?: string;
  patterns: string | undefined;
  request: SearchRequest;
  startTime: number;
  expiresAt: number;
  state: "running" | "completed" | "failed";
  response?: SearchResult;
  error?: { type: string; reason: string };
  completionStatus?: number;
  completionTime?: number;
  completion: Promise<void>;
}

type IndexReadPrivilege = "read" | "view_index_metadata";
type IndexReadAuthorization = (selector: string | undefined, indices: IndexMetadata[], privilege: IndexReadPrivilege) => Map<string, IndexReadPolicy>;
interface EventLogShardCheckpoint {
  index: string;
  uuid: string | undefined;
  shardId: number;
  nextSeqNo: number;
  primaryTerm: number;
  documents: StoredDocument[];
  retentionLeases: CcrRetentionLeaseRecord[];
  retentionLeasesVersion: number;
}

interface EngineLogCheckpoint {
  shards: EventLogShardCheckpoint[];
}
interface IndexReadContext {
  authorize: IndexReadAuthorization;
  owner: string;
}

interface IngestSecurityPrincipalContext {
  username: string;
  roles: string[];
  full_name?: string | null;
  email?: string | null;
  metadata: Record<string, unknown>;
  apiKey?: { id: string; name: string; realm?: string; realmType?: string; metadata: Record<string, unknown> };
  serviceAccount?: { namespace: string; service: string };
  authenticationRealm?: { name: string; type: string };
  lookupRealm?: { name: string; type: string };
  authenticationType: "realm" | "api_key" | "bearer" | "service_account" | "internal";
}

interface IngestSecurityContext {
  securityEnabled: boolean;
  principal?: IngestSecurityPrincipalContext;
}

function emptySearchResult(): SearchResult {
  return {
    took: 0,
    timed_out: false,
    _shards: { total: 0, successful: 0, skipped: 0, failed: 0 },
    hits: { total: { value: 0, relation: "gte" }, max_score: null, hits: [] },
  };
}

function byteSize(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)\s*(b|kb|mb|gb|tb|pb)$/i.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const power = { b: 0, kb: 1, mb: 2, gb: 3, tb: 4, pb: 5 }[match[2]!.toLowerCase() as "b" | "kb" | "mb" | "gb" | "tb" | "pb"];
  return amount * 1_000 ** power;
}

function rolloverConditions(state: IndexState, conditions: Record<string, unknown>): Record<string, boolean> {
  const documentCount = state.shards.reduce((sum, shard) => sum + shard.documents.size, 0);
  const primaryShardDocumentCount = Math.max(0, ...state.shards.map((shard) => shard.documents.size));
  const storeBytesByShard = state.shards.map((shard) => [...shard.documents.values()]
    .reduce((sum, document) => sum + Buffer.byteLength(JSON.stringify(document.source)), 0));
  const storeBytes = storeBytesByShard.reduce((sum, bytes) => sum + bytes, 0);
  const primaryShardStoreBytes = Math.max(0, ...storeBytesByShard);
  const ageMilliseconds = Math.max(0, Date.now() - Date.parse(state.metadata.createdAt));
  return Object.fromEntries(Object.entries(conditions).map(([key, rawValue]) => {
    const threshold = Number(rawValue);
    let met = false;
    if (key === "max_docs" || key === "min_docs") met = Number.isFinite(threshold) && documentCount >= threshold;
    else if (key === "max_primary_shard_docs" || key === "min_primary_shard_docs") {
      met = Number.isFinite(threshold) && primaryShardDocumentCount >= threshold;
    }
    else if (key === "max_age" || key === "min_age") {
      const duration = durationMilliseconds(rawValue);
      met = duration !== undefined && ageMilliseconds >= duration;
    } else if (key === "max_size" || key === "min_size") {
      const bytes = byteSize(rawValue);
      met = bytes !== undefined && storeBytes >= bytes;
    } else if (key === "max_primary_shard_size" || key === "min_primary_shard_size") {
      const bytes = byteSize(rawValue);
      met = bytes !== undefined && primaryShardStoreBytes >= bytes;
    }
    return [`[${key}: ${String(rawValue)}]`, met];
  }));
}

function indexMetadataFromEvent(event: StoreEvent): IndexMetadata[] {
  switch (event.type) {
    case "create-index":
    case "import-dangling-index":
    case "create-ccr-follower-index":
    case "update-index-metadata":
      return [event.metadata];
    case "update-aliases":
    case "modify-data-streams":
      return [...event.updatedIndices, ...event.deletedIndices];
    case "put-data-stream":
      return [event.backingIndex, event.failureStoreIndex].filter((metadata): metadata is IndexMetadata => metadata !== undefined);
    case "migrate-index-alias-to-data-stream":
      return event.backingIndices;
    case "rollover-alias":
      return [event.oldMetadata, event.newMetadata];
    default:
      return [];
  }
}

export class ElasticsearchEngine {
  readonly #indexReadAuthorization = new AsyncLocalStorage<IndexReadContext>();
  readonly #ingestSecurityContext = new AsyncLocalStorage<IngestSecurityContext>();

  withIndexReadAuthorization<T>(authorize: IndexReadAuthorization, owner: string, operation: () => T): T {
    return this.#indexReadAuthorization.run({ authorize, owner }, operation);
  }

  withIngestSecurityContext<T>(context: IngestSecurityContext, operation: () => T): T {
    return this.#ingestSecurityContext.run(context, operation);
  }

  #authorizeIndexRead(selector: string | undefined, indices: IndexMetadata[], privilege: IndexReadPrivilege = "read"): Map<string, IndexReadPolicy> {
    return this.#indexReadAuthorization.getStore()?.authorize(selector, indices, privilege) ?? new Map();
  }

  #readableIndices(selector: string | undefined, states: IndexState[]): IndexState[] {
    const secured = this.#indexReadAuthorization.getStore() !== undefined;
    const metadata = states.map((state) => {
      const current = this.#indices.get(state.metadata.name);
      if (secured && (!current || current.metadata.uuid !== state.metadata.uuid)) {
        throw new ApiError(403, "security_exception", "the search index is no longer available");
      }
      return current?.metadata ?? state.metadata;
    });
    const policies = this.#authorizeIndexRead(selector, metadata);
    return states.map((state) => applyIndexReadPolicy(state, policies.get(state.metadata.name)));
  }

  #assertSearchContextOwner(owner: string | undefined): void {
    if (owner !== this.#indexReadAuthorization.getStore()?.owner) {
      throw new ApiError(403, "security_exception", "the search context belongs to another user");
    }
  }

  #readableReferences(references: ReadonlySet<string>): IndexState[] {
    return [...references].flatMap((name) => {
      const state = this.#indices.get(name);
      return state ? this.#readableIndices(name, [state]) : [];
    });
  }

  hasRestrictedIndexReads(selector?: string, options?: ResolveIndexOptions): boolean {
    const indices = this.listIndices(selector ?? "*", options);
    return this.#authorizeIndexRead(selector, indices).size > 0;
  }

  listReadableIndices(
    selector?: string,
    privilege: IndexReadPrivilege = "read",
    options?: ResolveIndexOptions,
  ): IndexMetadata[] {
    const indices = options === undefined
      ? this.listIndices(selector)
      : this.listIndices(selector ?? "*", options);
    const policies = this.#authorizeIndexRead(selector, indices, privilege);
    return indices.map((index) => ({ ...index, mappings: projectMappings(index.mappings, policies.get(index.name)) }));
  }

  #snapshotIndices(states: IndexState[]): IndexState[] {
    return states.map((state) => ({
      metadata: clone(state.metadata),
      shards: state.shards.map((shard) => {
        this.#sharedInvertedIndices.add(shard.invertedIndex);
        return { ...shard, documents: new Map(shard.documents), retentionLeases: clone(shard.retentionLeases) };
      }),
    }));
  }

  #detachInvertedIndex(shard: IndexShardState): void {
    if (this.#sharedInvertedIndices.has(shard.invertedIndex)) shard.invertedIndex = clone(shard.invertedIndex);
  }

  #replaceVectorSegments(shard: IndexShardState, vectorSegments: VectorIndexSegment[]): void {
    const index = shard.invertedIndex;
    if (this.#sharedInvertedIndices.has(index)) {
      const replacement = { ...index, vectorSegmentOwners: new Map(index.vectorSegmentOwners) };
      replaceVectorSegmentList(replacement, vectorSegments);
      this.#sharedInvertedIndices.add(replacement);
      shard.invertedIndex = replacement;
    } else {
      replaceVectorSegmentList(index, vectorSegments);
    }
  }

  #queueVectorSegmentMerge(indexName: string, shardId: number): void {
    if (this.#closed) return;
    const key = JSON.stringify([indexName, shardId]);
    this.#pendingVectorSegmentMerges.set(key, { indexName, shardId });
    this.#startNextVectorSegmentMerge();
  }

  #ensureVectorMergeWorker(): Worker | undefined {
    const idleWorker = [...this.#vectorMergeWorkers].find((worker) => !this.#vectorMergeReservations.has(worker));
    if (idleWorker) return idleWorker;
    if (this.#vectorMergeWorkers.size >= this.#maxVectorMergeWorkers) return undefined;
    const worker = new Worker(new URL("./vector-merge-worker.js", import.meta.url));
    worker.unref();
    this.#vectorMergeWorkers.add(worker);
    worker.on("message", (result: BackgroundVectorMergeResult) => this.#completeVectorSegmentMerge(worker, result));
    worker.on("error", (error: Error) => this.#failVectorMergeWorker(worker, error));
    worker.on("exit", (code: number) => this.#handleVectorMergeWorkerExit(worker, code));
    return worker;
  }

  #nextPendingVectorSegmentMerge(): [string, { indexName: string; shardId: number }] | undefined {
    for (const [key, target] of this.#pendingVectorSegmentMerges) {
      if (!this.#activeVectorMergeKeys.has(key)) return [key, target];
    }
    return undefined;
  }

  #startNextVectorSegmentMerge(): void {
    if (this.#closed || this.#backgroundVectorMergeImmediate
      || this.#pendingVectorSegmentMerges.size === 0
      || this.#vectorMergeReservations.size >= this.#maxVectorMergeWorkers) return;
    if (!this.#nextPendingVectorSegmentMerge()) return;
    this.#backgroundVectorMergeImmediate = setImmediate(() => {
      this.#backgroundVectorMergeImmediate = undefined;
      const next = this.#nextPendingVectorSegmentMerge();
      if (!next) return;
      const [nextKey, target] = next;
      let worker: Worker | undefined;
      try {
        worker = this.#ensureVectorMergeWorker();
      } catch (error) {
        process.emitWarning(`Automatic vector segment merge worker could not start for [${target.indexName}][${target.shardId}]: ${String(error)}`);
        return;
      }
      if (!worker) return;
      this.#pendingVectorSegmentMerges.delete(nextKey);
      this.#vectorMergeReservations.set(worker, nextKey);
      this.#activeVectorMergeKeys.add(nextKey);
      void this.#mutex.runExclusive(async () => {
        if (this.#closed) return undefined;
        const state = this.#indices.get(target.indexName);
        const shard = state?.shards[target.shardId];
        if (!state || !shard || state.metadata.state !== "open"
          || (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(state.metadata, shard.id)))) {
          return undefined;
        }
        if (shard.invertedIndex.vectorSegments.length === 0) return undefined;
        const policy = vectorSegmentMergePolicy(state.metadata.settings);
        const vectorSegments = shard.invertedIndex.vectorSegments;
        if (!shouldMergeVectorSegments(vectorSegments, policy)) return undefined;
        const plan = planVectorSegmentMerge(vectorSegments, policy);
        if (!plan.changed) return undefined;
        if (plan.mergePositions.length === 0) {
          const retainedPositions = plan.vectorSegmentOrder.filter((position): position is number => position !== null);
          if (retainedPositions.length !== plan.vectorSegmentOrder.length) {
            throw new Error("vector merge plan requires a merged segment but selected no input segments");
          }
          const retainedSegments = retainedPositions.map((position) => vectorSegments[position]!);
          if (retainedSegments.length !== vectorSegments.length) {
            this.#replaceVectorSegments(shard, retainedSegments);
          }
          return undefined;
        }
        const selectedDocuments = new Map<string, VectorSegmentDocument>();
        for (const position of plan.mergePositions) {
          const segment = vectorSegments[position]!;
          for (const [documentId, sequenceNumber] of segment.documentSequenceNumbers) {
            const document = shard.documents.get(documentId);
            if (document && document.seqNo === sequenceNumber) {
              selectedDocuments.set(documentId, { id: document.id, source: document.source, seqNo: document.seqNo });
            }
          }
        }
        if (selectedDocuments.size === 0) return undefined;
        const id = ++this.#nextVectorMergeJobId;
        const job: BackgroundVectorMergeJob = {
          id,
          key: nextKey,
          indexName: state.metadata.name,
          indexUuid: state.metadata.uuid ?? state.metadata.name,
          shardId: shard.id,
          vectorSegmentCount: vectorSegments.length,
          selectedDocumentSequenceNumbers: [...selectedDocuments.values()].map((document) => [document.id, document.seqNo ?? -1]),
          mappingVersion: state.metadata.mappingVersion,
          settingsVersion: state.metadata.settingsVersion,
          vectorSegments,
          vectorSegmentOrder: plan.vectorSegmentOrder,
        };
        return {
          job,
          request: {
            id,
            documents: [...selectedDocuments.values()],
            mappings: state.metadata.mappings,
            diskBbqMergeProfiles: vectorMergeTrainingProfiles(
              plan.mergePositions.map((position) => vectorSegments[position]!),
              selectedDocuments.values(),
            ),
          },
        };
      }).then((execution) => {
        if (!execution) {
          this.#vectorMergeReservations.delete(worker);
          this.#activeVectorMergeKeys.delete(nextKey);
          this.#startNextVectorSegmentMerge();
          return;
        }
        if (this.#closed) {
          this.#vectorMergeReservations.delete(worker);
          this.#activeVectorMergeKeys.delete(nextKey);
          return;
        }
        this.#activeVectorMergeJobs.set(worker, execution.job);
        try {
          worker.postMessage(execution.request);
        } catch (error) {
          this.#failVectorMergeWorker(worker, error instanceof Error ? error : new Error(String(error)));
        }
        this.#startNextVectorSegmentMerge();
      }).catch((error: unknown) => {
        this.#failVectorMergeWorker(worker, error instanceof Error ? error : new Error(String(error)));
      });
      this.#startNextVectorSegmentMerge();
    });
    this.#backgroundVectorMergeImmediate.unref();
  }

  #completeVectorSegmentMerge(worker: Worker, result: BackgroundVectorMergeResult): void {
    const job = this.#activeVectorMergeJobs.get(worker);
    if (!job) return;
    if (result.id !== job.id) {
      this.#failVectorMergeWorker(worker, new Error(`Vector merge worker returned unexpected job [${result.id}]`));
      return;
    }
    this.#activeVectorMergeJobs.delete(worker);
    this.#vectorMergeReservations.delete(worker);
    if (result.error) {
      this.#activeVectorMergeKeys.delete(job.key);
      process.emitWarning(`Automatic vector segment merge failed for [${job.indexName}][${job.shardId}]: ${result.error}`);
      this.#startNextVectorSegmentMerge();
      return;
    }
    if (result.merged !== true) {
      this.#activeVectorMergeKeys.delete(job.key);
      this.#startNextVectorSegmentMerge();
      return;
    }
    const vectorSegments = vectorSegmentsFromMergeResult(job, result);
    if (!vectorSegments) {
      this.#activeVectorMergeKeys.delete(job.key);
      process.emitWarning(`Automatic vector segment merge returned an invalid result for [${job.indexName}][${job.shardId}]`);
      this.#startNextVectorSegmentMerge();
      return;
    }
    void this.#mutex.runExclusive(async () => {
      if (this.#closed) return false;
      const state = this.#indices.get(job.indexName);
      const shard = state?.shards[job.shardId];
      if (!state || !shard || (state.metadata.uuid ?? state.metadata.name) !== job.indexUuid
        || shard.invertedIndex.vectorSegments !== job.vectorSegments) return false;
      const sourceDocumentsAreCurrent = vectorMergeSourceDocumentsAreCurrent(job.selectedDocumentSequenceNumbers, shard.documents);
      const segmentCountIsCurrent = shard.invertedIndex.vectorSegments.length === job.vectorSegmentCount;
      const mappingIsCurrent = state.metadata.mappingVersion === job.mappingVersion;
      const settingsAreCurrent = state.metadata.settingsVersion === job.settingsVersion;
      if (!sourceDocumentsAreCurrent || !segmentCountIsCurrent
        || !mappingIsCurrent || !settingsAreCurrent) return true;
      this.#replaceVectorSegments(shard, vectorSegments);
      return true;
    }).then((applied) => {
      if (applied && !this.#closed) this.#pendingVectorSegmentMerges.set(job.key, { indexName: job.indexName, shardId: job.shardId });
    }).catch((error: unknown) => {
      process.emitWarning(`Automatic vector segment merge failed for [${job.indexName}][${job.shardId}]: ${String(error)}`);
    }).finally(() => {
      this.#activeVectorMergeKeys.delete(job.key);
      this.#startNextVectorSegmentMerge();
    });
    this.#startNextVectorSegmentMerge();
  }

  #failVectorMergeWorker(worker: Worker, error: Error): void {
    if (!this.#vectorMergeWorkers.delete(worker)) return;
    const job = this.#activeVectorMergeJobs.get(worker);
    const reservedKey = this.#vectorMergeReservations.get(worker);
    this.#activeVectorMergeJobs.delete(worker);
    this.#vectorMergeReservations.delete(worker);
    const activeKey = job?.key ?? reservedKey;
    if (activeKey) this.#activeVectorMergeKeys.delete(activeKey);
    if ((job || reservedKey) && !this.#closed) {
      const target = job ? `[${job.indexName}][${job.shardId}]` : `[${reservedKey}]`;
      process.emitWarning(`Automatic vector segment merge failed for ${target}: ${error.message}`);
    }
    void worker.terminate();
    this.#startNextVectorSegmentMerge();
  }

  #handleVectorMergeWorkerExit(worker: Worker, code: number): void {
    if (!this.#vectorMergeWorkers.delete(worker)) return;
    const job = this.#activeVectorMergeJobs.get(worker);
    const reservedKey = this.#vectorMergeReservations.get(worker);
    this.#activeVectorMergeJobs.delete(worker);
    this.#vectorMergeReservations.delete(worker);
    const activeKey = job?.key ?? reservedKey;
    if (activeKey) this.#activeVectorMergeKeys.delete(activeKey);
    if ((job || reservedKey) && !this.#closed) {
      const target = job ? `[${job.indexName}][${job.shardId}]` : `[${reservedKey}]`;
      process.emitWarning(`Vector merge worker exited with code [${code}] while merging ${target}`);
    }
    this.#startNextVectorSegmentMerge();
  }

  resolveAuthorizedIndices(selector?: string, options?: ResolveIndexOptions): IndexMetadata[] {
    const indices = this.listIndices(selector ?? "*", options);
    this.#authorizeIndexRead(selector, indices);
    return indices;
  }
  readonly dataPath: string;
  readonly clusterName: string;
  readonly #eventLog: EventLog;
  #eventLogLoaded = false;
  readonly #shardDataStore: ShardDataStore;
  readonly #ccrRestoreFileStore: CcrRestoreFileStore;
  readonly #mutex = new AsyncMutex();
  readonly #indices = new Map<string, IndexState>();
  readonly #sharedInvertedIndices = new WeakSet<IndexShardState["invertedIndex"]>();
  readonly #indexMetadataHistory = new Map<string, IndexMetadata>();
  readonly #fieldUsageByShard = new Map<string, { trackingId: string; trackingStartedAtMillis: number; fields: Map<string, FieldUsageCounter> }>();
  readonly #aggregationUsage: AggregationUsage = new Map();
  readonly #dataStreams = new Map<string, DataStreamMetadata>();
  readonly #dataStreamLifecycleErrors = new Map<string, string>();
  readonly #ingestPipelines = new Map<string, IngestPipelineDefinition>();
  readonly #ingestPipelineSerializedSizes = new Map<string, number>();
  readonly #geoIpDatabaseConfigurations = new Map<string, GeoIpDatabaseConfigurationRecord>();
  readonly #geoIpDatabases: GeoIpDatabaseService;
  readonly #geoIpDownloader: GeoIpDatabaseDownloader;
  readonly #userAgentParsers: ReadonlyMap<string, EsqlUserAgentParser>;
  readonly #logstashPipelines = new Map<string, LogstashPipelineDefinition>();
  #licenseState: LicenseState = createInitialLicenseState();
  readonly #ingestPipelineStats = new Map<string, IngestPipelineRuntimeStats>();
  readonly #storedScripts = new Map<string, StoredScriptDefinition>();
  readonly #searchApplications = new Map<string, SearchApplicationDefinition>();
  readonly #esqlDataSources = new Map<string, EsqlResourceDefinition>();
  readonly #esqlDatasets = new Map<string, EsqlResourceDefinition>();
  readonly #esqlViews = new Map<string, EsqlResourceDefinition>();
  readonly #enrichPolicies = new Map<string, EnrichPolicyDefinition>();
  readonly #autoscalingPolicies = new Map<string, AutoscalingPolicyDefinition>();
  readonly #ilmPolicies = new Map<string, IlmPolicyDefinition>();
  #ilmOperationMode: IlmOperationMode = "RUNNING";
  readonly #slmPolicies = new Map<string, SlmPolicyDefinition>();
  readonly #dataTransforms = new Map<string, DataTransformRecord>();
  #transformUpgradeMode = false;
  readonly #rollupJobs = new Map<string, RollupJobRecord>();
  readonly #connectors = new Map<string, ConnectorRecord>();
  readonly #connectorSyncJobs = new Map<string, ConnectorSyncJobRecord>();
  readonly #inferenceEndpoints = new Map<string, InferenceEndpointRecord>();
  #semanticTextEmbeddingExecutor: SemanticTextEmbeddingExecutor | undefined;
  #semanticFieldEmbeddingExecutor: SemanticFieldEmbeddingExecutor | undefined;
  #inferenceRegionPolicy: InferenceRegionPolicyRecord | undefined;
  readonly #inferenceEncryptionBaseKey: Buffer;
  #inferenceEncryptionKey: Buffer;
  #legacyInferenceEncryptionKey: Buffer | undefined;
  #inferenceEncryptionGenerationId: string | undefined;
  #latestInferenceEncryptionGenerationId: string | undefined;
  #pendingInferenceEncryptionKey: InferenceEncryptionKeyMaterial["pending"];
  #inferenceEncryptionKeyNeedsSync = false;
  #inferenceEncryptionKeyReplicator: {
    stageOnPeers(generationId: string, key: Buffer): Promise<void>;
    abortOnPeers(generationId: string): Promise<void>;
  } | undefined;
  readonly #mlAnomalyJobs = new Map<string, MlAnomalyJobRecord>();
  readonly #mlDataFrameAnalytics = new Map<string, MlDataFrameAnalyticsJobRecord>();
  readonly #mlTrainedModels = new Map<string, MlTrainedModelRecord>();
  readonly #mlTrainedModelInferenceCache = new Map<string, Map<string, ReturnType<typeof inferMlTrainedModel>>>();
  readonly #mlDatafeeds = new Map<string, MlDatafeedRecord>();
  readonly #mlFilters = new Map<string, MlFilterRecord>();
  readonly #mlCalendars = new Map<string, MlCalendarRecord>();
  readonly #ccrAutoFollowPatterns = new Map<string, CcrAutoFollowPatternRecord>();
  readonly #ccrFollowers = new Map<string, CcrFollowerRecord>();
  #ilmCcrUnfollowHandler: ((indexName: string) => Promise<void>) | undefined;
  #ilmShrinkPrepareHandler: ((indexName: string) => Promise<boolean>) | undefined;
  #mlUpgradeMode = false;
  readonly #watches = new Map<string, WatcherRecord>();
  #watcherServiceState: WatcherServiceState = "started";
  #watcherSettings: WatcherSettings = { index: { auto_expand_replicas: "0-1", number_of_replicas: 0 } };
  #slmOperationMode: SlmOperationMode = "RUNNING";
  #slmStats: SlmGlobalStats = {
    retention_runs: 0,
    retention_failed: 0,
    retention_timed_out: 0,
    retention_deletion_time_millis: 0,
    total_snapshots_deleted: 0,
    total_snapshot_deletion_failures: 0,
    total_snapshots_failed: 0,
    total_snapshots_taken: 0,
  };
  readonly #synonymSets = new Map<string, SynonymRuleDefinition[]>();
  readonly #loadedSynonymSetsByIndex = new Map<string, Map<string, SynonymRuleDefinition[]>>();
  #clusterSettings: ClusterSettings = { persistent: {}, transient: {} };
  readonly #indexTemplates = new Map<string, IndexTemplateDefinition>();
  readonly #legacyIndexTemplates = new Map<string, LegacyIndexTemplateDefinition>();
  readonly #componentTemplates = new Map<string, ComponentTemplateDefinition>();
  readonly #snapshotRepositories = new Map<string, SnapshotRepositoryDefinition>();
  readonly #queryRuleSets = new Map<string, QueryRuleDefinition[]>();
  readonly #securityUsers = new Map<string, SecurityUserRecord>();
  readonly #securityUserProfiles = new Map<string, SecurityUserProfileRecord>();
  readonly #securityProfileUidByUsername = new Map<string, string>();
  readonly #securityAccessTokens = new Map<string, SecurityAccessTokenRecord>();
  readonly #securityAccessTokensByRefreshHash = new Map<string, string>();
  readonly #securityRoles = new Map<string, SecurityRoleDefinition>();
  readonly #securityRoleMappings = new Map<string, SecurityRoleMappingDefinition>();
  readonly #securityApplicationPrivileges = new Map<string, Map<string, SecurityApplicationPrivilegeDefinition>>();
  readonly #securityApiKeys = new Map<string, SecurityApiKeyRecord>();
  readonly #securityServiceAccounts = new Map<string, SecurityServiceAccountRecord>();
  readonly #securityServiceAccountTokens = new Map<string, SecurityServiceAccountTokenRecord>();
  #securityIndexSettings: Record<SecurityIndexName, SecurityIndexSettings> = {
    security: { index: {} },
    "security-profile": { index: {} },
    "security-tokens": { index: {} },
  };
  #securityInternalToken: string | undefined;
  #shardAllocationAssignments: ShardAllocationAssignment[] = [];
  #allocationGeneration = 0;
  #enrichSearchesTotal = 0;
  readonly #pointInTimes = new Map<string, { indices: IndexState[]; selector?: string; owner?: string; routing?: string; expiresAt: number }>();
  readonly #scrolls = new Map<string, ScrollContext>();
  readonly #asyncSearches = new Map<string, AsyncSearchContext>();
  readonly #outgoingShardRecoveries = new Map<string, ShardRecoverySession<Buffer>>();
  readonly #incomingShardRecoveries = new Map<string, ShardRecoverySession<IncomingShardRecoveryData>>();
  readonly #reservedLocalShardCopies = new Map<string, number>();
  readonly #pendingVectorSegmentMerges = new Map<string, { indexName: string; shardId: number }>();
  readonly #vectorMergeWorkers = new Set<Worker>();
  readonly #vectorMergeReservations = new Map<Worker, string>();
  readonly #activeVectorMergeJobs = new Map<Worker, BackgroundVectorMergeJob>();
  readonly #activeVectorMergeKeys = new Set<string>();
  readonly #maxVectorMergeWorkers = vectorMergeWorkerLimit();
  #localShardCopies: Set<string> | undefined;
  #compactionTimer: NodeJS.Timeout | undefined;
  #backgroundVectorMergeImmediate: NodeJS.Immediate | undefined;
  #nextVectorMergeJobId = 0;
  #closed = false;

  private constructor(
    dataPath: string,
    clusterName: string,
    inferenceEncryptionKeyMaterial: InferenceEncryptionKeyMaterial,
    geoIpDatabases: GeoIpDatabaseService,
    geoIpDownloader: GeoIpDatabaseDownloader,
    userAgentParsers: ReadonlyMap<string, EsqlUserAgentParser>,
  ) {
    this.dataPath = dataPath;
    this.clusterName = clusterName;
    this.#inferenceEncryptionBaseKey = inferenceEncryptionKeyMaterial.legacyKey ?? inferenceEncryptionKeyMaterial.key;
    this.#inferenceEncryptionKey = inferenceEncryptionKeyMaterial.key;
    this.#legacyInferenceEncryptionKey = inferenceEncryptionKeyMaterial.legacyKey ?? inferenceEncryptionKeyMaterial.key;
    this.#inferenceEncryptionGenerationId = inferenceEncryptionKeyMaterial.generationId;
    this.#pendingInferenceEncryptionKey = inferenceEncryptionKeyMaterial.pending;
    this.#geoIpDatabases = geoIpDatabases;
    this.#geoIpDownloader = geoIpDownloader;
    this.#userAgentParsers = userAgentParsers;
    this.#eventLog = new EventLog(join(dataPath, "translog", "events.jsonl"));
    this.#shardDataStore = new ShardDataStore(join(dataPath, "shards"));
    this.#ccrRestoreFileStore = new CcrRestoreFileStore(join(dataPath, "shards"));
  }

  static async open(
    dataPath: string,
    clusterName = "elasticsearch-ts",
    inferenceEncryptionKey?: string,
    configPath = "config",
  ): Promise<ElasticsearchEngine> {
    const keyMaterial = await loadInferenceEncryptionKey(dataPath, inferenceEncryptionKey);
    const userAgentParsers = await loadEsqlUserAgentParsers(configPath);
    const geoIpDatabases = await GeoIpDatabaseService.open(join(configPath, "ingest-geoip"), join(dataPath, "geoip-databases"));
    const geoIpDownloader = new GeoIpDatabaseDownloader(join(dataPath, "geoip-databases"), geoIpDatabases);
    const engine = new ElasticsearchEngine(dataPath, clusterName, keyMaterial, geoIpDatabases, geoIpDownloader, userAgentParsers);
    try {
      await engine.#eventLog.load(async (event) => {
      engine.#applyEvent(event);
      if (event.type === "create-index" || event.type === "import-dangling-index" || event.type === "create-ccr-follower-index") {
        await engine.#loadShardData(event.metadata);
      }
      else if (event.type === "put-data-stream") {
        if (event.backingIndex) await engine.#loadShardData(event.backingIndex);
        if (event.failureStoreIndex) await engine.#loadShardData(event.failureStoreIndex);
      }
      else if (event.type === "rollover-alias") await engine.#loadShardData(event.newMetadata);
      else if (event.type === "put-document" || event.type === "delete-document" || event.type === "advance-shard-sequence") {
        await engine.#persistShardEvent(event);
      }
      }, async (checkpoint) => {
        for (const event of checkpoint.events) engine.#applyEvent(event);
        engine.#restoreLogCheckpoint(checkpoint.state);
        await engine.#flushLogCheckpointShards();
      });
      engine.#eventLogLoaded = true;
      for (const state of engine.#indices.values()) {
        for (const shard of state.shards) await engine.#syncCcrHistoryRetention(state, shard);
      }
    } catch (error) {
      await geoIpDownloader.close();
      await geoIpDatabases.close();
      throw error;
    }
    if (engine.#latestInferenceEncryptionGenerationId !== undefined) {
      if (engine.#pendingInferenceEncryptionKey?.generationId === engine.#latestInferenceEncryptionGenerationId) {
        await engine.#activateInferenceEncryptionKey(engine.#latestInferenceEncryptionGenerationId);
      } else if (engine.#inferenceEncryptionGenerationId !== engine.#latestInferenceEncryptionGenerationId) {
        engine.#inferenceEncryptionKeyNeedsSync = true;
      } else {
        engine.#inferenceEncryptionKeyNeedsSync = false;
      }
    }
    if (engine.#pendingInferenceEncryptionKey
      && engine.#pendingInferenceEncryptionKey.generationId !== engine.#latestInferenceEncryptionGenerationId) {
      await discardStagedInferenceEncryptionKey(dataPath, engine.#pendingInferenceEncryptionKey.generationId);
      engine.#pendingInferenceEncryptionKey = undefined;
    }
    engine.#reloadAllSynonymSets();
    engine.#geoIpDownloader.setSettings(engine.#geoIpDownloaderSettings());
    engine.#geoIpDownloader.setConfigurations([...engine.#geoIpDatabaseConfigurations.values()]);
    engine.#geoIpDownloader.setPipelines(Object.fromEntries(engine.#ingestPipelines));
    engine.#geoIpDownloader.start();
    engine.#compactionTimer = setInterval(() => {
      if (engine.#eventLog.position - engine.#eventLog.checkpointPosition < 10_000) return;
      void engine.compactEventLog().catch((error: unknown) => {
        process.emitWarning(`Event log compaction failed: ${String(error)}`);
      });
    }, 60_000);
    engine.#compactionTimer.unref();
    return engine;
  }

  #captureLogCheckpoint(): EngineLogCheckpoint {
    const shards: EventLogShardCheckpoint[] = [];
    for (const state of this.#indices.values()) {
      for (const shard of state.shards) {
        shards.push({
          index: state.metadata.name,
          uuid: state.metadata.uuid,
          shardId: shard.id,
          nextSeqNo: shard.nextSeqNo,
          primaryTerm: shard.primaryTerm,
          documents: [...shard.documents.values()].map((document) => ({ ...document, shardId: shard.id })),
          retentionLeases: [...shard.retentionLeases.values()].map((lease) => clone(lease)),
          retentionLeasesVersion: shard.retentionLeasesVersion,
        });
      }
    }
    return { shards };
  }

  #restoreLogCheckpoint(value: unknown): void {
    if (!value || typeof value !== "object" || !Array.isArray((value as EngineLogCheckpoint).shards)) {
      throw new Error("Invalid engine log checkpoint");
    }
    const checkpoint = value as EngineLogCheckpoint;
    const seen = new Set<string>();
    for (const entry of checkpoint.shards) {
      const state = this.#indices.get(entry.index);
      const shard = state?.shards[entry.shardId];
      const key = JSON.stringify([entry.index, entry.shardId]);
      if (!state || !shard || state.metadata.uuid !== entry.uuid || seen.has(key)
        || !Number.isSafeInteger(entry.nextSeqNo) || entry.nextSeqNo < 0
        || !Number.isSafeInteger(entry.primaryTerm) || entry.primaryTerm < 1
        || !Number.isSafeInteger(entry.retentionLeasesVersion) || entry.retentionLeasesVersion < 0
        || !Array.isArray(entry.documents) || !Array.isArray(entry.retentionLeases)
        || !entry.documents.every((document) => isRecoveryStoredDocument(document, entry.shardId) && document.seqNo < entry.nextSeqNo)) {
        throw new Error(`Invalid engine log checkpoint shard [${key}]`);
      }
      seen.add(key);
      shard.documents.clear();
      shard.invertedIndex = createInvertedIndex();
      for (const document of entry.documents) {
        if (shard.documents.has(document.id)) throw new Error(`Duplicate checkpoint document [${document.id}]`);
        shard.documents.set(document.id, clone(document));
        indexDocument(shard.invertedIndex, document.id, document.source, state.metadata.mappings, state.metadata.settings, document.seqNo);
      }
      restoreLuceneSegments(shard, undefined);
      markLuceneSegmentsCommitted(shard);
      shard.nextSeqNo = entry.nextSeqNo;
      shard.primaryTerm = entry.primaryTerm;
      shard.retentionLeases = new Map(entry.retentionLeases.map((lease) => [lease.id, clone(lease)]));
      shard.retentionLeasesVersion = entry.retentionLeasesVersion;
    }
    const expected = [...this.#indices.values()].reduce((count, state) => count + state.shards.length, 0);
    if (seen.size !== expected) throw new Error("Engine log checkpoint is missing shards");
  }

  async #flushLogCheckpointShards(): Promise<void> {
    for (const state of this.#indices.values()) {
      for (const shard of state.shards) {
        if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(state.metadata, shard.id))) continue;
        await this.#syncCcrHistoryRetention(state, shard);
        const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), state.metadata.mappings,
          () => this.#queueVectorSegmentMerge(state.metadata.name, shard.id));
        const flushed = await this.#shardDataStore.flushShard(state.metadata, shard.id, shard.nextSeqNo, shard.primaryTerm,
          [...shard.documents.values()], true, true,
          vectorSnapshot.diskBbqVectors,
          vectorSnapshot.vectorSegments,
          luceneSegmentsForSnapshot(shard),
          shard.nextLuceneSegmentGeneration);
        if (flushed) markLuceneSegmentsCommitted(shard);
      }
    }
  }

  async compactEventLog(): Promise<boolean> {
    return this.#mutex.runExclusive(async () => {
      this.#pruneShardRecoverySessions();
      if (this.#outgoingShardRecoveries.size || this.#incomingShardRecoveries.size) return false;
      if (this.#eventLog.position === this.#eventLog.checkpointPosition) return false;
      return this.#eventLog.compact(this.#captureLogCheckpoint());
    });
  }

  readEventLogCheckpointChunk(position: number, offset: number, length: number) {
    return this.#eventLog.readCheckpointChunk(position, offset, length);
  }

  async installEventLogCheckpoint(checkpoint: EventLogCheckpoint): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const scratch = new ElasticsearchEngine(this.dataPath, this.clusterName, {
        key: this.#inferenceEncryptionKey,
        legacyKey: this.#inferenceEncryptionBaseKey,
        ...(this.#inferenceEncryptionGenerationId ? { generationId: this.#inferenceEncryptionGenerationId } : {}),
        ...(this.#pendingInferenceEncryptionKey ? { pending: this.#pendingInferenceEncryptionKey } : {}),
      }, this.#geoIpDatabases, new GeoIpDatabaseDownloader(join(this.dataPath, "geoip-databases"), this.#geoIpDatabases), this.#userAgentParsers);
      for (const event of checkpoint.events) scratch.#applyEvent(event);
      scratch.#restoreLogCheckpoint(checkpoint.state);
      await this.#eventLog.installCheckpoint(checkpoint);
      for (const state of this.#indices.values()) this.#shardDataStore.forgetIndex(state.metadata);
      const replaceMap = <K, V>(target: Map<K, V>, source: Map<K, V>): void => {
        target.clear();
        for (const [key, value] of source) target.set(key, value);
      };
      replaceMap(this.#indices, scratch.#indices);
      replaceMap(this.#indexMetadataHistory, scratch.#indexMetadataHistory);
      replaceMap(this.#dataStreams, scratch.#dataStreams);
      replaceMap(this.#ingestPipelines, scratch.#ingestPipelines);
      replaceMap(this.#ingestPipelineSerializedSizes, scratch.#ingestPipelineSerializedSizes);
      replaceMap(this.#geoIpDatabaseConfigurations, scratch.#geoIpDatabaseConfigurations);
      replaceMap(this.#logstashPipelines, scratch.#logstashPipelines);
      replaceMap(this.#storedScripts, scratch.#storedScripts);
      replaceMap(this.#searchApplications, scratch.#searchApplications);
      replaceMap(this.#esqlDataSources, scratch.#esqlDataSources);
      replaceMap(this.#esqlDatasets, scratch.#esqlDatasets);
      replaceMap(this.#esqlViews, scratch.#esqlViews);
      replaceMap(this.#enrichPolicies, scratch.#enrichPolicies);
      replaceMap(this.#autoscalingPolicies, scratch.#autoscalingPolicies);
      replaceMap(this.#ilmPolicies, scratch.#ilmPolicies);
      replaceMap(this.#slmPolicies, scratch.#slmPolicies);
      replaceMap(this.#dataTransforms, scratch.#dataTransforms);
      replaceMap(this.#rollupJobs, scratch.#rollupJobs);
      replaceMap(this.#connectors, scratch.#connectors);
      replaceMap(this.#connectorSyncJobs, scratch.#connectorSyncJobs);
      replaceMap(this.#inferenceEndpoints, scratch.#inferenceEndpoints);
      replaceMap(this.#mlAnomalyJobs, scratch.#mlAnomalyJobs);
      replaceMap(this.#mlDataFrameAnalytics, scratch.#mlDataFrameAnalytics);
      replaceMap(this.#mlTrainedModels, scratch.#mlTrainedModels);
      replaceMap(this.#mlDatafeeds, scratch.#mlDatafeeds);
      replaceMap(this.#mlFilters, scratch.#mlFilters);
      replaceMap(this.#mlCalendars, scratch.#mlCalendars);
      replaceMap(this.#ccrAutoFollowPatterns, scratch.#ccrAutoFollowPatterns);
      replaceMap(this.#ccrFollowers, scratch.#ccrFollowers);
      replaceMap(this.#watches, scratch.#watches);
      replaceMap(this.#synonymSets, scratch.#synonymSets);
      replaceMap(this.#loadedSynonymSetsByIndex, scratch.#loadedSynonymSetsByIndex);
      replaceMap(this.#indexTemplates, scratch.#indexTemplates);
      replaceMap(this.#legacyIndexTemplates, scratch.#legacyIndexTemplates);
      replaceMap(this.#componentTemplates, scratch.#componentTemplates);
      replaceMap(this.#snapshotRepositories, scratch.#snapshotRepositories);
      replaceMap(this.#queryRuleSets, scratch.#queryRuleSets);
      replaceMap(this.#securityUsers, scratch.#securityUsers);
      replaceMap(this.#securityUserProfiles, scratch.#securityUserProfiles);
      replaceMap(this.#securityProfileUidByUsername, scratch.#securityProfileUidByUsername);
      replaceMap(this.#securityAccessTokens, scratch.#securityAccessTokens);
      replaceMap(this.#securityAccessTokensByRefreshHash, scratch.#securityAccessTokensByRefreshHash);
      replaceMap(this.#securityRoles, scratch.#securityRoles);
      replaceMap(this.#securityRoleMappings, scratch.#securityRoleMappings);
      replaceMap(this.#securityApplicationPrivileges, scratch.#securityApplicationPrivileges);
      replaceMap(this.#securityApiKeys, scratch.#securityApiKeys);
      replaceMap(this.#securityServiceAccounts, scratch.#securityServiceAccounts);
      replaceMap(this.#securityServiceAccountTokens, scratch.#securityServiceAccountTokens);
      this.#licenseState = scratch.#licenseState;
      this.#ilmOperationMode = scratch.#ilmOperationMode;
      this.#transformUpgradeMode = scratch.#transformUpgradeMode;
      this.#inferenceRegionPolicy = scratch.#inferenceRegionPolicy;
      this.#mlUpgradeMode = scratch.#mlUpgradeMode;
      this.#watcherServiceState = scratch.#watcherServiceState;
      this.#watcherSettings = scratch.#watcherSettings;
      this.#slmOperationMode = scratch.#slmOperationMode;
      this.#slmStats = scratch.#slmStats;
      this.#clusterSettings = scratch.#clusterSettings;
      this.#securityIndexSettings = scratch.#securityIndexSettings;
      this.#shardAllocationAssignments = scratch.#shardAllocationAssignments;
      this.#allocationGeneration = scratch.#allocationGeneration;
      this.#latestInferenceEncryptionGenerationId = scratch.#latestInferenceEncryptionGenerationId;
      this.#legacyInferenceEncryptionKey = scratch.#legacyInferenceEncryptionKey;
      this.#inferenceEncryptionKeyNeedsSync = this.#latestInferenceEncryptionGenerationId !== undefined
        && this.#latestInferenceEncryptionGenerationId !== this.#inferenceEncryptionGenerationId;
      this.#pointInTimes.clear();
      this.#scrolls.clear();
      this.#asyncSearches.clear();
      this.#fieldUsageByShard.clear();
      this.#aggregationUsage.clear();
      this.#mlTrainedModelInferenceCache.clear();
      this.#geoIpDownloader.setSettings(this.#geoIpDownloaderSettings());
      this.#geoIpDownloader.setConfigurations([...this.#geoIpDatabaseConfigurations.values()]);
      this.#geoIpDownloader.setPipelines(Object.fromEntries(this.#ingestPipelines));
      await this.#flushLogCheckpointShards();
    });
  }

  #geoIpDownloaderSettings(): Record<string, unknown> {
    return {
      "ingest.geoip.downloader.enabled": this.getEffectiveClusterSetting("ingest.geoip.downloader.enabled"),
      "ingest.geoip.downloader.eager.download": this.getEffectiveClusterSetting("ingest.geoip.downloader.eager.download"),
      "ingest.geoip.downloader.poll.interval": this.getEffectiveClusterSetting("ingest.geoip.downloader.poll.interval"),
    };
  }

  get eventLogPosition(): number {
    return this.#eventLog.position;
  }

  get eventLogHash(): string {
    return this.#eventLog.hash;
  }

  get committedEventLogPosition(): number {
    return this.#eventLog.committedPosition;
  }

  get eventLogCheckpointPosition(): number {
    return this.#eventLog.checkpointPosition;
  }

  get committedEventLogHash(): string {
    return this.#eventLog.committedHash;
  }

  get allocationGeneration(): number {
    return this.#allocationGeneration;
  }

  readEventLog(sequence: number): EventLogEntry | undefined {
    return this.#eventLog.read(sequence);
  }

  eventLogHashAt(position: number): string | undefined {
    return this.#eventLog.hashAt(position);
  }

  setEventPublisher(publisher: ((entry: EventLogEntry) => Promise<void>) | undefined): void {
    this.#eventLog.setPublisher(publisher);
  }

  setIlmCcrUnfollowHandler(handler: ((indexName: string) => Promise<void>) | undefined): void {
    this.#ilmCcrUnfollowHandler = handler;
  }

  setIlmShrinkPrepareHandler(handler: ((indexName: string) => Promise<boolean>) | undefined): void {
    this.#ilmShrinkPrepareHandler = handler;
  }

  setEventProposer(proposer: ((event: StoreEvent, expectedPosition: number, expectedHash: string) => Promise<number | undefined>) | undefined): void {
    this.#eventLog.setProposer(proposer);
  }

  setEventCommitPublisher(publisher: ((position: number) => Promise<void>) | undefined): void {
    this.#eventLog.setCommitPublisher(publisher);
  }

  setEventAbortPublisher(publisher: ((position: number) => Promise<void>) | undefined): void {
    this.#eventLog.setAbortPublisher(publisher);
  }

  setWriteAdmissionCheck(check: ((event: StoreEvent) => void) | undefined): void {
    this.#eventLog.setAdmissionCheck(check);
  }

  getShardAllocationAssignments(): ShardAllocationAssignment[] {
    return clone(this.#shardAllocationAssignments);
  }

  async updateShardAllocationAssignments(
    assignments: ShardAllocationAssignment[],
    primaryTerms: ShardPrimaryTermUpdate[] = [],
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      for (const assignment of assignments) {
        const state = this.#indices.get(assignment.index);
        if (!state || !state.shards[assignment.shard]
          || !Number.isSafeInteger(assignment.copy) || assignment.copy < 0
          || assignment.primary !== (assignment.copy === 0)) {
          throw badRequest(`invalid shard allocation for [${assignment.index}][${assignment.shard}]`);
        }
        if (assignment.failedAttempts !== undefined
          && (!Number.isSafeInteger(assignment.failedAttempts) || assignment.failedAttempts < 0)
          || assignment.failedNodeIds !== undefined && (!Array.isArray(assignment.failedNodeIds)
            || assignment.failedNodeIds.some((nodeId) => typeof nodeId !== "string"))
          || assignment.failureDetails !== undefined && typeof assignment.failureDetails !== "string"
          || assignment.lastAllocationStatus !== undefined && !["no_attempt", "deciders_no"].includes(assignment.lastAllocationStatus)
          || assignment.lastAllocatedNodeId !== undefined && typeof assignment.lastAllocatedNodeId !== "string") {
          throw badRequest(`invalid allocation failure details for [${assignment.index}][${assignment.shard}]`);
        }
      }
      for (const update of primaryTerms) {
        if (!this.#indices.get(update.index)?.shards[update.shard]
          || !Number.isSafeInteger(update.primaryTerm) || update.primaryTerm < 1) {
          throw badRequest(`invalid primary term for [${update.index}][${update.shard}]`);
        }
      }
      const event: StoreEvent = {
        type: "update-shard-allocations",
        assignments: clone(assignments),
        ...(primaryTerms.length ? { primaryTerms: clone(primaryTerms) } : {}),
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async beginShardRecovery(
    index: string,
    shardId: number,
    sourceNodeId: string,
    targetNodeId: string,
    allowUnassignedSource = false,
  ): Promise<ShardRecoveryDescriptor> {
    return this.#mutex.runExclusive(async () => {
      this.#pruneShardRecoverySessions();
      const state = this.#indices.get(index);
      const shard = state?.shards[shardId];
      if (!state || !shard) throw notFound("index_not_found_exception", `shard [${index}][${shardId}] not found`);
      if (!allowUnassignedSource && !this.#localShardCopies?.has(shardCopyKey(state.metadata, shardId))) {
        throw conflict("shard_not_found_exception", `node does not hold an allocated copy of shard [${index}][${shardId}]`);
      }
      const localView = allowUnassignedSource
        ? undefined
        : await this.#shardDataStore.readDocuments(state.metadata, shardId);
      if (localView && localView.nextSequenceNumber !== shard.nextSeqNo) {
        throw conflict("shard_recovery_exception", `source shard copy [${index}][${shardId}] is at sequence number [${localView.nextSequenceNumber}] while the engine is at [${shard.nextSeqNo}]`);
      }
      const documents = [...(localView?.documents ?? shard.documents).values()]
        .map((document) => clone(document))
        .sort((left, right) => left.id.localeCompare(right.id));
      const snapshotBytes = Buffer.from(JSON.stringify(documents), "utf8");
      const eventLogPosition = this.#eventLog.committedPosition;
      const eventLogHash = this.#eventLog.hashAt(eventLogPosition);
      if (eventLogHash === undefined) throw new Error("committed event log position is unavailable for shard recovery");
      const descriptor: ShardRecoveryDescriptor = {
        recoveryId: randomUUID(),
        index,
        indexUuid: state.metadata.uuid ?? state.metadata.name,
        shardId,
        nextSequenceNumber: shard.nextSeqNo,
        primaryTerm: shard.primaryTerm,
        eventLogPosition,
        eventLogHash,
        documentCount: documents.length,
        totalBytes: snapshotBytes.byteLength,
        sourceNodeId,
        targetNodeId,
        type: allowUnassignedSource ? "LOCAL_SHARDS" : "PEER",
      };
      this.#outgoingShardRecoveries.set(descriptor.recoveryId, {
        descriptor,
        value: snapshotBytes,
        expiresAt: Date.now() + 10 * 60_000,
      });
      return clone(descriptor);
    });
  }

  getShardRecoveryPage(recoveryId: string, offset: number, maxBytes = 2 * 1024 * 1024): ShardRecoveryPage {
    this.#pruneShardRecoverySessions();
    const session = this.#outgoingShardRecoveries.get(recoveryId);
    if (!session) throw notFound("resource_not_found_exception", `shard recovery session [${recoveryId}] not found`);
    const snapshotBytes = session.value;
    if (!Number.isSafeInteger(offset) || offset < 0 || offset > snapshotBytes.byteLength) {
      throw badRequest("shard recovery page offset is invalid");
    }
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 1 || maxBytes > 3 * 1024 * 1024) {
      throw badRequest("shard recovery page size must be between 1 and 3145728 bytes");
    }
    const nextOffset = Math.min(snapshotBytes.byteLength, offset + maxBytes);
    const chunk = snapshotBytes.subarray(offset, nextOffset);
    return {
      offset,
      nextOffset,
      done: nextOffset === snapshotBytes.byteLength,
      byteLength: chunk.byteLength,
      chunkBase64: chunk.toString("base64"),
    };
  }

  async beginShardRecoveryTarget(descriptor: ShardRecoveryDescriptor): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      this.#pruneShardRecoverySessions();
      if (!descriptor || typeof descriptor !== "object"
        || typeof descriptor.recoveryId !== "string" || !descriptor.recoveryId
        || typeof descriptor.index !== "string" || !descriptor.index
        || typeof descriptor.indexUuid !== "string" || !descriptor.indexUuid
        || !Number.isSafeInteger(descriptor.shardId) || descriptor.shardId < 0
        || !Number.isSafeInteger(descriptor.nextSequenceNumber) || descriptor.nextSequenceNumber < 0
        || !Number.isSafeInteger(descriptor.primaryTerm) || descriptor.primaryTerm < 1
        || !Number.isSafeInteger(descriptor.eventLogPosition) || descriptor.eventLogPosition < 0
        || !/^[a-f0-9]{64}$/.test(descriptor.eventLogHash)
        || !Number.isSafeInteger(descriptor.documentCount) || descriptor.documentCount < 0
        || !Number.isSafeInteger(descriptor.totalBytes) || descriptor.totalBytes < 0
        || typeof descriptor.sourceNodeId !== "string" || !descriptor.sourceNodeId
        || typeof descriptor.targetNodeId !== "string" || !descriptor.targetNodeId
        || (descriptor.type !== "PEER" && descriptor.type !== "LOCAL_SHARDS")) {
        throw badRequest("shard recovery descriptor is invalid");
      }
      const metadata = this.#indices.get(descriptor.index)?.metadata;
      if (!metadata || (metadata.uuid ?? metadata.name) !== descriptor.indexUuid
        || !this.#indices.get(descriptor.index)?.shards[descriptor.shardId]) {
        throw conflict("shard_recovery_exception", `shard [${descriptor.index}][${descriptor.shardId}] changed before recovery started`);
      }
      if (descriptor.targetNodeId === descriptor.sourceNodeId) {
        throw badRequest("shard recovery source and target nodes must differ");
      }
      this.#incomingShardRecoveries.set(descriptor.recoveryId, {
        descriptor: clone(descriptor),
        value: { chunks: [], receivedBytes: 0 },
        expiresAt: Date.now() + 10 * 60_000,
      });
    });
  }

  async appendShardRecoveryPage(recoveryId: string, offset: number, chunkBase64: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      this.#pruneShardRecoverySessions();
      const session = this.#incomingShardRecoveries.get(recoveryId);
      if (!session) throw notFound("resource_not_found_exception", `shard recovery session [${recoveryId}] not found`);
      if (!Number.isSafeInteger(offset) || offset !== session.value.receivedBytes
        || typeof chunkBase64 !== "string" || chunkBase64.length === 0) {
        throw badRequest("shard recovery chunk is out of sequence or empty");
      }
      const metadata = this.#indices.get(session.descriptor.index)?.metadata;
      if (!metadata || (metadata.uuid ?? metadata.name) !== session.descriptor.indexUuid) {
        throw conflict("shard_recovery_exception", `index [${session.descriptor.index}] changed during recovery`);
      }
      const chunk = Buffer.from(chunkBase64, "base64");
      if (chunk.byteLength === 0 || chunk.toString("base64") !== chunkBase64
        || session.value.receivedBytes + chunk.byteLength > session.descriptor.totalBytes) {
        throw badRequest("shard recovery chunk contains invalid or excess bytes");
      }
      session.value.chunks.push(chunk);
      session.value.receivedBytes += chunk.byteLength;
      session.expiresAt = Date.now() + 10 * 60_000;
    });
  }

  async completeShardRecovery(recoveryId: string): Promise<{ recoveredDocuments: number; recoveredBytes: number; translogOperations: number }> {
    return this.#mutex.runExclusive(async () => {
      this.#pruneShardRecoverySessions();
      const session = this.#incomingShardRecoveries.get(recoveryId);
      if (!session) throw notFound("resource_not_found_exception", `shard recovery session [${recoveryId}] not found`);
      const { descriptor } = session;
      if (session.value.receivedBytes !== descriptor.totalBytes) {
        throw conflict("shard_recovery_exception", `shard recovery received [${session.value.receivedBytes}] of [${descriptor.totalBytes}] bytes`);
      }
      let snapshotDocuments: unknown;
      try {
        snapshotDocuments = JSON.parse(Buffer.concat(session.value.chunks, session.value.receivedBytes).toString("utf8")) as unknown;
      } catch {
        throw badRequest("shard recovery snapshot does not contain valid JSON");
      }
      if (!Array.isArray(snapshotDocuments) || snapshotDocuments.length !== descriptor.documentCount
        || !snapshotDocuments.every((document) => isRecoveryStoredDocument(document, descriptor.shardId)
          && document.seqNo < descriptor.nextSequenceNumber)) {
        throw badRequest(`shard recovery snapshot contains invalid documents for [${descriptor.index}][${descriptor.shardId}]`);
      }
      const validatedDocuments = snapshotDocuments as StoredDocument[];
      for (let position = 1; position < validatedDocuments.length; position += 1) {
        if (validatedDocuments[position - 1]!.id.localeCompare(validatedDocuments[position]!.id) >= 0) {
          throw badRequest("shard recovery snapshot documents must be uniquely sorted by ID");
        }
      }
      const state = this.#indices.get(descriptor.index);
      const shard = state?.shards[descriptor.shardId];
      if (!state || !shard || (state.metadata.uuid ?? state.metadata.name) !== descriptor.indexUuid) {
        throw conflict("shard_recovery_exception", `shard [${descriptor.index}][${descriptor.shardId}] changed during recovery`);
      }
      if (this.#eventLog.committedPosition < descriptor.eventLogPosition
        || this.#eventLog.hashAt(descriptor.eventLogPosition) !== descriptor.eventLogHash) {
        throw conflict("shard_recovery_exception", "target event log has not reached the source recovery snapshot");
      }
      const documents = new Map(validatedDocuments.map((document) => [document.id, clone(document)]));
      let nextSequenceNumber = descriptor.nextSequenceNumber;
      let primaryTerm = descriptor.primaryTerm;
      let translogOperations = 0;
      for (let sequence = descriptor.eventLogPosition; sequence < this.#eventLog.committedPosition; sequence += 1) {
        const entry = this.#eventLog.read(sequence);
        if (!entry) throw new Error(`committed event log is missing sequence [${sequence}] during shard recovery`);
        const event = entry.event;
        if (event.type === "update-shard-allocations") {
          for (const update of event.primaryTerms ?? []) {
            if (update.index === descriptor.index && update.shard === descriptor.shardId) {
              primaryTerm = Math.max(primaryTerm, update.primaryTerm);
            }
          }
          continue;
        }
        let eventShardId: number | undefined;
        if (event.type === "put-document" && event.index === descriptor.index) {
          eventShardId = event.document.shardId ?? shardForDocument(state.metadata, event.document.id, event.document.routing);
        } else if (event.type === "delete-document" && event.index === descriptor.index) {
          eventShardId = event.shardId ?? shardForDocument(state.metadata, event.id);
        } else if (event.type === "advance-shard-sequence" && event.index === descriptor.index) {
          eventShardId = event.shardId;
        }
        if (eventShardId !== descriptor.shardId) continue;
        if (event.type === "put-document") {
          if (event.document.seqNo >= nextSequenceNumber) {
            if (event.document.seqNo !== nextSequenceNumber) throw new Error(`shard recovery skipped sequence number [${nextSequenceNumber}]`);
            const document = { ...clone(event.document), shardId: descriptor.shardId };
            documents.set(document.id, document);
            nextSequenceNumber = document.seqNo + 1;
            primaryTerm = Math.max(primaryTerm, document.primaryTerm);
            translogOperations += 1;
          }
        } else if (event.type === "delete-document") {
          if (event.seqNo >= nextSequenceNumber) {
            if (event.seqNo !== nextSequenceNumber) throw new Error(`shard recovery skipped sequence number [${nextSequenceNumber}]`);
            documents.delete(event.id);
            nextSequenceNumber = event.seqNo + 1;
            primaryTerm = Math.max(primaryTerm, event.primaryTerm ?? primaryTerm);
            translogOperations += 1;
          }
        } else if (event.type === "advance-shard-sequence") {
          if (event.seqNo >= nextSequenceNumber) {
            if (event.seqNo !== nextSequenceNumber) throw new Error(`shard recovery skipped sequence number [${nextSequenceNumber}]`);
            nextSequenceNumber = event.seqNo + 1;
            primaryTerm = Math.max(primaryTerm, event.primaryTerm);
            translogOperations += 1;
          }
        }
      }
      if (nextSequenceNumber !== shard.nextSeqNo || primaryTerm !== shard.primaryTerm) {
        throw conflict("shard_recovery_exception", `shard [${descriptor.index}][${descriptor.shardId}] changed while recovery was in progress`);
      }
      const recoveredDocuments = [...documents.values()].sort((left, right) => left.id.localeCompare(right.id));
      const recoveredIndex = createInvertedIndex();
      for (const document of recoveredDocuments) {
        indexDocument(recoveredIndex, document.id, document.source, state.metadata.mappings, state.metadata.settings, document.seqNo);
      }
      const vectorSnapshot = prepareVectorShardSnapshot(recoveredIndex, recoveredDocuments, state.metadata.mappings,
        () => this.#queueVectorSegmentMerge(state.metadata.name, shard.id));
      const recoveredLuceneSegments = createLuceneSegmentsFromDocuments(
        shard.nextLuceneSegmentGeneration,
        recoveredDocuments,
        true,
      );
      await this.#shardDataStore.flushShard(
        state.metadata,
        descriptor.shardId,
        nextSequenceNumber,
        primaryTerm,
        recoveredDocuments,
        true,
        true,
        vectorSnapshot.diskBbqVectors,
        vectorSnapshot.vectorSegments,
        recoveredLuceneSegments.segments,
        recoveredLuceneSegments.nextGeneration,
      );
      shard.documents.clear();
      shard.invertedIndex = recoveredIndex;
      for (const document of recoveredDocuments) {
        shard.documents.set(document.id, clone(document));
      }
      shard.luceneSegments = recoveredLuceneSegments.segments;
      shard.nextLuceneSegmentGeneration = recoveredLuceneSegments.nextGeneration;
      shard.activeLuceneSegmentGeneration = undefined;
      shard.nextSeqNo = nextSequenceNumber;
      shard.primaryTerm = primaryTerm;
      const localShardCopies = this.#localShardCopies ?? new Set<string>();
      const key = shardCopyKey(state.metadata, descriptor.shardId);
      localShardCopies.add(key);
      this.#localShardCopies = localShardCopies;
      this.#reservedLocalShardCopies.set(key, Date.now() + 60_000);
      this.#incomingShardRecoveries.delete(recoveryId);
      return {
        recoveredDocuments: recoveredDocuments.length,
        recoveredBytes: Buffer.byteLength(JSON.stringify(recoveredDocuments), "utf8"),
        translogOperations,
      };
    });
  }

  abortShardRecovery(recoveryId: string): void {
    this.#outgoingShardRecoveries.delete(recoveryId);
    this.#incomingShardRecoveries.delete(recoveryId);
  }

  #pruneShardRecoverySessions(): void {
    const now = Date.now();
    for (const [id, session] of this.#outgoingShardRecoveries) {
      if (session.expiresAt <= now) this.#outgoingShardRecoveries.delete(id);
    }
    for (const [id, session] of this.#incomingShardRecoveries) {
      if (session.expiresAt <= now) this.#incomingShardRecoveries.delete(id);
    }
  }

  getShardPrimaryTerm(index: string, shardId: number): number {
    const shard = this.#indices.get(index)?.shards[shardId];
    if (!shard) throw notFound("resource_not_found_exception", `shard [${index}][${shardId}] not found`);
    return shard.primaryTerm;
  }

  async emptyPrimaryShard(index: string, shardId: number): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(index);
      const shard = state?.shards[shardId];
      if (!state || !shard) throw notFound("resource_not_found_exception", `shard [${index}][${shardId}] not found`);
      for (const document of [...shard.documents.values()]) {
        const event: StoreEvent = {
          type: "delete-document",
          index,
          id: document.id,
          seqNo: shard.nextSeqNo,
          shardId,
        };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
        await this.#persistShardEvent(event);
      }
    });
  }

  async reconcileLocalShardCopies(copies: Iterable<LocalShardCopy>): Promise<void> {
    const desired = new Set<string>();
    for (const copy of copies) {
      const state = this.#indices.get(copy.index);
      if (!state || !Number.isSafeInteger(copy.shardId) || !state.shards[copy.shardId]) continue;
      desired.add(shardCopyKey(state.metadata, copy.shardId));
    }
    await this.#mutex.runExclusive(async () => {
      const assigned = new Set(desired);
      const now = Date.now();
      for (const [key, expiresAt] of this.#reservedLocalShardCopies) {
        if (expiresAt <= now || assigned.has(key)) this.#reservedLocalShardCopies.delete(key);
        else desired.add(key);
      }
      const current = this.#localShardCopies ?? new Set<string>();
      const initialReconciliation = this.#localShardCopies === undefined;
      for (const state of this.#indices.values()) {
        for (const shard of state.shards) {
          const key = shardCopyKey(state.metadata, shard.id);
          if (desired.has(key)) {
            if (!current.has(key)) {
              const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), state.metadata.mappings,
                () => this.#queueVectorSegmentMerge(state.metadata.name, shard.id));
              const flushed = await this.#shardDataStore.flushShard(
                state.metadata,
                shard.id,
                shard.nextSeqNo,
                shard.primaryTerm,
                [...shard.documents.values()],
                true,
                true,
                vectorSnapshot.diskBbqVectors,
                vectorSnapshot.vectorSegments,
                luceneSegmentsForSnapshot(shard),
                shard.nextLuceneSegmentGeneration,
              );
              if (flushed) markLuceneSegmentsCommitted(shard);
            }
          } else if (initialReconciliation || current.has(key)) {
            await this.#shardDataStore.deleteShard(state.metadata, shard.id);
          }
        }
      }
      this.#localShardCopies = desired;
    });
  }

  async initializeLocalShardCopy(index: string, shardId: number): Promise<{ documentCount: number; totalBytes: number }> {
    return this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(index);
      const shard = state?.shards[shardId];
      if (!state || !shard) throw notFound("index_not_found_exception", `shard [${index}][${shardId}] not found`);
      const documents = [...shard.documents.values()].map((document) => clone(document));
      const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), state.metadata.mappings,
        () => this.#queueVectorSegmentMerge(state.metadata.name, shardId));
      const flushed = await this.#shardDataStore.flushShard(
        state.metadata,
        shardId,
        shard.nextSeqNo,
        shard.primaryTerm,
        documents,
        true,
        true,
        vectorSnapshot.diskBbqVectors,
        vectorSnapshot.vectorSegments,
        luceneSegmentsForSnapshot(shard),
        shard.nextLuceneSegmentGeneration,
      );
      if (flushed) markLuceneSegmentsCommitted(shard);
      const localShardCopies = this.#localShardCopies ?? new Set<string>();
      const key = shardCopyKey(state.metadata, shardId);
      localShardCopies.add(key);
      this.#localShardCopies = localShardCopies;
      this.#reservedLocalShardCopies.set(key, Date.now() + 60_000);
      return { documentCount: documents.length, totalBytes: Buffer.byteLength(JSON.stringify(documents), "utf8") };
    });
  }

  getClusterSettings(): ClusterSettings {
    return clone(this.#clusterSettings);
  }

  getSnapshotRepository(name: string): SnapshotRepositoryDefinition {
    const repository = this.#snapshotRepositories.get(name);
    if (!repository) throw notFound("repository_missing_exception", `snapshot repository [${name}] is missing`);
    return clone(repository);
  }

  getSnapshotRepositories(patterns?: string): Record<string, SnapshotRepositoryDefinition> {
    const requested = patterns?.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const repositories = [...this.#snapshotRepositories.entries()].filter(([name]) =>
      !requested?.length || requested.some((pattern) => pattern === "_all" || wildcardMatch(pattern, name)));
    if (requested?.length && repositories.length === 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
      throw notFound("repository_missing_exception", `snapshot repository [${requested.join(",")}] is missing`);
    }
    return Object.fromEntries(repositories.map(([name, repository]) => [name, clone(repository)]));
  }

  async putSnapshotRepository(name: string, definition: Omit<SnapshotRepositoryDefinition, "uuid">): Promise<SnapshotRepositoryDefinition> {
    if (!name || !/^[A-Za-z0-9_-]+$/.test(name)) throw badRequest(`invalid snapshot repository name [${name}]`);
    return this.#mutex.runExclusive(async () => {
      const repository = {
        type: definition.type,
        uuid: this.#snapshotRepositories.get(name)?.uuid ?? randomUUID(),
        settings: clone(definition.settings),
      } satisfies SnapshotRepositoryDefinition;
      const event: StoreEvent = { type: "put-snapshot-repository", name, repository };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(repository);
    });
  }

  async deleteSnapshotRepositories(patterns: string): Promise<string[]> {
    return this.#mutex.runExclusive(async () => {
      const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
      const names = [...this.#snapshotRepositories.keys()].filter((name) => requested.some((pattern) =>
        pattern === "_all" || wildcardMatch(pattern, name)));
      if (names.length === 0 && requested.length > 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
        throw notFound("repository_missing_exception", `snapshot repository [${requested.join(",")}] is missing`);
      }
      for (const name of names) {
        const event: StoreEvent = { type: "delete-snapshot-repository", name };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return names;
    });
  }

  async resetSnapshotFeatureStates(): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "reset-feature-states" };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  captureSnapshotContents(
    patterns?: string,
    includeGlobalState = true,
    requestedFeatureStates?: string[],
  ): SnapshotContents {
    const metadata = this.listIndices(patterns);
    const selected = new Set(metadata.map((index) => index.name));
    const indices = metadata.map((index) => {
      const state = this.#indices.get(index.name);
      if (!state) throw new Error(`snapshot references missing index [${index.name}]`);
      return { metadata: clone(state.metadata), documents: documentsForIndex(state).map((document) => clone(document)) };
    });
    const dataStreams = [...this.#dataStreams.values()]
      .filter((stream) => stream.indices.length > 0 && stream.indices.every((index) => selected.has(index)))
      .map((stream) => clone(stream));
    const contents: SnapshotContents = { schemaVersion: 1, indices, dataStreams };
    const featureStateNames = normalizeSnapshotFeatureStates(requestedFeatureStates, includeGlobalState);
    if (featureStateNames.length > 0) {
      const featureStates: NonNullable<SnapshotContents["featureStates"]> = {};
      for (const name of featureStateNames) {
        switch (name) {
          case "async_search":
            featureStates.async_search = {
              searches: Object.fromEntries([...this.#asyncSearches]
                .filter(([, context]) => context.state !== "running")
                .map(([id, context]) => [id, {
                  id: context.id,
                  ...(context.owner === undefined ? {} : { owner: context.owner }),
                  patterns: context.patterns,
                  request: clone(context.request),
                  startTime: context.startTime,
                  expiresAt: context.expiresAt,
                  state: context.state,
                  ...(context.response === undefined ? {} : { response: clone(context.response) }),
                  ...(context.error === undefined ? {} : { error: clone(context.error) }),
                  ...(context.completionStatus === undefined ? {} : { completionStatus: context.completionStatus }),
                  ...(context.completionTime === undefined ? {} : { completionTime: context.completionTime }),
                }])) ,
            };
            break;
          case "security":
            featureStates.security = {
              users: Object.fromEntries([...this.#securityUsers].map(([name, value]) => [name, clone(value)])),
              userProfiles: Object.fromEntries([...this.#securityUserProfiles].map(([uid, value]) => [uid, clone(value)])),
              accessTokens: Object.fromEntries([...this.#securityAccessTokens].map(([hash, value]) => [hash, clone(value)])),
              roles: Object.fromEntries([...this.#securityRoles].map(([name, value]) => [name, clone(value)])),
              roleMappings: Object.fromEntries([...this.#securityRoleMappings].map(([name, value]) => [name, clone(value)])),
              applicationPrivileges: Object.fromEntries([...this.#securityApplicationPrivileges]
                .map(([application, privileges]) => [application, Object.fromEntries([...privileges].map(([name, value]) => [name, clone(value)]))])),
              apiKeys: Object.fromEntries([...this.#securityApiKeys].map(([id, value]) => [id, clone(value)])),
              serviceAccounts: Object.fromEntries([...this.#securityServiceAccounts].map(([id, value]) => [id, clone(value)])),
              serviceAccountTokens: Object.fromEntries([...this.#securityServiceAccountTokens].map(([id, value]) => [id, clone(value)])),
              indexSettings: clone(this.#securityIndexSettings),
            };
            break;
          case "query_rules":
            featureStates.query_rules = {
              rulesets: Object.fromEntries([...this.#queryRuleSets].map(([id, rules]) => [id, clone(rules)])),
            };
            break;
          case "rollup":
            featureStates.rollup = {
              rollupJobs: Object.fromEntries([...this.#rollupJobs].map(([id, job]) => [id, clone(job)])),
            };
            break;
          case "transform":
            featureStates.transform = {
              dataTransforms: Object.fromEntries([...this.#dataTransforms].map(([id, value]) => [id, clone(value)])),
              transformUpgradeMode: this.#transformUpgradeMode,
            };
            break;
          case "watcher":
            featureStates.watcher = {
              watches: Object.fromEntries([...this.#watches].map(([id, value]) => [id, clone(value)])),
              watcherServiceState: this.#watcherServiceState,
              watcherSettings: clone(this.#watcherSettings),
            };
            break;
        }
      }
      contents.featureStates = featureStates;
    }
    if (includeGlobalState) {
      contents.globalState = {
        clusterSettings: clone(this.#clusterSettings),
        indexTemplates: Object.fromEntries([...this.#indexTemplates].map(([name, value]) => [name, clone(value)])),
        legacyIndexTemplates: Object.fromEntries([...this.#legacyIndexTemplates].map(([name, value]) => [name, clone(value)])),
        componentTemplates: Object.fromEntries([...this.#componentTemplates].map(([name, value]) => [name, clone(value)])),
        ingestPipelines: Object.fromEntries([...this.#ingestPipelines].map(([name, value]) => [name, clone(value)])),
        ingestPipelineSerializedSizes: Object.fromEntries(this.#ingestPipelineSerializedSizes),
        logstashPipelines: Object.fromEntries([...this.#logstashPipelines].map(([name, value]) => [name, clone(value)])),
        licenseState: clone(this.#licenseState),
        storedScripts: Object.fromEntries([...this.#storedScripts].map(([name, value]) => [name, clone(value)])),
        searchApplications: Object.fromEntries([...this.#searchApplications].map(([name, value]) => [name, clone(value)])),
        synonymSets: Object.fromEntries([...this.#synonymSets].map(([name, value]) => [name, clone(value)])),
        esqlDataSources: Object.fromEntries([...this.#esqlDataSources].map(([name, value]) => [name, clone(value)])),
        esqlDatasets: Object.fromEntries([...this.#esqlDatasets].map(([name, value]) => [name, clone(value)])),
        esqlViews: Object.fromEntries([...this.#esqlViews].map(([name, value]) => [name, clone(value)])),
        enrichPolicies: Object.fromEntries([...this.#enrichPolicies].map(([name, value]) => [name, clone(value)])),
        ilmPolicies: Object.fromEntries([...this.#ilmPolicies].map(([name, value]) => [name, clone(value)])),
        ilmOperationMode: this.#ilmOperationMode,
        mlUpgradeMode: this.#mlUpgradeMode,
        slmPolicies: Object.fromEntries([...this.#slmPolicies].map(([name, value]) => [name, clone(value)])),
        slmOperationMode: this.#slmOperationMode,
        slmStats: clone(this.#slmStats),
        rollupJobs: Object.fromEntries([...this.#rollupJobs].map(([id, job]) => [id, clone(job)])),
        connectors: Object.fromEntries([...this.#connectors].map(([id, connector]) => [id, clone(connector)])),
        connectorSyncJobs: Object.fromEntries([...this.#connectorSyncJobs].map(([id, job]) => [id, clone(job)])),
        inferenceEndpoints: Object.fromEntries([...this.#inferenceEndpoints].map(([id, endpoint]) => [id, clone(endpoint)])),
        ...(this.#inferenceRegionPolicy === undefined ? {} : { inferenceRegionPolicy: clone(this.#inferenceRegionPolicy) }),
        mlTrainedModels: Object.fromEntries([...this.#mlTrainedModels].map(([id, model]) => [id, clone(model)])),
        mlAnomalyJobs: Object.fromEntries([...this.#mlAnomalyJobs].map(([id, job]) => [id, clone(job)])),
        mlDataFrameAnalytics: Object.fromEntries([...this.#mlDataFrameAnalytics].map(([id, job]) => [id, clone(job)])),
        mlDatafeeds: Object.fromEntries([...this.#mlDatafeeds].map(([id, datafeed]) => [id, clone(datafeed)])),
        mlFilters: Object.fromEntries([...this.#mlFilters].map(([id, filter]) => [id, clone(filter)])),
        mlCalendars: Object.fromEntries([...this.#mlCalendars].map(([id, calendar]) => [id, clone(calendar)])),
        ccrAutoFollowPatterns: Object.fromEntries([...this.#ccrAutoFollowPatterns].map(([name, pattern]) => [name, clone(pattern)])),
        ccrFollowers: Object.fromEntries([...this.#ccrFollowers].map(([name, follower]) => [name, clone(follower)])),
      };
    }
    return contents;
  }

  async restoreSnapshotContents(contents: SnapshotContents, options: RestoreSnapshotOptions = {}): Promise<{
    indices: string[];
    dataStreams: string[];
    featureStates: SnapshotFeatureStateName[];
  }> {
    if (contents.schemaVersion !== 1 || !Array.isArray(contents.indices) || !Array.isArray(contents.dataStreams)) {
      throw badRequest("snapshot repository contains unsupported snapshot contents");
    }
    const legacyFields: Record<SnapshotFeatureStateName, string[]> = {
      async_search: [],
      query_rules: [],
      rollup: ["rollupJobs"],
      security: [],
      transform: ["dataTransforms", "transformUpgradeMode"],
      watcher: ["watches", "watcherServiceState", "watcherSettings"],
    };
    const legacyState = contents.globalState;
    const hasLegacyState = (name: SnapshotFeatureStateName): boolean => legacyState !== undefined
      && legacyFields[name].some((field) => Object.hasOwn(legacyState, field));
    const availableFeatureStates = SNAPSHOT_FEATURE_STATE_NAMES.filter((name) =>
      objectRecord(contents.featureStates)?.[name] !== undefined || hasLegacyState(name));
    const featureStateNames = normalizeSnapshotFeatureStates(
      options.featureStates,
      options.includeGlobalState === true,
      availableFeatureStates,
    );
    const featureStateData = new Map<SnapshotFeatureStateName, Record<string, unknown>>();
    for (const name of featureStateNames) {
      const data = objectRecord(objectRecord(contents.featureStates)?.[name]);
      if (data) {
        featureStateData.set(name, data);
        continue;
      }
      if (!legacyState || !hasLegacyState(name)) {
        throw badRequest(`snapshot does not contain feature state [${name}]`);
      }
      featureStateData.set(name, Object.fromEntries(legacyFields[name]
        .filter((field) => Object.hasOwn(legacyState, field))
        .map((field) => [field, clone((legacyState as unknown as Record<string, unknown>)[field])])))
    }
    let rename: RegExp | undefined;
    if (options.renamePattern !== undefined) {
      try {
        rename = new RegExp(options.renamePattern);
      } catch {
        throw badRequest(`invalid snapshot rename pattern [${options.renamePattern}]`);
      }
    }
    const rewriteName = (name: string): string => rename
      ? name.replace(rename, options.renameReplacement ?? "")
      : name;
    const patterns = options.indices?.length ? options.indices : ["*"];
    const selected = contents.indices.filter(({ metadata }) => patterns.some((pattern) =>
      pattern === "_all" || wildcardMatch(pattern, metadata.name)
        || Object.keys(metadata.aliases).some((alias) => wildcardMatch(pattern, alias))));
    if (selected.length === 0 && !options.ignoreUnavailable && options.indices?.length) {
      throw notFound("snapshot_restore_exception", `snapshot does not contain requested indices [${options.indices.join(",")}]`);
    }
    if (selected.length === 0) throw badRequest("snapshot does not contain any indices to restore");

    const restoredNames = new Map<string, string>();
    for (const saved of selected) {
      const name = rewriteName(saved.metadata.name);
      if (!name) throw badRequest(`snapshot rename produced an empty index name for [${saved.metadata.name}]`);
      const aliases = options.includeAliases === false ? {} : clone(saved.metadata.aliases);
      const settings = { ...clone(saved.metadata.settings), ...clone(options.indexSettings ?? {}) };
      for (const setting of options.ignoreIndexSettings ?? []) {
        if (setting === "index.number_of_shards") throw badRequest("snapshot restore cannot ignore [index.number_of_shards]");
        const path = setting.split(".").filter(Boolean);
        let current: Record<string, unknown> = settings;
        for (const segment of path.slice(0, -1)) {
          const next = current[segment];
          if (next === null || typeof next !== "object" || Array.isArray(next)) break;
          current = next as Record<string, unknown>;
        }
        if (path.length > 0) delete current[path.at(-1)!];
      }
      try {
        const existing = this.getIndex(name);
        if (existing.state !== "closed") {
          throw conflict("snapshot_restore_exception", `index [${name}] must be closed before it can be restored in place`);
        }
        await this.deleteIndex(name);
      } catch (error) {
        if (!(error instanceof ApiError) || error.type !== "index_not_found_exception") throw error;
      }
      await this.createIndex(name, { settings, mappings: saved.metadata.mappings, aliases });
      restoredNames.set(saved.metadata.name, name);
      for (const document of saved.documents) {
        await this.indexDocument(name, document.id, document.source, {
          ...(document.routing ? { routing: document.routing } : {}),
          ...(document.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: document.sourceNumberTokens }),
        });
      }
      if (saved.metadata.state === "closed") await this.closeIndex(name);
    }

    const restoredDataStreams: string[] = [];
    for (const stream of contents.dataStreams) {
      if (!stream.indices.every((index) => restoredNames.has(index))) continue;
      const dataStream: DataStreamMetadata = {
        ...clone(stream),
        name: rewriteName(stream.name),
        indices: stream.indices.map((index) => restoredNames.get(index)!),
      };
      const event: StoreEvent = { type: "put-data-stream", dataStream };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      restoredDataStreams.push(dataStream.name);
    }

    if (options.includeGlobalState && contents.globalState) {
      const globalState = clone(contents.globalState);
      for (const field of Object.values(legacyFields).flat()) delete globalState[field as keyof SnapshotGlobalState];
      const event: StoreEvent = { type: "restore-global-state", state: globalState };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    }
    for (const name of featureStateNames) {
      const event: StoreEvent = { type: "restore-feature-state", name, state: featureStateData.get(name)! };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    }
    return { indices: [...restoredNames.values()], dataStreams: restoredDataStreams, featureStates: featureStateNames };
  }

  getEffectiveClusterSetting(name: string): unknown {
    const explicit = this.#clusterSettings.transient[name] ?? this.#clusterSettings.persistent[name];
    if (explicit !== undefined) return explicit;
    if (name === CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING) {
      return this.getEffectiveClusterSetting(CLUSTER_CONCURRENT_REBALANCE_SETTING);
    }
    if (name === NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING || name === NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING) {
      return this.getEffectiveClusterSetting(NODE_CONCURRENT_RECOVERIES_SETTING);
    }
    return CLUSTER_SETTING_DEFAULTS[name];
  }

  getIngestPipelineMaxPipelineSizeBytes(): number {
    return parseIngestPipelineByteSize(this.getEffectiveClusterSetting(INGEST_PIPELINE_MAX_SIZE_SETTING))
      ?? DEFAULT_INGEST_PIPELINE_MAX_SIZE;
  }

  getDefaultClusterSettings(): Record<string, unknown> {
    return {
      ...clone(CLUSTER_SETTING_DEFAULTS),
      [CLUSTER_CONCURRENT_FROZEN_REBALANCE_SETTING]: this.getEffectiveClusterSetting(CLUSTER_CONCURRENT_REBALANCE_SETTING),
      [NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING]: this.getEffectiveClusterSetting(NODE_CONCURRENT_RECOVERIES_SETTING),
      [NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING]: this.getEffectiveClusterSetting(NODE_CONCURRENT_RECOVERIES_SETTING),
    };
  }

  async updateClusterSettings(update: { persistent?: Record<string, unknown>; transient?: Record<string, unknown> }): Promise<ClusterSettings> {
    await this.#mutex.runExclusive(async () => {
      const settings = clone(this.#clusterSettings);
      for (const scope of ["persistent", "transient"] as const) {
        const changes = update[scope];
        if (!changes) continue;
        const flattened = flattenSettings(changes);
        const normalized: Record<string, unknown> = {};
        for (const [name, value] of Object.entries(flattened)) {
          normalized[name] = value === null ? null : normalizeClusterSettingValue(name, value);
        }
        settings[scope] = mergeClusterSettingsScope(settings[scope], normalized);
      }
      const effectiveSetting = (name: string): unknown =>
        settings.transient[name] ?? settings.persistent[name] ?? CLUSTER_SETTING_DEFAULTS[name];
      const defaultRetention = retentionMilliseconds(effectiveSetting("data_streams.lifecycle.retention.default"));
      const maxRetention = retentionMilliseconds(effectiveSetting("data_streams.lifecycle.retention.max"));
      if (defaultRetention !== undefined && maxRetention !== undefined && defaultRetention > maxRetention) {
        throw badRequest("[data_streams.lifecycle.retention.default] must be less than or equal to [data_streams.lifecycle.retention.max]");
      }
      validateDiskWatermarkSettings({ ...settings.persistent, ...settings.transient });
      allocationBalanceWeights({ ...settings.persistent, ...settings.transient });
      validateRemoteClusterSettings(settings);
      const event: StoreEvent = { type: "update-cluster-settings", settings };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return this.getClusterSettings();
  }

  async prepareReplicatedEvent(entry: EventLogEntry): Promise<void> {
    const activeAppend = this.#eventLog.activeAppend;
    if (activeAppend) {
      await this.#eventLog.appendReplicated(entry);
      return;
    }
    await this.#mutex.runExclusive(async () => {
      await this.#eventLog.appendReplicated(entry);
    });
  }

  async prepareReplicatedEvents(entries: EventLogEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const activeAppend = this.#eventLog.activeAppend;
    if (activeAppend) {
      await this.#eventLog.appendReplicatedBatch(entries);
      return;
    }
    await this.#mutex.runExclusive(async () => {
      await this.#eventLog.appendReplicatedBatch(entries);
    });
  }

  async commitReplicatedEvents(position: number): Promise<void> {
    const activeAppend = this.#eventLog.activeAppend;
    if (activeAppend) {
      const firstSequence = this.#eventLog.committedPosition;
      const committed = await this.#eventLog.commitThrough(position);
      for (let offset = 0; offset < committed.length; offset += 1) {
        const sequence = firstSequence + offset;
        const event = committed[offset]!;
        if (sequence === activeAppend.sequence && JSON.stringify(event) === JSON.stringify(activeAppend.event)) continue;
        await this.#applyCommittedEvent(event);
      }
      return;
    }
    await this.#mutex.runExclusive(async () => {
      for (const event of await this.#eventLog.commitThrough(position)) {
        await this.#applyCommittedEvent(event);
      }
    });
  }

  async abortReplicatedEvents(position: number): Promise<void> {
    if (this.#eventLog.activeAppend) {
      await this.#eventLog.truncateUncommittedFrom(position);
      return;
    }
    await this.#mutex.runExclusive(async () => {
      await this.#eventLog.truncateUncommittedFrom(position);
    });
  }

  async appendProposedEvent(event: StoreEvent, expectedPosition: number, expectedHash: string): Promise<number> {
    return this.#mutex.runExclusive(async () => {
      if (this.#eventLog.committedPosition !== expectedPosition || this.#eventLog.committedHash !== expectedHash) {
        throw conflict("version_conflict_engine_exception", "the document changed while the primary prepared its write");
      }
      const sequence = await this.#eventLog.append(event);
      this.#applyEvent(event);
      if (event.type === "import-dangling-index") await this.#loadShardData(event.metadata);
      else if (event.type === "put-document" || event.type === "delete-document" || event.type === "advance-shard-sequence") {
        await this.#persistShardEvent(event);
      }
      return sequence;
    });
  }

  async #applyCommittedEvent(event: StoreEvent): Promise<void> {
    const removedIndices = event.type === "delete-index"
      ? [this.#indices.get(event.index)?.metadata].filter((metadata): metadata is IndexMetadata => metadata !== undefined)
      : event.type === "update-aliases"
        ? event.deletedIndices
      : event.type === "modify-data-streams"
        ? event.deletedIndices
      : event.type === "delete-data-stream"
        ? (this.#dataStreams.get(event.name)?.indices ?? []).flatMap((name) => {
          const metadata = this.#indices.get(name)?.metadata;
          return metadata ? [metadata] : [];
        })
        : [];
    this.#applyEvent(event);
    if (event.type === "reset-inference-encryption" && event.keyGenerationId !== undefined) {
      await this.#activateInferenceEncryptionKey(event.keyGenerationId);
    }
    if (event.type === "import-dangling-index") await this.#loadShardData(event.metadata);
    else if (event.type === "put-document" || event.type === "delete-document" || event.type === "advance-shard-sequence") {
      await this.#persistShardEvent(event);
    }
    for (const metadata of removedIndices) await this.#shardDataStore.deleteIndex(metadata);
  }

  #loadSynonymSetsForIndex(state: IndexState): void {
    const loaded = new Map<string, SynonymRuleDefinition[]>();
    for (const id of settingsSynonymSetIds(state.metadata.settings)) {
      const rules = this.#synonymSets.get(id);
      if (rules) loaded.set(id, clone(rules));
    }
    this.#loadedSynonymSetsByIndex.set(state.metadata.name, loaded);
  }

  #reloadSynonymSet(id: string): void {
    const rules = this.#synonymSets.get(id);
    for (const state of this.#indices.values()) {
      if (!settingsReferenceSynonymSet(state.metadata.settings, id)) continue;
      const loaded = new Map(this.#loadedSynonymSetsByIndex.get(state.metadata.name) ?? []);
      if (rules) loaded.set(id, clone(rules));
      else loaded.delete(id);
      this.#loadedSynonymSetsByIndex.set(state.metadata.name, loaded);
    }
  }

  #reloadAllSynonymSets(): void {
    for (const state of this.#indices.values()) this.#loadSynonymSetsForIndex(state);
  }

  #esqlResourceMap(kind: EsqlResourceKind): Map<string, EsqlResourceDefinition> {
    if (kind === "data_source") return this.#esqlDataSources;
    if (kind === "dataset") return this.#esqlDatasets;
    return this.#esqlViews;
  }

  #readEsqlDataSourceSettings(definition: EsqlResourceDefinition): Record<string, unknown> | undefined {
    if (typeof definition.encrypted_settings === "string") {
      try {
        return decryptInferenceSettings(definition.encrypted_settings, this.#inferenceEncryptionKey);
      } catch (error) {
        const legacyKey = this.#legacyInferenceEncryptionKey;
        if (!legacyKey || legacyKey.equals(this.#inferenceEncryptionKey)) throw error;
        return decryptInferenceSettings(definition.encrypted_settings, legacyKey);
      }
    }
    const settings = definition.settings;
    return settings !== null && typeof settings === "object" && !Array.isArray(settings)
      ? clone(settings as Record<string, unknown>)
      : undefined;
  }

  #replaceSnapshotFeatureState(name: SnapshotFeatureStateName, state: Record<string, unknown>): void {
    switch (name) {
      case "async_search": {
        this.#asyncSearches.clear();
        const savedSearches = objectRecord(state.searches) ?? {};
        for (const [id, saved] of Object.entries(savedSearches)) {
          const search = objectRecord(saved);
          if (!search || (search.state !== "completed" && search.state !== "failed")
            || search.request === null || typeof search.request !== "object" || Array.isArray(search.request)
            || typeof search.startTime !== "number" || typeof search.expiresAt !== "number") continue;
          const context: AsyncSearchContext = {
            id: typeof search.id === "string" ? search.id : id,
            ...(typeof search.owner === "string" ? { owner: search.owner } : {}),
            patterns: typeof search.patterns === "string" ? search.patterns : undefined,
            request: clone(search.request as SearchRequest),
            startTime: search.startTime,
            expiresAt: search.expiresAt,
            state: search.state,
            ...(objectRecord(search.response) === undefined ? {} : { response: clone(search.response as unknown as SearchResult) }),
            ...(objectRecord(search.error) === undefined ? {} : { error: clone(search.error as { type: string; reason: string }) }),
            ...(typeof search.completionStatus === "number" ? { completionStatus: search.completionStatus } : {}),
            ...(typeof search.completionTime === "number" ? { completionTime: search.completionTime } : {}),
            completion: Promise.resolve(),
          };
          this.#asyncSearches.set(context.id, context);
        }
        break;
      }
      case "query_rules": {
        this.#queryRuleSets.clear();
        for (const [id, rules] of Object.entries(objectRecord(state.rulesets) ?? {})) {
          if (Array.isArray(rules)) this.#queryRuleSets.set(id, normalizeQueryRules(rules));
        }
        break;
      }
      case "rollup": {
        this.#rollupJobs.clear();
        for (const [id, job] of Object.entries(objectRecord(state.rollupJobs) ?? {})) {
          this.#rollupJobs.set(id, clone(job as RollupJobRecord));
        }
        break;
      }
      case "security": {
        this.#securityUsers.clear();
        for (const [username, user] of Object.entries(objectRecord(state.users) ?? {})) {
          this.#securityUsers.set(username, clone(user as SecurityUserRecord));
        }
        this.#securityUserProfiles.clear();
        this.#securityProfileUidByUsername.clear();
        for (const [uid, profile] of Object.entries(objectRecord(state.userProfiles) ?? {})) {
          const record = clone(profile as SecurityUserProfileRecord);
          this.#securityUserProfiles.set(uid, record);
          this.#securityProfileUidByUsername.set(record.user.username, uid);
        }
        this.#securityAccessTokens.clear();
        this.#securityAccessTokensByRefreshHash.clear();
        for (const [hash, token] of Object.entries(objectRecord(state.accessTokens) ?? {})) {
          const record = clone(token as SecurityAccessTokenRecord);
          this.#securityAccessTokens.set(hash, record);
          if (record.refreshTokenHash !== undefined) this.#securityAccessTokensByRefreshHash.set(record.refreshTokenHash, hash);
        }
        this.#securityRoles.clear();
        for (const [roleName, role] of Object.entries(objectRecord(state.roles) ?? {})) {
          this.#securityRoles.set(roleName, clone(role as SecurityRoleDefinition));
        }
        this.#securityRoleMappings.clear();
        for (const [mappingName, mapping] of Object.entries(objectRecord(state.roleMappings) ?? {})) {
          this.#securityRoleMappings.set(mappingName, normalizeSecurityRoleMapping(mapping));
        }
        this.#securityApplicationPrivileges.clear();
        for (const [application, definitions] of Object.entries(objectRecord(state.applicationPrivileges) ?? {})) {
          const privileges = new Map<string, SecurityApplicationPrivilegeDefinition>();
          for (const [name, definition] of Object.entries(objectRecord(definitions) ?? {})) {
            privileges.set(name, clone(definition as SecurityApplicationPrivilegeDefinition));
          }
          if (privileges.size > 0) this.#securityApplicationPrivileges.set(application, privileges);
        }
        this.#securityApiKeys.clear();
        for (const [id, apiKey] of Object.entries(objectRecord(state.apiKeys) ?? {})) {
          this.#securityApiKeys.set(id, clone(apiKey as SecurityApiKeyRecord));
        }
        this.#securityServiceAccounts.clear();
        for (const [id, account] of Object.entries(objectRecord(state.serviceAccounts) ?? {})) {
          this.#securityServiceAccounts.set(id, clone(account as SecurityServiceAccountRecord));
        }
        this.#securityServiceAccountTokens.clear();
        for (const [id, token] of Object.entries(objectRecord(state.serviceAccountTokens) ?? {})) {
          this.#securityServiceAccountTokens.set(id, clone(token as SecurityServiceAccountTokenRecord));
        }
        const indexSettings = objectRecord(state.indexSettings);
        this.#securityIndexSettings = {
          security: clone((objectRecord(indexSettings?.security) as unknown as SecurityIndexSettings | undefined) ?? { index: {} }),
          "security-profile": clone((objectRecord(indexSettings?.["security-profile"]) as unknown as SecurityIndexSettings | undefined) ?? { index: {} }),
          "security-tokens": clone((objectRecord(indexSettings?.["security-tokens"]) as unknown as SecurityIndexSettings | undefined) ?? { index: {} }),
        };
        break;
      }
      case "transform": {
        this.#dataTransforms.clear();
        for (const [id, transform] of Object.entries(objectRecord(state.dataTransforms) ?? {})) {
          this.#dataTransforms.set(id, clone(transform as DataTransformRecord));
        }
        this.#transformUpgradeMode = state.transformUpgradeMode === true;
        break;
      }
      case "watcher": {
        this.#watches.clear();
        for (const [id, watch] of Object.entries(objectRecord(state.watches) ?? {})) {
          this.#watches.set(id, clone(watch as WatcherRecord));
        }
        this.#watcherServiceState = state.watcherServiceState === "stopped" ? "stopped" : "started";
        this.#watcherSettings = clone((objectRecord(state.watcherSettings) ?? {
          index: { auto_expand_replicas: "0-1", number_of_replicas: 0 },
        }) as unknown as WatcherSettings);
        break;
      }
    }
  }

  #applyEvent(event: StoreEvent): void {
    for (const metadata of indexMetadataFromEvent(event)) {
      this.#indexMetadataHistory.set(metadata.uuid ?? metadata.name, clone(metadata));
    }
    if (event.type !== "put-document" && event.type !== "delete-document" && event.type !== "advance-shard-sequence"
      && event.type !== "put-ccr-retention-lease" && event.type !== "delete-ccr-retention-lease") {
      this.#allocationGeneration += 1;
    }
    switch (event.type) {
      case "create-index":
      case "import-dangling-index": {
        const state = createIndexState({ ...event.metadata, state: event.metadata.state ?? "open" });
        this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== event.metadata.name);
        this.#indices.set(event.metadata.name, state);
        this.#loadSynonymSetsForIndex(state);
        break;
      }
      case "create-ccr-follower-index": {
        const state = createIndexState({ ...event.metadata, state: event.metadata.state ?? "open" });
        this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== event.metadata.name);
        this.#indices.set(event.metadata.name, state);
        this.#ccrFollowers.set(event.follower.followerIndex, clone(event.follower));
        if (event.dataStream) this.#dataStreams.set(event.dataStream.name, clone(event.dataStream));
        this.#loadSynonymSetsForIndex(state);
        break;
      }
      case "update-index-metadata": {
        const state = this.#indices.get(event.metadata.name);
        if (!state) throw new Error(`Event log updates missing index [${event.metadata.name}]`);
        const metadata = updateIndexMetadataVersions(state.metadata, { ...event.metadata, state: event.metadata.state ?? "open" });
        if (primaryShardCount(metadata) !== state.shards.length) {
          throw new Error(`Index [${metadata.name}] changed its primary shard count after creation`);
        }
        const mappingChanged = JSON.stringify(state.metadata.mappings) !== JSON.stringify(metadata.mappings);
        state.metadata = metadata;
        this.#loadSynonymSetsForIndex(state);
        if (mappingChanged) {
          for (const shard of state.shards) {
            shard.invertedIndex = createInvertedIndex();
            for (const document of shard.documents.values()) {
              indexDocument(shard.invertedIndex, document.id, document.source, state.metadata.mappings, state.metadata.settings, document.seqNo);
            }
            replaceLuceneSegmentsWithDocuments(shard, shard.documents.values());
          }
        }
        break;
      }
      case "update-aliases": {
        for (const metadata of event.deletedIndices) {
          this.#shardDataStore.forgetIndex(metadata);
          this.#indices.delete(metadata.name);
          this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== metadata.name);
          this.#loadedSynonymSetsByIndex.delete(metadata.name);
        }
        for (const metadata of event.updatedIndices) {
          const state = this.#indices.get(metadata.name);
          if (!state) throw new Error(`Event log updates aliases on missing index [${metadata.name}]`);
          state.metadata = updateIndexMetadataVersions(state.metadata, metadata);
          this.#loadSynonymSetsForIndex(state);
        }
        for (const dataStream of event.updatedDataStreams ?? []) {
          if (!this.#dataStreams.has(dataStream.name)) {
            throw new Error(`Event log updates aliases on missing data stream [${dataStream.name}]`);
          }
          this.#dataStreams.set(dataStream.name, { ...dataStream, aliases: dataStream.aliases ?? {} });
        }
        break;
      }
      case "modify-data-streams": {
        for (const metadata of event.deletedIndices) {
          this.#shardDataStore.forgetIndex(metadata);
          this.#indices.delete(metadata.name);
          this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== metadata.name);
          this.#loadedSynonymSetsByIndex.delete(metadata.name);
        }
        for (const metadata of event.updatedIndices) {
          const state = this.#indices.get(metadata.name);
          if (!state) throw new Error(`Event log updates backing metadata on missing index [${metadata.name}]`);
          state.metadata = updateIndexMetadataVersions(state.metadata, metadata);
          this.#loadSynonymSetsForIndex(state);
        }
        for (const dataStream of event.updatedDataStreams) {
          if (!this.#dataStreams.has(dataStream.name)) {
            throw new Error(`Event log updates backing indices on missing data stream [${dataStream.name}]`);
          }
          this.#dataStreams.set(dataStream.name, { ...dataStream, aliases: dataStream.aliases ?? {} });
        }
        break;
      }
      case "delete-index": {
        const metadata = this.#indices.get(event.index)?.metadata;
        if (metadata) this.#shardDataStore.forgetIndex(metadata);
        this.#indices.delete(event.index);
        this.#ccrFollowers.delete(event.index);
        this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== event.index);
        this.#loadedSynonymSetsByIndex.delete(event.index);
        break;
      }
      case "put-index-template":
        this.#indexTemplates.set(event.name, event.template);
        break;
      case "delete-index-template":
        this.#indexTemplates.delete(event.name);
        break;
      case "put-legacy-index-template":
        this.#legacyIndexTemplates.set(event.name, event.template);
        break;
      case "delete-legacy-index-template":
        this.#legacyIndexTemplates.delete(event.name);
        break;
      case "put-component-template":
        this.#componentTemplates.set(event.name, event.template);
        break;
      case "delete-component-template":
        this.#componentTemplates.delete(event.name);
        break;
      case "put-data-stream":
        for (const metadata of [event.backingIndex, event.failureStoreIndex]) {
          if (metadata && !this.#indices.has(metadata.name)) {
            const state = createIndexState(metadata);
            this.#indices.set(metadata.name, state);
            this.#loadSynonymSetsForIndex(state);
          }
        }
        this.#dataStreams.set(event.dataStream.name, { ...event.dataStream, aliases: event.dataStream.aliases ?? {} });
        break;
      case "promote-data-stream": {
        if (!this.#dataStreams.has(event.dataStream.name)) {
          throw new Error(`Event log promotes a missing data stream [${event.dataStream.name}]`);
        }
        this.#dataStreams.set(event.dataStream.name, { ...event.dataStream, aliases: event.dataStream.aliases ?? {} });
        break;
      }
      case "migrate-index-alias-to-data-stream":
        for (const metadata of event.backingIndices) {
          const state = this.#indices.get(metadata.name);
          if (!state) throw new Error(`Event log migrates missing index [${metadata.name}]`);
          state.metadata = updateIndexMetadataVersions(state.metadata, metadata);
          this.#loadSynonymSetsForIndex(state);
        }
        this.#dataStreams.set(event.dataStream.name, { ...event.dataStream, aliases: event.dataStream.aliases ?? {} });
        break;
      case "delete-data-stream": {
        const stream = this.#dataStreams.get(event.name);
        if (stream) for (const index of [...stream.indices, ...(stream.failureStore?.indices ?? [])]) {
          const metadata = this.#indices.get(index)?.metadata;
          if (metadata) this.#shardDataStore.forgetIndex(metadata);
          this.#indices.delete(index);
          this.#ccrFollowers.delete(index);
          this.#shardAllocationAssignments = this.#shardAllocationAssignments.filter((assignment) => assignment.index !== index);
          this.#loadedSynonymSetsByIndex.delete(index);
        }
        this.#dataStreams.delete(event.name);
        break;
      }
      case "rollover-alias": {
        const previous = this.#indices.get(event.oldMetadata.name);
        if (!previous) throw new Error(`Event log rolls over missing index [${event.oldMetadata.name}]`);
        previous.metadata = updateIndexMetadataVersions(previous.metadata, event.oldMetadata);
        this.#loadSynonymSetsForIndex(previous);
        const state = createIndexState(event.newMetadata);
        this.#indices.set(event.newMetadata.name, state);
        this.#loadSynonymSetsForIndex(state);
        break;
      }
      case "put-ingest-pipeline":
        this.#ingestPipelines.set(event.name, event.pipeline);
        this.#ingestPipelineSerializedSizes.set(
          event.name,
          event.serializedSize ?? serializedIngestPipelineSize(event.name, event.pipeline),
        );
        this.#geoIpDownloader.setPipelines(Object.fromEntries(this.#ingestPipelines));
        break;
      case "delete-ingest-pipeline":
        this.#ingestPipelines.delete(event.name);
        this.#ingestPipelineSerializedSizes.delete(event.name);
        this.#geoIpDownloader.setPipelines(Object.fromEntries(this.#ingestPipelines));
        break;
      case "put-geoip-database-configuration":
        this.#geoIpDatabaseConfigurations.set(event.configuration.id, clone(event.configuration));
        this.#geoIpDownloader.setConfigurations([...this.#geoIpDatabaseConfigurations.values()]);
        break;
      case "delete-geoip-database-configuration":
        this.#geoIpDatabaseConfigurations.delete(event.id);
        this.#geoIpDownloader.setConfigurations([...this.#geoIpDatabaseConfigurations.values()]);
        break;
      case "put-logstash-pipeline":
        this.#logstashPipelines.set(event.name, event.pipeline);
        break;
      case "delete-logstash-pipeline":
        this.#logstashPipelines.delete(event.name);
        break;
      case "set-license-state":
        this.#licenseState = clone(event.state);
        break;
      case "put-stored-script":
        this.#storedScripts.set(event.name, event.script);
        break;
      case "delete-stored-script":
        this.#storedScripts.delete(event.name);
        break;
      case "put-search-application":
        this.#searchApplications.set(event.application.name, event.application);
        break;
      case "delete-search-application":
        this.#searchApplications.delete(event.name);
        break;
      case "put-esql-resource":
        this.#esqlResourceMap(event.kind).set(event.name, clone(event.definition));
        break;
      case "delete-esql-resource":
        this.#esqlResourceMap(event.kind).delete(event.name);
        break;
      case "put-enrich-policy":
        this.#enrichPolicies.set(event.policy.name, clone(event.policy));
        break;
      case "execute-enrich-policy": {
        const policy = this.#enrichPolicies.get(event.name);
        if (!policy) throw new Error(`Event log executes missing enrich policy [${event.name}]`);
        policy.execution = clone(event.execution);
        break;
      }
      case "delete-enrich-policy":
        this.#enrichPolicies.delete(event.name);
        break;
      case "put-ilm-policy":
        this.#ilmPolicies.set(event.policy.name, clone(event.policy));
        break;
      case "delete-ilm-policy":
        this.#ilmPolicies.delete(event.name);
        break;
      case "put-autoscaling-policy":
        this.#autoscalingPolicies.set(event.name, clone(event.policy));
        break;
      case "delete-autoscaling-policy":
        this.#autoscalingPolicies.delete(event.name);
        break;
      case "set-ilm-operation-mode":
        this.#ilmOperationMode = event.operationMode;
        break;
      case "put-slm-policy":
        this.#slmPolicies.set(event.policy.name, clone(event.policy));
        break;
      case "delete-slm-policy":
        this.#slmPolicies.delete(event.name);
        break;
      case "set-slm-operation-mode":
        this.#slmOperationMode = event.operationMode;
        break;
      case "record-slm-execution":
        this.#slmPolicies.set(event.policy.name, clone(event.policy));
        this.#slmStats = clone(event.stats);
        if (this.#slmOperationMode === "STOPPING"
          && ![...this.#slmPolicies.values()].some((policy) => policy.in_progress)) {
          this.#slmOperationMode = "STOPPED";
        }
        break;
      case "record-slm-retention":
        for (const policy of event.policies) this.#slmPolicies.set(policy.name, clone(policy));
        this.#slmStats = clone(event.stats);
        break;
      case "put-data-transform":
        this.#dataTransforms.set(event.transform.id, clone(event.transform));
        break;
      case "delete-data-transform":
        this.#dataTransforms.delete(event.id);
        break;
      case "set-transform-upgrade-mode":
        this.#transformUpgradeMode = event.enabled;
        break;
      case "put-rollup-job":
        this.#rollupJobs.set(event.job.id, clone(event.job));
        break;
      case "delete-rollup-job":
        {
          const job = this.#rollupJobs.get(event.id);
          if (job) {
            const deleted: RollupJobRecord = { ...job, state: "deleted" };
            delete deleted.next_run_at;
            this.#rollupJobs.set(event.id, deleted);
          }
        }
        break;
      case "set-ml-upgrade-mode":
        this.#mlUpgradeMode = event.enabled;
        break;
      case "put-ml-filter":
        this.#mlFilters.set(event.filter.filter_id, clone(event.filter));
        break;
      case "delete-ml-filter":
        this.#mlFilters.delete(event.filterId);
        break;
      case "put-ml-calendar":
        this.#mlCalendars.set(event.calendar.calendar_id, clone(event.calendar));
        break;
      case "delete-ml-calendar":
        this.#mlCalendars.delete(event.calendarId);
        break;
      case "put-ml-anomaly-job":
        this.#mlAnomalyJobs.set(event.job.id, clone(event.job));
        for (const datafeed of event.datafeeds ?? []) this.#mlDatafeeds.set(datafeed.id, clone(datafeed));
        break;
      case "put-ml-data-frame-analytics":
        this.#mlDataFrameAnalytics.set(event.job.id, clone(event.job));
        break;
      case "delete-ml-data-frame-analytics":
        this.#mlDataFrameAnalytics.delete(event.id);
        break;
      case "process-ml-anomaly-data": {
        const current = this.#mlAnomalyJobs.get(event.jobId);
        if (!current) throw new Error("Event log references missing anomaly job [" + event.jobId + "]");
        const currentRecords = current.results?.records ?? [];
        const records = currentRecords.filter((record) =>
          !event.replacedRecords.some((replacement) =>
            Number(record.timestamp) === replacement.timestamp
            && Number(record.detector_index) === replacement.detectorIndex
            && Object.entries(replacement.labels).every(([field, value]) => record[field] === value)));
        records.push(...clone(event.records));
        const buckets = [...(current.results?.buckets ?? [])];
        for (const bucket of event.buckets) {
          const timestamp = Number(bucket.timestamp);
          const index = buckets.findIndex((candidate) => Number(candidate.timestamp) === timestamp);
          if (index >= 0) buckets[index] = clone(bucket);
          else buckets.push(clone(bucket));
        }
        const categories = [...(current.categories ?? [])];
        for (const category of event.categories ?? []) {
          const index = categories.findIndex((candidate) => Number(candidate.category_id) === Number(category.category_id));
          if (index >= 0) categories[index] = clone(category);
          else categories.push(clone(category));
        }
        buckets.sort((left, right) => Number(left.timestamp) - Number(right.timestamp));
        const job: MlAnomalyJobRecord = {
          ...current,
          dataStats: clone(event.dataStats),
          modelState: { ...(current.modelState ?? {}), ...clone(event.modelStateUpdates) },
          ...(categories.length === 0 ? {} : { categories: categories.slice(-10_000) }),
          results: {
            records: records.slice(-100_000),
            buckets: buckets.slice(-50_000),
          },
        };
        this.#mlAnomalyJobs.set(event.jobId, job);
        break;
      }
      case "delete-ml-anomaly-job":
        this.#mlAnomalyJobs.delete(event.id);
        for (const id of event.datafeedIds) this.#mlDatafeeds.delete(id);
        break;
      case "put-ml-datafeed":
        this.#mlDatafeeds.set(event.datafeed.id, clone(event.datafeed));
        break;
      case "delete-ml-datafeed":
        this.#mlDatafeeds.delete(event.id);
        break;
      case "put-watcher":
        this.#watches.set(event.watch.id, clone(event.watch));
        break;
      case "delete-watcher":
        this.#watches.delete(event.id);
        break;
      case "put-connector":
        this.#connectors.set(event.connector.id, clone(event.connector));
        break;
      case "delete-connector": {
        if (event.hardDelete) {
          this.#connectors.delete(event.id);
        } else {
          const connector = this.#connectors.get(event.id);
          if (connector) this.#connectors.set(event.id, { ...clone(connector), deleted: true });
        }
        if (event.deleteSyncJobs) {
          for (const [jobId, job] of this.#connectorSyncJobs) {
            if (job.connector_id === event.id) this.#connectorSyncJobs.delete(jobId);
          }
        }
        break;
      }
      case "put-connector-sync-job":
        this.#connectorSyncJobs.set(event.job.id, clone(event.job));
        break;
      case "delete-connector-sync-job":
        this.#connectorSyncJobs.delete(event.id);
        break;
      case "put-inference-endpoint":
        this.#inferenceEndpoints.set(event.endpoint.inference_id, clone(event.endpoint));
        break;
      case "delete-inference-endpoint":
        this.#inferenceEndpoints.delete(event.inferenceId);
        break;
      case "reset-inference-encryption":
        this.#inferenceEndpoints.clear();
        if (event.esqlDataSources !== undefined) {
          this.#esqlDataSources.clear();
          for (const [name, definition] of Object.entries(event.esqlDataSources)) this.#esqlDataSources.set(name, clone(definition));
        }
        if (event.keyGenerationId !== undefined) {
          this.#latestInferenceEncryptionGenerationId = event.keyGenerationId;
          this.#legacyInferenceEncryptionKey = undefined;
          this.#inferenceEncryptionKeyNeedsSync = true;
        } else if (event.keyRotationId !== undefined) {
          this.#legacyInferenceEncryptionKey = deriveInferenceEncryptionKey(this.#inferenceEncryptionBaseKey, event.keyRotationId);
        }
        break;
      case "set-inference-region-policy":
        this.#inferenceRegionPolicy = clone(event.policy);
        break;
      case "delete-inference-region-policy":
        this.#inferenceRegionPolicy = undefined;
        break;
      case "put-ml-trained-model":
        {
          const current = this.#mlTrainedModels.get(event.model.model_id);
          if (current && (event.model.deployment?.state !== "started"
            || JSON.stringify(current.config) !== JSON.stringify(event.model.config))) {
            this.#mlTrainedModelInferenceCache.delete(event.model.model_id);
          }
          this.#mlTrainedModels.set(event.model.model_id, clone(event.model));
        }
        break;
      case "delete-ml-trained-model":
        this.#mlTrainedModels.delete(event.modelId);
        this.#mlTrainedModelInferenceCache.delete(event.modelId);
        break;
      case "put-ml-trained-model-alias":
        for (const [id, model] of this.#mlTrainedModels) {
          const aliases = model.aliases.filter((alias) => alias !== event.alias);
          if (id === event.modelId) aliases.push(event.alias);
          const sortedAliases = [...new Set(aliases)].sort();
          const config = clone(model.config);
          const metadata = objectRecord(config.metadata) ?? {};
          config.metadata = { ...metadata, model_aliases: sortedAliases };
          this.#mlTrainedModels.set(id, { ...model, config, aliases: sortedAliases });
        }
        break;
      case "delete-ml-trained-model-alias": {
        const model = this.#mlTrainedModels.get(event.modelId);
        if (model) {
          const aliases = model.aliases.filter((alias) => alias !== event.alias);
          const config = clone(model.config);
          const metadata = objectRecord(config.metadata) ?? {};
          config.metadata = { ...metadata, model_aliases: aliases };
          this.#mlTrainedModels.set(event.modelId, { ...model, config, aliases });
        }
        break;
      }
      case "clear-ml-trained-model-cache":
        this.#mlTrainedModelInferenceCache.delete(event.modelId);
        break;
      case "put-ccr-auto-follow-pattern":
        this.#ccrAutoFollowPatterns.set(event.pattern.name, clone(event.pattern));
        break;
      case "delete-ccr-auto-follow-pattern":
        this.#ccrAutoFollowPatterns.delete(event.name);
        break;
      case "set-ccr-auto-follow-pattern-active": {
        const pattern = this.#ccrAutoFollowPatterns.get(event.name);
        if (pattern) this.#ccrAutoFollowPatterns.set(event.name, { ...pattern, active: event.active });
        break;
      }
      case "put-ccr-follower":
        this.#ccrFollowers.set(event.follower.followerIndex, clone(event.follower));
        break;
      case "delete-ccr-follower":
        this.#ccrFollowers.delete(event.index);
        break;
      case "put-ccr-retention-lease": {
        const state = this.#indices.get(event.index);
        const shard = state?.shards[event.shardId];
        if (!state || !shard) throw new Error(`Event log references missing shard [${event.index}][${event.shardId}]`);
        shard.retentionLeases.set(event.lease.id, clone(event.lease));
        shard.retentionLeasesVersion += 1;
        break;
      }
      case "delete-ccr-retention-lease": {
        const state = this.#indices.get(event.index);
        const shard = state?.shards[event.shardId];
        if (!state || !shard) throw new Error(`Event log references missing shard [${event.index}][${event.shardId}]`);
        if (shard.retentionLeases.delete(event.id)) shard.retentionLeasesVersion += 1;
        break;
      }
      case "set-watcher-service-state":
        this.#watcherServiceState = event.state;
        break;
      case "set-watcher-settings":
        this.#watcherSettings = clone(event.settings);
        break;
      case "put-synonym-set":
        this.#synonymSets.set(event.id, event.rules);
        if (event.refresh !== false) this.#reloadSynonymSet(event.id);
        break;
      case "delete-synonym-set":
        this.#synonymSets.delete(event.id);
        break;
      case "reload-search-analyzers":
        for (const indexName of event.indexNames) {
          const state = this.#indices.get(indexName);
          if (!state) continue;
          const loaded = new Map(this.#loadedSynonymSetsByIndex.get(indexName) ?? []);
          for (const id of event.synonymSetIds) {
            if (!settingsReferenceSynonymSet(state.metadata.settings, id)) continue;
            const rules = this.#synonymSets.get(id);
            if (rules) loaded.set(id, clone(rules));
          }
          this.#loadedSynonymSetsByIndex.set(indexName, loaded);
        }
        break;
      case "put-query-ruleset":
        this.#queryRuleSets.set(event.id, clone(event.rules));
        break;
      case "delete-query-ruleset":
        this.#queryRuleSets.delete(event.id);
        break;
      case "update-cluster-settings":
        this.#clusterSettings = clone(event.settings);
        this.#geoIpDownloader.setSettings(this.#geoIpDownloaderSettings());
        break;
      case "update-shard-allocations":
        this.#shardAllocationAssignments = clone(event.assignments);
        const primaryTermUpdatedIndices = new Set<string>();
        for (const update of event.primaryTerms ?? []) {
          const state = this.#indices.get(update.index);
          const shard = state?.shards[update.shard];
          if (state && shard && update.primaryTerm > shard.primaryTerm) {
            shard.primaryTerm = update.primaryTerm;
            primaryTermUpdatedIndices.add(update.index);
          }
        }
        for (const indexName of primaryTermUpdatedIndices) {
          const state = this.#indices.get(indexName);
          if (!state) continue;
          const metadataVersion = (state.metadata.metadataVersion ?? 1) + 1;
          if (!Number.isSafeInteger(metadataVersion)) throw new RangeError("index metadata version exceeds the safe integer range");
          state.metadata = { ...state.metadata, metadataVersion };
        }
        break;
      case "put-security-user":
        this.#securityUsers.set(event.user.username, clone(event.user));
        if (event.invalidateApiKeysAt !== undefined) {
          for (const apiKey of this.#securityApiKeys.values()) {
            if (apiKey.username === event.user.username && apiKey.invalidatedAt === undefined) apiKey.invalidatedAt = event.invalidateApiKeysAt;
          }
        }
        break;
      case "delete-security-user":
        this.#securityUsers.delete(event.username);
        for (const apiKey of this.#securityApiKeys.values()) {
          if (apiKey.username === event.username && apiKey.invalidatedAt === undefined) apiKey.invalidatedAt = event.invalidateApiKeysAt;
        }
        break;
      case "put-security-user-profile":
        this.#securityUserProfiles.set(event.profile.uid, clone(event.profile));
        this.#securityProfileUidByUsername.set(event.profile.user.username, event.profile.uid);
        break;
      case "put-security-access-token":
        this.#securityAccessTokens.set(event.token.accessTokenHash, clone(event.token));
        if (event.token.refreshTokenHash !== undefined) {
          this.#securityAccessTokensByRefreshHash.set(event.token.refreshTokenHash, event.token.accessTokenHash);
        }
        break;
      case "rotate-security-access-token": {
        const previous = this.#securityAccessTokens.get(event.invalidatedTokenHash);
        if (previous && previous.invalidatedAt === undefined) previous.invalidatedAt = event.token.createdAt;
        this.#securityAccessTokens.set(event.token.accessTokenHash, clone(event.token));
        if (event.token.refreshTokenHash !== undefined) {
          this.#securityAccessTokensByRefreshHash.set(event.token.refreshTokenHash, event.token.accessTokenHash);
        }
        break;
      }
      case "invalidate-security-access-tokens":
        for (const hash of event.tokenHashes) {
          const token = this.#securityAccessTokens.get(hash);
          if (token && token.invalidatedAt === undefined) token.invalidatedAt = event.invalidatedAt;
        }
        break;
      case "put-security-role":
        this.#securityRoles.set(event.name, clone(event.role));
        break;
      case "delete-security-role":
        this.#securityRoles.delete(event.name);
        break;
      case "put-security-role-mapping":
        this.#securityRoleMappings.set(event.name, clone(event.mapping));
        break;
      case "delete-security-role-mapping":
        this.#securityRoleMappings.delete(event.name);
        break;
      case "put-security-application-privileges":
        for (const privilege of event.privileges) {
          const applicationPrivileges = this.#securityApplicationPrivileges.get(privilege.application)
            ?? new Map<string, SecurityApplicationPrivilegeDefinition>();
          applicationPrivileges.set(privilege.name, clone(privilege));
          this.#securityApplicationPrivileges.set(privilege.application, applicationPrivileges);
        }
        break;
      case "delete-security-application-privileges":
        for (const privilege of event.privileges) {
          const applicationPrivileges = this.#securityApplicationPrivileges.get(privilege.application);
          applicationPrivileges?.delete(privilege.name);
          if (applicationPrivileges?.size === 0) this.#securityApplicationPrivileges.delete(privilege.application);
        }
        break;
      case "put-security-api-key":
        this.#securityApiKeys.set(event.apiKey.id, clone(event.apiKey));
        break;
      case "invalidate-security-api-keys":
        for (const id of event.ids) {
          const apiKey = this.#securityApiKeys.get(id);
          if (apiKey && apiKey.invalidatedAt === undefined) apiKey.invalidatedAt = event.invalidatedAt;
        }
        break;
      case "put-security-service-account":
        this.#securityServiceAccounts.set(`${event.account.namespace}/${event.account.service}`, clone(event.account));
        break;
      case "delete-security-service-account":
        this.#securityServiceAccounts.delete(`${event.namespace}/${event.service}`);
        break;
      case "put-security-service-account-token":
        this.#securityServiceAccountTokens.set(
          qualifiedServiceTokenName(event.token.namespace, event.token.service, event.token.name),
          clone(event.token),
        );
        break;
      case "delete-security-service-account-token":
        this.#securityServiceAccountTokens.delete(event.qualifiedName);
        break;
      case "set-security-internal-token":
        this.#securityInternalToken = event.token;
        break;
      case "set-security-index-settings":
        for (const [name, settings] of Object.entries(event.settings) as Array<[SecurityIndexName, SecurityIndexSettings]>) {
          this.#securityIndexSettings[name] = clone(settings);
        }
        break;
      case "put-snapshot-repository":
        this.#snapshotRepositories.set(event.name, clone(event.repository));
        break;
      case "delete-snapshot-repository":
        this.#snapshotRepositories.delete(event.name);
        break;
      case "restore-global-state":
        this.#clusterSettings = clone(event.state.clusterSettings);
        this.#mlUpgradeMode = event.state.mlUpgradeMode === true;
        this.#ccrAutoFollowPatterns.clear();
        for (const [name, pattern] of Object.entries(event.state.ccrAutoFollowPatterns ?? {})) {
          this.#ccrAutoFollowPatterns.set(name, clone(pattern));
        }
        this.#ccrFollowers.clear();
        for (const [name, follower] of Object.entries(event.state.ccrFollowers ?? {})) {
          if (this.#indices.has(name)) this.#ccrFollowers.set(name, clone(follower));
        }
        this.#indexTemplates.clear();
        for (const [name, template] of Object.entries(event.state.indexTemplates)) this.#indexTemplates.set(name, clone(template));
        this.#legacyIndexTemplates.clear();
        for (const [name, template] of Object.entries(event.state.legacyIndexTemplates)) this.#legacyIndexTemplates.set(name, clone(template));
        this.#componentTemplates.clear();
        for (const [name, template] of Object.entries(event.state.componentTemplates)) this.#componentTemplates.set(name, clone(template));
        this.#ingestPipelines.clear();
        this.#ingestPipelineSerializedSizes.clear();
        for (const [name, pipeline] of Object.entries(event.state.ingestPipelines)) {
          this.#ingestPipelines.set(name, clone(pipeline));
          this.#ingestPipelineSerializedSizes.set(
            name,
            event.state.ingestPipelineSerializedSizes?.[name] ?? serializedIngestPipelineSize(name, pipeline),
          );
        }
        this.#logstashPipelines.clear();
        for (const [name, pipeline] of Object.entries(event.state.logstashPipelines ?? {})) this.#logstashPipelines.set(name, clone(pipeline));
        if (event.state.licenseState) this.#licenseState = clone(event.state.licenseState);
        this.#storedScripts.clear();
        for (const [name, script] of Object.entries(event.state.storedScripts)) this.#storedScripts.set(name, clone(script));
        this.#searchApplications.clear();
        for (const [name, application] of Object.entries(event.state.searchApplications)) this.#searchApplications.set(name, clone(application));
        this.#esqlDataSources.clear();
        for (const [name, definition] of Object.entries(event.state.esqlDataSources ?? {})) this.#esqlDataSources.set(name, clone(definition));
        this.#esqlDatasets.clear();
        for (const [name, definition] of Object.entries(event.state.esqlDatasets ?? {})) this.#esqlDatasets.set(name, clone(definition));
        this.#esqlViews.clear();
        for (const [name, definition] of Object.entries(event.state.esqlViews ?? {})) this.#esqlViews.set(name, clone(definition));
        if (Object.hasOwn(event.state, "enrichPolicies")) {
          this.#enrichPolicies.clear();
          for (const [name, policy] of Object.entries(event.state.enrichPolicies ?? {})) this.#enrichPolicies.set(name, clone(policy));
        }
        if (Object.hasOwn(event.state, "ilmPolicies") || Object.hasOwn(event.state, "ilmOperationMode")) {
          this.#ilmPolicies.clear();
          for (const [name, policy] of Object.entries(event.state.ilmPolicies ?? {})) this.#ilmPolicies.set(name, clone(policy));
          this.#ilmOperationMode = event.state.ilmOperationMode === "STOPPED" ? "STOPPED" : "RUNNING";
        }
        if (Object.hasOwn(event.state, "slmPolicies") || Object.hasOwn(event.state, "slmOperationMode") || Object.hasOwn(event.state, "slmStats")) {
          this.#slmPolicies.clear();
          for (const [name, policy] of Object.entries(event.state.slmPolicies ?? {})) this.#slmPolicies.set(name, clone(policy));
          this.#slmOperationMode = event.state.slmOperationMode === "STOPPED" || event.state.slmOperationMode === "STOPPING"
            ? event.state.slmOperationMode
            : "RUNNING";
          this.#slmStats = clone((event.state.slmStats ?? {
            retention_runs: 0,
            retention_failed: 0,
            retention_timed_out: 0,
            retention_deletion_time_millis: 0,
            total_snapshots_deleted: 0,
            total_snapshot_deletion_failures: 0,
            total_snapshots_failed: 0,
            total_snapshots_taken: 0,
          }) as SlmGlobalStats);
        }
        if (Object.hasOwn(event.state, "dataTransforms") || Object.hasOwn(event.state, "transformUpgradeMode")) {
          this.#replaceSnapshotFeatureState("transform", { dataTransforms: event.state.dataTransforms, transformUpgradeMode: event.state.transformUpgradeMode });
        }
        if (Object.hasOwn(event.state, "rollupJobs")) {
          this.#replaceSnapshotFeatureState("rollup", { rollupJobs: event.state.rollupJobs });
        }
        if (Object.hasOwn(event.state, "watches") || Object.hasOwn(event.state, "watcherServiceState") || Object.hasOwn(event.state, "watcherSettings")) {
          this.#replaceSnapshotFeatureState("watcher", {
            watches: event.state.watches,
            watcherServiceState: event.state.watcherServiceState,
            watcherSettings: event.state.watcherSettings,
          });
        }
        if (Object.hasOwn(event.state, "connectors")) {
          this.#connectors.clear();
          for (const [id, connector] of Object.entries(event.state.connectors ?? {})) this.#connectors.set(id, clone(connector));
        }
        if (Object.hasOwn(event.state, "connectorSyncJobs")) {
          this.#connectorSyncJobs.clear();
          for (const [id, job] of Object.entries(event.state.connectorSyncJobs ?? {})) this.#connectorSyncJobs.set(id, clone(job));
        }
        if (Object.hasOwn(event.state, "inferenceEndpoints")) {
          this.#inferenceEndpoints.clear();
          for (const [id, endpoint] of Object.entries(event.state.inferenceEndpoints ?? {})) this.#inferenceEndpoints.set(id, clone(endpoint));
        }
        if (Object.hasOwn(event.state, "inferenceRegionPolicy")) {
          this.#inferenceRegionPolicy = event.state.inferenceRegionPolicy === undefined
            ? undefined
            : clone(event.state.inferenceRegionPolicy);
        }
        if (Object.hasOwn(event.state, "mlTrainedModels")) {
          this.#mlTrainedModels.clear();
          for (const [id, model] of Object.entries(event.state.mlTrainedModels ?? {})) this.#mlTrainedModels.set(id, clone(model));
          this.#mlTrainedModelInferenceCache.clear();
        }
        if (Object.hasOwn(event.state, "mlAnomalyJobs")) {
          this.#mlAnomalyJobs.clear();
          for (const [id, job] of Object.entries(event.state.mlAnomalyJobs ?? {})) this.#mlAnomalyJobs.set(id, clone(job));
        }
        if (Object.hasOwn(event.state, "mlDataFrameAnalytics")) {
          this.#mlDataFrameAnalytics.clear();
          for (const [id, job] of Object.entries(event.state.mlDataFrameAnalytics ?? {})) this.#mlDataFrameAnalytics.set(id, clone(job));
        }
        if (Object.hasOwn(event.state, "mlDatafeeds")) {
          this.#mlDatafeeds.clear();
          for (const [id, datafeed] of Object.entries(event.state.mlDatafeeds ?? {})) this.#mlDatafeeds.set(id, clone(datafeed));
        }
        if (Object.hasOwn(event.state, "mlFilters")) {
          this.#mlFilters.clear();
          for (const [id, filter] of Object.entries(event.state.mlFilters ?? {})) this.#mlFilters.set(id, clone(filter));
        }
        if (Object.hasOwn(event.state, "mlCalendars")) {
          this.#mlCalendars.clear();
          for (const [id, calendar] of Object.entries(event.state.mlCalendars ?? {})) this.#mlCalendars.set(id, clone(calendar));
        }
        this.#synonymSets.clear();
        for (const [id, rules] of Object.entries(event.state.synonymSets)) this.#synonymSets.set(id, clone(rules));
        this.#reloadAllSynonymSets();
        break;
      case "restore-feature-state":
        this.#replaceSnapshotFeatureState(event.name, event.state);
        break;
      case "reset-feature-states":
        for (const name of SNAPSHOT_FEATURE_STATE_NAMES) this.#replaceSnapshotFeatureState(name, {});
        break;
      case "put-document": {
        const state = this.#indices.get(event.index);
        if (!state) throw new Error(`Event log references missing index [${event.index}]`);
        const shardId = event.document.shardId ?? shardForDocument(state.metadata, event.document.id, event.document.routing);
        const shard = state.shards[shardId];
        if (!shard) throw new Error(`Event log references missing primary shard [${shardId}] for index [${event.index}]`);
        const document = { ...event.document, shardId };
        if (document.seqNo < shard.nextSeqNo) break;
        if (document.seqNo > shard.nextSeqNo) {
          throw new Error(`Event log skipped sequence number [${shard.nextSeqNo}] for shard [${event.index}][${shardId}]`);
        }
        const currentDocument = shard.documents.get(document.id);
        if (currentDocument && currentDocument.seqNo > document.seqNo) {
          shard.nextSeqNo = document.seqNo + 1;
          shard.primaryTerm = Math.max(shard.primaryTerm, document.primaryTerm);
          break;
        }
        this.#detachInvertedIndex(shard);
        shard.documents.set(document.id, document);
        appendLuceneSegmentDocument(shard, document);
        indexDocument(shard.invertedIndex, document.id, document.source, state.metadata.mappings, state.metadata.settings, document.seqNo);
        shard.nextSeqNo = Math.max(shard.nextSeqNo, document.seqNo + 1);
        shard.primaryTerm = Math.max(shard.primaryTerm, document.primaryTerm);
        break;
      }
      case "delete-document": {
        const state = this.#indices.get(event.index);
        if (state) {
          const shard = event.shardId === undefined
            ? state.shards.find((candidate) => candidate.documents.has(event.id)) ?? shardFor(state, event.id)
            : state.shards[event.shardId];
          if (shard) {
            if (event.seqNo < shard.nextSeqNo) break;
            if (event.seqNo > shard.nextSeqNo) {
              throw new Error(`Event log skipped sequence number [${shard.nextSeqNo}] for shard [${event.index}][${shard.id}]`);
            }
            const currentDocument = shard.documents.get(event.id);
            if (!currentDocument || currentDocument.seqNo <= event.seqNo) {
              this.#detachInvertedIndex(shard);
              shard.documents.delete(event.id);
              removeDocument(shard.invertedIndex, event.id);
            }
            shard.nextSeqNo = Math.max(shard.nextSeqNo, event.seqNo + 1);
            shard.primaryTerm = Math.max(shard.primaryTerm, event.primaryTerm ?? shard.primaryTerm);
          }
        }
        break;
      }
      case "advance-shard-sequence": {
        const state = this.#indices.get(event.index);
        const shard = state?.shards[event.shardId];
        if (!state || !shard) throw new Error(`Event log references missing primary shard [${event.shardId}] for index [${event.index}]`);
        if (event.seqNo < shard.nextSeqNo) break;
        if (event.seqNo > shard.nextSeqNo) {
          throw new Error(`Event log skipped sequence number [${shard.nextSeqNo}] for shard [${event.index}][${event.shardId}]`);
        }
        shard.nextSeqNo = event.seqNo + 1;
        shard.primaryTerm = Math.max(shard.primaryTerm, event.primaryTerm);
        break;
      }
    }
  }

  async #loadShardData(metadata: IndexMetadata): Promise<void> {
    const state = this.#indices.get(metadata.name);
    if (!state || state.metadata.uuid !== metadata.uuid) return;
    for (const recovered of await this.#shardDataStore.loadIndex(metadata)) {
      const shard = state.shards[recovered.shardId];
      if (!shard) throw new Error(`Shard storage references missing shard [${metadata.name}][${recovered.shardId}]`);
      if (recovered.snapshot) {
        shard.documents.clear();
        shard.invertedIndex = createInvertedIndex();
        for (const document of recovered.snapshot.documents) {
          shard.documents.set(document.id, clone(document));
          indexDocument(shard.invertedIndex, document.id, document.source, metadata.mappings, metadata.settings, document.seqNo);
        }
        if (recovered.snapshot.vectorSegments !== undefined) {
          restoreVectorSegments(
            shard.invertedIndex,
            recovered.snapshot.vectorSegments,
            shard.documents.values(),
            metadata.mappings,
          );
          restoreDiskBbqVectorFields(shard.invertedIndex, recovered.snapshot.diskBbqVectors);
        } else {
          restoreDiskBbqVectorFields(shard.invertedIndex, recovered.snapshot.diskBbqVectors);
        }
        restoreLuceneSegments(
          shard,
          recovered.snapshot.luceneSegments,
          recovered.snapshot.nextLuceneSegmentGeneration,
        );
        shard.nextSeqNo = recovered.snapshot.nextSequenceNumber;
        shard.primaryTerm = recovered.snapshot.primaryTerm;
      }
      for (const event of recovered.events) this.#applyEvent(event);
      if (this.#eventLogLoaded) await this.#syncCcrHistoryRetention(state, shard);
    }
  }

  async #syncCcrHistoryRetention(state: IndexState, shard: IndexShardState): Promise<void> {
    const retainFromSequenceNumber = [...shard.retentionLeases.values()]
      .reduce<number | undefined>((minimum, lease) => minimum === undefined
        ? lease.retainingSequenceNumber
        : Math.min(minimum, lease.retainingSequenceNumber), undefined);
    await this.#shardDataStore.setCcrHistoryRetention(
      state.metadata,
      shard.id,
      retainFromSequenceNumber,
    );
  }

  async #persistShardEvent(event: Extract<StoreEvent, { type: "put-document" | "delete-document" | "advance-shard-sequence" }>): Promise<void> {
    const state = this.#indices.get(event.index);
    if (!state) return;
    const shardId = event.type === "put-document"
      ? event.document.shardId ?? shardForDocument(state.metadata, event.document.id, event.document.routing)
      : event.shardId ?? (event.type === "delete-document" ? shardForDocument(state.metadata, event.id) : undefined);
    if (shardId === undefined) throw new Error(`shard event for index [${event.index}] has no shard ID`);
    if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(state.metadata, shardId))) return;
    const normalized = event.type === "put-document"
      ? { ...event, document: { ...event.document, shardId } }
      : { ...event, shardId };
    await this.#shardDataStore.appendIfNew(state.metadata, shardId, normalized);
    const flushThreshold = byteSizeValue(
      getSetting(state.metadata.settings, "index.translog.flush_threshold_size") ?? "10gb",
      "index.translog.flush_threshold_size",
    );
    if (await this.#shardDataStore.translogBytes(state.metadata, shardId) >= flushThreshold) {
      const shard = state.shards[shardId]!;
      const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), state.metadata.mappings,
        () => this.#queueVectorSegmentMerge(state.metadata.name, shardId));
      const flushed = await this.#shardDataStore.flushShard(
        state.metadata,
        shardId,
        shard.nextSeqNo,
        shard.primaryTerm,
        [...shard.documents.values()],
        true,
        false,
        vectorSnapshot.diskBbqVectors,
        vectorSnapshot.vectorSegments,
        luceneSegmentsForSnapshot(shard),
        shard.nextLuceneSegmentGeneration,
      );
      if (flushed) markLuceneSegmentsCommitted(shard);
    }
  }

  #mergeIndexDefinitions(left: IndexDefinition, right: IndexDefinition): IndexDefinition {
    const merged: IndexDefinition = {};
    if (left.settings || right.settings) merged.settings = mergeRecords(left.settings ?? {}, right.settings ?? {});
    if (left.mappings || right.mappings) merged.mappings = mergeRecords(left.mappings ?? {}, right.mappings ?? {});
    if (left.aliases || right.aliases) merged.aliases = mergeRecords(left.aliases ?? {}, right.aliases ?? {});
    if (left.lifecycle || right.lifecycle) merged.lifecycle = mergeRecords(left.lifecycle ?? {}, right.lifecycle ?? {});
    if (left.data_stream_options || right.data_stream_options) {
      merged.data_stream_options = mergeRecords(left.data_stream_options ?? {}, right.data_stream_options ?? {});
    }
    return merged;
  }

  #matchingIndexTemplate(
    indexName: string,
    substitutions?: Record<string, IndexTemplateDefinition>,
  ): [string, IndexTemplateDefinition] | undefined {
    const templates = new Map(this.#indexTemplates);
    for (const [name, template] of Object.entries(substitutions ?? {})) templates.set(name, template);
    return [...templates.entries()]
      .filter(([, candidate]) => candidate.index_patterns.some((pattern) => wildcardMatch(pattern, indexName)))
      .sort((left, right) => Number(right[1].priority ?? 0) - Number(left[1].priority ?? 0))[0];
  }

  #templateDefinition(
    indexName: string,
    request: IndexDefinition,
    explicitTemplate?: string,
    substitutions?: {
      indexTemplates?: Record<string, IndexTemplateDefinition>;
      componentTemplates?: Record<string, ComponentTemplateDefinition>;
    },
  ): IndexDefinition {
    const matchedTemplate = this.#matchingIndexTemplate(indexName, substitutions?.indexTemplates);
    const template = explicitTemplate
      ? substitutions?.indexTemplates?.[explicitTemplate] ?? this.#indexTemplates.get(explicitTemplate)
      : matchedTemplate?.[1];
    let result: IndexDefinition = {};
    if (!template && !explicitTemplate) {
      const legacyTemplates = [...this.#legacyIndexTemplates.entries()]
        .filter(([, candidate]) => candidate.index_patterns.some((pattern) => wildcardMatch(pattern, indexName)))
        .sort((left, right) => Number(left[1].order ?? 0) - Number(right[1].order ?? 0) || left[0].localeCompare(right[0]));
      for (const [, legacyTemplate] of legacyTemplates) {
        result = this.#mergeIndexDefinitions(result, legacyTemplate);
      }
    }
    for (const componentName of template?.composed_of ?? []) {
      const component = substitutions?.componentTemplates?.[componentName] ?? this.#componentTemplates.get(componentName);
      if (!component) throw notFound("resource_not_found_exception", `component template [${componentName}] not found`);
      result = this.#mergeIndexDefinitions(result, component.template);
    }
    if (template?.template) result = this.#mergeIndexDefinitions(result, template.template);
    return this.#mergeIndexDefinitions(result, request);
  }

  async createIndex(name: string, definition: IndexDefinition = {}): Promise<IndexMetadata> {
    assertIndexName(name);
    return this.#mutex.runExclusive(async () => {
      if (this.#resourceNameExists(name)) throw conflict("resource_already_exists_exception", `index [${name}] already exists`);
      const resolved = this.#templateDefinition(name, definition);
      const aliases = clone(resolved.aliases ?? {});
      this.#assertIndexAliasesAvailable(name, aliases);
      const metadata: IndexMetadata = {
        name,
        uuid: randomUUID(),
        createdAt: new Date().toISOString(),
        state: "open",
        settings: indexSettingsWithDefaults(resolved.settings, "data_content"),
        mappings: clone(resolved.mappings ?? { dynamic: true, properties: {} }),
        aliases,
      };
      validateCompletionContextMappings(metadata.mappings);
      validateSemanticTextMappings(metadata.mappings);
      validateSparseVectorMappings(metadata.mappings);
      validateTokenCountMappings(metadata.mappings);
      validateRankVectorMappings(metadata.mappings);
      this.#assertRankVectorsLicense(metadata.mappings);
      validateParentJoinMappings(metadata.mappings, metadata.settings);
      primaryShardCount(metadata);
      const event: StoreEvent = { type: "create-index", metadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(metadata);
    });
  }

  async createCcrFollowerIndex(
    name: string,
    definition: IndexDefinition,
    follower: CcrFollowerRecord,
  ): Promise<IndexMetadata> {
    assertIndexName(name);
    return this.#mutex.runExclusive(async () => {
      if (this.#resourceNameExists(name)) throw conflict("resource_already_exists_exception", `index [${name}] already exists`);
      let dataStream: DataStreamMetadata | undefined;
      if (follower.dataStreamName) {
        const dataStreamName = follower.dataStreamName;
        assertDataStreamName(dataStreamName);
        const existing = this.#dataStreams.get(dataStreamName);
        const owner = [...this.#dataStreams.values()].find((stream) => stream.indices.includes(name));
        if (owner) throw badRequest(`index [${name}] is already a backing index of data stream [${owner.name}]`);
        if (existing && existing.replicated !== true) {
          throw badRequest(`data stream [${dataStreamName}] is no longer marked as replicated`);
        }
        if (existing?.indices.includes(name)) {
          throw badRequest(`index [${name}] is already a backing index of data stream [${dataStreamName}]`);
        }

        const generationSuffix = /-(\d+)$/.exec(name);
        const requestedGeneration = generationSuffix ? Number(generationSuffix[1]) : undefined;
        const validGeneration = requestedGeneration !== undefined && Number.isSafeInteger(requestedGeneration) && requestedGeneration > 0
          ? requestedGeneration
          : undefined;
        if (existing) {
          const indices = [...existing.indices, name];
          const currentGenerationPrefix = `.ds-${dataStreamName}`;
          indices.sort((left, right) => {
            const leftPartition = left.includes(currentGenerationPrefix) ? 1 : -1;
            const rightPartition = right.includes(currentGenerationPrefix) ? 1 : -1;
            if (leftPartition !== rightPartition) return leftPartition - rightPartition;
            const leftPosition = left.indexOf(".ds-");
            const rightPosition = right.indexOf(".ds-");
            const leftKey = leftPosition >= 0 ? left.slice(leftPosition) : left;
            const rightKey = rightPosition >= 0 ? right.slice(rightPosition) : right;
            return leftKey.localeCompare(rightKey);
          });
          dataStream = {
            ...clone(existing),
            generation: Math.max(existing.generation, validGeneration ?? existing.generation + 1),
            indices,
            replicated: true,
          };
        } else {
          if (this.#resourceNameExists(dataStreamName)) {
            throw conflict("resource_already_exists_exception", `[${dataStreamName}] already exists`);
          }
          const match = this.#matchingIndexTemplate(dataStreamName);
          const template = match?.[1];
          const streamConfig = template?.data_stream;
          const streamDefinition = streamConfig ? this.#templateDefinition(dataStreamName, {}) : {};
          if (streamDefinition.lifecycle) validateDataStreamLifecycle(streamDefinition.lifecycle);
          const configuredTimestamp = streamConfig?.timestamp_field;
          const timestampField = typeof configuredTimestamp === "string"
            ? configuredTimestamp
            : configuredTimestamp && typeof configuredTimestamp === "object" && "name" in configuredTimestamp
              ? String((configuredTimestamp as { name: unknown }).name)
              : "@timestamp";
          const aliases = clone(streamDefinition.aliases ?? {});
          this.#assertDataStreamAliasesAvailable(dataStreamName, aliases, name);
          dataStream = {
            name: dataStreamName,
            aliases,
            timestampField,
            generation: validGeneration ?? 1,
            indices: [name],
            createdAt: new Date().toISOString(),
            templateName: match?.[0] ?? "",
            hidden: streamConfig?.hidden === true,
            allowCustomRouting: streamConfig?.allow_custom_routing === true,
            settingsOverride: {},
            mappingsOverride: {},
            options: {},
            replicated: true,
            ...(streamDefinition.lifecycle ? { lifecycle: clone(streamDefinition.lifecycle) } : {}),
          };
        }
      }
      const resolved = this.#templateDefinition(name, definition);
      const aliases = clone(resolved.aliases ?? {});
      this.#assertIndexAliasesAvailable(name, aliases);
      const settings = {
        ...(resolved.settings ?? {}),
        ...(dataStream ? { "index.hidden": true } : {}),
        "index.blocks.write": true,
      };
      const metadata: IndexMetadata = {
        name,
        uuid: randomUUID(),
        createdAt: new Date().toISOString(),
        state: "open",
        settings: indexSettingsWithDefaults(settings, dataStream ? "data_hot" : "data_content"),
        mappings: clone(resolved.mappings ?? { dynamic: true, properties: {} }),
        aliases,
      };
      validateTokenCountMappings(metadata.mappings);
      validateRankVectorMappings(metadata.mappings);
      this.#assertRankVectorsLicense(metadata.mappings);
      validateParentJoinMappings(metadata.mappings, metadata.settings);
      if (dataStream) {
        const timestampMapping = mappingAtPath(metadata.mappings, dataStream.timestampField).mapping;
        if (timestampMapping?.type !== "date" && timestampMapping?.type !== "date_nanos") {
          throw badRequest(`index [${name}] must map [${dataStream.timestampField}] as [date] or [date_nanos]`);
        }
      }
      primaryShardCount(metadata);
      const followerRecord = { ...clone(follower), followerIndex: name };
      const event: StoreEvent = {
        type: "create-ccr-follower-index",
        metadata,
        follower: followerRecord,
        ...(dataStream ? { dataStream } : {}),
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(metadata);
    });
  }

  async deleteIndex(name: string): Promise<void> {
    return this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(name);
      if (!state) throw notFound("index_not_found_exception", `no such index [${name}]`);
      this.#assertIndexMetadataMutable(state.metadata);
      if ([...this.#dataStreams.values()].some((stream) => stream.indices.includes(name))) {
        throw badRequest(`cannot delete backing index [${name}] directly; delete its data stream instead`);
      }
      const metadata = state.metadata;
      const event: StoreEvent = { type: "delete-index", index: name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      await this.#shardDataStore.deleteIndex(metadata);
    });
  }

  async closeIndex(name: string): Promise<void> {
    await this.#setIndexState(name, "closed");
  }

  async openIndex(name: string): Promise<void> {
    await this.#setIndexState(name, "open");
  }

  async #setIndexState(name: string, state: "open" | "closed"): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#indices.get(name);
      if (!current) throw notFound("index_not_found_exception", `no such index [${name}]`);
      if (current.metadata.state === state) return;
      this.#assertIndexMetadataMutable(current.metadata);
      const metadata: IndexMetadata = { ...current.metadata, state };
      const event: StoreEvent = { type: "update-index-metadata", metadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  #assertDiskBbqLicense(mappings: Record<string, unknown>): void {
    if (diskBbqVectorFields(mappings).length === 0) return;
    if (!diskBbqLicenseAvailable(this.#licenseState)) {
      throw new ApiError(403, "security_exception", "current license is non-compliant for [bbq_disk]");
    }
  }

  #assertRankVectorsLicense(mappings: Record<string, unknown>): void {
    if (rankVectorFields(mappings).length === 0) return;
    if (!rankVectorsLicenseAvailable(this.#licenseState)) {
      throw new ApiError(403, "security_exception", "current license is non-compliant for [rank_vectors]");
    }
  }

  #assertRankVectorsSearchLicense(states: IndexState[], request: SearchRequest): void {
    if (rankVectorsLicenseAvailable(this.#licenseState)) return;
    const usesMaxSim = (value: unknown): boolean => {
      if (typeof value === "string") return /\bmaxSim(?:DotProduct|InvHamming)\s*\(/u.test(value);
      if (Array.isArray(value)) return value.some(usesMaxSim);
      if (!value || typeof value !== "object") return false;
      const record = value as Record<string, unknown>;
      if (typeof record.id === "string") {
        const stored = this.#storedScripts.get(record.id);
        if (typeof stored?.source === "string" && /\bmaxSim(?:DotProduct|InvHamming)\s*\(/u.test(stored.source)) return true;
      }
      return Object.values(record).some(usesMaxSim);
    };
    if (!usesMaxSim(request)) return;
    for (const state of states) {
      if (rankVectorFields(state.metadata.mappings).length > 0) {
        throw new ApiError(403, "security_exception", "current license is non-compliant for [rank_vectors]");
      }
    }
  }

  #assertDiskBbqSearchLicense(states: IndexState[], request: SearchRequest): void {
    const fields = knnFieldsInRequest(request);
    if (fields.length === 0) return;
    for (const state of states) {
      if (fields.some((field) => {
        const mapping = mappingAtPath(state.metadata.mappings, field);
        const fieldMapping = mapping.mapping;
        const indexOptions = objectRecord(fieldMapping?.index_options);
        return fieldMapping?.type === "dense_vector" && fieldMapping.index !== false && indexOptions?.type === "bbq_disk";
      })) this.#assertDiskBbqLicense(state.metadata.mappings);
    }
  }

  #assertIndexOpen(state: IndexState): void {
    if (state.metadata.state === "closed") throw new ApiError(400, "index_closed_exception", `index [${state.metadata.name}] is closed`);
  }

  #throwIndexBlock(metadata: IndexMetadata, blockId: number, operation: "read" | "write" | "metadata"): never {
    throw new ApiError(403, "cluster_block_exception", `index [${metadata.name}] blocked by: [${blockId}/index ${operation} (api)]`);
  }

  #assertIndexReadable(state: IndexState): void {
    this.#assertIndexOpen(state);
    if (settingEnabled(state.metadata.settings, "index.blocks.read")) this.#throwIndexBlock(state.metadata, 7, "read");
  }

  #assertIndexWritable(state: IndexState, allowDelete = false): void {
    this.#assertIndexOpen(state);
    if (this.#ccrFollowers.has(state.metadata.name)) {
      throw new ApiError(403, "index_not_following_exception", `cannot write to follower index [${state.metadata.name}]`);
    }
    if (settingEnabled(state.metadata.settings, "index.blocks.write")
      || settingEnabled(state.metadata.settings, "index.blocks.read_only")) {
      this.#throwIndexBlock(state.metadata, 8, "write");
    }
    if (!allowDelete && settingEnabled(state.metadata.settings, "index.blocks.read_only_allow_delete")) {
      throw new ApiError(429, "cluster_block_exception", `index [${state.metadata.name}] blocked by: [12/index read-only / allow delete (api)]`);
    }
  }

  #assertIndexMetadataReadable(metadata: IndexMetadata): void {
    if (settingEnabled(metadata.settings, "index.blocks.metadata")) this.#throwIndexBlock(metadata, 9, "metadata");
  }

  #assertIndexMetadataMutable(metadata: IndexMetadata): void {
    if (settingEnabled(metadata.settings, "index.blocks.metadata")
      || settingEnabled(metadata.settings, "index.blocks.read_only")) {
      this.#throwIndexBlock(metadata, 9, "metadata");
    }
  }

  async updateIndexBlock(
    patterns: string,
    block: "metadata" | "read" | "read_only" | "write",
    enabled: boolean,
    allowNoIndices = true,
  ): Promise<string[]> {
    return this.#mutex.runExclusive(async () => {
      const requested = this.listIndices(patterns);
      if (!allowNoIndices && requested.length === 0) throw notFound("index_not_found_exception", `no indices match [${patterns}]`);
      for (const metadata of requested) {
        const updated: IndexMetadata = {
          ...metadata,
          settings: { ...metadata.settings, [`index.blocks.${block}`]: enabled },
        };
        const event: StoreEvent = { type: "update-index-metadata", metadata: updated };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return requested.map((metadata) => metadata.name);
    });
  }

  async transformIndex(
    operation: IndexTransform,
    sourceName: string,
    targetName: string,
    settings: Record<string, unknown> = {},
    aliases: Record<string, unknown> = {},
  ): Promise<IndexMetadata> {
    assertIndexName(targetName);
    return this.#mutex.runExclusive(async () => {
      const source = this.#indices.get(sourceName);
      if (!source) throw notFound("index_not_found_exception", `no such index [${sourceName}]`);
      this.#assertIndexMetadataReadable(source.metadata);
      this.#assertIndexReadable(source);
      const pastTense = operation === "clone" ? "cloned" : operation === "shrink" ? "shrunk" : "split";
      if (!settingEnabled(source.metadata.settings, "index.blocks.write")
        && !settingEnabled(source.metadata.settings, "index.blocks.read_only")) {
        throw badRequest(`index [${sourceName}] must be read-only before it can be ${pastTense}`);
      }
      if ([...this.#dataStreams.values()].some((stream) => stream.indices.at(-1) === sourceName)) {
        throw badRequest(`current write index [${sourceName}] of a data stream cannot be ${pastTense}`);
      }
      if (this.#resourceNameExists(targetName)) {
        throw conflict("resource_already_exists_exception", `index [${targetName}] already exists`);
      }

      const sourceShardCount = primaryShardCount(source.metadata);
      const sourceRoutingShardCount = Number(
        getSetting(source.metadata.settings, "index.number_of_routing_shards") ?? sourceShardCount,
      );
      const targetSettings = flattenSettings(source.metadata.settings);
      if (operation === "clone") {
        delete targetSettings["index.number_of_replicas"];
        delete targetSettings["index.auto_expand_replicas"];
      }
      for (const [name, value] of Object.entries(flattenSettings(settings))) {
        if (value === null) delete targetSettings[name];
        else targetSettings[name] = clone(value);
      }

      const requestedRoutingShardCount = getSetting(targetSettings, "index.number_of_routing_shards");
      if (requestedRoutingShardCount !== undefined && Number(requestedRoutingShardCount) !== sourceRoutingShardCount) {
        throw badRequest(`target index must preserve [index.number_of_routing_shards] at [${sourceRoutingShardCount}]`);
      }

      const requestedShardCount = getSetting(targetSettings, "index.number_of_shards");
      if (operation !== "clone" && requestedShardCount === undefined) {
        throw badRequest(`${operation} target settings must specify [index.number_of_shards]`);
      }
      const targetDefinition = this.#makeIndexMetadata(targetName, {
        settings: {
          ...targetSettings,
          ...(operation !== "clone" ? { "index.number_of_routing_shards": sourceRoutingShardCount } : {}),
        },
        mappings: clone(source.metadata.mappings),
        aliases: clone(aliases),
      });
      const targetShardCount = primaryShardCount(targetDefinition);
      const targetRoutingShardCount = Number(
        getSetting(targetDefinition.settings, "index.number_of_routing_shards") ?? targetShardCount,
      );
      if (targetRoutingShardCount !== sourceRoutingShardCount) {
        throw badRequest(`target index must preserve [index.number_of_routing_shards] at [${sourceRoutingShardCount}]`);
      }
      if (operation === "clone" && targetShardCount !== sourceShardCount) {
        throw badRequest(`clone target must have the same number of primary shards as source index [${sourceName}]`);
      }
      if (operation === "split" && (targetShardCount <= sourceShardCount
        || targetShardCount % sourceShardCount !== 0
        || sourceRoutingShardCount % targetShardCount !== 0)) {
        throw badRequest(`split target shard count [${targetShardCount}] must be a multiple of [${sourceShardCount}] and a divisor of [${sourceRoutingShardCount}]`);
      }
      if (operation === "shrink" && (targetShardCount >= sourceShardCount || sourceShardCount % targetShardCount !== 0)) {
        throw badRequest(`shrink target shard count [${targetShardCount}] must be a factor of source shard count [${sourceShardCount}]`);
      }
      this.#assertIndexAliasesAvailable(targetName, targetDefinition.aliases);

      const documents = documentsForIndex(source);
      let targetCreated = false;
      try {
        const createEvent: StoreEvent = { type: "create-index", metadata: targetDefinition };
        await this.#eventLog.append(createEvent);
        this.#applyEvent(createEvent);
        targetCreated = true;
        for (const document of documents) {
          await this.#putDocumentUnlocked(targetName, document.id, document.source, {
            ...(document.routing === undefined ? {} : { routing: document.routing }),
          }, {
            version: document.version,
            indexedAt: document.indexedAt,
            ...(document.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: document.sourceNumberTokens }),
          });
        }
        return clone(targetDefinition);
      } catch (error) {
        if (targetCreated) {
          try {
            const deleteEvent: StoreEvent = { type: "delete-index", index: targetName };
            await this.#eventLog.append(deleteEvent);
            this.#applyEvent(deleteEvent);
            await this.#shardDataStore.deleteIndex(targetDefinition);
          } catch {
            // Keep the original transformation error if cleanup also fails.
          }
        }
        throw error;
      }
    });
  }

  getIndex(name: string): IndexMetadata {
    const state = this.#indices.get(name);
    if (!state) throw notFound("index_not_found_exception", `no such index [${name}]`);
    return clone(state.metadata);
  }

  async listDanglingIndexMetadata(): Promise<IndexMetadata[]> {
    const activeUuids = new Set([...this.#indices.values()].map((state) => state.metadata.uuid ?? state.metadata.name));
    const storedUuids = await this.#shardDataStore.storedIndexUuids();
    return storedUuids.flatMap((uuid) => {
      if (activeUuids.has(uuid)) return [];
      const metadata = this.#indexMetadataHistory.get(uuid);
      return metadata ? [clone(metadata)] : [];
    }).sort((left, right) => left.name.localeCompare(right.name) || (left.uuid ?? left.name).localeCompare(right.uuid ?? right.name));
  }

  async importDanglingIndex(indexUuid: string): Promise<IndexMetadata> {
    return this.#mutex.runExclusive(async () => {
      const metadata = (await this.listDanglingIndexMetadata())
        .find((candidate) => (candidate.uuid ?? candidate.name) === indexUuid);
      if (!metadata) throw notFound("dangling_index_not_found_exception", `dangling index [${indexUuid}] not found`);
      if (this.#resourceNameExists(metadata.name)) {
        throw conflict("resource_already_exists_exception", `index [${metadata.name}] already exists`);
      }
      this.#assertIndexAliasesAvailable(metadata.name, metadata.aliases);
      await this.#shardDataStore.validateIndexData(metadata);
      const event: StoreEvent = { type: "import-dangling-index", metadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      await this.#loadShardData(metadata);
      return clone(metadata);
    });
  }

  async deleteDanglingIndex(indexUuid: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const metadata = (await this.listDanglingIndexMetadata())
        .find((candidate) => (candidate.uuid ?? candidate.name) === indexUuid);
      if (!metadata) throw notFound("dangling_index_not_found_exception", `dangling index [${indexUuid}] not found`);
      await this.#shardDataStore.deleteIndex(metadata);
    });
  }

  #fieldUsageTracker(metadata: IndexMetadata, shardId: number) {
    const key = `${metadata.uuid ?? metadata.name}\u0000${shardId}`;
    let tracker = this.#fieldUsageByShard.get(key);
    if (!tracker) {
      tracker = { trackingId: randomUUID(), trackingStartedAtMillis: Date.now(), fields: new Map() };
      this.#fieldUsageByShard.set(key, tracker);
    }
    return tracker;
  }

  #recordSearchFieldUsage(indices: SearchIndexState[], request: SearchRequest): void {
    for (const index of indices) {
      const accesses = searchFieldUsage(index, request);
      if (accesses.size === 0) continue;
      const tracker = this.#fieldUsageTracker(index.metadata, index.shardId);
      for (const [field, structures] of accesses) {
        let counter = tracker.fields.get(field);
        if (!counter) {
          counter = emptyFieldUsageCounter();
          tracker.fields.set(field, counter);
        }
        incrementFieldUsageCounter(counter, structures);
      }
    }
  }

  #recordSearchAggregationUsage(indices: SearchIndexState[], request: SearchRequest): void {
    recordAggregationUsage(this.#aggregationUsage, indices, request);
  }

  getAggregationUsageStats(): Record<string, Record<string, number>> {
    return aggregationUsageResponse(this.#aggregationUsage);
  }

  getFieldUsageStats(indexNames: string[], nodeId: string, fieldSelector?: string): {
    _shards: { total: number; successful: number; failed: number };
    indices: Record<string, { shards: Array<{
      tracking_id: string;
      tracking_started_at_millis: number;
      routing: { state: string; primary: boolean; node: string; relocating_node: null };
      stats: { all_fields: ReturnType<typeof sumFieldUsageCounters>; fields: Record<string, FieldUsageCounter> };
    }> }>;
  } {
    const selectedFields = fieldSelector?.split(",").map((field) => field.trim()).filter(Boolean);
    const indices: Record<string, { shards: Array<{
      tracking_id: string;
      tracking_started_at_millis: number;
      routing: { state: string; primary: boolean; node: string; relocating_node: null };
      stats: { all_fields: ReturnType<typeof sumFieldUsageCounters>; fields: Record<string, FieldUsageCounter> };
    }> }> = {};
    let shardCount = 0;
    for (const name of [...new Set(indexNames)]) {
      const state = this.#indices.get(name);
      if (!state) continue;
      const shards = state.shards.map((shard) => {
        const tracker = this.#fieldUsageTracker(state.metadata, shard.id);
        const fields = Object.fromEntries([...tracker.fields.entries()]
          .filter(([field]) => !selectedFields?.length || selectedFields.some((pattern) => wildcardMatch(pattern, field)))
          .sort(([left], [right]) => left.localeCompare(right)));
        shardCount += 1;
        return {
          tracking_id: tracker.trackingId,
          tracking_started_at_millis: tracker.trackingStartedAtMillis,
          routing: { state: "STARTED", primary: true, node: nodeId, relocating_node: null },
          stats: { all_fields: sumFieldUsageCounters(Object.values(fields)), fields },
        };
      });
      indices[name] = { shards };
    }
    return { _shards: { total: shardCount, successful: shardCount, failed: 0 }, indices };
  }

  getGlobalCheckpoints(indexName: string): number[] {
    const targets = this.#readIndexNames(indexName);
    if (targets.length !== 1) {
      throw badRequest(`index [${indexName}] must resolve to a single index to read global checkpoints`);
    }
    const state = this.#indices.get(targets[0]!);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    return state.shards.map((shard) => shard.nextSeqNo - 1);
  }

  getRetentionLeaseStats(indexName: string): Array<{
    shardId: number;
    primaryTerm: number;
    version: number;
    leases: CcrRetentionLeaseRecord[];
  }> {
    const state = this.#indices.get(indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    return state.shards.map((shard) => ({
      shardId: shard.id,
      primaryTerm: shard.primaryTerm,
      version: shard.retentionLeasesVersion,
      leases: [...shard.retentionLeases.values()].map(clone).sort((left, right) => left.id.localeCompare(right.id)),
    }));
  }

  getCcrShardChanges(request: CcrShardChangesRequest): CcrShardChangesResponse {
    const state = this.#indices.get(request.indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${request.indexName}]`);
    const indexUuid = state.metadata.uuid ?? state.metadata.name;
    if (indexUuid !== request.indexUuid) {
      throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader index [${request.indexName}] was recreated with a different UUID`);
    }
    const shard = state.shards[request.shardId];
    if (!shard) throw badRequest(`index [${request.indexName}] has no primary shard [${request.shardId}]`);
    if (request.historyUuid !== `${indexUuid}-${request.shardId}`) {
      throw conflict("ccr_leader_history_uuid_mismatch_exception", `leader shard [${request.indexName}][${request.shardId}] has a different history UUID`);
    }
    if (!Number.isSafeInteger(request.fromSeqNo) || request.fromSeqNo < 0
      || !Number.isSafeInteger(request.maxOperationCount) || request.maxOperationCount < 0
      || request.maxOperationCount > 100_000
      || request.maxBatchSizeBytes !== undefined
        && (!Number.isSafeInteger(request.maxBatchSizeBytes) || request.maxBatchSizeBytes < 1)) {
      throw badRequest("CCR shard changes request contains invalid sequence or batch limits");
    }
    const maxBatchSizeBytes = request.maxBatchSizeBytes ?? 32 * 1024 * 1024;
    const globalCheckpoint = shard.nextSeqNo - 1;
    const history = this.#shardDataStore.readCcrHistory(state.metadata, request.shardId);
    if (request.fromSeqNo < history.floor) {
      throw notFound(
        "resource_not_found_exception",
        `operations from sequence number [${request.fromSeqNo}] are no longer available for shard [${request.indexName}][${request.shardId}]`,
      );
    }
    const maxSeqNo = globalCheckpoint;
    const toSeqNo = request.maxOperationCount === 0
      ? request.fromSeqNo - 1
      : Math.min(globalCheckpoint, request.fromSeqNo + request.maxOperationCount - 1);
    const operations: CcrTranslogOperation[] = [];
    let operationBytes = 0;
    if (request.maxOperationCount > 0 && toSeqNo >= request.fromSeqNo) {
      for (const event of history.events) {
        let operation: CcrTranslogOperation | undefined;
        let sequenceNumber = -1;
        if (event.type === "put-document" && event.index === request.indexName
          && (event.document.shardId ?? shardForDocument(state.metadata, event.document.id, event.document.routing)) === request.shardId) {
          sequenceNumber = event.document.seqNo;
          operation = {
            type: "index",
            id: event.document.id,
            source: clone(event.document.source),
            seqNo: event.document.seqNo,
            primaryTerm: event.document.primaryTerm,
            version: event.document.version,
            autoGeneratedIdTimestamp: -1,
            ...(event.document.routing === undefined ? {} : { routing: event.document.routing }),
          };
        } else if (event.type === "delete-document" && event.index === request.indexName
          && (event.shardId ?? shardFor(state, event.id).id) === request.shardId) {
          sequenceNumber = event.seqNo;
          operation = {
            type: "delete",
            id: event.id,
            seqNo: event.seqNo,
            primaryTerm: event.primaryTerm ?? shard.primaryTerm,
            version: 1,
          };
        } else if (event.type === "advance-shard-sequence" && event.index === request.indexName
          && event.shardId === request.shardId) {
          sequenceNumber = event.seqNo;
          operation = {
            type: "noop",
            seqNo: event.seqNo,
            primaryTerm: event.primaryTerm,
            reason: "sequence advanced",
          };
        }
        if (!operation || sequenceNumber < request.fromSeqNo || sequenceNumber > toSeqNo) continue;
        const nextBytes = Buffer.byteLength(JSON.stringify(operation), "utf8");
        operations.push(operation);
        operationBytes += nextBytes;
        if (operationBytes > maxBatchSizeBytes) break;
      }
    }
    return {
      mappingVersion: state.metadata.mappingVersion ?? 1,
      settingsVersion: state.metadata.settingsVersion ?? 1,
      aliasesVersion: state.metadata.aliasesVersion ?? 1,
      globalCheckpoint,
      maxSeqNo,
      maxSeqNoOfUpdatesOrDeletes: maxSeqNo,
      operations,
      tookInMillis: 0,
    };
  }

  async addCcrRetentionLease(
    indexName: string,
    shardId: number,
    id: string,
    retainingSequenceNumber: number,
    source = "ccr",
  ): Promise<void> {
    await this.#writeCcrRetentionLease(indexName, shardId, id, retainingSequenceNumber, source, "add");
  }

  async renewCcrRetentionLease(
    indexName: string,
    shardId: number,
    id: string,
    retainingSequenceNumber: number,
    source = "ccr",
  ): Promise<void> {
    await this.#writeCcrRetentionLease(indexName, shardId, id, retainingSequenceNumber, source, "renew");
  }

  async removeCcrRetentionLease(indexName: string, shardId: number, id: string): Promise<boolean> {
    return this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      const shard = state.shards[shardId];
      if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);
      if (!shard.retentionLeases.has(id)) return false;
      const event: StoreEvent = { type: "delete-ccr-retention-lease", index: indexName, shardId, id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      await this.#syncCcrHistoryRetention(state, shard);
      return true;
    });
  }

  async forgetCcrFollowerRetentionLeases(indexName: string, id: string): Promise<{
    total: number;
    successful: number;
    failed: number;
    failures: Array<{ shard: number; reason: { type: string; reason: string } }>;
  }> {
    return this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      this.#assertIndexOpen(state);
      let successful = 0;
      const failures: Array<{ shard: number; reason: { type: string; reason: string } }> = [];
      for (const shard of state.shards) {
        if (!shard.retentionLeases.has(id)) {
          failures.push({
            shard: shard.id,
            reason: {
              type: "retention_lease_not_found_exception",
              reason: `retention lease with ID [${id}] not found on shard [${indexName}][${shard.id}]`,
            },
          });
          continue;
        }
        const event: StoreEvent = { type: "delete-ccr-retention-lease", index: indexName, shardId: shard.id, id };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
        await this.#syncCcrHistoryRetention(state, shard);
        successful += 1;
      }
      return { total: state.shards.length, successful, failed: failures.length, failures };
    });
  }

  async #writeCcrRetentionLease(
    indexName: string,
    shardId: number,
    id: string,
    retainingSequenceNumber: number,
    source: string,
    operation: "add" | "renew",
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      this.#assertIndexOpen(state);
      const shard = state.shards[shardId];
      if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);
      if (id.length === 0) throw badRequest("retention lease ID must not be empty");
      if (source.length === 0) throw badRequest("retention lease source must not be empty");
      if (!Number.isSafeInteger(retainingSequenceNumber) || retainingSequenceNumber < -1) {
        throw badRequest("retention lease retaining sequence number must be -1 or a non-negative safe integer");
      }
      const existing = shard.retentionLeases.get(id);
      if (operation === "add" && existing) {
        throw conflict("retention_lease_already_exists_exception", `retention lease with ID [${id}] already exists`);
      }
      if (operation === "renew" && !existing) {
        throw notFound("retention_lease_not_found_exception", `retention lease with ID [${id}] not found`);
      }
      const nextSequenceNumber = retainingSequenceNumber === -1 ? 0 : retainingSequenceNumber;
      if (existing && nextSequenceNumber < existing.retainingSequenceNumber) {
        throw conflict(
          "retention_lease_invalid_retaining_seq_no_exception",
          `retention lease [${id}] cannot move backwards from [${existing.retainingSequenceNumber}] to [${nextSequenceNumber}]`,
        );
      }
      if (nextSequenceNumber > shard.nextSeqNo) {
        throw conflict(
          "retention_lease_invalid_retaining_seq_no_exception",
          `retention lease [${id}] retaining sequence number [${nextSequenceNumber}] is ahead of shard checkpoint [${shard.nextSeqNo - 1}]`,
        );
      }
      const lease: CcrRetentionLeaseRecord = {
        id,
        retainingSequenceNumber: nextSequenceNumber,
        timestamp: Date.now(),
        source,
      };
      const event: StoreEvent = { type: "put-ccr-retention-lease", index: indexName, shardId, lease };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      await this.#syncCcrHistoryRetention(state, shard);
    });
  }

  assertIndexMetadataReadable(name: string): void {
    const state = this.#indices.get(name);
    if (!state) throw notFound("index_not_found_exception", `no such index [${name}]`);
    this.#assertIndexMetadataReadable(state.metadata);
  }

  documentWriteShard(indexName: string, id: string, routing?: string, existingDocument = false): { index: string; shardId: number } | undefined {
    if (existingDocument) {
      const targets = this.#readIndexNames(indexName);
      for (const target of targets) {
        const state = this.#indices.get(target);
        if (!state) continue;
        const shard = shardFor(state, id, routing);
        if (shard.documents.has(id)) return { index: target, shardId: shard.id };
      }
      return undefined;
    }
    const target = this.#writeIndexName(indexName);
    if (!target) return undefined;
    const state = this.#indices.get(target);
    if (!state) return undefined;
    return { index: target, shardId: shardFor(state, id, routing).id };
  }

  documentReadShards(indexName: string, id: string, routing?: string): Array<{ index: string; shardId: number }> {
    return this.#readIndexNames(indexName).map((target) => {
      const state = this.#indices.get(target);
      if (!state) throw notFound("index_not_found_exception", `no such index [${target}]`);
      this.#assertIndexReadable(state);
      return { index: target, shardId: shardFor(state, id, routing).id };
    });
  }

  getMappings(patterns?: string, options?: ResolveIndexOptions): Record<string, unknown> {
    return Object.fromEntries(this.listReadableIndices(patterns, "view_index_metadata", options).map((metadata) => {
      this.#assertIndexMetadataReadable(metadata);
      return [metadata.name, { mappings: clone(metadata.mappings) }];
    }));
  }

  getAliases(patterns?: string, aliasFilter?: string): Record<string, unknown> {
    const aliasPatterns = aliasFilter?.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const results = new Map<string, Record<string, unknown>>();
    for (const metadata of this.listIndices(patterns)) {
      this.#assertIndexMetadataReadable(metadata);
      const aliases = Object.fromEntries(Object.entries(metadata.aliases).filter(([name]) => !aliasPatterns?.length
        || aliasPatterns.some((pattern) => wildcardMatch(pattern, name))));
      if (!aliasPatterns?.length || Object.keys(aliases).length > 0) results.set(metadata.name, { aliases });
    }
    for (const stream of this.getDataStreams(patterns, { allowNoMatch: true })) {
      const aliases = Object.fromEntries(Object.entries(stream.aliases ?? {}).filter(([name]) => !aliasPatterns?.length
        || aliasPatterns.some((pattern) => wildcardMatch(pattern, name))));
      if (!aliasPatterns?.length || Object.keys(aliases).length > 0) results.set(stream.name, { aliases });
    }
    return Object.fromEntries(results);
  }

  async putMapping(patterns: string, mapping: Record<string, unknown>): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const requested = this.listIndices(patterns);
      if (requested.length === 0) throw notFound("index_not_found_exception", `no such index [${patterns}]`);
      for (const metadata of requested) {
        this.#assertIndexMetadataMutable(metadata);
        const mergedMappings = mergeRecords(metadata.mappings, mapping);
        const normalizedConstants = normalizeConstantKeywordMappings(mergedMappings);
        const defaultedVectors = normalizeDenseVectorIndexOptions(normalizedConstants.mappings, this.#licenseState);
        const updated: IndexMetadata = { ...metadata, mappings: defaultedVectors.mappings };
        validateConstantKeywordMappingUpdate(metadata.mappings, updated.mappings);
        validateCompletionContextMappings(updated.mappings);
        validateSemanticTextMappings(updated.mappings);
        validateSparseVectorMappings(updated.mappings);
        validateDenseVectorMappings(updated.mappings);
        validateTokenCountMappings(updated.mappings);
        validateRankVectorMappings(updated.mappings);
        this.#assertDiskBbqLicense(updated.mappings);
        this.#assertRankVectorsLicense(updated.mappings);
        validateParentJoinMappingUpdate(metadata.mappings, updated.mappings, updated.settings);
        const event: StoreEvent = { type: "update-index-metadata", metadata: updated };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
    });
  }

  getSettings(patterns?: string): Record<string, unknown> {
    return Object.fromEntries(this.listIndices(patterns).map((metadata) => {
      this.#assertIndexMetadataReadable(metadata);
      return [metadata.name, { settings: { index: clone(metadata.settings) } }];
    }));
  }

  shardCount(patterns?: string, options: ResolveIndexOptions = {}): number {
    return this.listIndices(patterns ?? "*", options).reduce((sum, metadata) => sum + primaryShardCount(metadata), 0);
  }

  async flush(patterns?: string, force = true, allowNoIndices = true): Promise<{ total: number; successful: number; failed: number }> {
    return this.#mutex.runExclusive(async () => {
      let indices: IndexMetadata[];
      try {
        indices = this.listIndices(patterns);
      } catch (error) {
        if (allowNoIndices && error instanceof ApiError && error.statusCode === 404) {
          return { total: 0, successful: 0, failed: 0 };
        }
        throw error;
      }
      let total = 0;
      let successful = 0;
      for (const metadata of indices) {
        const state = this.#indices.get(metadata.name);
        if (!state) continue;
        this.#assertIndexOpen(state);
        for (const shard of state.shards) {
          if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(metadata, shard.id))) continue;
          total += 1;
          const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), metadata.mappings,
            () => this.#queueVectorSegmentMerge(metadata.name, shard.id));
          const flushed = await this.#shardDataStore.flushShard(
            metadata,
            shard.id,
            shard.nextSeqNo,
            shard.primaryTerm,
            [...shard.documents.values()],
            force,
            false,
            vectorSnapshot.diskBbqVectors,
            vectorSnapshot.vectorSegments,
            luceneSegmentsForSnapshot(shard),
            shard.nextLuceneSegmentGeneration,
          );
          if (flushed) markLuceneSegmentsCommitted(shard);
          successful += 1;
        }
      }
      return { total, successful, failed: total - successful };
    });
  }

  async refresh(patterns?: string, allowNoIndices = true): Promise<{ total: number; successful: number; failed: number }> {
    return this.#mutex.runExclusive(async () => {
      let indices: IndexMetadata[];
      try {
        indices = this.listIndices(patterns);
      } catch (error) {
        if (allowNoIndices && error instanceof ApiError && error.statusCode === 404) {
          return { total: 0, successful: 0, failed: 0 };
        }
        throw error;
      }
      let total = 0;
      for (const metadata of indices) {
        const state = this.#indices.get(metadata.name);
        if (!state) continue;
        this.#assertIndexOpen(state);
        for (const shard of state.shards) {
          if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(metadata, shard.id))) continue;
          total += 1;
          if (sealVectorSegment(shard.invertedIndex, shard.documents.values(), state.metadata.mappings)) {
            this.#queueVectorSegmentMerge(metadata.name, shard.id);
          }
          sealActiveLuceneSegment(shard);
        }
      }
      return { total, successful: total, failed: 0 };
    });
  }

  async forceMerge(
    patterns?: string,
    maxNumSegments = -1,
    flush = true,
    allowNoIndices = true,
    onlyExpungeDeletes = false,
  ): Promise<{ total: number; successful: number; failed: number }> {
    if (!Number.isSafeInteger(maxNumSegments) || maxNumSegments < -1 || maxNumSegments === 0) {
      throw badRequest("[max_num_segments] must be [-1] or a positive integer");
    }
    if (onlyExpungeDeletes && maxNumSegments !== -1) {
      throw badRequest("cannot set [only_expunge_deletes] and [max_num_segments] at the same time");
    }
    return this.#mutex.runExclusive(async () => {
      let indices: IndexMetadata[];
      try {
        indices = this.listIndices(patterns);
      } catch (error) {
        if (allowNoIndices && error instanceof ApiError && error.statusCode === 404) {
          return { total: 0, successful: 0, failed: 0 };
        }
        throw error;
      }
      let total = 0;
      for (const metadata of indices) {
        const state = this.#indices.get(metadata.name);
        if (!state) continue;
        this.#assertIndexOpen(state);
        const mergePolicy = vectorSegmentMergePolicy(metadata.settings);
        for (const shard of state.shards) {
          if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(shardCopyKey(metadata, shard.id))) continue;
          total += 1;
          this.#detachInvertedIndex(shard);
          mergeVectorSegments(
            shard.invertedIndex,
            shard.documents.values(),
            metadata.mappings,
            maxNumSegments,
            onlyExpungeDeletes,
            mergePolicy.maxMergeAtOnceExplicit,
            mergePolicy.expungeDeletesAllowedPct,
          );
          mergeLuceneSegments(shard, maxNumSegments, onlyExpungeDeletes);
          if (flush) {
            const vectorSnapshot = prepareVectorShardSnapshot(shard.invertedIndex, shard.documents.values(), metadata.mappings,
              () => this.#queueVectorSegmentMerge(metadata.name, shard.id));
            const flushed = await this.#shardDataStore.flushShard(
              metadata,
              shard.id,
              shard.nextSeqNo,
              shard.primaryTerm,
              [...shard.documents.values()],
              true,
              false,
              vectorSnapshot.diskBbqVectors,
              vectorSnapshot.vectorSegments,
              luceneSegmentsForSnapshot(shard),
              shard.nextLuceneSegmentGeneration,
            );
            if (flushed) markLuceneSegmentsCommitted(shard);
          }
        }
      }
      return { total, successful: total, failed: 0 };
    });
  }

  searchShards(patterns?: string, routing?: string): Record<string, unknown> {
    const indices = this.listIndices(patterns);
    this.#authorizeIndexRead(patterns, indices);
    const shardGroups: Array<Array<Record<string, unknown>>> = [];
    const indexDetails: Record<string, Record<string, unknown>> = {};
    for (const metadata of indices) {
      const state = this.#indices.get(metadata.name);
      if (!state || state.metadata.state === "closed") continue;
      indexDetails[metadata.name] = {};
      for (const shard of shardsForIndex(state, routing)) {
        shardGroups.push([{
          index: metadata.name,
          node: "local",
          relocating_node: null,
          primary: true,
          shard: shard.id,
          state: "STARTED",
          allocation_id: { id: `${metadata.uuid ?? metadata.name}-primary-${shard.id}` },
          relocation_failure_info: { failed_attempts: 0 },
        }]);
      }
    }
    return { nodes: {}, shards: shardGroups, indices: indexDetails };
  }

  writeShardStats(indexName: string, activeDataNodes = 1): { total: number; successful: number; failed: number } {
    const metadata = this.getIndex(indexName);
    const configuredCopies = 1 + replicaCount(metadata, activeDataNodes);
    const activeCopies = Math.min(configuredCopies, Math.max(0, activeDataNodes));
    return { total: activeCopies, successful: activeCopies, failed: 0 };
  }

  async putSettings(
    patterns: string,
    settings: Record<string, unknown>,
    options: { preserveExisting?: boolean } = {},
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const normalizedSettings = normalizeIndexSettingsUpdate(settings);
      if (getSetting(normalizedSettings, "index.mapping.exclude_source_vectors") !== undefined) {
        throw badRequest("index setting [index.mapping.exclude_source_vectors] can only be set at index creation");
      }
      validateTopMetricsMaxSize(normalizedSettings);
      validateIndexAllocationFilterSettings(normalizedSettings);
      validateIndexAllocationControlSettings(normalizedSettings);
      const requested = this.listIndices(patterns);
      if (requested.length === 0) throw notFound("index_not_found_exception", `no such index [${patterns}]`);
      for (const metadata of requested) {
        this.#assertIndexMetadataMutable(metadata);
        const indexSettings = options.preserveExisting
          ? indexSettingsMissingFromCurrent(metadata.settings, normalizedSettings)
          : normalizedSettings;
        if (Object.keys(indexSettings).length === 0) continue;
        const updated: IndexMetadata = { ...metadata, settings: mergeIndexSettingsUpdate(metadata.settings, indexSettings) };
        validateIndexAllocationControlSettings(updated.settings);
        validateTopMetricsMaxSize(updated.settings);
        validateIndexTierPreferenceSettings(updated.settings);
        validateVectorSegmentMergePolicySettings(updated.settings);
        validateParentJoinMappings(updated.mappings, updated.settings);
        const requestedShardCount = getSetting(indexSettings, "index.number_of_shards");
        if (requestedShardCount !== undefined && Number(requestedShardCount) !== primaryShardCount(metadata)) {
          throw badRequest(`primary shard count for index [${metadata.name}] cannot be changed after creation`);
        }
        const requestedFlushThreshold = getSetting(indexSettings, "index.translog.flush_threshold_size");
        if (requestedFlushThreshold !== undefined) byteSizeValue(requestedFlushThreshold, "index.translog.flush_threshold_size");
        const event: StoreEvent = { type: "update-index-metadata", metadata: updated };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
    });
  }

  async updateAliases(actions: AliasAction[]): Promise<Record<string, unknown>> {
    return this.#mutex.runExclusive(async () => {
      const workingIndices = new Map([...this.#indices.values()].map((state) => [state.metadata.name, clone(state.metadata)]));
      const workingStreams = new Map([...this.#dataStreams.values()].map((stream) => [stream.name, clone(stream)]));
      const removed = new Map<string, IndexMetadata>();
      const results: Array<Record<string, unknown>> = new Array(actions.length);
      let hasErrors = false;
      const order = actions.map((action, position) => ({ action, position }))
        .sort((left, right) => Number(right.action.action === "remove_index") - Number(left.action.action === "remove_index"));

      for (const { action, position } of order) {
        const indexCopy = new Map([...workingIndices].map(([name, metadata]) => [name, clone(metadata)]));
        const streamCopy = new Map([...workingStreams].map(([name, stream]) => [name, clone(stream)]));
        const removedCopy = new Map(removed);
        try {
          const resolved: string[] = [];
          const resolvedIndices: string[] = [];
          const resolvedStreams: string[] = [];
          for (const pattern of action.indices) {
            const trimmed = pattern.trim();
            if (!trimmed) throw badRequest("alias action requires a non-empty index expression");
            const wildcard = /[*?]/.test(trimmed) || trimmed === "_all";
            const matches = action.action === "remove_index"
              ? [...indexCopy.values()].filter((metadata) => trimmed === "_all" || wildcardMatch(trimmed, metadata.name))
              : [...indexCopy.values()].filter((metadata) => trimmed === "_all" || wildcardMatch(trimmed, metadata.name)
                || Object.keys(metadata.aliases).some((alias) => wildcardMatch(trimmed, alias)));
            const streamMatches = [...streamCopy.values()].filter((stream) => trimmed === "_all"
              || wildcardMatch(trimmed, stream.name)
              || (action.action !== "remove_index" && Object.keys(stream.aliases ?? {}).some((alias) => wildcardMatch(trimmed, alias))));
            if (action.action === "remove_index" && streamMatches.length > 0) {
              throw badRequest(`remove_index cannot target data stream [${streamMatches[0]!.name}]`);
            }
            if (matches.length > 0 && streamMatches.length > 0) {
              throw badRequest("wildcard alias actions cannot target both indices and data streams");
            }
            if (matches.length === 0 && streamMatches.length === 0 && !wildcard) {
              const isAlias = [...indexCopy.values()].some((metadata) => Object.hasOwn(metadata.aliases, trimmed));
              if (isAlias && action.action === "remove_index") throw badRequest(`remove_index cannot target alias [${trimmed}]`);
              throw notFound("index_not_found_exception", `no such index [${trimmed}]`);
            }
            for (const metadata of matches) {
              if (!resolvedIndices.includes(metadata.name)) resolvedIndices.push(metadata.name);
              if (!resolved.includes(metadata.name)) resolved.push(metadata.name);
            }
            for (const stream of streamMatches) {
              if (!resolvedStreams.includes(stream.name)) resolvedStreams.push(stream.name);
              if (!resolved.includes(stream.name)) resolved.push(stream.name);
            }
          }
          if (resolved.length === 0 && action.mustExist) {
            throw notFound("index_not_found_exception", `no indices match [${action.indices.join(",")}]`);
          }

          for (const name of resolvedIndices) {
            const metadata = indexCopy.get(name);
            if (metadata) this.#assertIndexMetadataMutable(metadata);
          }

          if (action.action === "remove_index") {
            for (const name of resolvedIndices) {
              const metadata = indexCopy.get(name);
              if (!metadata) continue;
              if ([...this.#dataStreams.values()].some((stream) => stream.indices.includes(name))) {
                throw badRequest(`cannot delete backing index [${name}] directly; delete its data stream instead`);
              }
              indexCopy.delete(name);
              removedCopy.set(name, metadata);
            }
          } else {
            if (action.aliases.length === 0) throw badRequest("alias action requires at least one alias");
            for (const alias of action.aliases) if (action.action === "add") assertIndexName(alias);
            if (resolvedStreams.length > 0) {
              const unsupported = Object.keys(action.options ?? {}).find((key) => !["is_hidden", "is_write_index"].includes(key));
              if (unsupported) throw badRequest(`data stream aliases do not support [${unsupported}]`);
              for (const key of ["is_hidden", "is_write_index"] as const) {
                if (action.options?.[key] !== undefined && typeof action.options[key] !== "boolean") {
                  throw badRequest(`data stream alias option [${key}] must be a boolean`);
                }
              }
            }
            for (const name of resolvedIndices) {
              const metadata = indexCopy.get(name)!;
              const aliases = clone(metadata.aliases);
              const aliasNames = action.action === "add"
                ? action.aliases
                : Object.keys(aliases).filter((alias) => action.aliases.some((pattern) => wildcardMatch(pattern, alias)));
              if (action.action === "remove" && aliasNames.length === 0 && action.mustExist) {
                throw notFound("aliases_not_found_exception", `aliases [${action.aliases.join(",")}] missing`);
              }
              for (const alias of aliasNames) {
                if (action.action === "add") {
                  if (alias === name || indexCopy.has(alias) || streamCopy.has(alias)) {
                    throw badRequest(`alias [${alias}] conflicts with an existing index or data stream`);
                  }
                  if ([...streamCopy.values()].some((stream) => Object.hasOwn(stream.aliases ?? {}, alias))) {
                    throw badRequest(`alias [${alias}] cannot point to both indices and data streams`);
                  }
                  aliases[alias] = clone(action.options ?? {});
                } else {
                  if (!Object.hasOwn(aliases, alias)) {
                    if (action.mustExist) throw notFound("aliases_not_found_exception", `aliases [${alias}] missing`);
                  } else delete aliases[alias];
                }
              }
              indexCopy.set(name, { ...metadata, aliases });
            }
            for (const name of resolvedStreams) {
              const stream = streamCopy.get(name)!;
              const aliases = clone(stream.aliases ?? {});
              const aliasNames = action.action === "add"
                ? action.aliases
                : Object.keys(aliases).filter((alias) => action.aliases.some((pattern) => wildcardMatch(pattern, alias)));
              if (action.action === "remove" && aliasNames.length === 0 && action.mustExist) {
                throw notFound("aliases_not_found_exception", `aliases [${action.aliases.join(",")}] missing`);
              }
              for (const alias of aliasNames) {
                if (action.action === "add") {
                  if (alias === name || indexCopy.has(alias) || streamCopy.has(alias)) {
                    throw badRequest(`alias [${alias}] conflicts with an existing index or data stream`);
                  }
                  if ([...indexCopy.values()].some((metadata) => Object.hasOwn(metadata.aliases, alias))) {
                    throw badRequest(`alias [${alias}] cannot point to both indices and data streams`);
                  }
                  aliases[alias] = clone(action.options ?? {});
                } else {
                  if (!Object.hasOwn(aliases, alias)) {
                    if (action.mustExist) throw notFound("aliases_not_found_exception", `aliases [${alias}] missing`);
                  } else delete aliases[alias];
                }
              }
              streamCopy.set(name, { ...stream, aliases });
            }
            if (action.action === "add") {
              for (const alias of action.aliases) {
                const indexWriters = [...indexCopy.values()].filter((metadata) =>
                  metadata.aliases[alias] !== null && typeof metadata.aliases[alias] === "object"
                  && (metadata.aliases[alias] as Record<string, unknown>).is_write_index === true);
                const streamWriters = [...streamCopy.values()].filter((stream) =>
                  stream.aliases[alias] !== null && typeof stream.aliases[alias] === "object"
                  && (stream.aliases[alias] as Record<string, unknown>).is_write_index === true);
                if (indexWriters.length > 0 && streamWriters.length > 0) {
                  throw badRequest(`alias [${alias}] cannot point to both indices and data streams`);
                }
                if (indexWriters.length + streamWriters.length > 1) {
                  throw badRequest(`alias [${alias}] can have only one write index or data stream`);
                }
              }
            }
          }
          workingIndices.clear();
          for (const [name, metadata] of indexCopy) workingIndices.set(name, metadata);
          workingStreams.clear();
          for (const [name, stream] of streamCopy) workingStreams.set(name, stream);
          removed.clear();
          for (const [name, metadata] of removedCopy) removed.set(name, metadata);
          results[position] = {
            action: {
              type: action.action,
              indices: resolved,
              aliases: action.action === "remove_index" ? [] : action.aliases,
            },
            status: 200,
          };
        } catch (error) {
          hasErrors = true;
          results[position] = {
            action: {
              type: action.action,
              indices: action.indices,
              aliases: action.action === "remove_index" ? [] : action.aliases,
            },
            status: error instanceof ApiError ? error.statusCode : 500,
            error: error instanceof ApiError
              ? { type: error.type, reason: error.message }
              : { type: "internal_server_error", reason: error instanceof Error ? error.message : String(error) },
          };
        }
      }

      const deletedIndices = [...removed.values()];
      const updatedIndices = [...workingIndices].flatMap(([name, metadata]) => {
        const current = this.#indices.get(name)?.metadata;
        return current && JSON.stringify(current.aliases) !== JSON.stringify(metadata.aliases) ? [metadata] : [];
      });
      const updatedDataStreams = [...workingStreams].flatMap(([name, stream]) => {
        const current = this.#dataStreams.get(name);
        return current && JSON.stringify(current.aliases ?? {}) !== JSON.stringify(stream.aliases ?? {}) ? [stream] : [];
      });
      if (deletedIndices.length > 0 || updatedIndices.length > 0 || updatedDataStreams.length > 0) {
        const event: StoreEvent = { type: "update-aliases", updatedIndices, updatedDataStreams, deletedIndices };
        await this.#eventLog.append(event);
        await this.#applyCommittedEvent(event);
      }
      return hasErrors ? { acknowledged: true, errors: true, action_results: results } : { acknowledged: true };
    });
  }

  aliasesExist(indexPatterns: string | undefined, aliasPatterns: string, options: { allowNoIndices?: boolean; ignoreUnavailable?: boolean } = {}): boolean {
    const indicesByName = new Map<string, IndexMetadata>();
    const selectors = indexPatterns?.split(",").map((pattern) => pattern.trim()).filter(Boolean) ?? [];
    if (selectors.length === 0) {
      for (const metadata of this.listIndices()) indicesByName.set(metadata.name, metadata);
    } else {
      for (const selector of selectors) {
        const wildcard = /[*?]/.test(selector) || selector === "_all";
        let matches: IndexMetadata[];
        try {
          matches = this.listIndices(selector);
        } catch (error) {
          if (options.ignoreUnavailable && error instanceof ApiError && error.statusCode === 404) continue;
          throw error;
        }
        if (wildcard && matches.length === 0 && options.allowNoIndices === false) {
          throw notFound("index_not_found_exception", `no indices match [${selector}]`);
        }
        for (const metadata of matches) indicesByName.set(metadata.name, metadata);
      }
    }
    const indices = [...indicesByName.values()];
    if (indices.length === 0 && options.allowNoIndices === false) {
      throw notFound("index_not_found_exception", `no indices match [${indexPatterns ?? "*"}]`);
    }
    const patterns = aliasPatterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const matchingStreams = [...this.#dataStreams.values()].filter((stream) => selectors.length === 0
      || selectors.some((selector) => selector === "*" || selector === "_all"
        || wildcardMatch(selector, stream.name)
        || Object.keys(stream.aliases ?? {}).some((alias) => wildcardMatch(selector, alias))));
    return indices.some((metadata) => Object.keys(metadata.aliases).some((alias) => patterns.some((pattern) => wildcardMatch(pattern, alias))))
      || matchingStreams.some((stream) => Object.keys(stream.aliases ?? {}).some((alias) => patterns.some((pattern) => wildcardMatch(pattern, alias))));
  }

  async #setAliasOnIndexUnlocked(index: string, alias: string, add: boolean): Promise<void> {
    assertIndexName(alias);
    const state = this.#indices.get(index);
    if (!state) throw notFound("index_not_found_exception", "no such index [" + index + "]");
    const aliases = clone(state.metadata.aliases);
    if (add) aliases[alias] = {};
    else {
      if (!Object.hasOwn(aliases, alias)) throw notFound("alias_not_found_exception", "alias [" + alias + "] missing");
      delete aliases[alias];
    }
    const metadata: IndexMetadata = { ...state.metadata, aliases };
    const event: StoreEvent = { type: "update-index-metadata", metadata };
    await this.#eventLog.append(event);
    this.#applyEvent(event);
  }

  async putSearchApplication(application: SearchApplicationDefinition, create = false): Promise<{ acknowledged: true }> {
    validateSearchApplicationDefinition(application);
    assertIndexName(application.name);
    const definition: SearchApplicationDefinition = {
      ...clone(application),
      indices: [...new Set(application.indices)].sort(),
    };
    await this.#mutex.runExclusive(async () => {
      if (create && this.#searchApplications.has(definition.name)) {
        throw conflict("resource_already_exists_exception", "search application [" + definition.name + "] already exists");
      }
      if (this.#indices.has(definition.name) || this.#dataStreams.has(definition.name)) {
        throw badRequest("search application name [" + definition.name + "] conflicts with an existing index or data stream");
      }
      const targets = new Set<string>();
      for (const selector of definition.indices) {
        if (selector === definition.name) throw badRequest("search application cannot target itself");
        const resolved = this.listIndices(selector);
        if (resolved.length === 0) throw notFound("index_not_found_exception", "no indices match [" + selector + "]");
        for (const metadata of resolved) targets.add(metadata.name);
      }
      const existingAliasIndices = this.listIndices()
        .filter((metadata) => Object.hasOwn(metadata.aliases, definition.name))
        .map((metadata) => metadata.name);
      for (const index of [...targets].sort()) await this.#setAliasOnIndexUnlocked(index, definition.name, true);
      for (const index of existingAliasIndices.filter((current) => !targets.has(current))) {
        await this.#setAliasOnIndexUnlocked(index, definition.name, false);
      }
      const event: StoreEvent = { type: "put-search-application", application: definition };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  getSearchApplication(name: string): SearchApplicationDefinition {
    const application = this.#searchApplications.get(name);
    if (!application) throw notFound("resource_not_found_exception", "search application [" + name + "] not found");
    const indices = this.listIndices()
      .filter((metadata) => Object.hasOwn(metadata.aliases, name))
      .map((metadata) => metadata.name)
      .sort();
    return { ...clone(application), indices };
  }

  listSearchApplications(): Array<Pick<SearchApplicationDefinition, "name" | "updated_at_millis"> & Partial<Pick<SearchApplicationDefinition, "analytics_collection_name">>> {
    return [...this.#searchApplications.values()]
      .sort((left, right) => left.name.localeCompare(right.name))
      .map((application) => ({
        name: application.name,
        ...(application.analytics_collection_name === undefined ? {} : { analytics_collection_name: application.analytics_collection_name }),
        updated_at_millis: application.updated_at_millis,
      }));
  }

  renderSearchApplication(name: string, params: Record<string, unknown> = {}): Record<string, unknown> {
    const application = this.#searchApplications.get(name);
    if (!application) throw notFound("resource_not_found_exception", "search application [" + name + "] not found");
    return renderSearchApplicationQuery(application, params);
  }

  async deleteSearchApplication(name: string): Promise<{ acknowledged: true }> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#searchApplications.has(name)) {
        throw notFound("resource_not_found_exception", "search application [" + name + "] not found");
      }
      const indices = this.listIndices()
        .filter((metadata) => Object.hasOwn(metadata.aliases, name))
        .map((metadata) => metadata.name);
      for (const index of indices) await this.#setAliasOnIndexUnlocked(index, name, false);
      const event: StoreEvent = { type: "delete-search-application", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  async putEsqlResource(
    kind: EsqlResourceKind,
    name: string,
    definition: EsqlResourceDefinition,
  ): Promise<{ acknowledged: true }> {
    assertIndexName(name);
    if (!definition || typeof definition !== "object" || Array.isArray(definition)) {
      throw badRequest(`ES|QL ${kind.replace("_", " ")} definition must be an object`);
    }
    const stored: EsqlResourceDefinition = { ...clone(definition), name };
    await this.#mutex.runExclusive(async () => {
      if (kind === "dataset") {
        const sourceName = stored.data_source;
        if (typeof sourceName !== "string" || !this.#esqlDataSources.has(sourceName)) {
          throw notFound("resource_not_found_exception", `ES|QL data source [${String(sourceName ?? "")}] not found`);
        }
        if (this.#indices.has(name) || this.#dataStreams.has(name) || this.#esqlViews.has(name)) {
          throw conflict("resource_already_exists_exception", `ES|QL dataset [${name}] conflicts with an existing name`);
        }
      }
      if (kind === "view" && (this.#indices.has(name) || this.#dataStreams.has(name) || this.#esqlDatasets.has(name))) {
        throw conflict("resource_already_exists_exception", `ES|QL view [${name}] conflicts with an existing name`);
      }
      if (kind === "data_source") {
        if (this.#inferenceEncryptionKeyNeedsSync) {
          throw new ApiError(503, "unavailable_shards_exception", "the data source encryption key is waiting to synchronize with the cluster coordinator");
        }
        const previous = this.#esqlDataSources.get(name);
        delete stored.encrypted_settings;
        delete stored.encryption_key_id;
        if (stored.settings !== undefined) {
          if (stored.settings === null || typeof stored.settings !== "object" || Array.isArray(stored.settings)) {
            throw badRequest("ES|QL data source [settings] must be an object");
          }
          const previousSettings = previous ? this.#readEsqlDataSourceSettings(previous) : undefined;
          const actualSettings = previousSettings
            ? preserveRedactedEsqlSecrets(stored.settings, previousSettings)
            : clone(stored.settings);
          if (actualSettings === null || typeof actualSettings !== "object" || Array.isArray(actualSettings)) {
            throw badRequest("ES|QL data source [settings] must be an object");
          }
          stored.settings = redactEsqlSecrets(actualSettings);
          stored.encrypted_settings = encryptInferenceSettings(actualSettings as Record<string, unknown>, this.#inferenceEncryptionKey);
          if (this.#inferenceEncryptionGenerationId) stored.encryption_key_id = this.#inferenceEncryptionGenerationId;
        }
      }
      const event: StoreEvent = { type: "put-esql-resource", kind, name, definition: stored };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  getEsqlResource(kind: EsqlResourceKind, name: string): EsqlResourceDefinition {
    const definition = this.#esqlResourceMap(kind).get(name);
    if (!definition) throw notFound("resource_not_found_exception", `ES|QL ${kind.replace("_", " ")} [${name}] not found`);
    const response = clone(definition);
    if (kind === "data_source") {
      delete response.encrypted_settings;
      delete response.encryption_key_id;
      if (response.settings !== undefined) response.settings = redactEsqlSecrets(response.settings);
    }
    return response;
  }

  getEsqlDatasetForExecution(name: string): { dataset: EsqlResourceDefinition; dataSource: EsqlResourceDefinition } | undefined {
    const dataset = this.#esqlDatasets.get(name);
    if (!dataset) return undefined;
    const sourceName = dataset.data_source;
    if (typeof sourceName !== "string") throw badRequest(`ES|QL dataset [${name}] has an invalid data source reference`);
    const dataSource = this.#esqlDataSources.get(sourceName);
    if (!dataSource) throw notFound("resource_not_found_exception", `ES|QL data source [${sourceName}] not found`);
    if (this.#inferenceEncryptionKeyNeedsSync) {
      throw new ApiError(503, "unavailable_shards_exception", "the data source encryption key is waiting to synchronize with the cluster coordinator");
    }
    const executableDataSource = clone(dataSource);
    const settings = this.#readEsqlDataSourceSettings(dataSource);
    delete executableDataSource.encrypted_settings;
    delete executableDataSource.encryption_key_id;
    if (settings !== undefined) executableDataSource.settings = settings;
    return { dataset: clone(dataset), dataSource: executableDataSource };
  }

  listEsqlResources(kind: EsqlResourceKind, patterns = "_all"): EsqlResourceDefinition[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#esqlResourceMap(kind).values()]
      .filter((definition) => requested.some((pattern) => pattern === "_all" || wildcardMatch(pattern, definition.name)))
      .sort((left, right) => left.name.localeCompare(right.name))
      .map((definition) => {
        const response = clone(definition);
        if (kind === "data_source") {
          delete response.encrypted_settings;
          delete response.encryption_key_id;
          if (response.settings !== undefined) response.settings = redactEsqlSecrets(response.settings);
        }
        return response;
      });
  }

  async deleteEsqlResources(kind: EsqlResourceKind, patterns: string): Promise<string[]> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return this.#mutex.runExclusive(async () => {
      const definitions = this.#esqlResourceMap(kind);
      const names = [...definitions.keys()].filter((name) => requested.some((pattern) => pattern === "_all" || wildcardMatch(pattern, name)));
      if (kind === "data_source") {
        const usedBy = names.flatMap((name) => [...this.#esqlDatasets.values()]
          .filter((dataset) => dataset.data_source === name)
          .map((dataset) => ({ name, dataset: dataset.name })));
        if (usedBy.length > 0) {
          throw conflict("resource_in_use_exception", `ES|QL data source [${usedBy[0]!.name}] is referenced by dataset [${usedBy[0]!.dataset}]`);
        }
      }
      if (names.length === 0 && requested.length > 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
        throw notFound("resource_not_found_exception", `ES|QL ${kind.replace("_", " ")} [${requested.join(",")}] not found`);
      }
      for (const name of names) {
        const event: StoreEvent = { type: "delete-esql-resource", kind, name };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return names;
    });
  }

  getSlmOperationMode(): SlmOperationMode {
    return this.#slmOperationMode;
  }

  async setSlmOperationMode(operationMode: SlmOperationMode): Promise<SlmOperationMode> {
    return this.#mutex.runExclusive(async () => {
      const nextMode = operationMode === "STOPPED"
        && [...this.#slmPolicies.values()].some((policy) => policy.in_progress)
        ? "STOPPING"
        : operationMode;
      if (this.#slmOperationMode !== nextMode) {
        const event: StoreEvent = { type: "set-slm-operation-mode", operationMode: nextMode };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return this.#slmOperationMode;
    });
  }

  async putSlmPolicy(name: string, definition: unknown): Promise<SlmPolicyDefinition> {
    return this.#mutex.runExclusive(async () => {
      const policy = normalizeSlmPolicy(name, definition, this.#slmPolicies.get(name));
      if (!this.#snapshotRepositories.has(policy.policy.repository)) {
        throw notFound("repository_missing_exception", `snapshot repository [${policy.policy.repository}] is missing`);
      }
      const event: StoreEvent = { type: "put-slm-policy", policy };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(policy);
    });
  }

  listSlmPolicies(patterns = "_all"): SlmPolicyDefinition[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#slmPolicies.values()]
      .filter((policy) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, policy.name)))
      .sort((left, right) => left.name.localeCompare(right.name))
      .map(clone);
  }

  getSlmPolicy(name: string): SlmPolicyDefinition {
    const policy = this.#slmPolicies.get(name);
    if (!policy) throw notFound("resource_not_found_exception", `snapshot lifecycle policy [${name}] not found`);
    return clone(policy);
  }

  getSlmPoliciesWithInfo(patterns = "_all"): Record<string, Record<string, unknown>> {
    const formatAttempt = (attempt: SlmSnapshotAttempt | undefined): Record<string, unknown> | undefined => attempt
      ? { snapshot_name: attempt.snapshot_name, time: new Date(attempt.time).toISOString(), time_millis: attempt.time,
        ...(attempt.cause === undefined ? {} : { cause: attempt.cause }) }
      : undefined;
    return Object.fromEntries(this.listSlmPolicies(patterns).map((policy) => [policy.name, {
      version: policy.version,
      modified_date: new Date(policy.modified_date).toISOString(),
      modified_date_millis: policy.modified_date,
      policy: clone(policy.policy),
      next_execution: new Date(policy.next_execution_millis).toISOString(),
      next_execution_millis: policy.next_execution_millis,
      stats: clone(policy.stats),
      ...(policy.last_success ? { last_success: formatAttempt(policy.last_success) } : {}),
      ...(policy.last_failure ? { last_failure: formatAttempt(policy.last_failure) } : {}),
      ...(policy.in_progress ? { in_progress: clone(policy.in_progress) } : {}),
    }]));
  }

  async deleteSlmPolicies(patterns: string): Promise<string[]> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return this.#mutex.runExclusive(async () => {
      const names = [...this.#slmPolicies.keys()].filter((name) => requested.some((pattern) =>
        pattern === "_all" || pattern === "*" || wildcardMatch(pattern, name)));
      if (names.length === 0 && requested.length > 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
        throw notFound("resource_not_found_exception", `snapshot lifecycle policy [${requested.join(",")}] not found`);
      }
      const running = names.find((name) => this.#slmPolicies.get(name)?.in_progress);
      if (running) throw conflict("snapshot_in_progress_exception", `snapshot lifecycle policy [${running}] has an operation in progress`);
      for (const name of names) {
        const event: StoreEvent = { type: "delete-slm-policy", name };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return names;
    });
  }

  getDueSlmPolicies(now = Date.now()): SlmPolicyDefinition[] {
    if (this.#slmOperationMode !== "RUNNING") return [];
    return [...this.#slmPolicies.values()]
      .filter((policy) => policy.next_execution_millis <= now && !policy.in_progress)
      .sort((left, right) => left.next_execution_millis - right.next_execution_millis || left.name.localeCompare(right.name))
      .map(clone);
  }

  async beginSlmExecution(
    name: string,
    snapshotName: string,
    options: { scheduled?: boolean; now?: number } = {},
  ): Promise<SlmPolicyDefinition | undefined> {
    return this.#mutex.runExclusive(async () => {
      const now = options.now ?? Date.now();
      const current = this.#slmPolicies.get(name);
      if (!current) throw notFound("resource_not_found_exception", `snapshot lifecycle policy [${name}] not found`);
      if (options.scheduled && (this.#slmOperationMode !== "RUNNING" || current.next_execution_millis > now || current.in_progress)) return undefined;
      if (current.in_progress) throw conflict("snapshot_in_progress_exception", `snapshot lifecycle policy [${name}] already has an operation in progress`);
      const policy = clone(current);
      if (options.scheduled) policy.next_execution_millis = nextSlmExecution(policy.policy.schedule, now);
      policy.in_progress = { name: snapshotName, uuid: randomUUID(), state: "STARTED", start_time_millis: now };
      const event: StoreEvent = { type: "record-slm-execution", policy, stats: clone(this.#slmStats) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(policy);
    });
  }

  async completeSlmExecution(
    name: string,
    result: { snapshotName: string; success: boolean; cause?: string; now?: number },
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#slmPolicies.get(name);
      if (!current) return;
      const now = result.now ?? Date.now();
      const policy = clone(current);
      delete policy.in_progress;
      const stats = clone(this.#slmStats);
      if (result.success) {
        policy.stats.snapshots_taken += 1;
        policy.last_success = { snapshot_name: result.snapshotName, time: now };
        stats.total_snapshots_taken += 1;
      } else {
        policy.stats.snapshots_failed += 1;
        policy.last_failure = {
          snapshot_name: result.snapshotName,
          time: now,
          ...(result.cause === undefined ? {} : { cause: result.cause }),
        };
        stats.total_snapshots_failed += 1;
      }
      const event: StoreEvent = { type: "record-slm-execution", policy, stats };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getSlmStats(): Record<string, unknown> {
    return {
      ...clone(this.#slmStats),
      retention_deletion_time: formatIlmDuration(this.#slmStats.retention_deletion_time_millis),
      policy_stats: this.listSlmPolicies().map((policy) => clone(policy.stats)),
    };
  }

  async recordSlmRetention(
    deletedByPolicy: Record<string, number>,
    failuresByPolicy: Record<string, number> = {},
    deletionTimeMillis = 0,
    failed = false,
    timedOut = false,
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const policies: SlmPolicyDefinition[] = [];
      for (const name of new Set([...Object.keys(deletedByPolicy), ...Object.keys(failuresByPolicy)])) {
        const current = this.#slmPolicies.get(name);
        if (!current) continue;
        const policy = clone(current);
        policy.stats.snapshots_deleted += deletedByPolicy[name] ?? 0;
        policy.stats.snapshot_deletion_failures += failuresByPolicy[name] ?? 0;
        policies.push(policy);
      }
      const stats = clone(this.#slmStats);
      const deleted = Object.values(deletedByPolicy).reduce((total, count) => total + count, 0);
      const failedDeletions = Object.values(failuresByPolicy).reduce((total, count) => total + count, 0);
      stats.retention_runs += 1;
      stats.retention_failed += failed ? 1 : 0;
      stats.retention_timed_out += timedOut ? 1 : 0;
      stats.retention_deletion_time_millis += Math.max(0, deletionTimeMillis);
      stats.total_snapshots_deleted += deleted;
      stats.total_snapshot_deletion_failures += failedDeletions;
      const event: StoreEvent = { type: "record-slm-retention", policies, stats };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getDataTransforms(patterns = "_all"): DataTransformRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#dataTransforms.values()]
      .filter((transform) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, transform.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getDataTransform(id: string): DataTransformRecord {
    const transform = this.#dataTransforms.get(id);
    if (!transform) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
    return clone(transform);
  }

  getRollupJobs(patterns = "_all"): RollupJobRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#rollupJobs.values()]
      .filter((job) => job.state !== "deleted"
        && requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, job.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getRollupJob(id: string): RollupJobRecord {
    const job = this.#rollupJobs.get(id);
    if (!job || job.state === "deleted") throw notFound("resource_not_found_exception", "rollup job [" + id + "] not found");
    return clone(job);
  }

  getRollupCapabilities(patterns = "_all"): RollupJobRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#rollupJobs.values()]
      .filter((job) => requested.some((pattern) => pattern === "_all" || pattern === "*"
        || job.config.index_pattern === pattern || wildcardMatch(job.config.index_pattern, pattern)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getRollupIndexCapabilities(patterns: string): RollupJobRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#rollupJobs.values()]
      .filter((job) => requested.some((pattern) => pattern === "_all" || pattern === "*"
        || wildcardMatch(pattern, job.config.rollup_index)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  async putRollupJob(id: string, rawConfig: unknown): Promise<RollupJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#rollupJobs.get(id);
      if (current && current.state !== "deleted") throw conflict("resource_already_exists_exception", "rollup job [" + id + "] already exists");
      const config = normalizeRollupJobConfig(id, rawConfig);
      const job: RollupJobRecord = {
        id,
        config,
        create_time: Date.now(),
        state: "stopped",
        stats: { pages_processed: 0, documents_processed: 0, rollups_indexed: 0, trigger_count: 0 },
      };
      const event: StoreEvent = { type: "put-rollup-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async deleteRollupJob(id: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#rollupJobs.get(id);
      if (!current || current.state === "deleted") throw notFound("resource_not_found_exception", "rollup job [" + id + "] not found");
      if (current.state === "started" || current.state === "indexing") {
        throw conflict("rollup_job_running_exception", "rollup job [" + id + "] must be stopped before it can be deleted");
      }
      const event: StoreEvent = { type: "delete-rollup-job", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async startRollupJob(id: string): Promise<RollupJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#rollupJobs.get(id);
      if (!current || current.state === "deleted") throw notFound("resource_not_found_exception", "rollup job [" + id + "] not found");
      if (current.state === "started" || current.state === "indexing") return clone(current);
      const job: RollupJobRecord = { ...clone(current), state: "started", next_run_at: Date.now() };
      delete job.reason;
      const event: StoreEvent = { type: "put-rollup-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async stopRollupJob(id: string): Promise<RollupJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#rollupJobs.get(id);
      if (!current || current.state === "deleted") throw notFound("resource_not_found_exception", "rollup job [" + id + "] not found");
      if (current.state === "stopped") return clone(current);
      const job: RollupJobRecord = { ...clone(current), state: "stopped" };
      delete job.next_run_at;
      const event: StoreEvent = { type: "put-rollup-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  getDueRollupJobs(now = Date.now()): RollupJobRecord[] {
    return [...this.#rollupJobs.values()]
      .filter((job) => (job.state === "started" || job.state === "indexing") && (job.next_run_at ?? 0) <= now)
      .sort((left, right) => (left.next_run_at ?? 0) - (right.next_run_at ?? 0) || left.id.localeCompare(right.id))
      .map(clone);
  }

  async executeRollupJob(id: string): Promise<void> {
    const job = await this.#mutex.runExclusive(async () => {
      const current = this.#rollupJobs.get(id);
      if (!current || current.state === "deleted") throw notFound("resource_not_found_exception", "rollup job [" + id + "] not found");
      if (current.state !== "started" && current.state !== "indexing") return undefined;
      if (current.state === "indexing") return clone(current);
      const indexing: RollupJobRecord = { ...clone(current), state: "indexing" };
      const event: StoreEvent = { type: "put-rollup-job", job: indexing };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(indexing);
    });
    if (!job) return;

    const readAll = (patterns: string, query: unknown): RollupSourceDocument[] => {
      const pageSize = Math.min(job.config.page_size, 10_000);
      let page = this.search(patterns, { query, size: pageSize, scroll: "1m", _source: true });
      const results: RollupSourceDocument[] = [];
      const scrollId = page._scroll_id;
      try {
        while (true) {
          for (const hit of page.hits.hits) {
            if (hit._source) results.push({ id: hit._id, source: hit._source as Record<string, unknown> });
          }
          if (!scrollId || page.hits.hits.length === 0) break;
          page = this.scroll(scrollId, "1m");
        }
      } finally {
        if (scrollId) this.clearScroll(scrollId);
      }
      return results;
    };

    let pagesProcessed = 0;
    let documentsProcessed = 0;
    let rollupsIndexed = 0;
    try {
      const matchingSourceIndices = this.listIndices(job.config.index_pattern).map((index) => index.name)
        .filter((index) => index !== job.config.rollup_index);
      if (!this.#indices.has(job.config.rollup_index)) {
        try {
          await this.createIndex(job.config.rollup_index);
        } catch (error) {
          if (!this.#indices.has(job.config.rollup_index)) throw error;
        }
      }
      const sourceDocs = matchingSourceIndices.length === 0
        ? []
        : readAll(matchingSourceIndices.join(","), { match_all: {} });
      documentsProcessed = sourceDocs.length;
      pagesProcessed = Math.ceil(sourceDocs.length / Math.min(job.config.page_size, 10_000));
      const summaries = buildRollupDocuments(id, job.config, sourceDocs);
      const indexedIds = new Set(summaries.map((document) => document.id));
      for (const summary of summaries) {
        await this.indexDocument(job.config.rollup_index, summary.id, summary.source);
        rollupsIndexed += 1;
      }
      const previousSummaries = readAll(job.config.rollup_index, { term: { "_rollup.job_id": id } });
      for (const previous of previousSummaries) {
        if (!indexedIds.has(previous.id)) await this.deleteDocument(job.config.rollup_index, previous.id);
      }
      await this.#mutex.runExclusive(async () => {
        const current = this.#rollupJobs.get(id);
        if (!current || current.state === "deleted") return;
        const now = Date.now();
        const nextState = current.state === "stopped" ? "stopped" : "started";
        const updated: RollupJobRecord = {
          ...clone(current),
          state: nextState,
          last_run_at: now,
          stats: {
            pages_processed: current.stats.pages_processed + pagesProcessed,
            documents_processed: current.stats.documents_processed + documentsProcessed,
            rollups_indexed: current.stats.rollups_indexed + rollupsIndexed,
            trigger_count: current.stats.trigger_count + 1,
          },
          ...(nextState === "started" ? { next_run_at: nextSlmExecution(current.config.cron, now) } : {}),
        };
        if (nextState === "stopped") delete updated.next_run_at;
        const event: StoreEvent = { type: "put-rollup-job", job: updated };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
    } catch (error) {
      await this.#mutex.runExclusive(async () => {
        const current = this.#rollupJobs.get(id);
        if (!current || current.state === "deleted") return;
        const updated: RollupJobRecord = {
          ...clone(current),
          state: "failed",
          stats: {
            ...current.stats,
            pages_processed: current.stats.pages_processed + pagesProcessed,
            documents_processed: current.stats.documents_processed + documentsProcessed,
            rollups_indexed: current.stats.rollups_indexed + rollupsIndexed,
            trigger_count: current.stats.trigger_count + 1,
          },
          reason: error instanceof Error ? error.message : String(error),
        };
        delete updated.next_run_at;
        const event: StoreEvent = { type: "put-rollup-job", job: updated };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
      throw error;
    }
  }

  async putDataTransform(id: string, rawConfig: unknown): Promise<DataTransformRecord> {
    return this.#mutex.runExclusive(async () => {
      if (this.#dataTransforms.has(id)) throw conflict("resource_already_exists_exception", `transform [${id}] already exists`);
      const config = normalizeDataTransformConfig(id, rawConfig);
      const transform = dataTransformRecord(id, config);
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  async updateDataTransform(id: string, rawConfig: unknown): Promise<DataTransformRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      if (current.state === "started" || current.state === "indexing") {
        throw conflict("transform_already_started_exception", `transform [${id}] must be stopped before it can be updated`);
      }
      const config = normalizeDataTransformConfig(id, rawConfig, current.config);
      const transform: DataTransformRecord = { ...clone(current), config, version: current.version + 1 };
      delete transform.reason;
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  async deleteDataTransform(id: string, options: { force?: boolean; deleteDestination?: boolean } = {}): Promise<void> {
    const destination = await this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      if ((current.state === "started" || current.state === "indexing") && !options.force) {
        throw conflict("transform_already_started_exception", `transform [${id}] must be stopped before it can be deleted`);
      }
      const event: StoreEvent = { type: "delete-data-transform", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return current.config.dest.index;
    });
    if (options.deleteDestination && ![...this.#dataTransforms.values()].some((transform) => transform.config.dest.index === destination)) {
      const metadata = this.listIndices().find((index) => index.name === destination);
      if (metadata) await this.deleteIndex(destination);
    }
  }

  getTransformUpgradeMode(): boolean {
    return this.#transformUpgradeMode;
  }

  async setTransformUpgradeMode(enabled: boolean): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (this.#transformUpgradeMode === enabled) return;
      const event: StoreEvent = { type: "set-transform-upgrade-mode", enabled };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getMlUpgradeMode(): boolean {
    return this.#mlUpgradeMode;
  }

  async setMlUpgradeMode(enabled: boolean): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (this.#mlUpgradeMode === enabled) return;
      const event: StoreEvent = { type: "set-ml-upgrade-mode", enabled };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getCcrAutoFollowPatterns(name?: string): CcrAutoFollowPatternRecord[] {
    if (name !== undefined) {
      const pattern = this.#ccrAutoFollowPatterns.get(name);
      if (!pattern) throw notFound("resource_not_found_exception", `auto-follow pattern [${name}] not found`);
      return [clone(pattern)];
    }
    return [...this.#ccrAutoFollowPatterns.values()]
      .sort((left, right) => left.name.localeCompare(right.name))
      .map(clone);
  }

  async putCcrAutoFollowPattern(name: string, rawConfig: unknown): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const config = normalizeCcrAutoFollowPattern(name, rawConfig);
      const current = this.#ccrAutoFollowPatterns.get(name);
      const pattern: CcrAutoFollowPatternRecord = {
        name,
        active: current?.active ?? true,
        config,
        followed_leader_indices: current?.followed_leader_indices ?? [],
        failed_leader_indices: current?.failed_leader_indices ?? [],
      };
      const event: StoreEvent = { type: "put-ccr-auto-follow-pattern", pattern };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteCcrAutoFollowPattern(name: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#ccrAutoFollowPatterns.has(name)) {
        throw notFound("resource_not_found_exception", `auto-follow pattern [${name}] not found`);
      }
      const event: StoreEvent = { type: "delete-ccr-auto-follow-pattern", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async setCcrAutoFollowPatternActive(name: string, active: boolean): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#ccrAutoFollowPatterns.has(name)) {
        throw notFound("resource_not_found_exception", `auto-follow pattern [${name}] not found`);
      }
      const event: StoreEvent = { type: "set-ccr-auto-follow-pattern-active", name, active };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getCcrFollowerRecords(): CcrFollowerRecord[] {
    return [...this.#ccrFollowers.values()]
      .sort((left, right) => left.followerIndex.localeCompare(right.followerIndex))
      .map(clone);
  }

  getCcrFollowerRecord(index: string): CcrFollowerRecord {
    const follower = this.#ccrFollowers.get(index);
    if (!follower) throw notFound("resource_not_found_exception", `index [${index}] is not a cross-cluster replication follower`);
    return clone(follower);
  }

  async putCcrFollowerRecord(follower: CcrFollowerRecord): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#ccrFollowers.get(follower.followerIndex);
      if (!current) throw notFound("resource_not_found_exception", `index [${follower.followerIndex}] is not a cross-cluster replication follower`);
      const index = this.#indices.get(follower.followerIndex);
      if (!index || (index.metadata.uuid ?? index.metadata.name) === "") {
        throw notFound("index_not_found_exception", `no such index [${follower.followerIndex}]`);
      }
      const event: StoreEvent = { type: "put-ccr-follower", follower: clone(follower) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async unfollowCcrIndex(indexName: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const follower = this.#ccrFollowers.get(indexName);
      if (!follower) throw notFound("resource_not_found_exception", `index [${indexName}] is not a cross-cluster replication follower`);
      const index = this.#indices.get(indexName);
      if (!index) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      if (follower.status !== "paused") {
        throw conflict("illegal_state_exception", `follower index [${indexName}] must be paused before it can be unfollowed`);
      }
      if (index.metadata.state !== "closed") {
        throw conflict("illegal_state_exception", `follower index [${indexName}] must be closed before it can be unfollowed`);
      }
      const event: StoreEvent = { type: "delete-ccr-follower", index: indexName };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async applyCcrLeaderMetadata(
    indexName: string,
    settings: Record<string, unknown>,
    mappings: Record<string, unknown>,
    aliases: Record<string, unknown>,
    settingOverrides: Record<string, unknown>,
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      if (!this.#ccrFollowers.has(indexName)) {
        throw conflict("ccr_follower_index_changed_exception", `index [${indexName}] is no longer a cross-cluster replication follower`);
      }
      this.#assertIndexOpen(state);
      const nextSettings = {
        ...clone(settings),
        ...clone(settingOverrides),
        "index.number_of_shards": primaryShardCount(state.metadata),
        "index.blocks.write": true,
      };
      const nextAliases = clone(aliases);
      this.#assertIndexAliasesAvailable(indexName, nextAliases);
      const metadata: IndexMetadata = {
        ...state.metadata,
        settings: indexSettingsWithDefaults(nextSettings),
        mappings: mergeRecords(state.metadata.mappings, mappings),
        aliases: nextAliases,
      };
      validateParentJoinMappingUpdate(state.metadata.mappings, metadata.mappings, metadata.settings);
      const event: StoreEvent = { type: "update-index-metadata", metadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async restoreCcrShardCommit(
    indexName: string,
    shardId: number,
    leaderShard: CcrShardId,
    session: CcrRestoreSessionMetadata,
    readFileChunk: CcrRestoreChunkReader,
  ): Promise<CcrRestoredShardCommit> {
    const initialState = this.#indices.get(indexName);
    if (!initialState) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    this.#assertIndexOpen(initialState);
    if (!initialState.shards[shardId]) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);
    assertLuceneCcrRestoreSupported(initialState.metadata);
    const indexUuid = initialState.metadata.uuid ?? initialState.metadata.name;

    return this.#ccrRestoreFileStore.restore(
      indexUuid,
      shardId,
      leaderShard,
      session,
      readFileChunk,
      async (candidateCommit, publish) => {
        const imported = await readLuceneCommittedDocuments(candidateCommit, initialState.metadata, shardId);
        await this.#mutex.runExclusive(async () => {
          const currentState = this.#indices.get(indexName);
          if (!currentState || (currentState.metadata.uuid ?? currentState.metadata.name) !== indexUuid) {
            throw conflict("ccr_follower_index_changed_exception", `follower index [${indexName}] changed during shard restore`);
          }
          this.#assertIndexOpen(currentState);
          const shard = currentState.shards[shardId];
          if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);
          if (shard.nextSeqNo > imported.nextSequenceNumber) {
            throw conflict(
              "ccr_restore_checkpoint_conflict_exception",
              `follower shard [${indexName}][${shardId}] has advanced to sequence number [${shard.nextSeqNo}] beyond restore checkpoint [${imported.nextSequenceNumber}]`,
            );
          }

          const importedIndex = createInvertedIndex();
          for (const document of imported.documents) {
            const routedShard = shardForDocument(currentState.metadata, document.id, document.routing);
            if (routedShard !== shardId) {
              throw new Error(`CCR restored document [${document.id}] routes to shard [${routedShard}], expected [${shardId}]`);
            }
            indexDocument(importedIndex, document.id, document.source, currentState.metadata.mappings, currentState.metadata.settings, document.seqNo);
          }
          const primaryTerm = Math.max(shard.primaryTerm, imported.primaryTerm);
          const vectorSnapshot = prepareVectorShardSnapshot(importedIndex, imported.documents, currentState.metadata.mappings,
            () => this.#queueVectorSegmentMerge(indexName, shardId));
          const importedLuceneSegments = createLuceneSegmentsFromDocuments(
            shard.nextLuceneSegmentGeneration,
            imported.documents,
            true,
          );

          await publish();
          await this.#shardDataStore.flushShard(
            currentState.metadata,
            shardId,
            imported.nextSequenceNumber,
            primaryTerm,
            imported.documents,
            true,
            true,
            vectorSnapshot.diskBbqVectors,
            vectorSnapshot.vectorSegments,
            importedLuceneSegments.segments,
            importedLuceneSegments.nextGeneration,
          );
          shard.documents.clear();
          for (const document of imported.documents) shard.documents.set(document.id, clone(document));
          shard.invertedIndex = importedIndex;
          shard.luceneSegments = importedLuceneSegments.segments;
          shard.nextLuceneSegmentGeneration = importedLuceneSegments.nextGeneration;
          shard.activeLuceneSegmentGeneration = undefined;
          shard.nextSeqNo = imported.nextSequenceNumber;
          shard.primaryTerm = primaryTerm;
        });
      },
    );
  }

  async getCcrRestoredShardCommit(indexName: string, shardId: number): Promise<CcrRestoredShardCommit | undefined> {
    const indexUuid = await this.#mutex.runExclusive(async (): Promise<string> => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      if (!state.shards[shardId]) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);
      return state.metadata.uuid ?? state.metadata.name;
    });
    return this.#ccrRestoreFileStore.getCurrent(indexUuid, shardId);
  }

  async getCcrLocalShardCommit(indexName: string, shardId: number): Promise<CcrRestoreSourceCommit> {
    return this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      this.#assertIndexOpen(state);
      const shard = state.shards[shardId];
      if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);

      const indexUuid = state.metadata.uuid ?? state.metadata.name;
      const checkpoint = shard.nextSeqNo - 1;
      const commitUserData = {
        history_uuid: `${indexUuid}-${shardId}`,
        local_checkpoint: String(checkpoint),
        max_seq_no: String(checkpoint),
        max_unsafe_auto_id_timestamp: "-1",
      };
      const documents: LuceneStoredDocument[] = [...shard.documents.values()].map((document) => ({
        id: document.id,
        source: document.source,
        ...(document.rankVectorValues === undefined ? {} : { rankVectorValues: document.rankVectorValues }),
        version: document.version,
        seqNo: document.seqNo,
        primaryTerm: document.primaryTerm,
        ...(document.routing === undefined ? {} : { routing: document.routing }),
      }));
      const files = documents.length === 0
        ? [writeEmptyLuceneCommit(commitUserData).file]
        : writeLuceneStoredDocumentsCommit(documents, commitUserData, state.metadata.mappings, state.metadata.settings).files;
      return {
        indexUuid,
        shardId,
        files,
        commitUserData,
        numDocs: documents.length,
        mappingVersion: state.metadata.mappingVersion ?? 1,
      };
    });
  }

  getIndexSegments(indexName: string, shardId: number, includeVectorFormats = false): {
    committedCount: number;
    searchCount: number;
    segments: Record<string, {
      generation: number;
      num_docs: number;
      deleted_docs: number;
      size_in_bytes: number;
      committed: boolean;
      search: boolean;
      version: string;
      compound: boolean;
      attributes: Record<string, string>;
    }>;
  } {
    const state = this.#indices.get(indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    this.#assertIndexOpen(state);
    const shard = state.shards[shardId];
    if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);

    const segments: Record<string, {
      generation: number;
      num_docs: number;
      deleted_docs: number;
      size_in_bytes: number;
      committed: boolean;
      search: boolean;
      version: string;
      compound: boolean;
      attributes: Record<string, string>;
    }> = {};
    for (const segment of shard.luceneSegments) {
      if (segment.documents.length === 0) continue;
      const liveDocuments = segment.documents.reduce((count, document) =>
        count + (shard.documents.get(document.id)?.seqNo === document.seqNo ? 1 : 0), 0);
      const writerDocuments: LuceneStoredDocument[] = segment.documents.map((document, ordinal) => ({
        id: `${document.id}#${document.seqNo}#${ordinal}`,
        source: document.source,
        ...(document.rankVectorValues === undefined ? {} : { rankVectorValues: document.rankVectorValues }),
        version: document.version,
        seqNo: document.seqNo,
        primaryTerm: document.primaryTerm,
        ...(document.routing === undefined ? {} : { routing: document.routing }),
      }));
      const files = writeLuceneStoredDocumentsCommit(
        writerDocuments,
        {},
        state.metadata.mappings,
        state.metadata.settings,
      ).files;
      const segmentFiles = files.filter((file) => file.name.startsWith("_0."));
      const version = segmentFiles[0]?.writtenBy ?? "unknown";
      const attributes = includeVectorFormats
        ? vectorFormatAttributesForSegment(segment.documents, state.metadata.mappings)
        : {};
      segments[`_${segment.generation.toString(36)}`] = {
        generation: segment.generation,
        num_docs: liveDocuments,
        deleted_docs: segment.documents.length - liveDocuments,
        size_in_bytes: segmentFiles.reduce((total, file) => total + file.length, 0),
        committed: segment.committed,
        search: segment.search,
        version,
        compound: false,
        attributes,
      };
    }
    return {
      committedCount: Object.values(segments).filter((segment) => segment.committed).length,
      searchCount: Object.values(segments).filter((segment) => segment.search).length,
      segments,
    };
  }

  async getCcrShardSourceCommit(indexName: string, shardId: number): Promise<CcrRestoreSourceCommit> {
    const [restored, local] = await Promise.all([
      this.getCcrRestoredShardCommit(indexName, shardId),
      this.getCcrLocalShardCommit(indexName, shardId),
    ]);
    if (!restored) return local;
    if (restored.numDocs === local.numDocs
      && restored.commitUserData.max_seq_no === local.commitUserData.max_seq_no) {
      return restored;
    }
    return local;
  }

  async applyCcrShardChanges(
    indexName: string,
    shardId: number,
    response: CcrShardChangesResponse,
  ): Promise<{ applied: number; nextSeqNo: number }> {
    return this.#mutex.runExclusive(async () => {
      let state = this.#indices.get(indexName);
      if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
      this.#assertIndexOpen(state);
      const shard = state.shards[shardId];
      if (!shard) throw badRequest(`index [${indexName}] has no primary shard [${shardId}]`);

      let applied = 0;
      for (const operation of response.operations) {
        if (operation.seqNo < shard.nextSeqNo) continue;
        if (operation.seqNo > shard.nextSeqNo) {
          throw new Error(`CCR follower [${indexName}][${shardId}] expected sequence number [${shard.nextSeqNo}] but received [${operation.seqNo}]`);
        }

        let event: StoreEvent;
        if (operation.type === "noop") {
          event = {
            type: "advance-shard-sequence",
            index: indexName,
            shardId,
            seqNo: operation.seqNo,
            primaryTerm: operation.primaryTerm,
          };
        } else if (operation.type === "delete") {
          event = {
            type: "delete-document",
            index: indexName,
            id: operation.id,
            shardId,
            seqNo: operation.seqNo,
            primaryTerm: operation.primaryTerm,
          };
        } else {
          assertSource(operation.source);
          if (!Number.isSafeInteger(operation.version) || operation.version < 1
            || !Number.isSafeInteger(operation.primaryTerm) || operation.primaryTerm < 1) {
            throw new Error(`CCR follower [${indexName}][${shardId}] received invalid version metadata for document [${operation.id}]`);
          }
          const source = clone(operation.source);
          const inferred = inferMappings(state.metadata.mappings, source);
          const normalizedVectors = normalizeDenseVectorMappings(inferred.mappings, source);
          const normalizedRankVectors = normalizeRankVectorMappings(normalizedVectors.mappings, source);
          const defaultedVectors = normalizeDenseVectorIndexOptions(normalizedRankVectors.mappings, this.#licenseState);
          validateGeoPointMappings(defaultedVectors.mappings, source);
          validateGeoShapeMappings(defaultedVectors.mappings, source);
          validateCartesianPointMappings(defaultedVectors.mappings, source);
          validateCartesianShapeMappings(defaultedVectors.mappings, source);
          validateCompletionMappings(defaultedVectors.mappings, source);
          validateRankFeatureMappings(defaultedVectors.mappings, source);
          validateSparseVectorMappings(defaultedVectors.mappings, source);
          validateDenseVectorMappings(defaultedVectors.mappings);
          validateTokenCountMappings(defaultedVectors.mappings);
          validateRankVectorMappings(defaultedVectors.mappings, source);
          this.#assertDiskBbqLicense(defaultedVectors.mappings);
          this.#assertRankVectorsLicense(defaultedVectors.mappings);
          if (inferred.changed || normalizedVectors.changed || normalizedRankVectors.changed || defaultedVectors.changed) {
            const metadata: IndexMetadata = { ...state.metadata, mappings: defaultedVectors.mappings };
            const mappingEvent: StoreEvent = { type: "update-index-metadata", metadata, documentShardId: shardId };
            await this.#eventLog.append(mappingEvent);
            this.#applyEvent(mappingEvent);
            state = this.#indices.get(indexName)!;
          }
          const routedShard = shardForDocument(state.metadata, operation.id, operation.routing);
          if (routedShard !== shardId) {
            throw new Error(`CCR follower [${indexName}] routes document [${operation.id}] to shard [${routedShard}], expected [${shardId}]`);
          }
          const document: StoredDocument = {
            id: operation.id,
            shardId,
            source,
            ...rankVectorStorageProperties(state.metadata, source),
            version: operation.version,
            seqNo: operation.seqNo,
            primaryTerm: operation.primaryTerm,
            indexedAt: new Date().toISOString(),
            ...(operation.routing === undefined ? {} : { routing: operation.routing }),
          };
          event = { type: "put-document", index: indexName, document };
        }

        await this.#eventLog.append(event);
        this.#applyEvent(event);
        await this.#persistShardEvent(event as Extract<StoreEvent, {
          type: "put-document" | "delete-document" | "advance-shard-sequence"
        }>);
        applied += 1;
      }
      return { applied, nextSeqNo: shard.nextSeqNo };
    });
  }

  getMlTrainedModels(patterns = "_all"): MlTrainedModelRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlTrainedModels.values()]
      .filter((model) => requested.some((pattern) => pattern === "_all" || pattern === "*"
        || wildcardMatch(pattern, model.model_id) || model.aliases.some((alias) => wildcardMatch(pattern, alias))))
      .sort((left, right) => left.model_id.localeCompare(right.model_id))
      .map(clone);
  }

  getMlTrainedModel(modelId: string): MlTrainedModelRecord {
    const model = this.#mlTrainedModels.get(modelId)
      ?? [...this.#mlTrainedModels.values()].find((candidate) => candidate.aliases.includes(modelId));
    if (!model) throw notFound("resource_not_found_exception", `trained model [${modelId}] not found`);
    return clone(model);
  }

  async putMlTrainedModel(modelId: string, rawConfig: unknown): Promise<MlTrainedModelRecord> {
    return this.#mutex.runExclusive(async () => {
      if (this.#mlTrainedModels.has(modelId)) throw conflict("resource_already_exists_exception", `trained model [${modelId}] already exists`);
      const config = normalizeMlTrainedModelConfig(modelId, rawConfig);
      if (config.metadata !== undefined && !objectRecord(config.metadata)) throw badRequest("trained model [metadata] must be an object");
      const metadata = objectRecord(config.metadata) ?? {};
      const rawAliases = metadata.model_aliases ?? [];
      if (!Array.isArray(rawAliases) || rawAliases.some((alias) => typeof alias !== "string" || alias.length === 0)) {
        throw badRequest("trained model metadata [model_aliases] must be an array of non-empty strings");
      }
      const aliases = [...new Set(rawAliases as string[])];
      if ([...this.#mlTrainedModels.values()].some((candidate) => candidate.aliases.includes(modelId))) {
        throw conflict("resource_already_exists_exception", `trained model ID [${modelId}] is already assigned as an alias`);
      }
      for (const alias of aliases) {
        if (alias === modelId || /\d+$/.test(alias)) throw badRequest(`trained model alias [${alias}] cannot end in a number or match its model ID`);
        if (this.#mlTrainedModels.has(alias)) throw conflict("resource_already_exists_exception", `trained model alias [${alias}] matches an existing model ID`);
        if ([...this.#mlTrainedModels.values()].some((candidate) => candidate.aliases.includes(alias))) {
          throw conflict("resource_already_exists_exception", `trained model alias [${alias}] is already assigned`);
        }
      }
      config.metadata = { ...metadata, model_aliases: aliases };
      const inferredSize = typeof config.compressed_definition === "string"
        ? Buffer.byteLength(config.compressed_definition, "base64")
        : config.definition === undefined ? 0 : Buffer.byteLength(JSON.stringify(config.definition), "utf8");
      const requestedSize = config.model_size_bytes;
      const size = requestedSize === undefined ? inferredSize
        : byteSize(requestedSize) ?? (typeof requestedSize === "string" && /^\d+(?:\.\d+)?$/.test(requestedSize.trim()) ? Number(requestedSize) : undefined);
      if (size === undefined || !Number.isFinite(size) || size < 0) throw badRequest("trained model [model_size_bytes] must be a non-negative byte size");
      config.model_size_bytes = Math.floor(size);
      const model: MlTrainedModelRecord = {
        model_id: modelId,
        config,
        create_time: Date.now(),
        aliases,
        stats: { inference_count: 0, missing_all_fields_count: 0, error_count: 0, timeout_count: 0, cache_hit_count: 0, cache_miss_count: 0 },
      };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(model);
    });
  }

  async putMlTrainedModelDefinitionPart(modelId: string, part: number, rawBody: unknown): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlTrainedModels.get(modelId);
      if (!current) throw notFound("resource_not_found_exception", `trained model [${modelId}] not found`);
      const body = objectRecord(rawBody);
      if (!body || typeof body.definition !== "string") throw badRequest("trained model definition part requires [definition]");
      const bytes = Buffer.from(body.definition, "base64");
      if (bytes.length === 0 || bytes.toString("base64").replace(/=+$/, "") !== body.definition.replace(/=+$/, "")) {
        throw badRequest("trained model definition part [definition] must be a non-empty base64 string");
      }
      const totalParts = Number(body.total_parts);
      const totalLength = Number(body.total_definition_length);
      if (!Number.isSafeInteger(part) || part < 0 || !Number.isSafeInteger(totalParts) || totalParts < 1 || part >= totalParts) {
        throw badRequest("trained model definition part numbers must start at [0] and stay below [total_parts]");
      }
      if (!Number.isSafeInteger(totalLength) || totalLength < 1) throw badRequest("trained model [total_definition_length] must be a positive integer");
      const previous = current.definition_parts;
      if (previous && (previous.total_parts !== totalParts || previous.total_definition_length !== totalLength)) {
        throw conflict("conflict", "trained model definition parts must use a consistent [total_parts] and [total_definition_length]");
      }
      const parts = { ...(previous?.parts ?? {}) };
      const oldPart = parts[String(part)];
      if (oldPart !== undefined && oldPart !== body.definition) throw conflict("conflict", `trained model definition part [${part}] was already uploaded`);
      parts[String(part)] = body.definition;
      const definitionParts = { total_parts: totalParts, total_definition_length: totalLength, parts };
      let config = clone(current.config);
      const complete = completeMlTrainedModelDefinition(parts, totalParts);
      if (complete !== undefined) {
        if (mlTrainedModelUncompressedDefinitionLength(complete) !== totalLength) {
          throw badRequest("trained model definition length does not match [total_definition_length]");
        }
        config.compressed_definition = complete;
        const decoded = tryDecodeMlTrainedModelDefinition(complete);
        if (decoded) config = normalizeMlTrainedModelConfig(modelId, { ...config, definition: decoded });
      }
      const model = { ...clone(current), config, definition_parts: definitionParts };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putMlTrainedModelVocabulary(modelId: string, rawBody: unknown): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlTrainedModels.get(modelId);
      if (!current) throw notFound("resource_not_found_exception", `trained model [${modelId}] not found`);
      const body = objectRecord(rawBody);
      if (!body || !Array.isArray(body.vocabulary) || body.vocabulary.length === 0
        || body.vocabulary.some((entry) => typeof entry !== "string")) {
        throw badRequest("trained model vocabulary must be a non-empty array of strings");
      }
      if (body.merges !== undefined && (!Array.isArray(body.merges) || body.merges.some((entry) => typeof entry !== "string"))) {
        throw badRequest("trained model vocabulary [merges] must be an array of strings");
      }
      if (body.scores !== undefined && (!Array.isArray(body.scores) || body.scores.length !== body.vocabulary.length
        || body.scores.some((entry) => typeof entry !== "number" || !Number.isFinite(entry)))) {
        throw badRequest("trained model vocabulary [scores] must contain one finite number per vocabulary entry");
      }
      const modelType = current.config.model_type;
      if (modelType === "tree_ensemble") throw badRequest("trained model vocabulary is supported only for NLP models");
      const vocabulary = {
        vocabulary: body.vocabulary as string[],
        ...(body.merges === undefined ? {} : { merges: body.merges as string[] }),
        ...(body.scores === undefined ? {} : { scores: body.scores as number[] }),
      };
      const model = { ...clone(current), vocabulary };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteMlTrainedModel(modelId: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.getMlTrainedModel(modelId);
      if (current.deployment?.state === "started") throw conflict("resource_in_use_exception", `trained model [${current.model_id}] has an active deployment`);
      const serialized = JSON.stringify({ pipelines: [...this.#ingestPipelines], endpoints: [...this.#inferenceEndpoints] });
      if ([current.model_id, ...current.aliases].some((identifier) => serialized.includes(identifier))) {
        throw conflict("resource_in_use_exception", `trained model [${current.model_id}] is referenced by an inference endpoint or ingest pipeline`);
      }
      const event: StoreEvent = { type: "delete-ml-trained-model", modelId: current.model_id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putMlTrainedModelAlias(modelId: string, alias: string, reassign = false): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const model = this.getMlTrainedModel(modelId);
      if (!alias || alias === model.model_id || /\d+$/.test(alias)) {
        throw badRequest(`trained model alias [${alias}] cannot be empty, match a model ID, or end in a number`);
      }
      const owner = [...this.#mlTrainedModels.values()].find((candidate) => candidate.aliases.includes(alias));
      if (owner && owner.model_id !== model.model_id && !reassign) {
        throw conflict("resource_already_exists_exception", `trained model alias [${alias}] is already assigned to [${owner.model_id}]`);
      }
      if (owner && owner.model_id !== model.model_id) {
        const modelTarget = (candidate: MlTrainedModelRecord): unknown => {
          const definition = objectRecord(candidate.config.definition);
          const trainedModel = objectRecord(definition?.trained_model);
          const target = objectRecord(trainedModel?.tree) ?? objectRecord(trainedModel?.ensemble);
          return target?.target_type ?? candidate.config.model_type;
        };
        if (modelTarget(owner) !== modelTarget(model)) {
          throw conflict("resource_already_exists_exception", `trained model alias [${alias}] cannot be reassigned to a different model type`);
        }
      }
      const event: StoreEvent = { type: "put-ml-trained-model-alias", modelId: model.model_id, alias };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteMlTrainedModelAlias(modelId: string, alias: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const model = this.getMlTrainedModel(modelId);
      if (!model.aliases.includes(alias)) throw notFound("resource_not_found_exception", `trained model alias [${alias}] not found for [${model.model_id}]`);
      const event: StoreEvent = { type: "delete-ml-trained-model-alias", modelId: model.model_id, alias };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async startMlTrainedModelDeployment(modelId: string, rawOptions: unknown): Promise<MlTrainedModelRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.getMlTrainedModel(modelId);
      if (!trainedModelIsFullyDefined(current)) throw badRequest(`trained model [${current.model_id}] is not fully defined`);
      if (current.config.model_type !== "tree_ensemble") {
        throw badRequest(`trained model deployment runtime [${String(current.config.model_type ?? "unknown")}] is not available in this TypeScript server`);
      }
      if (current.deployment?.state === "started") throw conflict("deployment_already_exists_exception", `trained model deployment [${current.model_id}] is already started`);
      const options = objectRecord(rawOptions) ?? {};
      const allocations = Number(options.number_of_allocations ?? 1);
      const threads = Number(options.threads_per_allocation ?? 1);
      const queueCapacity = Number(options.queue_capacity ?? 1024);
      if (!Number.isSafeInteger(allocations) || allocations < 1) throw badRequest("deployment [number_of_allocations] must be a positive integer");
      if (!Number.isSafeInteger(threads) || threads < 1) throw badRequest("deployment [threads_per_allocation] must be a positive integer");
      if (!Number.isSafeInteger(queueCapacity) || queueCapacity < 0) throw badRequest("deployment [queue_capacity] must be a non-negative integer");
      if (options.priority !== undefined && options.priority !== "normal" && options.priority !== "low") {
        throw badRequest("deployment [priority] must be [normal] or [low]");
      }
      const priority: "low" | "normal" = options.priority === "low" ? "low" : "normal";
      const adaptive = objectRecord(options.adaptive_allocations);
      if (adaptive) {
        if (typeof adaptive.enabled !== "boolean") throw badRequest("deployment [adaptive_allocations.enabled] must be a boolean");
        const minimum = adaptive.min_number_of_allocations === undefined ? 0 : Number(adaptive.min_number_of_allocations);
        const maximum = adaptive.max_number_of_allocations === undefined ? undefined : Number(adaptive.max_number_of_allocations);
        if (!Number.isSafeInteger(minimum) || minimum < 0
          || maximum !== undefined && (!Number.isSafeInteger(maximum) || maximum < minimum)) {
          throw badRequest("deployment [adaptive_allocations] allocation bounds are invalid");
        }
        if (adaptive.enabled && options.number_of_allocations !== undefined) {
          throw badRequest("deployment [number_of_allocations] cannot be specified when adaptive allocations are enabled");
        }
      }
      const deployment = {
        deployment_id: typeof options.deployment_id === "string" && options.deployment_id ? options.deployment_id : current.model_id,
        state: "started" as const,
        start_time: Date.now(),
        number_of_allocations: adaptive?.enabled === true
          ? Number(adaptive.max_number_of_allocations ?? Math.max(1, Number(adaptive.min_number_of_allocations ?? 0)))
          : allocations,
        threads_per_allocation: threads,
        queue_capacity: queueCapacity,
        cache_size: typeof options.cache_size === "string" || typeof options.cache_size === "number"
          ? options.cache_size
          : String(current.config.model_size_bytes ?? "0b"),
        priority,
        ...(adaptive ? { adaptive_allocations: clone(adaptive) } : {}),
      };
      const model = { ...clone(current), deployment };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(model);
    });
  }

  async stopMlTrainedModelDeployment(modelId: string, options: { force?: boolean; allowNoMatch?: boolean } = {}): Promise<MlTrainedModelRecord | undefined> {
    return this.#mutex.runExclusive(async () => {
      let current: MlTrainedModelRecord;
      try {
        current = this.getMlTrainedModel(modelId);
      } catch (error) {
        if (options.allowNoMatch) return undefined;
        throw error;
      }
      if (!current.deployment || current.deployment.state === "stopped") {
        if (options.allowNoMatch) return undefined;
        throw notFound("resource_not_found_exception", `trained model deployment [${current.model_id}] not found`);
      }
      const serialized = JSON.stringify([...this.#ingestPipelines]);
      if (!options.force && serialized.includes(current.model_id)) {
        throw conflict("resource_in_use_exception", `trained model deployment [${current.model_id}] is used by an ingest pipeline; set [force] to stop it`);
      }
      const model = { ...clone(current), deployment: { ...current.deployment, state: "stopped" as const } };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(model);
    });
  }

  async updateMlTrainedModelDeployment(modelId: string, options: unknown): Promise<MlTrainedModelRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.getMlTrainedModel(modelId);
      if (!current.deployment || current.deployment.state !== "started") {
        throw notFound("resource_not_found_exception", `trained model deployment [${current.model_id}] is not started`);
      }
      const patch = objectRecord(options);
      if (!patch) throw badRequest("trained model deployment update must be an object");
      const deployment = { ...current.deployment };
      if (patch.number_of_allocations !== undefined) {
        const value = Number(patch.number_of_allocations);
        if (!Number.isSafeInteger(value) || value < 1) throw badRequest("deployment [number_of_allocations] must be a positive integer");
        deployment.number_of_allocations = value;
      }
      if (patch.threads_per_allocation !== undefined) {
        const value = Number(patch.threads_per_allocation);
        if (!Number.isSafeInteger(value) || value < 1) throw badRequest("deployment [threads_per_allocation] must be a positive integer");
        deployment.threads_per_allocation = value;
      }
      if (patch.queue_capacity !== undefined) {
        const value = Number(patch.queue_capacity);
        if (!Number.isSafeInteger(value) || value < 0) throw badRequest("deployment [queue_capacity] must be a non-negative integer");
        deployment.queue_capacity = value;
      }
      if (patch.priority === "normal" || patch.priority === "low") deployment.priority = patch.priority;
      if (typeof patch.cache_size === "string" || typeof patch.cache_size === "number") deployment.cache_size = patch.cache_size;
      const adaptive = objectRecord(patch.adaptive_allocations);
      if (adaptive) {
        if (typeof adaptive.enabled !== "boolean") throw badRequest("deployment [adaptive_allocations.enabled] must be a boolean");
        const minimum = adaptive.min_number_of_allocations === undefined ? 0 : Number(adaptive.min_number_of_allocations);
        const maximum = adaptive.max_number_of_allocations === undefined ? undefined : Number(adaptive.max_number_of_allocations);
        if (!Number.isSafeInteger(minimum) || minimum < 0
          || maximum !== undefined && (!Number.isSafeInteger(maximum) || maximum < minimum)) {
          throw badRequest("deployment [adaptive_allocations] allocation bounds are invalid");
        }
        if (adaptive.enabled && patch.number_of_allocations !== undefined) {
          throw badRequest("deployment [number_of_allocations] cannot be specified when adaptive allocations are enabled");
        }
        deployment.adaptive_allocations = clone(adaptive);
        deployment.number_of_allocations = adaptive.enabled
          ? Number(adaptive.max_number_of_allocations ?? adaptive.min_number_of_allocations ?? 1)
          : Number(patch.number_of_allocations ?? deployment.number_of_allocations);
      }
      const model = { ...clone(current), deployment };
      const event: StoreEvent = { type: "put-ml-trained-model", model };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(model);
    });
  }

  getMlTrainedModelStats(modelId = "_all"): MlTrainedModelRecord[] {
    return this.getMlTrainedModels(modelId);
  }

  async clearMlTrainedModelInferenceCache(modelId: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const model = this.getMlTrainedModel(modelId);
      const event: StoreEvent = { type: "clear-ml-trained-model-cache", modelId: model.model_id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async inferMlTrainedModel(modelId: string, docs: unknown[], inferenceConfig?: unknown): Promise<Record<string, unknown>> {
    return this.#mutex.runExclusive(async () => {
      const current = this.getMlTrainedModel(modelId);
      const cacheEnabled = current.deployment?.state === "started"
        && !/^0(?:\.0+)?(?:b|kb|mb|gb|tb)?$/i.test(String(current.deployment.cache_size).trim());
      const cacheKey = createHash("sha256").update(JSON.stringify({ docs, inferenceConfig })).digest("hex");
      const modelCache = this.#mlTrainedModelInferenceCache.get(current.model_id);
      const cached = cacheEnabled ? modelCache?.get(cacheKey) : undefined;
      const inferred = cached ?? inferMlTrainedModel(current, docs, inferenceConfig);
      if (cached && modelCache) {
        modelCache.delete(cacheKey);
        modelCache.set(cacheKey, cached);
      } else if (cacheEnabled) {
        const cache = modelCache ?? new Map<string, ReturnType<typeof inferMlTrainedModel>>();
        cache.set(cacheKey, clone(inferred));
        while (cache.size > 1024) cache.delete(cache.keys().next().value!);
        this.#mlTrainedModelInferenceCache.set(current.model_id, cache);
      }
      const updated: MlTrainedModelRecord = {
        ...clone(current),
        stats: {
          ...current.stats,
          inference_count: current.stats.inference_count + 1,
          missing_all_fields_count: current.stats.missing_all_fields_count + inferred.missing_all_fields_count,
          cache_hit_count: current.stats.cache_hit_count + (cached ? 1 : 0),
          cache_miss_count: current.stats.cache_miss_count + (cacheEnabled && !cached ? 1 : 0),
        },
      };
      const event: StoreEvent = { type: "put-ml-trained-model", model: updated };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { inference_results: inferred.inference_results };
    });
  }

  getMlDataFrameAnalytics(patterns = "_all"): MlDataFrameAnalyticsJobRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlDataFrameAnalytics.values()]
      .filter((job) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, job.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getMlDataFrameAnalyticsJob(id: string): MlDataFrameAnalyticsJobRecord {
    const job = this.#mlDataFrameAnalytics.get(id);
    if (!job) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
    return clone(job);
  }

  async putMlDataFrameAnalyticsJob(id: string, rawConfig: unknown): Promise<MlDataFrameAnalyticsJobRecord> {
    return this.#mutex.runExclusive(async () => {
      if (this.#mlDataFrameAnalytics.has(id)) throw conflict("resource_already_exists_exception", `data frame analytics job [${id}] already exists`);
      const config = normalizeMlDataFrameAnalyticsConfig(id, rawConfig);
      const now = Date.now();
      const job: MlDataFrameAnalyticsJobRecord = {
        id,
        config,
        create_time: now,
        state: "stopped",
        progress: [],
        stats: { documents_processed: 0, documents_indexed: 0, model_bytes: 0, feature_count: 0 },
      };
      const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async updateMlDataFrameAnalyticsJob(id: string, rawPatch: unknown): Promise<MlDataFrameAnalyticsJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlDataFrameAnalytics.get(id);
      if (!current) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
      if (current.state === "starting" || current.state === "started") {
        throw conflict("job_already_open_exception", `data frame analytics job [${id}] must be stopped before it can be updated`);
      }
      const config = normalizeMlDataFrameAnalyticsConfig(id, rawPatch, current.config);
      const job: MlDataFrameAnalyticsJobRecord = { ...clone(current), config, state: "stopped" };
      delete job.reason;
      const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async deleteMlDataFrameAnalyticsJob(id: string, options: { force?: boolean; deleteDestination?: boolean } = {}): Promise<void> {
    const destination = await this.#mutex.runExclusive(async () => {
      const current = this.#mlDataFrameAnalytics.get(id);
      if (!current) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
      if (!options.force && (current.state === "starting" || current.state === "started")) {
        throw conflict("job_already_open_exception", `data frame analytics job [${id}] must be stopped before it can be deleted`);
      }
      const event: StoreEvent = { type: "delete-ml-data-frame-analytics", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      const config = objectRecord(current.config.dest);
      return typeof config?.index === "string" ? config.index : undefined;
    });
    if (options.deleteDestination && destination && ![...this.#mlDataFrameAnalytics.values()].some((job) =>
      objectRecord(job.config.dest)?.index === destination)) {
      if (this.#indices.has(destination)) await this.deleteIndex(destination);
    }
  }

  async startMlDataFrameAnalyticsJob(id: string): Promise<MlDataFrameAnalyticsJobRecord> {
    const starting = await this.#mutex.runExclusive(async () => {
      const current = this.#mlDataFrameAnalytics.get(id);
      if (!current) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
      if (this.#mlUpgradeMode) throw conflict("ml_upgrade_mode_exception", "data frame analytics jobs cannot be started while machine learning is in upgrade mode");
      if (current.state === "starting" || current.state === "started") {
        throw conflict("job_already_open_exception", `data frame analytics job [${id}] is already started`);
      }
      const job: MlDataFrameAnalyticsJobRecord = {
        ...clone(current),
        state: "starting",
        progress: [{ phase: "reindexing", progress_percent: 0 }],
      };
      delete job.reason;
      const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return job;
    });

    const startedAt = performance.now();
    try {
      const source = objectRecord(starting.config.source) ?? {};
      const sourceIndices = Array.isArray(source.index) ? source.index.join(",") : String(source.index ?? "");
      const metadata = this.listIndices(sourceIndices);
      const sourceNames = new Set(metadata.map((index) => index.name));
      const destination = objectRecord(starting.config.dest) ?? {};
      const destinationIndex = String(destination.index ?? "");
      if (!destinationIndex) throw badRequest("data frame analytics configuration requires [dest.index]");
      if (sourceNames.has(destinationIndex)) throw badRequest("data frame analytics destination index must not be one of the source indices");
      if (!this.#indices.has(destinationIndex)) {
        await this.createIndex(destinationIndex, metadata.length > 0
          ? { mappings: metadata[0]!.mappings }
          : {});
      }
      const documents = this.documentsMatchingQuery(sourceIndices, source.query ?? { match_all: {} });
      const result = runMlDataFrameAnalytics(id, starting.config, documents);
      for (const output of result.outputs) {
        await this.indexDocument(destinationIndex, output.id, output.source);
      }
      return this.#mutex.runExclusive(async () => {
        const current = this.#mlDataFrameAnalytics.get(id);
        if (!current) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
        const job: MlDataFrameAnalyticsJobRecord = {
          ...clone(current),
          state: "stopped",
          progress: [{ phase: "reindexing", progress_percent: 100 }],
          stats: {
            documents_processed: result.documentsProcessed,
            documents_indexed: result.outputs.length,
            model_bytes: result.modelBytes,
            feature_count: result.featureNames.length,
            training_docs_count: result.trainingDocuments,
            processing_time_ms: Math.max(0, performance.now() - startedAt),
            assignment_explanation: "data frame analytics completed on the local node",
          },
        };
        const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
        return clone(job);
      });
    } catch (error) {
      await this.#mutex.runExclusive(async () => {
        const current = this.#mlDataFrameAnalytics.get(id);
        if (!current) return;
        const job: MlDataFrameAnalyticsJobRecord = {
          ...clone(current),
          state: "failed",
          reason: error instanceof Error ? error.message : String(error),
          progress: [{ phase: "reindexing", progress_percent: 0 }],
        };
        const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
      throw error;
    }
  }

  async stopMlDataFrameAnalyticsJob(id: string): Promise<MlDataFrameAnalyticsJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlDataFrameAnalytics.get(id);
      if (!current) throw notFound("resource_not_found_exception", `data frame analytics job [${id}] not found`);
      const job: MlDataFrameAnalyticsJobRecord = { ...clone(current), state: "stopped" };
      const event: StoreEvent = { type: "put-ml-data-frame-analytics", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  previewMlDataFrameAnalytics(rawConfig: unknown, limit = 100): { feature_values: Array<Record<string, unknown>> } {
    const config = normalizeMlDataFrameAnalyticsConfig(undefined, rawConfig, undefined, false);
    const source = objectRecord(config.source) ?? {};
    const sourceIndices = Array.isArray(source.index) ? source.index.join(",") : String(source.index ?? "");
    const documents = this.documentsMatchingQuery(sourceIndices, source.query ?? { match_all: {} });
    return previewMlDataFrameAnalytics(config, documents, limit);
  }

  explainMlDataFrameAnalytics(rawConfig: unknown): Record<string, unknown> {
    const config = normalizeMlDataFrameAnalyticsConfig(undefined, rawConfig, undefined, false);
    const source = objectRecord(config.source) ?? {};
    const sourceIndices = Array.isArray(source.index) ? source.index.join(",") : String(source.index ?? "");
    const documents = this.documentsMatchingQuery(sourceIndices, source.query ?? { match_all: {} });
    return explainMlDataFrameAnalytics(config, documents);
  }

  evaluateMlDataFrameAnalytics(rawConfig: unknown): Record<string, unknown> {
    const config = objectRecord(rawConfig);
    if (!config || typeof config.index !== "string" || config.index.length === 0) {
      throw badRequest("data frame evaluation requires [index]");
    }
    return evaluateMlDataFrameAnalytics(config, this.documentsMatchingQuery(config.index, config.query ?? { match_all: {} }));
  }

  getMlAnomalyJobs(patterns = "_all"): MlAnomalyJobRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlAnomalyJobs.values()]
      .filter((job) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, job.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  #createMlAnomalyModelSnapshot(job: MlAnomalyJobRecord, requestedTime = Date.now()): MlAnomalyModelSnapshot {
    const previousTimes = (job.modelSnapshots ?? []).map((snapshot) => snapshot.timestamp + 1);
    const timestamp = Math.max(Math.floor(requestedTime), ...previousTimes);
    const snapshotId = String(timestamp);
    const modelState = clone(job.modelState ?? {});
    const dataStats = job.dataStats ? clone(job.dataStats) : undefined;
    const results = job.results ? clone(job.results) : undefined;
    const modelBytes = Buffer.byteLength(JSON.stringify(modelState), "utf8");
    const resultBuckets = results?.buckets ?? [];
    const latestResultTimestamp = resultBuckets.reduce<number | undefined>((latest, bucket) => {
      const value = Number(bucket.timestamp);
      return Number.isFinite(value) ? Math.max(latest ?? Number.NEGATIVE_INFINITY, value) : latest;
    }, undefined);
    const analysisLimits = objectRecord(job.config.analysis_limits) ?? {};
    const snapshot: MlAnomalyModelSnapshot = {
      job_id: job.id,
      ...(typeof job.config.description === "string" ? { description: job.config.description } : {}),
      ...(dataStats?.latest_record_timestamp === undefined ? {} : { latest_record_time_stamp: dataStats.latest_record_timestamp }),
      ...(latestResultTimestamp === undefined ? {} : { latest_result_time_stamp: latestResultTimestamp }),
      min_version: "9.6.0",
      model_size_stats: {
        bucket_allocation_failures_count: 0,
        job_id: job.id,
        log_time: new Date(timestamp).toISOString(),
        memory_status: "ok",
        model_bytes: modelBytes,
        model_bytes_exceeded: 0,
        model_bytes_memory_limit: analysisLimits.model_memory_limit ?? "1gb",
        output_memory_allocator_bytes: modelBytes,
        peak_model_bytes: modelBytes,
        assignment_memory_basis: "model_memory_limit",
        result_type: "model_size_stats",
        total_by_field_count: 0,
        total_over_field_count: 0,
        total_partition_field_count: 0,
        categorization_status: "ok",
        categorized_doc_count: 0,
        dead_category_count: 0,
        failed_category_count: 0,
        frequent_category_count: 0,
        rare_category_count: 0,
        total_category_count: 0,
        timestamp,
      },
      modelState,
      ...(dataStats === undefined ? {} : { dataStats }),
      ...(results === undefined ? {} : { results }),
      ...(job.categories === undefined ? {} : { categories: clone(job.categories) }),
      retain: false,
      snapshot_doc_count: Object.keys(modelState).length + (results?.records.length ?? 0) + resultBuckets.length,
      snapshot_id: snapshotId,
      timestamp,
    };
    return snapshot;
  }

  getMlAnomalyModelSnapshots(jobId: string, selector = "_all"): MlAnomalyModelSnapshot[] {
    const job = this.getMlAnomalyJob(jobId);
    const requested = selector.split(",").map((value) => value.trim()).filter(Boolean);
    return (job.modelSnapshots ?? [])
      .filter((snapshot) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, snapshot.snapshot_id)))
      .sort((left, right) => left.timestamp - right.timestamp)
      .map(clone);
  }

  async deleteMlAnomalyModelSnapshot(jobId: string, snapshotId: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      const snapshot = (current.modelSnapshots ?? []).find((entry) => entry.snapshot_id === snapshotId);
      if (!snapshot) throw notFound("resource_not_found_exception", `model snapshot [${snapshotId}] for job [${jobId}] not found`);
      if (current.config.model_snapshot_id === snapshotId) {
        throw conflict("snapshot_in_use_exception", `model snapshot [${snapshotId}] is the current snapshot for job [${jobId}]`);
      }
      const job: MlAnomalyJobRecord = {
        ...clone(current),
        modelSnapshots: (current.modelSnapshots ?? []).filter((entry) => entry.snapshot_id !== snapshotId),
      };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async updateMlAnomalyModelSnapshot(
    jobId: string,
    snapshotId: string,
    rawPatch: unknown,
  ): Promise<MlAnomalyModelSnapshot> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      const patch = objectRecord(rawPatch);
      if (!patch) throw badRequest("model snapshot update must be an object");
      const snapshots = clone(current.modelSnapshots ?? []);
      const index = snapshots.findIndex((entry) => entry.snapshot_id === snapshotId);
      if (index < 0) throw notFound("resource_not_found_exception", `model snapshot [${snapshotId}] for job [${jobId}] not found`);
      const snapshot = snapshots[index]!;
      if (Object.hasOwn(patch, "description")) {
        if (typeof patch.description !== "string") throw badRequest("model snapshot [description] must be a string");
        snapshot.description = patch.description;
      }
      if (Object.hasOwn(patch, "retain")) {
        if (typeof patch.retain !== "boolean") throw badRequest("model snapshot [retain] must be a boolean");
        snapshot.retain = patch.retain;
      }
      snapshots[index] = snapshot;
      const job: MlAnomalyJobRecord = { ...clone(current), modelSnapshots: snapshots };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(snapshot);
    });
  }

  async revertMlAnomalyModelSnapshot(
    jobId: string,
    snapshotId: string,
    deleteInterveningResults = false,
  ): Promise<MlAnomalyModelSnapshot> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      if (current.state !== "closed") throw conflict("job_already_open_exception", `anomaly detection job [${jobId}] must be closed before reverting a model snapshot`);
      const snapshot = snapshotId === "empty"
        ? undefined
        : (current.modelSnapshots ?? []).find((entry) => entry.snapshot_id === snapshotId);
      if (snapshotId !== "empty" && !snapshot) {
        throw notFound("resource_not_found_exception", `model snapshot [${snapshotId}] for job [${jobId}] not found`);
      }
      const job: MlAnomalyJobRecord = { ...clone(current), modelState: clone(snapshot?.modelState ?? {}) };
      if (deleteInterveningResults) {
        if (snapshot?.dataStats) job.dataStats = clone(snapshot.dataStats);
        else delete job.dataStats;
        if (snapshot?.results) job.results = clone(snapshot.results);
        else delete job.results;
        if (snapshot?.categories) job.categories = clone(snapshot.categories);
        else delete job.categories;
      }
      job.config = { ...clone(current.config), model_snapshot_id: snapshotId };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return snapshot ? clone(snapshot) : this.#createMlAnomalyModelSnapshot(job);
    });
  }

  async upgradeMlAnomalyModelSnapshot(jobId: string, snapshotId: string): Promise<MlAnomalyModelSnapshot> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      if (current.state !== "closed") throw conflict("job_already_open_exception", `anomaly detection job [${jobId}] must be closed before upgrading a model snapshot`);
      if (current.config.model_snapshot_id === snapshotId) {
        throw conflict("snapshot_in_use_exception", `model snapshot [${snapshotId}] is the current snapshot for job [${jobId}]`);
      }
      const snapshots = clone(current.modelSnapshots ?? []);
      const index = snapshots.findIndex((entry) => entry.snapshot_id === snapshotId);
      if (index < 0) throw notFound("resource_not_found_exception", `model snapshot [${snapshotId}] for job [${jobId}] not found`);
      snapshots[index] = { ...snapshots[index]!, min_version: "9.6.0" };
      const job: MlAnomalyJobRecord = { ...clone(current), modelSnapshots: snapshots };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(snapshots[index]!);
    });
  }

  async createMlAnomalyForecast(
    jobId: string,
    options: { durationMs: number; expiresInMs: number; maxModelMemory: string },
  ): Promise<MlAnomalyForecastRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      if (current.state !== "opened") throw conflict("job_not_open_exception", `anomaly detection job [${jobId}] must be open to create a forecast`);
      const analysisConfig = objectRecord(current.config.analysis_config) ?? {};
      const detectors = Array.isArray(analysisConfig.detectors) ? analysisConfig.detectors.map(objectRecord) : [];
      if (detectors.some((detector) => typeof detector?.over_field_name === "string")) {
        throw badRequest("forecasts are not supported for anomaly detection jobs that perform population analysis");
      }
      if (!Number.isFinite(options.durationMs) || options.durationMs <= 0) throw badRequest("forecast [duration] must be a positive duration");
      if (!Number.isFinite(options.expiresInMs) || options.expiresInMs < 0) throw badRequest("forecast [expires_in] must be a non-negative duration");
      const latestTimestamp = current.dataStats?.latest_record_timestamp;
      if (latestTimestamp === undefined) throw conflict("no_data_to_forecast_exception", `anomaly detection job [${jobId}] has no processed data to forecast`);
      const bucketSpanMs = mlDurationMilliseconds(analysisConfig.bucket_span ?? "5m", "bucket_span");
      const bucketCount = Math.ceil(options.durationMs / bucketSpanMs);
      if (!Number.isSafeInteger(bucketCount) || bucketCount > 10_000) {
        throw badRequest("forecast [duration] exceeds the supported 10000 bucket horizon");
      }
      const forecastId = randomUUID();
      const createdAt = Date.now();
      const forecastStart = Math.floor(latestTimestamp / bucketSpanMs) * bucketSpanMs;
      const results: Array<Record<string, unknown>> = [];
      const rawDetectors = Array.isArray(analysisConfig.detectors) ? analysisConfig.detectors : [];
      for (const [modelKey, model] of Object.entries(current.modelState ?? {})) {
        let series: unknown;
        try {
          series = JSON.parse(modelKey) as unknown;
        } catch {
          continue;
        }
        const seriesKey = Array.isArray(series) ? series : [];
        const detectorIndex = Number(seriesKey[0]);
        if (!Number.isSafeInteger(detectorIndex) || detectorIndex < 0) continue;
        const detector = objectRecord(rawDetectors[detectorIndex]) ?? {};
        const labels = objectRecord(seriesKey[1]) ?? {};
        const deviation = model.count < 2 ? 0 : Math.sqrt(Math.max(0, model.m2 / (model.count - 1)));
        for (let step = 1; step <= bucketCount; step += 1) {
          const timestamp = forecastStart + step * bucketSpanMs;
          results.push({
            bucket_span: bucketSpanMs / 1_000,
            detector_index: detectorIndex,
            field_name: typeof detector.field_name === "string" ? detector.field_name : "_count",
            forecast_id: forecastId,
            forecast_lower: model.mean - 1.96 * deviation,
            forecast_prediction: model.mean,
            forecast_upper: model.mean + 1.96 * deviation,
            function: detector.function,
            job_id: jobId,
            result_type: "model_forecast",
            timestamp,
            timestamp_string: new Date(timestamp).toISOString(),
            ...labels,
          });
          if (results.length >= 100_000) break;
        }
        if (results.length >= 100_000) break;
      }
      const forecast: MlAnomalyForecastRecord = {
        forecast_id: forecastId,
        job_id: jobId,
        create_timestamp: createdAt,
        ...(options.expiresInMs === 0 ? {} : { expires_at: createdAt + options.expiresInMs }),
        duration_ms: options.durationMs,
        max_model_memory: options.maxModelMemory,
        results,
      };
      const job: MlAnomalyJobRecord = { ...clone(current), forecasts: [...(current.forecasts ?? []), forecast] };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(forecast);
    });
  }

  async deleteMlAnomalyForecasts(jobId: string, selector = "_all", allowNoForecasts = true): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(jobId);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      const forecasts = current.forecasts ?? [];
      if (forecasts.length === 0 && !allowNoForecasts) {
        throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] has no forecasts to delete`);
      }
      const requested = selector.split(",").map((value) => value.trim()).filter(Boolean);
      const deleteAll = requested.length === 0 || requested.some((value) => value === "_all" || value === "*");
      const retained = deleteAll ? [] : forecasts.filter((forecast) =>
        !requested.some((pattern) => wildcardMatch(pattern, forecast.forecast_id)));
      if (!deleteAll && retained.length === forecasts.length && !allowNoForecasts) {
        throw notFound("resource_not_found_exception", `no forecasts match [${selector}] for job [${jobId}]`);
      }
      const job: MlAnomalyJobRecord = { ...clone(current), forecasts: retained };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteExpiredMlData(selector = "_all"): Promise<void> {
    const requested = selector.split(",").map((value) => value.trim()).filter(Boolean);
    const patterns = requested.length > 0 ? requested : ["_all"];
    const now = Date.now();
    const dayMilliseconds = 24 * 60 * 60 * 1_000;
    await this.#mutex.runExclusive(async () => {
      for (const current of this.#mlAnomalyJobs.values()) {
        const groups = Array.isArray(current.config.groups)
          ? current.config.groups.filter((value): value is string => typeof value === "string")
          : [];
        const selected = patterns.some((pattern) => pattern === "_all" || pattern === "*"
          || wildcardMatch(pattern, current.id)
          || groups.some((group) => wildcardMatch(pattern, group)));
        if (!selected) continue;

        const job: MlAnomalyJobRecord = clone(current);
        let changed = false;
        const resultsRetentionDays = current.config.results_retention_days;
        if (typeof resultsRetentionDays === "number" && Number.isFinite(resultsRetentionDays)
          && resultsRetentionDays >= 0 && current.results) {
          const latestBucketTimestamp = current.results.buckets.reduce<number | undefined>((latest, bucket) => {
            const timestamp = Number(bucket.timestamp);
            return Number.isFinite(timestamp) ? Math.max(latest ?? Number.NEGATIVE_INFINITY, timestamp) : latest;
          }, undefined);
          if (latestBucketTimestamp !== undefined) {
            const cutoff = latestBucketTimestamp - resultsRetentionDays * dayMilliseconds;
            const records = current.results.records.filter((record) => {
              const timestamp = Number(record.timestamp);
              return !Number.isFinite(timestamp) || timestamp >= cutoff;
            });
            const buckets = current.results.buckets.filter((bucket) => {
              const timestamp = Number(bucket.timestamp);
              return !Number.isFinite(timestamp) || timestamp >= cutoff;
            });
            if (records.length !== current.results.records.length || buckets.length !== current.results.buckets.length) {
              job.results = { records, buckets };
              changed = true;
            }
          }
        }

        const snapshots = current.modelSnapshots ?? [];
        if (snapshots.length > 0) {
          const latestSnapshotTimestamp = snapshots.reduce((latest, snapshot) => Math.max(latest, snapshot.timestamp), Number.NEGATIVE_INFINITY);
          const configuredSnapshotRetention = current.config.model_snapshot_retention_days;
          const snapshotRetentionDays = typeof configuredSnapshotRetention === "number"
            && Number.isFinite(configuredSnapshotRetention) && configuredSnapshotRetention >= 0
            ? configuredSnapshotRetention : 10;
          const configuredDailyRetention = current.config.daily_model_snapshot_retention_after_days;
          const dailyRetentionDays = typeof configuredDailyRetention === "number"
            && Number.isFinite(configuredDailyRetention) && configuredDailyRetention >= 0
            ? Math.min(configuredDailyRetention, snapshotRetentionDays)
            : Math.min(1, snapshotRetentionDays);
          const retentionCutoff = latestSnapshotTimestamp - snapshotRetentionDays * dayMilliseconds;
          const dailyRetentionCutoff = latestSnapshotTimestamp - dailyRetentionDays * dayMilliseconds;
          const firstSnapshotByDay = new Map<number, MlAnomalyModelSnapshot>();
          for (const snapshot of snapshots) {
            if (snapshot.timestamp < retentionCutoff || snapshot.timestamp >= dailyRetentionCutoff) continue;
            const day = Math.floor(snapshot.timestamp / dayMilliseconds);
            const existing = firstSnapshotByDay.get(day);
            if (!existing || snapshot.timestamp < existing.timestamp) firstSnapshotByDay.set(day, snapshot);
          }
          const retainedSnapshots = snapshots.filter((snapshot) => {
            if (snapshot.retain || snapshot.snapshot_id === current.config.model_snapshot_id) return true;
            if (snapshot.timestamp < retentionCutoff) return false;
            if (snapshot.timestamp >= dailyRetentionCutoff) return true;
            return firstSnapshotByDay.get(Math.floor(snapshot.timestamp / dayMilliseconds))?.snapshot_id === snapshot.snapshot_id;
          });
          if (retainedSnapshots.length !== snapshots.length) {
            job.modelSnapshots = retainedSnapshots;
            changed = true;
          }
        }

        const forecasts = current.forecasts ?? [];
        const activeForecasts = forecasts.filter((forecast) => forecast.expires_at === undefined || forecast.expires_at > now);
        if (activeForecasts.length !== forecasts.length) {
          job.forecasts = activeForecasts;
          changed = true;
        }

        if (changed) {
          const event: StoreEvent = { type: "put-ml-anomaly-job", job };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
      }
    });
  }

  getMlAnomalyJob(id: string): MlAnomalyJobRecord {
    const job = this.#mlAnomalyJobs.get(id);
    if (!job) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
    return clone(job);
  }

  async postMlAnomalyData(id: string, input: unknown): Promise<MlAnomalyDataResponse> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", "anomaly detection job [" + id + "] not found");
      const { response, delta } = processMlAnomalyInput(current, input);
      const event: StoreEvent = { type: "process-ml-anomaly-data", jobId: id, ...delta };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return response;
    });
  }

  flushMlAnomalyJob(id: string): { flushed: false; last_finalized_bucket_end: number } {
    const job = this.#mlAnomalyJobs.get(id);
    if (!job) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
    if (job.state !== "opened") {
      throw conflict("job_not_open_exception", `anomaly detection job [${id}] must be open to flush data`);
    }
    const analysisConfig = objectRecord(job.config.analysis_config) ?? {};
    const bucketSpan = mlDurationMilliseconds(analysisConfig.bucket_span ?? "5m", "bucket_span");
    const latestTimestamp = job.dataStats?.latest_record_timestamp;
    const lastFinalizedBucketEnd = latestTimestamp === undefined
      ? 0
      : Math.floor(latestTimestamp / bucketSpan) * bucketSpan + bucketSpan;
    return { flushed: false, last_finalized_bucket_end: lastFinalizedBucketEnd };
  }

  async resetMlAnomalyJob(id: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
      if (current.state !== "closed") {
        throw conflict("job_already_open_exception", `anomaly detection job [${id}] must be closed before it can be reset`);
      }
      const job: MlAnomalyJobRecord = { ...clone(current) };
      delete job.dataStats;
      delete job.modelState;
      delete job.results;
      delete job.forecasts;
      delete job.categories;
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putMlAnomalyJob(id: string, rawConfig: unknown): Promise<MlAnomalyJobRecord> {
    return this.#mutex.runExclusive(async () => {
      if (this.#mlAnomalyJobs.has(id)) throw conflict("resource_already_exists_exception", `anomaly detection job [${id}] already exists`);
      let config = normalizeMlAnomalyJobConfig(id, rawConfig);
      const datafeeds: MlDatafeedRecord[] = [];
      const embeddedDatafeed = objectRecord(config.datafeed_config);
      if (embeddedDatafeed) {
        const datafeedId = typeof embeddedDatafeed.datafeed_id === "string" ? embeddedDatafeed.datafeed_id : undefined;
        if (!datafeedId) throw badRequest("embedded [datafeed_config] requires [datafeed_id]");
        if ([...this.#mlDatafeeds.values()].some((datafeed) => datafeed.config.job_id === id)) {
          throw conflict("resource_already_exists_exception", "anomaly detection job [" + id + "] already has a datafeed");
        }
        if (this.#mlDatafeeds.has(datafeedId)) throw conflict("resource_already_exists_exception", `datafeed [${datafeedId}] already exists`);
        const datafeedConfig = normalizeMlDatafeedConfig(datafeedId, embeddedDatafeed, id);
        if (datafeedConfig.job_id !== id) throw badRequest("embedded datafeed [job_id] must match the anomaly detection job ID");
        const datafeed: MlDatafeedRecord = {
          id: datafeedId,
          config: datafeedConfig,
          create_time: Date.now(),
          state: "stopped",
          buckets_count: 0,
          search_count: 0,
        };
        datafeeds.push(datafeed);
        config = { ...config, datafeed_config: datafeedConfig };
      }
      const job: MlAnomalyJobRecord = { id, config, create_time: Date.now(), state: "closed" };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job, datafeeds };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async updateMlAnomalyJob(id: string, rawConfig: unknown): Promise<MlAnomalyJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
      if (current.state !== "closed") throw conflict("job_already_open_exception", `anomaly detection job [${id}] must be closed before it can be updated`);
      const patch = objectRecord(rawConfig);
      if (patch && Object.hasOwn(patch, "datafeed_config")) {
        throw badRequest("update the datafeed through the datafeed API");
      }
      const job: MlAnomalyJobRecord = {
        ...clone(current),
        config: normalizeMlAnomalyJobConfig(id, rawConfig, current.config),
      };
      const event: StoreEvent = { type: "put-ml-anomaly-job", job };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async setMlAnomalyJobState(id: string, state: "closed" | "opened"): Promise<MlAnomalyJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
      if (current.state === state) return clone(current);
      if (state === "opened" && this.#mlUpgradeMode) {
        throw conflict("ml_upgrade_mode_exception", "anomaly detection jobs cannot be opened while machine learning is in upgrade mode");
      }
      const now = Date.now();
      const job: MlAnomalyJobRecord = { ...clone(current), state };
      if (state === "opened") job.opened_time = now;
      else {
        delete job.opened_time;
        if ((current.dataStats?.processed_record_count ?? 0) > 0) {
          const snapshot = this.#createMlAnomalyModelSnapshot(current, now);
          job.modelSnapshots = [...(current.modelSnapshots ?? []), snapshot];
          job.config = { ...clone(current.config), model_snapshot_id: snapshot.snapshot_id };
        }
      }
      const datafeeds = state === "closed"
        ? [...this.#mlDatafeeds.values()]
          .filter((datafeed) => datafeed.config.job_id === id && datafeed.state !== "stopped")
          .map((datafeed): MlDatafeedRecord => ({ ...clone(datafeed), state: "stopped" }))
        : [];
      const event: StoreEvent = { type: "put-ml-anomaly-job", job, datafeeds };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async deleteMlAnomalyJob(id: string, force = false): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlAnomalyJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", `anomaly detection job [${id}] not found`);
      const datafeeds = [...this.#mlDatafeeds.values()].filter((datafeed) => datafeed.config.job_id === id);
      if (!force && (current.state !== "closed" || datafeeds.some((datafeed) => datafeed.state !== "stopped"))) {
        throw conflict("job_already_open_exception", `anomaly detection job [${id}] and its datafeeds must be closed before deletion`);
      }
      const event: StoreEvent = { type: "delete-ml-anomaly-job", id, datafeedIds: datafeeds.map(({ id: datafeedId }) => datafeedId) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getMlDatafeeds(patterns = "_all"): MlDatafeedRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlDatafeeds.values()]
      .filter((datafeed) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, datafeed.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getMlFilters(patterns = "_all"): MlFilterRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlFilters.values()]
      .filter((filter) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, filter.filter_id)))
      .sort((left, right) => left.filter_id.localeCompare(right.filter_id))
      .map(clone);
  }

  getMlCalendars(patterns = "_all"): Array<Omit<MlCalendarRecord, "events">> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlCalendars.values()]
      .filter((calendar) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, calendar.calendar_id)))
      .sort((left, right) => left.calendar_id.localeCompare(right.calendar_id))
      .map((calendar) => {
        const { events: _events, ...metadata } = clone(calendar);
        return metadata;
      });
  }

  getMlCalendar(id: string): Omit<MlCalendarRecord, "events"> {
    const calendar = this.#mlCalendars.get(id);
    if (!calendar) throw notFound("resource_not_found_exception", `calendar [${id}] not found`);
    const { events: _events, ...metadata } = clone(calendar);
    return metadata;
  }

  getMlCalendarEvents(patterns = "_all"): MlCalendarEvent[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#mlCalendars.values()]
      .filter((calendar) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, calendar.calendar_id)))
      .flatMap((calendar) => calendar.events.map(clone))
      .sort((left, right) => Number(left.start_time) - Number(right.start_time) || left.event_id.localeCompare(right.event_id));
  }

  async putMlCalendar(id: string, rawConfig: unknown): Promise<Omit<MlCalendarRecord, "events">> {
    normalizeMlIdentifier(id, "calendar_id");
    const config = objectRecord(rawConfig);
    if (!config) throw badRequest("calendar configuration must be an object");
    if (config.description !== undefined && typeof config.description !== "string") {
      throw badRequest("calendar [description] must be a string");
    }
    if (config.job_ids !== undefined
      && !(typeof config.job_ids === "string" || Array.isArray(config.job_ids) && config.job_ids.every((jobId) => typeof jobId === "string"))) {
      throw badRequest("calendar [job_ids] must be a string or an array of strings");
    }
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlCalendars.get(id);
      const rawJobIds = config.job_ids;
      const jobIds = rawJobIds === undefined ? current?.job_ids ?? []
        : typeof rawJobIds === "string" ? rawJobIds.split(",").map((jobId) => jobId.trim()).filter(Boolean)
          : rawJobIds as string[];
      const description = typeof config.description === "string" ? config.description : current?.description;
      const calendar: MlCalendarRecord = {
        calendar_id: id,
        job_ids: [...new Set(jobIds)],
        events: current?.events ?? [],
        ...(description === undefined ? {} : { description }),
      };
      const event: StoreEvent = { type: "put-ml-calendar", calendar };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      const { events: _events, ...metadata } = clone(calendar);
      return metadata;
    });
  }

  async deleteMlCalendar(id: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#mlCalendars.has(id)) throw notFound("resource_not_found_exception", `calendar [${id}] not found`);
      const event: StoreEvent = { type: "delete-ml-calendar", calendarId: id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async addMlCalendarEvents(id: string, rawEvents: unknown): Promise<MlCalendarEvent[]> {
    if (!Array.isArray(rawEvents) || rawEvents.length === 0) throw badRequest("calendar event request requires one or more [events]");
    const events = rawEvents.map((rawEvent): MlCalendarEvent => {
      const input = objectRecord(rawEvent);
      if (!input || typeof input.description !== "string") throw badRequest("each calendar event requires a [description]");
      const startTime = mlCalendarTimestamp(input.start_time, "start_time");
      const endTime = mlCalendarTimestamp(input.end_time, "end_time");
      if (endTime <= startTime) throw badRequest("calendar event [end_time] must be later than [start_time]");
      for (const field of ["skip_result", "skip_model_update"] as const) {
        if (input[field] !== undefined && typeof input[field] !== "boolean") {
          throw badRequest(`calendar event [${field}] must be a boolean`);
        }
      }
      if (input.force_time_shift !== undefined && (typeof input.force_time_shift !== "number" || !Number.isFinite(input.force_time_shift))) {
        throw badRequest("calendar event [force_time_shift] must be a finite number");
      }
      const eventId = typeof input.event_id === "string" && input.event_id.length > 0
        ? input.event_id
        : randomUUID().replaceAll("-", "");
      return {
        calendar_id: id,
        event_id: eventId,
        description: input.description,
        start_time: startTime,
        end_time: endTime,
        skip_result: input.skip_result === undefined ? true : input.skip_result as boolean,
        skip_model_update: input.skip_model_update === undefined ? true : input.skip_model_update as boolean,
        ...(typeof input.force_time_shift === "number" ? { force_time_shift: input.force_time_shift } : {}),
      };
    });
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlCalendars.get(id);
      if (!current) throw notFound("resource_not_found_exception", `calendar [${id}] not found`);
      const ids = new Set(current.events.map((event) => event.event_id));
      for (const event of events) {
        if (ids.has(event.event_id)) throw conflict("resource_already_exists_exception", `calendar event [${event.event_id}] already exists`);
        ids.add(event.event_id);
      }
      const calendar: MlCalendarRecord = { ...clone(current), events: [...current.events, ...events] };
      const event: StoreEvent = { type: "put-ml-calendar", calendar };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(events);
    });
  }

  async deleteMlCalendarEvent(id: string, eventId: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlCalendars.get(id);
      if (!current) throw notFound("resource_not_found_exception", `calendar [${id}] not found`);
      const events = current.events.filter((event) => event.event_id !== eventId);
      if (events.length === current.events.length) throw notFound("resource_not_found_exception", `calendar event [${eventId}] not found`);
      const calendar: MlCalendarRecord = { ...clone(current), events };
      const event: StoreEvent = { type: "put-ml-calendar", calendar };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async updateMlCalendarJobs(id: string, rawJobIds: unknown, add: boolean): Promise<Omit<MlCalendarRecord, "events">> {
    const jobIds = typeof rawJobIds === "string" ? rawJobIds.split(",").map((jobId) => jobId.trim()).filter(Boolean)
      : Array.isArray(rawJobIds) && rawJobIds.every((jobId) => typeof jobId === "string") ? rawJobIds as string[]
        : undefined;
    if (!jobIds || jobIds.length === 0) throw badRequest("calendar job update requires one or more job IDs");
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlCalendars.get(id);
      if (!current) throw notFound("resource_not_found_exception", `calendar [${id}] not found`);
      const nextJobIds = new Set(current.job_ids);
      for (const jobId of jobIds) {
        if (add) nextJobIds.add(jobId);
        else nextJobIds.delete(jobId);
      }
      const calendar: MlCalendarRecord = { ...clone(current), job_ids: [...nextJobIds] };
      const event: StoreEvent = { type: "put-ml-calendar", calendar };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      const { events: _events, ...metadata } = clone(calendar);
      return metadata;
    });
  }

  async putMlFilter(id: string, rawConfig: unknown): Promise<MlFilterRecord> {
    normalizeMlIdentifier(id, "filter_id");
    const config = objectRecord(rawConfig);
    if (!config) throw badRequest("ML filter configuration must be an object");
    if (config.description !== undefined && typeof config.description !== "string") {
      throw badRequest("ML filter [description] must be a string");
    }
    const filter: MlFilterRecord = {
      filter_id: id,
      items: normalizeMlFilterItems(config.items),
      ...(typeof config.description === "string" ? { description: config.description } : {}),
    };
    return this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-ml-filter", filter };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(filter);
    });
  }

  async updateMlFilter(id: string, rawPatch: unknown): Promise<MlFilterRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlFilters.get(id);
      if (!current) throw notFound("resource_not_found_exception", `ML filter [${id}] not found`);
      const patch = objectRecord(rawPatch);
      if (!patch) throw badRequest("ML filter update must be an object");
      if (patch.description !== undefined && typeof patch.description !== "string") {
        throw badRequest("ML filter [description] must be a string");
      }
      const additions = patch.add_items === undefined ? [] : normalizeMlFilterItems(patch.add_items);
      const removals = patch.remove_items === undefined ? [] : normalizeMlFilterItems(patch.remove_items);
      const removed = new Set(removals);
      const items = current.items.filter((item) => !removed.has(item));
      const present = new Set(items);
      for (const item of additions) {
        if (present.has(item)) continue;
        items.push(item);
        present.add(item);
      }
      if (items.length > 10_000) throw badRequest("ML filters can contain at most [10000] items");
      const filter: MlFilterRecord = {
        filter_id: id,
        items,
        ...(patch.description === undefined
          ? current.description === undefined ? {} : { description: current.description }
          : { description: patch.description as string }),
      };
      const event: StoreEvent = { type: "put-ml-filter", filter };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(filter);
    });
  }

  async deleteMlFilter(id: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#mlFilters.has(id)) throw notFound("resource_not_found_exception", `ML filter [${id}] not found`);
      const event: StoreEvent = { type: "delete-ml-filter", filterId: id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getMlDatafeed(id: string): MlDatafeedRecord {
    const datafeed = this.#mlDatafeeds.get(id);
    if (!datafeed) throw notFound("resource_not_found_exception", `datafeed [${id}] not found`);
    return clone(datafeed);
  }

  async putMlDatafeed(id: string, rawConfig: unknown): Promise<MlDatafeedRecord> {
    return this.#mutex.runExclusive(async () => {
      if (this.#mlDatafeeds.has(id)) throw conflict("resource_already_exists_exception", `datafeed [${id}] already exists`);
      const config = normalizeMlDatafeedConfig(id, rawConfig);
      if ([...this.#mlDatafeeds.values()].some((datafeed) => datafeed.config.job_id === config.job_id)) {
        throw conflict("resource_already_exists_exception", "anomaly detection job [" + String(config.job_id) + "] already has a datafeed");
      }
      if (!this.#mlAnomalyJobs.has(String(config.job_id))) {
        throw notFound("resource_not_found_exception", `anomaly detection job [${String(config.job_id)}] not found`);
      }
      const datafeed: MlDatafeedRecord = {
        id,
        config,
        create_time: Date.now(),
        state: "stopped",
        buckets_count: 0,
        search_count: 0,
      };
      const event: StoreEvent = { type: "put-ml-datafeed", datafeed };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(datafeed);
    });
  }

  async updateMlDatafeed(id: string, rawConfig: unknown): Promise<MlDatafeedRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlDatafeeds.get(id);
      if (!current) throw notFound("resource_not_found_exception", `datafeed [${id}] not found`);
      if (current.state !== "stopped") throw conflict("datafeed_already_started_exception", `datafeed [${id}] must be stopped before it can be updated`);
      const config = normalizeMlDatafeedConfig(id, rawConfig, current.config.job_id as string, current.config);
      if (config.job_id !== current.config.job_id) throw badRequest("datafeed [job_id] cannot be changed");
      const datafeed: MlDatafeedRecord = { ...clone(current), config };
      const event: StoreEvent = { type: "put-ml-datafeed", datafeed };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(datafeed);
    });
  }

  async setMlDatafeedState(
    id: string,
    state: "stopped" | "started",
    closeJob = false,
    options: { startTime?: number; endTime?: number } = {},
  ): Promise<MlDatafeedRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#mlDatafeeds.get(id);
      if (!current) throw notFound("resource_not_found_exception", `datafeed [${id}] not found`);
      const jobId = String(current.config.job_id);
      const job = this.#mlAnomalyJobs.get(jobId);
      if (!job) throw notFound("resource_not_found_exception", `anomaly detection job [${jobId}] not found`);
      if (state === "started" && job.state !== "opened") {
        throw conflict("job_not_open_exception", `anomaly detection job [${jobId}] must be opened before its datafeed can be started`);
      }
      if (state === "started" && this.#mlUpgradeMode) {
        throw conflict("ml_upgrade_mode_exception", "datafeeds cannot be started while machine learning is in upgrade mode");
      }
      if (current.state === state && !closeJob && state === "stopped") return clone(current);
      const datafeed: MlDatafeedRecord = { ...clone(current), state };
      if (state === "started") {
        if (options.startTime !== undefined) datafeed.start_time = options.startTime;
        else delete datafeed.start_time;
        if (options.endTime !== undefined) datafeed.end_time = options.endTime;
        else delete datafeed.end_time;
        datafeed.next_run_at = Date.now();
        delete datafeed.last_error;
      } else {
        delete datafeed.next_run_at;
      }
      if (closeJob) {
        const updatedJob: MlAnomalyJobRecord = { ...clone(job), state: "closed" };
        delete updatedJob.opened_time;
        const datafeeds = [...this.#mlDatafeeds.values()]
          .filter((candidate) => candidate.config.job_id === jobId)
          .map((candidate): MlDatafeedRecord => {
            const stopped = { ...clone(candidate), state: "stopped" as const };
            delete stopped.next_run_at;
            return stopped;
          });
        const event: StoreEvent = { type: "put-ml-anomaly-job", job: updatedJob, datafeeds };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
        return clone(datafeeds.find((candidate) => candidate.id === id) ?? datafeed);
      }
      const event: StoreEvent = { type: "put-ml-datafeed", datafeed };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(datafeed);
    });
  }

  getDueMlDatafeeds(now = Date.now()): MlDatafeedRecord[] {
    if (this.#mlUpgradeMode) return [];
    return [...this.#mlDatafeeds.values()]
      .filter((datafeed) => datafeed.state === "started" && (datafeed.next_run_at ?? 0) <= now)
      .sort((left, right) => (left.next_run_at ?? 0) - (right.next_run_at ?? 0) || left.id.localeCompare(right.id))
      .map(clone);
  }

  async executeMlDatafeed(id: string): Promise<void> {
    const datafeed = this.getMlDatafeed(id);
    if (datafeed.state !== "started") return;
    const jobId = String(datafeed.config.job_id);
    const job = this.getMlAnomalyJob(jobId);
    const analysisConfig = objectRecord(job.config.analysis_config) ?? {};
    const dataDescription = objectRecord(job.config.data_description) ?? {};
    const timeField = typeof dataDescription.time_field === "string" ? dataDescription.time_field : "time";
    const timeFormat = typeof dataDescription.time_format === "string" ? dataDescription.time_format : "epoch";
    const summaryCountField = typeof analysisConfig.summary_count_field_name === "string"
      ? analysisConfig.summary_count_field_name
      : undefined;
    const bucketSpan = mlDurationMilliseconds(analysisConfig.bucket_span ?? "5m", "bucket_span");
    const frequency = datafeed.config.frequency === undefined
      ? Math.max(1_000, Math.floor(bucketSpan / 2))
      : Math.max(1, mlDurationMilliseconds(datafeed.config.frequency, "frequency"));
    const queryDelay = mlDurationMilliseconds(datafeed.config.query_delay ?? "60s", "query_delay");
    const startedAt = Date.now();
    const startedAtMonotonic = performance.now();
    let searchCount = 1;
    let latestTimestamp = Math.max(
      datafeed.latest_processed_timestamp ?? Number.NEGATIVE_INFINITY,
      job.dataStats?.latest_record_timestamp ?? Number.NEGATIVE_INFINITY,
    );
    const latestStart = Number.isFinite(latestTimestamp) ? latestTimestamp + 1 : Number.NEGATIVE_INFINITY;
    const searchStart = Math.max(latestStart, datafeed.start_time ?? Number.NEGATIVE_INFINITY);
    const searchEnd = datafeed.end_time ?? startedAt - queryDelay;
    let processedBuckets = job.dataStats?.bucket_count ?? datafeed.buckets_count;
    let failure: unknown;
    const toInputTime = (timestamp: number): string | number => timeFormat === "epoch_ms"
      ? timestamp
      : timeFormat === "epoch" ? timestamp / 1_000 : new Date(timestamp).toISOString();

    try {
      const indices = Array.isArray(datafeed.config.indices) ? datafeed.config.indices.map(String) : [];
      const aggregationDefinitions = datafeed.config.aggregations === undefined
        ? undefined
        : objectRecord(datafeed.config.aggregations);
      if (datafeed.config.aggregations !== undefined && !aggregationDefinitions) {
        throw badRequest("datafeed [aggregations] must be an object");
      }
      const range: Record<string, unknown> = {};
      if (Number.isFinite(searchStart)) range.gte = toInputTime(searchStart);
      if (Number.isFinite(searchEnd)) range.lt = toInputTime(searchEnd);
      const filters: unknown[] = [datafeed.config.query ?? { match_all: {} }];
      if (Object.keys(range).length > 0) filters.push({ range: { [timeField]: range } });
      const query = { bool: { filter: filters } };
      const scrollSize = Number(datafeed.config.scroll_size ?? 1_000);
      const runtimeMappings = objectRecord(datafeed.config.runtime_mappings);
      if (aggregationDefinitions) {
        const records: Array<Record<string, unknown>> = [];
        let pageDefinitions = aggregationDefinitions;
        while (this.getMlDatafeed(id).state === "started") {
          const response = this.search(indices.join(","), {
            query,
            size: 0,
            _source: false,
            aggs: pageDefinitions,
            ...(runtimeMappings ? { runtime_mappings: runtimeMappings } : {}),
          });
          records.push(...mlDatafeedAggregationRecords(
            aggregationDefinitions,
            response.aggregations,
            timeField,
            timeFormat,
            summaryCountField,
          ));
          const nextPage = nextMlDatafeedAggregationPage(aggregationDefinitions, response.aggregations);
          if (!nextPage) break;
          pageDefinitions = nextPage;
          searchCount += 1;
        }
        if (records.length > 0) {
          const result = await this.postMlAnomalyData(jobId, sortMlAnomalyRecords(records, timeField, timeFormat));
          if (result.latest_record_timestamp !== undefined) {
            latestTimestamp = Math.max(latestTimestamp, result.latest_record_timestamp);
          }
          processedBuckets = this.getMlAnomalyJob(jobId).dataStats?.bucket_count ?? processedBuckets;
        }
      } else {
        let scrollId: string | undefined;
        try {
          let page = this.search(indices.join(","), {
            query,
            size: scrollSize,
            scroll: "1m",
            _source: true,
            sort: [{ [timeField]: { order: "asc" } }],
            ...(runtimeMappings ? { runtime_mappings: runtimeMappings } : {}),
          });
          scrollId = page._scroll_id;
          while (true) {
            if (this.getMlDatafeed(id).state !== "started") break;
            const records = page.hits.hits.flatMap((hit) => hit._source ? [hit._source] : []);
            if (records.length > 0) {
              const result = await this.postMlAnomalyData(jobId, records);
              if (result.latest_record_timestamp !== undefined) {
                latestTimestamp = Math.max(latestTimestamp, result.latest_record_timestamp);
              }
              processedBuckets = this.getMlAnomalyJob(jobId).dataStats?.bucket_count ?? processedBuckets;
            }
            if (!scrollId || page.hits.hits.length === 0) break;
            page = this.scroll(scrollId, "1m");
            searchCount += 1;
          }
        } finally {
          if (scrollId) this.clearScroll(scrollId);
        }
      }
    } catch (error) {
      failure = error;
    }

    await this.#mutex.runExclusive(async () => {
      const current = this.#mlDatafeeds.get(id);
      if (!current) return;
      const searchDuration = Math.max(0, performance.now() - startedAtMonotonic);
      const updated: MlDatafeedRecord = {
        ...clone(current),
        search_count: current.search_count + searchCount,
        buckets_count: Math.max(current.buckets_count, processedBuckets),
        last_search_time: startedAt,
        last_search_end_time: Date.now(),
        last_search_duration_ms: searchDuration,
        total_search_time_ms: (current.total_search_time_ms ?? 0) + searchDuration,
      };
      if (searchStart !== undefined && Number.isFinite(searchStart)) updated.last_search_interval_start = searchStart;
      if (Number.isFinite(searchEnd)) updated.last_search_interval_end = searchEnd;
      if (Number.isFinite(latestTimestamp)) updated.latest_processed_timestamp = latestTimestamp;
      if (failure) updated.last_error = failure instanceof Error ? failure.message : String(failure);
      else delete updated.last_error;
      if (current.state === "started") {
        if (current.end_time !== undefined && current.end_time <= Date.now()) {
          updated.state = "stopped";
          delete updated.next_run_at;
        } else {
          updated.next_run_at = Date.now() + frequency;
        }
      } else {
        delete updated.next_run_at;
      }
      const event: StoreEvent = { type: "put-ml-datafeed", datafeed: updated };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    if (failure) throw failure;
  }

  async deleteMlDatafeed(id: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const current = this.#mlDatafeeds.get(id);
      if (!current) throw notFound("resource_not_found_exception", `datafeed [${id}] not found`);
      if (current.state !== "stopped") throw conflict("datafeed_already_started_exception", `datafeed [${id}] must be stopped before it can be deleted`);
      const event: StoreEvent = { type: "delete-ml-datafeed", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async startDataTransform(id: string, initialDelay?: unknown): Promise<DataTransformRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      if (current.state === "started" || current.state === "indexing") {
        throw conflict("transform_already_started_exception", `transform [${id}] is already started`);
      }
      const delay = initialDelay === undefined ? 0 : dataTransformDuration(initialDelay, 0);
      const transform: DataTransformRecord = {
        ...clone(current),
        state: "started",
        next_run_at: Date.now() + delay,
      };
      delete transform.reason;
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  async stopDataTransform(id: string, allowNoMatch = false): Promise<DataTransformRecord | undefined> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) {
        if (allowNoMatch && (id.includes("*") || id.includes("?"))) return undefined;
        throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      }
      const transform: DataTransformRecord = { ...clone(current), state: "stopped" };
      delete transform.next_run_at;
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  async resetDataTransform(id: string, force = false): Promise<DataTransformRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      if ((current.state === "started" || current.state === "indexing") && !force) {
        throw conflict("transform_already_started_exception", `transform [${id}] must be stopped before it can be reset`);
      }
      const now = Date.now();
      const transform: DataTransformRecord = {
        ...clone(current),
        state: "stopped",
        checkpoint: 0,
        last_checkpoint: { checkpoint: 0, timestamp_millis: now, docs_processed: 0, docs_indexed: 0, total_docs: 0, duration_ms: 0 },
        stats: initialDataTransformStats(),
      };
      delete transform.next_run_at;
      delete transform.reason;
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  async scheduleDataTransformNow(id: string): Promise<DataTransformRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current) throw notFound("resource_not_found_exception", `transform [${id}] not found`);
      const transform: DataTransformRecord = { ...clone(current), state: "started", next_run_at: Date.now() };
      delete transform.reason;
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(transform);
    });
  }

  getDueDataTransforms(now = Date.now()): DataTransformRecord[] {
    return [...this.#dataTransforms.values()]
      .filter((transform) => (transform.state === "started" || transform.state === "indexing")
        && (transform.next_run_at ?? 0) <= now)
      .sort((left, right) => (left.next_run_at ?? 0) - (right.next_run_at ?? 0) || left.id.localeCompare(right.id))
      .map(clone);
  }

  previewDataTransform(rawConfig: unknown, limit = 100): { preview: DocumentSource[]; generated_dest_index: Record<string, unknown> } {
    const config = normalizeDataTransformConfig("_preview", rawConfig);
    const result = this.#calculateDataTransform("_preview", config, limit);
    const properties: Record<string, unknown> = {};
    for (const document of result.outputs) {
      for (const [name, value] of Object.entries(document.source)) {
        properties[name] ??= typeof value === "number" ? { type: "double" }
          : typeof value === "boolean" ? { type: "boolean" }
            : typeof value === "string" ? { type: "keyword" }
              : { type: "object", dynamic: true };
      }
    }
    return {
      preview: result.outputs.map(({ source }) => source),
      generated_dest_index: {
        aliases: Object.fromEntries((Array.isArray(config.dest.aliases) ? config.dest.aliases : [])
          .flatMap((alias) => {
            const definition = objectRecord(alias);
            if (typeof definition?.alias !== "string") return [];
            const options = Object.fromEntries(Object.entries(definition).filter(([key]) => !["alias", "move_on_creation"].includes(key)));
            return [[definition.alias, options]];
          })),
        mappings: { properties },
        settings: {},
      },
    };
  }

  async executeDataTransform(id: string, now = Date.now()): Promise<boolean> {
    const snapshot = await this.#mutex.runExclusive(async () => {
      const current = this.#dataTransforms.get(id);
      if (!current || (current.state !== "started" && current.state !== "indexing") || (current.next_run_at ?? 0) > now) return undefined;
      const transform: DataTransformRecord = {
        ...clone(current),
        state: "indexing",
        next_run_at: now + 300_000,
        stats: { ...current.stats, trigger_count: current.stats.trigger_count + 1 },
      };
      const event: StoreEvent = { type: "put-data-transform", transform };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return transform;
    });
    if (!snapshot) return false;

    const startedAt = performance.now();
    try {
      const calculated = this.#calculateDataTransform(snapshot.id, snapshot.config);
      const destination = snapshot.config.dest.index;
      if (!this.listIndices().some((index) => index.name === destination)) await this.createIndex(destination);
      const aliasActions: AliasAction[] = [];
      for (const rawAlias of Array.isArray(snapshot.config.dest.aliases) ? snapshot.config.dest.aliases : []) {
        const alias = objectRecord(rawAlias);
        if (typeof alias?.alias !== "string") continue;
        if (alias.move_on_creation === true) {
          const indicesWithAlias = this.listIndices().filter((index) => Object.hasOwn(index.aliases, alias.alias as string));
          for (const index of indicesWithAlias) {
            if (index.name !== destination) aliasActions.push({ action: "remove", indices: [index.name], aliases: [alias.alias as string] });
          }
        }
        const options = Object.fromEntries(Object.entries(alias).filter(([key]) => !["alias", "move_on_creation"].includes(key)));
        aliasActions.push({ action: "add", indices: [destination], aliases: [alias.alias], options });
      }
      if (aliasActions.length > 0) await this.updateAliases(aliasActions);
      const previousDocuments = this.documentsMatchingQuery(destination, { match_all: {} });
      const expectedIds = new Set(calculated.outputs.map((document) => document.id));
      for (const document of calculated.outputs) {
        await this.indexDocument(destination, document.id, document.source, {
          ...(typeof snapshot.config.dest.pipeline === "string" ? { pipeline: snapshot.config.dest.pipeline } : {}),
        });
      }
      let deleted = 0;
      const identityFields = snapshot.config.pivot
        ? Object.keys(snapshot.config.pivot.group_by ?? {})
        : snapshot.config.latest?.unique_key ?? [];
      const retention = objectRecord(objectRecord(snapshot.config.retention_policy)?.time);
      const retentionField = typeof retention?.field === "string" ? retention.field : undefined;
      const retentionAge = retention?.max_age === undefined ? undefined : dataTransformDuration(retention.max_age, Number.NaN);
      const retentionCutoff = retentionField && Number.isFinite(retentionAge) ? Date.now() - retentionAge! : undefined;
      for (const document of previousDocuments) {
        const key = Object.fromEntries(identityFields.map((field) => [field, getFieldValue(document._source, field) ?? null]));
        const ownId = transformDocumentId(snapshot.id, key);
        const rawRetentionValue = retentionField ? getFieldValue(document._source, retentionField) : undefined;
        const retentionTimestamp = typeof rawRetentionValue === "number" ? rawRetentionValue
          : rawRetentionValue === undefined ? Number.NaN : Date.parse(String(rawRetentionValue));
        const expired = retentionCutoff !== undefined && Number.isFinite(retentionTimestamp) && retentionTimestamp < retentionCutoff;
        if (document._id === ownId && (!expectedIds.has(ownId) || expired)) {
          await this.deleteDocument(document._index, document._id);
          deleted += 1;
        }
      }
      const finishedAt = Date.now();
      const duration = Math.max(0, performance.now() - startedAt);
      await this.#mutex.runExclusive(async () => {
        const current = this.#dataTransforms.get(id);
        if (!current) return;
        const stats = { ...current.stats };
        stats.documents_processed += calculated.documentsProcessed;
        stats.documents_indexed += calculated.outputs.length;
        stats.documents_deleted += deleted;
        stats.search_time_in_ms += duration;
        stats.index_time_in_ms += duration;
        stats.processing_time_in_ms += duration;
        stats.search_total += calculated.pages;
        stats.index_total += calculated.outputs.length;
        stats.processing_total += 1;
        stats.pages_processed += calculated.pages;
        stats.exponential_avg_checkpoint_duration_ms = stats.exponential_avg_checkpoint_duration_ms === 0
          ? duration : (stats.exponential_avg_checkpoint_duration_ms + duration) / 2;
        stats.exponential_avg_documents_indexed = stats.exponential_avg_documents_indexed === 0
          ? calculated.outputs.length : (stats.exponential_avg_documents_indexed + calculated.outputs.length) / 2;
        stats.exponential_avg_documents_processed = stats.exponential_avg_documents_processed === 0
          ? calculated.documentsProcessed : (stats.exponential_avg_documents_processed + calculated.documentsProcessed) / 2;
        const checkpoint = current.checkpoint + 1;
        const transform: DataTransformRecord = {
          ...clone(current),
          state: current.state === "stopped" ? "stopped" : current.config.sync ? "started" : "stopped",
          checkpoint,
          last_checkpoint: {
            checkpoint,
            timestamp_millis: finishedAt,
            docs_processed: calculated.documentsProcessed,
            docs_indexed: calculated.outputs.length,
            total_docs: calculated.documentsProcessed,
            duration_ms: duration,
          },
          stats,
        };
        if (transform.state === "started") transform.next_run_at = finishedAt + dataTransformDuration(transform.config.frequency, 60_000);
        else delete transform.next_run_at;
        delete transform.reason;
        const event: StoreEvent = { type: "put-data-transform", transform };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
      return true;
    } catch (error) {
      await this.#mutex.runExclusive(async () => {
        const current = this.#dataTransforms.get(id);
        if (!current) return;
        const transform: DataTransformRecord = {
          ...clone(current),
          state: current.state === "stopped" ? "stopped" : "failed",
          reason: error instanceof Error ? error.message : String(error),
          stats: { ...current.stats, search_failures: current.stats.search_failures + 1 },
        };
        delete transform.next_run_at;
        const event: StoreEvent = { type: "put-data-transform", transform };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
      throw error;
    }
  }

  #calculateDataTransform(
    id: string,
    config: DataTransformConfig,
    maxResults = Number.POSITIVE_INFINITY,
  ): { outputs: Array<{ id: string; source: DocumentSource }>; documentsProcessed: number; pages: number } {
    if (config.pivot) {
      const outputs: Array<{ id: string; source: DocumentSource }> = [];
      const groupBy = config.pivot.group_by ?? {};
      const metrics = config.pivot.aggregations ?? {};
      const pageSize = Math.max(10, Math.min(65_536, Number(config.settings?.max_page_search_size ?? 500)));
      const groupNames = Object.keys(groupBy);
      const sourceIndices = this.listIndices(transformSourceIndices(config));
      const sourceMetadataByName = new Map(sourceIndices.map((index) => [index.name, index]));
      const documents = this.documentsMatchingQuery(transformSourceIndices(config), config.source.query ?? { match_all: {} });
      const aggregationContext: AggregationDocumentContext = {
        mappingsByDocument: new WeakMap<StoredDocument, Record<string, unknown>>(),
        mappingsByIndex: new Map(sourceIndices.map((index) => [index.name, index.mappings])),
        indexByDocument: new WeakMap<StoredDocument, string>(),
        settingsByIndex: new Map(sourceIndices.map((index) => [index.name, index.settings])),
      };
      const buckets = new Map<string, { keys: Record<string, unknown>; documents: StoredDocument[] }>();
      for (const hit of documents) {
        const stored: StoredDocument = {
          id: hit._id,
          source: hit._source,
          version: 1,
          seqNo: 0,
          primaryTerm: 1,
          indexedAt: "",
        };
        const sourceMetadata = sourceMetadataByName.get(hit._index);
        if (sourceMetadata) {
          aggregationContext.mappingsByDocument!.set(stored, sourceMetadata.mappings);
          aggregationContext.indexByDocument!.set(stored, sourceMetadata.name);
        }
        let combinations: Array<Record<string, unknown>> = [{}];
        for (const name of groupNames) {
          const definition = groupBy[name];
          const group = objectRecord(definition) ?? {};
          const options = objectRecord(Object.values(group)[0]) ?? {};
          const values = transformGroupValues(getFieldValue(hit._source, String(options.field)), definition);
          combinations = combinations.flatMap((combination) => values.map((value) => ({ ...combination, [name]: value })));
          if (combinations.length === 0) break;
        }
        for (const keys of combinations) {
          const encoded = JSON.stringify(keys);
          const bucket = buckets.get(encoded) ?? { keys, documents: [] };
          if (!bucket.documents.some((document) => document.id === stored.id)) bucket.documents.push(stored);
          buckets.set(encoded, bucket);
        }
      }
      const compare = (left: unknown, right: unknown): number => {
        if (left === right) return 0;
        if (left === null || left === undefined) return -1;
        if (right === null || right === undefined) return 1;
        if (typeof left === "number" && typeof right === "number") return left - right;
        return String(left).localeCompare(String(right));
      };
      const ordered = [...buckets.values()].sort((left, right) => {
        for (const name of groupNames) {
          const group = objectRecord(groupBy[name]) ?? {};
          const options = objectRecord(Object.values(group)[0]) ?? {};
          const order = String(options.order ?? "asc").toLowerCase() === "desc" ? -1 : 1;
          const comparison = compare(left.keys[name], right.keys[name]);
          if (comparison !== 0) return comparison * order;
        }
        return 0;
      });
      const selected = ordered.slice(0, maxResults);
      for (const bucket of selected) {
        const source: DocumentSource = {};
        for (const [name, key] of Object.entries(bucket.keys)) {
          const definition = objectRecord(groupBy[name]) ?? {};
          const dateHistogram = objectRecord(definition.date_histogram);
          const value = dateHistogram && typeof key === "number" && config.settings?.dates_as_epoch_millis !== true
            ? new Date(key).toISOString()
            : key;
          setFieldValue(source, name, value);
        }
        const aggregations = Object.keys(metrics).length === 0 ? {} : aggregateDocuments(metrics, bucket.documents, aggregationContext);
        for (const name of Object.keys(metrics)) {
          const definition = objectRecord(metrics[name]) ?? {};
          const result = objectRecord(aggregations[name]);
          if (Object.hasOwn(definition, "top_metrics") && result && Array.isArray(result.top)) {
            const first = objectRecord(result.top[0]);
            const firstMetrics = objectRecord(first?.metrics) ?? {};
            for (const [field, value] of Object.entries(firstMetrics)) setFieldValue(source, `${name}.${field}`, value);
            setFieldValue(source, `${name}.top`, result.top);
          } else {
            setFieldValue(source, name, transformMetricValue(aggregations[name]));
          }
        }
        outputs.push({ id: transformDocumentId(id, bucket.keys), source });
      }
      return {
        outputs,
        documentsProcessed: documents.length,
        pages: Math.ceil(selected.length / pageSize),
      };
    }

    const latest = config.latest!;
    const source = transformSourceIndices(config);
    const documents = this.documentsMatchingQuery(source, config.source.query ?? { match_all: {} });
    const latestByKey = new Map<string, { key: Record<string, unknown>; document: DocumentSource; id: string; sort: unknown }>();
    const compare = (left: unknown, right: unknown): number => {
      if (left === right) return 0;
      if (left === undefined || left === null) return -1;
      if (right === undefined || right === null) return 1;
      if (typeof left === "number" && typeof right === "number") return left - right;
      const leftDate = typeof left === "string" ? Date.parse(left) : Number.NaN;
      const rightDate = typeof right === "string" ? Date.parse(right) : Number.NaN;
      if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate - rightDate;
      return String(left).localeCompare(String(right));
    };
    for (const hit of documents) {
      const key = Object.fromEntries(latest.unique_key.map((field) => [field, getFieldValue(hit._source, field) ?? null]));
      const encoded = JSON.stringify(key);
      const sortValue = getFieldValue(hit._source, latest.sort);
      const current = latestByKey.get(encoded);
      if (!current || compare(sortValue, current.sort) > 0
        || (compare(sortValue, current.sort) === 0 && hit._id.localeCompare(current.id) < 0)) {
        latestByKey.set(encoded, { key, document: clone(hit._source), id: hit._id, sort: sortValue });
      }
    }
    const outputs = [...latestByKey.values()].slice(0, maxResults).map((entry) => ({
      id: transformDocumentId(id, entry.key),
      source: entry.document,
    }));
    return { outputs, documentsProcessed: documents.length, pages: documents.length > 0 ? 1 : 0 };
  }

  getConnectors(includeDeleted = false): ConnectorRecord[] {
    return [...this.#connectors.values()]
      .filter((connector) => includeDeleted || connector.deleted !== true)
      .sort((left, right) => String(left.index_name ?? "").localeCompare(String(right.index_name ?? "")))
      .map(clone);
  }

  getInferenceRegionPolicy(): InferenceRegionPolicyRecord | undefined {
    return this.#inferenceRegionPolicy === undefined ? undefined : clone(this.#inferenceRegionPolicy);
  }

  async putInferenceRegionPolicy(policy: InferenceRegionPolicy): Promise<InferenceRegionPolicyRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#inferenceRegionPolicy;
      const now = Date.now();
      const record: InferenceRegionPolicyRecord = {
        ...clone(policy),
        created_at: current?.created_at ?? now,
        ...(current === undefined ? {} : {
          updated_at: now,
          ...(current.created_by === undefined ? {} : { created_by: current.created_by }),
          ...(current.updated_by === undefined ? {} : { updated_by: current.updated_by }),
        }),
      };
      const event: StoreEvent = { type: "set-inference-region-policy", policy: record };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(record);
    });
  }

  async deleteInferenceRegionPolicy(): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (this.#inferenceRegionPolicy === undefined) return;
      const event: StoreEvent = { type: "delete-inference-region-policy" };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  setSemanticTextEmbeddingExecutor(executor: SemanticTextEmbeddingExecutor | undefined): void {
    this.#semanticTextEmbeddingExecutor = executor;
  }

  setSemanticFieldEmbeddingExecutor(executor: SemanticFieldEmbeddingExecutor | undefined): void {
    this.#semanticFieldEmbeddingExecutor = executor;
  }

  async #inferSemanticTextFields(
    mappings: Record<string, unknown>,
    source: DocumentSource,
    settings: Record<string, unknown>,
    reusableFields?: Record<string, SemanticTextInferenceField>,
  ): Promise<Record<string, SemanticTextInferenceField> | undefined> {
    const mappedFields = semanticTextMappings(mappings);
    if (mappedFields.length === 0) return undefined;
    const defaultInferenceId = getSetting(settings, "index.semantic_text.default_inference_id")
      ?? DEFAULT_SEMANTIC_TEXT_INFERENCE_ID;
    const fields: Record<string, SemanticTextInferenceField> = {};
    const batches = new Map<string, Array<{
      field: string;
      valueIndex: number;
      startOffset: number;
      endOffset: number;
      input: string;
    }>>();
    for (const { path, mapping, nested } of mappedFields) {
      if (nested) throw badRequest(`semantic_text field [${path}] must not be inside a nested object`);
      const values = semanticTextValues(getFieldValue(source, path));
      if (values.length === 0) continue;
      const inferenceId = mapping.inference_id ?? defaultInferenceId;
      if (typeof inferenceId !== "string" || inferenceId.length === 0) {
        throw badRequest(`semantic_text field [${path}] requires [inference_id] or [index.semantic_text.default_inference_id]`);
      }
      const reusable = reusableFields?.[path];
      if (reusable && reusable.inferenceId !== inferenceId) {
        throw badRequest(
          `semantic_text field [${path}] cannot reuse embeddings from inference endpoint [${reusable.inferenceId}] with target inference endpoint [${inferenceId}]`,
        );
      }
      const endpoint = this.getInferenceEndpoint(inferenceId);
      if (endpoint.task_type !== "text_embedding" && endpoint.task_type !== "sparse_embedding" && endpoint.task_type !== "embedding") {
        throw badRequest(`semantic_text field [${path}] requires an [embedding], [text_embedding], or [sparse_embedding] inference endpoint`);
      }
      if (reusable) {
        if (reusable.taskType !== endpoint.task_type) {
          throw badRequest(
            `semantic_text field [${path}] cannot reuse embeddings from inference endpoint [${reusable.inferenceId}] with target inference endpoint [${inferenceId}]`,
          );
        }
        fields[path] = clone(reusable);
        continue;
      }
      const chunkingSettings = semanticTextChunkingSettings(mapping.chunking_settings, endpoint.chunking_settings);
      const field: SemanticTextInferenceField = {
        inferenceId,
        service: endpoint.service,
        taskType: endpoint.task_type,
        chunks: [],
      };
      if (endpoint.task_type === "embedding") {
        const executionEndpoint = this.getInferenceEndpointForExecution(inferenceId, "embedding");
        const embeddingType = String(executionEndpoint.service_settings.embedding_type ?? "float").toLowerCase();
        const configuredType = objectRecord(objectRecord(mapping.index_options)?.dense_vector)?.element_type;
        field.elementType = String(configuredType
          ?? (embeddingType === "float" ? "bfloat16" : embeddingType === "binary" ? "bit" : embeddingType));
        field.similarity = String(executionEndpoint.service_settings.similarity ?? "cosine");
      }
      fields[path] = field;
      const batch = batches.get(inferenceId) ?? [];
      for (const [valueIndex, value] of values.entries()) {
        const chunked = chunkEsqlValue(value, true, chunkingSettings);
        const chunks = typeof chunked === "string" ? [chunked]
          : Array.isArray(chunked) ? chunked.filter((chunk): chunk is string => typeof chunk === "string")
            : [];
        let cursor = 0;
        for (const chunk of chunks) {
          const foundOffset = value.indexOf(chunk, cursor);
          const startOffset = foundOffset < 0 ? cursor : foundOffset;
          const endOffset = startOffset + chunk.length;
          batch.push({ field: path, valueIndex, startOffset, endOffset, input: chunk });
          cursor = endOffset;
        }
      }
      batches.set(inferenceId, batch);
    }
    if (batches.size === 0) return Object.keys(fields).length === 0 ? undefined : fields;
    const executor = this.#semanticTextEmbeddingExecutor;
    if (!executor) {
      throw new ApiError(503, "inference_exception", "semantic_text indexing requires a configured text embedding inference executor");
    }
    await Promise.all([...batches].map(async ([inferenceId, pending]) => {
      const inputs = pending.map(({ input }) => input);
      const embeddings = await executor(inferenceId, inputs, "ingest", 30_000);
      if (embeddings.length !== pending.length) {
        throw new ApiError(502, "inference_exception", "text_embedding inference service returned an unexpected number of vectors");
      }
      const fieldDimensions = new Map<string, number>();
      pending.forEach((entry, position) => {
        const embedding = embeddings[position];
        const inference = fields[entry.field]!;
        if (inference.taskType === "text_embedding" || inference.taskType === "embedding") {
          if (!Array.isArray(embedding) || embedding.length === 0
            || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
            throw new ApiError(502, "inference_exception", "text_embedding inference service returned an invalid dense vector");
          }
          const dimensions = fieldDimensions.get(entry.field);
          if (dimensions !== undefined && dimensions !== embedding.length) {
            throw new ApiError(502, "inference_exception", `text_embedding inference service returned inconsistent vector dimensions for field [${entry.field}]`);
          }
          fieldDimensions.set(entry.field, embedding.length);
        } else if (embedding === null || typeof embedding !== "object" || Array.isArray(embedding)
          || Object.keys(embedding).length === 0
          || Object.values(embedding).some((value) => typeof value !== "number" || !Number.isFinite(value))) {
          throw new ApiError(502, "inference_exception", "sparse_embedding inference service returned an invalid sparse vector");
        }
        fields[entry.field]!.chunks.push({
          valueIndex: entry.valueIndex,
          startOffset: entry.startOffset,
          endOffset: entry.endOffset,
          embeddings: Array.isArray(embedding) ? [...embedding] : { ...embedding },
        });
      });
    }));
    return fields;
  }

  async #inferSemanticFields(
    mappings: Record<string, unknown>,
    source: DocumentSource,
    reusableFields?: Record<string, SemanticTextInferenceField>,
  ): Promise<Record<string, SemanticTextInferenceField> | undefined> {
    const mappedFields = semanticFieldMappings(mappings);
    if (mappedFields.length === 0) return undefined;
    const fields: Record<string, SemanticTextInferenceField> = {};
    const batches = new Map<string, Array<{
      field: string;
      valueIndex: number;
      startOffset: number;
      endOffset: number;
      input: Record<string, unknown>;
    }>>();
    for (const { path, mapping, nested, subobjectsDisabled } of mappedFields) {
      if (nested || subobjectsDisabled) throw badRequest(`semantic field [${path}] cannot be nested or inside an object with [subobjects: false]`);
      const values = semanticFieldValues(getFieldValue(source, path));
      if (values.length === 0) continue;
      const inferenceId = mapping.inference_id;
      if (typeof inferenceId !== "string" || inferenceId.trim().length === 0) {
        throw badRequest(`semantic field [${path}] requires a non-empty [inference_id]`);
      }
      const reusable = reusableFields?.[path];
      if (reusable && reusable.inferenceId !== inferenceId) {
        throw badRequest(
          `semantic field [${path}] cannot reuse embeddings from inference endpoint [${reusable.inferenceId}] with target inference endpoint [${inferenceId}]`,
        );
      }
      const endpoint = this.getInferenceEndpointForExecution(inferenceId);
      if (endpoint.task_type !== "embedding") {
        throw badRequest(`semantic field [${path}] requires an [embedding] inference endpoint`);
      }
      if (reusable) {
        if (reusable.taskType !== "embedding") {
          throw badRequest(
            `semantic field [${path}] cannot reuse embeddings from inference endpoint [${reusable.inferenceId}] with target inference endpoint [${inferenceId}]`,
          );
        }
        fields[path] = clone(reusable);
        continue;
      }
      const denseVectorOptions = objectRecord(objectRecord(mapping.index_options)?.dense_vector) ?? {};
      const endpointElementType = String(endpoint.service_settings.embedding_type ?? "float").toLowerCase();
      const normalizedEndpointElementType = endpointElementType === "binary" ? "bit" : endpointElementType;
      const elementType = String(denseVectorOptions.element_type
        ?? (normalizedEndpointElementType === "float" ? "bfloat16" : normalizedEndpointElementType)).toLowerCase();
      if (!new Set(["float", "bfloat16", "byte", "bit"]).has(elementType)) {
        throw badRequest(`semantic field [${path}] has unsupported dense vector element type [${elementType}]`);
      }
      if (normalizedEndpointElementType !== "float" && elementType !== normalizedEndpointElementType) {
        throw badRequest(`semantic field [${path}] [index_options.dense_vector.element_type] must match the inference endpoint embedding type [${normalizedEndpointElementType}]`);
      }
      const similarity = String(endpoint.service_settings.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
      const field: SemanticTextInferenceField = {
        inferenceId,
        service: endpoint.service,
        taskType: endpoint.task_type,
        elementType,
        similarity,
        chunks: [],
      };
      fields[path] = field;
      const batch = batches.get(inferenceId) ?? [];
      const chunkingSettings = semanticTextChunkingSettings(mapping.chunking_settings, endpoint.chunking_settings);
      for (const [valueIndex, value] of values.entries()) {
        if (typeof value !== "string") {
          batch.push({ field: path, valueIndex, startOffset: 0, endOffset: 0, input: semanticFieldInferenceInput(value) });
          continue;
        }
        const chunked = chunkEsqlValue(value, true, chunkingSettings);
        const chunks = typeof chunked === "string" ? [chunked]
          : Array.isArray(chunked) ? chunked.filter((chunk): chunk is string => typeof chunk === "string")
            : [];
        let cursor = 0;
        for (const chunk of chunks) {
          const foundOffset = value.indexOf(chunk, cursor);
          const startOffset = foundOffset < 0 ? cursor : foundOffset;
          const endOffset = startOffset + chunk.length;
          batch.push({
            field: path,
            valueIndex,
            startOffset,
            endOffset,
            input: semanticFieldInferenceInput(chunk),
          });
          cursor = endOffset;
        }
      }
      batches.set(inferenceId, batch);
    }
    if (batches.size === 0) return Object.keys(fields).length === 0 ? undefined : fields;
    const executor = this.#semanticFieldEmbeddingExecutor;
    if (!executor) {
      throw new ApiError(503, "inference_exception", "semantic field indexing requires a configured embedding inference executor");
    }
    await Promise.all([...batches].map(async ([inferenceId, pending]) => {
      const embeddings = await executor(inferenceId, pending.map(({ input }) => input), "ingest", 30_000);
      if (embeddings.length !== pending.length) {
        throw new ApiError(502, "inference_exception", "embedding inference service returned an unexpected number of vectors");
      }
      const fieldDimensions = new Map<string, number>();
      pending.forEach((entry, position) => {
        const embedding = embeddings[position];
        const inference = fields[entry.field]!;
        if (!Array.isArray(embedding) || embedding.length === 0
          || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
          throw new ApiError(502, "inference_exception", "embedding inference service returned an invalid dense vector");
        }
        const dimensions = fieldDimensions.get(entry.field);
        if (dimensions !== undefined && dimensions !== embedding.length) {
          throw new ApiError(502, "inference_exception", `embedding inference service returned inconsistent vector dimensions for field [${entry.field}]`);
        }
        fieldDimensions.set(entry.field, embedding.length);
        inference.chunks.push({
          valueIndex: entry.valueIndex,
          startOffset: entry.startOffset,
          endOffset: entry.endOffset,
          embeddings: [...embedding],
        });
      });
    }));
    return fields;
  }

  getInferenceEndpoints(taskType?: string): InferenceEndpointRecord[] {
    return [...this.#inferenceEndpoints.values()]
      .filter((endpoint) => taskType === undefined || endpoint.task_type === taskType)
      .sort((left, right) => left.inference_id.localeCompare(right.inference_id))
      .map(clone);
  }

  getInferenceEndpoint(inferenceId: string, taskType?: string): InferenceEndpointRecord {
    const endpoint = this.#inferenceEndpoints.get(inferenceId);
    if (!endpoint || taskType !== undefined && endpoint.task_type !== taskType) {
      throw notFound("resource_not_found_exception", `inference endpoint [${inferenceId}] not found`);
    }
    return clone(endpoint);
  }

  getInferenceEndpointForExecution(inferenceId: string, taskType?: string): InferenceEndpointRecord {
    if (this.#inferenceEncryptionKeyNeedsSync) {
      throw new ApiError(503, "unavailable_shards_exception", "the inference encryption key is waiting to synchronize with the cluster coordinator");
    }
    const endpoint = this.getInferenceEndpoint(inferenceId, taskType);
    const legacyKey = this.#legacyInferenceEncryptionKey;
    const decryptSettings = (encrypted: string): Record<string, unknown> => {
      try {
        return decryptInferenceSettings(encrypted, this.#inferenceEncryptionKey);
      } catch (error) {
        if (!legacyKey || legacyKey.equals(this.#inferenceEncryptionKey)) throw error;
        return decryptInferenceSettings(encrypted, legacyKey);
      }
    };
    return {
      ...endpoint,
      service_settings: decryptSettings(endpoint.encrypted_service_settings),
      ...(endpoint.encrypted_task_settings === undefined ? {} : {
        task_settings: decryptSettings(endpoint.encrypted_task_settings),
      }),
    };
  }

  async resetInferenceEncryptionKey(): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (this.#inferenceEncryptionKeyNeedsSync) {
        throw new ApiError(503, "unavailable_shards_exception", "the data source encryption key is waiting to synchronize with the cluster coordinator");
      }
      const keyGenerationId = randomUUID();
      const nextKey = randomBytes(32);
      const esqlDataSources = Object.fromEntries([...this.#esqlDataSources].map(([name, definition]) => {
        const settings = this.#readEsqlDataSourceSettings(definition);
        if (settings === undefined) return [name, clone(definition)];
        return [name, {
          ...clone(definition),
          settings: redactEsqlSecrets(settings),
          encrypted_settings: encryptInferenceSettings(settings, nextKey),
          encryption_key_id: keyGenerationId,
        }];
      }));
      await stageInferenceEncryptionKey(this.dataPath, keyGenerationId, nextKey);
      this.#pendingInferenceEncryptionKey = { generationId: keyGenerationId, key: nextKey };
      try {
        await this.#inferenceEncryptionKeyReplicator?.stageOnPeers(keyGenerationId, nextKey);
      } catch (error) {
        await discardStagedInferenceEncryptionKey(this.dataPath, keyGenerationId);
        this.#pendingInferenceEncryptionKey = undefined;
        throw error;
      }
      const event: StoreEvent = {
        type: "reset-inference-encryption",
        keyGenerationId,
        esqlDataSources,
      };
      try {
        await this.#eventLog.append(event);
      } catch (error) {
        await discardStagedInferenceEncryptionKey(this.dataPath, keyGenerationId);
        this.#pendingInferenceEncryptionKey = undefined;
        await this.#inferenceEncryptionKeyReplicator?.abortOnPeers(keyGenerationId).catch(() => undefined);
        throw error;
      }
      this.#applyEvent(event);
      await this.#activateInferenceEncryptionKey(keyGenerationId);
    });
  }

  setInferenceEncryptionKeyReplicator(replicator: {
    stageOnPeers(generationId: string, key: Buffer): Promise<void>;
    abortOnPeers(generationId: string): Promise<void>;
  } | undefined): void {
    this.#inferenceEncryptionKeyReplicator = replicator;
  }

  getInferenceEncryptionKeyState(): { key: Buffer; generationId?: string } {
    return {
      key: Buffer.from(this.#inferenceEncryptionKey),
      ...(this.#inferenceEncryptionGenerationId ? { generationId: this.#inferenceEncryptionGenerationId } : {}),
    };
  }

  hasPendingInferenceEncryptionKeyRotation(): boolean {
    return this.#pendingInferenceEncryptionKey !== undefined;
  }

  async stageInferenceEncryptionKeyFromCoordinator(generationId: string, key: Buffer): Promise<void> {
    await stageInferenceEncryptionKey(this.dataPath, generationId, key);
    this.#pendingInferenceEncryptionKey = { generationId, key: Buffer.from(key) };
  }

  async abortInferenceEncryptionKeyStage(generationId: string): Promise<void> {
    await discardStagedInferenceEncryptionKey(this.dataPath, generationId);
    if (this.#pendingInferenceEncryptionKey?.generationId === generationId) {
      this.#pendingInferenceEncryptionKey = undefined;
    }
  }

  async installInferenceEncryptionKeyFromCoordinator(generationId: string | undefined, key: Buffer): Promise<void> {
    const material = await installInferenceEncryptionKey(this.dataPath, generationId, key);
    this.#inferenceEncryptionKey = material.key;
    this.#inferenceEncryptionGenerationId = material.generationId;
    this.#pendingInferenceEncryptionKey = undefined;
    this.#inferenceEncryptionKeyNeedsSync = false;
  }

  async #activateInferenceEncryptionKey(generationId: string): Promise<void> {
    if (this.#inferenceEncryptionGenerationId === generationId) {
      this.#pendingInferenceEncryptionKey = undefined;
      this.#inferenceEncryptionKeyNeedsSync = false;
      return;
    }
    if (this.#pendingInferenceEncryptionKey?.generationId !== generationId) {
      this.#inferenceEncryptionKeyNeedsSync = true;
      return;
    }
    const material = await commitInferenceEncryptionKey(this.dataPath, generationId);
    this.#inferenceEncryptionKey = material.key;
    this.#inferenceEncryptionGenerationId = material.generationId;
    this.#pendingInferenceEncryptionKey = undefined;
    this.#inferenceEncryptionKeyNeedsSync = false;
  }

  async saveInferenceEndpoint(
    endpoint: Pick<InferenceEndpointRecord, "inference_id" | "task_type" | "service" | "service_settings" | "task_settings" | "chunking_settings">,
  ): Promise<{ endpoint: InferenceEndpointRecord; created: boolean }> {
    return this.#mutex.runExclusive(async () => {
      if (!endpoint.inference_id || !endpoint.task_type || !endpoint.service) {
        throw badRequest("inference endpoint requires [inference_id], [task_type], and [service]");
      }
      const current = this.#inferenceEndpoints.get(endpoint.inference_id);
      if (current && current.task_type !== endpoint.task_type) {
        throw conflict("resource_already_exists_exception", `inference endpoint [${endpoint.inference_id}] already exists for task type [${current.task_type}]`);
      }
      const record: InferenceEndpointRecord = {
        inference_id: endpoint.inference_id,
        task_type: endpoint.task_type,
        service: endpoint.service,
        service_settings: redactInferenceSettings(endpoint.service_settings),
        encrypted_service_settings: encryptInferenceSettings(endpoint.service_settings, this.#inferenceEncryptionKey),
        ...(this.#inferenceEncryptionGenerationId ? { encryption_key_id: this.#inferenceEncryptionGenerationId } : {}),
        ...(endpoint.task_settings === undefined ? {} : {
          task_settings: redactInferenceSettings(endpoint.task_settings),
          encrypted_task_settings: encryptInferenceSettings(endpoint.task_settings, this.#inferenceEncryptionKey),
        }),
        ...(endpoint.chunking_settings === undefined ? {} : { chunking_settings: clone(endpoint.chunking_settings) }),
        created_at: current?.created_at ?? Date.now(),
      };
      const event: StoreEvent = { type: "put-inference-endpoint", endpoint: record };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { endpoint: clone(record), created: current === undefined };
    });
  }

  async deleteInferenceEndpoint(inferenceId: string, taskType?: string): Promise<boolean> {
    return this.#mutex.runExclusive(async () => {
      const endpoint = this.#inferenceEndpoints.get(inferenceId);
      if (!endpoint || taskType !== undefined && endpoint.task_type !== taskType) return false;
      const semanticReference = [...this.#indices.values()].some((state) => {
        const defaultInferenceId = getSetting(state.metadata.settings, "index.semantic_text.default_inference_id")
          ?? DEFAULT_SEMANTIC_TEXT_INFERENCE_ID;
        return semanticTextMappings(state.metadata.mappings).some(({ mapping }) =>
          mapping.search_inference_id === inferenceId
          || (mapping.inference_id ?? defaultInferenceId) === inferenceId)
          || semanticFieldMappings(state.metadata.mappings).some(({ mapping }) =>
            mapping.search_inference_id === inferenceId || mapping.inference_id === inferenceId);
      });
      if (semanticReference) {
        throw conflict("resource_in_use_exception", `inference endpoint [${inferenceId}] is referenced by a semantic or semantic_text field`);
      }
      const event: StoreEvent = { type: "delete-inference-endpoint", inferenceId };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return true;
    });
  }

  getConnector(id: string, includeDeleted = false): ConnectorRecord {
    const connector = this.#connectors.get(id);
    if (!connector || (!includeDeleted && connector.deleted === true)) {
      throw notFound("resource_not_found_exception", `connector [${id}] not found`);
    }
    return clone(connector);
  }

  async saveConnector(connector: ConnectorRecord): Promise<{ connector: ConnectorRecord; created: boolean }> {
    return this.#mutex.runExclusive(async () => {
      if (!connector.id) throw badRequest("connector ID must be a non-empty identifier");
      if (typeof connector.index_name === "string" && connector.index_name.length > 0) {
        const duplicate = [...this.#connectors.values()].find((existing) => existing.id !== connector.id
          && existing.deleted !== true && existing.index_name === connector.index_name);
        if (duplicate) throw conflict("resource_already_exists_exception", `index name [${connector.index_name}] is used by another connector`);
      }
      const created = !this.#connectors.has(connector.id);
      const event: StoreEvent = { type: "put-connector", connector: clone(connector) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { connector: clone(connector), created };
    });
  }

  async updateConnectorRecord(id: string, update: (connector: ConnectorRecord) => ConnectorRecord): Promise<ConnectorRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#connectors.get(id);
      if (!current) throw notFound("resource_not_found_exception", `connector [${id}] not found`);
      const connector = update(clone(current));
      if (connector.id !== id) throw badRequest("connector ID cannot be changed");
      const event: StoreEvent = { type: "put-connector", connector: clone(connector) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(connector);
    });
  }

  async removeConnector(id: string, hardDelete: boolean, deleteSyncJobs: boolean): Promise<ConnectorRecord> {
    return this.#mutex.runExclusive(async () => {
      const connector = this.#connectors.get(id);
      if (!connector) throw notFound("resource_not_found_exception", `connector [${id}] not found`);
      const event: StoreEvent = { type: "delete-connector", id, hardDelete, deleteSyncJobs };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(connector);
    });
  }

  getConnectorSyncJobs(): ConnectorSyncJobRecord[] {
    return [...this.#connectorSyncJobs.values()]
      .sort((left, right) => String(left.created_at ?? "").localeCompare(String(right.created_at ?? "")))
      .map(clone);
  }

  getConnectorSyncJob(id: string): ConnectorSyncJobRecord {
    const job = this.#connectorSyncJobs.get(id);
    if (!job) throw notFound("resource_not_found_exception", `connector sync job [${id}] not found`);
    return clone(job);
  }

  async saveConnectorSyncJob(job: ConnectorSyncJobRecord): Promise<ConnectorSyncJobRecord> {
    return this.#mutex.runExclusive(async () => {
      if (!job.id) throw badRequest("connector sync job ID must be a non-empty identifier");
      const event: StoreEvent = { type: "put-connector-sync-job", job: clone(job) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async updateConnectorSyncJobRecord(
    id: string,
    update: (job: ConnectorSyncJobRecord) => ConnectorSyncJobRecord,
  ): Promise<ConnectorSyncJobRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#connectorSyncJobs.get(id);
      if (!current) throw notFound("resource_not_found_exception", `connector sync job [${id}] not found`);
      const job = update(clone(current));
      if (job.id !== id) throw badRequest("connector sync job ID cannot be changed");
      const event: StoreEvent = { type: "put-connector-sync-job", job: clone(job) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(job);
    });
  }

  async removeConnectorSyncJob(id: string): Promise<boolean> {
    return this.#mutex.runExclusive(async () => {
      const found = this.#connectorSyncJobs.has(id);
      if (!found) return false;
      const event: StoreEvent = { type: "delete-connector-sync-job", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return true;
    });
  }

  getWatchers(patterns = "_all"): WatcherRecord[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#watches.values()]
      .filter((watch) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, watch.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map(clone);
  }

  getWatcher(id: string): WatcherRecord {
    const watch = this.#watches.get(id);
    if (!watch) throw notFound("resource_not_found_exception", `watch [${id}] not found`);
    return clone(watch);
  }

  async putWatcher(
    id: string,
    definition: unknown,
    options: { active?: boolean; ifSeqNo?: number; ifPrimaryTerm?: number; version?: number } = {},
  ): Promise<{ watch: WatcherRecord; created: boolean }> {
    return this.#mutex.runExclusive(async () => {
      if (!id || id.includes(",") || id.includes("/")) throw badRequest("watch ID must be a non-empty identifier");
      const current = this.#watches.get(id);
      if (options.ifSeqNo !== undefined || options.ifPrimaryTerm !== undefined) {
        if (!current || current.seq_no !== options.ifSeqNo || current.primary_term !== options.ifPrimaryTerm) {
          throw conflict("version_conflict_engine_exception", `watch [${id}] version changed`);
        }
      }
      if (options.version !== undefined && (!current || current.version !== options.version)) {
        throw conflict("version_conflict_engine_exception", `watch [${id}] version changed`);
      }
      const active = options.active ?? true;
      const normalized = normalizeWatcherDefinition(definition);
      const initial = createWatcherRecord(id, normalized, active);
      const watch: WatcherRecord = current ? {
        ...initial,
        version: current.version + 1,
        seq_no: current.seq_no + 1,
        primary_term: current.primary_term,
        status: { ...initial.status, version: current.status.version + 1 },
      } : initial;
      const event: StoreEvent = { type: "put-watcher", watch };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { watch: clone(watch), created: current === undefined };
    });
  }

  async deleteWatcher(id: string): Promise<{ found: boolean; id: string; version: number }> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#watches.get(id);
      if (!current) return { found: false, id, version: 0 };
      const event: StoreEvent = { type: "delete-watcher", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { found: true, id, version: current.version + 1 };
    });
  }

  async setWatcherActivation(id: string, active: boolean): Promise<WatcherRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#watches.get(id);
      if (!current) throw notFound("resource_not_found_exception", `watch [${id}] not found`);
      const now = Date.now();
      const watch: WatcherRecord = {
        ...clone(current),
        seq_no: current.seq_no + 1,
        version: current.version + 1,
        status: {
          ...clone(current.status),
          version: current.status.version + 1,
          state: { active, timestamp: new Date(now).toISOString() },
        },
      };
      if (active) watch.next_run_at = nextWatcherExecution(watch.watch, now);
      else delete watch.next_run_at;
      const event: StoreEvent = { type: "put-watcher", watch };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(watch);
    });
  }

  async acknowledgeWatcher(id: string, actionId?: string): Promise<WatcherRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#watches.get(id);
      if (!current) throw notFound("resource_not_found_exception", `watch [${id}] not found`);
      const actions = clone(current.status.actions);
      const selected = actionId === undefined ? Object.keys(actions) : [actionId];
      if (selected.some((name) => !Object.hasOwn(actions, name))) {
        throw notFound("resource_not_found_exception", `action [${actionId}] not found in watch [${id}]`);
      }
      const timestamp = new Date().toISOString();
      for (const name of selected) actions[name]!.ack = { state: "acked", timestamp };
      const watch: WatcherRecord = {
        ...clone(current),
        seq_no: current.seq_no + 1,
        version: current.version + 1,
        status: { ...clone(current.status), version: current.status.version + 1, actions },
      };
      const event: StoreEvent = { type: "put-watcher", watch };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(watch);
    });
  }

  async recordWatcherExecution(
    id: string,
    result: { conditionMet: boolean; actions: Record<string, { successful: boolean; reason?: string; throttled?: boolean }>; nextRunAt?: number; now?: number; failed?: boolean },
  ): Promise<WatcherRecord> {
    return this.#mutex.runExclusive(async () => {
      const current = this.#watches.get(id);
      if (!current) throw notFound("resource_not_found_exception", `watch [${id}] not found`);
      const now = result.now ?? Date.now();
      const timestamp = new Date(now).toISOString();
      const statuses = clone(current.status.actions);
      if (!result.conditionMet && !result.failed) {
        for (const status of Object.values(statuses)) {
          status.ack = { state: "awaits_successful_execution" };
        }
      }
      for (const [name, outcome] of Object.entries(result.actions)) {
        const status = statuses[name] ?? { ack: { state: "awaits_successful_execution" as const } };
        if (outcome.throttled) {
          status.last_throttle = { reason: outcome.reason ?? "action is throttled", timestamp };
          statuses[name] = status;
          continue;
        }
        status.last_execution = { successful: outcome.successful, timestamp, ...(outcome.reason ? { reason: outcome.reason } : {}) };
        if (outcome.successful) {
          status.last_successful_execution = { successful: true, timestamp };
          if (status.ack.state !== "acked") status.ack = { state: "ackable", timestamp };
        }
        statuses[name] = status;
      }
      const watch: WatcherRecord = {
        ...clone(current),
        seq_no: current.seq_no + 1,
        version: current.version + 1,
        last_execution_at: now,
        status: {
          ...clone(current.status),
          version: current.status.version + 1,
          actions: statuses,
          last_checked: timestamp,
          ...(result.conditionMet ? { last_met_condition: timestamp } : {}),
          execution_state: result.failed || Object.values(result.actions).some((action) => !action.successful && !action.throttled)
            ? "failed"
            : !result.conditionMet ? "execution_not_needed"
              : Object.values(result.actions).some((action) => action.throttled) ? "throttled" : "executed",
        },
      };
      if (result.nextRunAt !== undefined && watch.status.state.active) watch.next_run_at = result.nextRunAt;
      const event: StoreEvent = { type: "put-watcher", watch };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(watch);
    });
  }

  getDueWatchers(now = Date.now()): WatcherRecord[] {
    if (this.#watcherServiceState !== "started") return [];
    return [...this.#watches.values()]
      .filter((watch) => watch.status.state.active && watch.next_run_at !== undefined && watch.next_run_at <= now)
      .sort((left, right) => (left.next_run_at ?? 0) - (right.next_run_at ?? 0) || left.id.localeCompare(right.id))
      .map(clone);
  }

  getWatcherServiceState(): WatcherServiceState {
    return this.#watcherServiceState;
  }

  async setWatcherServiceState(state: WatcherServiceState): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (state === this.#watcherServiceState) return;
      const event: StoreEvent = { type: "set-watcher-service-state", state };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getWatcherSettings(): WatcherSettings {
    return clone(this.#watcherSettings);
  }

  async setWatcherSettings(settings: WatcherSettings): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "set-watcher-settings", settings: clone(settings) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getIlmOperationMode(): IlmOperationMode {
    return this.#ilmOperationMode;
  }

  async setIlmOperationMode(operationMode: IlmOperationMode): Promise<IlmOperationMode> {
    return this.#mutex.runExclusive(async () => {
      if (this.#ilmOperationMode !== operationMode) {
        const event: StoreEvent = { type: "set-ilm-operation-mode", operationMode };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return this.#ilmOperationMode;
    });
  }

  async putAutoscalingPolicy(name: string, definition: unknown): Promise<{ acknowledged: true }> {
    return this.#mutex.runExclusive(async () => {
      const policy = normalizeAutoscalingPolicy(name, definition, this.#autoscalingPolicies.get(name));
      const event: StoreEvent = { type: "put-autoscaling-policy", name, policy };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true };
    });
  }

  getAutoscalingPolicy(name: string): AutoscalingPolicyDefinition {
    const policy = this.#autoscalingPolicies.get(name);
    if (!policy) throw notFound("resource_not_found_exception", `autoscaling policy with name [${name}] does not exist`);
    return clone(policy);
  }

  listAutoscalingPolicies(patterns = "_all"): Array<{ name: string; policy: AutoscalingPolicyDefinition }> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#autoscalingPolicies.entries()]
      .filter(([name]) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, name)))
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, policy]) => ({ name, policy: clone(policy) }));
  }

  async deleteAutoscalingPolicies(patterns: string): Promise<{ acknowledged: true }> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    if (requested.length === 0) throw badRequest("autoscaling policy name is required");
    return this.#mutex.runExclusive(async () => {
      const names = [...this.#autoscalingPolicies.keys()].filter((name) => requested.some((pattern) =>
        pattern === "_all" || pattern === "*" || wildcardMatch(pattern, name)));
      if (names.length === 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
        throw notFound("resource_not_found_exception", `autoscaling policy with name [${requested.join(",")}] does not exist`);
      }
      for (const name of names) {
        const event: StoreEvent = { type: "delete-autoscaling-policy", name };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return { acknowledged: true };
    });
  }

  async putIlmPolicy(name: string, definition: unknown): Promise<IlmPolicyDefinition> {
    return this.#mutex.runExclusive(async () => {
      const policy = normalizeIlmPolicy(name, definition, this.#ilmPolicies.get(name));
      const event: StoreEvent = { type: "put-ilm-policy", policy };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(policy);
    });
  }

  listIlmPolicies(patterns = "_all"): IlmPolicyDefinition[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#ilmPolicies.values()]
      .filter((policy) => requested.some((pattern) => pattern === "_all" || pattern === "*" || wildcardMatch(pattern, policy.name)))
      .sort((left, right) => left.name.localeCompare(right.name))
      .map(clone);
  }

  getIlmPolicy(name: string): IlmPolicyDefinition {
    const policy = this.#ilmPolicies.get(name);
    if (!policy) throw notFound("resource_not_found_exception", `lifecycle policy [${name}] not found`);
    return clone(policy);
  }

  getIlmPoliciesWithUsage(patterns = "_all"): Record<string, Record<string, unknown>> {
    return Object.fromEntries(this.listIlmPolicies(patterns).map((policy) => {
      const indices = this.listIndices().filter((metadata) => getSetting(metadata.settings, "index.lifecycle.name") === policy.name);
      const backingIndexNames = new Set(indices.map((metadata) => metadata.name));
      const dataStreams = this.getDataStreams().filter((stream) => stream.indices.some((name) => backingIndexNames.has(name)));
      const composableTemplates = [...this.#indexTemplates].flatMap(([name, template]) =>
        getSetting(template.template?.settings ?? {}, "index.lifecycle.name") === policy.name ? [name] : []);
      return [policy.name, {
        version: policy.version,
        modified_date: policy.modified_date,
        policy: clone(policy.policy),
        in_use_by: {
          indices: indices.filter((metadata) => ![...this.#dataStreams.values()].some((stream) => stream.indices.includes(metadata.name)))
            .map((metadata) => metadata.name).sort(),
          data_streams: dataStreams.map((stream) => stream.name).sort(),
          composable_templates: composableTemplates.sort(),
        },
      }];
    }));
  }

  async deleteIlmPolicies(patterns: string): Promise<string[]> {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return this.#mutex.runExclusive(async () => {
      const names = [...this.#ilmPolicies.keys()].filter((name) => requested.some((pattern) =>
        pattern === "_all" || pattern === "*" || wildcardMatch(pattern, name)));
      if (names.length === 0 && requested.length > 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
        throw notFound("resource_not_found_exception", `lifecycle policy [${requested.join(",")}] not found`);
      }
      for (const name of names) {
        const event: StoreEvent = { type: "delete-ilm-policy", name };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return names;
    });
  }

  async migrateIlmToDataTiers(options: {
    nodeAttribute?: string;
    legacyTemplateToDelete?: string;
    dryRun?: boolean;
  } = {}): Promise<Record<string, unknown>> {
    const nodeAttribute = options.nodeAttribute ?? "data";
    const dryRun = options.dryRun ?? false;
    if (!/^[A-Za-z0-9_-]+$/.test(nodeAttribute)) throw badRequest("[node_attribute] must be a valid node attribute name");
    if (!dryRun && this.#ilmOperationMode !== "STOPPED") {
      throw badRequest("ILM must be stopped before migrating to data tiers");
    }
    return this.#mutex.runExclusive(async () => {
      const migratedIndices: string[] = [];
      const migratedPolicies: string[] = [];
      const migratedLegacyTemplates: string[] = [];
      const migratedComposableTemplates: string[] = [];
      const migratedComponentTemplates: string[] = [];
      const indexUpdates: IndexMetadata[] = [];
      for (const state of this.#indices.values()) {
        const migration = migrateAllocationSettings(state.metadata.settings, nodeAttribute);
        if (!migration.migrated) continue;
        migratedIndices.push(state.metadata.name);
        indexUpdates.push({ ...state.metadata, settings: migration.settings });
      }
      const policyUpdates: IlmPolicyDefinition[] = [];
      for (const policy of this.#ilmPolicies.values()) {
        const migration = migrateIlmPolicyAllocation(policy, nodeAttribute);
        if (!migration) continue;
        migratedPolicies.push(policy.name);
        policyUpdates.push(migration);
      }
      const legacyUpdates: Array<[string, LegacyIndexTemplateDefinition]> = [];
      for (const [name, template] of this.#legacyIndexTemplates) {
        if (!template.settings) continue;
        const migration = migrateAllocationSettings(template.settings, nodeAttribute);
        if (!migration.migrated) continue;
        migratedLegacyTemplates.push(name);
        legacyUpdates.push([name, { ...template, settings: migration.settings }]);
      }
      const composableUpdates: Array<[string, IndexTemplateDefinition]> = [];
      for (const [name, template] of this.#indexTemplates) {
        if (!template.template?.settings) continue;
        const migration = migrateAllocationSettings(template.template.settings, nodeAttribute);
        if (!migration.migrated) continue;
        migratedComposableTemplates.push(name);
        composableUpdates.push([name, {
          ...template,
          template: { ...template.template, settings: migration.settings },
        }]);
      }
      const componentUpdates: Array<[string, ComponentTemplateDefinition]> = [];
      for (const [name, template] of this.#componentTemplates) {
        if (!template.template.settings) continue;
        const migration = migrateAllocationSettings(template.template.settings, nodeAttribute);
        if (!migration.migrated) continue;
        migratedComponentTemplates.push(name);
        componentUpdates.push([name, { ...template, template: { ...template.template, settings: migration.settings } }]);
      }
      let removedLegacyTemplate: string | undefined;
      if (!dryRun) {
        for (const metadata of indexUpdates) {
          const event: StoreEvent = { type: "update-index-metadata", metadata };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        for (const policy of policyUpdates) {
          const event: StoreEvent = { type: "put-ilm-policy", policy };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        for (const [name, template] of legacyUpdates) {
          const event: StoreEvent = { type: "put-legacy-index-template", name, template };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        for (const [name, template] of composableUpdates) {
          const event: StoreEvent = { type: "put-index-template", name, template };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        for (const [name, template] of componentUpdates) {
          const event: StoreEvent = { type: "put-component-template", name, template };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        if (options.legacyTemplateToDelete && this.#legacyIndexTemplates.has(options.legacyTemplateToDelete)) {
          const name = options.legacyTemplateToDelete;
          const event: StoreEvent = { type: "delete-legacy-index-template", name };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
          removedLegacyTemplate = name;
        }
      }
      return {
        dry_run: dryRun,
        ...(removedLegacyTemplate ? { removed_legacy_template: removedLegacyTemplate } : {}),
        migrated_ilm_policies: migratedPolicies.sort(),
        migrated_indices: migratedIndices.sort(),
        migrated_legacy_templates: migratedLegacyTemplates.sort(),
        migrated_composable_templates: migratedComposableTemplates.sort(),
        migrated_component_templates: migratedComponentTemplates.sort(),
      };
    });
  }

  async removeIlmPolicyFromIndices(patterns: string): Promise<{ failed_indexes: string[]; has_failures: boolean }> {
    const indices = this.#resolveIlmIndices(patterns);
    const failedIndexes: string[] = [];
    for (const metadata of indices) {
      try {
        await this.#mutex.runExclusive(async () => {
          const state = this.#indices.get(metadata.name);
          if (!state) return;
          this.#assertIndexMetadataMutable(state.metadata);
          const settings = clone(state.metadata.settings);
          delete settings["index.lifecycle.name"];
          const nestedIndex = objectRecord(settings.index);
          if (nestedIndex) {
            const lifecycle = objectRecord(nestedIndex.lifecycle);
            if (lifecycle) delete lifecycle.name;
            if (lifecycle && Object.keys(lifecycle).length === 0) delete nestedIndex.lifecycle;
          }
          const updated: IndexMetadata = { ...state.metadata, settings };
          delete updated.ilm;
          const event: StoreEvent = { type: "update-index-metadata", metadata: updated };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        });
      } catch {
        failedIndexes.push(metadata.name);
      }
    }
    return { failed_indexes: failedIndexes, has_failures: failedIndexes.length > 0 };
  }

  async retryIlmIndices(patterns: string): Promise<void> {
    for (const metadata of this.#resolveIlmIndices(patterns)) {
      const lifecycle = metadata.ilm;
      if (!lifecycle || lifecycle.step !== "ERROR") continue;
      await this.#storeIlmState(metadata.name, {
        ...lifecycle,
        step: lifecycle.failed_step ?? lifecycle.action,
        step_time_millis: Date.now(),
        failed_step: undefined,
        step_info: undefined,
      });
    }
  }

  async moveIlmIndex(
    indexName: string,
    currentStep: Record<string, unknown>,
    nextStep: Record<string, unknown>,
  ): Promise<void> {
    const metadata = this.getIndex(indexName);
    const state = metadata.ilm;
    if (!state) throw badRequest(`index [${indexName}] is not managed by ILM`);
    const expected = currentStep.phase === state.phase
      && (currentStep.action === undefined || currentStep.action === state.action)
      && (currentStep.name === undefined || currentStep.name === state.step);
    if (!expected) throw conflict("illegal_state_exception", `index [${indexName}] is not at the specified current lifecycle step`);
    const phaseName = nextStep.phase;
    if (typeof phaseName !== "string") throw badRequest("[next_step.phase] must be specified");
    const policy = this.#ilmPolicies.get(state.policy);
    const phases = objectRecord(policy?.policy.phases);
    const phaseIndex = phases ? Object.keys(phases).indexOf(phaseName) : -1;
    if (!phases || phaseIndex < 0) throw badRequest(`lifecycle policy [${state.policy}] has no phase [${phaseName}]`);
    const phase = objectRecord(phases[phaseName]);
    const actionNames = ilmPhaseActionEntries(phaseName, phase ?? {}).map(([action]) => action);
    const actionName = typeof nextStep.action === "string" ? nextStep.action : actionNames[0];
    if (actionName && !actionNames.includes(actionName)) {
      throw badRequest(`lifecycle phase [${phaseName}] has no action [${actionName}]`);
    }
    const actionIndex = actionName ? actionNames.indexOf(actionName) : 0;
    const stepName = typeof nextStep.name === "string" ? nextStep.name : actionName ?? "complete";
    await this.#storeIlmState(indexName, {
      ...state,
      phase: phaseName,
      phase_index: phaseIndex,
      phase_time_millis: Date.now(),
      action: actionName ?? "complete",
      action_index: actionIndex,
      action_time_millis: Date.now(),
      step: stepName,
      step_time_millis: Date.now(),
      failed_step: undefined,
      step_info: undefined,
    });
  }

  async runIlmIteration(): Promise<void> {
    if (this.#ilmOperationMode !== "RUNNING") return;
    for (const metadata of this.listIndices()) {
      const policyName = getSetting(metadata.settings, "index.lifecycle.name");
      if (typeof policyName !== "string" || !policyName) continue;
      let state = metadata.ilm;
      const policy = this.#ilmPolicies.get(policyName);
      if (!state || state.policy !== policyName) {
        const now = Date.now();
        state = {
          policy: policyName,
          policy_version: policy?.version ?? 0,
          lifecycle_date_millis: Date.parse(metadata.createdAt) || now,
          phase: "new",
          phase_time_millis: now,
          action: "complete",
          action_time_millis: now,
          step: "complete",
          step_time_millis: now,
          phase_index: -1,
          action_index: 0,
        };
        await this.#storeIlmState(metadata.name, state);
        continue;
      }
      if (state.step === "ERROR") continue;
      if (!policy) {
        await this.#failIlmStep(metadata.name, state, "check-policy-exists", `lifecycle policy [${policyName}] does not exist`);
        continue;
      }
      const phases = Object.entries(policy.policy.phases)
        .sort(([left], [right]) => ["hot", "warm", "cold", "frozen", "delete"].indexOf(left)
          - ["hot", "warm", "cold", "frozen", "delete"].indexOf(right));
      if (phases.length === 0) continue;
      const currentPhaseIndex = state.phase === "new" ? -1 : phases.findIndex(([name]) => name === state!.phase);
      if (currentPhaseIndex < -1) continue;
      const lifecycleAge = Math.max(0, Date.now() - state.lifecycle_date_millis);
      if (currentPhaseIndex === -1) {
        const target = phases.findIndex(([, phase]) => lifecycleAge >= phaseMinAgeMilliseconds(phase));
        if (target < 0) continue;
        await this.#enterIlmPhase(metadata.name, state, phases[target]![0], target, phases[target]![1], policy.version);
        continue;
      }
      const currentPhase = phases[currentPhaseIndex];
      if (!currentPhase) continue;
      const phaseActions = ilmPhaseActionEntries(currentPhase[0], currentPhase[1]);
      const actionNames = phaseActions.map(([action]) => action);
      if (state.policy_version !== policy.version) {
        const currentAction = state.action === "complete" ? undefined : state.action;
        const currentActionIndex = currentAction === undefined ? actionNames.length : actionNames.indexOf(currentAction);
        const nextActionIndex = currentActionIndex < 0 ? 0 : currentActionIndex;
        const nextAction = actionNames[nextActionIndex] ?? "complete";
        state = {
          ...state,
          policy_version: policy.version,
          action_index: nextActionIndex,
          action: nextAction,
          step: nextAction,
        };
        await this.#storeIlmState(metadata.name, state);
        continue;
      }
      if (state.action_index < actionNames.length) {
        const actionName = actionNames[state.action_index]!;
        const action = phaseActions[state.action_index]?.[1] ?? {};
        try {
          const completed = await this.#executeIlmAction(metadata.name, currentPhase[0], actionName, action);
          if (!completed) continue;
          if (actionName === "rollover") {
            const updated = this.getIndex(metadata.name);
            const rolledState = updated.ilm ?? state;
            state = { ...rolledState, lifecycle_date_millis: Date.now() };
          }
          const nextIndex = state.action_index + 1;
          const nextAction = actionNames[nextIndex] ?? "complete";
          await this.#storeIlmState(metadata.name, {
            ...state,
            policy_version: policy.version,
            action_index: nextIndex,
            action: nextAction,
            action_time_millis: Date.now(),
            step: nextAction,
            step_time_millis: Date.now(),
          });
        } catch (error) {
          await this.#failIlmStep(metadata.name, state, actionName, error instanceof Error ? error.message : String(error));
        }
        continue;
      }
      const nextIndex = currentPhaseIndex + 1;
      const nextPhase = phases[nextIndex];
      if (!nextPhase || lifecycleAge < phaseMinAgeMilliseconds(nextPhase[1])) continue;
      await this.#enterIlmPhase(metadata.name, state, nextPhase[0], nextIndex, nextPhase[1], policy.version);
    }
  }

  explainIlm(
    patterns: string,
    options: { onlyErrors?: boolean; onlyManaged?: boolean } = {},
  ): Record<string, unknown> {
    const indices: Record<string, Record<string, unknown>> = {};
    const now = Date.now();
    for (const metadata of this.#resolveIlmIndices(patterns)) {
      const state = metadata.ilm;
      const assignedPolicy = getSetting(metadata.settings, "index.lifecycle.name");
      const managed = typeof assignedPolicy === "string" && assignedPolicy.length > 0;
      if (options.onlyManaged && !managed) continue;
      if (options.onlyErrors && state?.step !== "ERROR") continue;
      if (!managed) {
        indices[metadata.name] = {
          index: metadata.name,
          managed: false,
          unmanaged_reason: "index is not associated with a lifecycle policy",
        };
        continue;
      }
      const creationDate = Date.parse(metadata.createdAt) || now;
      const lifecycleDate = state?.lifecycle_date_millis ?? creationDate;
      const phaseTime = state?.phase_time_millis ?? now;
      const actionTime = state?.action_time_millis ?? now;
      const stepTime = state?.step_time_millis ?? now;
      const age = Math.max(0, now - lifecycleDate);
      indices[metadata.name] = {
        index: metadata.name,
        index_creation_date_millis: creationDate,
        index_creation_date: new Date(creationDate).toISOString(),
        time_since_index_creation: formatIlmDuration(now - creationDate),
        managed: true,
        policy: assignedPolicy,
        lifecycle_date_millis: lifecycleDate,
        lifecycle_date: new Date(lifecycleDate).toISOString(),
        age: formatIlmDuration(age),
        phase: state?.phase ?? "new",
        phase_time_millis: phaseTime,
        phase_time: new Date(phaseTime).toISOString(),
        action: state?.action ?? "complete",
        action_time_millis: actionTime,
        action_time: new Date(actionTime).toISOString(),
        step: state?.step ?? "complete",
        step_time_millis: stepTime,
        step_time: new Date(stepTime).toISOString(),
        ...(state?.failed_step ? { failed_step: state.failed_step } : {}),
        ...(state?.step_info ? { step_info: clone(state.step_info) } : {}),
      };
    }
    return { indices };
  }

  #resolveIlmIndices(patterns: string): IndexMetadata[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const indices = new Map<string, IndexMetadata>();
    try {
      for (const metadata of this.listIndices(patterns)) indices.set(metadata.name, metadata);
    } catch (error) {
      if (!(error instanceof ApiError) || error.statusCode !== 404) throw error;
    }
    for (const stream of this.getDataStreams(patterns, { allowNoMatch: true })) {
      for (const name of stream.indices) {
        const metadata = this.#indices.get(name)?.metadata;
        if (metadata) indices.set(name, clone(metadata));
      }
    }
    if (indices.size === 0 && requested.length > 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
      throw notFound("index_not_found_exception", `no indices match [${patterns}]`);
    }
    return [...indices.values()].sort((left, right) => left.name.localeCompare(right.name));
  }

  async #storeIlmState(indexName: string, ilm: IlmIndexLifecycleState | undefined): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const state = this.#indices.get(indexName);
      if (!state) return;
      const metadata: IndexMetadata = { ...state.metadata };
      if (ilm) metadata.ilm = clone(ilm);
      else delete metadata.ilm;
      if (JSON.stringify(metadata.ilm) === JSON.stringify(state.metadata.ilm)) return;
      const event: StoreEvent = { type: "update-index-metadata", metadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async #enterIlmPhase(
    indexName: string,
    state: IlmIndexLifecycleState,
    phaseName: string,
    phaseIndex: number,
    phase: Record<string, unknown>,
    policyVersion: number,
  ): Promise<void> {
    const actionNames = ilmPhaseActionEntries(phaseName, phase).map(([action]) => action);
    const action = actionNames[0] ?? "complete";
    const now = Date.now();
    await this.#storeIlmState(indexName, {
      ...state,
      policy_version: policyVersion,
      phase: phaseName,
      phase_index: phaseIndex,
      phase_time_millis: now,
      action,
      action_index: 0,
      action_time_millis: now,
      step: action,
      step_time_millis: now,
      failed_step: undefined,
      step_info: undefined,
    });
  }

  async #failIlmStep(indexName: string, state: IlmIndexLifecycleState, failedStep: string, reason: string): Promise<void> {
    await this.#storeIlmState(indexName, {
      ...state,
      step: "ERROR",
      step_time_millis: Date.now(),
      failed_step: failedStep,
      step_info: { reason },
    });
  }

  async #executeIlmShrink(
    indexName: string,
    phaseName: string,
    action: Record<string, unknown>,
  ): Promise<boolean> {
    const originalMetadata = this.getIndex(indexName);
    const sourceShardCount = primaryShardCount(originalMetadata);
    const sourceStoreBytes = this.indexStats(indexName)[0]?.storeBytes ?? 0;
    const targetShardCount = ilmShrinkTargetShardCount(sourceShardCount, sourceStoreBytes, action);
    if (targetShardCount === sourceShardCount) return true;

    const stream = [...this.#dataStreams.values()].find((candidate) => candidate.indices.includes(indexName));
    if (stream?.indices.at(-1) === indexName) return false;
    if (this.#ccrFollowers.has(indexName)) {
      if (!this.#ilmCcrUnfollowHandler) return false;
      await this.#ilmCcrUnfollowHandler(indexName);
      return false;
    }
    const timeSeriesEndTime = timestampSettingMilliseconds(
      getSetting(originalMetadata.settings, "index.time_series.end_time"),
    );
    if (timeSeriesEndTime !== undefined && Date.now() <= timeSeriesEndTime) return false;

    if (!settingEnabled(originalMetadata.settings, "index.blocks.write")
      && !settingEnabled(originalMetadata.settings, "index.blocks.read_only")) {
      await this.putSettings(indexName, { "index.blocks.write": true });
    }
    if (this.#ilmShrinkPrepareHandler && !(await this.#ilmShrinkPrepareHandler(indexName))) return false;
    const sourceMetadata = this.getIndex(indexName);
    const generatedPrefix = `shrink-${randomUUID()}-`;
    let generatedSuffix = sourceMetadata.name;
    while (`${generatedPrefix}${generatedSuffix}`.length > 255) {
      generatedSuffix = [...generatedSuffix].slice(0, -1).join("");
    }
    const targetName = `${generatedPrefix}${generatedSuffix}`;
    const targetSettings: Record<string, unknown> = {
      "index.number_of_shards": targetShardCount,
      "index.routing.allocation.require._id": null,
      "index.routing.allocation.total_shards_per_node": null,
      ...(action.allow_write_after_shrink === true ? { "index.blocks.write": null } : {}),
    };
    let targetCreated = false;
    let replacementAppended = false;
    try {
      const targetIndex = await this.transformIndex(
        "shrink",
        indexName,
        targetName,
        targetSettings,
        sourceMetadata.aliases,
      );
      targetCreated = true;

      let nextLifecycleState: IndexMetadata["ilm"];
      const lifecycleState = sourceMetadata.ilm;
      if (lifecycleState) {
        const policy = this.#ilmPolicies.get(lifecycleState.policy);
        const phase = policy?.policy.phases[phaseName];
        const actionNames = phase ? ilmPhaseActionEntries(phaseName, phase).map(([name]) => name) : [];
        const actionIndex = lifecycleState.action_index + 1;
        const nextAction = actionNames[actionIndex] ?? "complete";
        const now = Date.now();
        nextLifecycleState = {
          ...lifecycleState,
          policy_version: policy?.version ?? lifecycleState.policy_version,
          action_index: actionIndex,
          action: nextAction,
          action_time_millis: now,
          step: nextAction,
          step_time_millis: now,
          failed_step: undefined,
          step_info: undefined,
        };
      }

      const targetState = this.#indices.get(targetName);
      if (!targetState) throw new Error(`shrink target index [${targetName}] disappeared during creation`);
      const completedTarget: IndexMetadata = {
        ...targetIndex,
        createdAt: sourceMetadata.createdAt,
        aliases: clone(sourceMetadata.aliases),
        ...(nextLifecycleState ? { ilm: clone(nextLifecycleState) } : {}),
      };
      const replacementEvent: StoreEvent = stream
        ? {
          type: "modify-data-streams",
          updatedIndices: [completedTarget],
          updatedDataStreams: [{
            ...stream,
            indices: stream.indices.map((index) => index === indexName ? targetName : index),
          }],
          deletedIndices: [sourceMetadata],
        }
        : {
          type: "update-aliases",
          updatedIndices: [completedTarget],
          deletedIndices: [sourceMetadata],
        };
      await this.#eventLog.append(replacementEvent);
      replacementAppended = true;
      await this.#applyCommittedEvent(replacementEvent);
      return true;
    } catch (error) {
      if (targetCreated && !replacementAppended) {
        try {
          const targetMetadata = this.#indices.get(targetName)?.metadata;
          if (targetMetadata) {
            const deleteEvent: StoreEvent = { type: "delete-index", index: targetName };
            await this.#eventLog.append(deleteEvent);
            this.#applyEvent(deleteEvent);
            await this.#shardDataStore.deleteIndex(targetMetadata);
          }
        } catch {
          // Keep the original shrink error if target cleanup also fails.
        }
      }
      throw error;
    }
  }

  async #executeIlmAction(
    indexName: string,
    phaseName: string,
    actionName: string,
    action: Record<string, unknown>,
  ): Promise<boolean> {
    const metadata = this.getIndex(indexName);
    if (actionName === "shrink") return this.#executeIlmShrink(indexName, phaseName, action);
    if (this.#ccrFollowers.has(indexName) && (actionName === "rollover" || actionName === "downsample")) {
      if (!this.#ilmCcrUnfollowHandler) return false;
      await this.#ilmCcrUnfollowHandler(indexName);
      return false;
    }
    if (actionName === "rollover") {
      const stream = this.getDataStreams().find((candidate) => candidate.indices.at(-1) === indexName);
      let result: { rolledOver: boolean };
      if (stream) result = await this.rolloverDataStream(stream.name, undefined, false, action);
      else {
        const alias = Object.entries(metadata.aliases).find(([, value]) => asAliasOptions(value)?.is_write_index === true)?.[0]
          ?? (Object.keys(metadata.aliases).length === 1 ? Object.keys(metadata.aliases)[0] : undefined);
        if (!alias) throw badRequest(`index [${indexName}] has no write data stream or rollover alias`);
        result = await this.rolloverAlias(alias, undefined, false, action);
      }
      return result.rolledOver;
    }
    if (actionName === "delete") {
      const stream = this.getDataStreams().find((candidate) => candidate.indices.includes(indexName));
      if (stream) await this.modifyDataStreams([{ action: "delete_backing_index", dataStream: stream.name, index: indexName }]);
      else await this.deleteIndex(indexName);
      return true;
    }
    if (actionName === "readonly") {
      await this.putSettings(indexName, { "index.blocks.write": true });
      return true;
    }
    if (actionName === "set_priority") {
      const priority = action.priority;
      if (typeof priority !== "number" || !Number.isFinite(priority)) throw badRequest("[set_priority.priority] must be a number");
      await this.putSettings(indexName, { "index.priority": priority });
      return true;
    }
    if (actionName === "downsample") {
      if (getSetting(metadata.settings, "index.mode") !== "time_series") return true;
      const configuration = normalizeDownsampleConfiguration({
        fixed_interval: action.fixed_interval,
        sampling_method: action.sampling_method,
      });
      const originIndexName = metadata.downsample?.origin_index_name ?? metadata.name;
      const targetIndex = ["downsample", configuration.fixed_interval, originIndexName].join("-");
      const lifecycleState = metadata.ilm;
      let nextLifecycleState: IndexMetadata["ilm"];
      if (lifecycleState) {
        const policy = this.#ilmPolicies.get(lifecycleState.policy);
        const phase = policy?.policy.phases[phaseName];
        const actionNames = phase ? ilmPhaseActionEntries(phaseName, phase).map(([name]) => name) : [];
        const actionIndex = lifecycleState.action_index + 1;
        const nextAction = actionNames[actionIndex] ?? "complete";
        const now = Date.now();
        nextLifecycleState = {
          ...lifecycleState,
          policy_version: policy?.version ?? lifecycleState.policy_version,
          action_index: actionIndex,
          action: nextAction,
          action_time_millis: now,
          step: nextAction,
          step_time_millis: now,
          failed_step: undefined,
          step_info: undefined,
        };
      }

      if (metadata.name === targetIndex
        || metadata.downsample?.interval_milliseconds === configuration.interval_milliseconds) {
        if (metadata.downsample && action.force_merge_index === true) await this.forceMerge(indexName, 1);
        if (nextLifecycleState) await this.#storeIlmState(indexName, nextLifecycleState);
        return true;
      }
      if (this.#ccrFollowers.has(indexName)) return false;
      const timeSeriesEndTime = timestampSettingMilliseconds(
        getSetting(metadata.settings, "index.time_series.end_time"),
      );
      if (timeSeriesEndTime !== undefined && Date.now() <= timeSeriesEndTime) return false;
      const stream = [...this.#dataStreams.values()].find((candidate) => candidate.indices.includes(indexName));
      if (stream?.indices.at(-1) === indexName) return false;
      await this.putSettings(indexName, { "index.blocks.write": true });
      await this.downsampleDataStreamIndex(indexName, targetIndex, configuration, {
        lifecycleReplacement: true,
        ilmState: lifecycleState,
      });
      if (action.force_merge_index === true) await this.forceMerge(targetIndex, 1);
      if (nextLifecycleState) await this.#storeIlmState(targetIndex, nextLifecycleState);
      return true;
    }
    if (actionName === "forcemerge") {
      if (action.index_codec === "best_compression") {
        await this.closeIndex(indexName);
        try {
          await this.putSettings(indexName, { "index.codec": "best_compression" });
        } finally {
          await this.openIndex(indexName);
        }
      }
      await this.forceMerge(indexName, action.max_num_segments as number);
      return true;
    }
    if (actionName === "allocate") {
      const settings: Record<string, unknown> = {};
      if (action.number_of_replicas !== undefined) {
        settings["index.number_of_replicas"] = action.number_of_replicas;
        settings["index.auto_expand_replicas"] = null;
      }
      if (action.total_shards_per_node !== undefined) {
        settings["index.routing.allocation.total_shards_per_node"] = action.total_shards_per_node;
      }
      for (const filter of ["include", "exclude", "require"] as const) {
        const attributes = objectRecord(action[filter]);
        for (const [attribute, value] of Object.entries(attributes ?? {})) {
          settings[`index.routing.allocation.${filter}.${attribute}`] = value;
        }
      }
      await this.putSettings(indexName, settings);
      return true;
    }
    if (actionName === "migrate") {
      if (action.enabled === false) return true;
      const tierPreference = phaseName === "warm" ? "data_warm,data_hot" : "data_cold,data_warm,data_hot";
      await this.putSettings(indexName, { "index.routing.allocation.include._tier_preference": tierPreference });
      return true;
    }
    throw badRequest(`lifecycle action [${actionName}] is not supported by this server`);
  }

  async putEnrichPolicy(
    name: string,
    type: EnrichPolicyType,
    config: EnrichPolicyDefinition["config"],
  ): Promise<{ acknowledged: true }> {
    assertIndexName(name);
    if (!["match", "range", "geo_match"].includes(type)) throw badRequest(`unsupported enrich policy type [${type}]`);
    if (!Array.isArray(config.indices) || config.indices.length === 0 || config.indices.some((index) => typeof index !== "string" || !index.trim())) {
      throw badRequest("enrich policy requires one or more source indices");
    }
    if (typeof config.match_field !== "string" || !config.match_field.trim()) throw badRequest("enrich policy requires a [match_field]");
    if (!Array.isArray(config.enrich_fields) || config.enrich_fields.length === 0
      || config.enrich_fields.some((field) => typeof field !== "string" || !field.trim())) {
      throw badRequest("enrich policy requires one or more [enrich_fields]");
    }
    const policy: EnrichPolicyDefinition = {
      name,
      type,
      config: {
        indices: [...new Set(config.indices.map((index) => index.trim()))],
        match_field: config.match_field.trim(),
        enrich_fields: [...new Set(config.enrich_fields.map((field) => field.trim()))],
        ...(config.query === undefined ? {} : { query: clone(config.query) }),
      },
    };
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-enrich-policy", policy };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  getEnrichPolicy(name: string): EnrichPolicyDefinition {
    const policy = this.#enrichPolicies.get(name);
    if (!policy) throw notFound("resource_not_found_exception", `enrich policy [${name}] not found`);
    return clone(policy);
  }

  listEnrichPolicies(patterns = "_all"): EnrichPolicyDefinition[] {
    const requested = patterns.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    return [...this.#enrichPolicies.values()]
      .filter((policy) => requested.some((pattern) => pattern === "_all" || wildcardMatch(pattern, policy.name)))
      .sort((left, right) => left.name.localeCompare(right.name))
      .map((policy) => clone(policy));
  }

  async deleteEnrichPolicy(name: string): Promise<{ acknowledged: true }> {
    return this.#mutex.runExclusive(async () => {
      if (!this.#enrichPolicies.has(name)) throw notFound("resource_not_found_exception", `enrich policy [${name}] not found`);
      const event: StoreEvent = { type: "delete-enrich-policy", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true };
    });
  }

  async executeEnrichPolicy(name: string): Promise<{ status: { phase: "COMPLETE" } }> {
    return this.#mutex.runExclusive(async () => {
      const policy = this.#enrichPolicies.get(name);
      if (!policy) throw notFound("resource_not_found_exception", `enrich policy [${name}] not found`);
      const metadata = this.listIndices(policy.config.indices.join(","))
        .filter((index) => !index.name.startsWith(".enrich-"));
      const resolveGeoShape = this.#createGeoShapeResolver();
      const resolveTermsLookup = this.#createTermsLookupResolver();
      const resolvePercolateDocument = this.#createPercolateDocumentResolver();
      const documents: NonNullable<EnrichPolicyDefinition["execution"]>["documents"] = [];
      const fieldTypes: Record<string, string> = {};
      for (const index of metadata) {
        if (index.state !== "open") throw badRequest(`enrich source index [${index.name}] must be open`);
        for (const field of policy.config.enrich_fields) {
          const mapping = mappingAtPath(index.mappings, field).mapping;
          if (!fieldTypes[field] && typeof mapping?.type === "string") fieldTypes[field] = mapping.type;
        }
        const state = this.#indices.get(index.name);
        if (!state) continue;
        const sourceDocuments = documentsForIndex(state);
        if (policy.config.query !== undefined) {
          validateTermsLookups(policy.config.query, {
            mappings: index.mappings,
            settings: index.settings,
            resolveGeoShape,
            resolveTermsLookup,
            resolvePercolateDocument,
          });
          this.#validatePercolateQueries(policy.config.query, {
            mappings: index.mappings,
            settings: index.settings,
            resolveGeoShape,
            resolveTermsLookup,
            resolvePercolateDocument,
          });
        }
        for (const document of sourceDocuments) {
          if (policy.config.query !== undefined && !matchesStoredQuery(
            document,
            policy.config.query,
            sourceDocuments,
            index.mappings,
            { resolveGeoShape, resolveTermsLookup, resolvePercolateDocument },
          )) continue;
          const matchValue = getFieldValue(document.source, policy.config.match_field);
          if (matchValue === undefined || matchValue === null) continue;
          const enrichValues = Object.fromEntries(policy.config.enrich_fields.map((field) => [
            field,
            getFieldValue(document.source, field) ?? null,
          ]));
          documents.push({ source_index: index.name, match_value: clone(matchValue), enrich_values: enrichValues });
        }
      }
      const execution = {
        executed_at: new Date().toISOString(),
        source_indices: metadata.map((index) => index.name),
        field_types: fieldTypes,
        documents,
      };
      const event: StoreEvent = { type: "execute-enrich-policy", name, execution };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { status: { phase: "COMPLETE" } };
    });
  }

  enrichPolicyFieldTypes(name: string): Record<string, string> {
    const policy = this.getEnrichPolicy(name);
    const types: Record<string, string> = { ...(policy.execution?.field_types ?? {}) };
    if (policy.execution) return types;
    for (const index of this.listIndices(policy.config.indices.join(","))) {
      for (const field of policy.config.enrich_fields) {
        if (types[field]) continue;
        const fieldMapping = mappingAtPath(index.mappings, field).mapping;
        if (typeof fieldMapping?.type === "string") types[field] = fieldMapping.type;
      }
    }
    return types;
  }

  lookupEnrichPolicy(
    name: string,
    value: unknown,
    shapeRelation: EnrichShapeRelation = "intersects",
  ): NonNullable<EnrichPolicyDefinition["execution"]>["documents"] {
    const policy = this.#enrichPolicies.get(name);
    if (!policy) throw notFound("resource_not_found_exception", `enrich policy [${name}] not found`);
    if (!policy.execution) throw badRequest(`enrich policy [${name}] has not been executed`);
    this.#enrichSearchesTotal += 1;
    return policy.execution.documents
      .filter((document) => matchesEnrichValue(policy.type, value, document.match_value, shapeRelation))
      .map((document) => clone(document));
  }

  enrichStats(executingPolicies: Array<Record<string, unknown>> = []): Record<string, unknown> {
    return {
      coordinator_stats: [{
        node_id: "local",
        executed_searches_total: this.#enrichSearchesTotal,
        queue_size: 0,
        remote_requests_current: 0,
        remote_requests_total: 0,
      }],
      executing_policies: clone(executingPolicies),
      cache_stats: [{
        node_id: "local",
        count: 0,
        hits: 0,
        hits_time_in_millis: 0,
        misses: 0,
        misses_time_in_millis: 0,
        evictions: 0,
        size_in_bytes: 0,
      }],
    };
  }

  async putSynonymsSet(
    id: string,
    incomingRules: SynonymRuleDefinition[],
    append = false,
    refresh = true,
  ): Promise<"created" | "updated"> {
    if (!id) throw badRequest("synonyms set must be specified");
    if (!Array.isArray(incomingRules)) throw badRequest("synonyms_set must be an array or an object");
    for (const rule of incomingRules) {
      if (!rule || typeof rule.id !== "string" || rule.id.length === 0) throw badRequest("synonym rule id must be specified");
      if (typeof rule.synonyms !== "string") throw badRequest("synonym rule requires a [synonyms] string");
      validateSolrSynonymRule(rule.synonyms);
    }
    return this.#mutex.runExclusive(async () => {
      const existing = this.#synonymSets.get(id);
      const rules = new Map<string, SynonymRuleDefinition>(
        append ? (existing ?? []).map((rule) => [rule.id, rule]) : [],
      );
      for (const rule of incomingRules) rules.set(rule.id, clone(rule));
      if (rules.size > 100_000) throw badRequest("synonyms set exceeds the maximum of [100000] rules");
      const definition = [...rules.values()].sort((left, right) => left.id < right.id ? -1 : left.id > right.id ? 1 : 0);
      const event: StoreEvent = { type: "put-synonym-set", id, rules: definition, refresh };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return existing ? "updated" : "created";
    });
  }

  async putSynonymRule(setId: string, ruleId: string, synonyms: string, refresh = true): Promise<"created" | "updated"> {
    if (!setId) throw badRequest("synonyms set must be specified");
    if (!ruleId) throw badRequest("synonym rule id must be specified");
    if (typeof synonyms !== "string") throw badRequest("synonym rule requires a [synonyms] string");
    validateSolrSynonymRule(synonyms);
    return this.#mutex.runExclusive(async () => {
      const existing = this.#synonymSets.get(setId);
      if (!existing) throw notFound("resource_not_found_exception", "synonyms set [" + setId + "] not found");
      const status = existing.some((rule) => rule.id === ruleId) ? "updated" : "created";
      const rules = new Map(existing.map((rule) => [rule.id, rule]));
      rules.set(ruleId, { id: ruleId, synonyms });
      if (rules.size > 100_000) throw badRequest("synonyms set exceeds the maximum of [100000] rules");
      const definition = [...rules.values()].sort((left, right) => left.id < right.id ? -1 : left.id > right.id ? 1 : 0);
      const event: StoreEvent = { type: "put-synonym-set", id: setId, rules: definition, refresh };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return status;
    });
  }

  getSynonymsSets(from = 0, size = 10): {
    count: number;
    results: Array<{ synonyms_set: string; count: number }>;
  } {
    if (!Number.isSafeInteger(from) || from < 0) throw badRequest("synonyms [from] must be a non-negative integer");
    if (!Number.isSafeInteger(size) || size < 0) throw badRequest("synonyms [size] must be a non-negative integer");
    const sets = [...this.#synonymSets.entries()].sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
    return {
      count: sets.length,
      results: sets.slice(from, from + size).map(([synonymsSet, rules]) => ({ synonyms_set: synonymsSet, count: rules.length })),
    };
  }

  getSynonymsSet(id: string, from = 0, size = 10, searchAfter?: string): {
    count: number;
    synonyms_set: SynonymRuleDefinition[];
  } {
    if (!Number.isSafeInteger(from) || from < 0) throw badRequest("synonyms [from] must be a non-negative integer");
    if (!Number.isSafeInteger(size) || size < 0) throw badRequest("synonyms [size] must be a non-negative integer");
    const rules = this.#synonymSets.get(id);
    if (!rules) throw notFound("resource_not_found_exception", "synonyms set [" + id + "] not found");
    const sorted = [...rules].sort((left, right) => left.id < right.id ? -1 : left.id > right.id ? 1 : 0);
    const cursorIndex = searchAfter === undefined ? -1 : sorted.findIndex((rule) => rule.id > searchAfter);
    const start = searchAfter === undefined ? from : cursorIndex < 0 ? sorted.length : cursorIndex;
    return { count: sorted.length, synonyms_set: clone(sorted.slice(start, start + size)) };
  }

  getSynonymRule(setId: string, ruleId: string): SynonymRuleDefinition {
    const rules = this.#synonymSets.get(setId);
    if (!rules) throw notFound("resource_not_found_exception", "synonyms set [" + setId + "] not found");
    const rule = rules.find((item) => item.id === ruleId);
    if (!rule) throw notFound("resource_not_found_exception", "synonym rule [" + ruleId + "] not found");
    return clone(rule);
  }

  getSynonymRules(setId: string): SynonymRuleDefinition[] {
    const rules = this.#synonymSets.get(setId);
    if (!rules) throw notFound("resource_not_found_exception", "synonyms set [" + setId + "] not found");
    return clone(rules);
  }

  getSynonymSetDefinitions(indexName?: string): ReadonlyMap<string, SynonymRuleDefinition[]> {
    const definitions = indexName ? this.#loadedSynonymSetsByIndex.get(indexName) ?? new Map() : this.#synonymSets;
    return new Map([...definitions].map(([id, rules]) => [id, clone(rules)]));
  }

  async putQueryRuleset(rulesetId: string, input: unknown): Promise<{ result: "created" | "updated" }> {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(rulesetId)) throw badRequest("query ruleset ID is invalid");
    const rulesObject = objectRecord(input);
    if (!rulesObject || !Object.hasOwn(rulesObject, "rules")) throw badRequest("query ruleset requires [rules]");
    const rules = normalizeQueryRules(rulesObject.rules);
    return this.#mutex.runExclusive(async () => {
      const result = this.#queryRuleSets.has(rulesetId) ? "updated" : "created";
      const event: StoreEvent = { type: "put-query-ruleset", id: rulesetId, rules };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { result };
    });
  }

  async putQueryRule(rulesetId: string, ruleId: string, input: unknown): Promise<{ result: "created" | "updated" }> {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(rulesetId)
      || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(ruleId)) throw badRequest("query ruleset or rule ID is invalid");
    const definition = normalizeQueryRule(input, ruleId);
    return this.#mutex.runExclusive(async () => {
      const existing = this.#queryRuleSets.get(rulesetId);
      if (!existing) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
      const found = existing.some((rule) => rule.rule_id === ruleId);
      const rules = found
        ? existing.map((rule) => rule.rule_id === ruleId ? definition : rule)
        : [...existing, definition];
      if (rules.length > 100) throw badRequest("query ruleset exceeds the maximum of [100] rules");
      const event: StoreEvent = { type: "put-query-ruleset", id: rulesetId, rules: clone(rules) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { result: found ? "updated" : "created" };
    });
  }

  getQueryRuleset(rulesetId: string): { ruleset_id: string; rules: QueryRuleDefinition[] } {
    const rules = this.#queryRuleSets.get(rulesetId);
    if (!rules) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
    return { ruleset_id: rulesetId, rules: clone(rules) };
  }

  getQueryRule(rulesetId: string, ruleId: string): QueryRuleDefinition {
    const rules = this.#queryRuleSets.get(rulesetId);
    if (!rules) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
    const rule = rules.find((entry) => entry.rule_id === ruleId);
    if (!rule) throw notFound("resource_not_found_exception", `query rule [${ruleId}] not found`);
    return clone(rule);
  }

  listQueryRulesets(from = 0, size = 100): {
    count: number;
    results: Array<{
      ruleset_id: string;
      rule_total_count: number;
      rule_criteria_types_counts: Record<string, number>;
      rule_type_counts: Record<string, number>;
    }>;
  } {
    if (!Number.isSafeInteger(from) || from < 0) throw badRequest("query rulesets [from] must be a non-negative integer");
    if (!Number.isSafeInteger(size) || size < 0) throw badRequest("query rulesets [size] must be a non-negative integer");
    const entries = [...this.#queryRuleSets].sort(([left], [right]) => left.localeCompare(right));
    return {
      count: entries.length,
      results: entries.slice(from, from + size).map(([ruleset_id, rules]) => {
        const criteriaCounts: Record<string, number> = {};
        const typeCounts: Record<string, number> = {};
        for (const rule of rules) {
          typeCounts[rule.type] = (typeCounts[rule.type] ?? 0) + 1;
          for (const criterion of rule.criteria) criteriaCounts[criterion.type] = (criteriaCounts[criterion.type] ?? 0) + 1;
        }
        return {
          ruleset_id,
          rule_total_count: rules.length,
          rule_criteria_types_counts: criteriaCounts,
          rule_type_counts: typeCounts,
        };
      }),
    };
  }

  async deleteQueryRuleset(rulesetId: string): Promise<{ acknowledged: true }> {
    return this.#mutex.runExclusive(async () => {
      if (!this.#queryRuleSets.has(rulesetId)) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
      const event: StoreEvent = { type: "delete-query-ruleset", id: rulesetId };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true };
    });
  }

  async deleteQueryRule(rulesetId: string, ruleId: string): Promise<{ acknowledged: true }> {
    return this.#mutex.runExclusive(async () => {
      const rules = this.#queryRuleSets.get(rulesetId);
      if (!rules) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
      if (!rules.some((rule) => rule.rule_id === ruleId)) throw notFound("resource_not_found_exception", `query rule [${ruleId}] not found`);
      const event: StoreEvent = { type: "put-query-ruleset", id: rulesetId, rules: rules.filter((rule) => rule.rule_id !== ruleId) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true };
    });
  }

  testQueryRuleset(rulesetId: string, matchCriteria: unknown): {
    total_matched_rules: number;
    matched_rules: Array<{ ruleset_id: string; rule_id: string }>;
  } {
    const criteria = objectRecord(matchCriteria);
    if (!criteria) throw badRequest("query ruleset test requires a [match_criteria] object");
    const rules = this.#queryRuleSets.get(rulesetId);
    if (!rules) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
    const matchedRules = orderQueryRules(rules).filter((rule) => queryRuleMatches(rule, criteria));
    return {
      total_matched_rules: matchedRules.length,
      matched_rules: matchedRules.map(({ rule_id }) => ({ ruleset_id: rulesetId, rule_id })),
    };
  }

  getSynonymReloadDetails(id: string, nodeIds: string[]): Record<string, unknown> {
    let totalNodes = 0;
    const reloadDetails: Array<Record<string, unknown>> = [];
    for (const state of this.#indices.values()) {
      const analyzers = analyzerNamesUsingSynonymSet(state.metadata.settings, id);
      if (analyzers.length === 0 || state.metadata.state !== "open") continue;
      totalNodes += nodeIds.length;
      reloadDetails.push({
        index: state.metadata.name,
        reloaded_analyzers: analyzers,
        reloaded_node_ids: [...nodeIds].sort(),
      });
    }
    return {
      _shards: { total: totalNodes, successful: totalNodes, failed: 0, skipped: 0, failures: [] },
      reload_details: reloadDetails,
    };
  }

  async reloadSearchAnalyzers(
    patterns: string,
    nodeIds: string[],
    options: { allowNoIndices?: boolean; ignoreUnavailable?: boolean; expandWildcards?: string } = {},
  ): Promise<Record<string, unknown>> {
    const allowNoIndices = options.allowNoIndices ?? true;
    const ignoreUnavailable = options.ignoreUnavailable ?? false;
    const expandWildcards = new Set((options.expandWildcards ?? "open").split(","));
    let metadata: IndexMetadata[];
    try {
      metadata = this.listIndices(patterns);
    } catch (error) {
      if (ignoreUnavailable && error instanceof ApiError && error.statusCode === 404) {
        metadata = [];
      } else {
        throw error;
      }
    }
    metadata = metadata.filter((item) => {
      const matchedWildcard = patterns.split(",").some((pattern) => {
        const trimmed = pattern.trim();
        const wildcard = /[*?]/.test(trimmed) || trimmed === "_all";
        return wildcard && (trimmed === "_all" || wildcardMatch(trimmed, item.name)
          || Object.keys(item.aliases).some((alias) => wildcardMatch(trimmed, alias)));
      });
      if (!matchedWildcard) return true;
      if (expandWildcards.has("none")) return false;
      const hidden = getSetting(item.settings, "index.hidden") === true;
      if (hidden && !expandWildcards.has("hidden") && !expandWildcards.has("all")) return false;
      if (item.state === "closed") return expandWildcards.has("closed") || expandWildcards.has("all");
      return expandWildcards.has("open") || expandWildcards.has("all");
    });
    if (metadata.length === 0 && !allowNoIndices) throw notFound("index_not_found_exception", `no indices match [${patterns}]`);

    const indexNames: string[] = [];
    const synonymSetIds = new Set<string>();
    const reloadDetails: Array<{ index: string; reloaded_analyzers: string[]; reloaded_node_ids: string[] }> = [];
    for (const item of metadata) {
      const state = this.#indices.get(item.name);
      if (!state) continue;
      if (state.metadata.state !== "open") {
        if (ignoreUnavailable) continue;
        this.#assertIndexOpen(state);
      }
      const references = analyzerSynonymSetReferences(item.settings);
      const setIds = new Set([...references.values()].flat());
      const analyzers = [...references].filter(([, ids]) => ids.some((id) => setIds.has(id))).map(([name]) => name).sort();
      if (analyzers.length === 0) continue;
      for (const id of setIds) {
        if (!this.#synonymSets.has(id)) throw badRequest(`synonyms set [${id}] referenced by analyzer was not found`);
        synonymSetIds.add(id);
      }
      indexNames.push(item.name);
      reloadDetails.push({ index: item.name, reloaded_analyzers: analyzers, reloaded_node_ids: [...nodeIds].sort() });
    }

    if (indexNames.length > 0) {
      const event: StoreEvent = {
        type: "reload-search-analyzers",
        indexNames,
        synonymSetIds: [...synonymSetIds].sort(),
      };
      await this.#mutex.runExclusive(async () => {
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      });
    }
    const total = reloadDetails.reduce((sum, detail) => sum + detail.reloaded_node_ids.length, 0);
    return {
      _shards: { total, successful: total, failed: 0, skipped: 0, failures: [] },
      reload_details: reloadDetails,
    };
  }

  async deleteSynonymRule(setId: string, ruleId: string, refresh = true): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const rules = this.#synonymSets.get(setId);
      if (!rules) throw notFound("resource_not_found_exception", "synonyms set [" + setId + "] not found");
      if (!rules.some((rule) => rule.id === ruleId)) {
        throw notFound("resource_not_found_exception", "synonym rule [" + ruleId + "] not found on synonyms set [" + setId + "]");
      }
      const event: StoreEvent = { type: "put-synonym-set", id: setId, rules: rules.filter((rule) => rule.id !== ruleId), refresh };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteSynonymsSet(id: string): Promise<{ acknowledged: true }> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#synonymSets.has(id)) throw notFound("resource_not_found_exception", "synonyms set [" + id + "] not found");
      const usedBy = [...this.#indices.values()].find((state) => settingsReferenceSynonymSet(state.metadata.settings, id));
      if (usedBy) throw badRequest(`synonyms set [${id}] is used by an analyzer in index [${usedBy.metadata.name}]`);
      const event: StoreEvent = { type: "delete-synonym-set", id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  hasIndex(name: string): boolean {
    return this.#indices.has(name);
  }

  hasWriteTarget(name: string): boolean {
    return this.#writeIndexName(name) !== undefined;
  }

  isDataStream(name: string): boolean {
    return this.#dataStreams.has(name);
  }

  getSecurityInternalToken(): string | undefined {
    return this.#securityInternalToken;
  }

  getSecurityIndexSettings(): Record<SecurityIndexName, SecurityIndexSettings> {
    return clone(this.#securityIndexSettings);
  }

  async updateSecurityIndexSettings(input: Record<string, unknown>): Promise<{ acknowledged: true }> {
    const knownIndices: SecurityIndexName[] = ["security", "security-profile", "security-tokens"];
    const updates: Partial<Record<SecurityIndexName, SecurityIndexSettings>> = {};

    for (const [name, rawGroup] of Object.entries(input)) {
      if (!knownIndices.includes(name as SecurityIndexName)) throw badRequest(`unknown security index settings group [${name}]`);
      const group = objectRecord(rawGroup);
      if (!group || Object.keys(group).some((field) => field !== "index")) {
        throw badRequest(`security index settings group [${name}] must contain only [index]`);
      }
      if (group.index === undefined) continue;
      const index = objectRecord(group.index);
      if (!index) throw badRequest(`security index settings [${name}.index] must be an object`);
      const unsupported = Object.keys(index).find((field) => field !== "auto_expand_replicas" && field !== "number_of_replicas");
      if (unsupported) throw badRequest(`setting [index.${unsupported}] cannot be updated for security index [${name}]`);
      if (Object.keys(index).length === 0) continue;

      const indexName = name as SecurityIndexName;
      const next = clone(this.#securityIndexSettings[indexName]);
      const hasAutoExpand = Object.prototype.hasOwnProperty.call(index, "auto_expand_replicas");
      const autoExpand = index.auto_expand_replicas;
      if (hasAutoExpand && autoExpand !== null) {
        if (typeof autoExpand !== "string" || !isValidAutoExpandReplicas(autoExpand)) {
          throw badRequest(`[index.auto_expand_replicas] must be [false] or a range such as [0-1] or [0-all]`);
        }
        next.index.auto_expand_replicas = autoExpand;
      } else {
        if (hasAutoExpand) delete next.index.auto_expand_replicas;
        if (Object.prototype.hasOwnProperty.call(index, "number_of_replicas")) {
          const replicas = normalizeSecurityReplicaCount(index.number_of_replicas);
          if (replicas === undefined) throw badRequest(`[index.number_of_replicas] must be a non-negative integer`);
          next.index.number_of_replicas = replicas;
        }
      }
      updates[indexName] = next;
    }

    if (Object.keys(updates).length === 0) return { acknowledged: true };

    await this.#mutex.runExclusive(async () => {
      for (const name of Object.keys(updates) as SecurityIndexName[]) {
        if (!this.#isSecurityIndexInUse(name)) throw badRequest(`security index [${name}] is not in use`);
      }
      const event: StoreEvent = { type: "set-security-index-settings", settings: updates };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  #isSecurityIndexInUse(name: SecurityIndexName): boolean {
    if (name === "security-profile") return this.#securityUserProfiles.size > 0;
    if (name === "security-tokens") return this.#securityAccessTokens.size > 0;
    return this.#securityUsers.size > 0
      || this.#securityRoles.size > 0
      || this.#securityRoleMappings.size > 0
      || this.#securityApplicationPrivileges.size > 0
      || this.#securityApiKeys.size > 0
      || this.#securityServiceAccounts.size > 0
      || this.#securityServiceAccountTokens.size > 0;
  }

  async initializeSecurityInternalToken(): Promise<string> {
    return this.#mutex.runExclusive(async () => {
      if (this.#securityInternalToken) return this.#securityInternalToken;
      const token = randomBytes(32).toString("base64url");
      const event: StoreEvent = { type: "set-security-internal-token", token };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return token;
    });
  }

  hasSecurityUser(username: string): boolean {
    return this.#securityUsers.has(username);
  }

  hasSecurityRole(name: string): boolean {
    return this.#securityRoles.has(name);
  }

  getSecurityUser(username: string): Omit<SecurityUserRecord, "passwordHash"> | undefined {
    const user = this.#securityUsers.get(username);
    if (!user) return undefined;
    const { passwordHash: _passwordHash, ...publicUser } = clone(user);
    return publicUser;
  }

  getSecurityUsers(): Array<Omit<SecurityUserRecord, "passwordHash">> {
    return [...this.#securityUsers.keys()].sort().flatMap((username) => {
      const user = this.getSecurityUser(username);
      return user ? [user] : [];
    });
  }

  getSecurityRole(name: string): SecurityRoleDefinition | undefined {
    const role = this.#securityRoles.get(name);
    return role ? clone(role) : undefined;
  }

  getSecurityRoles(): Record<string, SecurityRoleDefinition> {
    return Object.fromEntries([...this.#securityRoles.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, role]) => [name, clone(role)]));
  }

  getSecurityRoleMappings(): Record<string, SecurityRoleMappingDefinition> {
    return Object.fromEntries([...this.#securityRoleMappings.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, mapping]) => [name, clone(mapping)]));
  }

  resolveSecurityRoleMappingRoles(user: {
    username: string;
    metadata: Record<string, unknown>;
    realm?: { name: string; type: string };
    groups?: unknown;
    dn?: unknown;
  }): string[] {
    return resolveSecurityRoleMappingRoles(this.#securityRoleMappings.values(), {
      username: user.username,
      metadata: clone(user.metadata),
      ...(user.groups === undefined && user.metadata.groups === undefined
        ? {} : { groups: clone(user.groups ?? user.metadata.groups) }),
      ...(user.dn === undefined && user.metadata.dn === undefined
        ? {} : { dn: clone(user.dn ?? user.metadata.dn) }),
      realm: user.realm ?? { name: "native", type: "native" },
    }, (id) => {
      const script = this.#storedScripts.get(id);
      return script ? clone(script as unknown as Record<string, unknown>) : undefined;
    });
  }

  getSecurityApplicationPrivilegeDefinitions(): SecurityApplicationPrivilegeDefinition[] {
    return [...this.#securityApplicationPrivileges.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .flatMap(([, privileges]) => [...privileges.entries()]
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([, definition]) => clone(definition)));
  }

  async putSecurityApplicationPrivileges(
    definitions: SecurityApplicationPrivilegeDefinition[],
  ): Promise<Record<string, Record<string, { created: boolean }>>> {
    const normalized = definitions.map((definition) => normalizeSecurityApplicationPrivilege(
      definition.application,
      definition.name,
      definition,
    ));
    if (normalized.some((definition) => definition === undefined)) {
      throw badRequest("application privilege definition requires a valid application, name, and actions array");
    }
    const privileges = normalized as SecurityApplicationPrivilegeDefinition[];
    const keys = privileges.map(({ application, name }) => `${application}\u0000${name}`);
    if (new Set(keys).size !== keys.length) throw badRequest("application privilege request contains duplicate names");

    const response: Record<string, Record<string, { created: boolean }>> = {};
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-security-application-privileges", privileges };
      for (const privilege of privileges) {
        const appResponse = response[privilege.application] ?? (response[privilege.application] = {});
        appResponse[privilege.name] = { created: !this.#securityApplicationPrivileges.get(privilege.application)?.has(privilege.name) };
      }
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return response;
  }

  async deleteSecurityApplicationPrivileges(
    application: string,
    names: string[],
  ): Promise<Record<string, Record<string, { found: boolean }>>> {
    const uniqueNames = [...new Set(names)];
    const response: Record<string, Record<string, { found: boolean }>> = { [application]: {} };
    await this.#mutex.runExclusive(async () => {
      const applicationPrivileges = this.#securityApplicationPrivileges.get(application);
      const deleted = uniqueNames.filter((name) => applicationPrivileges?.has(name) === true)
        .map((name) => ({ application, name }));
      for (const name of uniqueNames) response[application]![name] = { found: deleted.some((privilege) => privilege.name === name) };
      if (deleted.length === 0) return;
      const event: StoreEvent = { type: "delete-security-application-privileges", privileges: deleted };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return response;
  }

  async authenticateSecurityUser(username: string, password: string): Promise<Omit<SecurityUserRecord, "passwordHash"> | undefined> {
    const user = this.#securityUsers.get(username);
    if (!user || !user.enabled || !await verifyPassword(password, user.passwordHash)) return undefined;
    const { passwordHash: _passwordHash, ...publicUser } = clone(user);
    return publicUser;
  }

  getSecurityUserProfile(uid: string): SecurityUserProfileRecord | undefined {
    const profile = this.#securityUserProfiles.get(uid);
    return profile ? clone(profile) : undefined;
  }

  getSecurityUserProfileUid(username: string): string | undefined {
    return this.#securityProfileUidByUsername.get(username);
  }

  getSecurityUserProfiles(): SecurityUserProfileRecord[] {
    return [...this.#securityUserProfiles.values()]
      .sort((left, right) => left.uid.localeCompare(right.uid))
      .map((profile) => clone(profile));
  }

  async activateSecurityUserProfile(user: Omit<SecurityUserRecord, "passwordHash">): Promise<SecurityUserProfileRecord> {
    return this.#mutex.runExclusive(async () => {
      const existingUid = this.#securityProfileUidByUsername.get(user.username);
      const existing = existingUid ? this.#securityUserProfiles.get(existingUid) : undefined;
      const profile: SecurityUserProfileRecord = {
        uid: existing?.uid ?? `u_${randomBytes(32).toString("base64url")}_0`,
        user: {
          username: user.username,
          roles: [...user.roles],
          realm_name: "native",
          full_name: user.full_name ?? null,
          email: user.email ?? null,
        },
        labels: clone(existing?.labels ?? {}),
        data: clone(existing?.data ?? {}),
        enabled: true,
        last_synchronized: Date.now(),
        seq_no: existing ? existing.seq_no + 1 : 0,
        primary_term: existing?.primary_term ?? 1,
      };
      const event: StoreEvent = { type: "put-security-user-profile", profile };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(profile);
    });
  }

  async updateSecurityUserProfileData(
    uid: string,
    update: { labels?: Record<string, unknown>; data?: Record<string, unknown> },
    expectedVersion?: { seqNo: number; primaryTerm: number },
  ): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      const existing = this.#securityUserProfiles.get(uid);
      if (!existing) throw notFound("resource_not_found_exception", `user profile [${uid}] not found`);
      if (expectedVersion && (existing.seq_no !== expectedVersion.seqNo || existing.primary_term !== expectedVersion.primaryTerm)) {
        throw conflict("version_conflict_engine_exception", `user profile [${uid}] has changed; current version is [${existing.seq_no}]/[${existing.primary_term}]`);
      }
      const profile: SecurityUserProfileRecord = {
        ...clone(existing),
        labels: { ...clone(existing.labels), ...clone(update.labels ?? {}) },
        data: { ...clone(existing.data), ...clone(update.data ?? {}) },
        seq_no: existing.seq_no + 1,
      };
      const event: StoreEvent = { type: "put-security-user-profile", profile };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async setSecurityUserProfileEnabled(uid: string, enabled: boolean): Promise<boolean> {
    return this.#mutex.runExclusive(async () => {
      const existing = this.#securityUserProfiles.get(uid);
      if (!existing) return false;
      if (existing.enabled === enabled) return true;
      const profile: SecurityUserProfileRecord = {
        ...clone(existing),
        enabled,
        seq_no: existing.seq_no + 1,
      };
      const event: StoreEvent = { type: "put-security-user-profile", profile };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return true;
    });
  }

  async createSecurityAccessToken(
    principal: SecurityTokenPrincipal,
    includeRefreshToken = true,
    oidcSession?: SecurityAccessTokenRecord["oidcSession"],
    samlSession?: SecurityAccessTokenRecord["samlSession"],
  ): Promise<{ accessToken: string; expiresIn: number; refreshToken?: string }> {
    return this.#mutex.runExclusive(async () => {
      const created = createSecurityTokenRecord({
        ...principal,
        ...(oidcSession === undefined ? {} : { oidcSession }),
        ...(samlSession === undefined ? {} : { samlSession }),
      }, includeRefreshToken);
      const event: StoreEvent = { type: "put-security-access-token", token: created.token };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return {
        accessToken: created.accessToken,
        expiresIn: Math.floor((created.token.expiresAt - created.token.createdAt) / 1000),
        ...(created.refreshToken === undefined ? {} : { refreshToken: created.refreshToken }),
      };
    });
  }

  async refreshSecurityAccessToken(refreshToken: string): Promise<{ accessToken: string; expiresIn: number; refreshToken?: string } | undefined> {
    const refreshTokenHash = hashSecurityToken(refreshToken);
    return this.#mutex.runExclusive(async () => {
      const accessTokenHash = this.#securityAccessTokensByRefreshHash.get(refreshTokenHash);
      const existing = accessTokenHash ? this.#securityAccessTokens.get(accessTokenHash) : undefined;
      if (!existing || existing.invalidatedAt !== undefined || existing.refreshExpiresAt === undefined || existing.refreshExpiresAt <= Date.now()) {
        return undefined;
      }
      const user = this.#securityUsers.get(existing.username);
      if (existing.authenticationRealm?.type !== "pki" && existing.authenticationRealm?.type !== "oidc"
        && existing.authenticationRealm?.type !== "saml" && !user?.enabled) return undefined;
      const principal: SecurityTokenPrincipal = {
        username: existing.username,
        roles: existing.roles,
        ...(existing.full_name === undefined ? {} : { full_name: existing.full_name }),
        ...(existing.email === undefined ? {} : { email: existing.email }),
        metadata: existing.metadata,
        roleDefinitions: existing.roleDefinitions,
        ...(existing.limitedBy === undefined ? {} : { limitedBy: existing.limitedBy }),
        ...(existing.apiKey === undefined ? {} : { apiKey: existing.apiKey }),
        ...(existing.authenticationRealm === undefined ? {} : { authenticationRealm: existing.authenticationRealm }),
        ...(existing.lookupRealm === undefined ? {} : { lookupRealm: existing.lookupRealm }),
        ...(existing.oidcSession === undefined ? {} : { oidcSession: existing.oidcSession }),
        ...(existing.samlSession === undefined ? {} : { samlSession: existing.samlSession }),
        authenticationType: existing.authenticationType,
      };
      const created = createSecurityTokenRecord(principal, true);
      const event: StoreEvent = {
        type: "rotate-security-access-token",
        invalidatedTokenHash: existing.accessTokenHash,
        token: created.token,
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return {
        accessToken: created.accessToken,
        expiresIn: Math.floor((created.token.expiresAt - created.token.createdAt) / 1000),
        ...(created.refreshToken === undefined ? {} : { refreshToken: created.refreshToken }),
      };
    });
  }

  authenticateSecurityAccessToken(accessToken: string): Omit<SecurityAccessTokenRecord, "accessTokenHash" | "refreshTokenHash"> | undefined {
    const token = this.#securityAccessTokens.get(hashSecurityToken(accessToken));
    if (!token || token.invalidatedAt !== undefined || token.expiresAt <= Date.now()) return undefined;
    const user = this.#securityUsers.get(token.username);
    if (token.authenticationRealm?.type !== "pki" && token.authenticationRealm?.type !== "oidc"
      && token.authenticationRealm?.type !== "saml" && !user?.enabled) return undefined;
    const { accessTokenHash: _accessTokenHash, refreshTokenHash: _refreshTokenHash, ...principal } = clone(token);
    return principal;
  }

  isSecurityRefreshTokenForAccessToken(accessToken: string, refreshToken: string): boolean {
    const token = this.#securityAccessTokens.get(hashSecurityToken(accessToken));
    return token !== undefined
      && token.invalidatedAt === undefined
      && token.refreshExpiresAt !== undefined
      && token.refreshExpiresAt > Date.now()
      && token.refreshTokenHash === hashSecurityToken(refreshToken);
  }

  async invalidateSecurityAccessTokens(input: {
    accessToken?: string;
    refreshToken?: string;
    username?: string;
  }): Promise<{ invalidatedTokens: number; previouslyInvalidatedTokens: number }> {
    return this.#mutex.runExclusive(async () => {
      const hashes = input.accessToken !== undefined
        ? [hashSecurityToken(input.accessToken)]
        : input.refreshToken !== undefined
          ? [this.#securityAccessTokensByRefreshHash.get(hashSecurityToken(input.refreshToken))].filter((hash): hash is string => hash !== undefined)
          : [...this.#securityAccessTokens.values()]
            .filter((token) => token.username === input.username)
            .map((token) => token.accessTokenHash);
      const existing = hashes.flatMap((hash) => {
        const token = this.#securityAccessTokens.get(hash);
        return token ? [token] : [];
      });
      const valid = existing.filter((token) => token.invalidatedAt === undefined);
      if (valid.length > 0) {
        const event: StoreEvent = {
          type: "invalidate-security-access-tokens",
          tokenHashes: valid.map((token) => token.accessTokenHash),
          invalidatedAt: Date.now(),
        };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
      return {
        invalidatedTokens: valid.length,
        previouslyInvalidatedTokens: existing.length - valid.length,
      };
    });
  }

  async invalidateSecuritySamlSessionTokens(session: NonNullable<SecurityAccessTokenRecord["samlSession"]>): Promise<number> {
    return this.#mutex.runExclusive(async () => {
      const matches = [...this.#securityAccessTokens.values()].filter((token) => {
        const stored = token.samlSession;
        return token.invalidatedAt === undefined
          && stored !== undefined
          && stored.realmName === session.realmName
          && stored.nameId === session.nameId
          && stored.nameQualifier === session.nameQualifier
          && stored.spNameQualifier === session.spNameQualifier
          && (session.sessionIndex === undefined || stored.sessionIndex === session.sessionIndex);
      });
      if (matches.length === 0) return 0;
      const event: StoreEvent = {
        type: "invalidate-security-access-tokens",
        tokenHashes: matches.map((token) => token.accessTokenHash),
        invalidatedAt: Date.now(),
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return matches.length;
    });
  }

  async putSecurityUser(username: string, input: {
    password?: string;
    roles?: string[];
    enabled?: boolean;
    full_name?: string | null;
    email?: string | null;
    metadata?: Record<string, unknown>;
  }): Promise<{ created: boolean }> {
    if (!username || username.length > 256) throw badRequest("username must be a non-empty string of at most 256 characters");
    if (input.password !== undefined && (typeof input.password !== "string" || input.password.length < 6)) {
      throw badRequest("password must be at least 6 characters long");
    }
    if (input.roles !== undefined && (!Array.isArray(input.roles) || !input.roles.every((role) => typeof role === "string"))) {
      throw badRequest("roles must be an array of role names");
    }
    if (input.enabled !== undefined && typeof input.enabled !== "boolean") throw badRequest("enabled must be a boolean");
    if (input.full_name !== undefined && input.full_name !== null && typeof input.full_name !== "string") throw badRequest("full_name must be a string or null");
    if (input.email !== undefined && input.email !== null && typeof input.email !== "string") throw badRequest("email must be a string or null");
    if (input.metadata !== undefined && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata))) {
      throw badRequest("metadata must be an object");
    }
    const passwordHash = input.password === undefined ? undefined : await hashPassword(input.password);
    let created = false;
    await this.#mutex.runExclusive(async () => {
      const existing = this.#securityUsers.get(username);
      if (!existing && input.roles === undefined) throw badRequest("roles are required when creating a user");
      const roles = input.roles ?? existing?.roles ?? [];
      const missingRole = roles.find((role) => !this.#securityRoles.has(role));
      if (missingRole) throw notFound("role_not_found_exception", `role [${missingRole}] not found`);
      if (passwordHash === undefined && !existing) throw badRequest("password is required when creating a user");
      const user: SecurityUserRecord = {
        username,
        passwordHash: passwordHash ?? existing!.passwordHash,
        roles: [...new Set(roles)],
        enabled: input.enabled ?? existing?.enabled ?? true,
        full_name: input.full_name === undefined ? existing?.full_name ?? null : input.full_name,
        email: input.email === undefined ? existing?.email ?? null : input.email,
        metadata: input.metadata === undefined ? clone(existing?.metadata ?? {}) : clone(input.metadata),
      };
      created = existing === undefined;
      const invalidateApiKeysAt = existing?.enabled === true && user.enabled === false ? Date.now() : undefined;
      const event: StoreEvent = {
        type: "put-security-user",
        user,
        ...(invalidateApiKeysAt === undefined ? {} : { invalidateApiKeysAt }),
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { created };
  }

  async changeSecurityUserPassword(username: string, password: string): Promise<void> {
    if (typeof password !== "string" || password.length < 6) throw badRequest("password must be at least 6 characters long");
    const passwordHash = await hashPassword(password);
    await this.#mutex.runExclusive(async () => {
      const existing = this.#securityUsers.get(username);
      if (!existing) throw notFound("user_not_found_exception", `user [${username}] not found`);
      const event: StoreEvent = { type: "put-security-user", user: { ...clone(existing), passwordHash } };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteSecurityUser(username: string): Promise<boolean> {
    if (username === "elastic") throw badRequest("the built-in [elastic] user cannot be deleted");
    return this.#mutex.runExclusive(async () => {
      if (!this.#securityUsers.has(username)) return false;
      const event: StoreEvent = { type: "delete-security-user", username, invalidateApiKeysAt: Date.now() };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return true;
    });
  }

  async putSecurityRole(name: string, definition: unknown, allowBuiltIn = false): Promise<void> {
    if (!name || name.length > 256) throw badRequest("role name must be a non-empty string of at most 256 characters");
    if (name === "superuser" && !allowBuiltIn) throw badRequest("the built-in [superuser] role cannot be changed");
    const role = normalizeSecurityRole(definition);
    if (!role) throw badRequest("role definition must include valid cluster and indices privileges");
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-security-role", name, role };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteSecurityRole(name: string): Promise<boolean> {
    if (name === "superuser") throw badRequest("the built-in [superuser] role cannot be deleted");
    return this.#mutex.runExclusive(async () => {
      if (!this.#securityRoles.has(name)) return false;
      const event: StoreEvent = { type: "delete-security-role", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return true;
    });
  }

  async putSecurityRoleMapping(name: string, definition: unknown): Promise<{ role_mapping: { created: boolean } }> {
    if (!name || name.length > 256) throw badRequest("role mapping name must be a non-empty string of at most 256 characters");
    if (name.endsWith("-read-only-operator-mapping")) {
      throw badRequest("role mapping names cannot end with [-read-only-operator-mapping]");
    }
    const mapping = normalizeSecurityRoleMapping(definition);
    for (const template of mapping.role_templates ?? []) {
      const id = template.template.id;
      if (id === undefined) continue;
      const script = this.#storedScripts.get(id);
      if (!script) throw notFound("resource_not_found_exception", `stored role template [${id}] not found`);
      if (script.lang !== "mustache") throw badRequest(`stored role template [${id}] must use the [mustache] language`);
    }
    return this.#mutex.runExclusive(async () => {
      const created = !this.#securityRoleMappings.has(name);
      const event: StoreEvent = { type: "put-security-role-mapping", name, mapping };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { role_mapping: { created } };
    });
  }

  async deleteSecurityRoleMapping(name: string): Promise<{ found: boolean }> {
    return this.#mutex.runExclusive(async () => {
      const found = this.#securityRoleMappings.has(name);
      if (!found) return { found: false };
      const event: StoreEvent = { type: "delete-security-role-mapping", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { found: true };
    });
  }

  getSecurityServiceAccount(namespace: string, service: string): SecurityServiceAccountRecord | undefined {
    const account = this.#securityServiceAccounts.get(`${namespace}/${service}`);
    return account ? clone(account) : undefined;
  }

  getSecurityServiceAccounts(): SecurityServiceAccountRecord[] {
    return [...this.#securityServiceAccounts.values()]
      .sort((left, right) => `${left.namespace}/${left.service}`.localeCompare(`${right.namespace}/${right.service}`))
      .map((account) => clone(account));
  }

  getSecurityServiceAccountTokens(namespace: string, service: string): Array<Omit<SecurityServiceAccountTokenRecord, "secretHash">> {
    return [...this.#securityServiceAccountTokens.values()]
      .filter((token) => token.namespace === namespace && token.service === service)
      .sort((left, right) => left.name.localeCompare(right.name))
      .map(({ secretHash: _secretHash, ...token }) => clone(token));
  }

  async putSecurityServiceAccount(namespace: string, service: string, input: {
    roles: string[];
    enabled?: boolean;
    description?: string;
    actor: string;
  }): Promise<{ created: boolean }> {
    const validIdentifier = (value: string): boolean => /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(value);
    if (!validIdentifier(namespace) || namespace === "elastic" || !validIdentifier(service)) {
      throw badRequest("user-managed service account namespace and service must be valid identifiers; [elastic] is reserved");
    }
    if (!Array.isArray(input.roles) || input.roles.length > 1000 || !input.roles.every((role) => typeof role === "string")) {
      throw badRequest("service account [roles] must be an array of at most 1000 role names");
    }
    if (input.enabled !== undefined && typeof input.enabled !== "boolean") throw badRequest("service account [enabled] must be a boolean");
    if (input.description !== undefined && typeof input.description !== "string") throw badRequest("service account [description] must be a string");
    const key = `${namespace}/${service}`;
    return this.#mutex.runExclusive(async () => {
      const existing = this.#securityServiceAccounts.get(key);
      const hasTokens = [...this.#securityServiceAccountTokens.values()]
        .some((token) => token.namespace === namespace && token.service === service);
      if (!existing && hasTokens) {
        throw conflict("resource_in_use_exception", `cannot create service account [${key}] because it has leftover service tokens; delete the tokens first`);
      }
      const now = Date.now();
      const account: SecurityServiceAccountRecord = {
        namespace,
        service,
        roles: [...new Set(input.roles)],
        enabled: input.enabled ?? true,
        ...(input.description === undefined ? {} : { description: input.description }),
        createdBy: existing?.createdBy ?? input.actor,
        createdAt: existing?.createdAt ?? now,
        updatedBy: input.actor,
        updatedAt: now,
      };
      const event: StoreEvent = { type: "put-security-service-account", account };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { created: existing === undefined };
    });
  }

  async deleteSecurityServiceAccount(namespace: string, service: string, force = false): Promise<{ found: boolean }> {
    const validIdentifier = (value: string): boolean => /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(value);
    if (!validIdentifier(namespace) || !validIdentifier(service)) throw badRequest("service account namespace and service must be valid identifiers");
    if (namespace === "elastic") throw badRequest("built-in service accounts cannot be deleted");
    return this.#mutex.runExclusive(async () => {
      const key = `${namespace}/${service}`;
      const accountExists = this.#securityServiceAccounts.has(key);
      const hasTokens = [...this.#securityServiceAccountTokens.values()]
        .some((token) => token.namespace === namespace && token.service === service);
      if (hasTokens && !force) {
        throw conflict("resource_in_use_exception", `cannot delete service account [${key}] because it has service tokens; delete the tokens first, or set force=true to delete the account and leave its tokens in place`);
      }
      if (!accountExists) return { found: false };
      const event: StoreEvent = { type: "delete-security-service-account", namespace, service };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { found: true };
    });
  }

  async createSecurityServiceAccountToken(namespace: string, service: string, requestedName: string | undefined, actor: string): Promise<{ name: string; value: string }> {
    const validIdentifier = (value: string): boolean => /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(value);
    if (!validIdentifier(namespace) || !validIdentifier(service)) throw badRequest("service account namespace and service must be valid identifiers");
    const validTokenName = (value: string): boolean => /^[A-Za-z0-9][A-Za-z0-9_-]{0,255}$/.test(value);
    if (requestedName !== undefined && !validTokenName(requestedName)) {
      throw badRequest("service account token name must be 1 to 256 alphanumeric, dash, or underscore characters and cannot start with an underscore");
    }
    let result: { name: string; value: string } | undefined;
    await this.#mutex.runExclusive(async () => {
      const builtIn = isBuiltInServiceAccount(namespace, service);
      if (namespace === "elastic" && !builtIn) throw notFound("resource_not_found_exception", `service account [${namespace}/${service}] does not exist`);
      if (!builtIn && !this.#securityServiceAccounts.has(`${namespace}/${service}`)) {
        throw notFound("resource_not_found_exception", `service account [${namespace}/${service}] does not exist`);
      }
      const name = requestedName ?? `token_${randomBytes(16).toString("base64url")}`;
      const qualifiedName = qualifiedServiceTokenName(namespace, service, name);
      if (this.#securityServiceAccountTokens.has(qualifiedName)) {
        throw conflict("resource_already_exists_exception", `service account token [${qualifiedName}] already exists`);
      }
      const secret = randomBytes(16).toString("base64url");
      const token: SecurityServiceAccountTokenRecord = {
        namespace,
        service,
        name,
        secretHash: hashApiKeySecret(secret),
        createdBy: actor,
        createdAt: Date.now(),
      };
      const event: StoreEvent = { type: "put-security-service-account-token", token };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      result = { name, value: encodeServiceAccountToken(qualifiedName, secret) };
    });
    if (!result) throw new Error("service account token event committed without a token");
    return result;
  }

  async deleteSecurityServiceAccountToken(namespace: string, service: string, name: string): Promise<{ found: boolean }> {
    const validIdentifier = (value: string): boolean => /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(value);
    if (!validIdentifier(namespace) || !validIdentifier(service)) throw badRequest("service account namespace and service must be valid identifiers");
    if (!/^[A-Za-z0-9][A-Za-z0-9_-]{0,255}$/.test(name)) {
      throw badRequest("service account token name must be 1 to 256 alphanumeric, dash, or underscore characters and cannot start with an underscore");
    }
    if (namespace === "elastic" && !isBuiltInServiceAccount(namespace, service)) return { found: false };
    const qualifiedName = qualifiedServiceTokenName(namespace, service, name);
    return this.#mutex.runExclusive(async () => {
      if (!this.#securityServiceAccountTokens.has(qualifiedName)) return { found: false };
      const event: StoreEvent = { type: "delete-security-service-account-token", qualifiedName };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { found: true };
    });
  }

  authenticateSecurityServiceAccountToken(value: string): {
    username: string;
    roles: string[];
    metadata: Record<string, unknown>;
    roleDefinitions: SecurityRoleDefinition[];
    tokenName: string;
  } | undefined {
    const parsed = parseServiceAccountToken(value);
    if (!parsed) return undefined;
    const token = this.#securityServiceAccountTokens.get(parsed.qualifiedName);
    if (!token || !verifyApiKeySecret(parsed.secret, token.secretHash)) return undefined;
    const builtinAccount = BUILT_IN_SERVICE_ACCOUNTS[`${parsed.namespace}/${parsed.service}`];
    const userManagedAccount = this.#securityServiceAccounts.get(`${parsed.namespace}/${parsed.service}`);
    if (!builtinAccount && (!userManagedAccount || !userManagedAccount.enabled)) return undefined;
    const roleNames = userManagedAccount?.roles ?? [];
    return {
      username: `${parsed.namespace}/${parsed.service}`,
      roles: [...roleNames],
      metadata: { _elastic_service_account: true, ...(builtinAccount ? { _elastic_service_account_builtin: true } : {}) },
      roleDefinitions: builtinAccount
        ? [clone(builtinAccount.roleDescriptor)]
        : roleNames.flatMap((roleName) => {
          const role = this.#securityRoles.get(roleName);
          return role ? [clone(role)] : [];
        }),
      tokenName: parsed.name,
    };
  }

  async createSecurityApiKey(username: string, input: {
    name: string;
    ownerType?: "native" | "service_account" | "realm";
    ownerRealm?: { name: string; type: string };
    type?: "cross_cluster";
    access?: SecurityCrossClusterAccess;
    certificateIdentity?: string;
    roleDescriptors?: Record<string, unknown>;
    expiresAt?: number;
    metadata?: Record<string, unknown>;
    limitedBy?: SecurityRoleDefinition[];
  }): Promise<{ apiKey: Omit<SecurityApiKeyRecord, "secretHash">; secret: string; encoded: string }> {
    if (!input.name || input.name.length > 256 || input.name.trim() !== input.name || input.name.startsWith("_")) {
      throw badRequest("API key name must be at most 256 characters, have no surrounding whitespace, and not begin with an underscore");
    }
    if (input.expiresAt !== undefined && (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= Date.now())) {
      throw badRequest("API key expiration must be a future timestamp");
    }
    if (input.metadata !== undefined && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata))) {
      throw badRequest("metadata must be an object");
    }
    const roleDescriptors: Record<string, SecurityRoleDefinition> = {};
    if (input.roleDescriptors !== undefined) {
      if (input.roleDescriptors === null || typeof input.roleDescriptors !== "object" || Array.isArray(input.roleDescriptors)) {
        throw badRequest("role_descriptors must be an object");
      }
      for (const [name, definition] of Object.entries(input.roleDescriptors)) {
        const role = normalizeSecurityRole(definition);
        if (!role) throw badRequest(`API key role descriptor [${name}] is invalid`);
        roleDescriptors[name] = role;
      }
    }
    const hasRoleDescriptors = Object.keys(roleDescriptors).length > 0;
    const secrets = createApiKeySecret();
    let record: SecurityApiKeyRecord | undefined;
    await this.#mutex.runExclusive(async () => {
      const user = this.#securityUsers.get(username);
      const serviceAccount = this.#securityServiceAccounts.get(username);
      const builtInServiceAccount = BUILT_IN_SERVICE_ACCOUNTS[username];
      const ownerType = input.ownerType ?? (user ? "native" : "service_account");
      if (ownerType === "realm" && (!input.ownerRealm || input.limitedBy === undefined)) {
        throw badRequest("realm API keys require a realm and a privilege snapshot");
      }
      if (ownerType !== "realm" && (ownerType === "service_account"
        ? !builtInServiceAccount && !serviceAccount?.enabled
        : !user?.enabled)) {
        throw notFound("user_not_found_exception", `user [${username}] not found`);
      }
      const effectiveRoles = ownerType === "service_account"
        ? new Set(serviceAccount?.roles ?? [])
        : new Set([...(user?.roles ?? []), ...(user ? this.resolveSecurityRoleMappingRoles(user) : [])]);
      const limitedBy = input.limitedBy === undefined
        ? ownerType === "service_account" && builtInServiceAccount ? [clone(builtInServiceAccount.roleDescriptor)] : [...effectiveRoles].flatMap((roleName) => {
          const role = this.#securityRoles.get(roleName);
          return role ? [clone(role)] : [];
        })
        : clone(input.limitedBy);
      record = {
        id: secrets.id,
        name: input.name,
        secretHash: hashApiKeySecret(secrets.secret),
        username,
        ...(ownerType === "realm" ? { realm: input.ownerRealm!.name, realmType: input.ownerRealm!.type }
          : ownerType === "service_account" ? { realm: "_service_account", realmType: "_service_account" } : { realm: "native", realmType: "native" }),
        ...(input.type === undefined ? {} : { type: input.type }),
        ...(input.access === undefined ? {} : { access: clone(input.access) }),
        ...(input.certificateIdentity === undefined ? {} : { certificateIdentity: input.certificateIdentity }),
        ...(hasRoleDescriptors ? { roleDescriptors } : {}),
        limitedBy,
        createdAt: Date.now(),
        ...(input.expiresAt === undefined ? {} : { expiresAt: input.expiresAt }),
        metadata: clone(input.metadata ?? {}),
      };
      const event: StoreEvent = { type: "put-security-api-key", apiKey: record };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    if (!record) throw new Error("API key event committed without a record");
    const { secretHash: _secretHash, ...apiKey } = clone(record);
    return { apiKey, secret: secrets.secret, encoded: secrets.encoded };
  }

  async createSecurityCrossClusterApiKey(username: string, input: {
    name: string;
    access: unknown;
    ownerType?: "native" | "service_account";
    expiresAt?: number;
    metadata?: Record<string, unknown>;
    certificateIdentity?: string;
  }): Promise<{ apiKey: Omit<SecurityApiKeyRecord, "secretHash">; secret: string; encoded: string }> {
    const access = normalizeSecurityCrossClusterAccess(input.access);
    if (input.metadata !== undefined && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata))) {
      throw badRequest("metadata must be an object");
    }
    if (input.metadata && Object.keys(input.metadata).some((key) => key.startsWith("_"))) {
      throw badRequest("cross-cluster API key metadata keys cannot begin with [_]");
    }
    if (input.certificateIdentity !== undefined && typeof input.certificateIdentity !== "string") {
      throw badRequest("certificate_identity must be a string");
    }
    return this.createSecurityApiKey(username, {
      name: input.name,
      ...(input.ownerType === undefined ? {} : { ownerType: input.ownerType }),
      type: "cross_cluster",
      access,
      ...(input.certificateIdentity === undefined ? {} : { certificateIdentity: input.certificateIdentity }),
      roleDescriptors: crossClusterRoleDescriptors(access),
      limitedBy: [],
      ...(input.expiresAt === undefined ? {} : { expiresAt: input.expiresAt }),
      ...(input.metadata === undefined ? {} : { metadata: input.metadata }),
    });
  }

  authenticateSecurityApiKey(id: string, secret: string): Omit<SecurityApiKeyRecord, "secretHash"> | undefined {
    const apiKey = this.#securityApiKeys.get(id);
    const owner = apiKey ? this.#securityUsers.get(apiKey.username) : undefined;
    const serviceAccountOwner = apiKey ? this.#securityServiceAccounts.get(apiKey.username) : undefined;
    const activeServiceAccountOwner = apiKey && (BUILT_IN_SERVICE_ACCOUNTS[apiKey.username] !== undefined || serviceAccountOwner?.enabled === true);
    const activeOwner = apiKey?.realmType === "_service_account" ? activeServiceAccountOwner
      : apiKey?.realmType !== undefined && apiKey.realmType !== "native" ? true : owner?.enabled;
    if (!apiKey || apiKey.type === "cross_cluster" || !activeOwner || apiKey.invalidatedAt !== undefined || (apiKey.expiresAt !== undefined && apiKey.expiresAt <= Date.now())
      || !verifyApiKeySecret(secret, apiKey.secretHash)) return undefined;
    const { secretHash: _secretHash, ...publicApiKey } = clone(apiKey);
    return publicApiKey;
  }

  getSecurityApiKeys(): Array<Omit<SecurityApiKeyRecord, "secretHash">> {
    return [...this.#securityApiKeys.values()].map((apiKey) => {
      const { secretHash: _secretHash, ...publicApiKey } = clone(apiKey);
      return publicApiKey;
    });
  }

  async invalidateSecurityApiKeys(ids: string[]): Promise<string[]> {
    const existingIds = [...new Set(ids)].filter((id) => {
      const apiKey = this.#securityApiKeys.get(id);
      return apiKey !== undefined && apiKey.invalidatedAt === undefined;
    });
    if (existingIds.length === 0) return [];
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "invalidate-security-api-keys", ids: existingIds, invalidatedAt: Date.now() };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return existingIds;
  }

  async updateSecurityApiKey(
    id: string,
    username: string,
    input: {
      roleDescriptors?: Record<string, unknown>;
      metadata?: Record<string, unknown>;
      expiresAt?: number | null;
    },
  ): Promise<{ updated: boolean }> {
    const roleDescriptors: Record<string, SecurityRoleDefinition> | undefined = input.roleDescriptors === undefined
      ? undefined
      : Object.fromEntries(Object.entries(input.roleDescriptors).map(([name, definition]) => {
        const role = normalizeSecurityRole(definition);
        if (!role) throw badRequest(`API key role descriptor [${name}] is invalid`);
        return [name, role];
      }));
    if (input.metadata !== undefined
      && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata))) {
      throw badRequest("metadata must be an object");
    }
    if (input.metadata && Object.keys(input.metadata).some((key) => key.startsWith("_"))) {
      throw badRequest("API key metadata keys cannot begin with [_]");
    }
    if (input.expiresAt !== undefined && input.expiresAt !== null
      && (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= Date.now())) {
      throw badRequest("API key expiration must be a future timestamp");
    }
    return this.#mutex.runExclusive(async () => {
      const current = this.#securityApiKeys.get(id);
      if (!current || current.username !== username || current.invalidatedAt !== undefined
        || (current.realmType !== undefined && current.realmType !== "native" && current.realmType !== "_service_account")
        || current.type === "cross_cluster"
        || (current.expiresAt !== undefined && current.expiresAt <= Date.now())) {
        throw notFound("api_key_not_found", `API key [${id}] does not exist or cannot be updated`);
      }
      const owner = this.#securityUsers.get(current.username);
      const serviceAccountOwner = this.#securityServiceAccounts.get(current.username);
      const serviceAccountActive = BUILT_IN_SERVICE_ACCOUNTS[current.username] !== undefined || serviceAccountOwner?.enabled === true;
      const ownerActive = current.realmType === "_service_account" ? serviceAccountActive : owner?.enabled === true;
      if (!ownerActive) throw notFound("api_key_not_found", `API key [${id}] does not exist or cannot be updated`);
      const next = clone(current);
      if (roleDescriptors !== undefined) {
        if (Object.keys(roleDescriptors).length === 0) delete next.roleDescriptors;
        else next.roleDescriptors = roleDescriptors;
      }
      if (input.metadata !== undefined) next.metadata = clone(input.metadata);
      if (input.expiresAt !== undefined) {
        if (input.expiresAt === null) delete next.expiresAt;
        else next.expiresAt = input.expiresAt;
      }
      const effectiveRoles = current.realmType === "_service_account"
        ? new Set(serviceAccountOwner?.roles ?? [])
        : new Set([...(owner?.roles ?? []), ...(owner ? this.resolveSecurityRoleMappingRoles(owner) : [])]);
      next.limitedBy = current.realmType === "_service_account" && BUILT_IN_SERVICE_ACCOUNTS[current.username]
        ? [clone(BUILT_IN_SERVICE_ACCOUNTS[current.username]!.roleDescriptor)]
        : [...effectiveRoles].flatMap((roleName) => {
        const role = this.#securityRoles.get(roleName);
        return role ? [clone(role)] : [];
      });
      if (JSON.stringify(next) === JSON.stringify(current)) return { updated: false };
      const event: StoreEvent = { type: "put-security-api-key", apiKey: next };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { updated: true };
    });
  }

  async updateSecurityCrossClusterApiKey(id: string, username: string, input: {
    access: unknown;
    ownerType?: "native" | "service_account";
    metadata?: Record<string, unknown>;
    expiresAt?: number | null;
    certificateIdentity?: string | null;
  }): Promise<{ updated: boolean }> {
    const access = normalizeSecurityCrossClusterAccess(input.access);
    if (input.metadata !== undefined
      && (input.metadata === null || typeof input.metadata !== "object" || Array.isArray(input.metadata))) {
      throw badRequest("metadata must be an object");
    }
    if (input.metadata && Object.keys(input.metadata).some((key) => key.startsWith("_"))) {
      throw badRequest("cross-cluster API key metadata keys cannot begin with [_]");
    }
    if (input.expiresAt !== undefined && input.expiresAt !== null
      && (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= Date.now())) {
      throw badRequest("API key expiration must be a future timestamp");
    }
    if (input.certificateIdentity !== undefined && input.certificateIdentity !== null && typeof input.certificateIdentity !== "string") {
      throw badRequest("certificate_identity must be a string or null");
    }
    return this.#mutex.runExclusive(async () => {
      const current = this.#securityApiKeys.get(id);
      if (!current || current.type !== "cross_cluster" || current.username !== username || current.invalidatedAt !== undefined
        || (current.expiresAt !== undefined && current.expiresAt <= Date.now())) {
        throw notFound("api_key_not_found", `cross-cluster API key [${id}] does not exist or cannot be updated`);
      }
      const ownerActive = current.realmType === "_service_account"
        ? BUILT_IN_SERVICE_ACCOUNTS[current.username] !== undefined || this.#securityServiceAccounts.get(current.username)?.enabled === true
        : this.#securityUsers.get(current.username)?.enabled === true;
      if (!ownerActive) throw notFound("api_key_not_found", `cross-cluster API key [${id}] does not exist or cannot be updated`);
      const next = clone(current);
      next.access = access;
      next.roleDescriptors = Object.fromEntries(Object.entries(crossClusterRoleDescriptors(access)).map(([name, role]) => [name, normalizeSecurityRole(role)!]));
      next.limitedBy = [];
      if (input.metadata !== undefined) next.metadata = clone(input.metadata);
      if (input.expiresAt !== undefined) {
        if (input.expiresAt === null) delete next.expiresAt;
        else next.expiresAt = input.expiresAt;
      }
      if (input.certificateIdentity !== undefined) {
        if (input.certificateIdentity === null) delete next.certificateIdentity;
        else next.certificateIdentity = input.certificateIdentity;
      }
      if (input.ownerType !== undefined) {
        next.realm = input.ownerType === "service_account" ? "_service_account" : "native";
        next.realmType = input.ownerType === "service_account" ? "_service_account" : "native";
      }
      if (JSON.stringify(next) === JSON.stringify(current)) return { updated: false };
      const event: StoreEvent = { type: "put-security-api-key", apiKey: next };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { updated: true };
    });
  }

  async putStoredScript(name: string, script: StoredScriptDefinition): Promise<{ acknowledged: true }> {
    if (!name) throw badRequest("script ID must not be empty");
    if (!script || typeof script.lang !== "string" || script.lang.length === 0 || script.source === undefined) {
      throw badRequest("stored script requires lang and source");
    }
    if (script.lang === "painless") validatePainlessScript(script.source);
    else if (script.lang !== "mustache") throw badRequest(`script language [${script.lang}] is not available`);
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-stored-script", name, script: clone(script) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  getStoredScript(name: string): Record<string, unknown> {
    const script = this.#storedScripts.get(name);
    return script
      ? { _id: name, found: true, script: clone(script) }
      : { _id: name, found: false };
  }

  getStoredScriptDefinition(name: string): StoredScriptDefinition | undefined {
    const script = this.#storedScripts.get(name);
    return script ? clone(script) : undefined;
  }

  async deleteStoredScript(name: string): Promise<{ acknowledged: true }> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#storedScripts.has(name)) throw notFound("resource_not_found_exception", `script [${name}] not found`);
      const event: StoreEvent = { type: "delete-stored-script", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
    return { acknowledged: true };
  }

  renderSearchTemplate(request: unknown, pathId?: string): { template_output: Record<string, unknown> } {
    const object = request !== null && typeof request === "object" && !Array.isArray(request)
      ? request as Record<string, unknown>
      : {};
    const id = pathId ?? (typeof object.id === "string" ? object.id : undefined);
    let source: unknown;
    if (id !== undefined) {
      const script = this.#storedScripts.get(id);
      if (!script) throw notFound("resource_not_found_exception", `search template [${id}] not found`);
      if (script.lang !== "mustache") throw badRequest(`stored script [${id}] is not a mustache search template`);
      source = script.source;
    } else {
      source = object.source;
    }
    if (object.file !== undefined && source === undefined) throw badRequest("file-based search templates are not configured");
    const params = object.params !== null && typeof object.params === "object" && !Array.isArray(object.params)
      ? object.params as Record<string, unknown>
      : {};
    return { template_output: renderSearchTemplateSource(source, params) };
  }

  async putIngestPipeline(name: string, pipeline: IngestPipelineDefinition): Promise<void> {
    if (!name) throw badRequest("pipeline ID must not be empty");
    if (!pipeline || !Array.isArray(pipeline.processors)) throw badRequest("ingest pipeline requires a processors array");
    const managedProperties = ["created_date_millis", "created_date", "modified_date_millis", "modified_date"];
    const managedProperty = managedProperties.find((property) => Object.hasOwn(pipeline, property));
    if (managedProperty) {
      throw new ApiError(400, "parse_exception", "Provided a pipeline property which is managed by the system: " + managedProperty + ".");
    }
    const serializedSize = serializedIngestPipelineSize(name, pipeline);
    const maxPipelinesValue = Number(this.getEffectiveClusterSetting(INGEST_PIPELINE_MAX_PIPELINES_SETTING));
    const limits = {
      maxPipelines: Number.isSafeInteger(maxPipelinesValue) ? maxPipelinesValue : 10_000,
      maxPipelineSize: this.getIngestPipelineMaxPipelineSizeBytes(),
      maxTotalSize: parseIngestPipelineByteSize(this.getEffectiveClusterSetting(INGEST_PIPELINE_MAX_TOTAL_SIZE_SETTING))
        ?? DEFAULT_INGEST_PIPELINE_MAX_TOTAL_SIZE,
    };
    validateIngestPipelineLimits(name, serializedSize, this.#ingestPipelineSerializedSizes, limits);
    const configException = (reason: string): never => { throw new ApiError(400, "parse_exception", reason); };
    const javaTypeName = ingestJavaTypeName;
    const validateDotExpander = (config: Record<string, unknown>): void => {
      const field = config.field;
      if (typeof field !== "string") {
        if (field === undefined || field === null) configException("[field] required property is missing");
        configException(`[field] property isn't a string, but of type [${javaTypeName(field)}]`);
        return;
      }
      if (!field.includes(".") && field !== "*") {
        configException("[field] field does not contain a dot and is not a wildcard");
      }
      if (field.startsWith(".") || field.endsWith(".")) {
        configException("[field] Field can't start or end with a dot");
      }
      if (field.includes("..")) configException("[field] No space between dots");
      if (config.path !== undefined && config.path !== null && typeof config.path !== "string") {
        configException(`[path] property isn't a string, but of type [${javaTypeName(config.path)}]`);
      }
      if (config.override !== undefined && config.override !== null && typeof config.override !== "boolean") {
        configException(`[override] property isn't a boolean, but of type [${javaTypeName(config.override)}]`);
      }
      const unknown = Object.keys(config).filter((key) => ![
        "field", "path", "override", "tag", "description", "if", "ignore_failure", "on_failure",
      ].includes(key));
      if (unknown.length > 0) {
        configException(`processor [dot_expander] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
      }
    };
    const validateDrop = (config: Record<string, unknown>): void => {
      const unknown = Object.keys(config).filter((key) => !["tag", "description", "if", "ignore_failure", "on_failure"].includes(key));
      if (unknown.length > 0) {
        configException(`processor [drop] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
      }
    };
    const validateProcessors = (processors: Array<Record<string, unknown>>): void => {
      for (const processor of processors) {
        const [processorName, rawConfig] = Object.entries(processor)
          .find(([key]) => !["ignore_failure", "on_failure", "tag", "if", "description"].includes(key)) ?? [];
        const processorConfig = asAliasOptions(rawConfig);
        const condition = processor.if ?? processorConfig?.if;
        if (condition !== undefined && condition !== true && condition !== false
          && condition !== "true" && condition !== "false") this.#resolvePainlessScript(condition);
        if (processor.script !== undefined) this.#resolvePainlessScript(processor.script);
        const ignoreFailure = processor.ignore_failure ?? processorConfig?.ignore_failure;
        if (ignoreFailure !== undefined && ignoreFailure !== null && typeof ignoreFailure !== "boolean") {
          configException(`[ignore_failure] property isn't a boolean, but of type [${javaTypeName(ignoreFailure)}]`);
        }
        if (processorName === "dot_expander") {
          if (!processorConfig) {
            configException("processor [dot_expander] configuration must be an object");
            continue;
          }
          validateDotExpander(processorConfig);
        } else if (processorName === "drop") {
          if (!processorConfig) {
            configException("processor [drop] configuration must be an object");
            continue;
          }
          validateDrop(processorConfig);
        } else if (processorName === "recover_failure_document") {
          if (!processorConfig) {
            configException("processor [recover_failure_document] configuration must be an object");
            continue;
          }
          const unknown = Object.keys(processorConfig).filter((key) => ![
            "tag", "description", "if", "ignore_failure", "on_failure",
          ].includes(key));
          if (unknown.length > 0) {
            configException(`processor [recover_failure_document] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
          }
        } else if (processorName === "json") {
          if (!processorConfig) {
            configException("processor [json] configuration must be an object");
            continue;
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          if (processorConfig.target_field !== undefined && processorConfig.target_field !== null
            && typeof processorConfig.target_field !== "string") {
            configException(`[target_field] property isn't a string, but of type [${javaTypeName(processorConfig.target_field)}]`);
          }
          for (const property of ["add_to_root", "allow_duplicate_keys", "strict_json_parsing"] as const) {
            if (processorConfig[property] !== undefined && processorConfig[property] !== null
              && typeof processorConfig[property] !== "boolean") {
              configException(`[${property}] property isn't a boolean, but of type [${javaTypeName(processorConfig[property])}]`);
            }
          }
          const strategy = processorConfig.add_to_root_conflict_strategy;
          if (strategy !== undefined && strategy !== null && typeof strategy !== "string") {
            configException(`[add_to_root_conflict_strategy] property isn't a string, but of type [${javaTypeName(strategy)}]`);
          }
          if (typeof strategy === "string" && !["replace", "merge"].includes(strategy.toLowerCase())) {
            configException(`conflict strategy [${strategy}] not supported, cannot convert field.`);
          }
          if (processorConfig.add_to_root === true && processorConfig.target_field !== undefined && processorConfig.target_field !== null) {
            configException("Cannot set a target field while also setting `add_to_root` to true");
          }
          if (processorConfig.add_to_root !== true && strategy !== undefined && strategy !== null) {
            configException("Cannot set `add_to_root_conflict_strategy` if `add_to_root` is false");
          }
          const allowed = new Set([
            "field", "target_field", "add_to_root", "add_to_root_conflict_strategy", "allow_duplicate_keys",
            "strict_json_parsing", "tag", "description", "if", "ignore_failure", "on_failure",
          ]);
          const unknown = Object.keys(processorConfig).filter((property) => !allowed.has(property));
          if (unknown.length > 0) {
            configException(`processor [json] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
          }
        } else if (processorName === "date") {
          if (!processorConfig) {
            configException("processor [date] configuration must be an object");
            continue;
          }
          for (const property of ["field", "target_field", "timezone", "locale", "output_format"] as const) {
            const value = processorConfig[property];
            if (value !== undefined && value !== null && typeof value !== "string") {
              configException(`[${property}] property isn't a string, but of type [${javaTypeName(value)}]`);
            }
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          if (!Array.isArray(processorConfig.formats)) {
            if (processorConfig.formats === undefined || processorConfig.formats === null) {
              configException("[formats] required property is missing");
            }
            configException(`[formats] property isn't a list, but of type [${javaTypeName(processorConfig.formats)}]`);
          }
          if (!(processorConfig.formats as unknown[]).every((format) => typeof format === "string")) {
            configException("[formats] property must be a list of strings");
          }
          const outputFormat = typeof processorConfig.output_format === "string"
            ? processorConfig.output_format
            : "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
          try {
            validateIngestDateOutputFormat(outputFormat);
          } catch {
            configException(`invalid output format [${outputFormat}]`);
          }
          const allowed = new Set([
            "field", "target_field", "formats", "timezone", "locale", "output_format", "tag", "description", "if",
            "ignore_failure", "on_failure",
          ]);
          const unknown = Object.keys(processorConfig).filter((property) => !allowed.has(property));
          if (unknown.length > 0) {
            configException(`processor [date] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
          }
        } else if (["trim", "lowercase", "uppercase", "urldecode", "bytes", "html_strip"].includes(processorName ?? "")) {
          if (!processorConfig) {
            configException(`processor [${processorName}] configuration must be an object`);
            continue;
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          if (processorConfig.target_field !== undefined && processorConfig.target_field !== null
            && typeof processorConfig.target_field !== "string") {
            configException(`[target_field] property isn't a string, but of type [${javaTypeName(processorConfig.target_field)}]`);
          }
          if (processorConfig.ignore_missing !== undefined && processorConfig.ignore_missing !== null
            && typeof processorConfig.ignore_missing !== "boolean") {
            configException(`[ignore_missing] property isn't a boolean, but of type [${javaTypeName(processorConfig.ignore_missing)}]`);
          }
        } else if (processorName === "sort") {
          if (!processorConfig) {
            configException("processor [sort] configuration must be an object");
            continue;
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          if (processorConfig.target_field !== undefined && processorConfig.target_field !== null
            && typeof processorConfig.target_field !== "string") {
            configException(`[target_field] property isn't a string, but of type [${javaTypeName(processorConfig.target_field)}]`);
          }
          const order = processorConfig.order ?? "asc";
          if (typeof order !== "string") {
            configException(`[order] property isn't a string, but of type [${javaTypeName(order)}]`);
          }
          if (order !== "asc" && order !== "desc") {
            configException(`[order] Sort direction [${order}] not recognized. Valid values are: [asc, desc]`);
          }
        } else if (processorName === "kv") {
          if (!processorConfig) {
            configException("processor [kv] configuration must be an object");
            continue;
          }
          for (const property of ["field", "field_split", "value_split"] as const) {
            if (typeof processorConfig[property] !== "string") {
              if (processorConfig[property] === undefined || processorConfig[property] === null) {
                configException(`[${property}] required property is missing`);
              }
              configException(`[${property}] property isn't a string, but of type [${javaTypeName(processorConfig[property])}]`);
            }
          }
          for (const property of ["target_field", "trim_key", "trim_value", "prefix"] as const) {
            if (processorConfig[property] !== undefined && processorConfig[property] !== null
              && typeof processorConfig[property] !== "string") {
              configException(`[${property}] property isn't a string, but of type [${javaTypeName(processorConfig[property])}]`);
            }
          }
          for (const property of ["ignore_missing", "strip_brackets"] as const) {
            if (processorConfig[property] !== undefined && processorConfig[property] !== null
              && typeof processorConfig[property] !== "boolean") {
              configException(`[${property}] property isn't a boolean, but of type [${javaTypeName(processorConfig[property])}]`);
            }
          }
          for (const property of ["include_keys", "exclude_keys"] as const) {
            const values = processorConfig[property];
            if (values !== undefined && values !== null
              && (!Array.isArray(values) || !values.every((entry) => typeof entry === "string"))) {
              configException(`[${property}] property must be a list of strings`);
            }
          }
          try {
            new RegExp(String(processorConfig.field_split), "u");
            new RegExp(String(processorConfig.value_split), "u");
            if (typeof processorConfig.trim_key === "string") new RegExp(`(^([${processorConfig.trim_key}]+))|([${processorConfig.trim_key}]+$)`, "u");
            if (typeof processorConfig.trim_value === "string") new RegExp(`(^([${processorConfig.trim_value}]+))|([${processorConfig.trim_value}]+$)`, "u");
          } catch (error) {
            configException(error instanceof Error ? error.message : String(error));
          }
        } else if (processorName === "uri_parts") {
          if (!processorConfig) {
            configException("processor [uri_parts] configuration must be an object");
            continue;
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          if (processorConfig.target_field !== undefined && processorConfig.target_field !== null
            && typeof processorConfig.target_field !== "string") {
            configException(`[target_field] property isn't a string, but of type [${javaTypeName(processorConfig.target_field)}]`);
          }
          for (const property of ["remove_if_successful", "keep_original", "ignore_missing"] as const) {
            if (processorConfig[property] !== undefined && processorConfig[property] !== null
              && typeof processorConfig[property] !== "boolean") {
              configException(`[${property}] property isn't a boolean, but of type [${javaTypeName(processorConfig[property])}]`);
            }
          }
        } else if (processorName === "community_id") {
          if (!processorConfig) {
            configException("processor [community_id] configuration must be an object");
            continue;
          }
          for (const property of [
            "source_ip", "source_port", "destination_ip", "destination_port", "iana_number", "transport",
            "icmp_type", "icmp_code", "target_field",
          ] as const) {
            const value = processorConfig[property];
            if (value !== undefined && value !== null && typeof value !== "string") {
              configException(`[${property}] property isn't a string, but of type [${javaTypeName(value)}]`);
            }
          }
          if (processorConfig.seed !== undefined && processorConfig.seed !== null) {
            const seedText = typeof processorConfig.seed === "string" || typeof processorConfig.seed === "number"
              ? String(processorConfig.seed)
              : "";
            if (!/^[+-]?\d+$/u.test(seedText) || !Number.isInteger(Number(seedText))) {
              configException(`[seed] property cannot be converted to an int [${seedText || String(processorConfig.seed)}]`);
            }
            const seed = Number(seedText);
            if (!Number.isSafeInteger(seed) || seed < -0x8000_0000 || seed > 0x7fff_ffff) {
              configException(`[seed] property cannot be converted to an int [${seedText}]`);
            }
            if (seed < 0 || seed > 65535) {
              configException("[seed] must be a value between 0 and 65535");
            }
          }
          if (processorConfig.ignore_missing !== undefined && processorConfig.ignore_missing !== null
            && typeof processorConfig.ignore_missing !== "boolean") {
            configException(`[ignore_missing] property isn't a boolean, but of type [${javaTypeName(processorConfig.ignore_missing)}]`);
          }
          const allowed = new Set([
            "source_ip", "source_port", "destination_ip", "destination_port", "iana_number", "transport",
            "icmp_type", "icmp_code", "target_field", "seed", "ignore_missing", "tag", "description", "if",
            "ignore_failure", "on_failure",
          ]);
          const unknown = Object.keys(processorConfig).filter((property) => !allowed.has(property));
          if (unknown.length > 0) {
            configException(`processor [community_id] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
          }
        } else if (processorName === "set_security_user") {
          if (!processorConfig) {
            configException("processor [set_security_user] configuration must be an object");
            continue;
          }
          if (typeof processorConfig.field !== "string") {
            if (processorConfig.field === undefined || processorConfig.field === null) {
              configException("[field] required property is missing");
            }
            configException(`[field] property isn't a string, but of type [${javaTypeName(processorConfig.field)}]`);
          }
          const properties = processorConfig.properties;
          if (properties !== undefined && properties !== null
            && (!Array.isArray(properties) || !properties.every((property) => typeof property === "string"))) {
            configException("[properties] property must be a list of strings");
          }
          if (Array.isArray(properties)) {
            const supportedProperties = new Set([
              "USERNAME", "FULL_NAME", "EMAIL", "ROLES", "METADATA", "API_KEY", "REALM", "AUTHENTICATION_TYPE",
            ]);
            for (const property of properties as string[]) {
              if (!supportedProperties.has(property.toUpperCase())) {
                configException(`[properties] Property value [${property}] is in valid`);
              }
            }
          }
          const allowed = new Set(["field", "properties", "tag", "description", "if", "ignore_failure", "on_failure"]);
          const unknown = Object.keys(processorConfig).filter((property) => !allowed.has(property));
          if (unknown.length > 0) {
            configException(`processor [set_security_user] doesn't support one or more provided configuration parameters [${unknown.join(", ")}]`);
          }
        }
        if (processorName === "foreach" && processorConfig) {
          const nested = asAliasOptions(processorConfig.processor);
          if (nested) validateProcessors([nested]);
        }
        const onFailure = processor.on_failure ?? processorConfig?.on_failure;
        if (onFailure !== undefined && onFailure !== null && !Array.isArray(onFailure)) {
          configException("[on_failure] property isn't a list");
        }
        if (Array.isArray(onFailure)) {
          validateProcessors(onFailure.map((entry) => asAliasOptions(entry) ?? {}));
        }
      }
    };
    validateProcessors(pipeline.processors);
    if (pipeline.on_failure) validateProcessors(pipeline.on_failure);
    await this.#mutex.runExclusive(async () => {
      const existingPipeline = this.#ingestPipelines.get(name);
      if (existingPipeline && ingestPipelineConfigsMatch(pipeline, existingPipeline)) return;
      const now = Date.now();
      const createdDateMillis = existingPipeline?.created_date_millis;
      const storedPipeline = {
        ...clone(pipeline),
        ...(existingPipeline
          ? createdDateMillis === undefined ? {} : { created_date_millis: createdDateMillis }
          : { created_date_millis: now }),
        modified_date_millis: now,
      } as IngestPipelineDefinition;
      attachJsonNumberTokens(storedPipeline, jsonNumberTokensFor(pipeline));
      const storedSize = serializedIngestPipelineSize(name, storedPipeline);
      validateIngestPipelineLimits(name, storedSize, this.#ingestPipelineSerializedSizes, limits);
      const event: StoreEvent = { type: "put-ingest-pipeline", name, pipeline: storedPipeline, serializedSize: storedSize };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putLogstashPipeline(name: string, value: unknown): Promise<void> {
    if (!/^[A-Za-z_][A-Za-z0-9_-]*$/u.test(name)) {
      throw badRequest("Logstash pipeline IDs must start with a letter or underscore and contain only letters, numbers, underscores, or hyphens");
    }
    if (!value || typeof value !== "object" || Array.isArray(value)) throw badRequest("Logstash pipeline definition must be an object");
    const pipeline = value as Record<string, unknown>;
    if (typeof pipeline.description !== "string") throw badRequest("Logstash pipeline requires a string [description]");
    if (typeof pipeline.pipeline !== "string") throw badRequest("Logstash pipeline requires a string [pipeline]");
    if (typeof pipeline.username !== "string") throw badRequest("Logstash pipeline requires a string [username]");
    const lastModified = pipeline.last_modified;
    if (typeof lastModified === "number") {
      if (!Number.isFinite(lastModified)) throw badRequest("Logstash pipeline [last_modified] must be a valid date or millisecond timestamp");
    } else if (typeof lastModified !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}(?:Z|[+-]\d{2}:?\d{2})$/u.test(lastModified)
      || !Number.isFinite(Date.parse(lastModified))) {
      throw badRequest("Logstash pipeline [last_modified] must use strict date-time format");
    }
    const metadata = pipeline.pipeline_metadata;
    if (!metadata || typeof metadata !== "object" || Array.isArray(metadata)) throw badRequest("Logstash pipeline requires an object [pipeline_metadata]");
    const pipelineMetadata = metadata as Record<string, unknown>;
    if (typeof pipelineMetadata.type !== "string" || !(typeof pipelineMetadata.version === "string" || typeof pipelineMetadata.version === "number")) {
      throw badRequest("Logstash pipeline [pipeline_metadata] requires string [type] and [version]");
    }
    const settings = pipeline.pipeline_settings;
    if (!settings || typeof settings !== "object" || Array.isArray(settings)) throw badRequest("Logstash pipeline requires an object [pipeline_settings]");
    const pipelineSettings = settings as Record<string, unknown>;
    const requiredSettings: Record<string, "number" | "string"> = {
      "pipeline.workers": "number",
      "pipeline.batch.size": "number",
      "pipeline.batch.delay": "number",
      "queue.type": "string",
      "queue.max_bytes": "string",
      "queue.checkpoint.writes": "number",
    };
    for (const [setting, type] of Object.entries(requiredSettings)) {
      const settingValue = pipelineSettings[setting];
      if (typeof settingValue !== type || type === "number" && !Number.isFinite(settingValue)) {
        throw badRequest(`Logstash pipeline [pipeline_settings] requires [${setting}] as a ${type}`);
      }
    }
    if (Object.values(pipelineSettings).some((setting) => setting !== null && typeof setting === "object")) {
      throw badRequest("Logstash pipeline settings must use flat dot-notation keys");
    }
    const definition: LogstashPipelineDefinition = {
      description: pipeline.description,
      last_modified: lastModified,
      pipeline: pipeline.pipeline,
      pipeline_metadata: { ...pipelineMetadata, type: pipelineMetadata.type as string, version: String(pipelineMetadata.version) },
      pipeline_settings: { ...pipelineSettings },
      username: pipeline.username,
    };
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-logstash-pipeline", name, pipeline: clone(definition) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getLogstashPipelines(name?: string): Record<string, LogstashPipelineDefinition> {
    if (name !== undefined) {
      if (!/^[A-Za-z_][A-Za-z0-9_-]*$/u.test(name)) throw badRequest("invalid Logstash pipeline ID");
      const pipeline = this.#logstashPipelines.get(name);
      if (!pipeline) throw notFound("resource_not_found_exception", `pipeline [${name}] not found`);
      return { [name]: clone(pipeline) };
    }
    return Object.fromEntries([...this.#logstashPipelines].map(([id, pipeline]) => [id, clone(pipeline)]));
  }

  async deleteLogstashPipeline(name: string): Promise<void> {
    if (!/^[A-Za-z_][A-Za-z0-9_-]*$/u.test(name)) throw badRequest("invalid Logstash pipeline ID");
    await this.#mutex.runExclusive(async () => {
      if (!this.#logstashPipelines.has(name)) throw notFound("resource_not_found_exception", `pipeline [${name}] not found`);
      const event: StoreEvent = { type: "delete-logstash-pipeline", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getLicenseInformation(): Record<string, unknown> {
    const license = licenseInformation(this.#licenseState.license);
    if (!license) throw notFound("license_exception", "license is not available");
    return { license };
  }

  getXPackLicenseInformation(): Record<string, unknown> {
    return xpackLicenseInformation(this.#licenseState.license);
  }

  isAutoscalingLicenseActive(): boolean {
    const license = this.#licenseState.license;
    return license !== null && ["enterprise", "trial"].includes(license.type) && licenseStatus(license) === "active";
  }

  getBasicLicenseStatus(): { eligible_to_start_basic: boolean } {
    return { eligible_to_start_basic: this.#licenseState.license?.type !== "basic" };
  }

  getTrialLicenseStatus(): { eligible_to_start_trial: boolean } {
    return { eligible_to_start_trial: !this.#licenseState.trialStarted };
  }

  async startBasicLicense(acknowledge: boolean): Promise<Record<string, unknown>> {
    return this.#mutex.runExclusive(async () => {
      const currentType = this.#licenseState.license?.type ?? "missing";
      if (currentType === "basic") {
        return { acknowledged: false, basic_was_started: false, type: currentType, error_message: "A basic license is already active." };
      }
      if (!acknowledge) {
        return {
          acknowledged: false,
          basic_was_started: false,
          type: currentType,
          acknowledge: {
            message: "Starting a basic license requires acknowledgement.",
            license: ["The current license may provide features that are unavailable with a basic license."],
          },
        };
      }
      const state: LicenseState = { ...this.#licenseState, license: basicLicense() };
      const event: StoreEvent = { type: "set-license-state", state };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true, basic_was_started: true };
    });
  }

  async startTrialLicense(acknowledge: boolean, type = "trial"): Promise<Record<string, unknown>> {
    if (!new Set(["trial", "standard", "gold", "platinum", "enterprise"]).has(type)) {
      throw badRequest("license trial [type] must be [trial], [standard], [gold], [platinum], or [enterprise]");
    }
    return this.#mutex.runExclusive(async () => {
      const currentType = this.#licenseState.license?.type ?? "missing";
      if (this.#licenseState.trialStarted) {
        return { acknowledged: false, trial_was_started: false, type: currentType, error_message: "A trial can only be activated once per major product version." };
      }
      if (!acknowledge) {
        return { acknowledged: false, trial_was_started: false, type: currentType, error_message: "Starting a trial requires [acknowledge=true]." };
      }
      const state: LicenseState = { license: trialLicense(Date.now(), type), trialStarted: true };
      const event: StoreEvent = { type: "set-license-state", state };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true, trial_was_started: true, type };
    });
  }

  async updateLicense(value: unknown, acknowledge: boolean): Promise<Record<string, unknown>> {
    if (!value || typeof value !== "object" || Array.isArray(value)) throw badRequest("license update body must be an object");
    const body = value as Record<string, unknown>;
    const licenseInputs = Array.isArray(body.licenses) ? body.licenses : body.license === undefined ? [] : [body.license];
    if (licenseInputs.length === 0) throw badRequest("license update body requires a [license] or [licenses] value");
    const licenses: LicenseDefinition[] = licenseInputs.map(normalizeAndVerifyLicense);
    return this.#mutex.runExclusive(async () => {
      const now = Date.now();
      const selected = [...licenses].sort((left, right) => {
        const leftActive = left.expiry_date_in_millis < 0 || left.expiry_date_in_millis >= now ? 1 : 0;
        const rightActive = right.expiry_date_in_millis < 0 || right.expiry_date_in_millis >= now ? 1 : 0;
        return rightActive - leftActive || right.issue_date_in_millis - left.issue_date_in_millis;
      })[0]!;
      const selectedStatus = licenseStatus(selected, now);
      if (selectedStatus === "invalid" || selectedStatus === "expired") {
        return { acknowledged: false, license_status: selectedStatus };
      }
      const currentType = this.#licenseState.license?.type;
      if (licenseRank(currentType) > licenseRank(selected.type) && !acknowledge) {
        return {
          acknowledged: false,
          license_status: licenseStatus(selected),
          acknowledge: {
            message: "This license update requires acknowledgement.",
            license: ["The new license provides fewer features than the current license."],
          },
        };
      }
      const state: LicenseState = {
        license: selected,
        trialStarted: this.#licenseState.trialStarted || selected.type === "trial",
      };
      const event: StoreEvent = { type: "set-license-state", state };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true, license_status: "valid" };
    });
  }

  async deleteLicense(): Promise<{ acknowledged: true }> {
    return this.#mutex.runExclusive(async () => {
      const state: LicenseState = { license: null, trialStarted: this.#licenseState.trialStarted };
      const event: StoreEvent = { type: "set-license-state", state };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { acknowledged: true };
    });
  }

  async putGeoIpDatabaseConfiguration(id: string, value: unknown): Promise<void> {
    if (!id || Buffer.byteLength(id, "utf8") > 127 || !/^[\p{L}\p{N}][\p{L}\p{N}_-]{0,126}$/u.test(id)) {
      throw badRequest(`invalid database configuration id [${id}]: id must contain 1-127 alphanumeric characters, dashes, or underscores and start with a letter or number`);
    }
    if (!value || typeof value !== "object" || Array.isArray(value)) {
      throw badRequest("database configuration must be an object");
    }
    const body = value as Record<string, unknown>;
    const unknownFields = Object.keys(body).filter((field) => !["name", "maxmind", "ipinfo", "web", "local"].includes(field));
    if (unknownFields.length > 0) throw badRequest(`unknown database configuration field [${unknownFields[0]}]`);
    const name = body.name;
    if (typeof name !== "string" || name.trim().length === 0) {
      throw badRequest(`invalid name [${String(name)}]: cannot be empty`);
    }
    const providerFields = ["maxmind", "ipinfo", "web", "local"].filter((field) => Object.hasOwn(body, field));
    if (providerFields.length !== 1) {
      throw badRequest(`Exactly one provider object must be specified, but [${providerFields.length}] were found`);
    }
    const providerName = providerFields[0]!;
    if (providerName === "web" || providerName === "local") throw badRequest(`Database ${id} is read only`);

    let provider: GeoIpDatabaseProvider;
    if (providerName === "maxmind") {
      if (!body.maxmind || typeof body.maxmind !== "object" || Array.isArray(body.maxmind)) {
        throw badRequest("[maxmind] must be an object containing [account_id]");
      }
      const maxmind = body.maxmind as Record<string, unknown>;
      if (typeof maxmind.account_id !== "string") throw badRequest("[maxmind.account_id] must be a string");
      const unknownProviderFields = Object.keys(maxmind).filter((field) => field !== "account_id");
      if (unknownProviderFields.length > 0) throw badRequest(`unknown [maxmind] field [${unknownProviderFields[0]}]`);
      provider = { maxmind: { account_id: maxmind.account_id } };
      const supportedNames = new Set([
        "GeoIP2-Anonymous-IP", "GeoIP2-City", "GeoIP2-Connection-Type", "GeoIP2-Country",
        "GeoIP2-Domain", "GeoIP2-Enterprise", "GeoIP2-ISP",
      ]);
      if (!supportedNames.has(name)) {
        throw badRequest(`invalid name [${name}]: must be a supported MaxMind database name`);
      }
    } else {
      if (!body.ipinfo || typeof body.ipinfo !== "object" || Array.isArray(body.ipinfo)) {
        throw badRequest("[ipinfo] must be an object");
      }
      const ipinfo = body.ipinfo as Record<string, unknown>;
      const unknownProviderFields = Object.keys(ipinfo);
      if (unknownProviderFields.length > 0) throw badRequest(`unknown [ipinfo] field [${unknownProviderFields[0]}]`);
      provider = { ipinfo: {} };
      const supportedNames = new Set(["asn", "country", "standard_asn", "standard_location", "standard_privacy"]);
      if (!supportedNames.has(name)) {
        throw badRequest(`invalid name [${name}]: must be a supported IPinfo database name`);
      }
    }

    await this.#mutex.runExclusive(async () => {
      for (const existing of this.#geoIpDatabaseConfigurations.values()) {
        if (existing.id !== id && existing.name === name && Object.keys(existing.provider)[0] === providerName) {
          throw conflict("resource_already_exists_exception", `database [${name}] is already configured for provider [${providerName}]`);
        }
      }
      const previous = this.#geoIpDatabaseConfigurations.get(id);
      if (previous && previous.name === name && JSON.stringify(previous.provider) === JSON.stringify(provider)) return;
      const configuration: GeoIpDatabaseConfigurationRecord = {
        id,
        name,
        provider,
        version: (previous?.version ?? 0) + 1,
        modifiedDateMillis: Date.now(),
      };
      const event: StoreEvent = { type: "put-geoip-database-configuration", configuration };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getUserAgentParser(name: string): EsqlUserAgentParser | undefined {
    return this.#userAgentParsers.get(name);
  }

  getGeoIpLocationOutputFields(databaseFile: string, properties?: string[]) {
    const databaseType = this.#geoIpDatabases.databaseType(databaseFile) ?? databaseFile;
    return geoIpOutputFields(databaseType, properties);
  }

  getGeoIpLocationData(databaseFile: string, ip: string, properties?: string[]): Record<string, unknown> | null | undefined {
    const lookup = this.#geoIpDatabases.lookup(databaseFile, ip);
    if (!lookup) {
      this.#geoIpDownloader.requestDatabase(databaseFile);
      return undefined;
    }
    if (!lookup.record) return null;
    return geoIpData("ip_location", lookup.databaseType, lookup.record, ip, properties?.map((property) => property.toLowerCase()));
  }

  getGeoIpDatabaseConfigurations(ids?: string): GeoIpDatabaseConfigurationRecord[] {
    const requested = ids?.split(",").map((id) => id.trim()).filter(Boolean);
    if (requested && requested.length > 1 && requested.some((id) => id.includes("*") || id.includes("?"))) {
      throw badRequest("wildcard only supports a single value, please use comma-separated values or a single wildcard value");
    }
    const localConfigurations: GeoIpDatabaseConfigurationRecord[] = this.#geoIpDatabases.databaseDetails().map((database) => ({
      id: `_local_${Buffer.from(database.fileName, "utf8").toString("base64")}`,
      name: database.fileName.replace(/\.mmdb$/u, ""),
      provider: { local: { type: database.databaseType } },
      version: -1,
      modifiedDateMillis: database.buildDateMillis,
    }));
    return [...this.#geoIpDatabaseConfigurations.values(), ...localConfigurations]
      .filter((configuration) => !requested?.length || requested.some((pattern) => wildcardMatch(pattern, configuration.id)))
      .sort((left, right) => left.id.localeCompare(right.id))
      .map((configuration) => clone(configuration));
  }

  getGeoIpDatabaseNodeStats(): {
    databases?: Array<{ name: string }>;
    files_in_temp?: string[];
    config_databases?: string[];
    cache_stats: ReturnType<GeoIpDatabaseService["cacheStats"]>;
  } | undefined {
    const configDatabases = this.#geoIpDatabases.databaseFiles();
    const downloadedDatabases = this.#geoIpDatabases.downloadedDatabaseFiles();
    const filesInTemp = this.#geoIpDownloader.filesInTemp();
    if (configDatabases.length === 0 && downloadedDatabases.length === 0 && filesInTemp.length === 0) return undefined;
    return {
      ...(downloadedDatabases.length > 0 ? { databases: downloadedDatabases.map((name) => ({ name })) } : {}),
      ...(filesInTemp.length > 0 ? { files_in_temp: filesInTemp } : {}),
      ...(configDatabases.length > 0 ? { config_databases: configDatabases } : {}),
      cache_stats: this.#geoIpDatabases.cacheStats(),
    };
  }

  getGeoIpDownloaderStats(): GeoIpDownloaderStats {
    return this.#geoIpDownloader.stats();
  }

  reloadGeoIpSecureSettings(settings: ReadonlyMap<string, Buffer>): void {
    this.#geoIpDownloader.setSecureSettings(settings);
  }

  async deleteGeoIpDatabaseConfigurations(ids: string): Promise<void> {
    const requested = [...new Set(ids.split(",").map((id) => id.trim()).filter(Boolean))];
    if (requested.length === 0 || requested.some((id) => id.includes("*") || id.includes("?"))) {
      throw badRequest("database configuration IDs must be explicit");
    }
    await this.#mutex.runExclusive(async () => {
      const missingId = requested.find((id) => !this.#geoIpDatabaseConfigurations.has(id));
      if (missingId !== undefined) throw notFound("resource_not_found_exception", `Database configuration not found: ${missingId}`);
      for (const id of requested) {
        const event: StoreEvent = { type: "delete-geoip-database-configuration", id };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
      }
    });
  }

  getIngestPipelines(patterns?: string): Record<string, IngestPipelineDefinition> {
    const requested = patterns?.split(",").map((part) => part.trim()).filter(Boolean);
    const entries = [...this.#ingestPipelines.entries()].filter(([name]) =>
      !requested?.length || requested.includes("*") || requested.includes("_all") || requested.some((pattern) => wildcardMatch(pattern, name))
    );
    if (requested?.length && entries.length === 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
      throw notFound("resource_not_found_exception", `pipeline [${requested.join(",")}] not found`);
    }
    return Object.fromEntries(entries.map(([name, pipeline]) => [name, clone(pipeline)]));
  }

  getIngestStatistics(): { pipelines: Record<string, Record<string, unknown>>; total: Record<string, number | string> } {
    const pipelines: Record<string, Record<string, unknown>> = {};
    const total = emptyRuntimeOperationStats();
    for (const [name, definition] of this.#ingestPipelines) {
      const runtime = this.#ingestPipelineStats.get(name) ?? {
        ...emptyRuntimeOperationStats(),
        processors: new Map<string, RuntimeOperationStats & { type: string }>(),
      };
      const processorStats = (definitions: Array<Record<string, unknown>>, prefix = ""): Array<Record<string, unknown>> =>
        definitions.flatMap((processor, position) => {
          const path = `${prefix}${position}`;
          const type = Object.keys(processor).find((key) => !["ignore_failure", "on_failure", "tag", "if", "description"].includes(key)) ?? "unknown";
          const current = runtime.processors.get(path) ?? { ...emptyRuntimeOperationStats(), type };
          const result: Array<Record<string, unknown>> = [{ type, stats: runtimeStatsResponse(current) }];
          const config = asAliasOptions(processor[type]);
          const onFailure = processor.on_failure ?? config?.on_failure;
          if (Array.isArray(onFailure)) {
            result.push(...processorStats(onFailure as Array<Record<string, unknown>>, `${path}.on_failure.`));
          }
          return result;
        });
      total.count += runtime.count;
      total.current += runtime.current;
      total.failed += runtime.failed;
      total.timeInMillis += runtime.timeInMillis;
      pipelines[name] = { ...runtimeStatsResponse(runtime), processors: processorStats(definition.processors) };
    }
    return { pipelines, total: runtimeStatsResponse(total) };
  }

  async deleteIngestPipeline(name: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#ingestPipelines.has(name)) throw notFound("resource_not_found_exception", `pipeline [${name}] not found`);
      const event: StoreEvent = { type: "delete-ingest-pipeline", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  simulateIngestPipeline(
    name: string | undefined,
    definition: IngestPipelineDefinition | undefined,
    docs: Array<Record<string, unknown>>,
  ): Array<Record<string, unknown>> {
    const pipeline = definition ?? (name ? this.#ingestPipelines.get(name) : undefined);
    if (!pipeline) throw notFound("pipeline_missing_exception", `pipeline [${name ?? ""}] does not exist`);
    return docs.map((item) => {
      const source = item._source !== undefined
        ? item._source
        : Object.fromEntries(Object.entries(item).filter(([key]) => !key.startsWith("_")));
      if (source === null || typeof source !== "object" || Array.isArray(source)) {
        return { doc: { _index: item._index ?? "_index", ...(item._id === undefined ? {} : { _id: item._id }), error: { type: "mapper_parsing_exception", reason: "document source must be an object" } } };
      }
      try {
        const requestedIndex = typeof item._index === "string" ? item._index : undefined;
        const result = this.#runIngestPipelineWithIndex(pipeline, source as DocumentSource, name, requestedIndex, {
          ...(typeof item._id === "string" || typeof item._id === "number" ? { id: String(item._id) } : {}),
          ...(typeof item._routing === "string" ? { routing: item._routing } : {}),
        });
        if (result.dropped) return { doc: null };
        const id = result.id ?? (typeof item._id === "string" || typeof item._id === "number" ? String(item._id) : undefined);
        return { doc: { _index: result.index ?? requestedIndex ?? "_index", ...(id === undefined ? {} : { _id: id }), _version: "-3", _source: result.source } };
      } catch (error) {
        return {
          doc: {
            _index: item._index ?? "_index",
            ...(item._id === undefined ? {} : { _id: item._id }),
            error: { type: error instanceof ApiError ? error.type : "ingest_processor_exception", reason: error instanceof Error ? error.message : String(error) },
          },
        };
      }
    });
  }

  simulateIngest(
    docs: Array<Record<string, unknown>>,
    options: {
      index?: string;
      pipeline?: string;
      pipelineSubstitutions?: Record<string, IngestPipelineDefinition>;
      indexTemplateSubstitutions?: Record<string, IndexTemplateDefinition>;
      componentTemplateSubstitutions?: Record<string, ComponentTemplateDefinition>;
      mappingAddition?: Record<string, unknown>;
      mergeType?: "index" | "template";
    } = {},
  ): Array<Record<string, unknown>> {
    const templateSubstitutions = {
      ...(options.indexTemplateSubstitutions ? { indexTemplates: options.indexTemplateSubstitutions } : {}),
      ...(options.componentTemplateSubstitutions ? { componentTemplates: options.componentTemplateSubstitutions } : {}),
    };
    const hasTemplateSubstitutions = Object.keys(options.indexTemplateSubstitutions ?? {}).length > 0
      || Object.keys(options.componentTemplateSubstitutions ?? {}).length > 0;
    const resolveSimulationTarget = (indexName: string) => {
      const logicalName = this.#writeDataStreamName(indexName) ?? indexName;
      const requestedConcreteName = this.#writeIndexName(logicalName) ?? logicalName;
      const concreteName = resolveIngestDateMathIndexName(requestedConcreteName);
      const state = this.#indices.get(concreteName);
      const templateDefinition = hasTemplateSubstitutions || !state
        ? this.#templateDefinition(concreteName, {}, undefined, templateSubstitutions)
        : undefined;
      const settings = state && !hasTemplateSubstitutions
        ? state.metadata.settings
        : templateDefinition?.settings ?? state?.metadata.settings ?? {};
      const baseMappings = state && !hasTemplateSubstitutions
        ? clone(state.metadata.mappings)
        : clone(templateDefinition?.mappings ?? state?.metadata.mappings ?? { dynamic: true, properties: {} });
      return {
        logicalName,
        concreteName,
        settings,
        mappings: options.mappingAddition ? mergeRecords(baseMappings, options.mappingAddition) : baseMappings,
      };
    };
    return docs.map((item) => {
      const sourceValue = item._source;
      const source = sourceValue !== null && typeof sourceValue === "object" && !Array.isArray(sourceValue)
        ? clone(sourceValue as DocumentSource)
        : {};
      let id = typeof item._id === "string" || typeof item._id === "number" ? String(item._id) : randomUUID();
      let routing = typeof item._routing === "string" ? item._routing : undefined;
      const requestedIndex = typeof item._index === "string" ? item._index : options.index;
      let responseIndex = requestedIndex ?? "_index";
      let pipelineIndex = requestedIndex ?? "_index";
      const executedPipelines: string[] = [];
      let effectiveMappings: Record<string, unknown> | undefined;
      const fail = (error: unknown): Record<string, unknown> => ({
        doc: {
          _id: id,
          _index: responseIndex,
          _version: -3,
          _source: source,
          executed_pipelines: executedPipelines,
          error: {
            type: error instanceof ApiError ? error.type : "ingest_processor_exception",
            reason: error instanceof Error ? error.message : String(error),
          },
          ...(effectiveMappings ? { effective_mapping: { _doc: effectiveMappings } } : {}),
        },
      });

      if (sourceValue === null || typeof sourceValue !== "object" || Array.isArray(sourceValue)) {
        return fail(badRequest("document source must be an object"));
      }
      if (!requestedIndex) return fail(badRequest("an index must be provided for each document or in the request path"));

      try {
        pipelineIndex = this.#writeDataStreamName(requestedIndex) ?? requestedIndex;
        let simulationTarget = resolveSimulationTarget(pipelineIndex);
        responseIndex = simulationTarget.concreteName;
        effectiveMappings = simulationTarget.mappings;
        const pipelineName = (value: unknown): string | undefined => typeof value === "string" && value !== "_none" ? value : undefined;
        const scheduledPipelines: Array<{ name: string; final: boolean }> = [];
        const initialPipeline = options.pipeline === "_none" ? undefined : pipelineName(options.pipeline ?? getSetting(simulationTarget.settings, "index.default_pipeline"));
        const initialFinalPipeline = pipelineName(getSetting(simulationTarget.settings, "index.final_pipeline"));
        if (initialPipeline) scheduledPipelines.push({ name: initialPipeline, final: false });
        if (initialFinalPipeline) scheduledPipelines.push({ name: initialFinalPipeline, final: true });
        const reroutedIndices = new Set<string>();
        for (let position = 0; position < scheduledPipelines.length; position += 1) {
          const step = scheduledPipelines[position]!;
          const pipeline = options.pipelineSubstitutions?.[step.name] ?? this.#ingestPipelines.get(step.name);
          if (!pipeline) throw notFound("pipeline_missing_exception", `pipeline [${step.name}] does not exist`);
          executedPipelines.push(step.name);
          const result = this.#runIngestPipelineWithIndex(pipeline, source, step.name, pipelineIndex, {
            id,
            ...(routing === undefined ? {} : { routing }),
          });
          if (result.dropped) return { doc: null };
          id = result.id ?? id;
          routing = result.routing;
          for (const key of Object.keys(source)) delete source[key];
          Object.assign(source, result.source);
          if (result.index === undefined || result.index === pipelineIndex) continue;
          if (step.final) throw badRequest(`final pipeline [${step.name}] cannot change the target index from [${pipelineIndex}] to [${result.index}]`);
          const nextPipelineIndex = result.index;
          if (reroutedIndices.has(nextPipelineIndex)) throw badRequest(`index cycle detected while processing pipeline [${step.name}] for document [${id}]`);
          reroutedIndices.add(nextPipelineIndex);
          pipelineIndex = nextPipelineIndex;
          responseIndex = nextPipelineIndex;
          simulationTarget = resolveSimulationTarget(pipelineIndex);
          effectiveMappings = simulationTarget.mappings;
          const nextPipelines: Array<{ name: string; final: boolean }> = [];
          if (result.rerouted) {
            const targetDefaultPipeline = pipelineName(getSetting(simulationTarget.settings, "index.default_pipeline"));
            if (targetDefaultPipeline) nextPipelines.push({ name: targetDefaultPipeline, final: false });
          }
          const targetFinalPipeline = pipelineName(getSetting(simulationTarget.settings, "index.final_pipeline"));
          if (targetFinalPipeline) nextPipelines.push({ name: targetFinalPipeline, final: true });
          scheduledPipelines.splice(position + 1, scheduledPipelines.length - position - 1, ...nextPipelines);
        }

        const inferred = inferMappings(effectiveMappings, source);
        const normalizedVectors = normalizeDenseVectorMappings(inferred.mappings, source);
        const normalizedRankVectors = normalizeRankVectorMappings(normalizedVectors.mappings, source);
        const defaultedVectors = normalizeDenseVectorIndexOptions(normalizedRankVectors.mappings, this.#licenseState);
        validateGeoPointMappings(defaultedVectors.mappings, source);
        validateGeoShapeMappings(defaultedVectors.mappings, source);
        validateCartesianPointMappings(defaultedVectors.mappings, source);
        validateCartesianShapeMappings(defaultedVectors.mappings, source);
        validateCompletionMappings(defaultedVectors.mappings, source);
        validateRankFeatureMappings(defaultedVectors.mappings, source);
        validateSparseVectorMappings(defaultedVectors.mappings, source);
        validateDenseVectorMappings(defaultedVectors.mappings);
        validateTokenCountMappings(defaultedVectors.mappings);
        validateRankVectorMappings(defaultedVectors.mappings, source);
        this.#assertDiskBbqLicense(defaultedVectors.mappings);
        this.#assertRankVectorsLicense(defaultedVectors.mappings);
        effectiveMappings = defaultedVectors.mappings;
        return {
          doc: null,
          _id: id,
          _index: responseIndex,
          _version: -3,
          _source: source,
          executed_pipelines: executedPipelines,
        };
      } catch (error) {
        return fail(error);
      }
    });
  }

  #runIngestPipeline(pipeline: IngestPipelineDefinition, source: DocumentSource, pipelineName?: string): DocumentSource {
    return this.#runIngestPipelineWithIndex(pipeline, source, pipelineName).source;
  }

  #runIngestPipelineWithIndex(
    pipeline: IngestPipelineDefinition,
    source: DocumentSource,
    pipelineName?: string,
    indexName?: string,
    identity: IngestDocumentIdentity = {},
  ): IngestPipelineExecution {
    const sourceNumberTokens = jsonNumberTokensFor(source);
    const document = clone(source);
    attachJsonNumberTokens(document, sourceNumberTokens);
    Object.defineProperty(document, ingestDocumentIdentityKey, { configurable: true, value: { ...identity } });
    const hadIngestMetadata = Object.hasOwn(document, "_ingest");
    const originalIngestMetadata = document._ingest;
    document._ingest = {
      timestamp: new Date().toISOString(),
      ...(pipelineName === undefined ? {} : { pipeline: pipelineName }),
      ...(indexName === undefined ? {} : { index: indexName }),
    };
    try {
      const transformed = this.#runIngestPipelineOnDocument(pipeline, document, pipelineName, pipelineName === undefined ? [] : [pipelineName]);
      const metadata = asAliasOptions(document._ingest) ?? {};
      const dropped = ingestDocumentWasDropped(document);
      if (dropped) delete (document as Record<PropertyKey, unknown>)[droppedIngestDocumentKey];
      return {
        source: transformed,
        ...(typeof metadata.index === "string" ? { index: metadata.index } : {}),
        ...(ingestDocumentIdentity(document).id === undefined ? {} : { id: ingestDocumentIdentity(document).id }),
        ...(ingestDocumentIdentity(document).routing === undefined ? {} : { routing: ingestDocumentIdentity(document).routing }),
        rerouted: metadata.rerouted === true,
        dropped,
      };
    } finally {
      if (hadIngestMetadata) document._ingest = originalIngestMetadata;
      else delete document._ingest;
    }
  }

  #runIngestPipelineOnDocument(
    pipeline: IngestPipelineDefinition,
    document: DocumentSource,
    pipelineName: string | undefined,
    pipelineStack: string[],
  ): DocumentSource {
    const runtime = pipelineName ? this.#ingestPipelineStats.get(pipelineName) ?? {
      ...emptyRuntimeOperationStats(),
      processors: new Map<string, RuntimeOperationStats & { type: string }>(),
    } : undefined;
    if (pipelineName && runtime) this.#ingestPipelineStats.set(pipelineName, runtime);
    const ingestMetadata = asAliasOptions(document._ingest) ?? {};
    document._ingest = ingestMetadata;
    const previousPipeline = ingestMetadata.pipeline;
    if (pipelineName !== undefined) ingestMetadata.pipeline = pipelineName;
    if (runtime) runtime.current += 1;
    const start = performance.now();
    let succeeded = false;
    try {
      try {
        const result = this.#runIngestProcessors(document, pipeline.processors, runtime, "", pipelineStack);
        succeeded = true;
        return result;
      } catch (error) {
        if (!pipeline.on_failure?.length) throw error;
        const failureMetadata = error !== null && (typeof error === "object" || typeof error === "function")
          ? ingestFailureMetadataByError.get(error as object)
          : undefined;
        const runFailureProcessors = () => this.#runIngestProcessors(document, pipeline.on_failure!, runtime, "on_failure.", pipelineStack);
        const result = failureMetadata
          ? withIngestFailureMetadata(document, failureMetadata, runFailureProcessors)
          : runFailureProcessors();
        succeeded = true;
        return result;
      }
    } finally {
      if (pipelineName !== undefined) {
        if (previousPipeline === undefined) delete ingestMetadata.pipeline;
        else ingestMetadata.pipeline = previousPipeline;
      }
      if (runtime) {
        runtime.count += 1;
        if (!succeeded) runtime.failed += 1;
        runtime.current = Math.max(0, runtime.current - 1);
        runtime.timeInMillis += performance.now() - start;
      }
    }
  }

  #runIngestProcessors(
    source: DocumentSource,
    processors: Array<Record<string, unknown>>,
    pipelineStats?: IngestPipelineRuntimeStats,
    pathPrefix = "",
    pipelineStack: string[] = [],
  ): DocumentSource {
    for (let position = 0; position < processors.length; position += 1) {
      if (ingestDocumentWasDropped(source)) return source;
      if (asAliasOptions(source._ingest)?.rerouted === true) break;
      const processor = processors[position]!;
      const [name, rawConfig] = Object.entries(processor)
        .find(([key]) => !["ignore_failure", "on_failure", "tag", "if", "description"].includes(key)) ?? [];
      const config = asAliasOptions(rawConfig);
      if (!name || !config) throw badRequest("each ingest processor must contain a processor name and object configuration");
      const conditionSource = processor.if ?? config.if;
      if (conditionSource === false || conditionSource === "false") continue;
      if (conditionSource !== undefined && conditionSource !== true && conditionSource !== "true") {
        const condition = this.#resolvePainlessScript(conditionSource);
        const shouldRun = executePainlessScript(condition.source, {
          context: "ingest",
          params: condition.params,
          document: source,
          source,
        });
        if (typeof shouldRun !== "boolean") throw badRequest("ingest processor if scripts must return a boolean");
        if (!shouldRun) continue;
      }
      const ignoreFailure = processor.ignore_failure ?? config.ignore_failure;
      const onFailure = processor.on_failure ?? config.on_failure;
      const processorPath = `${pathPrefix}${position}`;
      const stats = pipelineStats?.processors.get(processorPath) ?? { ...emptyRuntimeOperationStats(), type: name };
      if (pipelineStats) pipelineStats.processors.set(processorPath, stats);
      stats.current += 1;
      const start = performance.now();
      try {
        this.#runIngestProcessor(source, name, config, pipelineStack, pipelineStats, processorPath);
        stats.count += 1;
        if (ingestDocumentWasDropped(source)) return source;
        if (ingestDocumentWasTerminated(source)) {
          delete (source as Record<PropertyKey, unknown>)[terminatedIngestDocumentKey];
          return source;
        }
      } catch (error) {
        stats.failed += 1;
        const failure = ingestFailureMetadata(
          error,
          name,
          processor.tag ?? config.tag,
          pipelineStack,
        );
        if (error !== null && (typeof error === "object" || typeof error === "function")) {
          ingestFailureMetadataByError.set(error as object, failure);
        }
        if (Array.isArray(onFailure)) {
          withIngestFailureMetadata(
            source,
            failure,
            () => this.#runIngestProcessors(
              source,
              onFailure.map((item) => asAliasOptions(item) ?? {}),
              pipelineStats,
              `${processorPath}.on_failure.`,
              pipelineStack,
            ),
          );
        } else if (ignoreFailure !== true) {
          throw error;
        }
      } finally {
        stats.current = Math.max(0, stats.current - 1);
        stats.timeInMillis += performance.now() - start;
      }
    }
    return source;
  }

  #resolvePainlessScript(raw: unknown): { source: string; params: Record<string, unknown> } {
    const definition = typeof raw === "string" ? { source: raw } : asAliasOptions(raw);
    if (!definition) throw badRequest("ingest Painless script must be a source string or script object");
    const stored = typeof definition.id === "string" ? this.#storedScripts.get(definition.id) : undefined;
    if (typeof definition.id === "string" && !stored) throw notFound("resource_not_found_exception", `stored script [${definition.id}] not found`);
    const language = typeof definition.lang === "string" ? definition.lang : stored?.lang ?? "painless";
    if (language !== "painless" || stored && stored.lang !== "painless") throw badRequest(`ingest script language [${language}] is not supported`);
    const source = typeof definition.source === "string" ? definition.source : typeof stored?.source === "string" ? stored.source : undefined;
    if (!source) throw badRequest("ingest Painless script requires a source or stored script ID");
    validatePainlessScript(source);
    return { source, params: asAliasOptions(definition.params) ?? {} };
  }

  #runGeoIpProcessor(source: DocumentSource, processorType: "geoip" | "ip_location", config: Record<string, unknown>): void {
    const fail = (reason: string): never => { throw new ApiError(400, "ingest_processor_exception", reason); };
    const field = typeof config.field === "string" ? config.field : "";
    if (!field) return fail(`processor [${processorType}] requires field`);
    const databaseFile = typeof config.database_file === "string" && config.database_file.length > 0
      ? config.database_file
      : "GeoLite2-City.mmdb";
    if (databaseFile !== databaseFile.split(/[\\/]/u).at(-1) || !databaseFile.endsWith(".mmdb")) {
      return fail("[database_file] must be an MMDB filename");
    }
    if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") {
      return fail("[ignore_missing] must be a boolean");
    }
    if (config.first_only !== undefined && typeof config.first_only !== "boolean") return fail("[first_only] must be a boolean");
    if (config.download_database_on_pipeline_creation !== undefined
      && typeof config.download_database_on_pipeline_creation !== "boolean") {
      return fail("[download_database_on_pipeline_creation] must be a boolean");
    }
    if (config.properties !== undefined
      && (!Array.isArray(config.properties) || !config.properties.every((property) => typeof property === "string"))) {
      return fail("[properties] must be an array of strings");
    }
    const targetField = typeof config.target_field === "string" && config.target_field.length > 0
      ? config.target_field
      : processorType;
    const ignoreMissing = config.ignore_missing === true;
    const firstOnly = config.first_only !== false;
    const properties = config.properties as string[] | undefined;
    const appendTag = (tag: string): void => {
      const tags = getFieldValue(source, "tags");
      if (tags === undefined || tags === null) setFieldValue(source, "tags", [tag]);
      else if (Array.isArray(tags)) {
        if (!tags.includes(tag)) setFieldValue(source, "tags", [...tags, tag]);
      } else if (tags === tag) return;
      else setFieldValue(source, "tags", [tags, tag]);
    };
    const databaseType = this.#geoIpDatabases.databaseType(databaseFile);
    if (databaseType === undefined) {
      this.#geoIpDownloader.requestDatabase(databaseFile);
      appendTag(`_${processorType}_database_unavailable_${databaseFile}`);
      return;
    }
    try {
      geoIpData(processorType, databaseType, {}, "0.0.0.0", properties);
    } catch (error) {
      return fail(error instanceof Error ? error.message : String(error));
    }
    const input = getFieldValue(source, field);
    if (input === undefined || input === null) {
      if (ignoreMissing) return;
      return fail(`field [${field}] is null, cannot extract geoip information.`);
    }
    const lookup = (ip: string): Record<string, unknown> | null => {
      try {
        const result = this.#geoIpDatabases.lookup(databaseFile, ip);
        if (!result) {
          this.#geoIpDownloader.requestDatabase(databaseFile);
          appendTag(`_${processorType}_database_unavailable_${databaseFile}`);
          return null;
        }
        if (!result.record) return null;
        return geoIpData(processorType, result.databaseType, result.record, ip, properties);
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    };
    const writeData = (data: Record<string, unknown>): void => {
      if (Object.keys(data).length > 0) setFieldValue(source, targetField, data);
    };
    const tagMissingAddress = (): void => {
      if (!ignoreMissing) appendTag(`_${processorType}_database_unavailable_${databaseFile}`);
    };
    if (typeof input === "string") {
      const data = lookup(input);
      if (!data) tagMissingAddress();
      else writeData(data);
      return;
    }
    if (!Array.isArray(input)) return fail(`field [${field}] should contain only string or array of strings`);
    const dataList: Array<Record<string, unknown> | null> = [];
    let matched = false;
    for (const address of input) {
      if (typeof address !== "string") return fail(`array in field [${field}] should only contain strings`);
      const data = lookup(address);
      if (!data) {
        tagMissingAddress();
        return;
      }
      if (Object.keys(data).length === 0) {
        dataList.push(null);
        continue;
      }
      if (firstOnly) {
        writeData(data);
        return;
      }
      matched = true;
      dataList.push(data);
    }
    if (matched) setFieldValue(source, targetField, dataList);
  }

  #runIngestProcessor(
    source: DocumentSource,
    name: string,
    config: Record<string, unknown>,
    pipelineStack: string[] = [],
    pipelineStats?: IngestPipelineRuntimeStats,
    processorPath = "",
  ): void {
    const fail = (reason: string): never => { throw new ApiError(400, "ingest_processor_exception", reason); };
    if (name === "recover_failure_document") {
      if (!Object.hasOwn(source, "document")) {
        return fail("failure store document has unexpected structure, missing required [document] field");
      }
      const failureDocument = asAliasOptions(source.document);
      if (!failureDocument || !Object.hasOwn(failureDocument, "source")) {
        return fail("failure store document has unexpected structure, missing required [document.source] field");
      }
      if (!Object.hasOwn(source, "error")) {
        return fail("failure store document has unexpected structure, missing required [error] field");
      }
      const originalSource = asAliasOptions(failureDocument.source);
      if (!originalSource) return fail("failure store document has unexpected structure, [document.source] must be an object");

      const ingestMetadata = asAliasOptions(source._ingest) ?? {};
      const preRecovery = clone(source);
      delete preRecovery._ingest;
      const preRecoveryDocument = clone(failureDocument);
      delete preRecoveryDocument.source;
      preRecovery.document = preRecoveryDocument;
      if (typeof ingestMetadata.index === "string") preRecovery._index = ingestMetadata.index;
      const identity = ingestDocumentIdentity(source);
      if (identity.id !== undefined) preRecovery._id = identity.id;
      if (identity.routing !== undefined) preRecovery._routing = identity.routing;
      ingestMetadata.pre_recovery = preRecovery;
      source._ingest = ingestMetadata;

      if (typeof failureDocument.index === "string") ingestMetadata.index = failureDocument.index;
      if (typeof failureDocument.routing === "string") setFieldValue(source, "_routing", failureDocument.routing);
      if (typeof failureDocument.id === "string") setFieldValue(source, "_id", failureDocument.id);

      const originalNumberTokens = jsonNumberTokensAtPath(jsonNumberTokensFor(source), "document.source");
      for (const key of Object.keys(source)) delete source[key];
      Object.assign(source, clone(originalSource));
      source._ingest = ingestMetadata;
      attachJsonNumberTokens(source, originalNumberTokens);
      return;
    }
    if (name === "drop") {
      markIngestDocumentDropped(source);
      return;
    }
    if (name === "terminate") {
      markIngestDocumentTerminated(source);
      return;
    }
    const field = typeof config.field === "string" ? config.field : undefined;
    const value = field ? getFieldValue(source, field) : undefined;
    const requiredField = (): string => {
      if (!field) throw badRequest(`processor [${name}] requires a field`);
      return field;
    };
    if (name === "date_index_name") {
      const target = requiredField();
      if (value === undefined || value === null) return fail(`field [${target}] is null, cannot process it.`);
      const dateFormats = config.date_formats === undefined
        ? ["yyyy-MM-dd'T'HH:mm:ss.SSSXX"]
        : Array.isArray(config.date_formats) && config.date_formats.every((entry) => typeof entry === "string")
          ? config.date_formats as string[]
          : undefined;
      if (!dateFormats?.length) return fail("processor [date_index_name] [date_formats] must be a non-empty array of strings");
      const timezone = typeof config.timezone === "string" ? config.timezone : "UTC";
      const renderTemplate = (template: string): string => template.replace(/\{\{([^{}]+)\}\}/gu, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""));
      const dateRounding = typeof config.date_rounding === "string" ? renderTemplate(config.date_rounding) : "";
      if (!dateRounding) return fail("processor [date_index_name] requires [date_rounding]");
      const indexNameFormat = renderTemplate(typeof config.index_name_format === "string" ? config.index_name_format : "yyyy-MM-dd");
      const prefixTemplate = renderTemplate(typeof config.index_name_prefix === "string" ? config.index_name_prefix : "");
      try {
        new Intl.DateTimeFormat("en-US", { timeZone: timezone });
        const targetIndex = ingestDateIndexName(value, dateFormats, dateRounding, indexNameFormat, timezone, prefixTemplate);
        const metadata = asAliasOptions(source._ingest) ?? {};
        metadata.index = targetIndex;
        source._ingest = metadata;
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "reroute") {
      const destination = config.destination;
      if (destination !== undefined) {
        if (typeof destination !== "string") return fail("processor [reroute] [destination] must be a string");
        if (config.type !== undefined || config.dataset !== undefined || config.namespace !== undefined) {
          return fail("processor [reroute] [destination] cannot be combined with [type], [dataset], or [namespace]");
        }
        const metadata = asAliasOptions(source._ingest) ?? {};
        metadata.index = destination;
        metadata.rerouted = true;
        source._ingest = metadata;
        return;
      }
      const metadata = asAliasOptions(source._ingest) ?? {};
      const currentIndex = typeof metadata.index === "string" ? metadata.index : "";
      const firstDash = currentIndex.indexOf("-");
      const secondDash = firstDash < 0 ? -1 : currentIndex.indexOf("-", firstDash + 1);
      if (firstDash < 0 || secondDash < 0) {
        return fail(`invalid data stream name: [${currentIndex}]; must follow naming scheme <type>-<dataset>-<namespace>`);
      }
      const fallback = {
        type: currentIndex.slice(0, firstDash),
        dataset: currentIndex.slice(firstDash + 1, secondDash),
        namespace: currentIndex.slice(secondDash + 1),
      };
      const readDataStreamPart = (part: "type" | "dataset" | "namespace"): string => {
        const raw = config[part];
        const sources = raw === undefined ? [`{{data_stream.${part}}}`] : Array.isArray(raw) ? raw : [raw];
        for (const sourceValue of sources) {
          if (typeof sourceValue !== "string") return fail(`processor [reroute] [${part}] values must be strings`);
          let resolved: string | undefined;
          let isFieldReference = false;
          if (sourceValue.startsWith("{{") && sourceValue.endsWith("}}")) {
            isFieldReference = true;
            let fieldReference = sourceValue.slice(2, -2).trim();
            if (fieldReference.startsWith("{") && fieldReference.endsWith("}")) fieldReference = fieldReference.slice(1, -1).trim();
            const fieldValue = getFieldValue(source, fieldReference) ?? source[fieldReference];
            if (fieldValue === undefined || fieldValue === null) continue;
            if (typeof fieldValue !== "string") return fail(`field [${fieldReference}] of type [${typeof fieldValue}] cannot be cast to a string`);
            resolved = fieldValue;
          } else {
            if (sourceValue.includes("{{") || sourceValue.includes("}}")) return fail(`invalid field reference [${sourceValue}] for processor [reroute]`);
            resolved = sourceValue;
          }
          const disallowed = part === "namespace" ? /[\\/*?"<>| ,#:]/gu : /[\\/*?"<>| ,#:-]/gu;
          const sanitized = resolved.toLowerCase().slice(0, 100).replace(disallowed, "_");
          if (!isFieldReference && sanitized !== resolved) return fail(`processor [reroute] [${part}] value [${resolved}] contains disallowed characters`);
          return isFieldReference ? sanitized : resolved;
        }
        return fallback[part];
      };
      try {
        const parts = {
          type: readDataStreamPart("type"),
          dataset: readDataStreamPart("dataset"),
          namespace: readDataStreamPart("namespace"),
        };
        const targetIndex = `${parts.type}-${parts.dataset}-${parts.namespace}`;
        const setDataStreamField = (path: string, fieldValue: string): void => {
          if (Object.hasOwn(source, path)) source[path] = fieldValue;
          else setFieldValue(source, path, fieldValue);
        };
        setDataStreamField("data_stream.type", parts.type);
        setDataStreamField("data_stream.dataset", parts.dataset);
        setDataStreamField("data_stream.namespace", parts.namespace);
        if (getFieldValue(source, "event.dataset") !== undefined || Object.hasOwn(source, "event.dataset")) {
          setDataStreamField("event.dataset", parts.dataset);
        }
        metadata.index = targetIndex;
        metadata.rerouted = true;
        source._ingest = metadata;
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "dot_expander") {
      const target = field;
      if (!target) return fail("processor [dot_expander] requires a field");
      const path = typeof config.path === "string" ? config.path : undefined;
      const override = config.override === true;
      let map: DocumentSource = source;
      if (path !== undefined) {
        if (path.length === 0) return fail("path cannot be empty");
        const pathValue = getFieldValue(source, path);
        if (pathValue === undefined || pathValue === null || typeof pathValue !== "object" || Array.isArray(pathValue)) {
          if (pathValue === undefined) return fail(`field [${path}] not present as part of path [${path}]`);
          return fail(`field [${path}] of type [${Array.isArray(pathValue) ? "list" : typeof pathValue}] cannot be cast to a map`);
        }
        map = pathValue as DocumentSource;
      }
      const appendFieldValue = (destination: string, valueToAppend: unknown): void => {
        const values = Array.isArray(valueToAppend) ? valueToAppend : [valueToAppend];
        if (values.length === 0) return;
        const existing = getFieldValue(source, destination);
        const combined = existing === undefined ? [] : Array.isArray(existing) ? existing : [existing];
        setFieldValue(source, destination, [...combined, ...values]);
      };
      const expandDot = (pathToExpand: string, fieldName: string): void => {
        if (!Object.hasOwn(map, fieldName)) return;
        const existing = getFieldValue(source, pathToExpand);
        if (existing !== undefined) {
          const expandedValue = map[fieldName];
          delete map[fieldName];
          if (override) setFieldValue(source, pathToExpand, expandedValue);
          else appendFieldValue(pathToExpand, expandedValue);
          return;
        }
        for (let index = pathToExpand.indexOf("."); index !== -1; index = pathToExpand.indexOf(".", index + 1)) {
          const partialPath = pathToExpand.slice(0, index);
          const partialValue = getFieldValue(source, partialPath);
          if (partialValue === undefined) break;
          if (partialValue === null || typeof partialValue !== "object" || Array.isArray(partialValue)) {
            return fail(`cannot expand [${pathToExpand}], because [${partialPath}] is not an object field, but a value field`);
          }
        }
        const expandedValue = map[fieldName];
        delete map[fieldName];
        setFieldValue(source, pathToExpand, expandedValue);
      };
      if (target === "*") {
        for (const key of Object.keys(map)) {
          if (key.indexOf(".") > 0) expandDot(path === undefined ? key : `${path}.${key}`, key);
        }
      } else {
        expandDot(path === undefined ? target : `${path}.${target}`, target);
      }
    } else if (name === "dissect") {
      const target = requiredField();
      const pattern = config.pattern;
      if (typeof pattern !== "string") return fail("processor [dissect] requires a string [pattern]");
      if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") return fail("processor [dissect] [ignore_missing] must be a boolean");
      if (config.append_separator !== undefined && typeof config.append_separator !== "string") return fail("processor [dissect] [append_separator] must be a string");
      if (value === undefined || value === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${target}] is null, cannot process it.`);
      }
      if (typeof value !== "string") return fail(`field [${target}] of type [${typeof value}] cannot be cast to a string`);
      try {
        const fields = dissectIngestFields(value, pattern, typeof config.append_separator === "string" ? config.append_separator : "");
        if (!fields) return fail(`Unable to find match for dissect pattern [${pattern}]`);
        for (const [fieldName, fieldValue] of Object.entries(fields)) setFieldValue(source, fieldName, fieldValue);
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "csv") {
      const target = requiredField();
      const targetFields = config.target_fields;
      if (!Array.isArray(targetFields) || targetFields.length === 0 || !targetFields.every((entry) => typeof entry === "string")) {
        return fail("processor [csv] requires a non-empty [target_fields] array of strings");
      }
      const separator = config.separator ?? ",";
      const quote = config.quote ?? "\"";
      if (typeof separator !== "string" || separator.length !== 1) return fail("processor [csv] [separator] must be a single character");
      if (typeof quote !== "string" || quote.length !== 1) return fail("processor [csv] [quote] must be a single character");
      if (config.trim !== undefined && typeof config.trim !== "boolean") return fail("processor [csv] [trim] must be a boolean");
      if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") return fail("processor [csv] [ignore_missing] must be a boolean");
      if (value === undefined || value === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${target}] is null, cannot process it.`);
      }
      if (typeof value !== "string") return fail(`field [${target}] of type [${typeof value}] cannot be cast to a string`);
      try {
        const values = parseIngestCsv(value, separator, quote, config.trim === true);
        for (let index = 0; index < Math.min(values.length, targetFields.length); index += 1) {
          const fieldValue = values[index]!;
          if (fieldValue.length > 0) setFieldValue(source, targetFields[index] as string, fieldValue);
          else if (config.empty_value !== undefined && config.empty_value !== null) setFieldValue(source, targetFields[index] as string, config.empty_value);
        }
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "foreach") {
      const target = requiredField();
      if (config.ignore_missing !== undefined && typeof config.ignore_missing !== "boolean") {
        return fail("processor [foreach] [ignore_missing] must be a boolean");
      }
      const values = getFieldValue(source, target);
      if (values === undefined || values === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${target}] is null, cannot loop over its elements.`);
      }
      if (!Array.isArray(values) && (typeof values !== "object" || values === null)) {
        return fail(`field [${target}] of type [${typeof values}] cannot be cast to a list or map`);
      }
      const innerProcessor = asAliasOptions(config.processor);
      if (!innerProcessor || Object.keys(innerProcessor).length !== 1) {
        return fail("processor [foreach] requires exactly one processor in [processor]");
      }
      const ingestMetadata = asAliasOptions(source._ingest) ?? {};
      source._ingest = ingestMetadata;
      const previousValue = ingestMetadata._value;
      const hadPreviousValue = Object.hasOwn(ingestMetadata, "_value");
      const previousKey = ingestMetadata._key;
      const hadPreviousKey = Object.hasOwn(ingestMetadata, "_key");
      const executeForValue = (value: unknown, key?: string): unknown => {
        ingestMetadata._value = clone(value);
        if (key === undefined) delete ingestMetadata._key;
        else ingestMetadata._key = key;
        this.#runIngestProcessors(source, [innerProcessor], pipelineStats, `${processorPath}.foreach.`, pipelineStack);
        return clone(ingestMetadata._value);
      };
      try {
        if (Array.isArray(values)) {
          const result: unknown[] = [];
          for (const entry of values) {
            result.push(executeForValue(entry));
            if (ingestDocumentWasDropped(source)) break;
          }
          setFieldValue(source, target, result);
        } else {
          const result: Record<string, unknown> = {};
          for (const [key, entry] of Object.entries(values)) {
            const updatedKey = executeForValue(entry, key);
            const keyAfterProcessing = typeof ingestMetadata._key === "string" ? ingestMetadata._key : "";
            if (keyAfterProcessing.length > 0) result[keyAfterProcessing] = updatedKey;
            if (ingestDocumentWasDropped(source)) break;
          }
          setFieldValue(source, target, result);
        }
      } finally {
        if (hadPreviousValue) ingestMetadata._value = previousValue;
        else delete ingestMetadata._value;
        if (hadPreviousKey) ingestMetadata._key = previousKey;
        else delete ingestMetadata._key;
      }
    } else if (name === "pipeline") {
      if (config.ignore_missing_pipeline !== undefined && typeof config.ignore_missing_pipeline !== "boolean") {
        return fail("processor [pipeline] [ignore_missing_pipeline] must be a boolean");
      }
      const rawName = config.name;
      const nameTemplate = typeof rawName === "string" ? rawName : asAliasOptions(rawName)?.source;
      if (typeof nameTemplate !== "string" || nameTemplate.length === 0) return fail("processor [pipeline] requires a [name]");
      const pipelineName = nameTemplate.replace(/\{\{([^{}]+)\}\}/g, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""));
      if (pipelineName.length === 0) return fail("processor [pipeline] name must not be empty");
      const nestedPipeline = this.#ingestPipelines.get(pipelineName);
      if (!nestedPipeline) {
        if (config.ignore_missing_pipeline === true) return;
        return fail(`Pipeline processor configured for non-existent pipeline [${pipelineName}]`);
      }
      if (pipelineStack.length >= 100) return fail("pipeline processor exceeded the maximum nesting depth of [100]");
      this.#runIngestPipelineOnDocument(nestedPipeline, source, pipelineName, [...pipelineStack, pipelineName]);
    } else if (name === "geoip" || name === "ip_location") {
      this.#runGeoIpProcessor(source, name, config);
    } else if (name === "script") {
      const script = this.#resolvePainlessScript(config.script ?? config);
      executePainlessScript(script.source, { context: "ingest", params: script.params, document: source, source });
    } else if (name === "enrich") {
      const policyName = typeof config.policy_name === "string" ? config.policy_name : "";
      const sourceField = typeof config.field === "string"
        ? config.field.replace(/\{\{([^{}]+)\}\}/g, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""))
        : "";
      const targetField = typeof config.target_field === "string"
        ? config.target_field.replace(/\{\{([^{}]+)\}\}/g, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""))
        : "";
      if (!policyName) return fail("processor [enrich] requires policy_name");
      if (!sourceField) return fail("processor [enrich] requires field");
      if (!targetField) return fail("processor [enrich] requires target_field");
      const matchValue = getFieldValue(source, sourceField);
      if (matchValue === undefined || matchValue === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${sourceField}] is null or missing`);
      }
      const policy = this.#enrichPolicies.get(policyName);
      if (!policy) throw notFound("resource_not_found_exception", `enrich policy [${policyName}] not found`);
      const maxMatches = config.max_matches === undefined ? 1 : Number(config.max_matches);
      if (!Number.isSafeInteger(maxMatches) || maxMatches < 1 || maxMatches > 128) {
        return fail("processor [enrich] max_matches must be an integer between 1 and 128");
      }
      const rawRelation = String(config.shape_relation ?? "INTERSECTS").toLowerCase();
      if (!["intersects", "disjoint", "within", "contains"].includes(rawRelation)) {
        return fail(`processor [enrich] has unsupported shape_relation [${rawRelation}]`);
      }
      const matches = this.lookupEnrichPolicy(policyName, matchValue, rawRelation as EnrichShapeRelation).slice(0, maxMatches);
      if (matches.length === 0) return;
      const enriched = matches.map((match) => {
        const result: DocumentSource = {};
        setFieldValue(result, policy.config.match_field, match.match_value);
        for (const enrichField of policy.config.enrich_fields) {
          const enrichedValue = match.enrich_values[enrichField];
          if (enrichedValue !== undefined) setFieldValue(result, enrichField, enrichedValue);
        }
        return result;
      });
      const valueToWrite = maxMatches === 1 ? enriched[0]! : enriched;
      const currentTarget = getFieldValue(source, targetField);
      setFieldValue(source, targetField, config.override === false ? mergeEnrichFields(currentTarget, valueToWrite) : valueToWrite);
    } else if (name === "grok") {
      const target = requiredField();
      if (value === undefined || value === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${target}] is null or missing`);
      }
      if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [grok]`);
      if (!Array.isArray(config.patterns) || config.patterns.length === 0 || !config.patterns.every((pattern) => typeof pattern === "string")) {
        return fail("processor [grok] requires a non-empty patterns array");
      }
      const rawDefinitions = asAliasOptions(config.pattern_definitions) ?? {};
      const patternDefinitions: Record<string, string> = {};
      for (const [patternName, patternDefinition] of Object.entries(rawDefinitions)) {
        if (typeof patternDefinition !== "string") return fail(`processor [grok] pattern definition [${patternName}] must be a string`);
        patternDefinitions[patternName] = patternDefinition;
      }
      let extracted: Record<string, unknown> | undefined;
      try {
        extracted = extractGrokFields(config.patterns as string[], value, patternDefinitions);
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
      if (!extracted) return fail(`field [${target}] did not match any grok pattern`);
      const targetField = typeof config.target_field === "string" ? config.target_field : "";
      if (targetField) {
        const result: DocumentSource = {};
        for (const [path, captured] of Object.entries(extracted)) setFieldValue(result, path, captured);
        setFieldValue(source, targetField, result);
      } else {
        for (const [path, captured] of Object.entries(extracted)) setFieldValue(source, path, captured);
      }
    } else if (name === "set") {
      const target = requiredField();
      if (config.override === false && getFieldValue(source, target) !== undefined) return;
      const rawValue = config.copy_from === undefined ? config.value : getFieldValue(source, String(config.copy_from));
      if (rawValue === undefined) return fail(`processor [set] has no value for field [${target}]`);
      const output = typeof rawValue === "string"
        ? rawValue.replace(/\{\{([^{}]+)\}\}/g, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""))
        : rawValue;
      setFieldValue(source, target, output);
    } else if (name === "remove") {
      const fields = Array.isArray(config.field) ? config.field.map(String) : [requiredField()];
      for (const target of fields) {
        if (!removeFieldValue(source, target) && config.ignore_missing !== true) return fail(`field [${target}] not present as part of path [${target}]`);
      }
    } else if (name === "rename") {
      const target = requiredField();
      if (value === undefined) {
        if (config.ignore_missing !== true) return fail(`field [${target}] not present as part of path [${target}]`);
        return;
      }
      const destination = String(config.target_field ?? "");
      if (!destination) return fail("processor [rename] requires target_field");
      removeFieldValue(source, target);
      setFieldValue(source, destination, value);
    } else if (name === "append") {
      const target = requiredField();
      const additions = Array.isArray(config.value) ? config.value : [config.value];
      const current = getFieldValue(source, target);
      setFieldValue(source, target, current === undefined ? additions : [...(Array.isArray(current) ? current : [current]), ...additions]);
    } else if (name === "convert") {
      const target = requiredField();
      if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
      const convert = (entry: unknown): unknown => {
        const type = String(config.type ?? "");
        if (type === "string") return String(entry);
        if (type === "boolean") {
          if (entry === true || entry === false) return entry;
          if (entry === "true" || entry === "1" || entry === 1) return true;
          if (entry === "false" || entry === "0" || entry === 0) return false;
          return fail(`cannot convert [${String(entry)}] to boolean`);
        }
        if (["integer", "long", "float", "double"].includes(type)) {
          const number = Number(entry);
          if (!Number.isFinite(number)) return fail(`cannot convert [${String(entry)}] to ${type}`);
          return type === "integer" || type === "long" ? Math.trunc(number) : number;
        }
        return fail(`unsupported convert type [${type}]`);
      };
      setFieldValue(source, target, Array.isArray(value) ? value.map(convert) : convert(value));
    } else if (["lowercase", "uppercase", "trim", "urldecode", "bytes", "html_strip"].includes(name)) {
      const target = requiredField();
      if (config.ignore_missing !== undefined && config.ignore_missing !== null && typeof config.ignore_missing !== "boolean") {
        return fail("[ignore_missing] must be a boolean");
      }
      if (config.target_field !== undefined && config.target_field !== null && typeof config.target_field !== "string") {
        return fail("[target_field] must be a string");
      }
      if (value === undefined || value === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${target}] is null, cannot process it.`);
      }
      const targetField = typeof config.target_field === "string" ? config.target_field : target;
      const transform = (entry: unknown): unknown => {
        if (typeof entry !== "string") {
          return fail(`value [${String(entry)}] of type [${ingestJavaTypeName(entry)}] in list field [${target}] cannot be cast to [java.lang.String]`);
        }
        if (name === "lowercase") return entry.toLowerCase();
        if (name === "uppercase") return entry.toUpperCase();
        if (name === "trim") return entry.trim();
        if (name === "html_strip") return stripIngestHtml(entry);
        if (name === "bytes") return parseIngestByteSize(entry, target);
        try {
          return decodeURIComponent(entry.replace(/\+/gu, " "));
        } catch {
          return fail(`field [${target}] contains an invalid URL-encoded value`);
        }
      };
      if (Array.isArray(value)) {
        setFieldValue(source, targetField, value.map(transform));
      } else if (typeof value !== "string") {
        return fail(`field [${target}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.lang.String]`);
      } else {
        setFieldValue(source, targetField, transform(value));
      }
    } else if (name === "sort") {
      const target = requiredField();
      if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
      if (value === null) return fail(`field [${target}] is null, cannot sort.`);
      if (!Array.isArray(value)) {
        return fail(`field [${target}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.util.List]`);
      }
      const compare = (left: unknown, right: unknown): number => {
        if (typeof left !== typeof right || !["string", "number", "boolean"].includes(typeof left)) {
          return fail(`values in field [${target}] cannot be compared`);
        }
        if (left === right) return 0;
        if (typeof left === "string" && typeof right === "string") return left < right ? -1 : 1;
        if (typeof left === "number" && typeof right === "number") return left < right ? -1 : 1;
        if (typeof left === "boolean" && typeof right === "boolean") return left ? 1 : -1;
        return 0;
      };
      const order = config.order ?? "asc";
      if (order !== "asc" && order !== "desc") return fail("[order] must be [asc] or [desc]");
      const sorted = [...value].sort((left, right) => (order === "asc" ? 1 : -1) * compare(left, right));
      setFieldValue(source, typeof config.target_field === "string" ? config.target_field : target, sorted);
    } else if (name === "kv") {
      const renderTemplate = (template: string): string => template.replace(/\{\{([^{}]+)\}\}/gu,
        (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""));
      const fieldTemplate = typeof config.field === "string" ? config.field : "";
      const sourceField = renderTemplate(fieldTemplate);
      const kvValue = sourceField ? getFieldValue(source, sourceField) : undefined;
      if (!sourceField || kvValue === undefined) {
        if (config.ignore_missing === true) return;
        return fail(`field [${sourceField}] doesn't exist`);
      }
      if (kvValue === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${sourceField}] is null, cannot extract key-value pairs.`);
      }
      if (typeof kvValue !== "string") return fail(`field [${sourceField}] must be a string for processor [kv]`);
      const fieldSplit = typeof config.field_split === "string" ? config.field_split : "";
      const valueSplit = typeof config.value_split === "string" ? config.value_split : "";
      let fieldPattern: RegExp;
      let valuePattern: RegExp;
      let keyTrimPattern: RegExp | undefined;
      let valueTrimPattern: RegExp | undefined;
      try {
        fieldPattern = new RegExp(fieldSplit, "gu");
        valuePattern = new RegExp(valueSplit, "u");
        if (typeof config.trim_key === "string") keyTrimPattern = new RegExp(`(^([${config.trim_key}]+))|([${config.trim_key}]+$)`, "gu");
        if (typeof config.trim_value === "string") valueTrimPattern = new RegExp(`(^([${config.trim_value}]+))|([${config.trim_value}]+$)`, "gu");
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
      const targetTemplate = typeof config.target_field === "string" ? renderTemplate(config.target_field) : "";
      const prefix = typeof config.prefix === "string" ? config.prefix : "";
      const outputPrefix = targetTemplate ? `${targetTemplate}.${prefix}` : prefix;
      const includedKeys = Array.isArray(config.include_keys) ? new Set(config.include_keys as string[]) : undefined;
      const excludedKeys = Array.isArray(config.exclude_keys) ? new Set(config.exclude_keys as string[]) : undefined;
      const parts: string[] = [];
      let previousEnd = 0;
      for (const match of kvValue.matchAll(fieldPattern)) {
        const delimiter = match[0];
        const index = match.index ?? previousEnd;
        if (delimiter.length === 0) {
          if (index === 0 && previousEnd === 0) continue;
          parts.push(kvValue.slice(previousEnd, index));
          previousEnd = index;
          continue;
        }
        parts.push(kvValue.slice(previousEnd, index));
        previousEnd = index + delimiter.length;
      }
      parts.push(kvValue.slice(previousEnd));
      while (parts.at(-1) === "") parts.pop();
      const stripBrackets = (entry: string): string => config.strip_brackets === true
        ? entry.replace(/(^[\(\[<"'])|([\]\)>"']$)/gu, "")
        : entry;
      for (const part of parts) {
        const delimiter = valuePattern.exec(part);
        if (!delimiter) return fail(`field [${sourceField}] does not contain value_split [${valueSplit}]`);
        let key = part.slice(0, delimiter.index);
        let extractedValue = part.slice(delimiter.index + delimiter[0].length);
        if (keyTrimPattern) key = key.replace(keyTrimPattern, "");
        if (includedKeys && !includedKeys.has(key) || excludedKeys?.has(key)) continue;
        extractedValue = stripBrackets(extractedValue);
        if (valueTrimPattern) extractedValue = extractedValue.replace(valueTrimPattern, "");
        const targetField = `${outputPrefix}${key}`;
        const existing = getFieldValue(source, targetField);
        if (existing === undefined) setFieldValue(source, targetField, extractedValue);
        else setFieldValue(source, targetField, [...(Array.isArray(existing) ? existing : [existing]), extractedValue]);
      }
    } else if (name === "uri_parts") {
      const sourceField = requiredField();
      if (value === undefined || value === null) {
        if (config.ignore_missing === true) return;
        return fail(`field [${sourceField}] is null or missing`);
      }
      if (typeof value !== "string") return fail(`field [${sourceField}] must be a string for processor [uri_parts]`);
      let parsed: Record<string, unknown>;
      try {
        parsed = Object.fromEntries(Object.entries(parseEsqlUriParts(value)).filter(([, part]) => part !== null));
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
      if (config.keep_original !== false) parsed.original = value;
      const targetField = typeof config.target_field === "string" ? config.target_field : "url";
      if (config.remove_if_successful === true && targetField !== sourceField) removeFieldValue(source, sourceField);
      setFieldValue(source, targetField, parsed);
    } else if (name === "registered_domain") {
      const sourceField = requiredField();
      if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
        return fail("[ignore_missing] must be a boolean");
      }
      if (Object.hasOwn(config, "target_field") && typeof config.target_field !== "string") {
        return fail("[target_field] must be a string");
      }
      const ignoreMissing = config.ignore_missing !== false;
      const targetField = typeof config.target_field === "string" ? config.target_field : "";
      if (value === undefined || value === null) {
        if (ignoreMissing) return;
        return value === undefined
          ? fail(`field [${sourceField}] not present as part of path [${sourceField}]`)
          : fail(`field [${sourceField}] is null`);
      }
      if (typeof value !== "string") {
        return fail(`field [${sourceField}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.lang.String]`);
      }
      const domainInfo = parseEsqlRegisteredDomain(value);
      if (!domainInfo) {
        if (!ignoreMissing) return fail("unable to set domain information for document");
        return;
      }
      for (const [fieldName, fieldValue] of Object.entries(domainInfo)) {
        if (fieldValue === null) continue;
        setFieldValue(source, targetField ? `${targetField}.${fieldName}` : fieldName, fieldValue);
      }
    } else if (name === "user_agent") {
      const sourceField = requiredField();
      for (const property of ["ignore_missing", "extract_device_type"] as const) {
        if (Object.hasOwn(config, property) && typeof config[property] !== "boolean") {
          return fail(`[${property}] must be a boolean`);
        }
      }
      for (const property of ["target_field", "regex_file"] as const) {
        if (Object.hasOwn(config, property) && typeof config[property] !== "string") {
          return fail(`[${property}] must be a string`);
        }
      }
      const ignoreMissing = config.ignore_missing === true;
      if (value === undefined || value === null) {
        if (ignoreMissing) return;
        return value === undefined
          ? fail(`field [${sourceField}] not present as part of path [${sourceField}]`)
          : fail(`field [${sourceField}] is null, cannot parse user-agent.`);
      }
      if (typeof value !== "string") {
        return fail(`field [${sourceField}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.lang.String]`);
      }
      const regexFile = typeof config.regex_file === "string" ? config.regex_file : "_default_";
      const parser = this.getUserAgentParser(regexFile);
      if (!parser) return fail(`regex file [${regexFile}] doesn't exist (has to exist at node startup)`);
      const propertyNames = config.properties ?? ["name", "os", "device", "original", "version"];
      if (!Array.isArray(propertyNames) || !propertyNames.every((property) => typeof property === "string")) {
        return fail("[properties] must be an array of strings");
      }
      const propertySet = new Set<string>();
      for (const property of propertyNames as string[]) {
        const normalized = property.toUpperCase();
        if (!["NAME", "OS", "DEVICE", "ORIGINAL", "VERSION"].includes(normalized)) {
          return fail(`illegal property value [${property}]. valid values are [NAME, OS, DEVICE, ORIGINAL, VERSION]`);
        }
        propertySet.add(normalized);
      }
      const details = parser.parseUserAgentInfo(value, config.extract_device_type === true);
      const parsed: Record<string, unknown> = {};
      if (propertySet.has("NAME")) parsed.name = details.name ?? "Other";
      if (propertySet.has("OS") && details["os.name"] !== null) {
        const os: Record<string, string> = { name: details["os.name"]! };
        if (details["os.version"] !== null) {
          os.version = details["os.version"];
          os.full = details["os.full"]!;
        }
        parsed.os = os;
      }
      if (propertySet.has("DEVICE")) {
        const device: Record<string, string> = { name: details["device.name"] ?? "Other" };
        if (config.extract_device_type === true) device.type = details["device.type"] ?? "Other";
        parsed.device = device;
      }
      if (propertySet.has("ORIGINAL")) parsed.original = value;
      if (propertySet.has("VERSION") && details.version !== null) parsed.version = details.version;
      setFieldValue(source, typeof config.target_field === "string" ? config.target_field : "user_agent", parsed);
    } else if (name === "community_id") {
      const fieldDefaults: Record<string, string> = {
        source_ip: "source.ip",
        source_port: "source.port",
        destination_ip: "destination.ip",
        destination_port: "destination.port",
        iana_number: "network.iana_number",
        transport: "network.transport",
        icmp_type: "icmp.type",
        icmp_code: "icmp.code",
        target_field: "network.community_id",
      };
      for (const [property, defaultValue] of Object.entries(fieldDefaults)) {
        if (Object.hasOwn(config, property) && config[property] !== null && typeof config[property] !== "string") {
          return fail(`[${property}] property isn't a string, but of type [${ingestJavaTypeName(config[property])}]`);
        }
        fieldDefaults[property] = typeof config[property] === "string" ? config[property] as string : defaultValue;
      }
      if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
        return fail("[ignore_missing] property isn't a boolean");
      }
      const ignoreMissing = config.ignore_missing !== false;
      const seedValue = config.seed ?? 0;
      let seed: number;
      try {
        if (typeof seedValue === "number" && Number.isInteger(seedValue)) seed = seedValue;
        else if (typeof seedValue === "string" && /^[+-]?\d+$/u.test(seedValue)) seed = Number(seedValue);
        else throw new Error();
        if (!Number.isSafeInteger(seed)) throw new Error();
      } catch {
        return fail(`[seed] property cannot be converted to an int [${String(seedValue)}]`);
      }
      if (seed < 0 || seed > 65535) return fail("[seed] must be a value between 0 and 65535");

      const readAddress = (fieldName: string): string | null => {
        const fieldValue = getFieldValue(source, fieldName);
        if (fieldValue === undefined) {
          if (ignoreMissing) return null;
          const leaf = fieldName.split(".").at(-1) ?? fieldName;
          return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
        }
        if (fieldValue === null) return null;
        if (typeof fieldValue !== "string") {
          return fail(`field [${fieldName}] of type [${ingestJavaTypeName(fieldValue)}] cannot be cast to [java.lang.String]`);
        }
        return fieldValue;
      };
      const sourceIp = readAddress(fieldDefaults.source_ip!);
      const destinationIp = readAddress(fieldDefaults.destination_ip!);
      if (sourceIp === null || destinationIp === null) {
        if (ignoreMissing) return;
        return fail("unable to construct flow from document");
      }

      const ianaNumber = getFieldValue(source, fieldDefaults.iana_number!);
      let protocol = ianaNumber;
      if (protocol === undefined || protocol === null) {
        protocol = getFieldValue(source, fieldDefaults.transport!);
        if (protocol === undefined && !ignoreMissing) {
          const fieldName = fieldDefaults.transport!;
          const leaf = fieldName.split(".").at(-1) ?? fieldName;
          return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
        }
      }
      if (protocol === undefined || protocol === null) {
        if (ignoreMissing) return;
        return fail("unable to construct flow from document");
      }

      const readOptional = (fieldName: string): unknown => getFieldValue(source, fieldName);
      const readPort = (fieldName: string): unknown => {
        const portValue = getFieldValue(source, fieldName);
        if (portValue === undefined && !ignoreMissing) {
          const leaf = fieldName.split(".").at(-1) ?? fieldName;
          return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
        }
        return portValue;
      };
      try {
        const id = communityId(
          sourceIp,
          destinationIp,
          protocol,
          () => readPort(fieldDefaults.source_port!),
          () => readPort(fieldDefaults.destination_port!),
          readOptional(fieldDefaults.icmp_type!),
          readOptional(fieldDefaults.icmp_code!),
          seed,
        );
        setFieldValue(source, fieldDefaults.target_field!, id);
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "set_security_user") {
      const targetField = typeof config.field === "string" ? config.field : "";
      if (!targetField) return fail("processor [set_security_user] requires a field");
      const securityContext = this.#ingestSecurityContext.getStore();
      if (!securityContext?.securityEnabled) {
        return fail("Security (authentication) is not enabled on this cluster, so there is no active user - the [set_security_user] processor cannot be used without security");
      }
      const principal = securityContext.principal;
      if (!principal) {
        return fail("There is no authenticated user - the [set_security_user] processor requires an authenticated user");
      }
      const configuredProperties = config.properties;
      if (configuredProperties !== undefined && configuredProperties !== null
        && (!Array.isArray(configuredProperties) || !configuredProperties.every((property) => typeof property === "string"))) {
        return fail("[properties] property must be a list of strings");
      }
      const properties = new Set((Array.isArray(configuredProperties)
        ? configuredProperties as string[]
        : ["USERNAME", "FULL_NAME", "EMAIL", "ROLES", "METADATA", "API_KEY", "REALM", "AUTHENTICATION_TYPE"])
        .map((property) => property.toUpperCase()));
      const currentUserValue = getFieldValue(source, targetField);
      const user = currentUserValue !== null && typeof currentUserValue === "object" && !Array.isArray(currentUserValue)
        ? currentUserValue as Record<string, unknown>
        : {};
      const isServiceAccount = principal.authenticationType === "service_account";
      if (properties.has("USERNAME")) user.username = principal.username;
      if (properties.has("FULL_NAME")) {
        const fullName = principal.full_name ?? (principal.serviceAccount
          ? `Service account - ${principal.serviceAccount.namespace}/${principal.serviceAccount.service}`
          : undefined);
        if (fullName !== undefined && fullName !== null) user.full_name = fullName;
      }
      if (properties.has("EMAIL") && principal.email !== undefined && principal.email !== null) user.email = principal.email;
      if (properties.has("ROLES") && !isServiceAccount && principal.roles.length > 0) user.roles = [...principal.roles];
      if (properties.has("METADATA") && Object.keys(principal.metadata).length > 0) user.metadata = clone(principal.metadata);
      if (properties.has("API_KEY") && principal.authenticationType === "api_key" && principal.apiKey) {
        const apiKeyValue = user.api_key;
        const apiKey = apiKeyValue !== null && typeof apiKeyValue === "object" && !Array.isArray(apiKeyValue)
          ? apiKeyValue as Record<string, unknown>
          : {};
        apiKey.name = principal.apiKey.name;
        apiKey.id = principal.apiKey.id;
        if (Object.keys(principal.apiKey.metadata).length > 0) apiKey.metadata = clone(principal.apiKey.metadata);
        user.api_key = apiKey;
      }
      if (properties.has("REALM")) {
        const apiKey = principal.authenticationType === "api_key" ? principal.apiKey : undefined;
        const realm = apiKey
          ? { name: apiKey.realm, type: apiKey.realmType }
          : principal.serviceAccount
            ? { name: "_service_account", type: "_service_account" }
            : principal.lookupRealm ?? principal.authenticationRealm;
        if (realm) {
          const realmValue = user.realm;
          const realmField = realmValue !== null && typeof realmValue === "object" && !Array.isArray(realmValue)
            ? realmValue as Record<string, unknown>
            : {};
          if (realm.name !== undefined && realm.name !== null) realmField.name = realm.name;
          if (realm.type !== undefined && realm.type !== null) realmField.type = realm.type;
          if (Object.keys(realmField).length > 0) user.realm = realmField;
        }
      }
      if (properties.has("AUTHENTICATION_TYPE")) {
        user.authentication_type = principal.authenticationType === "api_key" ? "API_KEY"
          : principal.authenticationType === "bearer" ? "TOKEN"
            : principal.authenticationType === "internal" ? "INTERNAL" : "REALM";
      }
      setFieldValue(source, targetField, user);
    } else if (name === "fingerprint") {
      const rawFields = config.fields;
      if (!Array.isArray(rawFields) || !rawFields.every((entry) => typeof entry === "string")) {
        return fail("[fields] must be an array of strings");
      }
      if (rawFields.length === 0) return fail("[fields] must specify at least one field");
      for (const property of ["target_field", "salt", "method"] as const) {
        if (Object.hasOwn(config, property) && typeof config[property] !== "string") {
          return fail(`[${property}] must be a string`);
        }
      }
      if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
        return fail("[ignore_missing] must be a boolean");
      }
      const method = typeof config.method === "string" ? config.method : "SHA-1";
      const supportedMethods = ["MD5", "SHA-1", "SHA-256", "SHA-512", "MurmurHash3"];
      if (!supportedMethods.includes(method)) {
        return fail(`[${method}] must be one of the supported hash methods [${supportedMethods.join(", ")}]`);
      }
      const values: Array<{ field: string; value: unknown }> = [];
      for (const sourceField of [...rawFields as string[]].sort()) {
        const sourceValue = getFieldValue(source, sourceField);
        if (sourceValue === undefined || sourceValue === null) {
          if (config.ignore_missing === true) continue;
          return fail(`missing field [${sourceField}] when calculating fingerprint`);
        }
        values.push({ field: sourceField, value: sourceValue });
      }
      if (values.length === 0) return;
      const targetField = typeof config.target_field === "string" ? config.target_field : "fingerprint";
      const salt = typeof config.salt === "string" ? config.salt : "";
      try {
        const numberTokens = filterJsonNumberTokens(source, jsonNumberTokensFor(source));
        setFieldValue(source, targetField, fingerprintIngestFields(values, method, salt, numberTokens));
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "network_direction") {
      for (const property of ["source_ip", "destination_ip", "target_field", "internal_networks_field"] as const) {
        if (Object.hasOwn(config, property) && typeof config[property] !== "string") {
          return fail(`[${property}] must be a string`);
        }
      }
      if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
        return fail("[ignore_missing] must be a boolean");
      }
      const sourceIpField = typeof config.source_ip === "string" ? config.source_ip : "source.ip";
      const destinationIpField = typeof config.destination_ip === "string" ? config.destination_ip : "destination.ip";
      const targetField = typeof config.target_field === "string" ? config.target_field : "network.direction";
      const ignoreMissing = config.ignore_missing !== false;
      const hasNetworks = Object.hasOwn(config, "internal_networks");
      const internalNetworksField = typeof config.internal_networks_field === "string" ? config.internal_networks_field : undefined;
      if (!hasNetworks && internalNetworksField === undefined) {
        return fail("[internal_networks] or [internal_networks_field] must be specified");
      }
      if (hasNetworks && internalNetworksField !== undefined) {
        return fail("[internal_networks] and [internal_networks_field] cannot both be used in the same processor");
      }
      let internalNetworks: string[];
      if (internalNetworksField !== undefined) {
        const configuredNetworks = getFieldValue(source, internalNetworksField);
        if (configuredNetworks === undefined || configuredNetworks === null) {
          if (ignoreMissing) return;
          return fail("unable to calculate network direction from document");
        }
        if (!Array.isArray(configuredNetworks)) {
          return fail(`field [${internalNetworksField}] of type [${ingestJavaTypeName(configuredNetworks)}] cannot be cast to [java.util.List]`);
        }
        if (!configuredNetworks.every((network) => typeof network === "string")) {
          return fail(`field [${internalNetworksField}] must contain only strings`);
        }
        internalNetworks = configuredNetworks as string[];
      } else {
        if (!Array.isArray(config.internal_networks) || !config.internal_networks.every((network) => typeof network === "string")) {
          return fail("[internal_networks] must be an array of strings");
        }
        internalNetworks = (config.internal_networks as string[]).map((template) => template.replace(/\{\{([^{}]+)\}\}/gu,
          (_match, path: string) => String(getFieldValue(source, path.trim()) ?? "")));
      }
      const sourceIp = getFieldValue(source, sourceIpField);
      const destinationIp = getFieldValue(source, destinationIpField);
      if (sourceIp === undefined || sourceIp === null || destinationIp === undefined || destinationIp === null) {
        if (ignoreMissing) return;
        return fail("unable to calculate network direction from document");
      }
      if (typeof sourceIp !== "string") {
        return fail(`field [${sourceIpField}] of type [${ingestJavaTypeName(sourceIp)}] cannot be cast to [java.lang.String]`);
      }
      if (typeof destinationIp !== "string") {
        return fail(`field [${destinationIpField}] of type [${ingestJavaTypeName(destinationIp)}] cannot be cast to [java.lang.String]`);
      }
      try {
        setFieldValue(source, targetField, networkDirection(sourceIp, destinationIp, internalNetworks));
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }
    } else if (name === "gsub") {
      const target = requiredField();
      if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [gsub]`);
      const pattern = new RegExp(String(config.pattern ?? ""), "g");
      setFieldValue(source, target, value.replace(pattern, String(config.replacement ?? "")));
    } else if (name === "split") {
      const target = requiredField();
      if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [split]`);
      setFieldValue(source, String(config.target_field ?? target), value.split(String(config.separator ?? ",")));
    } else if (name === "join") {
      const target = requiredField();
      if (!Array.isArray(value)) return fail(`field [${target}] must be an array for processor [join]`);
      setFieldValue(source, String(config.target_field ?? target), value.join(String(config.separator ?? ",")));
    } else if (name === "json") {
      const target = requiredField();
      if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
      const input = value === null ? "null" : String(value);
      const allowDuplicateKeys = config.allow_duplicate_keys === true;
      const strictJsonParsing = config.strict_json_parsing !== false;
      let parsed: ReturnType<typeof parseIngestJson>;
      try {
        parsed = parseIngestJson(input, allowDuplicateKeys, strictJsonParsing);
      } catch (error) {
        return fail(error instanceof Error ? error.message : String(error));
      }

      const existingNumberTokens = jsonNumberTokensFor(source);
      if (config.add_to_root === true) {
        if (parsed.value === null || typeof parsed.value !== "object" || Array.isArray(parsed.value)) {
          return fail("cannot add non-map fields to root of document");
        }
        const incoming = parsed.value as Record<string, unknown>;
        const strategy = String(config.add_to_root_conflict_strategy ?? "replace").toLowerCase();
        const merged = mergeIngestJsonRoot(source, incoming, strategy === "merge");
        replaceIngestDocumentSource(source, merged);
        attachJsonNumberTokens(source, mergeJsonNumberTokens(
          existingNumberTokens,
          incoming,
          parsed.numberTokens,
          source,
        ));
      } else {
        const targetField = typeof config.target_field === "string" ? config.target_field : target;
        const partial: DocumentSource = {};
        setFieldValue(partial, targetField, parsed.value);
        setFieldValue(source, targetField, parsed.value);
        attachJsonNumberTokens(source, mergeJsonNumberTokens(
          existingNumberTokens,
          partial,
          ingestJsonNumberTokensAtTarget(parsed.numberTokens, targetField),
          source,
        ));
      }
    } else if (name === "date") {
      const target = requiredField();
      if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
      const input = value === null ? "null" : String(value);
      if (!Array.isArray(config.formats) || !config.formats.every((format) => typeof format === "string")) {
        return fail("processor [date] requires [formats] to be a list of strings");
      }
      const renderTemplate = (template: string): string => template.replace(
        /\{\{\{\s*([^{}]+?)\s*\}\}\}|\{\{\s*([^{}]+?)\s*\}\}/gu,
        (_match, unescaped: string | undefined, escaped: string | undefined) => {
          const fieldName = (unescaped ?? escaped ?? "").trim();
          const templateValue = getFieldValue(source, fieldName);
          return templateValue === undefined || templateValue === null ? "" : String(templateValue);
        },
      );
      const rawTimezone = typeof config.timezone === "string" ? renderTemplate(config.timezone) : "UTC";
      const rawLocale = typeof config.locale === "string" ? renderTemplate(config.locale) : "ENGLISH";
      const outputFormat = typeof config.output_format === "string" ? config.output_format : "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
      try {
        new Intl.DateTimeFormat("en-US", { timeZone: rawTimezone });
        const locale = normalizeIngestLocale(rawLocale);
        const parsed = parseIngestDateValue(value, config.formats as string[], rawTimezone, locale);
        if (!parsed) {
          throw new ApiError(
            400,
            "ingest_processor_exception",
            `unable to parse date [${input}]`,
            ingestDateParseFailureCause(input, config.formats as string[]),
          );
        }
        const output = formatIngestIndexDate(parsed.date, outputFormat, rawTimezone, locale, parsed.nanosecond);
        setFieldValue(source, String(config.target_field ?? "@timestamp"), output);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        throw new ApiError(400, "ingest_processor_exception", `unable to parse date [${input}]`, error);
      }
    } else if (name === "fail") {
      return fail(String(config.message ?? "ingest pipeline processor failed"));
    } else {
      return fail(`unsupported ingest processor [${name}]`);
    }
  }

  async createDataStream(name: string): Promise<DataStreamMetadata> {
    assertDataStreamName(name);
    return this.#mutex.runExclusive(async () => this.#createDataStreamUnlocked(name));
  }

  async #createDataStreamUnlocked(name: string): Promise<DataStreamMetadata> {
    if (this.#resourceNameExists(name)) {
      throw conflict("resource_already_exists_exception", `[${name}] already exists`);
    }
    const match = this.#matchingIndexTemplate(name);
    if (!match || !match[1].data_stream) {
      throw badRequest(`a matching index template with data_stream enabled is required for [${name}]`);
    }
    const [templateName, template] = match;
    const streamConfig = template.data_stream!;
    const definition = this.#templateDefinition(name, {});
    if (definition.lifecycle) validateDataStreamLifecycle(definition.lifecycle);
    const timestamp = streamConfig.timestamp_field;
    const timestampField = typeof timestamp === "string"
      ? timestamp
      : (timestamp && typeof timestamp === "object" && "name" in timestamp ? String((timestamp as { name: unknown }).name) : "@timestamp");
    const generation = 1;
    const backingName = this.#dataStreamBackingIndexName(name, generation);
    if (this.#resourceNameExists(backingName)) {
      throw conflict("resource_already_exists_exception", `index [${backingName}] already exists`);
    }
    const aliases = clone(definition.aliases ?? {});
    this.#assertDataStreamAliasesAvailable(name, aliases, backingName);
    const backingIndex = this.#makeDataStreamBackingMetadata(backingName, definition);
    const dataStream: DataStreamMetadata = {
      name,
      aliases,
      timestampField,
      generation,
      indices: [backingName],
      createdAt: new Date().toISOString(),
      templateName,
      hidden: streamConfig.hidden === true,
      allowCustomRouting: streamConfig.allow_custom_routing === true,
      settingsOverride: {},
      mappingsOverride: {},
      options: normalizeDataStreamOptions(definition.data_stream_options ?? {}),
      failureStore: { generation: 0, indices: [] },
      ...(definition.lifecycle ? { lifecycle: clone(definition.lifecycle) } : {}),
    };
    const event: StoreEvent = { type: "put-data-stream", dataStream, backingIndex };
    await this.#eventLog.append(event);
    this.#applyEvent(event);
    return clone(dataStream);
  }

  async migrateIndexAliasToDataStream(name: string): Promise<DataStreamMetadata> {
    assertDataStreamName(name);
    return this.#mutex.runExclusive(async () => {
      const aliasIndices = this.#aliasTargets(name);
      if (aliasIndices.length === 0) {
        if (this.#dataStreams.has(name) || this.#dataStreamAliasTargets(name).length > 0) {
          throw badRequest(`[${name}] is not an index alias`);
        }
        throw notFound("alias_not_found_exception", `alias [${name}] not found`);
      }
      if (this.#dataStreams.has(name)) throw conflict("resource_already_exists_exception", `[${name}] already exists`);
      const writeIndices = aliasIndices.filter((state) => asAliasOptions(state.metadata.aliases[name])?.is_write_index === true);
      const writeIndex = writeIndices.length === 1
        ? writeIndices[0]
        : writeIndices.length === 0 && aliasIndices.length === 1
          && asAliasOptions(aliasIndices[0]!.metadata.aliases[name])?.is_write_index !== false
          ? aliasIndices[0]
          : undefined;
      if (!writeIndex || writeIndices.length > 1) {
        throw badRequest(`index alias [${name}] must have exactly one write index`);
      }

      const match = this.#matchingIndexTemplate(name);
      if (!match || !match[1].data_stream) {
        throw badRequest(`a matching index template with data_stream enabled is required for [${name}]`);
      }
      const [templateName, template] = match;
      const streamConfig = template.data_stream!;
      const definition = this.#templateDefinition(name, {});
      if (definition.lifecycle) validateDataStreamLifecycle(definition.lifecycle);
      const timestampSetting = streamConfig.timestamp_field;
      const timestampField = typeof timestampSetting === "string"
        ? timestampSetting
        : timestampSetting && typeof timestampSetting === "object" && "name" in timestampSetting
          ? String((timestampSetting as { name: unknown }).name)
          : "@timestamp";

      for (const state of aliasIndices) {
        const options = asAliasOptions(state.metadata.aliases[name]) ?? {};
        const unsupported = ["filter", "routing", "index_routing", "search_routing"].find((field) => Object.hasOwn(options, field));
        if (unsupported) throw badRequest(`index alias [${name}] cannot use [${unsupported}] when migrating to a data stream`);
        const timestampMapping = mappingAtPath(state.metadata.mappings, "@timestamp").mapping;
        if (timestampMapping?.type !== "date" && timestampMapping?.type !== "date_nanos") {
          throw badRequest(`index [${state.metadata.name}] must map [@timestamp] as [date] or [date_nanos]`);
        }
        if (timestampField !== "@timestamp") {
          const configuredMapping = mappingAtPath(state.metadata.mappings, timestampField).mapping;
          if (configuredMapping?.type !== "date" && configuredMapping?.type !== "date_nanos") {
            throw badRequest(`index [${state.metadata.name}] must map [${timestampField}] as [date] or [date_nanos]`);
          }
        }
      }

      const ordered = aliasIndices
        .filter((state) => state !== writeIndex)
        .sort((left, right) => left.metadata.createdAt.localeCompare(right.metadata.createdAt)
          || left.metadata.name.localeCompare(right.metadata.name));
      ordered.push(writeIndex);
      const generationSuffix = /-(\d+)$/.exec(writeIndex.metadata.name);
      const generation = Math.max(ordered.length, generationSuffix ? Number(generationSuffix[1]) : 1);
      const streamAliases = clone(definition.aliases ?? {});
      this.#assertDataStreamAliasesAvailable(name, streamAliases, writeIndex.metadata.name);
      const dataStream: DataStreamMetadata = {
        name,
        aliases: streamAliases,
        timestampField,
        generation,
        indices: ordered.map((state) => state.metadata.name),
        createdAt: new Date().toISOString(),
        templateName,
        hidden: streamConfig.hidden === true,
        allowCustomRouting: streamConfig.allow_custom_routing === true,
        settingsOverride: {},
        mappingsOverride: {},
        options: normalizeDataStreamOptions(definition.data_stream_options ?? {}),
        failureStore: { generation: 0, indices: [] },
        ...(definition.lifecycle ? { lifecycle: clone(definition.lifecycle) } : {}),
      };
      const backingIndices = ordered.map((state) => {
        const aliases = { ...state.metadata.aliases };
        delete aliases[name];
        return {
          ...state.metadata,
          aliases,
          settings: { ...state.metadata.settings, "index.hidden": true },
        };
      });
      const event: StoreEvent = { type: "migrate-index-alias-to-data-stream", dataStream, backingIndices };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return clone(dataStream);
    });
  }

  getDataStreams(
    patterns?: string,
    options: { allowNoMatch?: boolean; includeAliases?: boolean } = {},
  ): DataStreamMetadata[] {
    const requested = patterns?.split(",").map((part) => part.trim()).filter(Boolean);
    const streams = [...this.#dataStreams.values()].filter((stream) =>
      !requested?.length || requested.includes("*") || requested.includes("_all") || requested.some((pattern) =>
        wildcardMatch(pattern, stream.name)
        || options.includeAliases !== false && Object.keys(stream.aliases ?? {}).some((alias) => wildcardMatch(pattern, alias)))
    );
    if (!options.allowNoMatch && requested?.length && streams.length === 0 && requested.every((pattern) => !pattern.includes("*") && !pattern.includes("?"))) {
      throw notFound("resource_not_found_exception", `no such data stream [${requested.join(",")}]`);
    }
    return streams.sort((left, right) => left.name.localeCompare(right.name)).map(clone);
  }

  async promoteDataStream(name: string): Promise<void> {
    return this.#mutex.runExclusive(async () => {
      const stream = this.#dataStreams.get(name);
      if (!stream) throw notFound("resource_not_found_exception", `data stream [${name}] not found`);
      const dataStream = { ...clone(stream), replicated: false };
      const event: StoreEvent = {
        type: "promote-data-stream",
        dataStream,
      };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async deleteDataStream(name: string): Promise<void> {
    return this.#mutex.runExclusive(async () => {
      const stream = this.#dataStreams.get(name);
      if (!stream) throw notFound("resource_not_found_exception", `data stream [${name}] not found`);
      const metadata = [...stream.indices, ...(stream.failureStore?.indices ?? [])].flatMap((index) => {
        const state = this.#indices.get(index);
        return state ? [state.metadata] : [];
      });
      const event: StoreEvent = { type: "delete-data-stream", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      for (const indexMetadata of metadata) await this.#shardDataStore.deleteIndex(indexMetadata);
    });
  }

  async modifyDataStreams(actions: DataStreamModifyAction[]): Promise<void> {
    return this.#mutex.runExclusive(async () => {
      const originalStreams = this.#dataStreams;
      const originalIndices = this.#indices;
      const workingStreams = new Map([...originalStreams].map(([name, stream]) => [name, clone(stream)]));
      const workingIndices = new Map([...originalIndices].map(([name, state]) => [name, clone(state.metadata)]));
      const deletedIndices = new Map<string, IndexMetadata>();

      for (const action of actions) {
        if (!action.dataStream || !action.index) throw badRequest("data stream modify actions require [data_stream] and [index]");
        const stream = workingStreams.get(action.dataStream);
        if (!stream) throw notFound("resource_not_found_exception", `data stream [${action.dataStream}] not found`);
        const metadata = workingIndices.get(action.index);
        if (!metadata) throw notFound("index_not_found_exception", `no such index [${action.index}]`);
        const failureIndices = stream.failureStore?.indices ?? [];
        const selectedIndices = action.failureStore === true ? failureIndices : stream.indices;
        const position = selectedIndices.indexOf(action.index);

        if (action.action === "add_backing_index") {
          if (position !== -1) throw badRequest(`index [${action.index}] is already a backing index of data stream [${stream.name}]`);
          const owner = [...workingStreams.values()].find((candidate) =>
            candidate.indices.includes(action.index) || candidate.failureStore?.indices.includes(action.index));
          if (owner) throw badRequest(`index [${action.index}] is already a backing index of data stream [${owner.name}]`);
          if (action.failureStore === true) {
            stream.failureStore ??= { generation: 0, indices: [] };
            stream.failureStore.indices.push(action.index);
          } else stream.indices.push(action.index);
          metadata.settings = { ...metadata.settings, "index.hidden": true };
        } else {
          if (position === -1) throw badRequest(`index [${action.index}] is not a backing index of data stream [${stream.name}]`);
          if (position === selectedIndices.length - 1) {
            throw badRequest(`write index [${action.index}] cannot be removed from data stream [${stream.name}]`);
          }
          selectedIndices.splice(position, 1);
          if (action.action === "delete_backing_index") {
            deletedIndices.set(action.index, metadata);
            workingIndices.delete(action.index);
          } else {
            metadata.settings = { ...metadata.settings, "index.hidden": false };
          }
        }
      }

      const updatedDataStreams = [...workingStreams].flatMap(([name, stream]) => {
        const current = originalStreams.get(name);
        return current && JSON.stringify(current) !== JSON.stringify(stream) ? [stream] : [];
      });
      const updatedIndexNames = new Set([...workingIndices.keys()]);
      const updatedIndices = [...updatedIndexNames].flatMap((name) => {
        const current = originalIndices.get(name)?.metadata;
        const metadata = workingIndices.get(name);
        return current && metadata && JSON.stringify(current.settings) !== JSON.stringify(metadata.settings) ? [metadata] : [];
      });
      const removed = [...deletedIndices.values()];
      if (updatedDataStreams.length === 0 && updatedIndices.length === 0 && removed.length === 0) return;
      const event: StoreEvent = { type: "modify-data-streams", updatedDataStreams, updatedIndices, deletedIndices: removed };
      await this.#eventLog.append(event);
      await this.#applyCommittedEvent(event);
    });
  }

  async downsampleDataStreamIndex(
    sourceIndex: string,
    targetIndex: string,
    configuration: DownsampleConfiguration,
    options: { lifecycleReplacement?: boolean; ilmState?: IndexMetadata["ilm"] } = {},
  ): Promise<void> {
    assertIndexName(targetIndex);
    await this.#mutex.runExclusive(async () => {
      if (!Number.isSafeInteger(configuration.interval_milliseconds) || configuration.interval_milliseconds <= 0) {
        throw badRequest("downsample interval must be a positive whole-millisecond duration");
      }
      const source = this.#indices.get(sourceIndex);
      if (!source) throw notFound("index_not_found_exception", `no such index [${sourceIndex}]`);
      this.#assertIndexMetadataReadable(source.metadata);
      this.#assertIndexReadable(source);

      const stream = [...this.#dataStreams.values()].find((candidate) => candidate.indices.includes(sourceIndex));
      if (!stream && options.lifecycleReplacement !== true) {
        throw badRequest(`index [${sourceIndex}] is not a backing index of a data stream`);
      }
      const position = stream?.indices.indexOf(sourceIndex) ?? -1;
      if (stream && position === stream.indices.length - 1) {
        throw badRequest(`current write index [${sourceIndex}] of a data stream cannot be downsampled`);
      }
      if (getSetting(source.metadata.settings, "index.mode") !== "time_series") {
        throw badRequest(`index [${sourceIndex}] must be a time series index to be downsampled`);
      }
      if (!settingEnabled(source.metadata.settings, "index.blocks.write")) {
        throw badRequest(`index [${sourceIndex}] must be read-only before it can be downsampled`);
      }
      if (source.metadata.downsample) {
        const previous = source.metadata.downsample;
        if (configuration.interval_milliseconds <= previous.interval_milliseconds
          || configuration.interval_milliseconds % previous.interval_milliseconds !== 0) {
          throw badRequest(`downsample interval [${configuration.fixed_interval}] must be a multiple of the source interval [${previous.fixed_interval}]`);
        }
        if (configuration.sampling_method !== previous.sampling_method) {
          throw badRequest(`downsample sampling method [${configuration.sampling_method}] must match the source method [${previous.sampling_method}]`);
        }
      }
      if (this.#resourceNameExists(targetIndex)) {
        throw conflict("resource_already_exists_exception", `index [${targetIndex}] already exists`);
      }

      const timestampField = stream?.timestampField ?? "@timestamp";
      const result = downsampleTimeSeriesDocuments(
        documentsForIndex(source).map((document) => ({ id: document.id, source: document.source })),
        source.metadata.mappings,
        timestampField,
        configuration.interval_milliseconds,
        configuration.sampling_method,
        typeof getSetting(source.metadata.settings, "index.time_series.temporality_field") === "string"
          ? String(getSetting(source.metadata.settings, "index.time_series.temporality_field"))
          : undefined,
      );
      const targetSettings = flattenSettings(source.metadata.settings);
      delete targetSettings["index.blocks.write"];
      delete targetSettings["index.blocks.read_only"];
      delete targetSettings["index.blocks.read_only_allow_delete"];
      if (stream) targetSettings["index.hidden"] = true;
      const targetMetadata = this.#makeIndexMetadata(targetIndex, {
        settings: targetSettings,
        mappings: result.mappings,
      });
      targetMetadata.createdAt = source.metadata.createdAt;

      let targetCreated = false;
      let replacementAppended = false;
      try {
        const createEvent: StoreEvent = { type: "create-index", metadata: targetMetadata };
        await this.#eventLog.append(createEvent);
        this.#applyEvent(createEvent);
        targetCreated = true;

        const indexedAt = new Date().toISOString();
        for (const document of result.documents) {
          await this.#putDocumentUnlocked(targetIndex, document.id, document.source, {}, {
            version: 1,
            indexedAt,
          });
        }

        const targetState = this.#indices.get(targetIndex);
        if (!targetState) throw new Error(`downsample target index [${targetIndex}] disappeared during creation`);
        const completedTarget: IndexMetadata = {
          ...targetState.metadata,
          createdAt: source.metadata.createdAt,
          settings: {
            ...targetState.metadata.settings,
            "index.blocks.write": true,
            ...(stream ? { "index.hidden": true } : {}),
          },
          aliases: stream ? targetState.metadata.aliases : clone(source.metadata.aliases),
          ...(options.ilmState ? { ilm: clone(options.ilmState) } : {}),
          downsample: {
            fixed_interval: configuration.fixed_interval,
            interval_milliseconds: configuration.interval_milliseconds,
            sampling_method: configuration.sampling_method,
            origin_index_name: source.metadata.downsample?.origin_index_name ?? source.metadata.name,
          },
        };
        const replacementEvent: StoreEvent = stream
          ? {
            type: "modify-data-streams",
            updatedIndices: [completedTarget],
            updatedDataStreams: [{
              ...stream,
              indices: stream.indices.map((index, indexPosition) => indexPosition === position ? targetIndex : index),
            }],
            deletedIndices: [source.metadata],
          }
          : {
            type: "update-aliases",
            updatedIndices: [completedTarget],
            deletedIndices: [source.metadata],
          };
        await this.#eventLog.append(replacementEvent);
        replacementAppended = true;
        await this.#applyCommittedEvent(replacementEvent);
      } catch (error) {
        if (targetCreated && !replacementAppended) {
          try {
            const deleteEvent: StoreEvent = { type: "delete-index", index: targetIndex };
            await this.#eventLog.append(deleteEvent);
            this.#applyEvent(deleteEvent);
            await this.#shardDataStore.deleteIndex(targetMetadata);
          } catch {
            // Preserve the transformation error when target cleanup also fails.
          }
        }
        throw error;
      }
    });
  }

  async updateDataStreamConfiguration(
    patterns: string,
    changes: DataStreamConfigurationUpdate,
    dryRun = false,
  ): Promise<DataStreamMetadata[]> {
    return this.#mutex.runExclusive(async () => {
      const streams = this.getDataStreams(patterns);
      const updated: DataStreamMetadata[] = [];
      for (const stream of streams) {
        const next = clone(stream);
        if (changes.settings) next.settingsOverride = mergeRecords(next.settingsOverride ?? {}, changes.settings);
        if (changes.mappings) next.mappingsOverride = mergeRecords(next.mappingsOverride ?? {}, changes.mappings);
        if (changes.options === null) next.options = {};
        else if (changes.options) next.options = normalizeDataStreamOptions(mergeRecords(next.options ?? {}, changes.options));
        if (changes.lifecycle === null) delete next.lifecycle;
        else if (changes.lifecycle) {
          next.lifecycle = mergeRecords(next.lifecycle ?? {}, changes.lifecycle);
          validateDataStreamLifecycle(next.lifecycle);
        }
        if (!dryRun) {
          const event: StoreEvent = { type: "put-data-stream", dataStream: next };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
        }
        updated.push(next);
      }
      return updated;
    });
  }

  async rolloverDataStream(
    name: string,
    newIndex?: string,
    dryRun = false,
    conditions: Record<string, unknown> = {},
  ): Promise<{ oldIndex: string; newIndex: string; rolledOver: boolean; conditions: Record<string, boolean> }> {
    return this.#mutex.runExclusive(async () => {
      const stream = this.#dataStreams.get(name);
      if (!stream) throw notFound("resource_not_found_exception", `data stream [${name}] not found`);
      if (stream.replicated === true) {
        throw conflict("illegal_state_exception", `replicated data stream [${name}] can only roll over when its leader data stream rolls over`);
      }
      const oldIndex = stream.indices.at(-1)!;
      const current = this.#indices.get(oldIndex)!;
      const conditionResults = rolloverConditions(current, conditions);
      const rolledOver = Object.keys(conditionResults).length === 0 || rolloverConditionsMet(conditionResults);
      const generation = stream.generation + 1;
      const backingName = newIndex ?? this.#dataStreamBackingIndexName(name, generation);
      assertIndexName(backingName);
      if (this.#indices.has(backingName)) throw conflict("resource_already_exists_exception", `index [${backingName}] already exists`);
      if (!rolledOver || dryRun) return { oldIndex, newIndex: backingName, rolledOver, conditions: conditionResults };
      const definition = this.#templateDefinition(name, {
        settings: stream.settingsOverride ?? {},
        mappings: stream.mappingsOverride ?? {},
      });
      const backingIndex = this.#makeDataStreamBackingMetadata(backingName, definition);
      const updated: DataStreamMetadata = { ...stream, generation, indices: [...stream.indices, backingName] };
      const event: StoreEvent = { type: "put-data-stream", dataStream: updated, backingIndex };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { oldIndex, newIndex: backingName, rolledOver: true, conditions: conditionResults };
    });
  }

  async rolloverDataStreamFailureStore(
    name: string,
    newIndex?: string,
    dryRun = false,
    conditions: Record<string, unknown> = {},
  ): Promise<{ oldIndex: string; newIndex: string; rolledOver: boolean; conditions: Record<string, boolean> }> {
    return this.#mutex.runExclusive(async () => {
      const stream = this.#dataStreams.get(name);
      if (!stream) throw notFound("resource_not_found_exception", `data stream [${name}] not found`);
      const failureStore = stream.failureStore ?? { generation: 0, indices: [] };
      const oldIndex = failureStore.indices.at(-1);
      if (!oldIndex) throw conflict("illegal_state_exception", `failure store for data stream [${name}] has no write index`);
      const current = this.#indices.get(oldIndex);
      if (!current) throw notFound("index_not_found_exception", `failure store write index [${oldIndex}] not found`);
      const conditionResults = rolloverConditions(current, conditions);
      const rolledOver = Object.keys(conditionResults).length === 0 || rolloverConditionsMet(conditionResults);
      const generation = failureStore.generation + 1;
      const backingName = newIndex ?? this.#dataStreamFailureIndexName(name, generation);
      assertIndexName(backingName);
      if (this.#resourceNameExists(backingName)) {
        throw conflict("resource_already_exists_exception", `index [${backingName}] already exists`);
      }
      if (!rolledOver || dryRun) return { oldIndex, newIndex: backingName, rolledOver, conditions: conditionResults };
      const failureStoreIndex = this.#makeDataStreamFailureMetadata(backingName);
      const updated: DataStreamMetadata = {
        ...stream,
        failureStore: { generation, indices: [...failureStore.indices, backingName] },
      };
      const event: StoreEvent = { type: "put-data-stream", dataStream: updated, failureStoreIndex };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { oldIndex, newIndex: backingName, rolledOver: true, conditions: conditionResults };
    });
  }

  async rolloverAlias(
    alias: string,
    newIndex?: string,
    dryRun = false,
    conditions: Record<string, unknown> = {},
  ): Promise<{ oldIndex: string; newIndex: string; rolledOver: boolean; conditions: Record<string, boolean> }> {
    return this.#mutex.runExclusive(async () => {
      const targets = this.#aliasTargets(alias);
      if (targets.length === 0) throw notFound("alias_not_found_exception", `alias [${alias}] not found`);
      const writeTargets = targets.filter((state) => {
        const options = asAliasOptions(state.metadata.aliases[alias]);
        return options?.is_write_index === true;
      });
      const current = writeTargets.length === 1 ? writeTargets[0] : targets.length === 1 ? targets[0] : undefined;
      if (!current) throw badRequest(`alias [${alias}] has multiple indices and requires one write index`);
      const oldIndex = current.metadata.name;
      const conditionResults = rolloverConditions(current, conditions);
      const rolledOver = Object.keys(conditionResults).length === 0 || rolloverConditionsMet(conditionResults);
      const suffix = /^(.*?)-(\d+)$/.exec(oldIndex);
      const generatedName = suffix ? `${suffix[1]}-${String(Number(suffix[2]) + 1).padStart(6, "0")}` : `${oldIndex}-000001`;
      const backingName = newIndex ?? generatedName;
      assertIndexName(backingName);
      if (this.#indices.has(backingName)) throw conflict("resource_already_exists_exception", `index [${backingName}] already exists`);
      if (!rolledOver || dryRun) return { oldIndex, newIndex: backingName, rolledOver, conditions: conditionResults };
      const oldOptions = asAliasOptions(current.metadata.aliases[alias]) ?? {};
      const oldMetadata: IndexMetadata = {
        ...current.metadata,
        aliases: { ...current.metadata.aliases, [alias]: { ...oldOptions, is_write_index: false } },
      };
      const definition = this.#templateDefinition(backingName, { aliases: { [alias]: { is_write_index: true } } });
      const newMetadata = this.#makeIndexMetadata(backingName, definition);
      const event: StoreEvent = { type: "rollover-alias", oldMetadata, newMetadata };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      return { oldIndex, newIndex: backingName, rolledOver: true, conditions: conditionResults };
    });
  }

  dataStreamStats(patterns?: string): Array<{ dataStream: string; backingIndices: number; maximumTimestamp: number; storeSizeBytes: number }> {
    return this.getDataStreams(patterns).map((stream) => {
      let maximumTimestamp = 0;
      let storeSizeBytes = 0;
      for (const indexName of stream.indices) {
        const state = this.#indices.get(indexName);
        if (!state) continue;
        for (const document of documentsForIndex(state)) {
          storeSizeBytes += Buffer.byteLength(JSON.stringify(document.source));
          const value = document.source[stream.timestampField];
          const timestamp = typeof value === "number" ? value : typeof value === "string" ? Date.parse(value) : Number.NaN;
          if (Number.isFinite(timestamp)) maximumTimestamp = Math.max(maximumTimestamp, timestamp);
        }
      }
      return { dataStream: stream.name, backingIndices: stream.indices.length, maximumTimestamp, storeSizeBytes };
    });
  }

  getDataStreamLifecycleStats(): {
    data_stream_count: number;
    backing_indices_in_error: number;
    data_streams: Array<{ name: string; backing_indices_in_total: number; backing_indices_in_error: number }>;
  } {
    const streams = this.getDataStreams().filter((stream) => this.#dataStreamLifecycleEnabled(stream));
    const dataStreams = streams.map((stream) => {
      const errors = stream.indices.filter((index) => this.#dataStreamLifecycleErrors.has(index)).length
        + Number(this.#dataStreamLifecycleErrors.has(stream.name));
      return {
        name: stream.name,
        backing_indices_in_total: stream.indices.length,
        backing_indices_in_error: errors,
      };
    });
    return {
      data_stream_count: dataStreams.length,
      backing_indices_in_error: dataStreams.reduce((sum, stream) => sum + stream.backing_indices_in_error, 0),
      data_streams: dataStreams,
    };
  }

  getDataStreamLifecycleError(indexName: string): string | undefined {
    return this.#dataStreamLifecycleErrors.get(indexName);
  }

  async runDataStreamLifecycleIteration(): Promise<void> {
    const now = Date.now();
    const defaultRollover = this.getEffectiveClusterSetting("cluster.lifecycle.default.rollover");
    const configuredRollover = parseDataStreamRolloverConditions(defaultRollover);
    const minimumLifecycleEnabled = this.getEffectiveClusterSetting("data_streams.lifecycle.minimum.enabled") !== false;

    for (const initialStream of this.getDataStreams()) {
      const failureWriteIndex = initialStream.failureStore?.indices.at(-1) ?? initialStream.name;
      try {
        await this.#runFailureStoreRetention(initialStream, now);
      } catch (error) {
        this.#dataStreamLifecycleErrors.set(
          failureWriteIndex,
          error instanceof Error ? error.message : String(error),
        );
      }

      const isConfiguredLifecycle = initialStream.lifecycle !== undefined;
      const lifecycle = initialStream.lifecycle;
      const enabled = lifecycle ? lifecycle.enabled !== false : minimumLifecycleEnabled;
      if (!enabled) {
        this.#dataStreamLifecycleErrors.delete(initialStream.name);
        for (const index of initialStream.indices) this.#dataStreamLifecycleErrors.delete(index);
        continue;
      }

      let currentIndexName = initialStream.indices.at(-1) ?? initialStream.name;
      try {
        const retention = isConfiguredLifecycle
          ? effectiveDataStreamRetention(
              lifecycle,
              this.getEffectiveClusterSetting("data_streams.lifecycle.retention.default"),
              this.getEffectiveClusterSetting("data_streams.lifecycle.retention.max"),
              initialStream.name.startsWith("."),
            )
          : undefined;
        const conditions = resolvedDataStreamRolloverConditions(
          configuredRollover,
          retention?.milliseconds,
        );
        const writeIndex = this.#indices.get(currentIndexName);
        if (writeIndex && this.#dataStreamLifecycleOwnsIndex(writeIndex.metadata)) {
          const result = rolloverConditions(writeIndex, conditions);
          if (rolloverConditionsMet(result)) await this.rolloverDataStream(initialStream.name, undefined, false, conditions);
        }

        if (isConfiguredLifecycle && lifecycle?.enabled !== false && Array.isArray(lifecycle?.downsampling)) {
          const rounds = lifecycle.downsampling.flatMap((rawRound) => {
            if (!rawRound || typeof rawRound !== "object" || Array.isArray(rawRound)) return [];
            const round = rawRound as Record<string, unknown>;
            const after = ilmDurationMilliseconds(round.after);
            const interval = typeof round.fixed_interval === "string"
              ? ilmDurationMilliseconds(round.fixed_interval)
              : undefined;
            return after === undefined || interval === undefined ? [] : [{ round, after, interval }];
          }).sort((left, right) => left.after - right.after || left.interval - right.interval);
          let stream = this.#dataStreams.get(initialStream.name);
          for (let position = 0; stream && position < stream.indices.length - 1; position += 1) {
            let indexName = stream.indices[position]!;
            let state = this.#indices.get(indexName);
            if (!state || !this.#dataStreamLifecycleOwnsIndex(state.metadata)) continue;
            const origination = getSetting(state.metadata.settings, "index.lifecycle.origination_date");
            const originationDate = typeof origination === "number"
              ? origination
              : typeof origination === "string" && /^\d+$/.test(origination) ? Number(origination) : Number.NaN;
            const nextIndex = this.#indices.get(stream.indices[position + 1]!);
            const generationDate = Number.isFinite(originationDate)
              ? originationDate
              : nextIndex ? Date.parse(nextIndex.metadata.createdAt) : Number.NaN;
            if (!Number.isFinite(generationDate)) continue;
            const timeSeriesEndTime = timestampSettingMilliseconds(
              getSetting(state.metadata.settings, "index.time_series.end_time"),
            );
            if (timeSeriesEndTime !== undefined && now <= timeSeriesEndTime) continue;

            for (const { round, after, interval } of rounds) {
              if (now - generationDate < after) continue;
              state = this.#indices.get(indexName);
              if (!state || state.metadata.downsample && interval <= state.metadata.downsample.interval_milliseconds) continue;
              if (!settingEnabled(state.metadata.settings, "index.blocks.write")) {
                await this.putSettings(indexName, { "index.blocks.write": true });
              }
              const sourceMetadata = this.#indices.get(indexName)?.metadata;
              if (!sourceMetadata) continue;
              const configuration: DownsampleConfiguration = {
                fixed_interval: String(round.fixed_interval),
                interval_milliseconds: interval,
                sampling_method: sourceMetadata.downsample?.sampling_method
                  ?? (lifecycle.downsampling_method === "last_value" ? "last_value" : "aggregate"),
              };
              currentIndexName = indexName;
              const targetName = `downsample-${createHash("sha256").update(`${indexName}:${interval}:${randomUUID()}`).digest("hex").slice(0, 28)}`;
              await this.downsampleDataStreamIndex(indexName, targetName, configuration);
              stream = this.#dataStreams.get(initialStream.name);
              indexName = stream?.indices[position] ?? targetName;
            }
          }
        }

        if (isConfiguredLifecycle && lifecycle?.enabled !== false && retention?.milliseconds !== undefined) {
          const stream = this.#dataStreams.get(initialStream.name);
          if (stream) {
            for (let position = 0; position < stream.indices.length - 1; position += 1) {
              const indexName = stream.indices[position]!;
              const state = this.#indices.get(indexName);
              if (!state || !this.#dataStreamLifecycleOwnsIndex(state.metadata)) continue;
              const origination = getSetting(state.metadata.settings, "index.lifecycle.origination_date");
              const originationDate = typeof origination === "number"
                ? origination
                : typeof origination === "string" && /^\d+$/.test(origination) ? Number(origination) : Number.NaN;
              const nextIndex = this.#indices.get(stream.indices[position + 1]!);
              const generationDate = Number.isFinite(originationDate)
                ? originationDate
                : nextIndex ? Date.parse(nextIndex.metadata.createdAt) : Number.NaN;
              const timeSeriesEndTime = timestampSettingMilliseconds(
                getSetting(state.metadata.settings, "index.time_series.end_time"),
              );
              if (Number.isFinite(generationDate) && now - generationDate > retention.milliseconds
                && (timeSeriesEndTime === undefined || now > timeSeriesEndTime)) {
                currentIndexName = indexName;
                await this.modifyDataStreams([{ action: "delete_backing_index", dataStream: stream.name, index: indexName }]);
                this.#dataStreamLifecycleErrors.delete(indexName);
              }
            }
          }
        }

        const updatedStream = this.#dataStreams.get(initialStream.name);
        this.#dataStreamLifecycleErrors.delete(initialStream.name);
        for (const index of updatedStream?.indices ?? initialStream.indices) this.#dataStreamLifecycleErrors.delete(index);
      } catch (error) {
        this.#dataStreamLifecycleErrors.set(
          currentIndexName,
          error instanceof Error ? error.message : String(error),
        );
      }
    }
  }

  async #runFailureStoreRetention(initialStream: DataStreamMetadata, now: number): Promise<void> {
    const options = asAliasOptions(initialStream.options);
    const failureStoreOptions = asAliasOptions(options?.failure_store);
    const lifecycle = asAliasOptions(failureStoreOptions?.lifecycle);
    let stream = this.#dataStreams.get(initialStream.name);
    if (!stream) return;

    const failureIndices = stream.failureStore?.indices ?? [];
    if (lifecycle?.enabled === false) {
      for (const index of failureIndices) this.#dataStreamLifecycleErrors.delete(index);
      return;
    }

    const retention = effectiveFailureStoreRetention(
      lifecycle,
      this.getEffectiveClusterSetting("data_streams.lifecycle.retention.failures_default"),
      this.getEffectiveClusterSetting("data_streams.lifecycle.retention.max"),
    );
    if (retention.milliseconds === undefined) return;

    let position = 0;
    while (true) {
      stream = this.#dataStreams.get(initialStream.name);
      const indices = stream?.failureStore?.indices ?? [];
      if (position >= indices.length - 1) break;

      const indexName = indices[position]!;
      const metadata = this.#indices.get(indexName)?.metadata;
      if (!metadata) {
        position += 1;
        continue;
      }

      const origination = getSetting(metadata.settings, "index.lifecycle.origination_date");
      const originationDate = typeof origination === "number"
        ? origination
        : typeof origination === "string" && /^\d+$/.test(origination) ? Number(origination) : Number.NaN;
      const nextIndexName = indices[position + 1]!;
      const nextIndex = this.#indices.get(nextIndexName);
      const generationDate = Number.isFinite(originationDate)
        ? originationDate
        : nextIndex ? Date.parse(nextIndex.metadata.createdAt) : Number.NaN;

      if (Number.isFinite(generationDate) && now - generationDate > retention.milliseconds) {
        await this.modifyDataStreams([{
          action: "delete_backing_index",
          dataStream: initialStream.name,
          index: indexName,
          failureStore: true,
        }]);
        this.#dataStreamLifecycleErrors.delete(indexName);
      } else {
        this.#dataStreamLifecycleErrors.delete(indexName);
        position += 1;
      }
    }

    const updatedStream = this.#dataStreams.get(initialStream.name);
    for (const index of updatedStream?.failureStore?.indices ?? []) this.#dataStreamLifecycleErrors.delete(index);
  }

  #dataStreamLifecycleEnabled(stream: DataStreamMetadata): boolean {
    if (stream.replicated === true) return false;
    if (stream.lifecycle !== undefined) return stream.lifecycle.enabled !== false;
    return this.getEffectiveClusterSetting("data_streams.lifecycle.minimum.enabled") !== false;
  }

  #dataStreamLifecycleOwnsIndex(metadata: IndexMetadata): boolean {
    const policy = getSetting(metadata.settings, "index.lifecycle.name");
    const preferIlm = getSetting(metadata.settings, "index.lifecycle.prefer_ilm");
    return policy === undefined || preferIlm === false || preferIlm === "false";
  }

  #dataStreamBackingIndexName(name: string, generation: number): string {
    const day = new Date().toISOString().slice(0, 10).replaceAll("-", ".");
    return `.ds-${name}-${day}-${String(generation).padStart(6, "0")}`;
  }

  #dataStreamFailureIndexName(name: string, generation: number): string {
    const day = new Date().toISOString().slice(0, 10).replaceAll("-", ".");
    return `.fs-${name}-${day}-${String(generation).padStart(6, "0")}`;
  }

  #makeDataStreamFailureMetadata(name: string): IndexMetadata {
    return this.#makeIndexMetadata(name, {
      settings: { "index.hidden": true, "index.auto_expand_replicas": "0-1" },
      mappings: {
        dynamic: false,
        properties: {
          "@timestamp": { type: "date" },
          document: {
            properties: {
              id: { type: "keyword" },
              index: { type: "keyword" },
              routing: { type: "keyword" },
              source: { enabled: false },
            },
          },
          error: {
            properties: {
              type: { type: "keyword" },
              message: { type: "text" },
              stack_trace: { type: "text" },
              pipeline: { type: "keyword" },
              pipeline_trace: { type: "keyword" },
              processor_tag: { type: "keyword" },
              processor_type: { type: "keyword" },
            },
          },
        },
      },
    }, "data_hot");
  }

  dataStreamFailureStoreEnabled(name: string): boolean {
    const stream = this.#dataStreams.get(name);
    if (!stream) return false;
    const configured = asAliasOptions(asAliasOptions(stream.options)?.failure_store)?.enabled;
    if (typeof configured === "boolean") return configured;
    const patterns = this.getEffectiveClusterSetting("data_streams.failure_store.enabled");
    return Array.isArray(patterns) && patterns.some((pattern) =>
      typeof pattern === "string" && wildcardMatch(pattern, stream.name));
  }

  #makeIndexMetadata(
    name: string,
    definition: IndexDefinition,
    defaultTierPreference = "data_content",
  ): IndexMetadata {
    const metadata: IndexMetadata = {
      name,
      uuid: randomUUID(),
      createdAt: new Date().toISOString(),
      state: "open",
      settings: indexSettingsWithDefaults(definition.settings, defaultTierPreference),
      mappings: normalizeDenseVectorIndexOptions(
        normalizeConstantKeywordMappings(clone(definition.mappings ?? { dynamic: true, properties: {} })).mappings,
        this.#licenseState,
      ).mappings,
      aliases: clone(definition.aliases ?? {}),
    };
    validateSemanticTextMappings(metadata.mappings);
    validateSparseVectorMappings(metadata.mappings);
    validateDenseVectorMappings(metadata.mappings);
    validateTokenCountMappings(metadata.mappings);
    validateRankVectorMappings(metadata.mappings);
    this.#assertDiskBbqLicense(metadata.mappings);
    this.#assertRankVectorsLicense(metadata.mappings);
    validateParentJoinMappings(metadata.mappings, metadata.settings);
    primaryShardCount(metadata);
    return metadata;
  }

  async putIndexTemplate(name: string, template: IndexTemplateDefinition): Promise<void> {
    assertIndexName(name);
    if (!Array.isArray(template.index_patterns) || template.index_patterns.length === 0) {
      throw badRequest("index template requires at least one index pattern");
    }
    if (template.template?.data_stream_options !== undefined) {
      normalizeDataStreamOptions(template.template.data_stream_options);
    }
    const mappings = objectRecord(template.template?.mappings);
    if (mappings) {
      validateCompletionContextMappings(mappings);
      validateSemanticTextMappings(mappings);
      validateSparseVectorMappings(mappings);
      validateDenseVectorMappings(mappings);
      validateTokenCountMappings(mappings);
      normalizeConstantKeywordMappings(mappings);
      validateRankVectorMappings(mappings);
      validateParentJoinMappings(mappings, objectRecord(template.template?.settings) ?? {});
    }
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-index-template", name, template: clone(template) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putLegacyIndexTemplate(
    name: string,
    template: LegacyIndexTemplateDefinition,
    options: { create?: boolean; order?: number } = {},
  ): Promise<void> {
    assertIndexName(name);
    if (!template || typeof template !== "object" || !Array.isArray(template.index_patterns)
      || template.index_patterns.length === 0
      || template.index_patterns.some((pattern) => typeof pattern !== "string" || pattern.length === 0)) {
      throw badRequest("legacy index template requires at least one non-empty index pattern");
    }
    const order = options.order ?? template.order ?? 0;
    if (!Number.isSafeInteger(order)) throw badRequest("legacy index template [order] must be an integer");
    const mappings = objectRecord(template.mappings);
    if (mappings) {
      validateCompletionContextMappings(mappings);
      validateSemanticTextMappings(mappings);
      validateSparseVectorMappings(mappings);
      validateDenseVectorMappings(mappings);
      validateTokenCountMappings(mappings);
      normalizeConstantKeywordMappings(mappings);
      validateRankVectorMappings(mappings);
      validateParentJoinMappings(mappings, objectRecord(template.settings) ?? {});
    }
    await this.#mutex.runExclusive(async () => {
      if (options.create && this.#legacyIndexTemplates.has(name)) {
        throw conflict("resource_already_exists_exception", `index template [${name}] already exists`);
      }
      const storedTemplate: LegacyIndexTemplateDefinition = { ...clone(template), order };
      const event: StoreEvent = { type: "put-legacy-index-template", name, template: storedTemplate };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getLegacyIndexTemplates(name?: string): Array<{ name: string; template: LegacyIndexTemplateDefinition }> {
    const patterns = name?.split(",").map((pattern) => pattern.trim()).filter(Boolean);
    const templates = [...this.#legacyIndexTemplates.entries()].filter(([templateName]) =>
      !patterns?.length || patterns.some((pattern) => pattern === "_all" || wildcardMatch(pattern, templateName)));
    if (name && templates.length === 0 && !patterns?.some((pattern) => pattern.includes("*") || pattern.includes("?") || pattern === "_all")) {
      throw notFound("resource_not_found_exception", `index template [${name}] not found`);
    }
    return templates.map(([templateName, template]) => ({ name: templateName, template: clone(template) }));
  }

  async deleteLegacyIndexTemplate(name: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#legacyIndexTemplates.has(name)) {
        throw notFound("resource_not_found_exception", `index template [${name}] not found`);
      }
      const event: StoreEvent = { type: "delete-legacy-index-template", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getIndexTemplates(name?: string): Array<{ name: string; index_template: IndexTemplateDefinition }> {
    const templates = [...this.#indexTemplates.entries()].filter(([templateName]) => !name || wildcardMatch(name, templateName));
    if (name && templates.length === 0 && !name.includes("*") && !name.includes("?")) {
      throw notFound("resource_not_found_exception", `index template [${name}] not found`);
    }
    return templates.map(([templateName, template]) => ({ name: templateName, index_template: clone(template) }));
  }

  async deleteIndexTemplate(name: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#indexTemplates.has(name)) throw notFound("resource_not_found_exception", `index template [${name}] not found`);
      const event: StoreEvent = { type: "delete-index-template", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  async putComponentTemplate(name: string, template: ComponentTemplateDefinition): Promise<void> {
    assertIndexName(name);
    if (!template || typeof template.template !== "object") throw badRequest("component template requires a template definition");
    if (template.template.data_stream_options !== undefined) {
      normalizeDataStreamOptions(template.template.data_stream_options);
    }
    const mappings = objectRecord(template.template.mappings);
    if (mappings) {
      validateCompletionContextMappings(mappings);
      validateSemanticTextMappings(mappings);
      validateDenseVectorMappings(mappings);
      validateTokenCountMappings(mappings);
      normalizeConstantKeywordMappings(mappings);
      validateRankVectorMappings(mappings);
      validateParentJoinMappings(mappings, objectRecord(template.template.settings) ?? {});
    }
    await this.#mutex.runExclusive(async () => {
      const event: StoreEvent = { type: "put-component-template", name, template: clone(template) };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  getComponentTemplates(name?: string): Array<{ name: string; component_template: ComponentTemplateDefinition }> {
    const templates = [...this.#componentTemplates.entries()].filter(([templateName]) => !name || wildcardMatch(name, templateName));
    if (name && templates.length === 0 && !name.includes("*") && !name.includes("?")) {
      throw notFound("resource_not_found_exception", `component template [${name}] not found`);
    }
    return templates.map(([templateName, template]) => ({ name: templateName, component_template: clone(template) }));
  }

  async deleteComponentTemplate(name: string): Promise<void> {
    await this.#mutex.runExclusive(async () => {
      if (!this.#componentTemplates.has(name)) throw notFound("resource_not_found_exception", `component template [${name}] not found`);
      const event: StoreEvent = { type: "delete-component-template", name };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
    });
  }

  simulateIndexTemplate(indexName: string, templateName?: string, request: IndexDefinition = {}): IndexDefinition {
    if (templateName && !this.#indexTemplates.has(templateName)) {
      throw notFound("resource_not_found_exception", `index template [${templateName}] not found`);
    }
    return this.#templateDefinition(indexName, request, templateName);
  }

  listIndices(patterns?: string, options: ResolveIndexOptions = {}): IndexMetadata[] {
    if (patterns === undefined) {
      return [...this.#indices.values()].map((state) => clone(state.metadata)).sort((left, right) => left.name.localeCompare(right.name));
    }
    const requested = patterns?.split(",").map((part) => part.trim()).filter(Boolean);
    if (!requested?.length) {
      return [...this.#indices.values()].map((state) => clone(state.metadata)).sort((left, right) => left.name.localeCompare(right.name));
    }
    return resolveLocalIndexTargets(this, requested, options);
  }

  async indexDocument(
    indexName: string,
    id: string | undefined,
    source: unknown,
    options: WriteOptions = {},
  ): Promise<WriteResult> {
    assertIndexName(indexName);
    assertSource(source);
    validateWriteOptions(options);
    const documentId = id || randomUUID();
    return this.#mutex.runExclusive(async () => {
      const dataStreamTarget = this.#writeDataStreamName(indexName) !== undefined;
      const writeOptions = dataStreamTarget && !options.opType ? { ...options, opType: "create" as const } : options;
      return retryStalePrimaryProposal(() => this.#putDocumentUnlocked(indexName, documentId, source, writeOptions));
    });
  }

  async #createIndexUnlocked(name: string, definition: IndexDefinition): Promise<IndexMetadata> {
    assertIndexName(name);
    if (this.#resourceNameExists(name)) throw conflict("resource_already_exists_exception", `index [${name}] already exists`);
    const resolved = this.#templateDefinition(name, definition);
    const aliases = clone(resolved.aliases ?? {});
    this.#assertIndexAliasesAvailable(name, aliases);
    const metadata: IndexMetadata = {
      name,
      uuid: randomUUID(),
      createdAt: new Date().toISOString(),
      state: "open",
      settings: indexSettingsWithDefaults(resolved.settings, "data_content"),
      mappings: normalizeDenseVectorIndexOptions(
        normalizeConstantKeywordMappings(clone(resolved.mappings ?? { dynamic: true, properties: {} })).mappings,
        this.#licenseState,
      ).mappings,
      aliases,
    };
    validateParentJoinMappings(metadata.mappings, metadata.settings);
    validateSemanticTextMappings(metadata.mappings);
    validateSparseVectorMappings(metadata.mappings);
    validateDenseVectorMappings(metadata.mappings);
    validateTokenCountMappings(metadata.mappings);
    validateRankVectorMappings(metadata.mappings);
    this.#assertDiskBbqLicense(metadata.mappings);
    this.#assertRankVectorsLicense(metadata.mappings);
    primaryShardCount(metadata);
    const event: StoreEvent = { type: "create-index", metadata };
    await this.#eventLog.append(event);
    this.#applyEvent(event);
    return clone(metadata);
  }

  #aliasTargets(alias: string): IndexState[] {
    return [...this.#indices.values()].filter((state) => alias in state.metadata.aliases);
  }

  #resourceNameExists(name: string): boolean {
    return this.#indices.has(name)
      || this.#dataStreams.has(name)
      || this.#aliasTargets(name).length > 0
      || this.#dataStreamAliasTargets(name).length > 0;
  }

  #assertIndexAliasesAvailable(indexName: string, aliases: Record<string, unknown>): void {
    for (const alias of Object.keys(aliases)) {
      assertIndexName(alias);
      if (alias === indexName || this.#indices.has(alias) || this.#dataStreams.has(alias)) {
        throw conflict("resource_already_exists_exception", `alias [${alias}] conflicts with an existing index or data stream`);
      }
      if (this.#dataStreamAliasTargets(alias).length > 0) {
        throw badRequest(`alias [${alias}] cannot point to both indices and data streams`);
      }
    }
  }

  #assertDataStreamAliasesAvailable(dataStreamName: string, aliases: Record<string, unknown>, backingIndexName: string): void {
    for (const [alias, value] of Object.entries(aliases)) {
      assertIndexName(alias);
      if (alias === dataStreamName || alias === backingIndexName || this.#indices.has(alias) || this.#dataStreams.has(alias)) {
        throw conflict("resource_already_exists_exception", `alias [${alias}] conflicts with an existing index or data stream`);
      }
      if (this.#aliasTargets(alias).length > 0) {
        throw badRequest(`alias [${alias}] cannot point to both indices and data streams`);
      }
      const options = asAliasOptions(value);
      if (!options) throw badRequest(`data stream alias [${alias}] must be an object`);
      const unsupported = Object.keys(options).find((key) => !["is_hidden", "is_write_index"].includes(key));
      if (unsupported) throw badRequest(`data stream aliases do not support [${unsupported}]`);
      for (const key of ["is_hidden", "is_write_index"] as const) {
        if (options[key] !== undefined && typeof options[key] !== "boolean") {
          throw badRequest(`data stream alias option [${key}] must be a boolean`);
        }
      }
      if (options.is_write_index === true && this.#dataStreamAliasTargets(alias).some((stream) =>
        asAliasOptions(stream.aliases[alias])?.is_write_index === true)) {
        throw badRequest(`data stream alias [${alias}] can have only one write data stream`);
      }
    }
  }

  #makeDataStreamBackingMetadata(name: string, definition: IndexDefinition): IndexMetadata {
    const backingDefinition = { ...definition };
    delete backingDefinition.aliases;
    return this.#makeIndexMetadata(name, backingDefinition, "data_hot");
  }

  #dataStreamAliasTargets(alias: string): DataStreamMetadata[] {
    return [...this.#dataStreams.values()].filter((stream) => Object.hasOwn(stream.aliases ?? {}, alias));
  }

  #readIndexNames(name: string): string[] {
    const dataStream = this.#dataStreams.get(name);
    if (dataStream) return [...dataStream.indices].reverse();
    const streamTargets = this.#dataStreamAliasTargets(name);
    if (streamTargets.length === 1) return [...streamTargets[0]!.indices].reverse();
    if (streamTargets.length > 1) throw badRequest(`data stream alias [${name}] resolves to multiple data streams; specify a data stream`);
    if (this.#indices.has(name)) return [name];
    const targets = this.#aliasTargets(name);
    if (targets.length === 1) return [targets[0]!.metadata.name];
    if (targets.length > 1) throw badRequest(`alias [${name}] resolves to multiple indices; specify an index`);
    throw notFound("index_not_found_exception", `no such index [${name}]`);
  }

  #readIndexName(name: string): string {
    return this.#readIndexNames(name)[0]!;
  }

  #writeDataStreamName(name: string): string | undefined {
    if (this.#dataStreams.has(name)) return name;
    const targets = this.#dataStreamAliasTargets(name);
    if (targets.length === 0) return undefined;
    const writeTargets = targets.filter((stream) => asAliasOptions(stream.aliases[name])?.is_write_index === true);
    if (writeTargets.length !== 1) {
      throw badRequest(`data stream alias [${name}] requires exactly one write data stream`);
    }
    return writeTargets[0]!.name;
  }

  #writeIndexName(name: string): string | undefined {
    const dataStreamName = this.#writeDataStreamName(name);
    const dataStream = dataStreamName ? this.#dataStreams.get(dataStreamName) : undefined;
    if (dataStream) return dataStream.indices.at(-1);
    if (this.#indices.has(name)) return name;
    const targets = this.#aliasTargets(name);
    if (targets.length === 0) return undefined;
    if (targets.length === 1) return targets[0]!.metadata.name;
    const writeTargets = targets.filter((state) => {
      const options = state.metadata.aliases[name];
      return options !== null && typeof options === "object" && (options as Record<string, unknown>).is_write_index === true;
    });
    if (writeTargets.length === 1) return writeTargets[0]!.metadata.name;
    throw badRequest(`alias [${name}] has multiple indices and requires one write index`);
  }

  async #resolveIngestWriteTarget(indexName: string, internalCopy = false): Promise<{
    indexName: string;
    logicalName: string;
    dataStreamName?: string;
    state: IndexState;
  }> {
    try {
      indexName = resolveIngestDateMathIndexName(indexName);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : String(error));
    }
    let dataStreamName = this.#writeDataStreamName(indexName);
    let targetIndexName = dataStreamName
      ? this.#dataStreams.get(dataStreamName)?.indices.at(-1)
      : this.#writeIndexName(indexName);
    if (!targetIndexName) {
      const template = this.#matchingIndexTemplate(indexName);
      if (template?.[1].data_stream) {
        assertDataStreamName(indexName);
        const stream = await this.#createDataStreamUnlocked(indexName);
        dataStreamName = stream.name;
        targetIndexName = stream.indices.at(-1);
      } else {
        assertIndexName(indexName);
        await this.#createIndexUnlocked(indexName, {});
        targetIndexName = indexName;
      }
    }
    const state = targetIndexName ? this.#indices.get(targetIndexName) : undefined;
    if (!targetIndexName || !state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    if (internalCopy) this.#assertIndexOpen(state);
    else this.#assertIndexWritable(state);
    return {
      indexName: targetIndexName,
      logicalName: dataStreamName ?? indexName,
      ...(dataStreamName ? { dataStreamName } : {}),
      state,
    };
  }

  async #putDocumentUnlocked(
    indexName: string,
    documentId: string,
    source: unknown,
    options: WriteOptions,
    internalCopy?: { version: number; indexedAt: string; sourceNumberTokens?: JsonNumberTokens },
  ): Promise<WriteResult> {
    const context: FailureStoreWriteContext = {
      originalSource: clone(source as DocumentSource),
      stage: "pre_index",
      documentId,
      ...(options.routing === undefined ? {} : { routing: options.routing }),
      pipelineTrace: [],
    };
    try {
      return await this.#putDocumentAttemptUnlocked(indexName, documentId, source, options, internalCopy, context);
    } catch (error) {
      const isCapturableFailure = error instanceof ApiError
        && error.statusCode === 400
        && !["security_exception", "version_conflict_engine_exception"].includes(error.type)
        && (context.stage === "pipeline" || context.stage === "mapping");
      if (!isCapturableFailure || !context.dataStreamName) throw error;
      const stream = this.#dataStreams.get(context.dataStreamName);
      if (!stream) throw error;
      if (!this.dataStreamFailureStoreEnabled(stream.name)) {
        error.failureStore = "not_enabled";
        throw error;
      }
      try {
        return await this.#writeFailureDocumentUnlocked(stream, context, error);
      } catch {
        error.failureStore = "failed";
        throw error;
      }
    }
  }

  async #putDocumentAttemptUnlocked(
    indexName: string,
    documentId: string,
    source: unknown,
    options: WriteOptions,
    internalCopy: { version: number; indexedAt: string; sourceNumberTokens?: JsonNumberTokens } | undefined,
    failureContext: FailureStoreWriteContext,
  ): Promise<WriteResult> {
    let target = await this.#resolveIngestWriteTarget(indexName, internalCopy !== undefined);
    let targetName = target.indexName;
    let logicalTargetName = target.logicalName;
    let dataStreamName = target.dataStreamName;
    let state = target.state;
    if (dataStreamName === undefined) delete failureContext.dataStreamName;
    else failureContext.dataStreamName = dataStreamName;
    failureContext.logicalTargetName = logicalTargetName;
    failureContext.documentId = documentId;
    failureContext.failureSource = clone(source as DocumentSource);
    failureContext.stage = "pre_index";
    let routing = options.routing;
    const sourceNumberTokens = internalCopy?.sourceNumberTokens ?? options.sourceNumberTokens ?? jsonNumberTokensFor(source);
    let documentSource = clone(source as DocumentSource);
    attachJsonNumberTokens(documentSource, sourceNumberTokens);
    const pipelineName = (value: unknown): string | undefined => typeof value === "string" && value !== "_none" ? value : undefined;
    const requestedPipeline = options.pipeline === "_none" ? undefined : options.pipeline ?? getSetting(state.metadata.settings, "index.default_pipeline");
    const scheduledPipelines: Array<{ name: string; final: boolean }> = [];
    const initialPipeline = pipelineName(requestedPipeline);
    const initialFinalPipeline = pipelineName(getSetting(state.metadata.settings, "index.final_pipeline"));
    if (!internalCopy && initialPipeline) scheduledPipelines.push({ name: initialPipeline, final: false });
    if (!internalCopy && initialFinalPipeline) scheduledPipelines.push({ name: initialFinalPipeline, final: true });
    const reroutedIndices = new Set<string>();
    let pipelineWasExecuted = false;
    let pipelinePosition = 0;
    while (pipelinePosition < scheduledPipelines.length) {
      const step = scheduledPipelines[pipelinePosition]!;
      failureContext.stage = "pipeline";
      failureContext.pipelineName = step.name;
      failureContext.pipelineTrace.push(step.name);
      const pipeline = this.#ingestPipelines.get(step.name);
      if (!pipeline) throw notFound("pipeline_missing_exception", `pipeline [${step.name}] does not exist`);
      const pipelineResult = this.#runIngestPipelineWithIndex(pipeline, documentSource, step.name, logicalTargetName, {
        id: documentId,
        ...(routing === undefined ? {} : { routing }),
      });
      if (pipelineResult.dropped) {
        return {
          _index: targetName,
          _id: documentId,
          _version: -3,
          result: "noop",
          _seq_no: -1,
          _primary_term: 0,
        };
      }
      documentSource = pipelineResult.source;
      if (pipelineResult.id !== undefined) documentId = pipelineResult.id;
      routing = pipelineResult.routing;
      failureContext.documentId = documentId;
      if (routing === undefined) delete failureContext.routing;
      else failureContext.routing = routing;
      pipelineWasExecuted = true;
      if (pipelineResult.index !== undefined && pipelineResult.index !== logicalTargetName) {
        if (step.final) {
          throw new ApiError(400, "ingest_processor_exception", `final pipeline [${step.name}] cannot change the target index from [${logicalTargetName}] to [${pipelineResult.index}]`);
        }
        target = await this.#resolveIngestWriteTarget(pipelineResult.index);
        if (reroutedIndices.has(target.logicalName)) {
          throw new ApiError(400, "ingest_processor_exception", `index cycle detected while processing pipeline [${step.name}] for document [${documentId}]`);
        }
        reroutedIndices.add(target.logicalName);
        targetName = target.indexName;
        logicalTargetName = target.logicalName;
        dataStreamName = target.dataStreamName;
        state = target.state;
        if (dataStreamName === undefined) delete failureContext.dataStreamName;
        else failureContext.dataStreamName = dataStreamName;
        failureContext.logicalTargetName = logicalTargetName;
        const nextPipelines: Array<{ name: string; final: boolean }> = [];
        if (pipelineResult.rerouted) {
          const targetDefaultPipeline = pipelineName(getSetting(state.metadata.settings, "index.default_pipeline"));
          if (targetDefaultPipeline) nextPipelines.push({ name: targetDefaultPipeline, final: false });
        }
        const targetFinalPipeline = pipelineName(getSetting(state.metadata.settings, "index.final_pipeline"));
        if (targetFinalPipeline) nextPipelines.push({ name: targetFinalPipeline, final: true });
        scheduledPipelines.splice(pipelinePosition + 1, scheduledPipelines.length - pipelinePosition - 1, ...nextPipelines);
      }
      pipelinePosition += 1;
    }
    failureContext.stage = "pre_index";
    failureContext.failureSource = clone(documentSource);
    const dataStream = dataStreamName ? this.#dataStreams.get(dataStreamName) : undefined;
    const currentOptions: WriteOptions = { ...options, ...(routing === undefined ? {} : { routing }) };
    if (routing === undefined) delete currentOptions.routing;
    const effectiveOptions = dataStream && currentOptions.opType === undefined ? { ...currentOptions, opType: "create" as const } : currentOptions;
    if (dataStream) {
      if (effectiveOptions.opType !== "create") throw badRequest(`data stream [${dataStream.name}] only supports create operations`);
      const timestampValue = documentSource[dataStream.timestampField];
      const validTimestamp = typeof timestampValue === "number"
        ? Number.isFinite(timestampValue)
        : typeof timestampValue === "string" && Number.isFinite(Date.parse(timestampValue));
      if (!validTimestamp) throw badRequest(`data stream document is missing a valid [${dataStream.timestampField}] timestamp`);
      if (options.routing !== undefined && !dataStream.allowCustomRouting) throw badRequest(`data stream [${dataStream.name}] does not allow custom routing`);
    }
    failureContext.stage = "mapping";
    failureContext.documentId = documentId;
    if (routing === undefined) delete failureContext.routing;
    else failureContext.routing = routing;
    failureContext.failureSource = clone(documentSource);
    validateParentJoinDocument(state.metadata.mappings, documentSource, effectiveOptions.routing);
    const writeShard = shardFor(state, documentId, effectiveOptions.routing);
    const shard = state.shards[writeShard.id]!;
    const previous = shard.documents.get(documentId);
    assertWriteConditions(previous, effectiveOptions);
    if (effectiveOptions.opType === "create" && previous) {
      throw conflict("version_conflict_engine_exception", `document [${documentId}] already exists`);
    }
    const inferred = inferMappings(state.metadata.mappings, documentSource);
    const normalizedConstants = normalizeConstantKeywordMappings(inferred.mappings, documentSource);
    validatePercolatorStoredQueries(inferred.mappings, documentSource, state.metadata.settings);
    const normalizedVectors = normalizeDenseVectorMappings(normalizedConstants.mappings, documentSource);
    const normalizedRankVectors = normalizeRankVectorMappings(normalizedVectors.mappings, documentSource);
    const defaultedVectors = normalizeDenseVectorIndexOptions(normalizedRankVectors.mappings, this.#licenseState);
    validateMappedDocumentValues(defaultedVectors.mappings, documentSource);
    validateGeoPointMappings(defaultedVectors.mappings, documentSource);
    validateGeoShapeMappings(defaultedVectors.mappings, documentSource);
    validateCartesianPointMappings(defaultedVectors.mappings, documentSource);
    validateCartesianShapeMappings(defaultedVectors.mappings, documentSource);
    validateCompletionMappings(defaultedVectors.mappings, documentSource);
    validateRankFeatureMappings(defaultedVectors.mappings, documentSource);
    validateSparseVectorMappings(defaultedVectors.mappings, documentSource);
    validateDenseVectorMappings(defaultedVectors.mappings);
    validateTokenCountMappings(defaultedVectors.mappings);
    validateRankVectorMappings(defaultedVectors.mappings, documentSource);
    this.#assertDiskBbqLicense(defaultedVectors.mappings);
    this.#assertRankVectorsLicense(defaultedVectors.mappings);
    const reusableInferenceFields = !internalCopy && pipelineWasExecuted
      ? undefined
      : effectiveOptions.semanticTextInferenceFields;
    const semanticTextInferenceFields = await this.#inferSemanticTextFields(
      defaultedVectors.mappings,
      documentSource,
      state.metadata.settings,
      reusableInferenceFields,
    );
    const semanticInferenceFields = await this.#inferSemanticFields(
      defaultedVectors.mappings,
      documentSource,
      reusableInferenceFields,
    );
    const inferenceFields = semanticTextInferenceFields === undefined && semanticInferenceFields === undefined
      ? undefined
      : { ...semanticTextInferenceFields, ...semanticInferenceFields };
    if (inferred.changed || normalizedConstants.changed || normalizedVectors.changed || normalizedRankVectors.changed || defaultedVectors.changed) {
      const metadata: IndexMetadata = { ...state.metadata, mappings: defaultedVectors.mappings };
      const mappingEvent: StoreEvent = { type: "update-index-metadata", metadata, documentShardId: writeShard.id };
      await this.#eventLog.append(mappingEvent);
      this.#applyEvent(mappingEvent);
      state = this.#indices.get(targetName)!;
    }
    const nextVersion = nextDocumentVersion(previous, effectiveOptions);
    const storedSourceNumberTokens = filterJsonNumberTokens(documentSource, jsonNumberTokensFor(documentSource) ?? sourceNumberTokens);
    const document: StoredDocument = {
      id: documentId,
      shardId: shard.id,
      source: documentSource,
      ...(storedSourceNumberTokens === undefined ? {} : { sourceNumberTokens: storedSourceNumberTokens }),
      ...rankVectorStorageProperties(state.metadata, documentSource),
      ...(inferenceFields === undefined ? {} : { inferenceFields }),
      version: internalCopy?.version ?? nextVersion,
      seqNo: shard.nextSeqNo,
      primaryTerm: previous?.primaryTerm ?? shard.primaryTerm,
      indexedAt: internalCopy?.indexedAt ?? new Date().toISOString(),
    };
    if (effectiveOptions.routing !== undefined) document.routing = effectiveOptions.routing;
    const event: StoreEvent = { type: "put-document", index: targetName, document };
    await this.#eventLog.append(event);
    this.#applyEvent(event);
    await this.#persistShardEvent(event);
    return {
      _index: targetName,
      _id: documentId,
      _version: document.version,
      result: previous ? "updated" : "created",
      _seq_no: document.seqNo,
      _primary_term: document.primaryTerm,
    };
  }

  async #writeFailureDocumentUnlocked(
    stream: DataStreamMetadata,
    context: FailureStoreWriteContext,
    error: ApiError,
  ): Promise<WriteResult> {
    let currentStream = this.#dataStreams.get(stream.name);
    if (!currentStream) throw notFound("resource_not_found_exception", `data stream [${stream.name}] not found`);
    let failureStore = currentStream.failureStore ?? { generation: 0, indices: [] };
    let failureIndexName = failureStore.indices.at(-1);
    if (!failureIndexName) {
      const generation = failureStore.generation + 1;
      failureIndexName = this.#dataStreamFailureIndexName(stream.name, generation);
      if (this.#resourceNameExists(failureIndexName)) {
        throw conflict("resource_already_exists_exception", `index [${failureIndexName}] already exists`);
      }
      const failureIndex = this.#makeDataStreamFailureMetadata(failureIndexName);
      currentStream = {
        ...currentStream,
        failureStore: { generation, indices: [...failureStore.indices, failureIndexName] },
      };
      const event: StoreEvent = { type: "put-data-stream", dataStream: currentStream, failureStoreIndex: failureIndex };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      failureStore = currentStream.failureStore!;
    }
    const source = context.failureSource ?? context.originalSource;
    const ingestFailure = ingestFailureMetadataByError.get(error);
    const failureSource: DocumentSource = {
      "@timestamp": new Date().toISOString(),
      document: {
        id: context.documentId,
        index: context.logicalTargetName ?? stream.name,
        ...(context.routing === undefined ? {} : { routing: context.routing }),
        source: clone(context.stage === "pipeline" ? context.originalSource : source),
      },
      error: {
        type: error.type,
        message: error.message,
        stack_trace: error.stack ?? error.message,
        ...(context.pipelineName === undefined ? {} : { pipeline: ingestFailure?.on_failure_pipeline ?? context.pipelineName }),
        ...(context.pipelineTrace.length === 0 ? {} : { pipeline_trace: [...context.pipelineTrace] }),
        ...(ingestFailure?.on_failure_processor_tag ? { processor_tag: ingestFailure.on_failure_processor_tag } : {}),
        ...(ingestFailure?.on_failure_processor_type ? { processor_type: ingestFailure.on_failure_processor_type } : {}),
      },
    };
    const result = await this.#putDocumentUnlocked(failureIndexName, randomUUID(), failureSource, { opType: "create" });
    return { ...result, failure_store: "used" };
  }

  getDocument(
    indexName: string,
    id: string,
    routing?: string,
    sourceSelector?: SearchRequest["_source"],
  ): DocumentResult {
    const targets = this.#readIndexNames(indexName);
    const policies = this.#authorizeIndexRead(indexName, targets.flatMap((name) => this.#indices.get(name)?.metadata ?? []));
    let targetName: string | undefined;
    let state: IndexState | undefined;
    let document: StoredDocument | undefined;
    for (const target of targets) {
      const candidate = this.#indices.get(target);
      if (!candidate) continue;
      this.#assertIndexReadable(candidate);
      const shard = shardContainingDocument(candidate, id, routing);
      const stored = shard?.documents.get(id);
      const found = stored && applyDocumentReadPolicy(stored, candidate.metadata, policies.get(target));
      if (found) {
        targetName = target;
        state = candidate;
        document = found;
        break;
      }
    }
    if (!targetName || !state || !document) throw notFound("document_missing_exception", `document [${id}] not found`);
    return {
      _index: targetName,
      _id: id,
      _version: document.version,
      result: "updated",
      _seq_no: document.seqNo,
      _primary_term: document.primaryTerm,
      _source: sourceForHit(
        document.source,
        sourceSelector,
        state.metadata.mappings,
        shouldExcludeVectorSource(state.metadata.settings),
        document.inferenceFields,
        document.rankVectorValues,
      ) ?? {},
    };
  }

  async getShardDocument(
    indexName: string,
    shardId: number,
    id: string,
    sourceSelector?: SearchRequest["_source"],
  ): Promise<DocumentResult | undefined> {
    const state = this.#indices.get(indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    this.#assertIndexReadable(state);
    if (!Number.isSafeInteger(shardId) || shardId < 0 || shardId >= state.shards.length) {
      throw badRequest(`invalid shard [${shardId}] for index [${indexName}]`);
    }
    const copyKey = shardCopyKey(state.metadata, shardId);
    if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(copyKey)) {
      throw new ApiError(503, "shard_not_found_exception", `node does not hold an allocated copy of shard [${indexName}][${shardId}]`);
    }
    const shard = state.shards[shardId]!;
    const localView = await this.#shardDataStore.readDocuments(state.metadata, shardId);
    if (localView.nextSequenceNumber !== shard.nextSeqNo) {
      throw new ApiError(503, "shard_not_ready_exception", `local shard copy [${indexName}][${shardId}] is at sequence number [${localView.nextSequenceNumber}] while the engine is at [${shard.nextSeqNo}]`);
    }
    const document = localView.documents.get(id);
    if (!document) return undefined;
    return {
      _index: indexName,
      _id: id,
      _version: document.version,
      result: "updated",
      _seq_no: document.seqNo,
      _primary_term: document.primaryTerm,
      _source: sourceForHit(
        document.source,
        sourceSelector,
        state.metadata.mappings,
        shouldExcludeVectorSource(state.metadata.settings),
        document.inferenceFields,
        document.rankVectorValues,
      ) ?? {},
    };
  }

  getTermVectors(
    indexName: string,
    id?: string,
    artificialDocument?: DocumentSource,
    options: TermVectorOptions = {},
  ): Record<string, unknown> {
    if (id === undefined && artificialDocument === undefined) {
      throw badRequest("term vectors require a document ID or an artificial document");
    }
    if (artificialDocument !== undefined) assertSource(artificialDocument);
    const targets = this.#readIndexNames(indexName);
    const policies = this.#authorizeIndexRead(indexName, targets.flatMap((name) => this.#indices.get(name)?.metadata ?? []));
    let target: IndexState | undefined;
    let storedDocument: StoredDocument | undefined;
    let selectedShard: IndexShardState | undefined;
    for (const targetName of targets) {
      const original = this.#indices.get(targetName);
      if (!original) continue;
      const candidate = applyIndexReadPolicy(original, policies.get(targetName));
      this.#assertIndexReadable(candidate);
      const routing = options.routing === undefined
        ? undefined
        : Array.isArray(options.routing) ? options.routing.join(",") : options.routing;
      const shard = shardFor(candidate, id ?? "", routing);
      const stored = id === undefined ? undefined : shard?.documents.get(id);
      if (stored) {
        target = candidate;
        storedDocument = stored;
        selectedShard = shard;
        break;
      }
      if (!target) {
        target = candidate;
        selectedShard = shard;
      }
    }
    if (!target || !selectedShard) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    const source = artificialDocument ?? storedDocument?.source ?? {};
    const startedAt = performance.now();
    const termVectors = buildTermVectors(source, [...selectedShard.documents.values()], target.metadata, options);
    return {
      _index: target.metadata.name,
      ...(id === undefined ? {} : { _id: id }),
      _version: artificialDocument !== undefined ? 0 : storedDocument?.version ?? 0,
      found: artificialDocument !== undefined || storedDocument !== undefined,
      took: Math.max(0, Math.floor(performance.now() - startedAt)),
      term_vectors: termVectors,
    };
  }

  documentsMatchingQuery(
    patterns: string,
    query: unknown,
    routing?: string,
    sourceSelector?: SearchRequest["_source"],
  ): QueryDocumentSnapshot[] {
    const result: QueryDocumentSnapshot[] = [];
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    const metadataList = this.listIndices(patterns);
    const policies = this.#authorizeIndexRead(patterns, metadataList);
    for (const metadata of metadataList) {
      const original = this.#indices.get(metadata.name);
      if (!original) continue;
      const state = applyIndexReadPolicy(original, policies.get(metadata.name));
      this.#assertIndexReadable(state);
      const documents = shardsForIndex(state, routing).flatMap((shard) => [...shard.documents.values()]);
      validateTermsLookups(query, {
        mappings: metadata.mappings,
        settings: metadata.settings,
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      });
      this.#validatePercolateQueries(query, {
        mappings: metadata.mappings,
        settings: metadata.settings,
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      });
      for (const document of documents) {
        if (!matchesStoredQuery(document, query, documents, metadata.mappings, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          ...(this.#loadedSynonymSetsByIndex.has(metadata.name)
            ? { synonymSets: this.#loadedSynonymSetsByIndex.get(metadata.name)! }
            : {}),
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        })) continue;
        result.push({
          _index: metadata.name,
          _id: document.id,
          _source: sourceForHit(
            document.source,
            sourceSelector,
            metadata.mappings,
            shouldExcludeVectorSource(metadata.settings),
            undefined,
            document.rankVectorValues,
          ) ?? {},
          ...(document.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: clone(document.sourceNumberTokens) }),
          ...((objectRecord(sourceSelector)?.exclude_vectors === false
            || objectRecord(sourceSelector)?.exclude_vectors === undefined && !shouldExcludeVectorSource(metadata.settings))
            && document.inferenceFields !== undefined
            ? { semanticTextInferenceFields: clone(document.inferenceFields) }
            : {}),
          _seq_no: document.seqNo,
          _primary_term: document.primaryTerm,
          ...(document.routing === undefined ? {} : { _routing: document.routing }),
        });
      }
    }
    return result;
  }

  async deleteDocument(indexName: string, id: string, routing?: string, options: WriteOptions = {}): Promise<DeleteResult> {
    validateWriteOptions(options);
    return this.#mutex.runExclusive(() => retryStalePrimaryProposal(async () => {
      const targets = this.#readIndexNames(indexName);
      for (const target of targets) {
        const state = this.#indices.get(target);
        if (state) this.#assertIndexWritable(state, true);
      }
      const targetName = targets.find((target) => {
        const state = this.#indices.get(target);
        return state ? shardContainingDocument(state, id, routing)?.documents.has(id) : false;
      });
      const state = targetName ? this.#indices.get(targetName) : undefined;
      const shard = state ? shardContainingDocument(state, id, routing) : undefined;
      const previous = shard?.documents.get(id);
      if (!targetName || !state || !previous) throw notFound("document_missing_exception", `document [${id}] not found`);
      assertWriteConditions(previous, options);
      const seqNo = shard!.nextSeqNo;
      const event: StoreEvent = { type: "delete-document", index: targetName, id, seqNo, shardId: shard!.id };
      await this.#eventLog.append(event);
      this.#applyEvent(event);
      await this.#persistShardEvent(event);
      return {
        _index: targetName,
        _id: id,
        _version: nextDocumentVersion(previous, options),
        result: "deleted",
        _seq_no: seqNo,
        _primary_term: previous.primaryTerm,
      };
    }));
  }

  async updateDocument(indexName: string, id: string, partial: unknown, routing?: string, options: WriteOptions = {}): Promise<WriteResult> {
    assertSource(partial);
    validateWriteOptions(options);
    return this.#mutex.runExclusive(() => retryStalePrimaryProposal(async () => {
      const targets = this.#readIndexNames(indexName);
      for (const target of targets) {
        const state = this.#indices.get(target);
        if (state) this.#assertIndexWritable(state);
      }
      const targetName = targets.find((target) => {
        const state = this.#indices.get(target);
        return state ? shardContainingDocument(state, id, routing)?.documents.has(id) : false;
      });
      const state = targetName ? this.#indices.get(targetName) : undefined;
      const currentShard = state ? shardContainingDocument(state, id, routing) : undefined;
      const current = currentShard?.documents.get(id);
      if (!targetName || !state || !current) {
        throw notFound("document_missing_exception", `document [${id}] not found`);
      }
      const mergedSource = mergeObjects(current.source, partial);
      const sourceNumberTokens = mergeJsonNumberTokens(
        current.sourceNumberTokens,
        partial,
        options.sourceNumberTokens ?? jsonNumberTokensFor(partial),
        mergedSource,
      );
      return this.#putDocumentUnlocked(targetName, id, mergedSource, {
        ...options,
        ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }),
        ...(routing === undefined ? {} : { routing }),
      });
    }));
  }

  async updateDocumentWithScript(
    indexName: string,
    id: string,
    script: string,
    params: Record<string, unknown> = {},
    routing?: string,
    options: WriteOptions = {},
    upsert?: { source: unknown; scripted: boolean; sourceNumberTokens?: JsonNumberTokens },
  ): Promise<WriteResult | DeleteResult | {
    _index: string;
    _id: string;
    _version: number;
    result: "noop";
    _seq_no: number;
    _primary_term: number;
  }> {
    validateWriteOptions(options);
    return this.#mutex.runExclusive(() => retryStalePrimaryProposal(async () => {
      const targets = this.#readIndexNames(indexName);
      for (const target of targets) {
        const state = this.#indices.get(target);
        if (state) this.#assertIndexWritable(state);
      }
      const targetName = targets.find((target) => {
        const state = this.#indices.get(target);
        return state ? shardContainingDocument(state, id, routing)?.documents.has(id) : false;
      });
      const state = targetName ? this.#indices.get(targetName) : undefined;
      const shard = state ? shardContainingDocument(state, id, routing) : undefined;
      const current = shard?.documents.get(id);
      if (!targetName || !state || !shard || !current) {
        if (!upsert) throw notFound("document_missing_exception", `document [${id}] not found`);
        assertSource(upsert.source);
        if (!upsert.scripted) {
          return this.#putDocumentUnlocked(indexName, id, upsert.source, {
            ...options,
            ...(upsert.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: upsert.sourceNumberTokens }),
            ...(routing === undefined ? {} : { routing }),
          });
        }
        const target = await this.#resolveIngestWriteTarget(indexName);
        const execution = executePainlessUpdateScript(script, {
          document: clone(upsert.source as DocumentSource),
          params,
          index: target.indexName,
          id,
          version: 0,
          op: "create",
          ...(routing === undefined ? {} : { routing }),
        });
        if (execution.op === "noop" || execution.op === "delete") {
          return {
            _index: target.indexName,
            _id: id,
            _version: -1,
            result: "noop",
            _seq_no: -1,
            _primary_term: 0,
          };
        }
        if (execution.op !== "index" && execution.op !== "create") {
          throw badRequest(`update script operation [${execution.op}] is not supported`);
        }
        const sourceNumberTokens = filterJsonNumberTokens(execution.source, upsert.sourceNumberTokens);
        return this.#putDocumentUnlocked(target.logicalName, id, execution.source, {
          ...options,
          opType: "create",
          ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }),
          ...(routing === undefined ? {} : { routing }),
        });
      }
      assertWriteConditions(current, options);
      const execution = executePainlessUpdateScript(script, {
        document: clone(current.source),
        params,
        index: targetName,
        id,
        version: current.version,
        ...(current.routing === undefined ? {} : { routing: current.routing }),
      });
      if (execution.op === "delete") {
        const seqNo = shard.nextSeqNo;
        const event: StoreEvent = { type: "delete-document", index: targetName, id, seqNo, shardId: shard.id };
        await this.#eventLog.append(event);
        this.#applyEvent(event);
        await this.#persistShardEvent(event);
        return {
          _index: targetName,
          _id: id,
          _version: nextDocumentVersion(current, options),
          result: "deleted",
          _seq_no: seqNo,
          _primary_term: current.primaryTerm,
        };
      }
      if (execution.op === "noop"
        || JSON.stringify(execution.source) === JSON.stringify(current.source)) {
        return {
          _index: targetName,
          _id: id,
          _version: current.version,
          result: "noop",
          _seq_no: current.seqNo,
          _primary_term: current.primaryTerm,
        };
      }
      if (execution.op !== "index" && execution.op !== "create") throw badRequest(`update script operation [${execution.op}] is not supported`);
      const sourceNumberTokens = filterJsonNumberTokens(execution.source, current.sourceNumberTokens);
      return this.#putDocumentUnlocked(targetName, id, execution.source, {
        ...options,
        ...(execution.op === "create" ? { opType: "create" as const } : {}),
        ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }),
        ...(current.routing === undefined ? routing === undefined ? {} : { routing } : { routing: current.routing }),
      });
    }));
  }

  #resolveQueryRuleClause(value: unknown): unknown {
    if (Array.isArray(value)) return value.map((entry) => this.#resolveQueryRuleClause(entry));
    const clause = objectRecord(value);
    if (!clause) return value;
    const rawRuleOptions = objectRecord(clause.rule);
    if (rawRuleOptions && (Object.hasOwn(rawRuleOptions, "ruleset_ids")
      || Object.hasOwn(rawRuleOptions, "ruleset_id")
      || Object.hasOwn(rawRuleOptions, "match_criteria")
      || Object.hasOwn(rawRuleOptions, "organic"))) {
      const options = rawRuleOptions;
      const rawRulesetIds = options.ruleset_ids ?? (options.ruleset_id === undefined ? undefined : [options.ruleset_id]);
      if (!Array.isArray(rawRulesetIds) || rawRulesetIds.length === 0
        || !rawRulesetIds.every((id) => typeof id === "string" && id.length > 0)) {
        throw badRequest("rule query requires a non-empty [ruleset_ids] array");
      }
      if (rawRulesetIds.length > 10) throw badRequest("rule query supports at most [10] rulesets");
      const rulesetIds = [...new Set(rawRulesetIds as string[])];
      if (rulesetIds.length !== rawRulesetIds.length) throw badRequest("rule query [ruleset_ids] must be unique");
      const matchCriteria = objectRecord(options.match_criteria);
      if (!matchCriteria) throw badRequest("rule query requires a [match_criteria] object");
      if (objectRecord(options.organic) === undefined) throw badRequest("rule query requires an [organic] query object");
      const pinnedDocs: Array<{ _id: string; _index?: string }> = [];
      const excludedDocs: Array<{ _id: string; _index?: string }> = [];
      const pinnedKeys = new Set<string>();
      const excludedKeys = new Set<string>();
      for (const rulesetId of rulesetIds) {
        const rules = this.#queryRuleSets.get(rulesetId);
        if (!rules) throw notFound("resource_not_found_exception", `query ruleset [${rulesetId}] not found`);
        for (const rule of orderQueryRules(rules)) {
          if (!queryRuleMatches(rule, matchCriteria)) continue;
          const target = rule.type === "exclude" ? excludedDocs : pinnedDocs;
          const keys = rule.type === "exclude" ? excludedKeys : pinnedKeys;
          const actionDocuments: Array<{ _id: string; _index?: string }> = rule.actions.ids?.map((_id) => ({ _id })) ?? rule.actions.docs ?? [];
          for (const document of actionDocuments) {
            const key = `${document._index ?? ""}\u0000${document._id}`;
            if (keys.has(key)) continue;
            keys.add(key);
            target.push({ _id: document._id, ...(document._index === undefined ? {} : { _index: document._index }) });
          }
        }
      }
      return {
        __query_rules: {
          organic: this.#resolveQueryRuleClause(options.organic),
          pinned_docs: pinnedDocs.slice(0, 100),
          excluded_docs: excludedDocs,
          ...(options.boost === undefined ? {} : { boost: options.boost }),
        },
      };
    }
    return Object.fromEntries(Object.entries(clause).map(([key, entry]) => [key, this.#resolveQueryRuleClause(entry)]));
  }

  #prepareSearchRequest(request: SearchRequest): SearchRequest {
    if (request.retriever !== undefined) {
      if (request.rescore !== undefined) throw badRequest("cannot specify [retriever] and [rescore]");
      if (request.query !== undefined) throw badRequest("search requests cannot specify both [query] and [retriever]");
      const retriever = objectRecord(request.retriever);
      if (!retriever || Object.keys(retriever).length !== 1) {
        throw badRequest("[retriever] must contain exactly one retriever definition");
      }
      const [retrieverName] = Object.keys(retriever);
      const definition = objectRecord(retriever[retrieverName!]);
      if (!definition) throw badRequest(`[${retrieverName}] retriever definition must be an object`);
      const queryFilters = (value: unknown, field: string): unknown[] => {
        if (value === undefined) return [];
        const filters = Array.isArray(value) ? value : [value];
        if (!filters.every((filter) => objectRecord(filter) !== undefined)) {
          throw badRequest(`[${field}] must contain query objects`);
        }
        return filters;
      };
      const minScore = (value: unknown, field: string): number | undefined => {
        if (value === undefined) return undefined;
        if (typeof value !== "number" || !Number.isFinite(value)) {
          throw badRequest(`[${field}] must be a finite number`);
        }
        return value;
      };
      const validateFields = (name: string, value: Record<string, unknown>, allowed: ReadonlySet<string>): void => {
        const unsupported = Object.keys(value).find((field) => !allowed.has(field));
        if (unsupported) throw badRequest(`[${name}] retriever does not support [${unsupported}]`);
      };
      const standardFields = new Set([
        "query", "filter", "pre_filter", "sort", "search_after", "min_score",
      ]);
      const normalizeStandard = (standard: Record<string, unknown>, name = "standard"): {
        query: unknown;
        filters: unknown[];
        sort?: unknown;
        searchAfter?: unknown[];
        minScore?: number;
      } => {
        validateFields(name, standard, standardFields);
        const organicQuery = standard.query === undefined ? { match_all: {} } : standard.query;
        if (!objectRecord(organicQuery)) throw badRequest(`[${name}.query] must be a query object`);
        if (standard.sort !== undefined && request.sort !== undefined) {
          throw badRequest("cannot specify both [sort] and [retriever.standard.sort]");
        }
        if (standard.search_after !== undefined && request.search_after !== undefined) {
          throw badRequest("cannot specify both [search_after] and [retriever.standard.search_after]");
        }
        if (standard.search_after !== undefined && !Array.isArray(standard.search_after)) {
          throw badRequest(`[${name}.search_after] must be an array`);
        }
        const resolvedMinScore = minScore(standard.min_score, `${name}.min_score`);
        if (resolvedMinScore !== undefined && request.min_score !== undefined) {
          throw badRequest(`cannot specify both [min_score] and [${name}.min_score]`);
        }
        return {
          query: organicQuery,
          filters: [
            ...queryFilters(standard.filter, `${name}.filter`),
            ...queryFilters(standard.pre_filter, `${name}.pre_filter`),
          ],
          ...(standard.sort === undefined ? {} : { sort: standard.sort }),
          ...(standard.search_after === undefined ? {} : { searchAfter: standard.search_after as unknown[] }),
          ...(resolvedMinScore === undefined ? {} : { minScore: resolvedMinScore }),
        };
      };
      const applyFilters = (query: unknown, filters: unknown[]): unknown => filters.length === 0
        ? query
        : { bool: { must: query, filter: filters } };
      const prepared = { ...request };
      delete prepared.retriever;
      if (retrieverName === "rule") {
        const ruleRetriever = definition;
        const wrappedRetriever = objectRecord(ruleRetriever.retriever);
        const standardRetriever = objectRecord(wrappedRetriever?.standard);
        if (!standardRetriever) throw badRequest("rule retriever requires a [standard] organic retriever");
        const standard = normalizeStandard(standardRetriever, "rule.retriever.standard");
        const filters = [...standard.filters, ...queryFilters(ruleRetriever.filter, "rule.filter"), ...queryFilters(ruleRetriever.pre_filter, "rule.pre_filter")];
        const organic = applyFilters(standard.query, filters);
        const ruleQuery = {
          rule: {
            ruleset_ids: ruleRetriever.ruleset_ids,
            match_criteria: ruleRetriever.match_criteria,
            organic,
          },
        };
        const outerRuleMinScore = minScore(ruleRetriever.min_score, "rule.min_score");
        if (outerRuleMinScore !== undefined && standard.minScore !== undefined) {
          throw badRequest("cannot specify both [rule.min_score] and [rule.retriever.standard.min_score]");
        }
        const ruleMinScore = outerRuleMinScore ?? standard.minScore;
        if (ruleMinScore !== undefined && prepared.min_score !== undefined) {
          throw badRequest("cannot specify both [min_score] and [rule.min_score]");
        }
        request = {
          ...prepared,
          query: ruleQuery,
          ...(standard.sort === undefined ? {} : { sort: standard.sort }),
          ...(standard.searchAfter === undefined ? {} : { search_after: standard.searchAfter }),
          ...(ruleMinScore === undefined || prepared.min_score !== undefined ? {} : { min_score: ruleMinScore }),
        };
      } else if (retrieverName === "rescorer") {
        validateFields("rescorer", definition, new Set(["retriever", "rescore", "filter", "pre_filter"]));
        if (request.scroll !== undefined) throw badRequest("cannot specify [rescorer] and [scroll]");
        const rescoreDefinitions = definition.rescore === undefined
          ? []
          : Array.isArray(definition.rescore) ? definition.rescore : [definition.rescore];
        if (rescoreDefinitions.length === 0) throw badRequest("rescorer retriever requires a [rescore] definition");
        const windowSizes = rescoreDefinitions.map((rawRescore) => {
          const rescore = objectRecord(rawRescore);
          if (!rescore) throw badRequest("rescorer [rescore] definitions must be objects");
          const windowSize = rescore.window_size ?? 10;
          if (typeof windowSize !== "number" || !Number.isSafeInteger(windowSize) || windowSize < 1) {
            throw badRequest("rescore [window_size] must be a positive integer");
          }
          return windowSize;
        });
        const rankWindowSize = Math.min(...windowSizes);
        const requestedSize = request.size ?? 10;
        if (typeof requestedSize === "number" && Number.isSafeInteger(requestedSize) && requestedSize > rankWindowSize) {
          throw badRequest(`[rescorer] requires [window_size: ${rankWindowSize}] to be greater than or equal to [size: ${requestedSize}]`);
        }
        const rawChildRetriever = objectRecord(definition.retriever);
        if (!rawChildRetriever || Object.keys(rawChildRetriever).length !== 1) {
          throw badRequest("rescorer retriever requires exactly one child [retriever]");
        }
        let childRetriever: unknown = definition.retriever;
        const outerFilters = [
          ...queryFilters(definition.filter, "rescorer.filter"),
          ...queryFilters(definition.pre_filter, "rescorer.pre_filter"),
        ];
        if (outerFilters.length > 0) {
          const [childName] = Object.keys(rawChildRetriever);
          const childDefinition = objectRecord(rawChildRetriever[childName!]);
          if (!childDefinition) throw badRequest(`[${childName}] child retriever definition must be an object`);
          if (childName === "standard" && childDefinition.search_after !== undefined) {
            throw badRequest("[search_after] cannot be used in a child of a compound retriever");
          }
          if (!new Set(["standard", "knn", "rule", "rescorer"]).has(childName!)) {
            throw badRequest(`[rescorer] retriever does not support filters on child [${childName}]`);
          }
          const childFilters = [
            ...queryFilters(childDefinition.pre_filter, `${childName}.pre_filter`),
            ...outerFilters,
          ];
          childRetriever = {
            [childName!]: {
              ...childDefinition,
              pre_filter: childFilters,
            },
          };
        }
        if (request.search_after !== undefined) {
          throw badRequest("[search_after] cannot be used in a child of a compound retriever");
        }
        const childRequest = this.#prepareSearchRequest({ ...prepared, retriever: childRetriever });
        const nestedRescores = childRequest.rescore === undefined
          ? []
          : Array.isArray(childRequest.rescore) ? childRequest.rescore : [childRequest.rescore];
        request = {
          ...childRequest,
          rescore: [...nestedRescores, ...rescoreDefinitions],
        };
      } else if (retrieverName === "standard") {
        const standard = normalizeStandard(definition);
        if (request.knn !== undefined) throw badRequest("cannot specify [retriever] and [knn]");
        if (request.sort !== undefined) throw badRequest("cannot specify [retriever] and top-level [sort]");
        if (request.search_after !== undefined) throw badRequest("cannot specify [retriever] and top-level [search_after]");
        request = {
          ...prepared,
          query: applyFilters(standard.query, standard.filters),
          ...(standard.sort === undefined ? {} : { sort: standard.sort }),
          ...(standard.searchAfter === undefined ? {} : { search_after: standard.searchAfter }),
          ...(standard.minScore === undefined || prepared.min_score !== undefined ? {} : { min_score: standard.minScore }),
        };
      } else if (retrieverName === "knn") {
        if (request.knn !== undefined) throw badRequest("cannot specify both [knn] and [retriever.knn]");
        if (request.sort !== undefined) throw badRequest("cannot specify [retriever] and top-level [sort]");
        if (request.search_after !== undefined) throw badRequest("cannot specify [retriever] and top-level [search_after]");
        const knnFields = new Set([
          "field", "query_vector", "query_vector_builder", "k", "num_candidates", "visit_percentage", "similarity",
          "rescore_vector", "filter", "pre_filter", "min_score",
        ]);
        validateFields("knn", definition, knnFields);
        const knnMinScore = minScore(definition.min_score, "knn.min_score");
        if (knnMinScore !== undefined && prepared.min_score !== undefined) {
          throw badRequest("cannot specify both [min_score] and [knn.min_score]");
        }
        const filters = [...queryFilters(definition.filter, "knn.filter"), ...queryFilters(definition.pre_filter, "knn.pre_filter")];
        const knn = { ...definition };
        delete knn.pre_filter;
        delete knn.min_score;
        if (filters.length > 0) knn.filter = filters;
        request = {
          ...prepared,
          knn,
          ...(knnMinScore === undefined ? {} : { min_score: knnMinScore }),
        };
      } else {
        throw badRequest(`the search request uses an unsupported [${retrieverName}] retriever`);
      }
    }
    if (request.query !== undefined) request = { ...request, query: this.#resolveQueryRuleClause(request.query) };
    return request;
  }

  evaluateKnnSearchSettings(
    patterns: string,
    request: Record<string, unknown>,
    options: { ignoreUnavailable?: boolean; allowNoIndices?: boolean; expandWildcards?: string } = {},
  ): Record<string, unknown> {
    if (this.getEffectiveClusterSetting("search.knn_eval.enabled") === false) {
      throw badRequest("kNN evaluation is disabled by the [search.knn_eval.enabled] cluster setting");
    }
    const allowedRequestFields = new Set(["field", "k", "query_source", "baseline", "knn_settings", "allow_exact_baseline"]);
    const unsupportedRequestField = Object.keys(request).find((field) => !allowedRequestFields.has(field));
    if (unsupportedRequestField) throw badRequest(`unknown kNN evaluation request field [${unsupportedRequestField}]`);
    if (typeof request.field !== "string" || request.field.trim().length === 0) throw badRequest("kNN evaluation requires a non-empty [field]");
    if (typeof request.k !== "number" || !Number.isSafeInteger(request.k) || request.k < 1 || request.k > 1_000) {
      throw badRequest("kNN evaluation [k] must be an integer between [1] and [1000]");
    }
    const field = request.field;
    const k = request.k;
    const allowExact = request.allow_exact_baseline === true;
    if (request.allow_exact_baseline !== undefined && typeof request.allow_exact_baseline !== "boolean") {
      throw badRequest("kNN evaluation [allow_exact_baseline] must be a boolean");
    }

    const selectors = patterns.split(",").map((selector) => selector.trim()).filter(Boolean);
    if (selectors.length === 0) throw badRequest("kNN evaluation requires an index expression");
    const wildcardOptions = (options.expandWildcards ?? "open").split(",").map((value) => value.trim()).filter(Boolean);
    if (wildcardOptions.length === 0) throw badRequest("[expand_wildcards] must not be empty");
    const supportedWildcardOptions = new Set(["all", "open", "closed", "hidden", "none"]);
    if (wildcardOptions.some((value) => !supportedWildcardOptions.has(value))) {
      throw badRequest("[expand_wildcards] must contain [all], [open], [closed], [hidden], or [none]");
    }
    if (wildcardOptions.includes("none") && wildcardOptions.length > 1) {
      throw badRequest("[expand_wildcards] cannot combine [none] with other values");
    }
    if (wildcardOptions.includes("hidden") && !wildcardOptions.some((value) => value === "all" || value === "open" || value === "closed")) {
      throw badRequest("[expand_wildcards] [hidden] must be combined with [open], [closed], or [all]");
    }
    const includeOpen = wildcardOptions.includes("all") || wildcardOptions.includes("open");
    const includeClosed = wildcardOptions.includes("all") || wildcardOptions.includes("closed");
    const includeHidden = wildcardOptions.includes("all") || wildcardOptions.includes("hidden");
    const selectedNames = new Set<string>();
    for (const selector of selectors) {
      let selected: IndexMetadata[];
      try {
        selected = this.listIndices(selector);
      } catch (error) {
        if (options.ignoreUnavailable && error instanceof ApiError && error.statusCode === 404) continue;
        throw error;
      }
      const wildcard = selector === "_all" || selector.includes("*") || selector.includes("?");
      if (wildcard && wildcardOptions.includes("none")) throw badRequest("wildcard expressions are not accepted when [expand_wildcards] is [none]");
      const matched = wildcard ? selected.filter((metadata) => {
        const hidden = getSetting(metadata.settings, "index.hidden") === true || getSetting(metadata.settings, "index.hidden") === "true";
        return (metadata.state === "open" ? includeOpen : includeClosed) && (!hidden || includeHidden);
      }) : selected;
      if (wildcard && options.allowNoIndices === false && matched.length === 0) {
        throw notFound("index_not_found_exception", `wildcard expression [${selector}] did not match any eligible indices`);
      }
      for (const metadata of matched) {
        if (metadata.state === "closed") {
          if (options.ignoreUnavailable) continue;
          throw new ApiError(400, "index_closed_exception", `index [${metadata.name}] is closed`);
        }
        selectedNames.add(metadata.name);
      }
    }
    if (selectedNames.size === 0) throw notFound("index_not_found_exception", `no open indices matched [${patterns}]`);

    const indexStates: IndexState[] = [...selectedNames].sort().flatMap((name) => {
      const state = this.#indices.get(name);
      return state ? [state] : [];
    });
    if (indexStates.length === 0) throw notFound("index_not_found_exception", `no open indices matched [${patterns}]`);

    const fieldConfigurations: Array<{ state: IndexState; dimensions: number; elementType: string; similarity: string }> = [];
    for (const state of indexStates) {
      this.#assertIndexReadable(state);
      const enabled = getSetting(state.metadata.settings, "index.knn_eval.enabled");
      if (enabled === false || enabled === "false") {
        throw badRequest(`kNN evaluation is disabled for index [${state.metadata.name}] by [index.knn_eval.enabled]`);
      }
      const { mapping, multiField } = mappingAtPath(state.metadata.mappings, field);
      if (!mapping || mapping.type !== "dense_vector" || multiField) {
        throw badRequest(`field [${field}] must be a top-level [dense_vector] field on index [${state.metadata.name}]`);
      }
      if (nestedAncestorForField(state.metadata.mappings, field)) {
        throw badRequest(`field [${field}] must not be inside a nested object`);
      }
      const indexOptions = objectRecord(mapping.index_options);
      if (indexOptions?.type !== "bbq_disk") {
        throw badRequest(`field [${field}] on index [${state.metadata.name}] must use [index_options.type: bbq_disk]`);
      }
      const dimensions = Number(mapping.dims);
      const elementType = String(mapping.element_type ?? "float");
      const similarity = String(mapping.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
      if (!Number.isSafeInteger(dimensions) || dimensions <= 0) throw badRequest(`field [${field}] has invalid dense_vector dimensions`);
      if (fieldConfigurations.length > 0) {
        const first = fieldConfigurations[0]!;
        if (first.dimensions !== dimensions || first.elementType !== elementType || first.similarity !== similarity) {
          throw badRequest(`field [${field}] must have compatible vector mappings across all selected indices`);
        }
      }
      fieldConfigurations.push({ state, dimensions, elementType, similarity });
    }

    const vectorDocuments: KnnEvalVectorDocument[] = [];
    for (const { state, dimensions, elementType } of fieldConfigurations) {
      for (const shard of state.shards) {
        for (const document of shard.documents.values()) {
          const vector = storedDenseVector(getFieldValue(document.source, field), elementType, dimensions);
          if (!vector || vector.length !== (elementType === "bit" ? dimensions / 8 : dimensions)) continue;
          vectorDocuments.push({
            key: `${state.metadata.name}\u0000${shard.id}\u0000${document.id}`,
            index: state.metadata.name,
            shard: shard.id,
            id: document.id,
            vector,
          });
        }
      }
    }
    if (vectorDocuments.length === 0) throw badRequest(`field [${field}] contains no indexed vectors`);
    const firstConfiguration = fieldConfigurations[0]!;

    const source = objectRecord(request.query_source);
    if (!source) throw badRequest("kNN evaluation requires a [query_source] object");
    const queryVectors: Array<{ id: string; vector: number[] }> = [];
    let sourceType: "docs" | "vectors";
    if (source.from === "docs") {
      if (Object.keys(source).some((key) => key !== "from" && key !== "size" && key !== "seed")) {
        throw badRequest("kNN evaluation [docs] query source accepts [from], [size], and [seed]");
      }
      if (typeof source.size !== "number" || !Number.isSafeInteger(source.size) || source.size < 1 || source.size > 1_000) {
        throw badRequest("kNN evaluation [query_source.size] must be an integer between [1] and [1000]");
      }
      if (source.seed !== undefined && (typeof source.seed !== "number" || !Number.isFinite(source.seed))) {
        throw badRequest("kNN evaluation [query_source.seed] must be a finite number");
      }
      sourceType = "docs";
      const seed = source.seed === undefined ? randomUUID() : String(source.seed);
      const sampledDocuments = vectorDocuments
        .map((document) => ({ document, order: createHash("sha256").update(`${seed}\u0000${document.key}`).digest("hex") }))
        .sort((left, right) => left.order.localeCompare(right.order))
        .slice(0, source.size);
      for (const { document } of sampledDocuments) queryVectors.push({ id: `${document.index}:${document.shard}:${document.id}`, vector: document.vector });
    } else if (source.from === "vectors") {
      if (Object.keys(source).some((key) => key !== "from" && key !== "vectors")) {
        throw badRequest("kNN evaluation [vectors] query source accepts [from] and [vectors]");
      }
      if (!Array.isArray(source.vectors) || source.vectors.length < 1 || source.vectors.length > 1_000) {
        throw badRequest("kNN evaluation [query_source.vectors] must contain between [1] and [1000] vectors");
      }
      sourceType = "vectors";
      const ids = new Set<string>();
      for (const rawVector of source.vectors) {
        const item = objectRecord(rawVector);
        if (!item || Object.keys(item).some((key) => key !== "id" && key !== "query_vector")
          || typeof item.id !== "string" || item.id.length === 0) {
          throw badRequest("each kNN evaluation query vector requires a unique [id] and [query_vector]");
        }
        if (ids.has(item.id)) throw badRequest(`duplicate kNN evaluation query vector id [${item.id}]`);
        ids.add(item.id);
        const vector = denseVectorValues(item.query_vector, firstConfiguration.elementType, firstConfiguration.dimensions);
        if (!vector || vector.length !== (firstConfiguration.elementType === "bit" ? firstConfiguration.dimensions / 8 : firstConfiguration.dimensions)) {
          throw badRequest(`query vector [${item.id}] must contain [${firstConfiguration.dimensions}] values`);
        }
        queryVectors.push({ id: item.id, vector });
      }
    } else {
      throw badRequest("kNN evaluation [query_source.from] must be [docs] or [vectors]");
    }
    if (queryVectors.length === 0) throw badRequest("kNN evaluation query source produced no vectors");

    const rawCandidates = request.knn_settings;
    if (!Array.isArray(rawCandidates) || rawCandidates.length < 1 || rawCandidates.length > 32) {
      throw badRequest("kNN evaluation [knn_settings] must contain between [1] and [32] settings");
    }
    const rawBaseline = request.baseline;
    const baseline = rawBaseline === undefined
      ? { visitPercentage: 20, rescoreOversample: 100 }
      : normalizeKnnEvalSettings(rawBaseline, k, { baseline: true, allowExact });
    const settings = rawCandidates.map((entry) => normalizeKnnEvalSettings(entry, k, { baseline: false, allowExact: false }));
    if (new Set(settings.map((entry) => JSON.stringify(entry))).size !== settings.length) {
      throw badRequest("kNN evaluation [knn_settings] entries must be unique");
    }
    if (baseline.exact === true && vectorDocuments.length * queryVectors.length > 100_000_000) {
      throw badRequest("exact kNN evaluation baseline exceeds the limit of [100000000] vector comparisons");
    }

    const searchCandidates = (
      vector: number[],
      queryId: string,
      searchSettings: KnnEvalSettings,
    ): { hits: Array<{ key: string; score: number }>; vectorOps: number } => {
      const totalVectors = vectorDocuments.length;
      let visitCount: number;
      if (searchSettings.exact === true) visitCount = totalVectors;
      else if (searchSettings.numCandidates !== undefined) visitCount = Math.min(totalVectors, searchSettings.numCandidates);
      else {
        const percentage = searchSettings.visitPercentage ?? 0;
        visitCount = percentage === 0
          ? Math.min(totalVectors, Math.max(k, Math.ceil(Math.sqrt(totalVectors) * 4)))
          : Math.min(totalVectors, Math.max(k, Math.ceil(totalVectors * percentage / 100)));
      }
      const seed = `${queryId}\u0000${searchSettings.visitPercentage ?? "auto"}\u0000${searchSettings.numCandidates ?? "auto"}`;
      const visited = searchSettings.exact === true
        ? vectorDocuments
        : vectorDocuments
          .map((document) => ({ document, order: createHash("sha256").update(`${seed}\u0000${document.key}`).digest("hex") }))
          .sort((left, right) => left.order.localeCompare(right.order))
          .slice(0, visitCount)
          .map(({ document }) => document);
      const hits = visited.flatMap((document) => {
        const score = vectorSimilarity(vector, document.vector, firstConfiguration.similarity, firstConfiguration.elementType, firstConfiguration.dimensions);
        return score ? [{ key: document.key, score: score.score, exactScore: score.score }] : [];
      });
      if (searchSettings.exact !== true && hits.length > 1) {
        const minScore = Math.min(...hits.map((hit) => hit.score));
        const maxScore = Math.max(...hits.map((hit) => hit.score));
        for (const hit of hits) {
          const normalized = maxScore === minScore ? 1 : (hit.score - minScore) / (maxScore - minScore);
          hit.score = Math.round(normalized * 255) / 255;
        }
        const rescoreWindow = searchSettings.rescoreOversample === undefined
          ? 0
          : Math.min(hits.length, 10_000, Math.ceil(k * searchSettings.rescoreOversample));
        const rescoreKeys = new Set([...hits]
          .sort((left, right) => right.score - left.score || left.key.localeCompare(right.key))
          .slice(0, rescoreWindow)
          .map(({ key }) => key));
        for (const hit of hits) if (rescoreKeys.has(hit.key)) hit.score = hit.exactScore;
      }
      const rankedHits = hits
        .sort((left, right) => right.score - left.score || left.key.localeCompare(right.key))
        .slice(0, k)
        .map(({ key, score }) => ({ key, score }));
      return { hits: rankedHits, vectorOps: visited.length };
    };

    const baselineStart = performance.now();
    const baselineHits = new Map<string, Array<{ key: string; score: number }>>();
    const failures: Record<string, { error: { type: string; reason: string } }> = {};
    let baselineVectorOps = 0;
    for (const query of queryVectors) {
      const result = searchCandidates(query.vector, query.id, baseline);
      baselineVectorOps += result.vectorOps;
      if (result.hits.length < k) {
        failures[query.id] = { error: { type: "illegal_argument_exception", reason: `baseline returned fewer than [${k}] hits` } };
      } else baselineHits.set(query.id, result.hits);
    }
    const baselineTookMs = Math.max(0, Number((performance.now() - baselineStart).toFixed(3)));

    const results = settings.map((entry) => {
      const startedAt = performance.now();
      let vectorOps = 0;
      let includedQueries = 0;
      let excludedQueries = 0;
      let recallTotal = 0;
      for (const query of queryVectors) {
        const reference = baselineHits.get(query.id);
        if (!reference) continue;
        const result = searchCandidates(query.vector, query.id, entry);
        vectorOps += result.vectorOps;
        const cutoff = reference.at(-1)!.score;
        if (entry.rescoreOversample !== undefined && result.hits.some((hit) => hit.score > cutoff + 1e-12)) {
          excludedQueries += 1;
          continue;
        }
        const referenceKeys = new Set(reference.map(({ key }) => key));
        const found = result.hits.filter(({ key }) => referenceKeys.has(key)).length;
        recallTotal += found / k;
        includedQueries += 1;
      }
      const tookMs = Math.max(0, Number((performance.now() - startedAt).toFixed(3)));
      return {
        knn_settings: reportedKnnEvalSettings(entry, k),
        recall: includedQueries === 0 ? null : recallTotal / includedQueries,
        included_queries: includedQueries,
        excluded_queries: excludedQueries,
        took_ms: tookMs,
        vector_ops: vectorOps,
      };
    });

    return {
      query_source: { from: sourceType },
      baseline: reportedKnnEvalSettings(baseline, k),
      baseline_took_ms: baselineTookMs,
      baseline_vector_ops: baselineVectorOps,
      baseline_vector_ops_kind: baseline.exact === true ? "full_precision_scan" : "quantized_visit_plus_rescore",
      results,
      failures,
    };
  }

  #searchDiversify(
    patterns: string | undefined,
    request: SearchRequest,
    definition: Record<string, unknown>,
    candidateResult?: SearchResult,
    prepareOnly = false,
    indexOptions: ResolveIndexOptions = {},
  ): SearchResult | SearchRequest {
    const allowedFields = new Set([
      "retriever", "type", "field", "rank_window_size", "query_vector", "query_vector_builder", "lambda", "size",
      "filter", "min_score", "_name",
    ]);
    const unsupported = Object.keys(definition).find((field) => !allowedFields.has(field));
    if (unsupported) throw badRequest(`[diversify] retriever does not support [${unsupported}]`);
    if (request.rescore !== undefined) throw badRequest("cannot specify [retriever] and [rescore]");
    if (request.query !== undefined) throw badRequest("search requests cannot specify both [query] and [retriever]");
    if (request.knn !== undefined) throw badRequest("cannot specify [retriever] and [knn]");
    if (request.sort !== undefined) throw badRequest("cannot specify [sort] and [retriever.diversify]");
    if (request.search_after !== undefined) throw badRequest("cannot specify [search_after] and [retriever.diversify]");
    if (request.scroll !== undefined) throw badRequest("cannot specify [diversify] and [scroll]");
    if (definition.type !== "mmr") throw badRequest(`[diversify] only supports [type: mmr]`);
    if (typeof definition.field !== "string" || definition.field.trim().length === 0) {
      throw badRequest("[diversify] requires a non-empty [field]");
    }
    if (definition.query_vector !== undefined && definition.query_vector_builder !== undefined) {
      throw badRequest("[diversify] can have one of [query_vector] or [query_vector_builder], but not both");
    }
    if (definition.query_vector_builder !== undefined) {
      throw badRequest("[diversify] query_vector_builder must be resolved before search");
    }
    const field = definition.field;
    const rankWindowSize = definition.rank_window_size ?? 10;
    if (typeof rankWindowSize !== "number" || !Number.isSafeInteger(rankWindowSize) || rankWindowSize < 1) {
      throw badRequest("[diversify.rank_window_size] must be a positive integer");
    }
    const requestSize = request.size ?? 10;
    if (typeof requestSize !== "number" || !Number.isSafeInteger(requestSize) || requestSize < 0) {
      throw badRequest("[size] must be a non-negative integer");
    }
    if (requestSize > rankWindowSize) {
      throw badRequest(`[diversify] requires [rank_window_size: ${rankWindowSize}] to be greater than or equal to [size: ${requestSize}]`);
    }
    const from = request.from ?? 0;
    if (typeof from !== "number" || !Number.isSafeInteger(from) || from < 0) {
      throw badRequest("[from] must be a non-negative integer");
    }
    const diversifiedSize = definition.size ?? Math.min(10, rankWindowSize);
    if (typeof diversifiedSize !== "number" || !Number.isSafeInteger(diversifiedSize) || diversifiedSize <= 0) {
      throw badRequest("[diversify.size] must be a positive integer");
    }
    if (diversifiedSize > rankWindowSize) {
      throw badRequest(`[diversify.size] of ${diversifiedSize} cannot be greater than [rank_window_size] of ${rankWindowSize}`);
    }
    const lambda = definition.lambda;
    if (typeof lambda !== "number" || !Number.isFinite(lambda) || lambda < 0 || lambda > 1) {
      throw badRequest("[diversify] MMR requires [lambda] between 0 and 1");
    }
    const queryVector = definition.query_vector;
    if (queryVector !== undefined && (!Array.isArray(queryVector)
      || queryVector.length === 0
      || queryVector.some((value) => typeof value !== "number" || !Number.isFinite(value)))) {
      throw badRequest("[diversify.query_vector] must be a non-empty array of finite numbers");
    }
    const queryVectorValues = queryVector as number[] | undefined;
    const filters = definition.filter === undefined
      ? []
      : Array.isArray(definition.filter) ? definition.filter : [definition.filter];
    if (!filters.every((filter) => objectRecord(filter) !== undefined)) {
      throw badRequest("[diversify.filter] must contain query objects");
    }
    const child = objectRecord(definition.retriever);
    if (!child || Object.keys(child).length !== 1) {
      throw badRequest("[diversify] requires exactly one child [retriever]");
    }
    const [childName] = Object.keys(child);
    const childDefinition = objectRecord(child[childName!]);
    if (!childDefinition) throw badRequest(`[${childName}] child retriever definition must be an object`);
    let childRetriever: unknown = definition.retriever;
    if (filters.length > 0) {
      const supportedChildren = new Set(["standard", "knn", "rule", "rescorer", "diversify"]);
      if (!supportedChildren.has(childName!)) {
        throw badRequest(`[diversify] retriever does not support filters on child [${childName}]`);
      }
      const filterKey = childName === "diversify" ? "filter" : "pre_filter";
      const existingFilters = childDefinition[filterKey] === undefined
        ? []
        : Array.isArray(childDefinition[filterKey]) ? childDefinition[filterKey] as unknown[] : [childDefinition[filterKey]];
      childRetriever = {
        [childName!]: {
          ...childDefinition,
          [filterKey]: [...existingFilters, ...filters],
        },
      };
    }
    if (definition.min_score !== undefined && (typeof definition.min_score !== "number" || !Number.isFinite(definition.min_score))) {
      throw badRequest("[diversify.min_score] must be a finite number");
    }
    const effectiveMinScore = definition.min_score ?? request.min_score;
    if (definition.min_score !== undefined && request.min_score !== undefined) {
      throw badRequest("cannot specify both [min_score] and [diversify.min_score]");
    }
    if (effectiveMinScore !== undefined && (typeof effectiveMinScore !== "number" || !Number.isFinite(effectiveMinScore))) {
      throw badRequest("[diversify.min_score] must be a finite number");
    }
    const childRequest: SearchRequest = {
      ...request,
      retriever: childRetriever,
      from: 0,
      size: rankWindowSize,
    };
    delete childRequest.min_score;
    if (prepareOnly) return childRequest;
    const childResult = candidateResult ?? this.search(patterns, childRequest, indexOptions);
    const snapshot = request.pit === undefined ? undefined : this.#pointInTimes.get(request.pit.id);
    const vectorStates = snapshot?.indices ?? [...this.#indices.values()];
    const vectorStateByName = new Map(vectorStates.map((state) => [state.metadata.name, state]));
    const vectorForHit = (hit: SearchResult["hits"]["hits"][number]): { vector: number[]; elementType: string; dimensions: number } | undefined => {
      const state = vectorStateByName.get(hit._index);
      if (!state) return undefined;
      const { mapping, multiField } = mappingAtPath(state.metadata.mappings, field);
      if (!mapping || multiField || !["dense_vector", "semantic_text", "semantic"].includes(String(mapping.type))) {
        throw badRequest(`[diversify.field] [${field}] must be a [dense_vector], [semantic_text], or [semantic] field`);
      }
      if (nestedAncestorForField(state.metadata.mappings, field)) {
        throw badRequest(`[diversify.field] [${field}] cannot be inside a nested object`);
      }
      let document: StoredDocument | undefined;
      for (const shard of state.shards) {
        const candidate = shard.documents.get(hit._id);
        if (candidate && (hit._routing === undefined || candidate.routing === hit._routing)) {
          document = candidate;
          break;
        }
      }
      if (!document) return undefined;
      const semanticDenseOptions = mapping.type === "semantic"
        ? objectRecord(objectRecord(mapping.index_options)?.dense_vector) ?? {}
        : {};
      const inference = document.inferenceFields?.[field];
      const elementType = String(semanticDenseOptions.element_type ?? inference?.elementType ?? mapping.element_type ?? "float");
      const dimensions = Number(mapping.dims ?? 0);
      let vectors: number[][];
      if (mapping.type === "dense_vector") {
        const vector = storedDenseVector(getFieldValue(document.source, field), elementType, dimensions);
        vectors = vector ? [vector] : [];
      } else {
        vectors = inference?.chunks
          .map((chunk) => chunk.embeddings)
          .filter((embedding): embedding is number[] => Array.isArray(embedding)
            && embedding.every((value) => typeof value === "number" && Number.isFinite(value))) ?? [];
      }
      if (vectors.length === 0) return undefined;
      if (vectors.length > 1 && queryVectorValues === undefined) {
        throw badRequest(`[query_vector] or [query_vector_builder] must be supplied when diversifying on inference field [${field}]`);
      }
      let selectedVector = vectors[0]!;
      if (vectors.length > 1 && queryVectorValues !== undefined) {
        let highestScore = Number.NEGATIVE_INFINITY;
        for (const vector of vectors) {
          if (vector.length !== queryVectorValues.length) continue;
          const score = vectorSimilarity(queryVectorValues, vector, "max_inner_product", elementType, dimensions)?.score;
          if (score !== undefined && score > highestScore) {
            selectedVector = vector;
            highestScore = score;
          }
        }
        if (highestScore === Number.NEGATIVE_INFINITY) {
          throw badRequest(`[diversify.query_vector] dimensions do not match field [${field}]`);
        }
      }
      if (queryVectorValues !== undefined && selectedVector.length !== queryVectorValues.length) {
        throw badRequest(`[diversify.query_vector] dimensions do not match field [${field}]`);
      }
      return { vector: selectedVector, elementType, dimensions: dimensions || selectedVector.length };
    };
    const vectors = childResult.hits.hits.map(vectorForHit);
    const similarity = (left: number[], right: number[], elementType: string, dimensions: number): number => {
      const score = vectorSimilarity(left, right, "max_inner_product", elementType, dimensions)?.score;
      if (score === undefined) throw badRequest(`[diversify.field] [${field}] vectors must have matching dimensions`);
      return score;
    };
    const querySimilarities = vectors.map((entry) => entry && queryVectorValues
      ? similarity(queryVectorValues, entry.vector, entry.elementType, entry.dimensions)
      : 0);
    let firstSelected = -1;
    for (let index = 0; index < vectors.length; index += 1) {
      if (!vectors[index]) continue;
      if (firstSelected < 0 || querySimilarities[index]! > querySimilarities[firstSelected]!) firstSelected = index;
    }
    const selected = new Set<number>();
    if (firstSelected >= 0) {
      selected.add(firstSelected);
      let previousSelected = firstSelected;
      const maxSimilarityToSelected = Array.from({ length: vectors.length }, () => Number.NEGATIVE_INFINITY);
      while (selected.size < diversifiedSize && selected.size < vectors.length) {
        let bestIndex = -1;
        let bestScore = Number.NEGATIVE_INFINITY;
        const previous = vectors[previousSelected]!;
        for (let index = 0; index < vectors.length; index += 1) {
          const candidate = vectors[index];
          if (!candidate || selected.has(index)) continue;
          const currentSimilarity = similarity(previous.vector, candidate.vector, candidate.elementType, candidate.dimensions);
          maxSimilarityToSelected[index] = Math.max(maxSimilarityToSelected[index]!, currentSimilarity);
          const mmrScore = lambda * querySimilarities[index]!
            - (1 - lambda) * maxSimilarityToSelected[index]!;
          if (mmrScore > bestScore) {
            bestIndex = index;
            bestScore = mmrScore;
          }
        }
        if (bestIndex < 0) break;
        selected.add(bestIndex);
        previousSelected = bestIndex;
      }
    }
    const diversifiedHits = childResult.hits.hits.filter((_hit, index) => selected.has(index));
    const minScoredHits = effectiveMinScore === undefined
      ? diversifiedHits
      : diversifiedHits.filter((hit) => hit._score !== null && hit._score >= effectiveMinScore);
    const page = minScoredHits.slice(from, from + requestSize);
    const pageScores = page.flatMap((hit) => hit._score === null ? [] : [hit._score]);
    return {
      ...childResult,
      hits: {
        ...childResult.hits,
        max_score: pageScores.length > 0 ? Math.max(...pageScores) : null,
        hits: page,
      },
    };
  }

  #diversifyDefinition(request: SearchRequest): Record<string, unknown> {
    const retriever = objectRecord(request.retriever);
    const definition = objectRecord(retriever?.diversify);
    if (!definition || Object.keys(retriever!).length !== 1) {
      throw badRequest("[retriever] must contain exactly one [diversify] retriever definition");
    }
    return definition;
  }

  prepareDiversifyChildSearch(request: SearchRequest): SearchRequest {
    return this.#searchDiversify(undefined, request, this.#diversifyDefinition(request), undefined, true) as SearchRequest;
  }

  completeDiversifySearch(
    patterns: string | undefined,
    request: SearchRequest,
    candidates: SearchResult,
    options: ResolveIndexOptions = {},
  ): SearchResult {
    return this.#searchDiversify(patterns, request, this.#diversifyDefinition(request), candidates, false, options) as SearchResult;
  }

  search(
    patterns: string | undefined,
    request: SearchRequest = {},
    indexOptions: ResolveIndexOptions = {},
    includeShardAggregationState = false,
  ): SearchResult {
    if (request.retriever !== undefined) {
      const retriever = objectRecord(request.retriever);
      const diversify = objectRecord(retriever?.diversify);
      if (diversify) {
        if (Object.keys(retriever!).length !== 1) {
          throw badRequest("[retriever] must contain exactly one retriever definition");
        }
        return this.#searchDiversify(patterns, request, diversify, undefined, false, indexOptions) as SearchResult;
      }
    }
    request = this.#prepareSearchRequest(request);
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    const allowExpensiveQueries = this.getEffectiveClusterSetting("search.allow_expensive_queries") !== false;
    const referencedMltIndices = moreLikeThisReferenceIndices(request);
    if (request.pit !== undefined && request.scroll !== undefined) throw badRequest("a search request cannot use both point in time and scroll");
    if (request.pit !== undefined) {
      if (request.routing !== undefined) throw badRequest("search requests with a point in time must not specify routing");
      if (patterns !== undefined) throw badRequest("search requests with a point in time must not specify an index");
      const id = request.pit?.id;
      if (typeof id !== "string" || id.length === 0) throw badRequest("point-in-time search requires a pit.id");
      const now = Date.now();
      this.#prunePointInTimes(now);
      const pointInTime = this.#pointInTimes.get(id);
      if (!pointInTime) throw new ApiError(404, "search_context_missing_exception", `No search context found for id [${id}]`);
      this.#assertSearchContextOwner(pointInTime.owner);
      const readable = this.#readableIndices(pointInTime.selector, pointInTime.indices);
      this.#assertDiskBbqSearchLicense(readable, request);
      this.#assertRankVectorsSearchLicense(readable, request);
      for (const snapshot of pointInTime.indices) {
        this.#assertIndexReadable(this.#indices.get(snapshot.metadata.name) ?? snapshot);
      }
      if (request.pit.keep_alive !== undefined) {
        pointInTime.expiresAt = now + searchContextKeepAliveMilliseconds(request.pit.keep_alive);
      }
      const resolveGeoShape = this.#createGeoShapeResolver();
      const searchStates = searchStatesForIndices(readable, pointInTime.routing, this.#loadedSynonymSetsByIndex);
      const queryContexts = queryContextsForIndices(readable, this.#readableReferences(referencedMltIndices), this.#loadedSynonymSetsByIndex, referencedMltIndices);
      const result = searchIndices(
        searchStates,
        request,
        this.#storedScripts,
        resolveGeoShape,
        includeShardAggregationState,
        queryContexts.documentsByIndex,
        queryContexts.indexAnalysisContextsByName,
        this.#mlTrainedModels,
        resolveTermsLookup,
        resolvePercolateDocument,
        allowExpensiveQueries,
      );
      this.#recordSearchFieldUsage(searchStates, request);
      this.#recordSearchAggregationUsage(searchStates, request);
      result.pit_id = id;
      return result;
    }
    const metadata = this.listIndices(patterns ?? "*", indexOptions);
    const states = metadata.flatMap((item) => {
      const state = this.#indices.get(item.name);
      return state ? [state] : [];
    });
    this.#assertDiskBbqSearchLicense(states, request);
    this.#assertRankVectorsSearchLicense(states, request);
    for (const state of states) this.#assertIndexReadable(state);
    const readable = this.#readableIndices(patterns, states);
    const references = this.#readableReferences(referencedMltIndices);
    const resolveGeoShape = this.#createGeoShapeResolver();
    if (request.scroll === undefined) {
      const searchStates = searchStatesForIndices(readable, request.routing, this.#loadedSynonymSetsByIndex);
      const queryContexts = queryContextsForIndices(readable, references, this.#loadedSynonymSetsByIndex, referencedMltIndices);
      const result = searchIndices(
        searchStates,
        request,
        this.#storedScripts,
        resolveGeoShape,
        includeShardAggregationState,
        queryContexts.documentsByIndex,
        queryContexts.indexAnalysisContextsByName,
        this.#mlTrainedModels,
        resolveTermsLookup,
        resolvePercolateDocument,
        allowExpensiveQueries,
      );
      this.#recordSearchFieldUsage(searchStates, request);
      this.#recordSearchAggregationUsage(searchStates, request);
      return result;
    }

    this.#ensureSearchContextCapacity();
    request = stableScrollRequest(request);
    const ttl = searchContextKeepAliveMilliseconds(request.scroll);
    const snapshot = this.#snapshotIndices(states);
    const readableSnapshot = this.#readableIndices(patterns, snapshot);
    const searchStates = searchStatesForIndices(readableSnapshot, request.routing, this.#loadedSynonymSetsByIndex);
    const queryContexts = queryContextsForIndices(readableSnapshot, references, this.#loadedSynonymSetsByIndex, referencedMltIndices);
    const result = searchIndices(
      searchStates,
      request,
      this.#storedScripts,
      resolveGeoShape,
      includeShardAggregationState,
      queryContexts.documentsByIndex,
      queryContexts.indexAnalysisContextsByName,
      this.#mlTrainedModels,
      resolveTermsLookup,
      resolvePercolateDocument,
      allowExpensiveQueries,
    );
    this.#recordSearchFieldUsage(searchStates, request);
    this.#recordSearchAggregationUsage(searchStates, request);
    const fromValue = Number(request.from ?? 0);
    const sizeValue = Number(request.size ?? 10);
    const from = Number.isFinite(fromValue) ? Math.max(0, Math.floor(fromValue)) : 0;
    const pageSize = Number.isFinite(sizeValue) ? Math.min(10_000, Math.max(0, Math.floor(sizeValue))) : 10;
    const scrollRequest = { ...request };
    delete scrollRequest.scroll;
    delete scrollRequest.from;
    const id = randomUUID();
    this.#scrolls.set(id, {
      indices: snapshot,
      ...(patterns === undefined ? {} : { selector: patterns }),
      ...(this.#indexReadAuthorization.getStore() ? { owner: this.#indexReadAuthorization.getStore()!.owner } : {}),
      request: scrollRequest,
      ...(result.hits.hits.at(-1)?.sort === undefined ? {} : { searchAfter: result.hits.hits.at(-1)!.sort! }),
      position: from + result.hits.hits.length,
      pageSize,
      expiresAt: Date.now() + ttl,
    });
    result._scroll_id = id;
    return result;
  }

  async searchShard(indexName: string, shardId: number, request: SearchRequest = {}): Promise<SearchResult> {
    request = this.#prepareSearchRequest(request);
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    const allowExpensiveQueries = this.getEffectiveClusterSetting("search.allow_expensive_queries") !== false;
    if (request.scroll !== undefined) {
      this.#ensureSearchContextCapacity();
      request = stableScrollRequest(request);
    }
    const referencedMltIndices = moreLikeThisReferenceIndices(request);
    if (request.pit !== undefined || request.suggest !== undefined || request.retriever !== undefined) {
      throw badRequest("shard search does not support point in time, suggestions, or retrievers");
    }
    const state = this.#indices.get(indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    if (this.#authorizeIndexRead(indexName, [state.metadata]).size) {
      throw new ApiError(403, "security_exception", "restricted reads require an index search");
    }
    this.#assertIndexReadable(state);
    this.#assertDiskBbqSearchLicense([state], request);
    this.#assertRankVectorsSearchLicense([state], request);
    if (!Number.isSafeInteger(shardId) || shardId < 0 || shardId >= state.shards.length) {
      throw badRequest(`invalid shard [${shardId}] for index [${indexName}]`);
    }
    const baseSearchState = searchStatesForIndex(state, request.routing, this.#loadedSynonymSetsByIndex)
      .find((searchState) => searchState.shardId === shardId);
    if (!baseSearchState) throw badRequest(`routing does not select shard [${shardId}] for index [${indexName}]`);
    const copyKey = shardCopyKey(state.metadata, shardId);
    if (this.#localShardCopies !== undefined && !this.#localShardCopies.has(copyKey)) {
      throw new ApiError(503, "shard_not_found_exception", `node does not hold an allocated copy of shard [${indexName}][${shardId}]`);
    }
    const shard = state.shards[shardId]!;
    const localView = await this.#shardDataStore.readDocuments(state.metadata, shardId);
    if (localView.nextSequenceNumber !== shard.nextSeqNo) {
      throw new ApiError(503, "shard_not_ready_exception", `local shard copy [${indexName}][${shardId}] is at sequence number [${localView.nextSequenceNumber}] while the engine is at [${shard.nextSeqNo}]`);
    }
    const searchStates: SearchIndexState[] = [{ ...baseSearchState, documents: localView.documents }];
    const queryContexts = queryContextsForIndices([state], [...this.#indices.values()], this.#loadedSynonymSetsByIndex, referencedMltIndices);
    const result = searchIndices(
      searchStates,
      request,
      this.#storedScripts,
      this.#createGeoShapeResolver(),
      true,
      queryContexts.documentsByIndex,
      queryContexts.indexAnalysisContextsByName,
      this.#mlTrainedModels,
      resolveTermsLookup,
      resolvePercolateDocument,
      allowExpensiveQueries,
    );
    this.#recordSearchFieldUsage(searchStates, request);
    this.#recordSearchAggregationUsage(searchStates, request);
    if (request.scroll !== undefined) {
      this.#ensureSearchContextCapacity();
      const ttl = searchContextKeepAliveMilliseconds(request.scroll);
      this.#sharedInvertedIndices.add(baseSearchState.invertedIndex);
      const snapshotSearchStates: SearchIndexState[] = [{
        ...baseSearchState,
        metadata: clone(state.metadata),
        documents: new Map(localView.documents),
      }];
      const fromValue = Number(request.from ?? 0);
      const sizeValue = Number(request.size ?? 10);
      const scrollRequest = { ...request };
      delete scrollRequest.scroll;
      delete scrollRequest.from;
      const id = randomUUID();
      this.#scrolls.set(id, {
        indices: [state],
        searchStates: snapshotSearchStates,
        ...(this.#indexReadAuthorization.getStore() ? { owner: this.#indexReadAuthorization.getStore()!.owner } : {}),
        request: scrollRequest,
        ...(result.hits.hits.at(-1)?.sort === undefined ? {} : { searchAfter: result.hits.hits.at(-1)!.sort! }),
        position: fromValue + result.hits.hits.length,
        pageSize: sizeValue,
        expiresAt: Date.now() + ttl,
      });
      result._scroll_id = id;
    }
    return result;
  }

  #createGeoShapeResolver(): NonNullable<import("./analysis.js").SynonymAnalysisContext["resolveGeoShape"]> {
    const cache = new Map<string, GeoShapeGeometry>();
    return (reference) => {
      const cacheKey = JSON.stringify([reference.index, reference.id, reference.path, reference.routing ?? null]);
      const cached = cache.get(cacheKey);
      if (cached) return cached;
      const document = this.getDocument(reference.index, reference.id, reference.routing);
      const value = getFieldValue(document._source, reference.path);
      if (value === undefined || value === null) {
        throw notFound("document_missing_exception", `indexed geo_shape document [${reference.id}] has no value for field [${reference.path}]`);
      }
      const mapping = mappingAtPath(this.getIndex(document._index).mappings, reference.path).mapping;
      if (mapping?.type !== "geo_shape") throw badRequest(`indexed geo_shape field [${reference.path}] is not mapped as [geo_shape]`);
      const shape = parseGeoShape(value, {
        coerce: mapping.coerce === true,
        ignoreZ: mapping.ignore_z_value !== false,
        orientation: mapping.orientation,
      });
      cache.set(cacheKey, shape);
      return shape;
    };
  }

  #createTermsLookupResolver(): NonNullable<SynonymAnalysisContext["resolveTermsLookup"]> {
    const cache = new Map<string, unknown[]>();
    return (reference) => {
      const cacheKey = JSON.stringify([reference.index, reference.id, reference.path, reference.routing ?? null]);
      const cached = cache.get(cacheKey);
      if (cached) return cached;
      const document = this.getDocument(reference.index, reference.id, reference.routing);
      const metadata = this.getIndex(document._index);
      const sourceMapping = objectRecord(metadata.mappings._source);
      if (sourceMapping?.enabled === false || getSetting(metadata.settings, "index.mapping.source.mode") === "disabled") {
        throw badRequest(`terms lookup requires [_source] to be enabled on index [${document._index}]`);
      }
      const sourceValue = getFieldValue(document._source, reference.path);
      const values = sourceValue === undefined ? [] : flattenValues(sourceValue);
      cache.set(cacheKey, values);
      return values;
    };
  }

  #createPercolateDocumentResolver(): NonNullable<SynonymAnalysisContext["resolvePercolateDocument"]> {
    const cache = new Map<string, { index: string; source: Record<string, unknown>; version: number }>();
    return (reference) => {
      const cacheKey = JSON.stringify([reference.index, reference.id, reference.routing ?? null, reference.preference ?? null]);
      const cached = cache.get(cacheKey);
      if (cached) return cached;
      const document = this.getDocument(reference.index, reference.id, reference.routing, { exclude_vectors: false });
      const metadata = this.getIndex(document._index);
      const sourceMapping = objectRecord(metadata.mappings._source);
      if (sourceMapping?.enabled === false || getSetting(metadata.settings, "index.mapping.source.mode") === "disabled") {
        throw badRequest(`percolate query requires [_source] to be enabled on index [${document._index}]`);
      }
      const resolved = { index: document._index, source: document._source, version: document._version };
      cache.set(cacheKey, resolved);
      return resolved;
    };
  }

  #validatePercolateQueries(query: unknown, context: SynonymAnalysisContext): void {
    validatePercolateQueries(query, {
      ...context,
      allowExpensiveQueries: this.getEffectiveClusterSetting("search.allow_expensive_queries") !== false,
    });
  }

  scroll(id: string, keepAlive: unknown = "1d"): SearchResult {
    const now = Date.now();
    this.#pruneScrolls(now);
    const context = this.#scrolls.get(id);
    if (!context) throw new ApiError(404, "search_context_missing_exception", `No search context found for id [${id}]`);
    this.#assertSearchContextOwner(context.owner);
    const readable = this.#readableIndices(context.selector, context.indices);
    for (const snapshot of context.indices) {
      this.#assertIndexReadable(this.#indices.get(snapshot.metadata.name) ?? snapshot);
    }
    context.expiresAt = now + searchContextKeepAliveMilliseconds(keepAlive);
    const request: SearchRequest = context.searchAfter === undefined
      ? { ...context.request, from: context.position, size: context.pageSize }
      : { ...context.request, from: 0, size: context.pageSize, search_after: context.searchAfter };
    this.#assertDiskBbqSearchLicense(readable, request);
    this.#assertRankVectorsSearchLicense(readable, request);
    const referencedMltIndices = moreLikeThisReferenceIndices(request);
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    const allowExpensiveQueries = this.getEffectiveClusterSetting("search.allow_expensive_queries") !== false;
    const searchStates = context.searchStates && readable.every((state, index) => state === context.indices[index])
      ? context.searchStates
      : searchStatesForIndices(readable, context.request.routing, this.#loadedSynonymSetsByIndex);
    const queryContexts = queryContextsForIndices(readable, this.#readableReferences(referencedMltIndices), this.#loadedSynonymSetsByIndex, referencedMltIndices);
    const result = searchIndices(
      searchStates,
      request,
      this.#storedScripts,
      this.#createGeoShapeResolver(),
      false,
      queryContexts.documentsByIndex,
      queryContexts.indexAnalysisContextsByName,
      this.#mlTrainedModels,
      resolveTermsLookup,
      resolvePercolateDocument,
      allowExpensiveQueries,
    );
    this.#recordSearchFieldUsage(searchStates, request);
    this.#recordSearchAggregationUsage(searchStates, request);
    context.position += result.hits.hits.length;
    if (context.searchAfter !== undefined) {
      const lastSort = result.hits.hits.at(-1)?.sort;
      if (lastSort !== undefined) context.searchAfter = lastSort;
    }
    result._scroll_id = id;
    return result;
  }

  clearScroll(ids?: unknown): { succeeded: boolean; num_freed: number } {
    this.#pruneScrolls();
    if (ids === undefined || ids === "_all") {
      const owner = this.#indexReadAuthorization.getStore()?.owner;
      let numFreed = 0;
      for (const [id, context] of this.#scrolls) {
        if (context.owner === owner && this.#scrolls.delete(id)) numFreed += 1;
      }
      return { succeeded: true, num_freed: numFreed };
    }
    const requested = Array.isArray(ids) ? ids : [ids];
    if (!requested.every((id) => typeof id === "string")) throw badRequest("scroll_id must be a string or an array of strings");
    let numFreed = 0;
    for (const id of requested as string[]) {
      const context = this.#scrolls.get(id);
      if (context) this.#assertSearchContextOwner(context.owner);
      if (this.#scrolls.delete(id)) numFreed += 1;
    }
    return { succeeded: numFreed > 0, num_freed: numFreed };
  }

  releaseScroll(id: string): void {
    this.#scrolls.delete(id);
  }

  async submitAsyncSearch(
    patterns: string | undefined,
    request: SearchRequest,
    options: { waitForCompletionTimeout?: unknown; keepAlive?: unknown; keepOnCompletion?: boolean } = {},
  ): Promise<Record<string, unknown>> {
    if (request.scroll !== undefined) throw badRequest("async search does not support scroll");
    this.#pruneAsyncSearches();
    const waitMilliseconds = asyncSearchWaitMilliseconds(options.waitForCompletionTimeout, 1_000);
    const keepAliveMilliseconds = searchContextKeepAliveMilliseconds(options.keepAlive ?? "5d");
    const startTime = Date.now();
    const id = randomUUID();
    const context: AsyncSearchContext = {
      id,
      ...(this.#indexReadAuthorization.getStore() ? { owner: this.#indexReadAuthorization.getStore()!.owner } : {}),
      patterns,
      request: structuredClone(request),
      startTime,
      expiresAt: startTime + keepAliveMilliseconds,
      state: "running",
      completion: Promise.resolve(),
    };
    this.#asyncSearches.set(id, context);
    context.completion = new Promise<void>((resolve) => {
      setImmediate(() => {
        if (this.#asyncSearches.get(id) !== context) {
          resolve();
          return;
        }
        try {
          context.response = this.search(patterns, context.request);
          context.completionStatus = 200;
          context.state = "completed";
        } catch (error) {
          context.completionStatus = error instanceof ApiError ? error.statusCode : 500;
          context.error = {
            type: error instanceof ApiError ? error.type : "internal_server_error",
            reason: error instanceof Error ? error.message : String(error),
          };
          context.state = "failed";
        }
        context.completionTime = Date.now();
        resolve();
      });
    });

    let waitExpired = waitMilliseconds === 0;
    if (waitMilliseconds < 0) {
      await context.completion;
    } else if (waitMilliseconds > 0) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        context.completion,
        new Promise<void>((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
      ]);
      if (timer !== undefined) clearTimeout(timer);
      waitExpired = context.state === "running"
        || (context.completionTime !== undefined && context.completionTime - startTime > waitMilliseconds);
    }

    if (context.state !== "running" && !options.keepOnCompletion && !waitExpired) {
      this.#asyncSearches.delete(id);
      return this.#asyncSearchDocument(context, false);
    }
    return this.#asyncSearchDocument(context, true);
  }

  async getAsyncSearch(
    id: string,
    options: { keepAlive?: unknown; waitForCompletionTimeout?: unknown; returnIntermediateResults?: boolean } = {},
  ): Promise<Record<string, unknown>> {
    const context = this.#requireAsyncSearch(id);
    if (options.keepAlive !== undefined) context.expiresAt = Date.now() + searchContextKeepAliveMilliseconds(options.keepAlive);
    const waitMilliseconds = asyncSearchWaitMilliseconds(options.waitForCompletionTimeout, 0);
    if (waitMilliseconds < 0) await context.completion;
    else if (waitMilliseconds > 0 && context.state === "running") {
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        context.completion,
        new Promise<void>((resolve) => { timer = setTimeout(resolve, waitMilliseconds); }),
      ]);
      if (timer !== undefined) clearTimeout(timer);
    }
    const result = this.#asyncSearchDocument(context, true);
    if (context.state === "running" && options.returnIntermediateResults === false) result.response = emptySearchResult();
    return result;
  }

  getAsyncSearchStatus(id: string, keepAlive: unknown = "5d"): Record<string, unknown> {
    const context = this.#requireAsyncSearch(id);
    context.expiresAt = Date.now() + searchContextKeepAliveMilliseconds(keepAlive);
    return this.#asyncSearchStatus(context, true);
  }

  deleteAsyncSearch(id: string): { acknowledged: boolean } {
    this.#pruneAsyncSearches();
    const context = this.#asyncSearches.get(id);
    if (context) this.#assertAsyncSearchOwner(context);
    return { acknowledged: this.#asyncSearches.delete(id) };
  }

  #assertAsyncSearchOwner(context: AsyncSearchContext): void {
    const caller = this.#indexReadAuthorization.getStore();
    if (caller && caller.owner !== context.owner) {
      throw new ApiError(403, "security_exception", "user is not authorized to access this async search");
    }
  }

  #requireAsyncSearch(id: string): AsyncSearchContext {
    this.#pruneAsyncSearches();
    const context = this.#asyncSearches.get(id);
    if (!context) throw notFound("resource_not_found_exception", `async search [${id}] not found`);
    this.#assertAsyncSearchOwner(context);
    return context;
  }

  #asyncSearchStatus(context: AsyncSearchContext, includeId: boolean): Record<string, unknown> {
    return {
      ...(includeId ? { id: context.id } : {}),
      is_partial: context.state !== "completed",
      is_running: context.state === "running",
      start_time_in_millis: context.startTime,
      expiration_time_in_millis: context.expiresAt,
      ...(context.completionTime === undefined ? {} : { completion_time_in_millis: context.completionTime }),
      ...(context.completionStatus === undefined ? {} : { completion_status: context.completionStatus }),
      ...(context.error === undefined ? {} : { error: context.error }),
      _shards: context.response?._shards ?? emptySearchResult()._shards,
    };
  }

  #asyncSearchDocument(context: AsyncSearchContext, includeId: boolean): Record<string, unknown> {
    return {
      ...this.#asyncSearchStatus(context, includeId),
      response: context.response ?? emptySearchResult(),
    };
  }

  termsEnum(patterns: string, request: Record<string, unknown>): Record<string, unknown> {
    const field = typeof request.field === "string" ? request.field : "";
    if (!field) throw badRequest("terms_enum requires a field");
    const prefix = request.string === undefined ? "" : request.string;
    if (typeof prefix !== "string") throw badRequest("terms_enum string must be a string");
    if (Buffer.byteLength(prefix, "utf8") > 32_766) throw badRequest("terms_enum string exceeds the maximum UTF-8 term length");
    const sizeValue = Number(request.size ?? 10);
    if (!Number.isFinite(sizeValue) || sizeValue < 0) throw badRequest("terms_enum size must be a non-negative number");
    const size = Math.floor(sizeValue);
    const caseInsensitive = request.case_insensitive === true;
    const searchAfter = request.search_after;
    if (searchAfter !== undefined && typeof searchAfter !== "string") throw badRequest("terms_enum search_after must be a string");
    const timeout = request.timeout === undefined
      ? 1_000
      : request.timeout === "-1" || request.timeout === -1
        ? -1
        : request.timeout === "0" || request.timeout === 0
          ? 0
          : durationMilliseconds(request.timeout);
    if (timeout === undefined || timeout < -1) throw badRequest(`invalid terms_enum timeout [${String(request.timeout)}]`);

    const startedAt = performance.now();
    const metadata = this.listIndices(patterns);
    const policies = this.#authorizeIndexRead(patterns, metadata);
    const terms = new Set<string>();
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    let successful = 0;
    const totalShards = metadata.reduce((sum, item) => sum + primaryShardCount(item), 0);
    let complete = true;
    for (const item of metadata) {
      const original = this.#indices.get(item.name);
      if (!original) continue;
      const state = applyIndexReadPolicy(original, policies.get(item.name));
      this.#assertIndexReadable(state);
      const documents = documentsForIndex(state);
      if (request.index_filter !== undefined) {
        validateTermsLookups(request.index_filter, {
          mappings: state.metadata.mappings,
          settings: state.metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        this.#validatePercolateQueries(request.index_filter, {
          mappings: state.metadata.mappings,
          settings: state.metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
      }
      if (request.index_filter !== undefined && !documents.some((document) => matchesStoredQuery(
        document,
        request.index_filter,
        documents,
        state.metadata.mappings,
        {
          mappings: state.metadata.mappings,
          settings: state.metadata.settings,
          ...(this.#loadedSynonymSetsByIndex.has(state.metadata.name)
            ? { synonymSets: this.#loadedSynonymSetsByIndex.get(state.metadata.name)! }
            : {}),
          resolveGeoShape,
          resolveTermsLookup,
        },
      ))) continue;
      successful += state.shards.length;

      const { mapping, multiField } = mappingAtPath(state.metadata.mappings, field);
      const fieldIndices = state.shards.map((shard) => shard.invertedIndex.fields.get(field));
      let available: string[] = [];
      if (mapping?.index === false) continue;
      if (mapping?.type === "keyword" || mapping?.type === "constant_keyword" || mapping?.type === "wildcard") {
        if (fieldIndices.some(Boolean)) {
          const encodedTerms = new Set(fieldIndices.flatMap((fieldIndex) => [...(fieldIndex?.exactPostings.keys() ?? [])]));
          available = [...encodedTerms].flatMap((encoded) => {
            try {
              const value = JSON.parse(encoded) as unknown;
              return typeof value === "string" ? [value] : [];
            } catch { return []; }
          });
        } else if (multiField) {
          const sourceField = field.split(".").slice(0, -1).join(".");
          available = documents.flatMap((document) => flattenValues(getFieldValue(document.source, sourceField)))
            .filter((value): value is string => typeof value === "string");
        }
      } else {
        available = [...new Set(fieldIndices.flatMap((fieldIndex) => [...(fieldIndex?.postings.keys() ?? [])]))];
      }
      const normalizedPrefix = caseInsensitive ? prefix.toLocaleLowerCase() : prefix;
      for (const term of available) {
        if (timeout > 0 && performance.now() - startedAt >= timeout) {
          complete = false;
          break;
        }
        const normalizedTerm = caseInsensitive ? term.toLocaleLowerCase() : term;
        if (normalizedTerm.startsWith(normalizedPrefix) && (searchAfter === undefined || term > searchAfter)) terms.add(term);
      }
      if (!complete) break;
    }
    const sortedTerms = [...terms].sort((left, right) => left < right ? -1 : left > right ? 1 : 0);
    if (timeout > 0 && performance.now() - startedAt >= timeout) complete = false;
    return {
      _shards: { total: totalShards, successful, failed: 0 },
      terms: sortedTerms.slice(0, size),
      complete,
    };
  }

  openPointInTime(
    patterns: string | undefined,
    keepAlive: unknown,
    ignoreUnavailable = false,
    routing?: string,
  ): { id: string; _shards: { total: number; successful: number; failed: number } } {
    const ttl = searchContextKeepAliveMilliseconds(keepAlive);
    this.#prunePointInTimes();
    this.#ensureSearchContextCapacity();
    let metadata: IndexMetadata[];
    try {
      metadata = this.listIndices(patterns);
    } catch (error) {
      if (!ignoreUnavailable || !(error instanceof ApiError) || error.statusCode !== 404) throw error;
      metadata = [];
    }
    this.#authorizeIndexRead(patterns, metadata);
    const indices: IndexState[] = [];
    for (const item of metadata) {
      const state = this.#indices.get(item.name);
      if (!state) continue;
      try {
        this.#assertIndexReadable(state);
        indices.push(...this.#snapshotIndices([state]));
      } catch (error) {
        if (!ignoreUnavailable) throw error;
      }
    }
    if (indices.length === 0 && !ignoreUnavailable) throw notFound("index_not_found_exception", "no open indices were resolved for the point in time");
    const id = randomUUID();
    this.#pointInTimes.set(id, {
      indices,
      ...(patterns === undefined ? {} : { selector: patterns }),
      ...(this.#indexReadAuthorization.getStore() ? { owner: this.#indexReadAuthorization.getStore()!.owner } : {}),
      ...(routing === undefined ? {} : { routing }),
      expiresAt: Date.now() + ttl,
    });
    const shardCount = searchStatesForIndices(indices, routing).length;
    return { id, _shards: { total: shardCount, successful: shardCount, failed: 0 } };
  }

  closePointInTime(id: string): { succeeded: boolean; num_freed: number } {
    this.#prunePointInTimes();
    const pointInTime = this.#pointInTimes.get(id);
    if (!pointInTime) return { succeeded: false, num_freed: 0 };
    this.#assertSearchContextOwner(pointInTime.owner);
    this.#pointInTimes.delete(id);
    return { succeeded: true, num_freed: searchStatesForIndices(pointInTime.indices, pointInTime.routing).length };
  }

  #prunePointInTimes(now = Date.now()): void {
    for (const [id, pointInTime] of this.#pointInTimes) {
      if (pointInTime.expiresAt <= now) this.#pointInTimes.delete(id);
    }
  }

  #pruneScrolls(now = Date.now()): void {
    for (const [id, context] of this.#scrolls) {
      if (context.expiresAt <= now) this.#scrolls.delete(id);
    }
  }

  #ensureSearchContextCapacity(): void {
    this.#pruneScrolls();
    this.#prunePointInTimes();
    if (this.#scrolls.size + this.#pointInTimes.size >= 64) {
      throw new ApiError(429, "too_many_search_contexts_exception", "maximum number of open search contexts [64] reached");
    }
  }

  #pruneAsyncSearches(now = Date.now()): void {
    for (const [id, context] of this.#asyncSearches) {
      if (context.expiresAt <= now) this.#asyncSearches.delete(id);
    }
  }

  count(
    patterns: string | undefined,
    query: unknown = { match_all: {} },
    routing?: string,
    options: ResolveIndexOptions = {},
  ): number {
    const metadata = this.listIndices(patterns ?? "*", options);
    const policies = this.#authorizeIndexRead(patterns, metadata);
    let count = 0;
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    for (const item of metadata) {
      const original = this.#indices.get(item.name);
      if (!original) continue;
      const state = applyIndexReadPolicy(original, policies.get(item.name));
      this.#assertIndexReadable(state);
      validateTermsLookups(query, {
        mappings: item.mappings,
        settings: item.settings,
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      });
      this.#validatePercolateQueries(query, {
        mappings: item.mappings,
        settings: item.settings,
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      });
      const shards = shardsForIndex(state, routing);
      if (query !== null && typeof query === "object" && Object.keys(query).length === 1
        && Object.hasOwn(query, "match_all") && (query as Record<string, unknown>).match_all !== undefined) {
        count += shards.reduce((total, shard) => total + shard.documents.size, 0);
        continue;
      }
      const documents = shards.flatMap((shard) => [...shard.documents.values()]);
      count += documents.filter((document) => matchesStoredQuery(document, query, documents, item.mappings, {
        mappings: item.mappings,
        settings: item.settings,
        ...(this.#loadedSynonymSetsByIndex.has(item.name)
          ? { synonymSets: this.#loadedSynonymSetsByIndex.get(item.name)! }
          : {}),
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      })).length;
    }
    return count;
  }

  indexStats(patterns?: string): Array<{ metadata: IndexMetadata; documentCount: number; storeBytes: number }> {
    return this.listIndices(patterns).map((metadata) => {
      const state = this.#indices.get(metadata.name)!;
      let storeBytes = 0;
      const documents = documentsForIndex(state);
      for (const document of documents) storeBytes += Buffer.byteLength(JSON.stringify(document.source));
      return { metadata, documentCount: documents.length, storeBytes };
    });
  }

  indexDiskUsage(indices: IndexMetadata[]): { totalShards: number; indices: Record<string, Record<string, unknown>> } {
    const response: Record<string, Record<string, unknown>> = {};
    let totalShards = 0;
    const formatBytes = (value: number): string => {
      if (value < 1024) return `${value}b`;
      const units = ["kb", "mb", "gb", "tb"];
      let amount = value;
      let unit = -1;
      do {
        amount /= 1024;
        unit += 1;
      } while (amount >= 1024 && unit < units.length - 1);
      const rounded = Number(amount.toFixed(1));
      return `${rounded}${units[unit]}`;
    };
    const fieldMetrics = (storedBytes: number): Record<string, unknown> => ({
      total: formatBytes(storedBytes),
      total_in_bytes: storedBytes,
      inverted_index: { total: "0b", total_in_bytes: 0 },
      stored_fields: formatBytes(storedBytes),
      stored_fields_in_bytes: storedBytes,
      doc_values: "0b",
      doc_values_in_bytes: 0,
      doc_values_skipper: "0b",
      doc_values_skipper_in_bytes: 0,
      points: "0b",
      points_in_bytes: 0,
      norms: "0b",
      norms_in_bytes: 0,
      term_vectors: "0b",
      term_vectors_in_bytes: 0,
      knn_vectors: "0b",
      knn_vectors_in_bytes: 0,
    });

    for (const metadata of indices) {
      const state = this.#indices.get(metadata.name);
      if (!state) continue;
      this.#assertIndexReadable(state);
      totalShards += primaryShardCount(metadata);
      const fieldBytes = new Map<string, number>([["_id", 0], ["_source", 0]]);
      const addField = (name: string, value: number): void => {
        fieldBytes.set(name, (fieldBytes.get(name) ?? 0) + value);
      };
      const visitMappings = (mapping: Record<string, unknown>, prefix = ""): void => {
        const properties = asAliasOptions(mapping.properties) ?? {};
        for (const [name, rawDefinition] of Object.entries(properties)) {
          const definition = asAliasOptions(rawDefinition) ?? {};
          const path = prefix ? `${prefix}.${name}` : name;
          fieldBytes.set(path, fieldBytes.get(path) ?? 0);
          visitMappings(definition, path);
          const multiFields = asAliasOptions(definition.fields) ?? {};
          for (const multiField of Object.keys(multiFields)) fieldBytes.set(`${path}.${multiField}`, fieldBytes.get(`${path}.${multiField}`) ?? 0);
        }
      };
      visitMappings(metadata.mappings);

      let storeBytes = 0;
      const visitSource = (value: unknown, prefix: string): void => {
        if (Array.isArray(value)) {
          if (value.some((entry) => entry !== null && typeof entry === "object" && !Array.isArray(entry))) {
            for (const entry of value) visitSource(entry, prefix);
          } else if (prefix) {
            addField(prefix, Buffer.byteLength(JSON.stringify(value)));
          }
          return;
        }
        if (value !== null && typeof value === "object") {
          const entries = Object.entries(value as Record<string, unknown>);
          if (entries.length === 0 && prefix) addField(prefix, 2);
          for (const [name, entry] of entries) visitSource(entry, prefix ? `${prefix}.${name}` : name);
          return;
        }
        if (prefix) addField(prefix, Buffer.byteLength(JSON.stringify(value)));
      };
      for (const document of documentsForIndex(state)) {
        const sourceBytes = Buffer.byteLength(JSON.stringify(document.source));
        storeBytes += sourceBytes;
        addField("_source", sourceBytes);
        addField("_id", Buffer.byteLength(document.id));
        visitSource(document.source, "");
      }
      const totalFieldBytes = [...fieldBytes.values()].reduce((sum, value) => sum + value, 0);
      response[metadata.name] = {
        store_size: formatBytes(storeBytes),
        store_size_in_bytes: storeBytes,
        all_fields: fieldMetrics(totalFieldBytes),
        fields: Object.fromEntries([...fieldBytes.entries()].sort(([left], [right]) => left.localeCompare(right))
          .map(([field, bytes]) => [field, fieldMetrics(bytes)])),
      };
    }
    return { totalShards, indices: response };
  }

  shardStats(indexName: string, shardId: number): { documentCount: number; storeBytes: number } {
    const state = this.#indices.get(indexName);
    if (!state) throw notFound("index_not_found_exception", `no such index [${indexName}]`);
    const shard = state.shards[shardId];
    if (!shard) throw badRequest(`index [${indexName}] does not have shard [${shardId}]`);
    let storeBytes = 0;
    for (const document of shard.documents.values()) {
      storeBytes += Buffer.byteLength(JSON.stringify(document.source));
    }
    return { documentCount: shard.documents.size, storeBytes };
  }

  async deleteByQuery(patterns: string, query: unknown, routing?: string): Promise<Record<string, unknown>> {
    const startedAt = performance.now();
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    return this.#mutex.runExclusive(async () => {
      let deleted = 0;
      const indices = this.listIndices(patterns);
      const policies = this.#authorizeIndexRead(patterns, indices);
      for (const metadata of indices) {
        const original = this.#indices.get(metadata.name);
        if (!original) continue;
        const state = applyIndexReadPolicy(original, policies.get(metadata.name));
        this.#assertIndexReadable(state);
        this.#assertIndexWritable(state, true);
        const documents = shardsForIndex(state, routing).flatMap((shard) => [...shard.documents.values()]);
        validateTermsLookups(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        this.#validatePercolateQueries(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        for (const document of documents) {
          if (!matchesStoredQuery(document, query, documents, metadata.mappings, {
            mappings: metadata.mappings,
            settings: metadata.settings,
            ...(this.#loadedSynonymSetsByIndex.has(metadata.name)
              ? { synonymSets: this.#loadedSynonymSetsByIndex.get(metadata.name)! }
              : {}),
            resolveGeoShape,
            resolveTermsLookup,
            resolvePercolateDocument,
          })) continue;
          const shard = shardFor(state, document.id, document.routing);
          const event: StoreEvent = {
            type: "delete-document",
            index: metadata.name,
            id: document.id,
            seqNo: shard.nextSeqNo,
            shardId: shard.id,
          };
          await this.#eventLog.append(event);
          this.#applyEvent(event);
          await this.#persistShardEvent(event);
          deleted += 1;
        }
      }
      return {
        took: Math.max(0, Math.floor(performance.now() - startedAt)),
        timed_out: false,
        total: deleted,
        deleted,
        batches: Math.ceil(deleted / 1_000),
        version_conflicts: 0,
        noops: 0,
        retries: { bulk: 0, search: 0 },
        throttled_millis: 0,
        failures: [],
      };
    });
  }

  async updateByQuery(patterns: string, query: unknown, partial: unknown, routing?: string): Promise<Record<string, unknown>> {
    assertSource(partial);
    const startedAt = performance.now();
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    return this.#mutex.runExclusive(async () => {
      let updated = 0;
      let total = 0;
      let noops = 0;
      const indices = this.listIndices(patterns);
      const policies = this.#authorizeIndexRead(patterns, indices);
      for (const metadata of indices) {
        const original = this.#indices.get(metadata.name);
        if (!original) continue;
        const state = applyIndexReadPolicy(original, policies.get(metadata.name));
        this.#assertIndexReadable(state);
        this.#assertIndexWritable(state);
        const documents = shardsForIndex(state, routing).flatMap((shard) => [...shard.documents.values()]);
        validateTermsLookups(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        this.#validatePercolateQueries(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        for (const document of documents) {
          if (!matchesStoredQuery(document, query, documents, metadata.mappings, {
            mappings: metadata.mappings,
            settings: metadata.settings,
            ...(this.#loadedSynonymSetsByIndex.has(metadata.name)
              ? { synonymSets: this.#loadedSynonymSetsByIndex.get(metadata.name)! }
              : {}),
            resolveGeoShape,
            resolveTermsLookup,
            resolvePercolateDocument,
          })) continue;
          total += 1;
          const stored = shardFor(original, document.id, document.routing).documents.get(document.id)!;
          const mergedSource = mergeObjects(stored.source, partial);
          const sourceNumberTokens = mergeJsonNumberTokens(
            stored.sourceNumberTokens,
            partial,
            jsonNumberTokensFor(partial),
            mergedSource,
          );
          const result = await this.#putDocumentUnlocked(metadata.name, document.id, mergedSource, {
            ...(document.routing === undefined ? {} : { routing: document.routing }),
            ...(sourceNumberTokens === undefined ? {} : { sourceNumberTokens }),
          });
          if (result.result === "noop") noops += 1;
          else updated += 1;
        }
      }
      return {
        took: Math.max(0, Math.floor(performance.now() - startedAt)),
        timed_out: false,
        total,
        updated,
        deleted: 0,
        batches: Math.ceil(total / 1_000),
        version_conflicts: 0,
        noops,
        retries: { bulk: 0, search: 0 },
        throttled_millis: 0,
        failures: [],
      };
    });
  }

  async reindex(
    sourcePattern: string,
    destination: string,
    query?: unknown,
    opType: "index" | "create" = "index",
    pipeline?: string,
  ): Promise<Record<string, unknown>> {
    const startedAt = performance.now();
    const resolveGeoShape = this.#createGeoShapeResolver();
    const resolveTermsLookup = this.#createTermsLookupResolver();
    const resolvePercolateDocument = this.#createPercolateDocumentResolver();
    const sources = this.listIndices(sourcePattern);
    const policies = this.#authorizeIndexRead(sourcePattern, sources);
    const documents = sources.flatMap((metadata) => {
      const state = this.#indices.get(metadata.name);
      if (!state) return [];
      const readable = applyIndexReadPolicy(state, policies.get(metadata.name));
      this.#assertIndexReadable(readable);
      const sourceDocuments = documentsForIndex(readable);
      return sourceDocuments.map((document) => ({ metadata, document, sourceDocuments, state: readable }));
    });
    if (query) {
      for (const metadata of sources) {
        validateTermsLookups(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
        this.#validatePercolateQueries(query, {
          mappings: metadata.mappings,
          settings: metadata.settings,
          resolveGeoShape,
          resolveTermsLookup,
          resolvePercolateDocument,
        });
      }
    }
    let created = 0;
    let updated = 0;
    let noops = 0;
    let total = 0;
    for (const { metadata, document, sourceDocuments, state } of documents) {
      this.#assertIndexReadable(state);
      if (query && !matchesStoredQuery(document, query, sourceDocuments, state.metadata.mappings, {
        mappings: state.metadata.mappings,
        settings: state.metadata.settings,
        ...(this.#loadedSynonymSetsByIndex.has(state.metadata.name)
          ? { synonymSets: this.#loadedSynonymSetsByIndex.get(state.metadata.name)! }
          : {}),
        resolveGeoShape,
        resolveTermsLookup,
        resolvePercolateDocument,
      })) continue;
      total += 1;
      const result = await this.indexDocument(destination, document.id, document.source, {
        opType,
        ...(pipeline === undefined ? {} : { pipeline }),
        ...(document.routing === undefined ? {} : { routing: document.routing }),
        ...(document.sourceNumberTokens === undefined ? {} : { sourceNumberTokens: document.sourceNumberTokens }),
      });
      if (result.result === "created") created += 1;
      else if (result.result === "noop") noops += 1;
      else updated += 1;
    }
    return {
      took: Math.max(0, Math.floor(performance.now() - startedAt)),
      timed_out: false,
      total,
      updated,
      created,
      deleted: 0,
      batches: Math.ceil(total / 1_000),
      version_conflicts: 0,
      noops,
      retries: { bulk: 0, search: 0 },
      throttled_millis: 0,
      requests_per_second: -1,
      failures: [],
    };
  }

  health(patterns?: string, activeDataNodes = 1): ClusterHealth {
    const indices = patterns ? this.listIndices(patterns) : this.listIndices();
    const openIndices = indices.filter((metadata) => metadata.state === "open");
    const activeCopiesPerShard = Math.max(0, activeDataNodes);
    const primaryShards = openIndices.reduce((sum, metadata) => sum + primaryShardCount(metadata), 0);
    const totalShards = openIndices.reduce((sum, metadata) => sum + primaryShardCount(metadata) * (1 + replicaCount(metadata, activeDataNodes)), 0);
    const activeShards = openIndices.reduce((sum, metadata) => {
      const copies = Math.min(1 + replicaCount(metadata, activeDataNodes), activeCopiesPerShard);
      return sum + primaryShardCount(metadata) * copies;
    }, 0);
    const activePrimaryShards = activeCopiesPerShard > 0 ? primaryShards : 0;
    const unassignedShards = totalShards - activeShards;
    const unassignedPrimaryShards = primaryShards - activePrimaryShards;
    const openIndicesByName = new Map(openIndices.map((metadata) => [metadata.name, metadata]));
    const delayedUnassignedShards = this.#shardAllocationAssignments.filter((assignment) => {
      if (assignment.state !== "UNASSIGNED" || assignment.primary || assignment.unassignedReason !== "NODE_LEFT") return false;
      const metadata = openIndicesByName.get(assignment.index);
      return metadata !== undefined && delayedAllocationState(metadata, assignment).delayed;
    }).length;
    return {
      cluster_name: this.clusterName,
      status: unassignedPrimaryShards > 0 ? "red" : unassignedShards > 0 ? "yellow" : "green",
      timed_out: false,
      number_of_nodes: 1,
      number_of_data_nodes: activeDataNodes,
      active_primary_shards: activePrimaryShards,
      active_shards: activeShards,
      relocating_shards: 0,
      initializing_shards: 0,
      unassigned_shards: unassignedShards,
      delayed_unassigned_shards: delayedUnassignedShards,
      number_of_pending_tasks: 0,
      number_of_in_flight_fetch: 0,
      task_max_waiting_in_queue_millis: 0,
      active_shards_percent_as_number: totalShards === 0 ? 100 : activeShards / totalShards * 100,
    };
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#compactionTimer) clearInterval(this.#compactionTimer);
    if (this.#backgroundVectorMergeImmediate) clearImmediate(this.#backgroundVectorMergeImmediate);
    this.#backgroundVectorMergeImmediate = undefined;
    this.#pendingVectorSegmentMerges.clear();
    const vectorMergeWorkers = [...this.#vectorMergeWorkers];
    this.#vectorMergeWorkers.clear();
    this.#vectorMergeReservations.clear();
    this.#activeVectorMergeJobs.clear();
    this.#activeVectorMergeKeys.clear();
    await Promise.all(vectorMergeWorkers.map((worker) => worker.terminate()));
    await this.#mutex.runExclusive(async () => undefined);
    await this.#geoIpDownloader.close();
    await this.#geoIpDatabases.close();
  }
}
