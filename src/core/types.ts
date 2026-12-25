import type { GeoShapeFieldIndex } from "./geo-shape.js";

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonObject | JsonValue[];
export type JsonObject = { [key: string]: JsonValue };
export type DocumentSource = Record<string, unknown>;

export interface IndexDefinition {
  settings?: Record<string, unknown>;
  mappings?: Record<string, unknown>;
  aliases?: Record<string, unknown>;
  lifecycle?: Record<string, unknown>;
  data_stream_options?: Record<string, unknown>;
}

export interface IndexTemplateDefinition {
  index_patterns: string[];
  priority?: number;
  composed_of?: string[];
  template?: IndexDefinition;
  data_stream?: Record<string, unknown>;
  _meta?: Record<string, unknown>;
}

export interface LegacyIndexTemplateDefinition extends IndexDefinition {
  index_patterns: string[];
  order?: number;
  version?: number;
  _meta?: Record<string, unknown>;
}

export interface ComponentTemplateDefinition {
  template: IndexDefinition;
  version?: number;
  _meta?: Record<string, unknown>;
}

export interface IngestPipelineDefinition {
  description?: string;
  processors: Array<Record<string, unknown>>;
  on_failure?: Array<Record<string, unknown>>;
  version?: number;
  _meta?: Record<string, unknown>;
  created_date_millis?: number;
  modified_date_millis?: number;
}

export type GeoIpDatabaseProvider =
  | { maxmind: { account_id: string } }
  | { ipinfo: Record<string, never> }
  | { local: { type: string } }
  | { web: Record<string, never> };

export interface GeoIpDatabaseConfigurationRecord {
  id: string;
  name: string;
  provider: GeoIpDatabaseProvider;
  version: number;
  modifiedDateMillis: number;
}

export interface LogstashPipelineDefinition {
  description: string;
  last_modified: string | number;
  pipeline: string;
  pipeline_metadata: Record<string, unknown> & { type: string; version: string };
  pipeline_settings: Record<string, unknown>;
  username: string;
}

export interface LicenseDefinition {
  uid: string;
  type: string;
  issue_date_in_millis: number;
  expiry_date_in_millis: number;
  start_date_in_millis: number;
  max_nodes: number | null;
  max_resource_units: number | null;
  issued_to: string;
  issuer: string;
  signature?: string;
  version?: number;
  subscription_type?: string;
  feature?: string;
}

export interface LicenseState {
  license: LicenseDefinition | null;
  trialStarted: boolean;
}

export interface StoredScriptDefinition {
  lang: string;
  source: string | Record<string, unknown>;
  options?: Record<string, string>;
}

export interface SearchApplicationScriptDefinition {
  lang?: string;
  source: string | Record<string, unknown>;
  params?: Record<string, unknown>;
  options?: Record<string, string>;
}

export interface SearchApplicationTemplateDefinition {
  script?: SearchApplicationScriptDefinition | null;
  dictionary?: unknown;
}

export interface SearchApplicationDefinition {
  name: string;
  indices: string[];
  updated_at_millis: number;
  analytics_collection_name?: string;
  template?: SearchApplicationTemplateDefinition | null;
}

export interface SynonymRuleDefinition {
  id: string;
  synonyms: string;
}

export type QueryRuleType = "pinned" | "exclude";
export type QueryRuleCriteriaType = "always" | "exact" | "fuzzy" | "prefix" | "suffix" | "contains" | "lt" | "lte" | "gt" | "gte";

export interface QueryRuleCriteria {
  type: QueryRuleCriteriaType;
  metadata?: string;
  values?: unknown[];
}

export interface QueryRuleActions {
  ids?: string[];
  docs?: Array<{ _index?: string; _id: string }>;
}

export interface QueryRuleDefinition {
  rule_id: string;
  type: QueryRuleType;
  criteria: QueryRuleCriteria[];
  actions: QueryRuleActions;
  priority?: number;
}

export interface ClusterSettings {
  persistent: Record<string, unknown>;
  transient: Record<string, unknown>;
}

export interface IndexMetadata {
  name: string;
  uuid?: string;
  createdAt: string;
  state: "open" | "closed";
  settings: Record<string, unknown>;
  mappings: Record<string, unknown>;
  aliases: Record<string, unknown>;
  metadataVersion?: number;
  mappingVersion?: number;
  settingsVersion?: number;
  aliasesVersion?: number;
  ilm?: IlmIndexLifecycleState;
  downsample?: {
    fixed_interval: string;
    interval_milliseconds: number;
    sampling_method: "aggregate" | "last_value";
    origin_index_name?: string;
  };
}

export interface IlmPolicyDefinition {
  name: string;
  version: number;
  modified_date: number;
  policy: {
    phases: Record<string, Record<string, unknown>>;
    _meta?: Record<string, unknown>;
    [key: string]: unknown;
  };
}

export interface AutoscalingPolicyDefinition {
  roles: string[];
  deciders: Record<string, Record<string, unknown>>;
}

export interface IlmIndexLifecycleState {
  policy: string;
  policy_version: number;
  lifecycle_date_millis: number;
  phase: string;
  phase_time_millis: number;
  action: string;
  action_time_millis: number;
  step: string;
  step_time_millis: number;
  phase_index: number;
  action_index: number;
  failed_step?: string | undefined;
  step_info?: Record<string, unknown> | undefined;
}

export interface SlmSnapshotConfiguration {
  indices?: string[];
  ignore_unavailable: boolean;
  include_global_state: boolean;
  feature_states?: string[];
  partial: boolean;
  metadata?: Record<string, unknown>;
}

export interface SlmPolicyConfiguration {
  schedule: string;
  name: string;
  repository: string;
  config: SlmSnapshotConfiguration;
  retention?: {
    expire_after: string | number;
    min_count: number;
    max_count: number;
  };
}

export interface SlmPolicyStats {
  policy: string;
  snapshots_taken: number;
  snapshots_failed: number;
  snapshots_deleted: number;
  snapshot_deletion_failures: number;
}

export interface SlmSnapshotAttempt {
  snapshot_name: string;
  time: number;
  cause?: string;
}

export interface SlmInProgressSnapshot {
  name: string;
  uuid: string;
  state: "STARTED";
  start_time_millis: number;
}

export interface SlmPolicyDefinition {
  name: string;
  version: number;
  modified_date: number;
  policy: SlmPolicyConfiguration;
  next_execution_millis: number;
  stats: SlmPolicyStats;
  last_success?: SlmSnapshotAttempt;
  last_failure?: SlmSnapshotAttempt;
  in_progress?: SlmInProgressSnapshot;
}

export type SlmOperationMode = "RUNNING" | "STOPPING" | "STOPPED";

export interface SlmGlobalStats {
  retention_runs: number;
  retention_failed: number;
  retention_timed_out: number;
  retention_deletion_time_millis: number;
  total_snapshots_deleted: number;
  total_snapshot_deletion_failures: number;
  total_snapshots_failed: number;
  total_snapshots_taken: number;
}

export interface DataTransformConfig {
  source: { index: string | string[]; query?: unknown; runtime_mappings?: Record<string, unknown>; [key: string]: unknown };
  dest: { index: string; pipeline?: string; aliases?: unknown; [key: string]: unknown };
  description?: string;
  frequency?: string;
  latest?: { sort: string; unique_key: string[]; [key: string]: unknown };
  pivot?: { group_by?: Record<string, unknown>; aggregations?: Record<string, unknown>; [key: string]: unknown };
  sync?: Record<string, unknown>;
  retention_policy?: unknown;
  settings?: Record<string, unknown>;
  _meta?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface DataTransformIndexerStats {
  documents_processed: number;
  documents_indexed: number;
  documents_deleted: number;
  search_failures: number;
  index_failures: number;
  search_time_in_ms: number;
  index_time_in_ms: number;
  processing_time_in_ms: number;
  search_total: number;
  index_total: number;
  processing_total: number;
  pages_processed: number;
  trigger_count: number;
  exponential_avg_checkpoint_duration_ms: number;
  exponential_avg_documents_indexed: number;
  exponential_avg_documents_processed: number;
}

export interface DataTransformCheckpoint {
  checkpoint: number;
  timestamp_millis: number;
  docs_processed: number;
  docs_indexed: number;
  total_docs: number;
  duration_ms: number;
}

export interface DataTransformRecord {
  id: string;
  config: DataTransformConfig;
  create_time: number;
  version: number;
  state: "stopped" | "started" | "indexing" | "failed";
  checkpoint: number;
  next_run_at?: number;
  last_checkpoint: DataTransformCheckpoint;
  stats: DataTransformIndexerStats;
  reason?: string;
}

export interface RollupJobConfig {
  index_pattern: string;
  rollup_index: string;
  cron: string;
  page_size: number;
  groups: {
    date_histogram: {
      field: string;
      fixed_interval?: string;
      calendar_interval?: string;
      time_zone?: string;
      format?: string;
      delay?: string;
      [key: string]: unknown;
    };
    terms?: { fields: string[]; [key: string]: unknown };
  };
  metrics?: Array<{ field: string; metrics: string[]; [key: string]: unknown }>;
  timeout?: string;
  [key: string]: unknown;
}

export interface RollupJobStats {
  pages_processed: number;
  documents_processed: number;
  rollups_indexed: number;
  trigger_count: number;
}

export interface RollupJobRecord {
  id: string;
  config: RollupJobConfig;
  create_time: number;
  state: "stopped" | "started" | "indexing" | "failed" | "deleted";
  next_run_at?: number;
  last_run_at?: number;
  stats: RollupJobStats;
  reason?: string;
}

export interface WatcherActionStatus {
  ack: { state: "awaits_successful_execution" | "ackable" | "acked"; timestamp?: string };
  last_execution?: { successful: boolean; timestamp: string; reason?: string };
  last_successful_execution?: { successful: boolean; timestamp: string };
  last_throttle?: { reason: string; timestamp: string };
}

export interface WatcherRecord {
  id: string;
  watch: Record<string, unknown>;
  version: number;
  seq_no: number;
  primary_term: number;
  status: {
    actions: Record<string, WatcherActionStatus>;
    state: { active: boolean; timestamp: string };
    version: number;
    last_checked?: string;
    last_met_condition?: string;
    execution_state?: string;
  };
  next_run_at?: number;
  last_execution_at?: number;
}

export type WatcherServiceState = "started" | "stopped";

export interface WatcherSettings {
  index: Record<string, unknown>;
}

export type IlmOperationMode = "RUNNING" | "STOPPING" | "STOPPED";

export interface DataStreamMetadata {
  name: string;
  aliases: Record<string, unknown>;
  timestampField: string;
  generation: number;
  indices: string[];
  failureStore?: {
    generation: number;
    indices: string[];
  };
  createdAt: string;
  templateName: string;
  hidden: boolean;
  allowCustomRouting: boolean;
  settingsOverride?: Record<string, unknown>;
  mappingsOverride?: Record<string, unknown>;
  options?: Record<string, unknown>;
  lifecycle?: Record<string, unknown>;
  replicated?: boolean;
}

export interface DataStreamConfigurationUpdate {
  settings?: Record<string, unknown>;
  mappings?: Record<string, unknown>;
  options?: Record<string, unknown> | null;
  lifecycle?: Record<string, unknown> | null;
}

export interface StoredDocument {
  id: string;
  shardId?: number;
  source: DocumentSource;
  sourceNumberTokens?: Record<string, string[]>;
  rankVectorValues?: Record<string, StoredRankVectorValues | null>;
  inferenceFields?: Record<string, SemanticTextInferenceField>;
  docValues?: Record<string, string[]>;
  version: number;
  seqNo: number;
  primaryTerm: number;
  routing?: string;
  indexedAt: string;
}

export interface DeletedDocumentVersion {
  id: string;
  version: number;
  seqNo: number;
  primaryTerm: number;
  deletedAt: number;
}

export interface StoredRankVectorValues {
  elementType: "float" | "bfloat16" | "byte" | "bit";
  dimensions: number;
  vectors: number[][];
}

export interface SemanticTextInferenceChunk {
  valueIndex: number;
  startOffset: number;
  endOffset: number;
  embeddings: number[] | Record<string, number>;
}

export type SemanticTextVector = number[] | Record<string, number>;

export interface SemanticTextInferenceField {
  inferenceId: string;
  service: string;
  taskType: string;
  elementType?: string;
  similarity?: string;
  chunks: SemanticTextInferenceChunk[];
}

export interface IndexState {
  metadata: IndexMetadata;
  shards: IndexShardState[];
}

export interface IndexShardState {
  id: number;
  documents: Map<string, StoredDocument>;
  deletedDocumentVersions: Map<string, DeletedDocumentVersion>;
  invertedIndex: InvertedIndex;
  luceneSegments: LuceneSegmentState[];
  nextLuceneSegmentGeneration: number;
  activeLuceneSegmentGeneration: number | undefined;
  nextSeqNo: number;
  primaryTerm: number;
  retentionLeases: Map<string, CcrRetentionLeaseRecord>;
  retentionLeasesVersion: number;
}

export interface LuceneSegmentState {
  generation: number;
  documents: StoredDocument[];
  committed: boolean;
  search: boolean;
}

export interface CcrRetentionLeaseRecord {
  id: string;
  retainingSequenceNumber: number;
  timestamp: number;
  source: string;
}

export interface SearchIndexState {
  metadata: IndexMetadata;
  shardId: number;
  documents: ReadonlyMap<string, StoredDocument>;
  invertedIndex: InvertedIndex;
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>;
}

export interface IndexedFieldDocument {
  terms: Map<string, number>;
  exactValues: Set<string>;
  length: number;
}

export interface InvertedField {
  postings: Map<string, Set<string>>;
  exactPostings: Map<string, Set<string>>;
  documents: Map<string, IndexedFieldDocument>;
  totalLength: number;
  /** Changes whenever a value is added to or removed from `exactPostings`. */
  revision: number;
}

export interface InvertedIndex {
  fields: Map<string, InvertedField>;
  geoShapeFields: Map<string, GeoShapeFieldIndex>;
  vectorFields: Map<string, HnswVectorFieldIndex>;
  diskBbqFields: Map<string, DiskBbqVectorFieldIndex>;
  scalarQuantizedFlatFields: Map<string, ScalarQuantizedFlatVectorFieldIndex>;
  vectorSegments: VectorIndexSegment[];
  vectorDocumentSequenceNumbers: Map<string, number>;
  vectorSegmentOwners: Map<string, VectorIndexSegment>;
  /** Fields that indexed documents have but the mapping lacks. A mapping that adds one must index the documents again. */
  unmappedFields: Set<string>;
}

export interface VectorIndexSegment {
  documentSequenceNumbers: Map<string, number>;
  vectorFields: Map<string, HnswVectorFieldIndex>;
  diskBbqFields: Map<string, DiskBbqVectorFieldIndex>;
  scalarQuantizedFlatFields: Map<string, ScalarQuantizedFlatVectorFieldIndex>;
  liveDocumentCount: number;
  estimatedBytes?: number;
}

export interface HnswVectorNode {
  key: string;
  documentId: string;
  vector: number[] | QuantizedHnswVector;
  level: number;
  neighbors: Map<number, Set<string>>;
}

export interface QuantizedHnswVector {
  bits: number;
  dimensions: number;
  minimum: number;
  step: number;
  values: Uint8Array;
}

export interface HnswVectorFieldIndex {
  similarity: string;
  elementType: string;
  dimensions: number;
  indexType: string;
  quantizationBits: number;
  maxConnections: number;
  efConstruction: number;
  maxLevel: number;
  nextNodeKey: number;
  entryPoint?: string;
  nodes: Map<string, HnswVectorNode>;
  activeNodeByDocument: Map<string, string>;
}

export interface DiskBbqVectorCluster {
  id: number;
  centroid: number[];
  sums: number[];
  squaredSums: number[];
  documentIds: Set<string>;
  overspillDocumentIds: Set<string>;
  nextQuantizationCentroidId: number;
  quantizationCentroids: Map<number, DiskBbqVectorCentroid>;
}

export interface DiskBbqVectorCentroid {
  id: number;
  values: number[];
  dotProduct: number;
  sealed: boolean;
  documentIds: Set<string>;
  trainingVectors: Map<string, number[]>;
}

export interface DiskBbqQuantizedVector {
  bits: number;
  dimensions: number;
  clusterId: number;
  centroidId: number;
  values: Uint8Array;
  lowerInterval: number;
  upperInterval: number;
  additionalCorrection: number;
  quantizedComponentSum: number;
}

export interface DiskBbqVectorFieldIndex {
  similarity: string;
  elementType: string;
  dimensions: number;
  indexType: string;
  bits: number;
  clusterSize: number;
  defaultVisitPercentage: number;
  rescoreOversample: number;
  nextClusterId: number;
  quantizationGroupSize: number;
  centroidGraph: HnswVectorFieldIndex;
  clusters: Map<number, DiskBbqVectorCluster>;
  vectors: Map<string, DiskBbqQuantizedVector[]>;
  clusterByDocument: Map<string, number>;
  overspillClusterByDocument: Map<string, number>;
}

export interface ScalarQuantizedFlatVector {
  bits: number;
  dimensions: number;
  values: Uint8Array;
  lowerInterval: number;
  upperInterval: number;
  additionalCorrection: number;
  quantizedComponentSum: number;
}

export interface ScalarQuantizedFlatVectorFieldIndex {
  similarity: string;
  elementType: string;
  dimensions: number;
  indexType: "int8_flat" | "int4_flat";
  quantizationBits: 4 | 7;
  centroid: number[];
  centroidDotProduct: number;
  vectors: Map<string, ScalarQuantizedFlatVector>;
}

export interface SnapshotRepositoryDefinition {
  type: "fs";
  uuid: string;
  settings: Record<string, unknown>;
}

export type EnrichPolicyType = "match" | "range" | "geo_match";

export interface EnrichPolicyConfig {
  indices: string[];
  match_field: string;
  enrich_fields: string[];
  query?: unknown;
}

export interface EnrichMaterializedDocument {
  source_index: string;
  match_value: unknown;
  enrich_values: Record<string, unknown>;
}

export interface EnrichPolicyDefinition {
  name: string;
  type: EnrichPolicyType;
  config: EnrichPolicyConfig;
  execution?: {
    executed_at: string;
    source_indices: string[];
    field_types: Record<string, string>;
    documents: EnrichMaterializedDocument[];
  };
}

export type EsqlResourceKind = "data_source" | "dataset" | "view";

export interface EsqlResourceDefinition {
  name: string;
  [key: string]: unknown;
}

export interface SnapshotIndexData {
  metadata: IndexMetadata;
  documents: StoredDocument[];
}

export interface ConnectorRecord {
  id: string;
  [key: string]: unknown;
}

export interface InferenceEndpointRecord {
  inference_id: string;
  task_type: string;
  service: string;
  service_settings: Record<string, unknown>;
  encrypted_service_settings: string;
  encryption_key_id?: string;
  encrypted_task_settings?: string;
  task_settings?: Record<string, unknown>;
  chunking_settings?: Record<string, unknown>;
  created_at: number;
}

export type InferenceRegionPolicy =
  | { allowed_geos: string[] }
  | { allowed_regions: Array<{ csp: string; region: string }> };

export type InferenceRegionPolicyRecord = InferenceRegionPolicy & {
  created_at: number;
  created_by?: string;
  updated_at?: number;
  updated_by?: string;
};

export interface ConnectorSyncJobRecord {
  id: string;
  connector_id: string;
  [key: string]: unknown;
}

export interface MlAnomalyModelState {
  count: number;
  mean: number;
  m2: number;
  firstBucketTimestamp?: number;
  lastBucketTimestamp?: number;
  lastBucketValues?: unknown[];
  beforeLastBucket?: { count: number; mean: number; m2: number; firstBucketTimestamp?: number };
}

export interface MlAnomalyDataStats {
  input_record_count: number;
  processed_record_count: number;
  processed_field_count: number;
  input_bytes: number;
  input_field_count: number;
  invalid_date_count: number;
  missing_field_count: number;
  out_of_order_timestamp_count: number;
  empty_bucket_count: number;
  sparse_bucket_count: number;
  bucket_count: number;
  earliest_record_timestamp?: number;
  latest_record_timestamp?: number;
  last_data_time?: number;
  latest_empty_bucket_timestamp?: number;
  latest_sparse_bucket_timestamp?: number;
}

export interface MlAnomalyJobResults {
  records: Array<Record<string, unknown>>;
  buckets: Array<Record<string, unknown>>;
}

export interface MlAnomalyModelSnapshot {
  description?: string;
  job_id: string;
  latest_record_time_stamp?: number;
  latest_result_time_stamp?: number;
  min_version: string;
  model_size_stats: Record<string, unknown>;
  modelState: Record<string, MlAnomalyModelState>;
  dataStats?: MlAnomalyDataStats;
  results?: MlAnomalyJobResults;
  categories?: Array<Record<string, unknown>>;
  retain: boolean;
  snapshot_doc_count: number;
  snapshot_id: string;
  timestamp: number;
}

export interface MlAnomalyForecastRecord {
  forecast_id: string;
  job_id: string;
  create_timestamp: number;
  expires_at?: number;
  duration_ms: number;
  max_model_memory: string;
  results: Array<Record<string, unknown>>;
}

export interface MlAnomalyJobRecord {
  id: string;
  config: Record<string, unknown>;
  create_time: number;
  state: "closed" | "opened";
  opened_time?: number;
  dataStats?: MlAnomalyDataStats;
  modelState?: Record<string, MlAnomalyModelState>;
  results?: MlAnomalyJobResults;
  modelSnapshots?: MlAnomalyModelSnapshot[];
  forecasts?: MlAnomalyForecastRecord[];
  categories?: Array<Record<string, unknown>>;
}

export interface MlDataFrameAnalyticsJobRecord {
  id: string;
  config: Record<string, unknown>;
  create_time: number;
  state: "stopped" | "starting" | "started" | "failed";
  progress: Array<Record<string, unknown>>;
  stats: Record<string, unknown>;
  reason?: string;
}

export interface MlTrainedModelDeployment {
  deployment_id: string;
  state: "started" | "stopped";
  start_time: number;
  number_of_allocations: number;
  threads_per_allocation: number;
  queue_capacity: number;
  cache_size: string | number;
  priority: "normal" | "low";
  adaptive_allocations?: Record<string, unknown>;
}

export interface MlTrainedModelRecord {
  model_id: string;
  config: Record<string, unknown>;
  create_time: number;
  aliases: string[];
  definition_parts?: {
    total_parts: number;
    total_definition_length: number;
    parts: Record<string, string>;
  };
  vocabulary?: { vocabulary: string[]; merges?: string[]; scores?: number[] };
  deployment?: MlTrainedModelDeployment;
  stats: {
    inference_count: number;
    missing_all_fields_count: number;
    error_count: number;
    timeout_count: number;
    cache_hit_count: number;
    cache_miss_count: number;
  };
}

export interface MlDatafeedRecord {
  id: string;
  config: Record<string, unknown>;
  create_time: number;
  state: "stopped" | "started";
  buckets_count: number;
  search_count: number;
  start_time?: number;
  end_time?: number;
  latest_processed_timestamp?: number;
  next_run_at?: number;
  last_search_time?: number;
  last_search_end_time?: number;
  last_search_duration_ms?: number;
  total_search_time_ms?: number;
  last_search_interval_start?: number;
  last_search_interval_end?: number;
  last_error?: string;
}

export interface MlFilterRecord {
  filter_id: string;
  description?: string;
  items: string[];
}

export interface MlCalendarEvent {
  calendar_id: string;
  event_id: string;
  description: string;
  start_time: string | number;
  end_time: string | number;
  skip_result: boolean;
  skip_model_update: boolean;
  force_time_shift?: number;
}

export interface MlCalendarRecord {
  calendar_id: string;
  description?: string;
  job_ids: string[];
  events: MlCalendarEvent[];
}

export interface CcrAutoFollowPatternRecord {
  name: string;
  active: boolean;
  config: Record<string, unknown>;
  followed_leader_indices: string[];
  failed_leader_indices: Array<{ leader_index: string; follower_index?: string; error: string }>;
}

export interface CcrFollowerShardRecord {
  shardId: number;
  historyUuid?: string;
  initialized: boolean;
  leaderGlobalCheckpoint: number;
  leaderMaxSeqNo: number;
  totalReadOperations: number;
  totalWrittenOperations: number;
  lastReadAt?: number;
  lastError?: string;
}

export interface CcrFollowerRecord {
  followerIndex: string;
  dataStreamName?: string;
  remoteCluster: string;
  leaderIndex: string;
  leaderIndexUuid: string;
  status: "active" | "paused" | "failed";
  options: Record<string, unknown>;
  settingsOverrides: Record<string, unknown>;
  mappingVersion: number;
  settingsVersion: number;
  aliasesVersion: number;
  shards: CcrFollowerShardRecord[];
  createdAt: number;
  lastReadAt?: number;
  lastError?: string;
}

export interface SnapshotGlobalState {
  clusterSettings: ClusterSettings;
  indexTemplates: Record<string, IndexTemplateDefinition>;
  legacyIndexTemplates: Record<string, LegacyIndexTemplateDefinition>;
  componentTemplates: Record<string, ComponentTemplateDefinition>;
  ingestPipelines: Record<string, IngestPipelineDefinition>;
  ingestPipelineSerializedSizes?: Record<string, number>;
  logstashPipelines?: Record<string, LogstashPipelineDefinition>;
  licenseState?: LicenseState;
  storedScripts: Record<string, StoredScriptDefinition>;
  searchApplications: Record<string, SearchApplicationDefinition>;
  synonymSets: Record<string, SynonymRuleDefinition[]>;
  esqlDataSources?: Record<string, EsqlResourceDefinition>;
  esqlDatasets?: Record<string, EsqlResourceDefinition>;
  esqlViews?: Record<string, EsqlResourceDefinition>;
  enrichPolicies?: Record<string, EnrichPolicyDefinition>;
  ilmPolicies?: Record<string, IlmPolicyDefinition>;
  ilmOperationMode?: IlmOperationMode;
  mlUpgradeMode?: boolean;
  slmPolicies?: Record<string, SlmPolicyDefinition>;
  slmOperationMode?: SlmOperationMode;
  slmStats?: SlmGlobalStats;
  dataTransforms?: Record<string, DataTransformRecord>;
  transformUpgradeMode?: boolean;
  rollupJobs?: Record<string, RollupJobRecord>;
  watches?: Record<string, WatcherRecord>;
  watcherServiceState?: WatcherServiceState;
  watcherSettings?: WatcherSettings;
  connectors?: Record<string, ConnectorRecord>;
  connectorSyncJobs?: Record<string, ConnectorSyncJobRecord>;
  inferenceEndpoints?: Record<string, InferenceEndpointRecord>;
  inferenceRegionPolicy?: InferenceRegionPolicyRecord;
  mlTrainedModels?: Record<string, MlTrainedModelRecord>;
  mlAnomalyJobs?: Record<string, MlAnomalyJobRecord>;
  mlDataFrameAnalytics?: Record<string, MlDataFrameAnalyticsJobRecord>;
  mlDatafeeds?: Record<string, MlDatafeedRecord>;
  mlFilters?: Record<string, MlFilterRecord>;
  mlCalendars?: Record<string, MlCalendarRecord>;
  ccrAutoFollowPatterns?: Record<string, CcrAutoFollowPatternRecord>;
  ccrFollowers?: Record<string, CcrFollowerRecord>;
}

export interface SnapshotContents {
  schemaVersion: 1;
  indices: SnapshotIndexData[];
  dataStreams: DataStreamMetadata[];
  globalState?: SnapshotGlobalState;
  featureStates?: Partial<Record<SnapshotFeatureStateName, Record<string, unknown>>>;
}

export type SnapshotFeatureStateName = "async_search" | "query_rules" | "rollup" | "security" | "transform" | "watcher";

export interface ShardAllocationAssignment {
  index: string;
  shard: number;
  copy: number;
  primary: boolean;
  state: "STARTED" | "UNASSIGNED";
  nodeId?: string;
  allocationId?: string;
  unassignedReason?: "INDEX_CREATED" | "NODE_LEFT" | "REPLICA_ADDED" | "REROUTE_CANCELLED" | "ALLOCATION_FAILED" | "MANUAL_ALLOCATION";
  unassignedAt?: number;
  unassignedFromNodeId?: string;
  failedAttempts?: number;
  failedNodeIds?: string[];
  failureDetails?: string;
  lastAllocationStatus?: "no_attempt" | "deciders_no";
  lastAllocatedNodeId?: string;
}

export interface ShardPrimaryTermUpdate {
  index: string;
  shard: number;
  primaryTerm: number;
}

export interface SecurityIndexPrivilege {
  names: string[];
  privileges: string[];
  field_security?: Record<string, unknown>;
  query?: unknown;
}

export interface SecurityRoleDefinition {
  description?: string;
  cluster: string[];
  indices: SecurityIndexPrivilege[];
  applications?: Array<Record<string, unknown>>;
  global?: Record<string, unknown>;
  remote_cluster?: Array<Record<string, unknown>>;
  remote_indices?: Array<Record<string, unknown>>;
  data_source?: Array<Record<string, unknown>>;
  run_as?: string[];
  metadata?: Record<string, unknown>;
}

export interface SecurityCrossClusterSearchAccess {
  names: string[];
  allow_restricted_indices?: boolean;
  field_security?: Record<string, unknown>;
  query?: unknown;
}

export interface SecurityCrossClusterReplicationAccess {
  names: string[];
  allow_restricted_indices?: boolean;
}

export interface SecurityCrossClusterAccess {
  search?: SecurityCrossClusterSearchAccess[];
  replication?: SecurityCrossClusterReplicationAccess[];
}

export type SecurityRoleMappingFieldValue = string | number | boolean | null;

export type SecurityRoleMappingRule =
  | { field: Record<string, SecurityRoleMappingFieldValue | SecurityRoleMappingFieldValue[]> }
  | { all: SecurityRoleMappingRule[] }
  | { any: SecurityRoleMappingRule[] }
  | { except: SecurityRoleMappingRule };

export interface SecurityRoleTemplateDefinition {
  format: "string" | "json";
  template: {
    id?: string;
    source?: string | Record<string, unknown>;
    lang?: "mustache";
    params?: Record<string, unknown>;
    options?: Record<string, string>;
  };
}

export interface SecurityRoleMappingDefinition {
  enabled: boolean;
  metadata: Record<string, unknown>;
  roles?: string[];
  role_templates?: SecurityRoleTemplateDefinition[];
  rules: SecurityRoleMappingRule;
}

export interface SecurityApplicationPrivilegeDefinition {
  application: string;
  name: string;
  actions: string[];
  metadata?: Record<string, unknown>;
}

export interface SecurityUserRecord {
  username: string;
  passwordHash: string;
  roles: string[];
  enabled: boolean;
  full_name?: string | null;
  email?: string | null;
  metadata: Record<string, unknown>;
}

export interface SecurityUserProfileRecord {
  uid: string;
  user: {
    username: string;
    roles: string[];
    realm_name: string;
    full_name?: string | null;
    email?: string | null;
  };
  labels: Record<string, unknown>;
  data: Record<string, unknown>;
  enabled: boolean;
  last_synchronized: number;
  seq_no: number;
  primary_term: number;
}

export interface SecurityAccessTokenRecord {
  accessTokenHash: string;
  refreshTokenHash?: string;
  username: string;
  roles: string[];
  full_name?: string | null;
  email?: string | null;
  metadata: Record<string, unknown>;
  roleDefinitions: SecurityRoleDefinition[];
  limitedBy?: SecurityRoleDefinition[];
  apiKey?: Omit<SecurityApiKeyRecord, "secretHash">;
  authenticationRealm?: { name: string; type: string };
  lookupRealm?: { name: string; type: string };
  oidcSession?: {
    realmName: string;
    idToken: string;
    endSessionEndpoint?: string;
    postLogoutRedirectUri?: string;
  };
  samlSession?: {
    realmName: string;
    nameId?: string;
    nameIdFormat?: string;
    nameQualifier?: string;
    spNameQualifier?: string;
    sessionIndex?: string;
    inResponseTo?: string;
  };
  authenticationType: "realm" | "api_key" | "bearer" | "service_account" | "internal";
  createdAt: number;
  expiresAt: number;
  refreshExpiresAt?: number;
  invalidatedAt?: number;
}

export interface SecurityApiKeyRecord {
  id: string;
  name: string;
  secretHash: string;
  username: string;
  realm?: string;
  realmType?: string;
  type?: "cross_cluster";
  access?: SecurityCrossClusterAccess;
  certificateIdentity?: string;
  roleDescriptors?: Record<string, SecurityRoleDefinition>;
  limitedBy: SecurityRoleDefinition[];
  createdAt: number;
  expiresAt?: number;
  invalidatedAt?: number;
  metadata: Record<string, unknown>;
}

export interface SecurityServiceAccountRecord {
  namespace: string;
  service: string;
  roles: string[];
  enabled: boolean;
  description?: string;
  createdBy: string;
  createdAt: number;
  updatedBy: string;
  updatedAt: number;
}

export interface SecurityServiceAccountTokenRecord {
  namespace: string;
  service: string;
  name: string;
  secretHash: string;
  createdBy: string;
  createdAt: number;
}

export type SecurityIndexName = "security" | "security-profile" | "security-tokens";

export interface SecurityIndexSettings {
  index: {
    auto_expand_replicas?: string;
    number_of_replicas?: number;
  };
}

export type StoreEvent =
  | { type: "create-index"; metadata: IndexMetadata }
  | { type: "import-dangling-index"; metadata: IndexMetadata }
  | { type: "create-ccr-follower-index"; metadata: IndexMetadata; follower: CcrFollowerRecord; dataStream?: DataStreamMetadata }
  | { type: "update-index-metadata"; metadata: IndexMetadata; documentShardId?: number; inferredFields?: string[] }
  | { type: "update-aliases"; updatedIndices: IndexMetadata[]; updatedDataStreams?: DataStreamMetadata[]; deletedIndices: IndexMetadata[] }
  | { type: "modify-data-streams"; updatedIndices: IndexMetadata[]; updatedDataStreams: DataStreamMetadata[]; deletedIndices: IndexMetadata[] }
  | { type: "delete-index"; index: string }
  | { type: "put-index-template"; name: string; template: IndexTemplateDefinition }
  | { type: "delete-index-template"; name: string }
  | { type: "put-legacy-index-template"; name: string; template: LegacyIndexTemplateDefinition }
  | { type: "delete-legacy-index-template"; name: string }
  | { type: "put-component-template"; name: string; template: ComponentTemplateDefinition }
  | { type: "delete-component-template"; name: string }
  | { type: "put-data-stream"; dataStream: DataStreamMetadata; backingIndex?: IndexMetadata; failureStoreIndex?: IndexMetadata }
  | { type: "promote-data-stream"; dataStream: DataStreamMetadata }
  | { type: "migrate-index-alias-to-data-stream"; dataStream: DataStreamMetadata; backingIndices: IndexMetadata[] }
  | { type: "delete-data-stream"; name: string }
  | { type: "rollover-alias"; oldMetadata: IndexMetadata; newMetadata: IndexMetadata }
  | { type: "put-ingest-pipeline"; name: string; pipeline: IngestPipelineDefinition; serializedSize?: number }
  | { type: "delete-ingest-pipeline"; name: string }
  | { type: "put-geoip-database-configuration"; configuration: GeoIpDatabaseConfigurationRecord }
  | { type: "delete-geoip-database-configuration"; id: string }
  | { type: "put-logstash-pipeline"; name: string; pipeline: LogstashPipelineDefinition }
  | { type: "delete-logstash-pipeline"; name: string }
  | { type: "set-license-state"; state: LicenseState }
  | { type: "put-stored-script"; name: string; script: StoredScriptDefinition }
  | { type: "delete-stored-script"; name: string }
  | { type: "put-search-application"; application: SearchApplicationDefinition }
  | { type: "delete-search-application"; name: string }
  | { type: "put-esql-resource"; kind: EsqlResourceKind; name: string; definition: EsqlResourceDefinition }
  | { type: "delete-esql-resource"; kind: EsqlResourceKind; name: string }
  | { type: "put-enrich-policy"; policy: EnrichPolicyDefinition }
  | { type: "execute-enrich-policy"; name: string; execution: NonNullable<EnrichPolicyDefinition["execution"]> }
  | { type: "delete-enrich-policy"; name: string }
  | { type: "put-ilm-policy"; policy: IlmPolicyDefinition }
  | { type: "delete-ilm-policy"; name: string }
  | { type: "put-autoscaling-policy"; name: string; policy: AutoscalingPolicyDefinition }
  | { type: "delete-autoscaling-policy"; name: string }
  | { type: "set-ilm-operation-mode"; operationMode: IlmOperationMode }
  | { type: "put-slm-policy"; policy: SlmPolicyDefinition }
  | { type: "delete-slm-policy"; name: string }
  | { type: "set-slm-operation-mode"; operationMode: SlmOperationMode }
  | { type: "record-slm-execution"; policy: SlmPolicyDefinition; stats: SlmGlobalStats }
  | { type: "record-slm-retention"; policies: SlmPolicyDefinition[]; stats: SlmGlobalStats }
  | { type: "put-data-transform"; transform: DataTransformRecord }
  | { type: "delete-data-transform"; id: string }
  | { type: "set-transform-upgrade-mode"; enabled: boolean }
  | { type: "put-rollup-job"; job: RollupJobRecord }
  | { type: "delete-rollup-job"; id: string }
  | { type: "set-ml-upgrade-mode"; enabled: boolean }
  | { type: "put-ml-filter"; filter: MlFilterRecord }
  | { type: "delete-ml-filter"; filterId: string }
  | { type: "put-ml-calendar"; calendar: MlCalendarRecord }
  | { type: "delete-ml-calendar"; calendarId: string }
  | { type: "put-ml-anomaly-job"; job: MlAnomalyJobRecord; datafeeds?: MlDatafeedRecord[] }
  | { type: "put-ml-data-frame-analytics"; job: MlDataFrameAnalyticsJobRecord }
  | { type: "delete-ml-data-frame-analytics"; id: string }
  | {
    type: "process-ml-anomaly-data";
    jobId: string;
    dataStats: MlAnomalyDataStats;
    modelStateUpdates: Record<string, MlAnomalyModelState>;
    replacedRecords: Array<{ timestamp: number; detectorIndex: number; labels: Record<string, string> }>;
    records: Array<Record<string, unknown>>;
    buckets: Array<Record<string, unknown>>;
    categories: Array<Record<string, unknown>>;
  }
  | { type: "delete-ml-anomaly-job"; id: string; datafeedIds: string[] }
  | { type: "put-ml-datafeed"; datafeed: MlDatafeedRecord }
  | { type: "delete-ml-datafeed"; id: string }
  | { type: "put-watcher"; watch: WatcherRecord }
  | { type: "delete-watcher"; id: string }
  | { type: "put-connector"; connector: ConnectorRecord }
  | { type: "delete-connector"; id: string; hardDelete: boolean; deleteSyncJobs: boolean }
  | { type: "put-connector-sync-job"; job: ConnectorSyncJobRecord }
  | { type: "delete-connector-sync-job"; id: string }
  | { type: "put-inference-endpoint"; endpoint: InferenceEndpointRecord }
  | { type: "delete-inference-endpoint"; inferenceId: string }
  | { type: "reset-inference-encryption"; keyRotationId?: string; keyGenerationId?: string; esqlDataSources?: Record<string, EsqlResourceDefinition> }
  | { type: "set-inference-region-policy"; policy: InferenceRegionPolicyRecord }
  | { type: "delete-inference-region-policy" }
  | { type: "put-ml-trained-model"; model: MlTrainedModelRecord }
  | { type: "delete-ml-trained-model"; modelId: string }
  | { type: "put-ml-trained-model-alias"; modelId: string; alias: string }
  | { type: "delete-ml-trained-model-alias"; modelId: string; alias: string }
  | { type: "clear-ml-trained-model-cache"; modelId: string }
  | { type: "put-ccr-auto-follow-pattern"; pattern: CcrAutoFollowPatternRecord }
  | { type: "delete-ccr-auto-follow-pattern"; name: string }
  | { type: "set-ccr-auto-follow-pattern-active"; name: string; active: boolean }
  | { type: "put-ccr-follower"; follower: CcrFollowerRecord }
  | { type: "delete-ccr-follower"; index: string }
  | { type: "put-ccr-retention-lease"; index: string; shardId: number; lease: CcrRetentionLeaseRecord }
  | { type: "delete-ccr-retention-lease"; index: string; shardId: number; id: string }
  | { type: "set-watcher-service-state"; state: WatcherServiceState }
  | { type: "set-watcher-settings"; settings: WatcherSettings }
  | { type: "put-synonym-set"; id: string; rules: SynonymRuleDefinition[]; refresh?: boolean }
  | { type: "delete-synonym-set"; id: string }
  | { type: "put-query-ruleset"; id: string; rules: QueryRuleDefinition[] }
  | { type: "delete-query-ruleset"; id: string }
  | { type: "reload-search-analyzers"; indexNames: string[]; synonymSetIds: string[] }
  | { type: "update-cluster-settings"; settings: ClusterSettings }
  | { type: "update-shard-allocations"; assignments: ShardAllocationAssignment[]; primaryTerms?: ShardPrimaryTermUpdate[] }
  | { type: "put-security-user"; user: SecurityUserRecord; invalidateApiKeysAt?: number }
  | { type: "delete-security-user"; username: string; invalidateApiKeysAt: number }
  | { type: "put-security-user-profile"; profile: SecurityUserProfileRecord }
  | { type: "put-security-access-token"; token: SecurityAccessTokenRecord }
  | { type: "invalidate-security-access-tokens"; tokenHashes: string[]; invalidatedAt: number }
  | { type: "rotate-security-access-token"; invalidatedTokenHash: string; token: SecurityAccessTokenRecord }
  | { type: "put-security-role"; name: string; role: SecurityRoleDefinition }
  | { type: "delete-security-role"; name: string }
  | { type: "put-security-role-mapping"; name: string; mapping: SecurityRoleMappingDefinition }
  | { type: "delete-security-role-mapping"; name: string }
  | { type: "put-security-application-privileges"; privileges: SecurityApplicationPrivilegeDefinition[] }
  | { type: "delete-security-application-privileges"; privileges: Array<{ application: string; name: string }> }
  | { type: "put-security-api-key"; apiKey: SecurityApiKeyRecord }
  | { type: "invalidate-security-api-keys"; ids: string[]; invalidatedAt: number }
  | { type: "put-security-service-account"; account: SecurityServiceAccountRecord }
  | { type: "delete-security-service-account"; namespace: string; service: string }
  | { type: "put-security-service-account-token"; token: SecurityServiceAccountTokenRecord }
  | { type: "delete-security-service-account-token"; qualifiedName: string }
  | { type: "set-security-internal-token"; token: string }
  | { type: "set-security-index-settings"; settings: Partial<Record<SecurityIndexName, SecurityIndexSettings>> }
  | { type: "put-snapshot-repository"; name: string; repository: SnapshotRepositoryDefinition }
  | { type: "delete-snapshot-repository"; name: string }
  | { type: "restore-global-state"; state: SnapshotGlobalState }
  | { type: "restore-feature-state"; name: SnapshotFeatureStateName; state: Record<string, unknown> }
  | { type: "reset-feature-states" }
  | { type: "put-document"; index: string; document: StoredDocument }
  | { type: "delete-document"; index: string; id: string; seqNo: number; shardId?: number; primaryTerm?: number; deletedVersion?: DeletedDocumentVersion }
  | { type: "advance-shard-sequence"; index: string; shardId: number; seqNo: number; primaryTerm: number };

export interface SearchRequest {
  query?: unknown;
  post_filter?: unknown;
  retriever?: unknown;
  rescore?: unknown;
  suggest?: unknown;
  routing?: string;
  knn?: unknown;
  pit?: { id: string; keep_alive?: string };
  scroll?: string;
  search_after?: unknown[];
  from?: number;
  size?: number;
  min_score?: number;
  sort?: unknown;
  track_scores?: boolean;
  collapse?: unknown;
  aggs?: Record<string, unknown>;
  aggregations?: Record<string, unknown>;
  fields?: unknown;
  docvalue_fields?: unknown;
  runtime_mappings?: Record<string, unknown>;
  _source?: boolean | string | string[] | { includes?: string[]; excludes?: string[]; exclude_vectors?: boolean };
  highlight?: unknown;
  track_total_hits?: boolean | number;
  allow_partial_search_results?: boolean;
  timeout?: string;
  version?: boolean;
  seq_no_primary_term?: boolean;
}

export interface SearchHit {
  _index: string;
  _id: string;
  _score: number | null;
  _source?: DocumentSource;
  _routing?: string;
  _ignored?: string[];
  _nested?: NestedSearchHitIdentity;
  _version?: number;
  _seq_no?: number;
  _primary_term?: number;
  sort?: unknown[];
  fields?: Record<string, unknown[]>;
  highlight?: Record<string, string[]>;
  inner_hits?: Record<string, SearchInnerHits>;
}

export interface NestedSearchHitIdentity {
  field: string;
  offset: number;
  _nested?: NestedSearchHitIdentity;
}

export interface SearchInnerHits {
  hits: {
    total: { value: number; relation: "eq" | "gte" };
    max_score: number | null;
    hits: SearchHit[];
  };
}

export interface SearchResult {
  took: number;
  timed_out: boolean;
  pit_id?: string;
  _scroll_id?: string;
  _clusters?: {
    total: number;
    successful: number;
    running: number;
    partial: number;
    skipped: number;
  };
  _shards: {
    total: number;
    successful: number;
    skipped: number;
    failed: number;
    failures?: Array<{
      shard: number;
      index: string;
      node?: string;
      reason: { type: string; reason: string };
      status: number;
    }>;
  };
  hits: {
    total: { value: number; relation: "eq" | "gte" };
    max_score: number | null;
    hits: SearchHit[];
  };
  suggest?: Record<string, unknown>;
  aggregations?: Record<string, unknown>;
}
