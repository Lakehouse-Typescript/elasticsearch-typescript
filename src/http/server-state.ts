import type { ClusterNodeInfo } from "../core/cluster.js";
import type { QueryDocumentSnapshot } from "../core/engine.js";
import type { EqlSearchOptions, EqlSearchResult } from "../core/eql.js";
import type { EsqlResult } from "../core/esql.js";
import type { SqlPlan, SqlProjection } from "../core/sql.js";
import type { SearchHit } from "../core/types.js";

export interface TaskError {
  type: string;
  reason: string;
}

export interface ShardRecoveryStatus {
  index: string;
  shard: number;
  copy: number;
  recoveryId: string;
  type: "LOCAL_SHARDS" | "PEER";
  stage: "INIT" | "INDEX" | "TRANSLOG" | "FINALIZE" | "DONE" | "FAILURE";
  primary: boolean;
  startTimeInMillis: number;
  stopTimeInMillis?: number;
  source: Pick<ClusterNodeInfo, "id" | "name" | "host" | "transportAddress">;
  target: Pick<ClusterNodeInfo, "id" | "name" | "host" | "transportAddress">;
  totalBytes: number;
  recoveredBytes: number;
  totalDocuments: number;
  recoveredDocuments: number;
  translogOperations: number;
  failureReason?: string;
}

export interface SqlColumn {
  name: string;
  type: string;
  projection: SqlProjection;
}
export interface SqlEvaluationContext {
  queryNow: number;
  timeZone: string;
}
export interface SqlShardCursor {
  index: string;
  shard: number;
  node: ClusterNodeInfo;
  primary: boolean;
  scrollId?: string;
  total: number;
  fetched: number;
  hits: SearchHit[];
  position: number;
  active: boolean;
}
export interface SqlDistributedCursor {
  shards: SqlShardCursor[];
  offsetRemaining: number;
  totalHits: number;
  totalShards: number;
  failedShards: number;
  allowPartial: boolean;
  pageTimeout: string;
  sort: unknown;
}
export interface SqlCursor {
  columns: SqlColumn[];
  plan: SqlPlan;
  ownerUsername?: string;
  fetchSize: number;
  rowsReturned: number;
  maxRows: number;
  fieldMultiValueLeniency: boolean;
  evaluationContext: SqlEvaluationContext;
  remainingRows?: unknown[][];
  distributed?: SqlDistributedCursor;
  expiresAt: number;
}
export interface SqlAsyncSearch {
  id: string;
  ownerUsername?: string;
  columns: SqlColumn[];
  rows: unknown[][];
  columnar: boolean;
  isRunning: boolean;
  isPartial: boolean;
  isStopped: boolean;
  startTime: number;
  expiresAt: number;
  keepAlive: number;
  completion: Promise<void>;
  complete: () => void;
  cursor?: string;
  error?: TaskError;
  errorStatusCode?: number;
  completionTime?: number;
}
export interface EqlAsyncSearch {
  id: string;
  documentId: string;
  ownerNodeId: string;
  taskNumericId: number;
  ownerUsername?: string;
  indices: string;
  options: EqlSearchOptions;
  abortController: AbortController;
  isRunning: boolean;
  isStopped: boolean;
  startTime: number;
  expiresAt: number;
  keepAlive: number;
  completion: Promise<void>;
  complete: () => void;
  retainResult: boolean;
  persistence: Promise<void>;
  deleted: boolean;
  result?: EqlSearchResult;
  completionStatus?: number;
  completionTime?: number;
  error?: TaskError;
}
export interface InboundEqlTransportTask {
  id: string;
  query: string;
  parentTaskId?: string;
  abortController: AbortController;
  isRunning: boolean;
  startTime: number;
  completion: Promise<void>;
  complete: () => void;
}
export interface EsqlAsyncQuery {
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
  expiresAt: number;
  completion: Promise<void>;
  complete: () => void;
  result?: EsqlResult;
  error?: TaskError;
  errorStatusCode?: number;
  completionTime?: number;
}
export interface TaskProgress {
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
  failures: Array<{ _index: string; _id: string; status: number; cause: TaskError }>;
  slice_id?: number;
  slices?: Array<Record<string, unknown>>;
  cancelled?: string;
}
export interface BulkTask {
  id: string;
  taskId: string;
  description: string;
  documents: QueryDocumentSnapshot[];
  startTime: number;
  running: boolean;
  cancelled: boolean;
  progress: TaskProgress;
  throttleWaiters: Set<() => void>;
  completion: Promise<void>;
  complete: () => void;
  expiresAt: number;
  retainResult: boolean;
  resultPersisted: boolean;
  result?: Record<string, unknown>;
  error?: TaskError;
  /** The HTTP status for `error` when it was a request error rather than a server fault. */
  errorStatus?: number;
}
export interface ReindexTask extends BulkTask {
  sourceIndex: string;
  destinationIndex: string;
  opType: "index" | "create";
  versionType?: "external" | "external_gte";
  /** `keep`, `discard`, or `=` followed by the routing value for every document. */
  routing: string;
  conflicts: "abort" | "proceed";
  script?: { source: string; params: Record<string, unknown> };
  pipeline?: string;
}
export interface ByQueryTask extends BulkTask {
  operation: "update" | "delete";
  indexPattern: string | undefined;
  partial: Record<string, unknown>;
  script?: { source: string; params: Record<string, unknown> };
  pipeline?: string;
  parentTaskId?: string;
  parent?: ByQueryTask;
  children?: ByQueryTask[];
  sliceId?: number;
  conflicts: string;
  maxDocs: number;
  scrollSize: number;
  processed: number;
}
export interface KnnEvalTask {
  id: string;
  taskId: string;
  startTime: number;
  description: string;
  response: unknown;
  expiresAt: number;
}
export interface MigrationReindexStatus {
  start_time_millis: number;
  complete: boolean;
  total_indices_in_data_stream: number;
  total_indices_requiring_upgrade: number;
  successes: number;
  in_progress: unknown[];
  pending: number;
  errors: unknown[];
}
export interface EnrichTask {
  id: string;
  name: string;
  phase: "SCHEDULED" | "RUNNING" | "COMPLETE" | "FAILED";
  startTime: number;
  completion: Promise<void>;
  complete: () => void;
  completionTime?: number;
  error?: TaskError;
}
export interface ByQueryTaskOptions {
  operation: "update" | "delete";
  indexPattern: string | undefined;
  documents: QueryDocumentSnapshot[];
  partial?: Record<string, unknown>;
  script?: { source: string; params: Record<string, unknown> };
  pipeline?: string;
  parentTaskId?: string;
  parent?: ByQueryTask;
  sliceId?: number;
  conflicts: string;
  maxDocs: number;
  scrollSize: number;
  requestsPerSecond: number;
  retainResult: boolean;
}
export interface TrackedTaskOptions {
  cancellable?: boolean;
  cancelled?: boolean;
  completion?: Promise<void>;
  cancel?: () => unknown;
  status?: () => unknown;
  response?: () => unknown;
  error?: () => unknown;
  persistentResult?: boolean;
  parentTaskId?: string;
}
