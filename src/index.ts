export { ElasticsearchEngine } from "./core/engine.js";
export { ClusterMembership } from "./core/cluster.js";
export type { ClusterMembershipOptions, ClusterNodeInfo, ClusterTransportTlsMaterial } from "./core/cluster.js";
export type {
  ClusterHealth,
  AliasAction,
  DeleteResult,
  DocumentResult,
  WriteOptions,
  WriteResult,
  RestoreSnapshotOptions,
} from "./core/engine.js";
export { ApiError } from "./core/errors.js";
export { readSecureSettingsKeystore, writeTypeScriptSecureSettingsKeystore } from "./core/secure-settings.js";
export type { SecureSettingsKeystore } from "./core/secure-settings.js";
export { createElasticsearchServer, listenElasticsearchServer } from "./http/server.js";
export type { ElasticsearchHttpServer, ElasticsearchServerOptions } from "./http/server.js";
export type {
  DocumentSource,
  DataStreamMetadata,
  AutoscalingPolicyDefinition,
  IngestPipelineDefinition,
  IndexDefinition,
  IndexMetadata,
  SearchHit,
  SearchRequest,
  SearchResult,
  SnapshotContents,
  SnapshotRepositoryDefinition,
  ClusterSettings,
} from "./core/types.js";
export { isApiError } from "./error-definitions.js";
export type { ResolveIndexOptions } from "./core/resolve-index.js";
export type { EventLogCheckpoint, EventLogEntry } from "./core/storage.js";
