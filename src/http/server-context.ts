import type { ShardCopyAllocation } from "../core/allocation.js";
import type { CcrFollowerService } from "../core/ccr-follower.js";
import type { ClusterMembership } from "../core/cluster.js";
import type { ElasticsearchEngine } from "../core/engine.js";
import type { loadOidcRealms } from "../core/oidc.js";
import type { loadPkiRealms } from "../core/pki.js";
import type { RemoteClusterConnections } from "../core/remote-cluster-connections.js";
import type { loadSamlRealms } from "../core/saml.js";
import type { SnapshotRepositoryService } from "../core/snapshots.js";
import type { SecurityApiKeyRecord, SecurityRoleDefinition } from "../core/types.js";
import type {
  ByQueryTask,
  EnrichTask,
  EqlAsyncSearch,
  EsqlAsyncQuery,
  InboundEqlTransportTask,
  KnnEvalTask,
  MigrationReindexStatus,
  ReindexTask,
  ShardRecoveryStatus,
  SqlAsyncSearch,
  SqlCursor,
} from "./server-state.js";
import type { TlsCertificateInfo, TlsMaterial } from "./tls.js";
export interface ShardSearchTarget {
  index: string;
  shard: number;
  copies: ShardCopyAllocation[];
}

export interface HttpPrincipal {
  username: string;
  roles: string[];
  metadata: Record<string, unknown>;
  roleDefinitions: SecurityRoleDefinition[];
  limitedBy?: SecurityRoleDefinition[];
  full_name?: string | null;
  email?: string | null;
  authenticationRealm?: { name: string; type: string };
  lookupRealm?: { name: string; type: string };
  apiKey?: Omit<SecurityApiKeyRecord, "secretHash">;
  serviceAccount?: { namespace: string; service: string; tokenName: string };
  token?: { type: string; managed_by: string };
  authenticationType: "realm" | "api_key" | "bearer" | "service_account" | "internal";
}

export interface HttpContext {
  engine: ElasticsearchEngine;
  cluster: ClusterMembership;
  configPath: string;
  interNodeTlsEnabled: boolean;
  secureSettings: Map<string, Buffer>;
  remoteClusters: RemoteClusterConnections;
  ccrFollowers: CcrFollowerService;
  securityEnabled: boolean;
  pkiRealms: Awaited<ReturnType<typeof loadPkiRealms>>;
  oidcRealms: Awaited<ReturnType<typeof loadOidcRealms>>;
  samlRealms: Awaited<ReturnType<typeof loadSamlRealms>>;
  enrollmentEnabled: boolean;
  httpTlsMaterial: TlsMaterial;
  transportTlsMaterial: TlsMaterial;
  tlsCertificates: TlsCertificateInfo[];
  maxRequestBytes: number;
  esqlExternalAllowedEndpointHosts: string[];
  esqlExternalSchemaMaxFields: number;
  httpConnections: { currentOpen: number; totalOpened: number };
  nodeUsage: { since: number; restActions: Map<string, number> };
  allocationNodeIds: Set<string>;
  snapshots: SnapshotRepositoryService;
  allocationSyncPromise?: Promise<void>;
  allocationSyncKey?: string;
  lastDiskRerouteAt?: number;
  localShardSyncPromise?: Promise<void>;
  localShardSyncKey?: string;
  shardRecoveries: Map<string, ShardRecoveryStatus>;
  sqlCursors: Map<string, SqlCursor>;
  sqlAsyncSearches: Map<string, SqlAsyncSearch>;
  eqlAsyncSearches: Map<string, EqlAsyncSearch>;
  inboundEqlTransportTasks: Map<string, InboundEqlTransportTask>;
  esqlAsyncQueries: Map<string, EsqlAsyncQuery>;
  knnEvalTasks: Map<string, KnnEvalTask>;
  reindexTasks: Map<string, ReindexTask>;
  byQueryTasks: Map<string, ByQueryTask>;
  migrationReindexStatuses: Map<string, MigrationReindexStatus>;
  enrichTasks: Map<string, EnrichTask>;
}
