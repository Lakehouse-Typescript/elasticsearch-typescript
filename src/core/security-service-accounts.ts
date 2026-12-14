import type { SecurityRoleDefinition } from "./types.js";

export interface BuiltInServiceAccount {
  service: string;
  roleDescriptor: SecurityRoleDefinition;
}

function indexPrivilege(names: string[], privileges: string[], allowRestrictedIndices = false) {
  return { names, privileges, allow_restricted_indices: allowRestrictedIndices };
}

export const BUILT_IN_SERVICE_ACCOUNTS: Record<string, BuiltInServiceAccount> = {
  "elastic/auto-ops": {
    service: "auto-ops",
    roleDescriptor: {
      cluster: ["monitor", "read_ilm", "read_slm", "cluster:admin/xpack/searchable_snapshots/cache/stats"],
      indices: [indexPrivilege(["*"], ["monitor", "view_index_metadata"], true)],
    },
  },
  "elastic/fleet-server": {
    service: "fleet-server",
    roleDescriptor: {
      cluster: ["monitor", "manage_own_api_key", "read_fleet_secrets", "write_fleet_secrets", "cluster:admin/xpack/connector/*"],
      indices: [
        indexPrivilege(["logs", "logs.*", "logs-*", "metrics-*", "traces-*", ".logs-endpoint.diagnostic.collection-*", ".logs-endpoint.action.responses-*", ".logs-endpoint.heartbeat-*"], ["write", "create_index", "auto_configure"]),
        indexPrivilege(["profiling-*"], ["read", "write"]),
        indexPrivilege([".profiling-sq-*"], ["read", "write", "maintenance"], true),
        indexPrivilege(["traces-apm.sampled-*"], ["read", "monitor", "maintenance"]),
        ...[".fleet-secrets*"].map((pattern) => indexPrivilege([pattern], ["read"], true)),
        ...[".fleet-actions*", ".fleet-agents*", ".fleet-artifacts*", ".fleet-enrollment-api-keys*", ".fleet-policies*", ".fleet-policies-leader*", ".fleet-servers*", ".fleet-fileds*"].map((pattern) => indexPrivilege([pattern], ["read", "write", "monitor", "create_index", "auto_configure", "maintenance"], true)),
        indexPrivilege(["synthetics-*"], ["read", "write", "create_index", "auto_configure"]),
        indexPrivilege([".elastic-connectors*"], ["read", "write", "monitor", "create_index", "auto_configure", "maintenance", "view_index_metadata"]),
        indexPrivilege(["content-*", ".search-acl-filter-*"], ["read", "write", "monitor", "create_index", "auto_configure", "maintenance", "view_index_metadata"]),
        indexPrivilege([".endpoint-fleetfiles-*"], ["read"]),
        indexPrivilege(["agentless-*"], ["read", "write", "monitor", "create_index", "auto_configure", "maintenance", "view_index_metadata"]),
      ],
      applications: [
        { application: "kibana-*", privileges: ["reserved_fleet-setup"], resources: ["*"] },
        { application: "apm", privileges: ["event:write"], resources: ["*"] },
      ],
    },
  },
  "elastic/fleet-server-remote": {
    service: "fleet-server-remote",
    roleDescriptor: {
      cluster: ["monitor", "manage_own_api_key"],
      indices: [indexPrivilege(["logs-*", "metrics-*", "traces-*", ".logs-endpoint.diagnostic.collection-*", ".logs-endpoint.action.responses-*"], ["write", "create_index", "auto_configure"])],
    },
  },
  "elastic/kibana": {
    service: "kibana",
    roleDescriptor: {
      cluster: [
        "monitor", "manage_index_templates", "manage_inference", "cluster:monitor/xpack/monitoring/bulk", "manage_saml", "manage_token", "manage_oidc", "manage_enrich", "manage_pipeline", "manage_ilm", "monitor_connector", "manage_transform", "cluster:admin/xpack/security/api_key/invalidate", "grant_api_key", "clone_api_key", "manage_own_api_key", "cluster:admin/xpack/security/privilege/get_builtin", "delegate_pki", "cluster:admin/xpack/security/profile/get", "cluster:admin/xpack/security/profile/activate", "cluster:admin/xpack/security/profile/suggest", "cluster:admin/xpack/security/user/has_privileges", "cluster:admin/xpack/security/service_account/get", "cluster:admin/xpack/security/service_account/query", "write_fleet_secrets", "manage_ml", "cluster:admin/analyze", "cluster:admin/script/put", "cluster:admin/script/get", "cluster:admin/project_routing/delete", "cluster:monitor/project_routing/get", "monitor_text_structure", "cancel_task", "cluster:admin/streams/logs/toggle",
      ],
      indices: [
        indexPrivilege([".kibana*", ".reindexed-v8-kibana*", ".reporting-*", ".chat-*", ".workflows-*"], ["all"], true),
        indexPrivilege([".contextengine-*"], ["read", "write", "manage"], true),
        indexPrivilege([".monitoring-*"], ["read", "read_cross_cluster"]),
        indexPrivilege([".management-beats"], ["create_index", "read", "write"]),
        indexPrivilege([".ml-anomalies*", ".ml-stats-*"], ["read"]),
        indexPrivilege([".ml-annotations*", ".ml-notifications*", ".reindexed-v8-ml-annotations*", ".reindexed-v8-ml-notifications*"], ["read", "write"]),
        indexPrivilege([".apm-agent-configuration", ".apm-custom-link", ".apm-source-map"], ["all"], true),
        indexPrivilege(["apm-*", "logs-apm.*", "metrics-apm.*", "traces-apm.*", "traces-apm-*"], ["read", "read_cross_cluster"]),
        indexPrivilege(["*"], ["view_index_metadata", "monitor"]),
        indexPrivilege([".fleet-actions*", ".fleet-agents*", ".fleet-artifacts*", ".fleet-enrollment-api-keys*", ".fleet-policies*", ".fleet-policies-leader*", ".fleet-servers*", ".fleet-fileds*"], ["all"], true),
        indexPrivilege([".fleet-secrets*"], ["write", "delete", "create_index"], true),
        indexPrivilege(["logs-*", "metrics-*", "traces-*", "synthetics-*", "profiling-*"], ["read", "write", "create_index", "auto_configure"]),
      ],
    },
  },
};

export function builtInServiceAccountPrincipal(namespace: string, service: string): string {
  return `${namespace}/${service}`;
}

export function isBuiltInServiceAccount(namespace: string, service: string): boolean {
  return Object.hasOwn(BUILT_IN_SERVICE_ACCOUNTS, builtInServiceAccountPrincipal(namespace, service));
}

export function qualifiedServiceTokenName(namespace: string, service: string, name: string): string {
  return `${namespace}/${service}/${name}`;
}

export function encodeServiceAccountToken(qualifiedName: string, secret: string): string {
  return Buffer.concat([Buffer.from([0, 1, 0, 1]), Buffer.from(`${qualifiedName}:${secret}`, "utf8")]).toString("base64");
}

export function parseServiceAccountToken(value: string): { qualifiedName: string; namespace: string; service: string; name: string; secret: string } | undefined {
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(value)) return undefined;
  const decoded = Buffer.from(value, "base64");
  if (decoded.length <= 4 || !decoded.subarray(0, 4).equals(Buffer.from([0, 1, 0, 1]))) return undefined;
  const payload = decoded.subarray(4).toString("utf8");
  const separator = payload.indexOf(":");
  if (separator < 1) return undefined;
  const qualifiedName = payload.slice(0, separator);
  const secret = payload.slice(separator + 1);
  const parts = qualifiedName.split("/");
  if (parts.length !== 3 || parts.some((part) => !part) || secret.length < 10) return undefined;
  return { qualifiedName, namespace: parts[0]!, service: parts[1]!, name: parts[2]!, secret };
}
