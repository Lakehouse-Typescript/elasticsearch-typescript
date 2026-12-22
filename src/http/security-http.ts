import type { IncomingMessage, ServerResponse } from "node:http";
import { ElasticsearchEngine } from "../core/engine.js";
import {
  certificateAuthorities,
  certificateDerBase64,
  parseCertificates,
  privateKeyDerBase64,
  privateKeyMatchesCertificate,
} from "../core/enrollment.js";
import { ApiError, badRequest, notFound } from "../core/errors.js";
import {
  authenticateOidcResponse,
  buildOidcLogoutRedirect,
  OidcAuthenticationError,
  oidcUserFromClaims,
  prepareOidcAuthentication,
  selectOidcRealm,
} from "../core/oidc.js";
import { authenticatePkiCertificateChain } from "../core/pki.js";
import {
  authenticateSamlResponse,
  buildSamlLogoutRedirect,
  completeSamlLogout,
  invalidateSamlSession,
  prepareSamlAuthentication,
  SamlAuthenticationError,
  samlServiceProviderMetadata,
  selectSamlRealms,
} from "../core/saml.js";
import { searchSecurityRecords } from "../core/security-query.js";
import { BUILT_IN_SERVICE_ACCOUNTS } from "../core/security-service-accounts.js";
import {
  isValidSecurityApplicationName,
  isValidSecurityApplicationPrivilegeName,
  normalizeSecurityApplicationPrivilege,
  normalizeSecurityRole,
} from "../core/security.js";
import { parseSqlMetadataQuery, parseSqlQuery } from "../core/sql.js";
import type {
  SearchRequest,
  SecurityApiKeyRecord,
  SecurityApplicationPrivilegeDefinition,
  SecurityRoleDefinition,
  SecurityUserProfileRecord,
  SecurityUserRecord,
} from "../core/types.js";
import { decodePath, eqlDurationMilliseconds, INTERNAL_AUTH_HEADER, wildcardMatch } from "./http-utils.js";
import { asObject } from "./json-object.js";
import { readBody, readJson } from "./request-body.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson } from "./response.js";
import type { HttpContext, HttpPrincipal } from "./server-context.js";
import type { TlsMaterial } from "./tls.js";

type SecurityUserIdentity = Pick<SecurityUserRecord, "username" | "roles" | "metadata" | "full_name" | "email"> & { groups?: string[]; dn?: string };

type ProfileDataProjection = "all" | string[];

type ProfileHint = { uids: Set<string>; labels: Record<string, unknown[]> };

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
    "manage_data_stream_lifecycle", "manage_failure_store", "manage_follow_index", "manage_ilm", "manage_leader_index", "manage_view", "monitor", "none",
    "read", "read_cross_cluster", "read_failure_store", "read_view_metadata", "view_index_metadata", "write",
];

const BUILTIN_REMOTE_CLUSTER_PRIVILEGES = ["monitor_enrich", "monitor_stats"];

function clusterRoleGrants(role: SecurityRoleDefinition, privilege: string) {
    if (privilege === "none")
        return false;
    if (role.cluster.includes("all") || role.cluster.includes(privilege))
        return true;
    if (privilege === "monitor")
        return role.cluster.includes("manage");
    if (privilege === "monitor_stats")
        return role.cluster.includes("monitor") || role.cluster.includes("manage");
    if (privilege === "read_security")
        return role.cluster.includes("manage_security");
    if (privilege === "manage_api_key")
        return role.cluster.includes("manage_security") || role.cluster.includes("manage");
    if (privilege === "read_ilm")
        return role.cluster.includes("manage_ilm");
    if (privilege === "manage_own_api_key")
        return role.cluster.includes("manage_api_key");
    return false;
}

export function principalHasClusterPrivilege(principal: HttpPrincipal, privilege: string) {
    const granted = principal.roleDefinitions.some((role) => clusterRoleGrants(role, privilege));
    const limited = principal.limitedBy === undefined
        || principal.limitedBy.some((role) => clusterRoleGrants(role, privilege));
    return granted && limited;
}

export function roleGrantsIndex(role: SecurityRoleDefinition, index: string, privilege: string) {
    return role.indices.some((entry) => entry.names.some((pattern: string) => wildcardMatch(pattern, index))
        && entry.privileges.some((granted: string) => {
            if (privilege === "none")
                return false;
            if (granted === "all")
                return true;
            if (privilege === "read")
                return granted === "read" || granted === "manage";
            if (privilege === "view_index_metadata")
                return granted === "read" || granted === "manage" || granted === "view_index_metadata";
            if (privilege === "write")
                return granted === "write" || granted === "manage";
            if (privilege === "index")
                return granted === "index" || granted === "write" || granted === "manage";
            if (privilege === "create")
                return granted === "create" || granted === "create_doc" || granted === "index" || granted === "write" || granted === "manage";
            if (privilege === "delete")
                return granted === "delete" || granted === "write" || granted === "manage";
            if (privilege === "update")
                return granted === "index" || granted === "write" || granted === "manage";
            if (privilege === "create_index")
                return granted === "create_index" || granted === "manage";
            if (privilege === "delete_index")
                return granted === "delete_index" || granted === "manage";
            return granted === privilege || granted === "manage";
        }));
}

export function principalHasIndexPrivilege(principal: HttpPrincipal, index: string, privilege: string) {
    const granted = principal.roleDefinitions.some((role) => roleGrantsIndex(role, index, privilege));
    const limited = principal.limitedBy === undefined
        || principal.limitedBy.some((role) => roleGrantsIndex(role, index, privilege));
    return granted && limited;
}

function roleGrantsRemoteIndex(role: SecurityRoleDefinition, clusterAlias: string, index: string, privilege: string) {
    if (role.cluster.includes("all"))
        return true;
    return (role.remote_indices ?? []).some((rawEntry: unknown) => {
        const entry = asObject(rawEntry);
        const clusters = Array.isArray(entry?.clusters) ? entry.clusters.filter((value) => typeof value === "string") : [];
        const names = Array.isArray(entry?.names) ? entry.names.filter((value) => typeof value === "string") : [];
        const privileges = Array.isArray(entry?.privileges) ? entry.privileges.filter((value) => typeof value === "string") : [];
        const privilegeGranted = privileges.some((granted) => {
            if (granted === "all")
                return true;
            if (privilege === "read")
                return granted === "read" || granted === "read_cross_cluster" || granted === "manage";
            if (privilege === "view_index_metadata") {
                return granted === "view_index_metadata" || granted === "read" || granted === "manage";
            }
            return granted === privilege || granted === "manage";
        });
        return privilegeGranted
            && clusters.some((pattern) => wildcardMatch(pattern, clusterAlias))
            && names.some((pattern) => wildcardMatch(pattern, index));
    });
}

export function principalHasRemoteIndexPrivilege(principal: HttpPrincipal, clusterAlias: string, index: string, privilege: string) {
    const granted = principal.roleDefinitions.some((role) => roleGrantsRemoteIndex(role, clusterAlias, index, privilege));
    const limited = principal.limitedBy === undefined
        || principal.limitedBy.some((role) => roleGrantsRemoteIndex(role, clusterAlias, index, privilege));
    return granted && limited;
}

function apiKeyOwnerOptions(principal: HttpPrincipal) {
    if (principal.apiKey || principal.limitedBy !== undefined) {
        throw securityException("restricted credentials cannot create API keys", 403);
    }
    const realm = principal.lookupRealm ?? principal.authenticationRealm;
    const limitedBy = principal.roleDefinitions;
    if (principal.authenticationType === "service_account")
        return { ownerType: "service_account" as const, limitedBy };
    if (!realm || realm.type === "native" || realm.type === "reserved")
        return { ownerType: "native" as const, limitedBy };
    return { ownerType: "realm" as const, ownerRealm: realm, limitedBy };
}

function ownsApiKey(principal: HttpPrincipal | undefined, key: Omit<SecurityApiKeyRecord,"secretHash">) {
    if (!principal || principal.username !== key.username)
        return false;
    const realm = principal.lookupRealm ?? principal.authenticationRealm;
    const type = principal.authenticationType === "service_account" ? "_service_account" : realm?.type ?? "native";
    const name = principal.authenticationType === "service_account" ? "_service_account" : realm?.name ?? "native";
    return (key.realmType ?? "native") === type && (key.realm ?? "native") === name;
}

export function geoShapeReferenceIndices(value: unknown): string[] {
    if (Array.isArray(value))
        return value.flatMap(geoShapeReferenceIndices);
    const object = asObject(value);
    if (!object)
        return [];
    const reference = asObject(object.indexed_shape);
    const indices = reference
        ? [typeof reference.index === "string" ? reference.index : "shapes"]
        : [];
    return [...indices, ...Object.values(object).flatMap(geoShapeReferenceIndices)];
}

export function authorizeGeoShapeReferences(context: HttpContext, principal: HttpPrincipal | undefined, value: Record<string,unknown>|SearchRequest) {
    if (!context.securityEnabled || !principal || principal.authenticationType === "internal")
        return;
    for (const index of geoShapeReferenceIndices(value)) {
        if (!principalHasIndexPrivilege(principal, index, "read")) {
            throw securityException(`action requires index privilege [read] for geo_shape index [${index}]`, 403);
        }
    }
}

function roleGrantsApplication(role: SecurityRoleDefinition, application: string, privilege: string, resource: string, definitions: SecurityApplicationPrivilegeDefinition[] = []) {
    if (privilege === "none")
        return false;
    return (role.applications ?? []).some((definition) => {
        const name = typeof definition.application === "string" ? definition.application : undefined;
        const privileges = Array.isArray(definition.privileges) ? definition.privileges : [];
        const resources = Array.isArray(definition.resources) ? definition.resources : [];
        if (name === undefined || !wildcardMatch(name, application)
            || !resources.some((pattern: string) => typeof pattern === "string" && wildcardMatch(pattern, resource)))
            return false;
        const directlyGranted = privileges.some((granted: string) => typeof granted === "string"
            && (granted === "all" || wildcardMatch(granted, privilege)));
        if (directlyGranted)
            return true;
        return definitions.some((registered) => registered.application === application
            && privileges.some((granted: string) => typeof granted === "string"
                && (granted === "all" || wildcardMatch(granted, registered.name)))
            && registered.actions.some((action: string) => wildcardMatch(action, privilege)));
    });
}

function principalHasApplicationPrivilege(principal: HttpPrincipal, application: string, privilege: string, resource: string, definitions: SecurityApplicationPrivilegeDefinition[] = []) {
    const granted = principal.roleDefinitions.some((role) => roleGrantsApplication(role, application, privilege, resource, definitions));
    const limited = principal.limitedBy === undefined
        || principal.limitedBy.some((role) => roleGrantsApplication(role, application, privilege, resource, definitions));
    return granted && limited;
}

function securityApplicationPatternMatch(pattern: string, application: string) {
    if (pattern.length > 2 && pattern.startsWith("/") && pattern.endsWith("/")) {
        try {
            return new RegExp(`^(?:${pattern.slice(1, -1)})$`).test(application);
        }
        catch {
            return false;
        }
    }
    return wildcardMatch(pattern, application);
}

function roleGrantsApplicationManagement(role: SecurityRoleDefinition, application: string) {
    const applicationGlobal = asObject(role.global?.application);
    const manage = asObject(applicationGlobal?.manage);
    const applications = Array.isArray(manage?.applications) ? manage.applications : [];
    return applications.some((pattern) => typeof pattern === "string" && securityApplicationPatternMatch(pattern, application));
}

function principalHasApplicationManagement(principal: HttpPrincipal, application: string) {
    const granted = principal.roleDefinitions.some((role) => roleGrantsApplicationManagement(role, application));
    const limited = principal.limitedBy === undefined
        || principal.limitedBy.some((role) => roleGrantsApplicationManagement(role, application));
    return granted && limited;
}

function roleGrantsProfileNamespace(role: SecurityRoleDefinition, namespace: string) {
    const profile = asObject(role.global?.profile);
    const write = asObject(profile?.write);
    const applications = Array.isArray(write?.applications) ? write.applications : [];
    return applications.some((pattern) => typeof pattern === "string" && securityApplicationPatternMatch(pattern, namespace));
}

function principalHasProfileDataPrivilege(principal: HttpPrincipal, namespaces: string[]) {
    if (namespaces.length === 0)
        return false;
    const limitedBy = principal.limitedBy;
    return namespaces.every((namespace) => principal.roleDefinitions.some((role) => roleGrantsProfileNamespace(role, namespace)))
        && (limitedBy === undefined
            || namespaces.every((namespace) => limitedBy.some((role) => roleGrantsProfileNamespace(role, namespace))));
}

function distinctValues(values: unknown[]) {
    const seen = new Set();
    return values.filter((value) => {
        const encoded = JSON.stringify(value);
        if (seen.has(encoded))
            return false;
        seen.add(encoded);
        return true;
    });
}

function mergeSecurityPrivilegeObjects(objects: Record<string,unknown>[]) {
    const merged: Record<string, unknown> = {};
    for (const object of objects) {
        for (const [key, value] of Object.entries(object)) {
            const existing = merged[key];
            const existingObject = asObject(existing);
            const valueObject = asObject(value);
            if (existingObject && valueObject) {
                merged[key] = mergeSecurityPrivilegeObjects([existingObject, valueObject]);
            }
            else if (Array.isArray(existing) && Array.isArray(value)) {
                merged[key] = distinctValues([...existing, ...value]);
            }
            else if (existing === undefined) {
                merged[key] = structuredClone(value);
            }
        }
    }
    return merged;
}

function userPrivilegeResponse(principal: HttpPrincipal) {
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

function privilegeStringList(value: unknown, field: string, required = false, allowScalar = false) {
    if (value === undefined && !required)
        return [];
    if (allowScalar && typeof value === "string")
        return [value];
    if (Array.isArray(value) && value.every((entry) => typeof entry === "string"))
        return [...value];
    throw badRequest(`[${field}] must be a string or an array of strings`);
}

function validateSecurityPrivilegeRefresh(url: URL) {
    const refresh = url.searchParams.get("refresh");
    if (refresh !== null && !["true", "false", "wait_for"].includes(refresh)) {
        throw badRequest("[refresh] must be [true], [false], or [wait_for]");
    }
}

function hasPrivilegesResponse(principal: HttpPrincipal, rawBody: unknown, applicationPrivilegeDefinitions: SecurityApplicationPrivilegeDefinition[] = []) {
    const body = asObject(rawBody);
    if (!body)
        throw badRequest("privilege request must be an object");
    const unknown = Object.keys(body).find((field) => !["cluster", "index", "application"].includes(field));
    if (unknown)
        throw badRequest(`unknown privilege request field [${unknown}]`);
    const clusterPrivileges = privilegeStringList(body.cluster, "cluster");
    const indexChecks = body.index === undefined ? [] : body.index;
    if (!Array.isArray(indexChecks))
        throw badRequest("[index] must be an array");
    const applicationChecks = body.application === undefined ? [] : body.application;
    if (!Array.isArray(applicationChecks))
        throw badRequest("[application] must be an array");
    const requested = [];
    const cluster = Object.fromEntries(clusterPrivileges.map((privilege) => {
        const allowed = principalHasClusterPrivilege(principal, privilege);
        requested.push(allowed);
        return [privilege, allowed];
    }));
    const index: Record<string, Record<string, boolean>> = {};
    for (const rawCheck of indexChecks) {
        const check = asObject(rawCheck);
        if (!check)
            throw badRequest("each [index] privilege check must be an object");
        const names = privilegeStringList(check.names, "index.names", true, true);
        const privileges = privilegeStringList(check.privileges, "index.privileges", true);
        if (names.length === 0 || privileges.length === 0)
            throw badRequest("[index.names] and [index.privileges] must not be empty");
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
        if (!check || typeof check.application !== "string")
            throw badRequest("each [application] privilege check requires an application name");
        const privileges = privilegeStringList(check.privileges, "application.privileges", true);
        const resources = privilegeStringList(check.resources, "application.resources", true);
        if (privileges.length === 0 || resources.length === 0)
            throw badRequest("[application.privileges] and [application.resources] must not be empty");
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

export function securityException(reason: string, statusCode = 401) {
    return new ApiError(statusCode, "security_exception", reason);
}

export async function authenticateRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse): Promise<HttpPrincipal | undefined> {
    if (!context.securityEnabled)
        return undefined;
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
        }
        else if (scheme?.toLowerCase() === "apikey" && credentials && /^[A-Za-z0-9+/]+={0,2}$/.test(credentials)) {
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
        }
        else if (scheme?.toLowerCase() === "bearer" && credentials) {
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

export async function authorizeRequest(context: HttpContext, request: IncomingMessage, principal: HttpPrincipal | undefined) {
    if (!context.securityEnabled || !principal || principal.authenticationType === "internal")
        return;
    const method = (request.method ?? "GET").toUpperCase();
    const url = new URL(request.url ?? "/", "http://localhost");
    const parts = decodePath(url.pathname);
    const [first, second, third, fourth] = parts;
    const requireCluster = (privilege: string) => {
        if (!principalHasClusterPrivilege(principal, privilege)) {
            throw securityException(`action requires cluster privilege [${privilege}]`, 403);
        }
    };
    const requireIndex = (index: string, privilege: string) => {
        if (!principalHasIndexPrivilege(principal, index, privilege)) {
            throw securityException(`action requires index privilege [${privilege}] for index [${index}]`, 403);
        }
    };
    const queryOperation = parts.find((part: string) => [
        "_search", "_msearch", "_count", "_async_search", "_update_by_query", "_delete_by_query", "_knn_search",
        "_terms_enum", "_fleet_search", "_fleet_msearch", "_rank_eval", "_mvt",
    ].includes(part));
    if (queryOperation && (Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined)) {
        const body = await readBody(request, context.maxRequestBytes);
        if (queryOperation === "_msearch") {
            const lines = body.toString("utf8").split("\n").filter((line) => line.trim().length > 0);
            for (let index = 0; index < lines.length; index += 1) {
                try {
                    authorizeGeoShapeReferences(context, principal, JSON.parse(lines[index]!));
                }
                catch (error) {
                    if (error instanceof ApiError && error.statusCode === 403)
                        throw error;
                }
            }
        }
        else {
            try {
                authorizeGeoShapeReferences(context, principal, JSON.parse(body.toString("utf8")));
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode === 403)
                    throw error;
            }
        }
    }
    const urlSource = url.searchParams.get("source");
    if (queryOperation && urlSource) {
        try {
            authorizeGeoShapeReferences(context, principal, JSON.parse(urlSource));
        }
        catch (error) {
            if (error instanceof ApiError && error.statusCode === 403)
                throw error;
        }
    }
    const matchingIndices = (selector: string|undefined) => {
        try {
            return context.engine.listIndices(selector).map((index) => index.name);
        }
        catch (error) {
            if (error instanceof ApiError && error.statusCode === 404)
                return [];
            throw error;
        }
    };
    const requireIndexSelector = (selector: string, privilege: string) => {
        const selectors = selector.split(",").map((entry: string) => entry.trim()).filter(Boolean);
        for (const expression of selectors) {
            const indices = matchingIndices(expression);
            if (indices.length === 0) {
                requireIndex(expression, privilege);
                continue;
            }
            const streams = context.engine.getDataStreams(expression, { allowNoMatch: true });
            const allStreams = context.engine.getDataStreams("*", { allowNoMatch: true });
            for (const index of indices) {
                const metadata = context.engine.getIndex(index);
                const failureStreams = allStreams.filter((stream) => stream.failureStore?.indices.includes(index));
                const relatedStreams = streams.filter((stream) => stream.indices.includes(index)).map((stream) => stream.name);
                const matches = (name: string) => wildcardMatch(expression, name);
                const matchingFailureStreams = failureStreams.filter((stream) => matches(index)
                    || matches(`${stream.name}::failures`)
                    || Object.keys(stream.aliases ?? {}).some((alias) => matches(`${alias}::failures`)));
                const failureCandidates = matchingFailureStreams.flatMap((stream) => [
                    stream.name,
                    `${stream.name}::failures`,
                    ...Object.keys(stream.aliases ?? {}).flatMap((alias) => [alias, `${alias}::failures`]),
                ]);
                const requiredPrivilege = failureStreams.length > 0 ? "read_failure_store" : privilege;
                const candidates = [
                    ...(matches(index) ? [index] : []),
                    ...Object.keys(metadata.aliases).filter(matches),
                    ...relatedStreams,
                    ...streams.filter((stream) => stream.indices.includes(index))
                        .flatMap((stream) => Object.keys(stream.aliases ?? {})).filter(matches),
                    ...failureCandidates,
                ];
                if (!candidates.some((candidate) => principalHasIndexPrivilege(principal, candidate, requiredPrivilege))) {
                    requireIndex(index, requiredPrivilege);
                }
            }
        }
    };
    const requireAllIndexPrivileges = (privilege: string) => {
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
            if (body.cursor !== undefined)
                return;
            const query = body.query ?? url.searchParams.get("query");
            if (typeof query === "string" && query.length > 0) {
                const parameters = body.params ?? [];
                if (!Array.isArray(parameters))
                    throw badRequest("SQL [params] must be an array");
                if (!parseSqlMetadataQuery(query)) {
                    const plan = parseSqlQuery(query, parameters);
                    requireIndexSelector(plan.index, "read");
                    if (body.filter !== undefined) {
                        const filter = asObject(body.filter);
                        if (!filter)
                            throw badRequest("SQL [filter] must be a query object");
                        authorizeGeoShapeReferences(context, principal, filter);
                    }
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
    if (first === "_autoscaling") {
        requireCluster("manage_autoscaling");
        return;
    }
    const authorizeBulkBody = async (defaultIndex: string|undefined) => {
        const lines = (await readBody(request, context.maxRequestBytes)).toString("utf8").split("\n").filter((line) => line.length > 0);
        for (let position = 0; position < lines.length;) {
            let action;
            let metadata;
            try {
                const actionLine = asObject(JSON.parse(lines[position++]!));
                const [actionName, rawMetadata] = Object.entries(actionLine ?? {})[0] ?? [];
                action = actionName;
                metadata = asObject(rawMetadata) ?? {};
            }
            catch {
                continue;
            }
            const target = metadata?._index === undefined ? defaultIndex : String(metadata._index);
            if (target) {
                const privilege = action === "create" ? "create"
                    : action === "delete" ? "delete"
                        : action === "update" ? "update" : "index";
                requireIndexSelector(target, privilege);
            }
            if (action !== "delete" && position < lines.length)
                position += 1;
        }
    };
    const authorizeMgetBody = async (defaultIndex: string|undefined) => {
        let body;
        try {
            body = asObject(await readJson(request, context.maxRequestBytes));
        }
        catch {
            return;
        }
        const documents = Array.isArray(body?.docs) ? body.docs : undefined;
        if (documents) {
            for (const rawDocument of documents) {
                const document = asObject(rawDocument);
                const target = document?._index === undefined ? defaultIndex : String(document._index);
                if (target)
                    requireIndexSelector(target, "read");
                else
                    requireAllIndexPrivileges("read");
            }
            return;
        }
        if (defaultIndex)
            requireIndexSelector(defaultIndex, "read");
        else
            requireAllIndexPrivileges("read");
    };
    const authorizeMsearchBody = async (defaultIndex: string|undefined) => {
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
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode === 403)
                    throw error;
            }
        }
        if (!hadTarget && defaultIndex !== undefined)
            requireIndexSelector(defaultIndex, "read");
    };
    const authorizeFleetMultiSearch = async (defaultIndex: string|undefined) => {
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
                    for (const index of indices)
                        requireIndex(index, "read");
                    if (indices.length === 0)
                        requireIndex(selector, "read");
                }
            }
            catch (error) {
                if (error instanceof ApiError && error.statusCode === 403)
                    throw error;
            }
        }
    };
    if (first === "_prometheus" || first === "_otlp") {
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
        if (second === "stats" && method === "GET")
            requireCluster("monitor");
        else
            requireCluster("manage_ccr");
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
    if (first === "_data_stream" && second === "_modify" && method === "POST") {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const actions = Array.isArray(body.actions) ? body.actions : [];
        for (const rawAction of actions) {
            const action = asObject(rawAction);
            const definition = action ? asObject(Object.values(action)[0]) : undefined;
            if (definition?.failure_store === true && typeof definition.data_stream === "string") {
                requireIndexSelector(definition.data_stream, "manage_failure_store");
            }
            else if (typeof definition?.data_stream === "string")
                requireIndexSelector(definition.data_stream, "manage");
        }
        return;
    }
    if (first === "_data_stream" && second && third === "_options" && (method === "PUT" || method === "DELETE")) {
        const body = method === "PUT" ? asObject(await readJson(request, context.maxRequestBytes)) ?? {} : {};
        if (body.failure_store !== undefined || method === "DELETE") {
            requireIndexSelector(second, "manage_failure_store");
            return;
        }
    }
    if (first?.endsWith("::failures") && second === "_rollover" && method === "POST") {
        requireIndexSelector(first.slice(0, -"::failures".length), "manage_failure_store");
        return;
    }
    if (first && second === "_ccr") {
        if (third === "info" || third === "stats") {
            requireCluster("monitor");
        }
        else if (third === "forget_follower") {
            requireIndex(first!, "manage_leader_index");
        }
        else {
            requireCluster("manage_ccr");
            requireIndex(first!, "manage_follow_index");
        }
        return;
    }
    if (first === "_inference") {
        requireCluster(method === "GET" || method === "POST" ? "monitor_inference" : "manage_inference");
        return;
    }
    if (first === "_encryption") {
        if (second === "_reset" && parts.length === 2 && method === "POST")
            requireCluster("manage_security");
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
        if (second === "_authenticate")
            return;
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
            if (method === "GET")
                requireCluster("read_security");
            else if (method === "PUT")
                requireCluster("manage_security");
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
                    || principalHasClusterPrivilege(principal, "manage_security"))
                    return;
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
                    || principalHasProfileDataPrivilege(principal, namespaces))
                    return;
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
                    || principalHasClusterPrivilege(principal, "manage_own_api_key"))
                    return;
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
                if (principalHasClusterPrivilege(principal, "read_security"))
                    return;
                const applications = third?.split(",").filter(Boolean) ?? [];
                if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application)))
                    return;
                requireCluster("read_security");
                return;
            }
            if (method === "POST" || method === "PUT") {
                if (principalHasClusterPrivilege(principal, "manage_security"))
                    return;
                const body = asObject(await readJson(request, context.maxRequestBytes));
                const applications = body ? Object.keys(body) : [];
                if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application)))
                    return;
                requireCluster("manage_security");
                return;
            }
            if (method === "DELETE") {
                if (principalHasClusterPrivilege(principal, "manage_security"))
                    return;
                const applications = third?.split(",").filter(Boolean) ?? [];
                if (applications.length > 0 && applications.every((application) => principalHasApplicationManagement(principal, application)))
                    return;
                requireCluster("manage_security");
                return;
            }
        }
        if (second === "user" && third === "_privileges" && parts.length === 3 && method === "GET")
            return;
        if (second === "user" && (method === "GET" || method === "POST")
            && ((third === "_has_privileges" && parts.length === 3) || (third && parts[3] === "_has_privileges" && parts.length === 4))) {
            const requestedUser = third === "_has_privileges" ? principal.username : third;
            if (requestedUser !== principal.username)
                throw securityException("users can only check their own privileges", 403);
            return;
        }
        if (second === "user" && third && parts[3] === "_password" && third === principal.username
            && principal.authenticationType === "realm")
            return;
        if (second === "user" && third === "_password" && parts.length === 3 && (method === "POST" || method === "PUT")) {
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if ((typeof body?.username !== "string" || body.username === principal.username)
                && principal.authenticationType === "realm")
                return;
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
                if (!principalHasClusterPrivilege(principal, "manage_own_api_key") && !canManageAnyApiKey)
                    requireCluster("manage_own_api_key");
                return;
            }
            if (method === "GET" || method === "DELETE") {
                if (method === "GET" && principalHasClusterPrivilege(principal, "read_security"))
                    return;
                if (ownerOnly && principalHasClusterPrivilege(principal, "manage_own_api_key"))
                    return;
                if (!canManageAnyApiKey)
                    requireCluster(method === "GET" ? "read_security" : "manage_api_key");
                return;
            }
        }
        if (method === "GET" || method === "HEAD")
            requireCluster("read_security");
        else
            requireCluster("manage_security");
        return;
    }
    if (first === "_application" && second === "analytics") {
        if (parts.length === 5 && parts[3] === "event" && method === "POST") {
            requireCluster("post_behavioral_analytics_event");
        }
        else {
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
        if (method === "GET")
            requireCluster("monitor");
        else
            requireCluster("manage");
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
                : Array.isArray(rawIndices) ? rawIndices.filter((value) => typeof value === "string")
                    : [];
            for (const selector of indices) {
                const matched = matchingIndices(selector);
                for (const index of matched.length > 0 ? matched : [selector])
                    requireIndex(index, "read");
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
        if (readOnly)
            requireCluster("monitor_rollup");
        else if (!principalHasClusterPrivilege(principal, "manage_rollup")
            && !principalHasClusterPrivilege(principal, "manage"))
            requireCluster("manage_rollup");
        return;
    }
    if (first && second === "_rollup_search") {
        const indices = matchingIndices(first);
        for (const index of indices)
            requireIndex(index, "read");
        if (indices.length === 0)
            requireIndex(first!, "read");
        return;
    }
    if (first && second === "_rollup" && third === "data" && parts.length === 3 && method === "GET") {
        const indices = matchingIndices(first);
        for (const index of indices)
            requireIndex(index, "read");
        if (indices.length === 0)
            requireIndex(first!, "read");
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
            if (typeof source?.index === "string")
                requireIndex(source.index, "manage");
            else
                throw badRequest("migration reindex requires source.index");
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
        requireIndex(first!, "read");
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
                ? source.index.filter((value) => typeof value === "string")
                : typeof source.index === "string" ? [source.index] : [];
            const destination = asObject(body.dest);
            if (sourceIndices.length > 0) {
                for (const index of sourceIndices)
                    requireIndex(index, "read");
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
        requireIndex(first!, "monitor");
        return;
    }
    if (first && !first.startsWith("_") && second === "_fleet" && third === "_fleet_search"
        && parts.length === 3 && (method === "GET" || method === "POST")) {
        const indices = matchingIndices(first);
        for (const index of indices)
            requireIndex(index, "read");
        if (indices.length === 0)
            requireIndex(first!, "read");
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
        requireIndex(first!, "read");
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
        let watch;
        if (definition)
            watch = asObject(definition.watch) ?? definition;
        else if (executionDefinition) {
            watch = asObject(executionDefinition.watch)
                ?? context.engine.getWatcher(third!).watch;
        }
        if (watch) {
            const input = asObject(watch.input);
            const searchInput = asObject(input?.search);
            const searchRequest = asObject(searchInput?.request);
            const searchIndices = searchRequest?.indices;
            if (typeof searchIndices === "string")
                requireIndex(searchIndices, "read");
            else if (Array.isArray(searchIndices)) {
                for (const index of searchIndices)
                    if (typeof index === "string")
                        requireIndex(index, "read");
            }
            else if (searchInput)
                requireIndex("*", "read");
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
        const requireTransformSource = (config: Record<string,unknown>) => {
            const source = asObject(config.source);
            if (!source || !(typeof source.index === "string" || Array.isArray(source.index) && source.index.every((index) => typeof index === "string")))
                throw badRequest("transform source requires an index or an array of indices");
            const sources: string[] = Array.isArray(source.index) ? source.index : [source.index];
            for (const source of sources) {
                requireIndex(source, "read");
                requireIndex(source, "view_index_metadata");
            }
        };
        const requireTransformAccess = (config: Record<string,unknown>) => {
            requireTransformSource(config);
            const destination = asObject(config.dest)?.index;
            if (typeof destination !== "string" || !destination) throw badRequest("transform destination requires an index");
            const destinationExists = matchingIndices(destination).length > 0;
            requireIndex(destination, destinationExists ? "write" : "create_index");
        };
        if (isPreview) {
            const transformId = third === "_preview" ? second : url.searchParams.get("transform_id");
            const config = transformId
                ? context.engine.getDataTransform(transformId).config
                : asObject(await readJson(request, context.maxRequestBytes));
            if (config && asObject(config.source)?.index !== undefined) {
                requireTransformSource(config);
            }
            return;
        }
        if (second && !second.startsWith("_") && method === "PUT" && parts.length === 2) {
            const config = asObject(await readJson(request, context.maxRequestBytes));
            if (config && asObject(config.source)?.index !== undefined && asObject(config.dest)?.index !== undefined) {
                requireTransformAccess(config);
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
                if (matches.length > 0)
                    for (const transform of matches)
                        requireTransformAccess(transform.config);
                else
                    requireTransformAccess(context.engine.getDataTransform(transformId).config);
            }
            catch (error) {
                if (!(error instanceof ApiError) || error.statusCode !== 404)
                    throw error;
            }
        }
        if (transformId && method === "DELETE" && url.searchParams.get("delete_dest_index") === "true") {
            for (const transform of context.engine.getDataTransforms(transformId))
                requireIndex(transform.config.dest.index, "delete_index");
        }
        if (transformId && parts.length >= 3 && third === "_stats") {
            try {
                const matches = context.engine.getDataTransforms(transformId);
                if (matches.length > 0)
                    for (const transform of matches)
                        requireTransformSource(transform.config);
                else
                    requireTransformSource(context.engine.getDataTransform(transformId).config);
            }
            catch (error) {
                if (!(error instanceof ApiError) || error.statusCode !== 404)
                    throw error;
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
        if (second === "migrate_to_data_tiers")
            requireCluster("manage");
        else
            requireCluster(method === "GET" ? "read_ilm" : "manage_ilm");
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
        if (second === "stats" && parts.length === 2)
            requireIndex("*", "manage");
        return;
    }
    if (second === "_searchable_snapshots" && first) {
        requireCluster("manage");
        requireIndex(first!, "manage");
        return;
    }
    if (first === "_snapshot" && fourth === "_mount" && method === "POST") {
        requireCluster("manage");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (typeof body?.index !== "string")
            throw badRequest("searchable snapshot mount requires an [index]");
        requireIndex(body.index, "manage");
        return;
    }
    if (second === "_ilm") {
        if (third === "explain" && method === "GET") {
            requireIndex(first!, "view_index_metadata");
            requireIndex(first!, "manage_ilm");
        }
        else {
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
    if (first && second === "_field_caps" && first.includes(":")) {
        for (const selector of first.split(",").map((value: string) => value.trim()).filter(Boolean)) {
            const exclusion = selector.startsWith("-");
            const expression = exclusion ? selector.slice(1) : selector;
            const separator = expression.indexOf(":");
            if (separator < 0) {
                if (!exclusion)
                    requireIndexSelector(expression, "read");
                continue;
            }
            if (exclusion || expression.slice(separator + 1).startsWith("-"))
                continue;
            const clusterPattern = expression.slice(0, separator);
            const indexPattern = expression.slice(separator + 1) || "*";
            const aliases = context.remoteClusters.remoteClusterAliases().filter((alias) => wildcardMatch(clusterPattern, alias));
            for (const alias of aliases) {
                const hasRead = principalHasRemoteIndexPrivilege(principal, alias, indexPattern, "read");
                const hasMetadata = principalHasRemoteIndexPrivilege(principal, alias, indexPattern, "view_index_metadata");
                if (!hasRead || !hasMetadata) {
                    throw securityException(`action requires remote index privileges [read] and [view_index_metadata] for [${alias}:${indexPattern}]`, 403);
                }
            }
        }
        return;
    }
    if (second === "_eql" && first && first.includes(":")) {
        const configuredRemoteAliases = context.remoteClusters.remoteClusterAliases();
        for (const selector of first.split(",").map((value: string) => value.trim()).filter(Boolean)) {
            const excluded = selector.startsWith("-");
            const expression = excluded ? selector.slice(1) : selector;
            const separator = expression.indexOf(":");
            if (separator < 0) {
                if (!excluded)
                    requireIndexSelector(expression, "read");
                continue;
            }
            if (excluded || expression.slice(separator + 1).startsWith("-"))
                continue;
            const clusterPattern = expression.slice(0, separator);
            const indexPattern = expression.slice(separator + 1) || "*";
            const aliases = configuredRemoteAliases.filter((alias) => wildcardMatch(clusterPattern, alias));
            for (const alias of aliases) {
                if (!principalHasRemoteIndexPrivilege(principal, alias, indexPattern, "read")) {
                    throw securityException(`action requires remote index privilege [read] for [${alias}:${indexPattern}]`, 403);
                }
            }
        }
        return;
    }
    if ((second === "_search" || second === "_count") && first && first.includes(":")) {
        const configuredRemoteAliases = context.remoteClusters.remoteClusterAliases();
        for (const selector of first.split(",").map((value: string) => value.trim()).filter(Boolean)) {
            if (selector.startsWith("-"))
                continue;
            const separator = selector.indexOf(":");
            if (separator < 0)
                continue;
            const clusterPattern = selector.slice(0, separator);
            const indexPattern = selector.slice(separator + 1) || "*";
            const aliases = configuredRemoteAliases.filter((alias) => wildcardMatch(clusterPattern, alias));
            for (const alias of aliases) {
                if (!principalHasRemoteIndexPrivilege(principal, alias, indexPattern, "read")) {
                    throw securityException(`action requires remote index privilege [read] for [${alias}:${indexPattern}]`, 403);
                }
            }
        }
        return;
    }
    if (first === "_query" || first === "_rank_eval" || first === "_async_search" || first === "_eql")
        return;
    if (first === "_search" && second === "scroll" || first === "_pit" && method === "DELETE")
        return;
    if (first === "_search" && parts.length === 1 && (method === "GET" || method === "POST")) {
        const hasBody = Number(request.headers["content-length"] ?? 0) > 0 || request.headers["transfer-encoding"] !== undefined;
        const body = hasBody ? asObject(await readJson(request, context.maxRequestBytes))
            : urlSource ? asObject(JSON.parse(urlSource)) : undefined;
        if (asObject(body?.pit)?.id !== undefined)
            return;
    }
    if (!first || first.startsWith("_")) {
        const readOnly = method === "GET" || method === "HEAD";
        if (["_search", "_count", "_field_caps", "_terms_enum"].includes(first ?? "")) {
            if (readOnly || method === "POST")
                requireAllIndexPrivileges("read");
            else
                requireCluster("manage");
            return;
        }
        requireCluster(readOnly ? "monitor" : "manage");
        return;
    }
    const operation = parts.find((part: string) => part.startsWith("_"));
    const readOperations = new Set(["_search", "_msearch", "_count", "_mget", "_field_caps", "_terms_enum", "_termvectors", "_explain", "_validate", "_pit", "_async_search", "_eql", "_knn_search", "_knn_eval", "_rank_eval", "_mvt"]);
    const writeOperations = new Set(["_doc", "_create", "_update", "_bulk", "_update_by_query", "_delete_by_query"]);
    let privilege;
    if (!operation) {
        privilege = method === "GET" || method === "HEAD" ? "view_index_metadata"
            : method === "PUT" ? "create_index"
                : method === "DELETE" ? "delete_index" : "manage";
    }
    else if (readOperations.has(operation) || ((operation === "_doc" || operation === "_source") && (method === "GET" || method === "HEAD"))) {
        privilege = "read";
    }
    else if (writeOperations.has(operation)) {
        privilege = method === "GET" || method === "HEAD" ? "read"
            : operation === "_create" || operation === "_doc"
                && (url.searchParams.get("op_type") === "create" || method === "POST" && third === undefined) ? "create"
                : operation === "_doc" && method === "DELETE" ? "delete"
                    : operation === "_delete_by_query" ? "delete"
                        : operation === "_update" || operation === "_update_by_query" ? "update"
                            : "index";
    }
    else if (method === "GET" || method === "HEAD") {
        privilege = "view_index_metadata";
    }
    else {
        privilege = "manage";
    }
    const targets = matchingIndices(first);
    if (targets.length === 0 && writeOperations.has(operation ?? "") && (method === "PUT" || method === "POST")) {
        requireIndex(first!, "create_index");
    }
    if (targets.length === 0) {
        requireIndex(first!, privilege);
        return;
    }
    requireIndexSelector(first, privilege);
}

function jsonSecurityQueryParameter(url: URL, name: string) {
    const value = url.searchParams.get(name);
    if (value === null)
        return undefined;
    try {
        return JSON.parse(value);
    }
    catch {
        throw badRequest(`security query parameter [${name}] must contain valid JSON`);
    }
}

function integerSecurityQueryOption(body: Record<string,unknown>, url: URL, name: string, defaultValue: number) {
    const raw = body[name] ?? url.searchParams.get(name) ?? defaultValue;
    const value = typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() ? Number(raw) : Number.NaN;
    if (!Number.isSafeInteger(value) || value < 0)
        throw badRequest(`security query [${name}] must be a non-negative integer`);
    return value;
}

function urlSecuritySort(url: URL) {
    const values = url.searchParams.getAll("sort").flatMap((value) => value.split(",").filter(Boolean));
    if (values.length === 0)
        return undefined;
    return values.map((value) => {
        const separator = value.lastIndexOf(":");
        if (separator > 0 && ["asc", "desc"].includes(value.slice(separator + 1))) {
            return { [value.slice(0, separator)]: { order: value.slice(separator + 1) } };
        }
        return value;
    });
}

function securityFieldValues(source: Record<string, unknown>, field: string) {
    let values: unknown[] = [source];
    for (const segment of field.split(".")) {
        values = values.flatMap((value) => {
            if (Array.isArray(value))
                return value.flatMap((item) => {
                    const object = asObject(item);
                    return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
                });
            const object = asObject(value);
            return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
        });
    }
    return values.flatMap((value) => Array.isArray(value) ? value : [value]);
}

function typedSecurityAggregations(definitions: Record<string,unknown>|ArrayLike<unknown>, results: Record<string, unknown>, records: Array<{ source: Record<string, unknown> }>) {
    const typed: Record<string, unknown> = {};
    for (const [name, rawDefinition] of Object.entries(definitions)) {
        const definition = asObject(rawDefinition) ?? {};
        const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
        if (!type || !Object.hasOwn(results, name))
            continue;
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
        let value = results[name];
        if (result && children) {
            const typedChildren = (entry: Record<string, unknown>) => {
                const childNames = new Set(Object.keys(children));
                const structural: Record<string, unknown> = {};
                const childResults: Record<string, unknown> = {};
                for (const [key, childValue] of Object.entries(entry)) {
                    if (childNames.has(key))
                        childResults[key] = childValue;
                    else
                        structural[key] = childValue;
                }
                return { ...structural, ...typedSecurityAggregations(children, childResults, records) };
            };
            if (Array.isArray(result.buckets))
                value = { ...result, buckets: result.buckets.map((bucket) => asObject(bucket) ? typedChildren(asObject(bucket)!) : bucket) };
            else if (asObject(result.buckets)) {
                value = { ...result, buckets: Object.fromEntries(Object.entries(asObject(result.buckets)!).map(([key, bucket]) => [key, asObject(bucket) ? typedChildren(asObject(bucket)!) : bucket])) };
            }
            else
                value = typedChildren(result);
        }
        typed[`${prefix}#${name}`] = value;
    }
    return typed;
}

function defaultAuthenticationRealm(principal: HttpPrincipal) {
    if (principal.authenticationRealm)
        return principal.authenticationRealm;
    if (principal.authenticationType === "api_key")
        return { name: "_es_api_key", type: "_es_api_key" };
    if (principal.authenticationType === "service_account")
        return { name: "_service_account", type: "_service_account" };
    return { name: "native", type: "native" };
}

function defaultLookupRealm(principal: HttpPrincipal) {
    if (principal.lookupRealm)
        return principal.lookupRealm;
    if (principal.authenticationType === "service_account")
        return { name: "_service_account", type: "_service_account" };
    return { name: "native", type: "native" };
}

function securityPrincipalForUser(engine: ElasticsearchEngine, user: SecurityUserIdentity, realm = { name: "native", type: "native" }): HttpPrincipal & { authenticationType: "realm" } {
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
        authenticationType: "realm" as const,
    };
}

function canonicalSecurityJson(value: unknown): string {
    if (value === null || typeof value !== "object")
        return JSON.stringify(value);
    if (Array.isArray(value))
        return `[${value.map(canonicalSecurityJson).join(",")}]`;
    return `{${Object.entries(value)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalSecurityJson(entry)}`).join(",")}}`;
}

function securityAuthenticationResponse(principal: HttpPrincipal, engine: ElasticsearchEngine) {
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

function profileDataProjection(raw: unknown): ProfileDataProjection {
    if (raw === undefined)
        return [];
    const values = typeof raw === "string" ? raw.split(",")
        : Array.isArray(raw) && raw.every((value) => typeof value === "string")
            ? raw.flatMap((value) => value.split(","))
            : undefined;
    if (!values)
        throw badRequest("profile [data] must be a string or an array of strings");
    const namespaces = values.map((value) => value.trim()).filter(Boolean);
    if (namespaces.includes("*"))
        return "all";
    return [...new Set(namespaces)];
}

function projectProfileData(profile: SecurityUserProfileRecord, projection: ProfileDataProjection) {
    if (projection === "all")
        return structuredClone(profile.data);
    return Object.fromEntries(projection.flatMap((namespace: string) => Object.hasOwn(profile.data, namespace)
        ? [[namespace, structuredClone(profile.data[namespace])]]
        : []));
}

function securityProfileResponse(profile: SecurityUserProfileRecord, projection: ProfileDataProjection, includeDocumentVersion: boolean) {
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

function securityProfilePrincipal(engine: ElasticsearchEngine, profile: SecurityUserProfileRecord): HttpPrincipal & { authenticationType: "realm" } {
    return {
        username: profile.user.username,
        roles: [...profile.user.roles],
        ...(profile.user.full_name === undefined ? {} : { full_name: profile.user.full_name }),
        ...(profile.user.email === undefined ? {} : { email: profile.user.email }),
        metadata: {},
        roleDefinitions: profile.user.roles.flatMap((role: string) => {
            const definition = engine.getSecurityRole(role);
            return definition ? [definition] : [];
        }),
        authenticationType: "realm" as const,
    };
}

function profileSearchScore(profile: SecurityUserProfileRecord, name: string|undefined) {
    if (name === undefined || name.trim() === "")
        return 0;
    const fields = [profile.user.username, profile.user.full_name, profile.user.email]
        .filter((value) => typeof value === "string")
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
        if (matched === 0)
            return undefined;
        score += matched;
    }
    return score;
}

function parseSecurityProfileHint(raw: unknown): ProfileHint {
    const hint = asObject(raw);
    if (!hint)
        throw badRequest("profile [hint] must be an object");
    const unknown = Object.keys(hint).find((key) => key !== "uids" && key !== "labels");
    if (unknown)
        throw badRequest(`unknown profile hint field [${unknown}]`);
    const uids = hint.uids === undefined ? []
        : Array.isArray(hint.uids) && hint.uids.every((uid) => typeof uid === "string")
            ? hint.uids
            : undefined;
    if (!uids)
        throw badRequest("profile hint [uids] must be an array of strings");
    const rawLabels = hint.labels === undefined ? {} : asObject(hint.labels);
    if (!rawLabels)
        throw badRequest("profile hint [labels] must be an object");
    const labels: Record<string, unknown[]> = {};
    for (const [key, rawValues] of Object.entries(rawLabels)) {
        const values = typeof rawValues === "string" ? [rawValues]
            : Array.isArray(rawValues) && rawValues.every((value) => typeof value === "string")
                ? rawValues
                : undefined;
        if (!values)
            throw badRequest(`profile hint label [${key}] must be a string or an array of strings`);
        labels[key] = values;
    }
    return { uids: new Set(uids), labels };
}

function profileHintScore(profile: SecurityUserProfileRecord, hint: ProfileHint) {
    let score = hint.uids.has(profile.uid) ? 1_000 : 0;
    for (const [key, values] of Object.entries(hint.labels)) {
        const profileLabel = profile.labels[key];
        const candidates = Array.isArray(profileLabel) ? profileLabel : [profileLabel];
        if (candidates.some((candidate) => values.some((value) => candidate === value)))
            score += 100;
    }
    return score;
}

async function dispatchSecurityQueryRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, kind: string, principal: HttpPrincipal | undefined) {
    const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
    const allowedBodyFields = new Set(["query", "from", "size", "sort", "search_after", ...(kind === "api_key" ? ["aggregations"] : [])]);
    const unknown = Object.keys(body).find((field) => !allowedBodyFields.has(field));
    if (unknown)
        throw badRequest(`unknown security query request field [${unknown}]`);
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

export async function dispatchSecurityRequest(context: HttpContext, request: IncomingMessage, response: ServerResponse, method: string, url: URL, parts: string[], principal: HttpPrincipal | undefined) {
    if (parts[0] !== "_security")
        return false;
    const [, resource, name, action] = parts;
    if (resource === "delegate_pki" && parts.length === 2 && method === "POST") {
        if (!principal)
            throw securityException("authentication is required to delegate PKI authentication");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("delegate PKI request body must be an object");
        const unknownField = Object.keys(body).find((field) => field !== "x509_certificate_chain");
        if (unknownField)
            throw badRequest(`unknown delegate PKI field [${unknownField}]`);
        const encodedChain = body.x509_certificate_chain;
        if (!Array.isArray(encodedChain) || !encodedChain.every((certificate) => typeof certificate === "string")) {
            throw badRequest("delegate PKI request requires [x509_certificate_chain] as an array of base64 certificates");
        }
        if (encodedChain.length === 0)
            throw badRequest("Validation Failed: 1: certificates chain must not be empty;");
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
            throw securityException(`unable to authenticate user [${delegatedIdentity.distinguishedName}] for action [cluster:admin/xpack/security/delegate_pki]`);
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
            throw new ApiError(403, "security_exception", "Enrollment mode is not enabled. Set [xpack.security.enrollment.enabled] to true, in order to use this API.");
        }
        if (!principal)
            throw securityException("authentication is required for enrollment");
        const enrollmentCa = (material: TlsMaterial, layer: string, requirePrivateKey: boolean) => {
            const caPem = material.enrollmentCa ?? material.ca ?? material.cert;
            if (!material.enabled || !caPem) {
                throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration is not configured with a keystore`);
            }
            let authorities;
            try {
                authorities = certificateAuthorities(caPem);
            }
            catch {
                throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. ${layer} layer CA certificate is malformed`);
            }
            if (authorities.length !== 1) {
                throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration must contain a single CA certificate`);
            }
            const privateKey = material.enrollmentCaKey;
            if (requirePrivateKey && !privateKey) {
                throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node ${layer} layer SSL configuration must contain a CA private key`);
            }
            if (privateKey) {
                try {
                    if (!privateKeyMatchesCertificate(privateKey, authorities[0]!)) {
                        throw new Error("CA private key does not match its certificate");
                    }
                }
                catch {
                    throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. ${layer} CA private key does not match its certificate`);
                }
            }
            return { certificate: authorities[0]!, ...(privateKey ? { privateKey } : {}) };
        };
        const httpTls = context.httpTlsMaterial;
        if (!httpTls.enabled || !httpTls.key || !httpTls.cert) {
            throw new ApiError(500, "exception", `Unable to enroll ${name === "kibana" ? "kibana instance" : "node"}. Elasticsearch node HTTP layer SSL configuration is not configured with a keystore`);
        }
        const httpCa = enrollmentCa(httpTls, "HTTP", name === "kibana" || name === "node");
        if (name === "kibana") {
            const tokenName = `enroll-process-token-${Date.now()}`;
            let token;
            try {
                token = await context.engine.createSecurityServiceAccountToken("elastic", "kibana", tokenName, principal.username);
            }
            catch (error) {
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
            throw new ApiError(500, "exception", "Unable to enroll node. Elasticsearch node transport layer SSL configuration is not configured with a keystore");
        }
        const transportCa = enrollmentCa(transportTls, "transport", false);
        let transportCertificate;
        try {
            transportCertificate = parseCertificates(transportTls.cert)[0];
        }
        catch {
            throw new ApiError(500, "exception", "Unable to enroll node. Elasticsearch node transport layer certificate is malformed");
        }
        let httpCaKey;
        let transportKey;
        try {
            httpCaKey = privateKeyDerBase64(httpCa.privateKey!);
            transportKey = privateKeyDerBase64(transportTls.key);
        }
        catch {
            throw new ApiError(500, "exception", "Unable to enroll node. Elasticsearch TLS private key is malformed");
        }
        sendJson(response, 200, {
            http_ca_key: httpCaKey,
            http_ca_cert: certificateDerBase64(httpCa.certificate),
            transport_ca_cert: certificateDerBase64(transportCa.certificate),
            transport_key: transportKey,
            transport_cert: certificateDerBase64(transportCertificate!),
            nodes_addresses: context.cluster.nodes().map((node) => node.transportAddress),
        });
        return true;
    }
    if (resource === "oidc" && parts.length === 3 && method === "POST" && name === "prepare") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("OpenID Connect prepare request must be an object");
        const allowedFields = new Set(["realm", "iss", "login_hint", "state", "nonce"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown OpenID Connect prepare field [${unknownField}]`);
        for (const field of ["realm", "iss", "login_hint", "state", "nonce"]) {
            if (body[field] !== undefined && typeof body[field] !== "string")
                throw badRequest(`OpenID Connect [${field}] must be a string`);
        }
        let realm;
        try {
            realm = selectOidcRealm(context.oidcRealms, { realm: body.realm, issuer: body.iss });
        }
        catch (error) {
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
        if (!body)
            throw badRequest("OpenID Connect authenticate request must be an object");
        const allowedFields = new Set(["redirect_uri", "state", "nonce", "realm"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown OpenID Connect authenticate field [${unknownField}]`);
        if (typeof body.redirect_uri !== "string" || typeof body.state !== "string" || typeof body.nonce !== "string") {
            throw badRequest("OpenID Connect authenticate request requires [redirect_uri], [state], and [nonce] strings");
        }
        if (body.realm !== undefined && body.realm !== null && typeof body.realm !== "string") {
            throw badRequest("OpenID Connect [realm] must be a string or null");
        }
        let realm;
        try {
            let issuer;
            if (body.realm === undefined || body.realm === null) {
                const callback = new URL(body.redirect_uri);
                issuer = callback.searchParams.get("iss") ?? undefined;
                if (issuer === undefined && callback.hash.length > 1)
                    issuer = new URLSearchParams(callback.hash.slice(1)).get("iss") ?? undefined;
            }
            realm = body.realm
                ? selectOidcRealm(context.oidcRealms, { realm: body.realm })
                : issuer
                    ? selectOidcRealm(context.oidcRealms, { issuer })
                    : context.oidcRealms.length === 1
                        ? context.oidcRealms[0]!
                        : selectOidcRealm(context.oidcRealms, {});
        }
        catch (error) {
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
        }
        catch (error) {
            if (error instanceof OidcAuthenticationError)
                throw securityException(error.message, 401);
            throw error;
        }
    }
    if (resource === "oidc" && parts.length === 3 && method === "POST" && name === "logout") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("OpenID Connect logout request must be an object");
        const unknownField = Object.keys(body).find((field) => field !== "token" && field !== "refresh_token");
        if (unknownField)
            throw badRequest(`unknown OpenID Connect logout field [${unknownField}]`);
        if (typeof body.token !== "string" || body.token.length === 0)
            throw badRequest("OpenID Connect logout request requires [token]");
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
            await context.engine.invalidateSecurityAccessTokens({ refreshToken: body.refresh_token as string });
        }
        await context.engine.invalidateSecurityAccessTokens({ accessToken: body.token as string });
        sendJson(response, 200, { redirect: buildOidcLogoutRedirect(token.oidcSession) });
        return true;
    }
    if (resource === "saml" && parts.length === 3 && method === "POST" && name === "prepare") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("SAML prepare request must be an object");
        const allowedFields = new Set(["realm", "acs", "relay_state"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown SAML prepare field [${unknownField}]`);
        for (const field of ["realm", "acs", "relay_state"]) {
            if (body[field] !== undefined && typeof body[field] !== "string")
                throw badRequest(`SAML [${field}] must be a string`);
        }
        let realm;
        try {
            realm = selectSamlRealms(context.samlRealms, { realm: body.realm, acs: body.acs })[0]!;
        }
        catch (error) {
            throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
        }
        try {
            const prepared = await prepareSamlAuthentication(realm, context.configPath, body.relay_state as string | undefined);
            sendJson(response, 200, { realm: realm.name, id: prepared.id, redirect: prepared.redirect });
            return true;
        }
        catch (error) {
            if (error instanceof SamlAuthenticationError)
                throw securityException(error.message, error.statusCode);
            throw error;
        }
    }
    if (resource === "saml" && parts.length === 3 && method === "POST" && name === "authenticate") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("SAML authenticate request must be an object");
        const allowedFields = new Set(["content", "ids", "realm"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown SAML authenticate field [${unknownField}]`);
        if (typeof body.content !== "string" || String(body.content).length === 0)
            throw badRequest("SAML authenticate request requires [content]");
        if (!Object.hasOwn(body, "ids"))
            throw badRequest("SAML authenticate request requires [ids]");
        const samlIds = (value: unknown, required: boolean) => {
            const values = typeof value === "string" ? [value]
                : Array.isArray(value) && value.every((entry) => typeof entry === "string") ? value
                    : undefined;
            if (!values || (required && values.length === 0) || values.some((entry) => entry.length === 0 || entry.length > 1024)) {
                throw badRequest(`SAML [ids] must be ${required ? "a non-empty" : "an"} array or string of request IDs`);
            }
            if (values.length > 1024)
                throw badRequest("SAML [ids] cannot contain more than 1024 request IDs");
            return [...new Set(values)];
        };
        const ids = samlIds(body.ids, false);
        if (body.realm !== undefined && body.realm !== null && typeof body.realm !== "string") {
            throw badRequest("SAML [realm] must be a string or null");
        }
        let realms;
        try {
            realms = body.realm === undefined || body.realm === null
                ? context.samlRealms
                : selectSamlRealms(context.samlRealms, { realm: body.realm });
        }
        catch (error) {
            throw securityException(error instanceof Error ? error.message : "SAML realm could not be selected");
        }
        if (realms.length === 0)
            throw securityException("no SAML realms are configured");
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
            }
            catch (error) {
                lastError = error;
            }
        }
        if (lastError instanceof SamlAuthenticationError)
            throw securityException(lastError.message, lastError.statusCode);
        throw securityException(lastError instanceof Error ? lastError.message : "SAML response could not be authenticated");
    }
    if (resource === "saml" && parts.length === 3 && method === "POST" && name === "logout") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("SAML logout request must be an object");
        const unknownField = Object.keys(body).find((field) => field !== "token" && field !== "refresh_token");
        if (unknownField)
            throw badRequest(`unknown SAML logout field [${unknownField}]`);
        if (typeof body.token !== "string" || body.token.length === 0)
            throw badRequest("SAML logout request requires [token]");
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
        const samlSession = token.samlSession;
        const realm = context.samlRealms.find((candidate) => candidate.name === samlSession.realmName);
        let redirect;
        if (realm) {
            try {
                redirect = await buildSamlLogoutRedirect(realm, context.configPath, token.samlSession);
            }
            catch (error) {
                if (error instanceof SamlAuthenticationError)
                    throw securityException(error.message, error.statusCode);
                throw error;
            }
        }
        await context.engine.invalidateSecurityAccessTokens({ accessToken: body.token as string });
        sendJson(response, 200, { redirect: redirect ?? null });
        return true;
    }
    if (resource === "saml" && parts.length === 3 && method === "POST" && name === "invalidate") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("SAML invalidate request must be an object");
        const allowedFields = new Set(["query_string", "acs", "realm"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown SAML invalidate field [${unknownField}]`);
        if (typeof body.query_string !== "string" || String(body.query_string).length === 0)
            throw badRequest("SAML invalidate request requires [query_string]");
        let realm;
        try {
            realm = selectSamlRealms(context.samlRealms, { realm: body.realm, acs: body.acs })[0]!;
        }
        catch (error) {
            throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
        }
        try {
            const result = await invalidateSamlSession(realm, context.configPath, body.query_string, (session) => context.engine.invalidateSecuritySamlSessionTokens(session));
            sendJson(response, 200, { realm: realm.name, invalidated: result.invalidated, redirect: result.redirect });
            return true;
        }
        catch (error) {
            if (error instanceof SamlAuthenticationError)
                throw securityException(error.message, error.statusCode);
            throw error;
        }
    }
    if (resource === "saml" && parts.length === 3 && method === "POST" && name === "complete_logout") {
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("SAML complete logout request must be an object");
        const allowedFields = new Set(["realm", "ids", "content", "query_string"]);
        const unknownField = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknownField)
            throw badRequest(`unknown SAML complete logout field [${unknownField}]`);
        if (typeof body.realm !== "string" || body.realm.length === 0)
            throw badRequest("SAML complete logout request requires [realm]");
        const hasContent = typeof body.content === "string";
        const hasQueryString = typeof body.query_string === "string";
        if (hasContent === hasQueryString || (hasContent && String(body.content).length === 0)
            || (hasQueryString && String(body.query_string).length === 0)) {
            throw badRequest("SAML complete logout request requires exactly one of [content] or [query_string]");
        }
        if (!Object.hasOwn(body, "ids"))
            throw badRequest("SAML complete logout request requires [ids]");
        const idValues = typeof body.ids === "string" ? [body.ids]
            : Array.isArray(body.ids) && body.ids.every((entry) => typeof entry === "string") ? body.ids
                : undefined;
        if (!idValues || idValues.length === 0 || idValues.some((id) => id.length === 0 || id.length > 1024) || idValues.length > 1024) {
            throw badRequest("SAML complete logout [ids] must contain one or more request IDs");
        }
        let realm;
        try {
            realm = selectSamlRealms(context.samlRealms, { realm: body.realm })[0]!;
        }
        catch (error) {
            throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
        }
        try {
            await completeSamlLogout(realm, context.configPath, {
                ids: [...new Set(idValues)],
                ...(hasContent ? { content: body.content as string } : { queryString: body.query_string as string }),
            });
            sendJson(response, 200, {});
            return true;
        }
        catch (error) {
            if (error instanceof SamlAuthenticationError)
                throw securityException(error.message, error.statusCode);
            throw error;
        }
    }
    if (resource === "saml" && parts.length === 4 && method === "GET" && name === "metadata") {
        let realm;
        try {
            realm = selectSamlRealms(context.samlRealms, { realm: action })[0]!;
        }
        catch (error) {
            throw badRequest(error instanceof Error ? error.message : "SAML realm could not be selected");
        }
        try {
            sendJson(response, 200, { metadata: await samlServiceProviderMetadata(realm, context.configPath) });
            return true;
        }
        catch (error) {
            if (error instanceof SamlAuthenticationError)
                throw securityException(error.message, error.statusCode);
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
            if (!body)
                throw badRequest("security settings request body must be an object");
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
            const accounts: Record<string, unknown> = {};
            if (types.includes("built_in")) {
                for (const [principalName, account] of Object.entries(BUILT_IN_SERVICE_ACCOUNTS)) {
                    const [accountNamespace, accountService] = principalName.split("/");
                    if ((namespace !== undefined && accountNamespace !== namespace) || (service !== undefined && accountService !== service))
                        continue;
                    accounts[principalName] = { type: "built_in", role_descriptor: structuredClone(account.roleDescriptor) };
                }
            }
            if (types.includes("user_managed")) {
                for (const account of context.engine.getSecurityServiceAccounts()) {
                    if ((namespace !== undefined && account.namespace !== namespace) || (service !== undefined && account.service !== service))
                        continue;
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
            if (body.enabled !== undefined && typeof body.enabled !== "boolean")
                throw badRequest("service account [enabled] must be a boolean");
            if (body.description !== undefined && typeof body.description !== "string")
                throw badRequest("service account [description] must be a string");
            sendJson(response, 200, await context.engine.putSecurityServiceAccount(namespace, service, {
                roles: body.roles,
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
            if (!principal)
                throw securityException("authentication is required to create a cross-cluster API key");
            if (principal.authenticationType === "api_key") {
                throw securityException("API key credentials cannot create cross-cluster API keys", 403);
            }
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body || Object.keys(body).some((field) => !["name", "access", "expiration", "metadata", "certificate_identity"].includes(field))) {
                throw badRequest("cross-cluster API key creation supports [name], [access], [expiration], [metadata], and [certificate_identity]");
            }
            if (typeof body.name !== "string")
                throw badRequest("cross-cluster API key creation requires [name]");
            if (body.access === undefined)
                throw badRequest("cross-cluster API key creation requires [access]");
            const expirationDuration = body.expiration === undefined || body.expiration === null
                ? undefined
                : eqlDurationMilliseconds(body.expiration, 0);
            const expiresAt = expirationDuration === undefined || expirationDuration <= 0 ? undefined : Date.now() + expirationDuration!;
            const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
            if (body.metadata !== undefined && !metadata)
                throw badRequest("cross-cluster API key [metadata] must be an object");
            if (body.certificate_identity !== undefined && typeof body.certificate_identity !== "string") {
                throw badRequest("cross-cluster API key [certificate_identity] must be a string");
            }
            const owner = apiKeyOwnerOptions(principal);
            if (owner.ownerType === "realm")
                throw badRequest("cross-cluster API keys require a native or service account owner");
            const created = await context.engine.createSecurityCrossClusterApiKey(principal.username, {
                name: body.name,
                access: body.access,
                ownerType: owner.ownerType,
                ...(expiresAt === undefined ? {} : { expiresAt }),
                ...(metadata === undefined ? {} : { metadata }),
                ...(body.certificate_identity === undefined ? {} : { certificateIdentity: body.certificate_identity }),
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
            if (!principal)
                throw securityException("authentication is required to update a cross-cluster API key");
            if (principal.authenticationType === "api_key") {
                throw securityException("API key credentials cannot update cross-cluster API keys", 403);
            }
            const body = asObject(await readJson(request, context.maxRequestBytes));
            if (!body || Object.keys(body).some((field) => !["access", "expiration", "metadata", "certificate_identity"].includes(field))) {
                throw badRequest("cross-cluster API key update supports [access], [expiration], [metadata], and [certificate_identity]");
            }
            if (body.access === undefined)
                throw badRequest("cross-cluster API key update requires [access]");
            const expirationDuration = body.expiration === undefined || body.expiration === null
                ? undefined
                : eqlDurationMilliseconds(body.expiration, 0);
            const expiresAt = body.expiration === undefined ? undefined
                : body.expiration === null || (expirationDuration ?? 0) <= 0 ? null
                    : Date.now() + expirationDuration!;
            const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
            if (body.metadata !== undefined && !metadata)
                throw badRequest("cross-cluster API key [metadata] must be an object");
            if (body.certificate_identity !== undefined && body.certificate_identity !== null && typeof body.certificate_identity !== "string") {
                throw badRequest("cross-cluster API key [certificate_identity] must be a string or null");
            }
            sendJson(response, 200, await context.engine.updateSecurityCrossClusterApiKey(action!, principal.username, {
                access: body.access,
                ownerType: principal.authenticationType === "service_account" ? "service_account" : "native",
                ...(metadata === undefined ? {} : { metadata }),
                ...(expiresAt === undefined ? {} : { expiresAt }),
                ...(body.certificate_identity === undefined ? {} : { certificateIdentity: body.certificate_identity }),
            }));
            return true;
        }
    }
    if (resource === "api_key" && name === "clone" && parts.length === 3 && (method === "POST" || method === "PUT")) {
        if (!principal)
            throw securityException("authentication is required to clone an API key");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || Object.keys(body).some((field) => !["api_key", "name", "expiration", "metadata"].includes(field))) {
            throw badRequest("API key clone accepts [api_key], [name], [expiration], and [metadata]");
        }
        if (typeof body.api_key !== "string" || body.api_key.length === 0) {
            throw badRequest("API key clone requires [api_key] credentials");
        }
        let sourceCredentials;
        if (principal.apiKey && context.engine.authenticateSecurityApiKey(principal.apiKey.id, body.api_key)) {
            sourceCredentials = { id: principal.apiKey.id, secret: body.api_key };
        }
        else {
            const decoded = Buffer.from(body.api_key, "base64").toString("utf8");
            const candidate = decoded.includes(":") ? decoded : body.api_key;
            const separator = candidate.indexOf(":");
            if (separator > 0 && separator < candidate.length - 1) {
                sourceCredentials = { id: candidate.slice(0, separator), secret: candidate.slice(separator + 1) };
            }
        }
        if (!sourceCredentials)
            throw securityException("API key clone credentials are invalid");
        const source = context.engine.authenticateSecurityApiKey(sourceCredentials.id, sourceCredentials.secret);
        if (!source)
            throw securityException("API key clone credentials are invalid");
        if (body.name !== undefined && typeof body.name !== "string")
            throw badRequest("cloned API key [name] must be a string");
        const metadata = body.metadata === undefined ? {} : asObject(body.metadata);
        if (!metadata)
            throw badRequest("cloned API key [metadata] must be an object");
        const expirationDuration = body.expiration === undefined || body.expiration === null
            ? undefined
            : eqlDurationMilliseconds(body.expiration, 0);
        const expiration = expirationDuration === undefined || expirationDuration <= 0
            ? undefined
            : Date.now() + expirationDuration!;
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
        if (!principal)
            throw securityException("authentication is required to grant an API key");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || Object.keys(body).some((field) => ![
            "api_key", "grant_type", "access_token", "client_authentication", "service_account_token", "username", "password", "run_as",
        ].includes(field)))
            throw badRequest("API key grant request contains unsupported fields");
        const definition = asObject(body.api_key);
        if (!definition)
            throw badRequest("API key grant request requires an [api_key] object");
        const unknownKeyField = Object.keys(definition).find((field) => !["name", "expiration", "role_descriptors", "metadata"].includes(field));
        if (unknownKeyField)
            throw badRequest(`unknown granted API key field [${unknownKeyField}]`);
        if (typeof definition.name !== "string")
            throw badRequest("granted API key requires a [name]");
        if (typeof body.grant_type !== "string")
            throw badRequest("API key grant requires a [grant_type]");
        let credentialPrincipal: HttpPrincipal;
        if (body.grant_type === "password") {
            if (typeof body.username !== "string" || typeof body.password !== "string") {
                throw badRequest("password API key grant requires [username] and [password]");
            }
            if (body.access_token !== undefined || body.service_account_token !== undefined || body.client_authentication !== undefined) {
                throw badRequest("password API key grant accepts only [username] and [password] credentials");
            }
            const user = await context.engine.authenticateSecurityUser(body.username, body.password);
            if (!user)
                throw securityException(`unable to authenticate user [${body.username}]`);
            credentialPrincipal = securityPrincipalForUser(context.engine, user);
        }
        else if (body.grant_type === "access_token") {
            if (typeof body.access_token !== "string")
                throw badRequest("access_token API key grant requires [access_token]");
            if (body.username !== undefined || body.password !== undefined || body.service_account_token !== undefined) {
                throw badRequest("access_token API key grant does not accept username, password, or service account credentials");
            }
            if (body.client_authentication !== undefined) {
                throw badRequest("JWT client authentication is not available for native access tokens");
            }
            const token = context.engine.authenticateSecurityAccessToken(body.access_token);
            if (!token)
                throw securityException("unable to authenticate access token");
            if (token.apiKey !== undefined)
                throw badRequest("API key grant from an API-key-backed access token is not supported");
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
                authenticationType: "bearer" as const,
            };
        }
        else if (body.grant_type === "_user_managed_service_account") {
            if (typeof body.service_account_token !== "string") {
                throw badRequest("user-managed service account API key grant requires [service_account_token]");
            }
            if (body.username !== undefined || body.password !== undefined || body.access_token !== undefined
                || body.client_authentication !== undefined || body.run_as !== undefined) {
                throw badRequest("user-managed service account grant accepts only [service_account_token] credentials");
            }
            const serviceAccount = context.engine.authenticateSecurityServiceAccountToken(body.service_account_token);
            if (!serviceAccount)
                throw securityException("unable to authenticate service account token");
            const [namespace, service] = serviceAccount.username.split("/");
            if (namespace === "elastic")
                throw badRequest("API key grant requires a user-managed service account token");
            credentialPrincipal = {
                username: serviceAccount.username,
                roles: serviceAccount.roles,
                metadata: serviceAccount.metadata,
                roleDefinitions: serviceAccount.roleDefinitions,
                serviceAccount: { namespace: namespace!, service: service!, tokenName: serviceAccount.tokenName },
                authenticationType: "service_account" as const,
            };
        }
        else {
            throw badRequest(`unsupported API key grant type [${body.grant_type}]`);
        }
        let ownerPrincipal = credentialPrincipal;
        if (body.run_as !== undefined) {
            if (typeof body.run_as !== "string")
                throw badRequest("API key grant [run_as] must be a string");
            const runAs = body.run_as;
            const permitsRunAs = (roles: SecurityRoleDefinition[]) => roles.some((role) => (role.run_as ?? []).some((pattern: string) => wildcardMatch(pattern, runAs)));
            if (!permitsRunAs(credentialPrincipal.roleDefinitions)
                || (credentialPrincipal.limitedBy !== undefined && !permitsRunAs(credentialPrincipal.limitedBy))) {
                throw securityException(`user [${credentialPrincipal.username}] cannot run as [${body.run_as}]`, 403);
            }
            const runAsUser = context.engine.getSecurityUser(body.run_as);
            if (!runAsUser?.enabled)
                throw notFound("user_not_found_exception", `user [${body.run_as}] not found`);
            ownerPrincipal = securityPrincipalForUser(context.engine, runAsUser);
        }
        const roleDescriptors = definition.role_descriptors === undefined ? undefined : asObject(definition.role_descriptors);
        if (definition.role_descriptors !== undefined && !roleDescriptors) {
            throw badRequest("granted API key [role_descriptors] must be an object");
        }
        const metadata = definition.metadata === undefined ? undefined : asObject(definition.metadata);
        if (definition.metadata !== undefined && !metadata)
            throw badRequest("granted API key [metadata] must be an object");
        const expirationDuration = definition.expiration === undefined || definition.expiration === null
            ? undefined
            : eqlDurationMilliseconds(definition.expiration, 0);
        const expiration = expirationDuration === undefined || expirationDuration <= 0
            ? undefined
            : Date.now() + expirationDuration!;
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
        return dispatchSecurityQueryRequest(context, request, response, method, url, name, principal);
    }
    if (resource === "oauth2" && name === "token" && parts.length === 3 && method === "POST") {
        if (!principal || principal.authenticationType === "internal") {
            throw securityException("authentication is required to create an access token");
        }
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || typeof body.grant_type !== "string")
            throw badRequest("token request requires [grant_type]");
        const allowedFields = new Set(["grant_type", "username", "password", "refresh_token", "scope"]);
        const unknown = Object.keys(body).find((field) => !allowedFields.has(field));
        if (unknown)
            throw badRequest(`unknown token request field [${unknown}]`);
        if (body.scope !== undefined && typeof body.scope !== "string")
            throw badRequest("token [scope] must be a string");
        let token;
        let tokenPrincipal: HttpPrincipal;
        if (body.grant_type === "password") {
            if (typeof body.username !== "string" || typeof body.password !== "string") {
                throw badRequest("password token grant requires [username] and [password]");
            }
            if (body.refresh_token !== undefined)
                throw badRequest("[refresh_token] is only valid with the refresh_token grant");
            const user = await context.engine.authenticateSecurityUser(body.username, body.password);
            if (!user)
                throw securityException(`unable to authenticate user [${body.username}]`);
            tokenPrincipal = securityPrincipalForUser(context.engine, user);
            token = await context.engine.createSecurityAccessToken(tokenPrincipal, true);
        }
        else if (body.grant_type === "client_credentials") {
            if (body.username !== undefined || body.password !== undefined || body.refresh_token !== undefined) {
                throw badRequest("client_credentials grant does not accept [username], [password], or [refresh_token]");
            }
            tokenPrincipal = principal;
            token = await context.engine.createSecurityAccessToken(tokenPrincipal, false);
        }
        else if (body.grant_type === "refresh_token") {
            if (typeof body.refresh_token !== "string")
                throw badRequest("refresh_token grant requires [refresh_token]");
            if (body.username !== undefined || body.password !== undefined) {
                throw badRequest("refresh_token grant does not accept [username] or [password]");
            }
            token = await context.engine.refreshSecurityAccessToken(body.refresh_token);
            if (!token)
                throw securityException("refresh token is invalid or expired");
            const refreshedPrincipal = context.engine.authenticateSecurityAccessToken(token.accessToken);
            if (!refreshedPrincipal)
                throw securityException("refreshed access token is unavailable");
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
                authenticationType: "bearer" as const,
            };
        }
        else {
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
        if (!body)
            throw badRequest("token invalidation request must be an object");
        const unknown = Object.keys(body).find((field) => !["token", "refresh_token", "username", "realm_name"].includes(field));
        if (unknown)
            throw badRequest(`unknown token invalidation field [${unknown}]`);
        const hasToken = typeof body.token === "string";
        const hasRefreshToken = typeof body.refresh_token === "string";
        const hasUsername = typeof body.username === "string";
        const hasRealm = typeof body.realm_name === "string";
        if (body.token !== undefined && !hasToken)
            throw badRequest("token invalidation [token] must be a string");
        if (body.refresh_token !== undefined && !hasRefreshToken)
            throw badRequest("token invalidation [refresh_token] must be a string");
        if (body.username !== undefined && !hasUsername)
            throw badRequest("token invalidation [username] must be a string");
        if (body.realm_name !== undefined && !hasRealm)
            throw badRequest("token invalidation [realm_name] must be a string");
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
        if (!body || typeof body.grant_type !== "string")
            throw badRequest("profile activation requires [grant_type]");
        const unknown = Object.keys(body).find((field) => !["grant_type", "username", "password", "access_token"].includes(field));
        if (unknown)
            throw badRequest(`unknown profile activation field [${unknown}]`);
        let user;
        if (body.grant_type === "password") {
            if (typeof body.username !== "string" || typeof body.password !== "string") {
                throw badRequest("password profile activation requires [username] and [password]");
            }
            if (body.access_token !== undefined)
                throw badRequest("[access_token] is only valid with the access_token grant");
            user = await context.engine.authenticateSecurityUser(body.username, body.password);
            if (!user)
                throw securityException(`unable to authenticate user [${body.username}]`);
        }
        else if (body.grant_type === "access_token") {
            if (typeof body.access_token !== "string")
                throw badRequest("access_token profile activation requires [access_token]");
            if (body.username !== undefined || body.password !== undefined) {
                throw badRequest("access_token profile activation does not accept [username] or [password]");
            }
            const token = context.engine.authenticateSecurityAccessToken(body.access_token);
            if (!token)
                throw securityException("unable to authenticate access token");
            user = {
                username: token.username,
                roles: token.roles,
                enabled: true,
                ...(token.full_name === undefined ? {} : { full_name: token.full_name }),
                ...(token.email === undefined ? {} : { email: token.email }),
                metadata: token.metadata,
            };
        }
        else {
            throw badRequest(`unsupported profile activation grant type [${body.grant_type}]`);
        }
        const profile = await context.engine.activateSecurityUserProfile(user);
        sendJson(response, 200, securityProfileResponse(profile, "all", true));
        return true;
    }
    if (resource === "profile" && name === "_suggest" && parts.length === 3 && (method === "GET" || method === "POST")) {
        const body = asObject(await readJson(request, context.maxRequestBytes)) ?? {};
        const unknown = Object.keys(body).find((field) => !["name", "hint", "size", "data"].includes(field));
        if (unknown)
            throw badRequest(`unknown profile suggestion field [${unknown}]`);
        if (body.data !== undefined && url.searchParams.has("data")) {
            throw badRequest("profile [data] cannot be provided in both the query parameters and request body");
        }
        const rawName = body.name ?? url.searchParams.get("name") ?? undefined;
        if (rawName !== undefined && typeof rawName !== "string")
            throw badRequest("profile [name] must be a string");
        const rawHint = body.hint ?? jsonSecurityQueryParameter(url, "hint");
        const hint: ProfileHint = rawHint === undefined ? { uids: new Set<string>(), labels: {} } : parseSecurityProfileHint(rawHint);
        const projection = profileDataProjection(body.data ?? url.searchParams.get("data") ?? undefined);
        const size = integerSecurityQueryOption(body, url, "size", 10);
        if (size > 10_000)
            throw badRequest("profile suggestion [size] must not exceed [10000]");
        const startedAt = Date.now();
        const matching = context.engine.getSecurityUserProfiles().flatMap((profile) => {
            if (!profile.enabled)
                return [];
            const nameScore = profileSearchScore(profile, rawName);
            if (nameScore === undefined)
                return [];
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
        if (!body)
            throw badRequest("profile privilege request must be an object");
        const unknown = Object.keys(body).find((field) => field !== "uids" && field !== "privileges");
        if (unknown)
            throw badRequest(`unknown profile privilege request field [${unknown}]`);
        if (!Array.isArray(body.uids) || !body.uids.every((uid) => typeof uid === "string") || body.uids.length === 0) {
            throw badRequest("profile privilege request requires a non-empty [uids] array of strings");
        }
        const privileges = asObject(body.privileges);
        if (!privileges)
            throw badRequest("profile privilege request requires a [privileges] object");
        const hasPrivilegeUids = body.uids.flatMap((uid) => {
            const profile = context.engine.getSecurityUserProfile(uid);
            if (!profile)
                return [];
            const evaluated = hasPrivilegesResponse(securityProfilePrincipal(context.engine, profile), privileges, context.engine.getSecurityApplicationPrivilegeDefinitions());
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
        if (!body)
            throw badRequest("profile data update must be an object");
        const unknown = Object.keys(body).find((field) => field !== "labels" && field !== "data");
        if (unknown)
            throw badRequest(`unknown profile data field [${unknown}]`);
        const parseNamespaces = (field: string) => {
            const value = body[field];
            if (value === undefined)
                return undefined;
            const namespaces = asObject(value);
            if (!namespaces)
                throw badRequest(`profile [${field}] must be an object`);
            const invalid = Object.keys(namespaces).find((key) => key.startsWith("_") || key.includes("."));
            if (invalid !== undefined)
                throw badRequest(`profile [${field}] namespace [${invalid}] cannot start with an underscore or contain a period`);
            return namespaces;
        };
        const labels = parseNamespaces("labels");
        const data = parseNamespaces("data");
        const rawSeqNo = url.searchParams.get("if_seq_no");
        const rawPrimaryTerm = url.searchParams.get("if_primary_term");
        const parseVersion = (raw: string|null, field: string, minimum: number) => {
            if (raw === null)
                return undefined;
            const value = Number(raw);
            if (!Number.isSafeInteger(value) || value < minimum)
                throw badRequest(`profile [${field}] must be an integer greater than or equal to [${minimum}]`);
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
        if (!principal)
            throw securityException("authentication is required to read user privileges");
        sendJson(response, 200, userPrivilegeResponse(principal));
        return true;
    }
    if (resource === "user" && (method === "GET" || method === "POST")
        && ((name === "_has_privileges" && parts.length === 3) || (name && action === "_has_privileges" && parts.length === 4))) {
        if (!principal)
            throw securityException("authentication is required to check user privileges");
        const requestedUser = name === "_has_privileges" ? principal.username : name;
        if (requestedUser !== principal.username)
            throw securityException("users can only check their own privileges", 403);
        const body = await readJson(request, context.maxRequestBytes);
        sendJson(response, 200, hasPrivilegesResponse(principal, body, context.engine.getSecurityApplicationPrivilegeDefinitions()));
        return true;
    }
    if (resource === "_authenticate" && parts.length === 2 && method === "GET") {
        if (!principal)
            throw securityException("authentication is disabled or no principal is available");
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
            const privileges: Record<string, Record<string, unknown>> = {};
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
            if (!body || Object.keys(body).length === 0)
                throw badRequest("application privilege request must contain at least one application");
            const definitions: SecurityApplicationPrivilegeDefinition[] = [];
            for (const [application, rawPrivileges] of Object.entries(body)) {
                if (!isValidSecurityApplicationName(application))
                    throw badRequest(`invalid application name [${application}]`);
                const applicationPrivileges = asObject(rawPrivileges);
                if (!applicationPrivileges || Object.keys(applicationPrivileges).length === 0) {
                    throw badRequest(`application [${application}] must contain at least one privilege`);
                }
                for (const [privilegeName, rawDefinition] of Object.entries(applicationPrivileges)) {
                    if (!isValidSecurityApplicationPrivilegeName(privilegeName)) {
                        throw badRequest(`invalid application privilege name [${privilegeName}]`);
                    }
                    const definition = asObject(rawDefinition);
                    if (!definition)
                        throw badRequest(`application privilege [${application}/${privilegeName}] must be an object`);
                    const unknown = Object.keys(definition).find((field) => !["actions", "application", "name", "metadata"].includes(field));
                    if (unknown)
                        throw badRequest(`unknown application privilege field [${unknown}]`);
                    const normalized = normalizeSecurityApplicationPrivilege(application, privilegeName, definition);
                    if (!normalized)
                        throw badRequest(`invalid application privilege definition [${application}/${privilegeName}]`);
                    definitions.push(normalized);
                }
            }
            sendJson(response, 200, await context.engine.putSecurityApplicationPrivileges(definitions));
            return true;
        }
        if (name && parts.length === 3 && method === "GET") {
            if (!isValidSecurityApplicationName(name))
                throw badRequest(`invalid application name [${name}]`);
            const privileges: Record<string, Record<string, unknown>> = { [name]: {} };
            for (const definition of context.engine.getSecurityApplicationPrivilegeDefinitions()) {
                if (definition.application !== name)
                    continue;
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
            if (!isValidSecurityApplicationName(name))
                throw badRequest(`invalid application name [${name}]`);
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
            if (missing.length > 0)
                throw notFound("resource_not_found_exception", `application privilege [${name}/${missing.join(",")}] not found`);
            const privileges: Record<string, Record<string, unknown>> = { [name]: {} };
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
        if (!body || typeof body.password !== "string")
            throw badRequest("user password request requires a password");
        await context.engine.changeSecurityUserPassword(name, body.password);
        sendJson(response, 200, { acknowledged: true });
        return true;
    }
    if (resource === "user" && name && parts.length === 4 && (action === "_disable" || action === "_enable") && (method === "POST" || method === "PUT")) {
        const user = context.engine.getSecurityUser(name);
        if (!user)
            throw notFound("user_not_found_exception", `user [${name}] not found`);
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
        if (name === "elastic")
            throw badRequest("the built-in [elastic] user can only be changed with the password API");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body)
            throw badRequest("user definition must be an object");
        const allowed = new Set(["password", "roles", "enabled", "full_name", "email", "metadata"]);
        const unknown = Object.keys(body).find((key) => !allowed.has(key));
        if (unknown)
            throw badRequest(`unknown user field [${unknown}]`);
        const result = await context.engine.putSecurityUser(name, body as Parameters<ElasticsearchEngine["putSecurityUser"]>[1]);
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
        if (!definitions)
            throw badRequest("bulk role request requires a [roles] object");
        const created: string[] = [];
        const updated: string[] = [];
        const noop = [];
        const errors: Record<string, unknown> = {};
        for (const [roleName, definition] of Object.entries(definitions)) {
            try {
                if (roleName === "superuser")
                    throw badRequest("the built-in [superuser] role cannot be changed");
                const normalized = normalizeSecurityRole(definition);
                if (!normalized)
                    throw badRequest("role definition must include valid cluster and indices privileges");
                const previous = context.engine.getSecurityRole(roleName);
                if (previous && canonicalSecurityJson(previous) === canonicalSecurityJson(normalized)) {
                    noop.push(roleName);
                    continue;
                }
                await context.engine.putSecurityRole(roleName, definition);
                (previous ? updated : created).push(roleName);
            }
            catch (error) {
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
        const errors: Record<string, unknown> = {};
        for (const roleName of body.names) {
            try {
                (await context.engine.deleteSecurityRole(roleName) ? deleted : notFoundNames).push(roleName);
            }
            catch (error) {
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
        if (!principal)
            throw securityException("authentication is required to update API keys");
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || Object.keys(body).some((field) => !["ids", "role_descriptors", "metadata", "expiration"].includes(field))) {
            throw badRequest("bulk API key update requires [ids] and supports role descriptors, metadata, and expiration");
        }
        const ids = typeof body.ids === "string" ? [body.ids]
            : Array.isArray(body.ids) && body.ids.every((id) => typeof id === "string") ? body.ids : undefined;
        if (!ids)
            throw badRequest("bulk API key update requires [ids] as a string or array of strings");
        const roleDescriptors = body.role_descriptors === undefined ? undefined : asObject(body.role_descriptors);
        if (body.role_descriptors !== undefined && !roleDescriptors)
            throw badRequest("API key [role_descriptors] must be an object");
        const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
        if (body.metadata !== undefined && !metadata)
            throw badRequest("API key [metadata] must be an object");
        const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
        const expiresAt = expirationDuration === undefined ? undefined
            : expirationDuration <= 0 ? null : Date.now() + expirationDuration!;
        const update = {
            ...(roleDescriptors === undefined ? {} : { roleDescriptors }),
            ...(metadata === undefined ? {} : { metadata }),
            ...(expiresAt === undefined ? {} : { expiresAt }),
        };
        const updated: string[] = [];
        const noops: string[] = [];
        const errors: Record<string, unknown> = {};
        for (const id of new Set(ids)) {
            try {
                const key = context.engine.getSecurityApiKeys().find((entry) => entry.id === id);
                if (!key || !ownsApiKey(principal, key))
                    throw notFound("api_key_not_found", `API key [${id}] does not exist or cannot be updated`);
                const result = await context.engine.updateSecurityApiKey(id, principal.username, update);
                (result.updated ? updated : noops).push(id);
            }
            catch (error) {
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
        if (!principal)
            throw securityException("authentication is required to update an API key");
        const key = context.engine.getSecurityApiKeys().find((entry) => entry.id === name);
        if (!key || !ownsApiKey(principal, key))
            throw notFound("api_key_not_found", `API key [${name}] does not exist or cannot be updated`);
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || Object.keys(body).some((field) => !["role_descriptors", "metadata", "expiration"].includes(field))) {
            throw badRequest("API key update supports [role_descriptors], [metadata], and [expiration]");
        }
        const roleDescriptors = body.role_descriptors === undefined ? undefined : asObject(body.role_descriptors);
        if (body.role_descriptors !== undefined && !roleDescriptors)
            throw badRequest("API key [role_descriptors] must be an object");
        const metadata = body.metadata === undefined ? undefined : asObject(body.metadata);
        if (body.metadata !== undefined && !metadata)
            throw badRequest("API key [metadata] must be an object");
        const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
        const expiresAt = expirationDuration === undefined ? undefined
            : expirationDuration <= 0 ? null : Date.now() + expirationDuration!;
        sendJson(response, 200, await context.engine.updateSecurityApiKey(name, principal.username, {
            ...(roleDescriptors === undefined ? {} : { roleDescriptors }),
            ...(metadata === undefined ? {} : { metadata }),
            ...(expiresAt === undefined ? {} : { expiresAt }),
        }));
        return true;
    }
    if (resource === "api_key" && parts.length === 2 && (method === "POST" || method === "PUT")) {
        if (!principal)
            throw securityException("authentication is required to create an API key");
        if (principal.authenticationType === "api_key") {
            throw securityException("API key credentials cannot create API keys", 403);
        }
        const body = asObject(await readJson(request, context.maxRequestBytes));
        if (!body || typeof body.name !== "string")
            throw badRequest("API key creation requires a name");
        const expirationDuration = body.expiration === undefined ? undefined : eqlDurationMilliseconds(body.expiration, 0);
        const expiration = expirationDuration === undefined || expirationDuration <= 0 ? undefined : Date.now() + expirationDuration!;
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
        const selectors = (value: unknown) => Array.isArray(value)
            ? value.filter((item) => typeof item === "string")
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
