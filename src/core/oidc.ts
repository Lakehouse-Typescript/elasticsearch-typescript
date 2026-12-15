import { createHash, createHmac, createPublicKey, randomBytes, timingSafeEqual, verify, constants } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { parse as parseYaml } from "yaml";

export interface OidcRealmDefinition {
  name: string;
  order: number;
  issuer: string;
  authorizationEndpoint: URL;
  jwkSetPath: string;
  clientId: string;
  clientSecret: string;
  redirectUri: URL;
  responseType: "code" | "id_token" | "id_token token";
  requestedScopes: string[];
  signatureAlgorithm: string;
  clientAuthenticationMethod: "client_secret_basic" | "client_secret_post" | "client_secret_jwt";
  clientAuthenticationJwtAlgorithm: "HS256" | "HS384" | "HS512";
  allowedClockSkewSeconds: number;
  populateUserMetadata: boolean;
  principalClaim: string;
  groupsClaim: string;
  dnClaim: string;
  nameClaim: string;
  mailClaim: string;
  tokenEndpoint?: URL;
  userinfoEndpoint?: URL;
  endSessionEndpoint?: URL;
  postLogoutRedirectUri?: URL;
}

export interface OidcSessionData {
  realmName: string;
  idToken: string;
  endSessionEndpoint?: string;
  postLogoutRedirectUri?: string;
}

export interface OidcAuthenticationResult {
  claims: Record<string, unknown>;
  idToken: string;
  oidcSession: OidcSessionData;
}

export class OidcAuthenticationError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "OidcAuthenticationError";
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function flattenSettings(value: unknown, prefix = "", target = new Map<string, unknown>()): Map<string, unknown> {
  if (!isRecord(value)) return target;
  for (const [key, child] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (isRecord(child)) flattenSettings(child, path, target);
    else target.set(path, child);
  }
  return target;
}

function configuredString(value: unknown, setting: string, fallback?: string): string {
  if (value === undefined && fallback !== undefined) return fallback;
  if (typeof value !== "string" || value.length === 0) throw new Error(`OIDC setting [${setting}] is required`);
  return value;
}

function configuredBoolean(value: unknown, setting: string, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  if (typeof value === "boolean") return value;
  if (typeof value === "string" && ["true", "false"].includes(value.toLowerCase())) return value.toLowerCase() === "true";
  throw new Error(`OIDC setting [${setting}] must be a boolean`);
}

function configuredOrder(value: unknown, setting: string): number {
  if (value === undefined) return 2_147_483_647;
  const order = typeof value === "number" ? value
    : typeof value === "string" && /^[+-]?\d+$/u.test(value) ? Number(value)
      : Number.NaN;
  if (!Number.isInteger(order) || order < -2_147_483_648 || order > 2_147_483_647) {
    throw new Error(`OIDC setting [${setting}] must be a 32-bit integer`);
  }
  return order;
}

function configuredJwkSetPath(value: unknown, setting: string): string {
  const path = configuredString(value, setting);
  if (/^[A-Za-z][A-Za-z0-9+.-]*:\/\//u.test(path)) return configuredUrl(path, setting, true)!.toString();
  return path;
}

function configuredScopes(value: unknown, setting: string): string[] {
  if (value === undefined) return ["openid"];
  const values = typeof value === "string" ? [value]
    : Array.isArray(value) && value.every((entry) => typeof entry === "string") ? value as string[]
      : undefined;
  if (!values || values.some((entry) => entry.trim().length === 0)) throw new Error(`OIDC setting [${setting}] must be a list of scopes`);
  return [...new Set(values)];
}

function configuredUrl(value: unknown, setting: string, required: boolean): URL | undefined {
  if (value === undefined || value === "") {
    if (required) throw new Error(`OIDC setting [${setting}] is required`);
    return undefined;
  }
  if (typeof value !== "string") throw new Error(`OIDC setting [${setting}] must be a URL`);
  let url: URL;
  try {
    url = new URL(value);
  } catch (error) {
    throw new Error(`OIDC setting [${setting}] must be an absolute URL`, { cause: error });
  }
  if (!new Set(["https:", "http:"]).has(url.protocol) || url.username || url.password || url.hash) {
    throw new Error(`OIDC setting [${setting}] must be an HTTP or HTTPS URL without credentials or a fragment`);
  }
  return url;
}

function configuredDurationSeconds(value: unknown, setting: string): number {
  if (value === undefined) return 60;
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") throw new Error(`OIDC setting [${setting}] must be a duration`);
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h)?$/u.exec(value);
  if (!match) throw new Error(`OIDC setting [${setting}] must be a duration`);
  const amount = Number(match[1]);
  const multiplier = match[2] === "ms" ? 0.001 : match[2] === "m" ? 60 : match[2] === "h" ? 3_600 : 1;
  return amount * multiplier;
}

function configuredClientAuthenticationMethod(value: unknown, setting: string): OidcRealmDefinition["clientAuthenticationMethod"] {
  const method = value ?? "client_secret_basic";
  if (method === "client_secret_basic" || method === "client_secret_post" || method === "client_secret_jwt") return method;
  throw new Error(`OIDC setting [${setting}] must be [client_secret_basic], [client_secret_post], or [client_secret_jwt]`);
}

function configuredClientJwtAlgorithm(value: unknown, setting: string): OidcRealmDefinition["clientAuthenticationJwtAlgorithm"] {
  const algorithm = value ?? "HS384";
  if (algorithm === "HS256" || algorithm === "HS384" || algorithm === "HS512") return algorithm;
  throw new Error(`OIDC setting [${setting}] must be [HS256], [HS384], or [HS512]`);
}

export async function loadOidcRealms(configPath: string, secureSettings: ReadonlyMap<string, Buffer>): Promise<OidcRealmDefinition[]> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (isRecord(error) && error.code === "ENOENT") return [];
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return [];
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const flattened = flattenSettings(parsed);
  const prefix = "xpack.security.authc.realms.oidc.";
  const realmSettings = new Map<string, Map<string, unknown>>();
  for (const [key, value] of flattened) {
    if (!key.startsWith(prefix)) continue;
    const suffix = key.slice(prefix.length);
    const separator = suffix.indexOf(".");
    if (separator <= 0) continue;
    const name = suffix.slice(0, separator);
    const setting = suffix.slice(separator + 1);
    const settings = realmSettings.get(name) ?? new Map<string, unknown>();
    settings.set(setting, value);
    realmSettings.set(name, settings);
  }

  const realms: OidcRealmDefinition[] = [];
  for (const [name, settings] of realmSettings) {
    const configuredType = settings.get("type");
    if (configuredType !== undefined && configuredType !== "oidc") continue;
    const get = (setting: string): unknown => settings.get(setting);
    const realmKey = `${prefix}${name}.`;
    const clientSecret = secureSettings.get(`${realmKey}rp.client_secret`)?.toString("utf8");
    if (!clientSecret) throw new Error(`OIDC secure setting [${realmKey}rp.client_secret] is required`);
    const responseType = configuredString(get("rp.response_type"), `${realmKey}rp.response_type`);
    if (responseType !== "code" && responseType !== "id_token" && responseType !== "id_token token") {
      throw new Error(`OIDC setting [${realmKey}rp.response_type] is not supported`);
    }
    const jwkSetPath = configuredJwkSetPath(get("op.jwkset_path"), `${realmKey}op.jwkset_path`);
    const signatureAlgorithm = configuredString(get("rp.signature_algorithm"), `${realmKey}rp.signature_algorithm`, "RS256");
    if (!/^(?:HS|RS|PS|ES)(?:256|384|512)$/u.test(signatureAlgorithm)) {
      throw new Error(`OIDC setting [${realmKey}rp.signature_algorithm] is not supported`);
    }
    const clientAuthenticationMethod = configuredClientAuthenticationMethod(get("rp.client_auth_method"), `${realmKey}rp.client_auth_method`);
    const clientAuthenticationJwtAlgorithm = configuredClientJwtAlgorithm(
      get("rp.client_auth_jwt_signature_algorithm"),
      `${realmKey}rp.client_auth_jwt_signature_algorithm`,
    );
    const issuer = configuredString(get("op.issuer"), `${realmKey}op.issuer`);
    const scopes = configuredScopes(get("rp.requested_scopes"), `${realmKey}rp.requested_scopes`);
    if (!scopes.includes("openid")) scopes.push("openid");
    const postLogoutRedirectUri = configuredUrl(get("rp.post_logout_redirect_uri"), `${realmKey}rp.post_logout_redirect_uri`, false);
    const tokenEndpoint = configuredUrl(get("op.token_endpoint"), `${realmKey}op.token_endpoint`, responseType === "code");
    realms.push({
      name,
      order: configuredOrder(get("order"), `${realmKey}order`),
      issuer,
      authorizationEndpoint: configuredUrl(get("op.authorization_endpoint"), `${realmKey}op.authorization_endpoint`, true)!,
      jwkSetPath,
      clientId: configuredString(get("rp.client_id"), `${realmKey}rp.client_id`),
      clientSecret,
      redirectUri: configuredUrl(get("rp.redirect_uri"), `${realmKey}rp.redirect_uri`, true)!,
      responseType,
      requestedScopes: scopes,
      signatureAlgorithm,
      clientAuthenticationMethod,
      clientAuthenticationJwtAlgorithm,
      allowedClockSkewSeconds: configuredDurationSeconds(get("allowed_clock_skew"), `${realmKey}allowed_clock_skew`),
      populateUserMetadata: configuredBoolean(get("populate_user_metadata"), `${realmKey}populate_user_metadata`, true),
      principalClaim: configuredString(get("claims.principal"), `${realmKey}claims.principal`, "sub"),
      groupsClaim: configuredString(get("claims.groups"), `${realmKey}claims.groups`, "groups"),
      dnClaim: configuredString(get("claims.dn"), `${realmKey}claims.dn`, "dn"),
      nameClaim: configuredString(get("claims.name"), `${realmKey}claims.name`, "name"),
      mailClaim: configuredString(get("claims.mail"), `${realmKey}claims.mail`, "email"),
      ...(tokenEndpoint ? { tokenEndpoint } : {}),
      ...(configuredUrl(get("op.userinfo_endpoint"), `${realmKey}op.userinfo_endpoint`, false)
        ? { userinfoEndpoint: configuredUrl(get("op.userinfo_endpoint"), `${realmKey}op.userinfo_endpoint`, false)! }
        : {}),
      ...(configuredUrl(get("op.endsession_endpoint"), `${realmKey}op.endsession_endpoint`, false)
        ? { endSessionEndpoint: configuredUrl(get("op.endsession_endpoint"), `${realmKey}op.endsession_endpoint`, false)! }
        : {}),
      ...(postLogoutRedirectUri ? { postLogoutRedirectUri } : {}),
    });
  }
  return realms.sort((left, right) => left.order - right.order || left.name.localeCompare(right.name));
}

export function selectOidcRealm(
  realms: readonly OidcRealmDefinition[],
  selection: { realm?: unknown; issuer?: unknown },
): OidcRealmDefinition {
  if (typeof selection.issuer === "string" && selection.issuer.length > 0) {
    const matches = realms.filter((realm) => realm.issuer === selection.issuer);
    if (matches.length === 1) return matches[0]!;
    if (matches.length > 1) throw new OidcAuthenticationError(`Found multiple OpenID Connect realms with issuer [${selection.issuer}]`);
    throw new OidcAuthenticationError(`Cannot find OpenID Connect realm with issuer [${selection.issuer}]`);
  }
  if (typeof selection.realm === "string" && selection.realm.length > 0) {
    const realm = realms.find((entry) => entry.name === selection.realm);
    if (realm) return realm;
    throw new OidcAuthenticationError(`Cannot find OpenID Connect realm with name [${selection.realm}]`);
  }
  throw new OidcAuthenticationError("OpenID Connect realm must be selected with [realm] or [iss]");
}

export function prepareOidcAuthentication(
  realm: OidcRealmDefinition,
  input: { state?: string; nonce?: string; loginHint?: string },
): { redirect: string; state: string; nonce: string; realm: string } {
  const state = input.state ?? randomBytes(32).toString("base64url");
  const nonce = input.nonce ?? randomBytes(32).toString("base64url");
  const redirect = new URL(realm.authorizationEndpoint);
  redirect.searchParams.set("response_type", realm.responseType);
  redirect.searchParams.set("scope", realm.requestedScopes.join(" "));
  redirect.searchParams.set("client_id", realm.clientId);
  redirect.searchParams.set("redirect_uri", realm.redirectUri.toString());
  redirect.searchParams.set("state", state);
  redirect.searchParams.set("nonce", nonce);
  if (input.loginHint) redirect.searchParams.set("login_hint", input.loginHint);
  return { redirect: redirect.toString(), state, nonce, realm: realm.name };
}

async function responseJson(response: Response, operation: string): Promise<Record<string, unknown>> {
  const body = await response.text();
  if (body.length > 1024 * 1024) throw new OidcAuthenticationError(`OpenID Connect ${operation} response is too large`);
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch (error) {
    throw new OidcAuthenticationError(`OpenID Connect ${operation} response is not valid JSON`, { cause: error });
  }
  if (!response.ok) {
    const detail = isRecord(parsed) && typeof parsed.error_description === "string" ? parsed.error_description
      : isRecord(parsed) && typeof parsed.error === "string" ? parsed.error
        : `HTTP ${response.status}`;
    throw new OidcAuthenticationError(`OpenID Connect ${operation} failed: ${detail}`);
  }
  if (!isRecord(parsed)) throw new OidcAuthenticationError(`OpenID Connect ${operation} response must be a JSON object`);
  return parsed;
}

async function fetchJson(url: URL, operation: string, options: RequestInit = {}): Promise<Record<string, unknown>> {
  let response: Response;
  try {
    response = await fetch(url, { ...options, redirect: "error", signal: options.signal ?? AbortSignal.timeout(5_000) });
  } catch (error) {
    throw new OidcAuthenticationError(`OpenID Connect ${operation} request failed`, { cause: error });
  }
  return responseJson(response, operation);
}

async function readJwkSet(realm: OidcRealmDefinition, configPath: string): Promise<Array<Record<string, unknown>>> {
  let value: unknown;
  if (/^https?:\/\//iu.test(realm.jwkSetPath)) {
    value = await fetchJson(new URL(realm.jwkSetPath), "JWK set");
  } else {
    const file = await readFile(resolve(configPath, realm.jwkSetPath), "utf8");
    try {
      value = JSON.parse(file);
    } catch (error) {
      throw new OidcAuthenticationError("OpenID Connect JWK set file is not valid JSON", { cause: error });
    }
  }
  if (!isRecord(value) || !Array.isArray(value.keys) || value.keys.some((key) => !isRecord(key))) {
    throw new OidcAuthenticationError("OpenID Connect JWK set must contain a [keys] array");
  }
  return value.keys as Array<Record<string, unknown>>;
}

function base64UrlBytes(value: string): Buffer {
  if (!/^[A-Za-z0-9_-]*$/u.test(value)) throw new OidcAuthenticationError("OpenID Connect token contains invalid base64url data");
  return Buffer.from(value, "base64url");
}

function decodeJwt(value: string): { header: Record<string, unknown>; claims: Record<string, unknown>; signingInput: string; signature: Buffer } {
  const parts = value.split(".");
  if (parts.length !== 3) throw new OidcAuthenticationError("OpenID Connect ID Token must be a signed JWT");
  try {
    const header = JSON.parse(base64UrlBytes(parts[0]!).toString("utf8"));
    const claims = JSON.parse(base64UrlBytes(parts[1]!).toString("utf8"));
    if (!isRecord(header) || !isRecord(claims)) throw new Error("JWT header and claims must be objects");
    return { header, claims, signingInput: `${parts[0]}.${parts[1]}`, signature: base64UrlBytes(parts[2]!) };
  } catch (error) {
    if (error instanceof OidcAuthenticationError) throw error;
    throw new OidcAuthenticationError("OpenID Connect ID Token is malformed", { cause: error });
  }
}

function algorithmHash(algorithm: string): "sha256" | "sha384" | "sha512" | undefined {
  if (algorithm.endsWith("256")) return "sha256";
  if (algorithm.endsWith("384")) return "sha384";
  if (algorithm.endsWith("512")) return "sha512";
  return undefined;
}

function derLength(length: number): Buffer {
  if (length < 0x80) return Buffer.from([length]);
  const bytes: number[] = [];
  for (let remaining = length; remaining > 0; remaining = Math.floor(remaining / 256)) bytes.unshift(remaining & 0xff);
  return Buffer.from([0x80 | bytes.length, ...bytes]);
}

function derInteger(bytes: Buffer): Buffer {
  let value = bytes;
  while (value.length > 1 && value[0] === 0) value = value.subarray(1);
  if ((value[0]! & 0x80) !== 0) value = Buffer.concat([Buffer.from([0]), value]);
  return Buffer.concat([Buffer.from([0x02]), derLength(value.length), value]);
}

function ecdsaSignatureDer(signature: Buffer, width: number): Buffer {
  if (signature.length !== width * 2) throw new OidcAuthenticationError("OpenID Connect ID Token has an invalid ECDSA signature length");
  const r = derInteger(signature.subarray(0, width));
  const s = derInteger(signature.subarray(width));
  const content = Buffer.concat([r, s]);
  return Buffer.concat([Buffer.from([0x30]), derLength(content.length), content]);
}

function verifyIdTokenSignature(
  realm: OidcRealmDefinition,
  header: Record<string, unknown>,
  signingInput: string,
  signature: Buffer,
  jwks: Array<Record<string, unknown>>,
): boolean {
  const algorithm = header.alg;
  if (typeof algorithm !== "string" || algorithm !== realm.signatureAlgorithm) {
    throw new OidcAuthenticationError(`OpenID Connect ID Token must use configured signature algorithm [${realm.signatureAlgorithm}]`);
  }
  const hash = algorithmHash(algorithm);
  if (!hash) throw new OidcAuthenticationError(`OpenID Connect signature algorithm [${algorithm}] is not supported`);
  if (algorithm.startsWith("HS")) {
    const expected = createHmac(hash, realm.clientSecret).update(signingInput).digest();
    return expected.length === signature.length && timingSafeEqual(expected, signature);
  }
  if (header.kid !== undefined && typeof header.kid !== "string") {
    throw new OidcAuthenticationError("OpenID Connect ID Token [kid] header must be a string");
  }
  const candidates = jwks.filter((key) => (header.kid === undefined || key.kid === header.kid)
    && (key.use === undefined || key.use === "sig")
    && (key.key_ops === undefined || (Array.isArray(key.key_ops) && key.key_ops.includes("verify")))
    && (key.alg === undefined || key.alg === algorithm));
  if (candidates.length !== 1) throw new OidcAuthenticationError("OpenID Connect ID Token signing key was not found in the JWK set");
  const jwk = candidates[0]!;
  let key: ReturnType<typeof createPublicKey>;
  try {
    key = createPublicKey({ key: jwk as unknown as import("node:crypto").JsonWebKey, format: "jwk" });
  } catch (error) {
    throw new OidcAuthenticationError("OpenID Connect ID Token signing key is invalid", { cause: error });
  }
  let signatureForVerify = signature;
  const options: { key: ReturnType<typeof createPublicKey>; padding?: number; saltLength?: number } = { key };
  if (algorithm.startsWith("PS")) {
    options.padding = constants.RSA_PKCS1_PSS_PADDING;
    options.saltLength = Number(algorithm.slice(2)) / 8;
  } else if (algorithm.startsWith("ES")) {
    const width = algorithm === "ES256" ? 32 : algorithm === "ES384" ? 48 : 66;
    signatureForVerify = ecdsaSignatureDer(signature, width);
  } else if (!algorithm.startsWith("RS")) {
    throw new OidcAuthenticationError(`OpenID Connect signature algorithm [${algorithm}] is not supported`);
  }
  return verify(hash, Buffer.from(signingInput, "utf8"), options, signatureForVerify);
}

function claimsFromCallback(redirectUri: URL): URLSearchParams {
  const params = new URLSearchParams(redirectUri.search);
  if (redirectUri.hash.length > 1) {
    const fragment = new URLSearchParams(redirectUri.hash.slice(1));
    for (const [key, value] of fragment) params.append(key, value);
  }
  for (const key of new Set(params.keys())) {
    if (params.getAll(key).length > 1) throw new OidcAuthenticationError(`OpenID Connect response contains duplicate [${key}] values`);
  }
  return params;
}

function claimMatchesAccessTokenHash(idToken: string, accessToken: string, algorithm: string, claim: unknown): boolean {
  const hash = algorithmHash(algorithm);
  if (!hash || typeof claim !== "string") return false;
  const digest = createHash(hash).update(accessToken).digest();
  const expected = digest.subarray(0, digest.length / 2).toString("base64url");
  return expected === claim;
}

function validateIdToken(
  realm: OidcRealmDefinition,
  idToken: string,
  expectedNonce: string,
  jwks: Array<Record<string, unknown>>,
  accessToken?: string,
): Record<string, unknown> {
  const { header, claims, signingInput, signature } = decodeJwt(idToken);
  if (!verifyIdTokenSignature(realm, header, signingInput, signature, jwks)) {
    throw new OidcAuthenticationError("Failed to parse or validate the OpenID Connect ID Token signature");
  }
  const now = Math.floor(Date.now() / 1000);
  const skew = realm.allowedClockSkewSeconds;
  if (claims.iss !== realm.issuer) throw new OidcAuthenticationError("OpenID Connect ID Token issuer does not match the configured issuer");
  const audiences = typeof claims.aud === "string" ? [claims.aud]
    : Array.isArray(claims.aud) && claims.aud.every((audience) => typeof audience === "string") ? claims.aud as string[]
      : [];
  if (!audiences.includes(realm.clientId)) throw new OidcAuthenticationError("OpenID Connect ID Token audience does not include the configured client ID");
  if ((claims.azp !== undefined && claims.azp !== realm.clientId) || (audiences.length > 1 && claims.azp !== realm.clientId)) {
    throw new OidcAuthenticationError("OpenID Connect ID Token [azp] does not match the configured client ID");
  }
  if (typeof claims.exp !== "number" || !Number.isFinite(claims.exp) || claims.exp + skew <= now) throw new OidcAuthenticationError("OpenID Connect ID Token is expired");
  if (typeof claims.iat !== "number" || !Number.isFinite(claims.iat) || claims.iat - skew > now) throw new OidcAuthenticationError("OpenID Connect ID Token was issued in the future");
  if (claims.nbf !== undefined && (typeof claims.nbf !== "number" || !Number.isFinite(claims.nbf) || claims.nbf - skew > now)) {
    throw new OidcAuthenticationError("OpenID Connect ID Token is not yet valid");
  }
  if (typeof claims.sub !== "string" || claims.sub.length === 0) throw new OidcAuthenticationError("OpenID Connect ID Token has no subject");
  if (claims.nonce !== expectedNonce) throw new OidcAuthenticationError("OpenID Connect ID Token nonce does not match the authentication request");
  if (accessToken !== undefined && claims.at_hash !== undefined
    && !claimMatchesAccessTokenHash(idToken, accessToken, String(header.alg), claims.at_hash)) {
    throw new OidcAuthenticationError("Failed to verify the OpenID Connect access token hash");
  }
  if (accessToken !== undefined && realm.responseType === "id_token token" && claims.at_hash === undefined) {
    throw new OidcAuthenticationError("OpenID Connect ID Token does not contain the required [at_hash] claim");
  }
  return claims;
}

function clientSecretJwt(realm: OidcRealmDefinition, tokenEndpoint: URL): string {
  const now = Math.floor(Date.now() / 1000);
  const header = Buffer.from(JSON.stringify({ alg: realm.clientAuthenticationJwtAlgorithm, typ: "JWT" })).toString("base64url");
  const claims = Buffer.from(JSON.stringify({
    iss: realm.clientId,
    sub: realm.clientId,
    aud: tokenEndpoint.toString(),
    iat: now,
    exp: now + 60,
    jti: randomBytes(16).toString("base64url"),
  })).toString("base64url");
  const input = `${header}.${claims}`;
  const hash = algorithmHash(realm.clientAuthenticationJwtAlgorithm)!;
  return `${input}.${createHmac(hash, realm.clientSecret).update(input).digest("base64url")}`;
}

async function exchangeAuthorizationCode(realm: OidcRealmDefinition, code: string): Promise<Record<string, unknown>> {
  const tokenEndpoint = realm.tokenEndpoint;
  if (!tokenEndpoint) throw new OidcAuthenticationError("OpenID Connect realm has no token endpoint configured for authorization code flow");
  const form = new URLSearchParams({ grant_type: "authorization_code", code, redirect_uri: realm.redirectUri.toString() });
  const headers: Record<string, string> = { "content-type": "application/x-www-form-urlencoded" };
  if (realm.clientAuthenticationMethod === "client_secret_basic") {
    const formEncode = (value: string): string => new URLSearchParams([["value", value]]).toString().slice("value=".length);
    headers.authorization = `Basic ${Buffer.from(`${formEncode(realm.clientId)}:${formEncode(realm.clientSecret)}`).toString("base64")}`;
  } else if (realm.clientAuthenticationMethod === "client_secret_post") {
    form.set("client_id", realm.clientId);
    form.set("client_secret", realm.clientSecret);
  } else {
    form.set("client_id", realm.clientId);
    form.set("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer");
    form.set("client_assertion", clientSecretJwt(realm, tokenEndpoint));
  }
  return fetchJson(tokenEndpoint, "token exchange", { method: "POST", headers, body: form.toString() });
}

function getClaim(claims: Record<string, unknown>, path: string): unknown {
  let current: unknown = claims;
  for (const component of path.split(".")) {
    if (!isRecord(current)) return undefined;
    current = current[component];
  }
  return current;
}

function metadataClaimValue(value: unknown): boolean {
  return typeof value === "string" || typeof value === "boolean" || typeof value === "number"
    || (Array.isArray(value) && value.every((entry) => typeof entry === "string" || typeof entry === "boolean" || typeof entry === "number"));
}

export function oidcUserFromClaims(realm: OidcRealmDefinition, claims: Record<string, unknown>): {
  username: string;
  full_name: string | null;
  email: string | null;
  roles: string[];
  groups: string[];
  dn?: string;
  metadata: Record<string, unknown>;
} {
  const principal = getClaim(claims, realm.principalClaim);
  if (typeof principal !== "string" || principal.length === 0) {
    throw new OidcAuthenticationError(`OIDC principal claim [${realm.principalClaim}] was not found`);
  }
  const groupClaim = getClaim(claims, realm.groupsClaim);
  const groups = typeof groupClaim === "string" ? [groupClaim]
    : Array.isArray(groupClaim) ? groupClaim.filter((entry): entry is string => typeof entry === "string")
      : [];
  const fullName = getClaim(claims, realm.nameClaim);
  const email = getClaim(claims, realm.mailClaim);
  const metadata = realm.populateUserMetadata
    ? Object.fromEntries(Object.entries(claims)
      .filter(([key, value]) => key !== "id_token_hint" && metadataClaimValue(value))
      .map(([key, value]) => [`oidc(${key})`, value]))
    : {};
  const dn = getClaim(claims, realm.dnClaim);
  if (typeof dn === "string") metadata["oidc(dn)"] = dn;
  return {
    username: principal,
    full_name: typeof fullName === "string" ? fullName : null,
    email: typeof email === "string" ? email : null,
    roles: [],
    groups,
    ...(typeof dn === "string" ? { dn } : {}),
    metadata,
  };
}

export async function authenticateOidcResponse(
  realm: OidcRealmDefinition,
  input: { redirectUri: string; state: string; nonce: string },
  configPath: string,
): Promise<OidcAuthenticationResult> {
  let redirectUri: URL;
  try {
    redirectUri = new URL(input.redirectUri);
  } catch (error) {
    throw new OidcAuthenticationError("OpenID Connect [redirect_uri] must be an absolute URL", { cause: error });
  }
  if (redirectUri.origin !== realm.redirectUri.origin || redirectUri.pathname !== realm.redirectUri.pathname) {
    throw new OidcAuthenticationError("OpenID Connect [redirect_uri] does not match the configured redirect URI");
  }
  const parameters = claimsFromCallback(redirectUri);
  if (parameters.has("error")) {
    throw new OidcAuthenticationError(`OpenID Connect Provider response indicates authentication failure [${parameters.get("error")}].`);
  }
  if (parameters.has("iss") && parameters.get("iss") !== realm.issuer) {
    throw new OidcAuthenticationError("OpenID Connect response issuer does not match the configured issuer");
  }
  if (parameters.get("state") !== input.state) throw new OidcAuthenticationError("OpenID Connect response state does not match the authentication request");

  let idToken: string | undefined;
  let accessToken: string | undefined;
  if (realm.responseType === "code") {
    const code = parameters.get("code");
    if (!code) throw new OidcAuthenticationError("OpenID Connect response is missing an authorization code");
    const tokenResponse = await exchangeAuthorizationCode(realm, code);
    idToken = typeof tokenResponse.id_token === "string" ? tokenResponse.id_token : undefined;
    accessToken = typeof tokenResponse.access_token === "string" ? tokenResponse.access_token : undefined;
  } else {
    idToken = parameters.get("id_token") ?? undefined;
    accessToken = parameters.get("access_token") ?? undefined;
  }
  if (!idToken) throw new OidcAuthenticationError("OpenID Connect response is missing an ID Token");
  const jwks = await readJwkSet(realm, configPath);
  let claims = validateIdToken(realm, idToken, input.nonce, jwks, accessToken);
  if (accessToken && realm.userinfoEndpoint) {
    const userinfo = await fetchJson(realm.userinfoEndpoint, "userinfo", { headers: { authorization: `Bearer ${accessToken}` } });
    if (userinfo.sub !== claims.sub) throw new OidcAuthenticationError("OpenID Connect UserInfo subject does not match the ID Token subject");
    claims = { ...claims, ...userinfo };
  }
  return {
    claims: { ...claims, id_token_hint: idToken },
    idToken,
    oidcSession: {
      realmName: realm.name,
      idToken,
      ...(realm.endSessionEndpoint ? { endSessionEndpoint: realm.endSessionEndpoint.toString() } : {}),
      ...(realm.postLogoutRedirectUri ? { postLogoutRedirectUri: realm.postLogoutRedirectUri.toString() } : {}),
    },
  };
}

export function buildOidcLogoutRedirect(session: OidcSessionData): string | null {
  if (!session.endSessionEndpoint) return null;
  const redirect = new URL(session.endSessionEndpoint);
  redirect.searchParams.set("id_token_hint", session.idToken);
  if (session.postLogoutRedirectUri) redirect.searchParams.set("post_logout_redirect_uri", session.postLogoutRedirectUri);
  redirect.searchParams.set("state", randomBytes(32).toString("base64url"));
  return redirect.toString();
}
