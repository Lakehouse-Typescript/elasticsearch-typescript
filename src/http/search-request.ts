import { badRequest, parsingError } from "../core/errors.js";
import { exactIntegerValues, fieldNumberTokens, withExactQueryIntegers } from "../core/json-number-tokens.js";
import type { SearchRequest } from "../core/types.js";
import { queryBooleanParameter } from "./request-parameters.js";

const searchBodyFields = new Set([
  "_source", "aggregations", "aggs", "collapse", "docvalue_fields", "explain", "ext", "fields", "from", "highlight",
  "indices_boost", "knn", "min_score", "pit", "post_filter", "profile", "query", "rank", "rescore", "retriever",
  "runtime_mappings", "script_fields", "search_after", "seq_no_primary_term", "size", "slice", "sort", "stats",
  "stored_fields", "suggest", "terminate_after", "timeout", "track_scores", "track_total_hits", "version",
]);

function jsonTokenName(value: unknown): string {
  if (value === null) return "VALUE_NULL";
  if (Array.isArray(value)) return "START_ARRAY";
  if (typeof value === "object") return "START_OBJECT";
  if (typeof value === "string") return "VALUE_STRING";
  return typeof value === "boolean" ? `VALUE_${String(value).toUpperCase()}` : "VALUE_NUMBER";
}

/** Rejects misspelled search options, which would otherwise silently change what a search returns. */
export function assertSearchBody(body: unknown): void {
  if (body === null || typeof body !== "object" || Array.isArray(body)) {
    throw parsingError(`Expected [START_OBJECT] but found [${jsonTokenName(body)}]`);
  }
  const unknown = Object.entries(body).find(([name]) => !searchBodyFields.has(name));
  if (unknown) throw parsingError(`Unknown key for a ${jsonTokenName(unknown[1])} in [${unknown[0]}].`);
}

export function parseSearchRequest(body: unknown, url: URL): SearchRequest {
  const parsed = body !== null && typeof body === "object" && !Array.isArray(body)
    ? body as Record<string, unknown> : {};
  const request: SearchRequest = { ...parsed };
  for (const name of ["query", "post_filter", "knn", "retriever"] as const) {
    if (parsed[name] !== undefined) Object.assign(request, { [name]: withExactQueryIntegers(parsed[name]) });
  }
  if (Array.isArray(request.search_after)) {
    // Decimal strings survive JSON forwarding to a shard. The sort mapping determines how to compare them.
    const cursor = exactIntegerValues(request.search_after, fieldNumberTokens(parsed, "search_after"));
    request.search_after = cursor.map((value) => typeof value === "bigint" ? String(value) : value);
  }
  if (url.searchParams.has("q")) {
    request.query = {
      query_string: {
        query: url.searchParams.get("q") ?? "",
        default_operator: url.searchParams.get("default_operator") ?? "OR",
        ...(url.searchParams.has("df") ? { default_field: url.searchParams.get("df") } : {}),
        ...(url.searchParams.has("analyzer") ? { analyzer: url.searchParams.get("analyzer") } : {}),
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
  if (request.scroll !== undefined && request.track_total_hits === false) {
    throw badRequest("disabling [track_total_hits] is not allowed in a scroll context");
  }
  if (queryBooleanParameter(url, "rest_total_hits_as_int", false)) {
    if (request.track_total_hits !== undefined && request.track_total_hits !== true) {
      throw badRequest(`[rest_total_hits_as_int] cannot be used if the tracking of total hits is not accurate, got ${
        request.track_total_hits === false ? -1 : request.track_total_hits}`);
    }
    request.track_total_hits = true;
  }
  for (const name of ["version", "seq_no_primary_term"] as const) {
    if (request[name] === undefined && url.searchParams.has(name)) request[name] = queryBooleanParameter(url, name, false);
  }
  if (url.searchParams.has("allow_partial_search_results")) {
    const value = url.searchParams.get("allow_partial_search_results");
    if (value !== "true" && value !== "false") throw badRequest("allow_partial_search_results must be true or false");
    request.allow_partial_search_results = value === "true";
  }
  return request;
}
