import { badRequest } from "../core/errors.js";
import type { SearchRequest } from "../core/types.js";
import { queryBooleanParameter } from "./request-parameters.js";

export function parseSearchRequest(body: unknown, url: URL): SearchRequest {
  const parsed = body !== null && typeof body === "object" && !Array.isArray(body)
    ? body as Record<string, unknown> : {};
  const request: SearchRequest = { ...parsed };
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
