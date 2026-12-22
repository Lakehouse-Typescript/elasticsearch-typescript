import { badRequest } from "../core/errors.js";
import { INDEX_MODES, type IndexModeName, type ResolveIndexOptions } from "../core/resolve-index.js";
import { queryBooleanParameter, splitSourceFieldParameters } from "./request-parameters.js";

export function resolveRequestIndexOptions(
  url: URL,
  forbidClosed = false,
  defaults: Pick<ResolveIndexOptions, "ignoreUnavailable"> = {},
): ResolveIndexOptions {
  const allowNoIndices = queryBooleanParameter(url, "allow_no_indices", true);
  const ignoreUnavailable = queryBooleanParameter(url, "ignore_unavailable", defaults.ignoreUnavailable ?? false);
  if (url.searchParams.has("ignore_throttled")) queryBooleanParameter(url, "ignore_throttled", true);
  const rawWildcards = url.searchParams.getAll("expand_wildcards");
  const wildcardValues = splitSourceFieldParameters(rawWildcards);
  if (rawWildcards.length > 0 && wildcardValues.length === 0) {
    throw badRequest("[expand_wildcards] must contain [all], [open], [closed], [hidden], or [none]");
  }
  let expandOpen = wildcardValues.length === 0;
  let expandClosed = false;
  let expandHidden = false;
  for (const value of wildcardValues) {
    switch (value) {
      case "open": expandOpen = true; break;
      case "closed": expandClosed = true; break;
      case "hidden": expandHidden = true; break;
      case "all": expandOpen = true; expandClosed = true; expandHidden = true; break;
      case "none": expandOpen = false; expandClosed = false; expandHidden = false; break;
      default: throw badRequest("[expand_wildcards] must contain [all], [open], [closed], [hidden], or [none]");
    }
  }
  return { allowNoIndices, ignoreUnavailable, expandOpen, expandClosed, expandHidden, ...(forbidClosed ? { forbidClosed: true } : {}) };
}

export function resolveIndexQueryOptions(url: URL): ResolveIndexOptions {
  const options = resolveRequestIndexOptions(url);
  const modes = splitSourceFieldParameters(url.searchParams.getAll("mode"));
  const isIndexMode = (value: string): value is IndexModeName => INDEX_MODES.some((mode) => mode === value);
  const unsupportedMode = modes.find((mode) => !isIndexMode(mode));
  if (unsupportedMode) throw badRequest(`[mode] contains unsupported index mode [${unsupportedMode}]`);
  return { ...options, modes: modes.filter(isIndexMode) };
}
