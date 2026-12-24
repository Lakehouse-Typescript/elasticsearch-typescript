import { ApiError } from '../error-definitions.js';
export { ApiError } from '../error-definitions.js';

export function badRequest(reason: string): ApiError {
  return new ApiError(400, "illegal_argument_exception", reason);
}

/** A request body that is valid JSON but not a valid request. */
export function parsingError(reason: string): ApiError {
  return new ApiError(400, "parsing_exception", reason);
}

export function notFound(type: string, reason: string): ApiError {
  return new ApiError(404, type, reason);
}

/** Elasticsearch reports an existing resource as a bad request, not as a version conflict. */
export function alreadyExists(reason: string): ApiError {
  return new ApiError(400, "resource_already_exists_exception", reason);
}

export function conflict(type: string, reason: string): ApiError {
  return new ApiError(409, type, reason);
}
