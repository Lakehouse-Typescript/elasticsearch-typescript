import { ApiError } from '../error-definitions.js';
export { ApiError } from '../error-definitions.js';

export function badRequest(reason: string): ApiError {
  return new ApiError(400, "illegal_argument_exception", reason);
}

export function notFound(type: string, reason: string): ApiError {
  return new ApiError(404, type, reason);
}

export function conflict(type: string, reason: string): ApiError {
  return new ApiError(409, type, reason);
}
