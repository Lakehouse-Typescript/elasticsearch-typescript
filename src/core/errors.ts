export class ApiError extends Error {
  readonly statusCode: number;
  readonly type: string;
  failureStore?: "not_enabled" | "failed";

  constructor(statusCode: number, type: string, reason: string, cause?: unknown) {
    super(reason, cause === undefined ? undefined : { cause });
    this.name = "ApiError";
    this.statusCode = statusCode;
    this.type = type;
  }

  toResponse(): { error: { type: string; reason: string; failure_store?: "not_enabled" | "failed" }; status: number } {
    return {
      error: {
        type: this.type,
        reason: this.message,
        ...(this.failureStore === undefined ? {} : { failure_store: this.failureStore }),
      },
      status: this.statusCode,
    };
  }
}

export function badRequest(reason: string): ApiError {
  return new ApiError(400, "illegal_argument_exception", reason);
}

export function notFound(type: string, reason: string): ApiError {
  return new ApiError(404, type, reason);
}

export function conflict(type: string, reason: string): ApiError {
  return new ApiError(409, type, reason);
}
