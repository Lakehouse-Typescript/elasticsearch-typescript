export interface ShardFailure {
  shard: number;
  index: string;
  node?: string;
  reason: { type: string; reason: string };
}

export class ApiError extends Error {
  readonly statusCode: number;
  readonly type: string;
  failureStore?: 'not_enabled' | 'failed';
  /** Why each shard failed, for a search that could not return a result. */
  failedShards?: ShardFailure[];

  constructor(
    statusCode: number,
    type: string,
    reason: string,
    cause?: unknown,
  ) {
    super(reason, cause === undefined ? undefined : { cause });
    this.name = 'ApiError';
    this.statusCode = statusCode;
    this.type = type;
  }

  toResponse(): {
    error: {
      root_cause: Array<{ type: string; reason: string }>;
      type: string;
      reason: string;
      phase?: 'query';
      grouped?: true;
      failed_shards?: ShardFailure[];
      failure_store?: 'not_enabled' | 'failed';
    };
    status: number;
  } {
    const causes = new Map(this.failedShards?.map(({ reason }) => [`${reason.type}\0${reason.reason}`, reason]));
    return {
      error: {
        root_cause: causes.size > 0 ? [...causes.values()] : [{ type: this.type, reason: this.message }],
        type: this.type,
        reason: this.message,
        ...(this.failedShards === undefined
          ? {}
          : { phase: 'query', grouped: true, failed_shards: this.failedShards }),
        ...(this.failureStore === undefined
          ? {}
          : { failure_store: this.failureStore }),
      },
      status: this.statusCode,
    };
  }
}

export class OidcAuthenticationError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'OidcAuthenticationError';
  }
}

export class PromQLExecutionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PromQLExecutionError';
  }
}

export class PromQLSyntaxError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PromQLSyntaxError';
  }
}

export class PromQLTimeoutError extends Error {
  constructor(message = 'query timed out') {
    super(message);
    this.name = 'PromQLTimeoutError';
  }
}

export class RemoteResolveIndexActionError extends Error {
  constructor() {
    super('remote Resolve Index transport action failed');
    this.name = 'RemoteResolveIndexActionError';
  }
}

export class SamlAuthenticationError extends Error {
  readonly statusCode: number;

  constructor(message: string, statusCode = 401, options?: ErrorOptions) {
    super(message, options);
    this.name = 'SamlAuthenticationError';
    this.statusCode = statusCode;
  }
}

export interface ShardWriteTarget {
  index: string;
  indexUuid: string;
  shardId: number;
}

export interface ShardWriteFailure extends ShardWriteTarget {
  cause: unknown;
}

export class ShardWriteBatchFlushError extends Error {
  constructor(cause: unknown, readonly failures: readonly ShardWriteFailure[] = []) {
    super('shard write batch flush failed', { cause });
    this.name = 'ShardWriteBatchFlushError';
  }
}

/** Match ApiError and optionally narrow its statusCode. */
export function isApiError<
  Value extends ApiError['statusCode'],
>(
  error: unknown, status: Value, ...others: Value[]
): error is ApiError & { readonly statusCode: Value };
export function isApiError(
  error: unknown, ...statuses: ApiError['statusCode'][]
): error is ApiError;
export function isApiError(
  error: unknown, ...statuses: ApiError['statusCode'][]
): error is ApiError {
  return error instanceof ApiError &&
    (statuses.length === 0 || statuses.includes(error.statusCode));
}
