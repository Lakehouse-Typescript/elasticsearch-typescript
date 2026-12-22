export class ApiError extends Error {
  readonly statusCode: number;
  readonly type: string;
  failureStore?: 'not_enabled' | 'failed';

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
      type: string;
      reason: string;
      failure_store?: 'not_enabled' | 'failed';
    };
    status: number;
  } {
    return {
      error: {
        type: this.type,
        reason: this.message,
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
