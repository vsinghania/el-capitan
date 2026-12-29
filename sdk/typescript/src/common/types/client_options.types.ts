import type { EngineConnection } from './engine_connection.types.js';
import type { RetryOptions } from './retry_options.types.js';

export interface RetryLogger {
  debug(
    fields: Readonly<{
      completed_attempts: number;
      next_delay_ms: number;
      status?: number;
    }>,
    event: string
  ): void;
}

export interface ClientOptions extends EngineConnection {
  readonly retry?: RetryOptions;
  readonly attempt_timeout_ms?: number;
  readonly operation_timeout_ms?: number;
  readonly logger?: RetryLogger;
}
