import { ConfigurationError } from '../common/errors.js';
import type { ClientOptions } from '../common/types/client_options.types.js';

const MAX_TIMEOUT_MS = 300_000;
const MAX_RETRIES = 10;
const MILLISECONDS_PER_SECOND = 1000;
// IMF-fixdate and the two obsolete HTTP-date forms.
const HTTP_DATE_PATTERN =
  /^(?:[A-Za-z]{3}, \d{2} [A-Za-z]{3} \d{4} \d{2}:\d{2}:\d{2} GMT|[A-Za-z]+, \d{2}-[A-Za-z]{3}-\d{2} \d{2}:\d{2}:\d{2} GMT|[A-Za-z]{3} [A-Za-z]{3} [ \d]\d \d{2}:\d{2}:\d{2} \d{4})$/;

export class RetryPolicy {
  private constructor(
    readonly max_retries: number,
    private readonly initial_backoff_ms: number,
    private readonly max_backoff_ms: number,
    readonly attempt_timeout_ms: number,
    readonly operation_timeout_ms: number
  ) {}

  static create(options: ClientOptions): RetryPolicy {
    const retry = options.retry;
    if (retry !== undefined && (retry === null || typeof retry !== 'object')) {
      throw new ConfigurationError('Invalid retry configuration');
    }
    const max_retries = retry?.max_retries === undefined ? 2 : retry.max_retries;
    const initial_backoff_ms = RetryPolicy.timeout(retry?.initial_backoff_ms, 200);
    const max_backoff_ms = RetryPolicy.timeout(retry?.max_backoff_ms, 2000);
    this.validateMaxRetries(max_retries);
    this.validateBackoffBounds(initial_backoff_ms, max_backoff_ms);
    return new RetryPolicy(
      max_retries,
      initial_backoff_ms,
      max_backoff_ms,
      RetryPolicy.timeout(options.attempt_timeout_ms, 5000),
      RetryPolicy.timeout(options.operation_timeout_ms, 15000)
    );
  }

  private static validateMaxRetries(max_retries: number): void {
    if (!Number.isInteger(max_retries) || max_retries < 0 || max_retries > MAX_RETRIES) {
      throw new ConfigurationError('max_retries must be an integer between 0 and ' + MAX_RETRIES);
    }
  }

  private static validateBackoffBounds(initial_backoff_ms: number, max_backoff_ms: number): void {
    if (max_backoff_ms < initial_backoff_ms) {
      throw new ConfigurationError('max_backoff_ms must be greater than or equal to initial_backoff_ms');
    }
  }

  static timeout(value: number | undefined, fallback: number): number {
    if (value === undefined) {
      return fallback;
    }
    if (!Number.isInteger(value) || value < 1 || value > MAX_TIMEOUT_MS) {
      throw new ConfigurationError('Timeouts and backoffs must be between 1 and 300000 milliseconds');
    }
    return value;
  }

  delay(retries_so_far: number, random: () => number): number {
    const ceiling_ms = Math.min(this.initial_backoff_ms * 2 ** retries_so_far, this.max_backoff_ms);
    return Math.floor(random() * (ceiling_ms + 1));
  }

  static retryAfter(value: string | null, now_ms: number): number {
    if (value === null) {
      return 0;
    }
    const field = value.trim();
    if (/^\d+$/.test(field)) {
      return Math.min(Number(field) * MILLISECONDS_PER_SECOND, MAX_TIMEOUT_MS + MILLISECONDS_PER_SECOND);
    }
    if (!HTTP_DATE_PATTERN.test(field)) {
      return 0;
    }
    const date_ms = Date.parse(field.endsWith('GMT') ? field : field + ' GMT');
    return Number.isFinite(date_ms) ? Math.max(0, date_ms - now_ms) : 0;
  }

  static retryableStatus(status: number): boolean {
    return status === 408 || status === 429 || status === 500 || status === 502 ||
      status === 503 || status === 504;
  }

  static transientConnection(error: unknown): boolean {
    const code = RetryPolicy.connectionCode(error);
    switch (code) {
      case 'ECONNREFUSED':
      case 'ECONNRESET':
      case 'ECONNABORTED':
      case 'EHOSTUNREACH':
      case 'ENETUNREACH':
      case 'EPIPE':
      case 'EAI_AGAIN':
      case 'ETIMEDOUT':
      case 'UND_ERR_CONNECT_TIMEOUT':
      case 'UND_ERR_HEADERS_TIMEOUT':
      case 'UND_ERR_BODY_TIMEOUT':
      case 'UND_ERR_SOCKET':
      case 'UND_ERR_RES_CONTENT_LENGTH_MISMATCH':
        return true;
      default:
        return false;
    }
  }

  static connectionCode(error: unknown): string | undefined {
    if (error instanceof AggregateError) {
      for (const cause of error.errors as unknown[]) {
        if (RetryPolicy.transientConnection(cause)) {
          return 'ECONNREFUSED';
        }
      }
      return undefined;
    }
    if (!(error instanceof Error)) {
      return undefined;
    }
    if ('code' in error && typeof error.code === 'string') {
      return error.code;
    }
    if (error.cause instanceof Error && error.cause !== error) {
      return RetryPolicy.connectionCode(error.cause);
    }
    return undefined;
  }
}
