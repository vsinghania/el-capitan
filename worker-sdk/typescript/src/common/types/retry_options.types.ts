export interface RetryOptions {
  /** Number of retries after the initial request. Zero disables retries. */
  readonly max_retries?: number;
  readonly initial_backoff_ms?: number;
  readonly max_backoff_ms?: number;
}
