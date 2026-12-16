export interface RequestOptions {
  readonly signal?: AbortSignal;
  /** Relative operation deadline in milliseconds. The earlier client limit applies. */
  readonly timeout_ms?: number;
}
