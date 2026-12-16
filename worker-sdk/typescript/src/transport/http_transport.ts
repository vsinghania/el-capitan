import {
  APIError, ConfigurationError, ProtocolError, RequestCancelledError, RequestTimeoutError,
  RequestValidationError, TransportError
} from '../common/errors.js';
import type { RequestDiagnostics } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { HttpResponseBody, InvalidResponse, InterruptedBody } from './http_response_body.js';
import { EngineCredentials } from './engine_credentials.js';
import type { EngineConnection } from './engine_credentials.js';
import type { HttpRequest, HttpTransportInterface } from './http_transport_interface.js';
import { RetryPolicy } from './retry_policy.js';
import type { ClientOptions, RetryLogger } from '../common/types/client_options.types.js';

interface Runtime {
  readonly fetch: typeof fetch;
  readonly monotonic_now_ms: () => number;
  readonly wall_now_ms: () => number;
  readonly random: () => number;
}

interface Snapshot<Result> {
  readonly url: string;
  readonly request: HttpRequest<Result>;
  readonly init: RequestInit;
}

interface RequestBudget {
  readonly caller_signal: AbortSignal | undefined;
  readonly signal: AbortSignal;
  readonly deadline_ms: number;
}

type Failure = {
  readonly retryable: boolean;
  readonly ambiguous: boolean;
} & (
  | { readonly kind: 'timeout' | 'transport' | 'protocol'; readonly status?: number }
  | {
      readonly kind: 'api';
      readonly status: number;
      readonly code?: string;
      readonly retry_after_ms: number;
    }
);

const MAX_ERROR_RESPONSE_BYTES = 4096;

type Attempt<Result> = { readonly result: Result } | Failure;

export class HttpTransport implements HttpTransportInterface {
  readonly #api_key: string;
  private readonly endpoint: string;

  private constructor(
    connection: EngineConnection,
    private readonly policy: RetryPolicy,
    private readonly logger: RetryLogger | undefined,
    private readonly runtime: Runtime
  ) {
    this.endpoint = connection.endpoint;
    this.#api_key = connection.api_key;
  }

  static create(
    options: ClientOptions,
    runtime: Runtime = {
      fetch: globalThis.fetch,
      monotonic_now_ms: () => performance.now(),
      wall_now_ms: Date.now,
      random: Math.random
    }
  ): HttpTransport {
    HttpTransport.validateClientOptions(options);
    const connection = {
      endpoint: EngineCredentials.validate(options.endpoint),
      api_key: options.api_key
    };
    return new HttpTransport(connection, RetryPolicy.create(options), options.logger, runtime);
  }

  private static validateClientOptions(options: ClientOptions): void {
    if (options === null || typeof options !== 'object') {
      throw new ConfigurationError('Client options are required');
    }
    EngineCredentials.validateKey(options.api_key);
    if (options.logger !== undefined && typeof options.logger?.debug !== 'function') {
      throw new ConfigurationError('The logger must expose a debug method');
    }
  }

  async execute<Result>(prepare: () => HttpRequest<Result>, options: RequestOptions = {}): Promise<Result> {
    const start_ms = this.runtime.monotonic_now_ms();
    const caller_signal = options?.signal;
    const deadline_ms = start_ms + this.resolveRequestTimeoutMs(options, caller_signal);
    const operation_controller = new AbortController();
    const budget_timer = setTimeout(
      () => operation_controller.abort(),
      Math.max(0, Math.ceil(deadline_ms - this.runtime.monotonic_now_ms()))
    );
    const signal = caller_signal === undefined ? operation_controller.signal : AbortSignal.any([caller_signal, operation_controller.signal]);
    try {
      this.checkDeadline(caller_signal, deadline_ms, { attempts: 0, outcome_unknown: false });
      const snapshot = this.snapshotRequest(prepare());
      return await this.executePreparedRequest(snapshot, { caller_signal, signal, deadline_ms });
    } finally {
      clearTimeout(budget_timer);
    }
  }

  private resolveRequestTimeoutMs(options: RequestOptions, caller_signal: AbortSignal | undefined): number {
    try {
      if (options === null || typeof options !== 'object' || (caller_signal !== undefined && !(caller_signal instanceof AbortSignal))) {
        throw new TypeError('Invalid request options');
      }
      const timeout_ms = RetryPolicy.timeout(options.timeout_ms, this.policy.operation_timeout_ms);
      return Math.min(timeout_ms, this.policy.operation_timeout_ms);
    } catch {
      throw new RequestValidationError('Invalid request options');
    }
  }

  private async executePreparedRequest<Result>(snapshot: Snapshot<Result>, budget: RequestBudget): Promise<Result> {
    let attempts = 0;
    let outcome_unknown = false;
    const mutation = snapshot.request.method !== 'GET';
    for (;;) {
      this.checkDeadline(budget.caller_signal, budget.deadline_ms, { attempts, outcome_unknown });
      attempts++;
      const attempt = await this.sendHttpRequestAttempt(snapshot, budget);
      if (mutation && ('result' in attempt || attempt.ambiguous)) {
        outcome_unknown = true;
      }
      const diagnostics = { attempts, outcome_unknown };
      this.checkDeadline(budget.caller_signal, budget.deadline_ms, diagnostics);
      if ('result' in attempt) {
        return attempt.result;
      }

      const failure = this.createRequestError(attempt, diagnostics);
      if (!this.canRetry(snapshot.request, attempt, attempts)) {
        throw failure;
      }
      const delay_ms = this.calculateRetryDelayMs(attempt, attempts);
      if (delay_ms >= budget.deadline_ms - this.runtime.monotonic_now_ms()) {
        throw failure;
      }
      this.logRetry(attempts, delay_ms, attempt.status);
      await HttpTransport.delay(delay_ms, budget.signal);
    }
  }

  private canRetry(request: HttpRequest<unknown>, failure: Failure, attempts: number): boolean {
    return request.replay !== 'never' && failure.retryable && attempts <= this.policy.max_retries;
  }

  private calculateRetryDelayMs(failure: Failure, attempts: number): number {
    const jitter_ms = this.policy.delay(attempts - 1, this.runtime.random);
    return Math.max(jitter_ms, failure.kind === 'api' ? failure.retry_after_ms : 0);
  }

  private snapshotRequest<Result>(request: HttpRequest<Result>): Snapshot<Result> {
    const headers = new Headers({ Accept: 'application/json', Authorization: 'Bearer ' + this.#api_key });
    if (request.body !== undefined) {
      headers.set('Content-Type', 'application/json');
    }
    if (request.idempotency_key !== undefined) {
      headers.set('Idempotency-Key', request.idempotency_key);
    }
    if (request.correlation_id !== undefined) {
      headers.set('X-Correlation-ID', request.correlation_id);
    }
    const init: RequestInit = { method: request.method, headers, redirect: 'manual' };
    if (request.body !== undefined) {
      init.body = request.body;
    }
    return { url: this.endpoint + request.path, request, init };
  }

  private async sendHttpRequestAttempt<Result>(
    snapshot: Snapshot<Result>,
    budget: RequestBudget
  ): Promise<Attempt<Result>> {
    const attempt_controller = new AbortController();
    const attempt_ms = Math.min(this.policy.attempt_timeout_ms, budget.deadline_ms - this.runtime.monotonic_now_ms());
    const attempt_deadline_ms = this.runtime.monotonic_now_ms() + attempt_ms;
    const timer = setTimeout(() => attempt_controller.abort(), Math.max(0, Math.ceil(attempt_ms)));
    const attempt_signal = AbortSignal.any([budget.signal, attempt_controller.signal]);
    let response: Response | undefined;
    let success = false;
    try {
      response = await this.runtime.fetch(snapshot.url, { ...snapshot.init, signal: attempt_signal });
      success = snapshot.request.success_statuses.includes(response.status);
      if (!success) {
        return await this.readFailure(response);
      }
      const json = await HttpResponseBody.readJson(response, snapshot.request.max_response_bytes);
      const result = this.decodeSuccess(snapshot.request, response.status, json);
      if (attempt_signal.aborted || this.runtime.monotonic_now_ms() >= attempt_deadline_ms) {
        return { kind: 'timeout', retryable: true, ambiguous: true };
      }
      return { result };
    } catch (error) {
      return this.classifyAttemptFailure(
        error,
        {
          aborted: attempt_signal.aborted,
          operation_aborted: budget.signal.aborted,
          received_response: response !== undefined,
          success
        }
      );
    } finally {
      clearTimeout(timer);
    }
  }

  private decodeSuccess<Result>(
    request: HttpRequest<Result>,
    status: number,
    json: JSONValue
  ): Result {
    try {
      return request.decode(status, json);
    } catch {
      throw new InvalidResponse('Response did not match the API contract');
    }
  }

  private classifyAttemptFailure(
    error: unknown,
    state: {
      aborted: boolean;
      operation_aborted: boolean;
      received_response: boolean;
      success: boolean;
    }
  ): Failure {
    if (state.aborted) {
      return {
        kind: 'timeout',
        retryable: !state.operation_aborted,
        ambiguous: true
      };
    }
    if (state.received_response && this.isMalformedResponseError(error)) {
      return { kind: 'protocol', retryable: false, ambiguous: state.success };
    }
    return {
      kind: 'transport',
      retryable: error instanceof InterruptedBody || RetryPolicy.transientConnection(error),
      ambiguous: true
    };
  }

  private isMalformedResponseError(error: unknown): boolean {
    return error instanceof InvalidResponse || error instanceof SyntaxError || error instanceof RangeError;
  }

  private async readFailure(response: Response): Promise<Failure> {
    const status = response.status;
    const retryable = RetryPolicy.retryableStatus(status);
    if (status >= 200 && status < 400) {
      await HttpResponseBody.discard(response.body);
      return {
        kind: 'protocol',
        retryable: false,
        ambiguous: status < 300,
        status
      };
    }
    let code: string | undefined;
    try {
      const json = await HttpResponseBody.readJson(response, MAX_ERROR_RESPONSE_BYTES);
      const envelope = ProtocolValidator.decode<{ error: { code: string } }>(
        { $ref: '#/components/schemas/Error' },
        json
      );
      code = this.sanitizeErrorCode(envelope.error.code);
    } catch {
      // Proxies can supply empty or non-JSON errors. The HTTP status remains authoritative.
    }
    const retry_after_ms = RetryPolicy.retryAfter(response.headers.get('retry-after'), this.runtime.wall_now_ms());
    const failure: Failure = {
      kind: 'api',
      retryable,
      ambiguous: status === 408 || status >= 500,
      status,
      retry_after_ms
    };
    return code === undefined ? failure : { ...failure, code };
  }

  private sanitizeErrorCode(value: string): string | undefined {
    const code = value.replaceAll(this.#api_key, '[redacted]');
    return /^[a-zA-Z0-9_-]{1,128}$/.test(code) || code === '[redacted]' ? code : undefined;
  }

  private checkDeadline(
    caller_signal: AbortSignal | undefined,
    deadline_ms: number,
    diagnostics: RequestDiagnostics
  ): void {
    if (caller_signal?.aborted) {
      throw new RequestCancelledError('Engine request cancelled', diagnostics);
    }
    if (this.runtime.monotonic_now_ms() >= deadline_ms) {
      throw new RequestTimeoutError('Engine operation deadline exceeded', diagnostics);
    }
  }

  private createRequestError(failure: Failure, diagnostics: RequestDiagnostics): Error {
    switch (failure.kind) {
      case 'api':
        return new APIError(failure.status, failure.code, diagnostics);
      case 'timeout':
        return new RequestTimeoutError('Engine HTTP attempt timed out', diagnostics);
      case 'transport':
        return new TransportError('Engine HTTP connection failed or the response was interrupted', diagnostics);
      case 'protocol':
        return new ProtocolError('Unexpected engine API response', diagnostics);
    }
  }

  private logRetry(attempts: number, delay_ms: number, status: number | undefined): void {
    try {
      const fields = { completed_attempts: attempts, next_delay_ms: delay_ms };
      this.logger?.debug(status === undefined ? fields : { ...fields, status }, 'engine HTTP retry scheduled');
    } catch {
      // Consumer diagnostics must not interfere with request completion.
    }
  }

  private static delay(delay_ms: number, signal: AbortSignal): Promise<void> {
    if (signal.aborted || delay_ms === 0) {
      return Promise.resolve();
    }
    return new Promise(resolve => {
      const complete = () => {
        clearTimeout(timer);
        signal.removeEventListener('abort', complete);
        resolve();
      };
      const timer = setTimeout(complete, delay_ms);
      signal.addEventListener('abort', complete, { once: true });
    });
  }
}
