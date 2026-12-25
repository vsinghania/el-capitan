import { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import {
  APIError, ConfigurationError, ProtocolError, RequestCancelledError, RequestTimeoutError,
  RequestValidationError, TransportError
} from '../common/errors.js';
import type { RequestDiagnostics } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { HttpConnectionFailure } from './http_connection_failure.js';
import { InvalidResponse, InterruptedBody } from './http_response_body.js';
import type { HttpResponse } from './http_response_body.js';
import { HttpTransport } from './http_transport.js';
import type { HttpRequest } from './http_transport.js';
import { RetryPolicy } from './retry_policy.js';
import type { ClientOptions, RetryLogger } from '../common/types/client_options.types.js';

export interface PublicRequest<Result> extends HttpRequest {
  readonly replayable: boolean;
  readonly success_statuses: readonly number[];
  readonly max_response_bytes?: number;
  /** A 204 response has no body and decodes as null. */
  readonly decode: (status: number, json: JSONValue) => Result;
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

const DEFAULT_RESPONSE_BYTES = 1 << 20;
const MAX_ERROR_RESPONSE_BYTES = 4096;
const NO_CONTENT_STATUS = 204;

type Attempt<Result> = { readonly result: Result } | Failure;

export class PublicApiClient {
  private constructor(
    private readonly transport: HttpTransport,
    private readonly clock: Clock,
    private readonly policy: RetryPolicy,
    private readonly logger: RetryLogger | undefined,
    private readonly random: () => number
  ) {}

  static create(
    options: ClientOptions,
    clock = new Clock(),
    send_http = globalThis.fetch,
    random = Math.random
  ): PublicApiClient {
    if (options === null || typeof options !== 'object') {
      throw new ConfigurationError('Client options are required');
    }
    const transport = HttpTransport.create(options.endpoint, options.api_key, clock, send_http);
    if (options.logger !== undefined && typeof options.logger?.debug !== 'function') {
      throw new ConfigurationError('The logger must expose a debug method');
    }
    return new PublicApiClient(
      transport,
      clock,
      RetryPolicy.create(options),
      options.logger,
      random
    );
  }

  get<Result>(
    path: () => string,
    decode: (json: JSONValue) => Result,
    options?: RequestOptions,
    max_response_bytes = DEFAULT_RESPONSE_BYTES
  ): Promise<Result> {
    return this.execute(
      () => ({
        method: 'GET',
        path: path(),
        replayable: true,
        success_statuses: [200],
        max_response_bytes,
        decode: (_status, json) => decode(json)
      }),
      options
    );
  }

  async execute<Result>(prepare: () => PublicRequest<Result>, options: RequestOptions = {}): Promise<Result> {
    const started_at_ms = this.clock.now();
    const caller_signal = options?.signal;
    const timeout_ms = this.resolveRequestTimeoutMs(options, caller_signal);
    const operation_budget = new OperationBudget(
      this.clock,
      caller_signal,
      timeout_ms,
      undefined,
      started_at_ms
    );
    try {
      this.checkDeadline(caller_signal, operation_budget, { attempts: 0, outcome_unknown: false });
      const request = this.prepareRequest(prepare);
      return await this.executePreparedRequest(request, operation_budget, caller_signal);
    } finally {
      operation_budget.close();
    }
  }

  private prepareRequest<Result>(prepare: () => PublicRequest<Result>): PublicRequest<Result> {
    try {
      return prepare();
    } catch (error) {
      if (error instanceof RequestValidationError) {
        throw error;
      }
      throw new RequestValidationError('Invalid engine request body or request payload limit exceeded');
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

  private async executePreparedRequest<Result>(
    request: PublicRequest<Result>,
    operation_budget: OperationBudget,
    caller_signal: AbortSignal | undefined
  ): Promise<Result> {
    let attempts = 0;
    let outcome_unknown = false;
    const mutation = request.method !== 'GET';
    for (;;) {
      this.checkDeadline(caller_signal, operation_budget, { attempts, outcome_unknown });
      attempts++;
      const attempt = await this.sendHttpRequestAttempt(request, operation_budget);
      if (mutation && ('result' in attempt || attempt.ambiguous)) {
        outcome_unknown = true;
      }
      const diagnostics = { attempts, outcome_unknown };
      this.checkDeadline(caller_signal, operation_budget, diagnostics);
      if ('result' in attempt) {
        return attempt.result;
      }

      const failure = this.createRequestError(attempt, diagnostics);
      if (!this.canRetry(request, attempt, attempts)) {
        throw failure;
      }
      const delay_ms = this.calculateRetryDelayMs(attempt, attempts);
      this.checkDeadline(caller_signal, operation_budget, diagnostics);
      if (delay_ms >= operation_budget.remaining()) {
        throw failure;
      }
      this.logRetry(attempts, delay_ms, attempt.status);
      await this.clock.pause(delay_ms, operation_budget.signal);
    }
  }

  private canRetry(request: PublicRequest<unknown>, failure: Failure, attempts: number): boolean {
    return request.replayable && failure.retryable && attempts <= this.policy.max_retries;
  }

  private calculateRetryDelayMs(failure: Failure, attempts: number): number {
    const jitter_ms = this.policy.delay(attempts - 1, this.random);
    return Math.max(jitter_ms, failure.kind === 'api' ? failure.retry_after_ms : 0);
  }

  private async sendHttpRequestAttempt<Result>(
    request: PublicRequest<Result>,
    operation_budget: OperationBudget
  ): Promise<Attempt<Result>> {
    const attempt_budget = new OperationBudget(this.clock, operation_budget, this.policy.attempt_timeout_ms);
    let response: HttpResponse | undefined;
    try {
      response = await this.transport.send(request, attempt_budget);
      if (response === undefined) {
        return this.attemptTimeout(false);
      }
      if (!attempt_budget.active()) {
        await response.discard();
        return this.attemptTimeout(true);
      }

      const attempt = request.success_statuses.includes(response.status)
        ? await this.readSuccess(request, response)
        : await this.readFailure(response);
      return attempt_budget.active() ? attempt : this.attemptTimeout(true);
    } catch (error) {
      if (!attempt_budget.active()) {
        return this.attemptTimeout(true);
      }
      return this.classifyAttemptFailure(error, response?.status, request.success_statuses);
    } finally {
      attempt_budget.close();
    }
  }

  private async readSuccess<Result>(
    request: PublicRequest<Result>,
    response: HttpResponse
  ): Promise<Attempt<Result>> {
    const json = await this.readSuccessBody(request, response);
    try {
      return { result: request.decode(response.status, json) };
    } catch {
      throw new InvalidResponse('Response did not match the API contract');
    }
  }

  private async readSuccessBody(request: PublicRequest<unknown>, response: HttpResponse): Promise<JSONValue> {
    if (response.status === NO_CONTENT_STATUS) {
      await response.discard();
      return null;
    }
    return response.readJson(request.max_response_bytes ?? DEFAULT_RESPONSE_BYTES);
  }

  private attemptTimeout(ambiguous: boolean): Failure {
    return { kind: 'timeout', retryable: true, ambiguous };
  }

  private classifyAttemptFailure(
    error: unknown,
    response_status: number | undefined,
    success_statuses: readonly number[]
  ): Failure {
    if (response_status !== undefined && this.isMalformedResponseError(error)) {
      return {
        kind: 'protocol',
        retryable: false,
        ambiguous: success_statuses.includes(response_status)
      };
    }
    return {
      kind: 'transport',
      retryable: error instanceof InterruptedBody || HttpConnectionFailure.transientConnection(error),
      ambiguous: true
    };
  }

  private isMalformedResponseError(error: unknown): boolean {
    return error instanceof InvalidResponse || error instanceof SyntaxError || error instanceof RangeError;
  }

  private async readFailure(response: HttpResponse): Promise<Failure> {
    const status = response.status;
    const retryable = RetryPolicy.retryableStatus(status);
    if (status >= 200 && status < 400) {
      await response.discard();
      return {
        kind: 'protocol',
        retryable: false,
        ambiguous: status < 300,
        status
      };
    }
    let code: string | undefined;
    try {
      const json = await response.readJson(MAX_ERROR_RESPONSE_BYTES);
      const error = Fields.object(Fields.object(json).error);
      Fields.string(error.message);
      code = this.sanitizeErrorCode(Fields.string(error.code));
    } catch {
      // A timely HTTP status is usable even when a proxy supplies an unreadable error body.
    }
    const retry_after_ms = RetryPolicy.retryAfter(response.headers.get('retry-after'), this.clock.wallNow());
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
    const code = this.transport.redactCredentials(value);
    return /^[a-zA-Z0-9_-]{1,128}$/.test(code) || code === '[redacted]' ? code : undefined;
  }

  private checkDeadline(
    caller_signal: AbortSignal | undefined,
    operation_budget: OperationBudget,
    diagnostics: RequestDiagnostics
  ): void {
    if (caller_signal?.aborted) {
      throw new RequestCancelledError('Engine request cancelled', diagnostics);
    }
    if (!operation_budget.active()) {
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
}
