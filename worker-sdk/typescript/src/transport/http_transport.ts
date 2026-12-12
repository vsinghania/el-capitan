import {
  APIError, ConfigurationError, ProtocolError, RequestCancelledError, RequestTimeoutError,
  RequestValidationError, TransportError
} from '../common/errors.js';
import type { RequestDiagnostics } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { WireJson } from '../protocol/wire_json.js';
import type { HttpRequest, HttpTransportInterface } from './http_transport_interface.js';
import { RetryPolicy } from './retry_policy.js';
import type { ClientOptions, RetryLogger } from '../common/types/client_options.types.js';

interface Runtime {
  readonly fetch: typeof fetch;
  readonly monotonicNow: () => number;
  readonly wallNow: () => number;
  readonly random: () => number;
}

interface Snapshot<Result> {
  readonly url: string;
  readonly request: HttpRequest<Result>;
  readonly init: RequestInit;
}

interface Failure {
  readonly kind: 'timeout' | 'transport' | 'protocol' | 'api';
  readonly retryable: boolean;
  readonly ambiguous: boolean;
  readonly status?: number;
  readonly code?: string;
  readonly retry_after_ms?: number;
}

type Attempt<Result> = { readonly result: Result } | Failure;

class InvalidResponse extends Error {}
class InterruptedBody extends Error {}

export class HttpTransport implements HttpTransportInterface {
  readonly #api_key: string;

  private constructor(
    private readonly endpoint: string,
    api_key: string,
    private readonly policy: RetryPolicy,
    private readonly logger: RetryLogger | undefined,
    private readonly runtime: Runtime
  ) {
    this.#api_key = api_key;
  }

  static create(options: ClientOptions, runtime: Runtime = {
    fetch: globalThis.fetch, monotonicNow: () => performance.now(), wallNow: Date.now, random: Math.random
  }): HttpTransport {
    if (options === null || typeof options !== 'object') throw new ConfigurationError('Client options are required');
    if (typeof options.api_key !== 'string' || !/^[!-~]{1,256}(?![\s\S])/.test(options.api_key)) {
      throw new ConfigurationError('A valid API key is required');
    }
    if (options.logger !== undefined && typeof options.logger?.debug !== 'function') {
      throw new ConfigurationError('The logger must expose a debug method');
    }
    return new HttpTransport(
      HttpTransport.validateEndpoint(options.endpoint), options.api_key,
      RetryPolicy.create(options), options.logger, runtime
    );
  }

  async execute<Result>(prepare: () => HttpRequest<Result>, options: RequestOptions = {}): Promise<Result> {
    const start_ms = this.runtime.monotonicNow();
    const caller = options?.signal;
    let timeout_ms: number;
    try {
      if (options === null || typeof options !== 'object' || (caller !== undefined && !(caller instanceof AbortSignal))) {
        throw new TypeError('Invalid request options');
      }
      timeout_ms = RetryPolicy.timeout(options.timeout_ms, this.policy.operation_timeout_ms);
    } catch {
      throw new RequestValidationError('Invalid request options');
    }
    const deadline_ms = start_ms + Math.min(timeout_ms, this.policy.operation_timeout_ms);
    const budget = new AbortController();
    const budget_timer = setTimeout(() => budget.abort(), Math.max(0, Math.ceil(deadline_ms - this.runtime.monotonicNow())));
    const signal = caller === undefined ? budget.signal : AbortSignal.any([caller, budget.signal]);
    let attempts = 0;
    let outcome_unknown = false;
    try {
      this.checkDeadline(caller, deadline_ms, { attempts, outcome_unknown });
      const snapshot = this.snapshot(prepare());
      const mutation = snapshot.request.method !== 'GET';
      for (;;) {
        this.checkDeadline(caller, deadline_ms, { attempts, outcome_unknown });
        attempts++;
        const result = await this.attempt(snapshot, signal, deadline_ms);
        if (mutation && ('result' in result || result.ambiguous)) outcome_unknown = true;
        const diagnostics = { attempts, outcome_unknown };
        this.checkDeadline(caller, deadline_ms, diagnostics);
        if ('result' in result) return result.result;
        const failure = this.error(result, diagnostics);
        if (snapshot.request.replay === 'never' || !result.retryable || attempts > this.policy.max_retries) {
          throw failure;
        }
        const delay_ms = Math.max(this.policy.delay(attempts - 1, this.runtime.random), result.retry_after_ms ?? 0);
        if (delay_ms >= deadline_ms - this.runtime.monotonicNow()) throw failure;
        this.logRetry(attempts, delay_ms, result.status);
        await HttpTransport.delay(delay_ms, signal);
      }
    } finally {
      clearTimeout(budget_timer);
    }
  }

  private snapshot<Result>(request: HttpRequest<Result>): Snapshot<Result> {
    const headers = new Headers({ Accept: 'application/json', Authorization: 'Bearer ' + this.#api_key });
    if (request.body !== undefined) headers.set('Content-Type', 'application/json');
    if (request.idempotency_key !== undefined) headers.set('Idempotency-Key', request.idempotency_key);
    if (request.correlation_id !== undefined) headers.set('X-Correlation-ID', request.correlation_id);
    const init: RequestInit = { method: request.method, headers, redirect: 'manual' };
    if (request.body !== undefined) init.body = request.body;
    return { url: this.endpoint + request.path, request, init };
  }

  private async attempt<Result>(snapshot: Snapshot<Result>, signal: AbortSignal, deadline_ms: number): Promise<Attempt<Result>> {
    const controller = new AbortController();
    const attempt_ms = Math.min(this.policy.attempt_timeout_ms, deadline_ms - this.runtime.monotonicNow());
    const attempt_deadline_ms = this.runtime.monotonicNow() + attempt_ms;
    const timer = setTimeout(() => controller.abort(), Math.max(0, Math.ceil(attempt_ms)));
    const attempt_signal = AbortSignal.any([signal, controller.signal]);
    let response: Response | undefined;
    let success = false;
    try {
      response = await this.runtime.fetch(snapshot.url, { ...snapshot.init, signal: attempt_signal });
      success = snapshot.request.success_statuses.includes(response.status);
      if (!success) return await this.readFailure(response);
      const json = await HttpTransport.readJson(response, snapshot.request.max_response_bytes);
      let result: Result;
      try {
        result = snapshot.request.decode(response.status, json);
      } catch {
        throw new InvalidResponse('Response did not match the API contract');
      }
      if (attempt_signal.aborted || this.runtime.monotonicNow() >= attempt_deadline_ms) {
        return { kind: 'timeout', retryable: true, ambiguous: true };
      }
      return { result };
    } catch (error) {
      if (attempt_signal.aborted) return { kind: 'timeout', retryable: !signal.aborted, ambiguous: true };
      if (response !== undefined &&
          (error instanceof InvalidResponse || error instanceof SyntaxError || error instanceof RangeError)) {
        return { kind: 'protocol', retryable: false, ambiguous: success };
      }
      return {
        kind: 'transport',
        retryable: error instanceof InterruptedBody || RetryPolicy.transientConnection(error),
        ambiguous: true
      };
    } finally {
      clearTimeout(timer);
    }
  }

  private async readFailure(response: Response): Promise<Failure> {
    const status = response.status;
    const retryable = RetryPolicy.retryableStatus(status);
    if (status >= 300 && status < 400 || status >= 200 && status < 300) {
      await HttpTransport.discard(response.body);
      return { kind: 'protocol', retryable: false, ambiguous: status < 300, status };
    }
    let code: string | undefined;
    try {
      const json = await HttpTransport.readJson(response, 4096);
      const envelope = ProtocolValidator.decode<{ error: { code: string } }>({ $ref: '#/components/schemas/Error' }, json);
      code = envelope.error.code.replaceAll(this.#api_key, '[redacted]');
      if (!/^[a-zA-Z0-9_-]{1,128}$/.test(code) && code !== '[redacted]') code = undefined;
    } catch {
      // Proxies can supply empty or non-JSON errors. The HTTP status remains authoritative.
    }
    const retry_after_ms = RetryPolicy.retryAfter(response.headers.get('retry-after'), this.runtime.wallNow());
    const failure: Failure = { kind: 'api', retryable, ambiguous: status === 408 || status >= 500, status, retry_after_ms };
    return code === undefined ? failure : { ...failure, code };
  }

  private static async readJson(response: Response, max_bytes: number) {
    const media_type = response.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
    const stream = response.body;
    if (media_type !== 'application/json' || stream === null) {
      await HttpTransport.discard(stream);
      throw new InvalidResponse('Expected an HTTP JSON body');
    }
    const reader = stream.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const chunks: string[] = [];
    let bytes = 0;
    let complete = false;
    try {
      for (;;) {
        let item: ReadableStreamReadResult<Uint8Array>;
        try {
          item = await reader.read();
        } catch (error) {
          const code = RetryPolicy.connectionCode(error);
          if (code === undefined || RetryPolicy.transientConnection(error)) throw new InterruptedBody();
          throw new InvalidResponse('Invalid response stream');
        }
        if (item.done) {
          complete = true;
          break;
        }
        bytes += item.value.byteLength;
        if (bytes > max_bytes) throw new InvalidResponse('Engine response exceeded its byte limit');
        try {
          chunks.push(decoder.decode(item.value, { stream: true }));
        } catch {
          throw new InvalidResponse('Invalid response UTF-8');
        }
      }
      try {
        chunks.push(decoder.decode());
      } catch {
        throw new InvalidResponse('Invalid response UTF-8');
      }
      return WireJson.parse(chunks.join(''), 72);
    } finally {
      if (!complete) {
        try {
          await reader.cancel();
        } catch {
          // An interrupted body can already be closed.
        }
      }
      reader.releaseLock();
    }
  }

  private static async discard(stream: ReadableStream<Uint8Array> | null): Promise<void> {
    try {
      await stream?.cancel();
    } catch {
      // The connection can already be closed.
    }
  }

  private checkDeadline(caller: AbortSignal | undefined, deadline_ms: number, diagnostics: RequestDiagnostics): void {
    if (caller?.aborted) throw new RequestCancelledError('Engine request cancelled', diagnostics);
    if (this.runtime.monotonicNow() >= deadline_ms) {
      throw new RequestTimeoutError('Engine operation deadline exceeded', diagnostics);
    }
  }

  private error(failure: Failure, diagnostics: RequestDiagnostics): Error {
    switch (failure.kind) {
      case 'api': return new APIError(failure.status!, failure.code, diagnostics);
      case 'timeout': return new RequestTimeoutError('Engine HTTP attempt timed out', diagnostics);
      case 'transport': return new TransportError('Engine HTTP connection failed or the response was interrupted', diagnostics);
      case 'protocol': return new ProtocolError('Unexpected engine API response', diagnostics);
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
    if (signal.aborted || delay_ms === 0) return Promise.resolve();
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

  private static validateEndpoint(endpoint: string): string {
    if (typeof endpoint !== 'string' || /[\s\\?#]/u.test(endpoint) ||
        !/^https?:\/\/[^/]+/i.test(endpoint) || /^https?:\/\/[^/]*@/i.test(endpoint)) {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    let url: URL;
    try {
      url = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    if (url.protocol === 'http:' && url.hostname !== 'localhost' && url.hostname !== '[::1]' &&
        !/^127\.\d+\.\d+\.\d+$/.test(url.hostname)) {
      throw new ConfigurationError('A non-loopback engine endpoint requires HTTPS');
    }
    return url.href.replace(/\/+$/, '');
  }
}
