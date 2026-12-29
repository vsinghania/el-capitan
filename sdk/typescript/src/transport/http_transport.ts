import type { Clock } from '../common/clock.js';
import { RequestValidationError } from '../common/errors.js';
import type { OperationBudget } from '../common/operation_budget.js';
import type { EngineConnection } from '../common/types/engine_connection.types.js';
import { EngineCredentials } from './engine_credentials.js';
import { HttpResponse } from './http_response_body.js';

export interface HttpRequest {
  readonly method: string;
  readonly path: string;
  readonly body?: string;
  readonly idempotency_key?: string;
  readonly correlation_id?: string;
}

export class HttpTransport {
  readonly #api_key: string;

  private constructor(
    private readonly endpoint: string,
    api_key: string,
    private readonly clock: Clock,
    private readonly send_http: typeof fetch
  ) {
    this.#api_key = api_key;
  }

  static create(connection: EngineConnection, clock: Clock, send_http = globalThis.fetch): HttpTransport {
    const { endpoint, api_key, insecure_http_origin } = connection;
    EngineCredentials.validateKey(api_key);
    const base_url = EngineCredentials.validate(endpoint, insecure_http_origin);
    return new HttpTransport(base_url, api_key, clock, send_http);
  }

  async send(request: HttpRequest, attempt_budget: OperationBudget): Promise<HttpResponse | undefined> {
    const url = this.requestUrl(request.path);
    const init = this.requestInit(request, attempt_budget.signal);
    if (!attempt_budget.active()) {
      return undefined;
    }
    const sent_at_ms = this.clock.now();
    const response = await this.send_http(url, init);
    return new HttpResponse(response, sent_at_ms, attempt_budget);
  }

  private requestUrl(path: string): string {
    const pathname = path.split('?', 1)[0]!;
    if (!path.startsWith('/') || path.startsWith('//') || /[\s\\#]/u.test(path) ||
        /(?:^|\/)(?:\.|%2e){1,2}(?=\/|$)/i.test(pathname)) {
      throw new RequestValidationError('Invalid engine request path');
    }
    return this.endpoint + path;
  }

  private requestInit(request: HttpRequest, attempt_signal: AbortSignal): RequestInit {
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
    const init: RequestInit = { method: request.method, headers, redirect: 'manual', signal: attempt_signal };
    if (request.body !== undefined) {
      init.body = request.body;
    }
    return init;
  }

  redactCredentials(value: string): string {
    return value.replaceAll(this.#api_key, '[redacted]');
  }
}
