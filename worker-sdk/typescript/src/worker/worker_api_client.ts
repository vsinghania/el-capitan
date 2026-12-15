import type { WireReference } from '../protocol/contract.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { workerLimits, workerOperations } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { EngineCredentials } from '../transport/engine_credentials.js';
import { HttpResponseBody, InterruptedBody } from '../transport/http_response_body.js';
import type {
  PreparedWorkerRequest, WorkerApiInterface, WorkerOperationName, WorkerReply
} from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';

const WORKER_HTTP_ATTEMPT_TIMEOUT_MS = 5000;
const WORKER_RETRY_INITIAL_BACKOFF_MS = 200;
const WORKER_RETRY_MAX_BACKOFF_MS = 2000;
const WORKER_REQUEST_MAX_DEPTH = 65;

export class WorkerApiClient implements WorkerApiInterface {
  readonly #api_key: string;

  private constructor(
    private readonly endpoint: string,
    api_key: string,
    private readonly clock: WorkerClock,
    private readonly sendHttp: typeof fetch
  ) {
    this.#api_key = api_key;
  }

  static create(endpoint: string, api_key: string, clock: WorkerClock, sendHttp = globalThis.fetch): WorkerApiClient {
    EngineCredentials.validateKey(api_key);
    return new WorkerApiClient(EngineCredentials.validate(endpoint), api_key, clock, sendHttp);
  }

  prepare(operation: WorkerOperationName, data: object): PreparedWorkerRequest {
    const wire = ProtocolValidator.encode(workerOperations[operation].body, data);
    const body = WireJson.stringify(wire, this.requestBodyLimitBytes(operation), WORKER_REQUEST_MAX_DEPTH);
    return { operation, body };
  }

  private requestBodyLimitBytes(operation: WorkerOperationName): number {
    switch (operation) {
      case 'saveWorkerCheckpoint': return workerLimits.CheckpointBodyLimit;
      case 'suspendWorkerAttempt': return workerLimits.SuspensionBodyLimit;
      default: return workerLimits.MaxWorkerRequestBytes;
    }
  }

  async send<Result>(
    request: PreparedWorkerRequest, operation_budget: WorkerBudget, validate?: (result: Result) => void
  ): Promise<WorkerReply<Result>> {
    let delay_ms = WORKER_RETRY_INITIAL_BACKOFF_MS;
    let ambiguous = false;
    while (operation_budget.active()) {
      const attempt = await this.sendWorkerRequestAttempt(request, operation_budget, validate);
      if (attempt !== undefined && operation_budget.active()) return { ...attempt, ambiguous };
      ambiguous = true;
      if (!operation_budget.active()) break;
      const pause_ms = this.calculateRetryPauseMs(operation_budget.remaining(), delay_ms);
      await this.clock.pause(pause_ms, operation_budget.signal);
      delay_ms = Math.min(WORKER_RETRY_MAX_BACKOFF_MS, delay_ms * 2);
    }
    return { status: 0, sent_at_ms: this.clock.now(), ambiguous };
  }

  private calculateRetryPauseMs(remaining_ms: number, delay_ms: number): number {
    return Math.min(remaining_ms, delay_ms / 2 + Math.random() * delay_ms / 2);
  }

  private async sendWorkerRequestAttempt<Result>(
    request: PreparedWorkerRequest, operation_budget: WorkerBudget, validate?: (result: Result) => void
  ): Promise<Omit<WorkerReply<Result>, 'ambiguous'> | undefined> {
    const operation = workerOperations[request.operation];
    const replies: Readonly<Record<number, WireReference | null>> = operation.responses;
    const budget = new WorkerBudget(this.clock, operation_budget.signal,
      Math.min(WORKER_HTTP_ATTEMPT_TIMEOUT_MS, operation_budget.remaining()), () => operation_budget.active());
    let response: Response | undefined;
    let sent_at_ms = this.clock.now();
    try {
      const headers = this.createRequestHeaders();
      if (!budget.active()) return undefined;
      sent_at_ms = this.clock.now();
      response = await this.sendHttp(this.endpoint + operation.path, {
        method: operation.method, headers, body: request.body, redirect: 'manual', signal: budget.signal
      });
      if (!budget.active()) {
        await HttpResponseBody.discard(response.body);
        return undefined;
      }
      const status = response.status;
      if (status === 401) {
        await HttpResponseBody.discard(response.body);
        if (budget.active()) throw new WorkerAuthenticationError();
        return undefined;
      }
      const schema = replies[status];
      if (schema) {
        const body = await HttpResponseBody.readJson(response, this.responseBodyLimitBytes(request.operation));
        if (!budget.active()) {
          return undefined;
        }
        const value = this.validateSuccessReply(schema, body, validate);
        return budget.active() ? { status, value, sent_at_ms } : undefined;
      }
      await HttpResponseBody.discard(response.body);
      if (!budget.active() || this.isAmbiguousStatus(status, schema === undefined)) {
        return undefined;
      }
      return { status, sent_at_ms };
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) throw error;
      if (this.isInvalidRegistrationReply(request.operation, response, budget, error)) {
        throw new WorkerProtocolError('Invalid worker registration response');
      }
      // A network failure or a malformed acknowledgement can follow a durable commit.
      return undefined;
    } finally {
      budget.close();
    }
  }

  private createRequestHeaders(): Record<string, string> {
    return {
      Authorization: 'Bearer ' + this.#api_key,
      'Content-Type': 'application/json',
      Accept: 'application/json'
    };
  }

  private responseBodyLimitBytes(operation: WorkerOperationName): number {
    return operation === 'claimDispatch' ? workerLimits.AssignmentResponseLimit : workerLimits.MaxWorkerRequestBytes;
  }

  private validateSuccessReply<Result>(
    schema: WireReference, body: JSONValue, validate?: (result: Result) => void
  ): Result {
    const value = ProtocolValidator.decodeStrict<Result>(schema, body);
    validate?.(value);
    return value;
  }

  private isAmbiguousStatus(status: number, unexpected_response: boolean): boolean {
    return status === 429 || status >= 500 || (unexpected_response && status >= 200 && status < 300);
  }

  private isInvalidRegistrationReply(
    operation: WorkerOperationName, response: Response | undefined, budget: WorkerBudget, error: unknown
  ): boolean {
    return operation === 'registerWorker' && response?.status === 200 && budget.active() &&
      !(error instanceof InterruptedBody);
  }
}
