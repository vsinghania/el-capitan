import type { WireReference } from '../protocol/contract.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { workerLimits, workerOperations } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { EngineCredentials } from '../transport/engine_credentials.js';
import type { EngineConnection } from '../transport/engine_credentials.js';
import { HttpResponseBody, InterruptedBody } from '../transport/http_response_body.js';
import type {
  PreparedWorkerRequest,
  WorkerApiInterface,
  WorkerOperationName,
  WorkerReply
} from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';

const WORKER_HTTP_ATTEMPT_TIMEOUT_MS = 5000;
const WORKER_RETRY_INITIAL_BACKOFF_MS = 200;
const WORKER_RETRY_MAX_BACKOFF_MS = 2000;
const WORKER_REQUEST_MAX_DEPTH = 65;

type WorkerAttemptResult<Result> = Omit<WorkerReply<Result>, 'ambiguous'>;

interface ReceivedWorkerResponse {
  readonly response: Response;
  readonly sent_at_ms: number;
}

export class WorkerApiClient implements WorkerApiInterface {
  readonly #api_key: string;
  private readonly endpoint: string;

  private constructor(
    connection: EngineConnection,
    private readonly clock: WorkerClock,
    private readonly send_http: typeof fetch
  ) {
    this.endpoint = connection.endpoint;
    this.#api_key = connection.api_key;
  }

  static create(
    endpoint: string,
    api_key: string,
    clock: WorkerClock,
    send_http = globalThis.fetch
  ): WorkerApiClient {
    EngineCredentials.validateKey(api_key);
    const connection = { endpoint: EngineCredentials.validate(endpoint), api_key };
    return new WorkerApiClient(connection, clock, send_http);
  }

  prepare(operation: WorkerOperationName, data: object): PreparedWorkerRequest {
    const wire = ProtocolValidator.encode(workerOperations[operation].body, data);
    const body = WireJson.stringify(wire, this.requestBodyLimitBytes(operation), WORKER_REQUEST_MAX_DEPTH);
    return { operation, body };
  }

  private requestBodyLimitBytes(operation: WorkerOperationName): number {
    switch (operation) {
      case 'saveWorkerCheckpoint':
        return workerLimits.CheckpointBodyLimit;
      case 'suspendWorkerAttempt':
        return workerLimits.SuspensionBodyLimit;
      default:
        return workerLimits.MaxWorkerRequestBytes;
    }
  }

  async send<Result>(
    request: PreparedWorkerRequest,
    operation_budget: WorkerBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerReply<Result>> {
    let delay_ms = WORKER_RETRY_INITIAL_BACKOFF_MS;
    let ambiguous = false;
    while (operation_budget.active()) {
      const attempt = await this.sendWorkerRequestAttempt(request, operation_budget, validate);
      if (attempt !== undefined && operation_budget.active()) {
        return { ...attempt, ambiguous };
      }
      ambiguous = true;
      if (!operation_budget.active()) {
        break;
      }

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
    request: PreparedWorkerRequest,
    operation_budget: WorkerBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerAttemptResult<Result> | undefined> {
    const budget = this.createAttemptBudget(operation_budget);
    let response: Response | undefined;
    try {
      const sent = this.sendPreparedRequest(request, budget);
      if (sent === undefined) {
        return undefined;
      }
      response = await sent.response;
      return await this.interpretWorkerResponse(
        request.operation,
        { response, sent_at_ms: sent.sent_at_ms },
        budget,
        validate
      );
    } catch (error) {
      this.throwTerminalAttemptFailure(request.operation, response, budget, error);
      // A network failure or a malformed acknowledgement can follow a durable commit.
      return undefined;
    } finally {
      budget.close();
    }
  }

  private createAttemptBudget(operation_budget: WorkerBudget): WorkerBudget {
    return new WorkerBudget(
      this.clock,
      operation_budget.signal,
      Math.min(WORKER_HTTP_ATTEMPT_TIMEOUT_MS, operation_budget.remaining()),
      () => operation_budget.active()
    );
  }

  private sendPreparedRequest(request: PreparedWorkerRequest, budget: WorkerBudget): {
    response: Promise<Response>;
    sent_at_ms: number;
  } | undefined {
    const operation = workerOperations[request.operation];
    const headers = this.createRequestHeaders();
    if (!budget.active()) {
      return undefined;
    }
    const sent_at_ms = this.clock.now();
    const response = this.send_http(
      this.endpoint + operation.path,
      {
        method: operation.method,
        headers,
        body: request.body,
        redirect: 'manual',
        signal: budget.signal
      }
    );
    return { response, sent_at_ms };
  }

  private async interpretWorkerResponse<Result>(
    operation: WorkerOperationName,
    received: ReceivedWorkerResponse,
    budget: WorkerBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerAttemptResult<Result> | undefined> {
    const { response, sent_at_ms } = received;
    if (!budget.active()) {
      await HttpResponseBody.discard(response.body);
      return undefined;
    }

    const status = response.status;
    if (status === 401) {
      await this.handleAuthenticationResponse(response, budget);
      return undefined;
    }

    const replies: Readonly<Record<number, WireReference | null>> = workerOperations[operation].responses;
    const schema = replies[status];
    if (schema) {
      const body = await HttpResponseBody.readJson(response, this.responseBodyLimitBytes(operation));
      if (!budget.active()) {
        return undefined;
      }
      const value = this.decodeSuccessfulResponse(schema, body, validate);
      return budget.active() ? { status, value, sent_at_ms } : undefined;
    }

    await HttpResponseBody.discard(response.body);
    if (!budget.active() || this.isAmbiguousStatus(status, schema === undefined)) {
      return undefined;
    }
    return { status, sent_at_ms };
  }

  private async handleAuthenticationResponse(response: Response, budget: WorkerBudget): Promise<void> {
    await HttpResponseBody.discard(response.body);
    if (budget.active()) {
      throw new WorkerAuthenticationError();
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

  private decodeSuccessfulResponse<Result>(
    schema: WireReference,
    body: JSONValue,
    validate?: (result: Result) => void
  ): Result {
    const value = ProtocolValidator.decodeStrict<Result>(schema, body);
    validate?.(value);
    return value;
  }

  private isAmbiguousStatus(status: number, unexpected_response: boolean): boolean {
    return status === 429 || status >= 500 || (unexpected_response && status >= 200 && status < 300);
  }

  private throwTerminalAttemptFailure(
    operation: WorkerOperationName,
    response: Response | undefined,
    budget: WorkerBudget,
    error: unknown
  ): void {
    if (error instanceof WorkerAuthenticationError) {
      throw error;
    }
    if (operation === 'registerWorker' && response?.status === 200 && budget.active() &&
        !(error instanceof InterruptedBody)) {
      throw new WorkerProtocolError('Invalid worker registration response');
    }
  }
}
