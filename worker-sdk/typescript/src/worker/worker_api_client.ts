import type { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import type { WireReference } from '../protocol/contract.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { workerLimits, workerOperations } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { HttpTransport } from '../transport/http_transport.js';
import { InterruptedBody } from '../transport/http_response_body.js';
import type { HttpResponse } from '../transport/http_response_body.js';
import type {
  PreparedWorkerRequest,
  WorkerApiInterface,
  WorkerOperationName,
  WorkerReply
} from './worker_api_interface.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';

const WORKER_HTTP_ATTEMPT_TIMEOUT_MS = 5000;
const WORKER_RETRY_INITIAL_BACKOFF_MS = 200;
const WORKER_RETRY_MAX_BACKOFF_MS = 2000;
const WORKER_REQUEST_MAX_DEPTH = 65;

type WorkerAttemptResult<Result> = Omit<WorkerReply<Result>, 'ambiguous'>;

export class WorkerApiClient implements WorkerApiInterface {
  private constructor(
    private readonly transport: HttpTransport,
    private readonly clock: Clock
  ) {}

  static create(
    endpoint: string,
    api_key: string,
    clock: Clock,
    send_http = globalThis.fetch
  ): WorkerApiClient {
    return new WorkerApiClient(HttpTransport.create(endpoint, api_key, clock, send_http), clock);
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
    operation_budget: OperationBudget,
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
    operation_budget: OperationBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerAttemptResult<Result> | undefined> {
    const attempt_budget = new OperationBudget(this.clock, operation_budget, WORKER_HTTP_ATTEMPT_TIMEOUT_MS);
    let response: HttpResponse | undefined;
    try {
      const { method, path } = workerOperations[request.operation];
      response = await this.transport.send({ method, path, body: request.body }, attempt_budget);
      if (response === undefined) {
        return undefined;
      }
      return await this.interpretWorkerResponse(
        request.operation,
        response,
        attempt_budget,
        validate
      );
    } catch (error) {
      this.throwTerminalAttemptFailure(request.operation, response, attempt_budget, error);
      // A network failure or a malformed acknowledgement can follow a durable commit.
      return undefined;
    } finally {
      attempt_budget.close();
    }
  }

  private async interpretWorkerResponse<Result>(
    operation: WorkerOperationName,
    response: HttpResponse,
    attempt_budget: OperationBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerAttemptResult<Result> | undefined> {
    const { status, sent_at_ms } = response;
    if (!attempt_budget.active()) {
      await response.discard();
      return undefined;
    }

    if (status === 401) {
      await this.handleAuthenticationResponse(response, attempt_budget);
      return undefined;
    }

    const replies: Readonly<Record<number, WireReference | null>> = workerOperations[operation].responses;
    const schema = replies[status];
    if (schema) {
      const body = await response.readJson(this.responseBodyLimitBytes(operation));
      if (!attempt_budget.active()) {
        return undefined;
      }
      const value = this.decodeSuccessfulResponse(schema, body, validate);
      return attempt_budget.active() ? { status, value, sent_at_ms } : undefined;
    }

    await response.discard();
    if (!attempt_budget.active() || this.isAmbiguousStatus(status, schema === undefined)) {
      return undefined;
    }
    return { status, sent_at_ms };
  }

  private async handleAuthenticationResponse(response: HttpResponse, attempt_budget: OperationBudget): Promise<void> {
    await response.discard();
    if (attempt_budget.active()) {
      throw new WorkerAuthenticationError();
    }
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
    response: HttpResponse | undefined,
    attempt_budget: OperationBudget,
    error: unknown
  ): void {
    if (error instanceof WorkerAuthenticationError) {
      throw error;
    }
    if (operation === 'registerWorker' && response?.status === 200 && attempt_budget.active() &&
        !(error instanceof InterruptedBody)) {
      throw new WorkerProtocolError('Invalid worker registration response');
    }
  }
}
