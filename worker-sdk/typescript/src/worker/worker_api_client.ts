import type { WireReference } from '../protocol/contract.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { workerLimits, workerOperations } from '../protocol/worker-contracts.gen.js';
import { WireJson } from '../protocol/wire_json.js';
import { EngineCredentials } from '../transport/engine_credentials.js';
import { HttpResponseBody, InterruptedBody } from '../transport/http_response_body.js';
import type {
  PreparedWorkerRequest, WorkerApiInterface, WorkerOperationName, WorkerReply
} from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';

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
    const limit_bytes = operation === 'saveWorkerCheckpoint' ? workerLimits.CheckpointBodyLimit :
      operation === 'suspendWorkerAttempt' ? workerLimits.SuspensionBodyLimit : workerLimits.MaxWorkerRequestBytes;
    const wire = ProtocolValidator.encode(workerOperations[operation].body, data);
    return { operation, body: WireJson.stringify(wire, limit_bytes, 65) };
  }

  async send<Result>(
    request: PreparedWorkerRequest, operation_budget: WorkerBudget, validate?: (result: Result) => void
  ): Promise<WorkerReply<Result>> {
    let delay_ms = 200;
    let ambiguous = false;
    while (operation_budget.active()) {
      const attempt = await this.attempt(request, operation_budget, validate);
      if (attempt !== undefined && operation_budget.active()) return { ...attempt, ambiguous };
      ambiguous = true;
      if (!operation_budget.active()) break;
      const pause_ms = Math.min(operation_budget.remaining(), delay_ms / 2 + Math.random() * delay_ms / 2);
      await this.clock.pause(pause_ms, operation_budget.signal);
      delay_ms = Math.min(2000, delay_ms * 2);
    }
    return { status: 0, sent_at_ms: this.clock.now(), ambiguous };
  }

  private async attempt<Result>(
    request: PreparedWorkerRequest, operation_budget: WorkerBudget, validate?: (result: Result) => void
  ): Promise<Omit<WorkerReply<Result>, 'ambiguous'> | undefined> {
    const operation = workerOperations[request.operation];
    const replies: Readonly<Record<number, WireReference | null>> = operation.responses;
    const budget = new WorkerBudget(this.clock, operation_budget.signal,
      Math.min(5000, operation_budget.remaining()), () => operation_budget.active());
    let response: Response | undefined;
    let sent_at_ms = this.clock.now();
    try {
      const headers = {
        Authorization: 'Bearer ' + this.#api_key,
        'Content-Type': 'application/json',
        Accept: 'application/json'
      };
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
        const limit_bytes = request.operation === 'claimDispatch'
          ? workerLimits.AssignmentResponseLimit : workerLimits.MaxWorkerRequestBytes;
        const body = await HttpResponseBody.readJson(response, limit_bytes);
        if (!budget.active()) return undefined;
        const value = ProtocolValidator.decodeStrict<Result>(schema, body);
        validate?.(value);
        return budget.active() ? { status, value, sent_at_ms } : undefined;
      }
      await HttpResponseBody.discard(response.body);
      if (!budget.active() || status === 429 || status >= 500 || schema === undefined && status >= 200 && status < 300) return undefined;
      return { status, sent_at_ms };
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) throw error;
      if (request.operation === 'registerWorker' && response?.status === 200 && budget.active() &&
          !(error instanceof InterruptedBody)) {
        throw new WorkerProtocolError('Invalid worker registration response');
      }
      // A network failure or a malformed acknowledgement can follow a durable commit.
      return undefined;
    } finally {
      budget.close();
    }
  }
}
