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
    request: PreparedWorkerRequest, signal: AbortSignal, validate?: (result: Result) => void
  ): Promise<WorkerReply<Result>> {
    let delay_ms = 200;
    let ambiguous = false;
    while (!signal.aborted) {
      const attempt = await this.attempt(request, signal, validate);
      if (attempt !== undefined) return { ...attempt, ambiguous };
      ambiguous = true;
      await this.clock.pause(delay_ms / 2 + Math.random() * delay_ms / 2, signal);
      delay_ms = Math.min(2000, delay_ms * 2);
    }
    return { status: 0, sent_at_ms: this.clock.now(), ambiguous };
  }

  private async attempt<Result>(
    request: PreparedWorkerRequest, signal: AbortSignal, validate?: (result: Result) => void
  ): Promise<Omit<WorkerReply<Result>, 'ambiguous'> | undefined> {
    const operation = workerOperations[request.operation];
    const replies: Readonly<Record<number, WireReference | null>> = operation.responses;
    const budget = new WorkerBudget(5000, signal);
    let response: Response | undefined;
    let sent_at_ms = this.clock.now();
    try {
      const headers = {
        Authorization: 'Bearer ' + this.#api_key,
        'Content-Type': 'application/json',
        Accept: 'application/json'
      };
      sent_at_ms = this.clock.now();
      response = await this.sendHttp(this.endpoint + operation.path, {
        method: operation.method, headers, body: request.body, redirect: 'manual', signal: budget.signal
      });
      const status = response.status;
      if (status === 401) {
        await HttpResponseBody.discard(response.body);
        throw new WorkerAuthenticationError();
      }
      const schema = replies[status];
      if (schema) {
        const limit_bytes = request.operation === 'claimDispatch'
          ? workerLimits.AssignmentResponseLimit : workerLimits.MaxWorkerRequestBytes;
        const value = ProtocolValidator.decodeStrict<Result>(schema, await HttpResponseBody.readJson(response, limit_bytes));
        validate?.(value);
        return { status, value, sent_at_ms };
      }
      await HttpResponseBody.discard(response.body);
      if (status === 429 || status >= 500 || schema === undefined && status >= 200 && status < 300) return undefined;
      return { status, sent_at_ms };
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) throw error;
      if (request.operation === 'registerWorker' && response?.status === 200 && !budget.signal.aborted &&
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
