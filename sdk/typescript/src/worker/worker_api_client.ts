import type { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import type { EngineConnection } from '../common/types/engine_connection.types.js';
import { MAX_PROTOCOL_DURATION_MS, ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import { WireJson } from '../protocol/wire_json.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { HttpTransport } from '../transport/http_transport.js';
import { InterruptedBody } from '../transport/http_response_body.js';
import type { HttpResponse } from '../transport/http_response_body.js';
import type {
  Assignment,
  AttemptOwner,
  CheckpointResult,
  CheckpointWrite,
  ClaimRequest,
  CompletionRequest,
  LeaseTiming,
  PreparedCheckpoint,
  PreparedCompletion,
  PreparedSuspension,
  RegistrationResult,
  SuspensionRequest,
  SuspensionResult,
  WorkerApiInterface,
  WorkerRegistration,
  WorkerReply
} from './worker_api_interface.js';
import {
  MAX_ASSIGNMENT_RESPONSE_BYTES,
  MAX_CHECKPOINT_BODY_BYTES,
  MAX_RESULT_BYTES,
  MAX_SUSPENSION_BODY_BYTES,
  MAX_WORKER_REQUEST_BYTES,
  WorkerDocuments
} from './worker_documents.js';
import { WorkerResponses } from './worker_responses.js';
import { WorkerAuthenticationError, WorkerProtocolError } from './worker_errors.js';

const WORKER_HTTP_ATTEMPT_TIMEOUT_MS = 5000;
const WORKER_RETRY_INITIAL_BACKOFF_MS = 200;
const WORKER_RETRY_MAX_BACKOFF_MS = 2000;
const REGISTRATION_PATH = '/v1/workers/register';

interface WorkerPost<Result> {
  readonly path: string;
  readonly body: string;
  readonly accepts_empty?: boolean;
  readonly max_response_bytes?: number;
  readonly decode?: (json: JSONValue) => Result;
}

type WorkerAttemptResult<Result> = Omit<WorkerReply<Result>, 'ambiguous'>;

export class WorkerApiClient implements WorkerApiInterface {
  private constructor(
    private readonly transport: HttpTransport,
    private readonly clock: Clock
  ) {}

  static create(
    connection: EngineConnection,
    clock: Clock,
    send_http = globalThis.fetch
  ): WorkerApiClient {
    return new WorkerApiClient(HttpTransport.create(connection, clock, send_http), clock);
  }

  registerWorker(request: WorkerRegistration, budget: OperationBudget): Promise<WorkerReply<RegistrationResult>> {
    return this.execute(
      {
        path: REGISTRATION_PATH,
        body: WorkerDocuments.encode(WorkerDocuments.registrationFields(request)),
        decode: json => WorkerResponses.registration(json)
      },
      budget
    );
  }

  claimAssignment(request: ClaimRequest, budget: OperationBudget): Promise<WorkerReply<Assignment>> {
    const claim = {
      worker_id: Fields.id(request.worker_id),
      request_id: Fields.id(request.request_id),
      dispatch_id: Fields.id(request.dispatch_id),
      task_id: Fields.id(request.task_id),
      definition_version_id: Fields.versionId(request.definition_version_id)
    };
    return this.execute(
      {
        path: '/v1/workers/claim',
        body: WorkerDocuments.encode(claim),
        max_response_bytes: MAX_ASSIGNMENT_RESPONSE_BYTES,
        accepts_empty: true,
        decode: json => WorkerResponses.assignment(json, claim)
      },
      budget
    );
  }

  renewLease(owner: AttemptOwner, budget: OperationBudget): Promise<WorkerReply<LeaseTiming>> {
    return this.execute(
      {
        path: '/v1/workers/heartbeat',
        body: WorkerDocuments.encode(this.encodeOwner(owner)),
        decode: json => WorkerResponses.renewal(json)
      },
      budget
    );
  }

  prepareCheckpoint(request: CheckpointWrite): PreparedCheckpoint {
    WorkerDocuments.checkpoint(request.state);
    const body = WorkerDocuments.encode(
      {
        ...this.encodeCheckpointIdentity(request),
        state: request.state
      },
      MAX_CHECKPOINT_BODY_BYTES
    );
    return Object.freeze({ body, expected_checkpoint_revision: request.expected_checkpoint_revision });
  }

  saveCheckpoint(request: PreparedCheckpoint, budget: OperationBudget): Promise<WorkerReply<CheckpointResult>> {
    const { body, expected_checkpoint_revision } = request;
    return this.execute(
      {
        path: '/v1/workers/checkpoint',
        body,
        decode: json => this.confirmCheckpoint(json, expected_checkpoint_revision)
      },
      budget
    );
  }

  prepareCompletion(request: CompletionRequest): PreparedCompletion {
    const owner = this.encodeOwner(request);
    if (Object.hasOwn(request, 'result') === Object.hasOwn(request, 'error_code')) {
      throw new TypeError('Expected one worker completion mode');
    }
    if (Object.hasOwn(request, 'result')) {
      WorkerDocuments.validate(request.result, MAX_RESULT_BYTES);
      const body = WorkerDocuments.encode({ ...owner, result: request.result });
      return Object.freeze({ body, kind: 'completion' });
    }
    const error_code = Fields.oneOf(
      request.error_code,
      'handler_failed',
      'retryable_failure',
      'permanent_failure',
      'invalid_result',
      'handler_panicked'
    );
    const body = WorkerDocuments.encode({ ...owner, error_code });
    return Object.freeze({ body, kind: 'completion' });
  }

  completeAssignment(request: PreparedCompletion, budget: OperationBudget): Promise<WorkerReply<never>> {
    return this.execute(
      {
        path: '/v1/workers/complete',
        body: request.body,
        accepts_empty: true
      },
      budget
    );
  }

  prepareSuspension(request: SuspensionRequest): PreparedSuspension {
    WorkerDocuments.checkpoint(request.checkpoint);
    WorkerDocuments.suspension(request.request);
    const body = WorkerDocuments.encode(
      {
        ...this.encodeCheckpointIdentity(request),
        checkpoint: request.checkpoint,
        request: request.request,
        ...this.encodeSuspensionOptions(request)
      },
      MAX_SUSPENSION_BODY_BYTES
    );
    return Object.freeze({ body, kind: 'suspension' });
  }

  suspendAssignment(request: PreparedSuspension, budget: OperationBudget): Promise<WorkerReply<SuspensionResult>> {
    return this.execute(
      {
        path: '/v1/workers/suspend',
        body: request.body,
        decode: json => WorkerResponses.suspension(json)
      },
      budget
    );
  }

  private encodeOwner(owner: AttemptOwner) {
    return {
      worker_id: Fields.id(owner.worker_id),
      task_id: Fields.id(owner.task_id),
      attempt_id: Fields.id(owner.attempt_id),
      fencing_token: Fields.encodeInt64(owner.fencing_token, 1n)
    };
  }

  private encodeCheckpointIdentity(request: CheckpointWrite | SuspensionRequest) {
    return {
      ...this.encodeOwner(request),
      operation_id: Fields.id(request.operation_id),
      expected_checkpoint_revision: Fields.encodeInt64(request.expected_checkpoint_revision, 0n),
      ...(Object.hasOwn(request, 'consume_resume_input')
        ? { consume_resume_input: Fields.boolean(request.consume_resume_input) }
        : {})
    };
  }

  private encodeSuspensionOptions(request: SuspensionRequest): Record<string, unknown> {
    const options: Record<string, unknown> = {};
    if (Object.hasOwn(request, 'resume_input_schema')) {
      const schema = request.resume_input_schema;
      if (typeof schema !== 'boolean') {
        WireJson.ownFields(schema);
      }
      WorkerDocuments.suspension(schema);
      options.resume_input_schema = schema;
    }
    if (Object.hasOwn(request, 'timeout_ms')) {
      const timeout = request.timeout_ms;
      if (typeof timeout !== 'number' || !Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_PROTOCOL_DURATION_MS) {
        throw new RangeError('Invalid suspension timeout');
      }
      options.timeout_ms = timeout;
    }
    if (Object.hasOwn(request, 'invalid_payload')) {
      options.invalid_payload = Fields.boolean(request.invalid_payload);
    }
    return options;
  }

  private confirmCheckpoint(json: JSONValue, expected_revision: bigint): CheckpointResult {
    const fields = Fields.exact(json, 'checkpoint_revision');
    const checkpoint_revision = Fields.int64(fields.checkpoint_revision, 1n);
    if (checkpoint_revision !== expected_revision + 1n) {
      throw new TypeError('Inconsistent checkpoint revision');
    }
    return { checkpoint_revision };
  }

  private async execute<Result>(
    request: WorkerPost<Result>,
    operation_budget: OperationBudget
  ): Promise<WorkerReply<Result>> {
    let delay_ms = WORKER_RETRY_INITIAL_BACKOFF_MS;
    let ambiguous = false;
    while (operation_budget.active()) {
      const attempt = await this.sendWorkerRequestAttempt(request, operation_budget);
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
    request: WorkerPost<Result>,
    operation_budget: OperationBudget
  ): Promise<WorkerAttemptResult<Result> | undefined> {
    const attempt_budget = new OperationBudget(this.clock, operation_budget, WORKER_HTTP_ATTEMPT_TIMEOUT_MS);
    let response: HttpResponse | undefined;
    try {
      response = await this.transport.send({ method: 'POST', path: request.path, body: request.body }, attempt_budget);
      if (response === undefined) {
        return undefined;
      }
      return await this.interpretWorkerResponse(request, response, attempt_budget);
    } catch (error) {
      this.throwTerminalAttemptFailure(request.path, response, attempt_budget, error);
      // A network failure or a malformed acknowledgement can follow a durable commit.
      return undefined;
    } finally {
      attempt_budget.close();
    }
  }

  private async interpretWorkerResponse<Result>(
    request: WorkerPost<Result>,
    response: HttpResponse,
    attempt_budget: OperationBudget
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

    if (status === 200 && request.decode !== undefined) {
      const body = await response.readJson(request.max_response_bytes ?? MAX_WORKER_REQUEST_BYTES);
      if (!attempt_budget.active()) {
        return undefined;
      }
      const value = request.decode(body);
      return attempt_budget.active() ? { status, value, sent_at_ms } : undefined;
    }

    await response.discard();
    const empty_acknowledgement = status === 204 && request.accepts_empty === true;
    if (!attempt_budget.active() || this.isAmbiguousStatus(status, !empty_acknowledgement)) {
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

  private isAmbiguousStatus(status: number, unexpected_response: boolean): boolean {
    return status === 429 || status >= 500 || (unexpected_response && status >= 200 && status < 300);
  }

  private throwTerminalAttemptFailure(
    path: string,
    response: HttpResponse | undefined,
    attempt_budget: OperationBudget,
    error: unknown
  ): void {
    if (error instanceof WorkerAuthenticationError) {
      throw error;
    }
    if (path === REGISTRATION_PATH && response?.status === 200 && attempt_budget.active() &&
        !(error instanceof InterruptedBody)) {
      throw new WorkerProtocolError('Invalid worker registration response');
    }
  }
}
