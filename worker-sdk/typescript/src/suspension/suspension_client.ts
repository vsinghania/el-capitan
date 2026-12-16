import { RequestValidationError } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { SuspensionResponse as Response } from './suspension_response.js';
import type { SuspensionClientInterface } from './suspension_client_interface.js';
import type {
  ListTaskSuspensionsQuery,
  ResumeTaskRequest,
  TaskSuspension,
  TaskSuspensionPage,
  TaskSuspensionTransition,
  TerminateTaskSuspensionRequest
} from './types/suspension.types.js';

const GET_SUSPENSION_RESPONSE_BYTES = (448 + 32) << 10;
const TRANSITION_RESPONSE_BYTES = 4 << 10;
const MAX_RESUME_INPUT_BYTES = 64 << 10;
const RESUME_BODY_BYTES = (64 + 4) << 10;
const MAX_TERMINATION_REASON_BYTES = 4 << 10;
// JSON escapes can consume up to six bytes per byte of the reason.
const TERMINATE_BODY_BYTES = MAX_TERMINATION_REASON_BYTES * 6 + (4 << 10);

export class SuspensionClient implements SuspensionClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  list(
    task_id: string,
    query: ListTaskSuspensionsQuery = {},
    options?: RequestOptions
  ): Promise<TaskSuspensionPage> {
    return this.api.get(
      () => Request.query(this.suspensionsPath(task_id), query, 'limit', 'after_number'),
      json => Response.taskSuspensionPage(json),
      options
    );
  }

  get(task_id: string, suspension_id: string, options?: RequestOptions): Promise<TaskSuspension> {
    return this.api.get(
      () => this.suspensionPath(task_id, suspension_id),
      json => Response.taskSuspension(json),
      options,
      GET_SUSPENSION_RESPONSE_BYTES
    );
  }

  resume(
    task_id: string,
    suspension_id: string,
    input: ResumeTaskRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition> {
    return this.api.execute(
      () => {
        const fields = Request.fields(input, 'input', 'idempotency_key');
        Request.checkJsonSize(fields.input, MAX_RESUME_INPUT_BYTES);
        return {
          method: 'POST',
          path: this.suspensionPath(task_id, suspension_id) + '/resume',
          ...Request.mutation(fields, RESUME_BODY_BYTES),
          replay: 'durable_mutation',
          success_statuses: [200],
          max_response_bytes: TRANSITION_RESPONSE_BYTES,
          decode: (_status, json) => Response.taskSuspensionTransition(json)
        };
      },
      options
    );
  }

  terminate(
    task_id: string,
    suspension_id: string,
    input: TerminateTaskSuspensionRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition> {
    return this.api.execute(
      () => {
        const fields = Request.fields(input, 'reason', 'idempotency_key');
        if (typeof fields.reason !== 'string' || new TextEncoder().encode(fields.reason).length > MAX_TERMINATION_REASON_BYTES) {
          throw new RequestValidationError('Termination reason exceeds the request limit or is not a string');
        }
        return {
          method: 'POST',
          path: this.suspensionPath(task_id, suspension_id) + '/terminate',
          ...Request.mutation(fields, TERMINATE_BODY_BYTES),
          replay: 'durable_mutation',
          success_statuses: [200],
          max_response_bytes: TRANSITION_RESPONSE_BYTES,
          decode: (_status, json) => Response.taskSuspensionTransition(json)
        };
      },
      options
    );
  }

  private suspensionsPath(task_id: string): string {
    return '/v1/tasks/' + Request.idSegment(task_id) + '/suspensions';
  }

  private suspensionPath(task_id: string, suspension_id: string): string {
    return this.suspensionsPath(task_id) + '/' + Request.idSegment(suspension_id);
  }
}
