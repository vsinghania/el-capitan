import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicOperations } from '../transport/public_operations.js';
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
  constructor(private readonly operations: PublicOperations) {}

  list(
    task_id: string,
    query: ListTaskSuspensionsQuery = {},
    options?: RequestOptions
  ): Promise<TaskSuspensionPage> {
    return this.operations.read('listTaskSuspensions', { path: { task_id }, query }, options);
  }

  get(task_id: string, suspension_id: string, options?: RequestOptions): Promise<TaskSuspension> {
    return this.operations.read(
      'getTaskSuspension',
      {
        path: { task_id, suspension_id },
        max_response_bytes: GET_SUSPENSION_RESPONSE_BYTES
      },
      options
    );
  }

  resume(
    task_id: string,
    suspension_id: string,
    input: ResumeTaskRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition> {
    return this.operations.mutate<TaskSuspensionTransition, TaskSuspensionTransition>(
      'resumeTaskSuspension',
      {
        input,
        replay: 'durable_mutation',
        path: { task_id, suspension_id },
        max_response_bytes: TRANSITION_RESPONSE_BYTES,
        limits: {
          body_bytes: RESUME_BODY_BYTES,
          json_fields: { input: MAX_RESUME_INPUT_BYTES }
        }
      },
      (_status, transition) => transition,
      options
    );
  }

  terminate(
    task_id: string,
    suspension_id: string,
    input: TerminateTaskSuspensionRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition> {
    return this.operations.mutate<TaskSuspensionTransition, TaskSuspensionTransition>(
      'terminateTaskSuspension',
      {
        input,
        replay: 'durable_mutation',
        path: { task_id, suspension_id },
        max_response_bytes: TRANSITION_RESPONSE_BYTES,
        limits: {
          body_bytes: TERMINATE_BODY_BYTES,
          text_field: { name: 'reason', max_bytes: MAX_TERMINATION_REASON_BYTES }
        }
      },
      (_status, transition) => transition,
      options
    );
  }
}
