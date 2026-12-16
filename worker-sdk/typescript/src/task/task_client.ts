import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicOperations } from '../transport/public_operations.js';
import type { TaskClientInterface } from './task_client_interface.js';
import type {
  ListTaskAttemptsQuery,
  ListTasksQuery,
  SubmitTaskRequest,
  SubmitTaskResult,
  TaskAttemptPage,
  TaskExecution,
  TaskPage
} from './types/task.types.js';

const MAX_TASK_INPUT_BYTES = 64 << 10;
const TASK_SUBMISSION_BODY_BYTES = (64 + 4) << 10;

export class TaskClient implements TaskClientInterface {
  constructor(private readonly operations: PublicOperations) {}

  submit(input: SubmitTaskRequest, options?: RequestOptions): Promise<SubmitTaskResult> {
    return this.operations.mutate<TaskExecution, SubmitTaskResult>(
      'submitTask',
      {
        input,
        replay: 'durable_mutation',
        allow_correlation: true,
        limits: {
          body_bytes: TASK_SUBMISSION_BODY_BYTES,
          json_fields: { input: MAX_TASK_INPUT_BYTES }
        }
      },
      (status, task) => ({ task, created: status === 202 }),
      options
    );
  }

  get(task_id: string, options?: RequestOptions): Promise<TaskExecution> {
    return this.operations.read('getTask', { path: { task_id } }, options);
  }

  list(query: ListTasksQuery = {}, options?: RequestOptions): Promise<TaskPage> {
    return this.operations.read('listTasks', { query }, options);
  }

  listAttempts(
    task_id: string,
    query: ListTaskAttemptsQuery = {},
    options?: RequestOptions
  ): Promise<TaskAttemptPage> {
    return this.operations.read('listTaskAttempts', { path: { task_id }, query }, options);
  }
}
