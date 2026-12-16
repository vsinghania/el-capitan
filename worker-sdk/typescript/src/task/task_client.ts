import { RequestValidationError } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { TaskResponse as Response } from './task_response.js';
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
  constructor(private readonly api: PublicApiClient) {}

  submit(input: SubmitTaskRequest, options?: RequestOptions): Promise<SubmitTaskResult> {
    return this.api.execute(
      () => {
        const fields = Request.fields(input, 'definition', 'input', 'execution_policy', 'idempotency_key', 'correlation_id');
        fields.definition = Request.definitionReference(fields.definition);
        Request.checkJsonSize(fields.input, MAX_TASK_INPUT_BYTES);
        return {
          method: 'POST',
          path: '/v1/tasks',
          ...Request.mutation(fields, TASK_SUBMISSION_BODY_BYTES, true),
          replayable: true,
          success_statuses: [200, 202],
          decode: (status, json) => ({ task: Response.taskExecution(json), created: status === 202 })
        };
      },
      options
    );
  }

  get(task_id: string, options?: RequestOptions): Promise<TaskExecution> {
    return this.api.get(() => this.taskPath(task_id), json => Response.taskExecution(json), options);
  }

  list(query: ListTasksQuery = {}, options?: RequestOptions): Promise<TaskPage> {
    return this.api.get(
      () => this.listPath(query),
      json => Response.taskPage(json),
      options
    );
  }

  listAttempts(
    task_id: string,
    query: ListTaskAttemptsQuery = {},
    options?: RequestOptions
  ): Promise<TaskAttemptPage> {
    return this.api.get(
      () => Request.query(this.taskPath(task_id) + '/attempts', query, 'limit', 'after_number'),
      json => Response.taskAttemptPage(json),
      options
    );
  }

  private listPath(query: ListTasksQuery): string {
    const fields = Request.fields(query, 'limit', 'after_id', 'status');
    if (Object.hasOwn(fields, 'status')) {
      try {
        Response.status(fields.status);
      } catch {
        throw new RequestValidationError('Invalid task status filter');
      }
    }
    return Request.query('/v1/tasks', fields, 'limit', 'after_id', 'status');
  }

  private taskPath(task_id: string): string {
    return '/v1/tasks/' + Request.idSegment(task_id);
  }
}
