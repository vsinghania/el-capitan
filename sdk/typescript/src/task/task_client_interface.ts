import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  ListTaskAttemptsQuery,
  ListTasksQuery,
  SubmitTaskRequest,
  SubmitTaskResult,
  TaskAttemptPage,
  TaskExecution,
  TaskPage
} from './types/task.types.js';

export interface TaskClientInterface {
  submit(input: SubmitTaskRequest, options?: RequestOptions): Promise<SubmitTaskResult>;
  get(task_id: string, options?: RequestOptions): Promise<TaskExecution>;
  list(query?: ListTasksQuery, options?: RequestOptions): Promise<TaskPage>;
  listAttempts(task_id: string, query?: ListTaskAttemptsQuery, options?: RequestOptions): Promise<TaskAttemptPage>;
}
