import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  ListTaskSuspensionsQuery,
  ResumeTaskRequest,
  TaskSuspension,
  TaskSuspensionPage,
  TaskSuspensionTransition,
  TerminateTaskSuspensionRequest
} from './types/suspension.types.js';

export interface SuspensionClientInterface {
  list(task_id: string, query?: ListTaskSuspensionsQuery, options?: RequestOptions): Promise<TaskSuspensionPage>;
  get(task_id: string, suspension_id: string, options?: RequestOptions): Promise<TaskSuspension>;
  resume(
    task_id: string,
    suspension_id: string,
    input: ResumeTaskRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition>;
  terminate(
    task_id: string,
    suspension_id: string,
    input: TerminateTaskSuspensionRequest,
    options?: RequestOptions
  ): Promise<TaskSuspensionTransition>;
}
