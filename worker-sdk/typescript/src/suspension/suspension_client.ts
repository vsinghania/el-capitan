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

export class SuspensionClient implements SuspensionClientInterface {
  constructor(private readonly operations: PublicOperations) {}

  list(task_id: string, query: ListTaskSuspensionsQuery = {}, options?: RequestOptions): Promise<TaskSuspensionPage> {
    return this.operations.read('listTaskSuspensions', { path: { task_id }, query }, options);
  }

  get(task_id: string, suspension_id: string, options?: RequestOptions): Promise<TaskSuspension> {
    return this.operations.read('getTaskSuspension', { path: { task_id, suspension_id }, max_response_bytes: (448 + 32) << 10 }, options);
  }

  resume(task_id: string, suspension_id: string, input: ResumeTaskRequest, options?: RequestOptions): Promise<TaskSuspensionTransition> {
    return this.operations.mutate<TaskSuspensionTransition, TaskSuspensionTransition>('resumeTaskSuspension', {
      input,
      replay: 'durable_mutation',
      path: { task_id, suspension_id },
      max_response_bytes: 4 << 10,
      limits: { body_bytes: (64 + 4) << 10, json_fields: { input: 64 << 10 } }
    }, (_status, transition) => transition, options);
  }

  terminate(task_id: string, suspension_id: string, input: TerminateTaskSuspensionRequest, options?: RequestOptions): Promise<TaskSuspensionTransition> {
    return this.operations.mutate<TaskSuspensionTransition, TaskSuspensionTransition>('terminateTaskSuspension', {
      input,
      replay: 'durable_mutation',
      path: { task_id, suspension_id },
      max_response_bytes: 4 << 10,
      limits: { body_bytes: (4 * 6 + 4) << 10, text_field: { name: 'reason', max_bytes: 4 << 10 } }
    }, (_status, transition) => transition, options);
  }
}
