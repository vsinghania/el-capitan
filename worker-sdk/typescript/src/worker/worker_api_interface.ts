import type { WorkerCompletion } from '../protocol/http-models.gen.js';
import type { workerOperations } from '../protocol/worker-contracts.gen.js';
import type { OperationBudget } from '../common/operation_budget.js';
import type { PendingResumeInput, WorkerTask } from './types/worker.types.js';

export type WorkerOperationName = keyof typeof workerOperations;
export type CompletionCode = NonNullable<WorkerCompletion['error_code']>;

export interface AttemptOwner {
  readonly worker_id: string;
  readonly task_id: string;
  readonly attempt_id: string;
  readonly fencing_token: bigint;
}

export interface LeaseTiming {
  readonly lease_expires_at: string;
  readonly deadline_at: string;
  readonly lease_remaining_ms: number;
  readonly deadline_remaining_ms: number;
}

export interface Assignment extends Omit<WorkerTask, 'definition' | 'checkpoint' | 'checkpoint_state'>, LeaseTiming {
  readonly heartbeat_interval_ms: number;
  readonly checkpoint?: WorkerTask['checkpoint_state'];
  readonly pending_resume?: PendingResumeInput;
}

export interface PreparedWorkerRequest {
  readonly operation: WorkerOperationName;
  readonly body: string;
}

export interface WorkerReply<Result> {
  readonly status: number;
  readonly value?: Result;
  readonly sent_at_ms: number;
  readonly ambiguous: boolean;
}

export interface WorkerApiInterface {
  prepare(operation: WorkerOperationName, data: object): PreparedWorkerRequest;
  send<Result>(
    request: PreparedWorkerRequest,
    budget: OperationBudget,
    validate?: (result: Result) => void
  ): Promise<WorkerReply<Result>>;
}
