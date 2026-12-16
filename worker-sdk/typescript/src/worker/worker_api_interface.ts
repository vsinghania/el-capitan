import type { OperationBudget } from '../common/operation_budget.js';
import type { DefinitionReference } from '../task_definition/types/task_definition.types.js';
import type { PendingResumeInput, WorkerTask } from './types/worker.types.js';

export type CompletionCode = 'handler_failed' | 'retryable_failure' | 'permanent_failure' |
  'invalid_result' | 'handler_panicked';

export interface WorkerRegistration {
  readonly worker_id: string;
  readonly capabilities: readonly DefinitionReference[];
}

export interface RegisteredSubscription {
  readonly definition: DefinitionReference;
  readonly definition_version_id: string;
  readonly content_hash: string;
  readonly queue: string;
}

export interface RegistrationResult {
  readonly tenant_id: string;
  readonly subscriptions: readonly RegisteredSubscription[];
}

export interface ClaimRequest {
  readonly worker_id: string;
  readonly request_id: string;
  readonly dispatch_id: string;
  readonly task_id: string;
  readonly definition_version_id: string;
}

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

interface CheckpointIdentity extends AttemptOwner {
  readonly operation_id: string;
  readonly expected_checkpoint_revision: bigint;
  readonly consume_resume_input?: boolean;
}

export interface CheckpointWrite extends CheckpointIdentity {
  readonly state: unknown;
}

export type CompletionRequest = AttemptOwner & (
  | { readonly result: unknown; readonly error_code?: never }
  | { readonly result?: never; readonly error_code: CompletionCode }
);

export interface SuspensionRequest extends CheckpointIdentity {
  readonly checkpoint: unknown;
  readonly request: unknown;
  readonly resume_input_schema?: unknown;
  readonly timeout_ms?: number;
  readonly invalid_payload?: boolean;
}

export interface CheckpointResult {
  readonly checkpoint_revision: bigint;
}

export type SuspensionResult =
  | { readonly suspension_id: string }
  | { readonly error_code: 'invalid_suspension' | 'suspension_budget_exhausted' };

export interface PreparedCheckpoint {
  readonly body: string;
  readonly expected_checkpoint_revision: bigint;
}

export interface PreparedCompletion {
  readonly body: string;
  readonly kind: 'completion';
}

export interface PreparedSuspension {
  readonly body: string;
  readonly kind: 'suspension';
}

export interface WorkerReply<Result> {
  readonly status: number;
  readonly value?: Result;
  readonly sent_at_ms: number;
  readonly ambiguous: boolean;
}

export interface WorkerApiInterface {
  registerWorker(request: WorkerRegistration, budget: OperationBudget): Promise<WorkerReply<RegistrationResult>>;
  claimAssignment(request: ClaimRequest, budget: OperationBudget): Promise<WorkerReply<Assignment>>;
  renewLease(owner: AttemptOwner, budget: OperationBudget): Promise<WorkerReply<LeaseTiming>>;
  prepareCheckpoint(request: CheckpointWrite): PreparedCheckpoint;
  saveCheckpoint(request: PreparedCheckpoint, budget: OperationBudget): Promise<WorkerReply<CheckpointResult>>;
  prepareCompletion(request: CompletionRequest): PreparedCompletion;
  completeAssignment(request: PreparedCompletion, budget: OperationBudget): Promise<WorkerReply<never>>;
  prepareSuspension(request: SuspensionRequest): PreparedSuspension;
  suspendAssignment(request: PreparedSuspension, budget: OperationBudget): Promise<WorkerReply<SuspensionResult>>;
}
