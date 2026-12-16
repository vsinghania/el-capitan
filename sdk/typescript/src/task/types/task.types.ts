import type { JsonValue } from '../../common/types/json.types.js';
import type {
  DefinitionReference,
  TaskDefinitionPolicy,
  TaskDefinitionPolicyOverrides
} from '../../task_definition/types/task_definition.types.js';

export type TaskStatus = 'blocked' | 'queued' | 'running' | 'retry_wait'
  | 'succeeded' | 'failed' | 'suspended' | 'skipped';

export type TaskAttemptStatus = 'running' | 'succeeded' | 'failed' | 'lease_expired' | 'timed_out' | 'suspended';

export interface SubmitTaskRequest {
  idempotency_key: string;
  correlation_id?: string;
  definition: DefinitionReference;
  input: JsonValue;
  execution_policy?: TaskDefinitionPolicyOverrides;
}

export interface ActiveTaskSuspension {
  id: string;
  request?: JsonValue;
  suspended_at: string;
  expires_at: string | null;
}

export interface TaskExecution {
  id: string;
  workflow_run_id?: string;
  definition: DefinitionReference;
  definition_version_id: string;
  correlation_id: string;
  input?: JsonValue;
  status: TaskStatus;
  attempt_count: number;
  failure_count: number;
  suspension_count: number;
  checkpoint_revision: bigint;
  checkpoint_updated_at?: string;
  suspension?: ActiveTaskSuspension;
  has_pending_resume: boolean;
  execution_policy: TaskDefinitionPolicy;
  next_eligible_at?: string;
  result?: JsonValue;
  error_code?: string;
  created_at: string;
  updated_at: string;
}

export interface TaskPage {
  items: TaskExecution[];
  next_after_id?: string;
}

export interface TaskAttempt {
  id: string;
  number: number;
  worker_id: string;
  fencing_token: bigint;
  status: TaskAttemptStatus;
  started_at: string;
  deadline_at: string;
  lease_expires_at: string;
  last_heartbeat_at?: string;
  finished_at?: string;
  error_code?: string;
}

export interface TaskAttemptPage {
  items: TaskAttempt[];
  next_after_number?: number;
}

export interface ListTasksQuery {
  limit?: number;
  after_id?: string;
  status?: TaskStatus;
}

export interface ListTaskAttemptsQuery {
  limit?: number;
  after_number?: number;
}

export interface SubmitTaskResult {
  task: TaskExecution;
  created: boolean;
}
