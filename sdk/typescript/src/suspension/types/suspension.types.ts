import type { JsonSchema, JsonValue } from '../../common/types/json.types.js';

export type SuspensionStatus = 'waiting' | 'resumed' | 'expired' | 'terminated';

export interface TaskSuspensionSummary {
  id: string;
  attempt_id: string;
  number: number;
  status: SuspensionStatus;
  checkpoint_revision: bigint;
  suspended_at: string;
  expires_at: string | null;
  resumed_at?: string;
  resume_input_acknowledged_at?: string;
  expired_at?: string;
  terminated_at?: string;
}

export interface TaskSuspension extends TaskSuspensionSummary {
  checkpoint: JsonValue;
  request: JsonValue;
  resume_input_schema?: JsonSchema;
  resume_input?: JsonValue;
  termination_reason?: string;
}

export interface TaskSuspensionPage {
  items: TaskSuspensionSummary[];
  next_after_number?: number;
}

export interface ListTaskSuspensionsQuery {
  limit?: number;
  after_number?: number;
}

export interface ResumeTaskRequest {
  idempotency_key: string;
  input: JsonValue;
}

export interface TerminateTaskSuspensionRequest {
  idempotency_key: string;
  reason: string;
}

export interface TaskSuspensionTransition {
  suspension_id: string;
  status: 'resumed' | 'terminated';
  dispatch_id?: string;
}
