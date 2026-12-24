import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { TaskDefinitionResponse } from '../task_definition/task_definition_response.js';
import type {
  ActiveTaskSuspension,
  TaskAttempt,
  TaskAttemptPage,
  TaskExecution,
  TaskPage,
  TaskStatus
} from './types/task.types.js';

export class TaskResponse {
  static activeTaskSuspension(value: JSONValue | undefined): ActiveTaskSuspension {
    const fields = Fields.object(value);
    const result: ActiveTaskSuspension = {
      id: Fields.id(fields.id),
      suspended_at: Fields.timestamp(fields.suspended_at),
      expires_at: Fields.nullableTimestamp(fields.expires_at),
    };
    if (fields.request !== undefined) {
      result.request = Fields.json(fields.request);
    }
    return result;
  }

  static taskExecution(value: JSONValue | undefined): TaskExecution {
    const fields = Fields.object(value);
    const result: TaskExecution = {
      id: Fields.id(fields.id),
      status: this.status(fields.status),
      attempt_count: Fields.integer(fields.attempt_count),
      correlation_id: Fields.string(fields.correlation_id, /^[\s\S]{1,128}(?![\s\S])/),
      created_at: Fields.timestamp(fields.created_at),
      updated_at: Fields.timestamp(fields.updated_at),
      definition: TaskDefinitionResponse.definitionReference(fields.definition),
      definition_version_id: Fields.versionId(fields.definition_version_id),
      execution_policy: TaskDefinitionResponse.taskDefinitionPolicy(fields.execution_policy),
      checkpoint_revision: Fields.int64(fields.checkpoint_revision),
      failure_count: Fields.integer(fields.failure_count),
      suspension_count: Fields.integer(fields.suspension_count),
      has_pending_resume: Fields.boolean(fields.has_pending_resume),
    };
    if (fields.workflow_run_id !== undefined) {
      result.workflow_run_id = Fields.id(fields.workflow_run_id);
    }
    if (fields.result !== undefined) {
      result.result = Fields.json(fields.result);
    }
    if (fields.error_code !== undefined) {
      result.error_code = Fields.oneOf(
      fields.error_code,
      'handler_failed',
      'permanent_failure',
      'invalid_result',
      'handler_panicked',
      'attempts_exhausted',
      'invalid_suspension',
      'suspension_budget_exhausted',
      'task_timeout',
      'suspension_timeout',
      'suspension_terminated',
      'input_mapping_failed',
      'invalid_task_input',
      'dependency_failed'
    );
    }
    if (fields.next_eligible_at !== undefined) {
      result.next_eligible_at = Fields.timestamp(fields.next_eligible_at);
    }
    if (fields.input !== undefined) {
      result.input = Fields.json(fields.input);
    }
    if (fields.checkpoint_updated_at !== undefined) {
      result.checkpoint_updated_at = Fields.timestamp(fields.checkpoint_updated_at);
    }
    if (fields.suspension !== undefined) {
      result.suspension = this.activeTaskSuspension(fields.suspension);
    }
    return result;
  }

  static taskPage(value: JSONValue | undefined): TaskPage {
    const fields = Fields.object(value);
    const result: TaskPage = {
      items: Fields.array(fields.items, item => this.taskExecution(item), 100),
    };
    if (fields.next_after_id !== undefined) {
      result.next_after_id = Fields.id(fields.next_after_id);
    }
    return result;
  }

  static taskAttemptPage(value: JSONValue | undefined): TaskAttemptPage {
    const fields = Fields.object(value);
    const result: TaskAttemptPage = {
      items: Fields.array(fields.items, item => this.taskAttempt(item), 100),
    };
    if (fields.next_after_number !== undefined) {
      result.next_after_number = Fields.integer(fields.next_after_number, 1);
    }
    return result;
  }

  static taskAttempt(value: JSONValue | undefined): TaskAttempt {
    const fields = Fields.object(value);
    const result: TaskAttempt = {
      id: Fields.id(fields.id),
      number: Fields.integer(fields.number, 1),
      worker_id: Fields.id(fields.worker_id),
      fencing_token: Fields.int64(fields.fencing_token, 1n),
      status: Fields.oneOf(fields.status, 'running', 'succeeded', 'failed', 'lease_expired', 'timed_out', 'suspended'),
      started_at: Fields.timestamp(fields.started_at),
      deadline_at: Fields.timestamp(fields.deadline_at),
      lease_expires_at: Fields.timestamp(fields.lease_expires_at),
    };
    if (fields.last_heartbeat_at !== undefined) {
      result.last_heartbeat_at = Fields.timestamp(fields.last_heartbeat_at);
    }
    if (fields.finished_at !== undefined) {
      result.finished_at = Fields.timestamp(fields.finished_at);
    }
    if (fields.error_code !== undefined) {
      result.error_code = Fields.oneOf(
      fields.error_code,
      'handler_failed',
      'retryable_failure',
      'permanent_failure',
      'invalid_result',
      'handler_panicked',
      'lease_expired',
      'timed_out'
    );
    }
    return result;
  }

  static status(value: unknown): TaskStatus {
    return Fields.oneOf(
      value,
      'blocked',
      'queued',
      'running',
      'retry_wait',
      'succeeded',
      'failed',
      'suspended',
      'skipped',
    );
  }
}
