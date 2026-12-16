import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import type {
  TaskSuspension,
  TaskSuspensionPage,
  TaskSuspensionSummary,
  TaskSuspensionTransition
} from './types/suspension.types.js';

export class SuspensionResponse {
  static taskSuspensionSummary(value: JSONValue | undefined): TaskSuspensionSummary {
    const fields = Fields.object(value);
    const result: TaskSuspensionSummary = {
      id: Fields.id(fields.id),
      attempt_id: Fields.id(fields.attempt_id),
      number: Fields.integer(fields.number, 1),
      status: Fields.oneOf(fields.status, 'waiting', 'resumed', 'expired', 'terminated'),
      checkpoint_revision: Fields.int64(fields.checkpoint_revision, 1n),
      suspended_at: Fields.timestamp(fields.suspended_at),
      expires_at: Fields.nullableTimestamp(fields.expires_at),
    };
    if (fields.resumed_at !== undefined) {
      result.resumed_at = Fields.timestamp(fields.resumed_at);
    }
    if (fields.resume_input_acknowledged_at !== undefined) {
      result.resume_input_acknowledged_at = Fields.timestamp(fields.resume_input_acknowledged_at);
    }
    if (fields.expired_at !== undefined) {
      result.expired_at = Fields.timestamp(fields.expired_at);
    }
    if (fields.terminated_at !== undefined) {
      result.terminated_at = Fields.timestamp(fields.terminated_at);
    }
    return result;
  }

  static taskSuspension(value: JSONValue | undefined): TaskSuspension {
    const fields = Fields.object(value);
    const result: TaskSuspension = {
      ...this.taskSuspensionSummary(value),
      checkpoint: Fields.json(fields.checkpoint),
      request: Fields.json(fields.request),
    };
    if (fields.resume_input_schema !== undefined) {
      result.resume_input_schema = Fields.schema(fields.resume_input_schema);
    }
    if (fields.resume_input !== undefined) {
      result.resume_input = Fields.json(fields.resume_input);
    }
    if (fields.termination_reason !== undefined) {
      result.termination_reason = Fields.string(fields.termination_reason);
    }
    return result;
  }

  static taskSuspensionPage(value: JSONValue | undefined): TaskSuspensionPage {
    const fields = Fields.object(value);
    const result: TaskSuspensionPage = {
      items: Fields.array(fields.items, item => this.taskSuspensionSummary(item)),
    };
    if (fields.next_after_number !== undefined) {
      result.next_after_number = Fields.integer(fields.next_after_number, 1);
    }
    return result;
  }

  static taskSuspensionTransition(value: JSONValue | undefined): TaskSuspensionTransition {
    const fields = Fields.object(value);
    const result: TaskSuspensionTransition = {
      suspension_id: Fields.id(fields.suspension_id),
      status: Fields.oneOf(fields.status, 'resumed', 'terminated'),
    };
    if (fields.dispatch_id !== undefined) {
      result.dispatch_id = Fields.id(fields.dispatch_id);
    }
    return result;
  }
}
