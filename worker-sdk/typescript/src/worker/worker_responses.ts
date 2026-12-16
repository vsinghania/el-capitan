import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { MAX_WORKER_SUBSCRIPTIONS } from './worker_documents.js';
import { AssignmentLease } from './assignment_lease.js';
import type { Assignment, ClaimRequest, LeaseTiming, RegistrationResult, RegisteredSubscription, SuspensionResult } from './worker_api_interface.js';

export class WorkerResponses {
  static registration(value: JSONValue): RegistrationResult {
    const fields = Fields.exact(value, 'tenant_id', 'subscriptions');
    const tenant_id = Fields.id(fields.tenant_id);
    if (!Array.isArray(fields.subscriptions) || fields.subscriptions.length === 0 ||
        fields.subscriptions.length > MAX_WORKER_SUBSCRIPTIONS) {
      throw new TypeError('Invalid number of worker subscriptions');
    }
    const subscriptions = fields.subscriptions.map(item => this.subscription(item));
    return { tenant_id, subscriptions };
  }

  private static subscription(value: JSONValue): RegisteredSubscription {
    const fields = Fields.exact(value, 'definition', 'definition_version_id', 'content_hash', 'queue');
    const definition = Fields.exact(fields.definition, 'scope', 'name', 'version');
    return {
      definition: {
        name: Fields.name(definition.name),
        version: Fields.int64(definition.version, 1n),
        ...(definition.scope === undefined ? {} : { scope: Fields.oneOf(definition.scope, 'tenant', 'global') })
      },
      definition_version_id: Fields.versionId(fields.definition_version_id),
      content_hash: Fields.hash(fields.content_hash),
      queue: Fields.string(fields.queue)
    };
  }

  static assignment(value: JSONValue, claim: ClaimRequest): Assignment {
    const fields = Fields.exact(
      value,
      'task_id',
      'attempt_id',
      'definition_version_id',
      'input',
      'correlation_id',
      'fencing_token',
      'lease_expires_at',
      'deadline_at',
      'lease_remaining_ms',
      'deadline_remaining_ms',
      'heartbeat_interval_ms',
      'checkpoint_revision',
      'checkpoint',
      'pending_resume',
      'failure_count',
      'max_attempts',
      'suspension_count',
      'max_suspensions'
    );
    const assignment: Assignment = {
      task_id: Fields.id(fields.task_id),
      attempt_id: Fields.id(fields.attempt_id),
      definition_version_id: Fields.versionId(fields.definition_version_id),
      correlation_id: Fields.string(fields.correlation_id),
      input: Fields.json(fields.input),
      fencing_token: Fields.int64(fields.fencing_token, 1n),
      ...this.timing(fields),
      heartbeat_interval_ms: Fields.duration(fields.heartbeat_interval_ms),
      checkpoint_revision: Fields.int64(fields.checkpoint_revision),
      failure_count: Fields.integer(fields.failure_count),
      max_attempts: Fields.integer(fields.max_attempts, 1),
      suspension_count: Fields.integer(fields.suspension_count),
      max_suspensions: Fields.integer(fields.max_suspensions, 0, 100),
      ...this.assignmentDocuments(fields)
    };
    AssignmentLease.validateAssignment(assignment, claim.task_id, claim.definition_version_id);
    return assignment;
  }

  private static assignmentDocuments(fields: ReturnType<typeof Fields.object>): Pick<Assignment, 'checkpoint' | 'pending_resume'> {
    const checkpoint = fields.checkpoint === undefined ? {} : { checkpoint: Fields.json(fields.checkpoint) };
    if (fields.pending_resume === undefined) {
      return checkpoint;
    }
    const pending = Fields.exact(fields.pending_resume, 'suspension_id', 'input');
    return {
      ...checkpoint,
      pending_resume: {
        suspension_id: Fields.id(pending.suspension_id),
        input: Fields.json(pending.input)
      }
    };
  }

  static renewal(value: JSONValue): LeaseTiming {
    const fields = Fields.exact(value, 'lease_expires_at', 'deadline_at', 'lease_remaining_ms', 'deadline_remaining_ms');
    const timing = this.timing(fields);
    AssignmentLease.validateRenewalTiming(timing);
    return timing;
  }

  private static timing(fields: ReturnType<typeof Fields.object>): LeaseTiming {
    return {
      lease_expires_at: Fields.timestamp(fields.lease_expires_at),
      deadline_at: Fields.timestamp(fields.deadline_at),
      lease_remaining_ms: Fields.duration(fields.lease_remaining_ms, 0),
      deadline_remaining_ms: Fields.duration(fields.deadline_remaining_ms, 0)
    };
  }

  static suspension(value: JSONValue): SuspensionResult {
    const fields = Fields.object(value);
    if (Object.hasOwn(fields, 'suspension_id')) {
      Fields.exact(value, 'suspension_id');
      return { suspension_id: Fields.id(fields.suspension_id) };
    }
    Fields.exact(value, 'error_code');
    return { error_code: Fields.oneOf(fields.error_code, 'invalid_suspension', 'suspension_budget_exhausted') };
  }
}
