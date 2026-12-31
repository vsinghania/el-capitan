import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import type {
  DefinitionReference,
  SuspensionSchemas,
  TaskDefinition,
  TaskDefinitionPage,
  TaskDefinitionPolicy,
  TaskDefinitionPolicyOverrides,
  TaskDefinitionVersion,
  TaskDefinitionVersionPage,
  TaskDefinitionVersionSummary
} from './types/task_definition.types.js';

export class TaskDefinitionResponse {
  static definitionReference(value: JSONValue | undefined): DefinitionReference {
    const fields = Fields.object(value);
    const result: DefinitionReference = {
      name: Fields.name(fields.name),
      version: Fields.int64(fields.version, 1n),
    };
    if (fields.scope !== undefined) {
      result.scope = Fields.oneOf(fields.scope, 'tenant', 'global');
    }
    return result;
  }

  static taskDefinitionPolicy(value: JSONValue | undefined): TaskDefinitionPolicy {
    const fields = Fields.object(value);
    const result: TaskDefinitionPolicy = {
      max_attempts: Fields.integer(fields.max_attempts, 1, 100),
      attempt_timeout_ms: Fields.duration(fields.attempt_timeout_ms),
      retry_base_ms: Fields.duration(fields.retry_base_ms),
      retry_cap_ms: Fields.duration(fields.retry_cap_ms),
      max_suspensions: Fields.integer(fields.max_suspensions, 0, 100),
    };
    if (fields.task_timeout_ms !== undefined) {
      result.task_timeout_ms = Fields.integer(fields.task_timeout_ms, 1, 86_400_000);
    }
    return result;
  }

  static taskDefinitionPolicyOverrides(value: JSONValue | undefined): TaskDefinitionPolicyOverrides {
    const fields = Fields.object(value);
    const result: TaskDefinitionPolicyOverrides = {
    };
    if (fields.max_attempts !== undefined) {
      result.max_attempts = Fields.integer(fields.max_attempts, 1);
    }
    if (fields.attempt_timeout_ms !== undefined) {
      result.attempt_timeout_ms = Fields.duration(fields.attempt_timeout_ms);
    }
    if (fields.task_timeout_ms !== undefined) {
      result.task_timeout_ms = Fields.integer(fields.task_timeout_ms, 1, 86_400_000);
    }
    if (fields.retry_base_ms !== undefined) {
      result.retry_base_ms = Fields.duration(fields.retry_base_ms);
    }
    if (fields.retry_cap_ms !== undefined) {
      result.retry_cap_ms = Fields.duration(fields.retry_cap_ms);
    }
    if (fields.max_suspensions !== undefined) {
      result.max_suspensions = Fields.integer(fields.max_suspensions, 0, 100);
    }
    return result;
  }

  static suspensionSchemas(value: JSONValue | undefined): SuspensionSchemas {
    const fields = Fields.object(value);
    const result: SuspensionSchemas = {
    };
    if (fields.request_schema !== undefined) {
      result.request_schema = Fields.schema(fields.request_schema);
    }
    if (fields.resume_input_schema !== undefined) {
      result.resume_input_schema = Fields.schema(fields.resume_input_schema);
    }
    return result;
  }

  static taskDefinition(value: JSONValue | undefined): TaskDefinition {
    const fields = Fields.object(value);
    const result: TaskDefinition = {
      id: Fields.id(fields.id),
      name: Fields.name(fields.name),
      scope: Fields.oneOf(fields.scope, 'tenant', 'global'),
      latest_version: Fields.int64(fields.latest_version, 1n),
    };
    if (fields.display_name !== undefined) {
      result.display_name = Fields.displayName(fields.display_name);
    }
    return result;
  }

  static updatedTaskDefinition(value: JSONValue | undefined, name: string): TaskDefinition {
    const definition = this.taskDefinition(value);
    if (definition.name !== name || definition.scope !== 'tenant') {
      throw new TypeError('Response does not match the updated definition');
    }
    return definition;
  }

  static taskDefinitionPage(value: JSONValue | undefined): TaskDefinitionPage {
    const fields = Fields.object(value);
    const result: TaskDefinitionPage = {
      items: Fields.array(fields.items, item => this.taskDefinition(item), 100),
    };
    if (fields.next_after_name !== undefined) {
      result.next_after_name = Fields.name(fields.next_after_name);
    }
    return result;
  }

  static taskDefinitionVersionSummary(value: JSONValue | undefined): TaskDefinitionVersionSummary {
    const fields = Fields.object(value);
    const result: TaskDefinitionVersionSummary = {
      id: Fields.id(fields.id),
      task_definition_id: Fields.id(fields.task_definition_id),
      name: Fields.name(fields.name),
      scope: Fields.oneOf(fields.scope, 'tenant', 'global'),
      version: Fields.int64(fields.version, 1n),
      content_hash: Fields.hash(fields.content_hash),
      default_execution_policy: this.taskDefinitionPolicy(fields.default_execution_policy),
      created_at: Fields.timestamp(fields.created_at),
    };
    if (fields.display_name !== undefined) {
      result.display_name = Fields.displayName(fields.display_name);
    }
    return result;
  }

  static taskDefinitionVersionPage(value: JSONValue | undefined): TaskDefinitionVersionPage {
    const fields = Fields.object(value);
    const result: TaskDefinitionVersionPage = {
      items: Fields.array(fields.items, item => this.taskDefinitionVersionSummary(item), 100),
    };
    if (fields.next_after_version !== undefined) {
      result.next_after_version = Fields.int64(fields.next_after_version, 1n);
    }
    return result;
  }

  static taskDefinitionVersion(value: JSONValue | undefined): TaskDefinitionVersion {
    const fields = Fields.object(value);
    const result: TaskDefinitionVersion = {
      ...this.taskDefinitionVersionSummary(value),
      input_schema: Fields.schema(fields.input_schema),
      output_schema: Fields.schema(fields.output_schema),
    };
    if (fields.checkpoint_schema !== undefined) {
      result.checkpoint_schema = Fields.schema(fields.checkpoint_schema);
    }
    if (fields.suspension !== undefined) {
      result.suspension = this.suspensionSchemas(fields.suspension);
    }
    return result;
  }
}
