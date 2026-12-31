import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { TaskDefinitionResponse } from '../task_definition/task_definition_response.js';
import type {
  WorkflowDefinition,
  WorkflowDefinitionNode,
  WorkflowDefinitionPage,
  WorkflowDefinitionVersion,
  WorkflowDefinitionVersionPage,
  WorkflowDefinitionVersionSummary
} from './types/workflow_definition.types.js';

export class WorkflowDefinitionResponse {
  static workflowDefinition(value: JSONValue | undefined): WorkflowDefinition {
    const fields = Fields.object(value);
    const result: WorkflowDefinition = {
      id: Fields.id(fields.id),
      name: Fields.name(fields.name),
      latest_version: Fields.int64(fields.latest_version, 1n),
    };
    if (fields.display_name !== undefined) {
      result.display_name = Fields.displayName(fields.display_name);
    }
    return result;
  }

  static updatedWorkflowDefinition(value: JSONValue | undefined, name: string): WorkflowDefinition {
    const definition = this.workflowDefinition(value);
    if (definition.name !== name) {
      throw new TypeError('Response does not match the updated definition');
    }
    return definition;
  }

  static workflowDefinitionPage(value: JSONValue | undefined): WorkflowDefinitionPage {
    const fields = Fields.object(value);
    const result: WorkflowDefinitionPage = {
      items: Fields.array(fields.items, item => this.workflowDefinition(item)),
    };
    if (fields.next_after_name !== undefined) {
      result.next_after_name = Fields.name(fields.next_after_name);
    }
    return result;
  }

  static workflowDefinitionVersionSummary(value: JSONValue | undefined): WorkflowDefinitionVersionSummary {
    const fields = Fields.object(value);
    const result: WorkflowDefinitionVersionSummary = {
      id: Fields.id(fields.id),
      name: Fields.name(fields.name),
      workflow_definition_id: Fields.id(fields.workflow_definition_id),
      version: Fields.int64(fields.version, 1n),
      content_hash: Fields.hash(fields.content_hash),
      created_at: Fields.timestamp(fields.created_at),
    };
    if (fields.display_name !== undefined) {
      result.display_name = Fields.displayName(fields.display_name);
    }
    return result;
  }

  static workflowDefinitionVersionPage(value: JSONValue | undefined): WorkflowDefinitionVersionPage {
    const fields = Fields.object(value);
    const result: WorkflowDefinitionVersionPage = {
      items: Fields.array(fields.items, item => this.workflowDefinitionVersionSummary(item)),
    };
    if (fields.next_after_version !== undefined) {
      result.next_after_version = Fields.int64(fields.next_after_version, 1n);
    }
    return result;
  }

  static workflowDefinitionVersion(value: JSONValue | undefined): WorkflowDefinitionVersion {
    const fields = Fields.object(value);
    return {
      ...this.workflowDefinitionVersionSummary(value),
      input_schema: Fields.schema(fields.input_schema),
      output_schema: Fields.schema(fields.output_schema),
      nodes: Fields.array(fields.nodes, item => this.workflowDefinitionNode(item)),
      output: Fields.json(fields.output),
    };
  }

  private static workflowDefinitionNode(value: JSONValue | undefined): WorkflowDefinitionNode {
    const fields = Fields.object(value);
    const result: WorkflowDefinitionNode = {
      key: Fields.id(fields.key),
      kind: Fields.oneOf(fields.kind, 'task'),
      definition: TaskDefinitionResponse.definitionReference(fields.definition),
      depends_on: Fields.array(fields.depends_on, item => Fields.id(item)),
      input: Fields.json(fields.input),
      id: Fields.id(fields.id),
      definition_version_id: Fields.id(fields.definition_version_id),
      definition_content_hash: Fields.string(fields.definition_content_hash),
    };
    if (fields.execution_policy !== undefined) {
      result.execution_policy = TaskDefinitionResponse.taskDefinitionPolicyOverrides(fields.execution_policy);
    }
    return result;
  }
}
