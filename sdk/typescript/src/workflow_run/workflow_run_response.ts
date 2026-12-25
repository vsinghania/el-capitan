import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import { TaskResponse } from '../task/task_response.js';
import type {
  WorkflowDefinitionReference,
  WorkflowRun,
  WorkflowRunNode,
  WorkflowRunNodePage,
  WorkflowRunPage,
  WorkflowRunSummary
} from './types/workflow_run.types.js';

export class WorkflowRunResponse {
  static workflowRunDefinitionReference(value: JSONValue | undefined): WorkflowDefinitionReference {
    const fields = Fields.object(value);
    return {
      name: Fields.name(fields.name),
      version: Fields.int64(fields.version, 1n),
    };
  }

  static workflowRunSummary(value: JSONValue | undefined): WorkflowRunSummary {
    const fields = Fields.object(value);
    const result: WorkflowRunSummary = {
      id: Fields.id(fields.id),
      definition_content_hash: Fields.hash(fields.definition_content_hash),
      status: Fields.oneOf(fields.status, 'running', 'succeeded', 'failed'),
      correlation_id: Fields.string(fields.correlation_id, /^[!-~]{1,128}(?![\s\S])/),
      created_at: Fields.timestamp(fields.created_at),
      updated_at: Fields.timestamp(fields.updated_at),
    };
    if (fields.definition !== undefined) {
      result.definition = this.workflowRunDefinitionReference(fields.definition);
    }
    if (fields.definition_version_id !== undefined) {
      result.definition_version_id = Fields.id(fields.definition_version_id);
    }
    if (fields.error_code !== undefined) {
      result.error_code = Fields.oneOf(fields.error_code, 'task_failed', 'output_mapping_failed', 'invalid_workflow_output');
    }
    if (fields.finished_at !== undefined) {
      result.finished_at = Fields.timestamp(fields.finished_at);
    }
    if (fields.schedule_id !== undefined) {
      result.schedule_id = Fields.id(fields.schedule_id);
    }
    if (fields.scheduled_at !== undefined) {
      result.scheduled_at = Fields.timestamp(fields.scheduled_at);
    }
    return result;
  }

  static workflowRun(value: JSONValue | undefined): WorkflowRun {
    const fields = Fields.object(value);
    const result: WorkflowRun = {
      ...this.workflowRunSummary(value),
      input: Fields.json(fields.input),
      input_schema: Fields.schema(fields.input_schema),
      output_schema: Fields.schema(fields.output_schema),
      output: Fields.json(fields.output),
    };
    if (fields.result !== undefined) {
      result.result = Fields.json(fields.result);
    }
    return result;
  }

  static workflowRunPage(value: JSONValue | undefined): WorkflowRunPage {
    const fields = Fields.object(value);
    const result: WorkflowRunPage = {
      items: Fields.array(fields.items, item => this.workflowRunSummary(item), 100),
    };
    if (fields.next_after_id !== undefined) {
      result.next_after_id = Fields.id(fields.next_after_id);
    }
    return result;
  }

  static workflowRunNode(value: JSONValue | undefined): WorkflowRunNode {
    const fields = Fields.object(value);
    const result: WorkflowRunNode = {
      id: Fields.id(fields.id),
      key: Fields.id(fields.key),
      kind: Fields.oneOf(fields.kind, 'task'),
      task_id: Fields.id(fields.task_id),
      status: TaskResponse.status(fields.status),
      depends_on: Fields.array(fields.depends_on, item => Fields.id(item)),
    };
    if (fields.input !== undefined) {
      result.input = Fields.json(fields.input);
    }
    return result;
  }

  static workflowRunNodePage(value: JSONValue | undefined): WorkflowRunNodePage {
    const fields = Fields.object(value);
    const result: WorkflowRunNodePage = {
      items: Fields.array(fields.items, item => this.workflowRunNode(item), 100),
    };
    if (fields.next_after_key !== undefined) {
      result.next_after_key = Fields.id(fields.next_after_key);
    }
    return result;
  }
}
