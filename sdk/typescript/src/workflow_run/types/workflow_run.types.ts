import type { JsonSchema, JsonValue } from '../../common/types/json.types.js';
import type { TaskStatus } from '../../task/types/task.types.js';
import type { InlineWorkflowDefinition } from '../../workflow_definition/types/workflow_definition.types.js';

export type WorkflowRunStatus = 'running' | 'succeeded' | 'failed';

export interface WorkflowDefinitionReference {
  name: string;
  version: bigint;
}

export type SubmitWorkflowRequest = {
  idempotency_key: string;
  correlation_id?: string;
  input: JsonValue;
} & (
  | { definition: WorkflowDefinitionReference; inline_definition?: never }
  | { definition?: never; inline_definition: InlineWorkflowDefinition }
);

export interface WorkflowRunSummary {
  id: string;
  definition?: WorkflowDefinitionReference;
  definition_version_id?: string;
  definition_content_hash: string;
  status: WorkflowRunStatus;
  correlation_id: string;
  error_code?: string;
  created_at: string;
  updated_at: string;
  finished_at?: string;
  schedule_id?: string;
  scheduled_at?: string;
}

export interface WorkflowRun extends WorkflowRunSummary {
  input: JsonValue;
  input_schema: JsonSchema;
  output_schema: JsonSchema;
  output: JsonValue;
  result?: JsonValue;
}

export interface WorkflowRunNode {
  id: string;
  key: string;
  kind: 'task';
  task_id: string;
  status: TaskStatus;
  depends_on: string[];
  input?: JsonValue;
}

export interface WorkflowRunPage {
  items: WorkflowRunSummary[];
  next_after_id?: string;
}

export interface WorkflowRunNodePage {
  items: WorkflowRunNode[];
  next_after_key?: string;
}

export interface ListWorkflowRunsQuery {
  limit?: number;
  after_id?: string;
  schedule_id?: string;
}

export interface ListWorkflowNodesQuery {
  limit?: number;
  after_key?: string;
}

export interface SubmitWorkflowResult {
  run: WorkflowRunSummary;
  created: boolean;
}
