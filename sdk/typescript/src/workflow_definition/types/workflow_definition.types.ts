import type { JsonSchema, JsonValue } from '../../common/types/json.types.js';
import type {
  DefinitionReference,
  TaskDefinitionPolicyOverrides
} from '../../task_definition/types/task_definition.types.js';

export interface WorkflowNode {
  key: string;
  kind: 'task';
  definition: DefinitionReference;
  depends_on?: readonly string[];
  input: JsonValue;
  execution_policy?: TaskDefinitionPolicyOverrides;
}

export interface InlineWorkflowDefinition {
  input_schema?: JsonSchema;
  output_schema?: JsonSchema;
  nodes: readonly WorkflowNode[];
  output: JsonValue;
}

export interface RegisterWorkflowDefinitionRequest extends InlineWorkflowDefinition {
  idempotency_key: string;
  name: string;
  /**
   * Null clears the name. Omit it to keep the current name when registering
   * another version, because it is not part of the version.
   */
  display_name?: string | null;
}

export interface UpdateWorkflowDefinitionRequest {
  /** Null clears the name. */
  display_name: string | null;
}

export interface WorkflowDefinition {
  id: string;
  name: string;
  /** Absent when none is set. */
  display_name?: string;
  latest_version: bigint;
}

export interface WorkflowDefinitionVersionSummary {
  id: string;
  name: string;
  /** Current name of the logical definition, not a snapshot. Absent when none is set. */
  display_name?: string;
  workflow_definition_id: string;
  version: bigint;
  content_hash: string;
  created_at: string;
}

export interface WorkflowDefinitionNode extends WorkflowNode {
  id: string;
  depends_on: string[];
  definition_version_id: string;
  definition_content_hash: string;
}

export interface WorkflowDefinitionVersion extends WorkflowDefinitionVersionSummary {
  input_schema: JsonSchema;
  output_schema: JsonSchema;
  nodes: WorkflowDefinitionNode[];
  output: JsonValue;
}

export interface WorkflowDefinitionPage {
  items: WorkflowDefinition[];
  next_after_name?: string;
}

export interface WorkflowDefinitionVersionPage {
  items: WorkflowDefinitionVersionSummary[];
  next_after_version?: bigint;
}

export interface ListWorkflowDefinitionsQuery {
  limit?: number;
  after_name?: string;
}

export interface ListWorkflowDefinitionVersionsQuery {
  limit?: number;
  after_version?: bigint;
}

export interface RegisterWorkflowDefinitionResult {
  version: WorkflowDefinitionVersionSummary;
  created: boolean;
}
