import type { JsonSchema } from '../../common/types/json.types.js';

export type DefinitionScope = 'tenant' | 'global';

export interface DefinitionReference {
  scope?: DefinitionScope;
  name: string;
  version: bigint;
}

export interface TaskDefinitionPolicy {
  max_attempts: number;
  max_suspensions: number;
  attempt_timeout_ms: number;
  task_timeout_ms?: number;
  retry_base_ms: number;
  retry_cap_ms: number;
}

export type TaskDefinitionPolicyOverrides = Partial<TaskDefinitionPolicy>;

export interface SuspensionSchemas {
  request_schema?: JsonSchema;
  resume_input_schema?: JsonSchema;
}

export interface RegisterTaskDefinitionRequest {
  idempotency_key: string;
  name: string;
  /**
   * Null clears the name. Omit it to keep the current name when registering
   * another version, because it is not part of the version.
   */
  display_name?: string | null;
  input_schema: JsonSchema;
  output_schema: JsonSchema;
  default_execution_policy?: TaskDefinitionPolicyOverrides;
  checkpoint_schema?: JsonSchema;
  suspension?: SuspensionSchemas;
}

export interface UpdateTaskDefinitionRequest {
  /** Null clears the name. */
  display_name: string | null;
}

export interface TaskDefinition {
  id: string;
  name: string;
  /** Absent when none is set. */
  display_name?: string;
  scope: DefinitionScope;
  latest_version: bigint;
}

export interface TaskDefinitionVersionSummary {
  id: string;
  task_definition_id: string;
  name: string;
  /** Current name of the logical definition, not a snapshot. Absent when none is set. */
  display_name?: string;
  scope: DefinitionScope;
  version: bigint;
  content_hash: string;
  default_execution_policy: TaskDefinitionPolicy;
  created_at: string;
}

export interface TaskDefinitionVersion extends TaskDefinitionVersionSummary {
  input_schema: JsonSchema;
  output_schema: JsonSchema;
  checkpoint_schema?: JsonSchema;
  suspension?: SuspensionSchemas;
}

export interface TaskDefinitionPage {
  items: TaskDefinition[];
  next_after_name?: string;
}

export interface TaskDefinitionVersionPage {
  items: TaskDefinitionVersionSummary[];
  next_after_version?: bigint;
}

export interface ListTaskDefinitionsQuery {
  scope?: DefinitionScope;
  limit?: number;
  after_name?: string;
}

export interface ListTaskDefinitionVersionsQuery {
  scope?: DefinitionScope;
  limit?: number;
  after_version?: bigint;
}

export interface TaskDefinitionVersionQuery {
  scope?: DefinitionScope;
}

export interface RegisterTaskDefinitionResult {
  version: TaskDefinitionVersionSummary;
  created: boolean;
}
