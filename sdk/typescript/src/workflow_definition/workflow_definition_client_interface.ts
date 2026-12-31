import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  ListWorkflowDefinitionVersionsQuery,
  ListWorkflowDefinitionsQuery,
  RegisterWorkflowDefinitionRequest,
  RegisterWorkflowDefinitionResult,
  UpdateWorkflowDefinitionRequest,
  WorkflowDefinition,
  WorkflowDefinitionPage,
  WorkflowDefinitionVersion,
  WorkflowDefinitionVersionPage
} from './types/workflow_definition.types.js';

export interface WorkflowDefinitionClientInterface {
  register(
    input: RegisterWorkflowDefinitionRequest,
    options?: RequestOptions
  ): Promise<RegisterWorkflowDefinitionResult>;
  /**
   * Change metadata without registering a version. Updates are never retried.
   * Read the definition before repeating one whose outcome is unknown.
   */
  update(name: string, input: UpdateWorkflowDefinitionRequest, options?: RequestOptions): Promise<WorkflowDefinition>;
  list(query?: ListWorkflowDefinitionsQuery, options?: RequestOptions): Promise<WorkflowDefinitionPage>;
  listVersions(
    name: string,
    query?: ListWorkflowDefinitionVersionsQuery,
    options?: RequestOptions
  ): Promise<WorkflowDefinitionVersionPage>;
  getVersion(name: string, version: bigint, options?: RequestOptions): Promise<WorkflowDefinitionVersion>;
}
