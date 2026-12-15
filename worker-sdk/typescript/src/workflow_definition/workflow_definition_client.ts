import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicOperations } from '../transport/public_operations.js';
import type { WorkflowDefinitionClientInterface } from './workflow_definition_client_interface.js';
import type {
  ListWorkflowDefinitionVersionsQuery,
  ListWorkflowDefinitionsQuery,
  RegisterWorkflowDefinitionRequest,
  RegisterWorkflowDefinitionResult,
  WorkflowDefinitionPage,
  WorkflowDefinitionVersion,
  WorkflowDefinitionVersionPage,
  WorkflowDefinitionVersionSummary
} from './types/workflow_definition.types.js';

export class WorkflowDefinitionClient implements WorkflowDefinitionClientInterface {
  constructor(private readonly operations: PublicOperations) {}

  register(input: RegisterWorkflowDefinitionRequest, options?: RequestOptions): Promise<RegisterWorkflowDefinitionResult> {
    return this.operations.mutate<WorkflowDefinitionVersionSummary, RegisterWorkflowDefinitionResult>('registerWorkflowDefinition', {
      input,
      replay: 'durable_mutation',
      limits: { body_bytes: 1 << 20, json_fields: { input_schema: 64 << 10, output_schema: 64 << 10, output: 64 << 10 } }
    }, (status, version) => ({ version, created: status === 201 }), options);
  }

  list(query: ListWorkflowDefinitionsQuery = {}, options?: RequestOptions): Promise<WorkflowDefinitionPage> {
    return this.operations.read('listWorkflowDefinitions', { query }, options);
  }

  listVersions(name: string, query: ListWorkflowDefinitionVersionsQuery = {}, options?: RequestOptions): Promise<WorkflowDefinitionVersionPage> {
    return this.operations.read('listWorkflowDefinitionVersions', { path: { name }, query }, options);
  }

  getVersion(name: string, version: bigint, options?: RequestOptions): Promise<WorkflowDefinitionVersion> {
    return this.operations.read('getWorkflowDefinitionVersion', { path: { name, version }, max_response_bytes: (1 << 20) + (256 << 10) }, options);
  }
}
