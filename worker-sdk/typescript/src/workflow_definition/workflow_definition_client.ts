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

const MAX_DEFINITION_BYTES = 1 << 20;
const MAX_DEFINITION_DOCUMENT_BYTES = 64 << 10;
const GET_DEFINITION_RESPONSE_BYTES = MAX_DEFINITION_BYTES + (256 << 10);

export class WorkflowDefinitionClient implements WorkflowDefinitionClientInterface {
  constructor(private readonly operations: PublicOperations) {}

  register(
    input: RegisterWorkflowDefinitionRequest,
    options?: RequestOptions
  ): Promise<RegisterWorkflowDefinitionResult> {
    return this.operations.mutate<WorkflowDefinitionVersionSummary, RegisterWorkflowDefinitionResult>(
      'registerWorkflowDefinition',
      {
        input,
        replay: 'durable_mutation',
        limits: {
          body_bytes: MAX_DEFINITION_BYTES,
          json_fields: {
            input_schema: MAX_DEFINITION_DOCUMENT_BYTES,
            output_schema: MAX_DEFINITION_DOCUMENT_BYTES,
            output: MAX_DEFINITION_DOCUMENT_BYTES
          }
        }
      },
      (status, version) => ({ version, created: status === 201 }),
      options
    );
  }

  list(query: ListWorkflowDefinitionsQuery = {}, options?: RequestOptions): Promise<WorkflowDefinitionPage> {
    return this.operations.read('listWorkflowDefinitions', { query }, options);
  }

  listVersions(
    name: string,
    query: ListWorkflowDefinitionVersionsQuery = {},
    options?: RequestOptions
  ): Promise<WorkflowDefinitionVersionPage> {
    return this.operations.read('listWorkflowDefinitionVersions', { path: { name }, query }, options);
  }

  getVersion(name: string, version: bigint, options?: RequestOptions): Promise<WorkflowDefinitionVersion> {
    return this.operations.read(
      'getWorkflowDefinitionVersion',
      {
        path: { name, version },
        max_response_bytes: GET_DEFINITION_RESPONSE_BYTES
      },
      options
    );
  }
}
