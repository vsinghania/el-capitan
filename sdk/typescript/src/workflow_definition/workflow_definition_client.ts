import { WorkflowDefinitionRequest } from './workflow_definition_request.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { WorkflowDefinitionResponse as Response } from './workflow_definition_response.js';
import type { WorkflowDefinitionClientInterface } from './workflow_definition_client_interface.js';
import type {
  ListWorkflowDefinitionVersionsQuery,
  ListWorkflowDefinitionsQuery,
  RegisterWorkflowDefinitionRequest,
  RegisterWorkflowDefinitionResult,
  UpdateWorkflowDefinitionRequest,
  WorkflowDefinition,
  WorkflowDefinitionPage,
  WorkflowDefinitionVersion,
  WorkflowDefinitionVersionPage,
  WorkflowDefinitionVersionSummary
} from './types/workflow_definition.types.js';

const MAX_DEFINITION_BYTES = 1 << 20;
const GET_DEFINITION_RESPONSE_BYTES = MAX_DEFINITION_BYTES + (256 << 10);
const UPDATE_BODY_BYTES = 4 << 10;

export class WorkflowDefinitionClient implements WorkflowDefinitionClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  register(
    input: RegisterWorkflowDefinitionRequest,
    options?: RequestOptions
  ): Promise<RegisterWorkflowDefinitionResult> {
    return this.api.execute(
      () => {
        const fields = Request.fields(
          input,
          'idempotency_key',
          'name',
          'display_name',
          'input_schema',
          'output_schema',
          'nodes',
          'output'
        );
        WorkflowDefinitionRequest.encodeNodes(fields);
        WorkflowDefinitionRequest.checkDocuments(fields);
        return {
          method: 'POST',
          path: '/v1/workflow-definitions',
          ...Request.mutation(fields, MAX_DEFINITION_BYTES),
          replayable: true,
          success_statuses: [200, 201],
          decode: (status, json) => ({ version: Response.workflowDefinitionVersionSummary(json), created: status === 201 })
        };
      },
      options
    );
  }

  update(name: string, input: UpdateWorkflowDefinitionRequest, options?: RequestOptions): Promise<WorkflowDefinition> {
    return this.api.execute(
      () => ({
        method: 'PATCH',
        path: this.definitionPath(name),
        body: Request.body(Request.fields(input, 'display_name'), UPDATE_BODY_BYTES, 1),
        // A repeated update can overwrite a concurrent change.
        replayable: false,
        success_statuses: [200],
        decode: (_status, json) => Response.updatedWorkflowDefinition(json, name)
      }),
      options
    );
  }

  list(query: ListWorkflowDefinitionsQuery = {}, options?: RequestOptions): Promise<WorkflowDefinitionPage> {
    return this.api.get(
      () => Request.query('/v1/workflow-definitions', query, 'limit', 'after_name'),
      json => Response.workflowDefinitionPage(json),
      options
    );
  }

  listVersions(
    name: string,
    query: ListWorkflowDefinitionVersionsQuery = {},
    options?: RequestOptions
  ): Promise<WorkflowDefinitionVersionPage> {
    return this.api.get(
      () => Request.query(this.versionsPath(name), query, 'limit', 'after_version'),
      json => Response.workflowDefinitionVersionPage(json),
      options
    );
  }

  getVersion(name: string, version: bigint, options?: RequestOptions): Promise<WorkflowDefinitionVersion> {
    return this.api.get(
      () => this.versionsPath(name) + '/' + Request.versionSegment(version),
      json => Response.workflowDefinitionVersion(json),
      options,
      GET_DEFINITION_RESPONSE_BYTES
    );
  }

  private versionsPath(name: string): string {
    return this.definitionPath(name) + '/versions';
  }

  private definitionPath(name: string): string {
    return '/v1/workflow-definitions/' + Request.nameSegment(name);
  }
}
