import { WorkflowDefinitionRequest } from '../workflow_definition/workflow_definition_request.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { WorkflowRunResponse as Response } from './workflow_run_response.js';
import type { WorkflowRunClientInterface } from './workflow_run_client_interface.js';
import type {
  ListWorkflowNodesQuery,
  ListWorkflowRunsQuery,
  SubmitWorkflowRequest,
  SubmitWorkflowResult,
  WorkflowRun,
  WorkflowRunNode,
  WorkflowRunNodePage,
  WorkflowRunPage,
  WorkflowRunSummary
} from './types/workflow_run.types.js';

const MAX_WORKFLOW_INPUT_BYTES = 64 << 10;
const MAX_INLINE_DEFINITION_BYTES = 1 << 20;
const WORKFLOW_SUBMISSION_BODY_BYTES = MAX_INLINE_DEFINITION_BYTES + (320 << 10);

export class WorkflowRunClient implements WorkflowRunClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  submit(input: SubmitWorkflowRequest, options?: RequestOptions): Promise<SubmitWorkflowResult> {
    return this.api.execute(
      () => {
        const fields = this.prepareSubmission(input);
        return {
          method: 'POST',
          path: '/v1/workflow-runs',
          ...Request.mutation(fields, WORKFLOW_SUBMISSION_BODY_BYTES, true, 65),
          replayable: true,
          success_statuses: [200, 202],
          decode: (status, json) => ({ run: Response.workflowRunSummary(json), created: status === 202 })
        };
      },
      options
    );
  }

  get(run_id: string, options?: RequestOptions): Promise<WorkflowRun> {
    return this.api.get(() => this.runPath(run_id), json => Response.workflowRun(json), options);
  }

  list(query: ListWorkflowRunsQuery = {}, options?: RequestOptions): Promise<WorkflowRunPage> {
    return this.api.get(
      () => Request.query('/v1/workflow-runs', query, 'limit', 'after_id', 'schedule_id'),
      json => Response.workflowRunPage(json),
      options
    );
  }

  listNodes(
    run_id: string,
    query: ListWorkflowNodesQuery = {},
    options?: RequestOptions
  ): Promise<WorkflowRunNodePage> {
    return this.api.get(
      () => Request.query(this.runPath(run_id) + '/nodes', query, 'limit', 'after_key'),
      json => Response.workflowRunNodePage(json),
      options
    );
  }

  getNode(run_id: string, node_key: string, options?: RequestOptions): Promise<WorkflowRunNode> {
    return this.api.get(
      () => this.runPath(run_id) + '/nodes/' + Request.idSegment(node_key),
      json => Response.workflowRunNode(json),
      options
    );
  }

  private runPath(run_id: string): string {
    return '/v1/workflow-runs/' + Request.idSegment(run_id);
  }

  private prepareSubmission(input: SubmitWorkflowRequest): Record<string, unknown> {
    const fields = Request.fields(input, 'definition', 'inline_definition', 'input', 'idempotency_key', 'correlation_id');
    const stored = Object.hasOwn(fields, 'definition');
    if (stored === Object.hasOwn(fields, 'inline_definition')) {
      throw new TypeError('Expected a stored or inline workflow definition');
    }
    Request.checkJsonSize(fields.input, MAX_WORKFLOW_INPUT_BYTES);
    if (stored) {
      const definition = Request.fields(fields.definition, 'name', 'version');
      definition.version = Fields.encodeInt64(definition.version);
      fields.definition = definition;
    } else {
      const definition = Request.fields(fields.inline_definition, 'input_schema', 'output_schema', 'nodes', 'output');
      WorkflowDefinitionRequest.encodeNodes(definition);
      Request.checkJsonSize(definition, MAX_INLINE_DEFINITION_BYTES);
      fields.inline_definition = definition;
    }
    return fields;
  }
}
