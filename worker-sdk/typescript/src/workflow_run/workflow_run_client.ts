import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicOperations } from '../transport/public_operations.js';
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
  constructor(private readonly operations: PublicOperations) {}

  submit(input: SubmitWorkflowRequest, options?: RequestOptions): Promise<SubmitWorkflowResult> {
    return this.operations.mutate<WorkflowRunSummary, SubmitWorkflowResult>(
      'submitWorkflow',
      {
        input,
        replay: 'durable_mutation',
        allow_correlation: true,
        limits: {
          body_bytes: WORKFLOW_SUBMISSION_BODY_BYTES,
          json_fields: {
            input: MAX_WORKFLOW_INPUT_BYTES,
            inline_definition: MAX_INLINE_DEFINITION_BYTES
          }
        }
      },
      (status, run) => ({ run, created: status === 202 }),
      options
    );
  }

  get(run_id: string, options?: RequestOptions): Promise<WorkflowRun> {
    return this.operations.read('getWorkflowRun', { path: { run_id } }, options);
  }

  list(query: ListWorkflowRunsQuery = {}, options?: RequestOptions): Promise<WorkflowRunPage> {
    return this.operations.read('listWorkflowRuns', { query }, options);
  }

  listNodes(
    run_id: string,
    query: ListWorkflowNodesQuery = {},
    options?: RequestOptions
  ): Promise<WorkflowRunNodePage> {
    return this.operations.read('listWorkflowNodes', { path: { run_id }, query }, options);
  }

  getNode(run_id: string, node_key: string, options?: RequestOptions): Promise<WorkflowRunNode> {
    return this.operations.read('getWorkflowNode', { path: { run_id, node_key } }, options);
  }
}
