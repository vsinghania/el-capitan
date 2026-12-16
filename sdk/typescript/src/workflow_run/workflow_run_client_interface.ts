import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  ListWorkflowNodesQuery,
  ListWorkflowRunsQuery,
  SubmitWorkflowRequest,
  SubmitWorkflowResult,
  WorkflowRun,
  WorkflowRunNode,
  WorkflowRunNodePage,
  WorkflowRunPage
} from './types/workflow_run.types.js';

export interface WorkflowRunClientInterface {
  submit(input: SubmitWorkflowRequest, options?: RequestOptions): Promise<SubmitWorkflowResult>;
  get(run_id: string, options?: RequestOptions): Promise<WorkflowRun>;
  list(query?: ListWorkflowRunsQuery, options?: RequestOptions): Promise<WorkflowRunPage>;
  listNodes(run_id: string, query?: ListWorkflowNodesQuery, options?: RequestOptions): Promise<WorkflowRunNodePage>;
  getNode(run_id: string, node_key: string, options?: RequestOptions): Promise<WorkflowRunNode>;
}
