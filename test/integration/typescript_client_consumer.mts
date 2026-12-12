import {
  ExactJson, LosslessNumber, WorkflowClient,
  type ClientOptions, type SubmitWorkflowRequest, type WorkflowClientInterface
} from 'workflow-engine-worker';

const options: ClientOptions = { endpoint: 'http://localhost:8080', api_key: 'consumer-test-key' };
const client: WorkflowClientInterface = WorkflowClient.create(options);
const request: SubmitWorkflowRequest = {
  idempotency_key: 'outside-repository',
  definition: { name: 'workflow.test', version: 9223372036854775807n },
  input: { integer: LosslessNumber.create('123456789012345678901234567890') }
};
const typecheck = async (): Promise<bigint | undefined> =>
  (await client.workflow_runs.submit(request)).run.definition?.version;
void typecheck;
void ExactJson.stringify(request);
