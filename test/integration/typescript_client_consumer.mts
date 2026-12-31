import {
  ElCapitanClient, ExactJson, LosslessNumber,
  type ClientOptions, type CreateScheduleRequest, type ElCapitanClientInterface, type SubmitWorkflowRequest,
  type UpdateScheduleRequest, type UpdateTaskDefinitionRequest
} from 'el-capitan-sdk';

const options: ClientOptions = { endpoint: 'http://localhost:8080', api_key: 'consumer-test-key' };
const client: ElCapitanClientInterface = ElCapitanClient.create(options);
const request: SubmitWorkflowRequest = {
  idempotency_key: 'outside-repository',
  definition: { name: 'workflow.test', version: 9223372036854775807n },
  input: { integer: LosslessNumber.create('123456789012345678901234567890') }
};
const typecheck = async (): Promise<bigint | undefined> =>
  (await client.workflow_runs.submit(request)).run.definition?.version;
const schedule: CreateScheduleRequest = {
  idempotency_key: 'outside-repository',
  name: 'nightly',
  definition: { name: 'workflow.test' },
  type: 'cron',
  cron_expression: '0 0 * * *',
  input: null
};
// @ts-expect-error An interval schedule cannot carry cron timing.
const mixed: CreateScheduleRequest = { ...schedule, type: 'interval', interval: '1m' };
const cleared: UpdateScheduleRequest = { starts_at: null, ends_at: null, input: null };
// @ts-expect-error Only the boundaries and the input accept null.
const invalid: UpdateScheduleRequest = { timezone: null };
const named: UpdateTaskDefinitionRequest = { display_name: 'Nightly test' };
// @ts-expect-error An update must set or clear the display name.
const unnamed: UpdateTaskDefinitionRequest = {};
const manage = async (): Promise<void> => {
  const { schedule: { id } } = await client.schedules.create(schedule);
  await client.schedules.update(id, cleared);
  await client.schedules.delete(id);
  const renamed = await client.task_definitions.update('workflow.test', named);
  const label: string | undefined = renamed.display_name;
  await client.workflow_definitions.update('workflow.test', { display_name: label ?? null });
};
void manage;
void mixed;
void invalid;
void unnamed;
void typecheck;
void ExactJson.stringify(request);
