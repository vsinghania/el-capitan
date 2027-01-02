import assert from 'node:assert/strict';
import { setTimeout } from 'node:timers/promises';
import { APIError, ElCapitanClient, ExactJson, LosslessNumber, RequestValidationError } from 'el-capitan-sdk';

const endpoint = process.env.SDK_ENDPOINT;
const client = ElCapitanClient.create({ endpoint, api_key: process.env.SDK_API_KEY, retry: { initial_backoff_ms: 1 } });
const other = ElCapitanClient.create({ endpoint, api_key: process.env.SDK_OTHER_KEY });
const task_name = 'phase2.echo';
const workflow_name = 'phase2.echo-workflow';
const definition = { name: task_name, version: 1n };
const payload = { value: LosslessNumber.create('9223372036854775807'), zero: 0, flag: false, nil: null };
const ref = (source, node) => ({ $ref: { source, ...(node === undefined ? {} : { node }), pointer: '' } });
const workflow_definition = {
  nodes: [{ key: 'echo', kind: 'task', definition, execution_policy: { task_timeout_ms: 45000 }, input: ref('workflow_input') }],
  output: ref('node_output', 'echo')
};
const options = { signal: AbortSignal.timeout(18_000) };

async function until(read, status) {
  for (;;) {
    options.signal.throwIfAborted();
    const value = await read();
    if (value.status === status) return value;
    if (value.status === 'failed' || value.status === 'succeeded') {
      assert.fail(`Unexpected terminal state ${value.status} (${value.error_code})`);
    }
    await setTimeout(25, undefined, { signal: options.signal });
  }
}

async function setup() {
  const { version, created } = await client.task_definitions.register({
    idempotency_key: 'ts-definition',
    name: task_name,
    input_schema: { type: 'object' },
    output_schema: { type: 'object' },
    checkpoint_schema: true,
    suspension: { request_schema: true, resume_input_schema: true },
    default_execution_policy: { max_suspensions: 2, task_timeout_ms: 90000 }
  }, options);
  assert.equal(created, false);
  assert.equal(version.version, 1n);
  assert.equal(version.default_execution_policy.max_suspensions, 2);
  assert.equal(version.default_execution_policy.task_timeout_ms, 90000);
  const detail = await client.task_definitions.getVersion(task_name, 1n, {}, options);
  assert.equal(detail.checkpoint_schema, true);
  assert.deepEqual(detail.suspension, { request_schema: true, resume_input_schema: true });
  assert.deepEqual((await client.task_definitions.listVersions(task_name, {}, options)).items.map(item => item.id), [version.id]);
  assert.deepEqual((await client.task_definitions.listVersions(task_name, { after_version: 9223372036854775807n }, options)).items, []);
  assert.equal((await client.task_definitions.list({ limit: 1 }, options)).items[0].name, task_name);
  assert.equal((await other.task_definitions.list({ scope: 'global' }, options)).items[0].name, 'phase2.global');
  assert.equal((await other.task_definitions.getVersion('phase2.global', 1n, { scope: 'global' }, options)).scope, 'global');
  await assert.rejects(other.task_definitions.getVersion(task_name, 1n, {}, options), isNotFound);
  const rejectedByEngine = error => error instanceof APIError && [400, 422].includes(error.status);
  await assert.rejects(client.task_definitions.register({
    idempotency_key: 'invalid-policy', name: 'phase2.invalid-policy', input_schema: true, output_schema: true,
    default_execution_policy: { max_suspensions: 101 }
  }, options), rejectedByEngine);
  await assert.rejects(client.workflow_definitions.register({
    idempotency_key: 'invalid-topology', name: 'phase2.invalid-topology',
    nodes: [{ ...workflow_definition.nodes[0], depends_on: ['echo', 'echo'] }],
    output: workflow_definition.output
  }, options), rejectedByEngine);
  await assert.rejects(client.tasks.submit({
    idempotency_key: 'invalid-task-input', definition, input: 'expected an object'
  }, options), rejectedByEngine);
  return { definition_id: version.id };
}

function isNotFound(error) {
  return error instanceof APIError && error.status === 404 && error.code === 'not_found';
}

async function displayNames() {
  const read_task = () => client.task_definitions.getVersion(task_name, 1n, {}, options);
  const read_workflow = () => client.workflow_definitions.getVersion(workflow_name, 1n, options);
  for (const [definitions, name, read] of [
    [client.task_definitions, task_name, read_task], [client.workflow_definitions, workflow_name, read_workflow]
  ]) {
    const named = await definitions.update(name, { display_name: '  Écho 🚀 ' }, options);
    assert.equal(named.display_name, 'Écho 🚀');
    assert.equal(named.latest_version, 1n);
    assert.equal((await read()).display_name, 'Écho 🚀');
    const cleared = await definitions.update(name, { display_name: null }, options);
    assert.equal('display_name' in cleared, false);
  }
  await assert.rejects(other.workflow_definitions.update(workflow_name, { display_name: 'taken' }, options), isNotFound);
}

async function execute(definition_id, go_run_id) {
  const { version, created: definition_created } = await client.workflow_definitions.register({
    idempotency_key: 'go-definition', name: workflow_name, ...workflow_definition
  }, options);
  assert.equal(definition_created, false);
  assert.equal(version.id, definition_id);
  const workflow_detail = await client.workflow_definitions.getVersion(workflow_name, 1n, options);
  assert.equal(workflow_detail.nodes[0].definition.version, 1n);
  assert.equal(workflow_detail.nodes[0].execution_policy.task_timeout_ms, 45000);
  assert.equal((await client.workflow_definitions.list({}, options)).items[0].latest_version, 1n);
  assert.equal((await client.workflow_definitions.listVersions(workflow_name, {}, options)).items.length, 1);
  await assert.rejects(other.workflow_definitions.getVersion(workflow_name, 1n, options), isNotFound);
  await displayNames();

  const submission = await client.tasks.submit({
    idempotency_key: 'ts-task', correlation_id: 'ts-task-trace', definition, input: payload,
    execution_policy: { task_timeout_ms: 60000 }
  }, options);
  assert.equal(submission.created, false);
  assert.equal(submission.task.execution_policy.task_timeout_ms, 60000);
  const task = await until(() => client.tasks.get(submission.task.id, options), 'succeeded');
  assert.equal(ExactJson.stringify(task.result), ExactJson.stringify(task.input));
  assert.equal(task.result.value.source, payload.value.source);
  assert.equal(task.result.flag, false);
  assert.equal(task.result.zero, 0);
  assert.equal(task.result.nil, null);
  assert.equal((await client.tasks.listAttempts(task.id, {}, options)).items[0].fencing_token, 1n);
  await assert.rejects(other.tasks.get(task.id, options), isNotFound);

  const maximum = { padding: 'x'.repeat((64 << 10) - '{"padding":""}'.length) };
  const boundary = await client.tasks.submit({ idempotency_key: 'ts-limit', definition, input: maximum }, options);
  assert.equal(boundary.created, true);
  assert.deepEqual((await until(() => client.tasks.get(boundary.task.id, options), 'succeeded')).result, maximum);
  await assert.rejects(client.tasks.submit({
    idempotency_key: 'ts-too-large', definition, input: { padding: maximum.padding + 'x' }
  }, options), RequestValidationError);

  const first_page = await client.tasks.list({ status: 'succeeded', limit: 1 }, options);
  assert.equal(first_page.items.length, 1);
  assert.equal(first_page.next_after_id, first_page.items[0].id);
  const next = await client.tasks.list({ status: 'succeeded', limit: 1, after_id: first_page.next_after_id }, options);
  assert.notEqual(next.items[0].id, first_page.next_after_id);

  const registered = await client.workflow_runs.submit({
    idempotency_key: 'go-run', correlation_id: 'go-run-trace',
    definition: { name: workflow_name, version: 1n }, input: payload
  }, options);
  assert.equal(registered.created, false);
  assert.equal(registered.run.id, go_run_id);
  const run = await until(() => client.workflow_runs.get(go_run_id, options), 'succeeded');
  assert.equal(run.result.value.source, payload.value.source);
  assert.equal((await client.workflow_runs.listNodes(run.id, {}, options)).items[0].key, 'echo');
  assert.deepEqual((await client.workflow_runs.getNode(run.id, 'echo', options)).input, ref('workflow_input'));
  assert.equal((await client.workflow_runs.list({ limit: 1 }, options)).items[0].id, run.id);
  await assert.rejects(other.workflow_runs.get(run.id, options), isNotFound);

  const suspended = await startSuspendedWorkflow('ts-suspended');
  const history = await client.suspensions.list(suspended.task.id, {}, options);
  assert.equal(history.items[0].id, suspended.id);
  const detail = await client.suspensions.get(suspended.task.id, suspended.id, options);
  assert.equal(detail.checkpoint.stage, 'checkpoint');
  assert.equal(detail.checkpoint.nested.values[1].source, payload.value.source);
  assert.equal(detail.request.stage, 'request');
  const terminated = await startSuspendedWorkflow('ts-terminate-run');
  return {
    task_id: task.id,
    resumed_task_id: suspended.task.id,
    resumed_suspension_id: suspended.id,
    terminate_run_id: terminated.run_id,
    terminated_task_id: terminated.task.id,
    terminate_suspension_id: terminated.id
  };
}

async function startSuspendedWorkflow(key) {
  const { run, created } = await client.workflow_runs.submit({
    idempotency_key: key,
    input: { suspend: true },
    inline_definition: {
      nodes: [
        ...workflow_definition.nodes,
        { key: 'after_echo', kind: 'task', definition, depends_on: ['echo'], input: ref('node_output', 'echo') }
      ],
      output: ref('node_output', 'after_echo')
    }
  }, options);
  assert.equal(created, true);
  const node = await client.workflow_runs.getNode(run.id, 'echo', options);
  const task = await until(() => client.tasks.get(node.task_id, options), 'suspended');
  assert.equal((await client.workflow_runs.getNode(run.id, 'after_echo', options)).status, 'blocked');
  return { run_id: run.id, task, id: task.suspension.id };
}

async function resume(task_id, suspension_id) {
  const input = { ...payload, padding: '' };
  input.padding = 'x'.repeat((64 << 10) - ExactJson.stringify(input).length);
  const transition = await client.suspensions.resume(task_id, suspension_id, {
    idempotency_key: 'ts-resume', input
  }, options);
  assert.equal(transition.status, 'resumed');
  const queued = await client.tasks.get(task_id, options);
  assert.equal(queued.status, 'queued');
  assert.equal(queued.has_pending_resume, true);
  return { resume_dispatch_id: transition.dispatch_id };
}

async function resumed(task_id, suspension_id) {
  const task = await until(() => client.tasks.get(task_id, options), 'succeeded');
  assert.equal(task.attempt_count, 2);
  assert.equal(task.checkpoint_revision, 2n);
  assert.equal(task.has_pending_resume, false);
  const attempts = await client.tasks.listAttempts(task_id, {}, options);
  assert.deepEqual(attempts.items.map(attempt => attempt.worker_id), ['typescript-test-worker', 'typescript-replacement-worker']);
  const history = await client.suspensions.get(task_id, suspension_id, options);
  assert.ok(history.resume_input_acknowledged_at);
  assert.equal(history.resume_input.value.source, payload.value.source);
  assert.equal(ExactJson.stringify(history.resume_input).length, 64 << 10);
  const finished = await until(() => client.workflow_runs.get(task.workflow_run_id, options), 'succeeded');
  assert.equal(finished.result.value.source, payload.value.source);
  return {};
}

async function terminate(run_id, task_id, suspension_id) {
  const transition = await client.suspensions.terminate(task_id, suspension_id, {
    idempotency_key: 'go-terminate', reason: 'consumer cancelled approval'
  }, options);
  assert.equal(transition.status, 'terminated');
  assert.equal(transition.suspension_id, suspension_id);
  const failed = await until(() => client.workflow_runs.get(run_id, options), 'failed');
  assert.equal(failed.error_code, 'task_failed');
  assert.equal((await client.workflow_runs.getNode(run_id, 'after_echo', options)).status, 'skipped');
  assert.equal((await client.suspensions.get(task_id, suspension_id, options)).termination_reason, 'consumer cancelled approval');
  return {};
}

async function schedules() {
  const creation = {
    idempotency_key: 'ts-schedule', name: 'yearly', definition: { name: workflow_name }, type: 'cron',
    cron_expression: '0 0 1 1 *', input: { value: payload.value }, ends_at: '2126-01-01T00:00:00Z'
  };
  const { schedule: cron, created } = await client.schedules.create(creation, options);
  assert.equal(created, true);
  assert.equal(cron.status, 'active');
  assert.equal(cron.timezone, 'UTC');
  assert.equal(cron.definition.version, undefined);
  assert.equal(cron.input.value.source, payload.value.source);
  assert.ok(cron.next_run_at);
  assert.deepEqual(await client.schedules.create(creation, options), { schedule: cron, created: false });
  await assert.rejects(client.schedules.create({ ...creation, name: 'other' }, options), isRejection(409, 'idempotency_conflict'));

  const { schedule: interval } = await client.schedules.create({
    idempotency_key: 'ts-interval', name: 'sync', definition: { name: workflow_name, version: 1n }, type: 'interval',
    interval: '90m', initial_delay: '5m', starts_at: '2126-01-01T00:00:00Z', input: {}
  }, options);
  assert.equal(interval.interval, '1h30m');
  assert.equal(interval.definition.version, 1n);

  const pinned = await client.schedules.update(cron.id, { definition: { name: workflow_name, version: 1n } }, options);
  assert.equal(pinned.definition.version, 1n);
  assert.equal(pinned.ends_at, cron.ends_at);
  const unbounded = await client.schedules.update(cron.id, { definition: { name: workflow_name }, ends_at: null }, options);
  assert.equal(unbounded.definition.version, undefined);
  assert.equal(unbounded.ends_at, undefined);
  assert.equal(unbounded.input.value.source, payload.value.source);
  // The workflow has no input schema, so null is stored and not treated as omitted.
  assert.equal((await client.schedules.update(cron.id, { input: null }, options)).input, null);
  await assert.rejects(client.schedules.update(cron.id, { interval: '1m' }, options), isRejection(400, 'invalid_input'));

  for (const action of ['pause', 'pause', 'resume', 'resume']) {
    const changed = await client.schedules[action](cron.id, options);
    assert.equal(changed.status, action === 'pause' ? 'paused' : 'active');
  }
  assert.equal((await client.schedules.get(cron.id, options)).name, 'yearly');
  const first = await client.schedules.list({ limit: 1 }, options);
  const second = await client.schedules.list({ limit: 1, after_id: first.next_after_id }, options);
  assert.deepEqual([first.items[0].id, second.items[0].id].sort(), [cron.id, interval.id].sort());
  assert.equal(Object.hasOwn(first.items[0], 'input'), false);

  await assert.rejects(other.schedules.get(cron.id, options), isNotFound);
  await schedule_once();
  for (const { id } of [cron, interval]) {
    assert.equal(await client.schedules.delete(id, options), undefined);
    await assert.rejects(client.schedules.delete(id, options), isNotFound);
  }
  return {};
}

async function schedule_once() {
  const creation = {
    idempotency_key: 'ts-once', name: 'report', definition: { name: workflow_name }, type: 'once', delay: '8760h', input: {}
  };
  const { schedule: delayed, created } = await client.schedules.create(creation, options);
  assert.equal(created, true);
  assert.equal(delayed.type, 'once');
  assert.equal(delayed.next_run_at, delayed.run_at);
  assert.deepEqual(await client.schedules.create(creation, options), { schedule: delayed, created: false });

  const run_at = '2126-01-01T00:00:00Z';
  const moved = await client.schedules.update(delayed.id, { run_at }, options);
  assert.deepEqual([moved.run_at, moved.next_run_at], [run_at, run_at]);
  await assert.rejects(client.schedules.update(delayed.id, { run_at: '2020-01-01T00:00:00Z' }, options), isRejection(400, 'invalid_input'));
  const paused = await client.schedules.pause(delayed.id, options);
  assert.deepEqual([paused.run_at, paused.next_run_at], [run_at, undefined]);
  assert.equal(await client.schedules.delete(delayed.id, options), undefined);
}

function isRejection(status, code) {
  return error => error instanceof APIError && error.status === status && error.code === code;
}

const [phase, ...args] = process.argv.slice(2);
const steps = { setup, execute, resume, resumed, terminated: terminate, schedules };
process.stdout.write(JSON.stringify(await steps[phase](...args)));
