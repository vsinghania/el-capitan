import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
  APIError, ConfigurationError, ExactJson, LosslessNumber, ProtocolError, RequestValidationError, ElCapitanClient
} from '../dist/index.js';

import { assertCanonicalExchange, assertCompleteCoverage, canonicalOperations } from './canonical_http.mjs';

const endpoint = 'https://example.invalid/engine';
const operations = canonicalOperations(/^\/v1\/(?:tasks|task-definitions|workflow-definitions|workflow-runs|schedules|tenants)(?:\/|$)/);
const api_key = 'tenant-private-key';
const date = '2026-12-12T01:00:00.123456789Z';
const max_int64 = 9223372036854775807n;
const definition = { name: 'test.echo', version: max_int64, scope: 'global' };
const policy = { task_timeout_ms: 90000, max_attempts: 1, max_suspensions: 0, attempt_timeout_ms: 1000, retry_base_ms: 10, retry_cap_ms: 10 };
const version = {
  id: 'task-version', name: definition.name, scope: 'tenant', task_definition_id: 'task-definition',
  version: max_int64, content_hash: 'a'.repeat(64), created_at: date, default_execution_policy: policy
};
const workflow_definition = {
  nodes: [{ kind: 'task', key: 'echo', definition, execution_policy: { task_timeout_ms: 30000 }, input: { false_value: false } }],
  output: null
};
const workflow_version = {
  id: 'workflow-version', name: 'test.pipeline', workflow_definition_id: 'workflow-definition',
  version: max_int64, content_hash: 'a'.repeat(64), created_at: date
};
const task = {
  id: 'task', status: 'succeeded', definition, definition_version_id: version.id, correlation_id: 'trace',
  input: [0, false, null], result: null, attempt_count: 1, failure_count: 0, suspension_count: 0,
  checkpoint_revision: max_int64, has_pending_resume: false, execution_policy: policy,
  created_at: date, updated_at: date
};
const attempt = {
  id: 'attempt', number: 1, worker_id: 'worker', fencing_token: 9007199254740993n, status: 'succeeded',
  started_at: date, deadline_at: date, lease_expires_at: date, finished_at: date
};
const run = {
  id: 'run', status: 'running', definition_content_hash: 'a'.repeat(64), correlation_id: 'trace',
  created_at: date, updated_at: date
};
const scheduled_run = { ...run, schedule_id: 'daily', scheduled_at: date };
const node = { id: 'node', kind: 'task', key: 'echo', task_id: task.id, status: 'blocked', depends_on: [] };
const suspension = {
  id: 'suspension', attempt_id: attempt.id, number: 1, status: 'waiting',
  checkpoint_revision: max_int64, suspended_at: date, expires_at: null
};
const cron_schedule = {
  id: 'daily', name: 'Daily report', definition: { name: workflow_version.name }, type: 'cron', status: 'active',
  cron_expression: '0 9 * * *', timezone: 'Asia/Kolkata', overlap_policy: 'skip', misfire_policy: 'fire_once',
  next_run_at: date, created_at: date, updated_at: date
};
const interval_schedule = {
  id: 'sync', name: 'Sync', definition: { name: workflow_version.name, version: max_int64 }, type: 'interval', status: 'paused',
  interval: '1h30m', initial_delay: '0s', starts_at: date, ends_at: date, last_run_id: 'run',
  last_error: 'invalid_workflow_input', created_at: date, updated_at: date
};
const once_schedule = {
  id: 'report', name: 'Report', definition: { name: workflow_version.name }, type: 'once', status: 'active',
  run_at: date, next_run_at: date, created_at: date, updated_at: date
};
const completed_schedule = {
  id: 'report', name: 'Report', definition: { name: workflow_version.name }, type: 'once', status: 'completed',
  run_at: date, last_run_id: 'run', created_at: date, updated_at: date
};
const transition = { suspension_id: suspension.id, status: 'resumed', dispatch_id: 'dispatch' };

test('public client rejects the shared malformed success responses without retrying', async t => {
  const fixtures = JSON.parse(readFileSync(new URL('../../../api/fixtures/public-http-responses-v1.json', import.meta.url), 'utf8'));
  const idempotency_key = 'operation-key';
  const calls = {
    submitTask: client => client.tasks.submit({ idempotency_key, definition, input: null }),
    registerTaskDefinition: client => client.task_definitions.register({
      idempotency_key, name: definition.name, input_schema: true, output_schema: true
    }),
    registerWorkflowDefinition: client => client.workflow_definitions.register({
      idempotency_key, name: workflow_version.name, ...workflow_definition
    }),
    updateTaskDefinition: client => client.task_definitions.update(definition.name, { display_name: 'Label' }),
    updateWorkflowDefinition: client => client.workflow_definitions.update(workflow_version.name, { display_name: 'Label' }),
    submitWorkflow: client => client.workflow_runs.submit({
      idempotency_key, definition: { name: workflow_version.name, version: max_int64 }, input: null
    }),
    resumeTaskSuspension: client => client.suspensions.resume('task-1', 'suspension-1', { idempotency_key, input: null }),
    terminateTaskSuspension: client => client.suspensions.terminate('task-1', 'suspension-1', { idempotency_key, reason: 'done' }),
    listTasks: client => client.tasks.list(),
    createSchedule: client => client.schedules.create({
      idempotency_key, name: 'daily', definition: { name: 'sum' }, type: 'cron', cron_expression: '0 9 * * *', input: null
    }),
    updateSchedule: client => client.schedules.update('schedule-1', { name: 'daily' }),
    pauseSchedule: client => client.schedules.pause('schedule-1'),
    resumeSchedule: client => client.schedules.resume('schedule-1'),
    getSchedule: client => client.schedules.get('schedule-1'),
    listSchedules: client => client.schedules.list(),
    getCurrentTenant: client => client.tenants.current(),
    getBrokerCredentials: client => client.tenants.getBrokerCredentials()
  };
  for (const fixture of fixtures) {
    await t.test(fixture.name, async t => {
      const fetch = t.mock.method(globalThis, 'fetch', async () => json(fixture.body, fixture.status));
      const client = ElCapitanClient.create({ endpoint, api_key });
      await assert.rejects(() => calls[fixture.operation](client), ProtocolError);
      assert.equal(fetch.mock.callCount(), 1);
    });
  }
});

test('task timeout decoding preserves absence and checks exact bounded integers', async t => {
  const legacy = { ...policy };
  delete legacy.task_timeout_ms;
  const replies = [
    { ...task, execution_policy: { ...legacy, future_field: 1 } },
    { ...task, status: 'failed', error_code: 'task_timeout' },
    ...[0, -1, 1.5, 86400001, null].map(task_timeout_ms => ({
      ...task, execution_policy: { ...legacy, task_timeout_ms }
    }))
  ];
  t.mock.method(globalThis, 'fetch', async () => json(replies.shift(), 200));
  const client = ElCapitanClient.create({ endpoint, api_key });
  assert.deepEqual((await client.tasks.get(task.id)).execution_policy, legacy);
  assert.equal((await client.tasks.get(task.id)).error_code, 'task_timeout');
  for (const reply of [...replies]) {
    await assert.rejects(client.tasks.get(reply.id), ProtocolError);
  }
});

test('construction validates endpoint, key and retry settings without I/O', t => {
  const fetch = t.mock.method(globalThis, 'fetch', () => assert.fail('construction initiated I/O'));
  for (const valid of [endpoint, 'https://other.invalid/', 'http://localhost:8080', 'http://127.0.0.2', 'http://[::1]']) {
    assert.ok(ElCapitanClient.create({ endpoint: valid, api_key }));
  }
  for (const invalid of ['http://external.invalid', 'ftp://localhost', 'https:localhost', 'https:///localhost',
    'https://@localhost', 'https://name:password@localhost', 'https://localhost?', 'https://localhost#',
    'https://localhost/has a space', 'http://127.0.0.2.external.invalid', 'https://localhost\\other.invalid']) {
    assert.throws(() => ElCapitanClient.create({ endpoint: invalid, api_key }), ConfigurationError, invalid);
  }
  for (const key of ['', 'has a space', 'á', 'test\n', 'k'.repeat(257)]) {
    assert.throws(() => ElCapitanClient.create({ endpoint, api_key: key }), ConfigurationError);
  }
  for (const retry of [{ max_retries: -1 }, { max_retries: 11 }, { initial_backoff_ms: 10, max_backoff_ms: 1 }]) {
    assert.throws(() => ElCapitanClient.create({ endpoint, api_key, retry }), ConfigurationError);
  }
  assert.equal(fetch.mock.callCount(), 0);
});

test('every public operation uses its canonical route, payload and response contract', async t => {
  const client_options = { endpoint, api_key };
  const task_registration = {
    name: definition.name, input_schema: true, output_schema: { type: 'object' },
    suspension: { request_schema: true }, default_execution_policy: policy
  };
  const workflow_registration = { name: workflow_version.name, ...workflow_definition };
  const run_reference = { name: workflow_version.name, version: max_int64 };
  const task_submission = { definition, input: [0, false, null], execution_policy: { max_suspensions: 0, task_timeout_ms: 90000 } };
  const cron_creation = {
    name: 'Daily report', definition: { name: workflow_version.name }, type: 'cron', cron_expression: '0 9 * * *',
    timezone: 'Asia/Kolkata', overlap_policy: 'skip', misfire_policy: 'fire_once', input: null
  };
  const interval_creation = {
    name: 'Sync', definition: { name: workflow_version.name, version: max_int64 }, type: 'interval', interval: '90m',
    initial_delay: '0s', starts_at: date, ends_at: null, input: false
  };
  const once_creation = { name: 'Report', definition: { name: workflow_version.name }, type: 'once', input: null };
  const schedule_update = { definition: { name: workflow_version.name }, input: null, starts_at: null, ends_at: date };
  const task_summary = { id: 'definition', scope: 'tenant', name: 'test.echo', latest_version: max_int64 };
  const workflow_summary = { id: 'definition', name: 'test.pipeline', latest_version: max_int64 };
  const key = 'logical-operation';
  const call = (path, response, invoke, expected, details = {}) => ({ path, response, invoke, expected, ...details });
  const cases = [
    call('/v1/task-definitions', version, c => c.task_definitions.register({ ...task_registration, idempotency_key: key }),
      { version, created: true }, { status: 201, body: task_registration }),
    call('/v1/task-definitions', version, c => c.task_definitions.register({ ...task_registration, idempotency_key: key }),
      { version, created: false }, { status: 200, body: task_registration }),
    call('/v1/task-definitions', { ...version, display_name: 'Écho 🚀' },
      c => c.task_definitions.register({ ...task_registration, display_name: ' Écho 🚀 ', idempotency_key: key }),
      { version: { ...version, display_name: 'Écho 🚀' }, created: true },
      { status: 201, body: { ...task_registration, display_name: ' Écho 🚀 ' } }),
    call('/v1/task-definitions/test.echo', { ...task_summary, display_name: 'Echo' },
      c => c.task_definitions.update('test.echo', { display_name: 'Echo' }), { ...task_summary, display_name: 'Echo' },
      { method: 'PATCH', keyless: true, body: { display_name: 'Echo' } }),
    call('/v1/task-definitions?limit=1&after_name=test.cursor&scope=global', { items: [], next_after_name: 'test.next' },
      c => c.task_definitions.list({ limit: 1, after_name: 'test.cursor', scope: 'global' }), { items: [], next_after_name: 'test.next' }),
    call('/v1/task-definitions/test.echo/versions?limit=1&after_version=9223372036854775807&scope=global',
      { items: [version], next_after_version: max_int64 },
      c => c.task_definitions.listVersions('test.echo', { limit: 1, after_version: max_int64, scope: 'global' }),
      { items: [version], next_after_version: max_int64 }),
    call('/v1/task-definitions/test.echo/versions/9223372036854775807?scope=global', { ...version, input_schema: true, output_schema: false },
      c => c.task_definitions.getVersion('test.echo', max_int64, { scope: 'global' }), { ...version, input_schema: true, output_schema: false }),
    call('/v1/workflow-definitions', workflow_version, c => c.workflow_definitions.register({ ...workflow_registration, idempotency_key: key }),
      { version: workflow_version, created: true }, { status: 201, body: workflow_registration }),
    call('/v1/workflow-definitions', workflow_version,
      c => c.workflow_definitions.register({ ...workflow_registration, idempotency_key: key }),
      { version: workflow_version, created: false }, { status: 200, body: workflow_registration }),
    call('/v1/workflow-definitions/test.pipeline', workflow_summary,
      c => c.workflow_definitions.update('test.pipeline', { display_name: null }), workflow_summary,
      { method: 'PATCH', keyless: true, body: { display_name: null } }),
    call('/v1/workflow-definitions?limit=1&after_name=test.cursor', { items: [] },
      c => c.workflow_definitions.list({ after_name: 'test.cursor', limit: 1 }), { items: [] }),
    call('/v1/workflow-definitions/test.pipeline/versions?limit=1&after_version=9223372036854775807', { items: [workflow_version] },
      c => c.workflow_definitions.listVersions('test.pipeline', { limit: 1, after_version: max_int64 }), { items: [workflow_version] }),
    call('/v1/workflow-definitions/test.pipeline/versions/9223372036854775807',
      { ...workflow_version, input_schema: true, output_schema: true, nodes: [], output: null },
      c => c.workflow_definitions.getVersion('test.pipeline', max_int64),
      { ...workflow_version, input_schema: true, output_schema: true, nodes: [], output: null }),
    call('/v1/tasks', task, c => c.tasks.submit({ ...task_submission, idempotency_key: key, correlation_id: 'trace' }),
      { task, created: true }, { status: 202, body: task_submission, correlation: 'trace' }),
    call('/v1/tasks', task, c => c.tasks.submit({ ...task_submission, idempotency_key: key }),
      { task, created: false }, { status: 200, body: task_submission }),
    call('/v1/tasks/task', task, c => c.tasks.get('task'), task),
    call('/v1/tasks?limit=1&after_id=first&status=succeeded', { items: [task], next_after_id: 'task' },
      c => c.tasks.list({ limit: 1, after_id: 'first', status: 'succeeded' }), { items: [task], next_after_id: 'task' }),
    call('/v1/tasks/task/attempts?limit=1&after_number=1', { items: [attempt], next_after_number: 1 },
      c => c.tasks.listAttempts('task', { limit: 1, after_number: 1 }), { items: [attempt], next_after_number: 1 }),
    call('/v1/workflow-runs', { ...run, definition: run_reference },
      c => c.workflow_runs.submit({ idempotency_key: key, definition: run_reference, input: null }),
      { run: { ...run, definition: run_reference }, created: true }, { status: 202, body: { definition: run_reference, input: null } }),
    call('/v1/workflow-runs', run, c => c.workflow_runs.submit({ idempotency_key: key, inline_definition: workflow_definition, input: false }),
      { run, created: false }, { status: 200, body: { inline_definition: workflow_definition, input: false } }),
    call('/v1/workflow-runs/run', { ...run, input: null, input_schema: true, output_schema: true, output: false },
      c => c.workflow_runs.get('run'), { ...run, input: null, input_schema: true, output_schema: true, output: false }),
    call('/v1/workflow-runs?limit=1&after_id=first', { items: [run], next_after_id: 'run' },
      c => c.workflow_runs.list({ limit: 1, after_id: 'first' }), { items: [run], next_after_id: 'run' }),
    call('/v1/workflow-runs?schedule_id=daily', { items: [scheduled_run] },
      c => c.workflow_runs.list({ schedule_id: 'daily' }), { items: [scheduled_run] }),
    call('/v1/workflow-runs/run/nodes?limit=1&after_key=first', { items: [node], next_after_key: 'echo' },
      c => c.workflow_runs.listNodes('run', { limit: 1, after_key: 'first' }), { items: [node], next_after_key: 'echo' }),
    call('/v1/workflow-runs/run/nodes/echo', { ...node, input: null },
      c => c.workflow_runs.getNode('run', 'echo'), { ...node, input: null }),
    call('/v1/tasks/task/suspensions?limit=1&after_number=1', { items: [suspension], next_after_number: 1 },
      c => c.suspensions.list('task', { limit: 1, after_number: 1 }), { items: [suspension], next_after_number: 1 }),
    call('/v1/tasks/task/suspensions/suspension', { ...suspension, checkpoint: false, request: 0, resume_input: null },
      c => c.suspensions.get('task', 'suspension'), { ...suspension, checkpoint: false, request: 0, resume_input: null }),
    call('/v1/tasks/task/suspensions/suspension/resume', transition,
      c => c.suspensions.resume('task', 'suspension', { idempotency_key: key, input: null }), transition, { body: { input: null } }),
    call('/v1/tasks/task/suspensions/suspension/terminate', { suspension_id: 'suspension', status: 'terminated' },
      c => c.suspensions.terminate('task', 'suspension', { idempotency_key: key, reason: 'cancelled' }),
      { suspension_id: 'suspension', status: 'terminated' }, { body: { reason: 'cancelled' } }),
    call('/v1/schedules', { ...cron_schedule, input: null },
      c => c.schedules.create({ ...cron_creation, idempotency_key: key }),
      { schedule: { ...cron_schedule, input: null }, created: true }, { status: 201, body: cron_creation }),
    call('/v1/schedules', { ...interval_schedule, input: false },
      c => c.schedules.create({ ...interval_creation, idempotency_key: key }),
      { schedule: { ...interval_schedule, input: false }, created: false }, { status: 200, body: interval_creation }),
    call('/v1/schedules', { ...once_schedule, input: null },
      c => c.schedules.create({ ...once_creation, run_at: date, idempotency_key: key }),
      { schedule: { ...once_schedule, input: null }, created: true }, { status: 201, body: { ...once_creation, run_at: date } }),
    call('/v1/schedules', { ...completed_schedule, input: null },
      c => c.schedules.create({ ...once_creation, delay: '90m', idempotency_key: key }),
      { schedule: { ...completed_schedule, input: null }, created: false }, { status: 200, body: { ...once_creation, delay: '90m' } }),
    call('/v1/schedules/daily', { ...cron_schedule, input: null }, c => c.schedules.get('daily'), { ...cron_schedule, input: null }),
    call('/v1/tenants/me/broker-credentials',
      { tenant_id: 'tenant', broker_credentials: { url: 'amqps://user:secret@broker.example/', future: true } },
      c => c.tenants.getBrokerCredentials(),
      { tenant_id: 'tenant', broker_credentials: { url: 'amqps://user:secret@broker.example/' } }),
    call('/v1/tenants/me', { id: 'tenant', status: 'suspended', future: true }, c => c.tenants.current(),
      { id: 'tenant', status: 'suspended' }),
    call('/v1/schedules?limit=2&after_id=first', { items: [cron_schedule, interval_schedule], next_after_id: 'sync' },
      c => c.schedules.list({ limit: 2, after_id: 'first' }), { items: [cron_schedule, interval_schedule], next_after_id: 'sync' }),
    call('/v1/schedules', { items: [once_schedule, completed_schedule] }, c => c.schedules.list(),
      { items: [once_schedule, completed_schedule] }),
    call('/v1/schedules/report', { ...once_schedule, input: null }, c => c.schedules.update('report', { run_at: date }),
      { ...once_schedule, input: null }, { method: 'PATCH', keyless: true, body: { run_at: date } }),
    call('/v1/schedules/sync', { ...interval_schedule, input: null }, c => c.schedules.update('sync', schedule_update),
      { ...interval_schedule, input: null }, { method: 'PATCH', keyless: true, body: schedule_update }),
    call('/v1/schedules/sync/pause', { ...interval_schedule, input: null }, c => c.schedules.pause('sync'),
      { ...interval_schedule, input: null }, { method: 'POST' }),
    call('/v1/schedules/daily/resume', { ...cron_schedule, input: null }, c => c.schedules.resume('daily'),
      { ...cron_schedule, input: null }, { method: 'POST' }),
    call('/v1/schedules/sync', undefined, c => c.schedules.delete('sync'), undefined, { method: 'DELETE', status: 204 })
  ];
  let next;
  const observed = new Set();
  const fetch = t.mock.method(globalThis, 'fetch', async (url, init) => {
    const actual_url = new URL(url);
    const expected_url = new URL(endpoint + next.path);
    actual_url.searchParams.sort();
    expected_url.searchParams.sort();
    assert.equal(actual_url.href, expected_url.href);
    actual_url.pathname = actual_url.pathname.slice(new URL(endpoint).pathname.length);
    assertCanonicalExchange(operations, actual_url, init, next.status ?? 200, next.status !== 204, observed);
    assert.equal(init.redirect, 'manual');
    assert.equal(init.headers.get('authorization'), 'Bearer ' + api_key);
    assert.equal(init.headers.get('accept'), 'application/json');
    assert.equal(init.headers.get('x-correlation-id'), next.correlation ?? null);
    if (next.body) {
      assert.equal(init.method, next.method ?? 'POST');
      assert.equal(init.headers.get('idempotency-key'), next.keyless ? null : key);
      assert.equal(init.headers.get('content-type'), 'application/json');
      assert.equal(init.body, ExactJson.stringify(next.body));
    } else {
      assert.equal(init.method, next.method ?? 'GET');
      assert.equal(init.body, undefined);
      assert.equal(init.headers.get('idempotency-key'), null);
    }
    return next.status === 204 ? new Response(null, { status: 204 }) : json(next.response, next.status);
  });
  const client = ElCapitanClient.create(client_options);
  for (next of cases) {
    await assert.doesNotReject(async () => assert.deepEqual(await next.invoke(client), next.expected), next.path);
  }
  assert.equal(fetch.mock.callCount(), cases.length);
  assertCompleteCoverage(operations, observed);
});

test('instances keep tenant credentials, endpoints and retry options independent', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async (_url, init) =>
    init.headers.get('authorization') === 'Bearer first'
      ? json({ error: { code: 'unavailable', message: 'try again' } }, 503)
      : json({ items: [] }));
  const retry = { max_retries: 0 };
  const config = { endpoint, api_key: 'first', retry };
  const first = ElCapitanClient.create(config);
  const second = ElCapitanClient.create({ endpoint: 'https://second.invalid', api_key: 'second' });
  config.api_key = 'mutated';
  retry.max_retries = 2;
  const [failed, passed] = await Promise.allSettled([first.tasks.list(), second.tasks.list()]);
  assert.equal(failed.status, 'rejected');
  assert.equal(failed.reason.diagnostics.attempts, 1);
  assert.deepEqual(passed.value, { items: [] });
  assert.deepEqual(fetch.mock.calls.map(call => call.arguments[0]), [endpoint + '/v1/tasks', 'https://second.invalid/v1/tasks']);
});

test('invalid values never reach fetch and prototype-sensitive JSON keys remain data', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async (_url, init) => {
    const submitted = JSON.parse(init.body).input;
    assert.equal(Object.getOwnPropertyDescriptor(submitted, '__proto__').value.polluted, true);
    return json({ ...task, input: submitted });
  });
  const client = ElCapitanClient.create({ endpoint, api_key });
  const cyclic = {};
  cyclic.self = cyclic;
  const sparse = Array(1);
  const getter = { get x() { assert.fail('accessor invoked'); } };
  for (const invalid of [undefined, NaN, Infinity, 2 ** 53, 1n, new Date(), { toJSON: () => null },
    { prop: undefined }, Symbol('value'), cyclic, sparse, getter, { [Symbol('key')]: true }]) {
    await assert.rejects(client.tasks.submit({ idempotency_key: 'operation', definition, input: invalid }), RequestValidationError);
  }
  await assert.rejects(client.tasks.submit({ idempotency_key: 'operation', definition, input: '['.repeat(65) + 'a'.repeat(65536) }), RequestValidationError);
  let deeply_nested = null;
  for (let level = 0; level < 65; level++) deeply_nested = [deeply_nested];
  await assert.rejects(client.tasks.submit({ idempotency_key: 'operation', definition, input: deeply_nested }), RequestValidationError);
  await assert.rejects(client.tasks.submit({ definition, input: null }), RequestValidationError);
  await assert.rejects(client.tasks.submit({ idempotency_key: 'space key', definition, input: null }), RequestValidationError);
  await assert.rejects(client.tasks.submit({ idempotency_key: 'operation', definition: { name: definition.name, version: 1 }, input: null }), RequestValidationError);
  await assert.rejects(client.workflow_runs.submit({ idempotency_key: 'operation', input: null }), RequestValidationError);
  await assert.rejects(client.workflow_runs.submit({
    idempotency_key: 'operation', definition, inline_definition: workflow_definition, input: null
  }), RequestValidationError);
  for (const path of ['../tasks', '..', '%2F', 'encoded?query', 'https://host', 'abc\n']) {
    await assert.rejects(client.tasks.get(path), RequestValidationError);
  }
  assert.equal(fetch.mock.callCount(), 0);
  const input = JSON.parse('{"__proto__":{"polluted":true},"prototype":false,"constructor":0,"toJSON":null}');
  const response = await client.tasks.submit({ idempotency_key: 'operation', definition, input });
  assert.deepEqual(response.task.input, input);
  assert.equal({}.polluted, undefined);
});

test('safe business validation reaches the engine and returns its API error', async t => {
  const bodies = [];
  t.mock.method(globalThis, 'fetch', async (_url, init) => {
    bodies.push(JSON.parse(init.body));
    return json({ error: { code: 'invalid_request', message: 'engine rejected business data' } }, 400);
  });
  const client = ElCapitanClient.create({ endpoint, api_key });
  const invalid = error => error instanceof APIError && error.status === 400 && error.code === 'invalid_request';
  await assert.rejects(client.task_definitions.register({
    idempotency_key: 'invalid-policy', name: 'demo.task', input_schema: true, output_schema: true,
    default_execution_policy: { max_attempts: 0, max_suspensions: 101 }
  }), invalid);
  await assert.rejects(client.workflow_definitions.register({
    idempotency_key: 'invalid-dag', name: 'demo.workflow',
    nodes: [{ key: 'echo', kind: 'task', definition, depends_on: ['echo', 'echo'], input: null }],
    output: null
  }), invalid);
  assert.deepEqual(bodies[0].default_execution_policy, { max_attempts: 0, max_suspensions: 101 });
  assert.deepEqual(bodies[1].nodes[0].depends_on, ['echo', 'echo']);
});

test('definition updates reject invalid requests and responses for another definition', async t => {
  let reply;
  const fetch = t.mock.method(globalThis, 'fetch', async () => json(reply));
  const client = ElCapitanClient.create({ endpoint, api_key });
  const summary = { id: 'definition', name: 'test.flow', latest_version: 1n };
  const update_task = () => client.task_definitions.update('test.flow', { display_name: 'Label' });
  const update_workflow = () => client.workflow_definitions.update('test.flow', { display_name: 'Label' });
  for (const invalid of [{ name: 'other' }, { display_name: undefined }, { display_name: 'x', idempotency_key: 'key' }]) {
    await assert.rejects(client.task_definitions.update('test.flow', invalid), RequestValidationError);
    await assert.rejects(client.workflow_definitions.update('test.flow', invalid), RequestValidationError);
  }
  await assert.rejects(client.task_definitions.update('../tasks', { display_name: 'x' }), RequestValidationError);
  assert.equal(fetch.mock.callCount(), 0);

  const mismatches = [
    [update_task, { ...summary, scope: 'tenant', name: 'other' }], [update_task, { ...summary, scope: 'global' }],
    [update_task, { ...summary, scope: 'tenant', display_name: 'x'.repeat(129) }],
    [update_workflow, { ...summary, name: 'other' }], [update_workflow, { ...summary, display_name: null }]
  ];
  for (const [invoke, mismatch] of mismatches) {
    reply = mismatch;
    await assert.rejects(invoke(), error => error instanceof ProtocolError &&
      error.diagnostics.attempts === 1 && error.diagnostics.outcome_unknown);
  }
  // Length counts code points, not UTF-16 units.
  reply = { ...summary, display_name: '🚀'.repeat(128) };
  assert.equal((await update_workflow()).display_name, reply.display_name);
});

test('schedule requests keep omitted, null and invalid members distinct', async t => {
  const bodies = [];
  const fetch = t.mock.method(globalThis, 'fetch', async (_url, init) => {
    bodies.push(init.body);
    return json({ ...cron_schedule, input: null });
  });
  const client = ElCapitanClient.create({ endpoint, api_key });
  for (const update of [{}, { input: null }, { starts_at: null }, { ends_at: null, name: 'renamed' }]) {
    await client.schedules.update('daily', update);
  }
  assert.deepEqual(bodies, ['{}', '{"input":null}', '{"starts_at":null}', '{"ends_at":null,"name":"renamed"}']);

  const creation = { idempotency_key: 'key', name: 'n', definition: { name: 'n' }, type: 'cron', cron_expression: '* * * * *', input: null };
  for (const invalid of [
    { ...creation, input: undefined }, { ...creation, idempotency_key: undefined }, { ...creation, next_run_at: date },
    { ...creation, definition: { name: 'n', version: 1 } }, { ...creation, definition: { name: 'n', scope: 'global' } },
    { ...creation, input: 'x'.repeat(64 << 10) }
  ]) {
    await assert.rejects(client.schedules.create(invalid), RequestValidationError);
  }
  for (const invalid of [{ starts_at: undefined }, { type: 'interval' }, { idempotency_key: 'key' }, { delay: '1h' }, { input: 'x'.repeat(64 << 10) }]) {
    await assert.rejects(client.schedules.update('daily', invalid), RequestValidationError);
  }
  await assert.rejects(client.schedules.delete('../daily'), RequestValidationError);
  assert.equal(fetch.mock.callCount(), 4);
});

test('schedule mutations reject a response for another resource or transition', async t => {
  let reply;
  const fetch = t.mock.method(globalThis, 'fetch', async () => json(reply));
  const client = ElCapitanClient.create({ endpoint, api_key });
  const active = { ...cron_schedule, input: null };
  const paused = { ...active, status: 'paused' };
  const completed = { ...completed_schedule, input: null };
  const create = () => client.schedules.create({
    idempotency_key: 'key', name: 'Daily report', definition: { name: workflow_version.name }, type: 'cron',
    cron_expression: '0 9 * * *', input: { original: true }
  });
  const update = () => client.schedules.update('daily', { name: 'renamed' });
  const pause = () => client.schedules.pause('daily');
  const resume = () => client.schedules.resume('daily');
  const mismatches = [
    [create, { ...active, definition: { name: 'other.flow' } }], [create, { ...active, type: 'interval' }],
    [update, { ...active, id: 'other' }],
    [pause, { ...paused, id: 'other' }], [pause, active], [pause, { ...active, status: 'expired' }],
    [pause, { ...completed, id: 'daily' }], [resume, { ...completed, id: 'daily' }],
    [resume, { ...active, id: 'other' }], [resume, paused], [resume, { ...active, status: 'expired' }]
  ];
  for (const [invoke, mismatch] of mismatches) {
    reply = mismatch;
    await assert.rejects(invoke(), error => error instanceof ProtocolError &&
      error.diagnostics.attempts === 1 && error.diagnostics.outcome_unknown);
  }
  assert.equal(fetch.mock.callCount(), mismatches.length);

  // A replay reports the current state, which can differ from the request.
  reply = {
    ...paused, name: 'renamed', definition: { name: workflow_version.name, version: 3n },
    cron_expression: '0 10 * * *', timezone: 'UTC', overlap_policy: 'allow'
  };
  assert.deepEqual(await create(), { schedule: reply, created: false });
  reply = paused;
  assert.deepEqual(await pause(), paused);
  assert.deepEqual(await update(), paused);
  reply = active;
  assert.deepEqual(await resume(), active);
});

test('schedule rejections keep their documented codes', async t => {
  let failure;
  t.mock.method(globalThis, 'fetch', async () => json({ error: { code: failure.code, message: 'rejected' } }, failure.status));
  const client = ElCapitanClient.create({ endpoint, api_key });
  for (failure of [
    { status: 409, code: 'idempotency_conflict' }, { status: 409, code: 'schedule_limit_reached' },
    { status: 409, code: 'schedule_expired' }, { status: 409, code: 'schedule_activated' },
    { status: 409, code: 'schedule_changed' }, { status: 409, code: 'schedule_completed' }, { status: 422, code: 'invalid_workflow_input' },
    { status: 422, code: 'invalid_policy' }
  ]) {
    await assert.rejects(client.schedules.update('daily', { input: null }), error => error instanceof APIError &&
      error.status === failure.status && error.code === failure.code && !error.diagnostics.outcome_unknown);
  }
});

test('wire numbers map to bounded native numbers or exact tokens according to decimal value', async t => {
  const payload = {
    fraction: 0.1,
    lexical: LosslessNumber.create('1.0'),
    decimal: LosslessNumber.create('0.10000000000000000001'),
    max: LosslessNumber.create('9223372036854775807'),
    edge: Number.MAX_SAFE_INTEGER,
    overflow: LosslessNumber.create('1e999999999999999'),
    underflow: LosslessNumber.create('1e-400'),
    negative_zero: -0
  };
  t.mock.method(globalThis, 'fetch', async () => json({ ...task, result: payload }));
  const client = ElCapitanClient.create({ endpoint, api_key });
  const { result } = await client.tasks.get('task');
  for (const name of ['decimal', 'max', 'overflow', 'underflow']) {
    assert.ok(result[name] instanceof LosslessNumber);
    assert.equal(result[name].source, payload[name].source);
  }
  assert.equal(result.fraction, 0.1);
  assert.equal(result.lexical, 1);
  assert.equal(result.edge, Number.MAX_SAFE_INTEGER);
  assert.ok(Object.is(result.negative_zero, -0));
  assert.equal(ExactJson.stringify({ n: max_int64, amount: payload.decimal }), '{"n":9223372036854775807,"amount":0.10000000000000000001}');
  for (const invalid of ['NaN', '01', '1.', '3e', '1\n', '1_000', 'Infinity']) {
    assert.throws(() => LosslessNumber.create(invalid), SyntaxError);
  }
});

test('reject malformed, oversized and incompatible complete responses without retry', async t => {
  const cases = [
    ['invalid JSON', '{'],
    ['duplicate names', '{"items":[],"i\\u0074ems":[]}'],
    ['missing required field', '{}'],
    ['unexpected required field type', '{"items":null}'],
    ['excessive depth', '{"items":[],"extra":' + '['.repeat(73) + 'null' + ']'.repeat(73) + '}'],
    ['oversize', '{"items":[],"extra":"' + 'x'.repeat(1 << 20) + '"}'],
    ['invalid UTF-8', Uint8Array.from([0x22, 0xff, 0x22])],
    ['incorrect media type', '{"items":[]}', 'text/html'],
    ['unexpected successful status', '{"items":[]}', 'application/json', 201]
  ];
  let response;
  const fetch = t.mock.method(globalThis, 'fetch', async () => response);
  const client = ElCapitanClient.create({ endpoint, api_key });
  for (const [label, body, type = 'application/json', status = 200] of cases) {
    response = new Response(body, { status, headers: { 'content-type': type } });
    await assert.rejects(client.tasks.list(), error => error instanceof ProtocolError && error.diagnostics.attempts === 1, label);
  }
  assert.equal(fetch.mock.callCount(), cases.length);

  response = json({ ...task, checkpoint_revision: 9223372036854775808n });
  await assert.rejects(client.tasks.get('task'), ProtocolError);
  response = json({ ...task, checkpoint_revision: LosslessNumber.create('1e0') });
  await assert.rejects(client.tasks.get('task'), ProtocolError);
  response = json({ ...task, updated_at: '2026-02-30T01:00:00Z' });
  await assert.rejects(client.tasks.get('task'), ProtocolError);
  response = new Response('{"error":{"code":"bad","message":true}}', { status: 401, headers: { 'content-type': 'application/json' } });
  await assert.rejects(client.tasks.list(), error => error instanceof APIError && error.status === 401 && error.code === undefined);
  response = json({ error: { code: api_key, message: api_key + ' private payload' } }, 403);
  await assert.rejects(client.tasks.list(), error => error instanceof APIError && !String(error).includes(api_key) &&
    !JSON.stringify(error).includes(api_key));
});

function json(value, status = 200) {
  return new Response(ExactJson.stringify(value), { status, headers: { 'content-type': 'application/json' } });
}
