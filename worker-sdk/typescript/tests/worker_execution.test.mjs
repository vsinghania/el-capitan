import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { inspect } from 'node:util';
import { WireJson } from '../dist/protocol/wire_json.js';
import {
  CheckpointClosedError, CheckpointRejectedError, CheckpointUncertainError, ConfigurationError,
  ExactJson, PermanentTaskError, Sha256Handler, WorkerAuthenticationError, WorkerOutcome,
  WorkerProtocolError, WorkflowWorker
} from '../dist/index.js';
import { AssignmentExecutor } from '../dist/worker/assignment_executor.js';
import { AssignmentLease } from '../dist/worker/assignment_lease.js';
import { CheckpointManager } from '../dist/worker/checkpoint_manager.js';
import { ExecutionPool } from '../dist/worker/execution_pool.js';
import { WorkerApiClient } from '../dist/worker/worker_api_client.js';
import { WorkerClock } from '../dist/worker/worker_clock.js';
import { WorkerDiagnostics } from '../dist/worker/worker_diagnostics.js';
import { WorkerNotification } from '../dist/worker/worker_notification.js';
import { WorkerRegistry } from '../dist/worker/worker_registry.js';

const owner = { worker_id: 'test-worker', task_id: 'task-1', attempt_id: 'attempt-1', fencing_token: 9007199254740993n };
const definition = { scope: 'tenant', name: 'demo.task', version: 9223372036854775807n };
const registration = { definition, handler: () => WorkerOutcome.success(null) };
const version_id = 'version-1';
const tenant_id = 'tenant-1';
const queue = `workflow.v1.ready.${tenant_id}.${version_id}`;
const subscription = { ...registration, definition_version_id: version_id, queue };
const timing = {
  lease_expires_at: '2026-12-13T00:00:04.000000001Z',
  deadline_at: '2026-12-13T00:00:10.000000001Z',
  lease_remaining_ms: 4000, deadline_remaining_ms: 10000
};
const assignment = {
  ...timing, task_id: owner.task_id, attempt_id: owner.attempt_id, fencing_token: owner.fencing_token,
  definition_version_id: version_id, input: null, correlation_id: 'trace-1', heartbeat_interval_ms: 500,
  checkpoint_revision: 0n, failure_count: 0, max_attempts: 3, suspension_count: 0, max_suspensions: 10
};
const endpoint = 'https://engine.invalid';
const key = 'test-api-key';
const settings = {
  endpoint, api_key: key, broker_url: 'amqps://worker:secret@broker.invalid/%2F',
  worker_id: owner.worker_id, handlers: [registration]
};

test('worker configuration is synchronous, independent and validated', async t => {
  t.mock.method(globalThis, 'fetch', () => assert.fail('construction must perform no I/O'));
  for (const invalid of [
    { endpoint: 'http://engine.invalid' }, { api_key: ' contains spaces ' }, { worker_id: 'bad/worker' },
    { broker_url: 'https://broker.invalid' }, { broker_url: 'amqps:///' }, { concurrency: 65 },
    { concurrency: 0 }, { concurrency: null }, { shutdown_drain_ms: 0 }, { shutdown_drain_ms: 300001 },
    { handlers: [] }, { handlers: [registration, { ...registration, definition: { name: definition.name, version: definition.version } }] },
    { handlers: [{ ...registration, definition: { ...definition, version: 0n } }] },
    { handlers: [{ ...registration, definition: { ...definition, scope: null } }] },
    { handlers: [{ ...registration, definition: { ...definition, name: 'demo.v12' } }] },
    { handlers: [{ ...registration, expected_content_hash: 'not-hex' }] },
    { handlers: [{ ...registration, handler: {} }] }
  ]) {
    assert.throws(() => WorkflowWorker.create({ ...settings, ...invalid }), ConfigurationError);
  }
  const worker = WorkflowWorker.create(settings);
  const other = WorkflowWorker.create({ ...settings, api_key: 'tenant-2' });
  assert.notEqual(worker, other);
  assert.ok(!inspect(worker, { depth: Infinity }).includes(key));
  assert.ok(!inspect(worker, { depth: Infinity }).includes('secret'));
  await worker.run(AbortSignal.abort());
  await assert.rejects(worker.run(AbortSignal.abort()), /already started/);
  await other.run(AbortSignal.abort());
});

test('registry sorts normalized scopes, snapshots metadata and verifies exact subscription identity', () => {
  const pinned = { ...registration, definition: { ...definition }, expected_content_hash: 'a'.repeat(64) };
  const global = { ...registration, definition: { scope: 'global', name: 'demo.hash', version: 1n } };
  const registry = WorkerRegistry.create(owner.worker_id, [pinned, global]);
  pinned.definition.name = 'mutated';
  pinned.handler = () => assert.fail('copied handler was replaced');
  assert.deepEqual(registry.capabilities().map(ref => ref.name), ['demo.hash', 'demo.task']);
  const result = {
    tenant_id, subscriptions: [
      { definition: global.definition, definition_version_id: 'global-version', queue: `workflow.v1.ready.${tenant_id}.global-version`, content_hash: 'b'.repeat(64) },
      { definition: { ...definition }, definition_version_id: version_id, queue, content_hash: 'a'.repeat(64) }
    ]
  };
  assert.equal(registry.resolve(result)[1].handler, registration.handler);
  assert.throws(() => registry.resolve({ ...result, tenant_id: 'system' }), WorkerProtocolError);
  assert.throws(() => registry.resolve({ ...result, subscriptions: result.subscriptions.toReversed() }), WorkerProtocolError);
  assert.throws(() => registry.resolve({ ...result, subscriptions: [result.subscriptions[0],
    { ...result.subscriptions[1], content_hash: 'c'.repeat(64) }] }), WorkerProtocolError);
  assert.throws(() => registry.resolve({ ...result, subscriptions: [result.subscriptions[0],
    { ...result.subscriptions[1], queue: 'other-queue' }] }), WorkerProtocolError);
});

test('worker notifications reject malformed envelopes and misrouted deliveries', () => {
  const signal = new AbortController().signal;
  const payload = { version: 1, tenant_id, dispatch_id: 'dispatch-1', task_id: owner.task_id, definition_version_id: version_id };
  const delivery = { subscription, session: signal, content_type: 'application/json', routing_key: queue,
    message_id: payload.dispatch_id, body: Buffer.from(JSON.stringify(payload)) };
  assert.deepEqual(WorkerNotification.decode(delivery, tenant_id), payload);
  const bad = [
    { ...delivery, body: Buffer.from(JSON.stringify({ ...payload, unexpected: true })) },
    { ...delivery, body: Buffer.from(JSON.stringify({ ...payload, version: 2 })) },
    { ...delivery, body: Buffer.from(JSON.stringify({ ...payload, tenant_id: 'other' })) },
    { ...delivery, body: Buffer.from(JSON.stringify({ ...payload, definition_version_id: 'other' })) },
    { ...delivery, body: Buffer.from(JSON.stringify({ ...payload, task_id: 'invalid/id' })) },
    { ...delivery, body: Buffer.from(ExactJson.stringify(payload).replace('"version":1', '"version":1,"version":1')) },
    { ...delivery, body: Buffer.alloc(1025) },
    { ...delivery, body: Uint8Array.from([0x22, 0xff, 0x22]) },
    { ...delivery, content_type: 'text/plain' },
    { ...delivery, routing_key: 'other' },
    { ...delivery, message_id: 'other' }
  ];
  for (const candidate of bad) assert.throws(() => WorkerNotification.decode(candidate, tenant_id));
});

test('worker HTTP preserves exact request bytes and reconciles malformed acknowledgements', async () => {
  const pauses = [];
  const clock = new WorkerClock(() => 1000);
  clock.pause = async delay_ms => { pauses.push(delay_ms); };
  const calls = [];
  const body = { ...owner, operation_id: 'checkpoint-op', expected_checkpoint_revision: 9007199254740993n, state: { progress: true } };
  const api = WorkerApiClient.create(endpoint, key, clock, async (url, init) => {
    calls.push({ url, init });
    if (calls.length === 1) {
      body.state.progress = false;
      return new Response('{"checkpoint_revision":null}', { headers: { 'content-type': 'application/json' } });
    }
    if (calls.length === 2) throw new TypeError('interrupted transport');
    return json({ checkpoint_revision: 9007199254740994n });
  });
  const reply = await api.send(api.prepare('saveWorkerCheckpoint', body), new AbortController().signal);
  assert.equal(reply.value.checkpoint_revision, 9007199254740994n);
  assert.equal(reply.sent_at_ms, 1000);
  assert.equal(reply.ambiguous, true);
  assert.ok(pauses[0] >= 100 && pauses[0] < 200, pauses);
  assert.ok(pauses[1] >= 200 && pauses[1] < 400, pauses);
  for (const { url, init } of calls) {
    assert.equal(url, endpoint + '/v1/workers/checkpoint');
    assert.equal(init.redirect, 'manual');
    assert.equal(init.headers.Authorization, 'Bearer ' + key);
    assert.equal(init.body, calls[0].init.body);
    assert.match(init.body, /"fencing_token":9007199254740993/);
    assert.match(init.body, /"progress":true/);
  }
});

test('registration rejects a complete incompatible body, and 401 stops every worker operation', async () => {
  const api = WorkerApiClient.create(endpoint, key, new WorkerClock(), async () => json({ subscriptions: null }));
  const snapshot = api.prepare('registerWorker', { worker_id: owner.worker_id, capabilities: [definition] });
  await assert.rejects(api.send(snapshot, new AbortController().signal), WorkerProtocolError);
  let attempts = 0;
  const auth = WorkerApiClient.create(endpoint, key, new WorkerClock(), async () => {
    attempts++;
    return new Response(null, { status: 401 });
  });
  await assert.rejects(auth.send(snapshot, new AbortController().signal), WorkerAuthenticationError);
  assert.equal(attempts, 1);
});

test('worker client validates the same canonical claim and interaction fixtures as Go', async () => {
  const fixtures = WireJson.parse(readFileSync(new URL('../../../api/fixtures/protocol-v1.json', import.meta.url), 'utf8'));
  const claim = fixtures.find(example => example.name === 'claim-with-checkpoint-and-resume').body;
  const source = WireJson.stringify(claim);
  const api = WorkerApiClient.create(endpoint, key, new WorkerClock(), async () => new Response(source, {
    headers: { 'content-type': 'application/json' }
  }));
  const reply = await api.send(api.prepare('claimDispatch', {
    worker_id: owner.worker_id, request_id: 'request', task_id: claim.task_id,
    dispatch_id: 'dispatch', definition_version_id: claim.definition_version_id
  }), AbortSignal.timeout(1200));
  assert.equal(reply.status, 200);
  assert.equal(reply.value.fencing_token, 9007199254740993n);
  assert.equal(reply.value.checkpoint_revision, 9223372036854775807n);
  assert.equal(reply.value.pending_resume.input, null);
});

test('fixed execution slots are shared across subscriptions and reconnects', async () => {
  const intake = new AbortController();
  const session1 = new AbortController();
  const session2 = new AbortController();
  const releases = [];
  const started = [];
  const pool = new ExecutionPool(2, intake.signal, async delivery => {
    started.push(delivery.id);
    await new Promise(resolve => releases.push(resolve));
  }, assert.fail);
  for (const id of ['alpha', 'beta', 'stale']) pool.offer({ id, session: session1.signal });
  assert.deepEqual(started, ['alpha', 'beta']);
  session1.abort();
  pool.discardClosed();
  pool.offer({ id: 'gamma', session: session2.signal });
  assert.equal(started.length, 2);
  releases[0]();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(started, ['alpha', 'beta', 'gamma']);
  intake.abort();
  for (const release of releases) release();
  await pool.drain();
});

test('checkpoints serialize, reconcile the same operation, and reject a closed queue', async () => {
  const pending = [];
  const calls = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async (request, signal, validate) => {
      calls.push(request);
      const value = await new Promise(resolve => pending.push(resolve));
      if (value.status === 200) validate(value.value);
      return value;
    }
  };
  const lease = { valid: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, lease, owner, 9007199254740993n, assert.fail, assert.fail);
  const first = manager.checkpoint({ state: { first: true } });
  const second = manager.checkpoint({ state: { second: true }, consume_resume_input: true });
  assert.equal(calls.length, 1);
  pending[0]({ status: 0 });
  await new Promise(resolve => setImmediate(resolve));
  assert.strictEqual(calls[0], calls[1]);
  pending[1]({ status: 200, value: { checkpoint_revision: 9007199254740994n } });
  await first;
  assert.equal(calls[2].body.expected_checkpoint_revision, 9007199254740994n);
  assert.equal(calls[2].body.consume_resume_input, true);
  assert.notEqual(calls[0].body.operation_id, calls[2].body.operation_id);
  const queued = manager.checkpoint({ state: 'never sent' });
  const close = manager.finish();
  await assert.rejects(queued, CheckpointClosedError);
  pending[2]({ status: 200, value: { checkpoint_revision: 9007199254740995n } });
  await second;
  assert.equal(await close, 9007199254740995n);
  assert.equal(calls.length, 3);
});

test('definitive checkpoint rejection keeps revision, while conflict blocks subsequent writes', async () => {
  const responses = [422, 409];
  const revisions = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async request => {
      revisions.push(request.body.expected_checkpoint_revision);
      return { status: responses.shift() };
    }
  };
  const lease = { valid: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, lease, owner, 3n, assert.fail, () => {});
  await assert.rejects(manager.checkpoint({ state: 'x'.repeat(256 << 10) }), CheckpointRejectedError);
  await assert.rejects(manager.checkpoint({ state: 0 }), CheckpointRejectedError);
  await assert.rejects(manager.checkpoint({ state: null }), CheckpointUncertainError);
  await assert.rejects(manager.checkpoint({ state: false }), CheckpointUncertainError);
  assert.deepEqual(revisions, [3n, 3n]);
  assert.equal(await manager.finish(), undefined);
});

test('locally expired ownership suppresses a late handler outcome before timers run', async () => {
  let now_ms = 1000;
  const clock = new WorkerClock(() => now_ms);
  const calls = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async request => { calls.push(request); return { status: 204 }; }
  };
  const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id),
    new AbortController().signal, assert.fail);
  await executor.execute(owner.worker_id, {
    ...subscription, handler() {
      now_ms = 2001;
      return WorkerOutcome.success(null);
    }
  }, { ...assignment, lease_remaining_ms: 1000 }, 1000);
  assert.deepEqual(calls, []);
});

test('unknown checkpoint revision allows completion but prevents suspension', async () => {
  for (const outcome of [WorkerOutcome.success(null), WorkerOutcome.suspend({ checkpoint: null, request: false })]) {
    const calls = [];
    const api = {
      prepare: (operation, body) => ({ operation, body }),
      send: async request => {
        calls.push(request.operation);
        return { status: request.operation === 'saveWorkerCheckpoint' ? 409 : 204 };
      }
    };
    const clock = new WorkerClock();
    const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id),
      new AbortController().signal, assert.fail);
    await executor.execute(owner.worker_id, {
      ...subscription, async handler(task) {
        await assert.rejects(task.checkpoint({ state: false }), CheckpointUncertainError);
        return outcome;
      }
    }, assignment, clock.now());
    assert.deepEqual(calls, outcome.kind === 'success' ? ['saveWorkerCheckpoint', 'completeAttempt'] : ['saveWorkerCheckpoint']);
  }
});

test('recognized invalid suspension reports invalid_payload and SHA-256 uses the pinned global contract', async () => {
  const calls = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async request => { calls.push(request); return { status: 200, value: { error_code: 'invalid_suspension' } }; }
  };
  const clock = new WorkerClock();
  const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id), new AbortController().signal, assert.fail);
  await executor.execute(owner.worker_id, {
    ...subscription, handler: () => WorkerOutcome.suspend({ checkpoint: null, request: false, timeout_ms: 0 })
  }, assignment, clock.now());
  // The fake transport cannot validate the schema for us. A definitely
  // oversized document exercises local invalid_payload handling.
  await executor.execute(owner.worker_id, {
    ...subscription, handler: () => WorkerOutcome.suspend({ checkpoint: null, request: 'x'.repeat(64 << 10) })
  }, assignment, clock.now());
  assert.deepEqual(calls.map(call => call.operation), ['suspendWorkerAttempt', 'suspendWorkerAttempt']);
  assert.equal(calls[1].body.invalid_payload, true);
  const builtin = Sha256Handler.registration();
  assert.deepEqual(builtin.definition, { scope: 'global', name: 'data.sha256', version: 1n });
  assert.deepEqual(builtin.handler({ input: { value: 'hello' } }, new AbortController().signal), WorkerOutcome.success({
    sha256: '2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
  }));
  assert.throws(() => builtin.handler({ input: { value: 42 } }, new AbortController().signal), PermanentTaskError);
});

function json(body) {
  return new Response(ExactJson.stringify(body), { headers: { 'content-type': 'application/json' } });
}

test('renewal keeps the original monotonic deadline even when a later estimate is longer', async () => {
  let now_ms = 1010;
  const clock = new WorkerClock(() => now_ms);
  clock.pause = async delay_ms => { now_ms += delay_ms; };
  let calls = 0;
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async () => {
      calls++;
      if (calls === 1) {
        return { status: 200, sent_at_ms: now_ms, value: {
          ...timing, lease_remaining_ms: 100, deadline_remaining_ms: 200
        } };
      }
      now_ms = 1060;
      return { status: 200, sent_at_ms: now_ms, value: timing };
    }
  };
  const lease = new AssignmentLease(clock, api, { ...timing, lease_remaining_ms: 30, deadline_remaining_ms: 50 },
    1000, new AbortController().signal);
  await lease.renew(owner, 20, assert.fail);
  assert.equal(calls, 2);
  assert.equal(lease.valid(), false);
});

test('caller cancellation releases a waiting checkpoint and reconciles the started write under ownership', async () => {
  const holder = new AbortController();
  const waiting = new AbortController();
  const requested = [];
  const api = {
    prepare: (operation, data) => ({ operation, data }),
    async send(request, signal, validate) {
      requested.push(request);
      if (requested.length === 1) {
        assert.equal(signal.aborted, false);
        await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }));
        return { status: 0 };
      }
      assert.equal(signal.aborted, false);
      const value = { checkpoint_revision: 1n };
      validate(value);
      return { status: 200, value };
    }
  };
  const lease = { valid: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, lease, owner, 0n, assert.fail, assert.fail);
  const request = { state: { progress: true } };
  const in_flight = manager.checkpoint(request, holder.signal);
  const queued = manager.checkpoint({ state: 'cancelled before admission' }, waiting.signal);
  waiting.abort();
  await assert.rejects(queued, { name: 'AbortError' });
  holder.abort();
  await in_flight;
  assert.equal(requested.length, 2);
  assert.strictEqual(requested[0], requested[1]);
  assert.equal(await manager.finish(), 1n);
});
