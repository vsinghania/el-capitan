import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { inspect } from 'node:util';
import { WireJson } from '../dist/protocol/wire_json.js';
import { workerLimits } from '../dist/protocol/worker-contracts.gen.js';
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
import { Clock } from '../dist/common/clock.js';
import { OperationBudget } from '../dist/common/operation_budget.js';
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
  assert.equal(registry.resolveWorkerSubscriptions(result)[1].handler, registration.handler);
  assert.throws(() => registry.resolveWorkerSubscriptions({ ...result, tenant_id: 'system' }), WorkerProtocolError);
  assert.throws(() => registry.resolveWorkerSubscriptions({ ...result, subscriptions: result.subscriptions.toReversed() }), WorkerProtocolError);
  assert.throws(() => registry.resolveWorkerSubscriptions({ ...result, subscriptions: [result.subscriptions[0],
    { ...result.subscriptions[1], content_hash: 'c'.repeat(64) }] }), WorkerProtocolError);
  assert.throws(() => registry.resolveWorkerSubscriptions({ ...result, subscriptions: [result.subscriptions[0],
    { ...result.subscriptions[1], queue: 'other-queue' }] }), WorkerProtocolError);
});

test('worker notifications reject malformed envelopes and misrouted deliveries', () => {
  const session_signal = new AbortController().signal;
  const payload = { version: 1, tenant_id, dispatch_id: 'dispatch-1', task_id: owner.task_id, definition_version_id: version_id };
  const delivery = { subscription, session_signal, content_type: 'application/json', routing_key: queue,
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
  const clock = new Clock(() => 1000);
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
  const reply = await api.send(api.prepare('saveWorkerCheckpoint', body), new OperationBudget(clock, new AbortController().signal));
  assert.equal(reply.value.checkpoint_revision, 9007199254740994n);
  assert.equal(reply.sent_at_ms, 1000);
  assert.equal(reply.ambiguous, true);
  assert.ok(pauses[0] >= 100 && pauses[0] < 200, pauses);
  assert.ok(pauses[1] >= 200 && pauses[1] < 400, pauses);
  for (const { url, init } of calls) {
    assert.equal(url, endpoint + '/v1/workers/checkpoint');
    assert.equal(init.redirect, 'manual');
    assert.equal(init.headers.get('authorization'), 'Bearer ' + key);
    assert.equal(init.body, calls[0].init.body);
    assert.match(init.body, /"fencing_token":9007199254740993/);
    assert.match(init.body, /"progress":true/);
  }
});

test('worker claim cancels oversized bodies and reconciles interrupted streams with exact replay', async () => {
  let now_ms = 1000;
  const clock = new Clock(() => now_ms);
  clock.pause = async () => {};
  let oversized_cancelled = false;
  const oversized = new ReadableStream({
    pull(controller) { controller.enqueue(new Uint8Array(workerLimits.AssignmentResponseLimit + 1)); },
    cancel() { oversized_cancelled = true; }
  }, { highWaterMark: 0 });
  const interrupted = new ReadableStream({
    pull(controller) { controller.error(Object.assign(new Error('interrupted stream'), { code: 'ECONNRESET' })); }
  }, { highWaterMark: 0 });
  const reply_headers = { 'content-type': 'application/json' };
  const requests = [];
  const api = WorkerApiClient.create(endpoint, key, clock, async (url, init) => {
    requests.push({ url, body: init.body, authorization: init.headers.get('authorization'), redirect: init.redirect });
    now_ms += 100;
    if (requests.length === 1) return new Response(oversized, { headers: reply_headers });
    if (requests.length === 2) return new Response(interrupted, { headers: reply_headers });
    return json(assignment);
  });
  const budget = new OperationBudget(clock, undefined, 4000);
  try {
    const prepared = api.prepare('claimDispatch', {
      worker_id: owner.worker_id, task_id: owner.task_id, definition_version_id: version_id,
      request_id: 'stable-claim', dispatch_id: 'dispatch-1'
    });
    const reply = await api.send(prepared, budget);
    assert.equal(reply.status, 200);
    assert.equal(reply.ambiguous, true);
    assert.equal(reply.sent_at_ms, 1200);
    assert.equal(reply.value.fencing_token, owner.fencing_token);
    assert.equal(oversized_cancelled, true);
    assert.equal(oversized.locked, false);
    assert.equal(interrupted.locked, false);
    const sent = { url: endpoint + '/v1/workers/claim', body: prepared.body, authorization: 'Bearer ' + key, redirect: 'manual' };
    assert.deepEqual(requests, [sent, sent, sent]);
    assert.equal(JSON.parse(sent.body).request_id, 'stable-claim');
  } finally {
    budget.close();
  }
});

test('registration rejects a complete incompatible body, and 401 stops every worker operation', async () => {
  const clock = new Clock();
  const budget = new OperationBudget(clock, new AbortController().signal);
  const api = WorkerApiClient.create(endpoint, key, clock, async () => json({ subscriptions: null }));
  const snapshot = api.prepare('registerWorker', { worker_id: owner.worker_id, capabilities: [definition] });
  await assert.rejects(api.send(snapshot, budget), WorkerProtocolError);
  let attempts = 0;
  const auth = WorkerApiClient.create(endpoint, key, new Clock(), async () => {
    attempts++;
    return new Response(null, { status: 401 });
  });
  await assert.rejects(auth.send(snapshot, budget), WorkerAuthenticationError);
  assert.equal(attempts, 1);
});

test('worker client validates the same canonical claim and interaction fixtures as Go', async () => {
  const fixtures = WireJson.parse(readFileSync(new URL('../../../api/fixtures/protocol-v1.json', import.meta.url), 'utf8'));
  const claim = fixtures.find(example => example.name === 'claim-with-checkpoint-and-resume').body;
  const source = WireJson.stringify(claim);
  const clock = new Clock();
  const api = WorkerApiClient.create(endpoint, key, clock, async () => new Response(source, {
    headers: { 'content-type': 'application/json' }
  }));
  const reply = await api.send(api.prepare('claimDispatch', {
    worker_id: owner.worker_id, request_id: 'request', task_id: claim.task_id,
    dispatch_id: 'dispatch', definition_version_id: claim.definition_version_id
  }), new OperationBudget(clock, AbortSignal.timeout(1200)));
  assert.equal(reply.status, 200);
  assert.equal(reply.value.fencing_token, 9007199254740993n);
  assert.equal(reply.value.checkpoint_revision, 9223372036854775807n);
  assert.equal(reply.value.pending_resume.input, null);
});

test('fixed execution slots are shared across subscriptions and reconnects', async () => {
  const intake_controller = new AbortController();
  const first_session_controller = new AbortController();
  const second_session_controller = new AbortController();
  const releases = [];
  const started = [];
  const pool = new ExecutionPool(2, intake_controller.signal, async delivery => {
    started.push(delivery.id);
    await new Promise(resolve => releases.push(resolve));
  }, assert.fail);
  for (const id of ['alpha', 'beta', 'stale']) pool.offer({ id, session_signal: first_session_controller.signal });
  assert.deepEqual(started, ['alpha', 'beta']);
  first_session_controller.abort();
  pool.discardClosed();
  pool.offer({ id: 'gamma', session_signal: second_session_controller.signal });
  assert.equal(started.length, 2);
  releases[0]();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(started, ['alpha', 'beta', 'gamma']);
  intake_controller.abort();
  for (const release of releases) release();
  await pool.drain();
});

test('checkpoints serialize, reconcile the same operation, and reject a closed queue', async () => {
  const pending = [];
  const calls = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async (request, _operation_budget, validate) => {
      calls.push(request);
      const value = await new Promise(resolve => pending.push(resolve));
      if (value.status === 200) validate(value.value);
      return value;
    }
  };
  const lease = { hasValidOwnership: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, new Clock(), { lease, owner, initial_revision: 9007199254740993n }, {
    on_authentication: assert.fail,
    on_uncertainty: assert.fail
  });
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
  const close = manager.finalizeCheckpointOperations();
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
  const lease = { hasValidOwnership: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, new Clock(), { lease, owner, initial_revision: 3n }, {
    on_authentication: assert.fail,
    on_uncertainty: () => {}
  });
  await assert.rejects(manager.checkpoint({ state: 'x'.repeat(256 << 10) }), CheckpointRejectedError);
  await assert.rejects(manager.checkpoint({ state: 0 }), CheckpointRejectedError);
  await assert.rejects(manager.checkpoint({ state: null }), CheckpointUncertainError);
  await assert.rejects(manager.checkpoint({ state: false }), CheckpointUncertainError);
  assert.deepEqual(revisions, [3n, 3n]);
  assert.equal(await manager.finalizeCheckpointOperations(), undefined);
});

test('locally expired ownership suppresses a late handler outcome before timers run', async () => {
  let now_ms = 1000;
  const clock = new Clock(() => now_ms);
  const calls = [];
  const api = {
    prepare: (operation, body) => ({ operation, body }),
    send: async request => { calls.push(request); return { status: 204 }; }
  };
  const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id),
    { execution_signal: new AbortController().signal, on_authentication: assert.fail });
  await executor.execute(owner.worker_id, {
    ...subscription, handler() {
      now_ms = 2001;
      return WorkerOutcome.success(null);
    }
  }, { ...assignment, lease_remaining_ms: 1000 }, 1000);
  assert.deepEqual(calls, []);
});

test('only a definitive invalid result with current ownership triggers a failure completion', async t => {
  for (const scenario of [
    { name: 'definitive rejection', ambiguous: false, expired: false, retry: true },
    { name: 'ambiguous rejection', ambiguous: true, expired: false, retry: false },
    { name: 'ownership expired', ambiguous: false, expired: true, retry: false }
  ]) {
    await t.test(scenario.name, async () => {
      let now_ms = 1000;
      const clock = new Clock(() => now_ms);
      const attempts = [];
      const api = {
        prepare: (operation, body) => ({ operation, body }),
        send: async request => {
          assert.equal(request.operation, 'completeAttempt');
          attempts.push(request.body);
          if (attempts.length === 1) {
            if (scenario.expired) {
              now_ms += assignment.lease_remaining_ms;
            }
            return { status: 422, ambiguous: scenario.ambiguous };
          }
          return { status: 204 };
        }
      };
      const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id),
        { execution_signal: new AbortController().signal, on_authentication: assert.fail });
      await executor.execute(owner.worker_id, subscription, assignment, now_ms);

      const expected = [{ ...owner, result: null }];
      if (scenario.retry) {
        expected.push({ ...owner, error_code: 'invalid_result' });
      }
      assert.deepEqual(attempts, expected);
    });
  }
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
    const clock = new Clock();
    const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id),
      { execution_signal: new AbortController().signal, on_authentication: assert.fail });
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
  const clock = new Clock();
  const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id), {
    execution_signal: new AbortController().signal,
    on_authentication: assert.fail
  });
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
  const clock = new Clock(() => now_ms);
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
  const lease = new AssignmentLease(clock, api, {
    timing: { ...timing, lease_remaining_ms: 30, deadline_remaining_ms: 50 },
    sent_at_ms: 1000
  }, new AbortController().signal);
  await lease.renewAssignmentLease(owner, 20, assert.fail);
  assert.equal(calls, 2);
  assert.equal(lease.hasValidOwnership(), false);
});

test('renewal advances an owned lease within the conservative monotonic window', async t => {
  const cases = [
    {
      name: 'extends the lease',
      lease_ms: 50,
      deadline_ms: 70,
      arrival_ms: 1010,
      valid_until_ms: 1060
    },
    {
      name: 'keeps a longer existing lease',
      lease_ms: 10,
      deadline_ms: 70,
      arrival_ms: 1010,
      valid_until_ms: 1030
    },
    {
      name: 'caps extension at the original deadline',
      lease_ms: 100,
      deadline_ms: 120,
      arrival_ms: 1010,
      valid_until_ms: 1080
    },
    {
      name: 'shortens the lease under an earlier renewed deadline',
      lease_ms: 10,
      deadline_ms: 15,
      arrival_ms: 1010,
      valid_until_ms: 1025
    },
    {
      name: 'rejects at the previous lease expiry',
      lease_ms: 50,
      deadline_ms: 70,
      arrival_ms: 1030
    },
    {
      name: 'rejects at the renewed lease expiry',
      lease_ms: 10,
      deadline_ms: 70,
      arrival_ms: 1020
    }
  ];
  for (const scenario of cases) {
    await t.test(scenario.name, async () => {
      let now_ms = 1000;
      let renewals = 0;
      let pauses = 0;
      const ownership_checks = [];
      let cancelled_at_expiry = false;
      const clock = new Clock(() => now_ms);
      const api = {
        prepare: (operation, body) => ({ operation, body }),
        async send(_request, _budget, validate) {
          renewals++;
          const sent_at_ms = now_ms;
          const value = {
            ...timing,
            lease_remaining_ms: scenario.lease_ms,
            deadline_remaining_ms: scenario.deadline_ms
          };
          now_ms = scenario.arrival_ms;
          validate(value);
          return { status: 200, value, sent_at_ms };
        }
      };
      const lease = new AssignmentLease(clock, api, {
        timing: { ...timing, lease_remaining_ms: 30, deadline_remaining_ms: 80 },
        sent_at_ms: now_ms
      }, new AbortController().signal);
      clock.pause = async delay_ms => {
        if (++pauses === 1) {
          now_ms += delay_ms;
          return;
        }
        if (scenario.valid_until_ms === undefined) {
          lease.close();
          return;
        }
        now_ms = scenario.valid_until_ms - 1;
        ownership_checks.push(lease.hasValidOwnership());
        now_ms = scenario.valid_until_ms;
        ownership_checks.push(lease.hasValidOwnership());
        cancelled_at_expiry = lease.signal.aborted;
        lease.close();
      };

      await lease.renewAssignmentLease(owner, 20, assert.fail);

      assert.equal(renewals, 1);
      assert.equal(lease.signal.aborted, true);
      if (scenario.valid_until_ms === undefined) {
        assert.equal(pauses, 1);
      } else {
        assert.equal(pauses, 2);
        assert.deepEqual(ownership_checks, [true, false]);
        assert.equal(cancelled_at_expiry, true);
      }
    });
  }
});

test('caller cancellation releases a waiting checkpoint and reconciles the started write under ownership', async () => {
  const active_caller_controller = new AbortController();
  const queued_caller_controller = new AbortController();
  const requested = [];
  const api = {
    prepare: (operation, data) => ({ operation, data }),
    async send(request, { signal: operation_signal }, validate) {
      requested.push(request);
      if (requested.length === 1) {
        assert.equal(operation_signal.aborted, false);
        await new Promise(resolve => operation_signal.addEventListener('abort', resolve, { once: true }));
        return { status: 0 };
      }
      assert.equal(operation_signal.aborted, false);
      const value = { checkpoint_revision: 1n };
      validate(value);
      return { status: 200, value };
    }
  };
  const lease = { hasValidOwnership: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, new Clock(), { lease, owner, initial_revision: 0n }, {
    on_authentication: assert.fail,
    on_uncertainty: assert.fail
  });
  const request = { state: { progress: true } };
  const in_flight = manager.checkpoint(request, active_caller_controller.signal);
  const queued = manager.checkpoint({ state: 'cancelled before admission' }, queued_caller_controller.signal);
  queued_caller_controller.abort();
  await assert.rejects(queued, { name: 'AbortError' });
  active_caller_controller.abort();
  await in_flight;
  assert.equal(requested.length, 2);
  assert.strictEqual(requested[0], requested[1]);
  assert.equal(await manager.finalizeCheckpointOperations(), 1n);
});

test('an uncertain checkpoint releases every queued operation without starting another write', async () => {
  let release;
  let writes = 0;
  const api = {
    prepare: (operation, data) => ({ operation, data }),
    async send() {
      writes++;
      return await new Promise(resolve => { release = resolve; });
    }
  };
  const lease = { hasValidOwnership: () => true, signal: new AbortController().signal };
  const manager = new CheckpointManager(api, new Clock(), { lease, owner, initial_revision: 0n }, {
    on_authentication: assert.fail,
    on_uncertainty: () => {}
  });
  const operations = Array.from({ length: 4 }, (_, state) => manager.checkpoint({ state }));
  try {
    release({ status: 409 });
    await withinTestDeadline(Promise.all(operations.map(operation =>
      assert.rejects(operation, CheckpointUncertainError))));
    assert.equal(writes, 1);
  } finally {
    assert.equal(await manager.finalizeCheckpointOperations(), undefined);
  }
});

test('cancellation as the checkpoint gate opens never strands the other waiters', async () => {
  let release;
  let cancel_on_handover = false;
  const caller_controller = new AbortController();
  const revisions = [];
  const api = {
    prepare: (operation, data) => ({ operation, data }),
    async send(request, _operation, validate) {
      revisions.push(request.data.expected_checkpoint_revision);
      if (revisions.length === 1) await new Promise(resolve => { release = resolve; });
      const value = { checkpoint_revision: request.data.expected_checkpoint_revision + 1n };
      validate(value);
      return { status: 200, value };
    }
  };
  const lease = {
    signal: new AbortController().signal,
    hasValidOwnership() {
      if (cancel_on_handover) {
        cancel_on_handover = false;
        caller_controller.abort();
      }
      return true;
    }
  };
  const manager = new CheckpointManager(api, new Clock(), { lease, owner, initial_revision: 0n }, {
    on_authentication: assert.fail,
    on_uncertainty: assert.fail
  });
  const initial = manager.checkpoint({ state: null });
  const interrupted = manager.checkpoint({ state: null }, caller_controller.signal);
  const valid = [manager.checkpoint({ state: 2 }), manager.checkpoint({ state: 3 })];
  try {
    cancel_on_handover = true;
    release();
    await withinTestDeadline(Promise.all([initial, assert.rejects(interrupted, { name: 'AbortError' }), ...valid]));
    assert.deepEqual(revisions, [0n, 1n, 2n]);
  } finally {
    await manager.finalizeCheckpointOperations();
  }
});

test('an arbitrary handler rejection cannot strand an execution slot or bypass completion', async () => {
  const throwing_proxy = new Proxy({}, {
    getPrototypeOf() { throw new Error('prototype trap'); }
  });
  const revoked_proxy = Proxy.revocable({}, {});
  revoked_proxy.revoke();
  const handlers = [
    () => { throw throwing_proxy; },
    async () => { throw revoked_proxy.proxy; },
    () => WorkerOutcome.success(null)
  ];
  const reports = [];
  let complete;
  const completed = new Promise(resolve => { complete = resolve; });
  const execution_controller = new AbortController();
  const intake_controller = new AbortController();
  const session_controller = new AbortController();
  const clock = new Clock();
  const api = {
    prepare: (operation, data) => ({ operation, data }),
    async send(request) {
      assert.equal(request.operation, 'completeAttempt');
      reports.push(request.data);
      if (reports.length === handlers.length) complete();
      return { status: 204 };
    }
  };
  const executor = new AssignmentExecutor(api, clock, new WorkerDiagnostics(owner.worker_id), {
    execution_signal: execution_controller.signal,
    on_authentication: assert.fail
  });
  const pool = new ExecutionPool(1, intake_controller.signal, ({ index }) =>
    executor.execute(owner.worker_id, { ...subscription, handler: handlers[index] },
      { ...assignment, attempt_id: 'attempt-' + index }, clock.now()), assert.fail);
  for (const index of handlers.keys()) pool.offer({ index, session_signal: session_controller.signal });
  try {
    await withinTestDeadline(completed);
    assert.deepEqual(reports.map(report => report.error_code ?? report.result),
      ['retryable_failure', 'retryable_failure', null]);
  } finally {
    intake_controller.abort();
    execution_controller.abort();
    await pool.drain();
  }
});

async function withinTestDeadline(operation) {
  let timer;
  try {
    return await Promise.race([operation, new Promise((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error('worker operation did not settle')), 500);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

test('worker HTTP discards a completion that arrives after its attempt budget before timers fire', async () => {
  let now_ms = 1000;
  const clock = new Clock(() => now_ms);
  const operation_controller = new AbortController();
  clock.pause = async () => { operation_controller.abort(); };
  const api = WorkerApiClient.create(endpoint, key, clock, async (_url, request) => {
    now_ms += 5001;
    assert.equal(request.signal.aborted, false);
    return new Response(null, { status: 204 });
  });
  const reply = await api.send(api.prepare('completeAttempt', { ...owner, result: null }), new OperationBudget(clock, operation_controller.signal));
  assert.equal(reply.status, 0);
  assert.equal(reply.ambiguous, true);
});

test('worker HTTP retains its send time and checks the attempt budget after response validation', async t => {
  for (const expired of [false, true]) {
    await t.test(expired ? 'validation reaches the attempt deadline' : 'validation finishes within the budget', async () => {
      let now_ms = 1000;
      let validated_revision;
      const clock = new Clock(() => now_ms);
      const operation_controller = new AbortController();
      clock.pause = async () => { operation_controller.abort(); };
      const budget = new OperationBudget(clock, operation_controller.signal);
      const api = WorkerApiClient.create(endpoint, key, clock, async () => {
        now_ms = 1100;
        return json({ checkpoint_revision: 1n });
      });
      const request = api.prepare('saveWorkerCheckpoint', {
        ...owner,
        operation_id: 'checkpoint-op',
        expected_checkpoint_revision: 0n,
        state: null
      });
      try {
        const reply = await api.send(request, budget, value => {
          validated_revision = value.checkpoint_revision;
          if (expired) {
            now_ms = 6000;
          }
        });

        assert.equal(validated_revision, 1n);
        if (expired) {
          assert.equal(reply.status, 0);
          assert.equal(reply.ambiguous, true);
        } else {
          assert.equal(reply.status, 200);
          assert.equal(reply.ambiguous, false);
          assert.equal(reply.sent_at_ms, 1000);
        }
      } finally {
        budget.close();
      }
    });
  }
});

test('an event-loop stall during backoff cannot start another worker HTTP attempt', async () => {
  const clock = new Clock();
  const budget = new OperationBudget(clock, new AbortController().signal, 200);
  clock.pause = async (_delay_ms, operation_signal) => {
    const stalled_until = clock.now() + budget.remaining() + 10;
    while (clock.now() < stalled_until) {}
    assert.equal(operation_signal.aborted, false, 'the timer callback cannot run during the stall');
  };
  let requests = 0;
  const api = WorkerApiClient.create(endpoint, key, clock, async () => {
    requests++;
    return new Response(null, { status: 503 });
  });
  try {
    const reply = await api.send(api.prepare('completeAttempt', { ...owner, result: null }), budget);
    assert.equal(requests, 1);
    assert.equal(reply.status, 0);
    assert.equal(reply.ambiguous, true);
  } finally {
    budget.close();
  }
});

test('ownership loss blocks checkpoint retries without waiting for a lease timer', async () => {
  let owned = true;
  const clock = new Clock(() => 1000);
  clock.pause = async () => { owned = false; };
  const budget = new OperationBudget(clock, new AbortController().signal, 5000, () => owned);
  let requests = 0;
  const api = WorkerApiClient.create(endpoint, key, clock, async () => {
    requests++;
    return new Response(null, { status: 503 });
  });
  try {
    const request = api.prepare('saveWorkerCheckpoint', {
      ...owner, operation_id: 'checkpoint-op', expected_checkpoint_revision: 0n, state: null
    });
    assert.equal((await api.send(request, budget)).status, 0);
    assert.equal(requests, 1);
  } finally {
    budget.close();
  }
});
