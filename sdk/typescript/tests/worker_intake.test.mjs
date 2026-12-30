import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { ElCapitanWorker, PermanentTaskError, WorkerAuthenticationError, WorkerOutcome } from '../dist/index.js';
import { RabbitBroker } from '../dist/worker/broker/rabbit_broker.js';

const broker_url = 'amqp://broker.invalid';
const tenant_id = 'intake-tenant';
const subscriptions = ['alpha', 'beta'].map(name => ({
  definition: { scope: 'tenant', name: `intake.${name}`, version: 1 },
  definition_version_id: `${name}-v1`,
  queue: `workflow.v1.ready.${tenant_id}.${name}-v1`,
  content_hash: 'a'.repeat(64)
}));
const [alpha, beta] = subscriptions;

test('partial setup failure preserves active slots and reconnects with the same pools', { timeout: 5000 }, async t => {
  const first = new BrokerConnection(beta.queue);
  const replacement = new BrokerConnection();
  const connections = [first, replacement];
  const broker = RabbitBroker.create(broker_url, async (_url, { signal: socket_signal }) => connections.shift().connect(socket_signal));
  t.mock.method(RabbitBroker, 'create', () => broker);

  const claim_response = Promise.withResolvers();
  const claim_sent = Promise.withResolvers();
  const completion_response = Promise.withResolvers();
  const completion_sent = Promise.withResolvers();
  const tasks = Object.fromEntries(['claimed', 'reconciling', 'replacement', 'independent'].map(id => [id, {
    started: Promise.withResolvers(),
    finish: Promise.withResolvers()
  }]));
  const claims = [];
  const completions = [];
  t.mock.method(globalThis, 'fetch', async (url, { body, signal: attempt_signal }) => {
    const { task_id, definition_version_id } = JSON.parse(body);
    switch (new URL(url).pathname) {
      case '/v1/workers/register':
        return Response.json({ tenant_id, subscriptions });
      case '/v1/workers/claim':
        claims.push({ task_id, body });
        if (task_id === 'reconciling' && claims.filter(claim => claim.task_id === task_id).length === 1) {
          claim_sent.resolve(attempt_signal);
          return claim_response.promise;
        }
        return tasks[task_id] === undefined
          ? new Response(null, { status: 204 })
          : assignmentResponse(task_id, definition_version_id);
      case '/v1/workers/complete':
        completions.push(task_id);
        if (task_id === 'claimed') {
          completion_sent.resolve();
          return completion_response.promise;
        }
        return new Response(null, { status: 204 });
      default:
        return new Response(null, { status: 400 });
    }
  });

  const shutdown_controller = new AbortController();
  const worker = ElCapitanWorker.create({
    endpoint: 'https://engine.invalid',
    api_key: 'intake-test-key',
    worker_id: 'intake-worker',
    broker_url,
    concurrency_per_subscription: 2,
    handlers: subscriptions.map(({ definition }) => ({
      definition: { ...definition, version: 1n },
      execute: async (task, lease_signal) => {
        const { started, finish } = tasks[task.task_id];
        started.resolve(lease_signal);
        await finish.promise;
        return WorkerOutcome.success(null);
      }
    }))
  });
  const run = worker.run(AbortSignal.any([shutdown_controller.signal, t.signal]));
  try {
    await first.setup_blocked.promise;
    first.deliver(alpha, 'claimed');
    const claimed_signal = await tasks.claimed.started.promise;
    assert.deepEqual(first.prefetch_args, [2, false]);
    assert.deepEqual(first.consume_options.get(alpha.queue), { noAck: false, consumerTag: alpha.queue });

    first.deliver(alpha, 'reconciling');
    const claim_signal = await claim_sent.promise;
    first.deliver(alpha, 'stale');
    assert.deepEqual(first.acks, []);

    first.setup_reply.reject(new Error('later queue declaration failed'));
    await first.closed.promise;
    await replacement.all_subscribed.promise;
    assert.equal(first.socket_signal.aborted, true);
    assert.deepEqual(first.cancelled, []);
    assert.deepEqual(first.nacks, []);
    assert.equal(claimed_signal.aborted, false);
    assert.equal(claim_signal.aborted, false);

    const invalid = replacement.deliver(alpha, 'invalid', Buffer.from('invalid JSON'));
    const next = replacement.deliver(alpha, 'replacement');
    // The old session's assignments hold both alpha slots. Beta has its own.
    const independent = replacement.deliver(beta, 'independent');
    await tasks.independent.started.promise;
    assert.deepEqual(claims.map(claim => claim.task_id), ['claimed', 'reconciling', 'independent']);
    assert.deepEqual(replacement.acks, []);
    assert.deepEqual(replacement.rejects, []);

    claim_response.resolve(new Response(null, { status: 503 }));
    const reconciled_signal = await tasks.reconciling.started.promise;
    assert.equal(claims[3].body, claims[1].body);
    assert.deepEqual(replacement.acks, []);

    tasks.claimed.finish.resolve();
    await completion_sent.promise;
    assert.deepEqual(claims.map(claim => claim.task_id), ['claimed', 'reconciling', 'independent', 'reconciling']);
    completion_response.resolve(new Response(null, { status: 204 }));
    const replacement_signal = await tasks.replacement.started.promise;
    assert.deepEqual(replacement.acks, []);
    assert.deepEqual(replacement.rejects, [[invalid, false]]);
    assert.deepEqual(first.rejects, []);

    const pending = replacement.deliver(alpha, 'shutdown-pending');
    shutdown_controller.abort();
    await replacement.returned.promise;
    assert.deepEqual(replacement.cancelled, [alpha.queue, beta.queue]);
    assert.deepEqual(replacement.nacks, [[pending, false, true]]);
    assert.equal(replacement.is_closed, false);
    assert.equal(reconciled_signal.aborted, false);
    assert.equal(replacement_signal.aborted, false);
    for (const { finish } of Object.values(tasks)) finish.resolve();
    await run;

    // Old-session deliveries are never settled on the replacement channel.
    assert.deepEqual(new Set(replacement.acks), new Set([next, independent]));
    assert.equal(replacement.acks.length, 2);
    assert.deepEqual(first.acks, []);
    assert.equal(replacement.is_closed, true);
    assert.deepEqual(claims.map(claim => claim.task_id),
      ['claimed', 'reconciling', 'independent', 'reconciling', 'replacement']);
    assert.deepEqual(completions.toSorted(), ['claimed', 'independent', 'reconciling', 'replacement']);
  } finally {
    shutdown_controller.abort();
    claim_response.resolve(new Response(null, { status: 204 }));
    completion_response.resolve(new Response(null, { status: 204 }));
    for (const { finish } of Object.values(tasks)) finish.resolve();
    await run;
  }
});

test('consumer cancellation interrupts a later setup RPC and invalidates original deliveries', { timeout: 1500 }, async () => {
  const connection = new BrokerConnection(beta.queue);
  const broker = RabbitBroker.create(broker_url, async (_url, { signal: socket_signal }) => connection.connect(socket_signal));
  const deliveries = [];
  const opening = broker.open({
    tenant_id,
    subscriptions,
    prefetch: 1,
    intake_signal: new AbortController().signal,
    shutdown_drain_ms: 1000,
    on_delivery: delivery => deliveries.push(delivery)
  });
  const failed = assert.rejects(opening, /AMQP subscription setup failed/);
  await connection.setup_blocked.promise;
  const message = connection.deliver(alpha, 'before-cancel');
  try {
    assert.equal(deliveries.length, 1);
    assert.equal(deliveries[0].session_signal.aborted, false);
    deliveries[0].reject(true);
    assert.deepEqual(connection.rejects, [[message, true]]);
  } finally {
    connection.consumers.get(alpha.queue)(null);
    await failed;
  }

  assert.equal(connection.socket_signal.aborted, true);
  await connection.closed.promise;
  assert.equal(deliveries[0].session_signal.aborted, true);
  assert.throws(() => deliveries[0].acknowledge(), /session closed/);
  connection.deliver(alpha, 'after-cancel');
  assert.equal(deliveries.length, 1);
  assert.deepEqual(connection.acks, []);
});

test('claimed deliveries are acknowledged only after their outcome is settled', { timeout: 5000 }, async t => {
  const cases = {
    success: { handler: () => WorkerOutcome.success(null), outcome: 'complete' },
    retryable: { handler: () => { throw new Error('transient'); }, outcome: 'complete', error_code: 'retryable_failure' },
    permanent: { handler: () => { throw new PermanentTaskError('invalid'); }, outcome: 'complete', error_code: 'permanent_failure' },
    suspended: { handler: () => WorkerOutcome.suspend({ checkpoint: null, request: null }), outcome: 'suspend' },
    fenced: { handler: () => WorkerOutcome.success(null), outcome: 'complete', status: 409 }
  };
  const connection = new BrokerConnection();
  const outcomes = new Map();
  const worker = createIntakeWorker(t, connection, {
    handler: task => {
      assert.deepEqual(connection.settled(), []);
      return cases[task.task_id].handler();
    },
    respond: (operation, { task_id, error_code }) => {
      const { status } = cases[task_id] ?? {};
      assert.deepEqual(connection.settled(), [], `${operation} ran after settlement`);
      if (operation === 'claim') {
        return undefined;
      }
      outcomes.set(task_id, { operation, error_code });
      if (operation === 'suspend') {
        return Response.json({ suspension_id: 'suspension' });
      }
      return new Response(null, { status: status ?? 204 });
    }
  });
  const shutdown_controller = new AbortController();
  const run = worker.run(shutdown_controller.signal);
  await connection.all_subscribed.promise;
  for (const [task_id, { outcome, error_code }] of Object.entries(cases)) {
    const message = connection.deliver(alpha, task_id);
    await connection.awaitSettlement();
    assert.deepEqual(connection.settled(), [['ack', message]], task_id);
    assert.deepEqual(outcomes.get(task_id), { operation: outcome, error_code });
    connection.reset();
  }
  shutdown_controller.abort();
  await run;
});

test('unclaimed deliveries keep their claim disposition', { timeout: 5000 }, async t => {
  const statuses = { obsolete: 204, invalid: 400, deferred: 409 };
  const connection = new BrokerConnection();
  const worker = createIntakeWorker(t, connection, {
    handler: () => assert.fail('an unconfirmed claim reached the handler'),
    respond: (_operation, { task_id }) => new Response(null, { status: statuses[task_id] ?? 401 })
  });
  const run = worker.run();
  const rejected = assert.rejects(run, WorkerAuthenticationError);
  await connection.all_subscribed.promise;
  for (const [task_id, disposition] of [['obsolete', ['ack']], ['invalid', ['reject', false]], ['deferred', ['reject', true]]]) {
    const message = connection.deliver(alpha, task_id);
    await connection.awaitSettlement();
    assert.deepEqual(connection.settled(), [[disposition[0], message, ...disposition.slice(1)]]);
    connection.reset();
  }

  // Rejected credentials return the delivery uncharged after consumers stop.
  const message = connection.deliver(alpha, 'unauthorized');
  await rejected;
  assert.deepEqual(connection.cancelled, [alpha.queue, beta.queue]);
  assert.deepEqual(connection.settled(), [['nack', message, false, true]]);
});

test('drain expiry acknowledges detached work and bounds an unresolved completion', { timeout: 5000 }, async t => {
  const connection = new BrokerConnection();
  const started = Promise.withResolvers();
  const completion_sent = Promise.withResolvers();
  const worker = createIntakeWorker(t, connection, {
    concurrency_per_subscription: 2,
    shutdown_drain_ms: 100,
    handler: task => {
      if (task.task_id === 'uncooperative') {
        started.resolve();
        return new Promise(() => {});
      }
      return WorkerOutcome.success(null);
    },
    respond: (operation, _body, request_signal) => {
      if (operation === 'claim') {
        return undefined;
      }
      completion_sent.resolve();
      return new Promise((_resolve, reject) => {
        request_signal.addEventListener('abort', () => reject(request_signal.reason), { once: true });
      });
    }
  });
  const shutdown_controller = new AbortController();
  const run = worker.run(shutdown_controller.signal);
  await connection.all_subscribed.promise;
  const messages = [connection.deliver(alpha, 'uncooperative'), connection.deliver(alpha, 'ambiguous')];
  await Promise.all([started.promise, completion_sent.promise]);
  const stopped_at = performance.now();
  shutdown_controller.abort();
  await connection.consumers_cancelled.promise;
  assert.deepEqual(connection.settled(), []);
  await run;
  assert.ok(performance.now() - stopped_at < 1000);
  assert.deepEqual(new Set(connection.acks), new Set(messages));
  assert.equal(connection.settled().length, 2);
});

test('shutdown during partial setup settles an assignment on its original channel', { timeout: 5000 }, async t => {
  const connection = new BrokerConnection(beta.queue);
  const started = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const worker = createIntakeWorker(t, connection, {
    handler: async () => {
      started.resolve();
      await finish.promise;
      return WorkerOutcome.success(null);
    },
    respond: operation => operation === 'claim' ? undefined : new Response(null, { status: 204 })
  });
  const shutdown_controller = new AbortController();
  const run = worker.run(shutdown_controller.signal);
  await connection.setup_blocked.promise;
  const message = connection.deliver(alpha, 'claimed-during-setup');
  await started.promise;
  shutdown_controller.abort();
  assert.equal(connection.socket_signal.aborted, false);
  connection.setup_reply.resolve();
  await connection.consumers_cancelled.promise;
  assert.equal(connection.is_closed, false);
  finish.resolve();
  await run;
  assert.deepEqual(connection.settled(), [['ack', message]]);
});

test('a stalled consumer cancellation cannot extend shutdown', { timeout: 5000 }, async t => {
  const connection = new BrokerConnection();
  connection.stall_cancel = true;
  const worker = createIntakeWorker(t, connection, {
    shutdown_drain_ms: 100,
    handler: () => assert.fail('unexpected handler'),
    respond: () => assert.fail('unexpected request')
  });
  const shutdown_controller = new AbortController();
  const run = worker.run(shutdown_controller.signal);
  await connection.all_subscribed.promise;
  const stopped_at = performance.now();
  shutdown_controller.abort();
  await run;
  assert.ok(performance.now() - stopped_at < 1000);
  assert.equal(connection.socket_signal.aborted, true);
});

// respond may return undefined to accept a claim with a valid assignment.
function createIntakeWorker(t, connection, { handler, respond, ...options }) {
  const broker = RabbitBroker.create(broker_url, async (_url, { signal: socket_signal }) => connection.connect(socket_signal));
  t.mock.method(RabbitBroker, 'create', () => broker);
  t.mock.method(globalThis, 'fetch', async (url, { body, signal: request_signal }) => {
    const operation = new URL(url).pathname.split('/').at(-1);
    if (operation === 'register') {
      return Response.json({ tenant_id, subscriptions });
    }
    const fields = JSON.parse(body);
    return await respond(operation, fields, request_signal) ??
      assignmentResponse(fields.task_id, fields.definition_version_id);
  });
  return ElCapitanWorker.create({
    endpoint: 'https://engine.invalid',
    api_key: 'intake-test-key',
    worker_id: 'intake-worker',
    broker_url,
    handlers: subscriptions.map(({ definition }) => ({ definition: { ...definition, version: 1n }, execute: handler })),
    ...options
  });
}

class BrokerConnection extends EventEmitter {
  consumers = new Map();
  consume_options = new Map();
  setup_blocked = Promise.withResolvers();
  setup_reply = Promise.withResolvers();
  all_subscribed = Promise.withResolvers();
  closed = Promise.withResolvers();
  acks = [];
  rejects = [];
  nacks = [];
  cancelled = [];
  is_closed = false;
  stall_cancel = false;
  returned = Promise.withResolvers();
  consumers_cancelled = Promise.withResolvers();
  settlement = Promise.withResolvers();

  constructor(blocked_queue) {
    super();
    this.blocked_queue = blocked_queue;
  }

  connect(socket_signal) {
    this.socket_signal = socket_signal;
    return this;
  }

  async createChannel() {
    return Object.assign(new EventEmitter(), {
      prefetch: async (...args) => { this.prefetch_args = args; },
      assertExchange: async () => {},
      assertQueue: async queue => {
        if (queue === this.blocked_queue) {
          await this.waitForSetupReply();
        }
      },
      bindQueue: async () => {},
      consume: async (queue, callback, options) => {
        this.consumers.set(queue, callback);
        this.consume_options.set(queue, options);
        if (queue === beta.queue) this.all_subscribed.resolve();
      },
      ack: message => this.settle(this.acks, message),
      reject: (message, requeue) => this.settle(this.rejects, [message, requeue]),
      cancel: async tag => {
        if (this.stall_cancel) {
          await this.waitForInterruption();
        }
        this.cancelled.push(tag);
        if (this.cancelled.length === this.consumers.size) this.consumers_cancelled.resolve();
      },
      nack: (message, all_up_to, requeue) => {
        assert.equal(this.cancelled.length, this.consumers.size, 'an active consumer could receive the delivery again');
        this.settle(this.nacks, [message, all_up_to, requeue]);
        this.returned.resolve();
      }
    });
  }

  settle(settlements, settlement) {
    assert.equal(this.is_closed, false, 'settled on a closed channel');
    settlements.push(settlement);
    this.settlement.resolve();
  }

  settled() {
    return [
      ...this.acks.map(message => ['ack', message]),
      ...this.rejects.map(fields => ['reject', ...fields]),
      ...this.nacks.map(fields => ['nack', ...fields])
    ];
  }

  // Let any incorrect second settlement run before the caller checks the first.
  async awaitSettlement() {
    await this.settlement.promise;
    await new Promise(resolve => setImmediate(resolve));
  }

  reset() {
    this.acks = [];
    this.rejects = [];
    this.nacks = [];
    this.settlement = Promise.withResolvers();
  }

  waitForInterruption() {
    return new Promise((_resolve, reject) => {
      this.socket_signal.addEventListener('abort', () => reject(this.socket_signal.reason), { once: true });
    });
  }

  async waitForSetupReply() {
    const socket_signal = this.socket_signal;
    const interrupt = () => this.setup_reply.reject(socket_signal.reason);
    socket_signal.addEventListener('abort', interrupt, { once: true });
    try {
      this.setup_blocked.resolve();
      await this.setup_reply.promise;
    } finally {
      socket_signal.removeEventListener('abort', interrupt);
    }
  }

  async close() {
    this.is_closed = true;
    this.emit('close');
    this.closed.resolve();
  }

  deliver({ queue, definition_version_id }, task_id, body) {
    const dispatch_id = `dispatch-${task_id}`;
    const message = {
      content: body ?? Buffer.from(JSON.stringify({ version: 1, tenant_id, definition_version_id, task_id, dispatch_id })),
      properties: { contentType: 'application/json', messageId: dispatch_id },
      fields: { routingKey: queue }
    };
    this.consumers.get(queue)(message);
    return message;
  }
}

function assignmentResponse(task_id, definition_version_id) {
  return Response.json({
    task_id,
    definition_version_id,
    attempt_id: `attempt-${task_id}`,
    fencing_token: 1,
    input: null,
    correlation_id: 'intake-test',
    lease_expires_at: '2026-12-13T00:00:30Z',
    deadline_at: '2026-12-13T00:01:00Z',
    lease_remaining_ms: 30_000,
    deadline_remaining_ms: 60_000,
    heartbeat_interval_ms: 5000,
    checkpoint_revision: 0,
    failure_count: 0,
    max_attempts: 1,
    suspension_count: 0,
    max_suspensions: 0
  });
}
