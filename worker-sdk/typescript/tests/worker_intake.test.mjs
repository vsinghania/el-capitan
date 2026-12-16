import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { WorkerOutcome, WorkflowWorker } from '../dist/index.js';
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

test('partial setup failure preserves active slots and reconnects with the same pool', { timeout: 5000 }, async t => {
  const first = new BrokerConnection(beta.queue);
  const replacement = new BrokerConnection();
  const connections = [first, replacement];
  const broker = RabbitBroker.create(broker_url, async (_url, { signal: socket_signal }) => connections.shift().connect(socket_signal));
  t.mock.method(RabbitBroker, 'create', () => broker);

  const claim_response = Promise.withResolvers();
  const claim_sent = Promise.withResolvers();
  const completion_response = Promise.withResolvers();
  const completion_sent = Promise.withResolvers();
  const tasks = Object.fromEntries(['claimed', 'reconciling', 'replacement'].map(id => [id, {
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
  const worker = WorkflowWorker.create({
    endpoint: 'https://engine.invalid',
    api_key: 'intake-test-key',
    worker_id: 'intake-worker',
    broker_url,
    concurrency: 2,
    handlers: subscriptions.map(({ definition }) => ({
      definition: { ...definition, version: 1n },
      handler: async (task, lease_signal) => {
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
    const claimed = first.deliver(alpha, 'claimed');
    const claimed_signal = await tasks.claimed.started.promise;
    assert.deepEqual(first.acks, [claimed]);
    assert.deepEqual(first.prefetch_args, [2, false]);
    assert.deepEqual(first.consume_options.get(alpha.queue), { noAck: false, consumerTag: alpha.queue });

    first.deliver(alpha, 'reconciling');
    const claim_signal = await claim_sent.promise;
    first.deliver(alpha, 'stale');
    assert.deepEqual(first.acks, [claimed]);

    first.setup_reply.reject(new Error('later queue declaration failed'));
    await first.closed.promise;
    await replacement.all_subscribed.promise;
    assert.equal(first.socket_signal.aborted, true);
    assert.deepEqual(first.cancelled, []);
    assert.deepEqual(first.returned, []);
    assert.equal(claimed_signal.aborted, false);
    assert.equal(claim_signal.aborted, false);

    const invalid = replacement.deliver(alpha, 'invalid', Buffer.from('invalid JSON'));
    const next = replacement.deliver(beta, 'replacement');
    assert.deepEqual(claims.map(claim => claim.task_id), ['claimed', 'reconciling']);
    assert.deepEqual(replacement.acks, []);
    assert.deepEqual(replacement.rejects, []);

    claim_response.resolve(new Response(null, { status: 503 }));
    const reconciled_signal = await tasks.reconciling.started.promise;
    assert.equal(claims[2].body, claims[1].body);
    assert.deepEqual(first.acks, [claimed]);
    assert.deepEqual(replacement.acks, []);

    tasks.claimed.finish.resolve();
    await completion_sent.promise;
    assert.deepEqual(claims.map(claim => claim.task_id), ['claimed', 'reconciling', 'reconciling']);
    completion_response.resolve(new Response(null, { status: 204 }));
    const replacement_signal = await tasks.replacement.started.promise;
    assert.deepEqual(replacement.acks, [next]);
    assert.deepEqual(replacement.rejects, [[invalid, false]]);
    assert.deepEqual(first.rejects, []);

    replacement.deliver(alpha, 'shutdown-pending');
    shutdown_controller.abort();
    await replacement.closed.promise;
    assert.deepEqual(replacement.cancelled, [alpha.queue, beta.queue]);
    assert.deepEqual(replacement.returned, [true]);
    assert.equal(reconciled_signal.aborted, false);
    assert.equal(replacement_signal.aborted, false);
    tasks.reconciling.finish.resolve();
    tasks.replacement.finish.resolve();
    await run;

    assert.deepEqual(claims.map(claim => claim.task_id), ['claimed', 'reconciling', 'reconciling', 'replacement']);
    assert.deepEqual(completions.toSorted(), ['claimed', 'reconciling', 'replacement']);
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

class BrokerConnection extends EventEmitter {
  consumers = new Map();
  consume_options = new Map();
  setup_blocked = Promise.withResolvers();
  setup_reply = Promise.withResolvers();
  all_subscribed = Promise.withResolvers();
  closed = Promise.withResolvers();
  acks = [];
  rejects = [];
  cancelled = [];
  returned = [];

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
      ack: message => this.acks.push(message),
      reject: (message, requeue) => this.rejects.push([message, requeue]),
      cancel: async tag => { this.cancelled.push(tag); },
      nackAll: requeue => this.returned.push(requeue)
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
