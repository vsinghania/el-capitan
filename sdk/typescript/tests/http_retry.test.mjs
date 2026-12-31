import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { setImmediate } from 'node:timers';
import {
  APIError, ConfigurationError, ProtocolError, RequestCancelledError, RequestTimeoutError, TransportError, ElCapitanClient
} from '../dist/index.js';
import { Clock } from '../dist/common/clock.js';
import { TaskClient } from '../dist/task/task_client.js';
import { PublicApiClient } from '../dist/transport/public_api_client.js';
import { RetryPolicy } from '../dist/transport/retry_policy.js';

const endpoint = 'https://engine.invalid';
const api_key = 'tenant-key';
const date = '2026-12-12T01:00:00Z';
const definition = { name: 'test.echo', version: 1n };
const task = {
  id: 'retained', status: 'queued', definition: { name: definition.name, version: 1 },
  definition_version_id: 'version', correlation_id: 'trace',
  attempt_count: 0, failure_count: 0, suspension_count: 0,
  checkpoint_revision: 0, has_pending_resume: false,
  execution_policy: { max_attempts: 1, max_suspensions: 0, attempt_timeout_ms: 100, retry_base_ms: 1, retry_cap_ms: 1 },
  created_at: date, updated_at: date
};

test('both SDKs use the shared status, Retry-After and jitter contract', () => {
  const fixtures = JSON.parse(readFileSync(new URL('../../../api/fixtures/http-retry-v1.json', import.meta.url), 'utf8'));
  const policy = RetryPolicy.create({ endpoint, api_key });
  for (const status of fixtures.retryable_statuses) assert.equal(RetryPolicy.retryableStatus(status), true, status);
  for (const status of fixtures.terminal_statuses) assert.equal(RetryPolicy.retryableStatus(status), false, status);
  for (const [attempt, ceiling] of fixtures.delay_ceiling_ms.entries()) {
    assert.equal(policy.delay(attempt, () => 0), 0);
    assert.equal(policy.delay(attempt, () => 0.99999999999), ceiling);
  }
  for (const { header, delay_ms } of fixtures.retry_after) {
    assert.equal(RetryPolicy.retryAfter(header, Date.parse('2026-01-01T00:00:00Z')), delay_ms, header);
  }
});

test('retry configuration identifies the invalid bound in validation order', () => {
  const create = retry => () => ElCapitanClient.create({ endpoint, api_key, retry });
  const retry_error = { name: ConfigurationError.name, message: 'max_retries must be an integer between 0 and 10' };
  const backoff_error = {
    name: ConfigurationError.name,
    message: 'max_backoff_ms must be greater than or equal to initial_backoff_ms'
  };
  assert.throws(create({ max_retries: 11 }), retry_error);
  assert.throws(create({ initial_backoff_ms: 201, max_backoff_ms: 200 }), backoff_error);
  assert.throws(create({ max_retries: -1, initial_backoff_ms: 201, max_backoff_ms: 200 }), retry_error);
  assert.throws(create({ max_retries: -1, initial_backoff_ms: 0 }), {
    name: ConfigurationError.name,
    message: 'Timeouts and backoffs must be between 1 and 300000 milliseconds'
  });
  assert.doesNotThrow(create({ max_retries: 10, initial_backoff_ms: 200, max_backoff_ms: 200 }));
});

test('successful initial attempt and disabled retries each use one fetch', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async () => response({ items: [] }));
  const client = ElCapitanClient.create({ endpoint, api_key });
  assert.deepEqual(await client.tasks.list(), { items: [] });
  assert.equal(fetch.mock.callCount(), 1);
  fetch.mock.mockImplementation(async () => response({ error: { code: 'unavailable', message: 'temporary' } }, 503));
  const single = ElCapitanClient.create({ endpoint, api_key, retry: { max_retries: 0 } });
  await assert.rejects(single.tasks.list(), error => error instanceof APIError &&
    error.status === 503 && error.code === 'unavailable' && error.diagnostics.attempts === 1);
  assert.equal(fetch.mock.callCount(), 2);
});

test('retry snapshots URL, body, headers and operation identity across connection failure and interrupted JSON', async t => {
  const input = { data: { retained: 42 }, idempotency_key: 'operation', correlation_id: 'trace' };
  const log = [];
  let calls = 0;
  const fetch = t.mock.method(globalThis, 'fetch', async () => {
    switch (++calls) {
      case 1:
        input.data.retained = 100;
        input.idempotency_key = 'different';
        input.correlation_id = 'different';
        throw connection('ECONNRESET');
      case 2:
        return new Response(new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('{"id":"ret'));
            controller.error(connection('UND_ERR_SOCKET'));
          }
        }), { status: 202, headers: { 'content-type': 'application/json' } });
      default:
        return response(task);
    }
  });
  const client = ElCapitanClient.create({
    endpoint, api_key, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 },
    logger: { debug: fields => log.push(fields) }
  });
  const result = await client.tasks.submit({
    idempotency_key: input.idempotency_key, correlation_id: input.correlation_id, definition, input: input.data
  });
  assert.equal(result.task.id, 'retained');
  assert.equal(result.created, false);
  assert.equal(fetch.mock.callCount(), 3);
  for (const { arguments: [url, request] } of fetch.mock.calls) {
    assert.equal(url, endpoint + '/v1/tasks');
    assert.equal(request.method, 'POST');
    assert.equal(request.body, '{"definition":{"name":"test.echo","version":1},"input":{"retained":42}}');
    assert.equal(request.headers.get('idempotency-key'), 'operation');
    assert.equal(request.headers.get('x-correlation-id'), 'trace');
    assert.equal(request.headers.get('authorization'), 'Bearer ' + api_key);
  }
  assert.deepEqual(log.map(entry => entry.completed_attempts), [1, 2]);
  assert.ok(!JSON.stringify(log).includes(api_key));
});

test('503 recovers, and exhausted or terminal responses retain typed diagnostics', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async () => response({ items: [] }));
  fetch.mock.mockImplementationOnce(async () => response(null, 503));
  const client = ElCapitanClient.create({ endpoint, api_key, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 } });
  assert.deepEqual(await client.tasks.list(), { items: [] });
  assert.equal(fetch.mock.callCount(), 2);

  fetch.mock.mockImplementation(async () => response({ error: { code: 'unavailable', message: 'temporary' } }, 503));
  await assert.rejects(client.tasks.submit({ idempotency_key: 'abc', definition, input: null }),
    error => error instanceof APIError && error.diagnostics.attempts === 3 && error.diagnostics.outcome_unknown);
  for (const status of [400, 401, 403, 409, 422]) {
    fetch.mock.mockImplementation(async () => response({ error: { code: 'rejected', message: 'private fields' } }, status));
    await assert.rejects(client.tasks.submit({ idempotency_key: 'abc', definition, input: null }),
      error => error instanceof APIError && error.status === status && error.diagnostics.attempts === 1 &&
        !error.diagnostics.outcome_unknown);
  }
  fetch.mock.mockImplementation(async () => new Response(null, { status: 307, headers: { location: 'https://redirect.invalid' } }));
  await assert.rejects(client.tasks.list(), error => error instanceof ProtocolError && error.diagnostics.attempts === 1);
  fetch.mock.mockImplementation(async () => { throw connection('UNABLE_TO_VERIFY_LEAF_SIGNATURE'); });
  await assert.rejects(client.tasks.list(), error => error instanceof TransportError && error.diagnostics.attempts === 1);
  assert.equal(fetch.mock.callCount(), 12);
});

test('Retry-After prevents a premature retry and caller cancellation interrupts the wait', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async () => response(null, 429, { 'retry-after': '1' }));
  const client = ElCapitanClient.create({ endpoint, api_key });
  await assert.rejects(client.tasks.list({}, { timeout_ms: 100 }),
    error => error instanceof APIError && error.status === 429 && error.diagnostics.attempts === 1);
  const caller_controller = new AbortController();
  const delays = [];
  const cancellable = ElCapitanClient.create({
    endpoint, api_key, logger: { debug(fields) {
      delays.push(fields.next_delay_ms);
      setImmediate(() => caller_controller.abort(new Error(api_key)));
    } }
  });
  await assert.rejects(cancellable.tasks.list({}, { signal: caller_controller.signal }),
    error => error instanceof RequestCancelledError && error.diagnostics.attempts === 1 &&
      !String(error).includes(api_key));
  assert.deepEqual(delays, [1000]);
  assert.equal(fetch.mock.callCount(), 2);
});

test('overall deadline and caller abort stop in-flight requests, while attempt timeout may retry', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async (_url, { signal: attempt_signal }) => untilCancelled(attempt_signal));
  const client = ElCapitanClient.create({ endpoint, api_key, attempt_timeout_ms: 100, operation_timeout_ms: 15 });
  await assert.rejects(client.tasks.list(), error => error instanceof RequestTimeoutError && error.diagnostics.attempts === 1);
  const caller_controller = new AbortController();
  fetch.mock.mockImplementation(async (_url, { signal: attempt_signal }) => {
    setImmediate(() => caller_controller.abort());
    return untilCancelled(attempt_signal);
  });
  await assert.rejects(client.tasks.list({}, { signal: caller_controller.signal }), error => error instanceof RequestCancelledError &&
    error.diagnostics.attempts === 1);
  const retry = ElCapitanClient.create({
    endpoint, api_key, attempt_timeout_ms: 15, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 }
  });
  fetch.mock.mockImplementation(async () => response({ items: [] }));
  fetch.mock.mockImplementationOnce(async (_url, { signal: attempt_signal }) => untilCancelled(attempt_signal));
  assert.deepEqual(await retry.tasks.list(), { items: [] });
  assert.equal(fetch.mock.callCount(), 4);
});

test('schedule operations retry only when a repeat is safe', async t => {
  const schedule = {
    id: 'daily', name: 'daily', definition: { name: 'test.flow' }, type: 'cron', status: 'active',
    input: null, created_at: date, updated_at: date
  };
  let replies;
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (_url, init) => {
    requests.push(init);
    const reply = replies.shift();
    if (reply instanceof Error) {
      throw reply;
    }
    return reply;
  });
  const client = ElCapitanClient.create({ endpoint, api_key, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 } });
  const creation = {
    idempotency_key: 'operation', name: 'daily', definition: { name: 'test.flow' }, type: 'cron',
    cron_expression: '0 9 * * *', input: null
  };
  replies = [connection('ECONNRESET'), response(null, 503), response(schedule)];
  assert.equal((await client.schedules.get('daily')).id, 'daily');
  assert.equal(replies.length, 0);

  replies = [response(null, 503), new Response(null, { status: 204 })];
  assert.equal(await client.schedules.delete('daily'), undefined);
  replies = [connection('ECONNRESET'), response({ error: { code: 'not_found', message: 'gone' } }, 404)];
  await assert.rejects(client.schedules.delete('daily'), error => error instanceof APIError && error.status === 404 &&
    error.diagnostics.attempts === 2 && error.diagnostics.outcome_unknown);

  requests.length = 0;
  for (const invoke of [
    () => client.schedules.create(creation), () => client.schedules.update('daily', { interval: '1m' }),
    () => client.schedules.pause('daily'), () => client.schedules.resume('daily'),
    () => client.task_definitions.update('test.task', { display_name: 'Label' }),
    () => client.workflow_definitions.update('test.flow', { display_name: null })
  ]) {
    for (const failure of [connection('ECONNRESET'), response(null, 503)]) {
      replies = [failure, response(schedule)];
      await assert.rejects(invoke(), error => error.diagnostics.attempts === 1 && error.diagnostics.outcome_unknown);
      assert.equal(replies.length, 1);
    }
  }

  // The caller can still repeat a creation while the schedule exists.
  replies = [response(schedule)];
  assert.equal((await client.schedules.create(creation)).created, false);
  const creations = [requests[0], requests.at(-1)];
  assert.deepEqual(creations.map(init => init.headers.get('idempotency-key')), ['operation', 'operation']);
  assert.equal(creations[1].body, creations[0].body);
});

test('a lost schedule response does not undo a concurrent change', async t => {
  const engine = { status: undefined, mutations: 0 };
  let concurrent;
  let failure;
  t.mock.method(globalThis, 'fetch', async url => {
    engine.mutations++;
    if (url.endsWith('/pause')) {
      engine.status = 'paused';
    } else {
      engine.status = 'active';
    }
    if (engine.mutations === 1) {
      engine.status = concurrent;
      return failure();
    }
    return response({
      id: 'daily', name: 'daily', definition: { name: 'test.flow' }, type: 'cron', status: engine.status,
      input: null, created_at: date, updated_at: date
    });
  });
  const { schedules } = ElCapitanClient.create({ endpoint, api_key, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 } });
  const creation = {
    idempotency_key: 'operation', name: 'daily', definition: { name: 'test.flow' }, type: 'cron',
    cron_expression: '0 9 * * *', input: null
  };
  const failures = {
    'connection reset': () => { throw connection('ECONNRESET'); },
    unavailable: () => response(null, 503),
    'interrupted body': () => new Response(
      new ReadableStream({ start: stream => stream.error(connection('UND_ERR_SOCKET')) }),
      { headers: { 'content-type': 'application/json' } }
    )
  };
  // An undefined status means that no schedule exists.
  for (const { name, status, invoke } of [
    { name: 'creation then deletion', status: undefined, invoke: () => schedules.create(creation) },
    { name: 'pause then resume', status: 'active', invoke: () => schedules.pause('daily') },
    { name: 'resume then pause', status: 'paused', invoke: () => schedules.resume('daily') }
  ]) {
    for (const [reason, fail] of Object.entries(failures)) {
      await t.test(name + ' after ' + reason, async () => {
        Object.assign(engine, { status, mutations: 0 });
        concurrent = status;
        failure = fail;
        await assert.rejects(invoke(), error => error.diagnostics.attempts === 1 && error.diagnostics.outcome_unknown);
        assert.deepEqual(engine, { status, mutations: 1 });
      });
    }
  }
});

test('public API rejects non-replayable retries even on transient server status', async () => {
  let attempts = 0;
  const api = PublicApiClient.create({ endpoint, api_key }, new Clock(), async () => {
    attempts++;
    return response(null, 503);
  });
  await assert.rejects(api.execute(() => ({
    method: 'POST', path: '/v1/irreversible', success_statuses: [200], replayable: false,
    max_response_bytes: 512, decode: (_status, json) => json
  })), error => error instanceof APIError && error.diagnostics.outcome_unknown);
  assert.equal(attempts, 1);
});

test('public HTTP results use a strict monotonic attempt deadline across statuses', async t => {
  for (const { status, at_ms } of [
    { status: 200, at_ms: 99 },
    { status: 200, at_ms: 100 },
    { status: 404, at_ms: 100 },
    { status: 404, at_ms: 101 },
    { status: 503, at_ms: 101 }
  ]) {
    await t.test(`HTTP ${status} arrives at ${at_ms} ms`, async () => {
      const time = { now_ms: 0 };
      const { tasks } = deadlineClient(time, async (_url, { signal: attempt_signal }) => {
        time.now_ms = at_ms;
        assert.equal(attempt_signal.aborted, false, 'the abort timer has not fired');
        return status === 200 ? response({ items: [] }) : errorResponse(status);
      });
      if (at_ms < 100) {
        assert.deepEqual(await tasks.list(), { items: [] });
      } else {
        await assert.rejects(tasks.list(), { name: 'RequestTimeoutError', message: 'Engine HTTP attempt timed out' });
      }
    });
  }
});

test('expired public responses cancel unread bodies and release readers', async t => {
  for (const stage of ['headers', 'error body']) {
    await t.test(stage, async () => {
      const time = { now_ms: 0 };
      let cancelled = false;
      let pulls = 0;
      const body = new ReadableStream({
        pull(controller) {
          if (++pulls === 1) {
            time.now_ms = 100;
            controller.enqueue(new TextEncoder().encode('{"error":{"code":"missing","message":"absent"}}'));
          } else {
            controller.close();
          }
        },
        cancel() { cancelled = true; }
      }, { highWaterMark: 0 });
      const { tasks } = deadlineClient(time, async () => {
        if (stage === 'headers') time.now_ms = 100;
        return new Response(body, { status: 404, headers: { 'content-type': 'application/json' } });
      });
      await assert.rejects(tasks.list(), RequestTimeoutError);
      assert.equal(pulls, stage === 'headers' ? 0 : 1);
      assert.equal(cancelled, true);
      assert.equal(body.locked, false);
    });
  }
});

test('attempt deadlines include success decoding and error classification', async t => {
  for (const decoder_throws of [false, true]) {
    await t.test(`success decoder ${decoder_throws ? 'throws' : 'returns'} at deadline`, async () => {
      const time = { now_ms: 0 };
      const { api } = deadlineClient(time, async () => response({ items: [] }));
      await assert.rejects(api.execute(() => readRequest(() => {
        time.now_ms = 100;
        if (decoder_throws) throw new Error('decoder error');
        return { items: [] };
      })), RequestTimeoutError);
    });
  }
  await t.test('error classification reaches deadline', async () => {
    const time = { now_ms: 0, wallNow() { this.now_ms = 100; return 0; } };
    const { tasks } = deadlineClient(time, async () => errorResponse(503));
    await assert.rejects(tasks.list(), RequestTimeoutError);
  });
});

test('overall expiry suppresses retry and caller cancellation takes precedence', async t => {
  const scenarios = [
    { caller_cancels: false, mutation: false },
    { caller_cancels: true, mutation: false },
    { caller_cancels: false, mutation: true },
    { caller_cancels: true, mutation: true }
  ];
  for (const { caller_cancels, mutation } of scenarios) {
    const outcome = caller_cancels ? 'caller cancellation' : 'overall timeout';
    await t.test(`${outcome} during ${mutation ? 'a mutation' : 'a read'}`, async () => {
      const time = { now_ms: 0 };
      const caller_controller = new AbortController();
      let attempts = 0;
      const { tasks } = deadlineClient(time, async () => {
        attempts++;
        time.now_ms = 200;
        if (caller_cancels) caller_controller.abort(new Error('caller-only detail'));
        return errorResponse(503);
      }, { operation_timeout_ms: 200, retry: { max_retries: 2 } });
      const submission = { idempotency_key: 'stable', definition, input: { count: 1 } };
      const options = { signal: caller_controller.signal };
      const request = mutation ? tasks.submit(submission, options) : tasks.list({}, options);
      await assert.rejects(request, error => {
        assert.ok(error instanceof (caller_cancels ? RequestCancelledError : RequestTimeoutError));
        assert.equal(error.message, caller_cancels ? 'Engine request cancelled' : 'Engine operation deadline exceeded');
        assert.deepEqual(error.diagnostics, { attempts: 1, outcome_unknown: mutation });
        return true;
      });
      assert.equal(attempts, 1);
    });
  }

  const time = { now_ms: 0 };
  const { api } = deadlineClient(time, async () => assert.fail('expired preparation must never fetch'), {
    operation_timeout_ms: 100
  });
  await assert.rejects(api.execute(() => {
    time.now_ms = 100;
    return readRequest((_status, json) => json);
  }), error => error instanceof RequestTimeoutError && error.diagnostics.attempts === 0);
});

test('the operation deadline includes time spent resolving request options', async () => {
  const time = { now_ms: 0 };
  const { tasks } = deadlineClient(time, async () => assert.fail('expired options must never fetch'), {
    operation_timeout_ms: 100
  });
  await assert.rejects(tasks.list({}, {
    get timeout_ms() {
      time.now_ms = 100;
      return 100;
    }
  }), error => error instanceof RequestTimeoutError && error.diagnostics.attempts === 0);
});

test('an attempt timeout ignores late Retry-After and replays the original mutation request', async () => {
  const time = { now_ms: 0 };
  const attempts = [];
  const input = { idempotency_key: 'stable', correlation_id: 'trace', definition, input: { count: 1 } };
  const { tasks } = deadlineClient(time, async (url, init) => {
    attempts.push({ url, method: init.method, headers: [...init.headers], body: init.body });
    if (attempts.length === 1) {
      time.now_ms = 101;
      input.idempotency_key = 'changed';
      input.correlation_id = 'changed';
      input.input.count = 2;
      return errorResponse(503, { 'retry-after': '120' });
    }
    return response(task);
  }, { retry: { max_retries: 1 } });
  assert.equal((await tasks.submit(input)).task.id, 'retained');
  assert.equal(attempts.length, 2);
  assert.deepEqual(attempts[0], attempts[1]);
  assert.deepEqual(attempts[1].headers.filter(([name]) => ['idempotency-key', 'x-correlation-id'].includes(name)),
    [['idempotency-key', 'stable'], ['x-correlation-id', 'trace']]);
  assert.deepEqual(JSON.parse(attempts[1].body).input, { count: 1 });
});

test('a mutation replays after a terminal response or error body crosses the attempt deadline', async t => {
  for (const status of [404, 503]) {
    await t.test(String(status), async () => {
      const time = { now_ms: 0 };
      const requests = [];
      let discarded = false;
      const body = new ReadableStream({
        pull(controller) {
          time.now_ms = 100;
          controller.enqueue(new TextEncoder().encode('{"error":{"code":"late","message":"late response"}}'));
        },
        cancel() { discarded = true; }
      }, { highWaterMark: 0 });
      const { tasks } = deadlineClient(time, async (url, init) => {
        requests.push({ url, method: init.method, headers: [...init.headers], body: init.body });
        if (requests.length > 1) return response(task);
        if (status === 404) time.now_ms = 100;
        return new Response(body, {
          status,
          headers: { 'content-type': 'application/json', 'retry-after': '120' }
        });
      }, { retry: { max_retries: 1 } });

      const submission = { idempotency_key: 'stable', definition, input: { count: 1 } };
      assert.equal((await tasks.submit(submission)).task.id, 'retained');
      assert.equal(requests.length, 2);
      assert.deepEqual(requests[0], requests[1]);
      assert.equal(discarded, true);
      assert.equal(body.locked, false);
    });
  }
});

test('public HTTP deadline does not replay a non-replayable request', async () => {
  const time = { now_ms: 0 };
  let attempts = 0;
  const { api } = deadlineClient(time, async () => {
    attempts++;
    time.now_ms = 100;
    return errorResponse(503);
  }, { retry: { max_retries: 2 } });
  await assert.rejects(api.execute(() => ({
    ...readRequest((_status, json) => json), method: 'POST', replayable: false
  })), error => error instanceof RequestTimeoutError && error.diagnostics.outcome_unknown);
  assert.equal(attempts, 1);
});

function deadlineClient(time, fetch, options = {}) {
  const clock = new Clock(() => time.now_ms, () => time.wallNow?.() ?? 0);
  const api = PublicApiClient.create({
    endpoint, api_key, attempt_timeout_ms: 100, operation_timeout_ms: 1000, retry: { max_retries: 0 }, ...options
  }, clock, fetch, () => 0);
  return { api, tasks: new TaskClient(api) };
}

function errorResponse(status, headers) {
  return response({ error: { code: 'unavailable', message: 'placeholder' } }, status, headers);
}

function readRequest(decode) {
  return { method: 'GET', path: '/v1/tasks', replayable: true, success_statuses: [200], max_response_bytes: 512, decode };
}

function response(body, status = 200, headers = {}) {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', ...headers } });
}

function connection(code) {
  return new TypeError('fetch failed', { cause: Object.assign(new Error('internal connection failure'), { code }) });
}

function untilCancelled(attempt_signal) {
  return new Promise((_resolve, reject) => {
    if (attempt_signal.aborted) reject(attempt_signal.reason);
    else attempt_signal.addEventListener('abort', () => reject(attempt_signal.reason), { once: true });
  });
}
