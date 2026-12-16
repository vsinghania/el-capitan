import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { setImmediate } from 'node:timers';
import {
  APIError, ConfigurationError, ProtocolError, RequestCancelledError, RequestTimeoutError, TransportError, WorkflowClient
} from '../dist/index.js';
import { HttpTransport } from '../dist/transport/http_transport.js';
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
  const create = retry => () => WorkflowClient.create({ endpoint, api_key, retry });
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
  const client = WorkflowClient.create({ endpoint, api_key });
  assert.deepEqual(await client.tasks.list(), { items: [] });
  assert.equal(fetch.mock.callCount(), 1);
  fetch.mock.mockImplementation(async () => response({ error: { code: 'unavailable', message: 'temporary' } }, 503));
  const single = WorkflowClient.create({ endpoint, api_key, retry: { max_retries: 0 } });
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
  const client = WorkflowClient.create({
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
  const client = WorkflowClient.create({ endpoint, api_key, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 } });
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
  const client = WorkflowClient.create({ endpoint, api_key });
  await assert.rejects(client.tasks.list({}, { timeout_ms: 100 }),
    error => error instanceof APIError && error.status === 429 && error.diagnostics.attempts === 1);
  const controller = new AbortController();
  const delays = [];
  const cancellable = WorkflowClient.create({
    endpoint, api_key, logger: { debug(fields) {
      delays.push(fields.next_delay_ms);
      setImmediate(() => controller.abort(new Error(api_key)));
    } }
  });
  await assert.rejects(cancellable.tasks.list({}, { signal: controller.signal }),
    error => error instanceof RequestCancelledError && error.diagnostics.attempts === 1 &&
      !String(error).includes(api_key));
  assert.deepEqual(delays, [1000]);
  assert.equal(fetch.mock.callCount(), 2);
});

test('overall deadline and caller abort stop in-flight requests, while attempt timeout may retry', async t => {
  const fetch = t.mock.method(globalThis, 'fetch', async (_url, { signal }) => untilCancelled(signal));
  const client = WorkflowClient.create({ endpoint, api_key, attempt_timeout_ms: 100, operation_timeout_ms: 15 });
  await assert.rejects(client.tasks.list(), error => error instanceof RequestTimeoutError && error.diagnostics.attempts === 1);
  const caller = new AbortController();
  fetch.mock.mockImplementation(async (_url, { signal }) => {
    setImmediate(() => caller.abort());
    return untilCancelled(signal);
  });
  await assert.rejects(client.tasks.list({}, { signal: caller.signal }), error => error instanceof RequestCancelledError &&
    error.diagnostics.attempts === 1);
  const retry = WorkflowClient.create({
    endpoint, api_key, attempt_timeout_ms: 15, retry: { initial_backoff_ms: 1, max_backoff_ms: 1 }
  });
  fetch.mock.mockImplementation(async () => response({ items: [] }));
  fetch.mock.mockImplementationOnce(async (_url, { signal }) => untilCancelled(signal));
  assert.deepEqual(await retry.tasks.list(), { items: [] });
  assert.equal(fetch.mock.callCount(), 4);
});

test('transport rejects non-replayable retries even on transient server status', async () => {
  let attempts = 0;
  const transport = HttpTransport.create({ endpoint, api_key }, {
    fetch: async () => { attempts++; return response(null, 503); },
    random: () => 0, wall_now_ms: Date.now, monotonic_now_ms: () => performance.now()
  });
  await assert.rejects(transport.execute(() => ({
    method: 'POST', path: '/v1/irreversible', success_statuses: [200], replay: 'never',
    max_response_bytes: 512, decode: (_status, json) => json
  })), error => error instanceof APIError && error.diagnostics.outcome_unknown);
  assert.equal(attempts, 1);
});

test('late terminal and retryable HTTP errors are attempt timeouts and can replay the prepared mutation', async t => {
  for (const status of [404, 503]) {
    await t.test(String(status), async () => {
      const requests = [];
      let late;
      const transport = deadlineTransport(async (advance, url, init) => {
        requests.push([url, init.body, init.headers.get('idempotency-key')]);
        if (requests.length === 1) {
          late = response({ error: { code: 'late', message: 'late response' } }, status, { 'retry-after': '60' });
          if (status === 404) {
            advance(1001);
          } else {
            late = new Response(new ReadableStream({
              pull(controller) {
                advance(1000);
                controller.enqueue(new TextEncoder().encode('{"error":{"code":"late","message":"late response"}}'));
                controller.close();
              }
            }, { highWaterMark: 0 }), { status, headers: late.headers });
          }
          return late;
        }
        return response({ accepted: true });
      });

      assert.deepEqual(await transport.execute(preparedMutation), { accepted: true });
      assert.deepEqual(requests, Array(2).fill([endpoint + '/v1/tasks', '{"input":null}', 'stable']));
      assert.equal(late.bodyUsed, true);
      assert.equal(late.body.locked, false);
    });
  }
});

test('overall deadline and caller cancellation take precedence over a late response', async t => {
  for (const cancel of [false, true]) {
    await t.test(cancel ? 'caller cancellation' : 'overall deadline', async () => {
      const caller = new AbortController();
      let calls = 0;
      let discarded = false;
      const transport = deadlineTransport(async advance => {
        calls++;
        advance(10000);
        if (cancel) caller.abort();
        return new Response(new ReadableStream({
          cancel() { discarded = true; }
        }), { status: 404 });
      });

      await assert.rejects(transport.execute(preparedMutation, { signal: caller.signal }), {
        name: cancel ? RequestCancelledError.name : RequestTimeoutError.name,
        message: cancel ? 'Engine request cancelled' : 'Engine operation deadline exceeded',
        diagnostics: { attempts: 1, outcome_unknown: true }
      });
      assert.equal(calls, 1);
      assert.equal(discarded, true);
    });
  }
});

test('monotonic attempt expiry preserves success handling and non-replayable eligibility', async () => {
  for (const { elapsed_ms, status } of [
    { elapsed_ms: 999, status: 200 }, { elapsed_ms: 1000, status: 200 }, { elapsed_ms: 1001, status: 404 }
  ]) {
    let calls = 0;
    const transport = deadlineTransport(async advance => {
      calls++;
      advance(elapsed_ms);
      return response({ accepted: true }, status);
    });
    const operation = transport.execute(() => ({ ...preparedMutation(), replay: 'never' }));
    if (elapsed_ms < 1000) {
      assert.deepEqual(await operation, { accepted: true });
    } else {
      await assert.rejects(operation, {
        name: RequestTimeoutError.name,
        message: 'Engine HTTP attempt timed out',
        diagnostics: { attempts: 1, outcome_unknown: true }
      });
    }
    assert.equal(calls, 1);
  }
});

function deadlineTransport(fetch) {
  let now_ms = 0;
  const advance = elapsed_ms => { now_ms += elapsed_ms; };
  return HttpTransport.create({ endpoint, api_key, attempt_timeout_ms: 1000, operation_timeout_ms: 10000 }, {
    fetch: (url, init) => fetch(advance, url, init),
    random: () => 0,
    wall_now_ms: () => 0,
    monotonic_now_ms: () => now_ms
  });
}

function preparedMutation() {
  return {
    method: 'POST', path: '/v1/tasks', success_statuses: [200], replay: 'durable_mutation',
    idempotency_key: 'stable', body: '{"input":null}', max_response_bytes: 512,
    decode: (_status, json) => json
  };
}

function response(body, status = 200, headers = {}) {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', ...headers } });
}

function connection(code) {
  return new TypeError('fetch failed', { cause: Object.assign(new Error('internal connection failure'), { code }) });
}

function untilCancelled(signal) {
  return new Promise((_resolve, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });
}
