import assert from 'node:assert/strict';
import test from 'node:test';
import { Clock } from '../dist/common/clock.js';
import { OperationBudget } from '../dist/common/operation_budget.js';
import { ConfigurationError, RequestValidationError } from '../dist/index.js';
import { HttpTransport } from '../dist/transport/http_transport.js';

test('HTTP transport confines requests to the configured engine and does not follow redirects', async () => {
  const clock = new Clock();
  const budget = new OperationBudget(clock, undefined);
  const calls = [];
  const transport = HttpTransport.create('https://engine.invalid/proxy/', 'tenant-key', clock, async (url, init) => {
    calls.push({ url, init });
    return new Response(null, { status: 307, headers: { location: 'https://elsewhere.invalid' } });
  });
  try {
    assert.throws(() => HttpTransport.create('http://engine.invalid', 'tenant-key', clock), ConfigurationError);
    for (const path of ['https://elsewhere.invalid', '//elsewhere.invalid', '/\\elsewhere.invalid', '/%2e%2e/v1/tasks']) {
      await assert.rejects(transport.send({ method: 'GET', path }, budget), RequestValidationError);
    }
    assert.deepEqual(calls, []);

    const reply = await transport.send({
      method: 'POST', path: '/v1/tasks?filter=%2F', body: '{}', idempotency_key: 'stable', correlation_id: 'trace'
    }, budget);
    assert.equal(reply.status, 307);
    await reply.discard();
    assert.equal(calls.length, 1);
    assert.equal(calls[0].url, 'https://engine.invalid/proxy/v1/tasks?filter=%2F');
    assert.equal(calls[0].init.redirect, 'manual');
    assert.equal(calls[0].init.headers.get('authorization'), 'Bearer tenant-key');
    assert.equal(calls[0].init.headers.get('idempotency-key'), 'stable');
    assert.equal(calls[0].init.headers.get('x-correlation-id'), 'trace');
  } finally {
    budget.close();
  }
});

test('transport checks continuation after request construction and samples the send time immediately before fetch', async () => {
  let now_ms = 10;
  let owned = true;
  const clock = new Clock(() => now_ms);
  const budget = new OperationBudget(clock, undefined, 1000, () => owned);
  const sent = [];
  const transport = HttpTransport.create('https://engine.invalid', 'tenant-key', clock, async (_url, init) => {
    sent.push({ now_ms, body: init.body });
    now_ms = 900;
    return new Response(null, { status: 204 });
  });
  try {
    const response = await transport.send({ method: 'POST', path: '/v1/workers/complete', body: '{}' }, budget);
    assert.deepEqual(sent, [{ now_ms: 10, body: '{}' }]);
    assert.equal(response.sent_at_ms, 10);
    assert.equal(response.status, 204);
    await response.discard();

    const blocked = await transport.send({
      method: 'POST', path: '/v1/workers/complete', get body() { owned = false; return '{}'; }
    }, budget);
    assert.equal(blocked, undefined);
    assert.equal(budget.signal.aborted, true);
    assert.equal(sent.length, 1);
  } finally {
    budget.close();
  }
});
