import assert from 'node:assert/strict';
import test from 'node:test';
import { Clock } from '../dist/common/clock.js';
import { OperationBudget } from '../dist/common/operation_budget.js';
import { ConfigurationError, RequestValidationError, ElCapitanClient, ElCapitanWorker } from '../dist/index.js';
import { HttpTransport } from '../dist/transport/http_transport.js';

test('HTTP transport confines requests to the configured engine and does not follow redirects', async () => {
  const clock = new Clock();
  const budget = new OperationBudget(clock, undefined);
  const calls = [];
  const transport = HttpTransport.create({ endpoint: 'https://engine.invalid/proxy/', api_key: 'tenant-key' }, clock, async (url, init) => {
    calls.push({ url, init });
    return new Response(null, { status: 307, headers: { location: 'https://elsewhere.invalid' } });
  });
  try {
    assert.throws(() => HttpTransport.create({ endpoint: 'http://engine.invalid', api_key: 'tenant-key' }, clock), ConfigurationError);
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

test('plain HTTP outside loopback is limited to the exact origin that the caller allows', async () => {
  const api_key = 'tenant-key';
  const insecure_http_origin = 'http://engine:8080';
  const worker = {
    api_key,
    broker_url: 'amqps://broker.invalid',
    worker_id: 'worker',
    handlers: [{ definition: { name: 'demo', version: 1n }, execute: () => null }]
  };
  const creators = [
    (connection) => ElCapitanClient.create({ api_key, ...connection }),
    (connection) => ElCapitanWorker.create({ ...worker, ...connection })
  ];
  const accepted = [
    { endpoint: 'http://engine:8080', insecure_http_origin },
    { endpoint: 'http://engine:8080/proxy/', insecure_http_origin },
    { endpoint: 'http://engine', insecure_http_origin: 'http://engine' },
    { endpoint: 'https://engine.invalid', insecure_http_origin },
    { endpoint: 'http://127.0.0.1:8080', insecure_http_origin },
    { endpoint: 'http://localhost:8080', insecure_http_origin: undefined }
  ];
  const refused_endpoints = [
    'http://engine', 'http://engine:8081', 'http://engine.:8080', 'http://engine.invalid:8080',
    'http://my-engine:8080', 'http://172.18.0.2:8080', 'http://user:secret@engine:8080'
  ];
  const invalid_origins = [
    true, null, '', '*', 'engine:8080', 'http://', 'http://engine:8080/', 'http://engine:80',
    'http://ENGINE:8080', 'http://engine:8080/proxy', 'http://user:secret@engine:8080', 'https://engine:8080'
  ];

  for (const create of creators) {
    for (const connection of accepted) {
      create(connection);
    }
    assert.throws(() => create({ endpoint: insecure_http_origin }), /requires HTTPS/);
    // The value is one literal origin and never a pattern.
    assert.throws(() => create({ endpoint: insecure_http_origin, insecure_http_origin: 'http://*' }), /requires HTTPS/);
    for (const endpoint of refused_endpoints) {
      assert.throws(() => create({ endpoint, insecure_http_origin }), ConfigurationError, endpoint);
    }
    for (const origin of invalid_origins) {
      assert.throws(() => create({ endpoint: 'https://engine.invalid', insecure_http_origin: origin }), {
        name: 'ConfigurationError',
        message: 'insecure_http_origin must be an HTTP origin such as http://engine:8080'
      }, String(origin));
    }
  }

  const clock = new Clock();
  const budget = new OperationBudget(clock, undefined);
  const urls = [];
  const connection = { endpoint: insecure_http_origin, api_key, insecure_http_origin };
  const transport = HttpTransport.create(connection, clock, async (url) => {
    urls.push(url);
    return new Response(null, { status: 204 });
  });
  try {
    const response = await transport.send({ method: 'GET', path: '/v1/tasks' }, budget);
    await response.discard();
    assert.deepEqual(urls, ['http://engine:8080/v1/tasks']);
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
  const transport = HttpTransport.create({ endpoint: 'https://engine.invalid', api_key: 'tenant-key' }, clock, async (_url, init) => {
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
