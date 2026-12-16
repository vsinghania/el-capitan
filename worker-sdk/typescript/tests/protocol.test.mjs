import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { TASK_READY_TOPOLOGY as topology, TASK_READY_VERSION, TaskReady } from '../dist/worker/broker/task_ready.js'
import { WireJson, WireNumber } from '../dist/protocol/wire_json.js'
import { ExactJson, LosslessNumber } from '../dist/index.js'

const fixtures = WireJson.parse(readFileSync(new URL('../../../api/fixtures/protocol-v1.json', import.meta.url), 'utf8'))
const fixture = name => {
  const found = fixtures.find(item => item.name === name)
  assert.ok(found, `Missing fixture: ${name}`)
  return found.body
}

test('valid protocol fixtures round-trip without changing application JSON values', () => {
  for (const { name, valid, body } of fixtures) {
    if (!valid) continue
    assert.deepEqual(WireJson.parse(WireJson.stringify(body)), body, name)
  }
})

test('versions, fencing tokens and revisions retain their signed 64-bit values', () => {
  const registration = fixture('worker-registration')
  const claim = fixture('claim-with-checkpoint-and-resume')
  assert.equal(registration.capabilities[0].version.toInt64(), 9223372036854775807n)
  assert.equal(claim.fencing_token.toInt64(), 9007199254740993n)
  assert.equal(claim.checkpoint_revision.toInt64(), 9223372036854775807n)
  assert.match(WireJson.stringify(claim), /"fencing_token":9007199254740993[,}]/)
  assert.equal(new WireNumber('-9223372036854775808').toInt64(), -9223372036854775808n)
  assert.throws(() => new WireNumber('9223372036854775808').toInt64(), RangeError)
  assert.throws(() => new WireNumber('1e0').toInt64(), RangeError)
  assert.throws(() => new WireNumber('1\n'), SyntaxError)
})

test('wire payloads distinguish absent values, null, false and zero', () => {
  assert.equal(fixture('completion-null-result').result, null)
  assert.equal(Object.hasOwn(fixture('completion-failure'), 'result'), false)
  assert.equal(fixture('claim-with-checkpoint-and-resume').pending_resume.input, null)
  const checkpoint = fixture('checkpoint-zero-revision')
  assert.deepEqual(checkpoint.state, [])
  assert.equal(checkpoint.expected_checkpoint_revision.toInt64(), 0n)
  assert.equal(checkpoint.consume_resume_input, false)
  assert.deepEqual(fixture('suspend-request').checkpoint, {})
  assert.equal(fixture('suspend-request').request, false)
})

test('arbitrary JSON number tokens survive without converting to native numbers', () => {
  const payload = '{"fraction":0.12345678901234567890123456789,"large":1e400,"integer":12345678901234567890123456789,"negative_zero":-0}'
  assert.equal(WireJson.stringify(WireJson.parse(payload)), payload)
  assert.throws(() => WireJson.stringify({ rounded: 9007199254740993 }), TypeError)
})

test('AMQP topology matches the shared routing fixture', () => {
  const routing = JSON.parse(readFileSync(new URL('../../../api/fixtures/task-ready-routing.json', import.meta.url), 'utf8'))
  const canonical = JSON.parse(readFileSync(new URL('../../../api/schemas/task-ready-v1.json', import.meta.url), 'utf8'))
  assert.deepEqual(canonical['x-amqp'], {
    contentType: topology.content_type,
    maxBodyBytes: topology.max_body_bytes,
    readyQueue: topology.ready_queue,
    quarantineQueue: topology.quarantine_queue,
    deadLetterExchange: topology.dead_letter_exchange,
    quorumQueueType: topology.quorum_queue_type,
    deadLetterExchangeType: topology.dead_letter_exchange_type,
    deliveryLimit: topology.delivery_limit,
    overflow: topology.overflow,
    deadLetterStrategy: topology.dead_letter_strategy
  })
  assert.equal(TaskReady.readyQueue(routing.tenant_id, routing.definition_version_id), routing.ready)
  assert.equal(TaskReady.quarantineQueue(routing.tenant_id), routing.quarantine)
  assert.equal(TaskReady.deadLetterExchange(routing.tenant_id), routing.exchange)
  assert.equal(topology.max_body_bytes, routing.max_body_bytes)
  assert.equal(TASK_READY_VERSION, canonical.properties.version.const)
  assert.equal(fixture('task-ready-notification').version.toInt64(), BigInt(TASK_READY_VERSION))
})

test('exact serialization preserves own keys, token spelling and the UTF-8 byte limit', () => {
  const value = Object.fromEntries([
    ['__proto__', -0],
    ['array', [null, LosslessNumber.create('1.2300e+3')]],
    ['text', '🔧']
  ]);
  const expected = '{"__proto__":-0,"array":[null,1.2300e+3],"text":"🔧"}';
  const size_bytes = Buffer.byteLength(expected);
  assert.equal(ExactJson.stringify(value, size_bytes), expected);
  assert.throws(() => ExactJson.stringify(value, size_bytes - 1), RangeError);
});
