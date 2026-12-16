import assert from 'node:assert/strict';
import test from 'node:test';
import { Clock } from '../dist/common/clock.js';
import { OperationBudget } from '../dist/common/operation_budget.js';

test('clock keeps monotonic time and HTTP wall time independent and cancels delays', async () => {
  let monotonic_now_ms = 100;
  const clock = new Clock(() => monotonic_now_ms, () => 123_000);
  assert.equal(clock.now(), 100);
  monotonic_now_ms = 101;
  assert.equal(clock.now(), 101);
  assert.equal(clock.wallNow(), 123_000);

  const operation_controller = new AbortController();
  const waiting = clock.pause(60_000, operation_controller.signal);
  operation_controller.abort();
  await waiting;
  await clock.pause(60_000, operation_controller.signal);
});

test('nested budgets inherit the absolute parent deadline across a clock jump', () => {
  let now_ms = 0;
  const clock = new Clock(() => now_ms);
  const parent = new OperationBudget(clock, undefined, 100);
  assert.equal(parent.remaining(), 100);

  now_ms = 80;
  const attempt = new OperationBudget(clock, parent, 100);
  try {
    assert.equal(attempt.remaining(), 20);
    now_ms = 99;
    assert.equal(attempt.active(), true);
    now_ms = 100;
    assert.equal(attempt.signal.aborted, false, 'the timer has not run');
    assert.equal(attempt.active(), false);
    assert.equal(attempt.signal.aborted, true);
    assert.equal(parent.active(), false);
  } finally {
    attempt.close();
    parent.close();
  }
});

test('an expired attempt leaves its parent available and parent cancellation reaches other attempts', () => {
  let now_ms = 0;
  const clock = new Clock(() => now_ms);
  const caller_controller = new AbortController();
  const parent = new OperationBudget(clock, caller_controller.signal);
  const attempt = new OperationBudget(clock, parent, 10);
  const next_attempt = new OperationBudget(clock, parent, 100);
  try {
    now_ms = 10;
    assert.equal(attempt.active(), false);
    assert.equal(parent.active(), true);
    assert.equal(parent.remaining(), Infinity);
    assert.equal(next_attempt.active(), true);
    caller_controller.abort();
    assert.equal(parent.signal.aborted, true);
    assert.equal(next_attempt.signal.aborted, true);
  } finally {
    attempt.close();
    next_attempt.close();
    parent.close();
  }
});

test('continuation failure aborts the budget and expired or cancelled budgets skip predicates', () => {
  let now_ms = 0;
  const clock = new Clock(() => now_ms);
  let owned = true;
  let checks = 0;
  const parent = new OperationBudget(clock, undefined, Infinity, () => {
    checks++;
    return owned;
  });
  const attempt = new OperationBudget(clock, parent, 10);
  const next_attempt = new OperationBudget(clock, parent, 20);
  try {
    now_ms = 10;
    assert.equal(attempt.active(), false);
    assert.equal(checks, 0);
    owned = false;
    assert.equal(next_attempt.active(), false);
    assert.equal(next_attempt.signal.aborted, true);
    assert.equal(parent.signal.aborted, true);
    assert.equal(parent.active(), false);
    assert.equal(checks, 1);
  } finally {
    attempt.close();
    next_attempt.close();
    parent.close();
  }
});

test('closing a budget removes its timer without aborting its signal', t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = new Clock(() => 0);
  const closed = new OperationBudget(clock, undefined, 10);
  const live = new OperationBudget(clock, undefined, 10);
  closed.close();
  t.mock.timers.tick(10);
  assert.equal(closed.active(), true);
  assert.equal(live.signal.aborted, true);
  live.close();
});

test('a continuation check cannot authorize work after consuming the remaining time', () => {
  let now_ms = 0;
  const clock = new Clock(() => now_ms);
  const budget = new OperationBudget(clock, undefined, 10, () => {
    now_ms = 10;
    return true;
  });
  try {
    assert.equal(budget.active(), false);
    assert.equal(budget.signal.aborted, true);
  } finally {
    budget.close();
  }
});
