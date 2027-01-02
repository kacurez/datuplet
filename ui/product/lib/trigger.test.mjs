// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { triggerBody, afterTrigger } from './trigger.js';

test('body is {} unless full refresh is asked for', () => {
  assert.equal(triggerBody(false), '{}');
  assert.equal(triggerBody(true), '{"fullRefresh":true}');
});

test('no warning opens the run', () => {
  assert.deepEqual(afterTrigger({ id: 'r1' }), { action: 'open', id: 'r1' });
});

test('a warning stays and keeps the run id', () => {
  assert.deepEqual(afterTrigger({ id: 'r1', warning: 'no effect' }), { action: 'stay', id: 'r1', warning: 'no effect' });
});

test('no id is done', () => {
  assert.deepEqual(afterTrigger({}), { action: 'done' });
  assert.deepEqual(afterTrigger(null), { action: 'done' });
});
