// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { newRender, oneAtATime } from './render-guard.js';

test('a render is stale once another starts, also of the same page, or the user left', () => {
  globalThis.window = { location: { pathname: '/ui/pipelines/a' } };
  const a = newRender();
  assert.equal(a(), false);

  window.location.pathname = '/ui/pipelines/b';
  assert.equal(a(), true, 'left, the next render has not started');
  const b = newRender();
  assert.equal(a(), true);
  assert.equal(b(), false);

  window.location.pathname = '/ui/pipelines/a';
  const again = newRender();
  assert.equal(a(), true, 'back on the same path');
  assert.equal(again(), false);
});

test('a poll that is still waiting for its answer is not overtaken', async () => {
  const answers = [];
  const painted = [];
  const poll = oneAtATime(async () => {
    painted.push(await new Promise((resolve) => answers.push(resolve)));
  });
  const slow = poll();
  await poll(); // the next tick
  assert.equal(answers.length, 1);
  answers[0]('Running');
  await slow;
  const last = poll();
  answers[1]('Succeeded');
  await last;
  assert.deepEqual(painted, ['Running', 'Succeeded']);
});

test('a failed poll does not end the polling', async () => {
  let calls = 0;
  const poll = oneAtATime(async () => { calls++; throw new Error('x'); });
  await assert.rejects(poll());
  await assert.rejects(poll());
  assert.equal(calls, 2);
});
