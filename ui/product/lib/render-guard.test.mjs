// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { newRender } from './render-guard.js';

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
