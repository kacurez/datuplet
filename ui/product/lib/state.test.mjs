// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { summarizeState } from './state.js';

test('components with nothing stored are left out', () => {
  assert.deepEqual(summarizeState({ components: [{ component: 'a', checkpoints: {} }] }, 'etl'), []);
  assert.deepEqual(summarizeState(null, 'etl'), []);
});

test('snapshot ids stay strings; a blocked commit names the command', () => {
  const [c] = summarizeState({ components: [{
    component: 'load',
    checkpoints: { orders: { table: 'raw.orders', snapshot_id: '9007199254740993' } },
    unresolved: { state: 'blocked', reason: 'table dropped' },
  }] }, 'etl');
  assert.equal(c.checkpoints[0].snapshot, '9007199254740993');
  assert.equal(c.warning.reason, 'table dropped');
  assert.equal(c.warning.command, 'datuplet pipeline state etl --component load --abandon');
});

test('a prepared commit warns only when its run is over', () => {
  const prepared = { component: 'load', unresolved: { state: 'prepared' } };
  const [running] = summarizeState({ components: [{ ...prepared, active_run_id: 'r1' }] }, 'etl');
  assert.equal(running.warning, null);
  assert.equal(running.committing, true);
  const [over] = summarizeState({ components: [prepared] }, 'etl');
  assert.match(over.warning.note, /next run carries it out/);
});
