// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { summarizeRunCommits } from './run-commits.js';

test('how each input was read', () => {
  const [c] = summarizeRunCommits({ components: [{
    component: 'load',
    inputs: [
      { name: 'orders', table: 'raw.orders', mode: 'all' },
      { name: 'ev', table: 'raw.events', mode: 'window', last: '7d' },
      { bucket: 'lake', mode: 'all' },
      { name: 'inc', table: 'raw.inc', mode: 'new', from_snapshot_id: '9007199254740993', to_snapshot_id: '9007199254740995' },
      { name: 'first', table: 'raw.first', mode: 'new', to_snapshot_id: '5' },
      { name: 'unread', table: 'raw.unread', mode: 'new' },
    ],
    commit: { tables: [{ table: 'mart.a', snapshot_id: '9007199254740997', rows: 3, files: 1 }, { table: 'mart.b', rows: 0, files: 0 }] },
  }] });
  assert.deepEqual(c.inputs.map((i) => [i.label, i.mode, i.read]), [
    ['raw.orders', 'all', 'full read'],
    ['raw.events', 'window', 'window, last 7d'],
    ['lake', 'all', 'full read'],
    ['raw.inc', 'new', 'increment 9007199254740993 → 9007199254740995'],
    ['raw.first', 'new', 'full refresh to 5'],
    ['raw.unread', 'new', 'not read'],
  ]);
  assert.deepEqual(c.tables, [
    { table: 'mart.a', snapshot: '9007199254740997', rows: 3, files: 1 },
    { table: 'mart.b', snapshot: '', rows: 0, files: 0 },
  ]);
});

test('without a commit it is not known what was read of a new input', () => {
  const [c] = summarizeRunCommits({ components: [{ component: 'load', inputs: [{ name: 'inc', table: 'raw.inc', mode: 'new' }] }] });
  assert.equal(c.inputs[0].read, 'not committed');
  assert.equal(c.tables, null);
});

test('components without inputs and commit are left out', () => {
  assert.deepEqual(summarizeRunCommits({ components: [{ component: 'gen', inputs: [] }] }), []);
  assert.deepEqual(summarizeRunCommits(null), []);
});
