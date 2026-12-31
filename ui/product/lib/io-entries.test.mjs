// Run: node --test ui/product/lib/io-entries.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { WRITE_MODES, expandAliases, entryView, setRef, setWriteMode } from './io-entries.js';
import { load, dump } from '../vendor/js-yaml.mjs';

test('editing one anchored entry leaves the other unchanged', () => {
  const doc = expandAliases(load(`
outputs:
  - {table: raw.a, write: &w {mode: append}, partitionBy: &p [{column: d}]}
  - {table: raw.b, write: *w, partitionBy: *p}
config: {x: &x {y: [1]}, z: *x}
since: 2026-01-02
`));
  const [a, b] = doc.outputs;
  setWriteMode(a, '');
  a.partitionBy[0].column = 'e';
  doc.config.x.y.push(2);
  assert.deepEqual(b.write, { mode: 'append' });
  assert.deepEqual(b.partitionBy, [{ column: 'd' }]);
  assert.deepEqual(doc.config.z, { y: [1] });
  assert.ok(doc.since instanceof Date);
  assert.doesNotMatch(dump(doc), /[&*]ref/);
});

test('a self-referencing alias is rejected', () => {
  assert.throws(() => expandAliases(load('a: &a {b: *a}')), /own anchor/);
});

test('a dot typed into the bucket does not move into the table name', () => {
  const e = { table: 'raw.orders' };
  const { table } = entryView(e); // the table control keeps its own value
  for (const bucket of ['raw.', 'raw.x', 'raw']) setRef(e, bucket, table);
  assert.equal(e.table, 'raw.orders');
});

test('default write mode stores no write key; unknown keys survive', () => {
  const e = { table: 'raw.a', write: { mode: 'append' }, mystery: { k: [1] } };
  setWriteMode(e, '');
  assert.deepEqual(e, { table: 'raw.a', mystery: { k: [1] } });
  e.write = { mode: 'append', other: 1 };
  setWriteMode(e, '');
  assert.deepEqual(e.write, { other: 1 });
});

test('only table entries offer replace_partitions', () => {
  assert.ok(WRITE_MODES[entryView({ table: 'raw.a' }).kind].includes('replace_partitions'));
  assert.ok(!WRITE_MODES[entryView({ bucket: 'raw' }).kind].includes('replace_partitions'));
});
