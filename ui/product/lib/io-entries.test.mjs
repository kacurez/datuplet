// Run: node --test ui/product/lib/io-entries.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  WRITE_MODES, expandAliases, entryView, setRef, setWriteMode, setReadMode, setReadField,
  setClusterBy, entryHints, invalidFields, READ_MODES, setWriteKey, setStrategy, setKind, fieldsLostBy,
  advancedOpen,
} from './io-entries.js';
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

test('window fields come and go with the read mode; unknown read keys survive', () => {
  const e = { table: 'raw.a', read: { extra: 1 } };
  setReadMode(e, 'window');
  setReadField(e, 'column', 'ts');
  setReadField(e, 'last', '7d');
  assert.deepEqual(e.read, { extra: 1, mode: 'window', column: 'ts', last: '7d' });
  assert.deepEqual(entryHints(e), []);
  setReadMode(e, 'all');
  assert.deepEqual(e.read, { extra: 1, mode: 'all' });
  const plain = { table: 'raw.a' };
  setReadMode(plain, 'window');
  assert.equal(entryHints(plain).length, 2);
  setReadMode(plain, '');
  assert.deepEqual(plain, { table: 'raw.a' });
});

test('onRewrite belongs to read mode new only', () => {
  const e = { table: 'raw.a', read: { mode: 'window', column: 'ts', last: '7d' } };
  assert.ok(READ_MODES.includes('new'));
  setReadMode(e, 'new');
  assert.deepEqual(e.read, { mode: 'new' });
  assert.deepEqual(entryHints(e), []);
  setReadField(e, 'onRewrite', 'rebuild');
  assert.deepEqual(e.read, { mode: 'new', onRewrite: 'rebuild' });
  assert.equal(entryView(e).onRewrite, 'rebuild');
  setReadField(e, 'onRewrite', '');
  assert.deepEqual(e.read, { mode: 'new' });
  setReadField(e, 'onRewrite', 'fail');
  setReadMode(e, 'all');
  assert.deepEqual(e.read, { mode: 'all' });
});

test('clusterBy keeps column order and reports what the server rejects', () => {
  const e = { table: 'raw.a', columns: [{ name: 'v', type: 'variant' }] };
  setClusterBy(e, ' b, a ,, ');
  assert.deepEqual(e.clusterBy, ['b', 'a']);
  assert.equal(entryView(e).clusterBy, 'b, a');
  assert.deepEqual(entryHints(e), []);
  setClusterBy(e, 'a, a, v');
  assert.equal(entryHints(e).length, 2);
  setClusterBy(e, 'a.b');
  assert.deepEqual(entryHints(e), ['clusterBy: a.b must be a top-level column, without dots.']);
  setClusterBy(e, ' ');
  assert.ok(!('clusterBy' in e));
  assert.deepEqual(invalidFields({ bucket: 'raw', clusterBy: ['a'] }, 'outputs'), ['clusterBy']);
});

test('read, clusterBy and gateway settings round-trip through YAML', () => {
  const doc = expandAliases(load(`
gateway: {bufferSize: 1048576, rowGroupSize: 2048, other: 1}
inputs: [{table: raw.a, read: {mode: window, column: ts, last: 12h}}]
outputs: [{table: raw.b, clusterBy: [k, ts], write: {mode: append}}]
`));
  setWriteMode(doc.outputs[0], 'replace');
  setRef(doc.inputs[0], 'raw', 'c');
  const back = load(dump(doc));
  assert.deepEqual(back, doc);
  assert.deepEqual(back.outputs[0].clusterBy, ['k', 'ts']);
  assert.deepEqual(back.inputs[0].read, { mode: 'window', column: 'ts', last: '12h' });
});

test('upsert: only tables offer it; key and strategy come and go with the mode', () => {
  assert.ok(WRITE_MODES.table.includes('upsert'));
  assert.ok(!WRITE_MODES.bucket.includes('upsert'));
  const e = { table: 'raw.a', write: { extra: 1 } };
  setWriteMode(e, 'upsert');
  assert.deepEqual(entryHints(e), ['upsert: key is required, the columns that identify a row.']);
  setWriteKey(e, ' id, day ,');
  setStrategy(e, 'equality_delete');
  assert.deepEqual(e.write, { extra: 1, mode: 'upsert', key: ['id', 'day'], strategy: 'equality_delete' });
  assert.equal(entryView(e).writeKey, 'id, day');
  setStrategy(e, '');
  assert.ok(!('strategy' in e.write));
  setStrategy(e, 'copy_on_write');
  setWriteMode(e, 'append');
  assert.deepEqual(e.write, { extra: 1, mode: 'append' });
});

test('upsert hints report what the server rejects', () => {
  const e = { table: 'raw.a', write: { mode: 'upsert', key: ['id', 'id', 'a.b'] },
    partitionBy: [{ column: 'day', transform: 'month' }, { column: 'x', transform: 'void' }] };
  assert.deepEqual(entryHints(e), [
    'key: duplicate column id.',
    'key: a.b must be a top-level column, without dots.',
    'key: add the partitionBy column day.',
  ]);
});

test('an upsert entry round-trips through YAML', () => {
  const doc = expandAliases(load(`outputs: [{table: raw.b, write: {mode: upsert, key: [id], strategy: equality_delete}}]`));
  setRef(doc.outputs[0], 'raw', 'c');
  const back = load(dump(doc));
  assert.deepEqual(back, doc);
  assert.deepEqual(back.outputs[0].write, { mode: 'upsert', key: ['id'], strategy: 'equality_delete' });
});

test('an upsert table turned into a bucket loses the write settings a bucket cannot have', () => {
  const e = { table: 'raw.a', write: { mode: 'upsert', key: ['id'], strategy: 'equality_delete', extra: 1 } };
  assert.deepEqual(fieldsLostBy(e, 'outputs', 'bucket'), ['write.mode upsert', 'write.key', 'write.strategy']);
  setKind(e, 'outputs', 'bucket');
  assert.deepEqual(e, { bucket: 'raw', write: { extra: 1 } });
  assert.equal(entryView(e).mode, '');

  const partitions = { table: 'raw.a', write: { mode: 'replace_partitions' }, partitionBy: [{ column: 'd' }] };
  assert.deepEqual(fieldsLostBy(partitions, 'outputs', 'bucket'), ['partitionBy', 'write.mode replace_partitions']);
  setKind(partitions, 'outputs', 'bucket');
  assert.deepEqual(partitions, { bucket: 'raw' });

  const append = { table: 'raw.a', write: { mode: 'append' } };
  assert.deepEqual(fieldsLostBy(append, 'outputs', 'bucket'), []);
  setKind(append, 'outputs', 'bucket');
  assert.deepEqual(append, { bucket: 'raw', write: { mode: 'append' } });
});

test('advanced is closed for defaults', () => {
  assert.equal(advancedOpen({ table: 'raw.a', write: { mode: 'upsert', key: ['id'] } }, 'outputs', []), false);
  assert.equal(advancedOpen({ table: 'raw.a', write: { mode: 'upsert', strategy: 'equality_delete' } }, 'outputs', []), false);
  assert.equal(advancedOpen({ table: 'raw.a', read: { mode: 'new' } }, 'inputs', []), false);
  assert.equal(advancedOpen({ table: 'raw.a', read: { mode: 'new', onRewrite: 'fail' } }, 'inputs', []), false);
});

test('advanced is open for other values', () => {
  assert.equal(advancedOpen({ table: 'raw.a', write: { mode: 'upsert', strategy: 'copy_on_write' } }, 'outputs', []), true);
  assert.equal(advancedOpen({ table: 'raw.a', write: { mode: 'upsert', strategy: 'nope' } }, 'outputs', []), true);
  assert.equal(advancedOpen({ table: 'raw.a', read: { mode: 'new', onRewrite: 'rebuild' } }, 'inputs', []), true);
});

test('advanced is open for its findings', () => {
  const at = (list, field) => [{ path: `stages[0].components[0].${list}[0].${field}`, message: 'm' }];
  for (const field of ['read.mode', 'read.onRewrite']) {
    assert.equal(advancedOpen({ table: 'raw.a', read: { mode: 'new' } }, 'inputs', at('inputs', field)), true, field);
  }
  const upsert = { table: 'raw.a', write: { mode: 'upsert', key: ['id'] } };
  assert.equal(advancedOpen(upsert, 'outputs', at('outputs', 'write.strategy')), true);
  assert.equal(advancedOpen(upsert, 'outputs', at('outputs', 'write.key')), false);
});
