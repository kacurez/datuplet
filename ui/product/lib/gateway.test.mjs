// Run: node --test ui/product/lib/*.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mergeGateway } from './gateway.js';

test('empty fields store nothing; unrendered keys survive', () => {
  assert.equal(mergeGateway({ bufferSize: 1048576 }, { bufferSize: '' }), undefined);
  const g = mergeGateway({ mystery: [1], chunkSize: 5 }, { chunkSize: '', bufferSize: '1048576', rowGroupSize: ' 2048 ' });
  assert.deepEqual({ ...g }, { mystery: [1], bufferSize: 1048576, rowGroupSize: 2048 });
});
