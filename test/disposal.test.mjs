import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ElasticsearchEngine } from 'elasticsearch-typescript';

test('ElasticsearchEngine forwards close failures on disposal', async () => {
  const resource = Object.create(ElasticsearchEngine.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.close = async () => {
    calls++;
    throw failure;
  };
  await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
  assert.equal(calls, 1);
});
