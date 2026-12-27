import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ApiError, isApiError,
} from 'elasticsearch-typescript/errors';
import { isApiError as fromRoot } from 'elasticsearch-typescript';

test('isApiError matches the public class and statusCode', () => {
  assert.equal(fromRoot, isApiError);
  const error = new ApiError(
    404, 'index_not_found_exception', 'Missing index',
  );
  assert.ok(isApiError(error));
  assert.ok(isApiError(error, 404));
  assert.ok(isApiError(error, -1, 404));
  assert.equal(isApiError(error, -1), false);
  assert.equal(isApiError({ statusCode: 404 }), false);
  assert.equal(isApiError(null), false);
});
