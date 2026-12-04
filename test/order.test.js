import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  compareRows,
  compareKey,
  cursorAt,
  decodeCursor,
  encodeCursor,
  isSortedByTotalOrder,
  sortRows,
} from '../src/order.js';

test('compareKey orders numbers, strings and composite keys', () => {
  assert.equal(compareKey(100, 101), -1);
  assert.equal(compareKey('a', 'b'), -1);
  assert.equal(compareKey([1, 9], [1, 10]), -1);
  assert.equal(compareKey([2, 0], [1, 99]), 1);
  assert.equal(compareKey([1, 2], [1, 2]), 0);
});

test('compareRows uses total tie-break (key, tie, id, shard) for duplicate sort keys', () => {
  const rows = [
    { id: 'b1', shard: 'shard-b', ts: 100, tie: 'b1' },
    { id: 'a1', shard: 'shard-a', ts: 100, tie: 'a1' },
    { id: 'c0', shard: 'shard-c', ts: 100 },
    { id: 'a0', shard: 'shard-a', ts: 100 },
    { id: 'later', shard: 'shard-a', ts: 200 },
  ];
  const ordered = sortRows(rows, 'ts');
  assert.deepEqual(
    ordered.map((row) => row.id),
    ['a0', 'a1', 'b1', 'c0', 'later'],
  );
  assert.ok(isSortedByTotalOrder(ordered, 'ts'));
});

test('compareRows supports dotted sort key paths', () => {
  const left = { id: 'l', meta: { score: 1 } };
  const right = { id: 'r', meta: { score: 2 } };
  assert.equal(compareRows(left, right, 'meta.score'), -1);
});

test('cursor codec round-trips positions and decodes human tokens', () => {
  const token = cursorAt('shard-a', 'snap-1', 7);
  assert.ok(token.startsWith('cur_'));
  assert.deepEqual(decodeCursor(token), { shard: 'shard-a', snapshot: 'snap-1', offset: 7 });
  assert.deepEqual(decodeCursor('cur-a:3'), { offset: 3 });
  assert.deepEqual(decodeCursor('shard-a@snap-1#5'), { offset: 5 });
  assert.equal(decodeCursor(null), null);
  assert.equal(decodeCursor('not-a-cursor'), null);
});

test('encodeCursor produces opaque base64url tokens', () => {
  const token = encodeCursor({ shard: 's', snapshot: 'x', offset: 0 });
  assert.match(token, /^cur_[A-Za-z0-9_-]+$/);
});
