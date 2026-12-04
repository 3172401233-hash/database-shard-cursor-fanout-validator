import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { analyzeScenario } from '../src/analyze.js';
import { decodeCursor } from '../src/order.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const loadScenario = async (name) =>
  JSON.parse(await readFile(path.join(root, 'scenarios', name), 'utf8'));

const TIMEOUT_ORDER = ['a0', 'b0', 'a1', 'a2', 'b1', 'a3', 'a4', 'b2', 'a5', 'b3'];

test('timeout + stale reconnect: computes resume positions, merge order, duplicates and actions', async () => {
  const input = await loadScenario('timeout-reconnect.json');
  const report = analyzeScenario(input);

  assert.equal(report.name, 'cursor-timeout-stale-reconnect');
  assert.deepEqual(report.mergeOrder, TIMEOUT_ORDER);
  assert.deepEqual(report.pendingOrder, ['a3', 'a4', 'b2', 'a5', 'b3']);

  const shardA = report.shards.find((shard) => shard.id === 'shard-a');
  assert.equal(shardA.readOffset, 3);
  assert.equal(shardA.deliveredOffset, 3);
  assert.equal(shardA.resumeOffset, 3);
  assert.deepEqual(decodeCursor(shardA.resumeCursor), {
    shard: 'shard-a',
    snapshot: 'snap-a-1',
    offset: 3,
  });
  const stale = shardA.staleReconnects[0];
  assert.equal(stale.returnedOffset, 1);
  assert.equal(stale.rewound, true);
  assert.deepEqual(stale.overlapDelivered, ['a1', 'a2']);

  const shardB = report.shards.find((shard) => shard.id === 'shard-b');
  assert.equal(shardB.resumeOffset, 3);
  assert.equal(shardB.deliveredOffset, 2);

  assert.deepEqual(
    report.duplicates.map((item) => `${item.id}x${item.count}`),
    ['a1x2', 'a2x2'],
  );
  assert.deepEqual(
    report.naive.emittedOrder,
    ['a0', 'b0', 'a1', 'a2', 'b1', 'b2', 'a1', 'a2', 'a3'],
  );
  assert.equal(report.naive.duplicates.length, 2);
  assert.equal(report.naive.orderViolations.length, 3);
  assert.ok(report.naive.orderViolations.every((violation) => ['a1', 'a2', 'a3'].includes(violation.id)));

  const codes = report.recoveryActions.map((action) => action.code);
  assert.ok(codes.includes('REOPEN_CURSOR'));
  assert.ok(codes.includes('DEDUPE_REPLAY'));
  assert.ok(codes.includes('SEEK_TO_CHECKPOINT'));

  assert.equal(report.invariants.recoveredSorted, true);
  assert.equal(report.invariants.recoveredUnique, true);
  assert.equal(report.invariants.recoveredComplete, true);
  assert.equal(report.invariants.naiveSorted, false);
  assert.equal(report.invariants.naiveUnique, false);
});

test('duplicate sort keys: total tie-break gives deterministic merge order', async () => {
  const input = await loadScenario('duplicate-sort-keys.json');
  const report = analyzeScenario(input);

  assert.deepEqual(report.mergeOrder, ['x0', 'x1', 'y0', 'z0', 'y1', 'z1', 'x2']);
  assert.equal(report.duplicates.length, 0);
  assert.equal(report.missing.length, 0);
  assert.equal(report.recoveryActions.length, 0);
  assert.deepEqual(report.invariants, {
    recoveredSorted: true,
    recoveredUnique: true,
    recoveredComplete: true,
    naiveSorted: true,
    naiveUnique: true,
  });
});

test('shard restart with dropped row: rebases snapshot and reports missing row + repair', async () => {
  const input = await loadScenario('shard-restart.json');
  const report = analyzeScenario(input);

  assert.deepEqual(report.mergeOrder, ['r0', 'b0', 'r2', 'b1', 'r3']);

  const shardA = report.shards.find((shard) => shard.id === 'shard-a');
  assert.equal(shardA.effectiveSnapshot, 'snap-a-2');
  assert.equal(shardA.resumeOffset, 1);
  assert.deepEqual(decodeCursor(shardA.resumeCursor), {
    shard: 'shard-a',
    snapshot: 'snap-a-2',
    offset: 1,
  });
  assert.deepEqual(shardA.boundary, { id: 'r0', key: 10, tie: 'r0', shard: 'shard-a' });

  const gaps = report.missing.filter((item) => item.severity === 'gap');
  assert.equal(gaps.length, 1);
  assert.equal(gaps[0].id, 'r1');
  assert.equal(gaps[0].reason, 'dropped-in-restart-snapshot');

  const codes = report.recoveryActions.map((action) => action.code);
  assert.ok(codes.includes('REBASE_SNAPSHOT'));
  assert.ok(codes.includes('REPAIR_GAP'));
  assert.equal(report.invariants.recoveredComplete, false);
  assert.equal(report.invariants.recoveredSorted, true);
  assert.equal(report.invariants.recoveredUnique, true);
});

test('a cursor ahead of read rows is flagged as skipped rows with seek action', () => {
  const report = analyzeScenario({
    name: 'ahead-cursor',
    sortKey: 'ts',
    shards: [
      {
        id: 's1',
        snapshot: 'snap',
        cursor: 'cur-s1:5',
        cursorOffset: 5,
        rows: [
          { id: 'r0', ts: 1 },
          { id: 'r1', ts: 2 },
          { id: 'r2', ts: 3 },
          { id: 'r3', ts: 4 },
          { id: 'r4', ts: 5 },
          { id: 'r5', ts: 6 },
        ],
        readRows: ['r0', 'r1'],
        deliveredRows: ['r0', 'r1'],
        events: [],
      },
    ],
  });

  const shard = report.shards[0];
  assert.equal(shard.resumeOffset, 2);
  assert.deepEqual(shard.aheadGapIds, ['r2', 'r3', 'r4']);
  assert.ok(report.missing.some((item) => item.id === 'r2' && item.reason === 'skipped-by-ahead-cursor'));
  assert.ok(report.recoveryActions.some((action) => action.code === 'SEEK_TO_CHECKPOINT'));
  assert.equal(report.invariants.recoveredComplete, false);
});

test('analyzeScenario rejects empty shard lists', () => {
  assert.throws(() => analyzeScenario({ shards: [] }), /at least one shard/);
});
