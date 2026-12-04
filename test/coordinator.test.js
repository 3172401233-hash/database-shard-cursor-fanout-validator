import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { FanoutCoordinator, checkpointCursorMap } from '../src/coordinator.js';
import { MockShard } from '../src/shard-sim.js';
import { buildMockShards } from '../src/scenario-run.js';
import { cursorAt, isSortedByTotalOrder } from '../src/order.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const loadScenario = async (name) =>
  JSON.parse(await readFile(path.join(root, 'scenarios', name), 'utf8'));

const TIMEOUT_ORDER = ['a0', 'b0', 'a1', 'a2', 'b1', 'a3', 'a4', 'b2', 'a5', 'b3'];

test('cursor timeout + stale reconnect scenario recovers to the correct merge order', async () => {
  const input = await loadScenario('timeout-reconnect.json');
  const shards = buildMockShards(input);
  const events = [];
  const result = await new FanoutCoordinator(shards, {
    sortKey: input.sortKey,
    onEvent: (event) => events.push(event),
  }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(
    result.rows.map((row) => row.id),
    TIMEOUT_ORDER,
  );
  assert.equal(new Set(result.rows.map((row) => row.id)).size, result.rows.length);
  assert.ok(isSortedByTotalOrder(result.rows, 'ts'));
  assert.ok(events.some((event) => event.type === 'cursor-timeout'));
  assert.ok(events.some((event) => event.type === 'reconnected' && event.stale === true));
  assert.ok(
    result.recoveries.some(
      (recovery) => recovery.code === 'SEEK_TO_CHECKPOINT' && recovery.reason === 'stale-returned-position',
    ),
  );
  const shardA = shards[0];
  assert.ok(shardA.fetchCalls >= 5);
  assert.equal(shardA.reconnectCalls, 1);
});

test('stale reconnect batch with replayed rows is deduplicated while merge stays ordered', async () => {
  const timeoutInput = await loadScenario('timeout-reconnect.json');
  const shardA = new MockShard({
    id: 'shard-a',
    snapshot: 'snap-a-1',
    sortKey: 'ts',
    rows: timeoutInput.shards[0].rows,
    faults: [
      { phase: 'fetch', call: 4, type: 'timeout' },
      {
        phase: 'reconnect',
        type: 'stale-rewind',
        offset: 1,
        replayIds: ['a1', 'a2', 'a3'],
      },
    ],
  });
  const shardB = new MockShard({
    id: 'shard-b',
    snapshot: 'snap-b-1',
    sortKey: 'ts',
    rows: timeoutInput.shards[1].rows,
  });

  const result = await new FanoutCoordinator([shardA, shardB], { sortKey: 'ts' }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(result.rows.map((row) => row.id), TIMEOUT_ORDER);
  assert.deepEqual(
    result.duplicates.map((item) => item.id).sort(),
    ['a1', 'a2'],
  );
  assert.ok(isSortedByTotalOrder(result.rows, 'ts'));
  assert.ok(result.recoveries.some((recovery) => recovery.code === 'DEDUPE_REPLAY'));
});

test('duplicate sort keys across shards merge with deterministic total tie-break', async () => {
  const input = await loadScenario('duplicate-sort-keys.json');
  const shards = buildMockShards(input);
  const result = await new FanoutCoordinator(shards, { sortKey: input.sortKey }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(result.rows.map((row) => row.id), [
    'x0', 'x1', 'y0', 'z0', 'y1', 'z1', 'x2',
  ]);
  assert.ok(isSortedByTotalOrder(result.rows, 'ts'));
});

test('shard restart invalidates cursor and recovery seeks after the key boundary', async () => {
  const shardA = new MockShard({
    id: 'shard-a',
    snapshot: 'snap-a-1',
    sortKey: 'ts',
    rows: [
      { id: 'r0', ts: 10, tie: 'r0' },
      { id: 'r1', ts: 20, tie: 'r1' },
      { id: 'r2', ts: 30, tie: 'r2' },
      { id: 'r3', ts: 40, tie: 'r3' },
    ],
    faults: [
      {
        phase: 'fetch',
        call: 2,
        type: 'restart',
        newSnapshot: 'snap-a-2',
        rows: [
          { id: 'r0', ts: 10, tie: 'r0' },
          { id: 'r2', ts: 30, tie: 'r2' },
          { id: 'r3', ts: 40, tie: 'r3' },
          { id: 'r4', ts: 45, tie: 'r4' },
        ],
      },
    ],
  });
  const shardB = new MockShard({
    id: 'shard-b',
    snapshot: 'snap-b-1',
    sortKey: 'ts',
    rows: [
      { id: 'b0', ts: 15, tie: 'b0' },
      { id: 'b1', ts: 35, tie: 'b1' },
    ],
  });
  const events = [];
  const result = await new FanoutCoordinator([shardA, shardB], {
    sortKey: 'ts',
    onEvent: (event) => events.push(event),
  }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(result.rows.map((row) => row.id), ['r0', 'b0', 'r2', 'b1', 'r3', 'r4']);
  assert.ok(isSortedByTotalOrder(result.rows, 'ts'));
  assert.ok(events.some((event) => event.type === 'shard-restarted'));
  const rebase = result.recoveries.find((recovery) => recovery.code === 'REBASE_SNAPSHOT');
  assert.ok(rebase);
  assert.deepEqual(rebase.to, cursorAt('shard-a', 'snap-a-2', 1));
  assert.equal(shardA.restartCount, 1);
});

test('cancellation keeps the sorted partial prefix and checkpoints allow resume', async () => {
  const rowsA = Array.from({ length: 8 }, (_, index) => ({
    id: `ca${index}`,
    ts: 10 + index * 10,
    tie: `ca${index}`,
  }));
  const rowsB = Array.from({ length: 8 }, (_, index) => ({
    id: `cb${index}`,
    ts: 15 + index * 10,
    tie: `cb${index}`,
  }));

  const cancelledShards = [
    new MockShard({ id: 'shard-a', snapshot: 'snap-c', sortKey: 'ts', rows: rowsA }),
    new MockShard({ id: 'shard-b', snapshot: 'snap-c', sortKey: 'ts', rows: rowsB }),
  ];
  const controller = new AbortController();
  let emitted = 0;
  const cancelled = await new FanoutCoordinator(cancelledShards, {
    sortKey: 'ts',
    signal: controller.signal,
    onRow: () => {
      emitted += 1;
      if (emitted === 4) controller.abort();
    },
  }).run();

  assert.equal(cancelled.status, 'cancelled');
  assert.equal(cancelled.rows.length, 4);
  assert.ok(isSortedByTotalOrder(cancelled.rows, 'ts'));
  assert.equal(cancelled.checkpoints.length, 2);
  assert.ok(cancelled.checkpoints.every((checkpoint) => Boolean(checkpoint.cursor)));

  const fullShards = [
    new MockShard({ id: 'shard-a', snapshot: 'snap-c', sortKey: 'ts', rows: rowsA }),
    new MockShard({ id: 'shard-b', snapshot: 'snap-c', sortKey: 'ts', rows: rowsB }),
  ];
  const full = await new FanoutCoordinator(fullShards, { sortKey: 'ts' }).run();
  assert.equal(full.status, 'completed');

  const resumed = await new FanoutCoordinator(cancelledShards, {
    sortKey: 'ts',
    initialCursors: checkpointCursorMap(cancelled),
  }).run();
  assert.equal(resumed.status, 'completed');

  const combined = [...cancelled.rows.map((row) => row.id), ...resumed.rows.map((row) => row.id)];
  assert.deepEqual(combined, full.rows.map((row) => row.id));
  assert.equal(new Set(combined).size, combined.length);
  assert.ok(isSortedByTotalOrder([...cancelled.rows, ...resumed.rows], 'ts'));
});

class PendingShard {
  constructor() {
    this.id = 'pending-shard';
    this.snapshot = 'snap-p';
    this.pending = [];
  }

  initialCursor() {
    return cursorAt(this.id, this.snapshot, 0);
  }

  fetch(_cursor, { signal } = {}) {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(signal.reason ?? new Error('aborted'));
        return;
      }
      const onAbort = () => reject(signal.reason ?? new Error('aborted'));
      signal?.addEventListener('abort', onAbort, { once: true });
      this.pending.push({ resolve, reject, onAbort });
    });
  }
}

test('abort during an in-flight cursor fetch cancels cleanly with checkpoints', async () => {
  const shard = new PendingShard();
  const controller = new AbortController();
  const runPromise = new FanoutCoordinator([shard], { signal: controller.signal }).run();

  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(shard.pending.length, 1);

  controller.abort();
  const result = await runPromise;

  assert.equal(result.status, 'cancelled');
  assert.equal(result.rows.length, 0);
  assert.equal(result.checkpoints.length, 1);
});

class ScriptedShard {
  constructor(script) {
    this.id = 'scripted';
    this.snapshot = 'snap-s';
    this.script = script;
    this.calls = 0;
  }

  initialCursor() {
    return cursorAt(this.id, this.snapshot, 0);
  }

  async fetch() {
    const step = this.script[Math.min(this.calls, this.script.length - 1)];
    this.calls += 1;
    return { snapshot: this.snapshot, ...step };
  }
}

test('identity dedupe skips a repeated row delivered by a faulty shard', async () => {
  const shard = new ScriptedShard([
    { rows: [{ id: 'r0', ts: 10 }], nextCursor: 'c1', offset: 0 },
    { rows: [{ id: 'r1', ts: 20 }], nextCursor: 'c2', offset: 1 },
    { rows: [{ id: 'r1', ts: 20 }], nextCursor: 'c3', offset: 2 },
    { rows: [{ id: 'r2', ts: 30 }], nextCursor: 'c4', offset: 3 },
    { rows: [], eof: true, nextCursor: 'c5', offset: 4 },
  ]);
  const result = await new FanoutCoordinator([shard], { sortKey: 'ts' }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(result.rows.map((row) => row.id), ['r0', 'r1', 'r2']);
  assert.equal(result.duplicates.length, 1);
  assert.equal(result.duplicates[0].id, 'r1');
});

test('out-of-order head triggers misorder detection and checkpoint seek', async () => {
  const shard = new ScriptedShard([
    { rows: [{ id: 'r0', ts: 10 }], nextCursor: 'c1', offset: 0 },
    { rows: [{ id: 'r1', ts: 20 }], nextCursor: 'c2', offset: 1 },
    { rows: [{ id: 'r2', ts: 30 }], nextCursor: 'c3', offset: 2 },
    { rows: [{ id: 'stale', ts: 15 }], nextCursor: 'c4', offset: 3 },
    { rows: [{ id: 'r3', ts: 40 }], nextCursor: 'c5', offset: 4 },
    { rows: [], eof: true, nextCursor: 'c6', offset: 5 },
  ]);
  const result = await new FanoutCoordinator([shard], { sortKey: 'ts' }).run();

  assert.equal(result.status, 'completed');
  assert.deepEqual(result.rows.map((row) => row.id), ['r0', 'r1', 'r2', 'r3']);
  assert.equal(result.misorders.length, 1);
  assert.equal(result.misorders[0].rowId, 'stale');
  assert.ok(
    result.recoveries.some(
      (recovery) => recovery.code === 'SEEK_TO_CHECKPOINT' && recovery.reason === 'out-of-order-head-after-stale-replay',
    ),
  );
});
