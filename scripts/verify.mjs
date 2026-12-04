#!/usr/bin/env node
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { analyzeScenario } from '../src/analyze.js';
import { buildMockShards } from '../src/scenario-run.js';
import { FanoutCoordinator, checkpointCursorMap } from '../src/coordinator.js';
import { MockShard } from '../src/shard-sim.js';
import { isSortedByTotalOrder } from '../src/order.js';
import { renderTextReport } from '../src/report.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const scenarioDirectory = path.join(root, 'scenarios');
const expectedTimeoutOrder = ['a0', 'b0', 'a1', 'a2', 'b1', 'a3', 'a4', 'b2', 'a5', 'b3'];

const scenarioFiles = (await readdir(scenarioDirectory)).filter((name) => name.endsWith('.json')).sort();

console.log('=== 游标扇出验证：声明式场景分析 ===\n');
for (const fileName of scenarioFiles) {
  const input = JSON.parse(await readFile(path.join(scenarioDirectory, fileName), 'utf8'));
  const report = analyzeScenario(input);
  console.log(`[${fileName}] ${report.name}`);
  console.log(`  正确合并顺序: ${report.mergeOrder.join(' -> ')}`);
  console.log(
    `  朴素故障输出: ${report.naive.emittedOrder.join(' -> ')}`,
  );
  console.log(
    `  重复行: ${report.duplicates.map((item) => `${item.id}x${item.count}`).join(', ') || '无'} | ` +
      `漏行: ${report.summary.missingRows} | 恢复动作: ${report.summary.recoveryActions}`,
  );
  console.log(
    `  不变量: recoveredSorted=${report.invariants.recoveredSorted} ` +
      `recoveredUnique=${report.invariants.recoveredUnique} ` +
      `recoveredComplete=${report.invariants.recoveredComplete} ` +
      `naiveSorted=${report.invariants.naiveSorted} naiveUnique=${report.invariants.naiveUnique}\n`,
  );
}

console.log('=== 游标扇出验证：运行时故障注入 (内存分片) ===\n');

const timeoutInput = JSON.parse(
  await readFile(path.join(scenarioDirectory, 'timeout-reconnect.json'), 'utf8'),
);

// 1) JSON scenario -> MockShard fault script -> reconciled coordinator.
const runtimeEvents = [];
const timeoutShards = buildMockShards(timeoutInput);
const timeoutResult = await new FanoutCoordinator(timeoutShards, {
  sortKey: timeoutInput.sortKey,
  onEvent: (event) => runtimeEvents.push(event),
}).run();

assert.equal(timeoutResult.status, 'completed');
assert.deepEqual(timeoutResult.rows.map((row) => row.id), expectedTimeoutOrder);
assert.equal(new Set(timeoutResult.rows.map((row) => row.id)).size, timeoutResult.rows.length);
assert.ok(isSortedByTotalOrder(timeoutResult.rows, 'ts'));
assert.ok(runtimeEvents.some((event) => event.type === 'cursor-timeout'));
assert.ok(
  runtimeEvents.some(
    (event) => event.type === 'recovery-action' && event.code === 'SEEK_TO_CHECKPOINT',
  ),
);
console.log('PASS 超时+旧位置重连: 协调器恢复后顺序正确且无重复');
console.log(`  事件链: ${runtimeEvents.map((event) => event.type).join(' -> ')}`);

// 2) Reconnect hands a stale replay batch directly: identity dedupe must skip a1/a2.
const replayShardA = new MockShard({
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
const replayShardB = new MockShard({
  id: 'shard-b',
  snapshot: 'snap-b-1',
  sortKey: 'ts',
  rows: timeoutInput.shards[1].rows,
});
const replayResult = await new FanoutCoordinator([replayShardA, replayShardB], {
  sortKey: 'ts',
}).run();
assert.equal(replayResult.status, 'completed');
assert.deepEqual(replayResult.rows.map((row) => row.id), expectedTimeoutOrder);
assert.deepEqual(
  replayResult.duplicates.map((item) => item.id).sort(),
  ['a1', 'a2'],
);
assert.ok(isSortedByTotalOrder(replayResult.rows, 'ts'));
console.log('PASS 重放批次去重: a1/a2 被识别为重复，a3 正常并入');

// 3) Shard restart with a new snapshot: key-boundary rebase, output stays sorted.
const restartA = new MockShard({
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
const restartB = new MockShard({
  id: 'shard-b',
  snapshot: 'snap-b-1',
  sortKey: 'ts',
  rows: [
    { id: 'b0', ts: 15, tie: 'b0' },
    { id: 'b1', ts: 35, tie: 'b1' },
  ],
});
const restartEvents = [];
const restartResult = await new FanoutCoordinator([restartA, restartB], {
  sortKey: 'ts',
  onEvent: (event) => restartEvents.push(event),
}).run();
assert.equal(restartResult.status, 'completed');
assert.deepEqual(restartResult.rows.map((row) => row.id), ['r0', 'b0', 'r2', 'b1', 'r3', 'r4']);
assert.ok(isSortedByTotalOrder(restartResult.rows, 'ts'));
assert.ok(restartEvents.some((event) => event.type === 'shard-restarted'));
assert.ok(
  restartResult.recoveries.some((recovery) => recovery.code === 'REBASE_SNAPSHOT'),
);
console.log('PASS 分片重启: 旧游标失效，按键边界重基后合并顺序正确');

// 4) Cancellation after 4 rows, then resume from per-shard checkpoints.
const cancelRowsA = Array.from({ length: 8 }, (_, index) => ({
  id: `ca${index}`,
  ts: 10 + index * 10,
  tie: `ca${index}`,
}));
const cancelRowsB = Array.from({ length: 8 }, (_, index) => ({
  id: `cb${index}`,
  ts: 15 + index * 10,
  tie: `cb${index}`,
}));
const cancelShards = [
  new MockShard({ id: 'shard-a', snapshot: 'snap-c', sortKey: 'ts', rows: cancelRowsA }),
  new MockShard({ id: 'shard-b', snapshot: 'snap-c', sortKey: 'ts', rows: cancelRowsB }),
];
const controller = new AbortController();
let emittedCount = 0;
const cancelledResult = await new FanoutCoordinator(cancelShards, {
  sortKey: 'ts',
  signal: controller.signal,
  onRow: () => {
    emittedCount += 1;
    if (emittedCount === 4) controller.abort();
  },
}).run();
assert.equal(cancelledResult.status, 'cancelled');
assert.equal(cancelledResult.rows.length, 4);
assert.ok(isSortedByTotalOrder(cancelledResult.rows, 'ts'));

const fullShards = [
  new MockShard({ id: 'shard-a', snapshot: 'snap-c', sortKey: 'ts', rows: cancelRowsA }),
  new MockShard({ id: 'shard-b', snapshot: 'snap-c', sortKey: 'ts', rows: cancelRowsB }),
];
const fullResult = await new FanoutCoordinator(fullShards, { sortKey: 'ts' }).run();
const resumedResult = await new FanoutCoordinator(cancelShards, {
  sortKey: 'ts',
  initialCursors: checkpointCursorMap(cancelledResult),
}).run();
const combinedIds = [
  ...cancelledResult.rows.map((row) => row.id),
  ...resumedResult.rows.map((row) => row.id),
];
assert.deepEqual(combinedIds, fullResult.rows.map((row) => row.id));
assert.equal(new Set(combinedIds).size, combinedIds.length);
console.log('PASS 取消与恢复: 4 行部分结果保留，检查点续跑拼接为完整有序结果');

console.log('\n===  canonical 场景文本报告  ===\n');
const timeoutReport = analyzeScenario(timeoutInput);
console.log(renderTextReport(timeoutReport, 'scenarios/timeout-reconnect.json'));

console.log('\n全部运行时验证断言通过。');
