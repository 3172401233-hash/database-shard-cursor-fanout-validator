function formatKey(value) {
  if (value === undefined || value === null) return String(value);
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function shortCursor(cursor, maxLength = 56) {
  if (!cursor) return '(无)';
  return cursor.length > maxLength ? `${cursor.slice(0, maxLength)}…` : cursor;
}

function formatOrder(details, markedIds = new Set(), violationIndexes = new Set()) {
  return details
    .map((item, index) => {
      const marks = [];
      if (markedIds.has(item.id)) marks.push('DUP');
      if (violationIndexes.has(index)) marks.push('MISORDER');
      const mark = marks.length > 0 ? ` [${marks.join(',')}]` : '';
      return `${String(index).padStart(2, '0')} ${item.id}(${item.shard}, key=${formatKey(item.key)})${mark}`;
    })
    .join('\n');
}

export function renderTextReport(report, sourceLabel = '') {
  const lines = [];
  const line = (text = '') => lines.push(text);

  line('=== 分片游标扇出验证报告 (cursor fan-out validator) ===');
  if (sourceLabel) line(`输入场景: ${sourceLabel}`);
  line(
    `场景: ${report.name} | 排序键: ${report.sortKey} (${report.direction}) | 分片数: ${report.shardCount} | 有效行: ${report.rowCount}`,
  );
  line('说明: 全部为内存模拟，不连接任何数据库或网络服务。');
  line();

  line('--- 1. 每个分片应继续的位置 ---');
  for (const shard of report.shards) {
    line(
      `[${shard.id}] 快照 ${shard.snapshot} -> ${shard.effectiveSnapshot}${
        shard.restarts.length > 0 ? ` (重启 ${shard.restarts.length} 次)` : ''
      }`,
    );
    line(
      `  输入 cursor: ${shortCursor(shard.inputCursor)} (cursorOffset=${shard.inputCursorOffset ?? '?'})`,
    );
    line(
      `  已读取 readRows=${shard.readRows.length} 行, 已合并 deliveredRows=${shard.deliveredRows.length} 行, read 前缀匹配=${shard.readPrefixMatches}`,
    );
    line(`  检查点 offset=${shard.checkpointOffset} | 建议继续 offset=${shard.resumeOffset}`);
    line(`  恢复 cursor: ${shard.resumeCursor}`);
    if (shard.boundary) {
      line(`  键边界: id=${shard.boundary.id} key=${formatKey(shard.boundary.key)} tie=${shard.boundary.tie}`);
    }
    for (const stale of shard.staleReconnects) {
      line(
        `  重连事件#${stale.eventIndex}: 返回 offset=${stale.returnedOffset ?? '?'}${
          stale.rewound ? ' [旧位置回退]' : ''
        } 重放 ${stale.replayedIds.length} 行, 与已合并重叠=[${stale.overlapDelivered.join(',') || '无'}]`,
      );
    }
    if (shard.aheadGapIds.length > 0) {
      line(`  警告: 输入 cursor 超前, 若直接采用将跳过: [${shard.aheadGapIds.join(', ')}]`);
    }
  }
  line();

  line('--- 2. 恢复后的正确合并顺序 (全量) ---');
  line(formatOrder(report.mergeOrderDetails));
  line(`  待合并 (排除已 delivered): ${report.pendingOrder.join(' -> ') || '(无)'}`);
  line();

  line('--- 3. 朴素故障协调器的实际输出投影 (无去重/无顺序守卫) ---');
  const dupIds = new Set(report.naive.duplicates.map((item) => item.id));
  const violationIndexes = new Set(report.naive.orderViolations.map((item) => item.index));
  const naiveDetails = report.naive.emittedOrder.map((id, index) => {
    const detail = report.mergeOrderDetails.find((item) => item.id === id);
    return { id, shard: detail?.shard ?? '?', key: detail?.key ?? '?' };
  });
  line(formatOrder(naiveDetails, dupIds, violationIndexes));
  line(
    `  朴素顺序: ${report.naive.emittedOrder.join(' -> ')}`,
  );
  line();

  line('--- 4. 重复行 ---');
  if (report.duplicates.length === 0) {
    line('  无');
  } else {
    for (const duplicate of report.duplicates) {
      line(
        `  ${duplicate.id} @ ${duplicate.shard} (key=${formatKey(duplicate.key)}) 出现 ${duplicate.count} 次, 来源: ${duplicate.sources
          .map((source) => source.source)
          .join(' + ')}`,
      );
    }
  }
  line();

  line('--- 5. 漏行 / 快照差异 ---');
  const gaps = report.missing.filter((item) => item.severity === 'gap');
  const infos = report.missing.filter((item) => item.severity === 'info');
  if (report.missing.length === 0) {
    line('  无');
  } else {
    for (const item of gaps) {
      line(`  [GAP] ${item.id} @ ${item.shard} (key=${formatKey(item.key)}) 原因: ${item.reason}`);
      line(`        ${item.detail}`);
    }
    for (const item of infos) {
      line(`  [INFO] ${item.id} @ ${item.shard} (key=${formatKey(item.key)}) 原因: ${item.reason}`);
    }
  }
  line();

  line('--- 6. 恢复动作 ---');
  if (report.recoveryActions.length === 0) {
    line('  无需恢复动作');
  } else {
    for (const action of report.recoveryActions) {
      const target = action.to ? ` -> ${shortCursor(action.to, 48)}` : '';
      line(`  ${String(action.seq).padStart(2, '0')}. [${action.code}] ${action.shard ?? '-'}${target}`);
      line(`      ${action.message}`);
    }
  }
  line();

  line('--- 7. 不变量校验 ---');
  const invariantRows = [
    ['恢复后有序 (total order)', report.invariants.recoveredSorted],
    ['恢复后无重复 ID', report.invariants.recoveredUnique],
    ['恢复后无漏行 (相对权威快照)', report.invariants.recoveredComplete],
    ['朴素输出有序', report.invariants.naiveSorted],
    ['朴素输出无重复', report.invariants.naiveUnique],
  ];
  for (const [name, passed] of invariantRows) {
    line(`  ${passed ? 'PASS' : 'FAIL'}  ${name}`);
  }
  line();
  line(
    `汇总: 重复行 ${report.summary.duplicateRows}, 漏行 ${report.summary.missingRows}, 恢复动作 ${report.summary.recoveryActions}`,
  );
  return lines.join('\n');
}
