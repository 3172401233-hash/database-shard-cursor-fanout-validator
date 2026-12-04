import { compareRows, cursorAt, decodeCursor, getSortKey, sortRows } from './order.js';

function asRow(raw, shardId, index) {
  const id = raw.id ?? raw._id ?? `${shardId}-row-${index}`;
  return { ...raw, id: String(id), shard: raw.shard ?? shardId };
}

function normalizeShard(raw, index) {
  if (!raw || typeof raw !== 'object') {
    throw new TypeError(`shards[${index}] must be an object`);
  }
  const id = String(raw.id ?? raw.shard ?? `shard-${index}`);
  const originalRows = (raw.rows ?? []).map((row, rowIndex) => asRow(row, id, rowIndex));
  const events = (Array.isArray(raw.events) ? raw.events : []).map((event, eventIndex) => ({
    ...event,
    index: eventIndex,
  }));

  const restartSpecs = [];
  if (raw.restart) {
    restartSpecs.push({
      snapshot: raw.restart.newSnapshot ?? raw.restart.snapshot,
      rows: raw.restart.rows,
    });
  }
  for (const event of events) {
    if (event.type === 'restart') {
      restartSpecs.push({ snapshot: event.newSnapshot ?? event.snapshot, rows: event.rows });
    }
  }

  let effectiveSnapshot = raw.snapshot ?? 'snapshot-0';
  let effectiveRows = originalRows;
  const restarts = [];
  for (const spec of restartSpecs) {
    const snapshot = spec.snapshot ?? effectiveSnapshot;
    const rows = Array.isArray(spec.rows)
      ? spec.rows.map((row, rowIndex) => asRow(row, id, rowIndex))
      : null;
    restarts.push({ snapshot, rowCount: rows?.length ?? effectiveRows.length });
    effectiveSnapshot = snapshot;
    if (rows) effectiveRows = rows;
  }

  const cursorOffset = Number.isInteger(raw.cursorOffset)
    ? raw.cursorOffset
    : (decodeCursor(raw.cursor)?.offset ?? null);

  return {
    id,
    snapshot: raw.snapshot ?? 'snapshot-0',
    cursor: raw.cursor ?? null,
    cursorOffset,
    originalRows,
    effectiveRows,
    effectiveSnapshot,
    restarts,
    readRows: (raw.readRows ?? []).map(String),
    deliveredRows: (raw.deliveredRows ?? raw.readRows ?? []).map(String),
    events,
  };
}

export function normalizeScenario(input) {
  if (!input || typeof input !== 'object') {
    throw new TypeError('scenario input must be a JSON object');
  }
  const sortKey = input.sortKey ?? 'key';
  const direction = input.direction === 'desc' ? 'desc' : 'asc';
  const shards = (Array.isArray(input.shards) ? input.shards : []).map((raw, index) =>
    normalizeShard(raw, index),
  );
  if (shards.length === 0) throw new Error('scenario must contain at least one shard');
  return { name: input.name ?? 'unnamed-scenario', sortKey, direction, shards };
}

function analyzeShard(shard, sortKey, direction) {
  const sortedOriginal = sortRows(shard.originalRows, sortKey, direction);
  const sortedEffective = sortRows(shard.effectiveRows, sortKey, direction);
  const originalIndex = new Map(sortedOriginal.map((row, index) => [row.id, index]));

  const readOffset = shard.readRows.length;
  const readPrefixMatches = shard.readRows.every(
    (id, index) => sortedOriginal[index]?.id === id,
  );
  const lastDeliveredId = shard.deliveredRows[shard.deliveredRows.length - 1] ?? null;
  const deliveredOffset =
    lastDeliveredId && originalIndex.has(lastDeliveredId)
      ? originalIndex.get(lastDeliveredId) + 1
      : 0;

  let resumeOffset;
  let boundary = null;
  if (shard.restarts.length > 0 && lastDeliveredId) {
    const deliveredRow =
      shard.originalRows.find((row) => row.id === lastDeliveredId) ??
      sortedOriginal[deliveredOffset - 1];
    if (deliveredRow) {
      boundary = {
        id: deliveredRow.id,
        key: getSortKey(deliveredRow, sortKey),
        tie: deliveredRow.tie ?? deliveredRow.id,
        shard: shard.id,
      };
      const boundaryRow = { ...deliveredRow, shard: shard.id };
      resumeOffset = sortedEffective.findIndex((row) =>
        compareRows(row, boundaryRow, sortKey, direction) > 0,
      );
      if (resumeOffset === -1) resumeOffset = sortedEffective.length;
    } else {
      resumeOffset = 0;
    }
  } else {
    resumeOffset = readOffset;
  }

  const resumeCursor = cursorAt(shard.id, shard.effectiveSnapshot, resumeOffset);

  const staleReconnects = shard.events
    .filter((event) => event.type === 'reconnect' || event.returnsCursor || event.returnsOffset != null)
    .map((event) => {
      const returnedOffset = Number.isInteger(event.returnsOffset)
        ? event.returnsOffset
        : (decodeCursor(event.returnsCursor)?.offset ?? null);
      const replayedIds = (event.replayedRows ?? []).map(String);
      const deliveredSet = new Set(shard.deliveredRows);
      const readSet = new Set(shard.readRows);
      const overlapDelivered = replayedIds.filter((id) => deliveredSet.has(id));
      const overlapRead = replayedIds.filter((id) => readSet.has(id));
      const rewound = returnedOffset != null && returnedOffset < resumeOffset;
      return {
        eventIndex: event.index,
        type: event.type,
        returnedCursor: event.returnsCursor ?? null,
        returnedOffset,
        replayedIds,
        overlapDelivered,
        overlapRead,
        rewound,
        stale: Boolean(event.stale || rewound || overlapDelivered.length > 0),
      };
    });

  const aheadGapIds = [];
  if (shard.cursorOffset != null && shard.cursorOffset > resumeOffset && shard.restarts.length === 0) {
    const upper = Math.min(shard.cursorOffset, sortedEffective.length);
    for (let offset = resumeOffset; offset < upper; offset += 1) {
      aheadGapIds.push(sortedEffective[offset].id);
    }
  }

  return {
    id: shard.id,
    snapshot: shard.snapshot,
    effectiveSnapshot: shard.effectiveSnapshot,
    restarts: shard.restarts,
    inputCursor: shard.cursor,
    inputCursorOffset: shard.cursorOffset,
    rowCount: sortedEffective.length,
    readRows: shard.readRows,
    deliveredRows: shard.deliveredRows,
    readOffset,
    deliveredOffset,
    readPrefixMatches,
    continueOffset: resumeOffset,
    checkpointOffset: deliveredOffset,
    resumeOffset,
    resumeCursor,
    boundary,
    staleReconnects,
    aheadGapIds,
    effectiveRows: sortedEffective,
  };
}

function collectDuplicates(scenario, reports) {
  const duplicates = [];
  for (const shard of scenario.shards) {
    const report = reports.find((item) => item.id === shard.id);
    const occurrences = new Map();
    const addOccurrence = (id, source) => {
      if (!occurrences.has(id)) occurrences.set(id, []);
      occurrences.get(id).push(source);
    };
    shard.readRows.forEach((id, index) => {
      addOccurrence(id, { source: 'initial-read', index });
    });
    for (const event of shard.events) {
      for (const [index, id] of (event.replayedRows ?? []).entries()) {
        addOccurrence(String(id), {
          source: `event#${event.index}:${event.type}`,
          eventIndex: event.index,
          index,
          returnedOffset: event.returnsOffset ?? null,
        });
      }
    }
    const rowById = new Map(report.effectiveRows.map((row) => [row.id, row]));
    for (const [id, sources] of occurrences) {
      if (sources.length > 1) {
        const row = rowById.get(id) ?? shard.originalRows.find((item) => item.id === id);
        duplicates.push({
          id,
          shard: shard.id,
          key: row ? getSortKey(row, scenario.sortKey) : null,
          count: sources.length,
          sources,
        });
      }
    }
  }
  return duplicates.sort(
    (left, right) => left.shard.localeCompare(right.shard) || left.id.localeCompare(right.id),
  );
}

function collectMissing(scenario, reports) {
  const missing = [];
  for (const shard of scenario.shards) {
    const report = reports.find((item) => item.id === shard.id);
    const originalIds = new Set(shard.originalRows.map((row) => row.id));
    const effectiveIds = new Set(shard.effectiveRows.map((row) => row.id));

    if (shard.restarts.length > 0) {
      for (const row of shard.originalRows) {
        if (!effectiveIds.has(row.id)) {
          missing.push({
            id: row.id,
            shard: shard.id,
            key: getSortKey(row, scenario.sortKey),
            reason: 'dropped-in-restart-snapshot',
            severity: 'gap',
            detail: `row exists in pinned snapshot ${shard.snapshot} but is absent after restart to ${shard.effectiveSnapshot}`,
          });
        }
      }
      for (const row of shard.effectiveRows) {
        if (!originalIds.has(row.id)) {
          missing.push({
            id: row.id,
            shard: shard.id,
            key: getSortKey(row, scenario.sortKey),
            reason: 'added-in-restart-snapshot',
            severity: 'info',
            detail: `new row visible after restart to ${shard.effectiveSnapshot}`,
          });
        }
      }
    }

    for (const id of report.aheadGapIds) {
      const row = report.effectiveRows.find((item) => item.id === id);
      missing.push({
        id,
        shard: shard.id,
        key: row ? getSortKey(row, scenario.sortKey) : null,
        reason: 'skipped-by-ahead-cursor',
        severity: 'gap',
        detail: `input cursor offset ${shard.cursorOffset} is ahead of the read boundary ${report.resumeOffset}`,
      });
    }
  }
  return missing;
}

function buildRecoveryActions(scenario, reports, duplicates, missing) {
  const actions = [];
  const push = (action) => actions.push({ seq: actions.length + 1, ...action });

  for (const shard of scenario.shards) {
    const report = reports.find((item) => item.id === shard.id);

    for (const event of shard.events) {
      if (event.type === 'timeout') {
        push({
          shard: shard.id,
          eventIndex: event.index,
          code: 'REOPEN_CURSOR',
          severity: 'warning',
          message: `分片游标超时，使用最后确认检查点重新打开游标`,
          from: shard.cursor ?? null,
          to: report.resumeCursor,
        });
      }
    }

    for (const stale of report.staleReconnects) {
      if (stale.overlapDelivered.length > 0) {
        push({
          shard: shard.id,
          eventIndex: stale.eventIndex,
          code: 'DEDUPE_REPLAY',
          severity: 'warning',
          rows: stale.overlapDelivered,
          message: `重连批次重放了 ${stale.overlapDelivered.length} 个已合并行，按行 ID 幂等去重`,
        });
      }
      if (stale.rewound) {
        push({
          shard: shard.id,
          eventIndex: stale.eventIndex,
          code: 'SEEK_TO_CHECKPOINT',
          severity: 'error',
          message: `重连返回旧位置 offset=${stale.returnedOffset}，落后于检查点 offset=${report.resumeOffset}，必须前跳恢复`,
          from: stale.returnedCursor,
          to: report.resumeCursor,
          returnedOffset: stale.returnedOffset,
          resumeOffset: report.resumeOffset,
        });
      }
    }

    if (shard.restarts.length > 0) {
      push({
        shard: shard.id,
        code: 'REBASE_SNAPSHOT',
        severity: 'error',
        message: `分片重启后快照 ${shard.snapshot} -> ${shard.effectiveSnapshot}，旧游标失效，按排序键边界重建游标`,
        from: shard.snapshot,
        to: report.resumeCursor,
        snapshot: shard.effectiveSnapshot,
        boundary: report.boundary,
      });
    }

    const gaps = missing.filter(
      (item) => item.shard === shard.id && item.severity === 'gap',
    );
    if (gaps.length > 0) {
      push({
        shard: shard.id,
        code: 'REPAIR_GAP',
        severity: 'error',
        rows: gaps.map((item) => item.id),
        reasons: gaps.map((item) => item.reason),
        message: `检测到 ${gaps.length} 个漏行，需重新扫描分片/从副本恢复并核对差异`,
      });
    }

    if (report.aheadGapIds.length > 0) {
      push({
        shard: shard.id,
        code: 'SEEK_TO_CHECKPOINT',
        severity: 'error',
        message: `游标位置超前于已读取行，回退到读取边界 offset=${report.resumeOffset} 避免漏行`,
        from: shard.cursor ?? null,
        to: report.resumeCursor,
      });
    }
  }

  if (duplicates.length > 0 && !actions.some((action) => action.code === 'DEDUPE_REPLAY')) {
    push({
      shard: null,
      code: 'DEDUPE_REPLAY',
      severity: 'warning',
      rows: duplicates.map((item) => item.id),
      message: `合并层按全局行 ID 去重 ${duplicates.length} 个重复行`,
    });
  }

  return actions;
}

function simulateNaive(scenario, sortKey, direction) {
  const rowLookup = new Map();
  for (const shard of scenario.shards) {
    for (const row of [...shard.originalRows, ...shard.effectiveRows]) {
      if (!rowLookup.has(row.id)) rowLookup.set(row.id, row);
    }
  }

  const emittedOrder = [];

  // Phase 1: the naive coordinator merges every initial read batch and keeps
  // emitting while a stalled shard is reconnecting (no barrier).
  const initialRows = scenario.shards.flatMap((shard) =>
    shard.readRows
      .map((id) => rowLookup.get(id))
      .filter(Boolean)
      .map((row) => ({ ...row, shard: row.shard ?? shard.id })),
  );
  emittedOrder.push(...sortRows(initialRows, sortKey, direction).map((row) => row.id));

  // Phase 2: stale reconnect batches arrive late and are appended as fresh
  // streams without identity dedupe or an ordering guard.
  for (const shard of scenario.shards) {
    for (const event of shard.events) {
      if (event.type === 'reconnect' && Array.isArray(event.replayedRows)) {
        for (const id of event.replayedRows.map(String)) {
          if (rowLookup.has(id)) emittedOrder.push(id);
        }
      }
    }
  }

  const counts = new Map();
  for (const id of emittedOrder) counts.set(id, (counts.get(id) ?? 0) + 1);
  const duplicates = [...counts.entries()]
    .filter(([, count]) => count > 1)
    .map(([id, count]) => ({
      id,
      count,
      positions: emittedOrder.map((value, index) => (value === id ? index : -1)).filter((index) => index >= 0),
    }));

  const orderViolations = [];
  let maxRow = null;
  emittedOrder.forEach((id, index) => {
    const row = rowLookup.get(id);
    if (!row) return;
    if (maxRow && compareRows(row, maxRow, sortKey, direction) < 0) {
      orderViolations.push({
        index,
        id,
        key: getSortKey(row, sortKey),
        maxRowId: maxRow.id,
        maxKey: getSortKey(maxRow, sortKey),
      });
    }
    if (!maxRow || compareRows(row, maxRow, sortKey, direction) > 0) maxRow = row;
  });

  return { emittedOrder, duplicates, orderViolations };
}

export function analyzeScenario(input) {
  const scenario = normalizeScenario(input);
  const reports = scenario.shards.map((shard) =>
    analyzeShard(shard, scenario.sortKey, scenario.direction),
  );

  const effectiveRows = reports.flatMap((report) => report.effectiveRows);
  const ordered = sortRows(effectiveRows, scenario.sortKey, scenario.direction);
  const mergeOrder = ordered.map((row) => row.id);
  const deliveredIds = new Set(scenario.shards.flatMap((shard) => shard.deliveredRows));
  const pendingOrder = mergeOrder.filter((id) => !deliveredIds.has(id));

  const duplicates = collectDuplicates(scenario, reports);
  const missing = collectMissing(scenario, reports);
  const recoveryActions = buildRecoveryActions(scenario, reports, duplicates, missing);
  const naive = simulateNaive(scenario, scenario.sortKey, scenario.direction);

  const invariants = {
    recoveredSorted: ordered.every(
      (row, index) => index === 0 || compareRows(ordered[index - 1], row, scenario.sortKey, scenario.direction) <= 0,
    ),
    recoveredUnique: new Set(mergeOrder).size === mergeOrder.length,
    recoveredComplete: !missing.some((item) => item.severity === 'gap'),
    naiveSorted: naive.orderViolations.length === 0,
    naiveUnique: naive.duplicates.length === 0,
  };

  return {
    name: scenario.name,
    sortKey: scenario.sortKey,
    direction: scenario.direction,
    shardCount: scenario.shards.length,
    rowCount: effectiveRows.length,
    mergeOrder,
    pendingOrder,
    mergeOrderDetails: ordered.map((row, index) => ({
      mergeSeq: index,
      id: row.id,
      shard: row.shard,
      key: getSortKey(row, scenario.sortKey),
    })),
    shards: reports,
    duplicates,
    missing,
    recoveryActions,
    naive,
    invariants,
    summary: {
      shards: scenario.shards.length,
      rows: effectiveRows.length,
      delivered: deliveredIds.size,
      pending: pendingOrder.length,
      duplicateRows: duplicates.length,
      missingRows: missing.filter((item) => item.severity === 'gap').length,
      recoveryActions: recoveryActions.length,
    },
  };
}
