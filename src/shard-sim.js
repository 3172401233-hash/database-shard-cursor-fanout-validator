import { compareRows, cursorAt, decodeCursor, sortRows } from './order.js';
import { CursorTimeoutError, CursorInvalidError, ShardRestartedError } from './errors.js';

const tick = () => new Promise((resolve) => setImmediate(resolve));

function wait(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new Error('aborted'));
      return;
    }
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);
    const onAbort = () => {
      cleanup();
      reject(signal.reason ?? new Error('aborted'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    function cleanup() {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
    }
  });
}

function normalizeRow(row, shardId) {
  return { ...row, shard: row.shard ?? shardId };
}

/**
 * In-memory shard used by the validator. It never opens a socket or database
 * connection: rows live in a sorted array and cursors are encoded positions.
 *
 * Fault scripts are plain objects:
 *   { phase: 'fetch', call: 4, type: 'timeout', delay?: number }
 *   { phase: 'fetch', call: 2, type: 'restart', newSnapshot, rows }
 *   { phase: 'fetch', call: 1, type: 'invalid-cursor' }
 *   { phase: 'reconnect', type: 'stale-rewind', offset: 1, snapshot?, replayIds? }
 */
export class MockShard {
  constructor(options = {}) {
    this.id = options.id;
    this.sortKey = options.sortKey ?? 'key';
    this.direction = options.direction ?? 'asc';
    this.snapshot = options.snapshot ?? 'snapshot-0';
    this.rows = sortRows(options.rows ?? [], this.sortKey, this.direction).map((row) =>
      normalizeRow(row, this.id),
    );
    this.faults = options.faults ?? [];
    this.delay = options.delay ?? 0;
    this.generation = 0;
    this.fetchCalls = 0;
    this.reconnectCalls = 0;
    this.restartCount = 0;
    this.callLog = [];
  }

  record(entry) {
    this.callLog.push({ seq: this.callLog.length + 1, ...entry });
  }

  findFault(phase, call) {
    return this.faults.find(
      (fault) => fault.phase === phase && (fault.call === undefined || fault.call === call),
    );
  }

  initialCursor() {
    return cursorAt(this.id, this.snapshot, 0);
  }

  async fetch(cursorToken, options = {}) {
    const { signal = null, limit = 1 } = options;
    this.fetchCalls += 1;
    const call = this.fetchCalls;
    this.record({ kind: 'fetch', call, cursor: cursorToken ?? null });

    if (signal?.aborted) throw signal.reason ?? new Error('aborted');

    const fault = this.findFault('fetch', call);
    if (fault?.type === 'timeout') {
      if (fault.delay) await wait(fault.delay, signal);
      else await tick();
      if (signal?.aborted) throw signal.reason ?? new Error('aborted');
      this.record({ kind: 'fault-timeout', call });
      throw new CursorTimeoutError({
        shard: this.id,
        call,
        cursor: cursorToken,
        timeoutMs: fault.delay ?? 0,
      });
    }
    if (fault?.type === 'restart') {
      this.restart({ snapshot: fault.newSnapshot ?? fault.snapshot, rows: fault.rows ?? [] });
      this.record({ kind: 'fault-restart', call, snapshot: this.snapshot });
      throw new ShardRestartedError({ shard: this.id, call, currentSnapshot: this.snapshot });
    }
    if (fault?.type === 'invalid-cursor') {
      throw new CursorInvalidError({ shard: this.id, call, cursor: cursorToken });
    }

    const position = decodeCursor(cursorToken) ?? {};
    const offset = Number.isInteger(position.offset) ? position.offset : 0;
    if (position.snapshot && position.snapshot !== this.snapshot) {
      this.record({
        kind: 'cursor-snapshot-mismatch',
        call,
        cursorSnapshot: position.snapshot,
        currentSnapshot: this.snapshot,
      });
      throw new ShardRestartedError({
        shard: this.id,
        call,
        cursorSnapshot: position.snapshot,
        currentSnapshot: this.snapshot,
      });
    }

    if (this.delay) await wait(this.delay, signal);

    const slice = this.rows.slice(offset, offset + limit).map((row) => ({ ...row }));
    const nextOffset = offset + slice.length;
    const nextCursor = cursorAt(this.id, this.snapshot, nextOffset);
    const response = {
      rows: slice,
      cursor: cursorToken,
      nextCursor,
      snapshot: this.snapshot,
      offset,
      nextOffset,
      eof: nextOffset >= this.rows.length,
    };
    this.record({ kind: 'fetch-ok', call, offset, count: slice.length, nextOffset });
    return response;
  }

  async reconnect(options = {}) {
    const { signal = null, resumeCursor = null } = options;
    this.reconnectCalls += 1;
    this.record({ kind: 'reconnect', call: this.reconnectCalls, resumeCursor });
    if (signal?.aborted) throw signal.reason ?? new Error('aborted');
    await tick();

    const stale = this.faults.find(
      (fault) => fault.phase === 'reconnect' && fault.type === 'stale-rewind',
    );
    if (stale) {
      const snapshot = stale.snapshot ?? this.snapshot;
      const offset = stale.offset ?? 0;
      const cursor = cursorAt(this.id, snapshot, offset);
      let rows;
      let nextCursor;
      if (Array.isArray(stale.replayIds)) {
        const idSet = new Set(stale.replayIds);
        rows = this.rows.filter((row) => idSet.has(row.id)).map((row) => ({ ...row }));
        nextCursor = cursorAt(this.id, snapshot, offset + rows.length);
      } else if (Array.isArray(stale.rows)) {
        rows = sortRows(stale.rows, this.sortKey, this.direction).map((row) =>
          normalizeRow(row, this.id),
        );
        nextCursor = cursorAt(this.id, snapshot, offset + rows.length);
      }
      this.record({ kind: 'reconnect-stale', offset, snapshot, replayCount: rows?.length ?? 0 });
      return {
        cursor,
        snapshot,
        stale: true,
        reason: 'stale-rewind',
        rows,
        nextCursor,
        startOffset: offset,
      };
    }

    const position = decodeCursor(resumeCursor) ?? {};
    const offset =
      position.snapshot === this.snapshot && Number.isInteger(position.offset) ? position.offset : 0;
    const cursor = cursorAt(this.id, this.snapshot, offset);
    this.record({ kind: 'reconnect-resume', offset });
    return { cursor, snapshot: this.snapshot, stale: false };
  }

  restart({ snapshot, rows = [] } = {}) {
    this.generation += 1;
    this.restartCount += 1;
    if (snapshot) this.snapshot = snapshot;
    this.rows = sortRows(rows, this.sortKey, this.direction).map((row) => normalizeRow(row, this.id));
    this.record({
      kind: 'restart',
      generation: this.generation,
      snapshot: this.snapshot,
      rowCount: this.rows.length,
    });
    return this;
  }

  /** First row strictly after the total-order boundary (key, tie, id). */
  seekAfter(boundary) {
    const boundaryRow = {
      id: boundary.id,
      tie: boundary.tie ?? boundary.id,
      shard: boundary.shard ?? this.id,
    };
    if (boundary.key !== undefined) {
      if (this.sortKey.includes('.')) {
        const parts = this.sortKey.split('.');
        let target = boundaryRow;
        for (const segment of parts.slice(0, -1)) {
          target[segment] ??= {};
          target = target[segment];
        }
        target[parts[parts.length - 1]] = boundary.key;
      } else {
        boundaryRow[this.sortKey] = boundary.key;
      }
    } else {
      Object.assign(boundaryRow, boundary);
    }
    let offset = this.rows.findIndex((row) =>
      compareRows(row, boundaryRow, this.sortKey, this.direction) > 0,
    );
    if (offset === -1) offset = this.rows.length;
    return {
      cursor: cursorAt(this.id, this.snapshot, offset),
      snapshot: this.snapshot,
      offset,
      eof: offset >= this.rows.length,
    };
  }
}
