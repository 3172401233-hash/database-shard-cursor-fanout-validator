import { compareRows, decodeCursor, getSortKey } from './order.js';
import { isAbortLike } from './errors.js';

class ShardState {
  constructor(source, initialCursor) {
    this.source = source;
    this.id = source.id;
    this.cursor = initialCursor ?? source.initialCursor?.() ?? null;
    this.pinnedSnapshot = source.snapshot ?? null;
    this.queue = [];
    this.eof = false;
    this.status = 'open';
    this.checkpoint = null;
    this.timeouts = 0;
    this.restarts = 0;
    this.recoveryAttempts = 0;
  }

  summary() {
    return {
      shard: this.id,
      status: this.status,
      eof: this.eof,
      queued: this.queue.length,
      cursor: this.cursor,
      checkpoint: this.checkpoint ? { ...this.checkpoint } : null,
      timeouts: this.timeouts,
      restarts: this.restarts,
    };
  }
}

/**
 * Fan-out cursor coordinator.
 *
 * Correct (default) mode invariants:
 *  - output is a total-order sorted prefix because the global minimum head is
 *    always selected after every shard head is refilled/reconciled;
 *  - every emitted row id is unique (identity dedupe);
 *  - a reconnect cursor behind the last merged checkpoint is never trusted;
 *  - restart/snapshot changes invalidate cursors and trigger key-boundary seek;
 *  - AbortSignal stops the run and per-shard checkpoints allow resume.
 */
export class FanoutCoordinator {
  constructor(shards, options = {}) {
    if (!Array.isArray(shards) || shards.length === 0) {
      throw new Error('FanoutCoordinator requires at least one shard source');
    }
    this.shards = shards;
    this.sortKey = options.sortKey ?? 'key';
    this.direction = options.direction ?? 'asc';
    this.signal = options.signal ?? null;
    this.onEvent = options.onEvent ?? (() => {});
    this.onRow = options.onRow ?? (() => {});
    this.batchSize = options.batchSize ?? 1;
    this.mode = options.mode === 'naive' ? 'naive' : 'reconcile';
    this.maxRecoveryAttempts = options.maxRecoveryAttempts ?? 12;
    this.initialCursors =
      options.initialCursors instanceof Map
        ? options.initialCursors
        : new Map(Object.entries(options.initialCursors ?? {}));
  }

  async run() {
    const states = this.shards.map((source) => new ShardState(source, this.initialCursors.get(source.id)));
    const result = {
      status: 'completed',
      mode: this.mode,
      sortKey: this.sortKey,
      direction: this.direction,
      rows: [],
      events: [],
      duplicates: [],
      misorders: [],
      recoveries: [],
      checkpoints: [],
      shards: states.map((state) => state.summary()),
    };
    const seen = new Map();
    let lastEmitted = null;

    const emitEvent = (type, payload = {}) => {
      const event = { seq: result.events.length + 1, type, ...payload };
      result.events.push(event);
      this.onEvent(event);
      return event;
    };

    const throwIfAborted = () => {
      if (this.signal?.aborted) throw this.signal.reason ?? new Error('aborted');
    };

    const snapshotCheckpoints = () => {
      result.checkpoints = states.map((state) => ({
        shard: state.id,
        cursor: state.checkpoint?.cursor ?? state.cursor,
        offset: state.checkpoint?.offset ?? null,
        rowId: state.checkpoint?.rowId ?? null,
      }));
    };

    const ingestRows = (state, rows, meta = {}) => {
      rows.forEach((row, index) => {
        row.shard = state.id;
        row._nextCursor = meta.nextCursor ?? state.cursor;
        row._offset = meta.offset !== undefined ? meta.offset + index : undefined;
        state.queue.push(row);
      });
    };

    const recordRecovery = (entry) => {
      const recovery = { seq: result.recoveries.length + 1, ...entry };
      result.recoveries.push(recovery);
      emitEvent('recovery-action', recovery);
      return recovery;
    };

    const handleTimeout = async (state, error) => {
      state.timeouts += 1;
      state.recoveryAttempts += 1;
      state.status = 'recovering';
      emitEvent('cursor-timeout', {
        shard: state.id,
        attempt: state.timeouts,
        cursor: state.cursor,
        errorCode: error.code,
      });

      const reconnect =
        (await state.source.reconnect?.({
          signal: this.signal,
          resumeCursor: state.checkpoint?.cursor ?? state.cursor,
        })) ?? { cursor: state.cursor, snapshot: state.pinnedSnapshot, stale: false };

      emitEvent('reconnected', {
        shard: state.id,
        returnedCursor: reconnect.cursor,
        snapshot: reconnect.snapshot ?? null,
        stale: Boolean(reconnect.stale),
      });

      if (this.mode === 'naive') {
        state.cursor = reconnect.cursor;
        if (reconnect.snapshot) state.pinnedSnapshot = reconnect.snapshot;
        if (Array.isArray(reconnect.rows)) {
          ingestRows(state, reconnect.rows, {
            nextCursor: reconnect.nextCursor ?? reconnect.cursor,
            offset: reconnect.startOffset ?? 0,
          });
          state.cursor = reconnect.nextCursor ?? reconnect.cursor;
        }
        state.status = 'open';
        return;
      }

      const returnedPosition = decodeCursor(reconnect.cursor);
      const checkpointPosition = state.checkpoint ? decodeCursor(state.checkpoint.cursor) : null;
      const staleOffset =
        Number.isInteger(returnedPosition?.offset) &&
        Number.isInteger(checkpointPosition?.offset) &&
        returnedPosition.offset < checkpointPosition.offset;
      const snapshotChanged =
        reconnect.snapshot && state.pinnedSnapshot && reconnect.snapshot !== state.pinnedSnapshot;
      const isStale = Boolean(reconnect.stale) || staleOffset || snapshotChanged;
      const targetCursor = state.checkpoint?.cursor ?? state.cursor;

      if (isStale) {
        recordRecovery({
          shard: state.id,
          code: 'SEEK_TO_CHECKPOINT',
          reason: snapshotChanged
            ? 'snapshot-changed-on-reconnect'
            : 'stale-returned-position',
          from: reconnect.cursor ?? null,
          to: targetCursor,
          returnedOffset: returnedPosition?.offset ?? null,
          checkpointOffset: checkpointPosition?.offset ?? null,
        });
        if (reconnect.snapshot && !snapshotChanged) state.pinnedSnapshot = reconnect.snapshot;
      }

      if (Array.isArray(reconnect.rows) && reconnect.rows.length > 0) {
        ingestRows(state, reconnect.rows, {
          nextCursor: reconnect.nextCursor ?? reconnect.cursor,
          offset: reconnect.startOffset ?? 0,
        });
        state.cursor = reconnect.nextCursor ?? reconnect.cursor;
        recordRecovery({
          shard: state.id,
          code: 'DEDUPE_REPLAY',
          reason: 'reconnect-batch-reconciled-by-row-id',
          rows: reconnect.rows.map((row) => row.id),
        });
      } else if (isStale) {
        state.cursor = targetCursor;
      } else {
        state.cursor = reconnect.cursor;
        if (reconnect.snapshot) state.pinnedSnapshot = reconnect.snapshot;
      }
      state.status = 'open';
    };

    const handleRestart = async (state, error) => {
      state.restarts += 1;
      state.recoveryAttempts += 1;
      state.status = 'recovering';
      emitEvent('shard-restarted', {
        shard: state.id,
        attempt: state.restarts,
        currentSnapshot: error.currentSnapshot ?? state.source.snapshot ?? null,
      });

      const boundaryRecord = state.checkpoint
        ? {
            id: state.checkpoint.rowId,
            key: state.checkpoint.key,
            tie: state.checkpoint.tie,
            shard: state.id,
          }
        : null;
      const boundaryRow = lastEmitted ?? boundaryRecord;

      let seek;
      if (boundaryRow && typeof state.source.seekAfter === 'function') {
        seek = await state.source.seekAfter(boundaryRow);
      } else {
        seek = {
          cursor: state.source.initialCursor?.() ?? null,
          snapshot: state.source.snapshot ?? null,
          offset: 0,
        };
      }

      state.queue.length = 0;
      state.eof = false;
      state.pinnedSnapshot = seek.snapshot ?? state.source.snapshot ?? state.pinnedSnapshot;
      state.cursor = seek.cursor;
      recordRecovery({
        shard: state.id,
        code: 'REBASE_SNAPSHOT',
        reason: 'shard-restart-invalidated-cursor',
        from: error.cursorSnapshot ?? null,
        to: seek.cursor,
        snapshot: state.pinnedSnapshot,
        boundary: boundaryRecord,
      });
      state.status = 'open';
    };

    const ensureHead = async (state) => {
      while (state.queue.length === 0 && !state.eof) {
        throwIfAborted();
        try {
          const response = await state.source.fetch(state.cursor, {
            signal: this.signal,
            limit: this.batchSize,
          });
          if (response.snapshot && state.pinnedSnapshot && response.snapshot !== state.pinnedSnapshot) {
            await handleRestart(state, { code: 'SHARD_RESTARTED', currentSnapshot: response.snapshot });
            continue;
          }
          state.pinnedSnapshot = response.snapshot ?? state.pinnedSnapshot;
          state.cursor = response.nextCursor;
          if (response.eof) state.eof = true;
          ingestRows(state, response.rows ?? [], {
            nextCursor: response.nextCursor,
            offset: response.offset ?? 0,
          });
          if ((response.rows ?? []).length === 0) {
            state.eof = true;
            state.status = 'eof';
            return;
          }
          state.status = 'open';
          return;
        } catch (error) {
          if (isAbortLike(error, this.signal)) throw error;
          if (state.recoveryAttempts >= this.maxRecoveryAttempts) throw error;
          if (error.code === 'CURSOR_TIMEOUT') {
            await handleTimeout(state, error);
            continue;
          }
          if (error.code === 'SHARD_RESTARTED' || error.code === 'CURSOR_INVALID') {
            await handleRestart(state, error);
            continue;
          }
          throw error;
        }
      }
    };

    try {
      for (const state of states) await ensureHead(state);

      while (true) {
        throwIfAborted();
        for (const state of states) await ensureHead(state);

        const candidates = states.filter((state) => state.queue.length > 0);
        if (candidates.length === 0) {
          if (states.every((state) => state.eof)) {
            result.status = 'completed';
            break;
          }
          await new Promise((resolve) => setImmediate(resolve));
          continue;
        }

        let chosen = candidates[0];
        for (const candidate of candidates.slice(1)) {
          if (compareRows(candidate.queue[0], chosen.queue[0], this.sortKey, this.direction) < 0) {
            chosen = candidate;
          }
        }

        const row = chosen.queue.shift();

        if (this.mode === 'reconcile') {
          if (seen.has(row.id)) {
            result.duplicates.push({
              id: row.id,
              shard: chosen.id,
              mergeSeq: result.rows.length,
              reason: 'replayed-row',
            });
            emitEvent('duplicate-skipped', { shard: chosen.id, rowId: row.id });
            continue;
          }
          if (
            lastEmitted &&
            compareRows(row, lastEmitted, this.sortKey, this.direction) < 0
          ) {
            const detail = {
              shard: chosen.id,
              rowId: row.id,
              key: getSortKey(row, this.sortKey),
              lastRowId: lastEmitted.id,
              lastKey: getSortKey(lastEmitted, this.sortKey),
            };
            result.misorders.push(detail);
            emitEvent('misorder-detected', detail);
            chosen.queue.length = 0;
            const targetCursor = chosen.checkpoint?.cursor ?? chosen.cursor;
            recordRecovery({
              shard: chosen.id,
              code: 'SEEK_TO_CHECKPOINT',
              reason: 'out-of-order-head-after-stale-replay',
              from: chosen.cursor,
              to: targetCursor,
            });
            chosen.cursor = targetCursor;
            chosen.recoveryAttempts += 1;
            continue;
          }
        }

        seen.set(row.id, row);

        const { _nextCursor, _offset, ...cleanRow } = row;
        const output = { ...cleanRow, mergeSeq: result.rows.length, shard: chosen.id };
        result.rows.push(output);
        lastEmitted = output;
        chosen.checkpoint = {
          cursor: _nextCursor ?? chosen.cursor,
          offset: typeof _offset === 'number' ? _offset + 1 : null,
          rowId: output.id,
          key: getSortKey(output, this.sortKey),
          tie: output.tie ?? output.id,
        };
        snapshotCheckpoints();
        this.onRow(output, { state: chosen, checkpoint: chosen.checkpoint });
      }
    } catch (error) {
      snapshotCheckpoints();
      result.shards = states.map((state) => state.summary());
      if (isAbortLike(error, this.signal)) {
        result.status = 'cancelled';
        result.aborted = true;
        result.abortReason = { name: error?.name ?? 'AbortError', message: error?.message ?? 'aborted' };
        emitEvent('cancelled', { checkpoints: result.checkpoints });
        return result;
      }
      result.status = 'failed';
      result.error = {
        name: error?.name ?? 'Error',
        code: error?.code ?? null,
        message: error?.message ?? String(error),
      };
      throw error;
    }

    snapshotCheckpoints();
    result.shards = states.map((state) => state.summary());
    emitEvent('completed', {
      rows: result.rows.length,
      duplicates: result.duplicates.length,
      misorders: result.misorders.length,
    });
    return result;
  }
}

export function checkpointCursorMap(result) {
  return new Map(result.checkpoints.map((checkpoint) => [checkpoint.shard, checkpoint.cursor]));
}

export async function runFanout(shards, options = {}) {
  return new FanoutCoordinator(shards, options).run();
}
