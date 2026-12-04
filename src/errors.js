export class FanoutError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = new.target.name;
    this.code = code;
    Object.assign(this, details);
  }
}

export class CursorTimeoutError extends FanoutError {
  constructor(details = {}) {
    super(
      'CURSOR_TIMEOUT',
      `Cursor fetch timed out${details.shard ? ` on shard ${details.shard}` : ''}`,
      details,
    );
  }
}

export class CursorInvalidError extends FanoutError {
  constructor(details = {}) {
    super(
      'CURSOR_INVALID',
      `Cursor is invalid${details.shard ? ` on shard ${details.shard}` : ''}`,
      details,
    );
  }
}

export class ShardRestartedError extends FanoutError {
  constructor(details = {}) {
    super(
      'SHARD_RESTARTED',
      `Shard restarted and its cursor was invalidated${details.shard ? ` (${details.shard})` : ''}`,
      details,
    );
  }
}

export function isAbortLike(error, signal) {
  if (signal && signal.aborted) return true;
  if (!error) return false;
  return error.name === 'AbortError' || error.code === 'ABORT_ERR' || error.code === 'ERR_CANCELED';
}
