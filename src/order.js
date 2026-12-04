const CURSOR_PREFIX = 'cur_';

export function compareScalar(left, right) {
  if (left === right) return 0;
  if (typeof left === 'number' && typeof right === 'number') {
    return left < right ? -1 : 1;
  }
  if (typeof left === 'bigint' && typeof right === 'bigint') {
    return left < right ? -1 : 1;
  }
  const leftText = String(left);
  const rightText = String(right);
  if (leftText < rightText) return -1;
  if (leftText > rightText) return 1;
  return 0;
}

export function compareKey(left, right) {
  const leftParts = Array.isArray(left) ? left : [left];
  const rightParts = Array.isArray(right) ? right : [right];
  const commonLength = Math.min(leftParts.length, rightParts.length);
  for (let index = 0; index < commonLength; index += 1) {
    const result = compareScalar(leftParts[index], rightParts[index]);
    if (result !== 0) return result;
  }
  return leftParts.length - rightParts.length;
}

export function getSortKey(row, sortKey = 'key') {
  if (row == null) return undefined;
  if (sortKey == null) return row.key;
  if (typeof sortKey !== 'string' || !sortKey.includes('.')) {
    return row[sortKey];
  }
  return sortKey.split('.').reduce((value, segment) => (value == null ? value : value[segment]), row);
}

export function compareRows(left, right, sortKey = 'key', direction = 'asc') {
  let result = compareKey(getSortKey(left, sortKey), getSortKey(right, sortKey));
  if (direction === 'desc') result = -result;
  if (result !== 0) return result;
  result = compareScalar(left.tie ?? left.id, right.tie ?? right.id);
  if (result !== 0) return result;
  return compareScalar(left.shard ?? '', right.shard ?? '');
}

export function sortRows(rows, sortKey = 'key', direction = 'asc') {
  return [...rows].sort((left, right) => compareRows(left, right, sortKey, direction));
}

export function isSortedByTotalOrder(rows, sortKey = 'key', direction = 'asc') {
  for (let index = 1; index < rows.length; index += 1) {
    if (compareRows(rows[index - 1], rows[index], sortKey, direction) > 0) return false;
  }
  return true;
}

export function encodeCursor(position) {
  const json = JSON.stringify(position);
  return `${CURSOR_PREFIX}${Buffer.from(json, 'utf8').toString('base64url')}`;
}

export function decodeCursor(token) {
  if (!token || typeof token !== 'string') return null;
  if (token.startsWith(CURSOR_PREFIX)) {
    try {
      const json = Buffer.from(token.slice(CURSOR_PREFIX.length), 'base64url').toString('utf8');
      const parsed = JSON.parse(json);
      if (parsed && typeof parsed === 'object') return parsed;
    } catch {
      return null;
    }
  }
  const hashIndex = token.indexOf('#');
  if (hashIndex !== -1) {
    const tail = token.slice(hashIndex + 1);
    const offsetText = tail.includes(':') ? tail.split(':').pop() : tail;
    const offset = Number.parseInt(offsetText, 10);
    if (Number.isInteger(offset)) return { offset };
  }
  const colonIndex = token.lastIndexOf(':');
  if (colonIndex !== -1) {
    const offset = Number.parseInt(token.slice(colonIndex + 1), 10);
    if (Number.isInteger(offset)) return { offset };
  }
  return null;
}

export function cursorAt(shardId, snapshot, offset) {
  return encodeCursor({ shard: shardId, snapshot, offset });
}
