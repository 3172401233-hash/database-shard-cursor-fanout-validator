import { MockShard } from './shard-sim.js';

/**
 * Build executable in-memory shards from a declarative scenario JSON.
 * The same input is consumed by analyzeScenario for the plan/diagnosis and by
 * FanoutCoordinator for the live fault-injection run.
 */
export function buildMockShards(scenario, options = {}) {
  const sortKey = scenario.sortKey ?? 'key';
  const direction = scenario.direction ?? 'asc';

  return scenario.shards.map((shardInput) => {
    const readCount = shardInput.readRows?.length ?? 0;
    const faults = [];

    for (const event of shardInput.events ?? []) {
      if (event.type === 'timeout') {
        faults.push({
          phase: 'fetch',
          call: event.call ?? readCount + 1,
          type: 'timeout',
          delay: event.delay ?? 0,
        });
      } else if (event.type === 'reconnect') {
        faults.push({
          phase: 'reconnect',
          type: 'stale-rewind',
          offset: event.returnsOffset ?? 0,
          snapshot: event.returnsSnapshot ?? shardInput.snapshot,
        });
      } else if (event.type === 'restart') {
        faults.push({
          phase: 'fetch',
          call: event.call ?? readCount + 1,
          type: 'restart',
          newSnapshot: event.newSnapshot ?? event.snapshot,
          rows: event.rows ?? [],
        });
      }
    }

    if (shardInput.restart) {
      faults.push({
        phase: 'fetch',
        call: shardInput.restart.call ?? readCount + 1,
        type: 'restart',
        newSnapshot: shardInput.restart.newSnapshot ?? shardInput.restart.snapshot,
        rows: shardInput.restart.rows ?? [],
      });
    }

    return new MockShard({
      id: shardInput.id,
      snapshot: shardInput.snapshot,
      rows: shardInput.rows ?? [],
      sortKey,
      direction,
      faults,
      delay: options.delay ?? 0,
    });
  });
}
