import type { WorkerDelivery, WorkerSubscription } from './broker/broker_interface.js';
import { ExecutionPool } from './execution_pool.js';
import { WorkerProtocolError } from './worker_errors.js';

/** One execution pool per registered definition version. Subscriptions never share slots. */
export class SubscriptionPools {
  private constructor(private readonly pools: ReadonlyMap<string, ExecutionPool>) {}

  static create(
    subscriptions: readonly WorkerSubscription[],
    create_pool: () => ExecutionPool
  ): SubscriptionPools {
    const pools = new Map<string, ExecutionPool>();
    for (const { definition_version_id } of subscriptions) {
      pools.set(definition_version_id, create_pool());
    }
    return new SubscriptionPools(pools);
  }

  offer(delivery: WorkerDelivery): void {
    const pool = this.pools.get(delivery.subscription.definition_version_id);
    if (pool === undefined) {
      throw new WorkerProtocolError('A delivery has no registered worker subscription');
    }
    pool.offer(delivery);
  }

  discardClosed(): void {
    for (const pool of this.pools.values()) {
      pool.discardClosed();
    }
  }

  async drain(): Promise<void> {
    const draining: Promise<void>[] = [];
    for (const pool of this.pools.values()) {
      draining.push(pool.drain());
    }
    await Promise.all(draining);
  }
}
