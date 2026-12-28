import type { WorkerDelivery } from './broker/broker_interface.js';

/** Fixed execution slots for one subscription. They outlive broker sessions. */
export class ExecutionPool {
  private readonly active = new Set<Promise<void>>();
  private readonly pending: WorkerDelivery[] = [];

  constructor(
    private readonly concurrency: number,
    private readonly intake_signal: AbortSignal,
    private readonly execute: (delivery: WorkerDelivery) => Promise<void>,
    private readonly fail: (error: unknown) => void
  ) {}

  offer(delivery: WorkerDelivery): void {
    if (this.intake_signal.aborted) {
      delivery.returnUnclaimed();
      return;
    }
    if (delivery.session_signal.aborted) {
      return;
    }
    this.pending.push(delivery);
    this.startPendingDeliveries();
  }

  discardClosed(): void {
    for (let index = this.pending.length - 1; index >= 0; index--) {
      const delivery = this.pending[index]!;
      if (this.intake_signal.aborted || delivery.session_signal.aborted) {
        this.pending.splice(index, 1);
        delivery.returnUnclaimed();
      }
    }
  }

  async drain(): Promise<void> {
    this.discardClosed();
    await Promise.all(this.active);
  }

  private startPendingDeliveries(): void {
    while (this.canStartDelivery()) {
      const delivery = this.pending.shift()!;
      if (delivery.session_signal.aborted) {
        continue;
      }
      const execution = this.runSlot(delivery);
      this.active.add(execution);
      // Refill only after the tracked execution settles, including its cleanup.
      void execution.then(() => this.releaseSlot(execution));
    }
  }

  private canStartDelivery(): boolean {
    return !this.intake_signal.aborted && this.active.size < this.concurrency && this.pending.length > 0;
  }

  private releaseSlot(execution: Promise<void>): void {
    this.active.delete(execution);
    this.startPendingDeliveries();
  }

  private async runSlot(delivery: WorkerDelivery): Promise<void> {
    try {
      await this.execute(delivery);
    } catch (error) {
      this.fail(error);
    }
  }
}
