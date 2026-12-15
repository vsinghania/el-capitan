import type { WorkerDelivery } from './broker/broker_interface.js';

export class ExecutionPool {
  private readonly active = new Set<Promise<void>>();
  private readonly pending: WorkerDelivery[] = [];

  constructor(
    private readonly concurrency: number,
    private readonly intake: AbortSignal,
    private readonly execute: (delivery: WorkerDelivery) => Promise<void>,
    private readonly fail: (error: unknown) => void
  ) {}

  offer(delivery: WorkerDelivery): void {
    if (this.intake.aborted || delivery.session.aborted) return;
    this.pending.push(delivery);
    this.startAvailableSlots();
  }

  discardClosed(): void {
    for (let index = this.pending.length - 1; index >= 0; index--) {
      if (this.intake.aborted || this.pending[index]!.session.aborted) this.pending.splice(index, 1);
    }
  }

  async drain(): Promise<void> {
    this.discardClosed();
    await Promise.all(this.active);
  }

  private startAvailableSlots(): void {
    while (!this.intake.aborted && this.active.size < this.concurrency && this.pending.length > 0) {
      const delivery = this.pending.shift()!;
      if (delivery.session.aborted) continue;
      const execution = this.runSlot(delivery);
      this.active.add(execution);
      void execution.then(() => {
        this.active.delete(execution);
        this.startAvailableSlots();
      });
    }
  }

  private async runSlot(delivery: WorkerDelivery): Promise<void> {
    try {
      await this.execute(delivery);
    } catch (error) {
      this.fail(error);
    }
  }
}
