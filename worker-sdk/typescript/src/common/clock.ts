import { setTimeout as delay } from 'node:timers/promises';

export class Clock {
  constructor(
    readonly now: () => number = () => performance.now(),
    private readonly wall_now_ms: () => number = Date.now
  ) {}

  wallNow(): number {
    return this.wall_now_ms();
  }

  async pause(delay_ms: number, operation_signal: AbortSignal): Promise<void> {
    if (operation_signal.aborted || delay_ms === 0) {
      return;
    }
    try {
      await delay(Math.max(0, Math.ceil(delay_ms)), undefined, { signal: operation_signal });
    } catch (error) {
      if (!operation_signal.aborted) {
        throw error;
      }
    }
  }
}
