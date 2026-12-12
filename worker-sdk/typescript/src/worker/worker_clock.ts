import { setTimeout as delay } from 'node:timers/promises';

export class WorkerClock {
  constructor(readonly now: () => number = () => performance.now()) {}

  async pause(delay_ms: number, signal: AbortSignal): Promise<void> {
    try {
      await delay(Math.max(0, Math.ceil(delay_ms)), undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}

export class WorkerBudget {
  readonly #controller = new AbortController();
  readonly #timer: ReturnType<typeof setTimeout>;
  readonly signal: AbortSignal;

  constructor(duration_ms: number, parent?: AbortSignal) {
    this.#timer = setTimeout(() => this.#controller.abort(), Math.max(0, Math.ceil(duration_ms)));
    this.signal = parent === undefined ? this.#controller.signal : AbortSignal.any([parent, this.#controller.signal]);
  }

  close(): void {
    clearTimeout(this.#timer);
  }
}
