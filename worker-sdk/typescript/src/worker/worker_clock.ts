import { setTimeout as delay } from 'node:timers/promises';

export class WorkerClock {
  constructor(readonly now: () => number = () => performance.now()) {}

  async pause(delay_ms: number, operation_signal: AbortSignal): Promise<void> {
    try {
      await delay(Math.max(0, Math.ceil(delay_ms)), undefined, { signal: operation_signal });
    } catch (error) {
      if (!operation_signal.aborted) {
        throw error;
      }
    }
  }
}

export class WorkerBudget {
  readonly #operation_controller = new AbortController();
  readonly #timer: ReturnType<typeof setTimeout> | undefined;
  readonly #deadline_ms: number;
  readonly signal: AbortSignal;

  constructor(
    private readonly clock: WorkerClock,
    parent_signal: AbortSignal,
    duration_ms = Infinity,
    private readonly can_continue?: () => boolean
  ) {
    this.#deadline_ms = clock.now() + duration_ms;
    if (Number.isFinite(duration_ms)) {
      this.#timer = setTimeout(() => this.#operation_controller.abort(), Math.max(0, Math.ceil(duration_ms)));
    }
    this.signal = AbortSignal.any([parent_signal, this.#operation_controller.signal]);
  }

  remaining(): number {
    return Math.max(0, this.#deadline_ms - this.clock.now());
  }

  active(): boolean {
    if (this.signal.aborted) {
      return false;
    }
    if (this.shouldAbortOperation()) {
      this.#operation_controller.abort();
    }
    return !this.signal.aborted;
  }

  private shouldAbortOperation(): boolean {
    return this.remaining() === 0 || this.can_continue?.() === false;
  }

  close(): void {
    clearTimeout(this.#timer);
  }
}
