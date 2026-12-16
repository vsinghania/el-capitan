import type { Clock } from './clock.js';

export class OperationBudget {
  readonly #operation_controller = new AbortController();
  readonly #timer: ReturnType<typeof setTimeout> | undefined;
  readonly #deadline_ms: number;
  private readonly parent_budget: OperationBudget | undefined;
  readonly signal: AbortSignal;

  constructor(
    private readonly clock: Clock,
    parent: AbortSignal | OperationBudget | undefined,
    duration_ms = Infinity,
    private readonly can_continue?: () => boolean,
    started_at_ms = clock.now()
  ) {
    this.parent_budget = parent instanceof OperationBudget ? parent : undefined;
    const parent_signal = parent instanceof OperationBudget ? parent.signal : parent;
    const deadline_ms = started_at_ms + duration_ms;
    // Use the parent's absolute deadline even if the clock advances during setup.
    this.#deadline_ms = this.parent_budget === undefined
      ? deadline_ms
      : Math.min(deadline_ms, this.parent_budget.#deadline_ms);
    const operation_signal = this.#operation_controller.signal;
    this.signal = parent_signal === undefined ? operation_signal : AbortSignal.any([parent_signal, operation_signal]);
    if (Number.isFinite(this.#deadline_ms) && !this.signal.aborted) {
      this.#timer = setTimeout(() => this.#operation_controller.abort(), Math.ceil(this.remaining()));
    }
  }

  remaining(): number {
    return Math.max(0, this.#deadline_ms - this.clock.now());
  }

  active(): boolean {
    if (this.signal.aborted) {
      return false;
    }
    if (this.shouldAbort()) {
      this.#operation_controller.abort();
    }
    return !this.signal.aborted;
  }

  private shouldAbort(): boolean {
    if (this.remaining() === 0) {
      return true;
    }
    const may_continue = this.parent_budget?.active() !== false && this.can_continue?.() !== false;
    // Continuation checks can consume the time left before the next send.
    return !may_continue || this.remaining() === 0;
  }

  close(): void {
    clearTimeout(this.#timer);
  }
}
