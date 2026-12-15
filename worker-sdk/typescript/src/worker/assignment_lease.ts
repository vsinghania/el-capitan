import type { Assignment, AttemptOwner, LeaseTiming, WorkerApiInterface } from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerAuthenticationError } from './worker_errors.js';

interface OwnershipWindow {
  readonly lease_until_ms: number;
  readonly deadline_ms: number;
}

export class AssignmentLease {
  readonly #ownership = new AbortController();
  readonly signal: AbortSignal;
  private window: OwnershipWindow;

  constructor(
    private readonly clock: WorkerClock, private readonly api: WorkerApiInterface,
    timing: LeaseTiming, sent_at_ms: number, lifecycle: AbortSignal
  ) {
    this.window = AssignmentLease.windowFromTiming(timing, sent_at_ms);
    this.signal = AbortSignal.any([this.#ownership.signal, lifecycle]);
  }

  static validateAssignment(assignment: Assignment, task_id: string, definition_version_id: string): void {
    if (assignment.task_id !== task_id || assignment.definition_version_id !== definition_version_id ||
        assignment.heartbeat_interval_ms > 3_600_000 ||
        assignment.failure_count >= assignment.max_attempts || assignment.max_attempts > 100 ||
        assignment.suspension_count > assignment.max_suspensions ||
        assignment.pending_resume !== undefined && (assignment.checkpoint_revision === 0n || assignment.suspension_count === 0) ||
        (assignment.checkpoint_revision > 0n) !== Object.hasOwn(assignment, 'checkpoint')) {
      throw new TypeError('Invalid worker assignment');
    }
    AssignmentLease.windowFromTiming(assignment, 0);
  }

  valid(): boolean {
    if (this.clock.now() >= this.window.lease_until_ms) this.close();
    return !this.signal.aborted;
  }

  close(): void {
    this.#ownership.abort();
  }

  async renew(owner: AttemptOwner, interval_ms: number, stopForAuthentication: (error: WorkerAuthenticationError) => void): Promise<void> {
    try {
      const heartbeat = this.api.prepare('renewLease', owner);
      while (this.valid()) {
        const remaining_ms = this.window.lease_until_ms - this.clock.now();
        const budget = new WorkerBudget(this.clock, this.signal, remaining_ms, () => this.valid());
        try {
          await this.clock.pause(Math.max(1, Math.min(interval_ms, remaining_ms / 3)), budget.signal);
          if (!this.valid() || !budget.active()) return;
          const reply = await this.api.send<LeaseTiming>(heartbeat, budget, timing => {
            AssignmentLease.windowFromTiming(timing, 0);
          });
          if (!this.valid() || reply.status !== 200 || reply.value === undefined) return;
          const renewed = AssignmentLease.windowFromTiming(reply.value, reply.sent_at_ms);
          if (this.clock.now() >= renewed.lease_until_ms) return;
          const deadline_ms = Math.min(this.window.deadline_ms, renewed.deadline_ms);
          this.window = {
            deadline_ms,
            lease_until_ms: Math.min(deadline_ms, Math.max(this.window.lease_until_ms, renewed.lease_until_ms))
          };
        } finally {
          budget.close();
        }
      }
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) stopForAuthentication(error);
    } finally {
      this.close();
    }
  }

  private static windowFromTiming(timing: LeaseTiming, sent_at_ms: number): OwnershipWindow {
    if (AssignmentLease.compareTimestamps(timing.lease_expires_at, timing.deadline_at) > 0 ||
        timing.lease_remaining_ms > timing.deadline_remaining_ms ||
        timing.deadline_remaining_ms > 86_400_000) {
      throw new TypeError('Invalid worker ownership timing');
    }
    return {
      lease_until_ms: sent_at_ms + timing.lease_remaining_ms,
      deadline_ms: sent_at_ms + timing.deadline_remaining_ms
    };
  }

  private static compareTimestamps(first: string, second: string): number {
    const difference_ms = Date.parse(first) - Date.parse(second);
    if (difference_ms !== 0) return difference_ms;
    const tail = (stamp: string) => (stamp.match(/\.(\d+)/)?.[1] ?? '').slice(3).padEnd(6, '0');
    const first_tail = tail(first), second_tail = tail(second);
    return first_tail === second_tail ? 0 : first_tail < second_tail ? -1 : 1;
  }
}
