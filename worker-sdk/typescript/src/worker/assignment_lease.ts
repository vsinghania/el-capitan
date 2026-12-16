import type { Assignment, AttemptOwner, LeaseTiming, WorkerApiInterface, WorkerReply } from './worker_api_interface.js';
import type { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import { WorkerAuthenticationError } from './worker_errors.js';

const MAX_HEARTBEAT_INTERVAL_MS = 3_600_000;
const MAX_ATTEMPT_DURATION_MS = 86_400_000;
const MAX_FAILURE_ATTEMPTS = 100;

interface OwnershipWindow {
  readonly lease_until_ms: number;
  readonly deadline_ms: number;
}

interface LeaseStart {
  readonly timing: LeaseTiming;
  readonly sent_at_ms: number;
}

export class AssignmentLease {
  readonly #lease_controller = new AbortController();
  readonly signal: AbortSignal;
  private window: OwnershipWindow;

  constructor(
    private readonly clock: Clock,
    private readonly api: WorkerApiInterface,
    start: LeaseStart,
    execution_signal: AbortSignal
  ) {
    this.window = AssignmentLease.windowFromTiming(start.timing, start.sent_at_ms);
    this.signal = AbortSignal.any([this.#lease_controller.signal, execution_signal]);
  }

  static validateAssignment(assignment: Assignment, task_id: string, definition_version_id: string): void {
    if (assignment.task_id !== task_id || assignment.definition_version_id !== definition_version_id ||
        assignment.heartbeat_interval_ms > MAX_HEARTBEAT_INTERVAL_MS ||
        this.hasInvalidAttemptCounts(assignment) || !this.hasConsistentCheckpoint(assignment)) {
      throw new TypeError('Invalid worker assignment');
    }
    this.windowFromTiming(assignment, 0);
  }

  private static hasInvalidAttemptCounts(assignment: Assignment): boolean {
    return assignment.failure_count >= assignment.max_attempts || assignment.max_attempts > MAX_FAILURE_ATTEMPTS ||
      assignment.suspension_count > assignment.max_suspensions;
  }

  private static hasConsistentCheckpoint(assignment: Assignment): boolean {
    if (assignment.pending_resume !== undefined &&
        (assignment.checkpoint_revision === 0n || assignment.suspension_count === 0)) {
      return false;
    }
    return (assignment.checkpoint_revision > 0n) === Object.hasOwn(assignment, 'checkpoint');
  }

  hasValidOwnership(): boolean {
    if (this.clock.now() >= this.window.lease_until_ms) {
      this.close();
    }
    return !this.signal.aborted;
  }

  close(): void {
    this.#lease_controller.abort();
  }

  async renewAssignmentLease(
    owner: AttemptOwner,
    interval_ms: number,
    stop_for_authentication: (error: WorkerAuthenticationError) => void
  ): Promise<void> {
    try {
      const heartbeat = this.api.prepare('renewLease', owner);
      while (this.hasValidOwnership()) {
        const remaining_ms = this.window.lease_until_ms - this.clock.now();
        const budget = new OperationBudget(this.clock, this.signal, remaining_ms, () => this.hasValidOwnership());
        try {
          await this.clock.pause(this.calculateHeartbeatDelayMs(interval_ms, remaining_ms), budget.signal);
          if (!this.hasValidOwnership() || !budget.active()) {
            return;
          }
          const reply = await this.api.send<LeaseTiming>(
            heartbeat,
            budget,
            AssignmentLease.validateRenewalTiming
          );
          if (!this.applyRenewedOwnership(reply)) {
            return;
          }
        } finally {
          budget.close();
        }
      }
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) {
        stop_for_authentication(error);
      }
    } finally {
      this.close();
    }
  }

  private calculateHeartbeatDelayMs(interval_ms: number, remaining_ms: number): number {
    return Math.max(1, Math.min(interval_ms, remaining_ms / 3));
  }

  private static validateRenewalTiming(timing: LeaseTiming): void {
    AssignmentLease.windowFromTiming(timing, 0);
  }

  private applyRenewedOwnership(reply: WorkerReply<LeaseTiming>): boolean {
    if (!this.hasValidOwnership() || reply.status !== 200 || reply.value === undefined) {
      return false;
    }
    const renewed = AssignmentLease.windowFromTiming(reply.value, reply.sent_at_ms);
    if (this.clock.now() >= renewed.lease_until_ms) {
      return false;
    }

    this.window = this.calculateRenewedOwnershipWindow(renewed);
    return true;
  }

  private calculateRenewedOwnershipWindow(renewed: OwnershipWindow): OwnershipWindow {
    const deadline_ms = Math.min(this.window.deadline_ms, renewed.deadline_ms);
    const longest_lease_ms = Math.max(this.window.lease_until_ms, renewed.lease_until_ms);
    return {
      deadline_ms,
      lease_until_ms: Math.min(deadline_ms, longest_lease_ms)
    };
  }

  private static windowFromTiming(timing: LeaseTiming, sent_at_ms: number): OwnershipWindow {
    if (AssignmentLease.compareTimestamps(timing.lease_expires_at, timing.deadline_at) > 0 ||
        timing.lease_remaining_ms > timing.deadline_remaining_ms ||
        timing.deadline_remaining_ms > MAX_ATTEMPT_DURATION_MS) {
      throw new TypeError('Invalid worker ownership timing');
    }
    return {
      lease_until_ms: sent_at_ms + timing.lease_remaining_ms,
      deadline_ms: sent_at_ms + timing.deadline_remaining_ms
    };
  }

  private static compareTimestamps(first: string, second: string): number {
    const difference_ms = Date.parse(first) - Date.parse(second);
    if (difference_ms !== 0) {
      return difference_ms;
    }
    const first_tail = this.subMillisecondDigits(first);
    const second_tail = this.subMillisecondDigits(second);
    if (first_tail === second_tail) {
      return 0;
    }
    return first_tail < second_tail ? -1 : 1;
  }

  private static subMillisecondDigits(stamp: string): string {
    return (stamp.match(/\.(\d+)/)?.[1] ?? '').slice(3).padEnd(6, '0');
  }
}
