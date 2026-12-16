import { OperationId } from '../common/operation_id.js';
import { WireJson } from '../protocol/wire_json.js';
import type { AssignmentLease } from './assignment_lease.js';
import type { CheckpointRequest } from './types/worker.types.js';
import type { AttemptOwner, PreparedWorkerRequest, WorkerApiInterface, WorkerReply } from './worker_api_interface.js';
import type { Clock } from '../common/clock.js';
import { OperationBudget } from '../common/operation_budget.js';
import { WorkerDocuments } from './worker_documents.js';
import {
  CheckpointClosedError,
  CheckpointRejectedError,
  CheckpointUncertainError,
  WorkerAuthenticationError
} from './worker_errors.js';

const CHECKPOINT_WINDOW_MS = 5000;

interface CheckpointReply {
  readonly checkpoint_revision: bigint;
}

interface CheckpointWaiter {
  readonly wake: () => void;
}

export interface CheckpointAssignment {
  readonly lease: AssignmentLease;
  readonly owner: AttemptOwner;
  readonly initial_revision: bigint;
}

interface CheckpointCallbacks {
  readonly on_authentication: (error: WorkerAuthenticationError) => void;
  readonly on_uncertainty: () => void;
}

export class CheckpointManager {
  private closed = false;
  private known = true;
  private active: Promise<void> | undefined;
  private readonly waiting = new Set<CheckpointWaiter>();
  private readonly lease: AssignmentLease;
  private readonly owner: AttemptOwner;
  private revision: bigint;

  constructor(
    private readonly api: WorkerApiInterface,
    private readonly clock: Clock,
    assignment: CheckpointAssignment,
    private readonly callbacks: CheckpointCallbacks
  ) {
    this.lease = assignment.lease;
    this.owner = assignment.owner;
    this.revision = assignment.initial_revision;
  }

  checkpoint(request: CheckpointRequest, caller_signal?: AbortSignal): Promise<void> {
    const operation = this.enqueueCheckpoint(request, caller_signal);
    // Observe rejections even when the handler returns without awaiting the write.
    void operation.catch(() => {});
    return operation;
  }

  async finalizeCheckpointOperations(): Promise<bigint | undefined> {
    this.closed = true;
    this.wakeWaiters();
    try {
      await this.active;
    } catch {
      // The checkpoint caller owns the error. The revision records its effect.
    }
    return this.known ? this.revision : undefined;
  }

  private async enqueueCheckpoint(request: CheckpointRequest, caller_signal?: AbortSignal): Promise<void> {
    const lease_signal = this.lease.signal;
    const operation_signal = caller_signal === undefined ? lease_signal : AbortSignal.any([caller_signal, lease_signal]);
    while (this.active !== undefined && !this.closed && !operation_signal.aborted) {
      await this.waitForSlot(operation_signal);
    }
    if (this.closed || !this.lease.hasValidOwnership()) {
      throw new CheckpointClosedError('Checkpoint operations are closed');
    }
    if (!this.known) {
      throw new CheckpointUncertainError('The committed checkpoint revision is uncertain');
    }
    operation_signal.throwIfAborted();
    const operation = this.persistCheckpoint(request, operation_signal);
    this.active = operation;
    try {
      await operation;
    } finally {
      this.active = undefined;
      // A waiter can exit before starting a write. Let every waiter recheck
      // the gate, including those that need a terminal revision error.
      this.wakeWaiters();
    }
  }

  private wakeWaiters(): void {
    for (const waiter of this.waiting) {
      waiter.wake();
    }
  }

  private waitForSlot(operation_signal: AbortSignal): Promise<void> {
    return new Promise(resolve => {
      const wake = () => {
        this.waiting.delete(waiter);
        operation_signal.removeEventListener('abort', wake);
        resolve();
      };
      const waiter = { wake };
      this.waiting.add(waiter);
      operation_signal.addEventListener('abort', wake, { once: true });
    });
  }

  private async persistCheckpoint(request: CheckpointRequest, operation_signal: AbortSignal): Promise<void> {
    const expected_revision = this.revision;
    const prepared = this.prepareCheckpoint(request, expected_revision);
    if (!this.lease.hasValidOwnership()) {
      throw new CheckpointClosedError('Checkpoint operations are closed');
    }
    operation_signal.throwIfAborted();

    let reply: WorkerReply<CheckpointReply>;
    try {
      reply = await this.sendCheckpoint(prepared, operation_signal, expected_revision);
      // Caller cancellation may interrupt the response after a durable write.
      if (reply.status === 0 && this.lease.hasValidOwnership()) {
        reply = await this.sendCheckpoint(prepared, this.lease.signal, expected_revision);
      }
    } catch (error) {
      const authentication_failure = error instanceof WorkerAuthenticationError;
      this.markUncertain();
      if (authentication_failure) {
        this.callbacks.on_authentication(error);
        throw error;
      }
      throw new CheckpointUncertainError('The checkpoint response could not be reconciled');
    }

    this.applyCheckpointReply(reply);
  }

  private prepareCheckpoint(request: CheckpointRequest, expected_revision: bigint): PreparedWorkerRequest {
    try {
      const fields = WireJson.ownFields(request);
      for (const name of Object.keys(fields)) {
        if (name !== 'state' && name !== 'consume_resume_input') {
          throw new TypeError();
        }
      }
      WorkerDocuments.validateCheckpointState(fields.state);
      return this.api.prepare(
        'saveWorkerCheckpoint',
        {
          ...fields,
          ...this.owner,
          operation_id: OperationId.generate(),
          expected_checkpoint_revision: expected_revision
        }
      );
    } catch {
      throw new CheckpointRejectedError('Checkpoint state or options are invalid');
    }
  }

  private async sendCheckpoint(
    prepared: PreparedWorkerRequest,
    operation_signal: AbortSignal,
    expected_revision: bigint
  ): Promise<WorkerReply<CheckpointReply>> {
    const budget = new OperationBudget(
      this.clock,
      operation_signal,
      CHECKPOINT_WINDOW_MS,
      () => this.lease.hasValidOwnership()
    );
    try {
      return await this.api.send<CheckpointReply>(
        prepared,
        budget,
        reply => this.validateCheckpointRevision(reply, expected_revision)
      );
    } finally {
      budget.close();
    }
  }

  private validateCheckpointRevision(reply: CheckpointReply, expected_revision: bigint): void {
    if (reply.checkpoint_revision !== expected_revision + 1n) {
      throw new TypeError('Inconsistent checkpoint revision');
    }
  }

  private applyCheckpointReply(reply: WorkerReply<CheckpointReply>): void {
    if (reply.status === 0 || reply.status === 409 || (reply.status === 200 && reply.value === undefined)) {
      this.markUncertain();
      throw new CheckpointUncertainError('The checkpoint response could not be reconciled');
    }
    if (reply.status !== 200 || reply.value === undefined) {
      throw new CheckpointRejectedError('The engine rejected the checkpoint');
    }
    this.revision = reply.value.checkpoint_revision;
  }

  private markUncertain(): void {
    this.known = false;
    this.callbacks.on_uncertainty();
  }
}
