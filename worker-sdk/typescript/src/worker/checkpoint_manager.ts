import { randomUUID } from 'node:crypto';
import { WireJson } from '../protocol/wire_json.js';
import type { AssignmentLease } from './assignment_lease.js';
import type { CheckpointRequest } from './types/worker.types.js';
import type { AttemptOwner, WorkerApiInterface, WorkerReply } from './worker_api_interface.js';
import { WorkerBudget, WorkerClock } from './worker_clock.js';
import { WorkerDocuments } from './worker_documents.js';
import {
  CheckpointClosedError, CheckpointRejectedError, CheckpointUncertainError, WorkerAuthenticationError
} from './worker_errors.js';

interface CheckpointReply {
  readonly checkpoint_revision: bigint;
}

interface CheckpointWaiter {
  readonly wake: () => void;
}

export class CheckpointManager {
  private closed = false;
  private known = true;
  private active: Promise<void> | undefined;
  private readonly waiting = new Set<CheckpointWaiter>();

  constructor(
    private readonly api: WorkerApiInterface, private readonly lease: AssignmentLease,
    private readonly owner: AttemptOwner, private revision: bigint,
    private readonly onAuthentication: (error: WorkerAuthenticationError) => void,
    private readonly onUncertainty: () => void, private readonly clock: WorkerClock
  ) {}

  checkpoint(request: CheckpointRequest, caller?: AbortSignal): Promise<void> {
    const operation = this.enqueue(request, caller);
    // Observe rejections even when the handler returns without awaiting the write.
    void operation.catch(() => {});
    return operation;
  }

  async finish(): Promise<bigint | undefined> {
    this.closed = true;
    this.wakeWaiters();
    try {
      await this.active;
    } catch {
      // The checkpoint caller owns the error. The revision records its effect.
    }
    return this.known ? this.revision : undefined;
  }

  private async enqueue(request: CheckpointRequest, caller?: AbortSignal): Promise<void> {
    const signal = caller === undefined ? this.lease.signal : AbortSignal.any([caller, this.lease.signal]);
    while (this.active !== undefined && !this.closed && !signal.aborted) {
      await this.waitForSlot(signal);
    }
    if (this.closed || !this.lease.valid()) throw new CheckpointClosedError('Checkpoint operations are closed');
    if (!this.known) throw new CheckpointUncertainError('The committed checkpoint revision is uncertain');
    signal.throwIfAborted();
    const operation = this.write(request, signal);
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
    for (const waiter of this.waiting) waiter.wake();
  }

  private waitForSlot(signal: AbortSignal): Promise<void> {
    return new Promise(resolve => {
      const wake = () => {
        this.waiting.delete(waiter);
        signal.removeEventListener('abort', wake);
        resolve();
      };
      const waiter = { wake };
      this.waiting.add(waiter);
      signal.addEventListener('abort', wake, { once: true });
    });
  }

  private async write(request: CheckpointRequest, signal: AbortSignal): Promise<void> {
    let prepared;
    const expected_revision = this.revision;
    try {
      const fields = WireJson.ownFields(request);
      if (Object.keys(fields).some(name => name !== 'state' && name !== 'consume_resume_input')) throw new TypeError();
      WorkerDocuments.validate(fields.state, 256 << 10);
      prepared = this.api.prepare('saveWorkerCheckpoint', {
        ...fields, ...this.owner, operation_id: randomUUID(), expected_checkpoint_revision: expected_revision
      });
    } catch {
      throw new CheckpointRejectedError('Checkpoint state or options are invalid');
    }
    if (!this.lease.valid()) throw new CheckpointClosedError('Checkpoint operations are closed');
    signal.throwIfAborted();
    const validate = (reply: CheckpointReply) => {
      if (reply.checkpoint_revision !== expected_revision + 1n) throw new TypeError('Inconsistent checkpoint revision');
    };
    let reply: WorkerReply<CheckpointReply>;
    try {
      reply = await this.send(prepared, signal, validate);
      if (reply.status === 0 && this.lease.valid()) {
        reply = await this.send(prepared, this.lease.signal, validate);
      }
    } catch (error) {
      if (error instanceof WorkerAuthenticationError) {
        this.markUncertain();
        this.onAuthentication(error);
        throw error;
      }
      this.markUncertain();
      throw new CheckpointUncertainError('The checkpoint response could not be reconciled');
    }
    if (reply.status === 0 || reply.status === 409 || reply.status === 200 && reply.value === undefined) {
      this.markUncertain();
      throw new CheckpointUncertainError('The checkpoint response could not be reconciled');
    }
    if (reply.status !== 200 || reply.value === undefined) throw new CheckpointRejectedError('The engine rejected the checkpoint');
    this.revision = reply.value.checkpoint_revision;
  }

  private async send(
    prepared: ReturnType<WorkerApiInterface['prepare']>, signal: AbortSignal, validate: (reply: CheckpointReply) => void
  ): Promise<WorkerReply<CheckpointReply>> {
    const budget = new WorkerBudget(this.clock, signal, 5000, () => this.lease.valid());
    try {
      return await this.api.send(prepared, budget, validate);
    } finally {
      budget.close();
    }
  }

  private markUncertain(): void {
    this.known = false;
    this.onUncertainty();
  }
}
