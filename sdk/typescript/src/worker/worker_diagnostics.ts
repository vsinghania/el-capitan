import type { WorkerLogger } from './types/worker.types.js';

type DiagnosticFields = Omit<Parameters<WorkerLogger['warn']>[0], 'worker_id' | 'error'>;

export class WorkerDiagnostics {
  constructor(private readonly worker_id: string, private readonly logger?: WorkerLogger) {}

  event(event: string): void {
    try {
      this.logger?.info?.({ worker_id: this.worker_id }, event);
    } catch {
      // Consumer logging cannot interrupt cleanup.
    }
  }

  warn(event: string, error: string, fields: DiagnosticFields = {}): void {
    try {
      this.logger?.warn({ ...fields, worker_id: this.worker_id, error }, event);
    } catch {
      // Diagnostics do not participate in execution.
    }
  }
}
