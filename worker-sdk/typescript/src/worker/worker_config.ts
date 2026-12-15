import { ConfigurationError } from '../common/errors.js';
import type { WorkerOptions } from './types/worker.types.js';

export interface WorkerSettings {
  readonly worker_id: string;
  readonly concurrency: number;
  readonly shutdown_drain_ms: number;
}

const MAX_CONCURRENCY = 64;
const DEFAULT_SHUTDOWN_DRAIN_MS = 5000;
const MAX_SHUTDOWN_DRAIN_MS = 300_000;

export class WorkerConfig {
  static fromOptions(options: WorkerOptions): WorkerSettings {
    if (options === null || typeof options !== 'object') {
      throw new ConfigurationError('Worker options are required');
    }
    const concurrency = options.concurrency === undefined ? 1 : options.concurrency;
    const shutdown_drain_ms = options.shutdown_drain_ms === undefined
      ? DEFAULT_SHUTDOWN_DRAIN_MS
      : options.shutdown_drain_ms;
    this.validateIntegerOption('concurrency', concurrency, MAX_CONCURRENCY);
    this.validateIntegerOption('shutdown_drain_ms', shutdown_drain_ms, MAX_SHUTDOWN_DRAIN_MS);
    if (options.logger !== undefined && typeof options.logger?.warn !== 'function') {
      throw new ConfigurationError('The worker logger must expose a warn method');
    }
    return { worker_id: options.worker_id, concurrency, shutdown_drain_ms };
  }

  private static validateIntegerOption(name: string, value: number, max: number): void {
    if (!Number.isInteger(value) || value < 1 || value > max) {
      throw new ConfigurationError(name + ' must be an integer between 1 and ' + max);
    }
  }
}
