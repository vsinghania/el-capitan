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
    if (!this.isValidCount(concurrency, MAX_CONCURRENCY) ||
        !this.isValidCount(shutdown_drain_ms, MAX_SHUTDOWN_DRAIN_MS) ||
        options.logger !== undefined && typeof options.logger?.warn !== 'function') {
      throw new ConfigurationError('Invalid worker concurrency, drain interval, or logger');
    }
    return { worker_id: options.worker_id, concurrency, shutdown_drain_ms };
  }

  private static isValidCount(value: number, max: number): boolean {
    return Number.isInteger(value) && value >= 1 && value <= max;
  }
}
