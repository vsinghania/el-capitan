import { ConfigurationError } from '../common/errors.js';
import type { WorkerOptions } from './types/worker.types.js';

export interface WorkerSettings {
  readonly worker_id: string;
  readonly concurrency_per_subscription: number;
  readonly shutdown_drain_ms: number;
}

const MAX_EXECUTION_SLOTS = 64;
const DEFAULT_SHUTDOWN_DRAIN_MS = 5000;
const MAX_SHUTDOWN_DRAIN_MS = 300_000;

export class WorkerConfig {
  static fromOptions(options: WorkerOptions): WorkerSettings {
    if (options === null || typeof options !== 'object') {
      throw new ConfigurationError('Worker options are required');
    }
    if ('concurrency' in options) {
      throw new ConfigurationError(
        'The concurrency option was replaced by concurrency_per_subscription, which applies to each handler separately'
      );
    }
    const concurrency_per_subscription = options.concurrency_per_subscription === undefined
      ? 1
      : options.concurrency_per_subscription;
    const shutdown_drain_ms = options.shutdown_drain_ms === undefined
      ? DEFAULT_SHUTDOWN_DRAIN_MS
      : options.shutdown_drain_ms;
    this.validateIntegerOption('concurrency_per_subscription', concurrency_per_subscription, MAX_EXECUTION_SLOTS);
    this.validateIntegerOption('shutdown_drain_ms', shutdown_drain_ms, MAX_SHUTDOWN_DRAIN_MS);
    if (options.logger !== undefined && typeof options.logger?.warn !== 'function') {
      throw new ConfigurationError('The worker logger must expose a warn method');
    }
    return { worker_id: options.worker_id, concurrency_per_subscription, shutdown_drain_ms };
  }

  static validateExecutionSlots(settings: WorkerSettings, subscription_count: number): void {
    if (subscription_count * settings.concurrency_per_subscription > MAX_EXECUTION_SLOTS) {
      throw new ConfigurationError(
        'Worker handlers multiplied by concurrency_per_subscription must not exceed ' + MAX_EXECUTION_SLOTS
      );
    }
  }

  private static validateIntegerOption(name: string, value: number, max: number): void {
    if (!Number.isInteger(value) || value < 1 || value > max) {
      throw new ConfigurationError(name + ' must be an integer between 1 and ' + max);
    }
  }
}
