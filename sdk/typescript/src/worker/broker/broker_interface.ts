import type { DefinitionReference } from '../../task_definition/types/task_definition.types.js';
import type { TaskHandler } from '../types/worker.types.js';

export interface WorkerSubscription {
  readonly definition: DefinitionReference;
  readonly definition_version_id: string;
  readonly queue: string;
  /** Bound to the registered handler instance. */
  readonly execute: TaskHandler['execute'];
}

export interface WorkerDelivery {
  readonly subscription: WorkerSubscription;
  readonly session_signal: AbortSignal;
  readonly body: Uint8Array;
  readonly content_type?: string;
  readonly message_id?: string;
  readonly routing_key: string;
  acknowledge(): void;
  reject(requeue: boolean): void;
  /** Give an unclaimed delivery to another worker once this session has no consumers. */
  returnUnclaimed(): void;
}

export interface BrokerSession {
  readonly session_signal: AbortSignal;
  /** Stop new deliveries and keep the session open to settle claimed ones. */
  stopConsumers(timeout_ms: number): Promise<void>;
  close(timeout_ms: number): Promise<void>;
}

export interface BrokerSubscriptionRequest {
  readonly tenant_id: string;
  readonly subscriptions: readonly WorkerSubscription[];
  readonly prefetch: number;
  readonly intake_signal: AbortSignal;
  readonly shutdown_drain_ms: number;
  readonly on_delivery: (delivery: WorkerDelivery) => void;
}

export interface BrokerInterface {
  open(request: BrokerSubscriptionRequest): Promise<BrokerSession>;
}
