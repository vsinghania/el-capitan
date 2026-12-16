import type { WorkerHandlerRegistration } from '../types/worker.types.js';

export interface WorkerSubscription {
  readonly definition: WorkerHandlerRegistration['definition'];
  readonly definition_version_id: string;
  readonly queue: string;
  readonly handler: WorkerHandlerRegistration['handler'];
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
}

export interface BrokerSession {
  readonly session_signal: AbortSignal;
  close(return_outstanding: boolean, timeout_ms: number): Promise<void>;
}

export interface BrokerSubscriptionRequest {
  readonly tenant_id: string;
  readonly subscriptions: readonly WorkerSubscription[];
  readonly prefetch: number;
  readonly intake_signal: AbortSignal;
  readonly on_delivery: (delivery: WorkerDelivery) => void;
}

export interface BrokerInterface {
  open(request: BrokerSubscriptionRequest): Promise<BrokerSession>;
}
