import { ConfigurationError } from '../common/errors.js';
import { TaskReady } from './broker/task_ready.js';
import type { RegisteredSubscription, RegistrationResult } from './worker_api_interface.js';
import { WorkerDocuments } from './worker_documents.js';
import type { DefinitionReference } from '../task_definition/types/task_definition.types.js';
import type { WorkerSubscription } from './broker/broker_interface.js';
import type { TaskHandler } from './types/worker.types.js';
import { WorkerProtocolError } from './worker_errors.js';

interface RegisteredHandler {
  readonly definition: DefinitionReference;
  readonly execute: TaskHandler['execute'];
  readonly expected_content_hash?: string;
}

export class WorkerRegistry {
  private constructor(private readonly handlers: readonly RegisteredHandler[]) {}

  static create(worker_id: string, handlers: readonly TaskHandler[]): WorkerRegistry {
    try {
      if (!Array.isArray(handlers)) {
        throw new TypeError();
      }
      const registered: RegisteredHandler[] = [];
      for (let index = 0; index < handlers.length; index++) {
        registered.push(this.registerHandler(handlers[index]!));
      }
      this.validateDistinctDefinitions(registered);
      registered.sort((first, second) => this.compareDefinitions(first.definition, second.definition));
      const registry = new WorkerRegistry(registered);
      WorkerDocuments.registrationFields({ worker_id, capabilities: registry.capabilities() });
      return registry;
    } catch {
      throw new ConfigurationError('Invalid worker ID or handler registration');
    }
  }

  capabilities(): readonly DefinitionReference[] {
    return this.handlers.map(entry => entry.definition);
  }

  resolveWorkerSubscriptions(registration: RegistrationResult): WorkerSubscription[] {
    if (registration.tenant_id === 'system' || registration.subscriptions.length !== this.handlers.length) {
      throw new WorkerProtocolError('The engine returned an incompatible worker registration');
    }

    const version_ids = new Set<string>();
    const subscriptions: WorkerSubscription[] = [];
    for (const [index, subscription] of registration.subscriptions.entries()) {
      const configured = this.handlers[index]!;
      if (!WorkerRegistry.matchesSubscription(configured, subscription, registration.tenant_id) ||
          version_ids.has(subscription.definition_version_id)) {
        throw new WorkerProtocolError('The engine returned an incompatible worker subscription');
      }
      version_ids.add(subscription.definition_version_id);
      subscriptions.push({
        definition: configured.definition,
        definition_version_id: subscription.definition_version_id,
        queue: subscription.queue,
        execute: configured.execute
      });
    }
    return subscriptions;
  }

  /** Snapshot the metadata and keep the instance as the receiver of `execute`. */
  private static registerHandler(handler: TaskHandler): RegisteredHandler {
    const { definition, execute, expected_content_hash } = handler;
    if (typeof execute !== 'function' || !this.isValidContentHash(expected_content_hash)) {
      throw new TypeError();
    }
    const reference = Object.freeze({
      ...definition,
      scope: definition.scope === undefined ? 'tenant' : definition.scope
    });
    return {
      definition: reference,
      execute: execute.bind(handler),
      ...(expected_content_hash === undefined ? {} : { expected_content_hash })
    };
  }

  private static isValidContentHash(hash: unknown): boolean {
    return hash === undefined || (typeof hash === 'string' && /^[0-9a-f]{64}$/.test(hash));
  }

  private static validateDistinctDefinitions(handlers: readonly RegisteredHandler[]): void {
    const seen = new Set<string>();
    for (const { definition } of handlers) {
      const key = this.definitionKey(definition);
      if (seen.has(key)) {
        throw new TypeError();
      }
      seen.add(key);
    }
  }

  private static matchesSubscription(
    configured: RegisteredHandler,
    subscription: RegisteredSubscription,
    tenant_id: string
  ): boolean {
    const expected_queue = TaskReady.readyQueue(tenant_id, subscription.definition_version_id);
    return this.definitionKey(subscription.definition) === this.definitionKey(configured.definition) &&
      this.matchesExpectedContentHash(configured, subscription) &&
      subscription.queue === expected_queue;
  }

  private static matchesExpectedContentHash(
    configured: RegisteredHandler,
    subscription: RegisteredSubscription
  ): boolean {
    return configured.expected_content_hash === undefined ||
      configured.expected_content_hash === subscription.content_hash;
  }

  private static definitionKey(definition: DefinitionReference): string {
    return [definition.scope, definition.name, definition.version.toString()].join(':');
  }

  private static compareDefinitions(first: DefinitionReference, second: DefinitionReference): number {
    if (first.scope !== second.scope) {
      return first.scope === 'global' ? -1 : 1;
    }
    if (first.name !== second.name) {
      return first.name < second.name ? -1 : 1;
    }
    if (first.version === second.version) {
      return 0;
    }
    return first.version < second.version ? -1 : 1;
  }
}
