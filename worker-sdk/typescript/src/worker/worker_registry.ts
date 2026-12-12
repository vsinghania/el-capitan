import { ConfigurationError } from '../common/errors.js';
import { taskReadyTopology } from '../protocol/amqp-models.gen.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { workerOperations } from '../protocol/worker-contracts.gen.js';
import type { DefinitionReference } from '../task_definition/types/task_definition.types.js';
import type { WorkerSubscription } from './broker/broker_interface.js';
import type { WorkerHandlerRegistration } from './types/worker.types.js';
import { WorkerProtocolError } from './worker_errors.js';

export interface RegistrationResult {
  readonly tenant_id: string;
  readonly subscriptions: readonly {
    definition: DefinitionReference;
    definition_version_id: string;
    content_hash: string;
    queue: string;
  }[];
}

export class WorkerRegistry {
  private constructor(private readonly handlers: readonly WorkerHandlerRegistration[]) {}

  static create(worker_id: string, handlers: readonly WorkerHandlerRegistration[]): WorkerRegistry {
    try {
      if (!Array.isArray(handlers)) throw new TypeError();
      const copied = (handlers as readonly WorkerHandlerRegistration[]).map(entry => {
        const { definition, handler, expected_content_hash } = entry;
        if (typeof handler !== 'function' ||
            expected_content_hash !== undefined && (typeof expected_content_hash !== 'string' ||
              !/^[0-9a-f]{64}$/.test(expected_content_hash))) {
          throw new TypeError();
        }
        const reference = Object.freeze({ ...definition, scope: definition.scope === undefined ? 'tenant' : definition.scope });
        return { definition: reference, handler, expected_content_hash };
      });
      const seen = new Set<string>();
      for (const { definition } of copied) {
        const key = WorkerRegistry.key(definition);
        if (seen.has(key)) throw new TypeError();
        seen.add(key);
      }
      copied.sort((first, second) => WorkerRegistry.compare(first.definition, second.definition));
      ProtocolValidator.encode(workerOperations.registerWorker.body, {
        worker_id, capabilities: copied.map(entry => entry.definition)
      });
      return new WorkerRegistry(copied.map(entry => entry.expected_content_hash === undefined
        ? { handler: entry.handler, definition: entry.definition }
        : { ...entry, expected_content_hash: entry.expected_content_hash }));
    } catch {
      throw new ConfigurationError('Invalid worker ID or handler registration');
    }
  }

  capabilities(): readonly DefinitionReference[] {
    return this.handlers.map(entry => entry.definition);
  }

  resolve(registration: RegistrationResult): WorkerSubscription[] {
    if (registration.tenant_id === 'system' || registration.subscriptions.length !== this.handlers.length) {
      throw new WorkerProtocolError('The engine returned an incompatible worker registration');
    }
    const version_ids = new Set<string>();
    return registration.subscriptions.map((subscription, index) => {
      const configured = this.handlers[index]!;
      const expected_queue = taskReadyTopology.readyQueue.replace('{tenant_id}', registration.tenant_id)
        .replace('{definition_version_id}', subscription.definition_version_id);
      if (WorkerRegistry.key(subscription.definition) !== WorkerRegistry.key(configured.definition) ||
          configured.expected_content_hash !== undefined && configured.expected_content_hash !== subscription.content_hash ||
          version_ids.has(subscription.definition_version_id) || subscription.queue !== expected_queue) {
        throw new WorkerProtocolError('The engine returned an incompatible worker subscription');
      }
      version_ids.add(subscription.definition_version_id);
      return {
        definition: configured.definition, definition_version_id: subscription.definition_version_id,
        queue: subscription.queue, handler: configured.handler
      };
    });
  }

  private static key(definition: DefinitionReference): string {
    return [definition.scope, definition.name, definition.version.toString()].join(':');
  }

  private static compare(first: DefinitionReference, second: DefinitionReference): number {
    if (first.scope !== second.scope) return first.scope === 'global' ? -1 : 1;
    if (first.name !== second.name) return first.name < second.name ? -1 : 1;
    return first.version === second.version ? 0 : first.version < second.version ? -1 : 1;
  }
}
