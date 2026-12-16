import { TASK_READY_TOPOLOGY, TASK_READY_VERSION } from './broker/task_ready.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import { WireJson } from '../protocol/wire_json.js';
import type { WorkerDelivery } from './broker/broker_interface.js';

export interface TaskDispatch {
  readonly version: number;
  readonly dispatch_id: string;
  readonly task_id: string;
  readonly tenant_id: string;
  readonly definition_version_id: string;
}

export class WorkerNotification {
  static decode(delivery: WorkerDelivery, tenant_id: string): TaskDispatch {
    this.validateDeliveryMetadata(delivery);
    const source = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(delivery.body);
    const fields = Fields.exact(
      WireJson.parse(source),
      'version',
      'dispatch_id',
      'task_id',
      'tenant_id',
      'definition_version_id'
    );
    const notification: TaskDispatch = {
      version: Fields.integer(fields.version, TASK_READY_VERSION, TASK_READY_VERSION),
      dispatch_id: Fields.id(fields.dispatch_id),
      task_id: Fields.id(fields.task_id),
      tenant_id: Fields.id(fields.tenant_id),
      definition_version_id: Fields.versionId(fields.definition_version_id)
    };
    this.validateDispatchIdentity(notification, delivery, tenant_id);
    return notification;
  }

  private static validateDeliveryMetadata(delivery: WorkerDelivery): void {
    if (delivery.body.byteLength > TASK_READY_TOPOLOGY.max_body_bytes ||
        delivery.content_type !== TASK_READY_TOPOLOGY.content_type ||
        delivery.routing_key !== delivery.subscription.queue) {
      throw new TypeError('Invalid delivery metadata');
    }
  }

  private static validateDispatchIdentity(
    notification: TaskDispatch,
    delivery: WorkerDelivery,
    tenant_id: string
  ): void {
    if (notification.tenant_id !== tenant_id ||
        notification.definition_version_id !== delivery.subscription.definition_version_id ||
        notification.dispatch_id !== delivery.message_id) {
      throw new TypeError('Delivery does not match its subscription');
    }
  }
}
