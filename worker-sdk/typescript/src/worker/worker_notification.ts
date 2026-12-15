import { taskReadySchema, taskReadyTopology } from '../protocol/amqp-models.gen.js';
import type { TaskReadyNotification } from '../protocol/amqp-models.gen.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { WireJson } from '../protocol/wire_json.js';
import type { WorkerDelivery } from './broker/broker_interface.js';

export type TaskDispatch = Omit<TaskReadyNotification, 'version'> & { version: number };

export class WorkerNotification {
  static decode(delivery: WorkerDelivery, tenant_id: string): TaskDispatch {
    this.validateDeliveryMetadata(delivery);
    const source = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(delivery.body);
    const notification = ProtocolValidator.decodeStrict<TaskDispatch>(taskReadySchema, WireJson.parse(source));
    this.validateDispatchIdentity(notification, delivery, tenant_id);
    return notification;
  }

  private static validateDeliveryMetadata(delivery: WorkerDelivery): void {
    if (delivery.body.byteLength > taskReadyTopology.maxBodyBytes ||
        delivery.content_type !== taskReadyTopology.contentType ||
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
