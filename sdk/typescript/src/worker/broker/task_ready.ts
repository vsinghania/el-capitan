// Wire topology from api/schemas/task-ready-v1.json.
export const TASK_READY_VERSION = 1;
export const TASK_READY_TOPOLOGY = Object.freeze({
  content_type: 'application/json',
  max_body_bytes: 1024,
  ready_queue: 'workflow.v1.ready.{tenant_id}.{definition_version_id}',
  quarantine_queue: 'workflow.v1.quarantine.{tenant_id}',
  dead_letter_exchange: 'workflow.v1.dlx.{tenant_id}',
  quorum_queue_type: 'quorum',
  dead_letter_exchange_type: 'direct',
  delivery_limit: 20,
  overflow: 'reject-publish',
  dead_letter_strategy: 'at-least-once'
});

export class TaskReady {
  static readyQueue(tenant_id: string, definition_version_id: string): string {
    return TASK_READY_TOPOLOGY.ready_queue.replace('{tenant_id}', tenant_id)
      .replace('{definition_version_id}', definition_version_id);
  }

  static quarantineQueue(tenant_id: string): string {
    return TASK_READY_TOPOLOGY.quarantine_queue.replace('{tenant_id}', tenant_id);
  }

  static deadLetterExchange(tenant_id: string): string {
    return TASK_READY_TOPOLOGY.dead_letter_exchange.replace('{tenant_id}', tenant_id);
  }
}
