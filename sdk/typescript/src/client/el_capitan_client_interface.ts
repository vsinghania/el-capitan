import type { TaskDefinitionClientInterface } from '../task_definition/task_definition_client_interface.js';
import type { WorkflowDefinitionClientInterface } from '../workflow_definition/workflow_definition_client_interface.js';
import type { TaskClientInterface } from '../task/task_client_interface.js';
import type { WorkflowRunClientInterface } from '../workflow_run/workflow_run_client_interface.js';
import type { SuspensionClientInterface } from '../suspension/suspension_client_interface.js';
import type { ScheduleClientInterface } from '../schedule/schedule_client_interface.js';
import type { TenantClientInterface } from '../tenant/tenant_client_interface.js';

export interface ElCapitanClientInterface {
  readonly task_definitions: TaskDefinitionClientInterface;
  readonly workflow_definitions: WorkflowDefinitionClientInterface;
  readonly tasks: TaskClientInterface;
  readonly workflow_runs: WorkflowRunClientInterface;
  readonly suspensions: SuspensionClientInterface;
  readonly schedules: ScheduleClientInterface;
  readonly tenants: TenantClientInterface;
}
