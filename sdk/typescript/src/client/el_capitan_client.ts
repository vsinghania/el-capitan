import type { TaskDefinitionClientInterface } from '../task_definition/task_definition_client_interface.js';
import type { WorkflowDefinitionClientInterface } from '../workflow_definition/workflow_definition_client_interface.js';
import type { TaskClientInterface } from '../task/task_client_interface.js';
import type { WorkflowRunClientInterface } from '../workflow_run/workflow_run_client_interface.js';
import type { SuspensionClientInterface } from '../suspension/suspension_client_interface.js';
import type { ScheduleClientInterface } from '../schedule/schedule_client_interface.js';
import type { TenantClientInterface } from '../tenant/tenant_client_interface.js';
import { TaskDefinitionClient } from '../task_definition/task_definition_client.js';
import { WorkflowDefinitionClient } from '../workflow_definition/workflow_definition_client.js';
import { TaskClient } from '../task/task_client.js';
import { WorkflowRunClient } from '../workflow_run/workflow_run_client.js';
import { SuspensionClient } from '../suspension/suspension_client.js';
import { ScheduleClient } from '../schedule/schedule_client.js';
import { TenantClient } from '../tenant/tenant_client.js';
import { PublicApiClient } from '../transport/public_api_client.js';
import type { ClientOptions } from '../common/types/client_options.types.js';
import type { ElCapitanClientInterface } from './el_capitan_client_interface.js';

export class ElCapitanClient implements ElCapitanClientInterface {
  readonly task_definitions: TaskDefinitionClientInterface;
  readonly workflow_definitions: WorkflowDefinitionClientInterface;
  readonly tasks: TaskClientInterface;
  readonly workflow_runs: WorkflowRunClientInterface;
  readonly suspensions: SuspensionClientInterface;
  readonly schedules: ScheduleClientInterface;
  readonly tenants: TenantClientInterface;

  private constructor(api: PublicApiClient) {
    this.task_definitions = new TaskDefinitionClient(api);
    this.workflow_definitions = new WorkflowDefinitionClient(api);
    this.tasks = new TaskClient(api);
    this.workflow_runs = new WorkflowRunClient(api);
    this.suspensions = new SuspensionClient(api);
    this.schedules = new ScheduleClient(api);
    this.tenants = new TenantClient(api);
    Object.freeze(this);
  }

  /** Validate and copy configuration without opening a connection. */
  static create(options: ClientOptions): ElCapitanClient {
    const api = PublicApiClient.create(options);
    return new ElCapitanClient(api);
  }
}
