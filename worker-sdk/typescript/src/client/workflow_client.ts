import type { TaskDefinitionClientInterface } from '../task_definition/task_definition_client_interface.js';
import type { WorkflowDefinitionClientInterface } from '../workflow_definition/workflow_definition_client_interface.js';
import type { TaskClientInterface } from '../task/task_client_interface.js';
import type { WorkflowRunClientInterface } from '../workflow_run/workflow_run_client_interface.js';
import type { SuspensionClientInterface } from '../suspension/suspension_client_interface.js';
import { TaskDefinitionClient } from '../task_definition/task_definition_client.js';
import { WorkflowDefinitionClient } from '../workflow_definition/workflow_definition_client.js';
import { TaskClient } from '../task/task_client.js';
import { WorkflowRunClient } from '../workflow_run/workflow_run_client.js';
import { SuspensionClient } from '../suspension/suspension_client.js';
import { HttpTransport } from '../transport/http_transport.js';
import { PublicOperations } from '../transport/public_operations.js';
import type { ClientOptions } from '../common/types/client_options.types.js';
import type { WorkflowClientInterface } from './workflow_client_interface.js';

export class WorkflowClient implements WorkflowClientInterface {
  readonly task_definitions: TaskDefinitionClientInterface;
  readonly workflow_definitions: WorkflowDefinitionClientInterface;
  readonly tasks: TaskClientInterface;
  readonly workflow_runs: WorkflowRunClientInterface;
  readonly suspensions: SuspensionClientInterface;

  private constructor(operations: PublicOperations) {
    this.task_definitions = new TaskDefinitionClient(operations);
    this.workflow_definitions = new WorkflowDefinitionClient(operations);
    this.tasks = new TaskClient(operations);
    this.workflow_runs = new WorkflowRunClient(operations);
    this.suspensions = new SuspensionClient(operations);
    Object.freeze(this);
  }

  /** Validate and copy configuration without opening a connection. */
  static create(options: ClientOptions): WorkflowClient {
    const transport = HttpTransport.create(options);
    return new WorkflowClient(new PublicOperations(transport));
  }
}
