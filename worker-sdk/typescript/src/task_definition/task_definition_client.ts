import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicOperations } from '../transport/public_operations.js';
import type { TaskDefinitionClientInterface } from './task_definition_client_interface.js';
import type {
  ListTaskDefinitionVersionsQuery,
  ListTaskDefinitionsQuery,
  RegisterTaskDefinitionRequest,
  RegisterTaskDefinitionResult,
  TaskDefinitionPage,
  TaskDefinitionVersion,
  TaskDefinitionVersionPage,
  TaskDefinitionVersionQuery,
  TaskDefinitionVersionSummary
} from './types/task_definition.types.js';

const MAX_SCHEMA_BYTES = 64 << 10;
const REGISTRATION_BODY_BYTES = 5 * MAX_SCHEMA_BYTES + (8 << 10);

export class TaskDefinitionClient implements TaskDefinitionClientInterface {
  constructor(private readonly operations: PublicOperations) {}

  register(input: RegisterTaskDefinitionRequest, options?: RequestOptions): Promise<RegisterTaskDefinitionResult> {
    return this.operations.mutate<TaskDefinitionVersionSummary, RegisterTaskDefinitionResult>(
      'registerTaskDefinition',
      {
        input,
        replay: 'durable_mutation',
        limits: {
          body_bytes: REGISTRATION_BODY_BYTES,
          json_fields: {
            input_schema: MAX_SCHEMA_BYTES,
            output_schema: MAX_SCHEMA_BYTES,
            checkpoint_schema: MAX_SCHEMA_BYTES
          }
        }
      },
      (status, version) => ({ version, created: status === 201 }),
      options
    );
  }

  list(query: ListTaskDefinitionsQuery = {}, options?: RequestOptions): Promise<TaskDefinitionPage> {
    return this.operations.read('listTaskDefinitions', { query }, options);
  }

  listVersions(
    name: string,
    query: ListTaskDefinitionVersionsQuery = {},
    options?: RequestOptions
  ): Promise<TaskDefinitionVersionPage> {
    return this.operations.read('listTaskDefinitionVersions', { path: { name }, query }, options);
  }

  getVersion(
    name: string,
    version: bigint,
    query: TaskDefinitionVersionQuery = {},
    options?: RequestOptions
  ): Promise<TaskDefinitionVersion> {
    return this.operations.read('getTaskDefinitionVersion', { path: { name, version }, query }, options);
  }
}
