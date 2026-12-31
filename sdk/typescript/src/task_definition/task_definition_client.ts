import type { RequestOptions } from '../common/types/request_options.types.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { TaskDefinitionResponse as Response } from './task_definition_response.js';
import type { TaskDefinitionClientInterface } from './task_definition_client_interface.js';
import type {
  ListTaskDefinitionVersionsQuery,
  ListTaskDefinitionsQuery,
  RegisterTaskDefinitionRequest,
  RegisterTaskDefinitionResult,
  TaskDefinition,
  TaskDefinitionPage,
  TaskDefinitionVersion,
  TaskDefinitionVersionPage,
  TaskDefinitionVersionQuery,
  TaskDefinitionVersionSummary,
  UpdateTaskDefinitionRequest
} from './types/task_definition.types.js';

const MAX_SCHEMA_BYTES = 64 << 10;
const REGISTRATION_BODY_BYTES = 5 * MAX_SCHEMA_BYTES + (8 << 10);
const UPDATE_BODY_BYTES = 4 << 10;

export class TaskDefinitionClient implements TaskDefinitionClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  register(input: RegisterTaskDefinitionRequest, options?: RequestOptions): Promise<RegisterTaskDefinitionResult> {
    return this.api.execute(
      () => {
        const fields = Request.fields(
          input,
          'idempotency_key',
          'name',
          'display_name',
          'input_schema',
          'output_schema',
          'checkpoint_schema',
          'suspension',
          'default_execution_policy'
        );
        Request.checkJsonSize(fields.input_schema, MAX_SCHEMA_BYTES);
        Request.checkJsonSize(fields.output_schema, MAX_SCHEMA_BYTES);
        if (Object.hasOwn(fields, 'checkpoint_schema')) {
          Request.checkJsonSize(fields.checkpoint_schema, MAX_SCHEMA_BYTES);
        }
        return {
          method: 'POST',
          path: '/v1/task-definitions',
          ...Request.mutation(fields, REGISTRATION_BODY_BYTES),
          replayable: true,
          success_statuses: [200, 201],
          decode: (status, json) => ({ version: Response.taskDefinitionVersionSummary(json), created: status === 201 })
        };
      },
      options
    );
  }

  update(name: string, input: UpdateTaskDefinitionRequest, options?: RequestOptions): Promise<TaskDefinition> {
    return this.api.execute(
      () => ({
        method: 'PATCH',
        path: this.definitionPath(name),
        body: Request.body(Request.fields(input, 'display_name'), UPDATE_BODY_BYTES, 1),
        // A repeated update can overwrite a concurrent change.
        replayable: false,
        success_statuses: [200],
        decode: (_status, json) => Response.updatedTaskDefinition(json, name)
      }),
      options
    );
  }

  list(query: ListTaskDefinitionsQuery = {}, options?: RequestOptions): Promise<TaskDefinitionPage> {
    return this.api.get(
      () => Request.query('/v1/task-definitions', query, 'limit', 'after_name', 'scope'),
      json => Response.taskDefinitionPage(json),
      options
    );
  }

  listVersions(
    name: string,
    query: ListTaskDefinitionVersionsQuery = {},
    options?: RequestOptions
  ): Promise<TaskDefinitionVersionPage> {
    return this.api.get(
      () => Request.query(this.versionsPath(name), query, 'limit', 'after_version', 'scope'),
      json => Response.taskDefinitionVersionPage(json),
      options
    );
  }

  getVersion(
    name: string,
    version: bigint,
    query: TaskDefinitionVersionQuery = {},
    options?: RequestOptions
  ): Promise<TaskDefinitionVersion> {
    return this.api.get(
      () => Request.query(this.versionsPath(name) + '/' + Request.versionSegment(version), query, 'scope'),
      json => Response.taskDefinitionVersion(json),
      options
    );
  }

  private versionsPath(name: string): string {
    return this.definitionPath(name) + '/versions';
  }

  private definitionPath(name: string): string {
    return '/v1/task-definitions/' + Request.nameSegment(name);
  }
}
