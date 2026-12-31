import type { RequestOptions } from '../common/types/request_options.types.js';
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
  UpdateTaskDefinitionRequest
} from './types/task_definition.types.js';

export interface TaskDefinitionClientInterface {
  register(input: RegisterTaskDefinitionRequest, options?: RequestOptions): Promise<RegisterTaskDefinitionResult>;
  /**
   * Change metadata without registering a version. Global definitions cannot be
   * changed. Updates are never retried. Read the definition before repeating one
   * whose outcome is unknown.
   */
  update(name: string, input: UpdateTaskDefinitionRequest, options?: RequestOptions): Promise<TaskDefinition>;
  list(query?: ListTaskDefinitionsQuery, options?: RequestOptions): Promise<TaskDefinitionPage>;
  listVersions(
    name: string,
    query?: ListTaskDefinitionVersionsQuery,
    options?: RequestOptions
  ): Promise<TaskDefinitionVersionPage>;
  getVersion(
    name: string,
    version: bigint,
    query?: TaskDefinitionVersionQuery,
    options?: RequestOptions
  ): Promise<TaskDefinitionVersion>;
}
