import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  ListTaskDefinitionVersionsQuery,
  ListTaskDefinitionsQuery,
  RegisterTaskDefinitionRequest,
  RegisterTaskDefinitionResult,
  TaskDefinitionPage,
  TaskDefinitionVersion,
  TaskDefinitionVersionPage,
  TaskDefinitionVersionQuery
} from './types/task_definition.types.js';

export interface TaskDefinitionClientInterface {
  register(input: RegisterTaskDefinitionRequest, options?: RequestOptions): Promise<RegisterTaskDefinitionResult>;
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
