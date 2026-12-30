import { createHash } from 'node:crypto';
import type { DefinitionReference } from '../task_definition/types/task_definition.types.js';
import type { HandlerOutcome, TaskHandler, WorkerTask } from '../worker/types/worker.types.js';
import { PermanentTaskError } from '../worker/worker_errors.js';
import { WorkerOutcome } from '../worker/worker_outcome.js';

/** Executes the built-in global data.sha256 v1 contract. */
export class Sha256Handler implements TaskHandler {
  readonly definition: DefinitionReference = { scope: 'global', name: 'data.sha256', version: 1n };
  readonly expected_content_hash = 'e09bface94a04f66ae7ca77093f1defc798925638b83b52f135208f3a94bee7f';

  execute(task: WorkerTask, signal: AbortSignal): HandlerOutcome {
    signal.throwIfAborted();
    const value = task.input;
    Sha256Handler.validateInput(value);
    return WorkerOutcome.success({ sha256: createHash('sha256').update(value.value, 'utf8').digest('hex') });
  }

  private static validateInput(value: WorkerTask['input']): asserts value is { readonly value: string } {
    if (!Sha256Handler.isSha256Input(value)) {
      throw new PermanentTaskError('data.sha256 requires a string value');
    }
  }

  private static isSha256Input(value: WorkerTask['input']): value is { readonly value: string } {
    return value !== null && typeof value === 'object' &&
      Object.keys(value).length === 1 && Object.hasOwn(value, 'value') &&
      'value' in value && typeof value.value === 'string';
  }
}
