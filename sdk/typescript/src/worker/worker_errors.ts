import { ElCapitanSdkError } from '../common/errors.js';

export class WorkerAuthenticationError extends ElCapitanSdkError {
  constructor() {
    super('The engine rejected the worker API key');
  }
}

export class WorkerProtocolError extends ElCapitanSdkError {}
export class PermanentTaskError extends ElCapitanSdkError {}
export class CheckpointClosedError extends ElCapitanSdkError {}
export class CheckpointRejectedError extends ElCapitanSdkError {}
export class CheckpointUncertainError extends ElCapitanSdkError {}
