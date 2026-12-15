import { WorkflowSdkError } from '../common/errors.js';

export class WorkerAuthenticationError extends WorkflowSdkError {
  constructor() {
    super('The engine rejected the worker API key');
  }
}

export class WorkerProtocolError extends WorkflowSdkError {}
export class PermanentTaskError extends WorkflowSdkError {}
export class CheckpointClosedError extends WorkflowSdkError {}
export class CheckpointRejectedError extends WorkflowSdkError {}
export class CheckpointUncertainError extends WorkflowSdkError {}
