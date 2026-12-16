export interface RequestDiagnostics {
  readonly attempts: number;
  readonly outcome_unknown: boolean;
}

export class WorkflowSdkError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class ConfigurationError extends WorkflowSdkError {}
export class RequestValidationError extends WorkflowSdkError {}

export class TransportError extends WorkflowSdkError {
  constructor(message: string, readonly diagnostics: RequestDiagnostics) {
    super(message);
  }
}

export class RequestTimeoutError extends TransportError {}
export class RequestCancelledError extends TransportError {}

export class ProtocolError extends WorkflowSdkError {
  constructor(message: string, readonly diagnostics: RequestDiagnostics) {
    super(message);
  }
}

export class APIError extends WorkflowSdkError {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
    readonly diagnostics: RequestDiagnostics
  ) {
    super(`Engine API returned HTTP ${status}`);
  }
}
