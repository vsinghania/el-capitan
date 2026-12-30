export interface RequestDiagnostics {
  readonly attempts: number;
  readonly outcome_unknown: boolean;
}

export class ElCapitanSdkError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class ConfigurationError extends ElCapitanSdkError {}
export class RequestValidationError extends ElCapitanSdkError {}

export class TransportError extends ElCapitanSdkError {
  constructor(message: string, readonly diagnostics: RequestDiagnostics) {
    super(message);
  }
}

export class RequestTimeoutError extends TransportError {}
export class RequestCancelledError extends TransportError {}

export class ProtocolError extends ElCapitanSdkError {
  constructor(message: string, readonly diagnostics: RequestDiagnostics) {
    super(message);
  }
}

export class APIError extends ElCapitanSdkError {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
    readonly diagnostics: RequestDiagnostics
  ) {
    super(`Engine API returned HTTP ${status}`);
  }
}
