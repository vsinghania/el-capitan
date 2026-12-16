export class HttpConnectionFailure {
  static transientConnection(error: unknown): boolean {
    const code = HttpConnectionFailure.connectionCode(error);
    switch (code) {
      case 'ECONNREFUSED':
      case 'ECONNRESET':
      case 'ECONNABORTED':
      case 'EHOSTUNREACH':
      case 'ENETUNREACH':
      case 'EPIPE':
      case 'EAI_AGAIN':
      case 'ETIMEDOUT':
      case 'UND_ERR_CONNECT_TIMEOUT':
      case 'UND_ERR_HEADERS_TIMEOUT':
      case 'UND_ERR_BODY_TIMEOUT':
      case 'UND_ERR_SOCKET':
      case 'UND_ERR_RES_CONTENT_LENGTH_MISMATCH':
        return true;
      default:
        return false;
    }
  }

  static connectionCode(error: unknown): string | undefined {
    if (error instanceof AggregateError) {
      for (const cause of error.errors as unknown[]) {
        if (HttpConnectionFailure.transientConnection(cause)) {
          return 'ECONNREFUSED';
        }
      }
      return undefined;
    }
    if (!(error instanceof Error)) {
      return undefined;
    }
    if ('code' in error && typeof error.code === 'string') {
      return error.code;
    }
    if (error.cause instanceof Error && error.cause !== error) {
      return HttpConnectionFailure.connectionCode(error.cause);
    }
    return undefined;
  }
}
