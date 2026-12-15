import { ConfigurationError } from '../common/errors.js';

export interface EngineConnection {
  readonly endpoint: string;
  readonly api_key: string;
}

export class EngineCredentials {
  static validateKey(api_key: string): void {
    if (typeof api_key !== 'string' || !/^[!-~]{1,256}(?![\s\S])/.test(api_key)) {
      throw new ConfigurationError('A valid API key is required');
    }
  }

  static validate(endpoint: string): string {
    if (!this.isEngineBaseUrl(endpoint)) {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    let url: URL;
    try {
      url = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    if (url.protocol === 'http:' && !this.isLoopbackHostname(url.hostname)) {
      throw new ConfigurationError('A non-loopback engine endpoint requires HTTPS');
    }
    return url.href.replace(/\/+$/, '');
  }

  private static isEngineBaseUrl(endpoint: unknown): boolean {
    return typeof endpoint === 'string' && !/[\s\\?#]/u.test(endpoint) &&
      /^https?:\/\/[^/]+/i.test(endpoint) && !/^https?:\/\/[^/]*@/i.test(endpoint);
  }

  private static isLoopbackHostname(hostname: string): boolean {
    return hostname === 'localhost' || hostname === '[::1]' || /^127\.\d+\.\d+\.\d+$/.test(hostname);
  }
}
