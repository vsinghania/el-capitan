import { ConfigurationError } from '../common/errors.js';

export class EngineCredentials {
  static validateKey(api_key: string): void {
    if (typeof api_key !== 'string' || !/^[!-~]{1,256}(?![\s\S])/.test(api_key)) {
      throw new ConfigurationError('A valid API key is required');
    }
  }

  /** Returns the normalized base URL. Only the exact `insecure_http_origin` may use plain HTTP outside loopback. */
  static validate(endpoint: string, insecure_http_origin?: string): string {
    this.validateInsecureOrigin(insecure_http_origin);
    if (!this.isEngineBaseUrl(endpoint)) {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    let url: URL;
    try {
      url = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    if (url.protocol === 'http:' && !this.isLoopbackHostname(url.hostname) && url.origin !== insecure_http_origin) {
      throw new ConfigurationError('A non-loopback engine endpoint requires HTTPS');
    }
    return url.href.replace(/\/+$/, '');
  }

  /** Requires the canonical form, so that a mistake is reported here and not as a rejected endpoint. */
  private static validateInsecureOrigin(origin: unknown): void {
    if (origin === undefined) {
      return;
    }
    if (typeof origin !== 'string' || !origin.startsWith('http://') || !URL.canParse(origin) ||
        new URL(origin).origin !== origin) {
      throw new ConfigurationError('insecure_http_origin must be an HTTP origin such as http://engine:8080');
    }
  }

  private static isEngineBaseUrl(endpoint: unknown): boolean {
    return typeof endpoint === 'string' && !/[\s\\?#]/u.test(endpoint) &&
      /^https?:\/\/[^/]+/i.test(endpoint) && !/^https?:\/\/[^/]*@/i.test(endpoint);
  }

  private static isLoopbackHostname(hostname: string): boolean {
    return hostname === 'localhost' || hostname === '[::1]' || /^127\.\d+\.\d+\.\d+$/.test(hostname);
  }
}
