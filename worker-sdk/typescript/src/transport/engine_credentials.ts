import { ConfigurationError } from '../common/errors.js';

export class EngineCredentials {
  static validateKey(api_key: string): void {
    if (typeof api_key !== 'string' || !/^[!-~]{1,256}(?![\s\S])/.test(api_key)) {
      throw new ConfigurationError('A valid API key is required');
    }
  }

  static validate(endpoint: string): string {
    if (typeof endpoint !== 'string' || /[\s\\?#]/u.test(endpoint) ||
        !/^https?:\/\/[^/]+/i.test(endpoint) || /^https?:\/\/[^/]*@/i.test(endpoint)) {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    let url: URL;
    try {
      url = new URL(endpoint);
    } catch {
      throw new ConfigurationError('Expected an HTTP or HTTPS base URL');
    }
    if (url.protocol === 'http:' && url.hostname !== 'localhost' && url.hostname !== '[::1]' &&
        !/^127\.\d+\.\d+\.\d+$/.test(url.hostname)) {
      throw new ConfigurationError('A non-loopback engine endpoint requires HTTPS');
    }
    return url.href.replace(/\/+$/, '');
  }
}
