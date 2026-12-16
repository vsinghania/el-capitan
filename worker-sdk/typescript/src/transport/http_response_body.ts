import { WireJson } from '../protocol/wire_json.js';
import { HttpConnectionFailure } from './http_connection_failure.js';

export class InvalidResponse extends Error {}
export class InterruptedBody extends Error {}

export class HttpResponse {
  readonly status: number;
  readonly headers: Headers;

  constructor(private readonly response: Response, readonly sent_at_ms: number) {
    this.status = response.status;
    this.headers = response.headers;
  }

  async readJson(max_bytes: number) {
    const media_type = this.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
    const stream = this.response.body;
    if (media_type !== 'application/json' || stream === null) {
      await this.discard();
      throw new InvalidResponse('Expected an HTTP JSON body');
    }
    const reader = stream.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const chunks: string[] = [];
    let received_bytes = 0;
    let complete = false;
    try {
      for (;;) {
        let item: ReadableStreamReadResult<Uint8Array>;
        try {
          item = await reader.read();
        } catch (error) {
          const code = HttpConnectionFailure.connectionCode(error);
          if (code === undefined || HttpConnectionFailure.transientConnection(error)) {
            throw new InterruptedBody();
          }
          throw new InvalidResponse('Invalid response stream');
        }
        if (item.done) {
          complete = true;
          break;
        }
        received_bytes += item.value.byteLength;
        if (received_bytes > max_bytes) {
          throw new InvalidResponse('Engine response exceeded its byte limit');
        }
        chunks.push(HttpResponse.decodeUtf8(decoder, item.value));
      }
      chunks.push(HttpResponse.decodeUtf8(decoder));
      return WireJson.parse(chunks.join(''), 72);
    } finally {
      if (!complete) {
        try {
          await reader.cancel();
        } catch {
          // An interrupted body can already be closed.
        }
      }
      reader.releaseLock();
    }
  }

  private static decodeUtf8(decoder: TextDecoder, bytes?: Uint8Array): string {
    try {
      return bytes === undefined ? decoder.decode() : decoder.decode(bytes, { stream: true });
    } catch {
      throw new InvalidResponse('Invalid response UTF-8');
    }
  }

  async discard(): Promise<void> {
    try {
      await this.response.body?.cancel();
    } catch {
      // The connection can already be closed.
    }
  }
}
