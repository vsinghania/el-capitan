import { WireJson } from '../protocol/wire_json.js';
import { RetryPolicy } from './retry_policy.js';

export class InvalidResponse extends Error {}
export class InterruptedBody extends Error {}

export class HttpResponseBody {
  static async readJson(response: Response, max_bytes: number) {
    const media_type = response.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
    const stream = response.body;
    if (media_type !== 'application/json' || stream === null) {
      await HttpResponseBody.discard(stream);
      throw new InvalidResponse('Expected an HTTP JSON body');
    }
    const reader = stream.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const chunks: string[] = [];
    let bytes = 0;
    let complete = false;
    try {
      for (;;) {
        let item: ReadableStreamReadResult<Uint8Array>;
        try {
          item = await reader.read();
        } catch (error) {
          const code = RetryPolicy.connectionCode(error);
          if (code === undefined || RetryPolicy.transientConnection(error)) throw new InterruptedBody();
          throw new InvalidResponse('Invalid response stream');
        }
        if (item.done) {
          complete = true;
          break;
        }
        bytes += item.value.byteLength;
        if (bytes > max_bytes) throw new InvalidResponse('Engine response exceeded its byte limit');
        try {
          chunks.push(decoder.decode(item.value, { stream: true }));
        } catch {
          throw new InvalidResponse('Invalid response UTF-8');
        }
      }
      try {
        chunks.push(decoder.decode());
      } catch {
        throw new InvalidResponse('Invalid response UTF-8');
      }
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

  static async discard(stream: ReadableStream<Uint8Array> | null): Promise<void> {
    try {
      await stream?.cancel();
    } catch {
      // The connection can already be closed.
    }
  }
}
