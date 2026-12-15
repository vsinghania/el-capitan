import type { RequestOptions } from '../common/types/request_options.types.js';
import type { JSONValue } from '../protocol/wire_json.js';

export interface HttpRequest<Result> {
  readonly method: string;
  readonly path: string;
  readonly body?: string;
  readonly idempotency_key?: string;
  readonly correlation_id?: string;
  readonly replay: 'read' | 'durable_mutation' | 'never';
  readonly success_statuses: readonly number[];
  readonly max_response_bytes: number;
  readonly decode: (status: number, json: JSONValue) => Result;
}

export interface HttpTransportInterface {
  execute<Result>(prepare: () => HttpRequest<Result>, options?: RequestOptions): Promise<Result>;
}
