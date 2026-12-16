import { RequestValidationError } from '../common/errors.js';
import type { RequestOptions } from '../common/types/request_options.types.js';
import { clientOperations } from '../protocol/client-contracts.gen.js';
import type { ContractOperation } from '../protocol/contract.types.js';
import { ProtocolValidator } from '../protocol/protocol_validator.js';
import { WireJson } from '../protocol/wire_json.js';
import type { JSONValue } from '../protocol/wire_json.js';
import type { HttpRequest, HttpTransportInterface } from './http_transport_interface.js';

type OperationName = keyof typeof clientOperations;

interface Parameters {
  readonly path?: object;
  readonly query?: object;
}

interface MutationLimits {
  readonly body_bytes: number;
  readonly json_fields?: Readonly<Record<string, number>>;
  readonly text_field?: { readonly name: string; readonly max_bytes: number };
}

interface ReadOptions extends Parameters {
  readonly max_response_bytes?: number;
}

interface MutationOptions extends Parameters {
  readonly replay: 'durable_mutation' | 'never';
  readonly input: object;
  readonly limits: MutationLimits;
  readonly max_response_bytes?: number;
  readonly allow_correlation?: boolean;
}

export class PublicOperations {
  constructor(private readonly transport: HttpTransportInterface) {}

  read<Result>(name: OperationName, parameters: ReadOptions, options?: RequestOptions): Promise<Result> {
    return this.transport.execute(
      () => this.prepare(name, parameters, 'read', (_status, result: Result) => result),
      options
    );
  }

  mutate<Response, Result>(
    name: OperationName,
    mutation: MutationOptions,
    map_result: (status: number, wire: Response) => Result,
    options?: RequestOptions
  ): Promise<Result> {
    return this.transport.execute(() => this.prepareMutation(name, mutation, map_result), options);
  }

  private prepareMutation<Response, Result>(
    name: OperationName,
    mutation: MutationOptions,
    map_result: (status: number, wire: Response) => Result
  ): HttpRequest<Result> {
    try {
      const fields = WireJson.ownFields(mutation.input);
      const idempotency_key = PublicOperations.operationKey(fields.idempotency_key);
      delete fields.idempotency_key;
      const correlation_id = this.extractCorrelationId(fields, mutation.allow_correlation);
      const body = this.encodeMutationBody(name, fields, mutation.limits);
      const prepared = this.prepare(name, mutation, mutation.replay, map_result);
      return correlation_id === undefined
        ? { ...prepared, body, idempotency_key }
        : {
          ...prepared,
          body,
          idempotency_key,
          correlation_id
        };
    } catch (error) {
      if (error instanceof RequestValidationError) {
        throw error;
      }
      throw new RequestValidationError('Invalid engine request body or request payload limit exceeded');
    }
  }

  private extractCorrelationId(fields: Record<string, unknown>, allowed: boolean | undefined): string | undefined {
    if (!allowed || !Object.hasOwn(fields, 'correlation_id')) {
      return undefined;
    }
    const correlation_id = PublicOperations.operationKey(fields.correlation_id);
    delete fields.correlation_id;
    return correlation_id;
  }

  private encodeMutationBody(
    name: OperationName,
    fields: Record<string, unknown>,
    limits: MutationLimits
  ): string {
    const operation: ContractOperation = clientOperations[name];
    if (!operation.body) {
      throw new TypeError('Missing request schema');
    }
    const wire = ProtocolValidator.encode(operation.body, fields);
    this.validatePayloadLimits(wire, limits);
    return WireJson.stringify(wire, limits.body_bytes, name === 'submitWorkflow' ? 65 : 64);
  }

  private prepare<Response, Result>(
    name: OperationName,
    parameters: ReadOptions,
    replay: HttpRequest<Result>['replay'],
    map_result: (status: number, data: Response) => Result
  ): HttpRequest<Result> {
    const operation: ContractOperation = clientOperations[name];
    let path: string;
    try {
      path = this.requestPath(operation, parameters);
    } catch {
      throw new RequestValidationError('Invalid engine resource reference or pagination query');
    }
    return {
      method: operation.method,
      path,
      replay,
      success_statuses: Object.keys(operation.responses).map(Number),
      max_response_bytes: parameters.max_response_bytes ?? (1 << 20),
      decode: (status, json) => map_result(
        status,
        ProtocolValidator.decode<Response>(operation.responses[status]!, json)
      )
    };
  }

  private requestPath(operation: ContractOperation, parameters: Parameters): string {
    const path_fields = WireJson.ownFields(parameters.path ?? {});
    const query_fields = WireJson.ownFields(parameters.query ?? {});
    let path = operation.path;
    const query = new URLSearchParams();
    for (const { location, name, schema, required } of operation.parameters) {
      const fields = location === 'path' ? path_fields : query_fields;
      if (!Object.hasOwn(fields, name)) {
        if (required) {
          throw new TypeError('Required HTTP parameter is missing');
        }
        continue;
      }
      const value = ProtocolValidator.parameter(schema, fields[name]);
      delete fields[name];
      if (location === 'path') {
        path = this.replacePathParameter(path, name, value);
      } else {
        query.set(name, value);
      }
    }
    if (Object.keys(path_fields).length || Object.keys(query_fields).length || path.includes('{')) {
      throw new TypeError('Unsupported HTTP parameter');
    }
    return query.size ? path + '?' + query.toString() : path;
  }

  private replacePathParameter(path: string, name: string, value: string): string {
    if (value === '.' || value === '..') {
      throw new TypeError('Invalid path segment');
    }
    return path.replace('{' + name + '}', () => encodeURIComponent(value));
  }

  private validatePayloadLimits(wire: JSONValue, limits: MutationLimits): void {
    if (limits.json_fields === undefined && limits.text_field === undefined) {
      return;
    }
    const fields = wire as Record<string, JSONValue>;
    for (const [name, max_bytes] of Object.entries(limits.json_fields ?? {})) {
      const field = fields[name];
      if (field !== undefined) {
        WireJson.stringify(field, max_bytes);
      }
    }
    if (limits.text_field) {
      const value = fields[limits.text_field.name];
      if (typeof value !== 'string' || new TextEncoder().encode(value).length > limits.text_field.max_bytes) {
        throw new RangeError('Text field byte limit exceeded');
      }
    }
  }

  private static operationKey(value: unknown): string {
    if (typeof value !== 'string' || !/^[!-~]{1,128}(?![\s\S])/.test(value)) {
      throw new RequestValidationError('Operation keys must contain 1 to 128 printable ASCII bytes');
    }
    return value;
  }
}
