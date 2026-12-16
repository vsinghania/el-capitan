import { RequestValidationError } from '../common/errors.js';
import { LosslessNumber } from '../common/lossless_number.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import { WireJson } from '../protocol/wire_json.js';

type MutationBody = {
  readonly body: string;
  readonly idempotency_key: string;
  readonly correlation_id?: string;
};

export class PublicRequestFields {
  static idSegment(value: unknown): string {
    try {
      return encodeURIComponent(Fields.id(value));
    } catch {
      throw new RequestValidationError('Invalid engine resource identifier');
    }
  }

  static nameSegment(value: unknown): string {
    try {
      return encodeURIComponent(Fields.name(value));
    } catch {
      throw new RequestValidationError('Invalid engine definition name');
    }
  }

  static versionSegment(value: unknown): string {
    try {
      return this.version(value, 1n).source;
    } catch {
      throw new RequestValidationError('Invalid engine definition version');
    }
  }

  static version(value: unknown, minimum = -(1n << 63n)): LosslessNumber {
    if (typeof value !== 'bigint' || value < minimum || value >= 1n << 63n) {
      throw new RangeError('Expected a signed 64-bit bigint');
    }
    return LosslessNumber.create(value.toString());
  }

  static definitionReference(value: unknown): object {
    const fields = this.fields(value, 'name', 'version', 'scope');
    fields.version = this.version(fields.version);
    return fields;
  }

  static fields(value: unknown, ...allowed: string[]): Record<string, unknown> {
    const fields = WireJson.ownFields(value);
    for (const key of Object.keys(fields)) {
      if (!allowed.includes(key)) {
        throw new TypeError('Unexpected request field');
      }
    }
    return fields;
  }

  static query(path: string, query: object, ...names: string[]): string {
    try {
      const fields = this.fields(query, ...names);
      const params = new URLSearchParams();
      for (const name of names) {
        if (Object.hasOwn(fields, name)) {
          params.set(name, this.queryValue(name, fields[name]));
        }
      }
      return params.size > 0 ? path + '?' + params.toString() : path;
    } catch {
      throw new RequestValidationError('Invalid engine pagination or filter query');
    }
  }

  private static queryValue(name: string, value: unknown): string {
    switch (name) {
      case 'limit':
        return this.queryInteger(value, 100);
      case 'after_number':
        return this.queryInteger(value, Number.MAX_SAFE_INTEGER);
      case 'after_version':
        return this.version(value, 1n).source;
      case 'after_name':
        return Fields.name(value);
      case 'after_id':
      case 'after_key':
        return Fields.id(value);
      case 'scope':
        return Fields.oneOf(value, 'tenant', 'global');
      default:
        return Fields.string(value);
    }
  }

  private static queryInteger(value: unknown, maximum: number): string {
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > maximum) {
      throw new RangeError('Invalid pagination integer');
    }
    return String(value);
  }

  static mutation(
    fields: Record<string, unknown>,
    max_bytes: number,
    correlation_allowed = false,
    max_depth = 64
  ): MutationBody {
    const idempotency_key = this.operationKey(fields.idempotency_key);
    delete fields.idempotency_key;
    let correlation_id: string | undefined;
    if (correlation_allowed && Object.hasOwn(fields, 'correlation_id')) {
      correlation_id = this.operationKey(fields.correlation_id);
      delete fields.correlation_id;
    }
    const body = WireJson.stringify(WireJson.fromApplication(fields, false, max_bytes, max_depth), max_bytes, max_depth);
    return correlation_id === undefined ? { body, idempotency_key } : { body, idempotency_key, correlation_id };
  }

  static checkJsonSize(value: unknown, max_bytes: number): void {
    WireJson.stringify(WireJson.fromApplication(value, false, max_bytes), max_bytes);
  }

  private static operationKey(value: unknown): string {
    if (typeof value !== 'string' || !/^[!-~]{1,128}(?![\s\S])/.test(value)) {
      throw new RequestValidationError('Operation keys must contain 1 to 128 printable ASCII bytes');
    }
    return value;
  }
}
