import { LosslessNumber } from '../common/lossless_number.js';
import { WireJson, WireNumber } from './wire_json.js';
import type { JSONValue } from './wire_json.js';
import type { JsonSchema, JsonValue } from '../common/types/json.types.js';

type JsonObject = { [key: string]: JSONValue };
export const MAX_PROTOCOL_DURATION_MS = 9_223_372_036_854;

export class ProtocolFields {
  static object(value: JSONValue | undefined): JsonObject {
    if (value === null || typeof value !== 'object' || Array.isArray(value) || value instanceof WireNumber) {
      throw new TypeError('Expected a protocol object');
    }
    return value;
  }

  static exact(value: JSONValue | undefined, ...allowed: string[]): JsonObject {
    const fields = this.object(value);
    for (const key of Object.keys(fields)) {
      if (!allowed.includes(key)) {
        throw new TypeError('Unexpected protocol field');
      }
    }
    return fields;
  }

  static string(value: unknown, pattern?: RegExp): string {
    if (typeof value !== 'string' || (pattern !== undefined && !pattern.test(value))) {
      throw new TypeError('Invalid protocol string');
    }
    return value;
  }

  static id(value: unknown): string {
    return this.string(value, /^[A-Za-z0-9_-]{1,128}(?![\s\S])/);
  }

  static versionId(value: unknown): string {
    return this.string(value, /^[A-Za-z0-9_-]{1,100}(?![\s\S])/);
  }

  static name(value: unknown): string {
    const name = this.string(value, /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}(?![\s\S])/);
    if (/\.[vV][0-9]+$/.test(name)) {
      throw new TypeError('Invalid protocol definition name');
    }
    return name;
  }

  /** Unicode text whose length is counted in code points. */
  static displayName(value: unknown): string {
    return this.string(value, /^[\s\S]{1,128}(?![\s\S])/u);
  }

  static hash(value: unknown): string {
    return this.string(value, /^[0-9a-f]{64}(?![\s\S])/);
  }

  static oneOf<T extends string>(value: unknown, ...choices: T[]): T {
    for (const choice of choices) {
      if (value === choice) {
        return choice;
      }
    }
    throw new TypeError('Unrecognized protocol value');
  }

  static boolean(value: unknown): boolean {
    if (typeof value !== 'boolean') {
      throw new TypeError('Expected a protocol boolean');
    }
    return value;
  }

  static encodeInt64(value: unknown, minimum = -(1n << 63n)): LosslessNumber {
    if (typeof value !== 'bigint' || value < minimum || value >= 1n << 63n) {
      throw new RangeError('Expected a signed 64-bit bigint');
    }
    return LosslessNumber.create(value.toString());
  }

  static int64(value: unknown, minimum = 0n): bigint {
    if (!(value instanceof WireNumber)) {
      throw new TypeError('Expected a protocol integer');
    }
    const integer = value.toInt64();
    if (integer < minimum) {
      throw new RangeError('Protocol integer outside its allowed range');
    }
    return integer;
  }

  static integer(value: unknown, minimum = 0, maximum = Number.MAX_SAFE_INTEGER): number {
    const integer = Number(this.int64(value, BigInt(minimum)));
    if (integer > maximum) {
      throw new RangeError('Protocol integer outside its allowed range');
    }
    return integer;
  }

  static duration(value: unknown, minimum = 1): number {
    return this.integer(value, minimum, MAX_PROTOCOL_DURATION_MS);
  }

  static timestamp(value: unknown): string {
    const timestamp = this.string(value);
    const match = /^(\d{4}-\d{2}-\d{2})T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)(?![\s\S])/.exec(timestamp);
    if (!match?.[1] || !Number.isFinite(Date.parse(timestamp)) ||
        !new Date(`${match[1]}T00:00:00Z`).toISOString().startsWith(match[1])) {
      throw new TypeError('Invalid protocol timestamp');
    }
    return timestamp;
  }

  static nullableTimestamp(value: unknown): string | null {
    return value === null ? null : this.timestamp(value);
  }

  static json(value: JSONValue | undefined): JsonValue {
    if (value === undefined) {
      throw new TypeError('Missing JSON field');
    }
    return WireJson.toApplication(value);
  }

  static schema(value: JSONValue | undefined): JsonSchema {
    if (typeof value === 'boolean') {
      return value;
    }
    return Object.fromEntries(
      Object.entries(this.object(value)).map(([key, field]) => [key, this.json(field)])
    );
  }

  static array<T>(value: JSONValue | undefined, decode: (item: JSONValue) => T, max_items = 1 << 19): T[] {
    if (!Array.isArray(value) || value.length > max_items) {
      throw new TypeError('Invalid protocol array');
    }
    return value.map(decode);
  }
}
