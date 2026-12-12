import { workerSchemas } from './worker-contracts.gen.js';
import { clientSchemas } from './client-contracts.gen.js';
import type { ContractSchema, WireReference } from './contract.types.js';
import type { WireModels } from './http-models.gen.js';
import { WireJson, WireNumber } from './wire_json.js';
import type { JSONValue } from './wire_json.js';

type ModelName = keyof WireModels;
type Direction = 'encode' | 'decode' | 'decode_strict';

interface Field {
  readonly schema: ContractSchema;
  readonly name: string;
}

export class ProtocolValidator {
  static encode<Model extends ModelName>(schema: WireReference<Model>, value: unknown): WireModels[Model] & JSONValue {
    return ProtocolValidator.mapField({ schema, name: '' }, value, 'encode') as WireModels[Model] & JSONValue;
  }

  static parameter(schema: ContractSchema, value: unknown): string {
    const wire = ProtocolValidator.mapField({ schema, name: '' }, value, 'encode');
    return wire instanceof WireNumber ? wire.source : String(wire);
  }

  static decode<Public>(schema: WireReference, value: JSONValue): Public {
    // Canonical metadata validates the complete wire shape before conversion.
    // Each capability selects the matching public model for its operation.
    return ProtocolValidator.mapField({ schema, name: '' }, value, 'decode') as Public;
  }

  static decodeStrict<Public>(schema: ContractSchema, value: JSONValue): Public {
    return ProtocolValidator.mapField({ schema, name: '' }, value, 'decode_strict') as Public;
  }

  private static mapField(field: Field, value: unknown, direction: Direction): unknown {
    const schema = ProtocolValidator.resolve(field.schema);
    if (schema.oneOf && !schema.properties) {
      const matches: unknown[] = [];
      for (const arm of schema.oneOf) {
        try {
          matches.push(ProtocolValidator.mapField({ ...field, schema: arm }, value, direction));
        } catch {
          // Each arm must be independently valid.
        }
      }
      if (matches.length !== 1) throw new TypeError('Expected one protocol response mode');
      return matches[0];
    }
    const type = Array.isArray(schema.type)
      ? schema.type.find(candidate => candidate === ProtocolValidator.jsonType(value))
      : schema.type;
    if (Array.isArray(schema.type) && type === undefined) throw new TypeError('Unexpected protocol value type');

    if (schema.enum && !schema.enum.includes(value as string) || schema.const !== undefined && typeof schema.const !== 'number' && schema.const !== value) {
      throw new TypeError('Unexpected protocol value');
    }
    if (type === 'integer') return ProtocolValidator.mapInteger(field.name, schema, value, direction);
    if (type === 'object' && schema.properties) return ProtocolValidator.mapObject(schema, value, direction);
    if (type === 'array') return ProtocolValidator.mapArray(schema, value, direction);
    if (type === 'string') {
      ProtocolValidator.validateString(schema, value);
    } else if (type === 'object') {
      WireJson.ownFields(value);
    } else if (type !== undefined && type !== ProtocolValidator.jsonType(value)) {
      throw new TypeError('Unexpected protocol value type');
    }
    if (type === 'object' || type === undefined && !schema.enum && schema.const === undefined) {
      return direction === 'encode' ? WireJson.fromApplication(value) : WireJson.toApplication(value as JSONValue);
    }
    return value;
  }

  private static resolve(schema: ContractSchema): ContractSchema {
    if (schema.$ref) {
      const name = schema.$ref.split('/').at(-1) ?? '';
      const reference = Object.hasOwn(workerSchemas, name) ? workerSchemas[name] : clientSchemas[name];
      if (!reference) throw new Error('Unknown generated protocol schema');
      return ProtocolValidator.resolve(reference);
    }
    if (!schema.allOf) return schema;
    const members = [...schema.allOf.map(arm => ProtocolValidator.resolve(arm)), schema];
    return {
      type: 'object',
      properties: Object.assign({}, ...members.map(member => member.properties)),
      required: members.flatMap(member => member.required ?? [])
    };
  }

  private static mapObject(schema: ContractSchema, value: unknown, direction: Direction): object {
    const fields = WireJson.ownFields(value);
    if (schema.required?.some(name => !Object.hasOwn(fields, name))) throw new TypeError('Missing required protocol field');
    if (schema.oneOf) {
      const matching = schema.oneOf.filter(arm => arm.required?.every(name => Object.hasOwn(fields, name)));
      if (matching.length !== 1) throw new TypeError('Expected exactly one protocol request mode');
    }
    const output: [string, unknown][] = [];
    for (const [name, field] of Object.entries(fields)) {
      const properties = schema.properties ?? {};
      if (!Object.hasOwn(properties, name)) {
        if (direction !== 'decode' && schema.additionalProperties === false) throw new TypeError('Unexpected protocol field');
        continue;
      }
      output.push([name, ProtocolValidator.mapField({ name, schema: properties[name]! }, field, direction)]);
    }
    return Object.fromEntries(output);
  }

  private static mapArray(schema: ContractSchema, value: unknown, direction: Direction): unknown[] {
    if (!Array.isArray(value) || value.length < (schema.minItems ?? 0) ||
        value.length > (schema.maxItems ?? (1 << 19))) {
      throw new TypeError('Invalid protocol array');
    }
    const items = WireJson.arrayValues(value);
    if (schema.uniqueItems && new Set(items).size !== items.length) {
      throw new TypeError('Invalid protocol array');
    }
    return items.map(item => ProtocolValidator.mapField({ name: '', schema: schema.items ?? {} }, item, direction));
  }

  private static mapInteger(name: string, schema: ContractSchema, value: unknown, direction: Direction): WireNumber | bigint | number {
    const precise = schema.format === 'int64' && !name.endsWith('_ms');
    const valid_input = precise ? typeof value === 'bigint' : typeof value === 'number' && Number.isSafeInteger(value);
    const wire = direction === 'encode' && valid_input ? new WireNumber(String(value)) : value;
    if (!(wire instanceof WireNumber)) throw new TypeError('Expected a protocol integer');
    const integer = wire.toInt64();
    const safe = Number(integer);
    if ((!precise && !Number.isSafeInteger(safe)) ||
        typeof schema.const === 'number' && integer !== BigInt(schema.const) ||
        (name.endsWith('_ms') && integer > 9223372036854n) ||
        schema.minimum !== undefined && integer < BigInt(schema.minimum) ||
        schema.maximum !== undefined && integer > BigInt(schema.maximum)) {
      throw new RangeError('Protocol integer outside its allowed range');
    }
    return direction === 'encode' ? wire : precise ? integer : safe;
  }

  private static validateString(schema: ContractSchema, value: unknown): asserts value is string {
    if (typeof value !== 'string' || value.length < (schema.minLength ?? 0) ||
        value.length > (schema.maxLength ?? Infinity) ||
        schema.pattern && !new RegExp(schema.pattern).test(value) ||
        schema.not?.pattern && new RegExp(schema.not.pattern).test(value) ||
        schema.format === 'date-time' && !ProtocolValidator.isTimestamp(value)) {
      throw new TypeError('Invalid protocol string');
    }
  }

  private static isTimestamp(value: string): boolean {
    const timestamp = /^(\d{4}-\d{2}-\d{2})T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)(?![\s\S])/.exec(value);
    if (!timestamp?.[1] || !Number.isFinite(Date.parse(value))) return false;
    const day = new Date(`${timestamp[1]}T00:00:00Z`);
    return day.toISOString().startsWith(timestamp[1]);
  }

  private static jsonType(value: unknown): string {
    if (value === null) return 'null';
    if (Array.isArray(value)) return 'array';
    return typeof value;
  }
}
