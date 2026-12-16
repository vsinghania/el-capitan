import { LosslessNumber } from '../common/lossless_number.js';
import type { JsonValue } from '../common/types/json.types.js';

export class WireNumber {
  readonly source: string;

  constructor(source: string) {
    this.source = LosslessNumber.create(source).source;
    Object.freeze(this);
  }

  toInt64(): bigint {
    if (!/^-?(?:0|[1-9][0-9]{0,18})(?![\s\S])/.test(this.source)) {
      throw new RangeError('Expected a signed 64-bit integer token');
    }
    const value = BigInt(this.source);
    if (value < -(1n << 63n) || value >= (1n << 63n)) {
      throw new RangeError('Integer is outside the signed 64-bit range');
    }
    return value;
  }

  toApplicationNumber(): number | LosslessNumber {
    const value = Number(this.source);
    if (Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value)) &&
        WireNumber.decimalValue(this.source) === WireNumber.decimalValue(String(value))) {
      return value;
    }
    return LosslessNumber.create(this.source);
  }

  private static decimalValue(source: string): string {
    const [mantissa = '', exponent = '0'] = source.toLowerCase().split('e');
    const [integer = '', fraction = ''] = mantissa.replace(/^-/, '').split('.');
    const digits = (integer + fraction).replace(/^0+/, '');
    if (digits === '') {
      return '0';
    }
    const coefficient = digits.replace(/0+$/, '');
    // A finite nonzero candidate cannot have an exponent exceeding the token's
    // character count plus the native exponent range.
    const significant_exponent = exponent.replace(/^[+-]?0*/, '');
    if (significant_exponent.length > 9) {
      return source;
    }
    const power = Number(exponent) - fraction.length + digits.length - coefficient.length;
    return `${mantissa.startsWith('-') ? '-' : ''}${coefficient}e${power}`;
  }
}

export type JSONValue = null | boolean | string | WireNumber
  | JSONValue[] | { [key: string]: JSONValue };

const DEFAULT_MAX_DEPTH = 64;
const DEFAULT_MAX_BYTES = 1 << 20;

interface ApplicationMapping {
  readonly allow_bigint: boolean;
  readonly ancestors: Set<object>;
  readonly max_depth: number;
  remaining_bytes: number;
}

export class WireJson {
  private readonly whitespace = /[\x20\x09\x0a\x0d]*/y;
  private readonly token = /true|false|null|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|[{}\[\],:]/y;
  private readonly encoder = new TextEncoder();
  private readonly fragments: string[] = [];
  private byte_count = 0;
  private offset = 0;

  private constructor(
    private readonly source: string,
    private readonly max_depth: number,
    private readonly max_bytes: number
  ) {}

  static parse(source: string, max_depth = DEFAULT_MAX_DEPTH): JSONValue {
    const reader = new WireJson(source, max_depth, 0);
    const value = reader.readValue(reader.readToken(), 0);
    if (!/^[\x20\x09\x0a\x0d]*$/.test(source.slice(reader.offset))) {
      throw new SyntaxError('Unexpected content after JSON document');
    }
    return value;
  }

  static stringify(value: JSONValue, max_bytes = DEFAULT_MAX_BYTES, max_depth = DEFAULT_MAX_DEPTH): string {
    const writer = new WireJson('', max_depth, max_bytes);
    writer.writeValue(value, 0);
    return writer.fragments.join('');
  }

  static fromApplication(
    value: unknown,
    allow_bigint = false,
    max_bytes = DEFAULT_MAX_BYTES,
    max_depth = DEFAULT_MAX_DEPTH
  ): JSONValue {
    return WireJson.mapApplication(
      value,
      0,
      {
        allow_bigint,
        max_depth,
        remaining_bytes: max_bytes,
        ancestors: new Set()
      }
    );
  }

  private static consumeBudget(mapping: ApplicationMapping, characters: number): void {
    mapping.remaining_bytes -= characters;
    if (mapping.remaining_bytes < 0) {
      throw new RangeError('JSON byte limit exceeded');
    }
  }

  static toApplication(value: JSONValue): JsonValue {
    if (value instanceof WireNumber) {
      return value.toApplicationNumber();
    }
    if (Array.isArray(value)) {
      return value.map(item => WireJson.toApplication(item));
    }
    if (value !== null && typeof value === 'object') {
      return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, WireJson.toApplication(item)]));
    }
    return value;
  }

  static ownFields(value: unknown): Record<string, unknown> {
    if (value === null || typeof value !== 'object' || Array.isArray(value) ||
        (Object.getPrototypeOf(value) !== Object.prototype && Object.getPrototypeOf(value) !== null)) {
      throw new TypeError('Expected a plain JSON object');
    }
    const fields: [string, unknown][] = [];
    for (const key of Reflect.ownKeys(value)) {
      const field = Object.getOwnPropertyDescriptor(value, key);
      if (typeof key !== 'string' || !field?.enumerable || !Object.hasOwn(field, 'value')) {
        throw new TypeError('Expected enumerable JSON data properties');
      }
      fields.push([key, field.value]);
    }
    return Object.assign(Object.create(null), Object.fromEntries(fields)) as Record<string, unknown>;
  }

  static arrayValues(value: unknown): unknown[] {
    if (!Array.isArray(value) || Object.getPrototypeOf(value) !== Array.prototype ||
        Reflect.ownKeys(value).length !== value.length + 1) {
      throw new TypeError('Expected a plain, dense JSON array');
    }
    const items: unknown[] = [];
    for (let index = 0; index < value.length; index++) {
      const field = Object.getOwnPropertyDescriptor(value, index);
      if (!field?.enumerable || !Object.hasOwn(field, 'value')) {
        throw new TypeError('Expected an array of JSON data values');
      }
      items.push(field.value);
    }
    return items;
  }

  private static mapApplication(value: unknown, depth: number, mapping: ApplicationMapping): JSONValue {
    if (depth > mapping.max_depth) {
      throw new RangeError('JSON nesting limit exceeded');
    }
    // UTF-16 code units give a lower bound on the wire byte count. The writer
    // applies the exact UTF-8 and escaping budget.
    WireJson.consumeBudget(mapping, typeof value === 'string' ? value.length + 2 : 1);
    if (value === null || typeof value === 'boolean' || typeof value === 'string') {
      return value;
    }
    if (value instanceof LosslessNumber || (typeof value === 'bigint' && mapping.allow_bigint)) {
      const source = typeof value === 'bigint' ? value.toString() : value.source;
      WireJson.consumeBudget(mapping, source.length - 1);
      return new WireNumber(source);
    }
    if (typeof value === 'number' && Number.isFinite(value) &&
        (!Number.isInteger(value) || Number.isSafeInteger(value))) {
      return new WireNumber(Object.is(value, -0) ? '-0' : String(value));
    }

    if (typeof value !== 'object' || mapping.ancestors.has(value)) {
      throw new TypeError('Unsupported or cyclic JSON value');
    }
    mapping.ancestors.add(value);
    try {
      return Array.isArray(value)
        ? WireJson.mapApplicationArray(value, depth, mapping)
        : WireJson.mapApplicationObject(value, depth, mapping);
    } finally {
      mapping.ancestors.delete(value);
    }
  }

  private static mapApplicationArray(
    value: unknown[],
    depth: number,
    mapping: ApplicationMapping
  ): JSONValue[] {
    if (value.length > mapping.remaining_bytes) {
      throw new RangeError('JSON byte limit exceeded');
    }
    return WireJson.arrayValues(value).map(item => WireJson.mapApplication(item, depth + 1, mapping));
  }

  private static mapApplicationObject(
    value: object,
    depth: number,
    mapping: ApplicationMapping
  ): Record<string, JSONValue> {
    const mapped: [string, JSONValue][] = [];
    for (const [key, item] of Object.entries(WireJson.ownFields(value))) {
      WireJson.consumeBudget(mapping, key.length + 3);
      mapped.push([key, WireJson.mapApplication(item, depth + 1, mapping)]);
    }
    return Object.fromEntries(mapped);
  }

  private readToken(): string {
    this.whitespace.lastIndex = this.offset;
    this.whitespace.exec(this.source);
    this.offset = this.whitespace.lastIndex;
    if (this.source[this.offset] === '"') {
      return this.readStringToken();
    }
    this.token.lastIndex = this.offset;
    const match = this.token.exec(this.source);
    if (match === null) {
      throw new SyntaxError('Invalid JSON token');
    }
    this.offset = this.token.lastIndex;
    return match[0];
  }

  private readStringToken(): string {
    const start = this.offset++;
    while (this.offset < this.source.length) {
      const character = this.source[this.offset++];
      if (character === '\\') {
        this.offset++;
      } else if (character === '"') {
        return this.source.slice(start, this.offset);
      }
    }
    throw new SyntaxError('Unterminated JSON string');
  }

  private readValue(token: string, depth: number): JSONValue {
    if (depth > this.max_depth) {
      throw new RangeError('JSON nesting limit exceeded');
    }
    switch (token) {
      case '{':
        return this.readObject(depth);
      case '[':
        return this.readArray(depth);
      case 'null':
        return null;
      case 'true':
        return true;
      case 'false':
        return false;
    }
    if (token.startsWith('"')) {
      return WireJson.parseString(token);
    }
    return new WireNumber(token);
  }

  private static parseString(token: string): string {
    const value = JSON.parse(token) as string;
    WireJson.validateUnicode(value);
    return value;
  }

  private static validateUnicode(value: string): void {
    if (/[\uD800-\uDFFF]/u.test(value)) {
      throw new SyntaxError('JSON string contains an unpaired surrogate');
    }
  }

  private readObject(depth: number): JSONValue {
    const fields = new Map<string, JSONValue>();
    let token = this.readToken();
    if (token === '}') {
      return {};
    }
    for (;;) {
      if (!token.startsWith('"')) {
        throw new SyntaxError('Expected a JSON object key');
      }
      const key = WireJson.parseString(token);
      if (fields.has(key)) {
        throw new SyntaxError('Duplicate JSON object member');
      }
      if (this.readToken() !== ':') {
        throw new SyntaxError('Expected a JSON colon');
      }
      fields.set(key, this.readValue(this.readToken(), depth + 1));
      const delimiter = this.readToken();
      if (delimiter === '}') {
        return Object.fromEntries(fields);
      }
      if (delimiter !== ',') {
        throw new SyntaxError('Expected a JSON object delimiter');
      }
      token = this.readToken();
    }
  }

  private readArray(depth: number): JSONValue[] {
    const items: JSONValue[] = [];
    let token = this.readToken();
    if (token === ']') {
      return items;
    }
    for (;;) {
      items.push(this.readValue(token, depth + 1));
      const delimiter = this.readToken();
      if (delimiter === ']') {
        return items;
      }
      if (delimiter !== ',') {
        throw new SyntaxError('Expected a JSON array delimiter');
      }
      token = this.readToken();
    }
  }

  private writeValue(value: JSONValue, depth: number): void {
    if (depth > this.max_depth) {
      throw new RangeError('JSON nesting limit exceeded');
    }
    if (value instanceof WireNumber) {
      return this.append(value.source);
    }
    if (typeof value === 'string') {
      if (value.length > this.max_bytes - this.byte_count) {
        throw new RangeError('JSON byte limit exceeded');
      }
      WireJson.validateUnicode(value);
      return this.append(JSON.stringify(value));
    }
    if (value === null || typeof value === 'boolean') {
      return this.append(String(value));
    }
    if (Array.isArray(value)) {
      this.writeArray(value, depth);
      return;
    }
    if (typeof value !== 'object') {
      throw new TypeError('Expected a wire JSON value');
    }
    this.writeObject(value, depth);
  }

  private writeArray(value: JSONValue[], depth: number): void {
    this.append('[');
    for (const [index, item] of value.entries()) {
      if (index > 0) {
        this.append(',');
      }
      this.writeValue(item, depth + 1);
    }
    this.append(']');
  }

  private writeObject(value: Record<string, JSONValue>, depth: number): void {
    this.append('{');
    const keys = Object.keys(value);
    for (const [index, key] of keys.entries()) {
      if (index > 0) {
        this.append(',');
      }
      this.writeValue(key, depth);
      this.append(':');
      this.writeValue(value[key]!, depth + 1);
    }
    this.append('}');
  }

  private append(fragment: string): void {
    if (fragment.length > this.max_bytes - this.byte_count) {
      throw new RangeError('JSON byte limit exceeded');
    }
    this.byte_count += /^[\x00-\x7f]*$/.test(fragment) ? fragment.length : this.encoder.encode(fragment).length;
    if (this.byte_count > this.max_bytes) {
      throw new RangeError('JSON byte limit exceeded');
    }
    this.fragments.push(fragment);
  }
}
