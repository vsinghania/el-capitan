// JSON numbers may exceed the range or precision of a JavaScript number.
export class WireNumber {
  readonly source: string;

  constructor(source: string) {
    if (!/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?(?![\s\S])/.test(source)) {
      throw new SyntaxError('Invalid JSON number');
    }
    this.source = source;
    Object.freeze(this);
  }

  toInt64(): bigint {
    if (!/^-?(?:0|[1-9][0-9]*)(?![\s\S])/.test(this.source)) {
      throw new RangeError('Expected an integer token');
    }
    const value = BigInt(this.source);
    if (value < -(1n << 63n) || value >= (1n << 63n)) {
      throw new RangeError('Integer is outside the signed 64-bit range');
    }
    return value;
  }
}

export type JSONValue =
  | null | boolean | string | WireNumber
  | JSONValue[] | { [name: string]: JSONValue };

export function parseWireJSON(source: string): JSONValue {
  return JSON.parse(source, (_key: string, value: unknown, context?: { source?: string }) => {
    if (typeof value !== 'number') return value;
    if (context?.source === undefined) throw new Error('JSON.parse must expose the original number token');
    return new WireNumber(context.source);
  }) as JSONValue;
}

// Node.js 22 implements JSON.rawJSON. The explicit type supports TypeScript
// standard library declarations that predate it.
const { rawJSON } = JSON as typeof JSON & { rawJSON(source: string): object };

export function stringifyWireJSON(value: JSONValue): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (item instanceof WireNumber) return rawJSON(item.source);
    if (typeof item === 'number' || typeof item === 'bigint') {
      throw new TypeError('Use WireNumber for JSON numeric values');
    }
    return item;
  });
}
