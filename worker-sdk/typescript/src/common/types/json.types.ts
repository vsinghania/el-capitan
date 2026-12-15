import type { LosslessNumber } from '../lossless_number.js';

/** A JSON number can use LosslessNumber when a JavaScript number lacks precision. */
export type JsonValue = null | boolean | string | number | LosslessNumber
  | readonly JsonValue[] | { readonly [key: string]: JsonValue };

export type JsonSchema = boolean | { readonly [key: string]: JsonValue };
