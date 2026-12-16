import { WireJson } from '../protocol/wire_json.js';

/** Serialize public SDK values, including bigint and LosslessNumber, as exact JSON. */
export class ExactJson {
  static stringify(value: unknown, max_bytes = 1 << 20): string {
    return WireJson.stringify(WireJson.fromApplication(value, true, max_bytes), max_bytes);
  }
}
