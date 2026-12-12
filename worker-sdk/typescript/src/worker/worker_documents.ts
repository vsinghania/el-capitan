import { WireJson } from '../protocol/wire_json.js';

export class WorkerDocuments {
  static validate(value: unknown, max_bytes: number): void {
    WireJson.stringify(WireJson.fromApplication(value, false, max_bytes), max_bytes);
  }
}
