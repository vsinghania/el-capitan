import { WireJson } from '../protocol/wire_json.js';

const MAX_CHECKPOINT_STATE_BYTES = 256 << 10;

export class WorkerDocuments {
  static validateCheckpointState(value: unknown): void {
    this.validate(value, MAX_CHECKPOINT_STATE_BYTES);
  }

  static validate(value: unknown, max_bytes: number): void {
    WireJson.stringify(WireJson.fromApplication(value, false, max_bytes), max_bytes);
  }
}
