import { LosslessNumber } from '../common/lossless_number.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { WorkerRegistration } from './worker_api_interface.js';
import { WireJson } from '../protocol/wire_json.js';

export const MAX_WORKER_REQUEST_BYTES = 96 << 10;
export const MAX_CHECKPOINT_BODY_BYTES = 260 << 10;
export const MAX_SUSPENSION_BODY_BYTES = 388 << 10;
export const MAX_ASSIGNMENT_RESPONSE_BYTES = 392 << 10;
export const MAX_RESULT_BYTES = 64 << 10;
export const MAX_WORKER_SUBSCRIPTIONS = 32;

const MAX_CHECKPOINT_STATE_BYTES = 256 << 10;
const MAX_SUSPENSION_DOCUMENT_BYTES = 64 << 10;
const WORKER_REQUEST_MAX_DEPTH = 65;

export class WorkerDocuments {
  static registrationFields(request: WorkerRegistration): object {
    const worker_id = Fields.id(request.worker_id);
    const entries = WireJson.arrayValues(request.capabilities);
    if (entries.length === 0 || entries.length > MAX_WORKER_SUBSCRIPTIONS) {
      throw new RangeError('Invalid number of worker capabilities');
    }
    const capabilities = [];
    for (const capability of entries) {
      const fields = WireJson.ownFields(capability);
      this.requireFields(fields, 'name', 'version', 'scope');
      capabilities.push({
        ...fields,
        name: Fields.name(fields.name),
        version: this.encodeInteger(fields.version, 1n),
        ...(Object.hasOwn(fields, 'scope') ? { scope: Fields.oneOf(fields.scope, 'tenant', 'global') } : {})
      });
    }
    return { worker_id, capabilities };
  }

  static encodeInteger(value: unknown, minimum: bigint): LosslessNumber {
    if (typeof value !== 'bigint' || value < minimum || value >= 1n << 63n) {
      throw new RangeError('Expected a signed 64-bit bigint');
    }
    return LosslessNumber.create(value.toString());
  }

  private static requireFields(fields: Record<string, unknown>, ...allowed: string[]): void {
    for (const key of Object.keys(fields)) {
      if (!allowed.includes(key)) {
        throw new TypeError('Unexpected worker request field');
      }
    }
  }

  static checkpoint(value: unknown): void {
    this.validate(value, MAX_CHECKPOINT_STATE_BYTES);
  }

  static suspension(value: unknown): void {
    this.validate(value, MAX_SUSPENSION_DOCUMENT_BYTES);
  }

  static validate(value: unknown, max_bytes: number): void {
    WireJson.stringify(WireJson.fromApplication(value, false, max_bytes), max_bytes);
  }

  static encode(request: object, max_bytes = MAX_WORKER_REQUEST_BYTES): string {
    const wire = WireJson.fromApplication(request, false, max_bytes, WORKER_REQUEST_MAX_DEPTH);
    return WireJson.stringify(wire, max_bytes, WORKER_REQUEST_MAX_DEPTH);
  }
}
