import { randomUUID } from 'node:crypto';

export class OperationId {
  static generate(): string {
    return randomUUID();
  }
}
