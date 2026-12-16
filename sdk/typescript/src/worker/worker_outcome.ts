import type { JsonValue } from '../common/types/json.types.js';
import type { HandlerOutcome, SuspensionOutcome } from './types/worker.types.js';

export class WorkerOutcome {
  static success(output: JsonValue): HandlerOutcome {
    return { kind: 'success', output };
  }

  static suspend(suspension: SuspensionOutcome): HandlerOutcome {
    return { kind: 'suspension', suspension };
  }
}
