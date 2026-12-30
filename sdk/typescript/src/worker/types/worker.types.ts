import type { EngineConnection } from '../../common/types/engine_connection.types.js';
import type { JsonSchema, JsonValue } from '../../common/types/json.types.js';
import type { DefinitionReference } from '../../task_definition/types/task_definition.types.js';

export interface CheckpointRequest {
  readonly state: JsonValue;
  readonly consume_resume_input?: boolean;
}

export interface SuspensionOutcome {
  readonly checkpoint: JsonValue;
  readonly request: JsonValue;
  readonly resume_input_schema?: JsonSchema;
  readonly timeout_ms?: number;
  readonly consume_resume_input?: boolean;
}

export interface PendingResumeInput {
  readonly suspension_id: string;
  readonly input: JsonValue;
}

export interface WorkerTask {
  readonly task_id: string;
  readonly attempt_id: string;
  readonly definition: Readonly<DefinitionReference>;
  readonly definition_version_id: string;
  readonly correlation_id: string;
  readonly input: JsonValue;
  readonly fencing_token: bigint;
  readonly deadline_at: string;
  readonly lease_expires_at: string;
  readonly checkpoint_state?: JsonValue;
  readonly checkpoint_revision: bigint;
  readonly pending_resume?: PendingResumeInput;
  readonly failure_count: number;
  readonly max_attempts: number;
  readonly suspension_count: number;
  readonly max_suspensions: number;

  /** Persist a snapshot under current ownership. The assignment fields remain fixed. */
  checkpoint(request: CheckpointRequest, signal?: AbortSignal): Promise<void>;
}

export type HandlerOutcome =
  | { readonly kind: 'success'; readonly output: JsonValue }
  | { readonly kind: 'suspension'; readonly suspension: SuspensionOutcome };

/**
 * Executes tasks of one exact definition version. The worker reads the definition
 * and hash once, when it is created, and calls `execute` on this same instance.
 * Calls can overlap, so keep state of a single task out of the instance.
 */
export interface TaskHandler {
  /** An omitted scope means `tenant`. */
  readonly definition: DefinitionReference;
  /** Refuse to start unless the registered contract has this content hash. */
  readonly expected_content_hash?: string;

  /** The signal aborts when the attempt loses ownership or the worker's drain period ends. */
  execute(task: WorkerTask, signal: AbortSignal): HandlerOutcome | Promise<HandlerOutcome>;
}

export interface WorkerLogger {
  info?(fields: Readonly<{ worker_id: string }>, event: string): void;
  warn(
    fields: Readonly<{
      worker_id: string;
      task_id?: string;
      attempt_id?: string;
      dispatch_id?: string;
      correlation_id?: string;
      status?: number;
      error: string;
    }>,
    event: string
  ): void;
}

export interface WorkerOptions extends EngineConnection {
  readonly broker_url: string;
  readonly worker_id: string;
  readonly handlers: readonly TaskHandler[];
  /** Slots dedicated to each handler's subscription. Defaults to 1. All handlers together can use 64. */
  readonly concurrency_per_subscription?: number;
  readonly shutdown_drain_ms?: number;
  readonly logger?: WorkerLogger;
}
