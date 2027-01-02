import type { RequestOptions } from '../common/types/request_options.types.js';
import type {
  CreateScheduleRequest,
  CreateScheduleResult,
  ListSchedulesQuery,
  Schedule,
  SchedulePage,
  UpdateScheduleRequest
} from './types/schedule.types.js';

export interface ScheduleClientInterface {
  /**
   * A replayed key returns the schedule's current state with `created: false`.
   * Creation is never retried, because deleting a schedule releases its key and
   * a repeat can then create another one. When the outcome is unknown, look for
   * the schedule with `list` before creating it again.
   */
  create(input: CreateScheduleRequest, options?: RequestOptions): Promise<CreateScheduleResult>;
  get(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  /** List summaries, which omit the workflow input. */
  list(query?: ListSchedulesQuery, options?: RequestOptions): Promise<SchedulePage>;
  /**
   * Change the supplied properties. Updates are never retried. Read the schedule
   * before repeating one whose outcome is unknown.
   */
  update(schedule_id: string, input: UpdateScheduleRequest, options?: RequestOptions): Promise<Schedule>;
  /**
   * Stop creating runs. Pausing is never retried, because a repeat can undo a
   * concurrent resume. Read the schedule when the outcome is unknown.
   */
  pause(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  /**
   * Continue from the current time. An overdue one-time schedule creates its run
   * promptly. Resuming is never retried, because a repeat can undo a concurrent
   * pause. Read the schedule when the outcome is unknown.
   */
  resume(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  /**
   * Remove the schedule and keep its runs. HTTP 404 with `outcome_unknown` set
   * means that an earlier attempt can have removed it.
   */
  delete(schedule_id: string, options?: RequestOptions): Promise<void>;
}
