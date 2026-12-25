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
  /** A replayed key returns the schedule's current state with `created: false`. */
  create(input: CreateScheduleRequest, options?: RequestOptions): Promise<CreateScheduleResult>;
  get(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  /** List summaries, which omit the workflow input. */
  list(query?: ListSchedulesQuery, options?: RequestOptions): Promise<SchedulePage>;
  /**
   * Change the supplied properties. Updates are never retried. Read the schedule
   * before repeating one whose outcome is unknown.
   */
  update(schedule_id: string, input: UpdateScheduleRequest, options?: RequestOptions): Promise<Schedule>;
  pause(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  resume(schedule_id: string, options?: RequestOptions): Promise<Schedule>;
  /**
   * Remove the schedule and keep its runs. HTTP 404 with `outcome_unknown` set
   * means that an earlier attempt can have removed it.
   */
  delete(schedule_id: string, options?: RequestOptions): Promise<void>;
}
