import type { JsonValue } from '../../common/types/json.types.js';

export type ScheduleType = 'cron' | 'interval';
export type ScheduleStatus = 'active' | 'paused' | 'expired';
export type ScheduleOverlapPolicy = 'skip' | 'allow';
export type ScheduleMisfirePolicy = 'skip' | 'fire_once';
export type ScheduleFailureCode = 'invalid_workflow_input' | 'workflow_not_found' | 'invalid_policy' | 'invalid_cron';

/** Omit the version to select the latest one each time a run is created. */
export interface ScheduleDefinitionReference {
  name: string;
  version?: bigint;
}

export interface CronScheduleTiming {
  type: 'cron';
  /** Minute, hour, day of month, month and day of week. */
  cron_expression: string;
  /** IANA timezone name. Defaults to UTC. */
  timezone?: string;
  overlap_policy?: ScheduleOverlapPolicy;
  misfire_policy?: ScheduleMisfirePolicy;
  interval?: never;
  initial_delay?: never;
}

export interface IntervalScheduleTiming {
  type: 'interval';
  /** Go-style duration in whole milliseconds, such as `30m`. */
  interval: string;
  /** Go-style duration before the first run. Defaults to `0s`. */
  initial_delay?: string;
  cron_expression?: never;
  timezone?: never;
  overlap_policy?: never;
  misfire_policy?: never;
}

export type CreateScheduleRequest = {
  idempotency_key: string;
  name: string;
  definition: ScheduleDefinitionReference;
  input: JsonValue;
  starts_at?: string | null;
  ends_at?: string | null;
} & (CronScheduleTiming | IntervalScheduleTiming);

/** Omitted properties keep their current values. */
export interface UpdateScheduleRequest {
  name?: string;
  /** Omitting the version selects the latest one. */
  definition?: ScheduleDefinitionReference;
  /** Null replaces the input with JSON null. */
  input?: JsonValue;
  cron_expression?: string;
  timezone?: string;
  overlap_policy?: ScheduleOverlapPolicy;
  misfire_policy?: ScheduleMisfirePolicy;
  interval?: string;
  initial_delay?: string;
  /** Null removes the boundary. */
  starts_at?: string | null;
  /** Null removes the boundary. */
  ends_at?: string | null;
}

export interface ScheduleSummary {
  id: string;
  name: string;
  definition: ScheduleDefinitionReference;
  type: ScheduleType;
  status: ScheduleStatus;
  cron_expression?: string;
  timezone?: string;
  overlap_policy?: ScheduleOverlapPolicy;
  misfire_policy?: ScheduleMisfirePolicy;
  interval?: string;
  initial_delay?: string;
  starts_at?: string;
  ends_at?: string;
  /** Absent when no occurrence is due, including while an interval waits for its last run. */
  next_run_at?: string;
  last_run_id?: string;
  /** Permanent failure that paused the schedule. Failed workflow runs are not recorded here. */
  last_error?: ScheduleFailureCode;
  created_at: string;
  updated_at: string;
}

export interface Schedule extends ScheduleSummary {
  input: JsonValue;
}

export interface SchedulePage {
  items: ScheduleSummary[];
  next_after_id?: string;
}

export interface ListSchedulesQuery {
  limit?: number;
  after_id?: string;
}

export interface CreateScheduleResult {
  schedule: Schedule;
  created: boolean;
}
