import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { JSONValue } from '../protocol/wire_json.js';
import type {
  Schedule,
  ScheduleDefinitionReference,
  SchedulePage,
  ScheduleStatus,
  ScheduleSummary
} from './types/schedule.types.js';

export class ScheduleResponse {
  static scheduleDefinitionReference(value: JSONValue | undefined): ScheduleDefinitionReference {
    const fields = Fields.object(value);
    const result: ScheduleDefinitionReference = { name: Fields.name(fields.name) };
    if (fields.version !== undefined) {
      result.version = Fields.int64(fields.version, 1n);
    }
    return result;
  }

  static scheduleSummary(value: JSONValue | undefined): ScheduleSummary {
    const fields = Fields.object(value);
    const result: ScheduleSummary = {
      id: Fields.id(fields.id),
      name: Fields.string(fields.name),
      definition: this.scheduleDefinitionReference(fields.definition),
      type: Fields.oneOf(fields.type, 'cron', 'interval', 'once'),
      status: Fields.oneOf(fields.status, 'active', 'paused', 'expired', 'completed'),
      created_at: Fields.timestamp(fields.created_at),
      updated_at: Fields.timestamp(fields.updated_at),
    };
    this.assignTiming(result, value);
    this.assignProgress(result, value);
    this.checkLifecycle(result);
    return result;
  }

  static schedule(value: JSONValue | undefined): Schedule {
    const fields = Fields.object(value);
    return {
      ...this.scheduleSummary(value),
      input: Fields.json(fields.input),
    };
  }

  /**
   * Check immutable fields only. A replay returns the current state, which can
   * have a different name, version and timing.
   */
  static createdSchedule(value: JSONValue | undefined, workflow_name: unknown, type: unknown): Schedule {
    const schedule = this.schedule(value);
    if (schedule.definition.name !== workflow_name || schedule.type !== type) {
      throw new TypeError('Schedule does not match its creation');
    }
    return schedule;
  }

  static changedSchedule(value: JSONValue | undefined, schedule_id: string, status?: ScheduleStatus): Schedule {
    const schedule = this.schedule(value);
    if (schedule.id !== schedule_id || (status !== undefined && schedule.status !== status)) {
      throw new TypeError('Schedule does not match the requested change');
    }
    return schedule;
  }

  static schedulePage(value: JSONValue | undefined): SchedulePage {
    const fields = Fields.object(value);
    const result: SchedulePage = {
      items: Fields.array(fields.items, item => this.scheduleSummary(item), 100),
    };
    if (fields.next_after_id !== undefined) {
      result.next_after_id = Fields.id(fields.next_after_id);
    }
    return result;
  }

  private static checkLifecycle(schedule: ScheduleSummary): void {
    if (schedule.type === 'once' && schedule.run_at === undefined) {
      throw new TypeError('One-time schedule has no run time');
    }
    if (schedule.status === 'completed' && (schedule.type !== 'once' || schedule.last_run_id === undefined)) {
      throw new TypeError('Completed schedule is not a one-time schedule with a run');
    }
  }

  private static assignTiming(result: ScheduleSummary, value: JSONValue | undefined): void {
    const fields = Fields.object(value);
    if (fields.cron_expression !== undefined) {
      result.cron_expression = Fields.string(fields.cron_expression);
    }
    if (fields.timezone !== undefined) {
      result.timezone = Fields.string(fields.timezone);
    }
    if (fields.overlap_policy !== undefined) {
      result.overlap_policy = Fields.oneOf(fields.overlap_policy, 'skip', 'allow');
    }
    if (fields.misfire_policy !== undefined) {
      result.misfire_policy = Fields.oneOf(fields.misfire_policy, 'skip', 'fire_once');
    }
    if (fields.interval !== undefined) {
      result.interval = Fields.string(fields.interval);
    }
    if (fields.initial_delay !== undefined) {
      result.initial_delay = Fields.string(fields.initial_delay);
    }
    if (fields.run_at !== undefined) {
      result.run_at = Fields.timestamp(fields.run_at);
    }
    if (fields.starts_at !== undefined) {
      result.starts_at = Fields.timestamp(fields.starts_at);
    }
    if (fields.ends_at !== undefined) {
      result.ends_at = Fields.timestamp(fields.ends_at);
    }
  }

  private static assignProgress(result: ScheduleSummary, value: JSONValue | undefined): void {
    const fields = Fields.object(value);
    if (fields.next_run_at !== undefined) {
      result.next_run_at = Fields.timestamp(fields.next_run_at);
    }
    if (fields.last_run_id !== undefined) {
      result.last_run_id = Fields.id(fields.last_run_id);
    }
    if (fields.last_error !== undefined) {
      result.last_error = Fields.oneOf(
        fields.last_error,
        'invalid_workflow_input',
        'workflow_not_found',
        'invalid_policy',
        'invalid_cron'
      );
    }
  }
}
