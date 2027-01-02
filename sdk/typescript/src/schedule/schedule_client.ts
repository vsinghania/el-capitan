import type { RequestOptions } from '../common/types/request_options.types.js';
import { ProtocolFields as Fields } from '../protocol/protocol_fields.js';
import type { PublicApiClient } from '../transport/public_api_client.js';
import { PublicRequestFields as Request } from '../transport/public_request.js';
import { ScheduleResponse as Response } from './schedule_response.js';
import type { ScheduleClientInterface } from './schedule_client_interface.js';
import type {
  CreateScheduleRequest,
  CreateScheduleResult,
  ListSchedulesQuery,
  Schedule,
  SchedulePage,
  ScheduleStatus,
  UpdateScheduleRequest
} from './types/schedule.types.js';

const MAX_SCHEDULE_INPUT_BYTES = 64 << 10;
const SCHEDULE_BODY_BYTES = 128 << 10;
// The body wraps an input document at the application's own depth limit.
const SCHEDULE_BODY_DEPTH = 65;
const UPDATABLE_FIELDS = [
  'name',
  'definition',
  'input',
  'cron_expression',
  'timezone',
  'overlap_policy',
  'misfire_policy',
  'interval',
  'initial_delay',
  'run_at',
  'starts_at',
  'ends_at'
] as const;

export class ScheduleClient implements ScheduleClientInterface {
  constructor(private readonly api: PublicApiClient) {}

  create(input: CreateScheduleRequest, options?: RequestOptions): Promise<CreateScheduleResult> {
    return this.api.execute(
      () => {
        const fields = Request.fields(input, 'idempotency_key', 'type', 'delay', ...UPDATABLE_FIELDS);
        Request.checkJsonSize(fields.input, MAX_SCHEDULE_INPUT_BYTES);
        const definition = this.encodeDefinition(fields.definition);
        fields.definition = definition;
        const { type } = fields;
        return {
          method: 'POST',
          path: '/v1/schedules',
          ...Request.mutation(fields, SCHEDULE_BODY_BYTES, false, SCHEDULE_BODY_DEPTH),
          // Deleting a schedule releases its key, so a repeat can create another schedule.
          replayable: false,
          success_statuses: [200, 201],
          decode: (status, json) => ({
            schedule: Response.createdSchedule(json, definition.name, type),
            created: status === 201
          })
        };
      },
      options
    );
  }

  get(schedule_id: string, options?: RequestOptions): Promise<Schedule> {
    return this.api.get(() => this.schedulePath(schedule_id), json => Response.schedule(json), options);
  }

  list(query: ListSchedulesQuery = {}, options?: RequestOptions): Promise<SchedulePage> {
    return this.api.get(
      () => Request.query('/v1/schedules', query, 'limit', 'after_id'),
      json => Response.schedulePage(json),
      options
    );
  }

  update(schedule_id: string, input: UpdateScheduleRequest, options?: RequestOptions): Promise<Schedule> {
    return this.api.execute(
      () => ({
        method: 'PATCH',
        path: this.schedulePath(schedule_id),
        body: this.encodeUpdate(input),
        // A repeated update can restart the interval or overwrite a concurrent change.
        replayable: false,
        success_statuses: [200],
        decode: (_status, json) => Response.changedSchedule(json, schedule_id)
      }),
      options
    );
  }

  pause(schedule_id: string, options?: RequestOptions): Promise<Schedule> {
    return this.changeStatus(schedule_id, 'pause', 'paused', options);
  }

  resume(schedule_id: string, options?: RequestOptions): Promise<Schedule> {
    return this.changeStatus(schedule_id, 'resume', 'active', options);
  }

  delete(schedule_id: string, options?: RequestOptions): Promise<void> {
    return this.api.execute(
      () => ({
        method: 'DELETE',
        path: this.schedulePath(schedule_id),
        // IDs are not reused, so a repeat cannot remove another schedule.
        replayable: true,
        success_statuses: [204],
        decode: () => undefined
      }),
      options
    );
  }

  private changeStatus(
    schedule_id: string,
    action: 'pause' | 'resume',
    target: ScheduleStatus,
    options?: RequestOptions
  ): Promise<Schedule> {
    return this.api.execute(
      () => ({
        method: 'POST',
        path: this.schedulePath(schedule_id) + '/' + action,
        // A repeat can undo a concurrent opposite action.
        replayable: false,
        success_statuses: [200],
        decode: (_status, json) => Response.changedSchedule(json, schedule_id, target)
      }),
      options
    );
  }

  private encodeUpdate(input: UpdateScheduleRequest): string {
    const fields = Request.fields(input, ...UPDATABLE_FIELDS);
    if (Object.hasOwn(fields, 'input')) {
      Request.checkJsonSize(fields.input, MAX_SCHEDULE_INPUT_BYTES);
    }
    if (Object.hasOwn(fields, 'definition')) {
      fields.definition = this.encodeDefinition(fields.definition);
    }
    return Request.body(fields, SCHEDULE_BODY_BYTES, SCHEDULE_BODY_DEPTH);
  }

  private encodeDefinition(value: unknown): Record<string, unknown> {
    const definition = Request.fields(value, 'name', 'version');
    if (Object.hasOwn(definition, 'version')) {
      definition.version = Fields.encodeInt64(definition.version);
    }
    return definition;
  }

  private schedulePath(schedule_id: string): string {
    return '/v1/schedules/' + Request.idSegment(schedule_id);
  }
}
