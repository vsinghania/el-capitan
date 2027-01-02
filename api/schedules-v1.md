# Schedules v1

A schedule creates ordinary workflow runs for one registered workflow. Workers,
retries, suspension and run inspection behave as they do for submitted runs.
Schedule a standalone task by registering a workflow with a single node.

Use a tenant API key as a bearer token. [OpenAPI contract](openapi.json)

| Method | Path | Result |
| --- | --- | --- |
| POST | `/v1/schedules` | Create an active schedule or replay its creation |
| GET | `/v1/schedules` | List schedule summaries in ID order |
| GET | `/v1/schedules/{schedule_id}` | Read a schedule and its input |
| PATCH | `/v1/schedules/{schedule_id}` | Change supplied members |
| DELETE | `/v1/schedules/{schedule_id}` | Remove the schedule and keep its runs |
| POST | `/v1/schedules/{schedule_id}/pause` | Stop creating runs |
| POST | `/v1/schedules/{schedule_id}/resume` | Continue from the current time |

## Create a schedule

Send JSON with an `Idempotency-Key`. Omit `definition.version` to use the
latest version at the time each run is created, or supply it to pin one. Every
run keeps the version it was created with.

A cron schedule uses five fields for minute, hour, day of month, month and day
of week. `timezone` is an IANA name and defaults to `UTC`.

```json
{
  "name": "daily-report",
  "definition": {"name": "reports.daily"},
  "type": "cron",
  "cron_expression": "0 9 * * *",
  "timezone": "Asia/Kolkata",
  "overlap_policy": "skip",
  "misfire_policy": "skip",
  "input": {}
}
```

An interval schedule waits for each run to finish, then waits for `interval`.
`initial_delay` defaults to zero, so the first run is due immediately.

```json
{
  "name": "periodic-sync",
  "definition": {"name": "accounts.sync", "version": 3},
  "type": "interval",
  "interval": "30m",
  "initial_delay": "5m",
  "input": {}
}
```

A one-time schedule creates a single run, either at a time or after a delay. Send
exactly one of `run_at` and `delay`.

```json
{
  "name": "midnight-report",
  "definition": {"name": "reports.daily", "version": 2},
  "type": "once",
  "run_at": "2027-01-03T00:00:00+05:30",
  "input": {}
}
```

```json
{
  "name": "one-off-report",
  "definition": {"name": "reports.daily"},
  "type": "once",
  "delay": "30m",
  "input": {}
}
```

`run_at` needs `Z` or a UTC offset and must be in the future. `delay` is at least
`1s`. The server adds it to its own clock when it creates the schedule and never
returns it. Responses contain the resulting `run_at` in UTC, with microsecond
precision. One-time schedules need an engine with
[schema 19](../docs/configuration.md#upgrade-to-schema-19).

Durations are Go-style strings such as `30s`, `5m` or `1h30m`, in whole
milliseconds. The interval is at least `1s`. Members that belong to another
schedule type are rejected. A one-time schedule also rejects `starts_at` and
`ends_at`, including `null`.

A new schedule returns HTTP 201. An identical replay returns HTTP 200 with the
schedule in its current state. Reusing a key with different content returns
HTTP 409 `idempotency_conflict`. For a one-time schedule the content includes the
requested time or delay. A replay therefore never restarts a delay, and it works
after the time has passed. `30m` and `1800s` are the same delay, but a delay and a
time always differ. Deleting a schedule releases its key,
so the same request then creates another schedule. Names need not be unique.

The input must match the selected workflow version when the schedule is created
and when its input or version changes. It is checked again for every run.

## Timing

`next_run_at` is the intended time. The scheduler polls, so a run starts
slightly later. A one-second interval is a lower bound, not a precision target.
Each run records its intended time as `scheduled_at`.

**Cron.** A new or resumed schedule starts at its next occurrence. With
`overlap_policy: skip`, an occurrence is skipped while any earlier run of the
same schedule is unfinished, including one that is suspended or retrying. Runs
submitted directly and runs of other schedules do not count. `allow` starts
the occurrence regardless.

An occurrence up to 60 seconds late is on time. The operator can change that
grace period. After it, `misfire_policy: skip` moves to the next occurrence and
`fire_once` creates one run for the most recent missed occurrence. Several
occurrences that are due together always produce at most one run.

A day matches when either the day of month or the day of week matches, if both
are restricted. Sunday is `0` or `SUN`. During a daylight saving change, a local
time that does not exist is skipped that day and a repeated local time occurs
twice.

**Interval.** The delay is measured from the previous run's `finished_at`,
whether the run succeeded or failed. `next_run_at` is absent while that run is
unfinished. An overdue run starts once.

**Once.** `run_at` is the planned time in every state, and `next_run_at` is present
only while the run is pending. The run starts however late it is, because skipping it
would lose the work. The schedule becomes `completed` in the same transaction
that creates the run. `last_run_id` is that run. `completed` does not mean that
the run succeeded or that a worker has started it.

**Window.** `starts_at` is inclusive and `ends_at` is exclusive. A future
`starts_at` anchors an interval's initial delay. After `ends_at` the schedule
becomes `expired`, including while paused. Expiry is permanent, so create a new
schedule to continue. Runs that already exist are unaffected.

## Update, pause and resume

PATCH changes only the supplied members. `null` removes `starts_at` or
`ends_at`. For `input` it is a JSON value. Other members reject it. The
type and workflow name are fixed. Supplying `definition` without a version
selects the latest version.

| Change | Effect on an active schedule |
| --- | --- |
| Cron expression, timezone or `starts_at` | The next occurrence is recomputed from now. |
| Interval | The new interval starts now, or when the last run finishes if it is unfinished. A pending initial run keeps its time. |
| Input, version, name or policies | The next time is kept. Later runs use the new values. |
| Initial delay | Allowed until first activation, then HTTP 409 `schedule_activated`. |
| `ends_at` | Must be in the future. |
| `run_at` | Moves a one-time schedule. A changed time must be in the future. |

An update to a paused schedule takes effect on resume. Its cron expression and
timezone are still validated immediately, and so is `run_at`. `delay` is rejected,
so send a new `run_at` instead. A change of input or
version returns HTTP 409 `schedule_changed` if another request changed the
same target meanwhile.

Pause and resume return the unchanged schedule if it is already in that state.
Resuming never repays time spent paused. A cron schedule moves to its next
occurrence. An interval schedule waits for an unfinished run, or restarts its
interval from now. It repeats the initial delay only if it was paused before
first activation. A one-time schedule keeps `run_at`. If that time passed while the
schedule was paused, resuming creates the run on the next poll. To avoid that, move
`run_at` before you resume, or delete the schedule.

An expired or completed schedule can be read and deleted. Other changes return
HTTP 409 `schedule_expired` or `schedule_completed`.

While an operator suspends the tenant, due occurrences stay pending and create no
runs. After reactivation a late cron occurrence follows the misfire policy, and
an interval or one-time schedule starts one run if it is due.

## Failures

A failed workflow run does not pause its schedule. The schedule pauses itself
when it cannot create a run and a retry cannot help, and records `last_error`.

| `last_error` | Cause |
| --- | --- |
| `invalid_workflow_input` | The selected version rejects the input. |
| `workflow_not_found` | The workflow, its version or a referenced task definition is unavailable. |
| `invalid_policy` | The effective task policy exceeds the server's limits. |
| `invalid_cron` | The expression has no further occurrence. |

Correct the schedule and resume it. Resuming, or changing the input or version,
clears `last_error`. Temporary failures retry with backoff and keep the
schedule active. A cron occurrence that is still pending after the grace period
follows the misfire policy. A one-time schedule stays due until its run is
created.

## Run history

List a schedule's runs with `GET /v1/workflow-runs?schedule_id={schedule_id}`.
The filter works after the schedule is deleted. Scheduled runs carry
`schedule_id` and `scheduled_at`. Run submissions cannot set them.
[Workflow runs](workflow-runs-v1.md)

A tenant can hold 100 schedules by default, counting paused, expired
and completed ones. Creation beyond the limit returns HTTP 409
`schedule_limit_reached`. Delete one-time schedules once you no longer need to read
or replay them. Their runs stay.
