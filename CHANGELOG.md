# Changelog

This project uses [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Cron and fixed-delay workflow schedules with overlap and misfire policies,
  activation windows, and pause and resume. See the
  [schedule API](api/schedules-v1.md). Requires the
  [schema 14 upgrade](docs/configuration.md#upgrade-to-schema-14).
- Workflow runs report `schedule_id` and `scheduled_at`, and run lists accept a
  `schedule_id` filter. Both SDKs expose the fields and the filter.
- Both SDKs create, get, list, update, pause, resume and delete schedules.

### Changed

- The schema 13 engine pauses `task_timeout_ms` during durable suspension.
  Resume restores the remaining budget once, including for existing waits.
  Queueing and retry backoff still count. Suspension expiry remains independent.
  See the [coordinated upgrade instructions](docs/configuration.md#upgrade-to-schema-13).

## [0.2.0]

### TypeScript SDK prerelease

- Support optional `task_timeout_ms` in task definition defaults, task
  submissions, workflow node overrides and effective policies.
- Decode `task_timeout` failures. Workers receive the capped deadline through
  the existing v1 protocol. The timeout feature requires engine schema 12.

## [0.1.0]

### Added

- Durable standalone task execution and fan-out/fan-in DAG orchestration.
- Immutable task contracts and registered or inline workflow definitions.
- Tenant-scoped resources, API credentials, and RabbitMQ worker permissions.
- Transactional dispatch, persisted retries, fenced leases, and crash recovery.
- Worker checkpoints, durable suspension, and external resumption.
- Independent Go and TypeScript clients and workers using the v1 contracts.
- Docker-based deployment, operational endpoints and a cross-language demo.

### Limitations

- Consumers make external effects idempotent under at-least-once execution.
- Durable history accumulates. Automated retention and scheduling are future work.
- See [verification and known limits](docs/known-limitations.md) for the current test envelope.
