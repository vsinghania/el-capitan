# Changelog

This project uses [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
