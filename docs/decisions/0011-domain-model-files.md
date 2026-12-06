# ADR 0011: Domain model files within capability packages

- Status: Accepted
- Date: 2026-12-05
- Supersedes: [ADR 0009](0009-capability-domain-models.md)

## Decision

Keep domain entities, value objects, and their invariants in the owning
capability package. Use descriptive filenames to organize them. `job_model.go`
holds job state and values. `task_definition_model.go` and `task_policy_model.go`
hold task definitions and policies with their validation methods.

The identifier format helper is private to `job`. The job service uses it when
inspecting jobs and validating newly generated IDs. Its package placement is
defined in [ADR 0012](0012-capability-private-packages.md).

## Consequences

Internal consumers import `job` and `task` directly for their domain types.
File names identify responsibilities within a package. HTTP DTOs and GORM
records remain owned by their respective adapters. `job.IService` continues
to define submission and inspection for the HTTP controller.
