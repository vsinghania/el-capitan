# 0029 Development server in Docker Compose

## Status

Accepted.

## Decision

Build the server image from the root Go module with `GOWORK=off`. The
runtime image runs the server binary as a non-root user. Compose uses the same
image for the one-shot migration command and the server.

Compose waits for PostgreSQL to pass its health check and for the migration
command to succeed before starting the server. This preserves the explicit
migration step. On startup, the server checks the applied schema and reports
database readiness through `/readyz`. The publisher can reconnect separately.

The development service explicitly permits plain HTTP on its container
interface. Docker publishes it to host loopback so local clients can keep
using the HTTP API. The flag defaults to false for direct server runs, where
non-loopback listeners require TLS unless explicitly configured otherwise.
Other containers on the Compose network can reach the development listener.
[Docker port publishing](https://docs.docker.com/engine/network/port-publishing/)
