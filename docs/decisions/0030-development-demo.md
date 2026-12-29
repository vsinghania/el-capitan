# ADR 0030 — Isolated cross-language development demo

Status accepted for public release preparation.

The demo reuses the existing Docker Compose service and starts it under a
checkout-specific project name. It uses a separate ignored configuration
file and ports so it can run alongside a development stack. PostgreSQL and
RabbitMQ state are retained across runs. The stop command only stops that
project's containers.

Each run gets a new demo tenant and a temporary API key and restricted broker
user. The normal operator CLI provisions credentials and the public SDK
registers the DAG. The sample starts the SDK workers on the host with Go
and Node.js already used for development. This avoids worker-specific images
and engine runtime dependencies. The demo stops its worker processes and
disposes of per-run credentials on normal completion or controlled failure.
Since [ADR 0036](0036-tenant-provisioning.md) one command provisions the tenant,
API key and broker user, and the API key no longer expires by itself. Task and run history remain available
in the retained demo database.
