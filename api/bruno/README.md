# Workflow Engine Bruno collection

Open this directory as a collection in Bruno and select **Local**. The collection
uses native OpenCollection YAML: `opencollection.yml`, folder and request `.yml`
files, and `environments/Local.yml`. The environment uses
`http://127.0.0.1:8080` and contains no credentials.

Start the service from the repository root:

```sh
make env
make infra-up
make migrate
make serve
```

Run the complete collection, or run the **Jobs** folder in order. There are 14
requests with response assertions:

| Folder | Requests |
| --- | --- |
| Service | Liveness, admission readiness, Prometheus metrics. |
| Jobs | Submit, inspect, replay the same submission, reject conflicting content, inspect attempts. |
| Validation | Missing key, invalid task input, unknown task type, unsupported media type, unknown job, duplicate JSON keys. |

**Submit job** generates a new idempotency key and captures `jobId` as runtime
variables. Replays and conflict checks use those values. Runtime values are not
written into the checked-in environment. For individual requests outside a
collection run, set `Local.jobId` and `Local.idempotencyKey` to an existing job/key
when needed. The replay example expects a job created by Submit job.

Every request has a seven-second timeout. The normal run expects healthy
PostgreSQL and RabbitMQ. During a known broker outage, readiness and new admission
return 503, while matching duplicates and inspection remain available. The healthy
readiness assertion intentionally fails in that situation.

The collection also runs with no worker online. The attempts request accepts an
empty array while work is queued. Execution is covered by the integration suite.

Using an installed Bruno CLI, run from this directory:

```sh
bru run --env Local -r
```

Override `baseUrl` in Local to target another trusted development instance. Each
full run creates one durable job; it does not delete jobs or reset the database.
The collection uses Bruno's safe JavaScript APIs and requires no external script
libraries or developer-mode sandbox permissions.

The YAML collection was verified with Bruno CLI 4.4.0 in the safe sandbox against
the local phase 2 API:
13 requests and 13 tests passed, including the chained submission/inspection flow.
