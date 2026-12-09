# Workflow Engine Bruno collection

Open the directory in Bruno and select **Local**. Start the service against a
schema 11 database and run `go run ./cmd/workflow-engine builtin install`
with the engine's database settings. [Quickstart](../../README.md)

Copy the environment to a private local workspace. Set `tenantApiKey` and
`operatorApiKey` with credentials from the [administration guide](../administration-v1.md).

| Folder | Setup |
| --- | --- |
| Service | PostgreSQL ready. Metrics show the publisher's separate state. |
| Tasks | Tenant API key and global SHA-256 installed. Run in sequence to capture the task ID and exercise replay, inspection and listing. Start the SHA-256 worker if you want to observe completion. |
| Validation | Same tenant key and global definition. Requests cover malformed submissions and inaccessible resources. |
| Task Definitions | Tenant API key. Run in order to register, replay, check a conflict, page definitions and read the exact version. |
| Administration | Operator API key. Run in order to create a tenant, mint a temporary key, manage a global definition, and verify revocation. |
| Workers | Tenant API key and global SHA-256 installed. Resolve a subscription over HTTP and check the claim authentication boundary. |

Tasks, registry registration and administration requests create durable rows.
The administration sequence revokes its temporary tenant key.
[OpenAPI contract](../openapi.json)

The **Workflow Definitions** folder uses the installed global `data.sha256`
v1 definition. Run its registration request first to initialize the workflow
name used by the version list and exact lookup.

Use the **Suspensions** folder with a task from the planning example or a
consumer handler. Set `taskId` and `suspensionId` from inspection. Resume and
terminate are competing operations on a waiting suspension. Use distinct
examples for each transition. The worker requests additionally need a live
ownership tuple and the current checkpoint revision.

The **Workflow Runs** folder uses the same global definition. Run **Register
workflow** in the **Workflow Definitions** folder first, then run the workflow
run requests in sequence. They capture both run IDs, replay the registered
submission and inspect the anonymous graph. Start the SHA-256 worker and
repeat **Inspect run** until the anonymous run succeeds. Its result contains
the dependent task's digest. The dependent node uses the first task's output.

**Submit failed branch** uses an input pointer that cannot resolve. After
submission, run **Inspect failed branch** to check the failed workflow and
**List skipped tasks** to see `dependency_failed` with zero attempts. Repeat
these inspection requests if orchestration is still processing the event.
[Workflow run API](../workflow-runs-v1.md)
