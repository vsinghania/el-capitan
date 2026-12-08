# Workflow Engine Bruno collection

Open this directory in Bruno and select **Local**. Start the default registry
with `make env db-up migrate serve`. Follow the
[administration guide](../administration-v1.md) to provision credentials. Copy
the environment to a private local workspace and set `tenantApiKey` and
`operatorApiKey` there. The checked-in environment contains empty credential
values. Keep credential-bearing request and response history private.

| Folder | Required setup |
| --- | --- |
| Service | Run against a healthy default registry. |
| Task Definitions | Set `tenantApiKey`. Run in order to register, replay, check a conflict, page definitions and read the exact version. |
| Administration | Set `operatorApiKey`. Run in order to create a tenant, mint a temporary tenant key, register and discover a global definition, and verify revocation. |
| Jobs and Validation | Start the engine with `ENABLE_LEGACY_EXECUTION=true` and RabbitMQ. The job folder generates a submission key and captures `jobId` for later requests. |

Each registry and administration run creates durable resources. Administration
revokes its generated tenant key at the end. To run the folders with the Bruno
CLI from the collection directory, use your private environment values.

```sh
bru run "04 Task Definitions" --env Local
bru run "05 Administration" --env Local
```

The administrative creation response contains a one-time key. Run without
verbose output or exported response reports when using real credentials.
[OpenAPI contract](../openapi.json)
