# Private, versioned sum worker

Provision a tenant and its [broker credentials](../../../../api/administration-v1.md#provision-rabbitmq-workers).
Use that tenant's API key with the examples below. Register the two versions
in order for a fresh `demo.sum` name.

```sh
curl -sS http://127.0.0.1:8080/v1/task-definitions \
  -H "Authorization: Bearer $WORKFLOW_API_KEY" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: sum-contract-1' \
  -d '{"name":"demo.sum","input_schema":{"type":"object","required":["numbers"],"properties":{"numbers":{"type":"array","items":{"type":"integer"},"maxItems":1000}}},"output_schema":{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}}'

curl -sS http://127.0.0.1:8080/v1/task-definitions \
  -H "Authorization: Bearer $WORKFLOW_API_KEY" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: sum-contract-2' \
  -d '{"name":"demo.sum","input_schema":{"type":"object","required":["values"],"properties":{"values":{"type":"array","items":{"type":"integer"},"maxItems":1000}}},"output_schema":{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}}'
```

With the tenant's `BROKER_URL` and `WORKFLOW_API_KEY` exported, start the example from the repository root.

```sh
WORKER_ID=sum-1 go run ./worker-sdk/go/examples/sum-worker
```

Submit version 1 with `"input":{"numbers":[1,2,3]}` or version 2 with
`"input":{"values":[1,2,3]}`. Both return `{"sum":6}`. Each handler is
registered under its exact private definition version.

```sh
curl -sS -i http://127.0.0.1:8080/v1/tasks \
  -H "Authorization: Bearer $WORKFLOW_API_KEY" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: sum-v2-example' \
  -d '{"definition":{"name":"demo.sum","version":2},"input":{"values":[1,2,3]}}'
```
