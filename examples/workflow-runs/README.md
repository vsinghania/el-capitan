# Run admission with the Go SDK

Start the engine on schema 10. Create a tenant, issue a tenant API key and
provision its RabbitMQ worker user following the repository quickstart. Set
`WORKFLOW_API_KEY` and `BROKER_URL` to those credentials. Set
`WORKFLOW_SERVICE_URL` if the API uses a different address from
`http://127.0.0.1:8080`. [Quickstart](../../README.md)

```sh
go run ./examples/workflow-runs
```

The program registers a private task contract and a fan-out/fan-in workflow
definition. It then submits that exact workflow version.

```text
          analyze-a
         /         \
prepare               combine
         \         /
          analyze-b
```

It also submits an anonymous graph with two independent roots. A standard SDK
worker executes the three roots across both runs. The program inspects each
runtime node and task, checks the identities on replay, and lists the runs.
Each successful root produces a pending terminal event in PostgreSQL in the
same transaction as its task outcome. The integration test runs this program
and checks all three events in its isolated database.

Phase 4 leaves the dependent nodes blocked, and both workflow runs remain
running when the example exits. Dependency activation and workflow outcomes
belong to Phase 5.
