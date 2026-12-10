# Two interactions on one task

Run the engine and provision one tenant API key and its RabbitMQ credentials.
Then set `WORKFLOW_API_KEY`, `BROKER_URL`, and optionally
`WORKFLOW_SERVICE_URL` (default `http://127.0.0.1:8080`), and run from the repository root:

```sh
go run ./worker-sdk/go/examples/planning-worker
```

The example registers a private task contract, independently checkpoints its
initial state, and suspends for a region choice. An external consumer inspects
the first interaction, tries an invalid input, and resumes with a boolean.
A replacement worker acknowledges the input with a checkpoint, then suspends
for a database choice. A third worker resumes and completes the same task.
The output shows one task ID and three worker IDs.

The example uses the public Go SDK. Its simulated external consumer supplies
the inputs directly, so it requires no LLM, external artifact store or approval
service. A checkpoint describes application state. Applications own the
idempotency of any side effects they perform around a checkpoint.
