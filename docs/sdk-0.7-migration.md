# Migrate to SDK 0.7.0

Release 0.7.0 renames the product-level SDK types and turns task handlers into objects.
It has no aliases for the old names. The HTTP API, worker protocol and execution
behavior are unchanged, so SDK and engine can be upgraded separately, and old and new
workers can share queues. [ADR 0040](decisions/0040-sdk-naming-and-task-handlers.md)

## TypeScript

| Before | After |
| --- | --- |
| `WorkflowClient` | `ElCapitanClient` |
| `WorkflowClientInterface` | `ElCapitanClientInterface` |
| `WorkflowWorker` | `ElCapitanWorker` |
| `WorkflowSdkError` | `ElCapitanSdkError` |
| `TaskHandler` (function type) | `TaskHandler` (interface) |
| `WorkerHandlerRegistration` | Removed. Pass the handler itself. |
| `Sha256Handler.registration()` | `new Sha256Handler()` |

Other error classes keep their names and extend `ElCapitanSdkError`. Names of the
workflow domain, such as `client.workflow_runs`, do not change.

Before:

```typescript
const worker = WorkflowWorker.create({
  ...connection,
  handlers: [
    { definition: { name: 'text.uppercase', version: 1n }, handler: uppercase },
    Sha256Handler.registration()
  ]
});
```

After:

```typescript
class UppercaseHandler implements TaskHandler {
  readonly definition: DefinitionReference = { name: 'text.uppercase', version: 1n };

  execute(task: WorkerTask, signal: AbortSignal): HandlerOutcome {
    signal.throwIfAborted();
    if (typeof task.input !== 'string') {
      throw new PermanentTaskError('Expected a string');
    }
    return WorkerOutcome.success(task.input.toUpperCase());
  }
}

const worker = ElCapitanWorker.create({
  ...connection,
  handlers: [new UppercaseHandler(), new Sha256Handler()]
});
```

`expected_content_hash` moves from the registration to an optional property of the
handler.

## Go

The package is now `elcapitan`. The import path stays
`github.com/vsinghania/el-capitan/sdk/go`. Remove the `workflow` import alias and
change the qualifier `workflow.` to `elcapitan.`.

| Before | After |
| --- | --- |
| `Handler` (function type) | `TaskHandler` (interface) |
| `HandlerRegistration` | `HandlerMetadata`, returned by the handler |
| `WorkerOptions.Handlers` as a map | `WorkerOptions.Handlers` as `[]TaskHandler` |
| `stdlib.SHA256`, `stdlib.SHA256Registration()` | `stdlib.SHA256Handler{}` |

Before:

```go
Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
	{Name: "text.uppercase", Version: 1}: {Handler: uppercase},
},
```

After:

```go
type uppercaseHandler struct{}

func (uppercaseHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{
		Definition: elcapitan.DefinitionReference{Name: "text.uppercase", Version: 1},
	}
}

func (uppercaseHandler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	return uppercase(ctx, task)
}

// In WorkerOptions:
Handlers: []elcapitan.TaskHandler{uppercaseHandler{}},
```

`ExpectedContentHash` moves from the registration to `HandlerMetadata`.

## Both SDKs

- The worker reads the definition and hash once, when it is created.
- It runs every task of a definition on the instance you passed, and calls can overlap.
  Do not keep the state of a single task in the handler.
- Register one instance for each exact version. Two versions of one contract need two
  instances.
