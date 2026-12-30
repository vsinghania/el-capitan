// Package elcapitan supplies the Go client and worker SDK for the El Capitan
// workflow engine.
// Consumers use the client to manage definitions and submit or inspect standalone
// tasks and workflow runs. The same SDK worker runs handlers for either kind of
// task. Workflow runs converge asynchronously as the engine processes terminal
// task events. Inspect WorkflowRun.Status, Result and FinishedAt for the outcome.
package elcapitan
