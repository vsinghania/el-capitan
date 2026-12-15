package workflow

import (
	"errors"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

type clientResponseDecoder interface {
	decode([]byte) error
}

type mutationResponse[Wire any] struct {
	destination *Wire
	matches     func(Wire) bool
}

func expectMutationResponse[Wire any](destination *Wire, matches func(Wire) bool) mutationResponse[Wire] {
	return mutationResponse[Wire]{destination: destination, matches: matches}
}

func (response mutationResponse[Wire]) decode(body []byte) error {
	var decoded Wire
	if err := protocol.DecodePublicResponse(body, &decoded); err != nil {
		return err
	}
	if !response.matches(decoded) {
		return errors.New("engine API success response does not match the mutation")
	}
	*response.destination = decoded
	return nil
}

func decodeClientSuccess(body []byte, target any) error {
	if decoder, ok := target.(clientResponseDecoder); ok {
		return decoder.decode(body)
	}
	return protocol.DecodePublicResponse(body, target)
}

func matchesSubmittedTask(task protocol.TaskExecution, definition DefinitionReference) bool {
	scope := definition.Scope
	if scope == "" {
		scope = TenantScope
	}
	return task.WorkflowRunID == "" && len(task.Input) != 0 &&
		task.Definition == definitionReferenceWire(DefinitionReference{Scope: scope, Name: definition.Name, Version: definition.Version})
}

func matchesSubmittedWorkflow(run protocol.WorkflowRunSummary, definition *WorkflowDefinitionReference) bool {
	if definition == nil {
		return run.Definition == nil && run.DefinitionVersionID == ""
	}
	return run.DefinitionVersionID != "" && run.Definition != nil &&
		run.Definition.Name == definition.Name && run.Definition.Version == definition.Version
}

func matchesSuspensionTransition(transition protocol.SuspensionTransition, suspensionID, action string) bool {
	if transition.SuspensionID != suspensionID {
		return false
	}
	if action == "resume" {
		return transition.Status == "resumed" && transition.DispatchID != ""
	}
	return transition.Status == "terminated" && transition.DispatchID == ""
}
