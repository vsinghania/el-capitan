package elcapitan

import (
	"errors"
)

func expectMutationResponse[T any](destination *T, matches func(T) bool) func([]byte) error {
	return func(body []byte) error {
		var decoded T
		if err := decodePublicResponse(body, &decoded); err != nil {
			return err
		}
		if !matches(decoded) {
			return errors.New("engine API success response does not match the mutation")
		}
		*destination = decoded
		return nil
	}
}

func matchesSubmittedTask(task TaskExecution, definition DefinitionReference) bool {
	if definition.Scope == "" {
		definition.Scope = TenantScope
	}
	return task.WorkflowRunID == "" && len(task.Input) != 0 &&
		task.Definition == definition
}

func matchesSubmittedWorkflow(run WorkflowRunSummary, definition *WorkflowDefinitionReference) bool {
	if definition == nil {
		return run.Definition == nil && run.DefinitionVersionID == ""
	}
	return run.DefinitionVersionID != "" && run.Definition != nil &&
		run.Definition.Name == definition.Name && run.Definition.Version == definition.Version
}

// matchesCreatedSchedule checks immutable fields only. A replay returns the
// current state, which can have a different name, version and timing.
func matchesCreatedSchedule(schedule Schedule, creation CreateScheduleRequest) bool {
	return schedule.Type == creation.Type && schedule.Definition.Name == creation.Definition.Name
}

func expectNoContent(body []byte) error {
	if len(body) != 0 {
		return errors.New("engine API returned an unexpected response body")
	}
	return nil
}

func matchesSuspensionTransition(transition TaskSuspensionTransition, suspensionID, action string) bool {
	if transition.SuspensionID != suspensionID {
		return false
	}
	if action == "resume" {
		return transition.Status == "resumed" && transition.DispatchID != ""
	}
	return transition.Status == "terminated" && transition.DispatchID == ""
}
