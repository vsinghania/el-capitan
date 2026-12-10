package workflow

import "github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"

func taskDefinitionRegistrationWire(request RegisterTaskDefinitionRequest) protocol.TaskDefinitionRegistration {
	return protocol.TaskDefinitionRegistration{
		Name: request.Name, InputSchema: request.InputSchema, OutputSchema: request.OutputSchema,
		DefaultExecutionPolicy: policyOverridesWire(request.DefaultExecutionPolicy),
		CheckpointSchema:       request.CheckpointSchema, Suspension: (*protocol.SuspensionSchemaOptions)(request.Suspension),
	}
}

func policyOverridesWire(policy *TaskDefinitionPolicyOverrides) *protocol.TaskDefinitionPolicyOverrides {
	if policy == nil {
		return nil
	}
	return &protocol.TaskDefinitionPolicyOverrides{
		MaxAttempts: policy.MaxAttempts, MaxSuspensions: policy.MaxSuspensions,
		AttemptTimeoutMS: policy.AttemptTimeoutMS, RetryBaseMS: policy.RetryBaseMS, RetryCapMS: policy.RetryCapMS,
	}
}

func policyOverridesFromWire(policy *protocol.TaskDefinitionPolicyOverrides) *TaskDefinitionPolicyOverrides {
	if policy == nil {
		return nil
	}
	return &TaskDefinitionPolicyOverrides{
		MaxAttempts: policy.MaxAttempts, MaxSuspensions: policy.MaxSuspensions,
		AttemptTimeoutMS: policy.AttemptTimeoutMS, RetryBaseMS: policy.RetryBaseMS, RetryCapMS: policy.RetryCapMS,
	}
}

func taskDefinitionFromWire(definition protocol.TaskDefinition) TaskDefinition {
	return TaskDefinition{
		ID: definition.ID, Name: definition.Name, Scope: DefinitionScope(definition.Scope), LatestVersion: definition.LatestVersion,
	}
}

func taskDefinitionSummaryFromWire(version protocol.TaskDefinitionVersionSummary) TaskDefinitionVersionSummary {
	return TaskDefinitionVersionSummary{
		ID: version.ID, TaskDefinitionID: version.TaskDefinitionID, Name: version.Name, Scope: DefinitionScope(version.Scope),
		Version: version.Version, ContentHash: version.ContentHash, CreatedAt: version.CreatedAt,
		DefaultExecutionPolicy: policyFromWire(version.DefaultExecutionPolicy),
	}
}

func taskDefinitionVersionFromWire(version protocol.TaskDefinitionVersion) TaskDefinitionVersion {
	return TaskDefinitionVersion{
		TaskDefinitionVersionSummary: taskDefinitionSummaryFromWire(version.TaskDefinitionVersionSummary),
		InputSchema:                  version.InputSchema, OutputSchema: version.OutputSchema,
		CheckpointSchema: version.CheckpointSchema, Suspension: (*SuspensionSchemas)(version.Suspension),
	}
}

func policyFromWire(policy protocol.Policy) TaskDefinitionPolicy {
	return TaskDefinitionPolicy{
		MaxAttempts: policy.MaxAttempts, MaxSuspensions: policy.MaxSuspensions,
		AttemptTimeoutMS: policy.AttemptTimeoutMS, RetryBaseMS: policy.RetryBaseMS, RetryCapMS: policy.RetryCapMS,
	}
}

func taskSubmissionWire(submission SubmitTaskRequest) protocol.Submission {
	return protocol.Submission{
		Definition: definitionReferenceWire(submission.Definition),
		Input:      submission.Input, ExecutionPolicy: policyOverridesWire(submission.ExecutionPolicy),
	}
}

func taskExecutionFromWire(task protocol.TaskExecution) TaskExecution {
	return TaskExecution{
		ID: task.ID, WorkflowRunID: task.WorkflowRunID,
		Definition: fromWireReference(task.Definition), DefinitionVersionID: task.DefinitionVersionID,
		CorrelationID: task.CorrelationID, Input: task.Input, Status: task.Status, AttemptCount: task.AttemptCount,
		FailureCount: task.FailureCount, SuspensionCount: task.SuspensionCount,
		CheckpointRevision: task.CheckpointRevision, CheckpointUpdatedAt: task.CheckpointUpdatedAt,
		ActiveSuspension: (*ActiveTaskSuspension)(task.Suspension), HasPendingResume: task.HasPendingResume,
		ExecutionPolicy: policyFromWire(task.ExecutionPolicy), NextEligibleAt: task.NextEligibleAt,
		Result: task.Result, ErrorCode: task.ErrorCode, CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt,
	}
}

func taskSuspensionFromWire(suspension protocol.TaskSuspension) TaskSuspension {
	return TaskSuspension{
		TaskSuspensionSummary: TaskSuspensionSummary(suspension.TaskSuspensionSummary),
		Checkpoint:            suspension.Checkpoint, Request: suspension.Request,
		ResumeInputSchema: suspension.ResumeInputSchema, ResumeInput: suspension.ResumeInput,
		TerminationReason: suspension.TerminationReason,
	}
}
