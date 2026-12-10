package workflow

import "github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"

func workflowDefinitionRegistrationWire(registration RegisterWorkflowDefinitionRequest) protocol.WorkflowDefinitionRegistration {
	return protocol.WorkflowDefinitionRegistration{
		Name: registration.Name, InputSchema: registration.InputSchema, OutputSchema: registration.OutputSchema,
		Nodes: mapWireItems(registration.Nodes, workflowNodeRegistrationWire), Output: registration.Output,
	}
}

func workflowNodeRegistrationWire(node WorkflowNode) protocol.WorkflowDefinitionNodeRegistration {
	return protocol.WorkflowDefinitionNodeRegistration{
		Key: node.Key, Kind: string(node.Kind), Definition: definitionReferenceWire(node.Definition),
		DependsOn: node.DependsOn, Input: node.Input, ExecutionPolicy: policyOverridesWire(node.ExecutionPolicy),
	}
}

func workflowDefinitionSummaryFromWire(version protocol.WorkflowDefinitionVersionSummary) WorkflowDefinitionVersionSummary {
	return WorkflowDefinitionVersionSummary{
		ID: version.ID, WorkflowDefinitionID: version.WorkflowDefinitionID, Name: version.Name,
		Version: version.Version, ContentHash: version.ContentHash, CreatedAt: version.CreatedAt,
	}
}

func workflowDefinitionVersionFromWire(version protocol.WorkflowDefinitionVersion) WorkflowDefinitionVersion {
	return WorkflowDefinitionVersion{
		WorkflowDefinitionVersionSummary: workflowDefinitionSummaryFromWire(version.WorkflowDefinitionVersionSummary),
		InputSchema:                      version.InputSchema, OutputSchema: version.OutputSchema,
		Nodes: mapWireItems(version.Nodes, workflowDefinitionNodeFromWire), Output: version.Output,
	}
}

func workflowDefinitionNodeFromWire(node protocol.WorkflowDefinitionNode) WorkflowDefinitionNode {
	return WorkflowDefinitionNode{
		WorkflowNode: WorkflowNode{
			Key: node.Key, Kind: WorkflowNodeKind(node.Kind), Definition: fromWireReference(node.Definition),
			DependsOn: node.DependsOn, Input: node.Input, ExecutionPolicy: policyOverridesFromWire(node.ExecutionPolicy),
		},
		ID: node.ID, DefinitionVersionID: node.DefinitionVersionID, DefinitionContentHash: node.DefinitionContentHash,
	}
}

func workflowSubmissionWire(submission SubmitWorkflowRequest) protocol.WorkflowSubmission {
	wire := protocol.WorkflowSubmission{
		Definition: (*protocol.WorkflowRunDefinitionReference)(submission.Definition),
		Input:      submission.Input,
	}
	if inline := submission.InlineDefinition; inline != nil {
		wire.InlineDefinition = &protocol.InlineWorkflowDefinition{
			InputSchema: inline.InputSchema, OutputSchema: inline.OutputSchema,
			Nodes: mapWireItems(inline.Nodes, workflowNodeRegistrationWire), Output: inline.Output,
		}
	}
	return wire
}

func workflowRunSummaryFromWire(run protocol.WorkflowRunSummary) WorkflowRunSummary {
	return WorkflowRunSummary{
		ID: run.ID, Definition: (*WorkflowDefinitionReference)(run.Definition), DefinitionVersionID: run.DefinitionVersionID,
		DefinitionContentHash: run.DefinitionContentHash, Status: WorkflowRunStatus(run.Status),
		CorrelationID: run.CorrelationID, ErrorCode: run.ErrorCode, CreatedAt: run.CreatedAt,
		UpdatedAt: run.UpdatedAt, FinishedAt: run.FinishedAt,
	}
}

func workflowRunFromWire(run protocol.WorkflowRun) WorkflowRun {
	return WorkflowRun{
		WorkflowRunSummary: workflowRunSummaryFromWire(run.WorkflowRunSummary),
		Input:              run.Input, InputSchema: run.InputSchema, OutputSchema: run.OutputSchema,
		Output: run.Output, Result: run.Result,
	}
}

func workflowRunNodeFromWire(node protocol.WorkflowRunNode) WorkflowRunNode {
	return WorkflowRunNode{
		ID: node.ID, Key: node.Key, Kind: WorkflowNodeKind(node.Kind), TaskID: node.TaskID,
		Status: node.Status, DependsOn: node.DependsOn, Input: node.Input,
	}
}

// Keep omitted and null lists distinct from empty arrays at the public boundary.
func mapWireItems[Source, Target any](items []Source, convert func(Source) Target) []Target {
	if items == nil {
		return nil
	}
	mapped := make([]Target, len(items))
	for i, item := range items {
		mapped[i] = convert(item)
	}
	return mapped
}
