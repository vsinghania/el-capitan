// Package workers adapts the v1 worker HTTP protocol to execution operations.
package workers

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/execution"
	httpauth "github.com/vsinghania/workflow-engine/internal/httpserver/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type Handler struct {
	executionService execution.IService
	auth             *httpauth.Middleware
}

func NewHandler(executionService execution.IService, auth *httpauth.Middleware) (*Handler, error) {
	if executionService == nil || auth == nil {
		return nil, errors.New("worker HTTP handler requires an execution service and authentication")
	}
	return &Handler{executionService: executionService, auth: auth}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.auth.Tenant)
	router.Post(workerwire.RegisterPath, handler.registerWorker)
	router.Post(workerwire.ClaimPath, handler.claimDispatch)
	router.Post(workerwire.HeartbeatPath, handler.renewLease)
	router.Post(workerwire.CompletePath, handler.completeAttempt)
	router.Post(workerwire.CheckpointPath, handler.checkpoint)
	router.Post(workerwire.SuspendPath, handler.suspend)
}

func (handler *Handler) registerWorker(writer http.ResponseWriter, request *http.Request) {
	var registrationRequest workerwire.Registration
	if !decodeWorkerRequest(writer, request, &registrationRequest) {
		return
	}
	ctx := request.Context()
	scope := httpauth.TenantFrom(ctx)
	capabilities := make([]taskdefinition.VersionReference, 0, len(registrationRequest.Capabilities))
	for _, reference := range registrationRequest.Capabilities {
		capabilities = append(capabilities, taskdefinition.VersionReference{
			Scope: taskdefinition.Scope(reference.Scope), Name: reference.Name, Version: reference.Version,
		})
	}
	versions, err := handler.executionService.RegisterWorker(ctx, scope, execution.Registration{
		WorkerID: registrationRequest.WorkerID, Capabilities: capabilities,
	})
	if err != nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	subscriptions := make([]workerwire.Subscription, 0, len(versions))
	for _, version := range versions {
		subscriptions = append(subscriptions, workerwire.Subscription{
			Definition:          workerwire.DefinitionReference{Scope: string(taskdefinition.ScopeOf(version.Owner)), Name: version.Name, Version: version.Version},
			DefinitionVersionID: version.ID, ContentHash: version.ContentHash,
			Queue: workerwire.ReadyQueue(string(scope.TenantID), version.ID),
		})
	}
	writeJSON(writer, http.StatusOK, workerwire.RegistrationResult{TenantID: string(scope.TenantID), Subscriptions: subscriptions})
}

func (handler *Handler) claimDispatch(writer http.ResponseWriter, request *http.Request) {
	var claimRequest workerwire.Claim
	if !decodeWorkerRequest(writer, request, &claimRequest) {
		return
	}
	assignment, err := handler.executionService.ClaimDispatch(request.Context(), httpauth.TenantFrom(request.Context()), execution.Claim{
		WorkerID: claimRequest.WorkerID, RequestID: claimRequest.RequestID,
		DispatchID: claimRequest.DispatchID, TaskID: claimRequest.TaskID, DefinitionVersionID: claimRequest.DefinitionVersionID,
	})
	if err != nil || assignment == nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writer.Header().Set("X-Correlation-ID", assignment.CorrelationID)
	var pendingResume *workerwire.PendingResume
	if assignment.PendingResume != nil {
		pendingResume = &workerwire.PendingResume{SuspensionID: assignment.PendingResume.SuspensionID, Input: assignment.PendingResume.Input}
	}
	writeJSON(writer, http.StatusOK, workerwire.Assignment{
		Checkpoint: assignment.Checkpoint, CheckpointRevision: assignment.CheckpointRevision, PendingResume: pendingResume,
		SuspensionCount: assignment.SuspensionCount, MaxSuspensions: assignment.MaxSuspensions,
		FailureCount: assignment.FailureCount, MaxAttempts: assignment.MaxAttempts,
		TaskID: assignment.TaskID, AttemptID: assignment.AttemptID,
		DefinitionVersionID: assignment.DefinitionVersionID, Input: assignment.Input, CorrelationID: assignment.CorrelationID,
		FencingToken: assignment.FencingToken, LeaseTiming: toLeaseTiming(assignment.LeaseTiming),
		HeartbeatIntervalMS: assignment.HeartbeatInterval.Milliseconds(),
	})
}

func (handler *Handler) renewLease(writer http.ResponseWriter, request *http.Request) {
	var heartbeatRequest workerwire.Heartbeat
	if !decodeWorkerRequest(writer, request, &heartbeatRequest) {
		return
	}
	timing, err := handler.executionService.RenewLease(request.Context(), httpauth.TenantFrom(request.Context()), execution.Ownership{
		WorkerID: heartbeatRequest.WorkerID, TaskID: heartbeatRequest.TaskID, AttemptID: heartbeatRequest.AttemptID,
		FencingToken: heartbeatRequest.FencingToken,
	})
	if err != nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toLeaseTiming(timing))
}

func (handler *Handler) completeAttempt(writer http.ResponseWriter, request *http.Request) {
	var completionRequest workerwire.Completion
	if !decodeWorkerRequest(writer, request, &completionRequest) {
		return
	}
	err := handler.executionService.CompleteAttempt(request.Context(), httpauth.TenantFrom(request.Context()), execution.Completion{
		WorkerID: completionRequest.WorkerID, TaskID: completionRequest.TaskID, AttemptID: completionRequest.AttemptID,
		FencingToken: completionRequest.FencingToken, Result: completionRequest.Result, ErrorCode: completionRequest.ErrorCode,
	})
	writeWorkerOutcome(writer, request, err)
}

func (handler *Handler) checkpoint(writer http.ResponseWriter, request *http.Request) {
	var operation workerwire.Checkpoint
	if !decodeWorkerRequest(writer, request, &operation) {
		return
	}
	if operation.ExpectedRevision == nil {
		writeWorkerOutcome(writer, request, execution.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	revision, err := handler.executionService.Checkpoint(ctx, httpauth.TenantFrom(ctx), execution.CheckpointOperation{
		Ownership: toOwnership(operation.Heartbeat), OperationID: operation.OperationID,
		ExpectedRevision: *operation.ExpectedRevision, State: operation.State, ConsumeResumeInput: operation.ConsumeResumeInput,
	})
	if err != nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, workerwire.CheckpointResult{Revision: revision})
}

func (handler *Handler) suspend(writer http.ResponseWriter, request *http.Request) {
	var operation workerwire.Suspension
	if !decodeWorkerRequest(writer, request, &operation) {
		return
	}
	if operation.ExpectedRevision == nil {
		writeWorkerOutcome(writer, request, execution.ErrInvalidRequest)
		return
	}
	ctx := request.Context()
	result, err := handler.executionService.Suspend(ctx, httpauth.TenantFrom(ctx), execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership: toOwnership(operation.Heartbeat), OperationID: operation.OperationID,
			ExpectedRevision: *operation.ExpectedRevision, State: operation.Checkpoint, ConsumeResumeInput: operation.ConsumeResumeInput,
		},
		Request: operation.Request, ResumeInputSchema: operation.ResumeInputSchema,
		TimeoutMS: operation.TimeoutMS, InvalidPayload: operation.InvalidPayload,
	})
	if err != nil {
		writeWorkerOutcome(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, workerwire.SuspensionResult{SuspensionID: result.SuspensionID, ErrorCode: result.ErrorCode})
}

func toOwnership(owner workerwire.Heartbeat) execution.Ownership {
	return execution.Ownership{WorkerID: owner.WorkerID, TaskID: owner.TaskID, AttemptID: owner.AttemptID, FencingToken: owner.FencingToken}
}
