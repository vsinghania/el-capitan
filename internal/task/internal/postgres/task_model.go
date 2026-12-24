package postgres

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type taskRecord struct {
	ID                        string
	TenantID                  tenant.TenantID
	WorkflowRunID             string
	DefinitionVersionID       string
	DefinitionOwnerID         tenant.TenantID
	DefinitionName            string
	DefinitionVersion         int64
	SubmissionFingerprint     string
	CorrelationID             string
	Input                     []byte
	Status                    task.Status
	AttemptCount              int
	FailureCount              int
	SuspensionCount           int
	CheckpointRevision        int64
	CheckpointUpdatedAt       *time.Time
	ActiveSuspensionID        string
	SuspensionRequest         []byte
	SuspendedAt               *time.Time
	SuspensionExpiresAt       *time.Time
	PendingResumeSuspensionID string
	MaxSuspensions            int
	MaxAttempts               int
	AttemptTimeoutMS          int64
	TaskTimeoutMS             int64
	RetryBaseMS               int64
	RetryCapMS                int64
	NextEligibleAt            *time.Time
	Result                    []byte
	ErrorCode                 string
	CreatedAt                 time.Time
	UpdatedAt                 time.Time
}

func (record taskRecord) toDomain() task.Task {
	var active *task.ActiveSuspension
	if record.ActiveSuspensionID != "" && record.SuspendedAt != nil {
		active = &task.ActiveSuspension{
			ID: record.ActiveSuspensionID, Request: record.SuspensionRequest,
			SuspendedAt: *record.SuspendedAt, ExpiresAt: record.SuspensionExpiresAt,
		}
	}
	return task.Task{
		ID: record.ID, TenantID: record.TenantID, WorkflowRunID: record.WorkflowRunID, DefinitionVersionID: record.DefinitionVersionID,
		Definition: taskdefinition.VersionReference{
			Scope: taskdefinition.ScopeOf(record.DefinitionOwnerID), Name: record.DefinitionName, Version: record.DefinitionVersion,
		},
		CorrelationID: record.CorrelationID, Input: record.Input, Status: record.Status, AttemptCount: record.AttemptCount,
		FailureCount: record.FailureCount, SuspensionCount: record.SuspensionCount, CheckpointRevision: record.CheckpointRevision,
		CheckpointUpdatedAt: record.CheckpointUpdatedAt, ActiveSuspension: active, HasPendingResume: record.PendingResumeSuspensionID != "",
		Policy: taskpolicy.Policy{
			MaxAttempts: record.MaxAttempts, MaxSuspensions: record.MaxSuspensions, AttemptTimeout: time.Duration(record.AttemptTimeoutMS) * time.Millisecond,
			TaskTimeout: time.Duration(record.TaskTimeoutMS) * time.Millisecond,
			RetryBase:   time.Duration(record.RetryBaseMS) * time.Millisecond, RetryCap: time.Duration(record.RetryCapMS) * time.Millisecond,
		},
		NextEligibleAt: record.NextEligibleAt, Result: record.Result, ErrorCode: record.ErrorCode,
		CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt,
	}
}
