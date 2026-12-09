package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type taskRecord struct {
	ID                    string
	TenantID              tenant.TenantID
	DefinitionVersionID   string
	DefinitionOwnerID     tenant.TenantID
	DefinitionName        string
	DefinitionVersion     int64
	SubmissionFingerprint string
	CorrelationID         string
	Input                 []byte
	Status                task.Status
	AttemptCount          int
	MaxAttempts           int
	AttemptTimeoutMS      int64
	RetryBaseMS           int64
	RetryCapMS            int64
	NextEligibleAt        *time.Time
	Result                []byte
	ErrorCode             string
	CreatedAt             time.Time
	UpdatedAt             time.Time
}

func (record taskRecord) toDomain() task.Task {
	return task.Task{
		ID: record.ID, TenantID: record.TenantID, DefinitionVersionID: record.DefinitionVersionID,
		Definition: taskdefinition.VersionReference{
			Scope: taskdefinition.ScopeOf(record.DefinitionOwnerID), Name: record.DefinitionName, Version: record.DefinitionVersion,
		},
		CorrelationID: record.CorrelationID, Input: record.Input, Status: record.Status, AttemptCount: record.AttemptCount,
		Policy: taskpolicy.Policy{
			MaxAttempts: record.MaxAttempts, AttemptTimeout: time.Duration(record.AttemptTimeoutMS) * time.Millisecond,
			RetryBase: time.Duration(record.RetryBaseMS) * time.Millisecond, RetryCap: time.Duration(record.RetryCapMS) * time.Millisecond,
		},
		NextEligibleAt: record.NextEligibleAt, Result: record.Result, ErrorCode: record.ErrorCode,
		CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt,
	}
}
